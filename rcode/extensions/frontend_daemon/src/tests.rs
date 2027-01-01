//! Focused daemon transport, RPC, scheduling, and lifecycle tests.
//!
//! Every test owns an isolated `Scope`, ephemeral loopback ports or a unique temporary Unix
//! socket path, in-process mock services, and deterministic channel/timeout synchronization
//! (`CTR-INV-07`). The DMN-ACC-12 regression launches a re-executed child with an explicit
//! environment; no test mutates the process-global environment, working directory, or stdio.

use crate::{
    create_extension, lock_or_recover, BoundEndpoint, DaemonConfig, DaemonTransport,
    FrontendDaemonExtension, MonotonicClock, ScheduledTrigger, TestDispatchGate, TransportStatus,
};
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus, ConfigReloadedEvent,
    ConfigSourceAuthority, ConfigValidationPayload, ConfigReloader, CoreError, CoreResult,
    EngineBuilder, Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter, SourceContext,
    SourceInputs, HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED, TOPIC_CONFIG_RESTART_REQUIRED,
};
use rcode_protocol::{
    session_metadata_keys, topics, ActivityStatus, AgentContextState, AgentId, AgentMetrics, AgentRoleInfo, CallerCommand, CallerCommandResult,
    CommandAlternative, CommandArgCardinality, CommandArgKind, CommandArgSpec,
    CommandCandidateSource, CommandCaller, CommandConfirmation, CommandContext, CommandGrammar,
    CommandInputSource, CommandInvocation, CommandKind, CommandOptionArity, CommandOptionSpec, CommandOutput, CommandRawSyntaxSource,
    CommandRawSyntaxSpec, CommandRegistry, CommandSpec, CommandTerminal, ContextMode,
    DialogMessage, FinishReason, FrontendPresentationEvent, LlmEventStream, LlmProvider,
    LlmRequest, LlmResponse, LlmResponseChunkEvent, LlmResponseCompletedEvent,
    LiveSessionStatus, MetricsReader, ModelCatalogUpdatedEvent, ModelCatalogProducer,
    ModelCatalogSnapshot, ModelCatalogStatus, ProviderModelCatalog, ProviderModelInfo,
    ModelFieldPatch, ModelSpec, OperationContext, OperationId, OperationIdIssuer,
    OperationReloader, OperationResult, ProviderDeclaration, ProviderOwner, Presentation, ProviderRegistry,
    RawSyntax, RawSyntaxEntry,
    SessionCloseOutcome,
    SessionCreateResult, TurnSubmitResult,
    SessionClosedEvent, SessionController, SessionCreatedEvent, SessionDeleteOutcome,
    SessionDeleteStatus, SessionDeletedEvent, SessionId, SessionMeta, SessionMetadataUpdatedEvent,
    SessionModelConfig, SessionModelPatch, SharedCommand, StatusBarItemProvider, StatusBarRegistry,
    StatusDisplayInput, StatusPaths, StatusValueDemand, StatusValueKind,
    StatusVariableDeclaration, StatusBarUpdatedEvent, StoreModelPatchOutcome, SubagentCompletedEvent, SubagentSpawnedEvent,
    SegmentedCandidate, TokenUsage, ToolCallCompletedEvent, ToolCallRequest, ToolCallResult,
    ToolFeedback, ToolCallStartedEvent, ToolOutputChunkEvent, ToolPresentation,
    ToolPresentationMode, ToolPresentationStatus, ToolPreview, ToolPreviewKind, ToolReference,
    ToolResultSegment,
    TurnCancelOutcome,
    TurnCompletedEvent,
    TurnCacheUsage, TurnCompletionStatus, TurnId, TurnInjectionStatus, TurnInjectionUpdatedEvent,
    TurnInterval, TurnMetricCount,
    TurnMetricsPage, TurnMetricsRecord,
    TurnMetricsTotals, TurnMetricsView, TurnStartedEvent, TurnRequestOutputMetrics,
    TurnStreamOutputMetrics, SystemInjectionCommittedEvent, UserInjectionCommittedEvent,
    InjectionRequest, InjectionRole, InjectionTarget, PendingInjection,
    SubagentMessage, SubagentSummary, SubagentView,
};
use rcode_protocol::{
    ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalPreviewContent,
    ApprovalUnavailable, FileApprovalPreview, FileOperation, ShellOperationKind, TextFormat,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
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

fn apply_metadata_patch(
    metadata: &mut BTreeMap<String, String>,
    patch: BTreeMap<String, Option<String>>,
) {
    for (key, value) in patch {
        match value {
            Some(value) => {
                metadata.insert(key, value);
            }
            None => {
                metadata.remove(&key);
            }
        }
    }
}

const DEFAULT_PRIMARY_MODEL: &str = "openai/gpt-4o-mini:default";

fn resolve_controller_model_patch(patch: SessionModelPatch) -> SessionModelPatch {
    SessionModelPatch {
        primary: match patch.primary {
            ModelFieldPatch::Clear => ModelFieldPatch::Set(
                ModelSpec::parse(DEFAULT_PRIMARY_MODEL).expect("default primary model spec parses"),
            ),
            other => other,
        },
        fallbacks: match patch.fallbacks {
            ModelFieldPatch::Clear => ModelFieldPatch::Set(Vec::new()),
            ModelFieldPatch::PrependReset(prefix) => ModelFieldPatch::Set(prefix),
            other => other,
        },
    }
}

fn apply_model_patch(
    metadata: &mut BTreeMap<String, String>,
    patch: SessionModelPatch,
) -> CoreResult<bool> {
    let mut changed = false;
    match patch.primary {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata.remove(session_metadata_keys::MODEL).is_some();
        }
        ModelFieldPatch::Set(model) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL)
                .is_some_and(|raw| {
                    ModelSpec::parse(raw).map_or(false, |current| current == model)
                });
            if !matches {
                metadata.insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(model) => {
            if !metadata.contains_key(session_metadata_keys::MODEL) {
                metadata.insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::Prepend(_) | ModelFieldPatch::PrependReset(_) | ModelFieldPatch::SetResolved(_) => return Err(CoreError::Config("invalid primary patch".to_string())),
    }
    match patch.fallbacks {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata
                .remove(session_metadata_keys::MODEL_FALLBACKS)
                .is_some();
        }
        ModelFieldPatch::Set(fallbacks) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .is_some_and(|raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| current == fallbacks)
                });
            if !matches {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&fallbacks),
                );
                changed = true;
            }
        }
        ModelFieldPatch::SetResolved(fallbacks) => {
            let primary = metadata.get(session_metadata_keys::MODEL)
                .map(|raw| ModelSpec::parse(raw)).transpose()?;
            let mut unique = Vec::new();
            for target in fallbacks {
                if primary.as_ref() != Some(&target) && !unique.contains(&target) {
                    unique.push(target);
                }
            }
            let value = ModelSpec::format_list(&unique);
            if metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&value) {
                metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value);
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(fallbacks) => {
            if !metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&fallbacks),
                );
                changed = true;
            }
        }
        ModelFieldPatch::Prepend(mut prefix) => {
            if let Some(raw) = metadata.get(session_metadata_keys::MODEL_FALLBACKS) {
                prefix.extend(ModelSpec::parse_list(raw)?);
            }
            let mut unique = Vec::new();
            for target in prefix {
                if !unique.contains(&target) { unique.push(target); }
            }
            let value = ModelSpec::format_list(&unique);
            if metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&value) {
                metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value);
                changed = true;
            }
        }
        ModelFieldPatch::PrependReset(_) => return Err(CoreError::Config("unresolved fallback reset".to_string())),
    }

    Ok(changed)
}

fn raw_daemon_document(section: Value) -> ConfigDocument {
    ConfigDocument::from_iter([(
        "frontend".to_string(),
        json!({"daemon": section}),
    )])
}

fn ensure_operation_id_issuer(scope: &Scope) {
    scope.get_or_init_service::<OperationIdIssuer, _>(|| Arc::new(OperationIdIssuer::new()));
}
async fn validate_daemon_startup(scope: &Scope) {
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
        .await
        .expect("trigger startup validation")
    {
        HookOutcome::Continue => {}
        HookOutcome::ShortCircuit => panic!(
            "valid daemon test configuration rejected: {}",
            payload
                .rejection_reason
                .map(|reason| reason.to_string())
                .unwrap_or_else(|| "no rejection reason".to_string())
        ),
    }
}

async fn initialize_daemon(extension: &FrontendDaemonExtension, scope: &Scope) {
    extension.init(scope).await.expect("init daemon");
    validate_daemon_startup(scope).await;
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    extension
        .post_init(scope)
        .await
        .expect("post-init daemon");
}

fn operation_result<T>(operation_id: OperationId, outcome: T) -> OperationResult<T> {
    OperationResult {
        operation_id,
        outcome,
    }
}

async fn complete_mock_operation(
    scope: &Scope,
    operation: OperationContext,
    kind: &str,
    status: ActivityStatus,
    session_id: Option<SessionId>,
) -> CoreResult<()> {
    if let Some(permit) = operation.take_completion() {
        scope
            .event_bus()
            .publish(
                &topics::ACTIVITY_COMPLETED,
                scope,
                "frontend_daemon_test",
                None,
                permit.into_event(kind.to_string(), status, session_id),
            )
            .await?;
    }
    Ok(())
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
    ensure_operation_id_issuer(scope);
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
/// exactly as core does after graceful drain (`CORE-API-02`, `CORE-ACC-12`, `DMN-API-05`).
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
            // Core cancels the root work token only after graceful drain.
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

#[derive(Default)]
struct TestConfirmationOrder {
    sequence: AtomicU64,
    preview_flush_completed: AtomicU64,
    confirmation_executed: AtomicU64,
}

impl TestConfirmationOrder {
    fn record_preview_flush(&self) {
        let sequence = self.sequence.fetch_add(1, Ordering::SeqCst) + 1;
        self.preview_flush_completed
            .store(sequence, Ordering::SeqCst);
    }

    fn record_confirmation_execution(&self) {
        let sequence = self.sequence.fetch_add(1, Ordering::SeqCst) + 1;
        self.confirmation_executed
            .store(sequence, Ordering::SeqCst);
    }
}
#[derive(Default)]
struct TestWriteGateState {
    armed: bool,
    blocked: bool,
    fail_flush: bool,
    track_flush: bool,
    waker: Option<std::task::Waker>,
}

struct TestWriteGate {
    state: Mutex<TestWriteGateState>,
    entered: Semaphore,
    order: Arc<TestConfirmationOrder>,
}

impl Default for TestWriteGate {
    fn default() -> Self {
        Self {
            state: Mutex::new(TestWriteGateState::default()),
            entered: Semaphore::new(0),
            order: Arc::new(TestConfirmationOrder::default()),
        }
    }
}

impl TestWriteGate {
    fn arm_next_write(&self) {
        self.arm(false, false);
    }

    fn arm_next_flush(&self) {
        self.arm(true, false);
    }

    fn fail_next_flush(&self) {
        self.arm(false, true);
    }

    fn arm(&self, track_flush: bool, fail_flush: bool) {
        let mut state = lock_or_recover(&self.state);
        assert!(!state.blocked, "a write or flush is already blocked");
        state.armed = true;
        state.fail_flush = fail_flush;
        state.track_flush = track_flush;
    }

    fn release(&self) {
        let waker = {
            let mut state = lock_or_recover(&self.state);
            state.blocked = false;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll(&self, context: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        let mut state = lock_or_recover(&self.state);
        if state.armed {
            state.armed = false;
            state.blocked = true;
            self.entered.add_permits(1);
        }
        if state.blocked {
            state.waker = Some(context.waker().clone());
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    }

    fn take_flush_failure(&self) -> bool {
        let mut state = lock_or_recover(&self.state);
        std::mem::take(&mut state.fail_flush)
    }

    fn record_preview_flush(&self) {
        let should_record = {
            let mut state = lock_or_recover(&self.state);
            std::mem::take(&mut state.track_flush)
        };
        if should_record {
            self.order.record_preview_flush();
        }
    }
}

struct TestGatedWriter<W> {
    inner: W,
    gate: Arc<TestWriteGate>,
}

impl<W> TestGatedWriter<W> {
    fn new(inner: W, gate: Arc<TestWriteGate>) -> Self {
        Self { inner, gate }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for TestGatedWriter<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.gate.poll(context).is_pending() {
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut this.inner).poll_write(context, buffer)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}
struct TestReadyNotificationWriter<W> {
    inner: W,
    gate: Arc<TestWriteGate>,
}

impl<W> TestReadyNotificationWriter<W> {
    fn new(inner: W, gate: Arc<TestWriteGate>) -> Self {
        Self { inner, gate }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for TestReadyNotificationWriter<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        let ready_method = b"command.confirmation_ready";
        if buffer
            .windows(ready_method.len())
            .any(|window| window == &ready_method[..])
            && this.gate.poll(context).is_pending()
        {
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut this.inner).poll_write(context, buffer)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}


struct TestFlushGatedWriter<W> {
    inner: W,
    gate: Arc<TestWriteGate>,
}

impl<W> TestFlushGatedWriter<W> {
    fn new(inner: W, gate: Arc<TestWriteGate>) -> Self {
        Self { inner, gate }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for TestFlushGatedWriter<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_write(context, buffer)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.gate.poll(context).is_pending() {
            return std::task::Poll::Pending;
        }
        if this.gate.take_flush_failure() {
            return std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "injected flush failure",
            )));
        }
        match std::pin::Pin::new(&mut this.inner).poll_flush(context) {
            std::task::Poll::Ready(Ok(())) => {
                this.gate.record_preview_flush();
                std::task::Poll::Ready(Ok(()))
            }
            result => result,
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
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
    ensure_operation_id_issuer(scope);
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, scope).await;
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


/// Starts one injected stdio-shaped connection.
async fn injected_stdio_client(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
) -> (
    DuplexJsonClient,
    tokio::task::JoinHandle<CoreResult<()>>,
) {
    ensure_operation_id_issuer(scope);
    let (client_stream, server_stream) = tokio::io::duplex(1 << 16);
    let (server_reader, server_writer) = tokio::io::split(server_stream);
    let inner = Arc::clone(&extension.inner);
    let setup_work = extension
        .inner
        .ingress()
        .try_admit()
        .expect("admit test connection");
    let serve_scope = scope.clone();
    let serve_task = spawn_gracefully(extension, scope, async move {
        crate::rpc::serve_connection(inner, serve_scope, server_reader, server_writer, setup_work)
            .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    (JsonClient::new(client_reader, client_writer), serve_task)
}


async fn gated_stdio_client(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
    gate: Arc<TestWriteGate>,
) -> (
    DuplexJsonClient,
    tokio::task::JoinHandle<CoreResult<()>>,
) {
    ensure_operation_id_issuer(scope);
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
            TestGatedWriter::new(server_writer, gate),
            setup_work,
        )
        .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    (JsonClient::new(client_reader, client_writer), serve_task)
}
async fn flush_gated_stdio_client(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
    gate: Arc<TestWriteGate>,
) -> (
    DuplexJsonClient,
    tokio::task::JoinHandle<CoreResult<()>>,
) {
    ensure_operation_id_issuer(scope);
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
            TestFlushGatedWriter::new(server_writer, gate),
            setup_work,
        )
        .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    (JsonClient::new(client_reader, client_writer), serve_task)
}
async fn ready_notification_gated_stdio_client(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
    gate: Arc<TestWriteGate>,
) -> (
    DuplexJsonClient,
    tokio::task::JoinHandle<CoreResult<()>>,
) {
    ensure_operation_id_issuer(scope);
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
            TestReadyNotificationWriter::new(server_writer, gate),
            setup_work,
        )
        .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    (JsonClient::new(client_reader, client_writer), serve_task)
}


// --- In-process mocks (CTR-INV-07: no sibling extension crates) ---

struct MockController {
    scope: Scope,
    next_id: AtomicU64,
    created: Mutex<Vec<SessionMeta>>,
    live_scopes: Mutex<BTreeMap<String, Scope>>,
    closed: Mutex<Vec<(String, String)>>,
    cancelled: Mutex<Vec<(String, Option<String>)>>,
    retried: Mutex<Vec<(String, String, String)>>,
    retry_rejection: Mutex<Option<CoreError>>,
    delete_call_count: AtomicU64,
    turn_fixture: Mutex<(usize, bool)>,
    submitted_images: Mutex<Vec<Vec<rcode_protocol::ImageInput>>>,
    turn_gate: Mutex<Option<(Arc<Semaphore>, Arc<Semaphore>)>>,
    turn_metrics: Mutex<(Option<TurnMetricsView>, Option<TurnMetricsView>)>,
    injection_targets: Mutex<Vec<InjectionTarget>>,
    injection_pending: Mutex<Vec<(InjectionTarget, PendingInjection)>>,
    injection_sequence: AtomicU64,
    injection_target_queries: Mutex<Vec<String>>,
    injection_action_calls: AtomicU64,
    main_roles: Mutex<Vec<AgentRoleInfo>>,
    role_queries: AtomicU64,
    create_trust_summary: Mutex<String>,
    submit_trust_summary: Mutex<Option<String>>,
}

impl MockController {
    fn new(scope: &Scope) -> Self {
        Self {
            scope: scope.clone(),
            next_id: AtomicU64::new(0),
            created: Mutex::new(Vec::new()),
            live_scopes: Mutex::new(BTreeMap::new()),
            closed: Mutex::new(Vec::new()),
            cancelled: Mutex::new(Vec::new()),
            retried: Mutex::new(Vec::new()),
            retry_rejection: Mutex::new(None),
            delete_call_count: AtomicU64::new(0),
            turn_fixture: Mutex::new((1, false)),
            submitted_images: Mutex::new(Vec::new()),
            turn_gate: Mutex::new(None),
            turn_metrics: Mutex::new((None, None)),
            injection_targets: Mutex::new(Vec::new()),
            injection_pending: Mutex::new(Vec::new()),
            injection_sequence: AtomicU64::new(0),
            injection_target_queries: Mutex::new(Vec::new()),
            injection_action_calls: AtomicU64::new(0),
            main_roles: Mutex::new(Vec::new()),
            role_queries: AtomicU64::new(0),
            create_trust_summary: Mutex::new("none".to_string()),
            submit_trust_summary: Mutex::new(None),
        }
    }

    fn set_main_roles(&self, roles: Vec<AgentRoleInfo>) {
        *lock_or_recover(&self.main_roles) = roles;
    }

    fn role_queries(&self) -> u64 {
        self.role_queries.load(Ordering::SeqCst)
    }

    fn sessions(&self) -> Vec<SessionMeta> {
        lock_or_recover(&self.created).clone()
    }

    fn cancellations(&self) -> Vec<(String, Option<String>)> {
        lock_or_recover(&self.cancelled).clone()
    }

    fn closed_sessions(&self) -> Vec<(String, String)> {
        lock_or_recover(&self.closed).clone()
    }
    fn retries(&self) -> Vec<(String, String, String)> {
        lock_or_recover(&self.retried).clone()
    }
    fn reject_next_retry(&self, error: CoreError) {
        *lock_or_recover(&self.retry_rejection) = Some(error);
    }
    fn delete_call_count(&self) -> u64 {
        self.delete_call_count.load(Ordering::SeqCst)
    }


    fn session_scope(&self, session_id: &SessionId) -> Option<Scope> {
        lock_or_recover(&self.live_scopes)
            .get(&session_id.0)
            .cloned()
    }

    fn replace_session_scope(&self, session_id: &SessionId) -> Scope {
        let replacement = self.scope.fork();
        lock_or_recover(&self.live_scopes)
            .insert(session_id.0.clone(), replacement.clone());
        replacement
    }
    fn set_live_session_scope(&self, session_id: &SessionId, scope: Scope) {
        lock_or_recover(&self.live_scopes)
            .insert(session_id.0.clone(), scope);
    }
    fn configure_turn_fixture(&self, chunks: usize, call_events: bool) {
        *lock_or_recover(&self.turn_fixture) = (chunks, call_events);
    }

    fn configure_turn_gate(&self, entered: Arc<Semaphore>, release: Arc<Semaphore>) {
        *lock_or_recover(&self.turn_gate) = Some((entered, release));
    }

    fn configure_turn_metrics(
        &self,
        root: Option<TurnMetricsView>,
        child: Option<TurnMetricsView>,
    ) {
        *lock_or_recover(&self.turn_metrics) = (root, child);
    }

    fn set_injection_targets(&self, targets: Vec<InjectionTarget>) {
        *lock_or_recover(&self.injection_targets) = targets;
    }

    fn injection_target_queries(&self) -> Vec<String> {
        lock_or_recover(&self.injection_target_queries).clone()
    }

    fn injection_action_calls(&self) -> u64 {
        self.injection_action_calls.load(Ordering::SeqCst)
    }

    fn injection_target_is_live(&self, target: &InjectionTarget) -> bool {
        self.session_scope(&target.session_id).is_some()
            && lock_or_recover(&self.injection_targets).contains(target)
    }

    fn push_injection(
        &self,
        target: &InjectionTarget,
        request: InjectionRequest,
        source_id: &str,
    ) -> PendingInjection {
        let sequence = self.injection_sequence.fetch_add(1, Ordering::SeqCst) + 1;
        let pending = PendingInjection {
            id: format!("injection-{sequence}"),
            sequence,
            role: request.role,
            content: request.content,
            timeout_ms: request.timeout_ms,
            created_at_ms: 1,
            source_id: source_id.to_string(),
        };
        lock_or_recover(&self.injection_pending)
            .push((target.clone(), pending.clone()));
        pending
    }

    async fn publish_injection_updated(
        &self,
        scope: &Scope,
        target: &InjectionTarget,
        id: Option<String>,
        source_id: Option<String>,
        status: TurnInjectionStatus,
    ) -> CoreResult<()> {
        scope
            .event_bus()
            .publish(
                &topics::TURN_INJECTION_UPDATED,
                scope,
                "frontend_daemon_test",
                None,
                TurnInjectionUpdatedEvent {
                    target: target.clone(),
                    id,
                    source_id,
                    status,
                },
            )
            .await?;
        Ok(())
    }

    fn ordered_pending_injections(&self, target: &InjectionTarget) -> Vec<PendingInjection> {
        let pending = lock_or_recover(&self.injection_pending);
        let mut entries: Vec<_> = pending
            .iter()
            .filter(|(entry_target, _)| entry_target == target)
            .map(|(_, entry)| entry.clone())
            .collect();
        entries.sort_by_key(|entry| {
            (
                match entry.role {
                    InjectionRole::System => 0u8,
                    InjectionRole::User => 1u8,
                },
                entry.sequence,
            )
        });
        entries
    }

    fn active_injection_scope(&self, target: &InjectionTarget) -> Scope {
        self.session_scope(&target.session_id)
            .unwrap_or_else(|| self.scope.clone())
    }

    fn active_meta(&self, session_id: &SessionId) -> Option<SessionMeta> {
        lock_or_recover(&self.created)
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned()
    }
}

#[async_trait::async_trait]
impl SessionController for MockController {
    fn available_main_roles(&self) -> Vec<AgentRoleInfo> {
        self.role_queries.fetch_add(1, Ordering::SeqCst);
        lock_or_recover(&self.main_roles).clone()
    }

    async fn create_session(
        &self,
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<PathBuf>,
        role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>> {
        if let Some(role) = role.as_deref() {
            let eligible = lock_or_recover(&self.main_roles)
                .iter()
                .any(|info| info.name.as_str() == role);
            if !eligible {
                return Err(CoreError::Config(
                    "unknown or ineligible main role".to_string(),
                ));
            }
        }
        let operation_id = operation.operation_id().clone();
        let mut extra = serde_json::Map::new();
        if let Some(role) = role.as_deref() {
            extra.insert(
                session_metadata_keys::SESSION_SETTINGS.to_string(),
                json!({ "agent_runtime.roles": { "name": role } }),
            );
        }
        if let Some(presets) = self.scope.config().raw_section("agent_runtime")
            .and_then(|section| section.get("model_presets")).cloned()
        {
            extra.entry(session_metadata_keys::SESSION_SETTINGS.to_string())
                .or_insert_with(|| json!({}))
                .as_object_mut().expect("session settings object")
                .insert("agent_runtime.model_presets".to_string(), presets);
        }
        let meta = SessionMeta {
            session_id: SessionId::new(format!(
                "session-{}",
                self.next_id.fetch_add(1, Ordering::SeqCst) + 1
            )),
            title,
            created_at_ms: 1,
            tags,
            metadata,
            directory,
            extra,
        };
        let session_scope = self.scope.fork();
        lock_or_recover(&self.created).push(meta.clone());
        lock_or_recover(&self.live_scopes)
            .insert(meta.session_id.0.clone(), session_scope.clone());
        session_scope
            .event_bus()
            .publish(
                &topics::SESSION_CREATED,
                &session_scope,
                "frontend_daemon_test",
                None,
                SessionCreatedEvent {
                    meta: meta.clone(),
                    scope_id: session_scope.id(),
                    operation_id: Some(operation_id.clone()),
                },
            )
            .await?;
        complete_mock_operation(
            &session_scope,
            operation,
            "session.create",
            ActivityStatus::Succeeded,
            Some(meta.session_id.clone()),
        )
        .await?;
        let workspace_trust_summary = lock_or_recover(&self.create_trust_summary).clone();
        Ok(operation_result(operation_id, SessionCreateResult {
            meta,
            workspace_trust_summary,
        }))
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let live = lock_or_recover(&self.live_scopes);
        Ok(lock_or_recover(&self.created)
            .iter()
            .filter(|meta| live.contains_key(&meta.session_id.0))
            .cloned()
            .collect())
    }

    fn live_status_paths(&self, session_id: &SessionId) -> Option<StatusPaths> {
        if !lock_or_recover(&self.live_scopes).contains_key(&session_id.0) {
            return None;
        }
        lock_or_recover(&self.created)
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .map(|meta| StatusPaths {
                scope_id: self.scope.id(),
                directory: meta.directory.clone(),
                workspace_root: None,
                base_directory: None,
            })
    }

    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions())
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        let Some(scope) = self.session_scope(session_id) else {
            return Ok(None);
        };
        let Some(meta) = self.active_meta(session_id) else {
            return Ok(None);
        };
        let role = meta.main_role().map(str::to_string);
        Ok(Some(LiveSessionStatus {
            scope_id: scope.id(),
            title: meta.title,
            role,
            created_at_ms: meta.created_at_ms,
            busy: false,
            turn_active: false,
            primary_model: SessionModelConfig::from_metadata(&meta.metadata)
                .ok()
                .and_then(|models| models.primary),
            background_busy_count: include_background_busy.then_some(0),
        }))
    }

    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        let meta = {
            let mut sessions = lock_or_recover(&self.created);
            match sessions
                .iter()
                .find(|meta| &meta.session_id == session_id)
                .cloned()
            {
                Some(meta) => meta,
                None => {
                    let meta = session_meta(&session_id.0);
                    sessions.push(meta.clone());
                    meta
                }
            }
        };
        let session_scope = self
            .session_scope(session_id)
            .unwrap_or_else(|| self.scope.fork());
        lock_or_recover(&self.live_scopes)
            .insert(session_id.0.clone(), session_scope.clone());
        complete_mock_operation(
            &session_scope,
            operation,
            "session.attach",
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(operation_id, meta))
    }

    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        let operation_id = operation.operation_id().clone();
        lock_or_recover(&self.closed).push((session_id.0.clone(), reason.clone()));
        let session_scope = lock_or_recover(&self.live_scopes).remove(&session_id.0);
        if let Some(scope) = &session_scope {
            if let Some(broker) = self.scope.service::<ApprovalBroker>() {
                broker.close_session(session_id);
            }
            scope
                .event_bus()
                .publish(
                    &topics::SESSION_CLOSED,
                    scope,
                    "frontend_daemon_test",
                    None,
                    rcode_protocol::SessionClosedEvent {
                        session_id: session_id.clone(),
                        reason,
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        let scope = session_scope.as_ref().unwrap_or(&self.scope);
        complete_mock_operation(
            scope,
            operation,
            "session.close",
            if session_scope.is_some() {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(
            operation_id,
            SessionCloseOutcome {
                closed: session_scope.is_some(),
            },
        ))
    }

    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        let operation_id = operation.operation_id().clone();
        self.delete_call_count.fetch_add(1, Ordering::SeqCst);
        let session_scope = lock_or_recover(&self.live_scopes).remove(&session_id.0);
        if let Some(scope) = &session_scope {
            if let Some(broker) = self.scope.service::<ApprovalBroker>() {
                broker.close_session(session_id);
            }
            scope
                .event_bus()
                .publish(
                    &topics::SESSION_CLOSED,
                    scope,
                    "frontend_daemon_test",
                    None,
                    rcode_protocol::SessionClosedEvent {
                        session_id: session_id.clone(),
                        reason: "delete".to_string(),
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        let deleted = {
            let mut sessions = lock_or_recover(&self.created);
            sessions
                .iter()
                .position(|meta| &meta.session_id == session_id)
                .map(|index| sessions.remove(index))
                .is_some()
        };
        let status = if deleted {
            self.scope
                .event_bus()
                .publish(
                    &topics::SESSION_DELETED,
                    &self.scope,
                    "frontend_daemon_test",
                    None,
                    SessionDeletedEvent {
                        session_id: session_id.clone(),
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
            SessionDeleteStatus::Deleted
        } else if session_scope.is_some() {
            SessionDeleteStatus::ClosedButNotDeleted
        } else {
            SessionDeleteStatus::NotFound
        };
        let scope = session_scope.as_ref().unwrap_or(&self.scope);
        complete_mock_operation(
            scope,
            operation,
            "session.delete",
            match status {
                SessionDeleteStatus::Deleted => ActivityStatus::Succeeded,
                SessionDeleteStatus::NotFound => ActivityStatus::NoOp,
                SessionDeleteStatus::ClosedButNotDeleted => ActivityStatus::Partial,
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(
            operation_id,
            SessionDeleteOutcome {
                session_id: session_id.clone(),
                status,
                was_live: session_scope.is_some(),
            },
        ))
    }

    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        let (meta, changed) = {
            let mut sessions = lock_or_recover(&self.created);
            let meta = sessions
                .iter_mut()
                .find(|meta| &meta.session_id == session_id)
                .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
            let original = meta.metadata.clone();
            apply_metadata_patch(&mut meta.metadata, metadata);
            (meta.clone(), meta.metadata != original)
        };
        let scope = self
            .session_scope(session_id)
            .unwrap_or_else(|| self.scope.clone());
        if changed {
            scope
                .event_bus()
                .publish(
                    &topics::SESSION_METADATA_UPDATED,
                    &scope,
                    "frontend_daemon_test",
                    None,
                    SessionMetadataUpdatedEvent {
                        meta: meta.clone(),
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        complete_mock_operation(
            &scope,
            operation,
            "session.update_model",
            if changed {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(operation_id, meta))
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let operation_id = operation.operation_id().clone();
        let (meta, changed) = {
            let mut sessions = lock_or_recover(&self.created);
            let meta = sessions
                .iter_mut()
                .find(|meta| &meta.session_id == session_id)
                .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
            let changed =
                apply_model_patch(&mut meta.metadata, resolve_controller_model_patch(patch))?;
            (meta.clone(), changed)
        };
        let scope = self
            .session_scope(session_id)
            .unwrap_or_else(|| self.scope.clone());
        if changed {
            scope
                .event_bus()
                .publish(
                    &topics::SESSION_METADATA_UPDATED,
                    &scope,
                    "frontend_daemon_test",
                    None,
                    SessionMetadataUpdatedEvent {
                        meta: meta.clone(),
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        complete_mock_operation(
            &scope,
            operation,
            "session.update_model",
            if changed {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(
            operation_id,
            StoreModelPatchOutcome { meta, changed },
        ))
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        let operation_id = operation.operation_id().clone();
        lock_or_recover(&self.cancelled)
            .push((session_id.0.clone(), turn_id.map(|id| id.0.clone())));
        let scope = self
            .session_scope(session_id)
            .unwrap_or_else(|| self.scope.clone());
        complete_mock_operation(
            &scope,
            operation,
            "turn.cancel",
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(
            operation_id,
            TurnCancelOutcome { accepted: true },
        ))
    }

    async fn list_injection_targets(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<InjectionTarget>> {
        lock_or_recover(&self.injection_target_queries).push(session_id.0.clone());
        if self.session_scope(session_id).is_none() {
            return Ok(Vec::new());
        }
        Ok(lock_or_recover(&self.injection_targets)
            .iter()
            .filter(|target| &target.session_id == session_id)
            .cloned()
            .collect())
    }

    async fn enqueue_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        request: InjectionRequest,
    ) -> CoreResult<OperationResult<PendingInjection>> {
        self.injection_action_calls.fetch_add(1, Ordering::SeqCst);
        let operation_id = operation.operation_id().clone();
        let scope = self.active_injection_scope(target);
        let source_id = operation.source().to_string();
        let outcome: CoreResult<PendingInjection> = async {
            if !self.injection_target_is_live(target) {
                return Err(CoreError::Config("injection target is closed".to_string()));
            }
            if request.content.trim().is_empty() {
                return Err(CoreError::Config("injection content is blank".to_string()));
            }
            let pending = self.push_injection(target, request, &source_id);
            self.publish_injection_updated(
                &scope,
                target,
                Some(pending.id.clone()),
                Some(pending.source_id.clone()),
                TurnInjectionStatus::Queued,
            )
            .await?;
            Ok(pending)
        }
        .await;
        complete_mock_operation(
            &scope,
            operation,
            "injection.enqueue",
            if outcome.is_ok() {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::Failed
            },
            Some(target.session_id.clone()),
        )
        .await?;
        outcome.map(|pending| operation_result(operation_id, pending))
    }

    async fn enqueue_injections(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        requests: Vec<InjectionRequest>,
    ) -> CoreResult<OperationResult<Vec<PendingInjection>>> {
        self.injection_action_calls.fetch_add(1, Ordering::SeqCst);
        let operation_id = operation.operation_id().clone();
        let scope = self.active_injection_scope(target);
        let source_id = operation.source().to_string();
        let outcome: CoreResult<Vec<PendingInjection>> = async {
            if !self.injection_target_is_live(target) {
                return Err(CoreError::Config("injection target is closed".to_string()));
            }
            if requests.is_empty()
                || requests
                    .iter()
                    .any(|request| request.content.trim().is_empty())
            {
                return Err(CoreError::Config("invalid injection batch".to_string()));
            }
            let pending: Vec<_> = requests
                .into_iter()
                .map(|request| self.push_injection(target, request, &source_id))
                .collect();
            for entry in &pending {
                self.publish_injection_updated(
                    &scope,
                    target,
                    Some(entry.id.clone()),
                    Some(entry.source_id.clone()),
                    TurnInjectionStatus::Queued,
                )
                .await?;
            }
            Ok(pending)
        }
        .await;
        complete_mock_operation(
            &scope,
            operation,
            "injection.enqueue_batch",
            if outcome.is_ok() {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::Failed
            },
            Some(target.session_id.clone()),
        )
        .await?;
        outcome.map(|pending| operation_result(operation_id, pending))
    }

    async fn list_injections(
        &self,
        target: &InjectionTarget,
    ) -> CoreResult<Vec<PendingInjection>> {
        if !self.injection_target_is_live(target) {
            return Err(CoreError::Config("injection target is closed".to_string()));
        }
        Ok(self.ordered_pending_injections(target))
    }

    async fn pop_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        role: InjectionRole,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        self.injection_action_calls.fetch_add(1, Ordering::SeqCst);
        let operation_id = operation.operation_id().clone();
        let scope = self.active_injection_scope(target);
        let outcome: CoreResult<Option<PendingInjection>> = async {
            if !self.injection_target_is_live(target) {
                return Err(CoreError::Config("injection target is closed".to_string()));
            }
            let removed = {
                let mut pending = lock_or_recover(&self.injection_pending);
                let index = pending.iter().rposition(|(entry_target, entry)| {
                    entry_target == target && entry.role == role
                });
                index.map(|index| pending.remove(index).1)
            };
            if let Some(entry) = &removed {
                self.publish_injection_updated(
                    &scope,
                    target,
                    Some(entry.id.clone()),
                    Some(entry.source_id.clone()),
                    TurnInjectionStatus::Removed,
                )
                .await?;
            }
            Ok(removed)
        }
        .await;
        complete_mock_operation(
            &scope,
            operation,
            "injection.pop",
            match &outcome {
                Ok(None) => ActivityStatus::NoOp,
                Ok(Some(_)) => ActivityStatus::Succeeded,
                Err(_) => ActivityStatus::Failed,
            },
            Some(target.session_id.clone()),
        )
        .await?;
        outcome.map(|outcome| operation_result(operation_id, outcome))
    }

    async fn remove_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        id: &str,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        self.injection_action_calls.fetch_add(1, Ordering::SeqCst);
        let operation_id = operation.operation_id().clone();
        let scope = self.active_injection_scope(target);
        let outcome: CoreResult<Option<PendingInjection>> = async {
            if !self.injection_target_is_live(target) {
                return Err(CoreError::Config("injection target is closed".to_string()));
            }
            let removed = {
                let mut pending = lock_or_recover(&self.injection_pending);
                let index = pending.iter().position(|(entry_target, entry)| {
                    entry_target == target && entry.id == id
                });
                index.map(|index| pending.remove(index).1)
            };
            if let Some(entry) = &removed {
                self.publish_injection_updated(
                    &scope,
                    target,
                    Some(entry.id.clone()),
                    Some(entry.source_id.clone()),
                    TurnInjectionStatus::Removed,
                )
                .await?;
            }
            Ok(removed)
        }
        .await;
        complete_mock_operation(
            &scope,
            operation,
            "injection.remove",
            match &outcome {
                Ok(None) => ActivityStatus::NoOp,
                Ok(Some(_)) => ActivityStatus::Succeeded,
                Err(_) => ActivityStatus::Failed,
            },
            Some(target.session_id.clone()),
        )
        .await?;
        outcome.map(|outcome| operation_result(operation_id, outcome))
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        _input: String,
        images: Vec<rcode_protocol::ImageInput>,
        _source_frontend: String,
        _admission: Option<Arc<dyn rcode_protocol::TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        let session_scope = self
            .session_scope(session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        lock_or_recover(&self.submitted_images).push(images);
        let turn_gate = lock_or_recover(&self.turn_gate).clone();
        if let Some((entered, release)) = turn_gate {
            entered.add_permits(1);
            release.acquire().await.expect("turn gate open").forget();
        }
        let operation_id = operation.operation_id().clone();
        let (chunks, call_events) = *lock_or_recover(&self.turn_fixture);
        let (root_metrics, child_metrics) = lock_or_recover(&self.turn_metrics).clone();
        let completed = publish_mock_turn_events(
            &session_scope,
            session_id,
            &turn_id,
            &operation_id,
            chunks,
            call_events,
            root_metrics,
            child_metrics,
        )
        .await?;
        complete_mock_operation(
            &session_scope,
            operation,
            "turn.submit",
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        let workspace_trust_summary = lock_or_recover(&self.submit_trust_summary).clone();
        Ok(operation_result(operation_id, TurnSubmitResult {
            turn: completed,
            workspace_trust_summary,
        }))
    }

    async fn retry_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        lock_or_recover(&self.retried).push((
            session_id.0.clone(),
            turn_id.0.clone(),
            source_frontend,
        ));
        let session_scope = self.session_scope(session_id);
        let rejection = lock_or_recover(&self.retry_rejection).take();
        if let Some(error) = rejection {
            let scope = session_scope.as_ref().unwrap_or(&self.scope);
            complete_mock_operation(
                scope,
                operation,
                "turn.submit",
                ActivityStatus::Failed,
                Some(session_id.clone()),
            )
            .await?;
            return Err(error);
        }
        let session_scope = session_scope
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let operation_id = operation.operation_id().clone();
        let (chunks, call_events) = *lock_or_recover(&self.turn_fixture);
        let (root_metrics, child_metrics) = lock_or_recover(&self.turn_metrics).clone();
        let completed = publish_mock_turn_events(
            &session_scope,
            session_id,
            &turn_id,
            &operation_id,
            chunks,
            call_events,
            root_metrics,
            child_metrics,
        )
        .await?;
        complete_mock_operation(
            &session_scope,
            operation,
            "turn.submit",
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        Ok(operation_result(operation_id, completed))
    }
}

struct SessionContextCommand {
    spec: CommandSpec,
    calls: Arc<AtomicU64>,
    contexts: Arc<Mutex<Vec<Option<(String, bool)>>>>,
    controller: Arc<MockController>,
}

#[async_trait::async_trait]
impl SharedCommand for SessionContextCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if invocation
            .arguments
            .iter()
            .any(|argument| argument.name == "target")
        {
            CommandKind::Action
        } else {
            CommandKind::Query
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        lock_or_recover(&self.contexts).push(operation.as_ref().map(|operation| {
            (
                operation.operation_id().as_str().to_string(),
                operation.is_completion_owner(),
            )
        }));
        let args = invocation
            .arguments
            .iter()
            .map(|argument| argument.value.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let mut extra = serde_json::Map::new();
        if let Some(session_id) = &context.session_id {
            extra.insert("deleted_session_id".to_string(), session_id.0.clone().into());
        }
        let output = CommandOutput {
            content: format!(
                "context={}; args={args}",
                context
                    .session_id
                    .as_ref()
                    .map(|session_id| session_id.0.as_str())
                    .unwrap_or_default(),
            ),
            is_error: false,
            extra,
            presentation: None,
        };
        if let Some(operation) = operation {
            let owner_scope = context
                .session_id
                .as_ref()
                .and_then(|session_id| self.controller.session_scope(session_id))
                .unwrap_or_else(|| scope.clone());
            complete_mock_operation(
                &owner_scope,
                operation,
                "test.action",
                ActivityStatus::Succeeded,
                context.session_id.clone(),
            )
            .await?;
        }
        Ok(output)
    }
}

struct FixtureConfirmation;

struct CallerFixtureCommand {
    spec: CommandSpec,
    candidate: String,
    calls: Arc<Mutex<Vec<String>>>,
    operation_ids: Arc<Mutex<Vec<String>>>,
    confirmation_order: Option<Arc<TestConfirmationOrder>>,
    preview_executed: Option<Arc<Semaphore>>,
}

impl CallerFixtureCommand {
    fn new(
        name: &str,
        alias: &str,
        candidate: &str,
        calls: Arc<Mutex<Vec<String>>>,
        operation_ids: Arc<Mutex<Vec<String>>>,
    ) -> Self {
        let actions = [
            "popup",
            "message",
            "mutate",
            "preview",
            "preview-empty",
            "confirm",
        ];
        let mut alternatives: Vec<CommandAlternative> = actions
            .into_iter()
            .map(|action| CommandAlternative {
                arguments: vec![CommandArgSpec {
                    name: "action".to_string(),
                    syntax_label: None,
                    kind: CommandArgKind::Literal {
                        value: action.to_string(),
                        description: format!("Run the {action} caller fixture action"),
                    },
                    cardinality: CommandArgCardinality::Required,
                    candidate_source: None,
                    raw_syntax: None,
                }],
                options: Vec::new(),
                input_policy: None,
            })
            .collect();
        alternatives.push(CommandAlternative {
            arguments: vec![CommandArgSpec {
                name: "action".to_string(),
                syntax_label: None,
                kind: CommandArgKind::Token,
                cardinality: CommandArgCardinality::Required,
                candidate_source: Some(CommandCandidateSource::Context {
                    key: "caller.items".to_string(),
                }),
                raw_syntax: None,
            }],
            options: Vec::new(),
            input_policy: None,
        });
        Self {
            spec: CommandSpec {
                name: name.to_string(),
                aliases: vec![alias.to_string()],
                summary: "private caller-bound fixture".to_string(),
                grammar: CommandGrammar { alternatives },
                input_policy: Default::default(),
            },
            candidate: candidate.to_string(),
            calls,
            operation_ids,
            confirmation_order: None,
            preview_executed: None,
        }
    }

    fn with_confirmation_order(mut self, order: Arc<TestConfirmationOrder>) -> Self {
        self.confirmation_order = Some(order);
        self
    }
    fn with_preview_execution_signal(mut self, signal: Arc<Semaphore>) -> Self {
        self.preview_executed = Some(signal);
        self
    }


    fn admitted_result(
        &self,
        scope: &Scope,
        output: CommandOutput,
    ) -> CoreResult<CallerCommandResult> {
        let operation_id = scope
            .service::<OperationIdIssuer>()
            .expect("test operation ID issuer")
            .issue()?;
        lock_or_recover(&self.operation_ids).push(operation_id.as_str().to_string());
        Ok(CallerCommandResult {
            operation_id: Some(operation_id),
            output,
        })
    }
}

#[async_trait::async_trait]
impl CallerCommand for CallerFixtureCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn input_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        vec![CommandInputSource {
            key: "caller.items",
            candidates: vec![SegmentedCandidate {
                value: self.candidate.clone(),
                boundaries: Vec::new(),
                label: self.candidate.clone(),
                description: "A caller-specific fixture value".to_string(),
            }],
            list_separator: None,
        }]
    }

    fn confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation {
        match invocation.arguments.first().map(|argument| argument.value.as_str()) {
            Some("preview" | "preview-empty") => CommandConfirmation::Preview,
            Some("confirm") => CommandConfirmation::Confirm,
            _ => CommandConfirmation::None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        let action = invocation
            .arguments
            .first()
            .expect("fixture action argument")
            .value
            .as_str();
        if action == "confirm" {
            if let Some(order) = &self.confirmation_order {
                order.record_confirmation_execution();
            }
        }

        lock_or_recover(&self.calls).push(action.to_string());
        match action {
            "popup" => Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(Presentation::popup("popup-safe"), false),
            }),
            "message" => Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(Presentation::message("message-safe"), false),
            }),
            "mutate" => self.admitted_result(
                scope,
                CommandOutput::presented(Presentation::message("mutation-receipt"), false),
            ),
            "preview" => {
                caller.set_confirmation(FixtureConfirmation);
                if let Some(signal) = &self.preview_executed {
                    signal.add_permits(1);
                }

                Ok(CallerCommandResult {
                    operation_id: None,
                    output: CommandOutput::presented(
                        Presentation::popup("confirmation-preview"),
                        false,
                    ),
                })
            }
            "preview-empty" => Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(
                    Presentation::popup("confirmation-preview-empty"),
                    false,
                ),
            }),
            "confirm" => {
                if caller.take_confirmation::<FixtureConfirmation>().is_some() {
                    self.admitted_result(
                        scope,
                        CommandOutput::presented(
                            Presentation::message("confirmation-receipt"),
                            false,
                        ),
                    )
                } else {
                    Ok(CallerCommandResult {
                        operation_id: None,
                        output: CommandOutput::presented(
                            Presentation::message("No confirmation is pending."),
                            true,
                        ),
                    })
                }
            }
            _ => Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(
                    Presentation::message(format!("selected={action}")),
                    false,
                ),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedCallerOperation {
    operation_id: Option<String>,
    source_id: Option<String>,
    completion_owner: bool,
}

struct CallerReloadFixtureCommand {
    scope: Scope,
    spec: CommandSpec,
    calls: Arc<Mutex<Vec<String>>>,
    operations: Arc<Mutex<Vec<ObservedCallerOperation>>>,
}

impl CallerReloadFixtureCommand {
    fn new(
        scope: &Scope,
        calls: Arc<Mutex<Vec<String>>>,
        operations: Arc<Mutex<Vec<ObservedCallerOperation>>>,
    ) -> Self {
        let actions = ["plain", "reload", "reload-fail", "reload-handler-error"];
        let alternatives = actions
            .into_iter()
            .map(|action| CommandAlternative {
                arguments: vec![CommandArgSpec {
                    name: "action".to_string(),
                    syntax_label: None,
                    kind: CommandArgKind::Literal {
                        value: action.to_string(),
                        description: format!("Run the {action} caller reload fixture action"),
                    },
                    cardinality: CommandArgCardinality::Required,
                    candidate_source: None,
                    raw_syntax: None,
                }],
                options: Vec::new(),
                input_policy: None,
            })
            .collect();
        Self {
            scope: scope.clone(),
            spec: CommandSpec {
                name: "/probe-reload".to_string(),
                aliases: Vec::new(),
                summary: "private caller reload fixture".to_string(),
                grammar: CommandGrammar { alternatives },
                input_policy: Default::default(),
            },
            calls,
            operations,
        }
    }

    fn action(invocation: &CommandInvocation) -> &str {
        invocation
            .arguments
            .first()
            .expect("caller reload fixture action argument")
            .value
            .as_str()
    }
}

#[async_trait::async_trait]
impl CallerCommand for CallerReloadFixtureCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn terminal(&self, invocation: &CommandInvocation) -> CommandTerminal {
        match Self::action(invocation) {
            "reload" | "reload-fail" | "reload-handler-error" => CommandTerminal::Reload,
            _ => CommandTerminal::None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        let action = Self::action(invocation).to_string();
        lock_or_recover(&self.calls).push(action.clone());
        lock_or_recover(&self.operations).push(ObservedCallerOperation {
            operation_id: operation
                .as_ref()
                .map(|operation| operation.operation_id().as_str().to_string()),
            source_id: operation
                .as_ref()
                .map(|operation| operation.source().to_string()),
            completion_owner: operation
                .as_ref()
                .is_some_and(|operation| operation.is_completion_owner()),
        });
        match action.as_str() {
            "plain" => Ok(CallerCommandResult {
                operation_id: None,
                output: CommandOutput::presented(Presentation::message("plain-safe"), false),
            }),
            "reload" | "reload-fail" | "reload-handler-error" => {
                let operation = operation.ok_or_else(|| {
                    CoreError::Config("caller reload requires a root operation context".to_string())
                })?;
                let operation_id = operation.operation_id().clone();
                let (status, output) = if action == "reload" {
                    (
                        ActivityStatus::Succeeded,
                        CommandOutput::presented(Presentation::message("reload-safe"), false),
                    )
                } else {
                    (
                        ActivityStatus::Failed,
                        CommandOutput::presented(Presentation::message("Reload failed."), true),
                    )
                };
                complete_mock_operation(&self.scope, operation, "config.reload", status, None).await?;
                if action == "reload-handler-error" {
                    Err(CoreError::Config(
                        "simulated caller reload handler error".to_string(),
                    ))
                } else {
                    Ok(CallerCommandResult {
                        operation_id: Some(operation_id),
                        output,
                    })
                }
            }
            _ => Err(CoreError::Config(
                "unexpected caller reload fixture action".to_string(),
            )),
        }
    }
}

struct RpcRawSyntaxCommand {
    spec: CommandSpec,
}

impl RpcRawSyntaxCommand {
    fn new() -> Self {
        Self {
            spec: CommandSpec {
                name: "/probe-raw".to_string(),
                aliases: Vec::new(),
                summary: "raw syntax completion fixture".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![
                            CommandArgSpec {
                                name: "path".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::Token,
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: Some(CommandCandidateSource::Context {
                                    key: "test.paths".to_string(),
                                }),
                                raw_syntax: None,
                            },
                            CommandArgSpec {
                                name: "value".to_string(),
                                syntax_label: Some("raw value".to_string()),
                                kind: CommandArgKind::RawRemainder,
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: Some(CommandRawSyntaxSpec {
                                    source_key: "test.values".to_string(),
                                    key_argument: "path".to_string(),
                                }),
                            },
                        ],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: Default::default(),
            },
        }
    }
}

#[async_trait::async_trait]
impl CallerCommand for RpcRawSyntaxCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn input_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        vec![CommandInputSource {
            key: "test.paths",
            candidates: vec![SegmentedCandidate {
                value: "theme.color".to_string(),
                boundaries: Vec::new(),
                label: "theme.color".to_string(),
                description: "A raw syntax fixture path".to_string(),
            }],
            list_separator: None,
        }]
    }

    async fn raw_syntax_sources(&self, _scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        vec![CommandRawSyntaxSource {
            key: "test.values",
            entries: vec![RawSyntaxEntry {
                key: "theme.color".to_string(),
                syntax: RawSyntax::String,
                configured_keys: Vec::new(),
            }],
        }]
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput::presented(Presentation::message("raw-safe"), false),
        })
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

struct InputStatusProvider<F> {
    declaration: StatusVariableDeclaration,
    value: F,
}

impl<F> StatusBarItemProvider for InputStatusProvider<F>
where
    F: Fn(&StatusDisplayInput<'_>) -> Option<String> + Send + Sync,
{
    fn declaration(&self) -> StatusVariableDeclaration {
        self.declaration
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        (self.value)(input)
    }
}

fn status_declaration(
    key: &'static str,
    kind: StatusValueKind,
    demand: StatusValueDemand,
) -> StatusVariableDeclaration {
    StatusVariableDeclaration {
        key,
        description: "test status provider",
        kind,
        demand,
    }
}

fn register_status_provider<F>(
    scope: &Scope,
    key: &'static str,
    kind: StatusValueKind,
    demand: StatusValueDemand,
    value: F,
) where
    F: Fn(&StatusDisplayInput<'_>) -> Option<String> + Send + Sync + 'static,
{
    let registry = scope.get_or_init_service(|| Arc::new(StatusBarRegistry::default()));
    registry
        .register(Arc::new(InputStatusProvider {
            declaration: status_declaration(key, kind, demand),
            value,
        }))
        .expect("register status provider");
}

fn register_standard_status_providers(scope: &Scope) {
    register_status_provider(
        scope,
        "session",
        StatusValueKind::Text,
        StatusValueDemand {
            session_metadata: true,
            ..Default::default()
        },
        |input| {
            let session_id = input.session_id?;
            let title = input
                .title
                .and_then(|title| rcode_protocol::safe_status_title(title, std::iter::once(session_id)));
            Some(
                title
                    .map(|title| title.into_owned())
                    .unwrap_or_else(|| "session".to_string()),
            )
        },
    );
    register_status_provider(
        scope,
        "role",
        StatusValueKind::Text,
        StatusValueDemand {
            session_metadata: true,
            ..Default::default()
        },
        |input| Some(input.role.unwrap_or_default().to_string()),
    );
    register_status_provider(
        scope,
        "busy",
        StatusValueKind::Text,
        StatusValueDemand {
            session_activity: true,
            ..Default::default()
        },
        |input| input.busy.map(|busy| busy.to_string()),
    );
    register_status_provider(
        scope,
        "turn_status",
        StatusValueKind::Text,
        StatusValueDemand {
            session_activity: true,
            ..Default::default()
        },
        |input| {
            input.session_id?;
            if input.busy == Some(true) || input.turn_active == Some(true) {
                Some("turn running".to_string())
            } else if input.busy == Some(false) && input.turn_active == Some(false) {
                Some(String::new())
            } else {
                None
            }
        },
    );
    register_status_provider(
        scope,
        "session_state",
        StatusValueKind::Text,
        StatusValueDemand {
            session_metadata: true,
            session_activity: true,
            ..Default::default()
        },
        |input| {
            if input.session_id.is_none() {
                return Some("unknown".to_string());
            }
            if input.busy == Some(true) || input.turn_active == Some(true) {
                Some("busy".to_string())
            } else if input.created_at_ms.is_some()
                && input.busy == Some(false)
                && input.turn_active == Some(false)
            {
                Some("idle".to_string())
            } else {
                Some("unknown".to_string())
            }
        },
    );
    register_status_provider(
        scope,
        "model",
        StatusValueKind::Text,
        StatusValueDemand {
            primary_model: true,
            ..Default::default()
        },
        |input| input.primary_model.map(|model| model.to_string()),
    );
    register_status_provider(
        scope,
        "background_busy_count",
        StatusValueKind::Count,
        StatusValueDemand {
            background_busy_count: true,
            ..Default::default()
        },
        |input| input.background_busy_count.map(|count| count.to_string()),
    );
    register_status_provider(
        scope,
        "live_session_count",
        StatusValueKind::Count,
        StatusValueDemand {
            live_session_count: true,
            ..Default::default()
        },
        |input| input.live_session_count.map(|count| count.to_string()),
    );
    register_status_provider(
        scope,
        "recorded_root_turns",
        StatusValueKind::Count,
        StatusValueDemand {
            turn_metrics_summary: true,
            ..Default::default()
        },
        |input| input.summary.map(|summary| summary.root_turns.to_string()),
    );
    register_status_provider(
        scope,
        "cache_rate",
        StatusValueKind::Ratio,
        StatusValueDemand {
            turn_metrics_summary: true,
            ..Default::default()
        },
        |input| {
            let summary = input.summary?;
            let usage = summary.totals.cache_usage?;
            if usage.input_tokens == 0 || usage.cache_read_input_tokens > usage.input_tokens {
                return None;
            }
            Some(format!(
                "{}",
                usage.cache_read_input_tokens as f64 / usage.input_tokens as f64
            ))
        },
    );
    register_status_provider(
        scope,
        "context_used_tokens",
        StatusValueKind::Count,
        StatusValueDemand {
            context: true,
            ..Default::default()
        },
        |input| {
            input
                .context
                .and_then(|context| context.used_tokens)
                .map(|tokens| tokens.to_string())
        },
    );
    register_status_provider(
        scope,
        "config_version",
        StatusValueKind::Count,
        StatusValueDemand {
            config_version: true,
            ..Default::default()
        },
        |input| input.config_version.map(|version| version.to_string()),
    );
}


struct MockReloader {
    scope: Scope,
    calls: AtomicU64,
}

impl MockReloader {
    fn new(scope: &Scope) -> Self {
        Self {
            scope: scope.clone(),
            calls: AtomicU64::new(0),
        }
    }
}

#[async_trait::async_trait]
impl OperationReloader for MockReloader {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> CoreResult<OperationResult<ConfigReloadOutcome>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let operation_id = operation.operation_id().clone();
        let outcome = ConfigReloadOutcome {
            status: ConfigReloadStatus::Applied,
            version: 11,
            pending_paths: Vec::new(),
        };
        complete_mock_operation(
            &self.scope,
            operation,
            "config.reload",
            ActivityStatus::Succeeded,
            None,
        )
        .await?;
        Ok(operation_result(operation_id, outcome))
    }
}

async fn publish_mock_turn_events(
    scope: &Scope,
    session_id: &SessionId,
    turn_id: &TurnId,
    operation_id: &OperationId,
    chunks_per_turn: usize,
    include_call_events: bool,
    turn_metrics: Option<TurnMetricsView>,
    subagent_metrics: Option<TurnMetricsView>,
) -> CoreResult<TurnCompletedEvent> {
    macro_rules! publish {
        ($at:expr, $topic:expr, $payload:expr) => {
            $at.event_bus()
                .publish(
                    $topic,
                    $at,
                    "frontend_daemon_test",
                    None,
                    $payload,
                )
                .await?
        };
    }

    let agent_id = AgentId::new(format!("agent-{}", session_id.0));
    publish!(
        scope,
        &topics::SESSION_TURN_STARTED,
        TurnStartedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            config_version: 1,
            operation_id: Some(operation_id.clone()),
        }
    );
    for index in 0..chunks_per_turn {
        publish!(
            scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                llm_call_id: if include_call_events && index == 0 {
                    Some(1)
                } else {
                    None
                },
                turn_id: turn_id.clone(),
                delta: format!("delta-{index}-{}", session_id.0),
            }
        );
    }
    let child_scope = scope.fork();
    let child_agent_id = AgentId::new(format!("subagent-{}", session_id.0));
    let child_turn_id = TurnId::new(format!("child-{}", turn_id.0));
    if include_call_events {
        publish!(
            &child_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                llm_call_id: Some(1),
                turn_id: child_turn_id.clone(),
                delta: format!("child-delta-{}", session_id.0),
            }
        );
        for (llm_call_id, content) in [
            (Some(1), "accepted-streamed-message"),
            (Some(2), "accepted-nonstream-message"),
            (None, "synthetic-only-message"),
        ] {
            publish!(
                scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session_id.clone(),
                    agent_id: agent_id.clone(),
                    turn_id: turn_id.clone(),
                    llm_call_id,
                    message: DialogMessage::assistant(content, Vec::new(), 0),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                }
            );
        }
        publish!(
            &child_scope,
            &topics::LLM_RESPONSE_COMPLETED,
            LlmResponseCompletedEvent {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                turn_id: child_turn_id,
                llm_call_id: Some(1),
                message: DialogMessage::assistant("accepted-child-message", Vec::new(), 0),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage::default(),
            }
        );
    }

    let call_id = format!("call-{}", turn_id.0);
    publish!(
        scope,
        &topics::TOOL_CALL_STARTED,
        ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            call: ToolCallRequest {
                id: call_id.clone(),
                name: "echo".to_string(),
                arguments: serde_json::Map::new(),
            },
        }
    );
    publish!(
        scope,
        &topics::TOOL_CALL_OUTPUT_CHUNK,
        ToolOutputChunkEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            call_id: call_id.clone(),
            stream: "stdout".to_string(),
            chunk: format!("tool-out-{}", session_id.0),
        }
    );
    publish!(
        scope,
        &topics::TOOL_CALL_COMPLETED,
        ToolCallCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            result: ToolCallResult {
                call_id,
                name: "echo".to_string(),
                output: format!("tool-{}", session_id.0),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            duration_ms: 1,
            feedback: ToolFeedback::Standard,
        }
    );
    publish!(
        scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: agent_id.clone(),
            child_agent_id: child_agent_id.clone(),
            depth: 1,
            context_mode: ContextMode::Isolated,
            task_summary: "probe".to_string(),
            operation_id: Some(operation_id.clone()),
        }
    );
    publish!(
        &child_scope,
        &topics::AGENT_SUBAGENT_COMPLETED,
        SubagentCompletedEvent {
            session_id: session_id.clone(),
            parent_agent_id: agent_id.clone(),
            child_agent_id,
            status: TurnCompletionStatus::Completed,
            output: "done".to_string(),
            total_usage: TokenUsage::default(),
            turn_metrics: subagent_metrics,
            operation_id: Some(operation_id.clone()),
        }
    );
    let completed = TurnCompletedEvent {
        session_id: session_id.clone(),
        agent_id,
        turn_id: turn_id.clone(),
        status: TurnCompletionStatus::Completed,
        final_content: Some(format!("final-{}", session_id.0)),
        error: None,
        total_usage: TokenUsage {
            input_tokens: 3,
            output_tokens: 4,
            ..TokenUsage::default()
        },
        turn_metrics,
        operation_id: Some(operation_id.clone()),
    };
    publish!(
        scope,
        &topics::SESSION_TURN_COMPLETED,
        completed.clone()
    );
    Ok(completed)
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
    async fn read_confirmation_ready(&mut self, request_id: u64) -> Value {
        let notification = self.read_next_frame().await;
        assert_confirmation_ready(&notification, request_id);
        notification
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
    async fn read_remaining_frames(&mut self) -> Vec<Value> {
        let mut frames = Vec::new();
        loop {
            match tokio::time::timeout(Duration::from_secs(5), self.read_frame()).await {
                Ok(Ok(Some(frame))) => frames.push(frame),
                Ok(Ok(None)) | Ok(Err(_)) => return frames,
                Err(_) => panic!("daemon connection did not close"),
            }
        }
    }


    async fn health(&mut self) -> Value {
        let id = self.send_request("health", json!({})).await;
        self.read_until_response(id).await.0
    }

    async fn create_session_with_response(
        &mut self,
        title: &str,
    ) -> (String, Value, Vec<Value>) {
        let id = self
            .send_request(
                "session.create",
                json!({ "title": title, "metadata": { "client": title } }),
            )
            .await;
        let (response, notifications) = self.read_until_response(id).await;
        assert_operation_envelope(&response);
        let session_id = response["result"]["outcome"]["meta"]["session_id"]
            .as_str()
            .expect("session id in create response")
            .to_string();
        (session_id, response, notifications)
    }

    async fn create_session(&mut self, title: &str) -> String {
        self.create_session_with_response(title).await.0
    }

    async fn subscribe_session_events(
        &mut self,
        session_id: &str,
        events: &[&str],
    ) -> (Value, Vec<Value>) {
        let id = self
            .send_request(
                "events.subscribe",
                json!({ "session_id": session_id, "events": events }),
            )
            .await;
        self.read_until_response(id).await
    }

    async fn subscribe_global_events(&mut self, events: &[&str]) -> (Value, Vec<Value>) {
        let id = self
            .send_request(
                "events.subscribe",
                json!({ "global": true, "events": events }),
            )
            .await;
        self.read_until_response(id).await
    }

    async fn unsubscribe_session_events(
        &mut self,
        session_id: &str,
        events: &[&str],
    ) -> (Value, Vec<Value>) {
        let id = self
            .send_request(
                "events.unsubscribe",
                json!({ "session_id": session_id, "events": events }),
            )
            .await;
        self.read_until_response(id).await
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

    async fn retry_turn(&mut self, session_id: &str) -> (Value, Vec<Value>) {
        let id = self
            .send_request("turn.retry", json!({ "session_id": session_id }))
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
        let method = notification["method"].as_str().expect("notification method");
        methods.insert(method.to_string());
        if method == "activity.completed" {
            assert!(notification["params"].get("session_id").is_none());
            continue;
        }
        assert_eq!(
            notification_session(notification),
            Some(expected_session),
            "notification leaked another session: {notification}"
        );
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
    assert!(methods.contains("session.turn.started"));
    assert!(methods.contains("session.turn.completed"));
    assert!(methods.contains("tool.event"), "tool.event stream missing");
    assert!(
        methods.contains("subagent.event"),
        "subagent.event stream missing"
    );
    assert!(notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("tool.event")
            && notification["params"]["topic"].as_str() == Some("tool.call.started")
    }));
    assert!(notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("tool.event")
            && notification["params"]["topic"].as_str() == Some("tool.call.completed")
    }));
    assert!(!notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("tool.event")
            && notification["params"]["topic"].as_str() == Some("tool.call.output_chunk")
    }));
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
        directory: None,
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

fn assert_notification_header(notification: &Value, method: &str) {
    assert_eq!(notification["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(notification["method"].as_str(), Some(method));
    assert!(notification.get("id").is_none());
}
fn assert_confirmation_ready(notification: &Value, request_id: u64) {
    assert_notification_header(notification, "command.confirmation_ready");
    let params = notification["params"]
        .as_object()
        .expect("confirmation readiness params object");
    assert_eq!(params.len(), 1);
    assert_eq!(params.get("request_id"), Some(&json!(request_id)));
}


fn assert_session_notification(notification: &Value, method: &str, session_id: &str) {
    assert_notification_header(notification, method);
    let params = notification["params"]
        .as_object()
        .expect("session event params object");
    assert_eq!(params["session_id"].as_str(), Some(session_id));
    assert!(params.len() == 1 || params.len() == 2);
    if let Some(operation_id) = params.get("operation_id") {
        assert!(operation_id.as_str().is_some());
    }
}

fn assert_correlated_session_notification(
    notification: &Value,
    method: &str,
    session_id: &str,
    operation_id: &str,
) {
    assert_session_notification(notification, method, session_id);
    assert_eq!(notification["params"]["operation_id"].as_str(), Some(operation_id));
}

fn turn_completed_outcome(response: &Value) -> TurnCompletedEvent {
    serde_json::from_value(response["result"]["outcome"]["turn"].clone())
        .expect("typed turn completion outcome")
}

fn retry_completed_outcome(response: &Value) -> TurnCompletedEvent {
    serde_json::from_value(response["result"]["outcome"].clone())
        .expect("typed retry completion outcome")
}

fn expected_turn_started_event(completed: &TurnCompletedEvent) -> TurnStartedEvent {
    TurnStartedEvent {
        session_id: completed.session_id.clone(),
        agent_id: completed.agent_id.clone(),
        turn_id: completed.turn_id.clone(),
        config_version: 1,
        operation_id: completed.operation_id.clone(),
    }
}

fn assert_turn_started_notification(notification: &Value, expected: &TurnStartedEvent) {
    assert_notification_header(notification, "session.turn.started");
    let params = notification["params"].clone();
    let event: TurnStartedEvent =
        serde_json::from_value(params.clone()).expect("typed turn.started params");
    assert_eq!(&event, expected);
    assert_eq!(
        params,
        serde_json::to_value(expected).expect("serialize expected turn.started event")
    );
}

fn assert_correlated_turn_started_notification(
    notification: &Value,
    expected: &TurnStartedEvent,
    operation_id: &str,
) {
    assert_turn_started_notification(notification, expected);
    assert_eq!(notification["params"]["operation_id"], json!(operation_id));
}

fn assert_turn_completed_notification(notification: &Value, expected: &TurnCompletedEvent) {
    assert_notification_header(notification, "session.turn.completed");
    let params = notification["params"].clone();
    let event: TurnCompletedEvent =
        serde_json::from_value(params.clone()).expect("typed turn.completed params");
    assert_eq!(&event, expected);
    assert_eq!(
        params,
        serde_json::to_value(expected).expect("serialize expected turn.completed event")
    );
}

fn assert_correlated_turn_completed_notification(
    notification: &Value,
    expected: &TurnCompletedEvent,
    operation_id: &str,
) {
    assert_turn_completed_notification(notification, expected);
    assert_eq!(notification["params"]["operation_id"], json!(operation_id));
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
    assert!(notification.get("id").is_none());
    assert_eq!(
        notification["params"],
        json!({ "session_id": session_id, "key": key }),
        "status.updated always serializes its optional fields"
    );
}

fn assert_operation_envelope(response: &Value) -> &str {
    let result = response["result"]
        .as_object()
        .expect("business action result envelope");
    assert_eq!(result.len(), 2);
    let operation_id = result["operation_id"]
        .as_str()
        .expect("opaque operation id");
    assert!(!operation_id.is_empty());
    assert!(result.contains_key("outcome"));
    operation_id
}

fn assert_no_ansi(value: &Value, context: &str) {
    let encoded = value.to_string();
    assert!(
        !encoded.contains('\u{1b}')
            && !encoded.contains("\\u001b")
            && !encoded.contains("\\u001B"),
        "{context} must not contain ANSI escape bytes: {encoded}"
    );
}

fn assert_fixed_error(response: &Value, code: i64, message: &str) {
    assert_eq!(response["error"]["code"], json!(code));
    assert_eq!(response["error"]["message"], json!(message));
    assert!(
        response["error"].get("data").is_none(),
        "pre-admission and query errors have no operation correlation"
    );
}


// --- DMN-ACC-01 / DMN-EXC-04: two concurrent clients, ephemeral TCP endpoint ---

#[tokio::test]
async fn tcp_ephemeral_endpoint_isolates_explicit_session_streams() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    controller.configure_turn_fixture(2, true);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");

    let extension = Arc::new(FrontendDaemonExtension::new());
    assert_eq!(extension.bound_endpoint(), None);
    extension.init(&scope).await.expect("init daemon");
    assert_eq!(extension.bound_endpoint(), None);
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    extension
        .post_init(&scope)
        .await
        .expect("post-init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_ne!(addr.port(), 0, "ephemeral port must be resolved in post_init");

    let run_task = spawn_run(&extension, &scope);
    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    let (alpha_session, alpha_create, alpha_create_notes) =
        alpha.create_session_with_response("alpha").await;
    let (beta_session, beta_create, beta_create_notes) =
        beta.create_session_with_response("beta").await;
    let alpha_create_operation = assert_operation_envelope(&alpha_create).to_string();
    let beta_create_operation = assert_operation_envelope(&beta_create).to_string();
    assert_ne!(alpha_create_operation, beta_create_operation);
    assert!(alpha_create_notes.is_empty(), "create does not enroll its caller");
    assert!(beta_create_notes.is_empty(), "create does not enroll its caller");
    assert_ne!(alpha_session, beta_session);
    assert_eq!(controller.sessions().len(), 2);

    let selected_events = [
        "activity.completed",
        "session.turn.completed",
        "session.turn.started",
        "subagent.event",
        "tool.event",
        "turn.call.completed",
        "turn.chunk",
    ];
    let (alpha_subscribe, alpha_subscribe_notes) = alpha
        .subscribe_session_events(&alpha_session, &selected_events)
        .await;
    let (beta_subscribe, beta_subscribe_notes) = beta
        .subscribe_session_events(&beta_session, &selected_events)
        .await;
    assert_eq!(
        alpha_subscribe["result"]["scope"],
        json!({ "session_id": alpha_session })
    );
    assert_eq!(
        beta_subscribe["result"]["scope"],
        json!({ "session_id": beta_session })
    );
    assert_eq!(
        alpha_subscribe["result"]["events"],
        json!(selected_events)
    );
    assert_eq!(
        beta_subscribe["result"]["events"],
        json!(selected_events)
    );
    assert!(alpha_subscribe_notes.is_empty());
    assert!(beta_subscribe_notes.is_empty());

    let ((alpha_response, mut alpha_notifications), (beta_response, mut beta_notifications)) =
        tokio::join!(
            alpha.submit_turn(&alpha_session, "alpha input"),
            beta.submit_turn(&beta_session, "beta input"),
        );
    let alpha_operation = assert_operation_envelope(&alpha_response).to_string();
    let beta_operation = assert_operation_envelope(&beta_response).to_string();
    assert_ne!(alpha_operation, beta_operation);
    let alpha_completed = turn_completed_outcome(&alpha_response);
    let beta_completed = turn_completed_outcome(&beta_response);
    assert_eq!(
        alpha_response["result"]["outcome"]["turn"]["operation_id"],
        json!(alpha_operation)
    );
    assert_eq!(
        beta_response["result"]["outcome"]["turn"]["operation_id"],
        json!(beta_operation)
    );
    assert_eq!(
        alpha_response["result"]["outcome"]["turn"]["session_id"].as_str(),
        Some(alpha_session.as_str())
    );
    assert_eq!(
        alpha_response["result"]["outcome"]["turn"]["status"].as_str(),
        Some("completed")
    );
    assert_eq!(
        alpha_response["result"]["outcome"]["turn"]["final_content"].as_str(),
        Some(format!("final-{alpha_session}").as_str())
    );
    assert_eq!(
        beta_response["result"]["outcome"]["turn"]["session_id"].as_str(),
        Some(beta_session.as_str())
    );

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain observer queues");
    while alpha_notifications.len() < 13 {
        alpha_notifications.push(alpha.read_next_frame().await);
    }
    while beta_notifications.len() < 13 {
        beta_notifications.push(beta.read_next_frame().await);
    }
    assert_isolated_stream(&alpha_notifications, &alpha_session, &beta_session);
    assert_isolated_stream(&beta_notifications, &beta_session, &alpha_session);
    assert_call_identity_notifications(&alpha_notifications, &alpha_session);
    assert_call_identity_notifications(&beta_notifications, &beta_session);
    let alpha_terminal = find_session_notification(
        &alpha_notifications,
        "session.turn.completed",
        &alpha_session,
    )
    .expect("terminal event is explicitly subscribed");
    assert_correlated_turn_completed_notification(alpha_terminal, &alpha_completed, &alpha_operation);
    let alpha_started = find_session_notification(
        &alpha_notifications,
        "session.turn.started",
        &alpha_session,
    )
    .expect("correlated started event is explicitly subscribed");
    assert_correlated_turn_started_notification(
        alpha_started,
        &expected_turn_started_event(&alpha_completed),
        &alpha_operation,
    );
    let beta_terminal = find_session_notification(
        &beta_notifications,
        "session.turn.completed",
        &beta_session,
    )
    .expect("beta terminal event is explicitly subscribed");
    assert_correlated_turn_completed_notification(beta_terminal, &beta_completed, &beta_operation);
    let beta_started = find_session_notification(
        &beta_notifications,
        "session.turn.started",
        &beta_session,
    )
    .expect("beta started event is explicitly subscribed");
    assert_correlated_turn_started_notification(
        beta_started,
        &expected_turn_started_event(&beta_completed),
        &beta_operation,
    );
    let alpha_activity = alpha_notifications
        .iter()
        .find(|notification| notification["method"].as_str() == Some("activity.completed"))
        .expect("session-scoped activity event is explicitly subscribed");
    assert_eq!(alpha_activity["params"]["operation_id"], json!(alpha_operation));
    assert_eq!(alpha_activity["params"]["kind"], json!("turn.submit"));
    assert_eq!(alpha_activity["params"]["status"], json!("succeeded"));
    assert!(alpha_activity["params"].get("session_id").is_none());

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "TCP listener must be closed after shutdown"
    );
}

// --- DMN-ACC-01 / DMN-API-03: stdio transport over injected streams ---

#[tokio::test]
async fn stdio_ndjson_rpc_methods_return_typed_operation_outcomes() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_connections: 2,
        max_frame_bytes: 8 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    controller.configure_turn_fixture(1, false);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let reloader = Arc::new(MockReloader::new(&scope));
    scope
        .register_service::<dyn OperationReloader>(reloader.clone())
        .expect("register operation reloader");
    scope
        .register_service::<dyn MetricsReader>(Arc::new(MockMetrics {
            snapshot: AgentMetrics {
                total_turns: 5,
                ..AgentMetrics::default()
            },
        }))
        .expect("register metrics reader");

    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    assert_eq!(extension.bound_endpoint(), Some(BoundEndpoint::Stdio));
    let run_task = spawn_run(&extension, &scope);
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

    let health = client.health().await;
    assert_eq!(health["result"]["status"].as_str(), Some("ok"));
    assert_eq!(health["result"]["config_version"], 1);
    assert_eq!(health["result"]["metrics"]["total_turns"], 5);

    let (session_id, create, create_notifications) =
        client.create_session_with_response("stdio").await;
    let create_operation = assert_operation_envelope(&create).to_string();
    assert!(create_notifications.is_empty());
    let list_id = client.send_request("session.list", json!({})).await;
    let (list, _) = client.read_until_response(list_id).await;
    let listed = list["result"].as_array().expect("session list array");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["session_id"].as_str(), Some(session_id.as_str()));

    let (subscribe, _) = client
        .subscribe_session_events(
            &session_id,
            &[
                "activity.completed",
                "session.turn.completed",
                "session.turn.started",
            ],
        )
        .await;
    assert_eq!(subscribe["result"]["scope"], json!({ "session_id": session_id }));

    let (turn, mut turn_notifications) = client.submit_turn(&session_id, "stdio input").await;
    let turn_operation = assert_operation_envelope(&turn).to_string();
    assert_ne!(create_operation, turn_operation);
    let completed = turn_completed_outcome(&turn);
    assert_eq!(
        turn["result"]["outcome"]["turn"]["operation_id"],
        json!(turn_operation)
    );
    assert_eq!(
        turn["result"]["outcome"]["turn"]["status"].as_str(),
        Some("completed")
    );
    assert_eq!(
        turn["result"]["outcome"]["turn"]["session_id"].as_str(),
        Some(session_id.as_str()),
        "turn.submit must use the supplied session_id verbatim"
    );
    let rpc_turn = turn["result"]["outcome"]["turn"]["turn_id"]
        .as_str()
        .expect("turn completion must carry the generated turn_id");
    generated_turn_uuid(&TurnId::new(rpc_turn));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain turn notifications");
    while turn_notifications.len() < 3 {
        turn_notifications.push(client.read_next_frame().await);
    }
    let terminal = find_session_notification(
        &turn_notifications,
        "session.turn.completed",
        &session_id,
    )
    .expect("turn terminal event has an explicit subscription");
    assert_correlated_turn_completed_notification(terminal, &completed, &turn_operation);
    let started = find_session_notification(
        &turn_notifications,
        "session.turn.started",
        &session_id,
    )
    .expect("turn started event has an explicit subscription");
    assert_correlated_turn_started_notification(
        started,
        &expected_turn_started_event(&completed),
        &turn_operation,
    );

    let cancel_id = client
        .send_request(
            "turn.cancel",
            json!({ "session_id": session_id.as_str(), "turn_id": "turn-x" }),
        )
        .await;
    let (cancel, _) = client.read_until_response(cancel_id).await;
    let cancel_operation = assert_operation_envelope(&cancel).to_string();
    assert_eq!(cancel["result"]["outcome"], json!({ "accepted": true }));
    assert_ne!(turn_operation, cancel_operation);

    let close_id = client
        .send_request(
            "session.close",
            json!({ "session_id": session_id.as_str(), "reason": "bye" }),
        )
        .await;
    let (close, close_notifications) = client.read_until_response(close_id).await;
    let close_operation = assert_operation_envelope(&close).to_string();
    assert_eq!(close["result"]["outcome"], json!({ "closed": true }));
    assert!(close_notifications.iter().all(|notification| {
        notification["method"].as_str() != Some("session.deleted")
    }));

    let (global_subscribe, _) = client
        .subscribe_global_events(&["activity.completed"])
        .await;
    assert_eq!(global_subscribe["result"]["scope"], json!({ "global": true }));
    let reload_id = client.send_request("config.reload", json!({})).await;
    let (reload, _) = client.read_until_response(reload_id).await;
    let reload_operation = assert_operation_envelope(&reload).to_string();
    assert_eq!(reload["result"]["outcome"]["status"].as_str(), Some("Applied"));
    assert_eq!(reload["result"]["outcome"]["version"], json!(11));
    assert_eq!(reload["result"]["outcome"]["pending_paths"], json!([]));
    assert_ne!(close_operation, reload_operation);

    let unknown_id = client.send_request("does.not_exist", json!({})).await;
    let (unknown, _) = client.read_until_response(unknown_id).await;
    assert_fixed_error(&unknown, -32601, "Method not found");

    let invalid_id = client
        .send_request("turn.submit", json!({ "session_id": session_id.as_str() }))
        .await;
    let (invalid, _) = client.read_until_response(invalid_id).await;
    assert_fixed_error(&invalid, -32602, "Invalid params");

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
    finish_run(run_task).await.expect("graceful daemon shutdown");
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

#[tokio::test]
async fn approval_rpc_owns_live_requests_and_closes_on_disconnect() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;
    let (mut foreign, foreign_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    for alias in [
        "shell.approval.subscribe",
        "shell.approval.list",
        "shell.approval.respond",
        "shell.approval.unsubscribe",
    ] {
        let id = owner.send_request(alias, json!({"session_id":session})).await;
        let (response, _) = owner.read_until_response(id).await;
        assert_fixed_error(&response, -32601, "Method not found");
    }
    let unknown = owner.send_request("approval.subscribe", json!({"session_id":"missing"})).await;
    assert!(owner.read_until_response(unknown).await.0.get("error").is_some());
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());
    let duplicate = foreign.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(foreign.read_until_response(duplicate).await.0.get("error").is_some());

    let command = "  printf '%s\\n' \"$HOME\" &&\n    echo \"\\u{1b}[31m你好\\u{1b}[0m\"  ";
    let shell_type = "bash";
    let description = "print greeting";
    let operation = ApprovalOperation::Shell {
        kind: ShellOperationKind::External,
        target: "example".into(),
        args: vec!["argument".into()],
        cwd: PathBuf::from("/tmp"),
        command: command.to_string(),
        shell_type: shell_type.to_string(),
    };
    let request = || broker.request(
        SessionId::new(&session), AgentId::new("child"), TurnId::new("turn"),
        "call".into(), description, operation.clone(),
    );
    let decision = request();
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let first = &listed["result"][0];
    assert_eq!(first["session_id"], json!(session));
    assert_eq!(first["agent_id"], "child");
    assert_eq!(first["turn_id"], "turn");
    assert_eq!(first["call_id"], "call");
    assert_eq!(first["description"], json!(description));
    assert_eq!(first["operation"], json!({
        "type": "shell",
        "kind": "external",
        "target": "example",
        "args": ["argument"],
        "cwd": PathBuf::from("/tmp"),
        "command": command,
        "shell_type": shell_type,
    }));
    assert!(first.get("kind").is_none());
    assert!(first.get("target").is_none());
    assert!(first.get("args").is_none());
    assert!(first.get("cwd").is_none());
    assert!(first.get("command").is_none());
    assert!(first.get("shell_type").is_none());
    let request_id = first["request_id"].as_str().unwrap().to_owned();
    let foreign_response = foreign.send_request("approval.respond", json!({"request_id":request_id,"allow":true})).await;
    assert!(foreign.read_until_response(foreign_response).await.0.get("error").is_some());
    for invalid in [
        json!({"request_id":request_id,"allow":true,"what_to_do_instead":"no"}),
        json!({"request_id":request_id,"allow":false,"what_to_do_instead":"  "}),
        json!({"request_id":request_id,"allow":"yes"}),
        json!({"request_id":request_id,"allow":false,"what_to_do_instead":null}),
    ] {
        let id = owner.send_request("approval.respond", invalid).await;
        assert!(owner.read_until_response(id).await.0.get("error").is_some());
    }
    let deny = owner.send_request("approval.respond", json!({
        "request_id":request_id,"allow":false,"what_to_do_instead":"Use a safer command"
    })).await;
    let (deny_response, _) = owner.read_until_response(deny).await;
    assert_eq!(deny_response["result"], json!({}));
    assert_eq!(decision.await, ApprovalDecision::Deny(Some("Use a safer command".into())));
    let stale = owner.send_request("approval.respond", json!({"request_id":request_id,"allow":true})).await;
    assert!(owner.read_until_response(stale).await.0.get("error").is_some());
    let allowed = request();
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let allow_id = listed["result"][0]["request_id"].as_str().unwrap();
    assert_eq!(listed["result"][0]["operation"]["command"], json!(command));
    assert_eq!(listed["result"][0]["operation"]["shell_type"], json!(shell_type));
    assert_eq!(listed["result"][0]["description"], json!(description));
    let allow = owner.send_request("approval.respond", json!({"request_id":allow_id,"allow":true})).await;
    let (allow_response, _) = owner.read_until_response(allow).await;
    assert_eq!(allow_response["result"], json!({}));
    assert_eq!(allowed.await, ApprovalDecision::Allow);
    let denied_without_advice = request();
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let deny_id = listed["result"][0]["request_id"].as_str().unwrap();
    let deny = owner.send_request("approval.respond", json!({"request_id":deny_id,"allow":false})).await;
    let (deny_response, _) = owner.read_until_response(deny).await;
    assert_eq!(deny_response["result"], json!({}));
    assert_eq!(denied_without_advice.await, ApprovalDecision::Deny(None));

    let virtual_decision = broker.request(
        SessionId::new(&session), AgentId::new("child"), TurnId::new("turn"),
        "virtual-call".into(), "move virtual file",
        ApprovalOperation::VirtualFile {
            action: FileOperation::Edit,
            path: "notes://source\u{1b}[2J".into(),
            destination: Some("notes://destination".into()),
        },
    );
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    assert_eq!(listed["result"][0]["operation"], json!({
        "type": "virtual_file", "action": "edit",
        "path": "notes://source\u{1b}[2J", "destination": "notes://destination"
    }));
    let virtual_id = listed["result"][0]["request_id"].as_str().unwrap();
    let foreign_reply = foreign.send_request("approval.respond", json!({"request_id":virtual_id,"allow":true})).await;
    assert!(foreign.read_until_response(foreign_reply).await.0.get("error").is_some());
    let allow = owner.send_request("approval.respond", json!({"request_id":virtual_id,"allow":true})).await;
    assert_eq!(owner.read_until_response(allow).await.0["result"], json!({}));
    assert_eq!(virtual_decision.await, ApprovalDecision::Allow);


    let pending = request();
    drop(owner);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::Disconnected)
    );
    let subscribe = foreign.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(foreign.read_until_response(subscribe).await.0.get("result").is_some());
    let pending = request();
    let unsubscribe = foreign.send_request("approval.unsubscribe", json!({"session_id":session})).await;
    assert!(foreign.read_until_response(unsubscribe).await.0.get("result").is_some());
    assert_eq!(
        pending.await,
        ApprovalDecision::Unavailable(ApprovalUnavailable::Unsubscribed)
    );
    let subscribe = foreign.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(foreign.read_until_response(subscribe).await.0.get("result").is_some());
    let pending = request();
    let close = foreign.send_request("session.close", json!({"session_id":session})).await;
    assert!(foreign.read_until_response(close).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
    );
    let subscribe = foreign.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(foreign.read_until_response(subscribe).await.0.get("error").is_some());
    let create = foreign.send_request("session.create", json!({})).await;
    let (created, _) = foreign.read_until_response(create).await;
    let other = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap();
    let subscribe = foreign.send_request("approval.subscribe", json!({"session_id":other})).await;
    assert!(foreign.read_until_response(subscribe).await.0.get("result").is_some());
    let pending_shutdown = broker.request(
        SessionId::new(other), AgentId::new("agent"), TurnId::new("turn"),
        "call".into(), description, operation.clone(),
    );
    scope.request_shutdown();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending_shutdown).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::Disconnected)
    );
    finish_run(owner_task).await.expect("owner connection shutdown");
    finish_run(foreign_task).await.expect("foreign connection shutdown");
}

#[tokio::test]
async fn approval_rpc_queues_mixed_file_and_shell_requests_in_order() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());

    let shell_operation = || ApprovalOperation::Shell {
        kind: ShellOperationKind::Builtin,
        target: "printf".into(),
        args: vec!["%s".into(), "hello".into()],
        cwd: PathBuf::from("/workspace"),
        command: "printf '%s' hello".into(),
        shell_type: "bash".into(),
    };
    let session_id = SessionId::new(&session);
    let mut shell_first = Box::pin(broker.request(
        session_id.clone(), AgentId::new("session-1.agent-0"), TurnId::new("turn-shell"),
        "call-shell".into(), "run printf", shell_operation(),
    ));
    let mut file_read = Box::pin(broker.request(
        session_id.clone(), AgentId::new("child"), TurnId::new("turn-file"),
        "call-read".into(), "read notes", ApprovalOperation::File {
            action: FileOperation::Read,
            workspace_root: PathBuf::from("/workspace"),
            path: PathBuf::from("notes.txt"),
            resolved_path: PathBuf::from("/workspace/notes.txt"),
            destination: None,
            resolved_destination: None,
        },
    ));
    let mut shell_second = Box::pin(broker.request(
        session_id.clone(), AgentId::new("child"), TurnId::new("turn-shell-2"),
        "call-shell-2".into(), "run printf again", shell_operation(),
    ));
    let mut file_edit = Box::pin(broker.request(
        session_id.clone(), AgentId::new("child"), TurnId::new("turn-edit"),
        "call-edit".into(), "rename draft", ApprovalOperation::File {
            action: FileOperation::Edit,
            workspace_root: PathBuf::from("/workspace"),
            path: PathBuf::from("draft.txt"),
            resolved_path: PathBuf::from("/workspace/draft.txt"),
            destination: Some(PathBuf::from("final.txt")),
            resolved_destination: Some(PathBuf::from("/workspace/final.txt")),
        },
    ));
    assert_pending_once(shell_first.as_mut());
    assert_pending_once(file_read.as_mut());
    assert_pending_once(shell_second.as_mut());
    assert_pending_once(file_edit.as_mut());

    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let items = listed["result"].as_array().expect("approval list result");
    assert_eq!(items.len(), 4);
    assert_eq!(items[0]["call_id"], "call-shell");
    assert_eq!(items[1]["call_id"], "call-read");
    assert_eq!(items[2]["call_id"], "call-shell-2");
    assert_eq!(items[3]["call_id"], "call-edit");
    assert_eq!(items[0]["operation"], json!({
        "type": "shell",
        "kind": "builtin",
        "target": "printf",
        "args": ["%s", "hello"],
        "cwd": "/workspace",
        "command": "printf '%s' hello",
        "shell_type": "bash",
    }));
    assert_eq!(items[1]["operation"], json!({
        "type": "file",
        "action": "read",
        "workspace_root": "/workspace",
        "path": "notes.txt",
        "resolved_path": "/workspace/notes.txt",
    }));
    assert!(items[1]["operation"].get("destination").is_none());
    assert!(items[1]["operation"].get("resolved_destination").is_none());
    assert!(items[1].get("action").is_none());
    assert!(items[1].get("path").is_none());
    assert_eq!(items[2]["operation"]["type"], "shell");
    assert_eq!(items[3]["operation"], json!({
        "type": "file",
        "action": "edit",
        "workspace_root": "/workspace",
        "path": "draft.txt",
        "resolved_path": "/workspace/draft.txt",
        "destination": "final.txt",
        "resolved_destination": "/workspace/final.txt",
    }));

    let read_id = items[1]["request_id"].as_str().unwrap().to_owned();
    for invalid in [
        json!({"request_id":read_id,"allow":true,"what_to_do_instead":"no"}),
        json!({"request_id":read_id,"allow":false,"what_to_do_instead":"  "}),
    ] {
        let id = owner.send_request("approval.respond", invalid).await;
        assert!(owner.read_until_response(id).await.0.get("error").is_some());
    }
    let allow_read = owner.send_request("approval.respond", json!({"request_id":read_id,"allow":true})).await;
    let (allow_read_response, _) = owner.read_until_response(allow_read).await;
    assert_eq!(allow_read_response["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), file_read.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );
    assert_pending_once(shell_first.as_mut());
    assert_pending_once(shell_second.as_mut());
    assert_pending_once(file_edit.as_mut());
    let stale_read = owner.send_request("approval.respond", json!({"request_id":read_id,"allow":true})).await;
    assert!(owner.read_until_response(stale_read).await.0.get("error").is_some());

    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let remaining = listed["result"].as_array().expect("remaining approvals");
    assert_eq!(remaining.len(), 3);
    assert_eq!(remaining[0]["call_id"], "call-shell");
    assert_eq!(remaining[1]["call_id"], "call-shell-2");
    assert_eq!(remaining[2]["call_id"], "call-edit");

    let edit_id = remaining[2]["request_id"].as_str().unwrap().to_owned();
    let deny_edit = owner.send_request("approval.respond", json!({
        "request_id":edit_id,"allow":false,"what_to_do_instead":"Keep the draft name"
    })).await;
    let (deny_edit_response, _) = owner.read_until_response(deny_edit).await;
    assert_eq!(deny_edit_response["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), file_edit.as_mut()).await.unwrap(),
        ApprovalDecision::Deny(Some("Keep the draft name".into()))
    );

    let first_id = remaining[0]["request_id"].as_str().unwrap().to_owned();
    let second_id = remaining[1]["request_id"].as_str().unwrap().to_owned();
    let allow_first = owner.send_request("approval.respond", json!({"request_id":first_id,"allow":true})).await;
    assert!(owner.read_until_response(allow_first).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), shell_first.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );
    assert_pending_once(shell_second.as_mut());
    let deny_second = owner.send_request("approval.respond", json!({"request_id":second_id,"allow":false})).await;
    assert!(owner.read_until_response(deny_second).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), shell_second.as_mut()).await.unwrap(),
        ApprovalDecision::Deny(None)
    );
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    assert_eq!(listed["result"], json!([]));

    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
}

#[tokio::test]
async fn approval_rpc_routes_mixed_queues_per_connection() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut alpha, alpha_task) = injected_stdio_client(&extension, &scope).await;
    let (mut beta, beta_task) = injected_stdio_client(&extension, &scope).await;

    let create_a = alpha.send_request("session.create", json!({})).await;
    let (created_a, _) = alpha.read_until_response(create_a).await;
    let session_a = created_a["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let create_b = beta.send_request("session.create", json!({})).await;
    let (created_b, _) = beta.read_until_response(create_b).await;
    let session_b = created_b["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let subscribe_a = alpha.send_request("approval.subscribe", json!({"session_id":session_a})).await;
    assert!(alpha.read_until_response(subscribe_a).await.0.get("result").is_some());
    let subscribe_b = beta.send_request("approval.subscribe", json!({"session_id":session_b})).await;
    assert!(beta.read_until_response(subscribe_b).await.0.get("result").is_some());
    let cross_subscribe = alpha.send_request("approval.subscribe", json!({"session_id":session_b})).await;
    assert!(alpha.read_until_response(cross_subscribe).await.0.get("error").is_some());
    let cross_list_b = alpha.send_request("approval.list", json!({"session_id":session_b})).await;
    assert!(alpha.read_until_response(cross_list_b).await.0.get("error").is_some());
    let cross_list_a = beta.send_request("approval.list", json!({"session_id":session_a})).await;
    assert!(beta.read_until_response(cross_list_a).await.0.get("error").is_some());

    let shell_operation = || ApprovalOperation::Shell {
        kind: ShellOperationKind::External,
        target: "ls".into(),
        args: vec!["-la".into()],
        cwd: PathBuf::from("/workspace-a"),
        command: "ls -la".into(),
        shell_type: "bash".into(),
    };
    let mut shell_pending = Box::pin(broker.request(
        SessionId::new(&session_a), AgentId::new("session-a.agent-0"), TurnId::new("turn-a"),
        "call-a".into(), "list files", shell_operation(),
    ));
    let mut write_pending = Box::pin(broker.request(
        SessionId::new(&session_b), AgentId::new("session-b.agent-0"), TurnId::new("turn-b"),
        "call-b".into(), "write output", ApprovalOperation::File {
            action: FileOperation::Write,
            workspace_root: PathBuf::from("/workspace-b"),
            path: PathBuf::from("out.txt"),
            resolved_path: PathBuf::from("/workspace-b/out.txt"),
            destination: None,
            resolved_destination: None,
        },
    ));
    assert_pending_once(shell_pending.as_mut());
    assert_pending_once(write_pending.as_mut());

    let list_a = alpha.send_request("approval.list", json!({"session_id":session_a})).await;
    let (listed_a, _) = alpha.read_until_response(list_a).await;
    let items_a = listed_a["result"].as_array().expect("alpha approvals");
    assert_eq!(items_a.len(), 1);
    assert_eq!(items_a[0]["call_id"], "call-a");
    assert_eq!(items_a[0]["operation"], json!({
        "type": "shell",
        "kind": "external",
        "target": "ls",
        "args": ["-la"],
        "cwd": "/workspace-a",
        "command": "ls -la",
        "shell_type": "bash",
    }));
    let list_b = beta.send_request("approval.list", json!({"session_id":session_b})).await;
    let (listed_b, _) = beta.read_until_response(list_b).await;
    let items_b = listed_b["result"].as_array().expect("beta approvals");
    assert_eq!(items_b.len(), 1);
    assert_eq!(items_b[0]["call_id"], "call-b");
    assert_eq!(items_b[0]["operation"], json!({
        "type": "file",
        "action": "write",
        "workspace_root": "/workspace-b",
        "path": "out.txt",
        "resolved_path": "/workspace-b/out.txt",
    }));
    assert!(items_b[0]["operation"].get("destination").is_none());

    let request_a = items_a[0]["request_id"].as_str().unwrap().to_owned();
    let request_b = items_b[0]["request_id"].as_str().unwrap().to_owned();
    let foreign_a = beta.send_request("approval.respond", json!({"request_id":request_a,"allow":true})).await;
    assert!(beta.read_until_response(foreign_a).await.0.get("error").is_some());
    let foreign_b = alpha.send_request("approval.respond", json!({"request_id":request_b,"allow":true})).await;
    assert!(alpha.read_until_response(foreign_b).await.0.get("error").is_some());

    let allow_a = alpha.send_request("approval.respond", json!({"request_id":request_a,"allow":true})).await;
    assert!(alpha.read_until_response(allow_a).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), shell_pending.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );
    assert_pending_once(write_pending.as_mut());
    let deny_b = beta.send_request("approval.respond", json!({
        "request_id":request_b,"allow":false,"what_to_do_instead":"Use a scratch file"
    })).await;
    assert!(beta.read_until_response(deny_b).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), write_pending.as_mut()).await.unwrap(),
        ApprovalDecision::Deny(Some("Use a scratch file".into()))
    );
    let list_a = alpha.send_request("approval.list", json!({"session_id":session_a})).await;
    let (listed_a, _) = alpha.read_until_response(list_a).await;
    assert_eq!(listed_a["result"], json!([]));

    let pending_shell = Box::pin(broker.request(
        SessionId::new(&session_a), AgentId::new("session-a.agent-0"), TurnId::new("turn-close-shell"),
        "call-close-shell".into(), "list files", shell_operation(),
    ));
    let pending_file = Box::pin(broker.request(
        SessionId::new(&session_a), AgentId::new("session-a.agent-0"), TurnId::new("turn-close-file"),
        "call-close-file".into(), "write note", ApprovalOperation::File {
            action: FileOperation::Write,
            workspace_root: PathBuf::from("/workspace-a"),
            path: PathBuf::from("note.txt"),
            resolved_path: PathBuf::from("/workspace-a/note.txt"),
            destination: None,
            resolved_destination: None,
        },
    ));
    let close_a = alpha.send_request("session.close", json!({"session_id":session_a})).await;
    assert!(alpha.read_until_response(close_a).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending_shell).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending_file).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
    );

    scope.request_shutdown();
    finish_run(alpha_task).await.expect("alpha connection shutdown");
    finish_run(beta_task).await.expect("beta connection shutdown");
}

#[tokio::test]
async fn approval_rpc_fences_reattached_session_and_stale_close() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller.clone()).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let session_id = SessionId::new(&session);
    let old_scope = controller.session_scope(&session_id).expect("created live session scope");
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());

    let mut old_pending = Box::pin(broker.request(
        session_id.clone(), AgentId::new("child"), TurnId::new("turn-old"),
        "call-old".into(), "old operation", ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "ls".into(),
            args: vec!["-la".into()],
            cwd: PathBuf::from("/workspace"),
            command: "ls -la".into(),
            shell_type: "bash".into(),
        },
    ));
    assert_pending_once(old_pending.as_mut());
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let old_request_id = listed["result"][0]["request_id"].as_str().unwrap().to_owned();

    let replacement_scope = controller.replace_session_scope(&session_id);
    assert_ne!(old_scope.id(), replacement_scope.id());

    let stale_list = owner.send_request("approval.list", json!({"session_id":session})).await;
    assert!(owner.read_until_response(stale_list).await.0.get("error").is_some());
    let stale_respond = owner.send_request("approval.respond", json!({
        "request_id":old_request_id,"allow":true
    })).await;
    assert!(owner.read_until_response(stale_respond).await.0.get("error").is_some());
    assert_pending_once(old_pending.as_mut());

    broker.close_session(&session_id);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), old_pending.as_mut()).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
    );

    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());
    let mut fresh_pending = Box::pin(broker.request(
        session_id.clone(), AgentId::new("child"), TurnId::new("turn-new"),
        "call-new".into(), "new operation", ApprovalOperation::File {
            action: FileOperation::Write,
            workspace_root: PathBuf::from("/workspace"),
            path: PathBuf::from("out.txt"),
            resolved_path: PathBuf::from("/workspace/out.txt"),
            destination: None,
            resolved_destination: None,
        },
    ));
    assert_pending_once(fresh_pending.as_mut());

    old_scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &old_scope,
            "frontend_daemon_test",
            None,
            SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "delayed close".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("publish delayed session close");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain delayed session close");

    assert_pending_once(fresh_pending.as_mut());
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    assert_eq!(listed["result"][0]["call_id"], "call-new");
    assert_eq!(listed["result"][0]["operation"]["type"], "file");
    let fresh_request_id = listed["result"][0]["request_id"].as_str().unwrap().to_owned();
    let allow = owner.send_request("approval.respond", json!({
        "request_id":fresh_request_id,"allow":true
    })).await;
    assert!(owner.read_until_response(allow).await.0.get("result").is_some());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), fresh_pending.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );

    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
}

#[tokio::test]
async fn approval_list_inlines_preview_and_pages_overflow_at_exact_reply_boundary() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;

    async fn raw_list(client: &mut DuplexJsonClient, session: &str, id: &str) -> Value {
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "approval.list",
            "params": { "session_id": session },
        });
        let bytes = serde_json::to_vec(&frame).expect("serialize raw request");
        client.write_raw_line(&bytes).await;
        client.read_next_frame().await
    }

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());
    let session_id = SessionId::new(&session);
    let file_operation = || ApprovalOperation::File {
        action: FileOperation::Write,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("out.txt"),
        resolved_path: PathBuf::from("/workspace/out.txt"),
        destination: None,
        resolved_destination: None,
    };

    let mut probe = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-a"),
        "call-probe".into(),
        "write preview",
        file_operation(),
        FileApprovalPreview::Write { content: "a".into() },
    ));
    assert_pending_once(probe.as_mut());
    let small_frame = raw_list(&mut owner, &session, "boundary-id").await;
    assert_eq!(small_frame["result"][0]["call_id"], "call-probe");
    assert_eq!(
        small_frame["result"][0]["preview"],
        json!({"kind": "write", "content": "a"})
    );
    assert!(small_frame["result"][0].get("preview_paged").is_none());
    let small_len = serde_json::to_vec(&small_frame).expect("serialize inline frame").len();
    let probe_id = small_frame["result"][0]["request_id"].as_str().unwrap().to_owned();
    let allow_probe = owner
        .send_request("approval.respond", json!({"request_id": probe_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_probe).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), probe.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );

    let fit_len = crate::outbound::MAX_FRAME_BYTES - small_len;
    let mut fit = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-a"),
        "call-bound".into(),
        "write preview",
        file_operation(),
        FileApprovalPreview::Write { content: "a".repeat(fit_len) },
    ));
    assert_pending_once(fit.as_mut());
    let fit_frame = raw_list(&mut owner, &session, "boundary-id").await;
    assert_eq!(fit_frame["result"][0]["call_id"], "call-bound");
    assert!(fit_frame["result"][0].get("preview_paged").is_none());
    assert_eq!(
        fit_frame["result"][0]["preview"]["content"].as_str().unwrap().len(),
        fit_len
    );
    let fit_id = fit_frame["result"][0]["request_id"].as_str().unwrap().to_owned();
    let allow_fit = owner
        .send_request("approval.respond", json!({"request_id": fit_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_fit).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), fit.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );

    let mut overflow = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-a"),
        "call-boun2".into(),
        "write preview",
        file_operation(),
        FileApprovalPreview::Write { content: "a".repeat(fit_len + 1) },
    ));
    let mut shell = Box::pin(broker.request(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-a"),
        "call-shell".into(),
        "write preview",
        ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "printf".into(),
            args: vec!["%s".into(), "hello".into()],
            cwd: PathBuf::from("/workspace"),
            command: "printf '%s' hello".into(),
            shell_type: "bash".into(),
        },
    ));
    assert_pending_once(overflow.as_mut());
    assert_pending_once(shell.as_mut());
    let paged_frame = raw_list(&mut owner, &session, "boundary-id").await;
    let items = paged_frame["result"].as_array().expect("paged approval list");
    assert_eq!(items.len(), 2);
    let preview_item = items.iter().find(|item| item["call_id"] == "call-boun2").unwrap();
    assert!(preview_item.get("preview").is_none());
    assert_eq!(preview_item["preview_paged"], json!(true));
    assert_eq!(preview_item["operation"], json!({
        "type": "file",
        "action": "write",
        "workspace_root": "/workspace",
        "path": "out.txt",
        "resolved_path": "/workspace/out.txt",
    }));
    let shell_item = items.iter().find(|item| item["call_id"] == "call-shell").unwrap();
    assert!(shell_item.get("preview").is_none());
    assert!(shell_item.get("preview_paged").is_none());
    assert_eq!(shell_item["operation"]["type"], "shell");
    let overflow_id = preview_item["request_id"].as_str().unwrap().to_owned();
    let shell_id = shell_item["request_id"].as_str().unwrap().to_owned();
    let allow_overflow = owner
        .send_request("approval.respond", json!({"request_id": overflow_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_overflow).await.0["result"], json!({}));
    let allow_shell = owner
        .send_request("approval.respond", json!({"request_id": shell_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_shell).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), overflow.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), shell.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );

    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
}

#[tokio::test]
async fn approval_preview_read_pages_utf8_reconstructs_json_and_rejects_invalid_and_stale() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;
    let (mut foreign, foreign_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());
    let session_id = SessionId::new(&session);
    let file_operation = || ApprovalOperation::File {
        action: FileOperation::Write,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("notes.txt"),
        resolved_path: PathBuf::from("/workspace/notes.txt"),
        destination: None,
        resolved_destination: None,
    };

    let preview = FileApprovalPreview::Write {
        content: "你好😀e\u{301}✈\u{fe0f}\n\"\\\tabc".repeat(8),
    };
    let expected = serde_json::to_string(&preview).expect("serialize preview");
    let mut pending = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-preview"),
        "call-preview".into(),
        "write notes",
        file_operation(),
        preview.clone(),
    ));
    assert_pending_once(pending.as_mut());
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    assert_eq!(listed["result"][0]["preview"], serde_json::to_value(&preview).unwrap());
    assert!(listed["result"][0].get("preview_paged").is_none());
    let request_id = listed["result"][0]["request_id"].as_str().unwrap().to_owned();

    let mut offset = 0usize;
    let mut reconstructed = String::new();
    let mut pages = 0usize;
    loop {
        let id = owner
            .send_request(
                "approval.preview.read",
                json!({
                    "session_id": session,
                    "request_id": request_id,
                    "offset_chars": offset,
                    "limit": 5,
                }),
            )
            .await;
        let (page, _) = owner.read_until_response(id).await;
        assert!(page.get("error").is_none(), "preview page failed: {page}");
        let content = page["result"]["content"].as_str().expect("preview content");
        assert!(content.chars().count() <= 5);
        reconstructed.push_str(content);
        pages += 1;
        if let Some(next) = page["result"].get("next_offset_chars") {
            let next = next.as_u64().expect("numeric next offset") as usize;
            assert_eq!(next, offset + content.chars().count());
            assert!(next < expected.chars().count());
            offset = next;
        } else {
            assert_eq!(offset + content.chars().count(), expected.chars().count());
            break;
        }
    }
    assert_eq!(reconstructed, expected);
    assert!(pages > 3);

    let end = owner.send_request(
        "approval.preview.read",
        json!({"session_id": session, "request_id": request_id, "offset_chars": expected.chars().count()}),
    ).await;
    let (end_page, _) = owner.read_until_response(end).await;
    assert_eq!(end_page["result"]["content"], "");
    assert!(end_page["result"].get("next_offset_chars").is_none());

    for invalid in [
        json!({"session_id": session, "request_id": request_id, "offset": 0}),
        json!({"session_id": session, "request_id": request_id, "offset_bytes": 0}),
        json!({"session_id": session, "request_id": request_id, "offset_chars": expected.chars().count() + 1}),
        json!({"session_id": session, "request_id": request_id, "offset_chars": -1}),
        json!({"session_id": session, "request_id": request_id, "offset_chars": "1"}),
        json!({"session_id": session, "request_id": request_id, "offset_chars": null}),
        json!({"session_id": session, "request_id": request_id, "limit": 0}),
        json!({"session_id": session, "request_id": request_id, "limit": 16_385}),
        json!({"session_id": session, "request_id": request_id, "limit": -1}),
        json!({"session_id": session, "request_id": request_id, "limit": null}),
        json!({"session_id": session, "request_id": request_id, "extra": true}),
    ] {
        let id = owner.send_request("approval.preview.read", invalid).await;
        let (response, _) = owner.read_until_response(id).await;
        assert_fixed_error(&response, -32602, "Invalid params");
    }

    let foreign_read = foreign
        .send_request(
            "approval.preview.read",
            json!({"session_id": session, "request_id": request_id}),
        )
        .await;
    assert_fixed_error(
        &foreign.read_until_response(foreign_read).await.0,
        -32000,
        "Operation failed",
    );
    let create_other = owner.send_request("session.create", json!({})).await;
    let (created_other, _) = owner.read_until_response(create_other).await;
    let other_session = created_other["result"]["outcome"]["meta"]["session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let subscribe_other = foreign
        .send_request("approval.subscribe", json!({"session_id": other_session}))
        .await;
    assert!(foreign.read_until_response(subscribe_other).await.0.get("result").is_some());
    let foreign_owned = foreign
        .send_request(
            "approval.preview.read",
            json!({"session_id": other_session, "request_id": request_id}),
        )
        .await;
    assert_fixed_error(
        &foreign.read_until_response(foreign_owned).await.0,
        -32000,
        "Operation failed",
    );

    let mut shell = Box::pin(broker.request(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-shell"),
        "call-shell".into(),
        "run shell",
        ApprovalOperation::Shell {
            kind: ShellOperationKind::External,
            target: "ls".into(),
            args: vec!["-la".into()],
            cwd: PathBuf::from("/workspace"),
            command: "ls -la".into(),
            shell_type: "bash".into(),
        },
    ));
    assert_pending_once(shell.as_mut());
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let shell_id = listed["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["call_id"] == "call-shell")
        .and_then(|item| item["request_id"].as_str())
        .unwrap()
        .to_owned();
    let no_preview = owner
        .send_request(
            "approval.preview.read",
            json!({"session_id": session, "request_id": shell_id}),
        )
        .await;
    assert_fixed_error(
        &owner.read_until_response(no_preview).await.0,
        -32000,
        "Operation failed",
    );
    let allow_shell = owner
        .send_request("approval.respond", json!({"request_id": shell_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_shell).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), shell.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );

    let allow_preview = owner
        .send_request("approval.respond", json!({"request_id": request_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_preview).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );
    let stale = owner
        .send_request(
            "approval.preview.read",
            json!({"session_id": session, "request_id": request_id}),
        )
        .await;
    assert_fixed_error(
        &owner.read_until_response(stale).await.0,
        -32000,
        "Operation failed",
    );

    let large_preview = FileApprovalPreview::Write { content: "b".repeat(20_000) };
    let large_expected = serde_json::to_string(&large_preview).expect("serialize large preview");
    let mut large_pending = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-large"),
        "call-large".into(),
        "write large",
        file_operation(),
        large_preview,
    ));
    assert_pending_once(large_pending.as_mut());
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let large_id = listed["result"][0]["request_id"].as_str().unwrap().to_owned();
    let first = owner
        .send_request(
            "approval.preview.read",
            json!({"session_id": session, "request_id": large_id}),
        )
        .await;
    let (first_page, _) = owner.read_until_response(first).await;
    let first_content = first_page["result"]["content"].as_str().unwrap();
    assert_eq!(first_content.chars().count(), 16_384);
    let next_offset = first_page["result"]["next_offset_chars"].as_u64().unwrap() as usize;
    assert_eq!(next_offset, 16_384);
    let second = owner
        .send_request(
            "approval.preview.read",
            json!({
                "session_id": session,
                "request_id": large_id,
                "offset_chars": next_offset,
                "limit": 16_384,
            }),
        )
        .await;
    let (second_page, _) = owner.read_until_response(second).await;
    assert!(second_page["result"].get("next_offset_chars").is_none());
    let second_content = second_page["result"]["content"].as_str().unwrap();
    assert_eq!(
        format!("{first_content}{second_content}"),
        large_expected
    );
    let allow_large = owner
        .send_request("approval.respond", json!({"request_id": large_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_large).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), large_pending.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );

    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
    finish_run(foreign_task).await.expect("foreign connection shutdown");
}

#[tokio::test]
async fn approval_preview_read_revalidates_live_session_and_owner_each_page() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller.clone()).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let session_id = SessionId::new(&session);
    let old_scope = controller.session_scope(&session_id).expect("created live session scope");
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());

    let mut pending = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-fence"),
        "call-fence".into(),
        "write fenced preview",
        ApprovalOperation::File {
            action: FileOperation::Write,
            workspace_root: PathBuf::from("/workspace"),
            path: PathBuf::from("fenced.txt"),
            resolved_path: PathBuf::from("/workspace/fenced.txt"),
            destination: None,
            resolved_destination: None,
        },
        FileApprovalPreview::Write { content: "fencing 内容😀".repeat(4) },
    ));
    assert_pending_once(pending.as_mut());
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let request_id = listed["result"][0]["request_id"].as_str().unwrap().to_owned();
    let first = owner
        .send_request(
            "approval.preview.read",
            json!({
                "session_id": session,
                "request_id": request_id,
                "offset_chars": 0,
                "limit": 4,
            }),
        )
        .await;
    let (first_page, _) = owner.read_until_response(first).await;
    let next_offset = first_page["result"]["next_offset_chars"].as_u64().unwrap();

    let replacement_scope = controller.replace_session_scope(&session_id);
    assert_ne!(old_scope.id(), replacement_scope.id());
    let stale_page = owner
        .send_request(
            "approval.preview.read",
            json!({
                "session_id": session,
                "request_id": request_id,
                "offset_chars": next_offset,
                "limit": 4,
            }),
        )
        .await;
    assert_fixed_error(
        &owner.read_until_response(stale_page).await.0,
        -32000,
        "Operation failed",
    );
    assert_pending_once(pending.as_mut());

    broker.close_session(&session_id);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending.as_mut()).await.unwrap(),
        ApprovalDecision::Unavailable(ApprovalUnavailable::SessionClosed)
    );

    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
}

// Spec: DMN-API-03 / PROTO-API-04. Inline and paged `Read` content previews (format + text, never a
// runtime version token) stay restricted to the live session's approval-subscribing owner across
// multi-page reads, approval retirement and unsubscribe ownership loss.
#[tokio::test]
async fn read_approval_preview_content_inline_paged_owner_only_lifecycle() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;
    let (mut foreign, foreign_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());
    let session_id = SessionId::new(&session);
    let read_operation = || ApprovalOperation::File {
        action: FileOperation::Read,
        workspace_root: PathBuf::from("/workspace"),
        path: PathBuf::from("notes.txt"),
        resolved_path: PathBuf::from("/workspace/notes.txt"),
        destination: None,
        resolved_destination: None,
    };

    let inline_preview = FileApprovalPreview::Read {
        start_line: Some(2),
        end_line: Some(9),
        start_char: None,
        end_char: None,
        default_read_chars: 12_500,
        content: Some(ApprovalPreviewContent {
            format: TextFormat::Markdown,
            text: "inline-secret **bold** 你好😀\n\"\\".into(),
        }),
    };
    let mut inline_pending = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-inline"),
        "call-inline".into(),
        "read inline",
        read_operation(),
        inline_preview.clone(),
    ));
    assert_pending_once(inline_pending.as_mut());

    let bare_preview = FileApprovalPreview::Read {
        start_line: None,
        end_line: None,
        start_char: None,
        end_char: None,
        default_read_chars: 8000,
        content: None,
    };
    let mut bare_pending = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-bare"),
        "call-bare".into(),
        "read bare",
        read_operation(),
        bare_preview,
    ));
    assert_pending_once(bare_pending.as_mut());

    // Ordinary inline reply: small Read previews include content verbatim and omit absent content.
    let small_list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (small_listed, _) = owner.read_until_response(small_list).await;
    let small_items = small_listed["result"].as_array().expect("small approval list");
    assert_eq!(small_items.len(), 2);
    let inline_item = small_items.iter().find(|item| item["call_id"] == "call-inline").unwrap();
    assert_eq!(
        inline_item["preview"],
        serde_json::to_value(&inline_preview).unwrap()
    );
    assert_eq!(
        inline_item["preview"]["content"],
        json!({"format": "markdown", "text": "inline-secret **bold** 你好😀\n\"\\"})
    );
    assert!(inline_item["preview"].get("version").is_none());
    assert!(inline_item.get("preview_paged").is_none());
    let inline_id = inline_item["request_id"].as_str().unwrap().to_owned();
    let bare_item = small_items.iter().find(|item| item["call_id"] == "call-bare").unwrap();
    assert_eq!(bare_item["preview"], serde_json::to_value(FileApprovalPreview::Read {
        start_line: None,
        end_line: None,
        start_char: None,
        end_char: None,
        default_read_chars: 8000,
        content: None,
    }).unwrap());
    assert!(bare_item["preview"].get("content").is_none());

    let legacy_read: FileApprovalPreview =
        serde_json::from_value(json!({"kind": "read"})).expect("legacy read preview decodes");
    assert_eq!(
        serde_json::to_value(&legacy_read).unwrap(),
        json!({"kind": "read", "default_read_chars": 8000})
    );

    // Inline preview pages also reconstruct the exact format/text JSON for the approver.
    let inline_expected = serde_json::to_string(&inline_preview).unwrap();
    let mut inline_offset = 0usize;
    let mut inline_reconstructed = String::new();
    loop {
        let id = owner
            .send_request(
                "approval.preview.read",
                json!({"session_id": session, "request_id": inline_id, "offset_chars": inline_offset, "limit": 7}),
            )
            .await;
        let (page, _) = owner.read_until_response(id).await;
        inline_reconstructed.push_str(page["result"]["content"].as_str().expect("inline page content"));
        if let Some(next) = page["result"].get("next_offset_chars") {
            inline_offset = next.as_u64().unwrap() as usize;
        } else {
            break;
        }
    }
    assert_eq!(inline_reconstructed, inline_expected);

    // Once the oversized Read preview is also pending the reply exceeds the frame bound, so
    // approval.list omits previews behind preview_paged while pages stay approver-retrievable.
    let large_marker = "paged-secret-内容😀";
    let large_preview = FileApprovalPreview::Read {
        start_line: Some(1),
        end_line: None,
        start_char: None,
        end_char: None,
        default_read_chars: 0,
        content: Some(ApprovalPreviewContent {
            format: TextFormat::Plain,
            text: large_marker.repeat(50_000),
        }),
    };
    let large_expected = serde_json::to_string(&large_preview).expect("serialize large read preview");
    let mut large_pending = Box::pin(broker.request_with_preview(
        session_id.clone(),
        AgentId::new("child"),
        TurnId::new("turn-large"),
        "call-large".into(),
        "read large",
        read_operation(),
        large_preview,
    ));
    assert_pending_once(large_pending.as_mut());

    let full_list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (full_listed, _) = owner.read_until_response(full_list).await;
    let full_items = full_listed["result"].as_array().expect("paged approval list");
    assert_eq!(full_items.len(), 3);
    assert!(!full_listed.to_string().contains(large_marker));
    for item in full_items {
        assert!(item.get("preview").is_none());
        assert_eq!(item["preview_paged"], json!(true));
    }
    let large_id = full_items
        .iter()
        .find(|item| item["call_id"] == "call-large")
        .and_then(|item| item["request_id"].as_str())
        .unwrap()
        .to_owned();

    // Non-approver connections cannot list or page any of the previews, and errors leak no text.
    let foreign_list = foreign.send_request("approval.list", json!({"session_id":session})).await;
    let foreign_list_resp = foreign.read_until_response(foreign_list).await.0;
    assert!(foreign_list_resp.get("error").is_some());
    assert!(!foreign_list_resp.to_string().contains(large_marker));
    for target in [&inline_id, &large_id] {
        let foreign_read = foreign
            .send_request(
                "approval.preview.read",
                json!({"session_id": session, "request_id": target}),
            )
            .await;
        let foreign_page = foreign.read_until_response(foreign_read).await.0;
        assert_fixed_error(&foreign_page, -32000, "Operation failed");
        assert!(!foreign_page.to_string().contains("secret"));
    }

    let mut offset = 0usize;
    let mut reconstructed = String::new();
    loop {
        let id = owner
            .send_request(
                "approval.preview.read",
                json!({"session_id": session, "request_id": large_id, "offset_chars": offset}),
            )
            .await;
        let (page, _) = owner.read_until_response(id).await;
        assert!(page.get("error").is_none(), "large preview page failed: {page}");
        let content = page["result"]["content"].as_str().expect("preview content");
        reconstructed.push_str(content);
        if let Some(next) = page["result"].get("next_offset_chars") {
            offset = next.as_u64().expect("numeric next offset") as usize;
            assert_eq!(offset, reconstructed.chars().count());
        } else {
            break;
        }
    }
    assert_eq!(reconstructed, large_expected);
    assert_eq!(reconstructed.matches(large_marker).count(), 50_000);
    let reconstructed_value: Value = serde_json::from_str(&reconstructed).unwrap();
    assert_eq!(reconstructed_value["content"]["format"], json!("plain"));
    assert_eq!(
        reconstructed_value["content"].as_object().unwrap().len(),
        2,
        "wire content carries only format and text, never version"
    );
    assert!(reconstructed_value.get("version").is_none());

    // Answering retires the request immediately: further pages fail closed and list drops it.
    let allow_inline = owner
        .send_request("approval.respond", json!({"request_id": inline_id, "allow": true}))
        .await;
    assert_eq!(owner.read_until_response(allow_inline).await.0["result"], json!({}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), inline_pending.as_mut()).await.unwrap(),
        ApprovalDecision::Allow
    );
    let retired_page = owner
        .send_request(
            "approval.preview.read",
            json!({"session_id": session, "request_id": inline_id}),
        )
        .await;
    let retired_resp = owner.read_until_response(retired_page).await.0;
    assert_fixed_error(&retired_resp, -32000, "Operation failed");
    assert!(!retired_resp.to_string().contains("inline-secret"));

    // Unsubscribe cancels ownership and denies/suspends preview visibility for remaining items.
    let unsubscribe = owner.send_request("approval.unsubscribe", json!({"session_id":session})).await;
    assert_eq!(owner.read_until_response(unsubscribe).await.0["result"], json!({}));
    for target in [&large_id, &inline_id] {
        let after_unsub = owner
            .send_request(
                "approval.preview.read",
                json!({"session_id": session, "request_id": target}),
            )
            .await;
        let after_resp = owner.read_until_response(after_unsub).await.0;
        assert_fixed_error(&after_resp, -32000, "Operation failed");
        assert!(!after_resp.to_string().contains(large_marker));
    }
    let after_list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let after_list_resp = owner.read_until_response(after_list).await.0;
    assert_fixed_error(&after_list_resp, -32000, "Operation failed");
    for pending in [&mut large_pending, &mut bare_pending] {
        let outcome = tokio::time::timeout(Duration::from_secs(5), pending.as_mut()).await.unwrap();
        assert!(
            matches!(outcome, ApprovalDecision::Unavailable(_) | ApprovalDecision::Deny(_)),
            "unsubscribe must close outstanding approvals without exposure: {outcome:?}"
        );
    }

    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
    finish_run(foreign_task).await.expect("foreign connection shutdown");
}

#[tokio::test]
async fn session_create_rpc_passes_optional_directory_and_owner_operation_id() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    controller.set_main_roles(vec![AgentRoleInfo {
        name: "reviewer".to_string(),
        description: "Reviews changes".to_string(),
    }]);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let (mut client, serve_task) = creator_client(&scope).await;
    let explicit_directory = tempfile::tempdir().expect("create explicit session directory");
    let explicit_directory_wire = explicit_directory
        .path()
        .to_str()
        .expect("temporary directory path is UTF-8")
        .to_string();

    let explicit_id = client
        .send_request(
            "session.create",
            json!({
                "title": "explicit directory",
                "metadata": { "client": "rpc-test", "ordinary": "visible" },
                "directory": explicit_directory_wire,
                "role": "reviewer"
            }),
        )
        .await;
    let (explicit, explicit_notifications) = client.read_until_response(explicit_id).await;
    let explicit_operation = assert_operation_envelope(&explicit).to_string();
    assert!(!explicit_operation.is_empty());
    assert!(explicit_notifications.is_empty());
    assert_eq!(
        explicit["result"]["outcome"]["meta"]["directory"],
        json!(explicit_directory_wire)
    );
    assert_eq!(
        explicit["result"]["outcome"]["meta"]["metadata"],
        json!({ "client": "rpc-test", "ordinary": "visible" })
    );
    assert_eq!(
        explicit["result"]["outcome"]["meta"]["extra"][session_metadata_keys::SESSION_SETTINGS]
            ["agent_runtime.roles"],
        json!({ "name": "reviewer" })
    );
    assert_eq!(
        controller.sessions()[0].directory.as_deref(),
        Some(explicit_directory.path())
    );
    assert_eq!(controller.sessions()[0].main_role(), Some("reviewer"));
    let explicit_session_id = explicit["result"]["outcome"]["meta"]["session_id"].clone();

    let default_id = client
        .send_request(
            "session.create",
            json!({ "title": "default directory", "metadata": {} }),
        )
        .await;
    let (default, default_notifications) = client.read_until_response(default_id).await;
    let default_operation = assert_operation_envelope(&default).to_string();
    assert_ne!(explicit_operation, default_operation);
    assert!(default_notifications.is_empty());
    assert!(default["result"]["outcome"]["meta"].get("directory").is_none());
    assert!(controller.sessions()[1].directory.is_none());
    assert!(controller.sessions()[1].main_role().is_none());

    let list_id = client.send_request("session.list", json!({})).await;
    let (list, list_notifications) = client.read_until_response(list_id).await;
    assert!(list_notifications.is_empty());
    let listed = list["result"]
        .as_array()
        .expect("session list array")
        .iter()
        .find(|meta| meta["session_id"] == explicit_session_id)
        .expect("created session in full metadata list");
    assert_eq!(
        listed["metadata"],
        explicit["result"]["outcome"]["meta"]["metadata"]
    );
    assert_eq!(listed["extra"], explicit["result"]["outcome"]["meta"]["extra"]);

    let invalid_id = client
        .send_request(
            "session.create",
            json!({ "title": "invalid directory", "directory": 42 }),
        )
        .await;
    let (invalid, invalid_notifications) = client.read_until_response(invalid_id).await;
    assert_fixed_error(&invalid, -32602, "Invalid params");
    assert!(invalid["error"].get("data").is_none());
    assert!(invalid_notifications.is_empty());
    assert_eq!(controller.sessions().len(), 2);

    let invalid_role_type_id = client
        .send_request(
            "session.create",
            json!({ "title": "invalid role type", "role": 42 }),
        )
        .await;
    let (invalid_role_type, invalid_role_type_notifications) =
        client.read_until_response(invalid_role_type_id).await;
    assert_fixed_error(&invalid_role_type, -32602, "Invalid params");
    assert!(invalid_role_type_notifications.is_empty());
    assert_eq!(controller.sessions().len(), 2);

    let invalid_role_id = client
        .send_request(
            "session.create",
            json!({ "title": "invalid role", "role": "not-a-main-role" }),
        )
        .await;
    let (invalid_role, invalid_role_notifications) =
        client.read_until_response(invalid_role_id).await;
    assert_eq!(invalid_role["error"]["code"], json!(-32000));
    assert_eq!(invalid_role["error"]["message"], json!("Operation failed"));
    assert!(
        invalid_role["error"]["data"]["operation_id"]
            .as_str()
            .is_some_and(|operation_id| !operation_id.is_empty())
    );
    assert!(invalid_role_notifications.is_empty());
    assert_eq!(controller.sessions().len(), 2);

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("session creation RPC connection shutdown");
}

#[tokio::test]
async fn status_get_endpoint_is_removed_without_alias() {
    let scope = Scope::new_root(document(&creator_config()));
    let (mut client, run_task) = creator_client(&scope).await;

    for params in [json!({}), json!({ "session_id": "session-status" })] {
        let id = client.send_request("status.get", params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert_fixed_error(&response, -32601, "Method not found");
        assert!(response.get("result").is_none());
        assert!(!response.to_string().contains("items"));
        assert!(!response.to_string().contains("rendered"));
        assert!(notifications.is_empty());
    }

    scope.request_shutdown();
    finish_run(run_task).await.expect("status daemon shutdown");
}

#[tokio::test]
async fn status_top_get_returns_empty_values_without_a_registry() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "top_status_bar": ["{session}"] }),
    ));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let session_id = "status-no-registry";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert_eq!(
        response["result"],
        json!({ "template": ["{session}"], "values": {} })
    );
    assert!(notifications.is_empty());
    let calls = controller.calls();
    assert_eq!(
        calls.live_status_calls,
        vec![(session_id.to_string(), false)]
    );
    assert!(calls.paths_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("status daemon shutdown");
}

// Spec: DMN-ACC-14.
#[tokio::test]
async fn command_rpc_classifies_queries_and_actions_from_parsed_arguments() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let command_calls = Arc::new(AtomicU64::new(0));
    let command_contexts = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(SessionContextCommand {
            spec: CommandSpec {
                name: "/drop".to_string(),
                aliases: Vec::new(),
                summary: "drop a target or focus confirmation".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![
                        CommandAlternative {
                            arguments: vec![
                                CommandArgSpec {
                                    name: "target".to_string(),
                                    syntax_label: None,
                                    kind: CommandArgKind::SessionId,
                                    cardinality: CommandArgCardinality::Required,
                                    candidate_source: Some(CommandCandidateSource::Sessions),
                                    raw_syntax: None,
                                },
                                CommandArgSpec {
                                    name: "confirmation".to_string(),
                                    syntax_label: None,
                                    kind: CommandArgKind::Literal {
                                        value: "confirm".to_string(),
                                        description: "Confirm a drop action".to_string(),
                                    },
                                    cardinality: CommandArgCardinality::Required,
                                    candidate_source: None,
                                    raw_syntax: None,
                                },
                            ],
                            options: Vec::new(),
                            input_policy: None,
                        },
                        CommandAlternative {
                            arguments: vec![CommandArgSpec {
                                name: "intent".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::Literal {
                                    value: "confirm".to_string(),
                                    description: "Confirm a drop action".to_string(),
                                },
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: None,
                            }],
                            options: Vec::new(),
                            input_policy: None,
                        },
                    ],
                },
                input_policy: Default::default(),
            },
            calls: Arc::clone(&command_calls),
            contexts: Arc::clone(&command_contexts),
            controller: Arc::clone(&controller),
        }))
        .expect("register drop command");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;
    let session_id = client.create_session("café").await;
    let (subscribe, subscribe_notes) = client
        .subscribe_session_events(&session_id, &["activity.completed", "session.deleted"])
        .await;
    assert_eq!(subscribe["result"]["scope"], json!({ "session_id": session_id }));
    assert!(subscribe_notes.is_empty());

    let list_id = client.send_request("command.list", json!({})).await;
    let (list, _) = client.read_until_response(list_id).await;
    let specs = list["result"].as_array().expect("command spec array");
    let drop_spec = specs
        .iter()
        .find(|spec| spec["name"] == json!("/drop"))
        .expect("shared drop command");
    assert!(drop_spec.get("input_policy").is_none());
    assert!(drop_spec["grammar"]["alternatives"]
        .as_array()
        .expect("command alternatives")
        .iter()
        .all(|alternative| alternative.get("input_policy").is_none()));
    assert!(drop_spec.get("usage").is_none());
    for spec in specs {
        assert!(
            spec.get("usage").is_none(),
            "command descriptors must not serialize usage: {spec}"
        );
        assert_no_ansi(spec, "command descriptor");
    }
    assert_eq!(
        drop_spec["grammar"]["alternatives"][0]["arguments"][0],
        json!({
            "name": "target",
            "kind": { "kind": "session_id" },
            "cardinality": "required",
            "candidate_source": { "kind": "sessions" },
        })
    );
    assert!(
        drop_spec["grammar"]["alternatives"][0]["arguments"][0]
            .get("syntax_label")
            .is_none(),
        "absent syntax_label must be omitted from the wire"
    );
    assert_eq!(
        drop_spec["grammar"]["alternatives"][0]["arguments"][1]["kind"],
        json!({
            "kind": "literal",
            "value": "confirm",
            "description": "Confirm a drop action",
        })
    );
    assert!(drop_spec.get("takes_argument").is_none());
    assert!(drop_spec.get("arg_kind").is_none());
    assert!(specs.iter().any(|spec| spec["name"].as_str() == Some("/help")));
    assert!(!specs.iter().any(|spec| spec["name"] == json!("/config")));
    for retired in ["/sessions", "/switch", "/close", "/session", "/subagent"] {
        let is_registered = specs.iter().any(|spec| {
            spec["name"].as_str() == Some(retired)
                || spec["aliases"]
                    .as_array()
                    .is_some_and(|aliases| {
                        aliases
                            .iter()
                            .any(|alias| alias.as_str() == Some(retired))
                    })
        });
        assert!(!is_registered, "{retired} must not be a daemon shared command");
    }

    let completion_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/drop ", "session_id": session_id }),
        )
        .await;
    let (completion, _) = client.read_until_response(completion_id).await;
    let candidates = completion["result"]["candidates"]
        .as_array()
        .expect("completion candidates");
    let confirmation = candidates
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("confirm"))
        .expect("literal completion candidate");
    assert_eq!(confirmation["description"], json!("Confirm a drop action"));
    assert_no_ansi(&completion, "drop completion");
    assert!(candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!(session_id)));

    let root_completion_id = client
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (root_completion, root_completion_notifications) = client
        .read_until_response(root_completion_id)
        .await;
    assert!(root_completion_notifications.is_empty());
    let drop_candidate = root_completion["result"]["candidates"]
        .as_array()
        .expect("root completion candidates")
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("/drop"))
        .expect("/drop command completion candidate");
    assert_eq!(
        drop_candidate["label"],
        json!("/drop {<target>|confirm}")
    );
    assert_eq!(
        drop_candidate["description"],
        json!("drop a target or focus confirmation")
    );
    assert_no_ansi(&root_completion, "root command completion");

    let query_id = client
        .send_request(
            "command.execute",
            json!({ "input": "/drop confirm", "session_id": session_id }),
        )
        .await;
    let (query, query_notifications) = client.read_until_response(query_id).await;
    assert!(query["result"].get("operation_id").is_none());
    assert_eq!(query["result"]["content"], json!(format!("context={session_id}; args=confirm")));
    assert_eq!(query["result"]["extra"]["deleted_session_id"], json!(session_id));
    assert!(query_notifications.is_empty());
    assert_eq!(lock_or_recover(&command_contexts).as_slice(), &[None]);

    let action_id = client
        .send_request(
            "command.execute",
            json!({
                "input": format!("/drop \"{session_id}\" confirm"),
                "session_id": session_id,
            }),
        )
        .await;
    let (action, mut action_notifications) = client.read_until_response(action_id).await;
    let action_operation = assert_operation_envelope(&action).to_string();
    assert_eq!(
        action["result"]["outcome"]["content"],
        json!(format!("context={session_id}; args={session_id} confirm"))
    );
    assert_eq!(action["result"]["outcome"]["is_error"], json!(false));
    assert_eq!(
        action["result"]["outcome"]["extra"]["deleted_session_id"],
        json!(session_id)
    );
    assert!(action_notifications
        .iter()
        .all(|notification| notification["method"].as_str() != Some("session.deleted")));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain command activity");
    while action_notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("activity.completed"))
        .count()
        < 1
    {
        action_notifications.push(client.read_next_frame().await);
    }
    let activities: Vec<_> = action_notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("activity.completed"))
        .collect();
    assert_eq!(activities.len(), 1, "query output never creates activity");
    assert_eq!(activities[0]["params"]["operation_id"], json!(action_operation));
    assert_eq!(activities[0]["params"]["kind"], json!("test.action"));
    assert_eq!(activities[0]["params"]["status"], json!("succeeded"));
    assert_eq!(
        lock_or_recover(&command_contexts).as_slice(),
        &[None, Some((action_operation.clone(), true))]
    );
    assert_eq!(command_calls.load(Ordering::SeqCst), 2);

    let rejected_id = client
        .send_request(
            "command.execute",
            json!({
                "input": format!("/drop \"{session_id}\" confirm extra"),
                "session_id": session_id,
            }),
        )
        .await;
    let (rejected, _) = client.read_until_response(rejected_id).await;
    assert_fixed_error(&rejected, -32602, "Invalid params");
    assert_eq!(command_calls.load(Ordering::SeqCst), 2);

    let unknown_id = client
        .send_request("command.execute", json!({ "input": "/config" }))
        .await;
    let (unknown, _) = client.read_until_response(unknown_id).await;
    assert_fixed_error(&unknown, -32000, "Operation failed");

    let help_id = client
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (help, _) = client.read_until_response(help_id).await;
    assert!(help["result"].get("operation_id").is_none());
    let help_content = help["result"]["content"]
        .as_str()
        .expect("help content");
    assert!(help_content.contains(
        "  /drop — drop a target or focus confirmation\n    /drop <target> confirm\n    /drop confirm"
    ));
    assert_eq!(
        help_content
            .matches("drop a target or focus confirmation")
            .count(),
        1
    );
    assert!(!help_content.contains("[<target> confirm | confirm]"));
    assert!(!help_content.contains('\u{1b}'));
    assert!(!help_content.contains("/config"));

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

#[tokio::test]
async fn idless_ordinary_action_command_runs_once_without_response() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let calls = Arc::new(AtomicU64::new(0));
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(SessionContextCommand {
            spec: CommandSpec {
                name: "/action".to_string(),
                aliases: Vec::new(),
                summary: "notification action fixture".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![CommandArgSpec {
                            name: "target".to_string(),
                            syntax_label: None,
                            kind: CommandArgKind::SessionId,
                            cardinality: CommandArgCardinality::Required,
                            candidate_source: Some(CommandCandidateSource::Sessions),
                            raw_syntax: None,
                        }],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: Default::default(),
            },
            calls: Arc::clone(&calls),
            contexts: Arc::clone(&contexts),
            controller,
        }))
        .expect("register notification action fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;
    let session_id = client.create_session("idless action").await;
    let (subscribe, subscribe_notes) = client
        .subscribe_session_events(&session_id, &["activity.completed"])
        .await;
    assert_eq!(
        subscribe["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(subscribe_notes.is_empty());

    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "command.execute",
            "params": {
                "input": format!("/action \"{session_id}\""),
                "session_id": session_id
            }
        }))
        .await;
    let activity = client.read_next_frame().await;
    assert_notification_header(&activity, "activity.completed");
    let activity_operation = activity["params"]["operation_id"]
        .as_str()
        .expect("notification action publishes its owner operation");
    assert_eq!(activity["params"]["kind"], json!("test.action"));
    assert_eq!(activity["params"]["status"], json!("succeeded"));
    assert!(activity["params"].get("session_id").is_none());

    let recorded_contexts = lock_or_recover(&contexts).clone();
    assert_eq!(recorded_contexts.len(), 1);
    let (recorded_operation, is_completion_owner) = recorded_contexts[0]
        .clone()
        .expect("ordinary action receives one owner operation context");
    assert_eq!(recorded_operation, activity_operation);
    assert!(is_completion_owner);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let health_id = client.send_request("health", json!({})).await;
    let (health, notifications) = client.read_until_response(health_id).await;
    assert_eq!(health["result"]["status"], json!("ok"));
    assert!(
        notifications.is_empty(),
        "the notification action has no direct JSON-RPC response or duplicate activity"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(lock_or_recover(&contexts).len(), 1);

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("notification action connection shutdown");
}

// Spec: DMN-ACC-14.
#[tokio::test]
async fn accepted_streams_share_command_discovery_completion_help_and_execution() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let calls = Arc::new(AtomicU64::new(0));
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(SessionContextCommand {
            spec: CommandSpec {
                name: "/probe".to_string(),
                aliases: Vec::new(),
                summary: "accepted-stream query fixture".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![CommandArgSpec {
                            name: "intent".to_string(),
                            syntax_label: None,
                            kind: CommandArgKind::Literal {
                                value: "confirm".to_string(),
                                description: "Confirm this probe".to_string(),
                            },
                            cardinality: CommandArgCardinality::Required,
                            candidate_source: None,
                            raw_syntax: None,
                        }],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: Default::default(),
            },
            calls: Arc::clone(&calls),
            contexts: Arc::clone(&contexts),
            controller,
        }))
        .expect("register shared query fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut first, first_task) = injected_stdio_client(&extension, &scope).await;
    let (mut second, second_task) = injected_stdio_client(&extension, &scope).await;

    let first_list_id = first.send_request("command.list", json!({})).await;
    let (first_list, _) = first.read_until_response(first_list_id).await;
    let second_list_id = second.send_request("command.list", json!({})).await;
    let (second_list, _) = second.read_until_response(second_list_id).await;
    assert_eq!(first_list["result"], second_list["result"]);
    let specs = first_list["result"].as_array().expect("command list");
    assert!(specs.iter().any(|spec| spec["name"] == json!("/probe")));
    assert!(!specs.iter().any(|spec| spec["name"] == json!("/config")));
    for retired in ["/sessions", "/switch", "/close", "/session", "/subagent"] {
        let is_registered = specs.iter().any(|spec| {
            spec["name"].as_str() == Some(retired)
                || spec["aliases"]
                    .as_array()
                    .is_some_and(|aliases| {
                        aliases
                            .iter()
                            .any(|alias| alias.as_str() == Some(retired))
                    })
        });
        assert!(!is_registered, "{retired} must not be a daemon shared command");
    }

    let first_complete_id = first
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (first_complete, _) = first.read_until_response(first_complete_id).await;
    let second_complete_id = second
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (second_complete, _) = second.read_until_response(second_complete_id).await;
    assert_eq!(first_complete["result"], second_complete["result"]);
    let candidates = first_complete["result"]["candidates"]
        .as_array()
        .expect("command completion candidates");
    let probe_candidate = candidates
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("/probe"))
        .expect("probe command completion candidate");
    assert_eq!(probe_candidate["label"], json!("/probe confirm"));
    assert_eq!(
        probe_candidate["description"],
        json!("accepted-stream query fixture")
    );
    assert_no_ansi(&first_complete, "command completion");
    assert!(!candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("/config")));
    assert!(!candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("/subagent")));

    let first_help_id = first
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (first_help, first_help_notes) = first.read_until_response(first_help_id).await;
    let second_help_id = second
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (second_help, second_help_notes) = second.read_until_response(second_help_id).await;
    assert_eq!(first_help["result"], second_help["result"]);
    assert!(first_help["result"].get("operation_id").is_none());
    assert!(first_help["result"]["content"]
        .as_str()
        .expect("help content")
        .contains("/probe"));
    assert!(first_help_notes.is_empty());
    assert!(second_help_notes.is_empty());

    let first_execute_id = first
        .send_request("command.execute", json!({ "input": "/probe confirm" }))
        .await;
    let (first_execute, first_execute_notes) =
        first.read_until_response(first_execute_id).await;
    let second_execute_id = second
        .send_request("command.execute", json!({ "input": "/probe confirm" }))
        .await;
    let (second_execute, second_execute_notes) =
        second.read_until_response(second_execute_id).await;
    assert_eq!(first_execute["result"], second_execute["result"]);
    assert!(first_execute["result"].get("operation_id").is_none());
    assert_eq!(
        first_execute["result"]["content"],
        json!("context=; args=confirm")
    );
    assert!(first_execute_notes.is_empty());
    assert!(second_execute_notes.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(lock_or_recover(&contexts).as_slice(), &[None, None]);

    scope.request_shutdown();
    finish_run(first_task)
        .await
        .expect("first accepted command connection shutdown");
    finish_run(second_task)
        .await
        .expect("second accepted command connection shutdown");
}

// Spec: DMN-ACC-14 / PROTO-API-08 / CCM-ACC-02.
#[tokio::test]
async fn caller_commands_are_private_and_keep_confirmation_per_connection() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operation_ids = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(CallerFixtureCommand::new(
            "/review",
            "/rev",
            "review-only",
            Arc::clone(&calls),
            Arc::clone(&operation_ids),
        )))
        .expect("register first caller-bound fixture");
    registry
        .register_caller(Arc::new(CallerFixtureCommand::new(
            "/other",
            "/alt",
            "other-only",
            Arc::clone(&calls),
            Arc::clone(&operation_ids),
        )))
        .expect("register second caller-bound fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut trusted, trusted_task) = injected_stdio_client(&extension, &scope).await;
    let (mut second, second_task) = injected_stdio_client(&extension, &scope).await;
    let (mut other, other_task) = injected_stdio_client(&extension, &scope).await;

    let (activity_scope, activity_notes) = trusted
        .subscribe_global_events(&["activity.completed"])
        .await;
    assert_eq!(activity_scope["result"]["scope"], json!({ "global": true }));
    assert!(activity_notes.is_empty());

    let list_id = trusted.send_request("command.list", json!({})).await;
    let (list, _) = trusted.read_until_response(list_id).await;
    let specs = list["result"].as_array().expect("trusted command list");
    assert!(specs.iter().any(|spec| spec["name"] == json!("/review")));
    assert!(specs.iter().any(|spec| spec["name"] == json!("/other")));
    for absent in ["/rev", "/alt", "/config"] {
        assert!(!specs.iter().any(|spec| spec["name"] == json!(absent)));
    }

    let complete_id = trusted
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (complete, _) = trusted.read_until_response(complete_id).await;
    let candidates = complete["result"]["candidates"]
        .as_array()
        .expect("trusted completion candidates");
    assert!(candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("/review")));
    assert!(candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("/other")));
    assert!(!candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("/config")));

    let review_complete_id = trusted
        .send_request("command.complete", json!({ "input": "/review r" }))
        .await;
    let (review_complete, _) = trusted.read_until_response(review_complete_id).await;
    let review_candidates = review_complete["result"]["candidates"]
        .as_array()
        .expect("review-specific completion candidates");
    assert!(review_candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("review-only")));
    assert!(!review_candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("other-only")));

    let other_complete_id = trusted
        .send_request("command.complete", json!({ "input": "/other o" }))
        .await;
    let (other_complete, _) = trusted.read_until_response(other_complete_id).await;
    let other_candidates = other_complete["result"]["candidates"]
        .as_array()
        .expect("other-specific completion candidates");
    assert!(other_candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("other-only")));
    assert!(!other_candidates
        .iter()
        .any(|candidate| candidate["insert_text"] == json!("review-only")));

    let help_id = trusted
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (help, _) = trusted.read_until_response(help_id).await;
    let help_content = help["result"]["content"]
        .as_str()
        .expect("trusted help content");
    assert!(help_content.contains(
        "  /review (aliases: /rev) — private caller-bound fixture\n    /review popup\n    /review message\n    /review mutate\n    /review preview\n    /review preview-empty\n    /review confirm\n    /review <action>"
    ));
    assert!(help_content.contains(
        "  /other (aliases: /alt) — private caller-bound fixture\n    /other popup\n    /other message\n    /other mutate\n    /other preview\n    /other preview-empty\n    /other confirm\n    /other <action>"
    ));
    assert_eq!(
        help_content.matches("private caller-bound fixture").count(),
        2
    );
    assert!(!help_content.lines().any(|line| {
        let trimmed = line.trim_start();
        trimmed.starts_with("/rev ") || trimmed.starts_with("/alt ")
    }));
    assert!(!help_content.contains("/config"));

    let other_list_id = other.send_request("command.list", json!({})).await;
    let (other_list, _) = other.read_until_response(other_list_id).await;
    assert_eq!(other_list["result"], list["result"]);

    let other_command_complete_id = other
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (other_command_complete, _) =
        other.read_until_response(other_command_complete_id).await;
    assert_eq!(other_command_complete["result"], complete["result"]);

    let other_help_id = other
        .send_request("command.execute", json!({ "input": "/help" }))
        .await;
    let (other_help, _) = other.read_until_response(other_help_id).await;
    assert_eq!(other_help["result"]["content"].as_str(), Some(help_content));

    for input in ["/review popup", "/rev message"] {
        let id = other
            .send_request("command.execute", json!({ "input": input }))
            .await;
        let (result, notifications) = other.read_until_response(id).await;
        assert!(result["result"].get("operation_id").is_none());
        assert!(!result["result"]["is_error"].as_bool().unwrap_or(false));
        assert!(result["result"]["presentation"].is_object());
        assert!(notifications.is_empty());
    }

    let popup_id = trusted
        .send_request("command.execute", json!({ "input": "/rev popup" }))
        .await;
    let (popup, popup_notes) = trusted.read_until_response(popup_id).await;
    assert_eq!(popup["result"]["content"], json!("popup-safe"));
    assert_eq!(popup["result"]["presentation"]["target"], json!("popup"));
    assert_eq!(popup["result"]["presentation"]["template"], json!("popup-safe"));
    assert!(popup["result"].get("operation_id").is_none());
    assert!(popup_notes.is_empty());

    let message_id = trusted
        .send_request("command.execute", json!({ "input": "/review message" }))
        .await;
    let (message, message_notes) = trusted.read_until_response(message_id).await;
    assert_eq!(message["result"]["content"], json!("message-safe"));
    assert_eq!(message["result"]["presentation"]["target"], json!("message"));
    assert!(message["result"].get("operation_id").is_none());
    assert!(message_notes.is_empty());

    let mutate_id = trusted
        .send_request("command.execute", json!({ "input": "/review mutate" }))
        .await;
    let (mutate, mutate_notes) = trusted.read_until_response(mutate_id).await;
    let mutation_operation = assert_operation_envelope(&mutate).to_string();
    assert_eq!(mutate["result"]["outcome"]["content"], json!("mutation-receipt"));
    assert_eq!(
        mutate["result"]["outcome"]["presentation"]["target"],
        json!("message")
    );
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[mutation_operation.clone()]
    );
    assert!(mutate_notes.is_empty(), "caller receipts do not publish activity");

    let empty_preview_request_id = trusted
        .send_request("command.execute", json!({ "input": "/review preview-empty" }))
        .await;
    let (empty_preview, empty_preview_notes) =
        trusted.read_until_response(empty_preview_request_id).await;
    assert!(empty_preview["result"].get("operation_id").is_none());
    assert_eq!(
        empty_preview["result"]["content"],
        json!("confirmation-preview-empty")
    );
    assert!(empty_preview_notes.is_empty());
    let calls_after_empty_preview = lock_or_recover(&calls).clone();

    let no_pending_confirm_id = trusted
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    let (no_pending_confirm, no_pending_confirm_notes) =
        trusted.read_until_response(no_pending_confirm_id).await;
    assert_fixed_error(&no_pending_confirm, -32000, "Operation failed");
    assert!(no_pending_confirm.get("result").is_none());
    assert!(no_pending_confirm_notes.is_empty());
    assert_eq!(
        *lock_or_recover(&calls),
        calls_after_empty_preview,
        "a preview without a continuation cannot authorize confirmation"
    );

    let preview_a_request_id = trusted
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    let (preview_a, preview_a_notes) =
        trusted.read_until_response(preview_a_request_id).await;
    assert!(preview_a["result"].get("operation_id").is_none());
    assert_eq!(preview_a["result"]["presentation"]["target"], json!("popup"));
    assert!(!preview_a["result"]["content"]
        .as_str()
        .expect("value-free confirmation preview")
        .contains("private-config-value"));
    assert!(preview_a_notes.is_empty());
    trusted.read_confirmation_ready(preview_a_request_id).await;

    let preview_b_request_id = second
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    let (preview_b, preview_b_notes) =
        second.read_until_response(preview_b_request_id).await;
    assert!(preview_b["result"].get("operation_id").is_none());
    assert_eq!(preview_b["result"]["presentation"]["target"], json!("popup"));
    assert!(preview_b_notes.is_empty());
    second.read_confirmation_ready(preview_b_request_id).await;
    let calls_after_previews = lock_or_recover(&calls).clone();

    let unarmed_confirm_id = other
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    let (unarmed_confirm, unarmed_confirm_notes) =
        other.read_until_response(unarmed_confirm_id).await;
    assert_fixed_error(&unarmed_confirm, -32000, "Operation failed");
    assert!(unarmed_confirm.get("result").is_none());
    assert!(unarmed_confirm_notes.is_empty());
    assert_eq!(*lock_or_recover(&calls), calls_after_previews);

    let wrong_command_confirm_id = trusted
        .send_request("command.execute", json!({ "input": "/other confirm" }))
        .await;
    let (wrong_command_confirm, wrong_command_notes) =
        trusted.read_until_response(wrong_command_confirm_id).await;
    assert_fixed_error(&wrong_command_confirm, -32000, "Operation failed");
    assert!(wrong_command_confirm.get("result").is_none());
    assert!(wrong_command_notes.is_empty());

    let invalid_extra_param_id = trusted
        .send_request(
            "command.execute",
            json!({ "input": "/review mutate", "preview_id": "invalid" }),
        )
        .await;
    let (invalid_extra_param, invalid_extra_param_notes) =
        trusted.read_until_response(invalid_extra_param_id).await;
    assert_fixed_error(&invalid_extra_param, -32602, "Invalid params");
    assert!(invalid_extra_param.get("result").is_none());
    assert!(!invalid_extra_param.to_string().contains("invalid"));
    assert!(invalid_extra_param_notes.is_empty());
    assert_eq!(*lock_or_recover(&calls), calls_after_previews);
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[mutation_operation.clone()]
    );

    let replacement_dispatch_gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&replacement_dispatch_gate));
    let replacement_preview_request_id = trusted
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(
        Duration::from_secs(5),
        replacement_dispatch_gate.entered.acquire(),
    )
    .await
    .expect("replacement preview was not admitted")
    .expect("dispatch gate closed")
    .forget();

    let stale_confirm_gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&stale_confirm_gate));
    let stale_confirm_id = trusted
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), stale_confirm_gate.entered.acquire())
        .await
        .expect("confirmation for the superseded preview was not admitted")
        .expect("dispatch gate closed")
        .forget();

    replacement_dispatch_gate.proceed.add_permits(1);
    let (replacement_preview, replacement_preview_notes) =
        trusted.read_until_response(replacement_preview_request_id).await;
    assert!(replacement_preview["result"].get("operation_id").is_none());
    assert_eq!(
        replacement_preview["result"]["presentation"]["target"],
        json!("popup")
    );
    assert!(replacement_preview_notes.is_empty());
    trusted
        .read_confirmation_ready(replacement_preview_request_id)
        .await;
    let calls_after_replacement = lock_or_recover(&calls).clone();

    stale_confirm_gate.proceed.add_permits(1);
    let (stale_confirm, stale_confirm_notes) =
        trusted.read_until_response(stale_confirm_id).await;
    assert_fixed_error(&stale_confirm, -32000, "Operation failed");
    assert!(stale_confirm.get("result").is_none());
    assert!(stale_confirm_notes.is_empty());
    assert_eq!(*lock_or_recover(&calls), calls_after_replacement);
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[mutation_operation.clone()]
    );
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&replacement_dispatch_gate));
    replacement_dispatch_gate.proceed.add_permits(1);
    let confirm_id = trusted
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    let (confirm, confirm_notes) = trusted.read_until_response(confirm_id).await;
    let confirmation_operation = assert_operation_envelope(&confirm).to_string();
    assert_ne!(mutation_operation, confirmation_operation);
    assert_eq!(
        confirm["result"]["outcome"]["presentation"]["target"],
        json!("message")
    );
    assert!(!confirm.to_string().contains("private-config-value"));
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[mutation_operation.clone(), confirmation_operation.clone()]
    );
    assert!(confirm_notes.is_empty(), "caller receipts do not publish activity");

    replacement_dispatch_gate.proceed.add_permits(1);
    let replayed_confirm_id = trusted
        .send_request("command.execute", json!({ "input": "/review confirm" }))
        .await;
    let (replayed_confirm, replayed_confirm_notes) =
        trusted.read_until_response(replayed_confirm_id).await;
    assert_fixed_error(&replayed_confirm, -32000, "Operation failed");
    assert!(replayed_confirm.get("result").is_none());
    assert!(replayed_confirm_notes.is_empty());
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[mutation_operation.clone(), confirmation_operation.clone()]
    );

    replacement_dispatch_gate.proceed.add_permits(1);
    let second_confirm_id = second
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    let (second_confirm, second_confirm_notes) =
        second.read_until_response(second_confirm_id).await;
    let second_confirmation_operation = assert_operation_envelope(&second_confirm).to_string();
    assert_ne!(second_confirmation_operation, confirmation_operation);
    assert!(second_confirm_notes.is_empty());
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[
            mutation_operation.clone(),
            confirmation_operation.clone(),
            second_confirmation_operation,
        ]
    );
    let mut expected_calls = calls_after_replacement;
    expected_calls.push("confirm".to_string());
    expected_calls.push("confirm".to_string());
    assert_eq!(*lock_or_recover(&calls), expected_calls);

    let idle_gate = TestDispatchGate::new();
    idle_gate.proceed.add_permits(4);
    extension.set_handler_dispatch_gate_for_test(idle_gate);
    let calls_before_idless = lock_or_recover(&calls).len();
    trusted
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "command.execute",
            "params": { "input": "/review mutate" }
        }))
        .await;
    let health_id = trusted.send_request("health", json!({})).await;
    let (health, health_notes) = trusted.read_until_response(health_id).await;
    assert_eq!(health["result"]["status"], json!("ok"));
    assert!(health_notes.is_empty());
    assert_eq!(lock_or_recover(&calls).len(), calls_before_idless);

    let other_idless_calls = lock_or_recover(&calls).len();
    other
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "command.execute",
            "params": { "input": "/rev mutate" }
        }))
        .await;
    let health_id = other.send_request("health", json!({})).await;
    let (health, health_notes) = other.read_until_response(health_id).await;
    assert_eq!(health["result"]["status"], json!("ok"));
    assert!(health_notes.is_empty());
    assert_eq!(lock_or_recover(&calls).len(), other_idless_calls);

    scope.request_shutdown();
    finish_run(trusted_task)
        .await
        .expect("trusted stdio connection shutdown");
    finish_run(second_task)
        .await
        .expect("second trusted connection shutdown");
    finish_run(other_task)
        .await
        .expect("third accepted connection shutdown");
}

async fn read_caller_reload_activity(
    extension: &Arc<FrontendDaemonExtension>,
    scope: &Scope,
    client: &mut DuplexJsonClient,
    mut notifications: Vec<Value>,
) -> Value {
    extension
        .quiesce(scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain caller reload observations");
    while notifications
        .iter()
        .all(|frame| frame["method"] != "activity.completed")
    {
        assert!(
            notifications.len() < 2,
            "caller reload produced unrelated notifications: {notifications:?}"
        );
        notifications.push(client.read_next_frame().await);
    }
    let activities = notifications
        .iter()
        .filter(|frame| frame["method"] == "activity.completed")
        .collect::<Vec<_>>();
    assert_eq!(
        activities.len(),
        1,
        "the root owner publishes exactly one completion: {notifications:?}"
    );
    assert!(
        notifications
            .iter()
            .all(|frame| frame["method"] != "operation.message"),
        "the daemon must not synthesize an operation message: {notifications:?}"
    );
    activities[0].clone()
}

// Spec: DMN-ACC-14 / PROTO-API-08 / PROTO-API-12 / CCM-API-01.
#[tokio::test]
async fn caller_reload_preflight_rejects_missing_reloader_without_admission() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operations = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(CallerReloadFixtureCommand::new(
            &scope,
            Arc::clone(&calls),
            Arc::clone(&operations),
        )))
        .expect("register caller reload fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register caller reload registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

    let reload_id = client
        .send_request("command.execute", json!({ "input": "/probe-reload reload" }))
        .await;
    let (reload, reload_notifications) = client.read_until_response(reload_id).await;
    assert_fixed_error(&reload, -32000, "Operation failed");
    assert!(reload.get("result").is_none());
    assert!(reload_notifications.is_empty());
    assert!(lock_or_recover(&calls).is_empty());
    assert!(lock_or_recover(&operations).is_empty());

    let plain_id = client
        .send_request("command.execute", json!({ "input": "/probe-reload plain" }))
        .await;
    let (plain, plain_notifications) = client.read_until_response(plain_id).await;
    assert_eq!(plain["result"]["content"], json!("plain-safe"));
    assert!(plain["result"].get("operation_id").is_none());
    assert!(plain_notifications.is_empty());
    assert_eq!(lock_or_recover(&calls).as_slice(), &["plain".to_string()]);
    assert_eq!(
        lock_or_recover(&operations).as_slice(),
        &[ObservedCallerOperation {
            operation_id: None,
            source_id: None,
            completion_owner: false,
        }]
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// Spec: DMN-ACC-14 / PROTO-API-08 / PROTO-API-12 / CCM-API-01.
#[tokio::test]
async fn caller_reload_issues_connection_root_and_preserves_admitted_failure_ids() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let reloader = Arc::new(MockReloader::new(&scope));
    scope
        .register_service::<dyn OperationReloader>(reloader.clone())
        .expect("register operation reloader");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operations = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(CallerReloadFixtureCommand::new(
            &scope,
            Arc::clone(&calls),
            Arc::clone(&operations),
        )))
        .expect("register caller reload fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register caller reload registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

    let (subscription, subscription_notifications) = client
        .subscribe_global_events(&["activity.completed", "operation.message"])
        .await;
    assert!(subscription_notifications.is_empty());
    let source_id = subscription["result"]["source_id"]
        .as_str()
        .expect("global operation.message subscription source_id")
        .to_string();

    let plain_id = client
        .send_request("command.execute", json!({ "input": "/probe-reload plain" }))
        .await;
    let (plain, plain_notifications) = client.read_until_response(plain_id).await;
    assert_eq!(plain["result"]["content"], json!("plain-safe"));
    assert!(plain["result"].get("operation_id").is_none());
    assert!(plain_notifications.is_empty());
    assert_eq!(
        lock_or_recover(&operations).as_slice(),
        &[ObservedCallerOperation {
            operation_id: None,
            source_id: None,
            completion_owner: false,
        }]
    );

    let reload_id = client
        .send_request("command.execute", json!({ "input": "/probe-reload reload" }))
        .await;
    let (reload, reload_notifications) = client.read_until_response(reload_id).await;
    let reload_operation = assert_operation_envelope(&reload).to_string();
    assert_eq!(reload["result"]["outcome"]["content"], json!("reload-safe"));
    assert_eq!(reload["result"]["outcome"]["is_error"], json!(false));
    assert_eq!(
        lock_or_recover(&operations)[1],
        ObservedCallerOperation {
            operation_id: Some(reload_operation.clone()),
            source_id: Some(source_id.clone()),
            completion_owner: true,
        }
    );
    let reload_activity =
        read_caller_reload_activity(&extension, &scope, &mut client, reload_notifications).await;
    assert_eq!(
        reload_activity["params"]["operation_id"],
        json!(reload_operation)
    );
    assert_eq!(reload_activity["params"]["status"], json!("succeeded"));
    assert_eq!(reloader.calls.load(Ordering::SeqCst), 0);

    let failed_id = client
        .send_request(
            "command.execute",
            json!({ "input": "/probe-reload reload-fail" }),
        )
        .await;
    let (failed, failed_notifications) = client.read_until_response(failed_id).await;
    assert_eq!(failed["error"]["code"], json!(-32000));
    assert_eq!(failed["error"]["message"], json!("Operation failed"));
    let failed_data = failed["error"]["data"]
        .as_object()
        .expect("admitted caller reload failure carries correlation");
    assert_eq!(failed_data.len(), 1);
    let failed_operation = failed_data["operation_id"]
        .as_str()
        .expect("admitted caller reload failure operation_id")
        .to_string();
    assert_ne!(reload_operation, failed_operation);
    assert!(failed.get("result").is_none());
    assert_eq!(
        lock_or_recover(&operations)[2],
        ObservedCallerOperation {
            operation_id: Some(failed_operation.clone()),
            source_id: Some(source_id.clone()),
            completion_owner: true,
        }
    );
    let failed_activity =
        read_caller_reload_activity(&extension, &scope, &mut client, failed_notifications).await;
    assert_eq!(
        failed_activity["params"]["operation_id"],
        json!(failed_operation)
    );
    assert_eq!(failed_activity["params"]["status"], json!("failed"));
    assert_eq!(reloader.calls.load(Ordering::SeqCst), 0);

    let handler_error_id = client
        .send_request(
            "command.execute",
            json!({ "input": "/probe-reload reload-handler-error" }),
        )
        .await;
    let (handler_error, handler_error_notifications) =
        client.read_until_response(handler_error_id).await;
    assert_eq!(handler_error["error"]["code"], json!(-32000));
    assert_eq!(
        handler_error["error"]["message"],
        json!("Operation failed")
    );
    let error_data = handler_error["error"]["data"]
        .as_object()
        .expect("admitted caller reload failure carries correlation");
    assert_eq!(error_data.len(), 1);
    let handler_error_operation = error_data["operation_id"]
        .as_str()
        .expect("admitted caller reload failure operation_id")
        .to_string();
    assert_ne!(reload_operation, handler_error_operation);
    assert_ne!(failed_operation, handler_error_operation);
    assert!(handler_error.get("result").is_none());
    assert_eq!(
        lock_or_recover(&operations)[3],
        ObservedCallerOperation {
            operation_id: Some(handler_error_operation.clone()),
            source_id: Some(source_id),
            completion_owner: true,
        }
    );
    let handler_error_activity = read_caller_reload_activity(
        &extension,
        &scope,
        &mut client,
        handler_error_notifications,
    )
    .await;
    assert_eq!(
        handler_error_activity["params"]["operation_id"],
        json!(handler_error_operation)
    );
    assert_eq!(handler_error_activity["params"]["status"], json!("failed"));
    assert_eq!(reloader.calls.load(Ordering::SeqCst), 0);

    let direct_id = client.send_request("config.reload", json!({})).await;
    let (direct, direct_notifications) = client.read_until_response(direct_id).await;
    let direct_operation = assert_operation_envelope(&direct).to_string();
    assert_ne!(reload_operation, direct_operation);
    assert_ne!(failed_operation, direct_operation);
    assert_ne!(handler_error_operation, direct_operation);
    assert_eq!(direct["result"]["outcome"]["status"], json!("Applied"));
    assert_eq!(direct["result"]["outcome"]["version"], json!(11));
    assert_eq!(reloader.calls.load(Ordering::SeqCst), 1);
    let direct_activity = read_caller_reload_activity(
        &extension,
        &scope,
        &mut client,
        direct_notifications,
    )
    .await;
    assert_eq!(
        direct_activity["params"]["operation_id"],
        json!(direct_operation)
    );
    assert_eq!(direct_activity["params"]["status"], json!("succeeded"));
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &[
            "plain".to_string(),
            "reload".to_string(),
            "reload-fail".to_string(),
            "reload-handler-error".to_string(),
        ]
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// Spec: DMN-ACC-14 / PROTO-API-08.
#[tokio::test]
async fn command_complete_passes_raw_syntax_cursor_offsets_through() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(RpcRawSyntaxCommand::new()))
        .expect("register raw syntax fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register raw syntax registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

    let list_id = client.send_request("command.list", json!({})).await;
    let (list, list_notifications) = client.read_until_response(list_id).await;
    assert!(list_notifications.is_empty());
    let raw_spec = list["result"]
        .as_array()
        .expect("command list descriptors")
        .iter()
        .find(|spec| spec["name"] == json!("/probe-raw"))
        .expect("raw syntax descriptor");
    assert!(raw_spec.get("usage").is_none());
    assert_no_ansi(&list, "raw command list");
    let arguments = &raw_spec["grammar"]["alternatives"][0]["arguments"];
    assert!(arguments[0].get("raw_syntax").is_none());
    assert!(arguments[0].get("syntax_label").is_none());
    assert_eq!(arguments[1]["syntax_label"], json!("raw value"));
    assert_eq!(
        arguments[1]["raw_syntax"],
        json!({ "source_key": "test.values", "key_argument": "path" })
    );

    let path_id = client
        .send_request("command.complete", json!({ "input": "/probe-raw theme" }))
        .await;
    let (path, path_notifications) = client.read_until_response(path_id).await;
    assert!(path_notifications.is_empty());
    let path_candidate = path["result"]["candidates"]
        .as_array()
        .expect("path completion candidates")
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("theme.color"))
        .expect("path completion candidate");
    assert!(
        path_candidate.get("cursor_offset").is_none(),
        "ordinary segmented candidates omit cursor_offset: {path_candidate}"
    );

    let input = "/probe-raw theme.color \"";
    let raw_id = client
        .send_request("command.complete", json!({ "input": input }))
        .await;
    let (raw, raw_notifications) = client.read_until_response(raw_id).await;
    assert!(raw_notifications.is_empty());
    let raw_candidate = raw["result"]["candidates"]
        .as_array()
        .expect("raw syntax completion candidates")
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("\"\""))
        .expect("raw paired-quote candidate");
    assert_eq!(raw_candidate["cursor_offset"], json!(1));
    assert_eq!(raw_candidate["label"], json!("\"\""));
    assert_eq!(
        raw["result"]["replace_range"],
        json!([input.len() - 1, input.len()])
    );

    let command_id = client
        .send_request("command.complete", json!({ "input": "/" }))
        .await;
    let (command, command_notifications) = client.read_until_response(command_id).await;
    assert!(command_notifications.is_empty());
    let command_candidate = command["result"]["candidates"]
        .as_array()
        .expect("command completion candidates")
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("/probe-raw"))
        .expect("raw syntax command candidate");
    assert_eq!(
        command_candidate["label"],
        json!("/probe-raw <path> <raw value>")
    );
    assert_eq!(
        command_candidate["description"],
        json!("raw syntax completion fixture")
    );
    assert_no_ansi(&command, "raw command completion");

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

#[tokio::test]
async fn admitted_caller_confirmation_survives_stop_ingress() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operation_ids = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(CallerFixtureCommand::new(
            "/review",
            "/rev",
            "private-config-value",
            Arc::clone(&calls),
            Arc::clone(&operation_ids),
        )))
        .expect("register caller-bound fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register caller command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

    let preview_request_id = client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    let (preview, preview_notes) = client.read_until_response(preview_request_id).await;
    assert!(preview["result"].get("operation_id").is_none());
    assert!(preview_notes.is_empty());
    client.read_confirmation_ready(preview_request_id).await;

    let confirm_dispatch_gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&confirm_dispatch_gate));
    let confirm_request_id = client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), confirm_dispatch_gate.entered.acquire())
        .await
        .expect("matching confirmation was not admitted")
        .expect("dispatch gate closed")
        .forget();
    let late_preview_dispatch_gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&late_preview_dispatch_gate));
    let late_preview_request_id = client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), late_preview_dispatch_gate.entered.acquire())
        .await
        .expect("post-seal preview was not admitted")
        .expect("dispatch gate closed")
        .forget();
    assert_eq!(lock_or_recover(&calls).as_slice(), &["preview".to_string()]);
    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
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
    tokio::time::timeout(Duration::from_secs(5), drain_entered.acquire())
        .await
        .expect("DrainProducers did not start")
        .expect("drain entry signal closed")
        .forget();
    assert_pending_once(drain.as_mut());
    confirm_dispatch_gate.proceed.add_permits(1);

    let (confirm, confirm_notes) = client.read_until_response(confirm_request_id).await;
    let confirmation_operation = assert_operation_envelope(&confirm).to_string();
    assert_eq!(
        confirm["result"]["outcome"]["content"],
        json!("confirmation-receipt")
    );
    assert!(confirm_notes.is_empty());
    assert_pending_once(drain.as_mut());

    late_preview_dispatch_gate.proceed.add_permits(1);
    let (late_preview, late_preview_notes) =
        client.read_until_response(late_preview_request_id).await;
    assert!(late_preview["result"].get("operation_id").is_none());
    assert_eq!(
        late_preview["result"]["content"],
        json!("confirmation-preview")
    );
    assert!(late_preview_notes.is_empty());

    tokio::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .expect("DrainProducers did not finish admitted work")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &[
            "preview".to_string(),
            "confirm".to_string(),
            "preview".to_string()
        ]
    );
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[confirmation_operation]
    );

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("DrainObservers");
    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("daemon connection shutdown");
    let remaining_frames = client.read_remaining_frames().await;
    assert!(
        remaining_frames
            .iter()
            .all(|frame| frame["method"].as_str() != Some("command.confirmation_ready")),
        "an admitted preview completed after StopIngress and must not publish readiness"
    );
}

// Spec: DMN-ACC-13.
#[tokio::test]
async fn session_update_model_sets_clears_and_preserves_metadata() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let (mut client, serve_task) = creator_client(&scope).await;
    let session_id = client.create_session("models").await;
    let mut operation_ids = std::collections::HashSet::new();

    let set_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "model": "provider/model:high",
                "fallbacks": ["backup/first:low", "backup/second:default"]
            }),
        )
        .await;
    let (set, _) = client.read_until_response(set_id).await;
    assert!(operation_ids.insert(assert_operation_envelope(&set).to_string()));
    assert_eq!(set["result"]["outcome"]["session_id"], json!(session_id));
    assert_eq!(set["result"]["outcome"]["metadata"]["model"], json!("provider/model:high"));
    assert_eq!(
        set["result"]["outcome"]["metadata"]["model_fallbacks"],
        json!("backup/first:low,backup/second:default")
    );
    assert_eq!(set["result"]["outcome"]["metadata"]["client"], json!("models"));

    let model_only_id = client
        .send_request(
            "session.update_model",
            json!({ "session_id": session_id.as_str(), "model": "provider/next:medium" }),
        )
        .await;
    let (model_only, _) = client.read_until_response(model_only_id).await;
    assert!(operation_ids.insert(assert_operation_envelope(&model_only).to_string()));
    assert_eq!(
        model_only["result"]["outcome"]["metadata"]["model"],
        json!("provider/next:medium")
    );
    assert_eq!(
        model_only["result"]["outcome"]["metadata"]["model_fallbacks"],
        json!("backup/first:low,backup/second:default")
    );

    let fallbacks_only_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "fallbacks": ["backup/third:default"]
            }),
        )
        .await;
    let (fallbacks_only, _) = client.read_until_response(fallbacks_only_id).await;
    assert!(operation_ids.insert(assert_operation_envelope(&fallbacks_only).to_string()));
    assert_eq!(
        fallbacks_only["result"]["outcome"]["metadata"]["model"],
        json!("provider/next:medium")
    );
    assert_eq!(
        fallbacks_only["result"]["outcome"]["metadata"]["model_fallbacks"],
        json!("backup/third:default")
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
    assert!(operation_ids.insert(assert_operation_envelope(&cleared).to_string()));
    let cleared_metadata = &cleared["result"]["outcome"]["metadata"];
    assert_eq!(
        cleared_metadata["model"],
        json!("openai/gpt-4o-mini:default")
    );
    assert_eq!(cleared_metadata["model_fallbacks"], json!(""));
    assert_eq!(cleared_metadata["client"], json!("models"));

    let set_fallbacks_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "fallbacks": ["backup/fourth:default"]
            }),
        )
        .await;
    let (set_fallbacks, _) = client.read_until_response(set_fallbacks_id).await;
    assert!(operation_ids.insert(assert_operation_envelope(&set_fallbacks).to_string()));
    assert_eq!(
        set_fallbacks["result"]["outcome"]["metadata"]["model_fallbacks"],
        json!("backup/fourth:default")
    );
    let clear_empty_fallbacks_id = client
        .send_request(
            "session.update_model",
            json!({ "session_id": session_id.as_str(), "fallbacks": [] }),
        )
        .await;
    let (empty_fallbacks_cleared, _) = client.read_until_response(clear_empty_fallbacks_id).await;
    assert!(operation_ids.insert(assert_operation_envelope(&empty_fallbacks_cleared).to_string()));
    assert_eq!(
        empty_fallbacks_cleared["result"]["outcome"]["metadata"]["model_fallbacks"],
        json!("")
    );
    assert_eq!(
        empty_fallbacks_cleared["result"]["outcome"]["metadata"]["client"],
        json!("models")
    );
    assert_eq!(operation_ids.len(), 6);

    let saved = controller.sessions().remove(0);
    assert_eq!(
        saved.metadata.get("model").map(String::as_str),
        Some("openai/gpt-4o-mini:default")
    );
    assert_eq!(
        saved.metadata.get("model_fallbacks").map(String::as_str),
        Some("")
    );
    assert_eq!(saved.metadata.get("client").map(String::as_str), Some("models"));

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio connection shutdown");
}

// DMN-API-03: preset patches preserve order and session isolation.
#[tokio::test]
async fn session_update_model_expands_presets_atomically() {
    let config = DaemonConfig { transport: DaemonTransport::StdioNdjson, ..DaemonConfig::default() };
    let mut config_document = document(&config);
    config_document.insert("agent_runtime".to_string(), json!({
        "model_presets": {
            "fast": ["primary/one:default", "backup/two:default"],
            "extra": ["primary/one:default", "backup/two:default", "backup/three:default"]
        }
    }));
    let scope = Scope::new_root(config_document);
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller.clone()).expect("register controller");
    let (mut client, serve_task) = creator_client(&scope).await;
    let first = client.create_session("first").await;
    let second = client.create_session("second").await;
    let id = client.send_request("session.update_model", json!({
        "session_id": first, "model": "@fast", "fallbacks": ["@extra"]
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert_eq!(response["result"]["outcome"]["metadata"]["model"], json!("primary/one:default"));
    assert_eq!(response["result"]["outcome"]["metadata"]["model_fallbacks"], json!("backup/two:default,backup/three:default"));
    let id = client.send_request("session.update_model", json!({
        "session_id": first, "model": "primary/one:default", "fallbacks": ["@extra"]
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert_eq!(response["result"]["outcome"]["metadata"]["model_fallbacks"], json!("backup/two:default,backup/three:default"));
    let id = client.send_request("session.update_model", json!({
        "session_id": first, "fallbacks": ["@extra"]
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert_eq!(response["result"]["outcome"]["metadata"]["model_fallbacks"], json!("backup/two:default,backup/three:default"));
    let id = client.send_request("session.update_model", json!({
        "session_id": first, "model": "@fast"
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert_eq!(response["result"]["outcome"]["metadata"]["model_fallbacks"], json!("backup/two:default,backup/three:default"));
    let id = client.send_request("session.update_model", json!({
        "session_id": first, "model": "@fast", "fallbacks": null
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert_eq!(response["result"]["outcome"]["metadata"]["model_fallbacks"], json!("backup/two:default"));
    let id = client.send_request("session.update_model", json!({
        "session_id": first, "model": "@missing"
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert_fixed_error(&response, -32602, "Invalid params");
    let sessions = controller.sessions();
    let other = sessions.iter().find(|session| session.session_id.0 == second).expect("other session");
    assert!(!other.metadata.contains_key("model"));
    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
}

// DMN-API-03, PROTO-API-14: inline images reach the runtime in wire order.
#[tokio::test]
async fn turn_submit_passes_inline_images_without_decoding() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller.clone()).expect("register controller");
    let (mut client, serve_task) = creator_client(&scope).await;
    let session_id = client.create_session("images").await;
    let id = client.send_request("turn.submit", json!({
        "session_id": session_id,
        "input": "inspect",
        "images": [
            { "mime_type": "image/png", "data_base64": "Zmlyc3Q=" },
            { "mime_type": "image/jpeg", "data_base64": "c2Vjb25k" }
        ]
    })).await;
    let (response, _) = client.read_until_response(id).await;
    assert!(response.get("result").is_some());
    let submitted = lock_or_recover(&controller.submitted_images);
    assert_eq!(submitted.len(), 1);
    assert!(matches!(&submitted[0][..], [
        rcode_protocol::ImageInput::Inline(first),
        rcode_protocol::ImageInput::Inline(second)
    ] if first.mime_type == "image/png" && first.data_base64 == "Zmlyc3Q="
        && second.mime_type == "image/jpeg" && second.data_base64 == "c2Vjb25k"));
    drop(submitted);
    let invalid = client.send_request("turn.submit", json!({
        "session_id": session_id,
        "input": "inspect",
        "images": [{ "mime_type": "image/png" }]
    })).await;
    let (response, _) = client.read_until_response(invalid).await;
    assert_fixed_error(&response, -32602, "Invalid params");
    assert_eq!(lock_or_recover(&controller.submitted_images).len(), 1);
    
    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
}

// Spec: DMN-ACC-13.
#[tokio::test]
async fn session_update_model_rejects_invalid_specs() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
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
                "fallbacks": ["backup/valid:default", "invalid-fallback"]
            }),
        )
        .await;
    let (invalid_fallback, _) = client.read_until_response(invalid_fallback_id).await;
    assert_eq!(invalid_fallback["error"]["code"], json!(-32602));

    let suffixless_model_id = client
        .send_request(
            "session.update_model",
            json!({ "session_id": session_id.as_str(), "model": "provider/model" }),
        )
        .await;
    let (suffixless_model, _) = client.read_until_response(suffixless_model_id).await;
    assert_eq!(suffixless_model["error"]["code"], json!(-32602));

    let suffixless_fallback_id = client
        .send_request(
            "session.update_model",
            json!({
                "session_id": session_id.as_str(),
                "fallbacks": ["backup/suffixless"]
            }),
        )
        .await;
    let (suffixless_fallback, _) = client.read_until_response(suffixless_fallback_id).await;
    assert_eq!(suffixless_fallback["error"]["code"], json!(-32602));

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
    initialize_daemon(&extension, &scope).await;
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
    assert_fixed_error(&oversized_error, -32600, "Invalid Request");

    noisy.write_raw_line(b"this is not json").await;
    let parse_error = noisy
        .read_frame()
        .await
        .expect("read parse error")
        .expect("parse error frame");
    assert_fixed_error(&parse_error, -32700, "Parse error");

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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    let outcome = authority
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
    let rejection = authority
        .propose_reload(&scope, document(&invalid))
        .await
        .expect_err("invalid interval must be rejected");
    let reason = match rejection {
        CoreError::ConfigReloadRejected { reason } => reason,
        other => panic!("expected ConfigReloadRejected, got {other}"),
    };
    assert_eq!(reason.owner(), "frontend_daemon");
    assert_eq!(reason.field(), "frontend.daemon.schedules[*].interval_secs");
    assert_eq!(reason.code(), "range");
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
    initialize_daemon(&extension, &scope).await;
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(path.exists(), "unix socket file must exist after post_init");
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
#[cfg(unix)]
struct LaterPostInitFailure {
    socket_path: std::path::PathBuf,
    saw_bound_socket: Arc<AtomicBool>,
}

#[cfg(unix)]
#[async_trait::async_trait]
impl Extension for LaterPostInitFailure {
    fn name(&self) -> &str {
        "later_post_init_failure"
    }

    fn after(&self) -> &[&str] {
        &["frontend_daemon"]
    }

    async fn post_init(&self, _scope: &Scope) -> CoreResult<()> {
        self.saw_bound_socket
            .store(self.socket_path.exists(), Ordering::SeqCst);
        Err(CoreError::External {
            extension: self.name().to_string(),
            message: "controlled post_init failure".to_string(),
        })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn later_post_init_failure_cleans_up_the_daemon_socket() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("rcode-daemon.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        ..DaemonConfig::default()
    };
    let daemon = Arc::new(FrontendDaemonExtension::new());
    let failure = Arc::new(LaterPostInitFailure {
        socket_path: path.clone(),
        saw_bound_socket: Arc::new(AtomicBool::new(false)),
    });
    let daemon_extension: Arc<dyn Extension> = daemon.clone();
    let failure_extension: Arc<dyn Extension> = failure.clone();
    let engine = EngineBuilder::new()
        .with_initial_config(raw_daemon_document(
            serde_json::to_value(config).expect("serialize daemon config"),
        ))
        .register_arc(daemon_extension)
        .expect("register daemon")
        .register_arc(failure_extension)
        .expect("register later failing extension")
        .build()
        .expect("build the controlled composition");

    let error = engine
        .init()
        .await
        .expect_err("the later post_init callback must fail startup");
    assert!(error.to_string().contains("controlled post_init failure"));
    assert!(
        failure.saw_bound_socket.load(Ordering::SeqCst),
        "the daemon socket must be bound before the later callback fails"
    );
    assert!(!path.exists(), "startup rollback must unlink the daemon socket");
    assert_eq!(
        daemon.bound_endpoint(),
        None,
        "shutdown must clear the published endpoint after rollback"
    );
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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    scope
        .register_service::<dyn SessionController>(Arc::new(MockController::new(&scope)))
        .expect("register session controller");
    let clock = Arc::new(TestClock::default());
    let extension = Arc::new(FrontendDaemonExtension::new());
    let clock_for_daemon = Arc::clone(&clock);
    let clock_for_daemon: Arc<dyn MonotonicClock> = clock_for_daemon;
    extension.set_clock_for_test(clock_for_daemon);
    initialize_daemon(&extension, &scope).await;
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
    let outcome = authority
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
    let rejection = authority
        .propose_reload(&scope, document(&invalid))
        .await
        .expect_err("zero burst must be rejected");
    let reason = match rejection {
        CoreError::ConfigReloadRejected { reason } => reason,
        other => panic!("expected ConfigReloadRejected, got {other}"),
    };
    assert_eq!(reason.owner(), "frontend_daemon");
    assert_eq!(reason.field(), "frontend.daemon.max_request_burst");
    assert_eq!(reason.code(), "range");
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
    ConfigSourceAuthority,
    tokio::task::JoinHandle<CoreResult<()>>,
    SocketAddr,
) {
    let (scope, authority) = Scope::new_root_with_config_source(document(config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    let test_clock: Arc<dyn MonotonicClock> = clock;
    extension.set_clock_for_test(test_clock);
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    (extension, scope, authority, run_task, addr)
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
    let (_extension, scope, _authority, run_task, addr) =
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
    let (extension, scope, authority, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 5).await;
    clock.advance(Duration::from_millis(100));
    let reloaded = DaemonConfig {
        max_requests_per_second: 20,
        ..config.clone()
    };
    let outcome = authority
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
    let (extension, scope, authority, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 1).await;
    let reloaded = DaemonConfig {
        max_request_burst: 4,
        ..config.clone()
    };
    let outcome = authority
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
    let outcome = authority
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
    let (extension, scope, authority, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 15).await;
    let mut reloaded = config.clone();

    clock.advance(Duration::from_millis(100));
    reloaded.max_requests_per_second = 20;
    let outcome = authority
        .propose_reload(&scope, document(&reloaded))
        .await
        .expect("first rate reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert_eq!(extension.active_config_for_test().max_requests_per_second, 20);

    clock.advance(Duration::from_millis(100));
    reloaded.max_requests_per_second = 30;
    let outcome = authority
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
    let (extension, scope, authority, run_task, addr) =
        start_rate_test_daemon(&config, Arc::clone(&clock)).await;
    let mut client = tcp_client(addr).await;

    assert_admitted(&mut client, 5).await;
    clock.advance(Duration::from_millis(100));
    let pending = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&pending))
        .await
        .expect("a schema-valid connection-type change is pending");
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

/// Holds the config-store commit write gate so a frame can pause in admission before debit.
struct TestConfigCommitGate {
    entered: Arc<Semaphore>,
    released: Mutex<bool>,
    changed: Condvar,
}

impl TestConfigCommitGate {
    fn new() -> Self {
        Self {
            entered: Arc::new(Semaphore::new(0)),
            released: Mutex::new(false),
            changed: Condvar::new(),
        }
    }

    fn park(&self) {
        self.entered.add_permits(1);
        let mut released = lock_or_recover(&self.released);
        while !*released {
            released = self
                .changed
                .wait(released)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn release(&self) {
        *lock_or_recover(&self.released) = true;
        self.changed.notify_all();
    }
}

struct AdmissionSignalForTest {
    armed: AtomicBool,
    waiting_for_result: AtomicBool,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    completed: Arc<Semaphore>,
}

impl crate::rpc::FrameAdmissionProbe for AdmissionSignalForTest {
    fn before_config_admit<'a>(&'a self) -> rcode_core::BoxFuture<'a, ()> {
        Box::pin(async move {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.waiting_for_result.store(true, Ordering::SeqCst);
                self.entered.add_permits(1);
                let _permit = self
                    .release
                    .acquire()
                    .await
                    .expect("pre-admission gate open");
            }
        })
    }

    fn after_config_admit(&self) {
        if self.waiting_for_result.swap(false, Ordering::SeqCst) {
            self.completed.add_permits(1);
        }
    }
}
impl AdmissionSignalForTest {
    fn new_unarmed() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false),
            waiting_for_result: AtomicBool::new(false),
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            completed: Arc::new(Semaphore::new(0)),
        })
    }

    fn arm(&self) {
        assert!(!self.armed.swap(true, Ordering::SeqCst));
    }

    async fn wait_until_entered(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.acquire())
            .await
            .expect("frame admission did not reach its barrier")
            .expect("frame admission barrier closed")
            .forget();
    }

    fn release_one(&self) {
        self.release.add_permits(1);
    }

    async fn wait_until_admitted(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.completed.acquire())
            .await
            .expect("frame admission did not finish")
            .expect("frame admission completion signal closed")
            .forget();
    }
}


struct ReleaseTestConfigCommitGate(Arc<TestConfigCommitGate>);

impl Drop for ReleaseTestConfigCommitGate {
    fn drop(&mut self) {
        self.0.release();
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
    let (extension, scope, authority, run_task, addr) =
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
        authority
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
#[tokio::test]
async fn stop_ingress_discards_confirmed_delete_parked_before_token_debit() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 100,
        max_request_burst: 100,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let admission_entered = Arc::new(Semaphore::new(0));
    let admission_release = Arc::new(Semaphore::new(0));
    let admission_completed = Arc::new(Semaphore::new(0));
    let admission_signal = Arc::new(AdmissionSignalForTest {
        armed: AtomicBool::new(false),
        waiting_for_result: AtomicBool::new(false),
        entered: Arc::clone(&admission_entered),
        release: Arc::clone(&admission_release),
        completed: Arc::clone(&admission_completed),
    });
    scope
        .register_service::<dyn crate::rpc::FrameAdmissionProbe>(admission_signal.clone())
        .expect("register pre-admission signal");
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.init(&scope).await.expect("init daemon");

    let commit_gate = Arc::new(TestConfigCommitGate::new());
    let _release_gate_on_drop = ReleaseTestConfigCommitGate(Arc::clone(&commit_gate));
    let observer_gate = Arc::clone(&commit_gate);
    scope
        .config_store()
        .register_observer("frontend_daemon_test.owner_safety_gate", move |_, _| {
            observer_gate.park();
        })
        .expect("register config commit gate");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    extension
        .post_init(&scope)
        .await
        .expect("post-init daemon");
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let (session_id, _, create_notifications) =
        client.create_session_with_response("parked-delete").await;
    assert!(create_notifications.is_empty());
    let (subscription, subscribe_notifications) = client
        .subscribe_session_events(
            &session_id,
            &["activity.completed", "session.closed", "session.deleted"],
        )
        .await;
    assert_eq!(
        subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(subscribe_notifications.is_empty());

    let reloaded = DaemonConfig {
        max_request_burst: 101,
        ..config.clone()
    };
    let (reload_complete, reload_result) = tokio::sync::oneshot::channel();
    let reload_scope = scope.clone();
    let reload_task = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build config reload runtime");
        let outcome = runtime.block_on(async move {
            authority
                .propose_reload(&reload_scope, document(&reloaded))
                .await
        });
        let _ = reload_complete.send(outcome);
    });
    tokio::time::timeout(Duration::from_secs(5), commit_gate.entered.acquire())
        .await
        .expect("config commit did not reach the admission gate")
        .expect("config commit gate closed")
        .forget();

    admission_signal.armed.store(true, Ordering::SeqCst);
    let _delete_request = client
        .send_request(
            "session.delete",
            json!({ "session_id": session_id, "confirm": true }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), admission_entered.acquire())
        .await
        .expect("confirmed delete did not reach the pre-admission signal")
        .expect("pre-admission signal closed")
        .forget();

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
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
    tokio::time::timeout(Duration::from_secs(5), drain_entered.acquire())
        .await
        .expect("DrainProducers did not start")
        .expect("drain entry signal closed")
        .forget();
    tokio::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .expect("DrainProducers waited for an unadmitted frame")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");

    commit_gate.release();
    let reload_outcome = tokio::time::timeout(Duration::from_secs(5), reload_result)
        .await
        .expect("config reload timed out")
        .expect("config reload thread panicked")
        .expect("config reload failed");
    reload_task.join().expect("config reload thread panicked");
    assert_eq!(reload_outcome.status, ConfigReloadStatus::Applied);
    admission_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), admission_completed.acquire())
        .await
        .expect("confirmed delete did not finish its admission attempt")
        .expect("pre-admission completion signal closed")
        .forget();
    let drain_entered_after_release = Arc::new(Semaphore::new(0));
    extension.set_drain_entered_for_test(Arc::clone(&drain_entered_after_release));
    let drain_extension = Arc::clone(&extension);
    let drain_scope = scope.clone();
    let mut drain = Box::pin(tokio::spawn(async move {
        drain_extension
            .quiesce(&drain_scope, QuiescePhase::DrainProducers)
            .await
    }));
    tokio::time::timeout(Duration::from_secs(5), drain_entered_after_release.acquire())
        .await
        .expect("post-admission DrainProducers did not start")
        .expect("post-admission drain signal closed")
        .forget();
    tokio::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .expect("post-admission DrainProducers did not finish")
        .expect("post-admission DrainProducers task panicked")
        .expect("post-admission DrainProducers");

    assert_eq!(controller.delete_call_count(), 0, "delete handler never ran");
    assert_eq!(controller.sessions().len(), 1, "session metadata remains stored");
    assert!(
        controller
            .session_scope(&SessionId::new(session_id.clone()))
            .is_some(),
        "live session scope remains attached"
    );
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    client.assert_closed_without_frame().await;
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

/// Binds an occupied loopback listener and returns its address port (`DMN-ACC-23`).
fn bind_occupied_tcp_listener() -> (std::net::TcpListener, u16) {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .expect("bind occupied loopback listener");
    let port = listener
        .local_addr()
        .expect("occupied listener address")
        .port();
    (listener, port)
}

/// Reserves then releases an ephemeral loopback port for a live target switch.
fn free_tcp_port() -> u16 {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .expect("bind free port probe");
    let port = listener
        .local_addr()
        .expect("free port probe address")
        .port();
    drop(listener);
    port
}

fn loopback_endpoint(port: u16) -> BoundEndpoint {
    BoundEndpoint::Tcp(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port))
}

/// Waits for the committed target to report a bind failure while the old endpoint stays active.
async fn wait_for_transport_failure(
    extension: &FrontendDaemonExtension,
    target: &DaemonTransport,
    bound: &BoundEndpoint,
) -> TransportStatus {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = extension.transport_status() {
            if &status.target == target
                && status.bound.as_ref() == Some(bound)
                && status.error.is_some()
            {
                return status;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon never reported a bind failure for {target:?}: {:?}",
            extension.transport_status()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits for asynchronous retry/activation to publish `bound` with the error cleared.
async fn wait_for_transport_bound(
    extension: &FrontendDaemonExtension,
    target: &DaemonTransport,
    bound: &BoundEndpoint,
) -> TransportStatus {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = extension.transport_status() {
            if &status.target == target
                && status.bound.as_ref() == Some(bound)
                && status.error.is_none()
            {
                return status;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon never activated {bound:?}: {:?}",
            extension.transport_status()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until a switched-away TCP listener refuses new connections.
async fn wait_until_tcp_refuses(addr: SocketAddr) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if TcpStream::connect(addr).await.is_err() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "old TCP listener at {addr} kept accepting connections"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    controller.configure_turn_fixture(2, false);
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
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
    let outcome = authority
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

    // Direct turn outcomes remain available after the connection limit shrinks.
    for (index, client) in [&mut first, &mut second, &mut third]
        .into_iter()
        .enumerate()
    {
        let session = client.create_session(&format!("grandfathered-{index}")).await;
        let (subscribe, _) = client
            .subscribe_session_events(
                &session,
                &[
                    "activity.completed",
                    "session.turn.completed",
                    "session.turn.started",
                    "subagent.event",
                    "tool.event",
                    "turn.chunk",
                ],
            )
            .await;
        assert_eq!(subscribe["result"]["scope"], json!({ "session_id": session }));
        let (response, mut notifications) = client.submit_turn(&session, "after shrink").await;
        assert_operation_envelope(&response);
        assert_eq!(
            response["result"]["outcome"]["turn"]["status"].as_str(),
            Some("completed")
        );
        assert_eq!(
            response["result"]["outcome"]["turn"]["session_id"].as_str(),
            Some(session.as_str())
        );
        extension
            .quiesce(&scope, QuiescePhase::DrainObservers)
            .await
            .expect("drain session observer notifications");
        while notifications.len() < 9 {
            notifications.push(client.read_next_frame().await);
        }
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
}

#[tokio::test]
async fn in_flight_capacity_rejects_the_65th_action_before_owner_dispatch() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 2,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    assert_eq!(client.health().await["result"]["status"], "ok");
    let gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&gate));
    let mut ids = Vec::with_capacity(64);
    for index in 0..64 {
        ids.push(
            client
                .send_request(
                    "session.create",
                    json!({ "title": format!("capacity-{index}") }),
                )
                .await,
        );
    }
    tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire_many(64))
        .await
        .expect("not all 64 dispatch slots were occupied")
        .expect("dispatch gate closed")
        .forget();
    assert!(
        controller.sessions().is_empty(),
        "owner work remains parked before dispatch"
    );

    let rejected_id = client
        .send_request("session.create", json!({ "title": "capacity-65" }))
        .await;
    let (rejected, notifications) = client.read_until_response(rejected_id).await;
    assert_fixed_error(&rejected, -32030, "Request capacity exceeded");
    assert!(notifications.is_empty());
    assert!(
        controller.sessions().is_empty(),
        "capacity rejection has no owner effect"
    );

    gate.proceed.add_permits(64);
    let (responses, notifications) = client.read_until_responses(&ids).await;
    assert!(notifications.is_empty());
    assert_eq!(responses.len(), 64);
    let mut operation_ids = BTreeSet::new();
    let mut session_ids = BTreeSet::new();
    for response in &responses {
        operation_ids.insert(assert_operation_envelope(response).to_string());
        assert!(
            session_ids.insert(
                response["result"]["outcome"]["meta"]["session_id"]
                    .as_str()
                    .expect("created session ID")
                    .to_string()
            )
        );
    }
    assert_eq!(operation_ids.len(), 64);
    assert_eq!(session_ids.len(), 64);
    assert_eq!(controller.sessions().len(), 64);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}
// --- DMN-ACC-06: scoped session lifecycle notifications ---

#[tokio::test]
async fn event_subscriptions_are_explicit_scoped_and_retain_deletion_only_access() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let (session_id, create, create_notifications) =
        client.create_session_with_response("explicit-events").await;
    assert_operation_envelope(&create);
    assert!(create_notifications.is_empty(), "create grants no event access");

    let invalid_selectors = [
        json!({ "session_id": session_id, "events": [] }),
        json!({ "session_id": session_id, "events": ["session.closed", "session.closed"] }),
        json!({ "session_id": session_id, "events": ["session.created", "unknown.event"] }),
        json!({ "session_id": session_id, "global": true, "events": ["session.deleted"] }),
        json!({ "events": ["session.deleted"] }),
        json!({ "session_id": session_id, "events": ["session.deleted"], "extra": true }),
        json!({ "global": 1, "events": ["activity.completed"] }),
    ];
    for params in invalid_selectors {
        let id = client.send_request("events.subscribe", params).await;
        let (response, _) = client.read_until_response(id).await;
        assert_fixed_error(&response, -32602, "Invalid params");
    }

    let old_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("created live session scope");
    client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "events.subscribe",
            "params": { "session_id": session_id, "events": ["session.created"] }
        }))
        .await;
    old_scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &old_scope,
            "frontend_daemon_test",
            None,
            SessionCreatedEvent {
                meta: controller.active_meta(&SessionId::new(session_id.clone())).unwrap(),
                scope_id: old_scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("publish pre-subscription lifecycle event");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain pre-subscription event");

    let (subscribe, subscribe_notifications) = client
        .subscribe_session_events(
            &session_id,
            &[
                "activity.completed",
                "session.closed",
                "session.deleted",
                "session.metadata_updated",
            ],
        )
        .await;
    assert_eq!(
        subscribe["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert_eq!(
        subscribe["result"]["events"],
        json!([
            "activity.completed",
            "session.closed",
            "session.deleted",
            "session.metadata_updated"
        ])
    );
    assert!(subscribe_notifications.is_empty(), "subscriptions do not replay");

    scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &scope,
            "frontend_daemon_test",
            None,
            rcode_protocol::SessionClosedEvent {
                session_id: SessionId::new(session_id.clone()),
                reason: "root-payload-spoof".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("publish root-scoped matching payload");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain root-scoped event");

    let close_id = client
        .send_request(
            "session.close",
            json!({ "session_id": session_id, "reason": "closed" }),
        )
        .await;
    let (close, mut close_notifications) = client.read_until_response(close_id).await;
    let close_operation = assert_operation_envelope(&close).to_string();
    assert_eq!(close["result"]["outcome"], json!({ "closed": true }));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain scoped close event");
    while !close_notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("session.closed")
            && notification["params"]["operation_id"].as_str() == Some(&close_operation)
    }) {
        close_notifications.push(client.read_next_frame().await);
    }
    let close_events: Vec<_> = close_notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("session.closed"))
        .collect();
    assert!(!close_notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("session.created")
    }));
    assert_eq!(close_events.len(), 1, "root scope cannot route by payload ID");
    assert_correlated_session_notification(
        close_events[0],
        "session.closed",
        &session_id,
        &close_operation,
    );

    let replacement_scope = controller.replace_session_scope(&SessionId::new(session_id.clone()));
    replacement_scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &replacement_scope,
            "frontend_daemon_test",
            None,
            SessionCreatedEvent {
                meta: controller.active_meta(&SessionId::new(session_id.clone())).unwrap(),
                scope_id: replacement_scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("publish replacement incarnation event");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain replacement event");

    let delete_id = client
        .send_request(
            "session.delete",
            json!({ "session_id": session_id, "confirm": true }),
        )
        .await;
    let (delete, mut delete_notifications) = client.read_until_response(delete_id).await;
    let delete_operation = assert_operation_envelope(&delete).to_string();
    assert_ne!(close_operation, delete_operation);
    assert_eq!(
        delete["result"]["outcome"],
        json!({
            "session_id": session_id,
            "status": "deleted",
            "was_live": true
        })
    );
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain retained deletion event");
    while !delete_notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("session.deleted")
            && notification["params"]["operation_id"].as_str() == Some(&delete_operation)
    }) {
        delete_notifications.push(client.read_next_frame().await);
    }
    let deleted: Vec<_> = delete_notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("session.deleted"))
        .collect();
    assert_eq!(deleted.len(), 1, "only retained deletion access survives close");
    assert_correlated_session_notification(
        deleted[0],
        "session.deleted",
        &session_id,
        &delete_operation,
    );
    assert!(!delete_notifications.iter().any(|notification| {
        notification["method"].as_str() == Some("session.created")
    }));

    let replacement_subscribe_id = client
        .send_request(
            "events.subscribe",
            json!({ "session_id": session_id, "events": ["session.created"] }),
        )
        .await;
    let (replacement_subscribe, _) = client.read_until_response(replacement_subscribe_id).await;
    assert_fixed_error(
        &replacement_subscribe,
        -32000,
        "Operation failed",
    );
    let (unsubscribe, _) = client
        .unsubscribe_session_events(&session_id, &["session.deleted"])
        .await;
    assert_eq!(
        unsubscribe["result"],
        json!({
            "scope": { "session_id": session_id },
            "events": ["session.deleted"]
        })
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-ACC-06 / DMN-ACC-14.
#[tokio::test]
async fn frontend_presentation_is_exact_live_session_scoped_and_unsubscribable() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;
    let (mut second, second_task) = injected_stdio_client(&extension, &scope).await;
    let session_id = client.create_session("presentation-target").await;
    let other_session_id = client.create_session("presentation-other").await;
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("selected live session scope");
    let other_scope = controller
        .session_scope(&SessionId::new(other_session_id.clone()))
        .expect("other live session scope");

    let (global, _) = client
        .subscribe_global_events(&["frontend.presentation"])
        .await;
    assert_fixed_error(&global, -32602, "Invalid params");

    let (subscribe, subscribe_notes) = client
        .subscribe_session_events(&session_id, &["frontend.presentation"])
        .await;
    assert_eq!(
        subscribe["result"],
        json!({
            "scope": { "session_id": session_id },
            "events": ["frontend.presentation"]
        })
    );
    assert!(subscribe_notes.is_empty());
    let (second_subscribe, second_subscribe_notes) = second
        .subscribe_session_events(&session_id, &["frontend.presentation"])
        .await;
    assert_eq!(second_subscribe["result"], subscribe["result"]);
    assert!(second_subscribe_notes.is_empty());

    for (source, payload_session, template) in [
        (&other_scope, session_id.as_str(), "other-scope-payload-spoof"),
        (&scope, session_id.as_str(), "root-scope-payload-spoof"),
        (&other_scope, other_session_id.as_str(), "other-session"),
    ] {
        source
            .event_bus()
            .publish(
                &topics::FRONTEND_PRESENTATION,
                source,
                "frontend_daemon_presentation_test",
                None,
                FrontendPresentationEvent {
                    session_id: SessionId::new(payload_session.to_string()),
                    presentation: Presentation::message(template),
                },
            )
            .await
            .expect("publish scoped-presentation eligibility probe");
    }

    let presentation = Presentation::popup("selected-session {literal}");
    let expected_content = presentation.plain_text();
    session_scope
        .event_bus()
        .publish(
            &topics::FRONTEND_PRESENTATION,
            &session_scope,
            "frontend_daemon_presentation_test",
            None,
            FrontendPresentationEvent {
                session_id: SessionId::new(session_id.clone()),
                presentation: presentation.clone(),
            },
        )
        .await
        .expect("publish selected live-session presentation");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain presentation events");

    for notification in [client.read_next_frame().await, second.read_next_frame().await] {
        assert_eq!(notification["method"], json!("frontend.presentation"));
        assert_eq!(
            notification["params"],
            json!({
                "session_id": session_id,
                "presentation": {
                    "target": "popup",
                    "template": "selected-session {literal}"
                },
                "content": expected_content
            })
        );
    }

    let (unsubscribe, unsubscribe_notes) = client
        .unsubscribe_session_events(&session_id, &["frontend.presentation"])
        .await;
    assert_eq!(
        unsubscribe["result"],
        json!({
            "scope": { "session_id": session_id },
            "events": ["frontend.presentation"]
        })
    );
    assert!(unsubscribe_notes.is_empty());

    session_scope
        .event_bus()
        .publish(
            &topics::FRONTEND_PRESENTATION,
            &session_scope,
            "frontend_daemon_presentation_test",
            None,
            FrontendPresentationEvent {
                session_id: SessionId::new(session_id.clone()),
                presentation: Presentation::message("after-unsubscribe"),
            },
        )
        .await
        .expect("publish post-unsubscribe presentation");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain post-unsubscribe event");
    let client_health_id = client.send_request("health", json!({})).await;
    let (client_health, client_notes) = client.read_until_response(client_health_id).await;
    assert_eq!(client_health["result"]["status"], json!("ok"));
    assert!(client_notes.is_empty());
    let second_health_id = second.send_request("health", json!({})).await;
    let (second_health, second_notes) = second.read_until_response(second_health_id).await;
    assert_eq!(second_health["result"]["status"], json!("ok"));
    assert_eq!(second_notes.len(), 1);
    assert_eq!(
        second_notes[0]["params"]["presentation"]["template"],
        json!("after-unsubscribe")
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("first accepted presentation connection shutdown");
    finish_run(second_task)
        .await
        .expect("second accepted presentation connection shutdown");
}

#[tokio::test]
async fn unsubscribe_waits_for_the_current_write_and_purges_queued_session_frames() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let write_gate = Arc::new(TestWriteGate::default());
    let (mut client, serve_task) =
        gated_stdio_client(&extension, &scope, Arc::clone(&write_gate)).await;
    let (session_id, _, create_notifications) =
        client.create_session_with_response("unsubscribe-barrier").await;
    assert!(create_notifications.is_empty());
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("live session scope");
    let (session_subscription, _) = client
        .subscribe_session_events(&session_id, &["session.metadata_updated"])
        .await;
    assert_eq!(
        session_subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    let (global_subscription, _) = client
        .subscribe_global_events(&["config.reloaded"])
        .await;
    assert_eq!(global_subscription["result"]["scope"], json!({ "global": true }));

    let meta = controller
        .active_meta(&SessionId::new(session_id.clone()))
        .expect("session metadata");
    write_gate.arm_next_write();
    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &session_scope,
            "unsubscribe_barrier_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: meta.clone(),
                operation_id: None,
            },
        )
        .await
        .expect("publish currently-writing frame");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("enqueue first selected event");
    tokio::time::timeout(Duration::from_secs(5), write_gate.entered.acquire())
        .await
        .expect("writer did not reach the deterministic gate")
        .expect("writer gate closed")
        .forget();

    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &session_scope,
            "unsubscribe_barrier_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: meta.clone(),
                operation_id: None,
            },
        )
        .await
        .expect("publish queued selected frame");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("enqueue second selected event");

    let dispatch_gate = TestDispatchGate::new();
    extension.set_handler_dispatch_gate_for_test(Arc::clone(&dispatch_gate));
    let unsubscribe_id = client
        .send_request(
            "events.unsubscribe",
            json!({
                "session_id": session_id,
                "events": ["session.metadata_updated"]
            }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), dispatch_gate.entered.acquire())
        .await
        .expect("unsubscribe was not admitted")
        .expect("dispatch gate closed")
        .forget();
    dispatch_gate.proceed.add_permits(1);
    tokio::task::yield_now().await;
    write_gate.release();
    let (unsubscribe, notifications) = client.read_until_response(unsubscribe_id).await;
    assert_eq!(
        unsubscribe["result"],
        json!({
            "scope": { "session_id": session_id },
            "events": ["session.metadata_updated"]
        })
    );
    assert_eq!(
        notifications.len(),
        1,
        "the in-progress frame finishes before the unsubscribe acknowledgement"
    );
    assert_session_notification(
        &notifications[0],
        "session.metadata_updated",
        &session_id,
    );

    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &session_scope,
            "unsubscribe_barrier_test",
            None,
            SessionMetadataUpdatedEvent {
                meta,
                operation_id: None,
            },
        )
        .await
        .expect("publish post-unsubscribe session event");
    scope
        .event_bus()
        .publish(
            &TOPIC_CONFIG_RELOADED,
            &scope,
            "unsubscribe_barrier_test",
            None,
            ConfigReloadedEvent {
                previous_version: 1,
                new_version: 2,
                changed_sections: Vec::new(),
            },
        )
        .await
        .expect("publish selected global marker");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain post-unsubscribe events");
    let marker = client.read_next_frame().await;
    assert_eq!(
        marker["method"],
        "config.reloaded",
        "no removed-route frame may follow the unsubscribe acknowledgement"
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio unsubscribe connection shutdown");
}
// Spec: DMN-ACC-06 / DMN-ACC-14.
#[tokio::test]
async fn queued_frontend_presentations_are_dropped_after_session_close_or_generation_change() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let write_gate = Arc::new(TestWriteGate::default());
    let (mut client, serve_task) =
        gated_stdio_client(&extension, &scope, Arc::clone(&write_gate)).await;

    let closed_session_id = client.create_session("presentation-close-target").await;
    let generation_session_id = client.create_session("presentation-generation-target").await;
    let marker_session_id = client.create_session("presentation-marker").await;
    let closed_scope = controller
        .session_scope(&SessionId::new(closed_session_id.clone()))
        .expect("live close-target session scope");
    let generation_scope = controller
        .session_scope(&SessionId::new(generation_session_id.clone()))
        .expect("live generation-target session scope");
    let marker_scope = controller
        .session_scope(&SessionId::new(marker_session_id.clone()))
        .expect("live marker session scope");
    for session_id in [
        &closed_session_id,
        &generation_session_id,
        &marker_session_id,
    ] {
        let (subscribe, notifications) = client
            .subscribe_session_events(session_id, &["frontend.presentation"])
            .await;
        assert_eq!(
            subscribe["result"]["scope"],
            json!({ "session_id": session_id })
        );
        assert!(notifications.is_empty());
    }

    write_gate.arm_next_write();
    let close_health_id = client.send_request("health", json!({})).await;
    tokio::time::timeout(Duration::from_secs(5), write_gate.entered.acquire())
        .await
        .expect("writer did not reach the close-case gate")
        .expect("writer gate closed")
        .forget();

    closed_scope
        .event_bus()
        .publish(
            &topics::FRONTEND_PRESENTATION,
            &closed_scope,
            "frontend_daemon_stale_presentation_test",
            None,
            FrontendPresentationEvent {
                session_id: SessionId::new(closed_session_id.clone()),
                presentation: Presentation::message("queued-before-close"),
            },
        )
        .await
        .expect("publish queued presentation for closing session");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("enqueue close-case presentation");
    lock_or_recover(&controller.live_scopes).remove(&closed_session_id);
    closed_scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &closed_scope,
            "frontend_daemon_stale_presentation_test",
            None,
            rcode_protocol::SessionClosedEvent {
                session_id: SessionId::new(closed_session_id.clone()),
                reason: "closed-before-write".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("publish close for queued presentation target");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain close before releasing writer");
    marker_scope
        .event_bus()
        .publish(
            &topics::FRONTEND_PRESENTATION,
            &marker_scope,
            "frontend_daemon_stale_presentation_test",
            None,
            FrontendPresentationEvent {
                session_id: SessionId::new(marker_session_id.clone()),
                presentation: Presentation::message("after-close"),
            },
        )
        .await
        .expect("publish close-case marker");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("enqueue close-case marker");

    write_gate.release();
    let (close_health, close_health_notes) = client.read_until_response(close_health_id).await;
    assert_eq!(close_health["result"]["status"], json!("ok"));
    let mut close_frames = close_health_notes;
    loop {
        let frame = client.read_next_frame().await;
        let is_marker = frame["method"] == json!("frontend.presentation")
            && frame["params"]["session_id"] == json!(marker_session_id)
            && frame["params"]["presentation"]["template"] == json!("after-close");
        close_frames.push(frame);
        if is_marker {
            break;
        }
    }
    assert!(
        close_frames
            .iter()
            .all(|frame| frame["params"]["session_id"] != json!(closed_session_id)),
        "a queued presentation must not survive its session closing"
    );

    write_gate.arm_next_write();
    let generation_health_id = client.send_request("health", json!({})).await;
    tokio::time::timeout(Duration::from_secs(5), write_gate.entered.acquire())
        .await
        .expect("writer did not reach the generation-case gate")
        .expect("writer gate closed")
        .forget();
    generation_scope
        .event_bus()
        .publish(
            &topics::FRONTEND_PRESENTATION,
            &generation_scope,
            "frontend_daemon_stale_presentation_test",
            None,
            FrontendPresentationEvent {
                session_id: SessionId::new(generation_session_id.clone()),
                presentation: Presentation::popup("queued-before-generation-change"),
            },
        )
        .await
        .expect("publish queued presentation for old generation");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("enqueue generation-case presentation");
    let replacement_scope =
        controller.replace_session_scope(&SessionId::new(generation_session_id.clone()));
    assert_ne!(generation_scope.id(), replacement_scope.id());
    marker_scope
        .event_bus()
        .publish(
            &topics::FRONTEND_PRESENTATION,
            &marker_scope,
            "frontend_daemon_stale_presentation_test",
            None,
            FrontendPresentationEvent {
                session_id: SessionId::new(marker_session_id.clone()),
                presentation: Presentation::message("after-generation-change"),
            },
        )
        .await
        .expect("publish generation-case marker");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("enqueue generation-case marker");

    write_gate.release();
    let (generation_health, generation_health_notes) =
        client.read_until_response(generation_health_id).await;
    assert_eq!(generation_health["result"]["status"], json!("ok"));
    let mut generation_frames = generation_health_notes;
    loop {
        let frame = client.read_next_frame().await;
        let is_marker = frame["method"] == json!("frontend.presentation")
            && frame["params"]["session_id"] == json!(marker_session_id)
            && frame["params"]["presentation"]["template"] == json!("after-generation-change");
        generation_frames.push(frame);
        if is_marker {
            break;
        }
    }
    assert!(
        generation_frames
            .iter()
            .all(|frame| frame["params"]["session_id"] != json!(generation_session_id)),
        "a queued presentation must not survive a target-session generation change"
    );

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("stdio stale-presentation connection shutdown");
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
    paths_calls: Vec<String>,
    active_list_calls: usize,
    summary_calls: Vec<String>,
    turn_metrics_page_calls: Vec<(String, Option<String>, usize)>,
    turn_metrics_record_calls: Vec<(String, Vec<String>)>,
    turn_status_calls: Vec<(String, String, Option<u32>)>,
    subagent_list_calls: Vec<String>,
    subagent_view_calls: Vec<(String, String)>,
    tool_list_calls: Vec<(String, Option<String>, usize)>,
    tool_view_calls: Vec<(String, String, usize, usize)>,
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
    summary_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    metrics_page_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    metrics_record_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    turn_status_override: Mutex<Option<Option<TurnMetricsView>>>,
    subagents: Mutex<BTreeMap<String, Option<Vec<SubagentSummary>>>>,
    subagent_views: Mutex<BTreeMap<(String, String), Option<SubagentView>>>,
    fail_subagent_list: AtomicBool,
    fail_subagent_view: AtomicBool,
    subagent_list_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    subagent_view_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    tool_presentations: Mutex<BTreeMap<String, Option<Vec<ToolPresentation>>>>,
    tool_list_gate: Mutex<Option<Arc<TestDispatchGate>>>,
    tool_view_gate: Mutex<Option<Arc<TestDispatchGate>>>,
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
            summary_gate: Mutex::new(None),
            metrics_page_gate: Mutex::new(None),
            metrics_record_gate: Mutex::new(None),
            turn_status_override: Mutex::new(None),
            subagents: Mutex::new(BTreeMap::new()),
            subagent_views: Mutex::new(BTreeMap::new()),
            fail_subagent_list: AtomicBool::new(false),
            fail_subagent_view: AtomicBool::new(false),
            subagent_list_gate: Mutex::new(None),
            subagent_view_gate: Mutex::new(None),
            tool_presentations: Mutex::new(BTreeMap::new()),
            tool_list_gate: Mutex::new(None),
            tool_view_gate: Mutex::new(None),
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

    fn set_live_role(&self, session_id: &str, role: Option<&str>) {
        if let Some(session) = lock_or_recover(&self.live).get_mut(session_id) {
            session.status.role = role.map(str::to_string);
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

    fn gate_summary_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.summary_gate) = Some(gate);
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
    fn set_turn_status_override(&self, result: Option<TurnMetricsView>) {
        *lock_or_recover(&self.turn_status_override) = Some(result);
    }
    fn set_subagents(&self, session_id: &str, children: Option<Vec<SubagentSummary>>) {
        lock_or_recover(&self.subagents).insert(session_id.to_string(), children);
    }

    fn set_subagent_view(
        &self,
        session_id: &str,
        child_agent_id: &str,
        view: Option<SubagentView>,
    ) {
        lock_or_recover(&self.subagent_views).insert(
            (session_id.to_string(), child_agent_id.to_string()),
            view,
        );
    }

    fn fail_subagent_list_reads(&self) {
        self.fail_subagent_list.store(true, Ordering::SeqCst);
    }

    fn fail_subagent_view_reads(&self) {
        self.fail_subagent_view.store(true, Ordering::SeqCst);
    }

    fn gate_subagent_list_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.subagent_list_gate) = Some(gate);
    }

    fn gate_subagent_view_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.subagent_view_gate) = Some(gate);
    }

    fn set_tool_presentations(
        &self,
        session_id: &str,
        rows: Option<Vec<ToolPresentation>>,
    ) {
        lock_or_recover(&self.tool_presentations)
            .insert(session_id.to_string(), rows);
    }

    fn gate_tool_list_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.tool_list_gate) = Some(gate);
    }

    fn gate_tool_view_read(&self, gate: Arc<TestDispatchGate>) {
        *lock_or_recover(&self.tool_view_gate) = Some(gate);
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
        role: None,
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
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>> {
        let operation_id = operation.operation_id().clone();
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
            directory,
            extra: serde_json::Map::new(),
        };
        self.add_live(
            meta.clone(),
            api_live_status(&meta, self.default_scope_id.clone(), false, false, Some(0)),
            None,
        );
        Ok(operation_result(operation_id, SessionCreateResult {
            meta,
            workspace_trust_summary: "none".to_string(),
        }))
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

    fn live_status_paths(&self, session_id: &SessionId) -> Option<StatusPaths> {
        lock_or_recover(&self.calls)
            .paths_calls
            .push(session_id.0.clone());
        lock_or_recover(&self.live)
            .get(&session_id.0)
            .map(|session| StatusPaths {
                scope_id: session.status.scope_id,
                directory: session.meta.directory.clone(),
                workspace_root: None,
                base_directory: None,
            })
    }

    async fn list_subagents(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<Vec<SubagentSummary>>> {
        lock_or_recover(&self.calls)
            .subagent_list_calls
            .push(session_id.0.clone());
        if self.fail_subagent_list.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "api_test".to_string(),
                message: "private subagent list failure".to_string(),
            });
        }
        let gate = { lock_or_recover(&self.subagent_list_gate).take() };
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test subagent list gate proceed semaphore closed");
            permit.forget();
        }
        Ok(lock_or_recover(&self.subagents)
            .get(&session_id.0)
            .cloned()
            .unwrap_or(None))
    }

    async fn inspect_subagent(
        &self,
        session_id: &SessionId,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<SubagentView>> {
        lock_or_recover(&self.calls)
            .subagent_view_calls
            .push((session_id.0.clone(), child_agent_id.0.clone()));
        if self.fail_subagent_view.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "api_test".to_string(),
                message: "private subagent view failure".to_string(),
            });
        }
        let gate = { lock_or_recover(&self.subagent_view_gate).take() };
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test subagent view gate proceed semaphore closed");
            permit.forget();
        }
        Ok(lock_or_recover(&self.subagent_views)
            .get(&(session_id.0.clone(), child_agent_id.0.clone()))
            .cloned()
            .unwrap_or(None))
    }

    async fn list_tool_presentations(
        &self,
        session_id: &SessionId,
        cursor: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<rcode_protocol::ToolPresentationPage>> {
        lock_or_recover(&self.calls).tool_list_calls.push((
            session_id.0.clone(),
            cursor.map(str::to_string),
            limit,
        ));
        let gate = { lock_or_recover(&self.tool_list_gate).take() };
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test tool list gate proceed semaphore closed");
            permit.forget();
        }
        let rows = lock_or_recover(&self.tool_presentations)
            .get(&session_id.0)
            .cloned()
            .unwrap_or(None);
        let Some(rows) = rows else {
            return Ok(None);
        };
        rcode_protocol::tool_presentation_page(&rows, cursor, limit).map(Some)
    }

    async fn view_tool_presentation(
        &self,
        session_id: &SessionId,
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<rcode_protocol::ToolPresentationDetail>> {
        lock_or_recover(&self.calls).tool_view_calls.push((
            session_id.0.clone(),
            execution_id.to_string(),
            offset,
            limit,
        ));
        let gate = { lock_or_recover(&self.tool_view_gate).take() };
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test tool view gate proceed semaphore closed");
            permit.forget();
        }
        let rows = lock_or_recover(&self.tool_presentations)
            .get(&session_id.0)
            .cloned()
            .unwrap_or(None);
        let Some(rows) = rows else {
            return Ok(None);
        };
        rows.iter()
            .find(|row| row.execution_id == execution_id)
            .map(|row| rcode_protocol::tool_presentation_detail(row, offset, limit))
            .transpose()
    }
    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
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
        Ok(operation_result(operation_id, meta))
    }

    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        _reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        let operation_id = operation.operation_id().clone();
        let closed = lock_or_recover(&self.live)
            .remove(&session_id.0)
            .is_some();
        Ok(operation_result(
            operation_id,
            SessionCloseOutcome { closed },
        ))
    }

    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        let operation_id = operation.operation_id().clone();
        let was_live = lock_or_recover(&self.live)
            .remove(&session_id.0)
            .is_some();
        let found = self
            .stored
            .iter()
            .any(|meta| &meta.session_id == session_id);
        let status = if found {
            SessionDeleteStatus::Deleted
        } else if was_live {
            SessionDeleteStatus::ClosedButNotDeleted
        } else {
            SessionDeleteStatus::NotFound
        };
        Ok(operation_result(
            operation_id,
            SessionDeleteOutcome {
                session_id: session_id.clone(),
                status,
                was_live,
            },
        ))
    }

    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        let mut live = lock_or_recover(&self.live);
        let session = live
            .get_mut(&session_id.0)
            .ok_or_else(|| CoreError::Config("missing test session".to_string()))?;
        apply_metadata_patch(&mut session.meta.metadata, metadata);
        Ok(operation_result(operation_id, session.meta.clone()))
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let operation_id = operation.operation_id().clone();
        let mut live = lock_or_recover(&self.live);
        let session = live
            .get_mut(&session_id.0)
            .ok_or_else(|| CoreError::Config("missing test session".to_string()))?;
        let changed = apply_model_patch(
            &mut session.meta.metadata,
            resolve_controller_model_patch(patch),
        )?;
        Ok(operation_result(
            operation_id,
            StoreModelPatchOutcome {
                meta: session.meta.clone(),
                changed,
            },
        ))
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        Ok(operation_result(
            operation.operation_id().clone(),
            TurnCancelOutcome { accepted: true },
        ))
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        _input: String,
        _images: Vec<rcode_protocol::ImageInput>,
        _source_frontend: String,
        _admission: Option<Arc<dyn rcode_protocol::TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        let operation_id = operation.operation_id().clone();
        Ok(operation_result(
            operation_id.clone(),
            TurnSubmitResult {
                turn: TurnCompletedEvent {
                    session_id: session_id.clone(),
                    agent_id: AgentId::new(format!("agent-{}", session_id.0)),
                    turn_id,
                    status: TurnCompletionStatus::Completed,
                    final_content: Some("done".to_string()),
                    error: None,
                    total_usage: TokenUsage::default(),
                    turn_metrics: None,
                    operation_id: Some(operation_id),
                },
                workspace_trust_summary: None,
            },
        ))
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
        let gate = { lock_or_recover(&self.summary_gate).take() };
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            let permit = gate
                .proceed
                .acquire()
                .await
                .expect("test summary gate proceed semaphore closed");
            permit.forget();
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

    async fn load_turn_status(
        &self,
        session_id: &SessionId,
        record_id: &str,
        interval_index: Option<u32>,
    ) -> CoreResult<Option<TurnMetricsView>> {
        lock_or_recover(&self.calls).turn_status_calls.push((
            session_id.0.clone(),
            record_id.to_string(),
            interval_index,
        ));
        let override_result = lock_or_recover(&self.turn_status_override).clone();
        if let Some(result) = override_result {
            return Ok(result);
        }
        let record_ids = [record_id.to_string()];
        let Some(views) = self
            .load_turn_metrics_by_record_ids(session_id, &record_ids)
            .await?
        else {
            return Ok(None);
        };
        if views.len() != 1 {
            return Ok(None);
        }
        let view = views
            .into_iter()
            .next()
            .expect("exactly one matching metrics view");
        if view.record.record_id != record_id {
            return Ok(None);
        }
        Ok(view.select_interval(interval_index))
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
    // Deliberately distinct from input minus cache-read so footer tests prove direct field use.
    totals.uncached_input_tokens = TurnMetricCount {
        known_sum: 8,
        reported_responses: 2,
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
        intervals: Vec::new(),
        response_ledger: false,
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
    record.totals.cache_usage = Some(TurnCacheUsage {
        input_tokens: 4,
        cache_read_input_tokens: 3,
        reported_responses: 1,
        overflowed: false,
    });
    record
}

fn api_exact_count(known_sum: u64, reported_responses: u64) -> TurnMetricCount {
    TurnMetricCount {
        known_sum,
        reported_responses,
        overflowed: false,
    }
}

fn api_turn_interval(
    record_id: &str,
    index: u32,
    tool_execution_id: Option<&str>,
    duration_ms: u64,
    completed_at_ms: u64,
    totals: TurnMetricsTotals,
) -> TurnInterval {
    TurnInterval {
        record_id: record_id.to_string(),
        index,
        tool_execution_id: tool_execution_id.map(str::to_string),
        duration_ms,
        completed_at_ms,
        totals,
    }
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
                operation_id: None,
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
fn api_subagent_summary(child_agent_id: &str, parent_agent_id: &str) -> SubagentSummary {
    SubagentSummary {
        child_agent_id: AgentId::new(child_agent_id),
        parent_agent_id: AgentId::new(parent_agent_id),
        role: Some("reviewer".to_string()),
        title: Some("Registered reviewer".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
        running: false,
        failed: Some(true),
        retryable: Some(false),
        task_summary: Some("Review inherited context".to_string()),
        created_at: Some(1_234),
        resumed_at: Some(5_678),
    }
}

fn api_subagent_view(summary: SubagentSummary, inherited_context: &str) -> SubagentView {
    SubagentView {
        summary,
        messages: vec![SubagentMessage {
            role: rcode_protocol::Role::User,
            content: inherited_context.to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            presentation: None,
            anchor: None,
        }],
        live: vec![rcode_protocol::SubagentActivity::Answer(
            "in-flight child output".to_string(),
        )],
        metrics: Vec::new(),
        truncated: false,
    }
}

// Spec: DMN-API-03 / PROTO-API-06.
#[tokio::test]
async fn session_subagents_reads_return_live_snapshots_without_side_effects() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "child-read-session";
    let empty_session_id = "child-read-empty-session";
    let session_scope = scope.fork();
    let empty_session_scope = scope.fork();
    let meta = session_meta(session_id);
    let empty_meta = session_meta(empty_session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.add_live(
        empty_meta.clone(),
        api_live_status(&empty_meta, empty_session_scope.id(), false, false, Some(0)),
        None,
    );
    let child_agent_id = "child-read-agent";
    let summary = api_subagent_summary(child_agent_id, "child-read-parent-agent");
    controller.set_subagents(session_id, Some(vec![summary.clone()]));
    controller.set_subagents(empty_session_id, Some(Vec::new()));
    let view = api_subagent_view(summary.clone(), "inherited parent context");
    controller.set_subagent_view(session_id, child_agent_id, Some(view.clone()));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (list, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        list["result"],
        serde_json::to_value(vec![summary.clone()]).expect("serialize child summary")
    );
    assert_eq!(list["result"][0]["title"], json!("Registered reviewer"));
    assert_eq!(list["result"][0]["failed"], json!(true));
    assert_eq!(list["result"][0]["retryable"], json!(false));
    assert_eq!(list["result"][0]["created_at"], json!(1_234));
    assert_eq!(list["result"][0]["resumed_at"], json!(5_678));

    let view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id,
            }),
        )
        .await;
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        view_response["result"],
        serde_json::to_value(view).expect("serialize child view")
    );
    assert_eq!(
        view_response["result"]["summary"]["title"],
        json!("Registered reviewer")
    );
    assert_eq!(
        view_response["result"]["summary"]["failed"],
        json!(true)
    );
    assert_eq!(
        view_response["result"]["summary"]["retryable"],
        json!(false)
    );
    assert_eq!(
        view_response["result"]["summary"]["created_at"],
        json!(1_234)
    );
    assert_eq!(
        view_response["result"]["summary"]["resumed_at"],
        json!(5_678)
    );
    assert_eq!(
        view_response["result"]["messages"][0]["content"],
        json!("inherited parent context")
    );
    assert_eq!(
        view_response["result"]["live"][0]["data"],
        json!("in-flight child output")
    );

    let empty_id = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": empty_session_id }),
        )
        .await;
    let (empty, notifications) = client.read_until_response(empty_id).await;
    assert!(notifications.is_empty());
    assert_eq!(empty["result"], json!([]));

    let calls = controller.calls();
    assert_eq!(
        calls.subagent_list_calls,
        vec![session_id.to_string(), empty_session_id.to_string()]
    );
    assert_eq!(
        calls.subagent_view_calls,
        vec![(session_id.to_string(), child_agent_id.to_string())]
    );
    assert_eq!(
        calls.live_status_calls,
        vec![
            (session_id.to_string(), false),
            (session_id.to_string(), false),
            (session_id.to_string(), false),
            (session_id.to_string(), false),
            (empty_session_id.to_string(), false),
            (empty_session_id.to_string(), false),
        ]
    );
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);
    assert_eq!(calls.stored_list_calls, 0);

    publish_scoped_status(&session_scope, session_id, Some("subagent_read")).await;
    assert!(
        drain_and_collect_health(extension.as_ref(), &scope, &mut client)
            .await
            .is_empty(),
        "child reads do not subscribe to ordinary session events"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: DMN-API-06 / PROTO-API-06 / PROTO-API-13.
#[tokio::test]
async fn session_subagents_view_omits_nested_reference_bridge_body() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "child-bridge-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let child_agent_id = "child-bridge-agent";
    let summary = api_subagent_summary(child_agent_id, "child-bridge-parent-agent");
    let bridge_body = "nested child bridge body must not reach RPC";
    let mut presentation = api_tool_presentation(
        session_id,
        "exec-nested-bridge",
        "presentation content",
    );
    presentation.agent_id = AgentId::new(child_agent_id);
    presentation.is_root = false;
    presentation.mode = ToolPresentationMode::Reference;
    presentation.status = ToolPresentationStatus::Succeeded;
    presentation.summary = "opened nested child".to_string();
    presentation.references = vec![ToolReference::Subagent {
        child_agent_id: AgentId::new("nested-child-agent"),
    }];
    presentation.revision = 2;
    let mut tool_message = DialogMessage {
        id: None,
        role: rcode_protocol::Role::Tool,
        content: bridge_body.to_string(),
        tool_calls: Vec::new(),
        tool_call_id: Some(presentation.call_id.clone()),
        timestamp_ms: 0,
        extra: serde_json::Map::new(),
    };
    presentation.write_metadata(&mut tool_message);
    let mut projected = SubagentMessage::from_dialog(&tool_message);
    {
        let projected_presentation = projected
            .presentation
            .as_mut()
            .expect("reference presentation projected from metadata");
        projected_presentation.preview = Some(ToolPreview {
            title: "Nested child".to_string(),
            message: "visible child activity".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Thinking,
        });
        assert!(projected_presentation.result_segments.is_empty());
        assert!(projected_presentation.result_header_suffix.is_none());
        assert!(!projected_presentation.hook_rewritten);
    }
    let mut view = api_subagent_view(summary.clone(), "inherited parent context");
    view.messages.push(projected);
    controller.set_subagents(session_id, Some(vec![summary]));
    controller.set_subagent_view(session_id, child_agent_id, Some(view));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id,
            }),
        )
        .await;
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    let messages = view_response["result"]["messages"]
        .as_array()
        .expect("subagent view messages");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1]["presentation"]["mode"], json!("reference"));
    assert_eq!(
        messages[1]["presentation"]["references"],
        json!([{ "kind": "subagent", "child_agent_id": "nested-child-agent" }])
    );
    assert_eq!(
        messages[1]["presentation"]["target"],
        json!("compact run target")
    );
    assert_eq!(
        messages[1]["presentation"]["preview"],
        json!({
            "title": "Nested child",
            "message": "visible child activity",
            "max_lines": 1,
            "kind": "thinking",
        })
    );
    assert!(messages[1]["presentation"].get("result_segments").is_none());
    assert!(messages[1]["presentation"]
        .get("result_markdown")
        .is_none());
    assert!(messages[1]["presentation"]
        .get("result_max_lines")
        .is_none());
    assert!(messages[1]["presentation"]
        .get("result_header_suffix")
        .is_none());
    assert!(messages[1]["presentation"].get("hook_rewritten").is_none());
    assert!(messages[1]["presentation"].get("content").is_none());
    assert!(
        !view_response.to_string().contains(bridge_body),
        "nested reference bridge body must stay out of RPC"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-06.
#[tokio::test]
async fn session_subagents_reads_accept_legacy_summaries_without_titles() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "legacy-child-read-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );

    let child_agent_id = "legacy-child-read-agent";
    let summary: SubagentSummary = serde_json::from_value(json!({
        "child_agent_id": child_agent_id,
        "parent_agent_id": "legacy-child-read-parent-agent",
        "role": "reviewer",
        "context_mode": "forked_snapshot",
        "running": false,
        "task_summary": "Legacy child summary",
    }))
    .expect("deserialize legacy summary without title");
    assert!(summary.title.is_none());
    assert!(summary.failed.is_none());
    assert!(summary.retryable.is_none());
    assert!(summary.created_at.is_none());
    assert!(summary.resumed_at.is_none());
    controller.set_subagents(session_id, Some(vec![summary.clone()]));
    controller.set_subagent_view(
        session_id,
        child_agent_id,
        Some(api_subagent_view(
            summary,
            "legacy inherited parent context",
        )),
    );
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (list, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    assert_eq!(list["result"].as_array().map(Vec::len), Some(1));
    assert!(list["result"][0].get("title").is_none());
    assert!(list["result"][0].get("failed").is_none());
    assert!(list["result"][0].get("retryable").is_none());
    assert!(list["result"][0].get("created_at").is_none());
    assert!(list["result"][0].get("resumed_at").is_none());

    let view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id,
            }),
        )
        .await;
    let (view, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    assert!(view["result"]["summary"].get("title").is_none());
    assert!(view["result"]["summary"].get("failed").is_none());
    assert!(view["result"]["summary"].get("retryable").is_none());
    assert!(view["result"]["summary"].get("created_at").is_none());
    assert!(view["result"]["summary"].get("resumed_at").is_none());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: DMN-API-03 / DMN-API-06 / PROTO-API-06 / PROTO-API-13.
#[tokio::test]
async fn session_subagents_view_serializes_preview_and_callback_results() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "preview-result-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let child_agent_id = "preview-result-agent";
    let summary = api_subagent_summary(child_agent_id, "preview-result-parent-agent");
    let mut presentation =
        api_tool_presentation(session_id, "exec-child-preview", "child content");
    presentation.agent_id = AgentId::new(child_agent_id);
    presentation.is_root = false;
    presentation.mode = ToolPresentationMode::Reference;
    presentation.status = ToolPresentationStatus::Running;
    presentation.content = None;
    presentation.references = vec![ToolReference::Subagent {
        child_agent_id: AgentId::new("nested-preview-child"),
    }];
    presentation.preview = Some(ToolPreview {
        title: "Child status".to_string(),
        message: "child is thinking".to_string(),
        max_lines: 2,
        kind: ToolPreviewKind::Thinking,
    });
    let mut completed = presentation.clone();
    completed.execution_id = "exec-child-done".to_string();
    completed.call_id = "call-exec-child-done".to_string();
    completed.status = ToolPresentationStatus::Succeeded;
    completed.revision += 1;
    completed.mode = ToolPresentationMode::Collapsible;
    completed.content = Some("child tool output".to_string());
    completed.preview = None;
    completed.result_segments = vec![ToolResultSegment {
        format: TextFormat::Markdown,
        text: "**callback result**\nrow-two\nrow-three".to_string(),
        max_lines: NonZeroU16::new(2),
    }];
    completed.result_header_suffix = Some("child suffix".to_string());
    completed.hook_rewritten = true;

    let mut view = api_subagent_view(summary.clone(), "inherited parent context");
    view.messages.push(SubagentMessage {
        role: rcode_protocol::Role::Tool,
        content: String::new(),
        tool_call_names: Vec::new(),
        thinking: None,
        anchor: None,
        presentation: Some(presentation.clone()),
    });
    view.messages.push(SubagentMessage {
        role: rcode_protocol::Role::Tool,
        content: "child tool output".to_string(),
        tool_call_names: Vec::new(),
        thinking: None,
        anchor: None,
        presentation: Some(completed.clone()),
    });
    view.live
        .push(rcode_protocol::SubagentActivity::ToolStarted {
            call_id: presentation.call_id.clone(),
            name: presentation.name.clone(),
            presentation: Some(presentation.clone()),
        });
    view.live
        .push(rcode_protocol::SubagentActivity::ToolCompleted {
            call_id: completed.call_id.clone(),
            name: completed.name.clone(),
            is_error: false,
            content: "child tool output".to_string(),
            truncated: false,
            duration_ms: 9,
            delegated: false,
            presentation: Some(completed),
        });
    let expected_view = view.clone();
    controller.set_subagents(session_id, Some(vec![summary.clone()]));
    controller.set_subagent_view(session_id, child_agent_id, Some(view));

    let legacy_child_agent_id = "legacy-preview-agent";
    let legacy_summary =
        api_subagent_summary(legacy_child_agent_id, "preview-result-parent-agent");
    let mut legacy_presentation =
        serde_json::to_value(&presentation).expect("serialize legacy presentation");
    {
        let object = legacy_presentation
            .as_object_mut()
            .expect("presentation is an object");
        object.remove("preview");
        object.remove("result_segments");
        object.remove("result_header_suffix");
        object.remove("hook_rewritten");
        object.remove("target");
        object.insert("result_markdown".to_string(), json!("legacy singular markdown"));
        object.insert("result_max_lines".to_string(), json!(2));
    }
    let legacy_view: SubagentView = serde_json::from_value(json!({
        "summary": serde_json::to_value(&legacy_summary).expect("serialize legacy summary"),
        "messages": [{
            "role": "tool",
            "content": "",
            "presentation": legacy_presentation,
        }],
        "live": [],
        "metrics": [],
        "truncated": false,
    }))
    .expect("deserialize legacy subagent view and presentation without display fields");
    let legacy_message_presentation = legacy_view.messages[0]
        .presentation
        .as_ref()
        .expect("legacy tool presentation retained");
    assert!(legacy_message_presentation.preview.is_none());
    assert!(legacy_message_presentation.result_segments.is_empty());
    assert!(legacy_message_presentation
        .result_header_suffix
        .is_none());
    assert!(!legacy_message_presentation.hook_rewritten);
    assert!(legacy_message_presentation.target.is_none());
    controller.set_subagent_view(session_id, legacy_child_agent_id, Some(legacy_view.clone()));

    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id,
            }),
        )
        .await;
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        view_response["result"],
        serde_json::to_value(&expected_view).expect("serialize expected view")
    );
    let message_presentation = &view_response["result"]["messages"][1]["presentation"];
    assert_eq!(
        message_presentation["preview"],
        json!({
            "title": "Child status",
            "message": "child is thinking",
            "max_lines": 2,
            "kind": "thinking",
        })
    );
    assert!(message_presentation.get("result_segments").is_none());
    assert!(message_presentation.get("result_markdown").is_none());
    assert!(message_presentation.get("result_max_lines").is_none());
    assert!(message_presentation.get("result_header_suffix").is_none());
    assert!(message_presentation.get("hook_rewritten").is_none());
    assert!(message_presentation.get("content").is_none());
    let settled_message_presentation =
        &view_response["result"]["messages"][2]["presentation"];
    assert_eq!(
        settled_message_presentation["execution_id"],
        json!("exec-child-done")
    );
    assert!(settled_message_presentation.get("preview").is_none());
    assert_eq!(
        settled_message_presentation["content"],
        json!("child tool output")
    );
    assert_eq!(
        settled_message_presentation["result_segments"],
        json!([{
            "format": "markdown",
            "text": "**callback result**\nrow-two\nrow-three",
            "max_lines": 2,
        }])
    );
    assert_eq!(
        settled_message_presentation["result_header_suffix"],
        json!("child suffix")
    );
    assert_eq!(settled_message_presentation["hook_rewritten"], json!(true));
    let live_started = &view_response["result"]["live"][1]["data"]["presentation"];
    assert_eq!(
        live_started["preview"],
        json!({
            "title": "Child status",
            "message": "child is thinking",
            "max_lines": 2,
            "kind": "thinking",
        })
    );
    let live_completed = &view_response["result"]["live"][2]["data"]["presentation"];
    assert!(live_completed.get("preview").is_none());
    assert_eq!(
        live_completed["result_segments"],
        json!([{
            "format": "markdown",
            "text": "**callback result**\nrow-two\nrow-three",
            "max_lines": 2,
        }])
    );
    assert_eq!(
        live_completed["result_header_suffix"],
        json!("child suffix")
    );
    assert_eq!(live_completed["hook_rewritten"], json!(true));
    assert_eq!(live_completed["content"], json!("child tool output"));

    let legacy_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": legacy_child_agent_id,
            }),
        )
        .await;
    let (legacy_response, notifications) = client.read_until_response(legacy_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        legacy_response["result"],
        serde_json::to_value(&legacy_view).expect("serialize legacy view")
    );
    let legacy_presentation_json = &legacy_response["result"]["messages"][0]["presentation"];
    assert!(legacy_presentation_json.get("preview").is_none());
    assert!(legacy_presentation_json.get("result_segments").is_none());
    assert!(legacy_presentation_json.get("result_markdown").is_none());
    assert!(legacy_presentation_json.get("result_max_lines").is_none());
    assert!(legacy_presentation_json
        .get("result_header_suffix")
        .is_none());
    assert!(legacy_presentation_json.get("hook_rewritten").is_none());
    assert!(legacy_presentation_json.get("target").is_none());
    assert!(legacy_presentation_json.get("content").is_none());
    assert_eq!(
        legacy_response["result"]["summary"]["child_agent_id"],
        json!(legacy_child_agent_id)
    );

    let calls = controller.calls();
    assert_eq!(
        calls.subagent_view_calls,
        vec![
            (session_id.to_string(), child_agent_id.to_string()),
            (session_id.to_string(), legacy_child_agent_id.to_string()),
        ]
    );
    assert_eq!(calls.live_status_calls.len(), 4);
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);
    assert_eq!(calls.stored_list_calls, 0);
    assert!(calls.tool_list_calls.is_empty());
    assert!(calls.tool_view_calls.is_empty());
    assert!(calls.subagent_list_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-06.
#[tokio::test]
async fn session_subagents_reads_validate_selectors_and_fail_privately() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "child-private-session";
    let foreign_session_id = "child-private-foreign-session";
    let session_scope = scope.fork();
    let foreign_scope = scope.fork();
    let meta = session_meta(session_id);
    let foreign_meta = session_meta(foreign_session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.add_live(
        foreign_meta.clone(),
        api_live_status(&foreign_meta, foreign_scope.id(), false, false, Some(0)),
        None,
    );
    let foreign_child_id = "foreign-child-agent";
    controller.set_subagent_view(
        foreign_session_id,
        foreign_child_id,
        Some(api_subagent_view(
            api_subagent_summary(foreign_child_id, "foreign-parent-agent"),
            "foreign child private content",
        )),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    for (method, params) in [
        (
            "session.subagents.list",
            json!({ "session_id": session_id, "unexpected": true }),
        ),
        (
            "session.subagents.view",
            json!({ "session_id": session_id }),
        ),
        (
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": "child-private-agent",
                "unexpected": true,
            }),
        ),
    ] {
        let id = client.send_request(method, params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(response["error"]["code"], json!(-32602));
        assert_eq!(response["error"]["message"], json!("Invalid params"));
    }
    assert!(controller.calls().live_status_calls.is_empty());
    assert!(controller.calls().subagent_list_calls.is_empty());
    assert!(controller.calls().subagent_view_calls.is_empty());

    let nonlive_id = "child-unattached-private-session";
    let nonlive_request = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": nonlive_id }),
        )
        .await;
    let (nonlive, notifications) = client.read_until_response(nonlive_request).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&nonlive, -32000, "Operation failed");
    assert!(!nonlive.to_string().contains(nonlive_id));

    let unsupported_list_id = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (unsupported_list, notifications) =
        client.read_until_response(unsupported_list_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&unsupported_list, -32000, "Operation failed");
    assert!(!unsupported_list.to_string().contains(session_id));

    let unsupported_view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": "unknown-private-agent",
            }),
        )
        .await;
    let (unsupported_view, notifications) =
        client.read_until_response(unsupported_view_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&unsupported_view, -32000, "Operation failed");
    assert!(!unsupported_view.to_string().contains(session_id));
    assert!(!unsupported_view.to_string().contains("unknown-private-agent"));

    let foreign_view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": foreign_child_id,
            }),
        )
        .await;
    let (foreign_view, notifications) = client.read_until_response(foreign_view_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&foreign_view, -32000, "Operation failed");
    assert!(!foreign_view.to_string().contains("foreign child private content"));
    assert_eq!(
        controller.calls().subagent_view_calls.last(),
        Some(&(session_id.to_string(), foreign_child_id.to_string()))
    );

    controller.fail_subagent_list_reads();
    let failed_list_id = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (failed_list, notifications) = client.read_until_response(failed_list_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&failed_list, -32000, "Operation failed");
    assert!(!failed_list.to_string().contains(session_id));
    assert!(!failed_list.to_string().contains("private subagent list failure"));

    controller.fail_subagent_view_reads();
    let failed_view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": "private-failing-agent",
            }),
        )
        .await;
    let (failed_view, notifications) = client.read_until_response(failed_view_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&failed_view, -32000, "Operation failed");
    assert!(!failed_view.to_string().contains(session_id));
    assert!(!failed_view.to_string().contains("private-failing-agent"));
    assert!(!failed_view.to_string().contains("private subagent view failure"));

    let calls = controller.calls();
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);
    assert_eq!(calls.stored_list_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-06.
#[tokio::test]
async fn session_subagents_reads_discard_results_from_replaced_live_scopes() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "child-stale-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let child_agent_id = "stale-child-agent";
    let summary = api_subagent_summary(child_agent_id, "stale-parent-agent");
    controller.set_subagents(session_id, Some(vec![summary.clone()]));
    controller.set_subagent_view(
        session_id,
        child_agent_id,
        Some(api_subagent_view(summary, "stale child private content")),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_gate = Arc::new(TestDispatchGate::new());
    controller.gate_subagent_list_read(Arc::clone(&list_gate));
    let list_id = client
        .send_request(
            "session.subagents.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), list_gate.entered.acquire())
        .await
        .expect("subagent list read timed out")
        .expect("test list gate entered semaphore open");
    entered.forget();
    let first_replacement = scope.fork();
    controller.set_live_scope(session_id, first_replacement.id());
    list_gate.proceed.add_permits(1);
    let (stale_list, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&stale_list, -32000, "Operation failed");
    assert!(!stale_list.to_string().contains(child_agent_id));

    let view_gate = Arc::new(TestDispatchGate::new());
    controller.gate_subagent_view_read(Arc::clone(&view_gate));
    let view_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id,
            }),
        )
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), view_gate.entered.acquire())
        .await
        .expect("subagent view read timed out")
        .expect("test view gate entered semaphore open");
    entered.forget();
    let second_replacement = scope.fork();
    controller.set_live_scope(session_id, second_replacement.id());
    view_gate.proceed.add_permits(1);
    let (stale_view, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&stale_view, -32000, "Operation failed");
    assert!(!stale_view.to_string().contains(child_agent_id));
    assert!(!stale_view.to_string().contains("stale child private content"));

    let calls = controller.calls();
    assert_eq!(calls.live_status_calls.len(), 4);
    assert!(calls
        .live_status_calls
        .iter()
        .all(|(requested_session, include_background_busy)| {
            requested_session == session_id && !include_background_busy
        }));
    assert!(calls.attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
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
    let mut root_record =
        api_turn_metrics_record("root-record-1", None, "agent-root", "turn-root-1", true);
    root_record.totals.cache_usage = Some(TurnCacheUsage {
        input_tokens: 8,
        cache_read_input_tokens: 2,
        reported_responses: 2,
        overflowed: false,
    });
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![
            root_record,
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
    initialize_daemon(&extension, &scope).await;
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
    assert_eq!(
        first["result"]["records"][0]["totals"]["cache_usage"],
        json!({
            "input_tokens": 8,
            "cache_read_input_tokens": 2,
            "reported_responses": 2,
            "overflowed": false
        })
    );
    assert!(
        first["result"]["records"][1]["totals"]
            .get("cache_usage")
            .is_none(),
        "absent cache_usage is omitted"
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
    assert_fixed_error(&unknown_cursor, -32000, "Operation failed");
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
    assert_fixed_error(&detached, -32000, "Operation failed");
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
    assert_operation_envelope(&attached);
    assert_eq!(attached["result"]["outcome"]["session_id"], json!(session_id));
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

// Spec: DMN-API-03 / DMN-ACC-17 / PROTO-API-06. Metrics pages preserve new response-ledger
// intervals and exact identities while legacy rows omit the additive fields.
#[tokio::test]
async fn turn_metrics_list_preserves_response_ledger_intervals_and_legacy_omission() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "ledger-metrics-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let mut ledger = api_turn_metrics_record(
        "ledger-list-record",
        None,
        "agent-root",
        "turn-ledger",
        true,
    );
    ledger.status = TurnCompletionStatus::Failed;
    ledger.response_ledger = true;
    ledger.intervals = vec![
        api_turn_interval(
            "ledger-list-record",
            0,
            Some("tool-ledger-0"),
            30,
            1_030,
            TurnMetricsTotals {
                completed_responses: 1,
                tool_successes: 1,
                input_tokens: api_exact_count(5, 1),
                output_tokens: api_exact_count(2, 1),
                uncached_input_tokens: api_exact_count(4, 1),
                ..TurnMetricsTotals::default()
            },
        ),
        api_turn_interval(
            "ledger-list-record",
            1,
            None,
            20,
            1_050,
            TurnMetricsTotals {
                completed_responses: 1,
                input_tokens: api_exact_count(7, 1),
                output_tokens: api_exact_count(5, 1),
                uncached_input_tokens: api_exact_count(6, 1),
                ..TurnMetricsTotals::default()
            },
        ),
    ];
    let legacy = api_turn_metrics_record(
        "legacy-list-record",
        None,
        "agent-root",
        "turn-legacy",
        false,
    );
    controller.set_turn_metrics_records(session_id, Some(vec![ledger, legacy]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request("turn.metrics.list", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert!(notifications.is_empty());
    let records = response["result"]["records"]
        .as_array()
        .expect("metrics records");
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["record_id"], json!("ledger-list-record"));
    assert_eq!(records[0]["response_ledger"], json!(true));
    assert!(records[0].get("record").is_none());
    let intervals = records[0]["intervals"].as_array().expect("ledger intervals");
    assert_eq!(intervals.len(), 2);
    assert_eq!(intervals[0]["record_id"], json!("ledger-list-record"));
    assert_eq!(intervals[0]["index"], json!(0));
    assert_eq!(intervals[0]["tool_execution_id"], json!("tool-ledger-0"));
    assert_eq!(intervals[0]["duration_ms"], json!(30));
    assert_eq!(intervals[0]["completed_at_ms"], json!(1_030));
    assert_eq!(intervals[0]["totals"]["completed_responses"], json!(1));
    assert_eq!(intervals[0]["totals"]["tool_successes"], json!(1));
    assert_eq!(intervals[0]["totals"]["input_tokens"]["known_sum"], json!(5));
    assert_eq!(intervals[1]["record_id"], json!("ledger-list-record"));
    assert_eq!(intervals[1]["index"], json!(1));
    assert!(intervals[1].get("tool_execution_id").is_none());
    assert_eq!(intervals[1]["duration_ms"], json!(20));
    assert_eq!(intervals[1]["totals"]["output_tokens"]["known_sum"], json!(5));
    assert_eq!(records[1]["record_id"], json!("legacy-list-record"));
    assert!(records[1].get("response_ledger").is_none());
    assert!(records[1].get("intervals").is_none());
    assert!(!response.to_string().contains(session_id));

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
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let invalid = [
        (json!([]), -32600, "Invalid Request"),
        (json!([session_id, "cursor", 1]), -32600, "Invalid Request"),
        (json!({}), -32602, "Invalid params"),
        (
            json!({ "session_id": session_id, "unexpected": "private-value" }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "after_record_id": 5 }),
            -32602,
            "Invalid params",
        ),
        (json!({ "session_id": null }), -32602, "Invalid params"),
        (
            json!({ "session_id": session_id, "after_record_id": null }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "limit": null }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "limit": 0 }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "limit": 65 }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "limit": -1 }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "limit": "32" }),
            -32602,
            "Invalid params",
        ),
    ];
    for (params, code, message) in invalid {
        let id = client.send_request("turn.metrics.list", params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_fixed_error(&response, code, message);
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
    initialize_daemon(&extension, &scope).await;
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
    assert_operation_envelope(cancelled);
    assert_eq!(
        cancelled["result"]["outcome"],
        json!({ "accepted": true })
    );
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
    initialize_daemon(&extension, &scope).await;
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
    assert_fixed_error(&unsupported, -32000, "Operation failed");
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
    initialize_daemon(&extension, &scope).await;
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
    assert_fixed_error(&response, -32000, "Operation failed");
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
async fn turn_metrics_list_is_available_over_injected_stdio() {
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
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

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
            "in {turn_uncached_input_tokens|compact}",
            "out {turn_output_tokens|compact}",
            "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})",
            "{turn_duration_seconds} s",
            "~{turn_estimated_output_tokens_per_second} tps"
        ])
    );
    assert_eq!(
        footer["result"]["values"],
        json!({
            "turn_uncached_input_tokens": "8",
            "turn_output_tokens": "7",
            "turn_cache_read_input_tokens": "≥3",
            "turn_duration_seconds": "120",
            "turn_estimated_output_tokens_per_second": "12.3",
            "turn_cache_rate": "0.75"
        })
    );
    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio daemon shutdown");
}

#[cfg(unix)]
#[tokio::test]
async fn turn_metrics_list_is_available_over_unix_socket() {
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
    initialize_daemon(&extension, &scope).await;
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
            "turn_uncached_input_tokens": "8",
            "turn_output_tokens": "7",
            "turn_cache_read_input_tokens": "≥3",
            "turn_duration_seconds": "120",
            "turn_estimated_output_tokens_per_second": "12.3",
            "turn_cache_rate": "0.75"
        })
    );
    scope.request_shutdown();
    finish_run(run_task).await.expect("unix daemon shutdown");
}

#[tokio::test]
async fn turn_submit_returns_root_metrics_and_forwards_child_metrics() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    controller.configure_turn_fixture(0, false);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let (session_id, _, create_notifications) =
        client.create_session_with_response("metrics-submit").await;
    assert!(create_notifications.is_empty());
    let root_agent_id = format!("agent-{session_id}");
    let child_agent_id = format!("subagent-{session_id}");
    let mut root_record = api_turn_metrics_record(
        "root-live-record",
        None,
        &root_agent_id,
        "turn-root-live",
        true,
    );
    root_record.intervals = vec![
        api_turn_interval(
            "root-live-record",
            0,
            Some("tool-root-0"),
            40,
            1_000,
            TurnMetricsTotals {
                completed_responses: 1,
                input_tokens: api_exact_count(5, 1),
                output_tokens: api_exact_count(2, 1),
                uncached_input_tokens: api_exact_count(4, 1),
                ..TurnMetricsTotals::default()
            },
        ),
        api_turn_interval(
            "root-live-record",
            1,
            None,
            20,
            1_020,
            TurnMetricsTotals {
                completed_responses: 1,
                input_tokens: api_exact_count(7, 1),
                output_tokens: api_exact_count(5, 1),
                uncached_input_tokens: api_exact_count(6, 1),
                ..TurnMetricsTotals::default()
            },
        ),
    ];
    let mut child_record = api_turn_metrics_record(
        "child-live-record",
        Some("root-live-record"),
        &child_agent_id,
        "turn-child-live",
        false,
    );
    child_record.intervals = vec![api_turn_interval(
        "child-live-record",
        0,
        None,
        30,
        1_030,
        TurnMetricsTotals {
            completed_responses: 1,
            input_tokens: api_exact_count(4, 1),
            output_tokens: api_exact_count(1, 1),
            uncached_input_tokens: api_exact_count(3, 1),
            ..TurnMetricsTotals::default()
        },
    )];
    controller.configure_turn_metrics(
        Some(TurnMetricsView::from(root_record)),
        Some(TurnMetricsView::from(child_record)),
    );
    let (subscribe, _) = client
        .subscribe_session_events(
            &session_id,
            &[
                "activity.completed",
                "session.turn.completed",
                "subagent.event",
            ],
        )
        .await;
    assert_eq!(subscribe["result"]["scope"], json!({ "session_id": session_id }));

    let (response, mut notifications) = client
        .submit_turn(&session_id, "measure this turn")
        .await;
    let operation_id = assert_operation_envelope(&response).to_string();
    assert_eq!(
        response["result"]["outcome"]["turn_metrics"]["record_id"],
        "root-live-record"
    );
    assert_eq!(
        response["result"]["outcome"]["turn_metrics"]["total_tokens"],
        19
    );
    let root_intervals = response["result"]["outcome"]["turn_metrics"]["intervals"]
        .as_array()
        .expect("root terminal metrics intervals");
    assert_eq!(root_intervals.len(), 2);
    assert_eq!(root_intervals[0]["record_id"], "root-live-record");
    assert_eq!(root_intervals[0]["index"], 0);
    assert_eq!(root_intervals[0]["tool_execution_id"], "tool-root-0");
    assert_eq!(root_intervals[0]["duration_ms"], 40);
    assert_eq!(root_intervals[0]["totals"]["input_tokens"]["known_sum"], 5);
    assert_eq!(root_intervals[1]["record_id"], "root-live-record");
    assert_eq!(root_intervals[1]["index"], 1);
    assert!(root_intervals[1].get("tool_execution_id").is_none());
    assert_eq!(root_intervals[1]["duration_ms"], 20);
    assert_eq!(root_intervals[1]["totals"]["output_tokens"]["known_sum"], 5);
    assert!(response["result"]["outcome"]["turn"]["total_usage"].is_object());
    let completed = turn_completed_outcome(&response);
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain terminal observations");
    while notifications.len() < 4 {
        notifications.push(client.read_next_frame().await);
    }
    let terminal = find_session_notification(
        &notifications,
        "session.turn.completed",
        &session_id,
    )
    .expect("terminal turn event");
    assert_correlated_turn_completed_notification(terminal, &completed, &operation_id);
    assert_eq!(
        terminal["params"]["turn_metrics"]["intervals"],
        response["result"]["outcome"]["turn_metrics"]["intervals"]
    );
    let child = notifications
        .iter()
        .find(|notification| {
            notification["method"] == "subagent.event"
                && notification["params"]["topic"] == "agent.subagent.completed"
                && notification["params"]["payload"]["child_agent_id"] == json!(child_agent_id)
        })
        .expect("child completion notification");
    assert_eq!(
        child["params"]["payload"]["turn_metrics"]["record_id"],
        "child-live-record"
    );
    let child_intervals = child["params"]["payload"]["turn_metrics"]["intervals"]
        .as_array()
        .expect("child terminal metrics intervals");
    assert_eq!(child_intervals.len(), 1);
    assert_eq!(child_intervals[0]["record_id"], "child-live-record");
    assert_eq!(child_intervals[0]["index"], 0);
    assert_eq!(child_intervals[0]["duration_ms"], 30);
    assert_eq!(child_intervals[0]["totals"]["input_tokens"]["known_sum"], 4);
    assert!(child["params"]["payload"]["turn_metrics"]
        .get("total_tokens")
        .is_none());
    assert!(child["params"]["payload"]["total_usage"].is_object());
    let activity = notifications
        .iter()
        .find(|notification| notification["method"] == "activity.completed")
        .expect("terminal activity");
    assert_eq!(activity["params"]["operation_id"], json!(operation_id));

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn turn_retry_calls_controller_directly_with_fresh_turn_and_shared_lifecycle() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    controller.configure_turn_fixture(0, false);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;

    let (session_id, _, create_notifications) =
        client.create_session_with_response("retry").await;
    assert!(create_notifications.is_empty());
    let (subscribe, _) = client
        .subscribe_session_events(
            &session_id,
            &[
                "activity.completed",
                "session.turn.started",
                "session.turn.completed",
            ],
        )
        .await;
    assert_eq!(subscribe["result"]["scope"], json!({ "session_id": session_id }));

    let (retry, mut notifications) = client.retry_turn(&session_id).await;
    let operation_id = assert_operation_envelope(&retry).to_string();
    assert_eq!(
        retry["result"]["outcome"]["operation_id"],
        json!(operation_id)
    );
    assert_eq!(
        retry["result"]["outcome"]["session_id"].as_str(),
        Some(session_id.as_str())
    );
    assert_eq!(retry["result"]["outcome"]["status"], json!("completed"));
    assert_eq!(
        retry["result"]["outcome"]["final_content"].as_str(),
        Some(format!("final-{session_id}").as_str())
    );
    let completed = retry_completed_outcome(&retry);
    let turn_id = completed.turn_id.clone();
    generated_turn_uuid(&turn_id);
    assert_eq!(
        controller.retries(),
        vec![(
            session_id.clone(),
            turn_id.0.clone(),
            "frontend_daemon".to_string()
        )],
        "turn.retry must dispatch once through SessionController::retry_turn"
    );

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain retry observations");
    while notifications.len() < 3 {
        notifications.push(client.read_next_frame().await);
    }
    let terminal = find_session_notification(
        &notifications,
        "session.turn.completed",
        &session_id,
    )
    .expect("retry terminal event is explicitly subscribed");
    assert_correlated_turn_completed_notification(terminal, &completed, &operation_id);
    let started = find_session_notification(
        &notifications,
        "session.turn.started",
        &session_id,
    )
    .expect("retry started event is explicitly subscribed");
    assert_correlated_turn_started_notification(
        started,
        &expected_turn_started_event(&completed),
        &operation_id,
    );
    let activity = notifications
        .iter()
        .find(|notification| notification["method"].as_str() == Some("activity.completed"))
        .expect("retry activity completion");
    assert_eq!(activity["params"]["operation_id"], json!(operation_id));
    assert_eq!(activity["params"]["kind"], json!("turn.submit"));
    assert_eq!(activity["params"]["status"], json!("succeeded"));
    assert!(activity["params"].get("session_id").is_none());

    let (submit, _) = client.submit_turn(&session_id, "direct").await;
    let submit_operation = assert_operation_envelope(&submit).to_string();
    let submit_turn_id = turn_completed_outcome(&submit).turn_id;
    assert_ne!(submit_operation, operation_id);
    assert_ne!(submit_turn_id, turn_id);
    let (second_retry, _) = client.retry_turn(&session_id).await;
    let second_turn_id = retry_completed_outcome(&second_retry).turn_id;
    assert_ne!(second_turn_id, turn_id, "each retry must use a fresh turn ID");
    generated_turn_uuid(&second_turn_id);
    assert_eq!(controller.retries().len(), 2);

    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
}

#[tokio::test]
async fn turn_retry_rejects_non_session_params_before_admission() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;
    let (session_id, _, _) = client.create_session_with_response("strict-retry").await;

    for (params, code, message) in [
        (json!({}), -32602, "Invalid params"),
        (json!(null), -32602, "Invalid params"),
        (
            json!({ "session_id": session_id.as_str(), "input": "duplicate" }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id.as_str(), "turn_id": "turn-x" }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "input": "missing session" }),
            -32602,
            "Invalid params",
        ),
        (json!({ "session_id": 7 }), -32602, "Invalid params"),
        (json!([]), -32600, "Invalid Request"),
    ] {
        let id = client.send_request("turn.retry", params.clone()).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert_fixed_error(&response, code, message);
        assert!(
            notifications.is_empty(),
            "rejected retry params must not publish events: {notifications:?}"
        );
        assert!(
            controller.retries().is_empty(),
            "rejected retry params must not reach the controller: {params}"
        );
    }
    assert_eq!(
        controller.sessions().len(),
        1,
        "rejected retries must not create sessions"
    );

    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
}

#[tokio::test]
async fn turn_retry_controller_rejection_is_correlated_without_turn_events() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, serve_task) = injected_stdio_client(&extension, &scope).await;
    let (session_id, _, _) = client.create_session_with_response("rejected-retry").await;
    let (subscribe, _) = client
        .subscribe_session_events(
            &session_id,
            &[
                "activity.completed",
                "session.turn.started",
                "session.turn.completed",
            ],
        )
        .await;
    assert_eq!(subscribe["result"]["scope"], json!({ "session_id": session_id }));
    controller.reject_next_retry(CoreError::Config("session is not idle".to_string()));

    let (rejected, mut notifications) = client.retry_turn(&session_id).await;
    assert_eq!(rejected["error"]["code"], json!(-32000));
    assert_eq!(rejected["error"]["message"], json!("Operation failed"));
    let error_data = rejected["error"]["data"]
        .as_object()
        .expect("correlated action error data");
    assert_eq!(error_data.len(), 1);
    let operation_id = error_data["operation_id"]
        .as_str()
        .expect("correlated operation id")
        .to_string();
    assert!(!operation_id.is_empty());
    assert!(
        !rejected["error"]
            .to_string()
            .contains("session is not idle"),
        "action errors must stay redacted"
    );

    let retries = controller.retries();
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].0, session_id);
    assert_eq!(retries[0].2, "frontend_daemon");
    generated_turn_uuid(&TurnId::new(retries[0].1.clone()));
    assert_eq!(controller.sessions().len(), 1, "retry rejection must not create sessions");

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain rejection observations");
    while notifications.len() < 1 {
        notifications.push(client.read_next_frame().await);
    }
    assert_eq!(
        notifications.len(),
        1,
        "rejected retry must emit only its owner failure completion: {notifications:?}"
    );
    let activity = &notifications[0];
    assert_eq!(activity["method"], json!("activity.completed"));
    assert_eq!(activity["params"]["operation_id"], json!(operation_id));
    assert_eq!(activity["params"]["kind"], json!("turn.submit"));
    assert_eq!(activity["params"]["status"], json!("failed"));
    assert!(activity["params"].get("session_id").is_none());

    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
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
    initialize_daemon(&extension, &scope).await;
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
    assert_operation_envelope(&attached);
    assert_eq!(
        attached["result"]["outcome"],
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
    assert_operation_envelope(&unsafe_attached);
    assert_eq!(
        unsafe_attached["result"]["outcome"],
        json!({ "session_id": "unsafe-title-id", "title": "session" })
    );
    assert!(notifications.is_empty());

    let untitled_attach_id = client
        .send_request("session.attach", json!({ "session_id": "stored-2" }))
        .await;
    let (untitled_attached, notifications) = client.read_until_response(untitled_attach_id).await;
    assert_operation_envelope(&untitled_attached);
    assert_eq!(
        untitled_attached["result"]["outcome"],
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
            "status_bar": ["{background_busy_count}"],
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
    register_standard_status_providers(&scope);

    let top = crate::status_api::read(&scope, crate::status_api::Bar::Top, &session)
        .await
        .expect("read standalone shared top template");
    assert_eq!(top["template"], json!(["{session}"]));
    assert_eq!(top["values"], json!({"session": "Standalone title"}));

    let bottom = crate::status_api::read(&scope, crate::status_api::Bar::Bottom, &session)
        .await
        .expect("read standalone shared bottom template");
    assert_eq!(bottom["template"], json!(["{background_busy_count}"]));
    assert_eq!(
        bottom["values"],
        json!({ "background_busy_count": "2" })
    );
    assert!(crate::status_api::mentions_background_busy(
        &scope,
        crate::status_api::Bar::Bottom
    ));

    let footer = crate::status_api::turn_status_get(
        &scope,
        &session,
        "standalone-record".to_string(),
        None,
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
            "{unknown_provider}"
        ],
        "status_bar": [
            "{background_busy_count}",
            "{live_session_count}",
            "{recorded_root_turns}",
            "{input_tokens}",
            "{unknown_provider}"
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
    register_standard_status_providers(&scope);
    let provider_calls = Arc::new(Mutex::new(Vec::new()));
    let unused_calls = Arc::clone(&provider_calls);
    register_status_provider(
        &scope,
        "unused_provider",
        StatusValueKind::Count,
        StatusValueDemand::default(),
        move |input| {
            lock_or_recover(&unused_calls).push(input.session_id.map(|id| id.0.clone()));
            Some("private-provider-value".to_string())
        },
    );
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
            "{unknown_provider}"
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
            "{background_busy_count}",
            "{live_session_count}",
            "{recorded_root_turns}",
            "{input_tokens}",
            "{unknown_provider}"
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
    assert_eq!(bottom["result"]["values"]["background_busy_count"], "2");
    assert!(bottom["result"]["values"].get("input_tokens").is_none());
    assert!(bottom["result"]["values"].get("unknown_provider").is_none());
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
        "status reads must not add an ordinary session subscription"
    );


    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_template_edges_use_shared_demand_without_extra_reads() {
    let config = api_test_config();
    let frontend = json!({
        "top_status_bar": [
            "{{session}}",
            "{bold}{#12aBcF}{bg:#A1b2C3}{italic}{reset}",
            "{unknown}",
            "{busy}"
        ]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend));
    let session_id = SessionId::new("status-demand-session");
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id.0.as_str());
    meta.title = Some("Undemanded title".to_string());
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(3)),
        Some(rcode_protocol::TurnMetricsSummary {
            root_turns: 9,
            totals: rcode_protocol::TurnMetricsTotals {
                completed_responses: 2,
                cache_usage: Some(TurnCacheUsage {
                    input_tokens: 8,
                    cache_read_input_tokens: 2,
                    reported_responses: 2,
                    overflowed: false,
                }),
                ..rcode_protocol::TurnMetricsTotals::default()
            },
            ..rcode_protocol::TurnMetricsSummary::default()
        }),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    register_standard_status_providers(&scope);

    let response = crate::status_api::read(&scope, crate::status_api::Bar::Top, &session_id)
        .await
        .expect("read status with escaped, styled, and unknown tokens");

    assert_eq!(
        response["template"],
        json!([
            "{{session}}",
            "{bold}{#12aBcF}{bg:#A1b2C3}{italic}{reset}",
            "{unknown}",
            "{busy}"
        ])
    );
    assert_eq!(response["values"], json!({"busy": "false"}));
    let calls = controller.calls();
    assert_eq!(
        calls.live_status_calls,
        vec![(session_id.0.clone(), false)]
    );
    assert!(calls.summary_calls.is_empty());
    assert_eq!(calls.active_list_calls, 0);
    assert!(!crate::status_api::mentions_background_busy(
        &scope,
        crate::status_api::Bar::Top
    ));

    let bottom = crate::status_api::read(&scope, crate::status_api::Bar::Bottom, &session_id)
        .await
        .expect("read default bottom template");
    assert_eq!(
        bottom["template"],
        json!([
            "{turn_status}",
            "{background_busy_count|hide_zero} background busy",
            "{model}",
            "config v{config_version}",
            "cache rate {cache_rate|percent}"
        ])
    );
    assert_eq!(
        bottom["values"],
        json!({
            "turn_status": "",
            "background_busy_count": "3",
            "config_version": "1",
            "cache_rate": "0.25"
        })
    );
    assert!(bottom["values"].get("model").is_none());
    assert!(bottom["values"].get("cache_rate|percent").is_none());
    assert!(crate::status_api::mentions_background_busy(
        &scope,
        crate::status_api::Bar::Bottom
    ));
    let bottom_calls = controller.calls();
    assert_eq!(
        bottom_calls.live_status_calls,
        vec![
            (session_id.0.clone(), false),
            (session_id.0.clone(), true),
            (session_id.0.clone(), false)
        ]
    );
    assert_eq!(bottom_calls.summary_calls, vec![session_id.0.clone()]);
    assert_eq!(bottom_calls.active_list_calls, 0);
}

#[tokio::test]
async fn status_format_expressions_resolve_by_base_key_and_keep_raw_values() {
    let config = api_test_config();
    let frontend = json!({
        "top_status_bar": [
            "{session}",
            "{session|grouped}",
            "{busy|raw}",
            "{live_session_count|compact}",
            "{live_session_count|grouped}",
            "{provider_secret|custom}"
        ],
        "status_bar": [
            "{background_busy_count|compact}",
            "{background_busy_count|grouped}",
            "{recorded_root_turns|grouped}",
            "{recorded_root_turns|compact}",
            "{cache_rate}",
            "{cache_rate|fixed.2}",
            "{cache_rate|percent.1}"
        ],
        "turn_footer": [
            "{turn_duration_seconds|seconds}",
            "{turn_duration_ms|ms}",
            "{turn_duration_seconds|raw|UTC}",
            "{turn_output_tokens|compact}",
            "{turn_output_tokens|grouped}",
            "{turn_input_tokens|raw}",
            "{turn_cache_rate}",
            "{turn_cache_rate|fixed.3}",
            "{turn_cache_rate|percent.1}",
            "{turn_unknown|custom}",
            "{turn_duration_seconds}"
        ]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend.clone()));
    let session_id = SessionId::new("format-base-key-session");
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id.0.as_str());
    meta.title = Some("Formatted title".to_string());
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    let mut summary = rcode_protocol::TurnMetricsSummary {
        root_turns: 1234,
        ..rcode_protocol::TurnMetricsSummary::default()
    };
    summary.totals.completed_responses = 2;
    summary.totals.input_tokens = TurnMetricCount {
        known_sum: 12,
        reported_responses: 2,
        overflowed: false,
    };
    summary.totals.cache_usage = Some(TurnCacheUsage {
        input_tokens: 8,
        cache_read_input_tokens: 2,
        reported_responses: 2,
        overflowed: false,
    });
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(3)),
        Some(summary),
    );
    let mut record = api_turn_metrics_record(
        "format-record",
        None,
        "agent-root",
        "turn-root",
        true,
    );
    record.duration_ms = 1234;
    record.totals.cache_usage = Some(TurnCacheUsage {
        input_tokens: 8,
        cache_read_input_tokens: 4,
        reported_responses: 2,
        overflowed: false,
    });
    controller.set_turn_metrics_records(session_id.0.as_str(), Some(vec![record]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    register_standard_status_providers(&scope);

    let top = crate::status_api::read(&scope, crate::status_api::Bar::Top, &session_id)
        .await
        .expect("read top status with format expressions");
    assert_eq!(top["template"], frontend["top_status_bar"]);
    assert_eq!(
        top["values"],
        json!({
            "session": "Formatted title",
            "busy": "false",
            "live_session_count": "1"
        })
    );
    assert!(!crate::status_api::mentions_background_busy(
        &scope,
        crate::status_api::Bar::Top
    ));

    let bottom = crate::status_api::read(&scope, crate::status_api::Bar::Bottom, &session_id)
        .await
        .expect("read bottom status with format expressions");
    assert_eq!(bottom["template"], frontend["status_bar"]);
    assert_eq!(
        bottom["values"],
        json!({
            "background_busy_count": "3",
            "recorded_root_turns": "1234",
            "cache_rate": "0.25"
        })
    );
    assert!(crate::status_api::mentions_background_busy(
        &scope,
        crate::status_api::Bar::Bottom
    ));

    let turn = crate::status_api::turn_status_get(
        &scope,
        &session_id,
        "format-record".to_string(),
        None,
    )
    .await
    .expect("read turn footer with format expressions");
    assert_eq!(turn["template"], frontend["turn_footer"]);
    assert_eq!(
        turn["values"],
        json!({
            "turn_duration_seconds": "1234",
            "turn_duration_ms": "1234",
            "turn_output_tokens": "7",
            "turn_input_tokens": "12",
            "turn_cache_rate": "0.5"
        })
    );

    let calls = controller.calls();
    assert_eq!(calls.summary_calls, vec![session_id.0.clone()]);
    assert_eq!(calls.active_list_calls, 1);
    assert!(calls
        .live_status_calls
        .iter()
        .any(|(id, include_background_busy)| {
            id == &session_id.0 && *include_background_busy
        }));
}

#[tokio::test]
async fn status_get_selects_registered_custom_count_provider_and_omits_unknown_and_removed_keys() {
    let config = api_test_config();
    let template = json!([
        "{custom_count}",
        "{custom_count|grouped}",
        "{custom_count|hide_zero}",
        "{unknown_key}",
        "{background_busy}",
        "{context}"
    ]);
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "top_status_bar": template.clone() }),
    ));
    let session_id = "custom-count-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let closure_observed = Arc::clone(&observed);
    register_status_provider(
        &scope,
        "custom_count",
        StatusValueKind::Count,
        StatusValueDemand {
            session_activity: true,
            ..Default::default()
        },
        move |input| {
            lock_or_recover(&closure_observed).push((
                input.session_id.is_some(),
                input.title.is_some(),
                input.busy,
                input.turn_active,
                input.config_version,
                input.paths.is_some(),
            ));
            input.busy.map(|_| "0007".to_string())
        },
    );
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert_eq!(response["result"]["template"], template);
    assert_eq!(
        response["result"]["values"],
        json!({ "custom_count": "0007" })
    );
    assert!(notifications.is_empty());
    assert_eq!(
        *lock_or_recover(&observed),
        vec![(true, false, Some(false), Some(false), None, false)]
    );
    let calls = controller.calls();
    assert_eq!(
        calls.live_status_calls,
        vec![(session_id.to_string(), false)]
    );
    assert!(calls.paths_calls.is_empty());
    assert!(calls.summary_calls.is_empty());
    assert_eq!(calls.active_list_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_get_sanitizes_provider_output_and_blocks_known_session_id_leakage() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({
            "top_status_bar": ["{session}", "{test_text}", "{test_id}"]
        }),
    ));
    let session_id = "leaky-status-session";
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id);
    meta.title = Some(format!("Title exposing {session_id}"));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    register_standard_status_providers(&scope);
    register_status_provider(
        &scope,
        "test_text",
        StatusValueKind::Text,
        StatusValueDemand::default(),
        |_| Some("line1\nline2\u{7}end".to_string()),
    );
    register_status_provider(
        &scope,
        "test_id",
        StatusValueKind::Text,
        StatusValueDemand::default(),
        |input| Some(format!("id={}", input.session_id?.0)),
    );
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert_eq!(
        response["result"]["values"],
        json!({
            "session": "session",
            "test_text": "line1 line2 end"
        })
    );
    assert!(!response.to_string().contains(session_id));
    assert!(notifications.is_empty());
    let calls = controller.calls();
    assert_eq!(
        calls.live_status_calls,
        vec![(session_id.to_string(), false)]
    );
    assert!(calls.paths_calls.is_empty());
    assert!(calls.summary_calls.is_empty());
    assert_eq!(calls.active_list_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_get_reads_paths_once_and_projects_only_demanded_paths() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "top_status_bar": ["{test_dir}", "{test_dir_name}"] }),
    ));
    let session_id = "paths-once-session";
    let session_scope = scope.fork();
    let mut meta = session_meta(session_id);
    meta.directory = Some(PathBuf::from("/home/example/project"));
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    register_status_provider(
        &scope,
        "test_dir",
        StatusValueKind::Text,
        StatusValueDemand {
            paths: true,
            ..Default::default()
        },
        |input| {
            input
                .paths
                .and_then(|paths| paths.directory.as_ref())
                .map(|path| path.display().to_string())
        },
    );
    register_status_provider(
        &scope,
        "test_dir_name",
        StatusValueKind::Text,
        StatusValueDemand {
            paths: true,
            ..Default::default()
        },
        |input| {
            input.paths.and_then(|paths| {
                let name = paths
                    .directory
                    .as_ref()
                    .and_then(|path| path.file_name())
                    .and_then(|name| name.to_str())
                    .map(str::to_string);
                assert!(input.title.is_none() && input.busy.is_none());
                name
            })
        },
    );
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let id = client
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let (response, notifications) = client.read_until_response(id).await;
    assert_eq!(
        response["result"]["values"],
        json!({
            "test_dir": "/home/example/project",
            "test_dir_name": "project"
        })
    );
    assert!(notifications.is_empty());
    let calls = controller.calls();
    assert_eq!(calls.paths_calls, vec![session_id.to_string()]);
    assert_eq!(
        calls.live_status_calls,
        vec![(session_id.to_string(), false)]
    );
    assert!(calls.summary_calls.is_empty());
    assert_eq!(calls.active_list_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_get_rejects_stale_live_scope_after_async_summary_read() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "top_status_bar": ["{recorded_root_turns}"] }),
    ));
    let session_id = "stale-status-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        Some(rcode_protocol::TurnMetricsSummary {
            root_turns: 7,
            ..rcode_protocol::TurnMetricsSummary::default()
        }),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    register_standard_status_providers(&scope);
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let gate = TestDispatchGate::new();
    controller.gate_summary_read(Arc::clone(&gate));
    let id = client
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let entered = tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("status summary read reached its gate")
        .expect("test gate entered semaphore open");
    entered.forget();
    let replacement_scope = scope.fork();
    controller.set_live_scope(session_id, replacement_scope.id());
    gate.proceed.add_permits(1);
    let (response, notifications) = client.read_until_response(id).await;
    assert_fixed_error(&response, -32000, "Operation failed");
    assert!(!response.to_string().contains(session_id));
    assert!(notifications.is_empty());
    let calls = controller.calls();
    assert!(calls.paths_calls.is_empty());
    assert_eq!(calls.summary_calls, vec![session_id.to_string()]);
    assert_eq!(
        calls.live_status_calls,
        vec![
            (session_id.to_string(), false),
            (session_id.to_string(), false)
        ]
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
    register_standard_status_providers(&scope);
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    initialize_daemon(&extension, &scope).await;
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
    initialize_daemon(&extension, &scope).await;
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
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let invalid = [
        (json!(null), -32602, "Invalid params"),
        (json!([]), -32600, "Invalid Request"),
        (
            json!([session_id, "footer-input-record"]),
            -32600,
            "Invalid Request",
        ),
        (json!({}), -32602, "Invalid params"),
        (
            json!({ "session_id": session_id }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "record_id": "footer-input-record" }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": null, "record_id": "footer-input-record" }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "record_id": null }),
            -32602,
            "Invalid params",
        ),
        (
            json!({ "session_id": session_id, "record_id": 5 }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": null
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": -1
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": 1.5
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": "0"
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": true
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": []
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": {}
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "interval_index": 4_294_967_296u64
            }),
            -32602,
            "Invalid params",
        ),
        (
            json!({
                "session_id": session_id,
                "record_id": "footer-input-record",
                "unexpected": "private-param"
            }),
            -32602,
            "Invalid params",
        ),
    ];
    for (params, code, message) in invalid {
        let id = client.send_request("status.turn.get", params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_fixed_error(&response, code, message);
        assert!(!response.to_string().contains(session_id));
        assert!(!response.to_string().contains("private-param"));
    }
    assert!(controller.calls().live_status_calls.is_empty());
    assert!(controller.calls().turn_metrics_record_calls.is_empty());
    assert!(controller.calls().turn_status_calls.is_empty());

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
    assert_eq!(
        notifications.len(),
        1,
        "malformed envelope must produce exactly one null-ID error response"
    );
    let malformed_envelope = &notifications[0];
    assert_eq!(malformed_envelope["jsonrpc"], "2.0");
    assert_eq!(malformed_envelope["id"], Value::Null);
    assert!(malformed_envelope.get("method").is_none());
    assert_fixed_error(malformed_envelope, -32600, "Invalid Request");
    assert!(!malformed_envelope.to_string().contains(session_id));
    assert!(!malformed_envelope.to_string().contains("malformed"));
    assert!(controller.calls().turn_metrics_record_calls.is_empty());
    assert!(controller.calls().turn_status_calls.is_empty());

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
            "turn_uncached_input_tokens": "8",
            "turn_output_tokens": "7",
            "turn_cache_read_input_tokens": "≥3",
            "turn_duration_seconds": "120"
        })
    );
    assert!(valid["result"]["values"]
        .get("turn_input_tokens")
        .is_none());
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
    assert_eq!(
        controller.calls().turn_status_calls,
        vec![(
            session_id.to_string(),
            "footer-input-record".to_string(),
            None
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
        initialize_daemon(&extension, &scope).await;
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
    initialize_daemon(&extension, &scope).await;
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
        assert_fixed_error(&response, -32000, "Operation failed");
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

// Spec: DMN-API-03 / DMN-ACC-18 / PROTO-API-06. A modern response-ledger view never substitutes
// execution totals when it is not exactly one completed response projection.
#[tokio::test]
async fn status_turn_get_rejects_response_ledger_views_without_one_completed_response() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "ledger-validation-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let requested = "ledger-validation-record";

    let mut multiple_responses =
        api_turn_metrics_record(requested, None, "agent-root", "turn-root", true);
    multiple_responses.response_ledger = true;
    controller.set_turn_status_override(Some(TurnMetricsView::from(multiple_responses)));
    let multiple_id = client
        .send_request(
            "status.turn.get",
            json!({ "session_id": session_id, "record_id": requested }),
        )
        .await;
    let (multiple, notifications) = client.read_until_response(multiple_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&multiple, -32000, "Operation failed");
    assert!(!multiple.to_string().contains(requested));

    let mut failed_status =
        api_turn_metrics_record(requested, None, "agent-root", "turn-root", true);
    failed_status.response_ledger = true;
    failed_status.status = TurnCompletionStatus::Failed;
    failed_status.totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(5, 1),
        output_tokens: api_exact_count(2, 1),
        uncached_input_tokens: api_exact_count(4, 1),
        ..TurnMetricsTotals::default()
    };
    controller.set_turn_status_override(Some(TurnMetricsView::from(failed_status)));
    let failed_id = client
        .send_request(
            "status.turn.get",
            json!({ "session_id": session_id, "record_id": requested }),
        )
        .await;
    let (failed, notifications) = client.read_until_response(failed_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&failed, -32000, "Operation failed");
    assert!(!failed.to_string().contains(requested));

    let mut selected =
        api_turn_metrics_record(requested, None, "agent-root", "turn-root", true);
    selected.response_ledger = true;
    selected.status = TurnCompletionStatus::Completed;
    selected.totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(5, 1),
        output_tokens: api_exact_count(2, 1),
        uncached_input_tokens: api_exact_count(4, 1),
        ..TurnMetricsTotals::default()
    };
    controller.set_turn_status_override(Some(TurnMetricsView::from(selected)));
    let selected_id = client
        .send_request(
            "status.turn.get",
            json!({ "session_id": session_id, "record_id": requested }),
        )
        .await;
    let (selected, notifications) = client.read_until_response(selected_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        selected["result"]["values"],
        json!({
            "turn_uncached_input_tokens": "4",
            "turn_output_tokens": "2",
            "turn_duration_seconds": "120"
        })
    );

    assert_eq!(
        controller.calls().turn_status_calls,
        vec![
            (session_id.to_string(), requested.to_string(), None),
            (session_id.to_string(), requested.to_string(), None),
            (session_id.to_string(), requested.to_string(), None),
        ]
    );
    assert_eq!(controller.calls().live_status_calls.len(), 6);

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
    initialize_daemon(&extension, &scope).await;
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
    assert_fixed_error(&response, -32000, "Operation failed");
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
    initialize_daemon(&extension, &scope).await;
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
    assert_fixed_error(&response, -32000, "Operation failed");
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
    initialize_daemon(&extension, &scope).await;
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
    assert_fixed_error(&response, -32000, "Operation failed");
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
async fn status_turn_get_selects_latest_and_indexed_intervals_with_legacy_fallback() {
    let config = api_test_config();
    let template = json!([
        "{turn_input_tokens}",
        "{turn_uncached_input_tokens}",
        "{turn_output_tokens}",
        "{turn_total_tokens}",
        "{turn_duration_ms}",
        "{turn_completed_at_ms}",
        "{turn_estimated_output_tokens_per_second}",
        "{turn_cache_rate}"
    ]);
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "turn_footer": template.clone() }),
    ));
    let session_id = "footer-interval-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );

    let mut record = api_turn_metrics_record(
        "interval-record",
        None,
        "agent-root",
        "turn-interval",
        true,
    );
    record.duration_ms = 500;
    record.completed_at_ms = 5_000;
    record.totals = TurnMetricsTotals {
        completed_responses: 2,
        input_tokens: api_exact_count(300, 2),
        output_tokens: api_exact_count(150, 2),
        uncached_input_tokens: api_exact_count(250, 2),
        request_output: Some(TurnRequestOutputMetrics {
            output_tokens: 150,
            duration_ns: 500_000_000,
            reported_responses: 2,
            overflowed: false,
        }),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 30,
            cache_read_input_tokens: 6,
            reported_responses: 2,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    let first_totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(10, 1),
        output_tokens: api_exact_count(4, 1),
        uncached_input_tokens: api_exact_count(8, 1),
        request_output: Some(TurnRequestOutputMetrics {
            output_tokens: 4,
            duration_ns: 50_000_000,
            reported_responses: 1,
            overflowed: false,
        }),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 4,
            cache_read_input_tokens: 1,
            reported_responses: 1,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    let latest_totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(20, 1),
        output_tokens: api_exact_count(6, 1),
        uncached_input_tokens: api_exact_count(17, 1),
        request_output: Some(TurnRequestOutputMetrics {
            output_tokens: 6,
            duration_ns: 30_000_000,
            reported_responses: 1,
            overflowed: false,
        }),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 10,
            cache_read_input_tokens: 5,
            reported_responses: 1,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    record.intervals = vec![
        api_turn_interval(
            "interval-record",
            0,
            Some("tool-exec-0"),
            120,
            1_120,
            first_totals,
        ),
        api_turn_interval("interval-record", 1, None, 80, 1_200, latest_totals),
    ];
    let mut legacy = api_turn_metrics_record(
        "legacy-record",
        None,
        "agent-root",
        "turn-legacy",
        true,
    );
    legacy.duration_ms = 77;
    legacy.completed_at_ms = 7_700;
    legacy.totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(30, 1),
        output_tokens: api_exact_count(7, 1),
        uncached_input_tokens: api_exact_count(11, 1),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 20,
            cache_read_input_tokens: 5,
            reported_responses: 1,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    controller.set_turn_metrics_records(session_id, Some(vec![record, legacy]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let latest_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "interval-record"
            }),
        )
        .await;
    let (latest, notifications) = client.read_until_response(latest_id).await;
    assert!(notifications.is_empty());
    assert_eq!(latest["result"]["template"], template);
    assert_eq!(
        latest["result"]["values"],
        json!({
            "turn_input_tokens": "20",
            "turn_uncached_input_tokens": "17",
            "turn_output_tokens": "6",
            "turn_total_tokens": "26",
            "turn_duration_ms": "80",
            "turn_completed_at_ms": "1200",
            "turn_estimated_output_tokens_per_second": "200.0",
            "turn_cache_rate": "0.5"
        })
    );

    let first_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "interval-record",
                "interval_index": 0
            }),
        )
        .await;
    let (first, notifications) = client.read_until_response(first_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        first["result"]["values"],
        json!({
            "turn_input_tokens": "10",
            "turn_uncached_input_tokens": "8",
            "turn_output_tokens": "4",
            "turn_total_tokens": "14",
            "turn_duration_ms": "120",
            "turn_completed_at_ms": "1120",
            "turn_estimated_output_tokens_per_second": "80.0",
            "turn_cache_rate": "0.25"
        })
    );

    let explicit_latest_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "interval-record",
                "interval_index": 1
            }),
        )
        .await;
    let (explicit_latest, notifications) = client.read_until_response(explicit_latest_id).await;
    assert!(notifications.is_empty());
    assert_eq!(explicit_latest["result"]["values"], latest["result"]["values"]);

    let missing_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "interval-record",
                "interval_index": 2
            }),
        )
        .await;
    let (missing, notifications) = client.read_until_response(missing_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&missing, -32000, "Operation failed");
    assert!(missing.get("result").is_none());
    assert!(!missing.to_string().contains(session_id));
    assert!(!missing.to_string().contains("interval-record"));

    let max_index_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "interval-record",
                "interval_index": u32::MAX
            }),
        )
        .await;
    let (max_index, notifications) = client.read_until_response(max_index_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&max_index, -32000, "Operation failed");

    let legacy_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "legacy-record"
            }),
        )
        .await;
    let (legacy, notifications) = client.read_until_response(legacy_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        legacy["result"]["values"],
        json!({
            "turn_input_tokens": "30",
            "turn_uncached_input_tokens": "11",
            "turn_output_tokens": "7",
            "turn_total_tokens": "37",
            "turn_duration_ms": "77",
            "turn_completed_at_ms": "7700",
            "turn_cache_rate": "0.25"
        })
    );
    assert!(legacy["result"]["values"]
        .get("turn_estimated_output_tokens_per_second")
        .is_none());

    let legacy_selected_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "legacy-record",
                "interval_index": 0
            }),
        )
        .await;
    let (legacy_selected, notifications) = client.read_until_response(legacy_selected_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&legacy_selected, -32000, "Operation failed");
    assert!(!legacy_selected.to_string().contains(session_id));
    assert!(!legacy_selected.to_string().contains("legacy-record"));

    assert_eq!(
        controller.calls().turn_status_calls,
        vec![
            (
                session_id.to_string(),
                "interval-record".to_string(),
                None
            ),
            (
                session_id.to_string(),
                "interval-record".to_string(),
                Some(0)
            ),
            (
                session_id.to_string(),
                "interval-record".to_string(),
                Some(1)
            ),
            (
                session_id.to_string(),
                "interval-record".to_string(),
                Some(2)
            ),
            (
                session_id.to_string(),
                "interval-record".to_string(),
                Some(u32::MAX)
            ),
            (
                session_id.to_string(),
                "legacy-record".to_string(),
                None
            ),
            (
                session_id.to_string(),
                "legacy-record".to_string(),
                Some(0)
            ),
        ]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: DMN-API-03 / DMN-ACC-18 / PROTO-API-06. New response-ledger executions select one exact
// frozen response interval, keep exact session/record identity, and never fall back to totals.
#[tokio::test]
async fn status_turn_get_projects_response_ledger_intervals_and_rejects_modern_empty_fallback() {
    let config = api_test_config();
    let template = json!([
        "{turn_input_tokens}",
        "{turn_uncached_input_tokens}",
        "{turn_output_tokens}",
        "{turn_total_tokens}",
        "{turn_cache_rate}",
        "{turn_duration_ms}",
        "{turn_completed_at_ms}",
        "{turn_estimated_output_tokens_per_second}"
    ]);
    let scope = Scope::new_root(api_test_document(
        &config,
        json!({ "turn_footer": template.clone() }),
    ));
    let first_session_id = "ledger-session-a";
    let second_session_id = "ledger-session-b";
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

    let ledger_record = |record_id: &str, agent: &str, turn: &str| {
        let mut record = api_turn_metrics_record(record_id, None, agent, turn, true);
        record.response_ledger = true;
        record.status = TurnCompletionStatus::Failed;
        record.duration_ms = 9_999;
        record.completed_at_ms = 9_999_999;
        record.totals = TurnMetricsTotals {
            completed_responses: 9,
            input_tokens: api_exact_count(999, 9),
            output_tokens: api_exact_count(999, 9),
            uncached_input_tokens: api_exact_count(999, 9),
            ..TurnMetricsTotals::default()
        };
        record
    };
    let response_interval = |record_id: &str,
                             index: u32,
                             tool_execution_id: Option<&str>,
                             input: u64,
                             output: u64,
                             uncached: u64,
                             cache_input: u64,
                             cache_read: u64,
                             output_duration_ns: u64,
                             duration_ms: u64,
                             completed_at_ms: u64| {
        api_turn_interval(
            record_id,
            index,
            tool_execution_id,
            duration_ms,
            completed_at_ms,
            TurnMetricsTotals {
                completed_responses: 1,
                input_tokens: api_exact_count(input, 1),
                output_tokens: api_exact_count(output, 1),
                uncached_input_tokens: api_exact_count(uncached, 1),
                cache_usage: Some(TurnCacheUsage {
                    input_tokens: cache_input,
                    cache_read_input_tokens: cache_read,
                    reported_responses: 1,
                    overflowed: false,
                }),
                request_output: Some(TurnRequestOutputMetrics {
                    output_tokens: output,
                    duration_ns: output_duration_ns,
                    reported_responses: 1,
                    overflowed: false,
                }),
                ..TurnMetricsTotals::default()
            },
        )
    };
    let shared_record_id = "shared-ledger-record";
    let mut first_record = ledger_record(shared_record_id, "agent-first", "turn-first");
    first_record.intervals = vec![
        response_interval(
            shared_record_id,
            0,
            Some("tool-a0"),
            10,
            4,
            8,
            4,
            1,
            50_000_000,
            120,
            1_120,
        ),
        response_interval(
            shared_record_id,
            1,
            None,
            20,
            6,
            14,
            10,
            5,
            30_000_000,
            80,
            1_200,
        ),
        response_interval(
            shared_record_id,
            2,
            Some("tool-a2"),
            30,
            10,
            25,
            20,
            4,
            20_000_000,
            40,
            1_240,
        ),
    ];
    let mut second_record = ledger_record(shared_record_id, "agent-second", "turn-second");
    second_record.intervals = vec![
        response_interval(
            shared_record_id,
            0,
            None,
            100,
            40,
            90,
            20,
            10,
            100_000_000,
            300,
            1_300,
        ),
        response_interval(
            shared_record_id,
            1,
            Some("tool-b1"),
            200,
            60,
            150,
            100,
            50,
            60_000_000,
            150,
            1_450,
        ),
    ];
    let mut empty_ledger =
        api_turn_metrics_record("empty-ledger-record", None, "agent-root", "turn-empty", true);
    empty_ledger.response_ledger = true;
    empty_ledger.totals.completed_responses = 2;
    empty_ledger.completed_at_ms = 5_555;
    empty_ledger.duration_ms = 555;
    let mut legacy = api_turn_metrics_record(
        "legacy-fallback-record",
        None,
        "agent-root",
        "turn-legacy",
        true,
    );
    legacy.completed_at_ms = 7_700;
    legacy.duration_ms = 77;
    legacy.totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(30, 1),
        output_tokens: api_exact_count(7, 1),
        uncached_input_tokens: api_exact_count(11, 1),
        cache_usage: Some(TurnCacheUsage {
            input_tokens: 20,
            cache_read_input_tokens: 5,
            reported_responses: 1,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    controller.set_turn_metrics_records(
        first_session_id,
        Some(vec![first_record, empty_ledger, legacy]),
    );
    controller.set_turn_metrics_records(second_session_id, Some(vec![second_record]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let latest_id = client
        .send_request(
            "status.turn.get",
            json!({ "session_id": first_session_id, "record_id": shared_record_id }),
        )
        .await;
    let (latest, notifications) = client.read_until_response(latest_id).await;
    assert!(notifications.is_empty());
    assert_eq!(latest["result"]["template"], template);
    assert_eq!(
        latest["result"]["values"],
        json!({
            "turn_input_tokens": "30",
            "turn_uncached_input_tokens": "25",
            "turn_output_tokens": "10",
            "turn_total_tokens": "40",
            "turn_cache_rate": "0.2",
            "turn_duration_ms": "40",
            "turn_completed_at_ms": "1240",
            "turn_estimated_output_tokens_per_second": "500.0"
        })
    );
    assert!(!latest.to_string().contains(shared_record_id));

    let expected = [
        (
            0,
            json!({
                "turn_input_tokens": "10",
                "turn_uncached_input_tokens": "8",
                "turn_output_tokens": "4",
                "turn_total_tokens": "14",
                "turn_cache_rate": "0.25",
                "turn_duration_ms": "120",
                "turn_completed_at_ms": "1120",
                "turn_estimated_output_tokens_per_second": "80.0"
            }),
        ),
        (
            1,
            json!({
                "turn_input_tokens": "20",
                "turn_uncached_input_tokens": "14",
                "turn_output_tokens": "6",
                "turn_total_tokens": "26",
                "turn_cache_rate": "0.5",
                "turn_duration_ms": "80",
                "turn_completed_at_ms": "1200",
                "turn_estimated_output_tokens_per_second": "200.0"
            }),
        ),
        (
            2,
            latest["result"]["values"].clone(),
        ),
    ];
    for (index, expected_values) in expected {
        let id = client
            .send_request(
                "status.turn.get",
                json!({
                    "session_id": first_session_id,
                    "record_id": shared_record_id,
                    "interval_index": index
                }),
            )
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_eq!(response["result"]["template"], template);
        assert_eq!(response["result"]["values"], expected_values);
    }
    for missing_index in [3u32, u32::MAX] {
        let id = client
            .send_request(
                "status.turn.get",
                json!({
                    "session_id": first_session_id,
                    "record_id": shared_record_id,
                    "interval_index": missing_index
                }),
            )
            .await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_fixed_error(&response, -32000, "Operation failed");
        assert!(!response.to_string().contains(shared_record_id));
        assert!(!response.to_string().contains(first_session_id));
    }

    let second_latest_id = client
        .send_request(
            "status.turn.get",
            json!({ "session_id": second_session_id, "record_id": shared_record_id }),
        )
        .await;
    let (second_latest, notifications) = client.read_until_response(second_latest_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        second_latest["result"]["values"],
        json!({
            "turn_input_tokens": "200",
            "turn_uncached_input_tokens": "150",
            "turn_output_tokens": "60",
            "turn_total_tokens": "260",
            "turn_cache_rate": "0.5",
            "turn_duration_ms": "150",
            "turn_completed_at_ms": "1450",
            "turn_estimated_output_tokens_per_second": "1000.0"
        })
    );
    let second_first_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": second_session_id,
                "record_id": shared_record_id,
                "interval_index": 0
            }),
        )
        .await;
    let (second_first, notifications) = client.read_until_response(second_first_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        second_first["result"]["values"],
        json!({
            "turn_input_tokens": "100",
            "turn_uncached_input_tokens": "90",
            "turn_output_tokens": "40",
            "turn_total_tokens": "140",
            "turn_cache_rate": "0.5",
            "turn_duration_ms": "300",
            "turn_completed_at_ms": "1300",
            "turn_estimated_output_tokens_per_second": "400.0"
        })
    );

    for (record_id, interval_index) in [
        ("empty-ledger-record", None),
        ("empty-ledger-record", Some(0)),
    ] {
        let mut params = json!({ "session_id": first_session_id, "record_id": record_id });
        if let Some(index) = interval_index {
            params["interval_index"] = json!(index);
        }
        let id = client.send_request("status.turn.get", params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_fixed_error(&response, -32000, "Operation failed");
        assert!(!response.to_string().contains(record_id));
    }

    let legacy_id = client
        .send_request(
            "status.turn.get",
            json!({ "session_id": first_session_id, "record_id": "legacy-fallback-record" }),
        )
        .await;
    let (legacy, notifications) = client.read_until_response(legacy_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        legacy["result"]["values"],
        json!({
            "turn_input_tokens": "30",
            "turn_uncached_input_tokens": "11",
            "turn_output_tokens": "7",
            "turn_total_tokens": "37",
            "turn_cache_rate": "0.25",
            "turn_duration_ms": "77",
            "turn_completed_at_ms": "7700"
        })
    );
    assert!(legacy["result"]["values"]
        .get("turn_estimated_output_tokens_per_second")
        .is_none());
    let legacy_selected_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": first_session_id,
                "record_id": "legacy-fallback-record",
                "interval_index": 0
            }),
        )
        .await;
    let (legacy_selected, notifications) = client.read_until_response(legacy_selected_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&legacy_selected, -32000, "Operation failed");

    let index_calls = |session: &str, record: &str, index: Option<u32>| {
        (session.to_string(), record.to_string(), index)
    };
    assert_eq!(
        controller.calls().turn_status_calls,
        vec![
            index_calls(first_session_id, shared_record_id, None),
            index_calls(first_session_id, shared_record_id, Some(0)),
            index_calls(first_session_id, shared_record_id, Some(1)),
            index_calls(first_session_id, shared_record_id, Some(2)),
            index_calls(first_session_id, shared_record_id, Some(3)),
            index_calls(first_session_id, shared_record_id, Some(u32::MAX)),
            index_calls(second_session_id, shared_record_id, None),
            index_calls(second_session_id, shared_record_id, Some(0)),
            index_calls(first_session_id, "empty-ledger-record", None),
            index_calls(first_session_id, "empty-ledger-record", Some(0)),
            index_calls(first_session_id, "legacy-fallback-record", None),
            index_calls(first_session_id, "legacy-fallback-record", Some(0)),
        ]
    );
    assert!(controller.calls().attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_default_footer_uses_interval_uncached_and_omits_missing() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(&config, json!({})));
    let session_id = "footer-default-uncached-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );

    let mut selected = api_turn_metrics_record(
        "selected-uncached-record",
        None,
        "agent-root",
        "turn-selected",
        true,
    );
    selected.duration_ms = 500;
    selected.completed_at_ms = 5_000;
    selected.totals = TurnMetricsTotals {
        completed_responses: 2,
        input_tokens: api_exact_count(100, 2),
        output_tokens: api_exact_count(50, 2),
        cache_read_input_tokens: api_exact_count(12, 2),
        uncached_input_tokens: api_exact_count(88, 2),
        request_output: Some(TurnRequestOutputMetrics {
            output_tokens: 50,
            duration_ns: 100_000_000,
            reported_responses: 2,
            overflowed: false,
        }),
        ..TurnMetricsTotals::default()
    };
    selected.intervals = vec![api_turn_interval(
        "selected-uncached-record",
        0,
        None,
        80,
        1_200,
        TurnMetricsTotals {
            completed_responses: 1,
            input_tokens: api_exact_count(20, 1),
            output_tokens: api_exact_count(6, 1),
            cache_read_input_tokens: api_exact_count(3, 1),
            uncached_input_tokens: api_exact_count(17, 1),
            request_output: Some(TurnRequestOutputMetrics {
                output_tokens: 6,
                duration_ns: 30_000_000,
                reported_responses: 1,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        },
    )];

    let mut missing = api_turn_metrics_record(
        "missing-uncached-record",
        None,
        "agent-root",
        "turn-missing",
        true,
    );
    missing.duration_ms = 400;
    missing.completed_at_ms = 4_000;
    missing.totals = TurnMetricsTotals {
        completed_responses: 1,
        input_tokens: api_exact_count(60, 1),
        output_tokens: api_exact_count(20, 1),
        cache_read_input_tokens: api_exact_count(6, 1),
        uncached_input_tokens: api_exact_count(54, 1),
        ..TurnMetricsTotals::default()
    };
    missing.intervals = vec![api_turn_interval(
        "missing-uncached-record",
        0,
        None,
        80,
        1_200,
        TurnMetricsTotals {
            completed_responses: 1,
            input_tokens: api_exact_count(20, 1),
            output_tokens: api_exact_count(6, 1),
            cache_read_input_tokens: api_exact_count(3, 1),
            ..TurnMetricsTotals::default()
        },
    )];
    controller.set_turn_metrics_records(session_id, Some(vec![selected, missing]));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let selected_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "selected-uncached-record"
            }),
        )
        .await;
    let (selected_response, notifications) = client.read_until_response(selected_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        selected_response["result"]["template"],
        json!(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
    );
    assert_eq!(
        selected_response["result"]["template"],
        json!([
            "in {turn_uncached_input_tokens|compact}",
            "out {turn_output_tokens|compact}",
            "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})",
            "{turn_duration_seconds} s",
            "~{turn_estimated_output_tokens_per_second} tps"
        ])
    );
    assert_eq!(
        selected_response["result"]["values"],
        json!({
            "turn_uncached_input_tokens": "17",
            "turn_output_tokens": "6",
            "turn_cache_read_input_tokens": "3",
            "turn_duration_seconds": "80",
            "turn_estimated_output_tokens_per_second": "200.0",
            "turn_cache_rate": "0.15"
        })
    );
    assert!(selected_response["result"]["values"]
        .get("turn_input_tokens")
        .is_none());

    let missing_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": "missing-uncached-record"
            }),
        )
        .await;
    let (missing_response, notifications) = client.read_until_response(missing_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        missing_response["result"]["template"],
        json!(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
    );
    assert_eq!(
        missing_response["result"]["values"],
        json!({
            "turn_output_tokens": "6",
            "turn_cache_read_input_tokens": "3",
            "turn_duration_seconds": "80",
            "turn_cache_rate": "0.15"
        })
    );
    assert!(missing_response["result"]["values"]
        .get("turn_uncached_input_tokens")
        .is_none());
    assert!(missing_response["result"]["values"]
        .get("turn_input_tokens")
        .is_none());

    assert_eq!(
        controller.calls().turn_status_calls,
        vec![
            (
                session_id.to_string(),
                "selected-uncached-record".to_string(),
                None
            ),
            (
                session_id.to_string(),
                "missing-uncached-record".to_string(),
                None
            ),
        ]
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn status_turn_get_rejects_mismatched_and_unprojected_controller_results() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "footer-validation-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let requested = "exact-requested-record";

    controller.set_turn_status_override(Some(TurnMetricsView::from(
        api_turn_metrics_record("different-record", None, "agent-root", "turn-root", true),
    )));
    let mismatched_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": requested
            }),
        )
        .await;
    let (mismatched, notifications) = client.read_until_response(mismatched_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&mismatched, -32000, "Operation failed");
    assert!(mismatched.get("result").is_none());
    assert!(!mismatched.to_string().contains(session_id));
    assert!(!mismatched.to_string().contains(requested));
    assert!(!mismatched.to_string().contains("different-record"));

    let mut raw_record = api_turn_metrics_record(
        requested,
        None,
        "agent-root",
        "turn-root",
        true,
    );
    raw_record.intervals = vec![api_turn_interval(
        requested,
        0,
        None,
        10,
        20,
        TurnMetricsTotals {
            completed_responses: 1,
            input_tokens: api_exact_count(5, 1),
            output_tokens: api_exact_count(2, 1),
            uncached_input_tokens: api_exact_count(4, 1),
            ..TurnMetricsTotals::default()
        },
    )];
    controller.set_turn_status_override(Some(TurnMetricsView::from(raw_record)));
    let unprojected_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": requested,
                "interval_index": 0
            }),
        )
        .await;
    let (unprojected, notifications) = client.read_until_response(unprojected_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&unprojected, -32000, "Operation failed");
    assert!(unprojected.get("result").is_none());
    assert!(!unprojected.to_string().contains(session_id));
    assert!(!unprojected.to_string().contains(requested));

    controller.set_turn_status_override(None);
    let absent_id = client
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": requested
            }),
        )
        .await;
    let (absent, notifications) = client.read_until_response(absent_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&absent, -32000, "Operation failed");

    assert_eq!(
        controller.calls().live_status_calls.len(),
        6,
        "each read captures and rechecks the live scope"
    );
    assert_eq!(
        controller.calls().turn_status_calls,
        vec![
            (session_id.to_string(), requested.to_string(), None),
            (session_id.to_string(), requested.to_string(), Some(0)),
            (session_id.to_string(), requested.to_string(), None),
        ]
    );
    assert!(controller.calls().turn_metrics_record_calls.is_empty());
    assert!(controller.calls().attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn accepted_streams_share_session_status_and_event_rpc_access() {
    let config = api_test_config();
    let frontend = json!({
        "top_status_bar": ["{session}"],
        "status_bar": ["{session}"]
    });
    let scope = Scope::new_root(api_test_document(&config, frontend));
    let session_id = "private-session-id";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let mut stored = session_meta("stored-secret");
    stored.title = Some("safe stored title".to_string());
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![stored]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_turn_metrics_records(
        session_id,
        Some(vec![api_measured_turn_metrics_record(
            "private-record-id",
            None,
            "agent-private",
            "turn-private",
        )]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut first, first_task) = injected_stdio_client(&extension, &scope).await;
    let (mut second, second_task) = injected_stdio_client(&extension, &scope).await;

    let first_list_id = first.send_request("session.list", json!({})).await;
    let (first_list, first_list_notes) = first.read_until_response(first_list_id).await;
    let second_list_id = second.send_request("session.list", json!({})).await;
    let (second_list, second_list_notes) = second.read_until_response(second_list_id).await;
    assert_eq!(first_list["result"], second_list["result"]);
    assert!(first_list["result"]
        .as_array()
        .unwrap()
        .iter()
        .any(|session| session["session_id"] == json!(session_id)));
    assert!(first_list_notes.is_empty());
    assert!(second_list_notes.is_empty());

    let first_stored_id = first.send_request("session.stored.list", json!({})).await;
    let (first_stored, _) = first.read_until_response(first_stored_id).await;
    let second_stored_id = second.send_request("session.stored.list", json!({})).await;
    let (second_stored, _) = second.read_until_response(second_stored_id).await;
    assert_eq!(first_stored["result"], second_stored["result"]);
    assert_eq!(
        first_stored["result"],
        json!([{ "session_id": "stored-secret", "title": "safe stored title" }])
    );

    let first_attach_id = first
        .send_request("session.attach", json!({ "session_id": "stored-secret" }))
        .await;
    let (first_attach, first_attach_notes) = first.read_until_response(first_attach_id).await;
    let first_attach_operation = assert_operation_envelope(&first_attach).to_string();
    let second_attach_id = second
        .send_request("session.attach", json!({ "session_id": "stored-secret" }))
        .await;
    let (second_attach, second_attach_notes) =
        second.read_until_response(second_attach_id).await;
    let second_attach_operation = assert_operation_envelope(&second_attach).to_string();
    assert_ne!(first_attach_operation, second_attach_operation);
    assert_eq!(
        first_attach["result"]["outcome"],
        second_attach["result"]["outcome"]
    );
    assert!(first_attach_notes.is_empty());
    assert!(second_attach_notes.is_empty());

    let first_top_id = first
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let (first_top, first_top_notes) = first.read_until_response(first_top_id).await;
    let second_top_id = second
        .send_request("status.top.get", json!({ "session_id": session_id }))
        .await;
    let (second_top, second_top_notes) = second.read_until_response(second_top_id).await;
    assert!(first_top.get("error").is_none(), "{first_top}");
    assert!(second_top.get("error").is_none(), "{second_top}");
    assert_eq!(first_top["result"], second_top["result"]);
    assert!(first_top_notes.is_empty());
    assert!(second_top_notes.is_empty());

    let first_bottom_id = first
        .send_request("status.bottom.get", json!({ "session_id": session_id }))
        .await;
    let (first_bottom, first_bottom_notes) =
        first.read_until_response(first_bottom_id).await;
    let second_bottom_id = second
        .send_request("status.bottom.get", json!({ "session_id": session_id }))
        .await;
    let (second_bottom, second_bottom_notes) =
        second.read_until_response(second_bottom_id).await;
    assert!(first_bottom.get("error").is_none(), "{first_bottom}");
    assert!(second_bottom.get("error").is_none(), "{second_bottom}");
    assert_eq!(first_bottom["result"], second_bottom["result"]);
    assert!(first_bottom_notes.is_empty());
    assert!(second_bottom_notes.is_empty());

    let first_metrics_id = first
        .send_request("turn.metrics.list", json!({ "session_id": session_id }))
        .await;
    let (first_metrics, first_metrics_notes) =
        first.read_until_response(first_metrics_id).await;
    let second_metrics_id = second
        .send_request("turn.metrics.list", json!({ "session_id": session_id }))
        .await;
    let (second_metrics, second_metrics_notes) =
        second.read_until_response(second_metrics_id).await;
    assert!(first_metrics.get("error").is_none(), "{first_metrics}");
    assert!(second_metrics.get("error").is_none(), "{second_metrics}");
    assert_eq!(
        first_metrics["result"]["records"][0]["record_id"],
        json!("private-record-id")
    );
    assert_eq!(first_metrics["result"], second_metrics["result"]);
    assert!(first_metrics_notes.is_empty());
    assert!(second_metrics_notes.is_empty());

    let turn_status_params = json!({
        "session_id": session_id,
        "record_id": "private-record-id"
    });
    let first_turn_status_id = first
        .send_request("status.turn.get", turn_status_params.clone())
        .await;
    let (first_turn_status, first_turn_status_notes) =
        first.read_until_response(first_turn_status_id).await;
    let second_turn_status_id = second
        .send_request("status.turn.get", turn_status_params)
        .await;
    let (second_turn_status, second_turn_status_notes) =
        second.read_until_response(second_turn_status_id).await;
    assert!(
        first_turn_status.get("error").is_none(),
        "{first_turn_status}"
    );
    assert!(
        second_turn_status.get("error").is_none(),
        "{second_turn_status}"
    );
    assert_eq!(first_turn_status["result"], second_turn_status["result"]);
    assert!(first_turn_status_notes.is_empty());
    assert!(second_turn_status_notes.is_empty());
    for (watch_method, unwatch_method) in [
        ("status.top.watch", "status.top.unwatch"),
        ("status.bottom.watch", "status.bottom.unwatch"),
    ] {
        for client in [&mut first, &mut second] {
            let watch_id = client
                .send_request(watch_method, json!({ "session_id": session_id }))
                .await;
            let (watch, notifications) = client.read_until_response(watch_id).await;
            assert_eq!(watch["result"], json!({ "watching": true }));
            assert!(notifications.is_empty());
        }
        for client in [&mut first, &mut second] {
            let unwatch_id = client
                .send_request(unwatch_method, json!({ "session_id": session_id }))
                .await;
            let (unwatch, notifications) = client.read_until_response(unwatch_id).await;
            assert_eq!(unwatch["result"], json!({ "watching": false }));
            assert!(notifications.is_empty());
        }
    }

    let calls_before_idless = controller.calls();
    first
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "session.attach",
            "params": { "session_id": "stored-secret" }
        }))
        .await;
    first
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "turn.metrics.list",
            "params": { "session_id": session_id }
        }))
        .await;
    first
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "status.turn.get",
            "params": {
                "session_id": session_id,
                "record_id": "private-record-id"
            }
        }))
        .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let calls = controller.calls();
            if calls.attach_calls.len() == calls_before_idless.attach_calls.len() + 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ID-less business action must still reach its owner");
    assert_eq!(
        controller.calls().attach_calls.last().map(String::as_str),
        Some("stored-secret")
    );
    let first_health_id = first.send_request("health", json!({})).await;
    let (first_health, first_health_notes) = first.read_until_response(first_health_id).await;
    assert_eq!(first_health["result"]["status"], json!("ok"));
    assert!(first_health_notes.is_empty());
    let second_health_id = second.send_request("health", json!({})).await;
    let (second_health, second_health_notes) = second.read_until_response(second_health_id).await;
    assert_eq!(second_health["result"]["status"], json!("ok"));
    assert!(second_health_notes.is_empty());



    let (first_subscription, first_subscription_notes) = first
        .subscribe_session_events(&session_id, &["session.metadata_updated"])
        .await;
    let (second_subscription, second_subscription_notes) = second
        .subscribe_session_events(&session_id, &["session.metadata_updated"])
        .await;
    assert!(
        first_subscription.get("error").is_none(),
        "{first_subscription}"
    );
    assert!(
        second_subscription.get("error").is_none(),
        "{second_subscription}"
    );
    assert_eq!(
        first_subscription["result"],
        second_subscription["result"]
    );
    assert_eq!(
        first_subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert_eq!(
        first_subscription["result"]["events"],
        json!(["session.metadata_updated"])
    );
    assert!(first_subscription_notes.is_empty());
    assert!(second_subscription_notes.is_empty());
    let (first_global, _) = first.subscribe_global_events(&["activity.completed"]).await;
    let (second_global, _) = second.subscribe_global_events(&["activity.completed"]).await;
    assert!(first_global.get("error").is_none(), "{first_global}");
    assert!(second_global.get("error").is_none(), "{second_global}");
    assert_eq!(first_global["result"], second_global["result"]);
    assert_eq!(first_global["result"]["scope"], json!({ "global": true }));

    second
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "events.unsubscribe",
            "params": {
                "session_id": session_id,
                "events": ["session.metadata_updated"]
            }
        }))
        .await;

    let spoof_operation = scope
        .service::<OperationIdIssuer>()
        .expect("operation ID issuer")
        .issue()
        .expect("issue fixture event operation ID");
    let foreign_scope = scope.fork();
    for source in [&scope, &foreign_scope] {
        source
            .event_bus()
            .publish(
                &topics::SESSION_METADATA_UPDATED,
                source,
                "accepted_stream_access_test",
                None,
                SessionMetadataUpdatedEvent {
                    meta: meta.clone(),
                    operation_id: Some(spoof_operation.clone()),
                },
            )
            .await
            .expect("publish matching-payload event from an ineligible scope");
    }
    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &session_scope,
            "accepted_stream_access_test",
            None,
            SessionMetadataUpdatedEvent {
                meta,
                operation_id: None,
            },
        )
        .await
        .expect("publish exact-scope session metadata event");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain selected metadata events");
    for client in [&mut first, &mut second] {
        let notification = client.read_next_frame().await;
        assert_session_notification(
            &notification,
            "session.metadata_updated",
            session_id,
        );
        assert!(notification["params"].get("operation_id").is_none());
    }

    let malformed_metrics_id = first
        .send_request(
            "turn.metrics.list",
            json!({ "session_id": ["private-session-id"] }),
        )
        .await;
    let (malformed_metrics, _) = first.read_until_response(malformed_metrics_id).await;
    assert_fixed_error(&malformed_metrics, -32602, "Invalid params");
    assert!(!malformed_metrics.to_string().contains(session_id));
    let malformed_turn_status_id = first
        .send_request(
            "status.turn.get",
            json!({
                "session_id": session_id,
                "record_id": ["private-record-id"]
            }),
        )
        .await;
    let (malformed_turn_status, _) =
        first.read_until_response(malformed_turn_status_id).await;
    assert_fixed_error(&malformed_turn_status, -32602, "Invalid params");
    assert!(!malformed_turn_status.to_string().contains(session_id));
    assert!(!malformed_turn_status
        .to_string()
        .contains("private-record-id"));

    scope.request_shutdown();
    finish_run(first_task)
        .await
        .expect("first accepted connection shutdown");
    finish_run(second_task)
        .await
        .expect("second accepted connection shutdown");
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
    initialize_daemon(&extension, &scope).await;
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
    initialize_daemon(&extension, &scope).await;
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
                operation_id: None,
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
    initialize_daemon(&extension, &scope).await;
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
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut ordinary = tcp_client(addr).await;
    let session_id = ordinary.create_session("ordinary").await;
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("session scope");
    let (subscribed, _) = ordinary
        .subscribe_session_events(&session_id, &["status.updated"])
        .await;
    assert_eq!(
        subscribed["result"]["scope"],
        json!({ "session_id": session_id })
    );

    publish_scoped_status(&session_scope, &session_id, Some("canonical-only")).await;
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

    publish_scoped_status(&session_scope, &session_id, Some("both-paths")).await;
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
    initialize_daemon(&extension, &scope).await;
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
    assert!(notifications.is_empty(), "close does not synthesize status.updated");

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

#[tokio::test]
async fn background_busy_derivative_targets_only_selected_bar() {
    let config = api_test_config();
    let frontend_cli = json!({
        "top_status_bar": ["{session}"],
        "status_bar": ["{background_busy_count}"]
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
    register_standard_status_providers(&scope);
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    assert_eq!(notifications.len(), 1);
    let bottom = notifications
        .iter()
        .find(|notification| notification["method"] == "status.bottom.updated")
        .expect("selected bottom demand receives its derived hint");
    assert_bar_notification(bottom, "status.bottom.updated", Some(&target_id));
    assert!(!notifications
        .iter()
        .any(|notification| notification["method"] == "status.updated"));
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
        "status_bar": ["{background_busy_count}"]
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
    register_standard_status_providers(&scope);
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    assert!(
        notifications.is_empty(),
        "a stale close does not synthesize status.updated or notify replacement scope"
    );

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
    initialize_daemon(&extension, &scope).await;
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
    let (global_subscription, notifications) =
        client.subscribe_global_events(&["status.updated"]).await;
    assert_eq!(global_subscription["result"]["scope"], json!({ "global": true }));
    assert!(notifications.is_empty());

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

    publish_global_status(&scope, Some("custom_provider_key")).await;
    let notifications =
        drain_and_collect_health(extension.as_ref(), &scope, &mut client).await;
    let legacy_updates: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"] == "status.updated")
        .collect();
    assert_eq!(legacy_updates.len(), 1);
    assert_status_notification(legacy_updates[0], None, Some("custom_provider_key"));
    let top_hints: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"] == "status.top.updated")
        .collect();
    let bottom_hints: Vec<_> = notifications
        .iter()
        .filter(|notification| notification["method"] == "status.bottom.updated")
        .collect();
    assert_eq!(
        top_hints.len(),
        1,
        "a custom global keyed invalidation reaches one top hint"
    );
    assert_eq!(
        bottom_hints.len(),
        1,
        "a custom global keyed invalidation reaches one bottom hint"
    );
    assert_bar_notification(top_hints[0], "status.top.updated", None);
    assert_bar_notification(bottom_hints[0], "status.bottom.updated", None);
    assert_eq!(
        notifications.len(),
        3,
        "custom global keyed invalidation preserves the legacy update and both bar hints"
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
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    assert_eq!(beta.health().await["result"]["status"].as_str(), Some("ok"));
    let mut gamma = tcp_client(addr).await;
    assert_eq!(gamma.health().await["result"]["status"].as_str(), Some("ok"));
    let alpha_session = alpha.create_session("alpha").await;
    let beta_session = beta.create_session("beta").await;
    assert_eq!(alpha_session, "session-1");
    assert_eq!(beta_session, "session-2");
    let beta_session_id = SessionId::new(beta_session.clone());
    let beta_scope = controller
        .session_scope(&beta_session_id)
        .expect("live beta scope");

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
        .expect("publish root-scoped payload spoof");
    beta_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &beta_scope,
            "status_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: session_meta(&beta_session),
                operation_id: None,
            },
        )
        .await
        .expect("publish pre-subscription metadata update");
    beta_scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &beta_scope,
            "status_test",
            None,
            TurnStartedEvent {
                session_id: beta_session_id.clone(),
                agent_id: AgentId::new("agent-status"),
                turn_id: TurnId::new("turn-stale"),
                config_version: 1,
                operation_id: None,
            },
        )
        .await
        .expect("publish pre-subscription turn start");
    beta_scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            &beta_scope,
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
                operation_id: None,
            },
        )
        .await
        .expect("publish pre-subscription turn completion");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain pre-subscription event cutoffs");

    let (session_subscription, session_notifications) = beta
        .subscribe_session_events(&beta_session, &["status.updated"])
        .await;
    assert_eq!(
        session_subscription["result"]["scope"],
        json!({ "session_id": beta_session })
    );
    assert!(session_notifications.is_empty());
    for client in [&mut alpha, &mut beta, &mut gamma] {
        let (subscription, notifications) = client
            .subscribe_global_events(&["status.updated"])
            .await;
        assert_eq!(subscription["result"]["scope"], json!({ "global": true }));
        assert!(notifications.is_empty());
    }

    beta_scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &beta_scope,
            "status_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(beta_session_id),
                key: Some("live".to_string()),
            },
        )
        .await
        .expect("publish live session-scoped status update");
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
        .expect("publish live root-scoped status update");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain live status events");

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

// Spec: DMN-API-03 / PROTO-API-05 / PROTO-API-12.
struct RpcCatalogProvider {
    id: String,
}

#[async_trait::async_trait]
impl LlmProvider for RpcCatalogProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "daemon_catalog_test".to_string(),
            message: "completion is unused by the catalog RPC fixture".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "daemon_catalog_test".to_string(),
            message: "streaming is unused by the catalog RPC fixture".to_string(),
        })
    }
}

struct RpcCatalogProducer {
    snapshot: Mutex<ModelCatalogSnapshot>,
    refreshes: Mutex<Vec<Option<String>>>,
    cancel_next: Mutex<bool>,
}

impl RpcCatalogProducer {
    fn new() -> Self {
        Self {
            snapshot: Mutex::new(ModelCatalogSnapshot {
                providers: vec![
                    ProviderModelCatalog {
                        provider_id: "provider-a".to_string(),
                        status: ModelCatalogStatus::ManualOnly,
                        generation: None,
                        models: vec![rpc_catalog_model("manual-model", "Manual Model")],
                        refreshed_at_ms: None,
                    },
                    ProviderModelCatalog {
                        provider_id: "provider-b".to_string(),
                        status: ModelCatalogStatus::Failed,
                        generation: None,
                        models: Vec::new(),
                        refreshed_at_ms: None,
                    },
                ],
            }),
            refreshes: Mutex::new(Vec::new()),
            cancel_next: Mutex::new(false),
        }
    }

    fn refreshes(&self) -> Vec<Option<String>> {
        lock_or_recover(&self.refreshes).clone()
    }
    fn cancel_next_refresh(&self) {
        *lock_or_recover(&self.cancel_next) = true;
    }
}

fn rpc_catalog_model(id: &str, display_name: &str) -> ProviderModelInfo {
    rpc_catalog_model_with_levels(id, display_name, None)
}

fn rpc_catalog_model_with_levels(
    id: &str,
    display_name: &str,
    thinking_levels: Option<Vec<rcode_protocol::ThinkingLevel>>,
) -> ProviderModelInfo {
    ProviderModelInfo {
        id: id.to_string(),
        display_name: Some(display_name.to_string()),
        context_window: Some(16_384),
        max_output_tokens: None,
        thinking_levels,
        vision: None,
        tool_calling: None,
    }
}

struct RpcModelCompletionCommand {
    spec: CommandSpec,
}

impl RpcModelCompletionCommand {
    fn new() -> Self {
        Self {
            spec: CommandSpec {
                name: "/model".to_string(),
                aliases: Vec::new(),
                summary: "model completion fixture".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![CommandArgSpec {
                            name: "model".to_string(),
                            syntax_label: None,
                            kind: CommandArgKind::Token,
                            cardinality: CommandArgCardinality::Required,
                            candidate_source: Some(CommandCandidateSource::Context {
                                key: "model.specs".to_string(),
                            }),
                            raw_syntax: None,
                        }],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: Default::default(),
            },
        }
    }
}

#[async_trait::async_trait]
impl SharedCommand for RpcModelCompletionCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        Ok(CommandOutput {
            content: String::new(),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}
#[async_trait::async_trait]
impl ModelCatalogProducer for RpcCatalogProducer {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        lock_or_recover(&self.snapshot).clone()
    }

    async fn refresh(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        lock_or_recover(&self.refreshes).push(provider_id.map(str::to_string));
        assert_eq!(provider_id, Some("provider-b"));
        let cancel_next = {
            let mut cancel_next = lock_or_recover(&self.cancel_next);
            std::mem::replace(&mut *cancel_next, false)
        };
        if cancel_next {
            return Err(CoreError::Cancelled);
        }
        let (snapshot, update) = {
            let mut snapshot = lock_or_recover(&self.snapshot);
            let provider = snapshot
                .providers
                .iter_mut()
                .find(|provider| provider.provider_id == "provider-b")
                .expect("refresh fixture provider");
            provider.status = ModelCatalogStatus::Available;
            provider.generation = Some(3);
            provider.models = vec![rpc_catalog_model_with_levels(
                "remote-model",
                "Remote Model",
                Some(vec![rcode_protocol::ThinkingLevel::Custom(
                    "balanced-plus".to_string(),
                )]),
            )];
            provider.refreshed_at_ms = Some(1);
            let update = ModelCatalogUpdatedEvent {
                provider_id: provider.provider_id.clone(),
                generation: 3,
                count: 1,
            };
            (snapshot.clone(), update)
        };
        scope
            .event_bus()
            .publish(
                &topics::MODELS_UPDATED,
                scope,
                "daemon_catalog_test",
                None,
                update,
            )
            .await?;
        Ok(snapshot)
    }
}

fn install_rpc_catalog_fixture(scope: &Scope) -> Arc<RpcCatalogProducer> {
    let registry = scope.get_or_init_service::<ProviderRegistry, _>(|| {
        Arc::new(ProviderRegistry::new(scope))
    });
    let owner = registry
        .claim_owner("daemon_catalog_test", ProviderDeclaration::physical(|_| {
            Ok(["provider-a", "provider-b"].into_iter().map(|id| (id.to_string(), id.to_string())).collect())
        }))
        .expect("claim catalog fixture provider owner");
    let providers: Vec<Arc<dyn LlmProvider>> = ["provider-a", "provider-b"]
        .into_iter()
        .map(|id| Arc::new(RpcCatalogProvider { id: id.to_string() }) as Arc<dyn LlmProvider>)
        .collect();
    registry.publish_initial().expect("publish provider declarations");
    owner
        .replace_all(registry.generation(), providers)
        .expect("install catalog fixture providers");
    let producer = Arc::new(RpcCatalogProducer::new());
    let producer_handle: Arc<dyn ModelCatalogProducer> = producer.clone();
    owner
        .install_catalog(Arc::downgrade(&producer_handle))
        .expect("install catalog fixture producer");
    producer
}

// Spec: DMN-ACC-20.
#[tokio::test]
async fn catalog_rpcs_project_safe_rows_refresh_one_provider_and_publish_once() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let producer = install_rpc_catalog_fixture(&scope);
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(RpcModelCompletionCommand::new()))
        .expect("register model completion fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register model completion registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let provider_list_id = client.send_request("provider.list", json!({})).await;
    let (provider_list, notifications) = client.read_until_response(provider_list_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        provider_list["result"],
        json!({
            "providers": [
                {"provider_id": "provider-a", "state": "manual_only", "model_count": 1},
                {"provider_id": "provider-b", "state": "failed", "model_count": 0}
            ]
        })
    );

    let model_list_id = client.send_request("model.list", json!({})).await;
    let (model_list, notifications) = client.read_until_response(model_list_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        model_list["result"],
        json!({
            "providers": [
                {
                    "provider_id": "provider-a",
                    "state": "manual_only",
                    "models": [{
                        "id": "manual-model",
                        "display_name": "Manual Model",
                        "context_window": 16384
                    }]
                },
                {"provider_id": "provider-b", "state": "failed", "models": []}
            ]
        })
    );

    let selected_model_list_id = client
        .send_request("model.list", json!({"provider": "provider-a"}))
        .await;
    let (selected_model_list, notifications) =
        client.read_until_response(selected_model_list_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        selected_model_list["result"]["providers"],
        json!([{
            "provider_id": "provider-a",
            "state": "manual_only",
            "models": [{
                "id": "manual-model",
                "display_name": "Manual Model",
                "context_window": 16384
            }]
        }])
    );

    let unknown_level_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/model provider-a/manual-model:" }),
        )
        .await;
    let (unknown_level, notifications) = client.read_until_response(unknown_level_id).await;
    assert!(notifications.is_empty());
    let unknown_level_candidate = unknown_level["result"]["candidates"]
        .as_array()
        .expect("unknown-support completion candidates")
        .iter()
        .find(|candidate| {
            candidate["insert_text"] == json!("provider-a/manual-model:high")
        })
        .expect("built-in level with unknown support");
    assert_eq!(
        unknown_level_candidate["description"],
        json!("provider-a/manual-model · thinking level: high (support unknown)")
    );
    assert!(
        producer.refreshes().is_empty(),
        "completion does not refresh the model catalog"
    );

    let (subscription, notifications) = client
        .subscribe_global_events(&["models.updated", "operation.message"])
        .await;
    assert!(subscription.get("error").is_none(), "{subscription}");
    assert!(notifications.is_empty());
    let source_id = subscription["result"]["source_id"]
        .as_str()
        .expect("operation.message subscription returns its trusted source ID")
        .to_string();
    assert!(source_id.starts_with("rpc:"));

    let (repeat_subscription, notifications) = client
        .subscribe_global_events(&["models.updated", "operation.message"])
        .await;
    assert!(repeat_subscription.get("error").is_none(), "{repeat_subscription}");
    assert!(notifications.is_empty(), "an idempotent subscription does not replay");
    assert_eq!(repeat_subscription["result"]["source_id"], json!(source_id));

    let refresh_id = client
        .send_request("model.refresh", json!({"provider": "provider-b"}))
        .await;
    let (refresh, mut notifications) = client.read_until_response(refresh_id).await;
    assert!(refresh.get("error").is_none(), "{refresh}");
    let operation_id = refresh["result"]["operation_id"]
        .as_str()
        .expect("model.refresh is an admitted action")
        .to_string();
    assert_eq!(
        refresh["result"]["outcome"]["providers"],
        json!([{
            "provider_id": "provider-b",
            "state": "ready",
            "model_count": 1
        }])
    );
    assert_eq!(producer.refreshes(), vec![Some("provider-b".to_string())]);

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain catalog update and refresh summary");
    while notifications.len() < 2 {
        notifications.push(client.read_next_frame().await);
    }
    assert_eq!(notifications.len(), 2, "one refresh yields one update and one summary");
    assert_eq!(notifications[0]["method"], "models.updated");
    assert_eq!(
        notifications[0]["params"],
        json!({
            "provider_id": "provider-b",
            "generation": 3,
            "count": 1
        })
    );
    assert_eq!(notifications[1]["method"], "operation.message");
    let message = notifications[1]["params"]
        .as_object()
        .expect("refresh message params object");
    let mut message_keys = message.keys().map(String::as_str).collect::<Vec<_>>();
    message_keys.sort_unstable();
    assert_eq!(
        message_keys,
        ["content", "kind", "operation_id", "source_id", "status"]
    );
    assert_eq!(message["operation_id"], json!(operation_id));
    assert_eq!(message["source_id"], json!(source_id));
    assert_eq!(message["kind"], json!("model.catalog.refresh"));
    assert_eq!(message["status"], json!("succeeded"));
    let content = message["content"]
        .as_str()
        .expect("safe aggregate refresh summary");
    assert!(content.contains("1 succeeded"));
    assert!(!content.contains("provider-b"));
    assert!(!content.contains("remote-model"));
    assert!(notifications
        .iter()
        .all(|notification| notification["params"].get("session_id").is_none()));
    let custom_level_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/model provider-b/remote-model:" }),
        )
        .await;
    let (custom_level, notifications) = client.read_until_response(custom_level_id).await;
    assert!(notifications.is_empty());
    let custom_level_candidate = custom_level["result"]["candidates"]
        .as_array()
        .expect("custom-level completion candidates")
        .iter()
        .find(|candidate| {
            candidate["insert_text"] == json!("provider-b/remote-model:balanced-plus")
        })
        .expect("advertised custom thinking level");
    assert_eq!(
        custom_level_candidate["description"],
        json!("provider-b/remote-model · thinking level: balanced-plus")
    );
    assert_eq!(
        custom_level_candidate["label"],
        json!("Remote Model (balanced-plus)")
    );
    producer.cancel_next_refresh();
    let cancelled_id = client
        .send_request("model.refresh", json!({"provider": "provider-b"}))
        .await;
    let (cancelled, mut cancelled_notifications) =
        client.read_until_response(cancelled_id).await;
    assert!(cancelled["error"].is_object(), "{cancelled}");
    let cancelled_operation_id = cancelled["error"]["data"]["operation_id"]
        .as_str()
        .expect("cancelled model refresh retains its operation ID")
        .to_string();
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain cancelled refresh summary");
    while cancelled_notifications.is_empty() {
        cancelled_notifications.push(client.read_next_frame().await);
    }
    assert_eq!(
        cancelled_notifications.len(),
        1,
        "cancellation publishes one aggregate summary and no catalog update"
    );
    let cancelled_message = &cancelled_notifications[0];
    assert_eq!(cancelled_message["method"], "operation.message");
    let cancelled_params = &cancelled_message["params"];
    assert_eq!(
        cancelled_params["operation_id"].as_str(),
        Some(cancelled_operation_id.as_str())
    );
    assert_eq!(cancelled_params["source_id"], json!(source_id));
    assert_eq!(cancelled_params["kind"], json!("model.catalog.refresh"));
    assert_eq!(cancelled_params["status"], json!("cancelled"));
    assert_eq!(
        cancelled_params["content"],
        json!("Model catalog refresh cancelled.")
    );
    assert!(cancelled_params.get("session_id").is_none());
    assert_eq!(
        producer.refreshes(),
        vec![Some("provider-b".to_string()), Some("provider-b".to_string())]
    );

    scope.request_shutdown();
    finish_run(run_task)
        .await
        .expect("graceful daemon shutdown");
}


// Spec: DMN-API-03 / PROTO-API-03.
#[tokio::test]
async fn models_updated_requires_explicit_global_subscription_and_root_scope() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut subscribed = tcp_client(addr).await;
    let mut unsubscribed = tcp_client(addr).await;

    scope
        .event_bus()
        .publish(
            &topics::MODELS_UPDATED,
            &scope,
            "catalog_test",
            None,
            ModelCatalogUpdatedEvent {
                provider_id: "provider-instance".to_string(),
                generation: 1,
                count: 2,
            },
        )
        .await
        .expect("publish model update before subscription");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain pre-subscription model update");
    for client in [&mut subscribed, &mut unsubscribed] {
        let id = client.send_request("health", json!({})).await;
        let (_, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty(), "model updates require explicit subscriptions");
    }

    let (subscription, notifications) = subscribed
        .subscribe_global_events(&["models.updated"])
        .await;
    assert!(subscription.get("error").is_none(), "{subscription}");
    assert_eq!(subscription["result"]["scope"], json!({ "global": true }));
    assert_eq!(subscription["result"]["events"], json!(["models.updated"]));
    assert!(notifications.is_empty(), "subscriptions do not replay model updates");

    let (repeat_subscription, notifications) = subscribed
        .subscribe_global_events(&["models.updated"])
        .await;
    assert!(repeat_subscription.get("error").is_none(), "{repeat_subscription}");
    assert!(
        notifications.is_empty(),
        "an idempotent repeat does not replay already observed model updates"
    );

    let invalid_session_id = subscribed
        .send_request(
            "events.subscribe",
            json!({
                "session_id": "private-session-id",
                "events": ["models.updated"]
            }),
        )
        .await;
    let (invalid_session, _) = subscribed.read_until_response(invalid_session_id).await;
    assert_fixed_error(&invalid_session, -32602, "Invalid params");

    scope
        .event_bus()
        .publish(
            &topics::MODELS_UPDATED,
            &scope,
            "catalog_test",
            None,
            ModelCatalogUpdatedEvent {
                provider_id: "provider-instance".to_string(),
                generation: 2,
                count: 3,
            },
        )
        .await
        .expect("publish root-scoped model update");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain root-scoped model update");
    let notification = subscribed.read_next_frame().await;
    assert_eq!(notification["method"], "models.updated");
    assert_eq!(
        notification["params"],
        json!({
            "provider_id": "provider-instance",
            "generation": 2,
            "count": 3
        })
    );

    let id = unsubscribed.send_request("health", json!({})).await;
    let (_, notifications) = unsubscribed.read_until_response(id).await;
    assert!(
        notifications.is_empty(),
        "unsubscribed clients do not receive global model updates"
    );

    let child_scope = scope.fork();
    child_scope
        .event_bus()
        .publish(
            &topics::MODELS_UPDATED,
            &child_scope,
            "catalog_test",
            None,
            ModelCatalogUpdatedEvent {
                provider_id: "provider-instance".to_string(),
                generation: 3,
                count: 4,
            },
        )
        .await
        .expect("publish non-root model update");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain non-root model update");
    let id = subscribed.send_request("health", json!({})).await;
    let (_, notifications) = subscribed.read_until_response(id).await;
    assert!(
        notifications.is_empty(),
        "global model updates require root-scoped publication"
    );
    let id = unsubscribed.send_request("health", json!({})).await;
    let (_, notifications) = unsubscribed.read_until_response(id).await;
    assert!(notifications.is_empty());

    scope.request_shutdown();
    finish_run(run_task)
        .await
        .expect("graceful daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-12.
#[tokio::test]
async fn queued_model_updates_precede_refresh_messages_on_poll_and_drain() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let (subscription, notifications) = client
        .subscribe_global_events(&["models.updated", "operation.message"])
        .await;
    assert!(subscription.get("error").is_none(), "{subscription}");
    assert!(notifications.is_empty());

    for (generation, drain_observers) in [(1_u64, false), (2, true)] {
        scope
            .event_bus()
            .publish(
                &topics::MODELS_UPDATED,
                &scope,
                "catalog_test",
                None,
                ModelCatalogUpdatedEvent {
                    provider_id: format!("provider-{generation}"),
                    generation,
                    count: 1,
                },
            )
            .await
            .expect("publish committed catalog update");
        scope
            .event_bus()
            .publish(
                &topics::OPERATION_MESSAGE,
                &scope,
                "internal",
                None,
                rcode_protocol::OperationMessage::background(
                    rcode_protocol::OperationSource::Internal,
                    rcode_protocol::ActivityStatus::Succeeded,
                    rcode_protocol::operation_message_kinds::MODEL_CATALOG_REFRESH,
                    "catalog refresh completed".to_string(),
                ),
            )
            .await
            .expect("publish later refresh summary");

        if drain_observers {
            extension
                .quiesce(&scope, QuiescePhase::DrainObservers)
                .await
                .expect("drain queued catalog events");
        }
        let update = client.read_next_frame().await;
        let summary = client.read_next_frame().await;
        assert_eq!(update["method"], "models.updated");
        assert_eq!(update["params"]["generation"], json!(generation));
        assert_eq!(summary["method"], "operation.message");
        assert_eq!(
            summary["params"]["kind"],
            json!("model.catalog.refresh")
        );
    }

    scope.request_shutdown();
    finish_run(run_task)
        .await
        .expect("graceful daemon shutdown");
}



#[tokio::test]
async fn status_refreshes_forward_only_actual_selected_events() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("status-refresh").await;
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("live session scope");
    let (session_subscription, _) = client
        .subscribe_session_events(
            &session_id,
            &[
                "session.metadata_updated",
                "session.turn.completed",
                "session.turn.started",
                "status.updated",
            ],
        )
        .await;
    assert_eq!(
        session_subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    let (global_subscription, _) = client
        .subscribe_global_events(&["config.reloaded", "status.updated"])
        .await;
    assert_eq!(global_subscription["result"]["scope"], json!({ "global": true }));

    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &session_scope,
            "status_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: session_meta(&session_id),
                operation_id: None,
            },
        )
        .await
        .expect("publish metadata update");
    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &session_scope,
            "status_test",
            None,
            TurnStartedEvent {
                session_id: SessionId::new(session_id.clone()),
                agent_id: AgentId::new("agent-status"),
                turn_id: TurnId::new("turn-status"),
                config_version: 1,
                operation_id: None,
            },
        )
        .await
        .expect("publish turn start");
    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            &session_scope,
            "status_test",
            None,
            TurnCompletedEvent {
                session_id: SessionId::new(session_id.clone()),
                agent_id: AgentId::new("agent-status"),
                turn_id: TurnId::new("turn-status"),
                status: TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: None,
                operation_id: None,
            },
        )
        .await
        .expect("publish turn completion");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain typed session events");
    let mut session_notifications = Vec::new();
    for _ in 0..3 {
        session_notifications.push(client.read_next_frame().await);
    }
    let methods: BTreeSet<_> = session_notifications
        .iter()
        .map(|frame| frame["method"].as_str().unwrap())
        .collect();
    assert_eq!(
        methods,
        BTreeSet::from([
            "session.metadata_updated",
            "session.turn.completed",
            "session.turn.started",
        ])
    );
    assert!(session_notifications
        .iter()
        .all(|frame| frame["params"]["session_id"] == json!(session_id)));
    assert!(session_notifications
        .iter()
        .all(|frame| frame["method"] != "status.updated"));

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
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain config event");
    let config_notification = client.read_next_frame().await;
    assert_eq!(config_notification["method"], "config.reloaded");
    assert!(config_notification["params"].is_object());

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
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    ensure_operation_id_issuer(&scope);
    let (client_stream, server_stream) = tokio::io::duplex(64);
    let (server_reader, server_writer) = tokio::io::split(server_stream);
    let inner = Arc::clone(&extension.inner);
    let setup_work = extension
        .inner
        .ingress()
        .try_admit()
        .expect("admit injected stdio test connection");
    let serve_scope = scope.clone();
    let serve_task = spawn_gracefully(&extension, &scope, async move {
        crate::rpc::serve_connection(
            inner,
            serve_scope,
            server_reader,
            server_writer,
            setup_work,
        )
        .await
    });
    let (client_reader, client_writer) = tokio::io::split(client_stream);
    let mut client = JsonClient::new(client_reader, client_writer);

    let (session_id, _, create_notifications) =
        client.create_session_with_response("slow").await;
    assert!(create_notifications.is_empty());
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("live session scope");
    let (subscription, notifications) = client
        .subscribe_session_events(&session_id, &["session.created", "session.deleted"])
        .await;
    assert_eq!(
        subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(notifications.is_empty(), "created event is not replayed");
    let published = 1024usize;
    for _ in 0..published {
        session_scope
            .event_bus()
            .publish(
                &topics::SESSION_CREATED,
                &session_scope,
                "test",
                None,
                SessionCreatedEvent {
                    meta: session_meta(&session_id),
                    scope_id: session_scope.id(),
                    operation_id: None,
                },
            )
            .await
            .expect("publish scoped session.created");
    }
    for _ in 0..published {
        scope
            .event_bus()
            .publish(
                &topics::SESSION_DELETED,
                &scope,
                "test",
                None,
                SessionDeletedEvent {
                    session_id: SessionId::new(session_id.clone()),
                    operation_id: None,
                },
            )
            .await
            .expect("publish root-scoped session.deleted");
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
    let delivered_deleted = notifications
        .iter()
        .filter(|notification| notification["method"].as_str() == Some("session.deleted"))
        .count();
    assert!(
        delivered_deleted < published,
        "slow-client deletion buffering must be bounded (delivered {delivered_deleted} of {published})"
    );

    drop(client);
    scope.request_shutdown();
    finish_run(serve_task).await.expect("stdio connection shutdown");
}

// --- DMN-API-03: explicit event delivery never follows action results ---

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
async fn action_results_do_not_enroll_or_fabricate_event_notifications() {
    let scope = Scope::new_root(document(&creator_config()));
    let controller = Arc::new(MockController::new(&scope));
    controller.configure_turn_fixture(0, false);
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut client, run_task) = injected_stdio_client(&extension, &scope).await;

    let (session_id, create, create_notifications) =
        client.create_session_with_response("explicit-only").await;
    assert_operation_envelope(&create);
    assert!(create_notifications.is_empty(), "create does not enroll its connection");
    scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &scope,
            "test",
            None,
            SessionCreatedEvent {
                meta: session_meta(&session_id),
                scope_id: scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("publish unrelated root session.created");
    scope
        .event_bus()
        .publish(
            &TOPIC_CONFIG_RELOADED,
            &scope,
            "test",
            None,
            ConfigReloadedEvent {
                previous_version: 1,
                new_version: 2,
                changed_sections: Vec::new(),
            },
        )
        .await
        .expect("publish unselected global config event");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain unselected creation events");

    let (subscribe, subscribe_notifications) = client
        .subscribe_session_events(
            &session_id,
            &[
                "activity.completed",
                "session.created",
                "session.turn.completed",
            ],
        )
        .await;
    assert_eq!(
        subscribe["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(subscribe_notifications.is_empty(), "subscription does not replay history");

    let (turn, mut notifications) = client.submit_turn(&session_id, "direct result").await;
    let operation_id = assert_operation_envelope(&turn).to_string();
    assert_eq!(
        turn["result"]["outcome"]["turn"]["status"],
        json!("completed")
    );
    let completed = turn_completed_outcome(&turn);
    scope
        .event_bus()
        .publish(
            &TOPIC_CONFIG_RELOADED,
            &scope,
            "test",
            None,
            ConfigReloadedEvent {
                previous_version: 2,
                new_version: 3,
                changed_sections: Vec::new(),
            },
        )
        .await
        .expect("publish another unselected config event");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain terminal events");
    while notifications.len() < 2 {
        notifications.push(client.read_next_frame().await);
    }
    let terminal = find_session_notification(
        &notifications,
        "session.turn.completed",
        &session_id,
    )
    .expect("actual terminal event");
    assert_correlated_turn_completed_notification(terminal, &completed, &operation_id);
    let activity = notifications
        .iter()
        .find(|frame| frame["method"] == "activity.completed")
        .expect("actual owner completion");
    assert_eq!(activity["params"]["operation_id"], json!(operation_id));
    assert!(
        notifications
            .iter()
            .all(|frame| frame["method"] != "session.created"
                && frame["method"] != "status.updated"
                && frame["method"] != "config.reloaded"),
        "only explicitly selected actual owner events may be delivered: {notifications:?}"
    );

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

    let other_port = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 7879 },
        ..DaemonConfig::default()
    };
    assert!(
        crate::transport_comparator(&absent, &document(&other_port), &path)
            .expect("valid transports compare"),
        "a same-type TCP port change must not be restart-pending"
    );

    let different_type = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        ..DaemonConfig::default()
    };
    assert!(
        !crate::transport_comparator(&absent, &document(&different_type), &path)
            .expect("valid transports compare"),
        "a different connection type must be restart-pending"
    );

    let mut missing_transport = serde_json::to_value(DaemonConfig::default())
        .expect("serialize default daemon config");
    missing_transport
        .as_object_mut()
        .expect("daemon config object")
        .remove("transport");
    let missing_transport_root = raw_daemon_document(missing_transport);
    assert!(
        crate::transport_comparator(&absent, &missing_transport_root, &path)
            .expect("a present section without transport uses the per-field transport default"),
        "a present partial section normalizes its omitted transport to the default"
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
                .expect("a present partial section uses per-field defaults for hot fields"),
            "a present daemon child missing {field} must normalize its transport to the default"
        );
    }
}

#[cfg(unix)]
#[test]
fn transport_comparator_compares_only_connection_type_without_io() {
    let path = transport_path();
    let directory = tempfile::tempdir().expect("unique tempdir");
    let active_path = directory.path().join("daemon.sock");
    let equivalent_path = std::path::PathBuf::from(format!(
        "{}//daemon.sock",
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
        "the comparison must not require the socket path to exist"
    );
    assert!(
        crate::transport_comparator(&document(&active), &document(&equivalent), &path)
            .expect("nonexistent paths compare without I/O"),
        "same-type Unix paths compare equivalent without I/O"
    );
    assert!(
        crate::transport_comparator(&document(&active), &document(&alias), &path)
            .expect("different Unix path spellings are the same connection type"),
        "a symlink alias spelling is the same connection type and not restart-pending"
    );
    let tcp = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    assert!(
        !crate::transport_comparator(&document(&active), &document(&tcp), &path)
            .expect("different connection types compare"),
        "unix_socket to tcp_loopback is a restart-pending connection-type change"
    );
    let trailing_separator = DaemonConfig {
        transport: DaemonTransport::UnixSocket {
            path: std::path::PathBuf::from(format!("{}/", active_path.display())),
        },
        ..DaemonConfig::default()
    };
    assert!(
        crate::transport_comparator(
            &document(&active),
            &document(&trailing_separator),
            &path
        )
        .is_err(),
        "a trailing separator is rejected before transport comparison"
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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    let outcome = authority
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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
        transport: DaemonTransport::StdioNdjson,
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("a schema-valid connection-type change is pending, not rejected");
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

    let outcome = authority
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
async fn daemon_section_add_remove_uses_defaults_while_transport_is_pending() {
    let active = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_connections: 4,
        max_frame_bytes: 4096,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&active));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let bound = extension.bound_endpoint().expect("bound endpoint");

    let desired = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..active.clone()
    };
    let pending = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("a connection-type change must remain restart-pending");
    assert_eq!(pending.status, ConfigReloadStatus::Partial);
    assert_eq!(pending.pending_paths, vec![transport_path()]);

    let removed = root_document(json!({
        "frontend": { "top_status_bar": ["{session}"] }
    }));
    let removed = authority
        .propose_reload(&scope, removed)
        .await
        .expect("removing the daemon table must default omitted fields");
    assert_eq!(removed.status, ConfigReloadStatus::Partial);
    assert_eq!(removed.pending_paths, vec![transport_path()]);
    let defaults = DaemonConfig {
        transport: active.transport.clone(),
        ..DaemonConfig::default()
    };
    assert_eq!(&*extension.active_config_for_test(), &defaults);
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));

    let added = root_document(json!({
        "frontend": { "daemon": { "max_connections": 8 } }
    }));
    let added = authority
        .propose_reload(&scope, added)
        .await
        .expect("a partial daemon table must use defaults while transport is pending");
    assert_eq!(added.status, ConfigReloadStatus::Partial);
    assert_eq!(added.pending_paths, vec![transport_path()]);
    let added_config = DaemonConfig {
        transport: active.transport.clone(),
        max_connections: 8,
        ..DaemonConfig::default()
    };
    assert_eq!(&*extension.active_config_for_test(), &added_config);
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));

    let applied = root_document(json!({
        "frontend": {
            "daemon": {
                "transport": { "type": "stdio_ndjson" },
                "max_connections": 9,
            }
        }
    }));
    let applied = authority
        .propose_reload(&scope, applied)
        .await
        .expect("matching active transport clears pending");
    assert_eq!(applied.status, ConfigReloadStatus::Applied);
    assert!(applied.pending_paths.is_empty());
    let applied_config = DaemonConfig {
        transport: active.transport,
        max_connections: 9,
        ..DaemonConfig::default()
    };
    assert_eq!(&*extension.active_config_for_test(), &applied_config);
    assert_eq!(extension.bound_endpoint().as_ref(), Some(&bound));

    extension.shutdown(&scope).await.expect("shutdown daemon");
}

#[tokio::test]
async fn post_init_keeps_the_latest_committed_hot_configuration() {
    let initial = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 4096,
        ..DaemonConfig::default()
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&initial));
    let extension = FrontendDaemonExtension::new();
    extension.init(&scope).await.expect("init daemon");
    validate_daemon_startup(&scope).await;
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");

    let desired = DaemonConfig {
        max_connections: 9,
        ..initial
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("commit a hot setting before activation");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);

    extension
        .post_init(&scope)
        .await
        .expect("post-init daemon from latest effective snapshot");
    assert_eq!(extension.active_config_for_test().max_connections, 9);
    assert!(matches!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Tcp(_))
    ));
    extension.shutdown(&scope).await.expect("shutdown daemon");
}


#[cfg(unix)]
#[tokio::test]
async fn unix_same_type_path_changes_apply_without_activating_before_run() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("rcode-daemon.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(path.exists(), "init binds the configured socket path");

    let lexical_equivalent = std::path::PathBuf::from(format!(
        "{}//{}",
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
    let outcome = authority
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
    let status = extension
        .transport_status()
        .expect("transport status after post_init");
    assert_eq!(status.bound, Some(BoundEndpoint::Unix(path.clone())));
    assert!(status.error.is_none());

    let alias = directory.path().join("rcode-daemon-alias.sock");
    std::os::unix::fs::symlink(&path, &alias).expect("create symlink alias");
    let mut candidate = document(&config);
    daemon_section_mut(&mut candidate)
        .get_mut("transport")
        .expect("transport object")
        .as_object_mut()
        .expect("transport object")
        .insert("path".to_string(), json!(alias.to_string_lossy()));
    let outcome = authority
        .propose_reload(&scope, candidate)
        .await
        .expect("a same-type alias path applies without restart");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone())),
        "same-type activation starts only in run, not before"
    );
    assert_eq!(
        std::fs::read_link(&alias).expect("alias target"),
        path,
        "the symlink alias must not be canonicalized into the target"
    );
    assert_eq!(
        extension
            .transport_status()
            .expect("transport status")
            .target,
        DaemonTransport::UnixSocket { path: alias.clone() }
    );

    let other = directory.path().join("rcode-daemon-other.sock");
    let mut candidate = document(&config);
    daemon_section_mut(&mut candidate)
        .get_mut("transport")
        .expect("transport object")
        .as_object_mut()
        .expect("transport object")
        .insert("path".to_string(), json!(other.to_string_lossy()));
    let outcome = authority
        .propose_reload(&scope, candidate)
        .await
        .expect("another same-type path applies without restart");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 4);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path.clone()))
    );
    assert!(
        !other.exists(),
        "pre-run commits must not create or bind the new socket path"
    );
    assert!(path.exists());

    extension.shutdown(&scope).await.expect("shutdown daemon");
    assert!(!path.exists(), "shutdown unlinks the bound socket path");
    assert!(
        std::fs::symlink_metadata(&alias).is_ok(),
        "shutdown must not touch a symlink alias"
    );
}

// --- DMN-ACC-23 / DMN-API-04: same-type live transport activation ---

#[tokio::test]
async fn same_type_tcp_port_switch_retains_clients_subscriptions_and_shared_limits() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 2,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 10,
        max_request_burst: 10,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let clock = Arc::new(TestClock::default());
    let extension = Arc::new(FrontendDaemonExtension::new());
    let clock_for_daemon: Arc<dyn MonotonicClock> = clock.clone();
    extension.set_clock_for_test(clock_for_daemon);
    initialize_daemon(&extension, &scope).await;
    let old_bound = extension.bound_endpoint().expect("startup bound endpoint");
    let old_addr = tcp_endpoint(extension.as_ref());
    assert_eq!(
        extension
            .transport_status()
            .expect("startup transport status")
            .bound,
        Some(old_bound.clone())
    );
    let run_task = spawn_run(&extension, &scope);

    let mut retained = tcp_client(old_addr).await;
    let mut second = tcp_client(old_addr).await;
    let (session_id, _, create_notifications) =
        retained.create_session_with_response("retained").await;
    assert!(create_notifications.is_empty());
    let (subscribe, subscribe_notifications) = retained
        .subscribe_session_events(&session_id, &["session.closed"])
        .await;
    assert_eq!(
        subscribe["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(subscribe_notifications.is_empty());
    // create + subscribe + 3 health = 5 of 10 tokens consumed on the retained connection.
    assert_admitted(&mut retained, 3).await;
    assert_eq!(
        second.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    await_active_connections(&extension, 2).await;

    let new_port = free_tcp_port();
    let target = DaemonTransport::TcpLoopback { port: new_port };
    let mut restart_required = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let desired = DaemonConfig {
        transport: target.clone(),
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("same-type TCP port change applies live");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
            .await
            .is_err(),
        "a same-type TCP port change must not report restart pending"
    );

    let new_bound = loopback_endpoint(new_port);
    let status = wait_for_transport_bound(&extension, &target, &new_bound).await;
    assert_eq!(status.bound, Some(new_bound.clone()));
    assert_eq!(status.error, None);
    assert_eq!(extension.bound_endpoint(), Some(new_bound.clone()));
    let new_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), new_port);

    // Preserved connection-local token bucket: 5 remain, the 6th is denied.
    assert_admitted(&mut retained, 5).await;
    assert_rate_limited(&mut retained).await;
    assert_eq!(
        second.health().await["result"]["status"].as_str(),
        Some("ok"),
        "the second established connection must remain usable"
    );

    // max_connections remains shared across old and new listeners.
    assert_connection_refused(tcp_client(new_addr).await).await;
    await_active_connections(&extension, 2).await;

    drop(second);
    await_active_connections(&extension, 1).await;
    let mut recovered = tcp_client(new_addr).await;
    // A fresh connection on the new listener starts with the full effective burst.
    assert_admitted(&mut recovered, 10).await;
    assert_rate_limited(&mut recovered).await;
    clock.advance(Duration::from_secs(1));
    await_active_connections(&extension, 2).await;

    // The old listener stops accepting new connections after handoff.
    wait_until_tcp_refuses(old_addr).await;

    // The subscription installed on the retained connection survives the listener switch.
    let close_id = recovered
        .send_request(
            "session.close",
            json!({ "session_id": session_id }),
        )
        .await;
    let (close, _) = recovered.read_until_response(close_id).await;
    assert_eq!(close["result"]["outcome"]["closed"], json!(true));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain session close notification");
    let notification = retained.read_next_frame().await;
    assert_session_notification(&notification, "session.closed", &session_id);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn occupied_tcp_target_keeps_old_listener_serving_and_retries_until_released() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let old_bound = extension.bound_endpoint().expect("startup bound endpoint");
    let old_addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut retained = tcp_client(old_addr).await;
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    let (blocker, occupied_port) = bind_occupied_tcp_listener();
    let target = DaemonTransport::TcpLoopback {
        port: occupied_port,
    };
    let mut restart_required = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let desired = DaemonConfig {
        transport: target.clone(),
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("an occupied same-type target still commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
            .await
            .is_err(),
        "a bind failure must not report a restart-pending path"
    );

    let status = wait_for_transport_failure(&extension, &target, &old_bound).await;
    assert_eq!(status.target, target);
    assert_eq!(status.bound, Some(old_bound.clone()));
    let error = status.error.expect("bind failure error");
    assert!(!error.is_empty());
    assert!(
        error.contains(&occupied_port.to_string()),
        "bind error must name the attempted endpoint: {error}"
    );
    assert_eq!(extension.bound_endpoint(), Some(old_bound.clone()));

    // Existing and newly accepted clients on the old listener stay usable during the failure.
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    let mut old_listener_client = tcp_client(old_addr).await;
    assert_eq!(
        old_listener_client.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    drop(blocker);
    let new_bound = loopback_endpoint(occupied_port);
    let status = wait_for_transport_bound(&extension, &target, &new_bound).await;
    assert_eq!(status.target, target);
    assert_eq!(status.bound, Some(new_bound.clone()));
    assert_eq!(status.error, None);
    assert_eq!(extension.bound_endpoint(), Some(new_bound.clone()));

    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    assert_eq!(
        old_listener_client.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    let new_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), occupied_port);
    let mut fresh = tcp_client(new_addr).await;
    assert_eq!(
        fresh.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    wait_until_tcp_refuses(old_addr).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn newer_same_type_target_supersedes_failing_retry() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let old_bound = extension.bound_endpoint().expect("startup bound endpoint");
    let old_addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut retained = tcp_client(old_addr).await;
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    let (blocker_a, port_a) = bind_occupied_tcp_listener();
    let mut blocker_b = bind_occupied_tcp_listener();
    while blocker_b.1 == port_a {
        drop(blocker_b.0);
        blocker_b = bind_occupied_tcp_listener();
    }
    let (blocker_b_listener, port_b) = blocker_b;
    let target_a = DaemonTransport::TcpLoopback { port: port_a };
    let desired_a = DaemonConfig {
        transport: target_a.clone(),
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired_a))
        .await
        .expect("first occupied same-type target commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    wait_for_transport_failure(&extension, &target_a, &old_bound).await;

    let target_b = DaemonTransport::TcpLoopback { port: port_b };
    let desired_b = DaemonConfig {
        transport: target_b.clone(),
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired_b))
        .await
        .expect("newer same-type target supersedes the failing retry");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    let status = wait_for_transport_failure(&extension, &target_b, &old_bound).await;
    let error = status.error.expect("second bind failure error");
    assert!(
        error.contains(&port_b.to_string()),
        "superseding failure must report the current target endpoint: {error}"
    );
    assert_eq!(status.target, target_b);

    drop(blocker_b_listener);
    let new_bound = loopback_endpoint(port_b);
    let status = wait_for_transport_bound(&extension, &target_b, &new_bound).await;
    assert_eq!(status.target, target_b);
    assert_eq!(status.bound, Some(new_bound.clone()));
    assert_eq!(status.error, None);
    assert_eq!(extension.bound_endpoint(), Some(new_bound.clone()));

    // Free the obsolete target and allow several retry intervals: it must never activate.
    drop(blocker_a);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let status = extension.transport_status().expect("transport status");
    assert_eq!(status.target, target_b);
    assert_eq!(status.bound, Some(new_bound));
    assert_eq!(status.error, None);
    let obsolete_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port_a);
    assert!(
        TcpStream::connect(obsolete_addr).await.is_err(),
        "the superseded target must not activate after its obstacle is released"
    );
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn stop_ingress_cancels_pending_transport_retry() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let old_bound = extension.bound_endpoint().expect("startup bound endpoint");
    let old_addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut retained = tcp_client(old_addr).await;
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    let (blocker, occupied_port) = bind_occupied_tcp_listener();
    let target = DaemonTransport::TcpLoopback {
        port: occupied_port,
    };
    let desired = DaemonConfig {
        transport: target.clone(),
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("occupied same-type target commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let failed = wait_for_transport_failure(&extension, &target, &old_bound).await;
    let reported_error = failed.error.expect("bind failure error");
    assert!(!reported_error.is_empty());

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    let after_stop = extension.transport_status().expect("transport status");
    assert_eq!(after_stop.target, target);
    assert_eq!(after_stop.bound, Some(old_bound.clone()));
    assert_eq!(after_stop.error, Some(reported_error.clone()));

    drop(blocker);
    // More than several 50ms retry intervals: a cancelled retry must not activate.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = extension.transport_status().expect("transport status");
    assert_eq!(status.target, target);
    assert_eq!(status.bound, Some(old_bound.clone()));
    assert_eq!(status.error, Some(reported_error));
    assert_eq!(extension.bound_endpoint(), Some(old_bound.clone()));
    let new_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), occupied_port);
    assert!(
        TcpStream::connect(new_addr).await.is_err(),
        "StopIngress must cancel pending transport retries"
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn stop_ingress_before_run_prevents_committed_same_type_activation() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let old_bound = extension.bound_endpoint().expect("startup bound endpoint");

    let new_port = free_tcp_port();
    let target = DaemonTransport::TcpLoopback { port: new_port };
    let desired = DaemonConfig {
        transport: target.clone(),
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("same-type commit before run is accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let status = extension.transport_status().expect("transport status");
    assert_eq!(status.target, target);
    assert_eq!(status.bound, Some(old_bound.clone()));
    assert_eq!(status.error, None);
    assert_eq!(extension.bound_endpoint(), Some(old_bound.clone()));
    let new_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), new_port);
    assert!(
        TcpStream::connect(new_addr).await.is_err(),
        "passive start must not activate a committed replacement before run"
    );

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress before run");
    let run_task = spawn_run(&extension, &scope);
    tokio::time::sleep(Duration::from_millis(50)).await;
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");

    let status = extension.transport_status().expect("transport status");
    assert_eq!(status.target, target);
    assert_eq!(
        status.bound,
        Some(old_bound.clone()),
        "StopIngress must prevent future listener activation"
    );
    assert_eq!(status.error, None);
    assert_eq!(extension.bound_endpoint(), Some(old_bound.clone()));
    assert!(
        TcpStream::connect(new_addr).await.is_err(),
        "a sealed ingress must not publish the committed target"
    );
    extension.shutdown(&scope).await.expect("shutdown daemon");
    assert_eq!(extension.transport_status(), None);
}

#[cfg(unix)]
#[tokio::test]
async fn same_type_unix_socket_switch_retries_failed_bind_and_unlinks_old_socket() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path_a = directory.path().join("rcode-daemon-a.sock");
    let path_b = directory.path().join("rcode-daemon-b.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket {
            path: path_a.clone(),
        },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    assert_eq!(
        extension.bound_endpoint(),
        Some(BoundEndpoint::Unix(path_a.clone()))
    );
    assert!(path_a.exists(), "post_init binds the configured unix socket");
    let run_task = spawn_run(&extension, &scope);

    let stream_a = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path_a))
        .await
        .expect("unix connect timed out")
        .expect("connect unix daemon");
    let (reader_a, writer_a) = tokio::io::split(stream_a);
    let mut retained = JsonClient::new(reader_a, writer_a);
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    let (session_id, _, create_notifications) =
        retained.create_session_with_response("unix-retained").await;
    assert!(create_notifications.is_empty());
    let (subscribe, subscribe_notifications) = retained
        .subscribe_session_events(&session_id, &["session.closed"])
        .await;
    assert_eq!(
        subscribe["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(subscribe_notifications.is_empty());

    std::fs::write(&path_b, b"occupied").expect("occupy target unix socket path");
    let target_b = DaemonTransport::UnixSocket {
        path: path_b.clone(),
    };
    let desired = DaemonConfig {
        transport: target_b.clone(),
        ..config.clone()
    };
    let mut restart_required = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("same-type unix path change applies live");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
            .await
            .is_err(),
        "a same-type unix path change must not report restart pending"
    );

    let old_unix_bound = BoundEndpoint::Unix(path_a.clone());
    let status = wait_for_transport_failure(&extension, &target_b, &old_unix_bound).await;
    let error = status.error.expect("bind failure error");
    assert!(!error.is_empty());
    assert!(
        error.contains(&path_b.display().to_string()),
        "bind error must name the attempted socket path: {error}"
    );
    assert_eq!(extension.bound_endpoint(), Some(old_unix_bound));
    assert!(path_a.exists());
    assert_eq!(
        std::fs::read(&path_b).expect("occupied path file"),
        b"occupied"
    );
    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    std::fs::remove_file(&path_b).expect("release target unix socket path");
    let new_bound = BoundEndpoint::Unix(path_b.clone());
    let status = wait_for_transport_bound(&extension, &target_b, &new_bound).await;
    assert_eq!(status.target, target_b);
    assert_eq!(status.bound, Some(new_bound.clone()));
    assert_eq!(status.error, None);
    assert_eq!(extension.bound_endpoint(), Some(new_bound));
    assert!(path_b.exists(), "new unix socket must be bound");
    assert!(
        !path_a.exists(),
        "old daemon-owned unix socket must be unlinked after handoff"
    );

    assert_eq!(
        retained.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    let old_connect =
        tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path_a))
            .await
            .expect("old unix socket connect timed out");
    assert!(
        old_connect.is_err(),
        "old unix listener must stop accepting after handoff"
    );
    let new_stream = tokio::time::timeout(Duration::from_secs(5), UnixStream::connect(&path_b))
        .await
        .expect("new unix socket connect timed out")
        .expect("connect new unix daemon socket");
    let (reader_b, writer_b) = tokio::io::split(new_stream);
    let mut fresh = JsonClient::new(reader_b, writer_b);
    assert_eq!(
        fresh.health().await["result"]["status"].as_str(),
        Some("ok")
    );
    let close_id = fresh
        .send_request(
            "session.close",
            json!({ "session_id": session_id }),
        )
        .await;
    let (close, _) = fresh.read_until_response(close_id).await;
    assert_eq!(close["result"]["outcome"]["closed"], json!(true));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain session close notification");
    let notification = retained.read_next_frame().await;
    assert_session_notification(&notification, "session.closed", &session_id);

    // A foreign replacement file at the old path must survive daemon teardown.
    std::fs::write(&path_a, b"replacement").expect("write foreign file at old socket path");
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
    assert!(
        !path_b.exists(),
        "active daemon unix socket must be cleaned after run"
    );
    assert_eq!(
        std::fs::read(&path_a).expect("foreign file preserved"),
        b"replacement"
    );
    extension.shutdown(&scope).await.expect("shutdown daemon");
    assert_eq!(
        std::fs::read(&path_a).expect("foreign file preserved after shutdown"),
        b"replacement"
    );
    assert!(!path_b.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn connection_type_change_stays_pending_without_creating_unix_socket() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let target_path = directory.path().join("pending.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let old_bound = extension.bound_endpoint().expect("startup bound endpoint");
    let old_addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(old_addr).await;
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    let mut reloaded = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("subscribe config.reloaded");
    let mut restart_required = scope
        .event_bus()
        .subscribe(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("subscribe config.restart_required");
    let target = DaemonTransport::UnixSocket {
        path: target_path.clone(),
    };
    let desired = DaemonConfig {
        transport: target,
        ..config.clone()
    };
    let outcome = authority
        .propose_reload(&scope, document(&desired))
        .await
        .expect("a connection-type change is pending, not rejected");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, vec![transport_path()]);
    let event = tokio::time::timeout(Duration::from_millis(100), restart_required.recv())
        .await
        .expect("pending connection type must emit config.restart_required")
        .expect("restart channel open");
    assert_eq!(event.payload.pending_paths, vec![transport_path()]);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), reloaded.recv())
            .await
            .is_err(),
        "a pending connection-type change must not emit config.reloaded"
    );
    assert_eq!(extension.bound_endpoint(), Some(old_bound.clone()));
    let status = extension.transport_status().expect("transport status");
    assert_eq!(
        status.target, config.transport,
        "pending connection-type change keeps the active committed target"
    );
    assert_eq!(status.bound, Some(old_bound.clone()));
    assert_eq!(status.error, None);
    assert!(
        !target_path.exists(),
        "a pending connection type must not create its unix socket"
    );
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    let outcome = authority
        .propose_reload(&scope, document(&config))
        .await
        .expect("reverting clears the pending connection-type change");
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
        "reverting to the active connection type changes no effective state"
    );
    assert_eq!(extension.bound_endpoint(), Some(old_bound));
    assert!(!target_path.exists());
    assert_eq!(
        client.health().await["result"]["status"].as_str(),
        Some("ok")
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[test]
fn shared_only_frontend_and_legacy_namespace_use_daemon_defaults() {
    let document = root_document(json!({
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
    }));
    assert!(
        crate::daemon_section(document.get("frontend"))
            .expect("read only the owned frontend child")
            .is_none()
    );
    let context = rcode_core::ConfigResolutionContext::new(None);
    assert_eq!(
        crate::resolve_config(&json!({}), &context).expect("empty daemon settings use defaults"),
        DaemonConfig::default()
    );
}


#[test]
fn present_daemon_child_defaults_each_omitted_field() {
    let context = rcode_core::ConfigResolutionContext::new(None);
    for field in [
        "transport",
        "max_connections",
        "max_frame_bytes",
        "max_requests_per_second",
        "max_request_burst",
        "schedules",
    ] {
        let mut section = serde_json::to_value(DaemonConfig::default())
            .expect("serialize default daemon config");
        section
            .as_object_mut()
            .expect("daemon config object")
            .remove(field);
        assert_eq!(
            crate::resolve_config(&section, &context)
                .expect("an omitted field uses its own default"),
            DaemonConfig::default(),
            "omitted {field} must default in a present daemon section"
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
        &["config_loader", "agent_runtime", "llm_balancer"][..]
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
    assert_startup_error(
        Arc::new(FrontendDaemonExtension::new()),
        document(&config),
        expected_field,
    )
    .await;
}

const STARTUP_SOURCE_COORDINATOR: &str = "frontend_daemon_test_startup_source";

struct StartupSourceCoordinator {
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl StartupSourceCoordinator {
    fn new() -> (Self, Arc<Mutex<Option<ConfigSourceAuthority>>>) {
        let authority = Arc::new(Mutex::new(None));
        (
            Self {
                authority: Arc::clone(&authority),
            },
            authority,
        )
    }
}

#[async_trait::async_trait]
impl Extension for StartupSourceCoordinator {
    fn name(&self) -> &str {
        STARTUP_SOURCE_COORDINATOR
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        let mut slot = lock_or_recover(&self.authority);
        if slot.is_some() {
            return Err(CoreError::Config(
                "configuration source authority was already bound".to_string(),
            ));
        }
        *slot = Some(authority);
        Ok(())
    }
}

async fn assert_startup_error(
    extension: Arc<FrontendDaemonExtension>,
    initial: ConfigDocument,
    expected_field: &str,
) {
    let extension_registration: Arc<dyn Extension> = extension.clone();
    let (coordinator, authority_slot) = StartupSourceCoordinator::new();
    let engine = EngineBuilder::new()
        .register_arc(extension_registration)
        .expect("register daemon extension")
        .register(coordinator)
        .expect("register startup source coordinator")
        .with_config_source_coordinator(STARTUP_SOURCE_COORDINATOR)
        .build()
        .expect("build validation engine");
    let scope = engine.root_scope();
    let authority = lock_or_recover(&authority_slot)
        .take()
        .expect("startup source coordinator received the configuration source authority");
    authority
        .replace_initial(&scope, initial)
        .expect("install initial candidate");
    let error = engine
        .init()
        .await
        .expect_err("invalid startup configuration must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "frontend_daemon");
            assert!(
                reason.field().contains(expected_field),
                "unexpected validation field: {}",
                reason.field()
            );
            assert!(!reason.guidance().is_empty());
        }
        other => panic!("unexpected startup error: {other}"),
    }
    assert_eq!(extension.bound_endpoint(), None);
}


#[tokio::test]
async fn invalid_transport_schema_is_rejected_before_listener_activation() {
    let mut raw = serde_json::to_value(DaemonConfig::default())
        .expect("serialize default daemon config");
    raw["transport"] = json!({"type": "tcp_loopback", "port": 65536});
    assert_startup_error(
        Arc::new(FrontendDaemonExtension::new()),
        raw_daemon_document(raw),
        "transport",
    )
    .await;
}


// --- DMN-API-05 / DMN-ACC-11: graceful ingress sealing and producer/observer drain ---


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
    let controller = Arc::new(MockController::new(&scope));
    let admitted = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    controller.configure_turn_gate(Arc::clone(&admitted), Arc::clone(&release));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let (session_id, _, create_notifications) =
        client.create_session_with_response("drain").await;
    assert!(create_notifications.is_empty());
    let turn_request = client
        .send_request(
            "turn.submit",
            json!({ "session_id": session_id, "input": "gated" }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), admitted.acquire())
        .await
        .expect("admitted turn must reach the controller")
        .expect("turn admission gate closed")
        .forget();

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");

    // The post-seal frame and new-connection refusal are proven by the dedicated ingress test;
    // this test keeps its focus on the admitted turn's owner result and response flush.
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

    let (response, notifications) = client.read_until_response(turn_request).await;
    assert_operation_envelope(&response);
    assert_eq!(
        response["result"]["outcome"]["turn"]["status"],
        json!("completed")
    );
    assert!(response["result"]["outcome"]["turn"]["final_content"]
        .as_str()
        .unwrap()
        .starts_with("final-"));
    assert!(notifications.is_empty(), "results do not enroll event subscriptions");

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("DrainObservers");
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("subscribe turn submissions");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    let outcome = authority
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
        .register_service::<dyn SessionController>(Arc::new(MockController::new(&scope)))
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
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
    initialize_daemon(&extension, &scope).await;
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

/// `DrainObservers` forwards queued lifecycle events only through explicit, exact-scope
/// selectors; lifecycle invalidation is not a synthetic `status.updated`.
#[tokio::test]
async fn drain_observers_drains_only_explicitly_queued_session_events() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 8,
        max_frame_bytes: 16 * 1024,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        schedules: Vec::new(),
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let (session_id, _, create_notifications) =
        client.create_session_with_response("drain-observers").await;
    assert!(create_notifications.is_empty());
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("live session scope");
    let (subscription, notifications) = client
        .subscribe_session_events(
            &session_id,
            &["session.closed", "session.created"],
        )
        .await;
    assert_eq!(
        subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert!(notifications.is_empty(), "session.created is not replayed");

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    extension
        .quiesce(&scope, QuiescePhase::DrainProducers)
        .await
        .expect("DrainProducers");

    // No await yields to the forwarder between these publications and `DrainObservers`, so
    // both exact-scope envelopes remain queued for the observer-drain pass.
    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &session_scope,
            "drain_observer_test",
            None,
            SessionCreatedEvent {
                meta: controller
                    .active_meta(&SessionId::new(session_id.clone()))
                    .expect("session metadata"),
                scope_id: session_scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("publish queued session.created");
    session_scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &session_scope,
            "drain_observer_test",
            None,
            SessionClosedEvent {
                session_id: SessionId::new(session_id.clone()),
                reason: "drain-window".to_string(),
                operation_id: None,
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
    let closed = client.read_next_frame().await;
    assert_session_notification(&closed, "session.closed", &session_id);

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
    initialize_daemon(&extension, &scope).await;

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
/// unmodified 5-second per-layer teardown cap. DrainProducers remains pending on the owner
/// terminal future, not an event-bus submission/completion round trip.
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
    let controller = Arc::new(MockController::new(&scope));
    let turn_entered = Arc::new(Semaphore::new(0));
    let turn_release = Arc::new(Semaphore::new(0));
    controller.configure_turn_gate(Arc::clone(&turn_entered), Arc::clone(&turn_release));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);

    let mut client = tcp_client(addr).await;
    let (session_id, _, create_notifications) =
        client.create_session_with_response("virtual-time").await;
    assert!(create_notifications.is_empty());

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

    tokio::time::advance(Duration::from_secs(6)).await;
    assert_pending_once(drain.as_mut());

    handler_gate.proceed.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), turn_entered.acquire())
        .await
        .expect("direct turn owner was not invoked")
        .expect("turn owner gate closed")
        .forget();
    assert_pending_once(drain.as_mut());
    turn_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .expect("DrainProducers did not finish after the owner release")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");

    let (response, notifications) = client.read_until_response(turn_request).await;
    assert_operation_envelope(&response);
    assert_eq!(
        response["result"]["outcome"]["turn"]["status"],
        json!("completed")
    );
    assert_eq!(
        response["result"]["outcome"]["turn"]["final_content"],
        json!("final-session-1")
    );
    assert!(notifications.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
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

struct MockTextProviderExtension {
    provider: Arc<MockTextProvider>,
    _owner: Mutex<Option<ProviderOwner>>,
}

impl MockTextProviderExtension {
    fn new(provider: Arc<MockTextProvider>) -> Self {
        Self {
            provider,
            _owner: Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl Extension for MockTextProviderExtension {
    fn name(&self) -> &str {
        "dmn_acc_12_mock_provider"
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service::<ProviderRegistry, _>(|| {
            Arc::new(ProviderRegistry::new(scope))
        });
        let owner = registry.claim_owner("dmn_acc_12_mock_provider", ProviderDeclaration::physical(|_| {
            Ok(vec![("mock".to_string(), "mock".to_string())])
        }))?;
        *lock_or_recover(&self._owner) = Some(owner);
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.require_service::<ProviderRegistry>()?;
        registry.publish_initial()?;
        let provider: Arc<dyn LlmProvider> = self.provider.clone();
        lock_or_recover(&self._owner).as_ref().unwrap().replace_all(registry.generation(), vec![provider])
    }
}


/// Delegating extension wrapper that signals only after a real `StopIngress` callback returns.
///
/// Identity and ordering hints are preserved verbatim so the engine graph still sees the real
/// `agent_runtime`/`config_loader` edges. An optional `DrainProducers` gate lets the test hold
/// the engine before root cancellation while flushed daemon replies are observed (`DMN-ACC-12`).
struct StopIngressProbe {
    inner: Arc<dyn Extension>,
    completed: Arc<Semaphore>,
    completions: Arc<AtomicU64>,
    drain_producers: Option<(Arc<Semaphore>, Arc<Semaphore>)>,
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
            drain_producers: None,
        }
    }

    fn with_drain_producers_gate(mut self, entered: Arc<Semaphore>, proceed: Arc<Semaphore>) -> Self {
        self.drain_producers = Some((entered, proceed));
        self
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

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        self.inner.bind_config_source(authority)
    }

    async fn prepare_source_inputs(
        &self,
        scope: &Scope,
        inputs: &mut SourceInputs,
    ) -> CoreResult<()> {
        self.inner.prepare_source_inputs(scope, inputs).await
    }

    async fn prepare_sources(
        &self,
        context: &mut SourceContext<'_>,
    ) -> CoreResult<()> {
        self.inner.prepare_sources(context).await
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        self.inner.init(scope).await
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        self.inner.post_init(scope).await
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        self.inner.quiesce(scope, phase).await?;
        match phase {
            QuiescePhase::StopIngress => {
                self.completions.fetch_add(1, Ordering::SeqCst);
                self.completed.add_permits(1);
            }
            QuiescePhase::DrainProducers => {
                if let Some((entered, proceed)) = &self.drain_producers {
                    entered.add_permits(1);
                    let permit = proceed.acquire().await.map_err(|_| CoreError::External {
                        extension: self.name().to_string(),
                        message: "drain probe gate closed".to_string(),
                    })?;
                    permit.forget();
                }
            }
            QuiescePhase::DrainObservers => {}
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
/// text provider (`DMN-ACC-12`).
///
/// Both request handlers are admitted and parked before `StopIngress`; the handler gate is
/// released only after the real agent-runtime and config-loader `StopIngress` callbacks have
/// completed. The parked turn and manual reload then run during `DrainProducers`, commit their
/// effects, and flush their responses before the drain gate releases and root cancellation
/// begins.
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
    let loader_drain_entered = Arc::new(Semaphore::new(0));
    let loader_drain_proceed = Arc::new(Semaphore::new(0));
    let agent = Arc::new(StopIngressProbe::new(
        agent_real,
        Arc::clone(&agent_stop_ingress),
        Arc::clone(&stop_ingress_completions),
    ));
    let loader = Arc::new(
        StopIngressProbe::new(
            loader_real,
            Arc::clone(&loader_stop_ingress),
            Arc::clone(&stop_ingress_completions),
        )
        .with_drain_producers_gate(
            Arc::clone(&loader_drain_entered),
            Arc::clone(&loader_drain_proceed),
        ),
    );

    let provider_extension: Arc<dyn Extension> = Arc::new(MockTextProviderExtension::new(
        Arc::clone(&provider),
    ));
    let loader_extension: Arc<dyn Extension> = loader.clone();
    let agent_extension: Arc<dyn Extension> = agent.clone();
    let daemon_extension: Arc<dyn Extension> = daemon.clone();
    let engine = EngineBuilder::new()
        .register_arc(provider_extension)
        .expect("register the text-only mock provider extension")
        .register_arc(loader_extension)
        .expect("register the real config loader")
        .register_arc(agent_extension)
        .expect("register the real agent runtime")
        .register_arc(daemon_extension)
        .expect("register the real frontend daemon")
        .with_config_source_coordinator("config_loader")
        .build()
        .expect("build the real composition");

    let root = engine.root_scope();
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
    // A health round-trip proves `run` (post-init admission) is serving before requests.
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

    let turn_operation_id = assert_operation_envelope(turn_response);
    let turn_outcome = &turn_response["result"]["outcome"];
    assert_eq!(turn_outcome["status"].as_str(), Some("completed"));
    assert_eq!(
        turn_outcome["final_content"].as_str(),
        Some("dmn-acc-12-mock-completion")
    );
    assert!(turn_outcome["error"].is_null());
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        1,
        "the admitted turn must call the real agent loop exactly once"
    );
    assert!(notifications.is_empty(), "direct results do not synthesize wire events");
    assert!(
        tokio::time::timeout(Duration::ZERO, submissions.recv())
            .await
            .is_err(),
        "turn.submit must not publish SESSION_TURN_SUBMITTED"
    );

    let reload_operation_id = assert_operation_envelope(reload_response);
    assert_ne!(turn_operation_id, reload_operation_id);
    let reload_outcome = &reload_response["result"]["outcome"];
    let reload_version = reload_outcome["version"]
        .as_u64()
        .expect("reload outcome version");
    assert_eq!(reload_outcome["status"].as_str(), Some("Applied"));
    assert_eq!(reload_version, 2);
    assert_eq!(reload_outcome["pending_paths"], json!([]));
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

    // The loader's DrainProducers holds the engine before root cancellation; both flushed
    // responses must be observed while the run task is still draining.
    tokio::time::timeout(Duration::from_secs(5), loader_drain_entered.acquire())
        .await
        .expect("loader DrainProducers did not begin")
        .expect("loader drain gate closed")
        .forget();
    assert!(
        !run_task.is_finished(),
        "daemon responses must be flushed before graceful drain completes"
    );
    loader_drain_proceed.add_permits(1);

    let joined = tokio::time::timeout(Duration::from_secs(10), run_task)
        .await
        .expect("graceful engine run timed out");
    joined
        .expect("engine run task panicked")
        .expect("graceful engine run failed");

    let mut submitted_events = 0;
    while tokio::time::timeout(Duration::ZERO, submissions.recv())
        .await
        .ok()
        .flatten()
        .is_some()
    {
        submitted_events += 1;
    }
    assert_eq!(
        submitted_events, 0,
        "direct turn.submit must not publish SESSION_TURN_SUBMITTED"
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

    println!("DMN_ACC_12_OK version={reload_version} revision=2 turn=completed");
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
    initialize_daemon(&extension, &scope).await;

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
    let extension = Arc::new(FrontendDaemonExtension::new());
    extension.set_home_dir_for_test(None);
    assert_startup_error(
        extension,
        raw_daemon_document(raw),
        "transport.path",
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_directory_shaped_paths_are_rejected_before_commit() {
    let directory = tempfile::tempdir().expect("unique tempdir");
    let path = directory.path().join("daemon.sock");
    let config = DaemonConfig {
        transport: DaemonTransport::UnixSocket { path: path.clone() },
        max_connections: 4,
        max_frame_bytes: 4096,
        ..DaemonConfig::default()
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = FrontendDaemonExtension::new();
    initialize_daemon(&extension, &scope).await;
    let endpoint = extension.bound_endpoint();
    let invalid_paths = [
        format!("{}/", path.display()),
        format!("{}/.", path.display()),
        format!("{}/..", directory.path().join("child").display()),
    ];

    for invalid_path in invalid_paths {
        let error = authority
            .propose_reload(
                &scope,
                raw_daemon_document(json!({
                    "transport": {
                        "type": "unix_socket",
                        "path": invalid_path,
                    }
                })),
            )
            .await
            .expect_err("directory-shaped socket paths must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "frontend_daemon");
                assert_eq!(reason.field(), "frontend.daemon.transport.path");
                assert_eq!(reason.code(), "invalid_value");
                assert!(!reason.to_string().contains(&invalid_path));
            }
            other => panic!("unexpected reload error: {other}"),
        }
        assert_eq!(scope.config().version(), 1);
        assert!(scope.config_store().pending_restart_paths().is_empty());
        assert_eq!(extension.bound_endpoint(), endpoint);
        assert!(path.exists());
    }

    extension.shutdown(&scope).await.expect("shutdown daemon");
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_directory_shapes_after_expansion_fail_startup_validation() {
    let home = tempfile::tempdir().expect("unique tempdir");
    for suffix in ["/", "/.", "/.."] {
        let home_dir = std::path::PathBuf::from(format!(
            "{}{suffix}",
            home.path().display()
        ));
        let extension = Arc::new(FrontendDaemonExtension::new());
        extension.set_home_dir_for_test(Some(home_dir));
        assert_startup_error(
            extension,
            raw_daemon_document(json!({
                "transport": { "type": "unix_socket", "path": "~" }
            })),
            "transport.path",
        )
        .await;
    }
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
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;

    let mut invalid = serde_json::to_value(config).expect("serialize daemon config");
    invalid["max_frame_bytes"] = json!("1.5KB");
    let error = authority
        .propose_reload(&scope, raw_daemon_document(invalid))
        .await
        .expect_err("invalid units must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "frontend_daemon");
            assert_eq!(reason.field(), "frontend.daemon.max_frame_bytes");
            assert_eq!(reason.code(), "invalid_syntax");
            assert!(!reason.to_string().contains("1.5KB"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);

    extension.shutdown(&scope).await.expect("shutdown daemon");
}

#[tokio::test]
async fn invalid_daemon_settings_reload_preserves_effective_and_runtime_state() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        max_connections: 4,
        max_frame_bytes: 4096,
        schedules: Vec::new(),
        ..DaemonConfig::default()
    };
    let (scope, authority) = Scope::new_root_with_config_source(document(&config));
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let endpoint = extension.bound_endpoint();

    let mut invalid = serde_json::to_value(config).expect("serialize daemon config");
    invalid["max_connections"] = json!(0);
    let error = authority
        .propose_reload(&scope, raw_daemon_document(invalid))
        .await
        .expect_err("invalid daemon limits must reject the candidate");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_eq!(reason.owner(), "frontend_daemon");
            assert_eq!(reason.field(), "frontend.daemon.max_connections");
            assert_eq!(reason.code(), "range");
        }
        other => panic!("unexpected reload error: {other:?}"),
    }
    assert_eq!(scope.config().version(), 1);
    assert_eq!(extension.active_config_for_test().max_connections, 4);
    assert_eq!(extension.bound_endpoint(), endpoint);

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
    assert_eq!(error.owner(), "frontend_daemon");
    assert_eq!(error.field(), "frontend.daemon.schedules[*].interval_secs");
    assert_eq!(error.code(), "inexact_conversion");
}

#[cfg(unix)]
#[test]
fn transport_comparator_ignores_unix_path_spelling_and_hot_unit_string_fields() {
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
        "same-type transport ignores hot fields"
    );

    assert!(
        crate::transport_comparator(
            &raw_home,
            &raw_daemon_document(absolute_spelling),
            &path,
        )
        .expect("connection-type comparator ignores path spelling"),
        "the comparator must ignore Unix path spelling for restart equivalence"
    );
    let different_type = raw_daemon_document(json!({
        "transport": { "type": "tcp_loopback", "port": 0 }
    }));
    assert!(
        !crate::transport_comparator(&raw_home, &different_type, &path)
            .expect("different connection types compare"),
        "connection-type changes remain restart-pending"
    );
}

// Spec: DMN-ACC-14 / PROTO-API-08.
#[test]
fn caller_confirmation_waits_for_full_preview_flush() {
    let child_cwd = tempfile::tempdir().expect("create isolated caller child working directory");
    let current_exe = std::env::current_exe().expect("current test binary");
    let output = std::process::Command::new(current_exe)
        .arg("--exact")
        .arg("--ignored")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .arg("tests::caller_confirmation_waits_for_full_preview_flush_helper")
        .env_clear()
        .env("TMPDIR", child_cwd.path())
        .current_dir(child_cwd.path())
        .output()
        .expect("launch isolated caller confirmation helper");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "caller confirmation helper failed with {}:\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
}

#[tokio::test]
#[ignore = "launched by caller_confirmation_waits_for_full_preview_flush"]
async fn caller_confirmation_waits_for_full_preview_flush_helper() {
    assert!(std::env::vars_os().all(|(name, _)| {
        !name.to_string_lossy().starts_with("RCODE__")
    }));
    assert!(std::env::var_os("HOME").is_none());

    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        ..DaemonConfig::default()
    };
    let root = Scope::new_root(document(&config));
    let admission_probe = AdmissionSignalForTest::new_unarmed();
    root.register_service::<dyn crate::rpc::FrameAdmissionProbe>(admission_probe.clone())
        .expect("register frame admission barrier");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operation_ids = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(TestWriteGate::default());
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(
            CallerFixtureCommand::new(
                "/review",
                "/rev",
                "private-config-value",
                Arc::clone(&calls),
                Arc::clone(&operation_ids),
            )
            .with_confirmation_order(Arc::clone(&gate.order)),
        ))
        .expect("register generic confirmation fixture");
    root.register_service::<CommandRegistry>(registry)
        .expect("register caller command registry");

    let daemon = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&daemon, &root).await;
    let (mut client, serve_task) =
        flush_gated_stdio_client(&daemon, &root, Arc::clone(&gate)).await;
    let (mut other, other_task) = injected_stdio_client(&daemon, &root).await;

    gate.arm_next_flush();
    let preview_request_id = client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("preview did not reach the gated flush")
        .expect("writer gate closed")
        .forget();
    let (preview, preview_notes) = client.read_until_response(preview_request_id).await;
    assert!(preview["result"].get("operation_id").is_none());
    assert_eq!(preview["result"]["presentation"]["target"], json!("popup"));
    let preview_content = preview["result"]["content"]
        .as_str()
        .expect("value-free confirmation preview");
    assert_eq!(preview_content, "confirmation-preview");
    assert!(!preview_content.contains("private-config-value"));
    assert!(preview_notes.is_empty());

    let foreign_confirm_id = other
        .send_request("command.execute", json!({ "input": "/review confirm" }))
        .await;
    let (foreign_confirm, foreign_confirm_notes) =
        other.read_until_response(foreign_confirm_id).await;
    assert_fixed_error(&foreign_confirm, -32000, "Operation failed");
    assert!(foreign_confirm.get("result").is_none());
    assert!(foreign_confirm_notes.is_empty());

    admission_probe.arm();
    let premature_confirm_id = client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    admission_probe.wait_until_entered().await;
    admission_probe.release_one();
    admission_probe.wait_until_admitted().await;
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &["preview".to_string()],
        "confirmation must not run while preview flush is pending"
    );
    assert!(lock_or_recover(&operation_ids).is_empty());
    gate.release();

    let (premature_confirm, premature_confirm_notes) =
        client.read_until_response(premature_confirm_id).await;
    assert_fixed_error(&premature_confirm, -32000, "Operation failed");
    assert!(premature_confirm.get("result").is_none());
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &["preview".to_string()],
        "a pre-flush confirmation must be denied"
    );
    assert!(lock_or_recover(&operation_ids).is_empty());
    assert!(premature_confirm_notes
        .iter()
        .all(|notification| notification["method"].as_str()
            == Some("command.confirmation_ready")));
    let confirmation_ready = if let Some(notification) = premature_confirm_notes
        .iter()
        .find(|notification| notification["method"].as_str()
            == Some("command.confirmation_ready"))
    {
        notification.clone()
    } else {
        client.read_confirmation_ready(preview_request_id).await
    };
    assert_confirmation_ready(&confirmation_ready, preview_request_id);

    let confirm_request_id = client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    let (confirm, confirm_notes) = client.read_until_response(confirm_request_id).await;
    let confirm_operation = assert_operation_envelope(&confirm).to_string();
    assert_eq!(confirm["result"]["outcome"]["content"], json!("confirmation-receipt"));
    assert_eq!(
        confirm["result"]["outcome"]["presentation"]["target"],
        json!("message")
    );
    assert!(!confirm["result"]["outcome"]["content"]
        .as_str()
        .expect("value-free confirmation receipt")
        .contains("private-config-value"));
    assert!(confirm_notes.is_empty());
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &["preview".to_string(), "confirm".to_string()]
    );
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[confirm_operation.clone()]
    );
    let preview_flush_order = gate.order.preview_flush_completed.load(Ordering::SeqCst);
    let confirmation_execution_order = gate.order.confirmation_executed.load(Ordering::SeqCst);
    assert!(preview_flush_order > 0);
    assert!(confirmation_execution_order > 0);
    assert!(
        preview_flush_order < confirmation_execution_order,
        "the caller must execute only after the complete preview flush"
    );
    let replayed_confirm_id = client
        .send_request("command.execute", json!({ "input": "/review confirm" }))
        .await;
    let (replayed_confirm, replayed_confirm_notes) =
        client.read_until_response(replayed_confirm_id).await;
    assert_fixed_error(&replayed_confirm, -32000, "Operation failed");
    assert!(replayed_confirm.get("result").is_none());
    assert!(replayed_confirm_notes.is_empty());
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &["preview".to_string(), "confirm".to_string()]
    );
    assert_eq!(
        lock_or_recover(&operation_ids).as_slice(),
        &[confirm_operation.clone()]
    );
    let (mut disconnected_client, disconnected_task) =
        injected_stdio_client(&daemon, &root).await;
    let disconnect_dispatch_gate = TestDispatchGate::new();
    daemon.set_handler_dispatch_gate_for_test(Arc::clone(&disconnect_dispatch_gate));
    let disconnected_request_id = disconnected_client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(
        Duration::from_secs(5),
        disconnect_dispatch_gate.entered.acquire(),
    )
    .await
    .expect("disconnecting preview was not admitted")
    .expect("dispatch gate closed")
    .forget();
    disconnect_dispatch_gate.proceed.add_permits(1);
    let (disconnected_preview, disconnected_preview_notes) = disconnected_client
        .read_until_response(disconnected_request_id)
        .await;
    assert!(disconnected_preview["result"].get("operation_id").is_none());
    assert!(disconnected_preview_notes.is_empty());
    disconnected_client
        .read_confirmation_ready(disconnected_request_id)
        .await;
    disconnected_client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    tokio::time::timeout(
        Duration::from_secs(5),
        disconnect_dispatch_gate.entered.acquire(),
    )
    .await
    .expect("disconnecting confirmation was not admitted")
    .expect("dispatch gate closed")
    .forget();
    let calls_before_disconnect = lock_or_recover(&calls).clone();
    drop(disconnected_client);
    finish_run(disconnected_task)
        .await
        .expect("disconnected caller connection shutdown");
    disconnect_dispatch_gate.proceed.add_permits(1);
    let failure_preview_dispatch_gate = TestDispatchGate::new();
    failure_preview_dispatch_gate.proceed.add_permits(1);
    daemon.set_handler_dispatch_gate_for_test(Arc::clone(&failure_preview_dispatch_gate));
    let fail_gate = Arc::new(TestWriteGate::default());
    let (mut failed_client, failed_task) =
        flush_gated_stdio_client(&daemon, &root, Arc::clone(&fail_gate)).await;
    fail_gate.fail_next_flush();
    let failed_preview_request_id = failed_client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), fail_gate.entered.acquire())
        .await
        .expect("preview did not reach the failing flush")
        .expect("writer gate closed")
        .forget();
    let (failed_preview, failed_preview_notes) =
        failed_client.read_until_response(failed_preview_request_id).await;
    assert!(failed_preview["result"].get("operation_id").is_none());
    assert!(failed_preview_notes.is_empty());
    let mut expected_calls_after_failed_preview = calls_before_disconnect;
    expected_calls_after_failed_preview.push("preview".to_string());
    admission_probe.arm();
    failed_client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    admission_probe.wait_until_entered().await;
    admission_probe.release_one();
    admission_probe.wait_until_admitted().await;
    fail_gate.release();
    finish_run(failed_task)
        .await
        .expect("failed preview delivery closes its connection");
    assert!(
        matches!(failed_client.read_frame().await, Ok(None) | Err(_)),
        "failed confirmation delivery must not emit a response"
    );

    let queue_root = Scope::new_root(document(&config));
    let queue_admission_probe = AdmissionSignalForTest::new_unarmed();
    queue_root
        .register_service::<dyn crate::rpc::FrameAdmissionProbe>(queue_admission_probe.clone())
        .expect("register queue frame admission barrier");
    let queue_calls = Arc::new(Mutex::new(Vec::new()));
    let queue_operation_ids = Arc::new(Mutex::new(Vec::new()));
    let queue_registry = Arc::new(CommandRegistry::new());
    queue_registry
        .register_caller(Arc::new(CallerFixtureCommand::new(
            "/review",
            "/rev",
            "private-config-value",
            Arc::clone(&queue_calls),
            Arc::clone(&queue_operation_ids),
        )))
        .expect("register queue-seal caller fixture");
    queue_root
        .register_service::<CommandRegistry>(queue_registry)
        .expect("register queue-seal caller registry");
    let queue_daemon = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&queue_daemon, &queue_root).await;
    let queue_writer_gate = Arc::new(TestWriteGate::default());
    let (mut queue_client, queue_task) = flush_gated_stdio_client(
        &queue_daemon,
        &queue_root,
        Arc::clone(&queue_writer_gate),
    )
    .await;

    queue_writer_gate.arm_next_flush();
    let queue_preview_request_id = queue_client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), queue_writer_gate.entered.acquire())
        .await
        .expect("queue-seal preview did not reach its blocked flush")
        .expect("writer gate closed")
        .forget();
    let (queue_preview, queue_preview_notes) =
        queue_client.read_until_response(queue_preview_request_id).await;
    assert!(queue_preview["result"].get("operation_id").is_none());
    assert!(queue_preview_notes.is_empty());
    let queue_connection = queue_daemon
        .inner
        .connections()
        .into_iter()
        .next()
        .expect("queue-seal connection is registered");

    queue_admission_probe.arm();
    let _queue_confirm_request_id = queue_client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    queue_admission_probe.wait_until_entered().await;
    queue_admission_probe.release_one();
    queue_admission_probe.wait_until_admitted().await;
    queue_admission_probe.arm();
    queue_client
        .write_frame(&json!({
            "jsonrpc": "2.0",
            "method": "command.execute",
            "params": { "input": "/review mutate" }
        }))
        .await;
    queue_admission_probe.wait_until_entered().await;
    queue_admission_probe.release_one();
    queue_admission_probe.wait_until_admitted().await;

    let queue_drain_entered = Arc::new(Semaphore::new(0));
    queue_daemon.set_drain_entered_for_test(Arc::clone(&queue_drain_entered));
    let queue_drain_extension = Arc::clone(&queue_daemon);
    let queue_drain_scope = queue_root.clone();
    let mut queue_drain = Box::pin(tokio::spawn(async move {
        queue_drain_extension
            .quiesce(&queue_drain_scope, QuiescePhase::DrainProducers)
            .await
    }));
    tokio::time::timeout(Duration::from_secs(5), queue_drain_entered.acquire())
        .await
        .expect("queue-seal DrainProducers did not start")
        .expect("drain entry signal closed")
        .forget();
    tokio::time::timeout(Duration::from_secs(5), queue_drain.as_mut())
        .await
        .expect("DrainProducers waited for an unmatched pre-flush confirmation")
        .expect("DrainProducers task panicked")
        .expect("DrainProducers");
    assert!(
        lock_or_recover(&queue_writer_gate.state).blocked,
        "the preview writer must remain blocked through queue sealing"
    );

    crate::rpc::close_connection_replies_for_test(&queue_connection);
    assert_eq!(
        lock_or_recover(&queue_calls).as_slice(),
        &["preview".to_string()],
        "a sealed reply queue must not authorize the pending confirmation"
    );
    assert!(lock_or_recover(&queue_operation_ids).is_empty());
    assert!(
        lock_or_recover(&queue_writer_gate.state).blocked,
        "confirmation readiness remains unavailable until the preview flush succeeds"
    );

    queue_writer_gate.release();
    queue_root.request_shutdown();
    finish_run(queue_task)
        .await
        .expect("queue-seal connection shutdown");
    assert!(
        matches!(queue_client.read_frame().await, Ok(None) | Err(_)),
        "a sealed reply queue must not disclose a confirmation result"
    );

    root.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("primary daemon connection shutdown");
    finish_run(other_task)
        .await
        .expect("second daemon connection shutdown");
    assert_eq!(
        *lock_or_recover(&calls),
        expected_calls_after_failed_preview,
        "disconnects and failed delivery cannot execute confirmation"
    );
}
#[tokio::test]
async fn caller_confirmation_is_denied_until_ready_notification_write() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let admission_probe = AdmissionSignalForTest::new_unarmed();
    scope
        .register_service::<dyn crate::rpc::FrameAdmissionProbe>(admission_probe.clone())
        .expect("register frame admission barrier");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operation_ids = Arc::new(Mutex::new(Vec::new()));
    let preview_executed = Arc::new(Semaphore::new(0));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(
            CallerFixtureCommand::new(
                "/review",
                "/rev",
                "private-config-value",
                Arc::clone(&calls),
                Arc::clone(&operation_ids),
            )
            .with_preview_execution_signal(Arc::clone(&preview_executed)),
        ))
        .expect("register caller-bound fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register caller command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let ready_write_gate = Arc::new(TestWriteGate::default());
    let (mut client, serve_task) = ready_notification_gated_stdio_client(
        &extension,
        &scope,
        Arc::clone(&ready_write_gate),
    )
    .await;

    ready_write_gate.arm_next_write();
    let preview_request_id = client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    let (preview, preview_notes) = client.read_until_response(preview_request_id).await;
    assert!(preview["result"].get("operation_id").is_none());
    assert_eq!(
        preview["result"]["content"],
        json!("confirmation-preview")
    );
    assert!(preview_notes.is_empty());
    tokio::time::timeout(Duration::from_secs(5), preview_executed.acquire())
        .await
        .expect("preview handler did not finish")
        .expect("preview signal closed")
        .forget();
    tokio::time::timeout(Duration::from_secs(5), ready_write_gate.entered.acquire())
        .await
        .expect("readiness notification did not reach its blocked write")
        .expect("writer gate closed")
        .forget();

    admission_probe.arm();
    let premature_confirm_id = client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    admission_probe.wait_until_entered().await;
    admission_probe.release_one();
    admission_probe.wait_until_admitted().await;
    assert_eq!(lock_or_recover(&calls).as_slice(), &["preview".to_string()]);
    assert!(lock_or_recover(&operation_ids).is_empty());

    ready_write_gate.release();
    let (premature_confirm, premature_confirm_notes) =
        client.read_until_response(premature_confirm_id).await;
    assert_fixed_error(&premature_confirm, -32000, "Operation failed");
    assert!(premature_confirm.get("result").is_none());
    assert_eq!(premature_confirm_notes.len(), 1);
    assert_confirmation_ready(&premature_confirm_notes[0], preview_request_id);
    assert_eq!(lock_or_recover(&calls).as_slice(), &["preview".to_string()]);
    assert!(lock_or_recover(&operation_ids).is_empty());

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("daemon connection shutdown");
}

#[tokio::test]
async fn superseded_unwritten_confirmation_ready_is_suppressed() {
    let config = DaemonConfig {
        transport: DaemonTransport::StdioNdjson,
        max_requests_per_second: 1000,
        max_request_burst: 1000,
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let operation_ids = Arc::new(Mutex::new(Vec::new()));
    let preview_executed = Arc::new(Semaphore::new(0));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(
            CallerFixtureCommand::new(
                "/review",
                "/rev",
                "private-config-value",
                Arc::clone(&calls),
                Arc::clone(&operation_ids),
            )
            .with_preview_execution_signal(Arc::clone(&preview_executed)),
        ))
        .expect("register caller-bound fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register caller command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let ready_write_gate = Arc::new(TestWriteGate::default());
    let (mut client, serve_task) = ready_notification_gated_stdio_client(
        &extension,
        &scope,
        Arc::clone(&ready_write_gate),
    )
    .await;

    ready_write_gate.arm_next_write();
    let first_preview_id = client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    let (first_preview, first_preview_notes) =
        client.read_until_response(first_preview_id).await;
    assert!(first_preview["result"].get("operation_id").is_none());
    assert!(first_preview_notes.is_empty());
    tokio::time::timeout(Duration::from_secs(5), preview_executed.acquire())
        .await
        .expect("first preview handler did not finish")
        .expect("preview signal closed")
        .forget();
    tokio::time::timeout(Duration::from_secs(5), ready_write_gate.entered.acquire())
        .await
        .expect("first readiness notification did not reach its blocked write")
        .expect("writer gate closed")
        .forget();

    let replacement_preview_id = client
        .send_request("command.execute", json!({ "input": "/review preview" }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), preview_executed.acquire())
        .await
        .expect("replacement preview handler did not finish")
        .expect("preview signal closed")
        .forget();
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &["preview".to_string(), "preview".to_string()]
    );
    assert!(lock_or_recover(&operation_ids).is_empty());

    ready_write_gate.release();
    let (replacement_preview, replacement_notes) =
        client.read_until_response(replacement_preview_id).await;
    assert!(replacement_preview["result"].get("operation_id").is_none());
    assert_eq!(
        replacement_preview["result"]["content"],
        json!("confirmation-preview")
    );
    assert!(replacement_notes.is_empty());
    client
        .read_confirmation_ready(replacement_preview_id)
        .await;

    let confirm_id = client
        .send_request("command.execute", json!({ "input": "/rev confirm" }))
        .await;
    let (confirm, confirm_notes) = client.read_until_response(confirm_id).await;
    let operation_id = assert_operation_envelope(&confirm).to_string();
    assert_eq!(
        confirm["result"]["outcome"]["content"],
        json!("confirmation-receipt")
    );
    assert!(confirm_notes.is_empty());
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &[
            "preview".to_string(),
            "preview".to_string(),
            "confirm".to_string()
        ]
    );
    assert_eq!(lock_or_recover(&operation_ids).as_slice(), &[operation_id]);

    scope.request_shutdown();
    finish_run(serve_task)
        .await
        .expect("daemon connection shutdown");
}

// --- DMN-API-06 / DMN-ACC-22 / PROTO-API-13: tool presentation streams and reads ---

fn bind_root_agent_context(scope: &Scope, session_id: &str) {
    scope.set_local(
        &rcode_protocol::keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: SessionId::new(session_id),
            agent_id: AgentId::new(format!("{session_id}.agent-0")),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
}

fn bind_child_agent_context(
    scope: &Scope,
    session_id: &str,
    parent_agent_id: &str,
    agent_id: &str,
) {
    scope.set_local(
        &rcode_protocol::keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: SessionId::new(session_id),
            agent_id: AgentId::new(agent_id),
            parent_agent_id: Some(AgentId::new(parent_agent_id)),
            depth: 1,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
}

fn api_tool_presentation(
    session_id: &str,
    execution_id: &str,
    content: &str,
) -> ToolPresentation {
    ToolPresentation {
        session_id: SessionId::new(session_id),
        agent_id: AgentId::new(format!("{session_id}.agent-0")),
        turn_id: TurnId::new("turn-tools"),
        execution_id: execution_id.to_string(),
        call_id: format!("call-{execution_id}"),
        name: "execute_command".to_string(),
        title: "Run command".to_string(),
        target: Some("compact run target".to_string()),
        summary: "running".to_string(),
        is_root: true,
        truncated: false,
        revision: 1,
        mode: ToolPresentationMode::Collapsible,
        status: ToolPresentationStatus::Running,
        references: vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-tool-agent"),
        }],
        parent_execution_id: None,
        content: Some(content.to_string()),
        duration_ms: None,
        turn_interval: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        hook_rewritten: false,
        consumed_report_execution_ids: Vec::new(),
    }
}

// Spec: DMN-ACC-22 / DMN-API-06 / DMN-API-03.
#[tokio::test]
async fn tool_presentation_subscriptions_are_explicit_root_fenced_and_unsubscribable() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("presentation-events").await;
    let other_session_id = client.create_session("presentation-events-other").await;
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("live session scope");
    let agent_scope = session_scope.fork();
    bind_root_agent_context(&agent_scope, &session_id);
    // Inherited forks keep the nearest AGENT_CONTEXT while moving past any fixed scope depth.
    let inherited_scope = agent_scope.fork();
    let turn_scope = inherited_scope.fork_pinned();
    let deep_scope = turn_scope.fork();
    let child_scope = deep_scope.fork();
    bind_child_agent_context(
        &child_scope,
        &session_id,
        &format!("{session_id}.agent-0"),
        "child-agent",
    );
    let child_turn_scope = child_scope.fork_pinned();
    let forged_root_scope = deep_scope.fork();
    forged_root_scope.set_local(
        &rcode_protocol::keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: SessionId::new(session_id.clone()),
            agent_id: AgentId::new(format!("{session_id}.agent-0")),
            parent_agent_id: Some(AgentId::new("forged-parent")),
            depth: 1,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
    let other_scope = controller
        .session_scope(&SessionId::new(other_session_id.clone()))
        .expect("other live session scope");
    let other_agent_scope = other_scope.fork();
    bind_root_agent_context(&other_agent_scope, &other_session_id);
    let other_turn_scope = other_agent_scope.fork_pinned();
    let presentation_events = [
        "tool.presentation.started",
        "tool.presentation.updated",
        "tool.presentation.completed",
    ];

    for event in presentation_events {
        let (global, notifications) = client.subscribe_global_events(&[event]).await;
        assert_fixed_error(&global, -32602, "Invalid params");
        assert!(notifications.is_empty());
    }

    let pre_subscription =
        api_tool_presentation(&session_id, "exec-pre", "pre-subscribe");
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &deep_scope,
            "presentation_test",
            None,
            pre_subscription,
        )
        .await
        .expect("publish pre-subscription presentation");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain pre-subscription presentation");

    let (subscribe, subscribe_notifications) = client
        .subscribe_session_events(&session_id, &presentation_events)
        .await;
    assert_eq!(
        subscribe["result"],
        json!({
            "scope": { "session_id": session_id },
            "events": presentation_events,
        })
    );
    assert!(subscribe_notifications.is_empty(), "subscriptions do not replay");

    let mut started = api_tool_presentation(&session_id, "exec-root", "live preview");
    started.preview = Some(ToolPreview {
        title: "Running command".to_string(),
        message: "live preview".to_string(),
        max_lines: 3,
        kind: ToolPreviewKind::Status,
    });
    let mut updated = started.clone();
    updated.revision = 2;
    updated.summary = "streaming".to_string();
    updated.content = Some("live preview update".to_string());
    updated.preview = Some(ToolPreview {
        title: "Streaming command".to_string(),
        message: "live preview update".to_string(),
        max_lines: 4,
        kind: ToolPreviewKind::Tool,
    });
    let mut completed = updated.clone();
    completed.revision = 3;
    completed.status = ToolPresentationStatus::Succeeded;
    completed.summary = "succeeded".to_string();
    completed.content = Some("final output".to_string());
    completed.preview = None;
    completed.result_segments = vec![
        ToolResultSegment {
            format: TextFormat::Markdown,
            text: "```bash\necho final\n```".to_string(),
            max_lines: None,
        },
        ToolResultSegment {
            format: TextFormat::Markdown,
            text: "**final output**\nrow-two\nrow-three\nrow-four".to_string(),
            max_lines: NonZeroU16::new(2),
        },
    ];
    completed.result_header_suffix = Some("rewrite notice".to_string());
    completed.hook_rewritten = true;
    completed.duration_ms = Some(7);
    completed.turn_interval = Some(TurnInterval {
        record_id: "root-presentation-record".to_string(),
        index: 1,
        tool_execution_id: None,
        duration_ms: 25,
        completed_at_ms: 1_764_806_400_025,
        totals: TurnMetricsTotals {
            completed_responses: 1,
            input_tokens: api_exact_count(5, 1),
            output_tokens: api_exact_count(2, 1),
            uncached_input_tokens: api_exact_count(4, 1),
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 5,
                cache_read_input_tokens: 0,
                reported_responses: 1,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        },
    });

    let mut child = started.clone();
    child.is_root = false;
    child.agent_id = AgentId::new("child-agent");
    child.execution_id = "exec-child".to_string();
    let mut wrong_agent = started.clone();
    wrong_agent.agent_id = AgentId::new("foreign-agent");
    wrong_agent.execution_id = "exec-wrong-agent".to_string();
    let mut wrong_parent = started.clone();
    wrong_parent.parent_execution_id = Some("parent-exec".to_string());
    wrong_parent.execution_id = "exec-wrong-parent".to_string();
    let mut spoof = started.clone();
    spoof.execution_id = "exec-spoof".to_string();
    let mut child_claim_started = started.clone();
    child_claim_started.execution_id = "exec-child-claim-start".to_string();
    let mut child_claim_updated = updated.clone();
    child_claim_updated.execution_id = "exec-child-claim-update".to_string();
    let mut session_claim_completed = completed.clone();
    session_claim_completed.execution_id = "exec-session-claim".to_string();
    let mut forged_root_started = started.clone();
    forged_root_started.execution_id = "exec-forged-root".to_string();

    // Invalid candidates precede valid snapshots on the same topics, so any leak would displace
    // the expected notification.
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &deep_scope,
            "presentation_test",
            None,
            child,
        )
        .await
        .expect("publish child presentation");
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_UPDATED,
            &deep_scope,
            "presentation_test",
            None,
            wrong_agent,
        )
        .await
        .expect("publish wrong-agent presentation");
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &deep_scope,
            "presentation_test",
            None,
            wrong_parent,
        )
        .await
        .expect("publish wrong-parent presentation");
    other_turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &other_turn_scope,
            "presentation_test",
            None,
            spoof,
        )
        .await
        .expect("publish foreign-scope presentation");
    child_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &child_scope,
            "presentation_test",
            None,
            child_claim_started,
        )
        .await
        .expect("publish child-claiming-root start");
    child_turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_UPDATED,
            &child_turn_scope,
            "presentation_test",
            None,
            child_claim_updated,
        )
        .await
        .expect("publish child-turn-claiming-root update");
    session_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &session_scope,
            "presentation_test",
            None,
            session_claim_completed,
        )
        .await
        .expect("publish unmarked session-claiming-root completion");
    forged_root_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &forged_root_scope,
            "presentation_test",
            None,
            forged_root_started,
        )
        .await
        .expect("publish forged-root start");

    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &deep_scope,
            "presentation_test",
            None,
            started.clone(),
        )
        .await
        .expect("publish root presentation start");
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_UPDATED,
            &deep_scope,
            "presentation_test",
            None,
            updated.clone(),
        )
        .await
        .expect("publish root presentation update");
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &deep_scope,
            "presentation_test",
            None,
            completed.clone(),
        )
        .await
        .expect("publish root presentation completion");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain presentation events");

    let mut by_method = BTreeMap::new();
    for _ in 0..3 {
        let notification = client.read_next_frame().await;
        assert_eq!(notification["jsonrpc"], json!("2.0"));
        assert!(notification.get("id").is_none());
        let method = notification["method"]
            .as_str()
            .expect("presentation notification method")
            .to_string();
        assert!(
            by_method
                .insert(method, notification["params"].clone())
                .is_none(),
            "duplicate presentation notification"
        );
    }
    assert_eq!(
        by_method.get("tool.presentation.started"),
        Some(&serde_json::to_value(&started).expect("serialize started presentation"))
    );
    assert_eq!(
        by_method["tool.presentation.started"]["target"],
        json!("compact run target")
    );
    assert_eq!(
        by_method.get("tool.presentation.updated"),
        Some(&serde_json::to_value(&updated).expect("serialize updated presentation"))
    );
    assert_eq!(
        by_method.get("tool.presentation.completed"),
        Some(&serde_json::to_value(&completed).expect("serialize completed presentation"))
    );
    assert_eq!(
        by_method["tool.presentation.started"]["preview"],
        json!({
            "title": "Running command",
            "message": "live preview",
            "max_lines": 3,
            "kind": "status",
        })
    );
    assert!(by_method["tool.presentation.started"]
        .get("result_segments")
        .is_none());
    assert!(by_method["tool.presentation.started"]
        .get("result_markdown")
        .is_none());
    assert!(by_method["tool.presentation.started"]
        .get("result_max_lines")
        .is_none());
    assert!(by_method["tool.presentation.started"]
        .get("result_header_suffix")
        .is_none());
    assert!(by_method["tool.presentation.started"]
        .get("hook_rewritten")
        .is_none());
    assert_eq!(
        by_method["tool.presentation.updated"]["preview"],
        json!({
            "title": "Streaming command",
            "message": "live preview update",
            "max_lines": 4,
            "kind": "tool",
        })
    );
    assert!(by_method["tool.presentation.updated"]
        .get("result_segments")
        .is_none());
    assert!(by_method["tool.presentation.updated"]
        .get("result_markdown")
        .is_none());
    assert!(by_method["tool.presentation.updated"]
        .get("result_max_lines")
        .is_none());
    assert!(by_method["tool.presentation.updated"]
        .get("result_header_suffix")
        .is_none());
    assert!(by_method["tool.presentation.updated"]
        .get("hook_rewritten")
        .is_none());
    assert!(by_method["tool.presentation.completed"]
        .get("preview")
        .is_none());
    assert_eq!(
        by_method["tool.presentation.completed"]["result_segments"],
        serde_json::to_value(&completed.result_segments)
            .expect("serialize completed segments")
    );
    assert_eq!(
        by_method["tool.presentation.completed"]["result_segments"][0]["text"],
        json!("```bash\necho final\n```")
    );
    assert_eq!(
        by_method["tool.presentation.completed"]["result_segments"][0]["format"],
        json!("markdown")
    );
    assert_eq!(
        by_method["tool.presentation.completed"]["result_segments"][1]["max_lines"],
        json!(2)
    );
    assert_eq!(
        by_method["tool.presentation.completed"]["result_header_suffix"],
        json!("rewrite notice")
    );
    assert_eq!(
        by_method["tool.presentation.completed"]["hook_rewritten"],
        json!(true)
    );
    assert!(by_method["tool.presentation.started"]
        .get("turn_interval")
        .is_none());
    assert!(by_method["tool.presentation.updated"]
        .get("turn_interval")
        .is_none());
    assert_eq!(
        by_method["tool.presentation.completed"]["turn_interval"],
        json!({
            "record_id": "root-presentation-record",
            "index": 1,
            "duration_ms": 25,
            "completed_at_ms": 1_764_806_400_025u64,
            "totals": {
                "completed_responses": 1,
                "tool_successes": 0,
                "tool_failures": 0,
                "input_tokens": {
                    "known_sum": 5,
                    "reported_responses": 1,
                    "overflowed": false
                },
                "output_tokens": {
                    "known_sum": 2,
                    "reported_responses": 1,
                    "overflowed": false
                },
                "cache_read_input_tokens": {
                    "known_sum": 0,
                    "reported_responses": 0,
                    "overflowed": false
                },
                "cache_write_input_tokens": {
                    "known_sum": 0,
                    "reported_responses": 0,
                    "overflowed": false
                },
                "uncached_input_tokens": {
                    "known_sum": 4,
                    "reported_responses": 1,
                    "overflowed": false
                },
                "cache_usage": {
                    "input_tokens": 5,
                    "cache_read_input_tokens": 0,
                    "reported_responses": 1,
                    "overflowed": false
                }
            }
        })
    );

    // Replacing the live incarnation makes the old scope tree stale even though its captured
    // root ownership and payload still match; the existing session selector keeps its fence.
    let mut stale_started = started.clone();
    stale_started.execution_id = "exec-stale-start".to_string();
    controller.replace_session_scope(&SessionId::new(session_id.clone()));
    deep_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &deep_scope,
            "presentation_test",
            None,
            stale_started,
        )
        .await
        .expect("publish stale-incarnation presentation");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain stale presentation");

    let (unsubscribe, unsubscribe_notifications) = client
        .unsubscribe_session_events(&session_id, &["tool.presentation.completed"])
        .await;
    assert_eq!(
        unsubscribe["result"],
        json!({
            "scope": { "session_id": session_id },
            "events": ["tool.presentation.completed"],
        })
    );
    assert!(unsubscribe_notifications.is_empty());

    let (other_subscribe, other_notifications) = client
        .subscribe_session_events(&other_session_id, &["tool.presentation.completed"])
        .await;
    assert_eq!(
        other_subscribe["result"]["events"],
        json!(["tool.presentation.completed"])
    );
    assert!(other_notifications.is_empty());

    let mut after_unsubscribe = completed.clone();
    after_unsubscribe.execution_id = "exec-after-unsubscribe".to_string();
    after_unsubscribe.revision = 4;
    let mut other_marker =
        api_tool_presentation(&other_session_id, "exec-other-marker", "other marker");
    other_marker.status = ToolPresentationStatus::Succeeded;
    turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &turn_scope,
            "presentation_test",
            None,
            after_unsubscribe,
        )
        .await
        .expect("publish post-unsubscribe presentation");
    other_turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &other_turn_scope,
            "presentation_test",
            None,
            other_marker,
        )
        .await
        .expect("publish other-session marker");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain post-unsubscribe events");

    let marker = client.read_next_frame().await;
    assert_eq!(marker["method"], json!("tool.presentation.completed"));
    assert_eq!(marker["params"]["session_id"], json!(other_session_id));
    assert_eq!(marker["params"]["execution_id"], json!("exec-other-marker"));

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-06 / DMN-ACC-22 / PROTO-API-13.
#[tokio::test]
async fn tool_presentation_accepts_session_scope_under_intermediate_wrapper() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let session_id = client.create_session("presentation-wrapped-session").await;
    let wrapper = scope.fork();
    let session_scope = wrapper.fork();
    controller.set_live_session_scope(&SessionId::new(session_id.clone()), session_scope.clone());
    let agent_scope = session_scope.fork();
    bind_root_agent_context(&agent_scope, &session_id);
    let turn_scope = agent_scope.fork_pinned();
    let (subscribe, notifications) = client
        .subscribe_session_events(&session_id, &["tool.presentation.started"])
        .await;
    assert_eq!(
        subscribe["result"]["events"],
        json!(["tool.presentation.started"])
    );
    assert!(notifications.is_empty());
    let started = api_tool_presentation(&session_id, "exec-wrapped", "wrapped preview");
    turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_STARTED,
            &turn_scope,
            "presentation_test",
            None,
            started.clone(),
        )
        .await
        .expect("publish wrapped-session presentation");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain wrapped-session presentation");
    let notification = client.read_next_frame().await;
    assert_eq!(notification["method"], json!("tool.presentation.started"));
    assert_eq!(
        notification["params"],
        serde_json::to_value(&started).expect("serialize wrapped presentation")
    );
    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-ACC-22 / DMN-API-06.
#[tokio::test]
async fn raw_tool_event_subscriptions_remain_independent_of_presentation_streams() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut presentation_client = tcp_client(addr).await;
    let mut raw_client = tcp_client(addr).await;
    let session_id = presentation_client
        .create_session("presentation-raw-isolation")
        .await;
    let session_scope = controller
        .session_scope(&SessionId::new(session_id.clone()))
        .expect("live session scope");
    let agent_scope = session_scope.fork();
    bind_root_agent_context(&agent_scope, &session_id);
    let turn_scope = agent_scope.fork_pinned();
    let agent_id = AgentId::new(format!("{session_id}.agent-0"));
    let turn_id = TurnId::new("turn-tools");

    let (presentation_subscribe, presentation_notes) = presentation_client
        .subscribe_session_events(&session_id, &["tool.presentation.updated"])
        .await;
    assert_eq!(
        presentation_subscribe["result"]["events"],
        json!(["tool.presentation.updated"])
    );
    assert!(presentation_notes.is_empty());
    let (raw_subscribe, raw_notes) = raw_client
        .subscribe_session_events(&session_id, &["tool.event"])
        .await;
    assert_eq!(raw_subscribe["result"]["events"], json!(["tool.event"]));
    assert!(raw_notes.is_empty());

    let raw_started = ToolCallStartedEvent {
        session_id: SessionId::new(session_id.clone()),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        call: ToolCallRequest {
            id: "call-raw".to_string(),
            name: "execute_command".to_string(),
            arguments: serde_json::Map::new(),
        },
    };
    turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_CALL_STARTED,
            &turn_scope,
            "presentation_test",
            None,
            raw_started,
        )
        .await
        .expect("publish raw tool start");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain raw tool start");
    let raw_frame = raw_client.read_next_frame().await;
    assert_eq!(raw_frame["method"], json!("tool.event"));
    assert_eq!(raw_frame["params"]["topic"], json!("tool.call.started"));

    let mut updated = api_tool_presentation(&session_id, "exec-stream", "stream preview");
    updated.mode = ToolPresentationMode::Stream;
    updated.revision = 2;
    session_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_UPDATED,
            &turn_scope,
            "presentation_test",
            None,
            updated.clone(),
        )
        .await
        .expect("publish presentation update");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain presentation update");

    let raw_completed = ToolCallCompletedEvent {
        session_id: SessionId::new(session_id.clone()),
        agent_id,
        turn_id,
        result: ToolCallResult {
            call_id: "call-raw".to_string(),
            name: "execute_command".to_string(),
            output: "done".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        },
        duration_ms: 3,
        feedback: ToolFeedback::Standard,
    };
    turn_scope
        .event_bus()
        .publish(
            &topics::TOOL_CALL_COMPLETED,
            &turn_scope,
            "presentation_test",
            None,
            raw_completed,
        )
        .await
        .expect("publish raw tool completion");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain raw tool completion");

    let raw_frame = raw_client.read_next_frame().await;
    assert_eq!(raw_frame["method"], json!("tool.event"));
    assert_eq!(raw_frame["params"]["topic"], json!("tool.call.completed"));
    let presentation_frame = presentation_client.read_next_frame().await;
    assert_eq!(
        presentation_frame["method"],
        json!("tool.presentation.updated")
    );
    assert_eq!(
        presentation_frame["params"],
        serde_json::to_value(&updated).expect("serialize presentation update")
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-ACC-22 / DMN-API-06 / PROTO-API-13.
#[tokio::test]
async fn session_tools_reads_page_live_work_bounds_and_private_detail() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "tools-read-session";
    let other_session_id = "tools-read-other";
    let nonlive_session_id = "tools-read-nonlive";
    let session_scope = scope.fork();
    let other_scope = scope.fork();
    let meta = session_meta(session_id);
    let other_meta = session_meta(other_session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), true, false, Some(0)),
        None,
    );
    controller.add_live(
        other_meta.clone(),
        api_live_status(&other_meta, other_scope.id(), false, false, Some(0)),
        None,
    );
    let mut live_tool = api_tool_presentation(session_id, "exec-live", "αβγ");
    live_tool.revision = 2;
    live_tool.summary = "running live preview".to_string();
    live_tool.truncated = true;
    live_tool.preview = Some(ToolPreview {
        title: "Analyzing".to_string(),
        message: "reading αβγ".to_string(),
        max_lines: 5,
        kind: ToolPreviewKind::Thinking,
    });
    let mut finished_tool = api_tool_presentation(session_id, "exec-done", "done");
    finished_tool.status = ToolPresentationStatus::Succeeded;
    finished_tool.summary = "succeeded".to_string();
    finished_tool.revision = 3;
    finished_tool.duration_ms = Some(25);
    finished_tool.result_segments = vec![ToolResultSegment {
        format: TextFormat::Markdown,
        text: "**callback result**\nrow-two".to_string(),
        max_lines: NonZeroU16::new(1),
    }];
    finished_tool.result_header_suffix = Some("done suffix".to_string());
    finished_tool.hook_rewritten = true;
    controller.set_tool_presentations(
        session_id,
        Some(vec![live_tool.clone(), finished_tool.clone()]),
    );
    controller.set_tool_presentations(
        other_session_id,
        Some(vec![api_tool_presentation(
            other_session_id,
            "exec-foreign",
            "foreign private body",
        )]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (list_response, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    let page = &list_response["result"];
    let items = page["items"].as_array().expect("tool page items");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["execution_id"], json!("exec-live"));
    assert_eq!(items[0]["status"], json!("running"));
    assert_eq!(items[0]["target"], json!("compact run target"));
    assert_eq!(items[0]["truncated"], json!(true));
    assert!(
        items[0].get("content").is_none(),
        "list summaries omit canonical bodies"
    );
    assert!(
        items[0].get("preview").is_none()
            && items[0].get("result_segments").is_none()
            && items[0].get("result_markdown").is_none()
            && items[0].get("result_max_lines").is_none()
            && items[0].get("result_header_suffix").is_none(),
        "list summaries omit display bodies"
    );
    assert!(items[0].get("hook_rewritten").is_none());
    assert_eq!(
        items[0]["references"],
        json!([{ "kind": "subagent", "child_agent_id": "child-tool-agent" }])
    );
    assert_eq!(items[1]["execution_id"], json!("exec-done"));
    assert_eq!(items[1]["duration_ms"], json!(25));
    assert!(
        items[1].get("content").is_none()
            && items[1].get("preview").is_none()
            && items[1].get("result_segments").is_none()
            && items[1].get("result_markdown").is_none()
            && items[1].get("result_max_lines").is_none()
            && items[1].get("result_header_suffix").is_none()
    );
    assert_eq!(
        items[1].get("hook_rewritten"),
        Some(&json!(true)),
        "body-free summaries keep the rewrite flag"
    );
    assert_eq!(page["next_cursor"], Value::Null);

    let calls = controller.calls();
    assert_eq!(
        calls.tool_list_calls,
        vec![(session_id.to_string(), None, 50)]
    );
    assert!(calls.tool_view_calls.is_empty());
    assert_eq!(
        calls.live_status_calls,
        vec![(session_id.to_string(), false), (session_id.to_string(), false)]
    );
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);
    assert_eq!(calls.stored_list_calls, 0);

    let first_page_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id, "limit": 1 }),
        )
        .await;
    let (first_page, notifications) = client.read_until_response(first_page_id).await;
    assert!(notifications.is_empty());
    assert_eq!(first_page["result"]["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(first_page["result"]["items"][0]["execution_id"], json!("exec-live"));
    assert_eq!(first_page["result"]["next_cursor"], json!("exec-live"));

    let second_page_id = client
        .send_request(
            "session.tools.list",
            json!({
                "session_id": session_id,
                "cursor": "exec-live",
                "limit": 1
            }),
        )
        .await;
    let (second_page, notifications) = client.read_until_response(second_page_id).await;
    assert!(notifications.is_empty());
    assert_eq!(second_page["result"]["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(second_page["result"]["items"][0]["execution_id"], json!("exec-done"));
    assert_eq!(second_page["result"]["next_cursor"], Value::Null);

    let stale_cursor_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id, "cursor": "stale-cursor" }),
        )
        .await;
    let (stale_cursor, notifications) = client.read_until_response(stale_cursor_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&stale_cursor, -32000, "Operation failed");
    assert!(!stale_cursor.to_string().contains("stale-cursor"));
    assert!(!stale_cursor.to_string().contains(session_id));

    let view_id = client
        .send_request(
            "session.tools.view",
            json!({ "session_id": session_id, "execution_id": "exec-live" }),
        )
        .await;
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    let detail = &view_response["result"];
    assert_eq!(detail["presentation"]["execution_id"], json!("exec-live"));
    assert_eq!(detail["presentation"]["content"], json!("αβγ"));
    assert_eq!(
        detail["presentation"]["target"],
        json!("compact run target")
    );
    assert_eq!(
        detail["presentation"]["references"],
        json!([{ "kind": "subagent", "child_agent_id": "child-tool-agent" }])
    );
    assert_eq!(
        detail["presentation"]["preview"],
        json!({
            "title": "Analyzing",
            "message": "reading αβγ",
            "max_lines": 5,
            "kind": "thinking",
        })
    );
    assert!(detail["presentation"].get("result_segments").is_none());
    assert!(detail["presentation"].get("result_markdown").is_none());
    assert!(detail["presentation"].get("result_max_lines").is_none());
    assert!(detail["presentation"].get("result_header_suffix").is_none());
    assert!(detail["presentation"].get("hook_rewritten").is_none());
    assert_eq!(detail["next_offset_chars"], Value::Null);

    let slice_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "offset_chars": 1,
                "limit": 1
            }),
        )
        .await;
    let (slice_response, notifications) = client.read_until_response(slice_id).await;
    assert!(notifications.is_empty());
    assert_eq!(slice_response["result"]["presentation"]["content"], json!("β"));
    assert_eq!(slice_response["result"]["next_offset_chars"], json!(2));

    let tail_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "offset_chars": 2,
                "limit": 2
            }),
        )
        .await;
    let (tail_response, notifications) = client.read_until_response(tail_id).await;
    assert!(notifications.is_empty());
    assert_eq!(tail_response["result"]["presentation"]["content"], json!("γ"));
    assert_eq!(tail_response["result"]["next_offset_chars"], Value::Null);

    let done_view_id = client
        .send_request(
            "session.tools.view",
            json!({ "session_id": session_id, "execution_id": "exec-done" }),
        )
        .await;
    let (done_view_response, notifications) = client.read_until_response(done_view_id).await;
    assert!(notifications.is_empty());
    let done_detail = &done_view_response["result"]["presentation"];
    assert_eq!(done_detail["execution_id"], json!("exec-done"));
    assert_eq!(done_detail["content"], json!("done"));
    assert!(done_detail.get("preview").is_none());
    assert_eq!(
        done_detail["result_segments"],
        serde_json::to_value(&finished_tool.result_segments)
            .expect("serialize detail result segments")
    );
    assert_eq!(
        done_detail["result_segments"][0]["text"],
        json!("**callback result**\nrow-two")
    );
    assert_eq!(done_detail["result_segments"][0]["format"], json!("markdown"));
    assert_eq!(done_detail["result_segments"][0]["max_lines"], json!(1));
    assert_eq!(done_detail["result_header_suffix"], json!("done suffix"));
    assert_eq!(done_detail["hook_rewritten"], json!(true));
    assert_eq!(done_view_response["result"]["next_offset_chars"], Value::Null);

    let split_offset_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "offset_chars": 4,
                "limit": 2
            }),
        )
        .await;
    let (split_offset, notifications) = client.read_until_response(split_offset_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&split_offset, -32000, "Operation failed");

    let foreign_execution_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-foreign"
            }),
        )
        .await;
    let (foreign_execution, notifications) =
        client.read_until_response(foreign_execution_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&foreign_execution, -32000, "Operation failed");
    assert!(!foreign_execution.to_string().contains("foreign private body"));

    let other_session_execution_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": other_session_id,
                "execution_id": "exec-live"
            }),
        )
        .await;
    let (other_session_execution, notifications) =
        client.read_until_response(other_session_execution_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&other_session_execution, -32000, "Operation failed");

    let calls_before_invalid = controller.calls();
    for (method, params) in [
        (
            "session.tools.list",
            json!({ "session_id": session_id, "limit": 0 }),
        ),
        (
            "session.tools.list",
            json!({ "session_id": session_id, "limit": 101 }),
        ),
        (
            "session.tools.list",
            json!({ "session_id": session_id, "unexpected": true }),
        ),
        (
            "session.tools.list",
            json!({ "cursor": "exec-live" }),
        ),
        (
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "limit": 0
            }),
        ),
        (
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "limit": 16385
            }),
        ),
        (
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "unexpected": true
            }),
        ),
        (
            "session.tools.view",
            json!({ "session_id": session_id }),
        ),
        (
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-live",
                "offset_chars": -1
            }),
        ),
        (
            "session.tools.view",
            json!({ "session_id": session_id, "execution_id": "exec-live", "offset": 0 }),
        ),
        (
            "session.tools.view",
            json!({ "session_id": session_id, "execution_id": "exec-live", "offset_bytes": 0 }),
        ),
    ] {
        let id = client.send_request(method, params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_fixed_error(&response, -32602, "Invalid params");
    }
    let calls_after_invalid = controller.calls();
    assert_eq!(
        calls_after_invalid.tool_list_calls,
        calls_before_invalid.tool_list_calls
    );
    assert_eq!(
        calls_after_invalid.tool_view_calls,
        calls_before_invalid.tool_view_calls
    );
    assert_eq!(
        calls_after_invalid.live_status_calls,
        calls_before_invalid.live_status_calls
    );

    let nonlive_list_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": nonlive_session_id }),
        )
        .await;
    let (nonlive_list, notifications) = client.read_until_response(nonlive_list_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&nonlive_list, -32000, "Operation failed");
    assert!(!nonlive_list.to_string().contains(nonlive_session_id));

    let nonlive_view_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": nonlive_session_id,
                "execution_id": "exec-live"
            }),
        )
        .await;
    let (nonlive_view, notifications) = client.read_until_response(nonlive_view_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&nonlive_view, -32000, "Operation failed");
    assert!(!nonlive_view.to_string().contains(nonlive_session_id));

    let calls = controller.calls();
    assert_eq!(
        calls.tool_list_calls,
        vec![
            (session_id.to_string(), None, 50),
            (session_id.to_string(), None, 1),
            (session_id.to_string(), Some("exec-live".to_string()), 1),
            (session_id.to_string(), Some("stale-cursor".to_string()), 50),
        ]
    );
    assert_eq!(
        calls.tool_view_calls,
        vec![
            (session_id.to_string(), "exec-live".to_string(), 0, 16_384),
            (session_id.to_string(), "exec-live".to_string(), 1, 1),
            (session_id.to_string(), "exec-live".to_string(), 2, 2),
            (session_id.to_string(), "exec-done".to_string(), 0, 16_384),
            (session_id.to_string(), "exec-live".to_string(), 4, 2),
            (session_id.to_string(), "exec-foreign".to_string(), 0, 16_384),
            (other_session_id.to_string(), "exec-live".to_string(), 0, 16_384),
        ]
    );
    assert!(!calls
        .live_status_calls
        .iter()
        .any(|(_, include_background)| *include_background));
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);
    assert_eq!(calls.stored_list_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

fn json_has_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(object) => {
            object.contains_key(key) || object.values().any(|value| json_has_key(value, key))
        }
        Value::Array(values) => values.iter().any(|value| json_has_key(value, key)),
        _ => false,
    }
}

fn assert_no_private_presentation_extras(value: &Value) {
    for key in [
        "bgtask",
        "bgtask_report",
        "provider_extra",
        "display_id",
        "display_eligible",
    ] {
        assert!(
            !json_has_key(value, key),
            "private presentation extra {key} leaked into wire: {value}"
        );
    }
}

// Spec: DMN-API-06 / DMN-ACC-22 / PROTO-API-13. A persisted report is one ordinary root
// presentation on list, explicit view, child inspection and the live completion route; private
// report provenance never reaches any wire.
#[tokio::test]
async fn tool_presentation_report_matches_protocol_wire_across_list_view_child_and_live() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "report-wire-session";
    let meta = session_meta(session_id);
    let session_scope = scope.fork();
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let mut report = api_tool_presentation(
        session_id,
        "bgtask-report:task-1@exec-origin",
        "REPORT TRUE RESULT",
    );
    report.status = ToolPresentationStatus::Succeeded;
    report.revision = 1;
    report.summary = "succeeded".to_string();
    report.duration_ms = Some(12);
    let intact_markdown = "**report frame**\nrow two\nrow three\nrow four\nrow five\nrow six\nrow seven\nrow eight\nrow nine\nrow ten";
    report.result_segments = vec![ToolResultSegment {
        format: TextFormat::Markdown,
        text: intact_markdown.to_string(),
        max_lines: NonZeroU16::new(8),
    }];
    report.result_header_suffix = Some("rewritten report suffix".to_string());
    report.hook_rewritten = true;
    controller.set_tool_presentations(session_id, Some(vec![report.clone()]));

    let child_agent_id = AgentId::new("child-report");
    let child_summary = SubagentSummary {
        child_agent_id: child_agent_id.clone(),
        parent_agent_id: AgentId::new(format!("{session_id}.agent-0")),
        role: Some("worker".to_string()),
        title: Some("Report child".to_string()),
        context_mode: ContextMode::Isolated,
        running: false,
        task_summary: Some("background child".to_string()),
        created_at: Some(1),
        resumed_at: None,
        failed: Some(false),
        retryable: Some(false),
    };
    let mut child_report = report.clone();
    child_report.agent_id = child_agent_id.clone();
    child_report.is_root = false;
    child_report.parent_execution_id = Some("exec-origin".to_string());
    let child_view = SubagentView {
        summary: child_summary,
        messages: vec![SubagentMessage {
            role: rcode_protocol::Role::System,
            content: "REPORT MODEL BODY".to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(child_report),
        }],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    controller.set_subagent_view(session_id, &child_agent_id.0, Some(child_view.clone()));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (list_response, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    let expected_page =
        rcode_protocol::tool_presentation_page(std::slice::from_ref(&report), None, 50)
            .expect("summarize report presentation");
    assert_eq!(
        list_response["result"],
        serde_json::to_value(expected_page).expect("serialize expected report page")
    );
    assert!(list_response["result"]["items"][0]
        .get("content")
        .is_none());
    assert!(list_response["result"]["items"][0]
        .get("result_segments")
        .is_none());
    assert!(list_response["result"]["items"][0]
        .get("result_markdown")
        .is_none());
    assert!(list_response["result"]["items"][0]
        .get("result_max_lines")
        .is_none());
    assert!(list_response["result"]["items"][0]
        .get("result_header_suffix")
        .is_none());
    assert_eq!(
        list_response["result"]["items"][0]["hook_rewritten"],
        json!(true)
    );
    assert_no_private_presentation_extras(&list_response["result"]);

    let view_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "bgtask-report:task-1@exec-origin",
            }),
        )
        .await;
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    let expected_detail = rcode_protocol::tool_presentation_detail(
        &report,
        0,
        rcode_protocol::TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("project report detail");
    assert_eq!(
        view_response["result"],
        serde_json::to_value(expected_detail).expect("serialize expected report detail")
    );
    assert_eq!(
        view_response["result"]["presentation"]["result_segments"],
        json!([{ "format": "markdown", "text": intact_markdown, "max_lines": 8 }])
    );
    assert_eq!(
        view_response["result"]["presentation"]["result_header_suffix"],
        json!("rewritten report suffix")
    );
    assert_eq!(
        view_response["result"]["presentation"]["hook_rewritten"],
        json!(true)
    );
    assert_no_private_presentation_extras(&view_response["result"]);

    let child_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id.0,
            }),
        )
        .await;
    let (child_response, notifications) = client.read_until_response(child_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        child_response["result"],
        serde_json::to_value(&child_view).expect("serialize expected child view")
    );
    assert_eq!(
        child_response["result"]["messages"][0]["presentation"]["execution_id"],
        json!("bgtask-report:task-1@exec-origin")
    );
    assert_eq!(
        child_response["result"]["messages"][0]["presentation"]["result_segments"],
        json!([{ "format": "markdown", "text": intact_markdown, "max_lines": 8 }])
    );
    assert_eq!(
        child_response["result"]["messages"][0]["presentation"]["result_header_suffix"],
        json!("rewritten report suffix")
    );
    assert_eq!(
        child_response["result"]["messages"][0]["presentation"]["hook_rewritten"],
        json!(true)
    );
    assert_no_private_presentation_extras(&child_response["result"]);

    let (subscribe, notifications) = client
        .subscribe_session_events(session_id, &["tool.presentation.completed"])
        .await;
    assert_eq!(
        subscribe["result"]["events"],
        json!(["tool.presentation.completed"])
    );
    assert!(notifications.is_empty());
    let agent_scope = session_scope.fork();
    bind_root_agent_context(&agent_scope, session_id);
    agent_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &agent_scope,
            "report_wire_test",
            None,
            report.clone(),
        )
        .await
        .expect("publish report completion");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain report completion");
    let notification = client.read_next_frame().await;
    assert_eq!(notification["method"], json!("tool.presentation.completed"));
    assert_eq!(
        notification["params"],
        serde_json::to_value(&report).expect("serialize expected live report")
    );
    assert_eq!(
        notification["params"]["result_segments"],
        json!([{ "format": "markdown", "text": intact_markdown, "max_lines": 8 }])
    );
    assert_eq!(
        notification["params"]["result_header_suffix"],
        json!("rewritten report suffix")
    );
    assert_eq!(notification["params"]["hook_rewritten"], json!(true));
    assert_no_private_presentation_extras(&notification["params"]);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-06 / DMN-ACC-22 / PROTO-API-13. Ordered `result_segments` (including shell
// command-plus-output and output-only fallback shapes and per-segment 65,535-scalar multibyte
// Markdown) cross live events, detail and child views unchanged as arrays only, while list
// items stay body-free and never expose legacy or private extra fields.
#[tokio::test]
async fn tool_presentation_result_segments_wire_routes_and_bounds() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "segment-array-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );

    let mut pair = api_tool_presentation(session_id, "exec-segments-pair", "héllo output\nline two");
    pair.status = ToolPresentationStatus::Succeeded;
    pair.summary = "succeeded".to_string();
    pair.result_segments = vec![
        ToolResultSegment {
            format: TextFormat::Markdown,
            text: "```bash\necho héllo\n```".to_string(),
            max_lines: None,
        },
        ToolResultSegment {
            format: TextFormat::Markdown,
            text: "héllo output\nline two".to_string(),
            max_lines: NonZeroU16::new(4),
        },
    ];
    pair.result_header_suffix = Some("pair suffix".to_string());
    pair.hook_rewritten = true;
    let expected_pair_segments = json!([
        { "format": "markdown", "text": "```bash\necho héllo\n```" },
        { "format": "markdown", "text": "héllo output\nline two", "max_lines": 4 },
    ]);

    let mut fallback = api_tool_presentation(session_id, "exec-segments-fallback", "output-only fallback");
    fallback.status = ToolPresentationStatus::Succeeded;
    fallback.summary = "succeeded".to_string();
    fallback.result_segments = vec![ToolResultSegment {
        format: TextFormat::Plain,
        text: "output-only fallback".to_string(),
        max_lines: NonZeroU16::new(3),
    }];
    let expected_fallback_segments =
        json!([{ "format": "plain", "text": "output-only fallback", "max_lines": 3 }]);

    let wide_a = "界".repeat(65_535);
    let wide_b = "é".repeat(65_535);
    let mut bounded = api_tool_presentation(session_id, "exec-segments-bounded", "bounded");
    bounded.status = ToolPresentationStatus::Succeeded;
    bounded.summary = "succeeded".to_string();
    bounded.result_segments = vec![
        ToolResultSegment {
            format: TextFormat::Markdown,
            text: wide_a.clone(),
            max_lines: None,
        },
        ToolResultSegment {
            format: TextFormat::Plain,
            text: wide_b.clone(),
            max_lines: NonZeroU16::new(8),
        },
    ];
    assert_eq!(bounded.result_segments[0].text.chars().count(), 65_535);
    assert_eq!(bounded.result_segments[1].text.chars().count(), 65_535);

    controller.set_tool_presentations(
        session_id,
        Some(vec![pair.clone(), fallback.clone(), bounded.clone()]),
    );

    let child_agent_id = "segment-child-agent";
    let summary = api_subagent_summary(child_agent_id, "segment-child-parent");
    let mut child_view = api_subagent_view(summary, "inherited");
    for row in [&pair, &fallback] {
        child_view.messages.push(SubagentMessage {
            role: rcode_protocol::Role::Tool,
            content: String::new(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(row.clone()),
        });
    }
    controller.set_subagent_view(session_id, child_agent_id, Some(child_view));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let (subscribe, subscribe_notifications) = client
        .subscribe_session_events(session_id, &["tool.presentation.completed"])
        .await;
    assert_eq!(
        subscribe["result"]["events"],
        json!(["tool.presentation.completed"])
    );
    assert!(subscribe_notifications.is_empty());

    let agent_scope = session_scope.fork();
    bind_root_agent_context(&agent_scope, session_id);
    for row in [&pair, &fallback, &bounded] {
        agent_scope
            .event_bus()
            .publish(
                &topics::TOOL_PRESENTATION_COMPLETED,
                &agent_scope,
                "segment_wire_test",
                None,
                row.clone(),
            )
            .await
            .expect("publish root presentation completion");
    }
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain presentation events");

    let mut live_params = BTreeMap::new();
    for _ in 0..3 {
        let notification = client.read_next_frame().await;
        assert_eq!(notification["method"], json!("tool.presentation.completed"));
        let execution_id = notification["params"]["execution_id"]
            .as_str()
            .expect("presentation execution_id")
            .to_string();
        live_params.insert(execution_id, notification["params"].clone());
    }
    for (row, segments) in [
        (&pair, expected_pair_segments.clone()),
        (&fallback, expected_fallback_segments.clone()),
        (
            &bounded,
            serde_json::to_value(&bounded.result_segments).expect("serialize bounded segments"),
        ),
    ] {
        let params = &live_params[row.execution_id.as_str()];
        assert_eq!(params["result_segments"], segments);
        assert_eq!(
            params["result_header_suffix"],
            serde_json::to_value(&row.result_header_suffix).unwrap_or(Value::Null)
        );
        assert!(!json_has_key(params, "result_markdown"));
        assert!(!json_has_key(params, "result_max_lines"));
        assert!(!json_has_key(params, "markdown"));
        assert_no_private_presentation_extras(params);
        assert!(!json_has_key(params, "env"));
    }
    assert_eq!(
        live_params[&bounded.execution_id]["result_segments"][0]["text"],
        json!(wide_a)
    );
    assert_eq!(
        live_params[&bounded.execution_id]["result_segments"][1]["text"],
        json!(wide_b)
    );

    let list_id = client
        .send_request("session.tools.list", json!({ "session_id": session_id }))
        .await;
    let (list_response, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    let items = list_response["result"]["items"]
        .as_array()
        .expect("list items");
    assert_eq!(items.len(), 3);
    for item in items {
        for key in [
            "content",
            "preview",
            "result_segments",
            "result_header_suffix",
            "result_markdown",
            "result_max_lines",
        ] {
            assert!(item.get(key).is_none(), "list item leaked {key}: {item}");
        }
    }
    assert_no_private_presentation_extras(&list_response["result"]);

    for (row, expected_segments) in [
        (&pair, expected_pair_segments.clone()),
        (&fallback, expected_fallback_segments.clone()),
        (
            &bounded,
            serde_json::to_value(&bounded.result_segments).expect("serialize bounded segments"),
        ),
    ] {
        let view_id = client
            .send_request(
                "session.tools.view",
                json!({ "session_id": session_id, "execution_id": row.execution_id }),
            )
            .await;
        let (view_response, notifications) = client.read_until_response(view_id).await;
        assert!(notifications.is_empty());
        let detail = &view_response["result"]["presentation"];
        assert_eq!(detail["result_segments"], expected_segments);
        assert!(!json_has_key(detail, "result_markdown"));
        assert!(!json_has_key(detail, "result_max_lines"));
        assert!(!json_has_key(detail, "markdown"));
        assert_no_private_presentation_extras(&view_response["result"]);
    }

    let child_id = client
        .send_request(
            "session.subagents.view",
            json!({ "session_id": session_id, "child_agent_id": child_agent_id }),
        )
        .await;
    let (child_response, notifications) = client.read_until_response(child_id).await;
    assert!(notifications.is_empty());
    let child_messages = child_response["result"]["messages"]
        .as_array()
        .expect("child view messages");
    assert_eq!(child_messages.len(), 3);
    assert_eq!(
        child_messages[1]["presentation"]["result_segments"],
        expected_pair_segments
    );
    assert_eq!(
        child_messages[2]["presentation"]["result_segments"],
        expected_fallback_segments
    );
    assert!(!json_has_key(&child_response, "result_markdown"));
    assert!(!json_has_key(&child_response, "result_max_lines"));

    let mut without_segments = serde_json::to_value(&pair).expect("serialize pair");
    without_segments
        .as_object_mut()
        .expect("presentation object")
        .remove("result_segments");
    let decoded: ToolPresentation =
        serde_json::from_value(without_segments).expect("legacy absence defaults to empty");
    assert!(decoded.result_segments.is_empty());
    let reencoded = serde_json::to_value(&decoded).expect("reserialize decoded presentation");
    assert!(reencoded.get("result_segments").is_none());

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-06 / DMN-ACC-22 / PROTO-API-13. Ordered wait consumption links survive every
// authorized daemon presentation route: live event, tool list, tool detail and child inspection.
#[tokio::test]
async fn tool_presentation_wait_links_forward_on_live_list_detail_and_child() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "wait-link-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let wait_report_ids = vec![
        "bgtask-report:task-z@exec-first".to_string(),
        "bgtask-report:task-a@exec-second".to_string(),
    ];
    let mut wait = api_tool_presentation(session_id, "exec-wait", "wait final output");
    wait.status = ToolPresentationStatus::Succeeded;
    wait.summary = "succeeded".to_string();
    wait.duration_ms = Some(15);
    wait.references.clear();
    wait.consumed_report_execution_ids = wait_report_ids.clone();
    controller.set_tool_presentations(session_id, Some(vec![wait.clone()]));

    let child_agent_id = AgentId::new("wait-link-child");
    let child_report_ids = vec![
        "bgtask-report:child-z@exec-child-first".to_string(),
        "bgtask-report:child-a@exec-child-second".to_string(),
    ];
    let mut child_wait = wait.clone();
    child_wait.agent_id = child_agent_id.clone();
    child_wait.is_root = false;
    child_wait.execution_id = "exec-child-wait".to_string();
    child_wait.call_id = "call-child-wait".to_string();
    child_wait.parent_execution_id = Some("exec-parent-wait".to_string());
    child_wait.consumed_report_execution_ids = child_report_ids.clone();
    let child_view = SubagentView {
        summary: api_subagent_summary(&child_agent_id.0, &format!("{session_id}.agent-0")),
        messages: vec![SubagentMessage {
            role: rcode_protocol::Role::Tool,
            content: "child wait output".to_string(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(child_wait.clone()),
        }],
        live: vec![rcode_protocol::SubagentActivity::ToolCompleted {
            call_id: child_wait.call_id.clone(),
            name: child_wait.name.clone(),
            is_error: false,
            content: "child live wait output".to_string(),
            truncated: false,
            duration_ms: 9,
            delegated: false,
            presentation: Some(child_wait.clone()),
        }],
        metrics: Vec::new(),
        truncated: false,
    };
    controller.set_subagent_view(session_id, &child_agent_id.0, Some(child_view));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client
        .send_request("session.tools.list", json!({ "session_id": session_id }))
        .await;
    let (list_response, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        list_response["result"]["items"][0]["consumed_report_execution_ids"],
        json!(wait_report_ids.clone())
    );
    assert!(list_response["result"]["items"][0].get("content").is_none());
    assert_no_private_presentation_extras(&list_response["result"]);

    let view_id = client
        .send_request(
            "session.tools.view",
            json!({ "session_id": session_id, "execution_id": "exec-wait" }),
        )
        .await;
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        view_response["result"]["presentation"]["consumed_report_execution_ids"],
        json!(wait_report_ids.clone())
    );
    assert_eq!(view_response["result"]["presentation"]["content"], json!("wait final output"));
    assert_no_private_presentation_extras(&view_response["result"]);

    let child_id = client
        .send_request(
            "session.subagents.view",
            json!({
                "session_id": session_id,
                "child_agent_id": child_agent_id.0,
            }),
        )
        .await;
    let (child_response, notifications) = client.read_until_response(child_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        child_response["result"]["messages"][0]["presentation"]["consumed_report_execution_ids"],
        json!(child_report_ids.clone())
    );
    assert_eq!(
        child_response["result"]["live"][0]["data"]["presentation"]["consumed_report_execution_ids"],
        json!(child_report_ids.clone())
    );
    assert_no_private_presentation_extras(&child_response["result"]);

    let (subscribe, notifications) = client
        .subscribe_session_events(session_id, &["tool.presentation.completed"])
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        subscribe["result"]["events"],
        json!(["tool.presentation.completed"])
    );
    let agent_scope = session_scope.fork();
    bind_root_agent_context(&agent_scope, session_id);
    agent_scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            &agent_scope,
            "wait_link_test",
            None,
            wait.clone(),
        )
        .await
        .expect("publish wait presentation completion");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain wait presentation completion");
    let notification = client.read_next_frame().await;
    assert_eq!(notification["method"], json!("tool.presentation.completed"));
    assert_eq!(
        notification["params"]["consumed_report_execution_ids"],
        json!(wait_report_ids.clone())
    );
    assert_eq!(
        notification["params"],
        serde_json::to_value(&wait).expect("serialize expected wait presentation")
    );
    assert_no_private_presentation_extras(&notification["params"]);

    assert!(controller.calls().attach_calls.is_empty());

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-ACC-22 / DMN-API-06 / PROTO-API-13.
#[tokio::test]
async fn session_tools_failed_reference_list_and_view_expose_protocol_detail() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "failed-reference-tools-session";
    let session_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    let reason = "subagent is not registered";
    let stored_error = format!(
        "{reason}\n{}\nEND-FAILED-REFERENCE-DETAIL",
        "e".repeat(6000)
    );
    let build_row = |execution_id: &str, references: Vec<ToolReference>| {
        let mut presentation =
            api_tool_presentation(session_id, execution_id, "ignored live content");
        presentation.mode = ToolPresentationMode::Reference;
        presentation.status = ToolPresentationStatus::Failed;
        presentation.summary = "failed".to_string();
        presentation.duration_ms = Some(34);
        presentation.references = references;
        presentation.content = None;
        let mut message = DialogMessage {
            id: None,
            role: rcode_protocol::Role::Tool,
            content: stored_error.clone(),
            tool_calls: Vec::new(),
            tool_call_id: Some(presentation.call_id.clone()),
            timestamp_ms: 1,
            extra: serde_json::Map::new(),
        };
        message.extra.insert(
            rcode_protocol::TOOL_RESULT_IS_ERROR_KEY.to_string(),
            Value::Bool(true),
        );
        presentation.write_metadata(&mut message);
        ToolPresentation::history(&SessionId::new(session_id), std::slice::from_ref(&message))
            .into_iter()
            .next()
            .expect("failed reference history projects one row")
    };
    let no_links_row = build_row("exec-failed-reference-nolinks", Vec::new());
    let linked_row = build_row(
        "exec-failed-reference-link",
        vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-reference-agent"),
        }],
    );
    for row in [&no_links_row, &linked_row] {
        assert!(row.summary.starts_with(reason), "{}", row.summary);
        assert!(!row.summary.contains('\n'), "{}", row.summary);
        assert!(row.summary.len() < stored_error.len());
    }
    controller.set_tool_presentations(
        session_id,
        Some(vec![no_links_row, linked_row]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (list_response, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    let items = list_response["result"]["items"]
        .as_array()
        .expect("tool list items");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["execution_id"], json!("exec-failed-reference-nolinks"));
    assert_eq!(items[0]["mode"], json!("reference"));
    assert_eq!(items[0]["status"], json!("failed"));
    let no_links_summary = items[0]["summary"].as_str().expect("summary string");
    assert!(no_links_summary.starts_with(reason), "{no_links_summary}");
    assert!(!no_links_summary.contains('\n'), "{no_links_summary}");
    assert_eq!(items[0]["duration_ms"], json!(34));
    assert_eq!(items[0]["references"], json!([]));
    assert!(items[0].get("content").is_none());
    assert_eq!(items[1]["execution_id"], json!("exec-failed-reference-link"));
    let linked_summary = items[1]["summary"].as_str().expect("summary string");
    assert!(linked_summary.starts_with(reason), "{linked_summary}");
    assert!(!linked_summary.contains('\n'), "{linked_summary}");
    assert_eq!(
        items[1]["references"],
        json!([{ "kind": "subagent", "child_agent_id": "child-reference-agent" }])
    );
    assert!(items[1].get("content").is_none());

    let mut offset = 0usize;
    let mut collected = String::new();
    let mut steps = 0usize;
    loop {
        let view_id = client
            .send_request(
                "session.tools.view",
                json!({
                    "session_id": session_id,
                    "execution_id": "exec-failed-reference-nolinks",
                    "offset_chars": offset,
                    "limit": 512
                }),
            )
            .await;
        let (view_response, notifications) = client.read_until_response(view_id).await;
        assert!(notifications.is_empty());
        let detail = &view_response["result"];
        assert_eq!(detail["presentation"]["execution_id"], json!("exec-failed-reference-nolinks"));
        let detail_summary = detail["presentation"]["summary"]
            .as_str()
            .expect("summary string");
        assert!(detail_summary.starts_with(reason), "{detail_summary}");
        assert!(!detail_summary.contains('\n'), "{detail_summary}");
        assert_eq!(detail["presentation"]["mode"], json!("reference"));
        assert_eq!(detail["presentation"]["status"], json!("failed"));
        assert_eq!(detail["presentation"]["duration_ms"], json!(34));
        assert_eq!(detail["presentation"]["references"], json!([]));
        if let Some(chunk) = detail["presentation"]["content"].as_str() {
            collected.push_str(chunk);
        }
        steps += 1;
        assert!(steps <= 20, "failed reference detail paging terminates");
        match detail["next_offset_chars"].as_u64() {
            Some(next) => offset = next as usize,
            None => break,
        }
    }
    assert_eq!(collected, stored_error);
    assert!(steps > 1, "detail paging is exercised across multiple pages");

    let linked_view_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-failed-reference-link"
            }),
        )
        .await;
    let (linked_view, notifications) = client.read_until_response(linked_view_id).await;
    assert!(notifications.is_empty());
    let linked_view_summary = linked_view["result"]["presentation"]["summary"]
        .as_str()
        .expect("summary string");
    assert!(linked_view_summary.starts_with(reason), "{linked_view_summary}");
    assert!(!linked_view_summary.contains('\n'), "{linked_view_summary}");
    assert_eq!(
        linked_view["result"]["presentation"]["references"],
        json!([{ "kind": "subagent", "child_agent_id": "child-reference-agent" }])
    );
    assert_eq!(
        linked_view["result"]["presentation"]["content"],
        json!(stored_error)
    );
    assert_eq!(linked_view["result"]["next_offset_chars"], Value::Null);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-ACC-22 / DMN-API-06.
#[tokio::test]
async fn session_tools_reads_fence_the_live_incarnation_around_controller_reads() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let session_id = "tools-stale-session";
    let initial_scope = scope.fork();
    let meta = session_meta(session_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), vec![meta.clone()]));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, initial_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_tool_presentations(
        session_id,
        Some(vec![api_tool_presentation(
            session_id,
            "exec-fenced",
            "fenced body",
        )]),
    );
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_gate = TestDispatchGate::new();
    controller.gate_tool_list_read(Arc::clone(&list_gate));
    let list_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), list_gate.entered.acquire())
        .await
        .expect("tool list read did not enter the gate")
        .expect("tool list gate closed")
        .forget();
    controller.set_live_scope(session_id, scope.fork().id());
    list_gate.proceed.add_permits(1);
    let (list_response, notifications) = client.read_until_response(list_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&list_response, -32000, "Operation failed");
    assert!(!list_response.to_string().contains(session_id));

    let view_gate = TestDispatchGate::new();
    controller.gate_tool_view_read(Arc::clone(&view_gate));
    let view_id = client
        .send_request(
            "session.tools.view",
            json!({
                "session_id": session_id,
                "execution_id": "exec-fenced"
            }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), view_gate.entered.acquire())
        .await
        .expect("tool view read did not enter the gate")
        .expect("tool view gate closed")
        .forget();
    controller.set_live_scope(session_id, scope.fork().id());
    view_gate.proceed.add_permits(1);
    let (view_response, notifications) = client.read_until_response(view_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&view_response, -32000, "Operation failed");
    assert!(!view_response.to_string().contains(session_id));

    controller.remove_live(session_id);
    let closed_id = client
        .send_request(
            "session.tools.list",
            json!({ "session_id": session_id }),
        )
        .await;
    let (closed_response, notifications) = client.read_until_response(closed_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&closed_response, -32000, "Operation failed");

    let calls = controller.calls();
    assert_eq!(
        calls.tool_list_calls,
        vec![(session_id.to_string(), None, 50)]
    );
    assert_eq!(
        calls.tool_view_calls,
        vec![(session_id.to_string(), "exec-fenced".to_string(), 0, 16_384)]
    );
    assert_eq!(calls.live_status_calls.len(), 5);
    assert!(calls.attach_calls.is_empty());
    assert_eq!(calls.create_calls, 0);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// --- DMN-API-03 / PROTO-API-03 / PROTO-API-06: turn injection RPC, events, completion ---

async fn assert_no_session_notifications(
    extension: &FrontendDaemonExtension,
    scope: &Scope,
    client: &mut TcpJsonClient,
) {
    extension
        .quiesce(scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain observer events");
    let id = client.send_request("health", json!({})).await;
    let (response, notifications) = client.read_until_response(id).await;
    assert_eq!(response["result"]["status"], json!("ok"));
    assert!(
        notifications.is_empty(),
        "unexpected session notifications: {notifications:?}"
    );
}

async fn read_expected_notifications(client: &mut TcpJsonClient, count: usize) -> Vec<Value> {
    let mut notifications = Vec::with_capacity(count);
    for _ in 0..count {
        notifications.push(client.read_next_frame().await);
    }
    notifications
}

struct RpcInjectionCompletionCommand {
    spec: CommandSpec,
}

impl RpcInjectionCompletionCommand {
    fn new() -> Self {
        Self {
            spec: CommandSpec {
                name: "/inject".to_string(),
                aliases: Vec::new(),
                summary: "injection completion fixture".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![
                            CommandArgSpec {
                                name: "to".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::Literal {
                                    value: "to".to_string(),
                                    description: "Target a specific live execution".to_string(),
                                },
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: None,
                            },
                            CommandArgSpec {
                                name: "execution_id".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::Token,
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: Some(CommandCandidateSource::Context {
                                    key: "injection.targets".to_string(),
                                }),
                                raw_syntax: None,
                            },
                        ],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: Default::default(),
            },
        }
    }
}

#[async_trait::async_trait]
impl SharedCommand for RpcInjectionCompletionCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        Ok(CommandOutput {
            content: String::new(),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}

// Spec: DMN-API-03 / PROTO-API-06.
#[tokio::test]
async fn injection_rpc_methods_are_strict_typed_and_route_operations() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let session_id = client.create_session("injection-rpc").await;
    let root_agent = format!("{session_id}.agent-0");
    let root_target = InjectionTarget {
        session_id: SessionId::new(session_id.clone()),
        agent_id: AgentId::new(root_agent.clone()),
        execution_id: "exec-root".to_string(),
    };
    let child_target = InjectionTarget {
        session_id: SessionId::new(session_id.clone()),
        agent_id: AgentId::new(format!("{session_id}.agent-0.child-1")),
        execution_id: "exec-child".to_string(),
    };
    controller.set_injection_targets(vec![root_target.clone(), child_target.clone()]);

    let invalid_requests = [
        (
            "turn.injection.targets",
            json!({ "session_id": session_id, "extra": true }),
        ),
        (
            "turn.injection.list",
            json!({ "session_id": session_id, "agent_id": root_agent }),
        ),
        (
            "turn.injection.list",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "extra": true
            }),
        ),
        (
            "turn.injection.enqueue",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "role": "user",
                "content": "text",
                "operation_id": "client-supplied"
            }),
        ),
        (
            "turn.injection.enqueue",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "role": "user",
                "content": "text",
                "timeout_ms": "25"
            }),
        ),
        (
            "turn.injection.enqueue_batch",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "requests": [{ "role": "user", "content": "text", "extra": true }]
            }),
        ),
        (
            "turn.injection.enqueue_batch",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root"
            }),
        ),
        (
            "turn.injection.pop",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "role": "assistant"
            }),
        ),
        (
            "turn.injection.remove",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root"
            }),
        ),
    ];
    for (method, params) in invalid_requests {
        let id = client.send_request(method, params).await;
        let (response, notifications) = client.read_until_response(id).await;
        assert!(notifications.is_empty());
        assert_fixed_error(&response, -32602, "Invalid params");
    }
    assert_eq!(controller.injection_action_calls(), 0);
    assert!(controller.injection_target_queries().is_empty());

    let targets_id = client
        .send_request(
            "turn.injection.targets",
            json!({ "session_id": session_id }),
        )
        .await;
    let (targets, notifications) = client.read_until_response(targets_id).await;
    assert!(notifications.is_empty());
    assert_eq!(
        targets["result"],
        serde_json::to_value(vec![root_target.clone(), child_target.clone()])
            .expect("serialize expected targets")
    );
    assert_eq!(
        controller.injection_target_queries(),
        vec![session_id.clone()]
    );

    let activity_subscription_id = client
        .send_request(
            "events.subscribe",
            json!({ "session_id": session_id, "events": ["activity.completed"] }),
        )
        .await;
    let (activity_subscription, notifications) = client
        .read_until_response(activity_subscription_id)
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        activity_subscription["result"]["scope"],
        json!({ "session_id": session_id })
    );
    assert_eq!(
        activity_subscription["result"]["events"],
        json!(["activity.completed"])
    );
    let message_subscription_id = client
        .send_request(
            "events.subscribe",
            json!({ "global": true, "events": ["operation.message"] }),
        )
        .await;
    let (message_subscription, notifications) = client
        .read_until_response(message_subscription_id)
        .await;
    assert!(notifications.is_empty());
    assert_eq!(message_subscription["result"]["scope"], json!({ "global": true }));
    assert_eq!(
        message_subscription["result"]["events"],
        json!(["operation.message"])
    );

    let mut collected_notifications = Vec::new();
    let mut action_operation_ids = Vec::new();

    let enqueue_id = client
        .send_request(
            "turn.injection.enqueue",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "role": "user",
                "content": "root user",
                "timeout_ms": 250
            }),
        )
        .await;
    let (enqueue, notifications) = client.read_until_response(enqueue_id).await;
    collected_notifications.extend(notifications);
    let operation_id = assert_operation_envelope(&enqueue).to_string();
    action_operation_ids.push(operation_id.clone());
    assert_eq!(enqueue["result"]["outcome"]["id"], json!("injection-1"));
    assert_eq!(enqueue["result"]["outcome"]["sequence"], json!(1));
    assert_eq!(enqueue["result"]["outcome"]["role"], json!("user"));
    assert_eq!(enqueue["result"]["outcome"]["content"], json!("root user"));
    assert_eq!(enqueue["result"]["outcome"]["timeout_ms"], json!(250));
    assert_eq!(enqueue["result"]["outcome"]["created_at_ms"], json!(1));
    let source_id = enqueue["result"]["outcome"]["source_id"]
        .as_str()
        .expect("trusted operation source")
        .to_string();
    assert!(source_id.starts_with("rpc:"));

    let batch_id = client
        .send_request(
            "turn.injection.enqueue_batch",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "requests": [
                    { "role": "system", "content": "system batch" },
                    { "role": "user", "content": "user batch", "timeout_ms": 0 }
                ]
            }),
        )
        .await;
    let (batch, notifications) = client.read_until_response(batch_id).await;
    collected_notifications.extend(notifications);
    action_operation_ids.push(assert_operation_envelope(&batch).to_string());
    let batch_outcome = batch["result"]["outcome"]
        .as_array()
        .expect("batch receipts");
    assert_eq!(batch_outcome.len(), 2);
    assert_eq!(batch_outcome[0]["id"], json!("injection-2"));
    assert_eq!(batch_outcome[0]["sequence"], json!(2));
    assert_eq!(batch_outcome[0]["role"], json!("system"));
    assert_eq!(batch_outcome[0]["content"], json!("system batch"));
    assert!(batch_outcome[0]["timeout_ms"].is_null());
    assert_eq!(batch_outcome[1]["id"], json!("injection-3"));
    assert_eq!(batch_outcome[1]["sequence"], json!(3));
    assert_eq!(batch_outcome[1]["role"], json!("user"));
    assert_eq!(batch_outcome[1]["content"], json!("user batch"));
    assert_eq!(batch_outcome[1]["timeout_ms"], json!(0));
    assert_eq!(batch_outcome[1]["source_id"], json!(source_id));

    let list_id = client
        .send_request(
            "turn.injection.list",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root"
            }),
        )
        .await;
    let (listed, notifications) = client.read_until_response(list_id).await;
    collected_notifications.extend(notifications);
    let listed_ids: Vec<_> = listed["result"]
        .as_array()
        .expect("pending injections")
        .iter()
        .map(|entry| entry["id"].as_str().expect("pending id"))
        .collect();
    assert_eq!(listed_ids, vec!["injection-2", "injection-1", "injection-3"]);

    let pop_id = client
        .send_request(
            "turn.injection.pop",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "role": "user"
            }),
        )
        .await;
    let (popped, notifications) = client.read_until_response(pop_id).await;
    collected_notifications.extend(notifications);
    action_operation_ids.push(assert_operation_envelope(&popped).to_string());
    assert_eq!(popped["result"]["outcome"]["id"], json!("injection-3"));

    let remove_id = client
        .send_request(
            "turn.injection.remove",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "id": "injection-2"
            }),
        )
        .await;
    let (removed, notifications) = client.read_until_response(remove_id).await;
    collected_notifications.extend(notifications);
    action_operation_ids.push(assert_operation_envelope(&removed).to_string());
    assert_eq!(removed["result"]["outcome"]["id"], json!("injection-2"));

    let remove_missing_id = client
        .send_request(
            "turn.injection.remove",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "id": "missing-injection"
            }),
        )
        .await;
    let (remove_missing, notifications) = client.read_until_response(remove_missing_id).await;
    collected_notifications.extend(notifications);
    action_operation_ids.push(assert_operation_envelope(&remove_missing).to_string());
    assert!(remove_missing["result"]["outcome"].is_null());

    let pop_missing_id = client
        .send_request(
            "turn.injection.pop",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root",
                "role": "system"
            }),
        )
        .await;
    let (pop_missing, notifications) = client.read_until_response(pop_missing_id).await;
    collected_notifications.extend(notifications);
    action_operation_ids.push(assert_operation_envelope(&pop_missing).to_string());
    assert!(pop_missing["result"]["outcome"].is_null());

    let stale_id = client
        .send_request(
            "turn.injection.enqueue",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-stale",
                "role": "user",
                "content": "stale target"
            }),
        )
        .await;
    let (stale, notifications) = client.read_until_response(stale_id).await;
    collected_notifications.extend(notifications);
    assert_eq!(stale["error"]["code"], json!(-32000));
    assert_eq!(stale["error"]["message"], json!("Operation failed"));
    let stale_operation_id = stale["error"]["data"]["operation_id"]
        .as_str()
        .expect("correlated failed action operation id")
        .to_string();
    assert_eq!(
        stale["error"]["data"].as_object().expect("error data object").len(),
        1
    );
    action_operation_ids.push(stale_operation_id);

    let final_list_id = client
        .send_request(
            "turn.injection.list",
            json!({
                "session_id": session_id,
                "agent_id": root_agent,
                "execution_id": "exec-root"
            }),
        )
        .await;
    let (final_list, notifications) = client.read_until_response(final_list_id).await;
    collected_notifications.extend(notifications);
    let final_ids: Vec<_> = final_list["result"]
        .as_array()
        .expect("final pending injections")
        .iter()
        .map(|entry| entry["id"].as_str().expect("final pending id"))
        .collect();
    assert_eq!(final_ids, vec!["injection-1"]);

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain injection operation completions");
    while collected_notifications.len() < action_operation_ids.len() {
        collected_notifications.push(client.read_next_frame().await);
    }

    let mut expected_ids: BTreeSet<_> = action_operation_ids.iter().cloned().collect();
    assert_eq!(expected_ids.len(), action_operation_ids.len());
    assert_eq!(collected_notifications.len(), action_operation_ids.len());
    let mut observed_kinds = Vec::new();
    for notification in &collected_notifications {
        assert_eq!(notification["method"], json!("activity.completed"));
        let params = notification["params"].as_object().expect("activity params");
        assert!(!params.contains_key("session_id"));
        let operation_id = params["operation_id"]
            .as_str()
            .expect("activity operation id")
            .to_string();
        assert!(
            expected_ids.remove(&operation_id),
            "unexpected or duplicate activity operation id: {operation_id}"
        );
        observed_kinds.push((
            params["kind"].as_str().expect("activity kind").to_string(),
            params["status"].as_str().expect("activity status").to_string(),
        ));
    }
    assert!(expected_ids.is_empty());
    assert_eq!(
        observed_kinds
            .iter()
            .filter(|(kind, status)| {
                kind.as_str() == "injection.enqueue" && status.as_str() == "failed"
            })
            .count(),
        1
    );
    assert_eq!(
        observed_kinds
            .iter()
            .filter(|(kind, status)| {
                (kind.as_str() == "injection.pop" || kind.as_str() == "injection.remove")
                    && status.as_str() == "no_op"
            })
            .count(),
        2
    );

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-03 / PROTO-API-06.
#[tokio::test]
async fn injection_session_events_respect_scope_cutoff_and_closed_retirement() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    let alpha_session = alpha.create_session("injection-events-alpha").await;
    let beta_session = beta.create_session("injection-events-beta").await;
    let alpha_scope = controller
        .session_scope(&SessionId::new(alpha_session.clone()))
        .expect("alpha live scope");
    let beta_scope = controller
        .session_scope(&SessionId::new(beta_session.clone()))
        .expect("beta live scope");
    let alpha_target = InjectionTarget {
        session_id: SessionId::new(alpha_session.clone()),
        agent_id: AgentId::new(format!("{alpha_session}.agent-0")),
        execution_id: "exec-alpha".to_string(),
    };
    let beta_target = InjectionTarget {
        session_id: SessionId::new(beta_session.clone()),
        agent_id: AgentId::new(format!("{beta_session}.agent-0")),
        execution_id: "exec-beta".to_string(),
    };

    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &alpha_scope,
            "injection_event_test",
            None,
            TurnInjectionUpdatedEvent {
                target: alpha_target.clone(),
                id: Some("pre-subscribe".to_string()),
                source_id: Some("cli:pre".to_string()),
                status: TurnInjectionStatus::Queued,
            },
        )
        .await
        .expect("publish pre-subscription injection update");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain pre-subscription event");

    let (alpha_subscription, notifications) = alpha
        .subscribe_session_events(
            &alpha_session,
            &[
                "turn.injection.updated",
                "turn.injection.user_committed",
                "session.deleted",
            ],
        )
        .await;
    assert!(notifications.is_empty(), "subscriptions never replay");
    assert_eq!(
        alpha_subscription["result"]["events"],
        json!([
            "turn.injection.updated",
            "turn.injection.user_committed",
            "session.deleted"
        ])
    );
    let (beta_subscription, notifications) = beta
        .subscribe_session_events(&beta_session, &["turn.injection.updated"])
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        beta_subscription["result"]["events"],
        json!(["turn.injection.updated"])
    );

    let invalid_global_id = alpha
        .send_request(
            "events.subscribe",
            json!({
                "global": true,
                "events": ["turn.injection.user_committed"]
            }),
        )
        .await;
    let (invalid_global, notifications) = alpha.read_until_response(invalid_global_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&invalid_global, -32602, "Invalid params");

    let updated_event = TurnInjectionUpdatedEvent {
        target: alpha_target.clone(),
        id: Some("update-1".to_string()),
        source_id: Some("cli:1".to_string()),
        status: TurnInjectionStatus::Queued,
    };
    let committed_event = UserInjectionCommittedEvent {
        target: alpha_target.clone(),
        id: "commit-1".to_string(),
        source_id: "cli:1".to_string(),
        content: "committed alpha".to_string(),
    };
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &alpha_scope,
            "injection_event_test",
            None,
            updated_event.clone(),
        )
        .await
        .expect("publish alpha injection update");
    let child_scope = alpha_scope.fork();
    child_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &child_scope,
            "injection_event_test",
            None,
            committed_event.clone(),
        )
        .await
        .expect("publish child-scoped committed injection");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain alpha injection events");
    let alpha_events = read_expected_notifications(&mut alpha, 2).await;
    let updated = alpha_events
        .iter()
        .find(|notification| notification["method"] == json!("turn.injection.updated"))
        .expect("alpha injection update delivered");
    let committed = alpha_events
        .iter()
        .find(|notification| notification["method"] == json!("turn.injection.user_committed"))
        .expect("alpha committed user injection delivered");
    assert_eq!(
        updated["params"],
        serde_json::to_value(&updated_event).expect("serialize expected update")
    );
    assert!(updated["params"].get("content").is_none());
    assert_eq!(
        committed["params"],
        serde_json::to_value(&committed_event).expect("serialize expected committed event")
    );
    assert_no_session_notifications(&extension, &scope, &mut beta).await;

    scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &scope,
            "injection_event_test",
            None,
            TurnInjectionUpdatedEvent {
                target: alpha_target.clone(),
                id: Some("root-spoof".to_string()),
                source_id: None,
                status: TurnInjectionStatus::Queued,
            },
        )
        .await
        .expect("publish root-lineage spoof");
    beta_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &beta_scope,
            "injection_event_test",
            None,
            TurnInjectionUpdatedEvent {
                target: alpha_target.clone(),
                id: Some("cross-scope".to_string()),
                source_id: None,
                status: TurnInjectionStatus::Queued,
            },
        )
        .await
        .expect("publish cross-scope spoof");
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &alpha_scope,
            "injection_event_test",
            None,
            TurnInjectionUpdatedEvent {
                target: beta_target.clone(),
                id: Some("wrong-target".to_string()),
                source_id: None,
                status: TurnInjectionStatus::Queued,
            },
        )
        .await
        .expect("publish wrong-target spoof");
    assert_no_session_notifications(&extension, &scope, &mut alpha).await;
    assert_no_session_notifications(&extension, &scope, &mut beta).await;

    beta_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &beta_scope,
            "injection_event_test",
            None,
            UserInjectionCommittedEvent {
                target: beta_target.clone(),
                id: "beta-commit".to_string(),
                source_id: "cli:beta".to_string(),
                content: "beta secret".to_string(),
            },
        )
        .await
        .expect("publish beta committed injection");
    assert_no_session_notifications(&extension, &scope, &mut beta).await;

    let beta_updated = TurnInjectionUpdatedEvent {
        target: beta_target.clone(),
        id: Some("beta-update".to_string()),
        source_id: Some("cli:beta".to_string()),
        status: TurnInjectionStatus::Queued,
    };
    beta_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &beta_scope,
            "injection_event_test",
            None,
            beta_updated.clone(),
        )
        .await
        .expect("publish beta injection update");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain beta update");
    let beta_event = beta.read_next_frame().await;
    assert_eq!(beta_event["method"], json!("turn.injection.updated"));
    assert_eq!(
        beta_event["params"],
        serde_json::to_value(&beta_updated).expect("serialize expected beta update")
    );

    let close_id = alpha
        .send_request("session.close", json!({ "session_id": alpha_session }))
        .await;
    let (close, notifications) = alpha.read_until_response(close_id).await;
    assert_operation_envelope(&close);
    assert!(notifications.is_empty());
    assert_eq!(close["result"]["outcome"], json!({ "closed": true }));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain close retirement");

    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &alpha_scope,
            "injection_event_test",
            None,
            TurnInjectionUpdatedEvent {
                target: alpha_target.clone(),
                id: Some("post-close-update".to_string()),
                source_id: None,
                status: TurnInjectionStatus::Closed,
            },
        )
        .await
        .expect("publish post-close update");
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &alpha_scope,
            "injection_event_test",
            None,
            UserInjectionCommittedEvent {
                target: alpha_target.clone(),
                id: "post-close-commit".to_string(),
                source_id: "cli:late".to_string(),
                content: "must not leak".to_string(),
            },
        )
        .await
        .expect("publish post-close commit");
    assert_no_session_notifications(&extension, &scope, &mut alpha).await;

    scope
        .event_bus()
        .publish(
            &topics::SESSION_DELETED,
            &scope,
            "injection_event_test",
            None,
            SessionDeletedEvent {
                session_id: SessionId::new(alpha_session.clone()),
                operation_id: None,
            },
        )
        .await
        .expect("publish retained deletion event");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain retained deletion");
    let deleted = alpha.read_next_frame().await;
    assert_session_notification(&deleted, "session.deleted", &alpha_session);

    let resubscribe_id = alpha
        .send_request(
            "events.subscribe",
            json!({
                "session_id": alpha_session,
                "events": ["turn.injection.updated"]
            }),
        )
        .await;
    let (resubscribe, notifications) = alpha.read_until_response(resubscribe_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&resubscribe, -32000, "Operation failed");

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-03. Ordinary system injection commits have the same session-only
// subscription, exact scope/cutoff/retirement and queue-isolation behavior as user commits.
#[tokio::test]
async fn system_injection_session_events_match_user_scope_filter_queue_and_retirement() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    let mut gamma = tcp_client(addr).await;
    let alpha_session = alpha.create_session("system-events-alpha").await;
    let beta_session = beta.create_session("system-events-beta").await;
    let gamma_session = gamma.create_session("system-events-gamma").await;
    let alpha_scope = controller
        .session_scope(&SessionId::new(alpha_session.clone()))
        .expect("alpha live scope");
    let beta_scope = controller
        .session_scope(&SessionId::new(beta_session.clone()))
        .expect("beta live scope");
    let gamma_scope = controller
        .session_scope(&SessionId::new(gamma_session.clone()))
        .expect("gamma live scope");
    let alpha_target = InjectionTarget {
        session_id: SessionId::new(alpha_session.clone()),
        agent_id: AgentId::new(format!("{alpha_session}.agent-0")),
        execution_id: "exec-alpha".to_string(),
    };
    let beta_target = InjectionTarget {
        session_id: SessionId::new(beta_session.clone()),
        agent_id: AgentId::new(format!("{beta_session}.agent-0")),
        execution_id: "exec-beta".to_string(),
    };
    let gamma_target = InjectionTarget {
        session_id: SessionId::new(gamma_session.clone()),
        agent_id: AgentId::new(format!("{gamma_session}.agent-0")),
        execution_id: "exec-gamma".to_string(),
    };

    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &alpha_scope,
            "system_event_test",
            None,
            SystemInjectionCommittedEvent {
                target: alpha_target.clone(),
                id: "pre-subscribe".to_string(),
                source_id: "cli:pre".to_string(),
                content: "pre-subscription system".to_string(),
            },
        )
        .await
        .expect("publish pre-subscription system commit");
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain pre-subscription system commit");

    let (alpha_subscription, notifications) = alpha
        .subscribe_session_events(
            &alpha_session,
            &[
                "turn.injection.updated",
                "turn.injection.user_committed",
                "turn.injection.system_committed",
            ],
        )
        .await;
    assert!(notifications.is_empty(), "subscriptions never replay");
    assert_eq!(
        alpha_subscription["result"]["events"],
        json!([
            "turn.injection.updated",
            "turn.injection.user_committed",
            "turn.injection.system_committed"
        ])
    );
    let (beta_subscription, notifications) = beta
        .subscribe_session_events(&beta_session, &["turn.injection.system_committed"])
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        beta_subscription["result"]["events"],
        json!(["turn.injection.system_committed"])
    );
    let (gamma_subscription, notifications) = gamma
        .subscribe_session_events(&gamma_session, &["turn.injection.updated"])
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        gamma_subscription["result"]["events"],
        json!(["turn.injection.updated"])
    );

    let invalid_global_id = alpha
        .send_request(
            "events.subscribe",
            json!({
                "global": true,
                "events": ["turn.injection.system_committed"]
            }),
        )
        .await;
    let (invalid_global, notifications) = alpha.read_until_response(invalid_global_id).await;
    assert!(notifications.is_empty());
    assert_fixed_error(&invalid_global, -32602, "Invalid params");

    gamma_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &gamma_scope,
            "system_event_test",
            None,
            TurnInjectionUpdatedEvent {
                target: gamma_target.clone(),
                id: Some("gamma-update".to_string()),
                source_id: Some("cli:gamma".to_string()),
                status: TurnInjectionStatus::Queued,
            },
        )
        .await
        .expect("publish gamma queue update");
    gamma_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &gamma_scope,
            "system_event_test",
            None,
            SystemInjectionCommittedEvent {
                target: gamma_target.clone(),
                id: "gamma-system".to_string(),
                source_id: "cli:gamma".to_string(),
                content: "gamma system content".to_string(),
            },
        )
        .await
        .expect("publish gamma system commit");
    gamma_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &gamma_scope,
            "system_event_test",
            None,
            UserInjectionCommittedEvent {
                target: gamma_target.clone(),
                id: "gamma-user".to_string(),
                source_id: "cli:gamma".to_string(),
                content: "gamma user content".to_string(),
            },
        )
        .await
        .expect("publish gamma user commit");

    let first_system = SystemInjectionCommittedEvent {
        target: alpha_target.clone(),
        id: "system-1".to_string(),
        source_id: "cli:alpha".to_string(),
        content: "committed alpha system one".to_string(),
    };
    let second_system = SystemInjectionCommittedEvent {
        target: alpha_target.clone(),
        id: "system-2".to_string(),
        source_id: "cli:alpha".to_string(),
        content: "committed alpha system two".to_string(),
    };
    let alpha_user = UserInjectionCommittedEvent {
        target: alpha_target.clone(),
        id: "user-1".to_string(),
        source_id: "cli:alpha".to_string(),
        content: "committed alpha user".to_string(),
    };
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &alpha_scope,
            "system_event_test",
            None,
            first_system.clone(),
        )
        .await
        .expect("publish first alpha system commit");
    let child_scope = alpha_scope.fork();
    child_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &child_scope,
            "system_event_test",
            None,
            second_system.clone(),
        )
        .await
        .expect("publish child-scoped alpha system commit");
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &alpha_scope,
            "system_event_test",
            None,
            alpha_user.clone(),
        )
        .await
        .expect("publish alpha user commit");
    let beta_system = SystemInjectionCommittedEvent {
        target: beta_target.clone(),
        id: "beta-system".to_string(),
        source_id: "cli:beta".to_string(),
        content: "committed beta system".to_string(),
    };
    beta_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &beta_scope,
            "system_event_test",
            None,
            beta_system.clone(),
        )
        .await
        .expect("publish beta system commit");
    beta_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &beta_scope,
            "system_event_test",
            None,
            UserInjectionCommittedEvent {
                target: beta_target.clone(),
                id: "beta-user".to_string(),
                source_id: "cli:beta".to_string(),
                content: "unsubscribed beta user".to_string(),
            },
        )
        .await
        .expect("publish unsubscribed beta user commit");

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain system injection events");
    let alpha_events = read_expected_notifications(&mut alpha, 3).await;
    let alpha_system: Vec<_> = alpha_events
        .iter()
        .filter(|notification| {
            notification["method"] == json!("turn.injection.system_committed")
        })
        .collect();
    assert_eq!(alpha_system.len(), 2);
    assert_eq!(
        alpha_system[0]["params"],
        serde_json::to_value(&first_system).expect("serialize expected first system commit")
    );
    assert_eq!(
        alpha_system[1]["params"],
        serde_json::to_value(&second_system).expect("serialize expected second system commit")
    );
    let alpha_user_notification = alpha_events
        .iter()
        .find(|notification| notification["method"] == json!("turn.injection.user_committed"))
        .expect("alpha user commit delivered");
    assert_eq!(
        alpha_user_notification["params"],
        serde_json::to_value(&alpha_user).expect("serialize expected user commit")
    );

    let beta_event = beta.read_next_frame().await;
    assert_eq!(
        beta_event["method"],
        json!("turn.injection.system_committed")
    );
    assert_eq!(
        beta_event["params"],
        serde_json::to_value(&beta_system).expect("serialize expected beta system commit")
    );

    let gamma_event = gamma.read_next_frame().await;
    assert_eq!(gamma_event["method"], json!("turn.injection.updated"));
    assert!(gamma_event["params"].get("content").is_none());
    assert_no_session_notifications(&extension, &scope, &mut gamma).await;

    // Root-lineage, cross-scope and wrong-target spoofs never route by payload ID.
    scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &scope,
            "system_event_test",
            None,
            SystemInjectionCommittedEvent {
                target: alpha_target.clone(),
                id: "root-spoof".to_string(),
                source_id: "cli:spoof".to_string(),
                content: "root spoof".to_string(),
            },
        )
        .await
        .expect("publish root-lineage spoof");
    beta_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &beta_scope,
            "system_event_test",
            None,
            SystemInjectionCommittedEvent {
                target: alpha_target.clone(),
                id: "cross-scope".to_string(),
                source_id: "cli:spoof".to_string(),
                content: "cross-scope spoof".to_string(),
            },
        )
        .await
        .expect("publish cross-scope spoof");
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &alpha_scope,
            "system_event_test",
            None,
            SystemInjectionCommittedEvent {
                target: beta_target.clone(),
                id: "wrong-target".to_string(),
                source_id: "cli:spoof".to_string(),
                content: "wrong-target spoof".to_string(),
            },
        )
        .await
        .expect("publish wrong-target spoof");
    assert_no_session_notifications(&extension, &scope, &mut alpha).await;
    assert_no_session_notifications(&extension, &scope, &mut beta).await;
    assert_no_session_notifications(&extension, &scope, &mut gamma).await;

    let close_id = alpha
        .send_request("session.close", json!({ "session_id": alpha_session }))
        .await;
    let (close, notifications) = alpha.read_until_response(close_id).await;
    assert_operation_envelope(&close);
    assert!(notifications.is_empty());
    assert_eq!(close["result"]["outcome"], json!({ "closed": true }));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain close retirement");
    alpha_scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &alpha_scope,
            "system_event_test",
            None,
            SystemInjectionCommittedEvent {
                target: alpha_target,
                id: "post-close".to_string(),
                source_id: "cli:late".to_string(),
                content: "must not leak after close".to_string(),
            },
        )
        .await
        .expect("publish post-close system commit");
    assert_no_session_notifications(&extension, &scope, &mut alpha).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-03 / PROTO-API-03 / DMN-ACC-10. The runtime-owned call identity is the
// acceptance signal: rejected completions omit it, accepted non-streaming successes preserve it
// without chunks, and mutable finish reasons or text never substitute for that decision while
// exact live session scope, lineage, cutoff and retirement fences still apply.
#[tokio::test]
async fn turn_call_completed_uses_runtime_acceptance_and_keeps_scope_fences() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut alpha = tcp_client(addr).await;
    let mut beta = tcp_client(addr).await;
    let alpha_session = alpha.create_session("call-completion-alpha").await;
    let beta_session = beta.create_session("call-completion-beta").await;
    let alpha_session_id = SessionId::new(alpha_session.clone());
    let beta_session_id = SessionId::new(beta_session.clone());
    let alpha_scope = controller
        .session_scope(&alpha_session_id)
        .expect("alpha live scope");
    let beta_scope = controller
        .session_scope(&beta_session_id)
        .expect("beta live scope");
    let alpha_child_scope = alpha_scope.fork();
    let alpha_agent = AgentId::new(format!("agent-{alpha_session}"));
    let alpha_child_agent = AgentId::new(format!("subagent-{alpha_session}"));
    let beta_agent = AgentId::new(format!("agent-{beta_session}"));
    let alpha_turn = TurnId::new("turn-accepted-rewrite");
    let alpha_stop_turn = TurnId::new("turn-accepted-nonstream");
    let alpha_max_tokens_turn = TurnId::new("turn-accepted-max-tokens");
    let alpha_child_turn = TurnId::new("turn-child-accepted");
    let beta_turn = TurnId::new("turn-beta-accepted");

    macro_rules! publish_completed {
        ($at:expr, $event:expr) => {
            $at.event_bus()
                .publish(
                    &topics::LLM_RESPONSE_COMPLETED,
                    &$at,
                    "call_completion_test",
                    None,
                    $event,
                )
                .await
                .expect("publish llm response completed event")
        };
    }

    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: TurnId::new("turn-before-subscribe"),
            llm_call_id: Some(1),
            message: DialogMessage::assistant("before subscription", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain before subscription");
    let (alpha_subscribe, notifications) = alpha
        .subscribe_session_events(&alpha_session, &["turn.call.completed"])
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        alpha_subscribe["result"]["scope"],
        json!({ "session_id": alpha_session.clone() })
    );
    let (beta_subscribe, notifications) = beta
        .subscribe_session_events(&beta_session, &["turn.call.completed"])
        .await;
    assert!(notifications.is_empty());
    assert_eq!(
        beta_subscribe["result"]["scope"],
        json!({ "session_id": beta_session.clone() })
    );

    // Rejected pre-hook finish (Error), even rewritten to Stop and carrying text, has no ID.
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: TurnId::new("turn-rejected-rewritten-stop"),
            llm_call_id: None,
            message: DialogMessage::assistant("rejected provider output", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: TurnId::new("turn-rejected-error"),
            llm_call_id: None,
            message: DialogMessage::assistant("content filter failure", Vec::new(), 0),
            finish_reason: FinishReason::Error,
            usage: TokenUsage::default(),
        }
    );
    // Accepted pre-hook Stop rewritten to Error by a hook keeps its accepted call ID.
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: alpha_turn.clone(),
            llm_call_id: Some(7),
            message: DialogMessage::assistant("accepted despite hook rewrite", Vec::new(), 0),
            finish_reason: FinishReason::Error,
            usage: TokenUsage::default(),
        }
    );
    // Ordinary non-streaming success carries its ID with no preceding turn.chunk.
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: alpha_stop_turn.clone(),
            llm_call_id: Some(8),
            message: DialogMessage::assistant("ordinary nonstreaming success", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    // Accepted tool-free MaxTokens truncation keeps its call ID for daemon projection.
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: alpha_max_tokens_turn.clone(),
            llm_call_id: Some(15),
            message: DialogMessage::assistant("accepted truncated nonstreaming", Vec::new(), 0),
            finish_reason: FinishReason::MaxTokens,
            usage: TokenUsage::default(),
        }
    );
    publish_completed!(
        alpha_child_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_child_agent.clone(),
            turn_id: alpha_child_turn.clone(),
            llm_call_id: Some(9),
            message: DialogMessage::assistant("accepted child reply", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    publish_completed!(
        beta_scope,
        LlmResponseCompletedEvent {
            session_id: beta_session_id.clone(),
            agent_id: beta_agent.clone(),
            turn_id: beta_turn.clone(),
            llm_call_id: Some(10),
            message: DialogMessage::assistant("accepted beta reply", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    // Accepted events still require the exact live session scope and lineage.
    publish_completed!(
        scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: TurnId::new("turn-root-spoof"),
            llm_call_id: Some(11),
            message: DialogMessage::assistant("root spoof", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    publish_completed!(
        beta_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id.clone(),
            agent_id: alpha_agent.clone(),
            turn_id: TurnId::new("turn-cross-scope-spoof"),
            llm_call_id: Some(12),
            message: DialogMessage::assistant("cross-scope spoof", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: beta_session_id.clone(),
            agent_id: beta_agent.clone(),
            turn_id: TurnId::new("turn-wrong-target-spoof"),
            llm_call_id: Some(13),
            message: DialogMessage::assistant("wrong-target spoof", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );

    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain call completion events");
    let alpha_notifications = read_expected_notifications(&mut alpha, 4).await;
    let beta_notifications = read_expected_notifications(&mut beta, 1).await;
    let expected_alpha = [
        (alpha_agent.0.as_str(), alpha_turn.0.as_str(), 7),
        (alpha_agent.0.as_str(), alpha_stop_turn.0.as_str(), 8),
        (alpha_agent.0.as_str(), alpha_max_tokens_turn.0.as_str(), 15),
        (alpha_child_agent.0.as_str(), alpha_child_turn.0.as_str(), 9),
    ];
    for (notification, (agent_id, turn_id, call_id)) in
        alpha_notifications.iter().zip(expected_alpha)
    {
        assert_notification_header(notification, "turn.call.completed");
        let params = notification["params"]
            .as_object()
            .expect("call completion params object");
        assert_eq!(params.len(), 4);
        assert_eq!(params["session_id"].as_str(), Some(alpha_session.as_str()));
        assert_eq!(params["agent_id"].as_str(), Some(agent_id));
        assert_eq!(params["turn_id"].as_str(), Some(turn_id));
        assert_eq!(params["llm_call_id"].as_u64(), Some(call_id));
    }
    assert_notification_header(&beta_notifications[0], "turn.call.completed");
    let beta_params = beta_notifications[0]["params"]
        .as_object()
        .expect("beta call completion params object");
    assert_eq!(beta_params.len(), 4);
    assert_eq!(beta_params["session_id"].as_str(), Some(beta_session.as_str()));
    assert_eq!(beta_params["agent_id"].as_str(), Some(beta_agent.0.as_str()));
    assert_eq!(beta_params["turn_id"].as_str(), Some(beta_turn.0.as_str()));
    assert_eq!(beta_params["llm_call_id"].as_u64(), Some(10));
    assert_no_session_notifications(&extension, &scope, &mut alpha).await;
    assert_no_session_notifications(&extension, &scope, &mut beta).await;

    let close_id = alpha
        .send_request("session.close", json!({ "session_id": alpha_session.clone() }))
        .await;
    let (close, notifications) = alpha.read_until_response(close_id).await;
    assert_operation_envelope(&close);
    assert!(notifications.is_empty());
    assert_eq!(close["result"]["outcome"], json!({ "closed": true }));
    extension
        .quiesce(&scope, QuiescePhase::DrainObservers)
        .await
        .expect("drain close retirement");
    publish_completed!(
        alpha_scope,
        LlmResponseCompletedEvent {
            session_id: alpha_session_id,
            agent_id: alpha_agent,
            turn_id: TurnId::new("turn-post-close"),
            llm_call_id: Some(14),
            message: DialogMessage::assistant("post-close", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    );
    assert_no_session_notifications(&extension, &scope, &mut alpha).await;

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: DMN-API-03 / CMD-API-01 / AGT-API-09.
#[tokio::test]
async fn injection_command_completion_uses_selected_live_session_targets() {
    let config = api_test_config();
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(RpcInjectionCompletionCommand::new()))
        .expect("register injection completion fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register injection completion registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let session_a = client.create_session("injection-completion-a").await;
    let session_b = client.create_session("injection-completion-b").await;
    let target_a_root = InjectionTarget {
        session_id: SessionId::new(session_a.clone()),
        agent_id: AgentId::new(format!("{session_a}.agent-0")),
        execution_id: "exec-a-root-42".to_string(),
    };
    let target_a_child = InjectionTarget {
        session_id: SessionId::new(session_a.clone()),
        agent_id: AgentId::new(format!("{session_a}.agent-0.child-1")),
        execution_id: "exec-a-child-7".to_string(),
    };
    let target_b_root = InjectionTarget {
        session_id: SessionId::new(session_b.clone()),
        agent_id: AgentId::new(format!("{session_b}.agent-0")),
        execution_id: "exec-b-root-99".to_string(),
    };
    controller.set_injection_targets(vec![
        target_a_root.clone(),
        target_a_child.clone(),
        target_b_root.clone(),
    ]);

    let completion_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/inject to exec-", "session_id": session_a }),
        )
        .await;
    let (completion, notifications) = client.read_until_response(completion_id).await;
    assert!(notifications.is_empty());
    let candidates = completion["result"]["candidates"]
        .as_array()
        .expect("injection target completion candidates");
    let insertions: BTreeSet<_> = candidates
        .iter()
        .map(|candidate| candidate["insert_text"].as_str().expect("insert text"))
        .collect();
    assert_eq!(
        insertions,
        BTreeSet::from([
            target_a_root.execution_id.as_str(),
            target_a_child.execution_id.as_str()
        ])
    );
    let root_candidate = candidates
        .iter()
        .find(|candidate| candidate["insert_text"] == json!(target_a_root.execution_id))
        .expect("root target candidate");
    assert!(root_candidate["label"]
        .as_str()
        .is_some_and(|label| label.contains("root execution")));
    assert!(root_candidate["description"]
        .as_str()
        .is_some_and(|description| description.starts_with("agent ")));
    let child_candidate = candidates
        .iter()
        .find(|candidate| candidate["insert_text"] == json!(target_a_child.execution_id))
        .expect("child target candidate");
    assert!(child_candidate["label"]
        .as_str()
        .is_some_and(|label| label.contains("child execution")));

    let prefix_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/inject to exec-a-child", "session_id": session_a }),
        )
        .await;
    let (prefix_completion, notifications) = client.read_until_response(prefix_id).await;
    assert!(notifications.is_empty());
    let prefix_candidates = prefix_completion["result"]["candidates"]
        .as_array()
        .expect("prefix-filtered injection candidates");
    assert_eq!(prefix_candidates.len(), 1);
    assert_eq!(
        prefix_candidates[0]["insert_text"],
        json!(target_a_child.execution_id)
    );
    assert_eq!(
        controller.injection_target_queries(),
        vec![session_a.clone(), session_a.clone()]
    );

    let global_id = client
        .send_request("command.complete", json!({ "input": "/inject to " }))
        .await;
    let (global_completion, notifications) = client.read_until_response(global_id).await;
    assert!(notifications.is_empty());
    let global_candidates = global_completion["result"]["candidates"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(global_candidates.iter().all(|candidate| {
        candidate["insert_text"] != json!(target_a_root.execution_id)
            && candidate["insert_text"] != json!(target_a_child.execution_id)
            && candidate["insert_text"] != json!(target_b_root.execution_id)
    }));
    assert_eq!(
        controller.injection_target_queries(),
        vec![session_a.clone(), session_a.clone()]
    );

    let other_session_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/inject to ", "session_id": session_b }),
        )
        .await;
    let (other_completion, notifications) = client.read_until_response(other_session_id).await;
    assert!(notifications.is_empty());
    let other_candidates = other_completion["result"]["candidates"]
        .as_array()
        .expect("other-session injection candidates");
    assert_eq!(other_candidates.len(), 1);
    assert_eq!(
        other_candidates[0]["insert_text"],
        json!(target_b_root.execution_id)
    );
    assert_eq!(
        controller.injection_target_queries(),
        vec![session_a.clone(), session_a.clone(), session_b.clone()]
    );

    let stale_session = "missing-injection-session";
    let stale_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/inject to ", "session_id": stale_session }),
        )
        .await;
    let (stale_completion, notifications) = client.read_until_response(stale_id).await;
    assert!(notifications.is_empty());
    let stale_candidates = stale_completion["result"]["candidates"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(stale_candidates.is_empty());
    assert_eq!(
        controller.injection_target_queries(),
        vec![
            session_a.clone(),
            session_a.clone(),
            session_b.clone(),
            stale_session.to_string()
        ]
    );
    assert!(controller
        .session_scope(&SessionId::new(stale_session))
        .is_none());
    assert_eq!(controller.sessions().len(), 2);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

// Spec: CMD-API-01 / PROTO-API-08 / AGT-API-03.
struct RpcNewCompletionCommand {
    spec: CommandSpec,
}

impl RpcNewCompletionCommand {
    fn new() -> Self {
        Self {
            spec: CommandSpec {
                name: "/new".to_string(),
                aliases: Vec::new(),
                summary: "create a new session".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![CommandArgSpec {
                            name: "title".to_string(),
                            syntax_label: None,
                            kind: CommandArgKind::FreeTextRemainder,
                            cardinality: CommandArgCardinality::Optional,
                            candidate_source: None,
                            raw_syntax: None,
                        }],
                        options: vec![CommandOptionSpec {
                            name: "role".to_string(),
                            long: "role".to_string(),
                            short: Some('r'),
                            description: "Select the main role for the new session".to_string(),
                            arity: CommandOptionArity::Value {
                                kind: CommandArgKind::Token,
                                candidate_source: Some(CommandCandidateSource::Context {
                                    key: "session.roles".to_string(),
                                }),
                            },
                            repeatable: false,
                        }],
                        input_policy: None,
                    }],
                },
                input_policy: Default::default(),
            },
        }
    }
}

#[async_trait::async_trait]
impl SharedCommand for RpcNewCompletionCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        Ok(CommandOutput {
            content: String::new(),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}

#[tokio::test]
async fn command_complete_supplies_main_roles_context_independent_of_focus() {
    let config = DaemonConfig {
        transport: DaemonTransport::TcpLoopback { port: 0 },
        ..DaemonConfig::default()
    };
    let scope = Scope::new_root(document(&config));
    let controller = Arc::new(MockController::new(&scope));
    controller.set_main_roles(vec![
        AgentRoleInfo {
            name: "reviewer".to_string(),
            description: "Reviews changes".to_string(),
        },
        AgentRoleInfo {
            name: "planner".to_string(),
            description: "Plans the work".to_string(),
        },
    ]);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(RpcNewCompletionCommand::new()))
        .expect("register /new completion fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register /new completion registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let unfocused_id = client
        .send_request("command.complete", json!({ "input": "/new --role " }))
        .await;
    let (unfocused, notifications) = client.read_until_response(unfocused_id).await;
    assert!(notifications.is_empty());
    let unfocused_candidates = unfocused["result"]["candidates"]
        .as_array()
        .expect("role completion candidates without focus");
    let unfocused_insertions: BTreeSet<_> = unfocused_candidates
        .iter()
        .map(|candidate| candidate["insert_text"].as_str().expect("insert text"))
        .collect();
    assert_eq!(
        unfocused_insertions,
        BTreeSet::from(["planner", "reviewer"])
    );
    let reviewer = unfocused_candidates
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("reviewer"))
        .expect("reviewer role candidate");
    assert_eq!(reviewer["label"], json!("reviewer"));
    assert_eq!(reviewer["description"], json!("Reviews changes"));
    assert!(controller.injection_target_queries().is_empty());
    assert_eq!(controller.role_queries(), 1);

    let unrelated_id = client
        .send_request("command.complete", json!({ "input": "/help " }))
        .await;
    let (_unrelated, notifications) = client.read_until_response(unrelated_id).await;
    assert!(notifications.is_empty());
    assert_eq!(controller.role_queries(), 1);

    let session_id = client.create_session("role-completion-focus").await;
    let focused_id = client
        .send_request(
            "command.complete",
            json!({ "input": "/new -r ", "session_id": session_id }),
        )
        .await;
    let (focused, notifications) = client.read_until_response(focused_id).await;
    assert!(notifications.is_empty());
    let focused_candidates = focused["result"]["candidates"]
        .as_array()
        .expect("role completion candidates with focus");
    let focused_insertions: BTreeSet<_> = focused_candidates
        .iter()
        .map(|candidate| candidate["insert_text"].as_str().expect("insert text"))
        .collect();
    assert_eq!(
        focused_insertions,
        BTreeSet::from(["planner", "reviewer"])
    );
    let planner = focused_candidates
        .iter()
        .find(|candidate| candidate["insert_text"] == json!("planner"))
        .expect("planner role candidate");
    assert_eq!(planner["description"], json!("Plans the work"));
    assert_eq!(
        controller.injection_target_queries(),
        vec![session_id.clone()]
    );
    assert_eq!(controller.role_queries(), 2);

    scope.request_shutdown();
    finish_run(run_task).await.expect("graceful daemon shutdown");
}

#[tokio::test]
async fn status_role_projects_live_status_role_name_only() {
    let session_id = "role-status-session";
    let unroled_id = "unroled-status-session";
    let scope = Scope::new_root(root_document(json!({
        "frontend": { "top_status_bar": ["{role}"] }
    })));
    let session_scope = scope.fork();
    let unroled_scope = scope.fork();
    let mut meta = session_meta(session_id);
    meta.extra.insert(
        session_metadata_keys::SESSION_SETTINGS.to_string(),
        json!({ "agent_runtime.roles": { "name": "metadata-role" } }),
    );
    let unroled_meta = session_meta(unroled_id);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), false, false, Some(0)),
        None,
    );
    controller.add_live(
        unroled_meta.clone(),
        api_live_status(&unroled_meta, unroled_scope.id(), false, false, Some(0)),
        None,
    );
    controller.set_live_role(session_id, Some("reviewer"));
    controller.set_live_role(unroled_id, None);
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    register_standard_status_providers(&scope);

    let role = crate::status_api::read(
        &scope,
        crate::status_api::Bar::Top,
        &SessionId::new(session_id),
    )
    .await
    .expect("read role status bar");
    assert_eq!(role["template"], json!(["{role}"]));
    assert_eq!(role["values"], json!({ "role": "reviewer" }));

    let unroled = crate::status_api::read(
        &scope,
        crate::status_api::Bar::Top,
        &SessionId::new(unroled_id),
    )
    .await
    .expect("read unroled status bar");
    assert_eq!(unroled["values"], json!({ "role": "" }));
    assert_eq!(
        controller.calls().live_status_calls,
        vec![
            (session_id.to_string(), false),
            (unroled_id.to_string(), false)
        ]
    );
}

struct FrontendContextRuntime {
    root: rcode_core::ScopeId,
    bound: Mutex<Vec<rcode_core::ScopeId>>,
}

#[async_trait::async_trait]
impl rcode_protocol::ContextRuntime for FrontendContextRuntime {
    fn bind_frontend(&self, authority: &Scope, request: &Scope) -> CoreResult<()> {
        assert_eq!(authority.id(), self.root);
        assert_ne!(request.id(), self.root);
        lock_or_recover(&self.bound).push(request.id());
        Ok(())
    }

    async fn open(
        &self,
        _scope: &Scope,
        _session_id: &SessionId,
        _agent_id: &AgentId,
    ) -> CoreResult<Box<dyn rcode_protocol::ContextExecution>> {
        Err(CoreError::Cancelled)
    }

    async fn status(
        &self,
        scope: &Scope,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> CoreResult<rcode_protocol::ContextStatus> {
        assert!(lock_or_recover(&self.bound).contains(&scope.id()));
        assert_eq!(agent_id.0, format!("{}.agent-0", session_id.0));
        Ok(rcode_protocol::ContextStatus {
            observation: Some(rcode_protocol::ContextObservation {
                model: rcode_protocol::ModelSpec {
                    provider: "provider".into(),
                    model: "model".into(),
                    thinking_level: None,
                },
                input_tokens: Some(20),
                output_tokens: Some(5),
                context_window: Some(100),
            }),
            used_tokens: Some(25),
            input_budget: Some(85),
        })
    }
}

#[tokio::test]
async fn status_get_binds_actual_request_scope_for_context_ctx_acc_01() {
    let config = api_test_config();
    let scope = Scope::new_root(api_test_document(&config, json!({
        "top_status_bar": ["{context_used_tokens}"]
    })));
    let session = SessionId::new("context-session");
    let session_scope = scope.fork();
    let meta = session_meta(&session.0);
    let controller = Arc::new(ApiTestController::new(scope.id(), Vec::new()));
    controller.add_live(
        meta.clone(),
        api_live_status(&meta, session_scope.id(), true, true, None),
        None,
    );
    scope.register_service::<dyn SessionController>(controller.clone()).unwrap();
    register_standard_status_providers(&scope);
    let runtime = Arc::new(FrontendContextRuntime {
        root: scope.id(),
        bound: Mutex::new(Vec::new()),
    });
    scope.register_service::<dyn rcode_protocol::ContextRuntime>(runtime.clone()).unwrap();
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;
    let id = client.send_request("status.top.get", json!({"session_id": session.0})).await;
    let (response, _) = client.read_until_response(id).await;
    assert_eq!(
        response["result"]["values"],
        json!({ "context_used_tokens": "25" })
    );
    assert_eq!(lock_or_recover(&runtime.bound).len(), 1);
    let calls = controller.calls();
    assert!(calls.paths_calls.is_empty());
    assert_eq!(
        calls.live_status_calls,
        vec![
            (session.0.clone(), false),
            (session.0.clone(), false)
        ]
    );
    assert!(calls.summary_calls.is_empty());
    assert_eq!(calls.active_list_calls, 0);
    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon shutdown");
}

// Spec: MCP-ACC-10 / DMN-API-03.
#[tokio::test]
async fn mcp_tool_approval_rpc_preserves_safe_fields_and_single_use_rules() {
    let scope = Scope::new_root(document(&api_test_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let broker = Arc::new(ApprovalBroker::new());
    scope.register_service::<ApprovalBroker>(broker.clone()).expect("register broker");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let (mut owner, owner_task) = injected_stdio_client(&extension, &scope).await;
    let (mut foreign, foreign_task) = injected_stdio_client(&extension, &scope).await;

    let create = owner.send_request("session.create", json!({})).await;
    let (created, _) = owner.read_until_response(create).await;
    let session = created["result"]["outcome"]["meta"]["session_id"].as_str().unwrap().to_owned();
    let subscribe = owner.send_request("approval.subscribe", json!({"session_id":session})).await;
    assert!(owner.read_until_response(subscribe).await.0.get("result").is_some());

    let reference = "mcp://tools/0123456789abcdef0123456789abcdef";
    let mcp_operation = || ApprovalOperation::McpTool {
        server_id: "files".to_string(),
        tool_name: "search".to_string(),
        reference: reference.to_string(),
        binding_version: 17,
    };
    let decision = broker.request(
        SessionId::new(&session), AgentId::new("child"), TurnId::new("turn"),
        "mcp-call-1".into(), "run remote search", mcp_operation(),
    );
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let item = &listed["result"][0];
    assert_eq!(item["operation"], json!({
        "type": "mcp_tool",
        "server_id": "files",
        "tool_name": "search",
        "reference": reference,
        "binding_version": 17,
    }));
    assert!(item.get("preview").is_none());
    assert!(item.get("preview_paged").is_none());
    let request_id = item["request_id"].as_str().unwrap().to_owned();

    let preview_id = owner.send_request(
        "approval.preview.read",
        json!({"session_id":session,"request_id":request_id}),
    ).await;
    let (preview_response, _) = owner.read_until_response(preview_id).await;
    assert!(preview_response.get("result").is_none());
    assert!(preview_response.get("error").is_some());

    let foreign_reply = foreign.send_request(
        "approval.respond",
        json!({"request_id":request_id,"allow":true}),
    ).await;
    assert!(foreign.read_until_response(foreign_reply).await.0.get("error").is_some());
    let allow = owner.send_request(
        "approval.respond",
        json!({"request_id":request_id,"allow":true}),
    ).await;
    assert_eq!(owner.read_until_response(allow).await.0["result"], json!({}));
    assert_eq!(decision.await, ApprovalDecision::Allow);
    let stale = owner.send_request(
        "approval.respond",
        json!({"request_id":request_id,"allow":true}),
    ).await;
    assert!(owner.read_until_response(stale).await.0.get("error").is_some());

    let denied = broker.request(
        SessionId::new(&session), AgentId::new("child"), TurnId::new("turn"),
        "mcp-call-2".into(), "run remote search again", mcp_operation(),
    );
    let list = owner.send_request("approval.list", json!({"session_id":session})).await;
    let (listed, _) = owner.read_until_response(list).await;
    let second_id = listed["result"][0]["request_id"].as_str().unwrap().to_owned();
    let invalid_advice = owner.send_request(
        "approval.respond",
        json!({"request_id":second_id,"allow":true,"what_to_do_instead":"no"}),
    ).await;
    assert!(owner.read_until_response(invalid_advice).await.0.get("error").is_some());
    let deny = owner.send_request(
        "approval.respond",
        json!({"request_id":second_id,"allow":false,"what_to_do_instead":"Use read-only inspection"}),
    ).await;
    assert_eq!(owner.read_until_response(deny).await.0["result"], json!({}));
    assert_eq!(denied.await, ApprovalDecision::Deny(Some("Use read-only inspection".to_string())));

    drop(owner);
    drop(foreign);
    scope.request_shutdown();
    finish_run(owner_task).await.expect("owner connection shutdown");
    finish_run(foreign_task).await.expect("foreign connection shutdown");
}

struct McpAuthorityFixtureCommand {
    spec: CommandSpec,
    operation_ids: Arc<Mutex<Vec<String>>>,
}

impl McpAuthorityFixtureCommand {
    fn new(operation_ids: Arc<Mutex<Vec<String>>>) -> Self {
        let alternatives = ["enable", "disable"]
            .into_iter()
            .map(|verb| CommandAlternative {
                arguments: vec![
                    CommandArgSpec {
                        name: "action".to_string(),
                        syntax_label: None,
                        kind: CommandArgKind::Literal {
                            value: verb.to_string(),
                            description: format!("{verb} an MCP server"),
                        },
                        cardinality: CommandArgCardinality::Required,
                        candidate_source: None,
                        raw_syntax: None,
                    },
                    CommandArgSpec {
                        name: "id".to_string(),
                        syntax_label: None,
                        kind: CommandArgKind::Token,
                        cardinality: CommandArgCardinality::Required,
                        candidate_source: None,
                        raw_syntax: None,
                    },
                ],
                options: Vec::new(),
                input_policy: None,
            })
            .collect();
        Self {
            spec: CommandSpec {
                name: "/mcp".to_string(),
                aliases: Vec::new(),
                summary: "Manage MCP server enablement".to_string(),
                grammar: CommandGrammar { alternatives },
                input_policy: Default::default(),
            },
            operation_ids,
        }
    }
}

#[async_trait::async_trait]
impl SharedCommand for McpAuthorityFixtureCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Action
    }

    fn feedback(&self) -> rcode_protocol::CommandFeedback {
        rcode_protocol::CommandFeedback::OperationMessage
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = operation.expect("Action /mcp receives an operation context");
        assert!(context.extra.is_empty(), "client extra fields never enter CommandContext");
        let operation_id = operation.operation_id().clone();
        lock_or_recover(&self.operation_ids).push(operation_id.as_str().to_string());
        rcode_protocol::OperationMessage {
            operation_id: Some(operation_id),
            kind: rcode_protocol::operation_message_kinds::CONFIG_SET,
            source: operation.source(),
            status: ActivityStatus::Succeeded,
            content: "MCP state change committed".to_string(),
        }
        .publish(scope)
        .await?;
        complete_mock_operation(scope, operation, "mcp.enable", ActivityStatus::Succeeded, None).await?;
        Ok(CommandOutput {
            content: "mcp receipt".to_string(),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}

// Spec: DMN-ACC-24 / MCP-API-06.
#[tokio::test]
async fn mcp_command_execute_uses_only_registered_shared_handler_without_fallback() {
    let scope = Scope::new_root(document(&api_test_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope.register_service::<dyn SessionController>(controller).expect("register controller");
    let registry = Arc::new(CommandRegistry::new());
    scope.register_service::<CommandRegistry>(registry.clone()).expect("register empty command registry");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut tcp = tcp_client(addr).await;
    let (mut injected, injected_task) = injected_stdio_client(&extension, &scope).await;

    let missing_id = tcp.send_request("command.execute", json!({"input":"/mcp enable alpha"})).await;
    let (missing, missing_notes) = tcp.read_until_response(missing_id).await;
    assert_eq!(missing["error"]["code"], json!(-32000));
    assert!(missing.get("result").is_none());
    assert!(missing["error"].get("data").and_then(|data| data.get("operation_id")).is_none());
    assert!(missing_notes.iter().all(|note| note["method"] != "operation.message" && note["method"] != "activity.completed"));

    let calls = Arc::new(Mutex::new(Vec::new()));
    registry.register(Arc::new(McpAuthorityFixtureCommand::new(calls.clone())))
        .expect("register /mcp fixture command");

    let enable_id = tcp.send_request("command.execute", json!({"input":"/mcp enable alpha"})).await;
    let (enabled, _) = tcp.read_until_response(enable_id).await;
    assert_eq!(enabled["result"]["outcome"]["content"], json!("mcp receipt"));
    assert_eq!(enabled["result"]["outcome"]["is_error"], json!(false));
    let first_operation_id = enabled["result"]["operation_id"].as_str().unwrap().to_string();

    let disable_id = injected.send_request("command.execute", json!({"input":"/mcp disable alpha"})).await;
    let (disabled, _) = injected.read_until_response(disable_id).await;
    assert_eq!(disabled["result"]["outcome"]["content"], json!("mcp receipt"));
    let second_operation_id = disabled["result"]["operation_id"].as_str().unwrap().to_string();
    assert_ne!(first_operation_id, second_operation_id);
    assert_eq!(lock_or_recover(&calls).as_slice(), &[first_operation_id, second_operation_id]);

    let forged_id = injected.send_request(
        "command.execute",
        json!({"input":"/mcp enable beta","source_id":"forged","operation_id":"forged"}),
    ).await;
    let (forged, _) = injected.read_until_response(forged_id).await;
    assert_fixed_error(&forged, -32602, "Invalid params");
    assert_eq!(lock_or_recover(&calls).len(), 2);

    drop(tcp);
    drop(injected);
    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon run shutdown");
    finish_run(injected_task).await.expect("injected connection shutdown");
}

// --- W03: DMN-API-03 /trust command surface and direct creation trust summaries ---

struct TrustFixtureCommand {
    spec: CommandSpec,
    calls: Arc<Mutex<Vec<(String, bool)>>>,
}

impl TrustFixtureCommand {
    fn new(calls: Arc<Mutex<Vec<(String, bool)>>>) -> Self {
        let permission_arg = || CommandArgSpec {
            name: "permission".to_string(),
            syntax_label: None,
            kind: CommandArgKind::Token,
            cardinality: CommandArgCardinality::Required,
            candidate_source: Some(CommandCandidateSource::Context {
                key: "workspace_trust.permissions".to_string(),
            }),
            raw_syntax: None,
        };
        let directory_arg = || CommandArgSpec {
            name: "directory".to_string(),
            syntax_label: None,
            kind: CommandArgKind::Token,
            cardinality: CommandArgCardinality::Optional,
            candidate_source: None,
            raw_syntax: None,
        };
        let literal = |value: &str| CommandArgSpec {
            name: value.to_string(),
            syntax_label: None,
            kind: CommandArgKind::Literal {
                value: value.to_string(),
                description: format!("{value} workspace permissions"),
            },
            cardinality: CommandArgCardinality::Required,
            candidate_source: None,
            raw_syntax: None,
        };
        Self {
            spec: CommandSpec {
                name: "/trust".to_string(),
                aliases: Vec::new(),
                summary: "Manage workspace trust permissions".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![
                        CommandAlternative {
                            arguments: vec![literal("list")],
                            options: Vec::new(),
                            input_policy: None,
                        },
                        CommandAlternative {
                            arguments: vec![literal("grant"), permission_arg(), directory_arg()],
                            options: Vec::new(),
                            input_policy: None,
                        },
                        CommandAlternative {
                            arguments: vec![literal("revoke"), permission_arg(), directory_arg()],
                            options: Vec::new(),
                            input_policy: None,
                        },
                    ],
                },
                input_policy: Default::default(),
            },
            calls,
        }
    }
}

#[async_trait::async_trait]
impl SharedCommand for TrustFixtureCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if invocation
            .arguments
            .first()
            .is_some_and(|argument| argument.value == "list")
        {
            CommandKind::Query
        } else {
            CommandKind::Action
        }
    }

    fn feedback(&self) -> rcode_protocol::CommandFeedback {
        rcode_protocol::CommandFeedback::Direct
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        assert!(context.extra.is_empty(), "client extra never reaches /trust");
        let verb = invocation.arguments[0].value.clone();
        let is_query = verb == "list";
        lock_or_recover(&self.calls).push((verb.clone(), is_query));
        if let Some(operation) = operation {
            complete_mock_operation(
                scope,
                operation,
                "workspace_trust.trust",
                ActivityStatus::Succeeded,
                context.session_id.clone(),
            )
            .await?;
        }
        Ok(CommandOutput {
            content: format!("trust {verb} summary"),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}

struct StaticTrustGate {
    permissions: BTreeSet<String>,
}

impl rcode_workspace_trust_contract::WorkspaceTrustGate for StaticTrustGate {
    fn snapshot(
        &self,
        _w: &std::path::Path,
    ) -> rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
        rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: self.permissions.clone(),
        }
    }

    fn load<'a>(
        &'a self,
        _w: &'a std::path::Path,
    ) -> rcode_workspace_trust_contract::WorkspaceTrustFuture<
        'a,
        rcode_workspace_trust_contract::WorkspaceTrustSnapshot,
    > {
        Box::pin(async move {
            Ok(rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
                generation: 1,
                permission_version: 1,
                permissions: self.permissions.clone(),
            })
        })
    }
}

#[tokio::test]
async fn trust_summaries_are_inline_direct_only_and_never_broadcast() {
    let scope = Scope::new_root(document(&api_test_config()));
    let controller = Arc::new(MockController::new(&scope));
    *lock_or_recover(&controller.create_trust_summary) = "instructions, config.local".to_string();
    scope
        .register_service::<dyn SessionController>(controller.clone())
        .expect("register session controller");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let create_id = client
        .send_request("session.create", json!({ "title": "trust-create" }))
        .await;
    let (created, notes) = client.read_until_response(create_id).await;
    assert!(notes
        .iter()
        .all(|note| note["method"] != json!("frontend.presentation")));
    assert_eq!(
        created["result"]["outcome"]["workspace_trust_summary"],
        json!("instructions, config.local")
    );
    assert!(created["result"]["outcome"]["meta"]
        .get("workspace_trust_summary")
        .is_none());
    let session_id = created["result"]["outcome"]["meta"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    for note in &notes {
        if note["method"] == json!("session.created") {
            let payload = note["params"].get("payload").unwrap_or(&note["params"]);
            assert!(payload.get("workspace_trust_summary").is_none());
            assert!(payload["meta"].get("workspace_trust_summary").is_none());
        }
    }

    let list_id = client.send_request("session.list", json!({})).await;
    let (list, _) = client.read_until_response(list_id).await;
    assert!(list["result"][0].get("workspace_trust_summary").is_none());
    let attach_id = client
        .send_request("session.attach", json!({ "session_id": session_id }))
        .await;
    let (attached, _) = client.read_until_response(attach_id).await;
    assert!(attached["result"]["outcome"]
        .get("workspace_trust_summary")
        .is_none());

    client
        .subscribe_session_events(&session_id, &["session.turn.completed"])
        .await;
    *lock_or_recover(&controller.submit_trust_summary) =
        Some("[workspace] Trust: instructions · Manage with /trust".to_string());
    let (turn, mut turn_notes) = client.submit_turn(&session_id, "hello").await;
    assert_eq!(
        turn["result"]["outcome"]["turn"]["session_id"],
        json!(session_id)
    );
    assert_eq!(
        turn["result"]["outcome"]["workspace_trust_summary"],
        json!("[workspace] Trust: instructions · Manage with /trust")
    );
    assert!(turn["result"]["outcome"]["turn"]
        .get("workspace_trust_summary")
        .is_none());
    for _ in 0..16 {
        if turn_notes
            .iter()
            .any(|note| note["method"] == json!("session.turn.completed"))
        {
            break;
        }
        let frame = tokio::time::timeout(Duration::from_secs(5), client.read_next_frame())
            .await
            .expect("session.turn.completed notification timeout");
        turn_notes.push(frame);
    }
    assert!(turn_notes
        .iter()
        .all(|note| note["method"] != json!("frontend.presentation")));
    let completed_notes: Vec<_> = turn_notes
        .iter()
        .filter(|note| note["method"] == json!("session.turn.completed"))
        .collect();
    assert!(!completed_notes.is_empty());
    for note in completed_notes {
        assert!(note["params"].get("workspace_trust_summary").is_none());
        if let Some(payload) = note["params"].get("payload") {
            assert!(payload.get("workspace_trust_summary").is_none());
        }
    }

    *lock_or_recover(&controller.submit_trust_summary) = None;
    let (existing_turn, _) = client.submit_turn(&session_id, "again").await;
    assert!(existing_turn["result"]["outcome"]
        .get("workspace_trust_summary")
        .is_none());
    assert!(existing_turn["result"]["outcome"]["turn"]["status"].is_string());

    let (retry, _) = client.retry_turn(&session_id).await;
    assert_eq!(retry["result"]["outcome"]["status"], json!("completed"));
    assert!(retry["result"]["outcome"].get("turn").is_none());
    assert!(retry["result"]["outcome"]
        .get("workspace_trust_summary")
        .is_none());

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon run shutdown");
}

#[tokio::test]
async fn trust_command_uses_shared_registry_dispatch_and_completion_only() {
    use rcode_workspace_trust_contract::{
        permission_suggestions, PermissionCommandAction, WorkspaceTrustGate,
    };
    let scope = Scope::new_root(document(&api_test_config()));
    let controller = Arc::new(MockController::new(&scope));
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register session controller");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(TrustFixtureCommand::new(calls.clone())))
        .expect("register /trust fixture");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("register command registry");
    let granted: BTreeSet<String> = ["instructions".to_string(), "config.local".to_string()]
        .into_iter()
        .collect();
    scope
        .register_service::<dyn WorkspaceTrustGate>(Arc::new(StaticTrustGate {
            permissions: granted.clone(),
        }))
        .expect("register workspace trust gate");
    let extension = Arc::new(FrontendDaemonExtension::new());
    initialize_daemon(&extension, &scope).await;
    let addr = tcp_endpoint(extension.as_ref());
    let run_task = spawn_run(&extension, &scope);
    let mut client = tcp_client(addr).await;

    let list_id = client.send_request("command.list", json!({})).await;
    let (commands, _) = client.read_until_response(list_id).await;
    assert!(commands["result"]
        .as_array()
        .unwrap()
        .iter()
        .any(|spec| spec["name"] == json!("/trust")));

    let raw_rpc_id = client
        .send_request("trust.list", json!({}))
        .await;
    let (raw_rpc, _) = client.read_until_response(raw_rpc_id).await;
    assert_fixed_error(&raw_rpc, -32601, "Method not found");

    let nonexistent_dir = "/nonexistent-trust-dir-for-zero-io";
    let create_id = client
        .send_request("session.create", json!({ "directory": nonexistent_dir }))
        .await;
    let (created, _) = client.read_until_response(create_id).await;
    let session_id = created["result"]["outcome"]["meta"]["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    let query_id = client
        .send_request("command.execute", json!({ "input": "/trust list" }))
        .await;
    let (query, query_notes) = client.read_until_response(query_id).await;
    assert_eq!(query["result"]["content"], json!("trust list summary"));
    assert!(query["result"].get("operation_id").is_none());
    assert!(query["result"].get("outcome").is_none());
    assert!(query_notes
        .iter()
        .all(|note| note["method"] != json!("operation.message")));

    let action_id = client
        .send_request(
            "command.execute",
            json!({ "input": "/trust grant \"instructions.*\"", "session_id": session_id }),
        )
        .await;
    let (action, action_notes) = client.read_until_response(action_id).await;
    assert_eq!(
        action["result"]["outcome"]["content"],
        json!("trust grant summary")
    );
    assert!(action["result"]["outcome"]
        .get("workspace_trust_summary")
        .is_none());
    assert!(action_notes
        .iter()
        .all(|note| note["method"] != json!("operation.message")));
    assert_eq!(
        lock_or_recover(&calls).as_slice(),
        &[("list".to_string(), true), ("grant".to_string(), false)]
    );

    let forged_id = client
        .send_request(
            "command.execute",
            json!({ "input": "/trust revoke instructions", "source_id": "forged" }),
        )
        .await;
    let (forged, _) = client.read_until_response(forged_id).await;
    assert_fixed_error(&forged, -32602, "Invalid params");

    for (draft, action, expected_granted) in [
        ("/trust grant ", PermissionCommandAction::Grant, granted.clone()),
        ("/trust revoke ", PermissionCommandAction::Revoke, granted.clone()),
        (
            "/trust revoke ",
            PermissionCommandAction::Revoke,
            BTreeSet::new(),
        ),
    ] {
        let with_session = action != PermissionCommandAction::Revoke
            || !expected_granted.is_empty();
        let mut params = json!({ "input": draft });
        if with_session {
            params["session_id"] = json!(session_id);
        }
        let complete_id = client.send_request("command.complete", params).await;
        let (completed, notes) = client.read_until_response(complete_id).await;
        assert!(notes.is_empty());
        let candidates = completed["result"]["candidates"]
            .as_array()
            .expect("trust completion candidates");
        let values: BTreeSet<&str> = candidates
            .iter()
            .map(|candidate| candidate["insert_text"].as_str().unwrap())
            .collect();
        let expected = permission_suggestions(action, &expected_granted);
        let expected_values: BTreeSet<&str> = expected
            .iter()
            .map(|suggestion| suggestion.value.as_str())
            .collect();
        assert_eq!(values, expected_values, "draft {draft}");
        for suggestion in &expected {
            let candidate = candidates
                .iter()
                .find(|candidate| candidate["insert_text"] == json!(suggestion.value.as_str()))
                .unwrap();
            assert_eq!(candidate["label"], json!(suggestion.label.as_str()));
            assert_eq!(
                candidate["description"],
                json!(suggestion.description.as_str())
            );
        }
    }

    let list_complete_id = client
        .send_request("command.complete", json!({ "input": "/trust list " }))
        .await;
    let (list_completed, _) = client.read_until_response(list_complete_id).await;
    let list_values: Vec<&str> = list_completed["result"]["candidates"]
        .as_array()
        .map(|candidates| {
            candidates
                .iter()
                .filter_map(|candidate| candidate["insert_text"].as_str())
                .collect()
        })
        .unwrap_or_default();
    assert!(!list_values.contains(&"instructions"));
    assert!(!list_values.contains(&"config.local"));

    scope.request_shutdown();
    finish_run(run_task).await.expect("daemon run shutdown");
}
