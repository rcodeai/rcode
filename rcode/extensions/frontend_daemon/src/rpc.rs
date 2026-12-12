//! Framed JSON-RPC 2.0 / NDJSON request handling and per-connection event routing.
//!
//! Requests are bridged exclusively through typed `Services` and `EventBus` topics. Streaming
//! notifications are routed per session and completion responses are emitted by the same
//! connection-scoped forwarder, so a client sees its own deltas before its final
//! `TurnCompletedEvent` and never observes another session's events (`DMN-API-03`,
//! `DMN-API-04`, `DMN-EXC-04`, `DMN-ACC-01`, `DMN-ACC-08`).

use crate::codec::{read_frame, FrameRead};
use crate::{
    lock_or_recover, next_turn_id, AdmittedWork, DaemonInner, MonotonicClock, EXTENSION_NAME,
    SOURCE_FRONTEND,
};
use crate::status_api::{self, Bar};
use crate::transport::ConnectionOrigin;
use rcode_core::{
    ConfigReloadedEvent, ConfigReloader, CoreError, CoreResult, DeliveryMode, EventBus,
    EventEnvelope, EventReceiver, EventTopic, Scope, ScopeFilter, ScopeId, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{
    complete_input, topics, AgentMetrics, CommandContext, CommandRegistry, CommandSpec,
    CompletionSession, LlmResponseChunkEvent, MetricsReader, ModelSpec, SessionClosedEvent,
    LlmResponseCompletedEvent,
    SessionController, SessionCreatedEvent, SessionId, SessionMetadataUpdatedEvent, SessionStore,
    StatusBarRegistry, StatusBarUpdatedEvent, SubagentCompletedEvent, SubagentSpawnedEvent,
    ToolCallCompletedEvent, ToolCallStartedEvent, ToolOutputChunkEvent, TurnCompletedEvent, TurnId,
    TurnStartedEvent, TurnSubmittedEvent,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::{timeout, timeout_at, Duration, Instant};

const JSONRPC_VERSION: &str = "2.0";
const WRITE_QUEUE_CAPACITY: usize = 256;
const SESSION_CONTROL_CAPACITY: usize = 16;
const CREATE_WINDOW_CAPACITY: usize = 16;
const STATUS_WATCH_CAPACITY: usize = 64;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_TURN_METRICS_PAGE_BYTES: usize = 128 * 1024;
const MAX_TURN_STATUS_RESPONSE_BYTES: usize = 128 * 1024;

struct SessionSubscriptionFence;

const SESSION_SUBSCRIPTION_FENCE: EventTopic<SessionSubscriptionFence> = EventTopic::new(
    "rcode.frontend_daemon.internal.session_subscription_fence",
    DeliveryMode::Broadcast,
);

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const INTERNAL_ERROR: i64 = -32603;
const SERVER_ERROR: i64 = -32000;
const CONNECTION_CLOSED: i64 = -32002;
const RATE_LIMITED: i64 = -32029;

/// One message on a connection's ordered outbound queue.
///
/// `Flush` carries an acknowledgement used by the graceful `DrainProducers` phase to prove the
/// already-admitted responses reached the socket (`DMN-API-05`).
enum Outbound {
    Frame(Vec<u8>),
    Flush(oneshot::Sender<()>),
}

/// One deferred `turn.submit` response and the producer slot held until it is enqueued.
///
/// The permit keeps `DrainProducers` waiting for the forwarder-emitted completion response,
/// not merely for the handler that published `session.turn.submitted` (`DMN-API-05`).
struct PendingTurn {
    request_id: Value,
    _work: AdmittedWork,
}

/// Serves one NDJSON client over any `AsyncRead`/`AsyncWrite` pair.
///
/// `setup_work` is the ingress permit acquired when this connection was admitted; it is held
/// until route setup finishes so `DrainProducers` can never return mid-setup (`DMN-API-05`).
pub(crate) async fn serve_connection<R, W>(
    inner: Arc<DaemonInner>,
    scope: Scope,
    reader: R,
    writer: W,
    setup_work: AdmittedWork,
    origin: ConnectionOrigin,
) -> CoreResult<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let ingress = inner.ingress();
    // Spec: DMN-API-05. If `StopIngress` lands between admission and setup, this connection is
    // never subscribed, measured, or read; its setup permit is released before it waits for
    // teardown so it cannot hold checkpoint preparation open.
    if ingress.is_closed() {
        // Release the producer-drain slot immediately: this connection has no setup to drain
        // and must not hold checkpoint preparation open while it waits for teardown.
        drop(setup_work);
        scope.cancellation().cancelled().await;
        return Ok(());
    }
    // Subscriptions must exist before the first frame is read so no event of the first turn can
    // race the forwarder setup.
    let subscriptions = ConnectionSubscriptions::subscribe(scope.event_bus())?;
    let (tx, rx) = mpsc::channel::<Outbound>(WRITE_QUEUE_CAPACITY);
    let (session_control_tx, session_control_rx) = mpsc::channel(SESSION_CONTROL_CAPACITY);
    let mut writer_task = tokio::spawn(write_loop(writer, rx));
    let state = Arc::new(ConnectionState::new(tx.clone(), session_control_tx));
    // Register before reading any frame so the graceful drain phases can reach this
    // connection's writer and event forwarder (`DMN-API-05`).
    inner.register_connection(&state);
    let mut forwarder = tokio::spawn(forward_events(
        Arc::clone(&state),
        subscriptions,
        session_control_rx,
        scope.clone(),
    ));

    let clock: Arc<dyn MonotonicClock> = inner.clock();
    // Spec: DMN-API-04. A connection installs its initial full bucket inside the same
    // `ConfigStore::admit` gate that linearizes every later debit against commits.
    let bucket = scope
        .config_store()
        .admit(|snapshot| -> CoreResult<Arc<Mutex<crate::TokenBucket>>> {
            let context = inner.config_context();
            let config = crate::config_from_snapshot(snapshot, context.as_ref())?;
            let bucket = Arc::new(Mutex::new(crate::TokenBucket::new(
                clock.now(),
                config.max_request_burst,
            )));
            inner.register_bucket(&bucket);
            Ok(bucket)
        })??;
    // Route setup is complete; later units of work are individual admitted frames.
    drop(setup_work);
    let mut reader = BufReader::new(reader);
    let mut handlers = JoinSet::new();
    loop {
        // Reap finished request tasks so a long-lived connection does not retain their results.
        while let Some(joined) = handlers.try_join_next() {
            if let Err(error) = joined {
                tracing::warn!(%error, "daemon request handler failed");
            }
        }
        if ingress.is_closed() {
            // Spec: DMN-API-05 StopIngress. The latch is durable: never read or dispatch
            // another frame, but keep the connection (and its admitted handlers, forwarder, and
            // writer) alive so `DrainProducers` can flush responses. Teardown stays with
            // `run`/`shutdown` after checkpoint completion or forced cancellation.
            if handlers.is_empty() {
                scope.cancellation().cancelled().await;
                break;
            }
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => break,
                joined = handlers.join_next() => {
                    if let Some(Err(error)) = joined {
                        tracing::warn!(%error, "daemon request handler failed");
                    }
                }
            }
            continue;
        }
        let max_frame_bytes = inner.config().max_frame_bytes;
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            _ = ingress.wait_closed() => continue,
            frame = read_frame(&mut reader, max_frame_bytes) => match frame {
                Ok(FrameRead::Eof) => break,
                Ok(FrameRead::Oversized) => {
                    // The oversized line was read before the latch; admit it as one unit of
                    // work so its error response is flushed during `DrainProducers`.
                    let Some(work) = ingress.try_admit() else {
                        continue;
                    };
                    let error = RpcError::frame_too_large(max_frame_bytes);
                    if !send_error_frame(&tx, Value::Null, &error, &scope).await {
                        break;
                    }
                    drop(work);
                }
                Ok(FrameRead::Line(line)) => {
                    if line.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    // Spec: DMN-API-05. A frame read before the latch is dispatched only if it
                    // is admitted before the latch installs; a frame read but not yet admitted
                    // is dropped without a response.
                    let Some(work) = ingress.try_admit() else {
                        continue;
                    };
                    match parse_request(&line) {
                        Ok(request) => {
                            // Spec: DMN-API-04, DMN-ACC-08. Reading the limit and charging the
                            // token both run inside `ConfigStore::admit` over the effective
                            // snapshot, so an idle-period commit is accounted for by the
                            // observer boundary and no debit straddles a commit.
                            let admission =
                                scope.config_store().admit(|snapshot| -> CoreResult<bool> {
                                    let context = inner.config_context();
                                    let config = crate::config_from_snapshot(snapshot, context.as_ref())?;
                                    let now = clock.now();
                                    let mut state = lock_or_recover(bucket.as_ref());
                                    Ok(state.debit(
                                        now,
                                        config.max_requests_per_second,
                                        config.max_request_burst,
                                    ))
                                });
                            let admitted = match admission {
                                Ok(Ok(admitted)) => admitted,
                                Ok(Err(error)) | Err(error) => {
                                    let error = RpcError::from(error);
                                    if let Some(id) = request.id.as_ref() {
                                        if !send_error_frame(&tx, id.clone(), &error, &scope)
                                            .await
                                        {
                                            break;
                                        }
                                    }
                                    continue;
                                }
                            };
                            if !admitted {
                                if let Some(id) = request.id.as_ref() {
                                    let error = RpcError::rate_limited();
                                    if !send_error_frame(&tx, id.clone(), &error, &scope).await {
                                        break;
                                    }
                                }
                                // Over-budget notifications are dropped without a response.
                                continue;
                            }
                            let request_scope = scope.fork();
                            let offload_notification = request.id.is_none()
                                && requires_async_local_status(&request.method);
                            if request.id.is_none() && !offload_notification {
                                // Existing notifications are completed before the next frame is
                                // read, preserving their deterministic side-effect ordering.
                                tokio::select! {
                                    biased;
                                    _ = scope.cancellation().cancelled() => break,
                                    _ = handle_request(
                                        request,
                                        Arc::clone(&state),
                                        request_scope,
                                        work,
                                        origin,
                                    ) => {}
                                }
                            } else {
                                // Clone before the `async move` so the connection loop keeps
                                // ownership of `state` for later iterations.
                                let handler_state = Arc::clone(&state);
                                #[cfg(test)]
                                let handler_inner = Arc::clone(&inner);
                                handlers.spawn(async move {
                                    // Spec: DMN-API-05, DMN-ACC-11. The test-only gate is the
                                    // spawned handler's first step, after its token debit and
                                    // enqueue, so drain tests can prove `StopIngress` returns
                                    // before admitted handlers start.
                                    #[cfg(test)]
                                    if let Some(gate) = handler_inner.handler_dispatch_gate() {
                                        gate.park().await;
                                    }
                                    handle_request(
                                        request,
                                        handler_state,
                                        request_scope,
                                        work,
                                        origin,
                                    )
                                    .await;
                                });
                            }
                        }
                        Err(error) => {
                            if !send_error_frame(&tx, Value::Null, &error, &scope).await {
                                break;
                            }
                        }
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "daemon client frame read failed");
                    break;
                }
            },
        }
    }

    // Stop reading, wake in-flight handlers, fail unfinished turns, and flush responses.
    scope.cancel();
    drain_handlers(&mut handlers).await;
    drop(state);
    drop(tx);
    if timeout(DRAIN_TIMEOUT, &mut forwarder).await.is_err() {
        tracing::warn!("daemon event forwarder drain timed out; aborting");
        forwarder.abort();
    }
    if timeout(DRAIN_TIMEOUT, &mut writer_task).await.is_err() {
        tracing::warn!("daemon response writer drain timed out; aborting");
        writer_task.abort();
    }
    Ok(())
}
fn requires_async_local_status(method: &str) -> bool {
    matches!(
        method,
        "session.stored.list"
            | "session.attach"
            | "status.top.get"
            | "status.bottom.get"
            | "turn.metrics.list"
    )
}

async fn write_loop<W>(mut writer: W, mut rx: mpsc::Receiver<Outbound>)
where
    W: AsyncWrite + Unpin,
{
    while let Some(message) = rx.recv().await {
        match message {
            Outbound::Frame(mut frame) => {
                frame.push(b'\n');
                if writer.write_all(&frame).await.is_err() {
                    break;
                }
                if writer.flush().await.is_err() {
                    break;
                }
            }
            Outbound::Flush(ack) => {
                let flushed = writer.flush().await.is_ok();
                // A failed flush completes the barrier too: the connection is already broken
                // and `DrainProducers` must not wait on it.
                let _ = ack.send(());
                if !flushed {
                    break;
                }
            }
        }
    }
    let _ = writer.shutdown().await;
}

async fn drain_handlers(handlers: &mut JoinSet<()>) {
    let deadline = Instant::now() + DRAIN_TIMEOUT;
    while !handlers.is_empty() {
        match timeout_at(deadline, handlers.join_next()).await {
            Ok(Some(Ok(()))) => {}
            Ok(Some(Err(error))) => tracing::warn!(%error, "daemon request handler failed"),
            Ok(None) => break,
            Err(_) => {
                tracing::warn!("daemon request handler drain timed out; aborting");
                handlers.abort_all();
                while handlers.join_next().await.is_some() {}
                break;
            }
        }
    }
}

/// Commands that must be ordered against the connection's live event stream.
enum SessionControl {
    /// Drain queued lifecycle/status events, then establish an event-ID cutoff and subscribe.
    Subscribe {
        session_id: SessionId,
        ack: oneshot::Sender<CoreResult<()>>,
    },
    /// Drain queued lifecycle/status events, then enroll a bounded per-call observer for
    /// `SESSION_CREATED` envelopes published while the controller create call is in flight.
    OpenCreateWindow {
        observed: mpsc::Sender<ObservedSessionCreated>,
        ack: oneshot::Sender<u64>,
    },
    /// Flush queued lifecycle/status events while windows remain enrolled, then drop the named
    /// window and acknowledge. Later lifecycle publications are never eligible.
    CloseCreateWindow {
        window_id: u64,
        ack: oneshot::Sender<()>,
    },
    /// Drain queued lifecycle and status observer notifications through bounded forwarders, then
    /// acknowledge (`DMN-API-05` `DrainObservers`).
    DrainObservers { ack: oneshot::Sender<()> },
    /// Install a live-incarnation status watch and enqueue its response on the forwarder FIFO.
    WatchStatus {
        bar: Bar,
        session_id: SessionId,
        request_id: Value,
        ack: oneshot::Sender<Result<(), RpcError>>,
    },
    /// Remove one logical status watch and enqueue its response on the forwarder FIFO.
    UnwatchStatus {
        bar: Bar,
        session_id: SessionId,
        request_id: Value,
        ack: oneshot::Sender<Result<(), RpcError>>,
    },
}

/// One `SESSION_CREATED` envelope captured by an open creator window.
struct ObservedSessionCreated {
    event_id: u64,
    session_id: SessionId,
}

/// Bounded per-call observer enrolled before `create_session_with_receipt` is invoked.
struct CreateWindow {
    id: u64,
    observed: mpsc::Sender<ObservedSessionCreated>,
}
#[derive(Clone, Copy)]
struct StatusWatch {
    scope_id: ScopeId,
    cutoff: u64,
}

type StatusWatchTable = HashMap<(Bar, SessionId), StatusWatch>;

enum ForwardStatusEvent {
    SessionCreated(EventEnvelope<SessionCreatedEvent>),
    SessionClosed(EventEnvelope<SessionClosedEvent>),
    TurnCompleted(EventEnvelope<TurnCompletedEvent>),
    SessionMetadataUpdated(EventEnvelope<SessionMetadataUpdatedEvent>),
    TurnStarted(EventEnvelope<TurnStartedEvent>),
    StatusBarUpdated(EventEnvelope<StatusBarUpdatedEvent>),
    ConfigReloaded(EventEnvelope<ConfigReloadedEvent>),
}

enum ForwardAction {
    Control(SessionControl),
    Status(ForwardStatusEvent),
}

/// Per-connection routing state: implicit session subscriptions and deferred turn responses.
pub(crate) struct ConnectionState {
    tx: mpsc::Sender<Outbound>,
    session_control: mpsc::Sender<SessionControl>,
    sessions: Mutex<HashMap<SessionId, u64>>,
    pending: Mutex<HashMap<(SessionId, TurnId), PendingTurn>>,
    /// Receipt-named creator events not observed inside their create window. If one is ever
    /// delivered later, it must not leak as an ordinary live notification (`DMN-ACC-06`).
    late_creator_receipts: Mutex<HashSet<(SessionId, u64)>>,
}

impl ConnectionState {
    fn new(tx: mpsc::Sender<Outbound>, session_control: mpsc::Sender<SessionControl>) -> Self {
        Self {
            tx,
            session_control,
            sessions: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            late_creator_receipts: Mutex::new(HashSet::new()),
        }
    }

    /// Subscribes to a session after a successful `session.create` or `turn.submit`
    /// (`DMN-API-03`). The forwarder drains observer queues, publishes a typed marker, and
    /// installs its event-ID cutoff so delayed pre-subscription events cannot be replayed.
    async fn subscribe_session(&self, session_id: SessionId) -> CoreResult<()> {
        if self.is_subscribed(&session_id) {
            return Ok(());
        }
        let (ack, ack_rx) = oneshot::channel();
        self.session_control
            .send(SessionControl::Subscribe { session_id, ack })
            .await
            .map_err(|_| CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "daemon connection is closing before session subscription".to_string(),
            })?;
        ack_rx.await.map_err(|_| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "daemon event forwarder stopped before acknowledging session subscription"
                .to_string(),
        })?
    }

    /// Adds a subscription after draining, retaining its first cutoff for concurrent callers.
    fn insert_session(&self, session_id: SessionId, cutoff: u64) {
        lock_or_recover(&self.sessions)
            .entry(session_id)
            .or_insert(cutoff);
    }

    /// Opens the bounded creator window on the connection's lifecycle observer. The forwarder
    /// first drains all already-queued observer events, so none can be attributed to this create.
    async fn open_create_window(
        &self,
        observed: mpsc::Sender<ObservedSessionCreated>,
    ) -> CoreResult<u64> {
        let (ack, ack_rx) = oneshot::channel();
        self.session_control
            .send(SessionControl::OpenCreateWindow { observed, ack })
            .await
            .map_err(|_| CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "daemon connection is closing before the create window opens".to_string(),
            })?;
        ack_rx.await.map_err(|_| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "daemon event forwarder stopped before opening the create window".to_string(),
        })
    }

    /// Flushes events already observed in the window and closes it; later publications are
    /// ineligible for creator attribution.
    async fn close_create_window(&self, window_id: u64) -> CoreResult<()> {
        let (ack, ack_rx) = oneshot::channel();
        self.session_control
            .send(SessionControl::CloseCreateWindow { window_id, ack })
            .await
            .map_err(|_| CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "daemon connection is closing before the create window closes".to_string(),
            })?;
        ack_rx.await.map_err(|_| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "daemon event forwarder stopped before closing the create window".to_string(),
        })
    }

    fn is_subscribed(&self, session_id: &SessionId) -> bool {
        lock_or_recover(&self.sessions).contains_key(session_id)
    }

    fn is_subscribed_after(&self, session_id: &SessionId, event_id: u64) -> bool {
        lock_or_recover(&self.sessions)
            .get(session_id)
            .is_some_and(|cutoff| event_id > *cutoff)
    }

    /// Remembers a receipt-named event that never appeared inside its window, so a later
    /// delivery cannot leak as an ordinary creator notification.
    fn guard_late_creator_receipt(&self, session_id: &SessionId, receipt: u64) {
        lock_or_recover(&self.late_creator_receipts).insert((session_id.clone(), receipt));
    }

    /// Consumes a matching late-receipt guard, reporting whether this event must be suppressed.
    fn take_late_creator_receipt(&self, session_id: &SessionId, event_id: u64) -> bool {
        lock_or_recover(&self.late_creator_receipts)
            .remove(&(session_id.clone(), event_id))
    }

    fn register_pending(
        &self,
        session_id: SessionId,
        turn_id: TurnId,
        request_id: Value,
        work: AdmittedWork,
    ) {
        lock_or_recover(&self.pending).insert(
            (session_id, turn_id),
            PendingTurn {
                request_id,
                _work: work,
            },
        );
    }

    fn remove_pending(&self, session_id: &SessionId, turn_id: &TurnId) {
        lock_or_recover(&self.pending).remove(&(session_id.clone(), turn_id.clone()));
    }

    fn take_pending(&self, key: &(SessionId, TurnId)) -> Option<PendingTurn> {
        lock_or_recover(&self.pending).remove(key)
    }

    fn drain_pending(&self) -> Vec<PendingTurn> {
        let mut pending = lock_or_recover(&self.pending);
        pending.drain().map(|(_, turn)| turn).collect()
    }

    /// Asks the forwarder to drain queued lifecycle/status observer notifications and awaits the
    /// acknowledgement (`DMN-API-05` `DrainObservers`). A dead forwarder is already drained.
    async fn drain_observer_notifications(&self) {
        let (ack, ack_rx) = oneshot::channel();
        if self
            .session_control
            .send(SessionControl::DrainObservers { ack })
            .await
            .is_err()
        {
            return;
        }
        let _ = ack_rx.await;
    }

    /// Enqueues a writer-flush barrier and awaits it so already-admitted responses have reached
    /// the socket before `DrainProducers` returns (`DMN-API-05`). A closed writer is done.
    async fn flush_outbound(&self) {
        let (ack, ack_rx) = oneshot::channel();
        if self.tx.send(Outbound::Flush(ack)).await.is_err() {
            return;
        }
        let _ = ack_rx.await;
    }
    async fn watch_status(
        &self,
        bar: Bar,
        session_id: SessionId,
        request_id: Value,
    ) -> Result<(), RpcError> {
        let (ack, ack_rx) = oneshot::channel();
        self.session_control
            .send(SessionControl::WatchStatus {
                bar,
                session_id,
                request_id,
                ack,
            })
            .await
            .map_err(|_| RpcError::local_operation_failed())?;
        ack_rx
            .await
            .map_err(|_| RpcError::local_operation_failed())?
    }

    async fn unwatch_status(
        &self,
        bar: Bar,
        session_id: SessionId,
        request_id: Value,
    ) -> Result<(), RpcError> {
        let (ack, ack_rx) = oneshot::channel();
        self.session_control
            .send(SessionControl::UnwatchStatus {
                bar,
                session_id,
                request_id,
                ack,
            })
            .await
            .map_err(|_| RpcError::local_operation_failed())?;
        ack_rx
            .await
            .map_err(|_| RpcError::local_operation_failed())?
    }

}

/// All event streams a sealed connection must observe.
struct ConnectionSubscriptions {
    session_created: EventReceiver<SessionCreatedEvent>,
    session_closed: EventReceiver<SessionClosedEvent>,
    chunks: EventReceiver<LlmResponseChunkEvent>,
    llm_completed: EventReceiver<LlmResponseCompletedEvent>,
    tool_started: EventReceiver<ToolCallStartedEvent>,
    tool_output: EventReceiver<ToolOutputChunkEvent>,
    tool_completed: EventReceiver<ToolCallCompletedEvent>,
    subagent_spawned: EventReceiver<SubagentSpawnedEvent>,
    subagent_completed: EventReceiver<SubagentCompletedEvent>,
    turn_completed: EventReceiver<TurnCompletedEvent>,
    session_metadata_updated: EventReceiver<SessionMetadataUpdatedEvent>,
    turn_started: EventReceiver<TurnStartedEvent>,
    status_bar_updated: EventReceiver<StatusBarUpdatedEvent>,
    config_reloaded: EventReceiver<ConfigReloadedEvent>,
}

impl ConnectionSubscriptions {
    fn subscribe(bus: &EventBus) -> CoreResult<Self> {
        Ok(Self {
            session_created: bus
                .subscribe_observer(&topics::SESSION_CREATED, ScopeFilter::All)?,
            session_closed: bus
                .subscribe_observer(&topics::SESSION_CLOSED, ScopeFilter::All)?,
            chunks: bus.subscribe_observer(&topics::LLM_RESPONSE_CHUNK, ScopeFilter::All)?,
            llm_completed: bus
                .subscribe_observer(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All)?,
            tool_started: bus.subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)?,
            tool_output: bus
                .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)?,
            tool_completed: bus
                .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)?,
            subagent_spawned: bus
                .subscribe_observer(&topics::AGENT_SUBAGENT_SPAWNED, ScopeFilter::All)?,
            subagent_completed: bus
                .subscribe_observer(&topics::AGENT_SUBAGENT_COMPLETED, ScopeFilter::All)?,
            // The terminal outcome is a Reliable control event and must not be dropped.
            turn_completed: bus.subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)?,
            session_metadata_updated: bus
                .subscribe_observer(&topics::SESSION_METADATA_UPDATED, ScopeFilter::All)?,
            turn_started: bus
                .subscribe_observer(&topics::SESSION_TURN_STARTED, ScopeFilter::All)?,
            status_bar_updated: bus
                .subscribe_observer(&topics::STATUS_BAR_UPDATED, ScopeFilter::All)?,
            config_reloaded: bus.subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?,
        })
    }
}

/// Routes session-scoped streaming notifications and deferred turn responses to one client.
///
/// The biased select prioritizes ready chunks before call-completion notifications and both
/// observer paths before the reliable aggregate turn-completion branch.
async fn forward_events(
    state: Arc<ConnectionState>,
    mut subscriptions: ConnectionSubscriptions,
    mut session_control_rx: mpsc::Receiver<SessionControl>,
    scope: Scope,
) {
    let mut create_windows: Vec<CreateWindow> = Vec::new();
    let mut next_create_window_id = 1u64;
    let mut status_watches = StatusWatchTable::new();
    'forwarding: loop {
        // The control message is returned out of `select!` so observer receivers can be drained
        // after their branch futures are dropped (no replay, no borrow overlap).
        let action = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            control = session_control_rx.recv() => match control {
                Some(control) => Some(ForwardAction::Control(control)),
                None => break,
            },
            event = subscriptions.session_created.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(ForwardStatusEvent::SessionCreated(event)))
            },
            event = subscriptions.session_closed.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(ForwardStatusEvent::SessionClosed(event)))
            },
            event = subscriptions.chunks.recv() => {
                let Some(event) = event else { break; };
                let payload = event.payload.as_ref();
                let params = TurnChunkNotificationParams {
                    session_id: &payload.session_id,
                    agent_id: &payload.agent_id,
                    turn_id: &payload.turn_id,
                    llm_call_id: payload.llm_call_id,
                    delta: &payload.delta,
                };
                if state.is_subscribed(&payload.session_id)
                    && !send_notification(&state.tx, &scope, "turn.chunk", &params).await
                {
                    break;
                }
                None
            },
            event = subscriptions.tool_started.recv() => {
                let Some(event) = event else { break; };
                if !forward_tool_event(&state, &scope, event.topic, event.payload.as_ref()).await {
                    break;
                }
                None
            },
            event = subscriptions.tool_output.recv() => {
                let Some(event) = event else { break; };
                if !forward_tool_event(&state, &scope, event.topic, event.payload.as_ref()).await {
                    break;
                }
                None
            },
            event = subscriptions.tool_completed.recv() => {
                let Some(event) = event else { break; };
                if !forward_tool_event(&state, &scope, event.topic, event.payload.as_ref()).await {
                    break;
                }
                None
            },
            event = subscriptions.subagent_spawned.recv() => {
                let Some(event) = event else { break; };
                if !forward_subagent_event(&state, &scope, event.topic, event.payload.as_ref()).await {
                    break;
                }
                None
            },
            event = subscriptions.subagent_completed.recv() => {
                let Some(event) = event else { break; };
                if !forward_subagent_event(&state, &scope, event.topic, event.payload.as_ref()).await {
                    break;
                }
                None
            },
            event = subscriptions.llm_completed.recv() => {
                let Some(event) = event else { break; };
                if !forward_call_completed(&state, event.id, event.payload.as_ref()) {
                    break;
                }
                None
            },
            event = subscriptions.turn_completed.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(ForwardStatusEvent::TurnCompleted(event)))
            },
            event = subscriptions.session_metadata_updated.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(
                    ForwardStatusEvent::SessionMetadataUpdated(event)
                ))
            },
            event = subscriptions.turn_started.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(ForwardStatusEvent::TurnStarted(event)))
            },
            event = subscriptions.status_bar_updated.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(ForwardStatusEvent::StatusBarUpdated(event)))
            },
            event = subscriptions.config_reloaded.recv() => {
                let Some(event) = event else { break; };
                Some(ForwardAction::Status(ForwardStatusEvent::ConfigReloaded(event)))
            }
        };

        let Some(action) = action else {
            continue;
        };
        match action {
            ForwardAction::Status(event) => {
                let forwarded = match event {
                    ForwardStatusEvent::SessionCreated(event) => {
                        capture_session_created(
                            &mut create_windows,
                            event.id,
                            &event.payload.meta.session_id,
                        );
                        forward_session_created(&state, event.id, event.payload.as_ref())
                            && forward_status_event(
                                &state,
                                &scope,
                                &mut status_watches,
                                event.id,
                                Some(&event.payload.meta.session_id),
                                None,
                                Some(event.scope_id),
                                Some(event.scope_lineage.as_ref()),
                                false,
                            )
                            .await
                    }
                    ForwardStatusEvent::SessionClosed(event) => {
                        forward_session_closed(&state, event.id, event.payload.as_ref())
                            && forward_status_event(
                                &state,
                                &scope,
                                &mut status_watches,
                                event.id,
                                Some(&event.payload.session_id),
                                None,
                                Some(event.scope_id),
                                Some(event.scope_lineage.as_ref()),
                                true,
                            )
                            .await
                    }
                    ForwardStatusEvent::TurnCompleted(event) => {
                        if !send_completion(&state, &scope, event.payload.as_ref()).await {
                            false
                        } else {
                            forward_status_event(
                                &state,
                                &scope,
                                &mut status_watches,
                                event.id,
                                Some(&event.payload.session_id),
                                None,
                                Some(event.scope_id),
                                Some(event.scope_lineage.as_ref()),
                                false,
                            )
                            .await
                        }
                    }
                    ForwardStatusEvent::SessionMetadataUpdated(event) => {
                        forward_status_event(
                            &state,
                            &scope,
                            &mut status_watches,
                            event.id,
                            Some(&event.payload.meta.session_id),
                            None,
                            Some(event.scope_id),
                            Some(event.scope_lineage.as_ref()),
                            false,
                        )
                        .await
                    }
                    ForwardStatusEvent::TurnStarted(event) => {
                        forward_status_event(
                            &state,
                            &scope,
                            &mut status_watches,
                            event.id,
                            Some(&event.payload.session_id),
                            None,
                            Some(event.scope_id),
                            Some(event.scope_lineage.as_ref()),
                            false,
                        )
                        .await
                    }
                    ForwardStatusEvent::StatusBarUpdated(event) => {
                        forward_status_event(
                            &state,
                            &scope,
                            &mut status_watches,
                            event.id,
                            event.payload.session_id.as_ref(),
                            event.payload.key.as_deref(),
                            Some(event.scope_id),
                            Some(event.scope_lineage.as_ref()),
                            false,
                        )
                        .await
                    }
                    ForwardStatusEvent::ConfigReloaded(event) => {
                        forward_status_event(
                            &state,
                            &scope,
                            &mut status_watches,
                            event.id,
                            None,
                            None,
                            Some(event.scope_id),
                            Some(event.scope_lineage.as_ref()),
                            false,
                        )
                        .await
                    }
                };
                if !forwarded {
                    break 'forwarding;
                }
            }
            ForwardAction::Control(control) => match control {
                SessionControl::Subscribe { session_id, ack } => {
                    // Drain queued lifecycle/status observers, then publish a monotonic marker.
                    // Its ID excludes publications racing between the drain and map insertion.
                    drain_session_events(
                        &mut subscriptions,
                        &state,
                        &mut create_windows,
                        &scope,
                        &mut status_watches,
                    )
                    .await;
                    let result = scope
                        .event_bus()
                        .publish(
                            &SESSION_SUBSCRIPTION_FENCE,
                            &scope,
                            SOURCE_FRONTEND,
                            None,
                            SessionSubscriptionFence,
                        )
                        .await
                        .map(|cutoff| state.insert_session(session_id, cutoff));
                    let _ = ack.send(result);
                }
                SessionControl::OpenCreateWindow { observed, ack } => {
                    // The window is enrolled only after the pre-window drain, so drained
                    // envelopes are never eligible for creator attribution.
                    drain_session_events(
                        &mut subscriptions,
                        &state,
                        &mut create_windows,
                        &scope,
                        &mut status_watches,
                    )
                    .await;
                    let window_id = next_create_window_id;
                    next_create_window_id += 1;
                    create_windows.push(CreateWindow {
                        id: window_id,
                        observed,
                    });
                    let _ = ack.send(window_id);
                }
                SessionControl::CloseCreateWindow { window_id, ack } => {
                    // Flush events observed up to the close into every still-open window,
                    // including this one, then drop the window.
                    drain_session_events(
                        &mut subscriptions,
                        &state,
                        &mut create_windows,
                        &scope,
                        &mut status_watches,
                    )
                    .await;
                    create_windows.retain(|window| window.id != window_id);
                    let _ = ack.send(());
                }
                SessionControl::DrainObservers { ack } => {
                    // Spec: DMN-API-05 DrainObservers. Drain queued lifecycle and status observer
                    // envelopes through bounded forwarders; never fabricate, replay, or close.
                    drain_session_events(
                        &mut subscriptions,
                        &state,
                        &mut create_windows,
                        &scope,
                        &mut status_watches,
                    )
                    .await;
                    let _ = ack.send(());
                }
                SessionControl::WatchStatus {
                    bar,
                    session_id,
                    request_id,
                    ack,
                } => {
                    match install_status_watch(&scope, &mut status_watches, bar, &session_id)
                        .await
                    {
                        Ok(()) => {
                            let sent = send_result_frame(
                                &state.tx,
                                request_id,
                                json!({"watching": true}),
                                &scope,
                            )
                            .await;
                            if sent {
                                let _ = ack.send(Ok(()));
                            } else {
                                let _ = ack.send(Err(RpcError::local_operation_failed()));
                                break 'forwarding;
                            }
                        }
                        Err(error) => {
                            let _ = ack.send(Err(error));
                        }
                    }
                }
                SessionControl::UnwatchStatus {
                    bar,
                    session_id,
                    request_id,
                    ack,
                } => {
                    status_watches.remove(&(bar, session_id));
                    let sent = send_result_frame(
                        &state.tx,
                        request_id,
                        json!({"watching": false}),
                        &scope,
                    )
                    .await;
                    if sent {
                        let _ = ack.send(Ok(()));
                    } else {
                        let _ = ack.send(Err(RpcError::local_operation_failed()));
                        break 'forwarding;
                    }
                }
            },
        }
    }
    fail_pending(&state);
}

/// Forwards a live `session.created` only to connections subscribed to its session
/// (`DMN-API-03`, `DMN-ACC-06`). Best-effort: a full write queue drops the notification.
fn forward_session_created(
    state: &ConnectionState,
    event_id: u64,
    event: &SessionCreatedEvent,
) -> bool {
    let session_id = &event.meta.session_id;
    if state.take_late_creator_receipt(session_id, event_id) {
        return true;
    }
    if !state.is_subscribed_after(session_id, event_id) {
        return true;
    }
    try_send_session_notification(&state.tx, "session.created", session_id)
}

/// Forwards a live `session.closed` only to connections subscribed after its event ID.
fn forward_session_closed(
    state: &ConnectionState,
    event_id: u64,
    event: &SessionClosedEvent,
) -> bool {
    let session_id = &event.session_id;
    if !state.is_subscribed_after(session_id, event_id) {
        return true;
    }
    try_send_session_notification(&state.tx, "session.closed", session_id)
}

/// Tries to hand one observed `SESSION_CREATED` envelope to every open creator window.
///
/// The per-call receivers are bounded and never awaited: a full window drops the envelope
/// (observer lag), which only suppresses that call's creator notification (`DMN-ACC-06`).
fn capture_session_created(
    windows: &mut Vec<CreateWindow>,
    event_id: u64,
    session_id: &SessionId,
) {
    windows.retain(|window| {
        let observed = ObservedSessionCreated {
            event_id,
            session_id: session_id.clone(),
        };
        !matches!(
            window.observed.try_send(observed),
            Err(TrySendError::Closed(_))
        )
    });
}

/// Drains pre-subscription lifecycle/status observers before taking the subscription cutoff.
///
/// Events for existing subscriptions and global status refreshes are forwarded; scoped updates
/// for the requested session are dropped here or by the cutoff if their observer delivery lags.
/// Open creator windows still capture every drained `SESSION_CREATED` envelope.
async fn drain_session_events(
    subscriptions: &mut ConnectionSubscriptions,
    state: &ConnectionState,
    create_windows: &mut Vec<CreateWindow>,
    scope: &Scope,
    status_watches: &mut StatusWatchTable,
) {
    while let Ok(Some(event)) =
        timeout(Duration::ZERO, subscriptions.session_created.recv()).await
    {
        capture_session_created(create_windows, event.id, &event.payload.meta.session_id);
        if !forward_session_created(state, event.id, event.payload.as_ref()) {
            return;
        }
        if !forward_status_event(
            state,
            scope,
            status_watches,
            event.id,
            Some(&event.payload.meta.session_id),
            None,
            Some(event.scope_id),
            Some(event.scope_lineage.as_ref()),
            false,
        )
        .await
        {
            return;
        }
    }
    while let Ok(Some(event)) =
        timeout(Duration::ZERO, subscriptions.session_closed.recv()).await
    {
        if !forward_session_closed(state, event.id, event.payload.as_ref()) {
            return;
        }
        if !forward_status_event(
            state,
            scope,
            status_watches,
            event.id,
            Some(&event.payload.session_id),
            None,
            Some(event.scope_id),
            Some(event.scope_lineage.as_ref()),
            true,
        )
        .await
        {
            return;
        }
    }
    drain_status_events(subscriptions, state, scope, status_watches).await;
}

async fn drain_status_events(
    subscriptions: &mut ConnectionSubscriptions,
    state: &ConnectionState,
    scope: &Scope,
    status_watches: &mut StatusWatchTable,
) {
    while let Ok(Some(event)) =
        timeout(Duration::ZERO, subscriptions.session_metadata_updated.recv()).await
    {
        if !forward_status_event(
            state,
            scope,
            status_watches,
            event.id,
            Some(&event.payload.meta.session_id),
            None,
            Some(event.scope_id),
            Some(event.scope_lineage.as_ref()),
            false,
        )
        .await
        {
            return;
        }
    }
    while let Ok(Some(event)) =
        timeout(Duration::ZERO, subscriptions.turn_started.recv()).await
    {
        if !forward_status_event(
            state,
            scope,
            status_watches,
            event.id,
            Some(&event.payload.session_id),
            None,
            Some(event.scope_id),
            Some(event.scope_lineage.as_ref()),
            false,
        )
        .await
        {
            return;
        }
    }
    while let Ok(Some(event)) =
        timeout(Duration::ZERO, subscriptions.status_bar_updated.recv()).await
    {
        if !forward_status_event(
            state,
            scope,
            status_watches,
            event.id,
            event.payload.session_id.as_ref(),
            event.payload.key.as_deref(),
            Some(event.scope_id),
            Some(event.scope_lineage.as_ref()),
            false,
        )
        .await
        {
            return;
        }
    }
    while let Ok(Some(event)) =
        timeout(Duration::ZERO, subscriptions.config_reloaded.recv()).await
    {
        if !forward_status_event(
            state,
            scope,
            status_watches,
            event.id,
            None,
            None,
            Some(event.scope_id),
            Some(event.scope_lineage.as_ref()),
            false,
        )
        .await
        {
            return;
        }
    }
}

/// Serializes and enqueues a lifecycle notification without waiting for write-queue capacity.
fn try_send_session_notification(
    tx: &mpsc::Sender<Outbound>,
    method: &'static str,
    session_id: &SessionId,
) -> bool {
    let params = SessionNotificationParams { session_id };
    let frame = NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method,
        params: &params,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => match tx.try_send(Outbound::Frame(bytes)) {
            Ok(()) => true,
            // Slow-client loss is permitted; clients resynchronize via `session.list`.
            Err(TrySendError::Full(_)) => true,
            Err(TrySendError::Closed(_)) => false,
        },
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon session notification");
            true
        }
    }
}
/// Forwards an identified call completion without waiting for outbound queue capacity.
fn forward_call_completed(
    state: &ConnectionState,
    event_id: u64,
    payload: &LlmResponseCompletedEvent,
) -> bool {
    let Some(llm_call_id) = payload.llm_call_id else {
        return true;
    };
    if !state.is_subscribed_after(&payload.session_id, event_id) {
        return true;
    }
    let params = TurnCallCompletedNotificationParams {
        session_id: &payload.session_id,
        agent_id: &payload.agent_id,
        turn_id: &payload.turn_id,
        llm_call_id,
    };
    let frame = NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method: "turn.call.completed",
        params: &params,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => match state.tx.try_send(Outbound::Frame(bytes)) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => true,
            Err(TrySendError::Closed(_)) => false,
        },
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon call completion notification");
            true
        }
    }
}

/// Forwards a status refresh without blocking the event producer or a slow client.
fn forward_status_updated(
    state: &ConnectionState,
    event_id: u64,
    session_id: Option<&SessionId>,
    key: Option<&str>,
) -> bool {
    if session_id.is_some_and(|session_id| !state.is_subscribed_after(session_id, event_id)) {
        return true;
    }
    try_send_status_notification(&state.tx, session_id, key)
}

fn try_send_status_notification(
    tx: &mpsc::Sender<Outbound>,
    session_id: Option<&SessionId>,
    key: Option<&str>,
) -> bool {
    let params = StatusNotificationParams { session_id, key };
    let frame = NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method: "status.updated",
        params: &params,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => match tx.try_send(Outbound::Frame(bytes)) {
            Ok(()) => true,
            // Observer notifications are lossy under write-queue saturation.
            Err(TrySendError::Full(_)) => true,
            Err(TrySendError::Closed(_)) => false,
        },
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon status notification");
            true
        }
    }
}
async fn install_status_watch(
    scope: &Scope,
    watches: &mut StatusWatchTable,
    bar: Bar,
    session_id: &SessionId,
) -> Result<(), RpcError> {
    let current_scope_id = status_api::live_scope(scope, session_id)
        .await
        .map_err(|_| RpcError::local_operation_failed())?
        .ok_or_else(RpcError::local_operation_failed)?;
    let key = (bar, session_id.clone());
    if watches
        .get(&key)
        .is_some_and(|watch| watch.scope_id == current_scope_id)
    {
        return Ok(());
    }

    if !watches.contains_key(&key) && watches.len() >= STATUS_WATCH_CAPACITY {
        let candidates: Vec<((Bar, SessionId), ScopeId)> = watches
            .iter()
            .map(|(key, watch)| (key.clone(), watch.scope_id))
            .collect();
        for (stale_key, expected_scope_id) in candidates {
            match status_api::live_scope(scope, &stale_key.1).await {
                Ok(Some(live_scope_id)) if live_scope_id == expected_scope_id => {}
                Ok(_) => {
                    watches.remove(&stale_key);
                }
                Err(_) => {}
            }
        }
        if watches.len() >= STATUS_WATCH_CAPACITY {
            return Err(RpcError::watch_capacity_reached());
        }
    }

    let cutoff = scope
        .event_bus()
        .publish(
            &SESSION_SUBSCRIPTION_FENCE,
            scope,
            SOURCE_FRONTEND,
            None,
            SessionSubscriptionFence,
        )
        .await
        .map_err(|_| RpcError::local_operation_failed())?;
    let rechecked_scope_id = status_api::live_scope(scope, session_id)
        .await
        .map_err(|_| RpcError::local_operation_failed())?;
    if rechecked_scope_id != Some(current_scope_id) {
        return Err(RpcError::local_operation_failed());
    }
    watches.insert(
        key,
        StatusWatch {
            scope_id: current_scope_id,
            cutoff,
        },
    );
    Ok(())
}

fn event_identifies_scope(
    expected_scope_id: ScopeId,
    event_scope_id: Option<ScopeId>,
    scope_lineage: Option<&[ScopeId]>,
) -> bool {
    event_scope_id == Some(expected_scope_id)
        || scope_lineage.is_some_and(|lineage| lineage.contains(&expected_scope_id))
}

async fn forward_status_event(
    state: &ConnectionState,
    scope: &Scope,
    watches: &mut StatusWatchTable,
    event_id: u64,
    session_id: Option<&SessionId>,
    key: Option<&str>,
    event_scope_id: Option<ScopeId>,
    scope_lineage: Option<&[ScopeId]>,
    closes_session: bool,
) -> bool {
    if !forward_status_updated(state, event_id, session_id, key) {
        return false;
    }
    if let Some(session_id) = session_id {
        if !forward_scoped_bar_hints(
            state,
            scope,
            watches,
            event_id,
            session_id,
            event_scope_id,
            scope_lineage,
            closes_session,
        )
        .await
        {
            return false;
        }
        if (closes_session || key == Some("session_state"))
            && !forward_background_busy_refreshes(
                state,
                scope,
                watches,
                event_id,
                session_id,
                event_scope_id,
                scope_lineage,
                closes_session,
            )
            .await
        {
            return false;
        }
    } else if key != Some("live_session_count")
        && !forward_global_bar_hints(state, scope, watches, event_id).await
    {
        return false;
    }
    true
}

async fn forward_scoped_bar_hints(
    state: &ConnectionState,
    scope: &Scope,
    watches: &mut StatusWatchTable,
    event_id: u64,
    session_id: &SessionId,
    event_scope_id: Option<ScopeId>,
    scope_lineage: Option<&[ScopeId]>,
    closes_session: bool,
) -> bool {
    let candidates: Vec<(Bar, ScopeId)> = watches
        .iter()
        .filter_map(|((bar, watched_session_id), watch)| {
            (watched_session_id == session_id
                && event_id > watch.cutoff
                && event_identifies_scope(watch.scope_id, event_scope_id, scope_lineage))
            .then_some((*bar, watch.scope_id))
        })
        .collect();
    if candidates.is_empty() {
        return true;
    }

    if closes_session {
        let current_scope = status_api::live_scope(scope, session_id).await;
        for (bar, scope_id) in candidates {
            let watch_key = (bar, session_id.clone());
            if !watches
                .get(&watch_key)
                .is_some_and(|watch| watch.scope_id == scope_id)
            {
                continue;
            }
            let target_is_current = match &current_scope {
                Ok(Some(current_scope_id)) => *current_scope_id == scope_id,
                Ok(None) => true,
                Err(_) => false,
            };
            if target_is_current
                && !try_send_bar_status_notification(&state.tx, bar, Some(session_id))
            {
                return false;
            }
            watches.remove(&watch_key);
        }
        return true;
    }

    let current_scope_id = match status_api::live_scope(scope, session_id).await {
        Ok(Some(current_scope_id)) => current_scope_id,
        Ok(None) => {
            for (bar, scope_id) in candidates {
                let watch_key = (bar, session_id.clone());
                if watches
                    .get(&watch_key)
                    .is_some_and(|watch| watch.scope_id == scope_id)
                {
                    watches.remove(&watch_key);
                }
            }
            return true;
        }
        Err(_) => return true,
    };
    for (bar, expected_scope_id) in candidates {
        let watch_key = (bar, session_id.clone());
        if current_scope_id == expected_scope_id {
            if !try_send_bar_status_notification(&state.tx, bar, Some(session_id)) {
                return false;
            }
        } else if watches
            .get(&watch_key)
            .is_some_and(|watch| watch.scope_id == expected_scope_id)
        {
            watches.remove(&watch_key);
        }
    }
    true
}

async fn forward_global_bar_hints(
    state: &ConnectionState,
    scope: &Scope,
    watches: &mut StatusWatchTable,
    event_id: u64,
) -> bool {
    for bar in [Bar::Top, Bar::Bottom] {
        let candidates: Vec<(SessionId, StatusWatch)> = watches
            .iter()
            .filter_map(|((watch_bar, session_id), watch)| {
                (*watch_bar == bar).then_some((session_id.clone(), *watch))
            })
            .collect();
        if candidates.is_empty() {
            continue;
        }

        let mut active = false;
        let mut after_every_cutoff = true;
        let mut uncertain = false;
        let mut stale = Vec::new();
        for (session_id, watch) in candidates {
            match status_api::live_scope(scope, &session_id).await {
                Ok(Some(current_scope_id)) if current_scope_id == watch.scope_id => {
                    active = true;
                    after_every_cutoff &= event_id > watch.cutoff;
                }
                Ok(_) => stale.push(session_id),
                Err(_) => uncertain = true,
            }
        }
        for session_id in stale {
            watches.remove(&(bar, session_id));
        }
        if active && after_every_cutoff && !uncertain {
            if !try_send_bar_status_notification(&state.tx, bar, None) {
                return false;
            }
        }
    }
    true
}

async fn forward_background_busy_refreshes(
    state: &ConnectionState,
    scope: &Scope,
    watches: &mut StatusWatchTable,
    event_id: u64,
    source_session_id: &SessionId,
    event_scope_id: Option<ScopeId>,
    scope_lineage: Option<&[ScopeId]>,
    closes_source: bool,
) -> bool {
    let subscribed_targets: Vec<SessionId> = {
        let sessions = lock_or_recover(&state.sessions);
        sessions
            .iter()
            .filter_map(|(session_id, cutoff)| {
                (session_id != source_session_id && event_id > *cutoff)
                    .then(|| session_id.clone())
            })
            .collect()
    };
    let watched_candidates: Vec<(Bar, SessionId, StatusWatch)> = watches
        .iter()
        .filter_map(|((bar, session_id), watch)| {
            (session_id != source_session_id && event_id > watch.cutoff)
                .then(|| (*bar, session_id.clone(), *watch))
        })
        .collect();
    if subscribed_targets.is_empty() && watched_candidates.is_empty() {
        return true;
    }

    let (top_demand, bottom_demand) = if watched_candidates.is_empty() {
        (false, false)
    } else {
        (
            status_api::mentions_background_busy(scope, Bar::Top),
            status_api::mentions_background_busy(scope, Bar::Bottom),
        )
    };
    let watched_targets: Vec<(Bar, SessionId, StatusWatch)> = watched_candidates
        .into_iter()
        .filter(|(bar, _, _)| match bar {
            Bar::Top => top_demand,
            Bar::Bottom => bottom_demand,
        })
        .collect();
    if subscribed_targets.is_empty() && watched_targets.is_empty() {
        return true;
    }

    if !closes_source {
        let source_is_current = match status_api::live_scope(scope, source_session_id).await {
            Ok(Some(source_scope_id)) => {
                event_identifies_scope(source_scope_id, event_scope_id, scope_lineage)
            }
            _ => false,
        };
        if !source_is_current {
            return true;
        }
    }

    for session_id in subscribed_targets {
        if !forward_status_updated(state, event_id, Some(&session_id), None) {
            return false;
        }
    }

    if closes_source && !watched_targets.is_empty() {
        let source_allows_hints = match status_api::live_scope(scope, source_session_id).await {
            Ok(None) => true,
            Ok(Some(current_scope_id)) => {
                event_identifies_scope(current_scope_id, event_scope_id, scope_lineage)
            }
            Err(_) => false,
        };
        if !source_allows_hints {
            return true;
        }
    }

    for (bar, session_id, watch) in watched_targets {
        match status_api::live_scope(scope, &session_id).await {
            Ok(Some(current_scope_id)) if current_scope_id == watch.scope_id => {
                if !try_send_bar_status_notification(&state.tx, bar, Some(&session_id)) {
                    return false;
                }
            }
            Ok(_) => {
                let watch_key = (bar, session_id);
                if watches
                    .get(&watch_key)
                    .is_some_and(|current| current.scope_id == watch.scope_id)
                {
                    watches.remove(&watch_key);
                }
            }
            Err(_) => {}
        }
    }
    true
}

fn try_send_bar_status_notification(
    tx: &mpsc::Sender<Outbound>,
    bar: Bar,
    session_id: Option<&SessionId>,
) -> bool {
    let params = StatusNotificationParams {
        session_id,
        key: None,
    };
    let frame = NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method: bar.updated_method(),
        params: &params,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => match tx.try_send(Outbound::Frame(bytes)) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => true,
            Err(TrySendError::Closed(_)) => false,
        },
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon status hint");
            true
        }
    }
}


async fn forward_tool_event<P>(
    state: &ConnectionState,
    scope: &Scope,
    topic: &'static str,
    payload: &P,
) -> bool
where
    P: Serialize + HasSessionId,
{
    if !state.is_subscribed(payload.session_id()) {
        return true;
    }
    let params = EventNotificationParams { topic, payload };
    send_notification(&state.tx, scope, "tool.event", &params).await
}

async fn forward_subagent_event<P>(
    state: &ConnectionState,
    scope: &Scope,
    topic: &'static str,
    payload: &P,
) -> bool
where
    P: Serialize + HasSessionId,
{
    if !state.is_subscribed(payload.session_id()) {
        return true;
    }
    let params = EventNotificationParams { topic, payload };
    send_notification(&state.tx, scope, "subagent.event", &params).await
}

/// Session access shared by every streamed tool/subagent payload.
trait HasSessionId {
    fn session_id(&self) -> &SessionId;
}

impl HasSessionId for ToolCallStartedEvent {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }
}

impl HasSessionId for ToolOutputChunkEvent {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }
}

impl HasSessionId for ToolCallCompletedEvent {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }
}

impl HasSessionId for SubagentSpawnedEvent {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }
}

impl HasSessionId for SubagentCompletedEvent {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }
}

async fn send_completion(
    state: &ConnectionState,
    scope: &Scope,
    payload: &TurnCompletedEvent,
) -> bool {
    let key = (payload.session_id.clone(), payload.turn_id.clone());
    let Some(pending) = state.take_pending(&key) else {
        return true;
    };
    // The pending producer permit lives until this response is enqueued, so `DrainProducers`
    // cannot return between turn completion and response delivery (`DMN-API-05`).
    let PendingTurn { request_id, _work } = pending;
    let frame = ResultFrame {
        jsonrpc: JSONRPC_VERSION,
        id: &request_id,
        result: payload,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => enqueue_frame(&state.tx, bytes, scope).await,
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon turn completion");
            true
        }
    }
}

/// Best-effort error responses for requests whose turn never completed (`DMN-ACC-04`).
fn fail_pending(state: &ConnectionState) {
    let pending = state.drain_pending();
    if pending.is_empty() {
        return;
    }
    let error = RpcError::connection_closed();
    for pending in pending {
        let PendingTurn { request_id, _work } = pending;
        let frame = ErrorFrame {
            jsonrpc: JSONRPC_VERSION,
            id: &request_id,
            error: &error,
        };
        if let Ok(bytes) = serde_json::to_vec(&frame) {
            let _ = state.tx.try_send(Outbound::Frame(bytes));
        }
    }
}

async fn handle_request(
    request: RpcRequest,
    state: Arc<ConnectionState>,
    scope: Scope,
    work: AdmittedWork,
    origin: ConnectionOrigin,
) {
    let RpcRequest { id, method, params } = request;
    let outcome = dispatch(&method, id.as_ref(), params, &state, &scope, &work, origin).await;
    match id {
        Some(id) => match outcome {
            Ok(Dispatch::Value(value)) => {
                send_result_frame(&state.tx, id, value, &scope).await;
            }
            Ok(Dispatch::Created(created)) => {
                let CreatedSession { result, creator } = created;
                // Response first: only attempt the creator notification once the success frame
                // has been enqueued. Notification enqueue is bounded and nonblocking.
                if send_result_frame(&state.tx, id, result, &scope).await {
                    if let Some(session_id) = creator {
                        try_send_session_notification(&state.tx, "session.created", &session_id);
                        try_send_status_notification(&state.tx, Some(&session_id), None);
                    }
                }
            }
            Ok(Dispatch::Deferred) => {}
            Err(error) => {
                send_error_frame(&state.tx, id, &error, &scope).await;
            }
        },
        None => {
            if let Err(error) = outcome {
                tracing::debug!(code = error.code, "daemon notification handler failed");
            }
        }
    }
    // The admitted-work permit is released only after this handler enqueued its response or
    // notification, so `DrainProducers` cannot flush past unfinished producer work
    // (`DMN-API-05`). Deferred `turn.submit` responses are covered by their split permit.
    drop(work);
}

enum Dispatch {
    Value(Value),
    /// A successful `session.create`: the response value plus its receipt attribution result.
    /// The creator notification, if any, is attempted only after the response frame is enqueued.
    Created(CreatedSession),
    /// The response is emitted later by the connection forwarder when the turn completes.
    Deferred,
}

/// Receipt-attribution result retained for one successful `session.create`.
struct CreatedSession {
    result: Value,
    /// The returned session id when the exact receipt-named event was observed inside the
    /// window; the creator notification is attempted only after the success response.
    creator: Option<SessionId>,
}

async fn dispatch(
    method: &str,
    id: Option<&Value>,
    params: Value,
    state: &ConnectionState,
    scope: &Scope,
    work: &AdmittedWork,
    origin: ConnectionOrigin,
) -> Result<Dispatch, RpcError> {
    if requires_local_status_origin(method) && !origin.allows_local_status() {
        return Err(RpcError::local_transport_required());
    }
    match method {
        "health" => health(scope).map(Dispatch::Value),
        "status.get" => status_get(scope, params).map(Dispatch::Value),
        "session.create" => session_create(state, scope, params).await,
        "session.list" => session_list(scope).await.map(Dispatch::Value),
        "session.stored.list" => {
            let _: EmptyLocalParams = parse_local_params(params)?;
            status_api::list_stored(scope)
                .await
                .map(Dispatch::Value)
                .map_err(|_| RpcError::local_operation_failed())
        }
        "session.attach" => {
            let SessionLocalParams { session_id } = parse_local_params(params)?;
            status_api::attach(scope, &session_id)
                .await
                .map(Dispatch::Value)
                .map_err(|_| RpcError::local_operation_failed())
        }
        "turn.metrics.list" => turn_metrics_list(scope, params).await.map(Dispatch::Value),
        "status.turn.get" => {
            if id.is_none() {
                return Ok(Dispatch::Value(Value::Null));
            }
            let TurnStatusLocalParams {
                session_id,
                record_id,
            } = parse_local_object_params(params)?;
            let result = status_api::turn_status_get(scope, &session_id, record_id)
                .await
                .map_err(|_| RpcError::local_operation_failed())?;
            check_serialized_size(&result, MAX_TURN_STATUS_RESPONSE_BYTES)?;
            Ok(Dispatch::Value(result))
        }
        "status.top.get" | "status.bottom.get" => {
            let SessionLocalParams { session_id } = parse_local_params(params)?;
            let bar = if method == "status.top.get" {
                Bar::Top
            } else {
                Bar::Bottom
            };
            status_api::read(scope, bar, &session_id)
                .await
                .map(Dispatch::Value)
                .map_err(|_| RpcError::local_operation_failed())
        }
        "status.top.watch" | "status.bottom.watch" => {
            let Some(request_id) = id.cloned() else {
                return Ok(Dispatch::Value(Value::Null));
            };
            let SessionLocalParams { session_id } = parse_local_params(params)?;
            let bar = if method == "status.top.watch" {
                Bar::Top
            } else {
                Bar::Bottom
            };
            state.watch_status(bar, session_id, request_id).await?;
            Ok(Dispatch::Deferred)
        }
        "status.top.unwatch" | "status.bottom.unwatch" => {
            let Some(request_id) = id.cloned() else {
                return Ok(Dispatch::Value(Value::Null));
            };
            let SessionLocalParams { session_id } = parse_local_params(params)?;
            let bar = if method == "status.top.unwatch" {
                Bar::Top
            } else {
                Bar::Bottom
            };
            state.unwatch_status(bar, session_id, request_id).await?;
            Ok(Dispatch::Deferred)
        }
        // Spec: DMN-ACC-13.
        "session.update_model" => session_update_model(scope, params).await.map(Dispatch::Value),
        "session.close" => session_close(scope, params).await.map(Dispatch::Value),
        "turn.submit" => turn_submit(id, params, state, scope, work).await,
        "turn.cancel" => turn_cancel(scope, params).await.map(Dispatch::Value),
        "command.list" => command_list(scope).map(Dispatch::Value),
        "command.complete" => command_complete(scope, params).await.map(Dispatch::Value),
        "command.execute" => command_execute(scope, params).await.map(Dispatch::Value),
        "config.reload" => config_reload(scope).await.map(Dispatch::Value),
        other => Err(RpcError::method_not_found(other)),
    }
}

fn command_list(scope: &Scope) -> Result<Value, RpcError> {
    let specs = scope
        .service::<CommandRegistry>()
        .map_or_else(Vec::<CommandSpec>::new, |registry| registry.specs());
    serde_json::to_value(specs).map_err(RpcError::from)
}

async fn command_complete(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    struct CommandCompleteParams {
        input: String,
        #[serde(default)]
        cursor: Option<usize>,
        #[serde(default)]
        session_id: Option<String>,
    }

    let CommandCompleteParams {
        input,
        cursor,
        session_id,
    } = parse_params(params)?;
    let specs = scope
        .service::<CommandRegistry>()
        .map_or_else(Vec::<CommandSpec>::new, |registry| registry.specs());
    let sessions = if let Some(controller) = scope.service::<dyn SessionController>() {
        controller.list_active_sessions().await.map_err(RpcError::from)?
    } else if let Some(store) = scope.service::<dyn SessionStore>() {
        store.list_sessions().await.map_err(RpcError::from)?
    } else {
        Vec::new()
    };
    let sessions: Vec<CompletionSession> = sessions
        .into_iter()
        .map(|session| {
            let focused = session_id.as_deref() == Some(session.session_id.0.as_str());
            CompletionSession {
                id: session.session_id,
                title: session.title,
                focused,
                busy: false,
            }
        })
        .collect();
    let result = complete_input(
        &input,
        cursor.unwrap_or(input.len()),
        &specs,
        &sessions,
    );
    serde_json::to_value(result).map_err(RpcError::from)
}

async fn command_execute(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    struct CommandExecuteParams {
        input: String,
        #[serde(default)]
        session_id: Option<String>,
    }

    let CommandExecuteParams { input, session_id } = parse_params(params)?;
    let registry = scope
        .service::<CommandRegistry>()
        .ok_or_else(|| RpcError::new(INTERNAL_ERROR, "command registry not registered"))?;
    let context = CommandContext {
        session_id: session_id.map(SessionId::new),
        extra: serde_json::Map::new(),
    };
    let output = registry.execute(scope, &context, &input).await?;
    serde_json::to_value(output).map_err(RpcError::from)
}

fn health(scope: &Scope) -> Result<Value, RpcError> {
    #[derive(Serialize)]
    struct HealthResult {
        status: &'static str,
        config_version: u64,
        metrics: Option<AgentMetrics>,
    }

    let metrics = scope
        .service::<dyn MetricsReader>()
        .map(|reader| reader.global_snapshot());
    serde_json::to_value(HealthResult {
        status: "ok",
        config_version: scope.config().version(),
        metrics,
    })
    .map_err(RpcError::from)
}

fn status_get(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    struct StatusGetParams {
        #[serde(default)]
        session_id: Option<SessionId>,
    }

    #[derive(Serialize)]
    struct StatusResult {
        items: BTreeMap<String, String>,
        rendered: Vec<String>,
    }

    let StatusGetParams { session_id } = parse_params(params)?;
    let items = scope
        .service::<StatusBarRegistry>()
        .map_or_else(BTreeMap::new, |registry| {
            registry.items(scope, session_id.as_ref())
        });
    let rendered = items
        .values()
        .filter(|value| !value.is_empty())
        .cloned()
        .collect();
    serde_json::to_value(StatusResult { items, rendered }).map_err(RpcError::from)
}

async fn session_create(
    state: &ConnectionState,
    scope: &Scope,
    params: Value,
) -> Result<Dispatch, RpcError> {
    #[derive(Deserialize)]
    struct CreateSessionParams {
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        metadata: BTreeMap<String, String>,
    }

    let params: CreateSessionParams = parse_params(params)?;
    let controller = session_controller(scope)?;
    // Enroll the bounded observer before the controller call; the forwarder drains earlier
    // lifecycle events first so only publications observed inside this window are eligible.
    let (observed_tx, observed_rx) = mpsc::channel(CREATE_WINDOW_CAPACITY);
    let window_id = state
        .open_create_window(observed_tx)
        .await
        .map_err(RpcError::from)?;
    let outcome = controller
        .create_session_with_receipt(params.title, Vec::new(), params.metadata)
        .await;
    let (meta, receipt) = match outcome {
        Ok(created) => created,
        Err(error) => {
            let _ = state.close_create_window(window_id).await;
            return Err(RpcError::from(error));
        }
    };
    // Flush and close before subscribing: an in-window event for the returned session must not
    // be routed as an ordinary live notification while receipt attribution is still undecided.
    let _ = state.close_create_window(window_id).await;
    let creator = match receipt {
        None => None,
        Some(receipt) => {
            let mut observed = observed_rx;
            let mut matched = false;
            while let Ok(event) = observed.try_recv() {
                if event.event_id == receipt && event.session_id == meta.session_id {
                    matched = true;
                    break;
                }
            }
            if matched {
                Some(meta.session_id.clone())
            } else {
                // The receipt names an event that was not observed inside the window; if it is
                // delivered later, ordinary forwarding must not turn it into a creator event.
                state.guard_late_creator_receipt(&meta.session_id, receipt);
                None
            }
        }
    };
    // A successful create subscribes this connection (`DMN-API-03`); earlier scoped
    // lifecycle/status events are not replayed (`DMN-ACC-06`, `DMN-ACC-15`).
    state
        .subscribe_session(meta.session_id.clone())
        .await
        .map_err(RpcError::from)?;
    let result = serde_json::to_value(&meta).map_err(RpcError::from)?;
    Ok(Dispatch::Created(CreatedSession { result, creator }))
}

async fn session_list(scope: &Scope) -> Result<Value, RpcError> {
    let sessions = if let Some(controller) = scope.service::<dyn SessionController>() {
        controller
            .list_active_sessions()
            .await
            .map_err(RpcError::from)?
    } else if let Some(store) = scope.service::<dyn SessionStore>() {
        store.list_sessions().await.map_err(RpcError::from)?
    } else {
        return Err(RpcError::service_missing(
            "SessionController or SessionStore",
        ));
    };
    serde_json::to_value(sessions).map_err(RpcError::from)
}

/// Distinguishes a missing optional field from an explicit JSON `null`.
fn deserialize_double_option<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

// Spec: DMN-ACC-13. Updates validated model overrides while preserving other session metadata.
async fn session_update_model(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    struct UpdateModelParams {
        session_id: String,
        #[serde(default, deserialize_with = "deserialize_double_option")]
        model: Option<Option<String>>,
        #[serde(default, deserialize_with = "deserialize_double_option")]
        fallbacks: Option<Option<Vec<String>>>,
    }

    let params: UpdateModelParams = parse_params(params)?;
    if let Some(Some(model)) = &params.model {
        ModelSpec::parse(model).map_err(|error| RpcError::invalid_params(error.to_string()))?;
    }
    if let Some(Some(fallbacks)) = &params.fallbacks {
        for fallback in fallbacks {
            ModelSpec::parse(fallback)
                .map_err(|error| RpcError::invalid_params(error.to_string()))?;
        }
    }

    let controller = session_controller(scope)?;
    let session_id = SessionId::new(params.session_id);
    let mut metadata = controller
        .list_active_sessions()
        .await
        .map_err(RpcError::from)?
        .into_iter()
        .find(|session| session.session_id == session_id)
        .map(|session| session.metadata)
        .ok_or_else(|| {
            RpcError::from(CoreError::Config(format!(
                "unknown session: {}",
                session_id.0
            )))
        })?;

    if let Some(model) = params.model {
        match model {
            Some(model) => {
                metadata.insert("model".to_string(), model);
            }
            None => {
                metadata.remove("model");
            }
        }
    }
    if let Some(fallbacks) = params.fallbacks {
        match fallbacks {
            Some(fallbacks) if !fallbacks.is_empty() => {
                metadata.insert("model_fallbacks".to_string(), fallbacks.join(","));
            }
            Some(_) | None => {
                metadata.remove("model_fallbacks");
            }
        }
    }

    let updated = controller
        .update_session_metadata(&session_id, metadata)
        .await
        .map_err(RpcError::from)?;
    serde_json::to_value(updated).map_err(RpcError::from)
}

async fn session_close(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    struct CloseSessionParams {
        session_id: String,
        #[serde(default)]
        reason: Option<String>,
    }

    let params: CloseSessionParams = parse_params(params)?;
    session_controller(scope)?
        .close_session(
            &SessionId::new(params.session_id),
            params.reason.unwrap_or_default(),
        )
        .await
        .map_err(RpcError::from)?;
    Ok(json!({ "closed": true }))
}

async fn turn_cancel(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    struct CancelTurnParams {
        session_id: String,
        #[serde(default)]
        turn_id: Option<String>,
    }

    let params: CancelTurnParams = parse_params(params)?;
    let turn_id = params.turn_id.map(TurnId::new);
    let cancelled = session_controller(scope)?
        .cancel_turn(&SessionId::new(params.session_id), turn_id.as_ref())
        .await
        .map_err(RpcError::from)?;
    Ok(Value::Bool(cancelled))
}

async fn config_reload(scope: &Scope) -> Result<Value, RpcError> {
    let reloader = scope
        .service::<dyn ConfigReloader>()
        .ok_or_else(|| RpcError::service_missing("ConfigReloader"))?;
    // Spec: DMN-API-03. `config.reload` returns the core outcome verbatim: status, effective
    // version, and the complete pending restart-required path set.
    let outcome = reloader.reload_now().await.map_err(RpcError::from)?;
    serde_json::to_value(outcome).map_err(RpcError::from)
}

async fn turn_submit(
    id: Option<&Value>,
    params: Value,
    state: &ConnectionState,
    scope: &Scope,
    work: &AdmittedWork,
) -> Result<Dispatch, RpcError> {
    #[derive(Deserialize)]
    struct SubmitTurnParams {
        session_id: String,
        input: String,
    }

    let params: SubmitTurnParams = parse_params(params)?;
    let session_id = SessionId::new(params.session_id);
    let turn_id = next_turn_id();
    state
        .subscribe_session(session_id.clone())
        .await
        .map_err(RpcError::from)?;
    if let Some(request_id) = id.cloned() {
        // Spec: DMN-API-05. The response is emitted later by the forwarder; the split permit
        // keeps `DrainProducers` waiting for that response rather than only for this handler.
        state.register_pending(
            session_id.clone(),
            turn_id.clone(),
            request_id,
            work.split(),
        );
    }
    let event = TurnSubmittedEvent {
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        input: params.input,
        source_frontend: SOURCE_FRONTEND.to_string(),
    };
    match scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_SUBMITTED,
            scope,
            SOURCE_FRONTEND,
            None,
            event,
        )
        .await
    {
        Ok(_) => Ok(Dispatch::Deferred),
        Err(error) => {
            state.remove_pending(&session_id, &turn_id);
            Err(RpcError::from(error))
        }
    }
}

fn session_controller(scope: &Scope) -> Result<Arc<dyn SessionController>, RpcError> {
    scope
        .service::<dyn SessionController>()
        .ok_or_else(|| RpcError::service_missing("SessionController"))
}

async fn turn_metrics_list(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TurnMetricsListParams {
        session_id: SessionId,
        #[serde(default)]
        after_record_id: Option<String>,
        #[serde(default)]
        limit: Option<usize>,
    }

    let Some(object) = params.as_object() else {
        return Err(RpcError::fixed_invalid_params());
    };
    for field in ["session_id", "after_record_id", "limit"] {
        if object.get(field).map(Value::is_null).unwrap_or(false) {
            return Err(RpcError::fixed_invalid_params());
        }
    }
    let params: TurnMetricsListParams = parse_local_params(params)?;
    let limit = params
        .limit
        .unwrap_or(rcode_protocol::TURN_METRICS_PAGE_DEFAULT_LIMIT);
    if !(1..=rcode_protocol::TURN_METRICS_PAGE_MAX_LIMIT).contains(&limit) {
        return Err(RpcError::fixed_invalid_params());
    }

    let controller = scope
        .service::<dyn SessionController>()
        .ok_or_else(RpcError::local_operation_failed)?;
    let initial_status = controller
        .read_live_session_status(&params.session_id, false)
        .await
        .map_err(|_| RpcError::local_operation_failed())?
        .ok_or_else(RpcError::local_operation_failed)?;
    let initial_scope_id = initial_status.scope_id;

    let page_result = controller
        .load_turn_metrics_page(
            &params.session_id,
            params.after_record_id.as_deref(),
            limit,
        )
        .await;
    let current_status = controller
        .read_live_session_status(&params.session_id, false)
        .await
        .map_err(|_| RpcError::local_operation_failed())?;
    if !matches!(current_status, Some(status) if status.scope_id == initial_scope_id) {
        return Err(RpcError::local_operation_failed());
    }
    let page = page_result
        .map_err(|_| RpcError::local_operation_failed())?
        .ok_or_else(RpcError::local_operation_failed)?;

    check_serialized_size(&page, MAX_TURN_METRICS_PAGE_BYTES)?;
    serde_json::to_value(page).map_err(|_| RpcError::local_operation_failed())
}

fn check_serialized_size<T: Serialize>(value: &T, limit: usize) -> Result<(), RpcError> {
    let mut counter = SerializedSizeCounter {
        bytes: 0,
        limit,
    };
    serde_json::to_writer(&mut counter, value)
        .map(|_| ())
        .map_err(|_| RpcError::local_operation_failed())
}

struct SerializedSizeCounter {
    bytes: usize,
    limit: usize,
}

impl Write for SerializedSizeCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(size) = self
            .bytes
            .checked_add(bytes.len())
            .filter(|size| *size <= self.limit)
        else {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "serialized response exceeds limit",
            ));
        };
        self.bytes = size;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn requires_local_status_origin(method: &str) -> bool {
    matches!(
        method,
        "session.stored.list"
            | "session.attach"
            | "turn.metrics.list"
            | "status.turn.get"
            | "status.top.get"
            | "status.top.watch"
            | "status.top.unwatch"
            | "status.bottom.get"
            | "status.bottom.watch"
            | "status.bottom.unwatch"
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyLocalParams {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionLocalParams {
    session_id: SessionId,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnStatusLocalParams {
    session_id: SessionId,
    record_id: String,
}

fn parse_local_params<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|_| RpcError::fixed_invalid_params())
}

fn parse_local_object_params<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    if !params.is_object() {
        return Err(RpcError::fixed_invalid_params());
    }
    parse_local_params(params)
}
fn parse_params<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|error| RpcError::invalid_params(error.to_string()))
}

/// One parsed JSON-RPC 2.0 request. `id == None` means a notification (no response).
struct RpcRequest {
    id: Option<Value>,
    method: String,
    params: Value,
}

fn parse_request(bytes: &[u8]) -> Result<RpcRequest, RpcError> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| RpcError::parse_error(error.to_string()))?;
    let Value::Object(mut object) = value else {
        return Err(RpcError::invalid_request("request must be a JSON object"));
    };
    match object.remove("jsonrpc") {
        Some(Value::String(version)) if version == JSONRPC_VERSION => {}
        _ => return Err(RpcError::invalid_request("jsonrpc must be \"2.0\"")),
    }
    let method = match object.remove("method") {
        Some(Value::String(method)) if !method.is_empty() => method,
        _ => return Err(RpcError::invalid_request("method must be a non-empty string")),
    };
    let id = match object.remove("id") {
        None => None,
        Some(Value::Null) => Some(Value::Null),
        Some(Value::String(id)) => Some(Value::String(id)),
        Some(Value::Number(id)) => Some(Value::Number(id)),
        Some(_) => {
            return Err(RpcError::invalid_request(
                "id must be a string, number, or null",
            ))
        }
    };
    let params = match object.remove("params") {
        None | Some(Value::Null) => Value::Object(serde_json::Map::new()),
        Some(params) => params,
    };
    Ok(RpcRequest { id, method, params })
}

async fn send_result_frame(
    tx: &mpsc::Sender<Outbound>,
    id: Value,
    result: Value,
    scope: &Scope,
) -> bool {
    let frame = ResultFrame {
        jsonrpc: JSONRPC_VERSION,
        id: &id,
        result,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => enqueue_frame(tx, bytes, scope).await,
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon result frame");
            false
        }
    }
}

async fn send_error_frame(
    tx: &mpsc::Sender<Outbound>,
    id: Value,
    error: &RpcError,
    scope: &Scope,
) -> bool {
    let frame = ErrorFrame {
        jsonrpc: JSONRPC_VERSION,
        id: &id,
        error,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => enqueue_frame(tx, bytes, scope).await,
        Err(serialization_error) => {
            tracing::error!(%serialization_error, "failed to serialize daemon error frame");
            true
        }
    }
}

async fn send_notification<P>(
    tx: &mpsc::Sender<Outbound>,
    scope: &Scope,
    method: &'static str,
    params: &P,
) -> bool
where
    P: Serialize,
{
    let frame = NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method,
        params,
    };
    match serde_json::to_vec(&frame) {
        Ok(bytes) => enqueue_frame(tx, bytes, scope).await,
        Err(error) => {
            tracing::error!(%error, "failed to serialize daemon notification frame");
            true
        }
    }
}

async fn enqueue_frame(tx: &mpsc::Sender<Outbound>, bytes: Vec<u8>, scope: &Scope) -> bool {
    if scope.cancellation().is_cancelled() {
        return tx.try_send(Outbound::Frame(bytes)).is_ok();
    }
    tokio::select! {
        biased;
        _ = scope.cancellation().cancelled() => false,
        sent = tx.send(Outbound::Frame(bytes)) => sent.is_ok(),
    }
}

/// Flushes every live connection's already-enqueued outbound frames (`DMN-API-05`
/// `DrainProducers`). Exited connections are skipped; a dead writer completes immediately.
pub(crate) async fn flush_connections(connections: Vec<Arc<ConnectionState>>) {
    let mut flushes = JoinSet::new();
    for state in connections {
        flushes.spawn(async move {
            state.flush_outbound().await;
        });
    }
    while flushes.join_next().await.is_some() {}
}

/// Drains queued lifecycle and status notifications through each live connection forwarder
/// (`DMN-API-05` `DrainObservers`). Nothing is replayed, fabricated, or closed, and no write
/// barrier is awaited here: queued notifications follow the normal bounded slow-client loss
/// rule instead of holding checkpoint preparation on a stalled socket.
pub(crate) async fn drain_observers(connections: Vec<Arc<ConnectionState>>) {
    let mut drains = JoinSet::new();
    for state in connections {
        drains.spawn(async move {
            state.drain_observer_notifications().await;
        });
    }
    while drains.join_next().await.is_some() {}
}

#[derive(Serialize)]
struct ResultFrame<'a, R: Serialize> {
    jsonrpc: &'static str,
    id: &'a Value,
    result: R,
}

#[derive(Serialize)]
struct ErrorFrame<'a> {
    jsonrpc: &'static str,
    id: &'a Value,
    error: &'a RpcError,
}

#[derive(Serialize)]
struct NotificationFrame<'a, P: Serialize> {
    jsonrpc: &'static str,
    method: &'static str,
    params: &'a P,
}

#[derive(Serialize)]
struct EventNotificationParams<'a, P: Serialize> {
    topic: &'static str,
    payload: &'a P,
}

/// `params` for `session.created` / `session.closed`; only the session id is exposed.
#[derive(Serialize)]
struct SessionNotificationParams<'a> {
    session_id: &'a SessionId,
}

/// `params` for `status.updated`; absent scope/key fields are omitted and no item snapshot leaks.
#[derive(Serialize)]
struct StatusNotificationParams<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a SessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<&'a str>,
}
/// `turn.chunk` preserves the existing payload and omits an absent call identity.
#[derive(Serialize)]
struct TurnChunkNotificationParams<'a> {
    session_id: &'a SessionId,
    agent_id: &'a rcode_protocol::AgentId,
    turn_id: &'a TurnId,
    #[serde(skip_serializing_if = "Option::is_none")]
    llm_call_id: Option<u64>,
    delta: &'a str,
}

/// Metadata-only projection for an accepted, call-identified LLM response.
#[derive(Serialize)]
struct TurnCallCompletedNotificationParams<'a> {
    session_id: &'a SessionId,
    agent_id: &'a rcode_protocol::AgentId,
    turn_id: &'a TurnId,
    llm_call_id: u64,
}

/// JSON-RPC 2.0 error payload with implementation-defined codes for daemon failures.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct RpcError {
    pub(crate) code: i64,
    pub(crate) message: String,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }

    fn parse_error(detail: impl Into<String>) -> Self {
        let detail: String = detail.into();
        Self::new(PARSE_ERROR, format!("invalid JSON: {detail}"))
    }

    fn invalid_request(detail: impl Into<String>) -> Self {
        Self::new(INVALID_REQUEST, detail)
    }

    fn method_not_found(method: &str) -> Self {
        Self::new(METHOD_NOT_FOUND, format!("method not found: {method}"))
    }

    fn invalid_params(detail: impl Into<String>) -> Self {
        Self::new(INVALID_PARAMS, detail)
    }
    fn fixed_invalid_params() -> Self {
        Self::new(INVALID_PARAMS, "invalid params")
    }

    fn local_transport_required() -> Self {
        Self::new(SERVER_ERROR, "official local transport required")
    }

    fn local_operation_failed() -> Self {
        Self::new(SERVER_ERROR, "local daemon operation failed")
    }

    fn watch_capacity_reached() -> Self {
        Self::new(SERVER_ERROR, "status watch capacity reached")
    }


    fn service_missing(service: &str) -> Self {
        Self::new(
            SERVER_ERROR,
            format!("required service is not registered: {service}"),
        )
    }

    fn frame_too_large(limit: usize) -> Self {
        Self::new(
            INVALID_REQUEST,
            format!("frame exceeds max_frame_bytes limit of {limit}"),
        )
    }

    fn connection_closed() -> Self {
        Self::new(
            CONNECTION_CLOSED,
            "connection closed before the turn completed",
        )
    }

    fn rate_limited() -> Self {
        Self::new(RATE_LIMITED, "request rate limit exceeded")
    }
}

impl From<CoreError> for RpcError {
    fn from(error: CoreError) -> Self {
        Self::new(SERVER_ERROR, error.to_string())
    }
}

impl From<serde_json::Error> for RpcError {
    fn from(error: serde_json::Error) -> Self {
        Self::new(INTERNAL_ERROR, error.to_string())
    }
}

#[cfg(test)]
mod call_completion_regressions {
    use super::*;

    fn completion(session_id: SessionId) -> LlmResponseCompletedEvent {
        LlmResponseCompletedEvent {
            session_id,
            agent_id: rcode_protocol::AgentId::new("agent-test"),
            turn_id: TurnId::new("turn-test"),
            llm_call_id: Some(7),
            message: rcode_protocol::DialogMessage::assistant("", Vec::new(), 0),
            finish_reason: rcode_protocol::FinishReason::Stop,
            usage: rcode_protocol::TokenUsage::default(),
        }
    }

    fn connection(
        capacity: usize,
        session_id: SessionId,
        cutoff: u64,
    ) -> (ConnectionState, mpsc::Receiver<Outbound>) {
        let (tx, rx) = mpsc::channel::<Outbound>(capacity);
        let (session_control, _session_control_rx) =
            mpsc::channel::<SessionControl>(1);
        let state = ConnectionState::new(tx, session_control);
        state.insert_session(session_id, cutoff);
        (state, rx)
    }

    #[test]
    fn call_completion_drops_when_outbound_queue_is_full_without_blocking() {
        let session_id = SessionId::new("session-test");
        let (state, mut rx) = connection(1, session_id.clone(), 0);
        assert!(state.tx.try_send(Outbound::Frame(vec![1])).is_ok());

        assert!(forward_call_completed(
            &state,
            1,
            &completion(session_id),
        ));
        assert!(matches!(rx.try_recv(), Ok(Outbound::Frame(frame)) if frame == vec![1]));
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn pre_cutoff_call_completion_is_suppressed() {
        let session_id = SessionId::new("session-test");
        let (state, mut rx) = connection(1, session_id.clone(), 5);

        assert!(forward_call_completed(
            &state,
            4,
            &completion(session_id.clone()),
        ));
        assert!(forward_call_completed(
            &state,
            5,
            &completion(session_id),
        ));
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}
