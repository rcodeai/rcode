//! Framed JSON-RPC 2.0 / NDJSON handling for the daemon.
//!
//! Requests, owner operations, event observation, and socket writes have independent lifetimes.

use crate::codec::{read_frame, FrameRead, FrameReader};
use crate::outbound::{
    OutboundQueue, ReliableNotificationWriteGate, ReliableNotificationWritePoll,
    MAX_FRAME_BYTES as OUTBOUND_MAX_FRAME_BYTES,
};
use crate::status_api::{self, Bar};
use crate::{
    lock_or_recover, next_turn_id, AdmittedWork, DaemonInner, IngressAdmissionFailure, IngressGate,
    MonotonicClock, SOURCE_FRONTEND,
};
use rcode_core::{
    ConfigReloadFailedEvent, ConfigReloadedEvent, ConfigRestartRequiredEvent, CoreError,
    CoreResult, EventBus, EventEnvelope, EventReceiver, EventTopic, Scope, ScopeFilter,
    ScopeId, TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED,
    TOPIC_CONFIG_RESTART_REQUIRED,
};
use rcode_protocol::{
    classify_command_name, complete_input_with_catalog_and_raw_syntax, operation_message_kinds,
    topics, ActivityCompletionPermit, ActivityCompletedEvent, ActivityStatus, CommandCaller,
    CommandCandidateValue, CommandCompletionContext, CommandConfirmation, CommandContext,
    CommandCandidateSource, CommandKind, CommandOptionArity, CommandRegistry, CommandTerminal,
    BalanceService, FrontendPresentationEvent, InjectionRequest,
    InjectionRole, InjectionTarget, LlmResponseChunkEvent, LlmResponseCompletedEvent,
    ImageAttachment, ImageInput, MetricsReader, ModelCatalogSnapshot, ModelCatalogUpdatedEvent, ModelFieldPatch, ModelPresets,
    OperationContext, OperationId, OperationIdIssuer, OperationMessage, OperationReloader,
    OperationResult, OperationSource, ProviderModelInfo, ProviderRegistry,
    RegisteredCommand, AgentId, SessionController, SessionCreatedEvent, SessionDeletedEvent,
    SessionId, SessionMetadataUpdatedEvent, SessionModelPatch, SessionStore,
    ApprovalBroker, ApprovalOperation, ApprovalOwner, ApprovalRequest,
    StatusBarUpdatedEvent, SubagentCompletedEvent, SubagentSpawnedEvent, ToolCallCompletedEvent,
    ToolCallStartedEvent, is_root_tool_presentation, ToolPresentation, TurnCompletedEvent, TurnId,
    SystemInjectionCommittedEvent, TurnInjectionUpdatedEvent, TurnStartedEvent,
    UserInjectionCommittedEvent, WorkspaceMoves, WorkspaceStorage, WorkspaceMovedEvent,
    SessionMovedEvent,
};
use rcode_workspace_trust_contract::{
    permission_suggestions, PermissionCommandAction, WorkspaceTrustGate,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::{self, Write};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex, Notify, Semaphore};
use tokio::time::timeout;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const JSONRPC_VERSION: &str = "2.0";
const MAX_IN_FLIGHT: usize = 64;
const SESSION_SUBSCRIPTION_CAPACITY: usize = 64;
const FORWARD_CONTROL_CAPACITY: usize = 64;
const STATUS_WATCH_CAPACITY: usize = 64;
const MAX_TURN_METRICS_PAGE_BYTES: usize = 128 * 1024;
const MAX_TURN_STATUS_RESPONSE_BYTES: usize = 128 * 1024;
const APPROVAL_PREVIEW_MAX_LIMIT: usize = 16_384;
const APPROVAL_PREVIEW_DEFAULT_LIMIT: usize = 16_384;
const EVENT_DEDUP_CAPACITY: usize = 256;

/// Private marker establishes a monotonic cutoff in the connection's one ordered event stream.
struct SubscriptionFence;
const SUBSCRIPTION_FENCE: EventTopic<SubscriptionFence> = EventTopic::new(
    "rcode.frontend_daemon.internal.subscription_fence",
    rcode_core::DeliveryMode::Broadcast,
);

/// One connection's response and notification queues plus its serialized observer controls.
pub(crate) struct ConnectionState {
    outbound: OutboundQueue,
    controls: mpsc::Sender<ForwardControl>,
    caller: Arc<CallerConnection>,
    source: OperationSource,
    approvals: Mutex<ApprovalState>,
}

struct ApprovalOwnership {
    scope_id: ScopeId,
    owner: ApprovalOwner,
}

#[derive(Default)]
struct ApprovalState {
    disconnected: bool,
    owners: HashMap<SessionId, ApprovalOwnership>,
}

#[derive(Default)]
struct PreviewState {
    current: Option<PreviewProof>,
    next_generation: u64,
    disconnected: bool,
    outbound_closed: bool,
}

struct PreviewProof {
    generation: u64,
    command_name: String,
    response_flushed: bool,
    published: bool,
}

struct CallerConnection {
    command_caller: AsyncMutex<CommandCaller>,
    preview: Mutex<PreviewState>,
    ingress: IngressGate,
    next_ticket: AtomicU64,
    serving_ticket: AtomicU64,
    last_read_generation: AtomicU64,
    turn_ready: Notify,
    outbound_close_ready: Notify,
}

impl CallerConnection {
    fn new(source: OperationSource, ingress: IngressGate) -> Self {
        Self {
            command_caller: AsyncMutex::new(CommandCaller::with_source(source)),
            preview: Mutex::new(PreviewState::default()),
            ingress,
            next_ticket: AtomicU64::new(0),
            serving_ticket: AtomicU64::new(0),
            last_read_generation: AtomicU64::new(0),
            turn_ready: Notify::new(),
            outbound_close_ready: Notify::new(),
        }
    }

    fn reserve_ticket(&self) -> u64 {
        self.next_ticket.fetch_add(1, Ordering::Relaxed)
    }

    async fn acquire_turn(self: &Arc<Self>, ticket: u64) -> CallerTurnGuard {
        loop {
            let notified = self.turn_ready.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.serving_ticket.load(Ordering::Acquire) == ticket {
                return CallerTurnGuard { connection: Arc::clone(self) };
            }
            notified.await;
        }
    }

    fn is_disconnected(&self) -> bool {
        lock_or_recover(&self.preview).disconnected
    }

    fn frame_generation(&self) -> Option<u64> {
        match self.last_read_generation.load(Ordering::Acquire) {
            0 => None,
            generation => Some(generation),
        }
    }

    fn match_confirmation(
        self: &Arc<Self>,
        frame_generation: Option<u64>,
        command_name: &str,
    ) -> Option<MatchedPreviewProof> {
        let generation = frame_generation?;
        let preview = lock_or_recover(&self.preview);
        if preview.disconnected || preview.outbound_closed {
            return None;
        }
        let current = preview.current.as_ref()?;
        if current.generation != generation
            || !current.published
            || current.command_name != command_name
        {
            return None;
        }
        Some(MatchedPreviewProof {
            connection: Arc::clone(self),
            generation,
            command_name: current.command_name.clone(),
            completed: false,
        })
    }

    fn begin_preview(
        self: &Arc<Self>,
        command_name: String,
        request_id: Value,
    ) -> Option<PreviewArmingAcknowledgement> {
        let ingress = lock_or_recover(&self.ingress.inner.state);
        if ingress.closed {
            return None;
        }
        let mut preview = lock_or_recover(&self.preview);
        if preview.disconnected || preview.outbound_closed {
            return None;
        }
        preview.current = None;
        let generation = preview.next_generation.checked_add(1)?;
        preview.next_generation = generation;
        preview.current = Some(PreviewProof {
            generation,
            command_name,
            response_flushed: false,
            published: false,
        });
        Some(PreviewArmingAcknowledgement {
            connection: Arc::clone(self),
            generation,
            request_id,
            completed: false,
        })
    }

    fn mark_preview_response_flushed(&self, generation: u64) -> bool {
        let ingress = lock_or_recover(&self.ingress.inner.state);
        if ingress.closed {
            return false;
        }
        let mut preview = lock_or_recover(&self.preview);
        if preview.disconnected || preview.outbound_closed {
            return false;
        }
        let Some(current) = preview.current.as_mut() else {
            return false;
        };
        if current.generation != generation || current.response_flushed {
            return false;
        }
        current.response_flushed = true;
        true
    }

    fn fail_preview(&self, generation: u64) -> bool {
        let mut preview = lock_or_recover(&self.preview);
        if !preview.current.as_ref().is_some_and(|current| current.generation == generation) {
            return false;
        }
        preview.current = None;
        true
    }

    fn clear_preview(&self) {
        lock_or_recover(&self.preview).current = None;
    }

    fn matches_confirmation(&self, generation: u64, command_name: &str) -> bool {
        let preview = lock_or_recover(&self.preview);
        !preview.disconnected
            && !preview.outbound_closed
            && preview.current.as_ref().is_some_and(|current| {
                current.generation == generation
                    && current.published
                    && current.command_name == command_name
            })
    }

    fn clear_preview_generation(&self, generation: u64, command_name: &str) {
        let mut preview = lock_or_recover(&self.preview);
        if preview.current.as_ref().is_some_and(|current| {
            current.generation == generation && current.command_name == command_name
        }) {
            preview.current = None;
        }
    }

    fn stop_ingress(self: &Arc<Self>) {
        let revoked = {
            let mut preview = lock_or_recover(&self.preview);
            let pending = preview.current.as_ref().is_some_and(|current| !current.published);
            if pending {
                preview.current = None;
                true
            } else {
                false
            }
        };
        if revoked {
            discard_confirmation_after_failed_preview(self);
        }
    }

    fn outbound_closed(self: &Arc<Self>) {
        let revoked = {
            let mut preview = lock_or_recover(&self.preview);
            preview.outbound_closed = true;
            let revoked = preview.current.is_some();
            preview.current = None;
            revoked
        };
        if revoked {
            discard_confirmation_after_failed_preview(self);
        }
        self.outbound_close_ready.notify_waiters();
    }

    async fn wait_outbound_closed(&self) {
        loop {
            let notified = self.outbound_close_ready.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            let closed = lock_or_recover(&self.preview).outbound_closed;
            if closed {
                return;
            }
            notified.await;
        }
    }

    fn disconnect(&self) {
        let mut preview = lock_or_recover(&self.preview);
        preview.disconnected = true;
        preview.current = None;
    }
}
struct ConfirmationReadyWriteGate {
    connection: Arc<CallerConnection>,
    generation: u64,
    started: bool,
}

impl ReliableNotificationWriteGate for ConfirmationReadyWriteGate {
    fn poll_write(
        &mut self,
        remaining: usize,
        attempt: &mut (dyn FnMut() -> Poll<io::Result<usize>> + '_),
    ) -> ReliableNotificationWritePoll {
        let ingress = lock_or_recover(&self.connection.ingress.inner.state);
        let mut preview = lock_or_recover(&self.connection.preview);
        let current = preview.current.as_ref().is_some_and(|current| {
            current.generation == self.generation
                && current.response_flushed
                && !current.published
        });
        if ingress.closed || preview.disconnected || preview.outbound_closed || !current {
            return if self.started {
                ReliableNotificationWritePoll::Abort
            } else {
                ReliableNotificationWritePoll::Skip
            };
        }
        let result = attempt();
        if let Poll::Ready(Ok(written)) = &result {
            if *written > 0 {
                self.started = true;
                if *written == remaining {
                    if let Some(current) = preview.current.as_mut() {
                        current.published = true;
                    }
                }
            }
        }
        ReliableNotificationWritePoll::Write(result)
    }
}

struct GenerationReader<R> {
    inner: R,
    caller: Arc<CallerConnection>,
}

impl<R: AsyncRead + Unpin> AsyncRead for GenerationReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let filled_before = buffer.filled().len();
        let preview = lock_or_recover(&this.caller.preview);
        let generation = if preview.disconnected || preview.outbound_closed {
            None
        } else {
            preview.current.as_ref()
                .filter(|current| current.published)
                .map(|current| current.generation)
        };
        let result = Pin::new(&mut this.inner).poll_read(cx, buffer);
        let read_bytes = match &result {
            Poll::Ready(Ok(())) => buffer.filled().len() > filled_before,
            _ => false,
        };
        if read_bytes {
            this.caller.last_read_generation.store(
                generation.unwrap_or(0),
                Ordering::Release,
            );
        }
        result
    }
}


fn discard_confirmation_after_failed_preview(connection: &Arc<CallerConnection>) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let connection = Arc::clone(connection);
    runtime.spawn(async move {
        let mut caller = connection.command_caller.lock().await;
        caller.discard_confirmation();
    });
}

struct MatchedPreviewProof {
    connection: Arc<CallerConnection>,
    generation: u64,
    command_name: String,
    completed: bool,
}

impl Drop for MatchedPreviewProof {
    fn drop(&mut self) {
        if !self.completed && self.connection.fail_preview(self.generation) {
            discard_confirmation_after_failed_preview(&self.connection);
        }
    }
}

struct PreviewArmingAcknowledgement {
    connection: Arc<CallerConnection>,
    generation: u64,
    request_id: Value,
    completed: bool,
}

impl PreviewArmingAcknowledgement {
    fn ready_notification(mut self) -> Option<(Arc<CallerConnection>, u64, Value)> {
        let ready = self.connection.mark_preview_response_flushed(self.generation);
        self.completed = true;
        if !ready {
            if self.connection.fail_preview(self.generation) {
                discard_confirmation_after_failed_preview(&self.connection);
            }
            return None;
        }
        Some((
            Arc::clone(&self.connection),
            self.generation,
            std::mem::take(&mut self.request_id),
        ))
    }
}

impl Drop for PreviewArmingAcknowledgement {
    fn drop(&mut self) {
        if !self.completed && self.connection.fail_preview(self.generation) {
            discard_confirmation_after_failed_preview(&self.connection);
        }
    }
}
struct CallerTurnGuard {
    connection: Arc<CallerConnection>,
}

impl Drop for CallerTurnGuard {
    fn drop(&mut self) {
        self.connection.serving_ticket.fetch_add(1, Ordering::Release);
        self.connection.turn_ready.notify_waiters();
    }
}

type FlushAcknowledgement = Box<dyn FnOnce() + Send>;


#[derive(Default)]
struct RequestDelivery {
    after_flush: Mutex<Option<FlushAcknowledgement>>,
}

impl RequestDelivery {
    fn acknowledge_after_flush(&self, acknowledgement: FlushAcknowledgement) {
        *lock_or_recover(&self.after_flush) = Some(acknowledgement);
    }

    fn take_acknowledgement(&self) -> Option<FlushAcknowledgement> {
        lock_or_recover(&self.after_flush).take()
    }
}

impl ConnectionState {
    fn new(
        outbound: OutboundQueue,
        controls: mpsc::Sender<ForwardControl>,
        source: OperationSource,
        ingress: IngressGate,
    ) -> Self {
        let caller = Arc::new(CallerConnection::new(source, ingress));
        let close_caller = Arc::clone(&caller);
        outbound.set_close_hook(Box::new(move || close_caller.outbound_closed()));
        Self { outbound, controls, caller, source, approvals: Mutex::new(ApprovalState::default()) }
    }

    fn close_approval_for_scope(&self, session_id: &SessionId, scope_id: ScopeId) {
        let owner = {
            let mut approvals = lock_or_recover(&self.approvals);
            if approvals
                .owners
                .get(session_id)
                .is_some_and(|entry| entry.scope_id == scope_id)
            {
                approvals.owners.remove(session_id)
            } else {
                None
            }
        };
        drop(owner);
    }

    fn close_approvals(&self) {
        let mut approvals = lock_or_recover(&self.approvals);
        approvals.disconnected = true;
        approvals.owners.clear();
    }
}

fn close_session_approval(state: &ConnectionState, session_id: &SessionId, scope_id: ScopeId) {
    state.close_approval_for_scope(session_id, scope_id);
}

#[cfg(test)]
pub(crate) fn close_connection_replies_for_test(state: &ConnectionState) {
    state.outbound.close();
}

/// Serves a stream whose supplied scope is also the event-bus root (used by stdio and tests).
pub(crate) async fn serve_connection<R, W>(
    inner: Arc<DaemonInner>,
    scope: Scope,
    reader: R,
    writer: W,
    setup_work: AdmittedWork,
) -> CoreResult<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    serve_connection_with_root(inner, scope.clone(), scope, reader, writer, setup_work).await
}

/// Serves one NDJSON stream. Owner tasks are deliberately detached from peer lifetime.
pub(crate) async fn serve_connection_with_root<R, W>(
    inner: Arc<DaemonInner>,
    scope: Scope,
    root_scope: Scope,
    reader: R,
    writer: W,
    setup_work: AdmittedWork,
) -> CoreResult<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let ingress = inner.ingress();
    if ingress.is_closed() {
        drop(setup_work);
        scope.cancellation().cancelled().await;
        return Ok(());
    }
    let subscriptions = ConnectionSubscriptions::subscribe(scope.event_bus())?;
    let outbound = OutboundQueue::new();
    let (control_tx, control_rx) = mpsc::channel(FORWARD_CONTROL_CAPACITY);
    let source = OperationSource::rpc();
    let state = Arc::new(ConnectionState::new(
        outbound.clone(),
        control_tx,
        source,
        ingress.clone(),
    ));
    inner.register_connection(&state);
    let mut forwarder = tokio::spawn(forward_events(
        Arc::clone(&state), subscriptions, control_rx, root_scope.clone(), ingress.clone(),
    ));
    let writer_outbound = outbound.clone();
    let writer_scope = scope.clone();
    let mut writer_task = tokio::spawn(async move {
        writer_outbound.run(writer, writer_scope).await
    });
    let clock: Arc<dyn MonotonicClock> = inner.clock();
    let bucket = scope.config_store().admit(|_| -> CoreResult<Arc<Mutex<crate::TokenBucket>>> {
        let config = inner.config();
        let bucket = Arc::new(Mutex::new(crate::TokenBucket::new(clock.now(), config.max_request_burst)));
        inner.register_bucket(&bucket);
        Ok(bucket)
    })??;
    drop(setup_work);

    let mut reader = FrameReader::new(GenerationReader {
        inner: reader,
        caller: Arc::clone(&state.caller),
    });
    let slots = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    let mut writer_finished = false;
    let mut queue_closed = false;
    loop {
        if ingress.is_closed() {
            state.caller.stop_ingress();
            scope.cancellation().cancelled().await;
            break;
        }
        let max_frame_bytes = inner.config().max_frame_bytes;
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            _ = ingress.wait_closed() => continue,
            _ = state.caller.wait_outbound_closed() => {
                queue_closed = true;
                break;
            },
            writer = &mut writer_task => {
                let _ = writer;
                writer_finished = true;
                break;
            },
            frame = read_frame(&mut reader, max_frame_bytes, || state.caller.frame_generation()) => match frame {
                Ok(FrameRead::Eof) => break,
                Ok(frame) => {
                    let (line, frame_generation) = match frame {
                        FrameRead::Line { line, generation } => (line, generation),
                        FrameRead::Oversized => {
                            #[cfg(test)]
                            before_frame_admission_for_test(&scope).await;
                            let admission = admit_frame(&inner, &scope, &clock, &bucket, &ingress);
                            #[cfg(test)]
                            after_frame_admission_for_test(&scope);
                            match admission {
                                FrameAdmission::Admitted(work) => {
                                    let _ = queue_error(&state, Value::Null, RpcError::invalid_request());
                                    drop(work);
                                }
                                FrameAdmission::RateLimited | FrameAdmission::Closed => {}
                            }
                            continue;
                        }
                        FrameRead::Eof => unreachable!(),
                    };
                    #[cfg(test)]
                    before_frame_admission_for_test(&scope).await;
                    let admission = admit_frame(&inner, &scope, &clock, &bucket, &ingress);
                    #[cfg(test)]
                    after_frame_admission_for_test(&scope);
                    let work = match admission {
                        FrameAdmission::Admitted(work) => work,
                        FrameAdmission::RateLimited => {
                            if let Ok(request) = parse_request(&line) {
                                if let Some(id) = request.id {
                                    let _ = queue_error(&state, id, RpcError::rate_limited());
                                }
                            }
                            continue;
                        }
                        FrameAdmission::Closed => continue,
                    };
                    if line.iter().all(u8::is_ascii_whitespace) {
                        drop(work);
                        continue;
                    }
                    let mut request = match parse_request(&line) {
                        Ok(request) => request,
                        Err((id, error)) => {
                            if id.is_some() {
                                let _ = queue_error(&state, id.unwrap_or(Value::Null), error);
                            }
                            drop(work);
                            continue;
                        }
                    };
                    let Some(slot) = Arc::clone(&slots).try_acquire_owned().ok() else {
                        if let Some(id) = request.id {
                            let _ = queue_error(&state, id, RpcError::capacity());
                        }
                        drop(work);
                        continue;
                    };
                    let command_execution = if request.method == "command.execute" {
                        let params_value = std::mem::replace(
                            &mut request.params,
                            Value::Object(serde_json::Map::new()),
                        );
                        let params = fixed_params::<ExecuteParams>(params_value);
                        let mut registry = None;
                        let mut caller_ticket = None;
                        let mut confirmation_proof = None;
                        let mut caller_bound = false;
                        if let Ok(params) = &params {
                            let effective = effective_command_registry(&scope);
                            let command_name = registered_caller_command_name(&effective, &params.input);
                            let is_confirmation = command_name.is_some()
                                && effective.confirmation(&params.input) == CommandConfirmation::Confirm;
                            caller_bound = command_name.is_some();
                            if request.id.is_some() {
                                if is_confirmation {
                                    let matched = command_name.as_deref().and_then(|name| {
                                        state.caller.match_confirmation(frame_generation, name)
                                    });
                                    let Some(matched) = matched else {
                                        if let Some(id) = request.id.clone() {
                                            let _ = queue_error(&state, id, fixed_value_error());
                                        }
                                        drop(work);
                                        continue;
                                    };
                                    confirmation_proof = Some(matched);
                                }
                                if caller_bound {
                                    caller_ticket = Some(state.caller.reserve_ticket());
                                }
                            }
                            registry = Some(effective);
                        }
                        if request.id.is_none() && caller_bound {
                            None
                        } else {
                            Some(CommandExecutionRequest {
                                params,
                                registry,
                                caller_ticket,
                                confirmation_proof,
                                request_id: request.id.clone(),
                            })
                        }
                    } else {
                        None
                    };
                    #[cfg(test)]
                    let handler_dispatch_gate = inner.handler_dispatch_gate();
                    let handler_state = Arc::clone(&state);
                    let request_root_scope = root_scope.clone();
                    let request_scope = scope.fork();
                    let notification_barrier = if request.id.is_some()
                        && matches!(request.method.as_str(),
                            "events.unsubscribe" | "status.top.unwatch" | "status.bottom.unwatch")
                    {
                        Some(handler_state.outbound.pause_notifications())
                    } else {
                        None
                    };
                    tokio::spawn(async move {
                        let _slot = slot;
                        #[cfg(test)]
                        if let Some(gate) = handler_dispatch_gate {
                            gate.park().await;
                        }
                        handle_request(
                            request,
                            handler_state,
                            request_scope,
                            request_root_scope,
                            work,
                            notification_barrier,
                            command_execution,
                        )
                        .await;
                    });
                }
                Err(error) => {
                    tracing::debug!(%error, "daemon client frame read failed");
                    break;
                }
            }
        }
    }

    // A peer loss closes only connection-local delivery. Detached owner calls keep their scope
    // and admitted-work permit until the owner returns and its reply enqueue is attempted.
    state.caller.disconnect();
    state.close_approvals();
    let disconnected_caller = Arc::clone(&state.caller);
    tokio::spawn(async move {
        let mut caller = disconnected_caller.command_caller.lock().await;
        caller.discard_confirmation();
    });
    let _ = state.controls.try_send(ForwardControl::Disconnect);
    outbound.close();
    drop(state);
    if timeout(Duration::from_secs(1), &mut forwarder).await.is_err() {
        forwarder.abort();
    }
    if !writer_finished {
        if queue_closed {
            writer_task.abort();
        } else if timeout(Duration::from_secs(1), &mut writer_task).await.is_err() {
            writer_task.abort();
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) trait FrameAdmissionProbe: Send + Sync {
    fn before_config_admit<'a>(&'a self) -> rcode_core::BoxFuture<'a, ()>;
    fn after_config_admit(&self);
}

#[cfg(test)]
async fn before_frame_admission_for_test(scope: &Scope) {
    if let Some(probe) = scope.service::<dyn FrameAdmissionProbe>() {
        probe.before_config_admit().await;
    }
}

#[cfg(test)]
fn after_frame_admission_for_test(scope: &Scope) {
    if let Some(probe) = scope.service::<dyn FrameAdmissionProbe>() {
        probe.after_config_admit();
    }
}

enum FrameAdmission {
    Admitted(AdmittedWork),
    RateLimited,
    Closed,
}

fn admit_frame(
    inner: &DaemonInner,
    scope: &Scope,
    clock: &Arc<dyn MonotonicClock>,
    bucket: &Arc<Mutex<crate::TokenBucket>>,
    ingress: &IngressGate,
) -> FrameAdmission {
    let admission = scope.config_store().admit(|_| -> CoreResult<FrameAdmission> {
        let config = inner.config();
        let now = clock.now();
        let admitted = ingress.try_admit_charged(|| {
            lock_or_recover(bucket).debit(
                now,
                config.max_requests_per_second,
                config.max_request_burst,
            )
        });
        Ok(match admitted {
            Ok(work) => FrameAdmission::Admitted(work),
            Err(IngressAdmissionFailure::Closed) => FrameAdmission::Closed,
            Err(IngressAdmissionFailure::RateLimited) => FrameAdmission::RateLimited,
        })
    });
    match admission {
        Ok(Ok(result)) => result,
        Ok(Err(error)) | Err(error) => {
            tracing::debug!(error = %error.diagnostic(), "daemon frame admission failed");
            FrameAdmission::RateLimited
        }
    }
}

async fn handle_request(
    request: RpcRequest,
    state: Arc<ConnectionState>,
    scope: Scope,
    root_scope: Scope,
    work: AdmittedWork,
    notification_barrier: Option<crate::outbound::NotificationBarrier>,
    command_execution: Option<CommandExecutionRequest>,
) {
    let id = request.id.clone();
    let forwarder_replied = id.is_some() && matches!(request.method.as_str(),
        "events.subscribe" | "events.unsubscribe" | "status.top.watch" | "status.bottom.watch" |
        "status.top.unwatch" | "status.bottom.unwatch");
    let delivery = RequestDelivery::default();
    let result = dispatch(
        request,
        &state,
        &scope,
        &root_scope,
        &delivery,
        command_execution,
    )
    .await;
    if let Some(id) = id {
        if forwarder_replied {
            if let Err(error) = result { let _ = queue_error(&state, id, error); }
        } else {
            match result {
                Ok(value) => { let _ = queue_result_after_flush(&state, id, value, delivery.take_acknowledgement()); }
                Err(error) => { let _ = queue_error(&state, id, error); }
            }
        }
    }
    drop(notification_barrier);
    drop(work);
}

fn parse_request(bytes: &[u8]) -> Result<RpcRequest, (Option<Value>, RpcError)> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| (Some(Value::Null), RpcError::parse_error()))?;
    let Value::Object(mut object) = value else { return Err((Some(Value::Null), RpcError::invalid_request())); };
    let id = match object.remove("id") {
        None => None,
        Some(Value::Null) => Some(Value::Null),
        Some(value @ Value::String(_)) | Some(value @ Value::Number(_)) => Some(value),
        Some(_) => return Err((Some(Value::Null), RpcError::invalid_request())),
    };
    if object.remove("jsonrpc") != Some(Value::String(JSONRPC_VERSION.to_string())) {
        return Err((Some(id.unwrap_or(Value::Null)), RpcError::invalid_request()));
    }
    let method = match object.remove("method") {
        Some(Value::String(method)) if !method.is_empty() => method,
        _ => return Err((Some(id.unwrap_or(Value::Null)), RpcError::invalid_request())),
    };
    let params = match object.remove("params") {
        None | Some(Value::Null) => Value::Object(serde_json::Map::new()),
        Some(params) => params,
    };
    if !object.is_empty() || !params.is_object() {
        return Err((Some(id.unwrap_or(Value::Null)), RpcError::invalid_request()));
    }
    Ok(RpcRequest { id, method, params })
}

struct RpcRequest {
    id: Option<Value>,
    method: String,
    params: Value,
}

#[derive(Serialize)]
struct ResultFrame<'a, T: Serialize> { jsonrpc: &'static str, id: &'a Value, result: &'a T }
#[derive(Serialize)]
struct ErrorFrame<'a> { jsonrpc: &'static str, id: &'a Value, error: &'a RpcError }
#[derive(Serialize)]
struct NotificationFrame<'a> { jsonrpc: &'static str, method: &'a str, params: &'a Value }

fn queue_result(state: &ConnectionState, id: Value, result: Value) -> bool {
    queue_result_after_flush(state, id, result, None)
}
fn queue_result_after_flush(
    state: &ConnectionState,
    id: Value,
    result: Value,
    after_flush: Option<FlushAcknowledgement>,
) -> bool {
    serialize_reply_after_flush(
        state,
        &ResultFrame { jsonrpc: JSONRPC_VERSION, id: &id, result: &result },
        after_flush,
    )
}
fn queue_error(state: &ConnectionState, id: Value, error: RpcError) -> bool {
    serialize_reply(state, &ErrorFrame { jsonrpc: JSONRPC_VERSION, id: &id, error: &error })
}
fn serialize_reply<T: Serialize>(state: &ConnectionState, value: &T) -> bool {
    serialize_reply_after_flush(state, value, None)
}
fn serialize_reply_after_flush<T: Serialize>(
    state: &ConnectionState,
    value: &T,
    after_flush: Option<FlushAcknowledgement>,
) -> bool {
    match serde_json::to_vec(value) {
        Ok(frame) => state.outbound.enqueue_reply_after_flush(frame, after_flush),
        Err(_) => { state.outbound.close(); false }
    }
}
fn queue_notification(state: &ConnectionState, method: &str, params: &Value, routes: HashSet<u64>) -> bool {
    match serde_json::to_vec(&NotificationFrame { jsonrpc: JSONRPC_VERSION, method, params }) {
        Ok(frame) => state.outbound.try_enqueue_notification(frame, routes),
        Err(_) => true,
    }
}
fn queue_confirmation_ready(
    outbound: &OutboundQueue,
    request_id: Value,
    caller: Arc<CallerConnection>,
    generation: u64,
) -> bool {
    let params = json!({"request_id": request_id});
    match serde_json::to_vec(&NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method: "command.confirmation_ready",
        params: &params,
    }) {
        Ok(frame) => outbound.enqueue_reliable_notification(
            frame,
            Box::new(ConfirmationReadyWriteGate {
                connection: caller,
                generation,
                started: false,
            }),
        ),
        Err(_) => {
            outbound.close();
            false
        }
    }
}
fn queue_presentation(
    state: &ConnectionState,
    session_id: &SessionId,
    scope_id: ScopeId,
    route_id: u64,
    params: &Value,
) -> bool {
    match serde_json::to_vec(&NotificationFrame {
        jsonrpc: JSONRPC_VERSION,
        method: EventName::FrontendPresentation.as_str(),
        params,
    }) {
        Ok(frame) => state.outbound.try_enqueue_presentation(
            frame,
            route_id,
            session_id.clone(),
            scope_id,
        ),
        Err(_) => true,
    }
}


fn parse_params<T: DeserializeOwned>(value: Value) -> Result<T, RpcError> {
    serde_json::from_value(value).map_err(|_| RpcError::invalid_params())
}

fn fixed_value_error() -> RpcError { RpcError::operation_failed(None) }

/// JSON-RPC error vocabulary; protocol errors stay fixed and business CoreErrors project safe Display text.
#[derive(Debug, Clone, Serialize)]
struct RpcError {
    code: i64,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}
impl RpcError {
    fn new(code: i64, message: &'static str) -> Self { Self { code, message: message.to_string(), data: None } }
    fn parse_error() -> Self { Self::new(-32700, "Parse error") }
    fn invalid_request() -> Self { Self::new(-32600, "Invalid Request") }
    fn method_not_found() -> Self { Self::new(-32601, "Method not found") }
    fn invalid_params() -> Self { Self::new(-32602, "Invalid params") }
    fn internal() -> Self { Self::new(-32603, "Internal error") }
    fn operation_failed(operation_id: Option<&OperationId>) -> Self {
        Self { code: -32000, message: "Operation failed".to_string(), data: operation_id.map(|id| json!({"operation_id": id})) }
    }
    fn business_failed(error: &CoreError, operation_id: Option<&OperationId>) -> Self {
        let message = rcode_protocol::redact_upstream_diagnostic(&error.to_string(), &[], 8192)
            .filter(|reason| !reason.trim().is_empty() && reason.len() <= 8192)
            .unwrap_or_else(|| "Operation failed".to_string());
        Self { code: -32000, message, data: operation_id.map(|id| json!({"operation_id": id})) }
    }
    fn rate_limited() -> Self { Self::new(-32029, "Rate limit exceeded") }
    fn capacity() -> Self { Self::new(-32030, "Request capacity exceeded") }
}

fn fixed_params<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> { parse_params(params) }

fn strict_empty(params: Value) -> Result<(), RpcError> {
    if params.as_object().is_some_and(|object| object.is_empty()) { Ok(()) } else { Err(RpcError::invalid_params()) }
}


fn operation_issuer(scope: &Scope) -> Result<Arc<OperationIdIssuer>, RpcError> {
    scope.service::<OperationIdIssuer>().ok_or_else(RpcError::internal)
}
fn operation_context(scope: &Scope, source: OperationSource) -> Result<(OperationId, OperationContext), RpcError> {
    let id = operation_issuer(scope)?.issue().map_err(|_| RpcError::internal())?;
    Ok((id.clone(), OperationContext::new(id).with_source(source)))
}
fn operation_result_value<T: Serialize>(value: &OperationResult<T>) -> Result<Value, RpcError> {
    serde_json::to_value(value).map_err(|_| RpcError::internal())
}
#[derive(Serialize)]
struct ProviderCatalogSummary<'a> {
    provider_id: &'a str,
    state: &'static str,
    model_count: usize,
}

#[derive(Serialize)]
struct ProviderCatalogSummaryList<'a> {
    providers: Vec<ProviderCatalogSummary<'a>>,
}

fn provider_catalog_summary(snapshot: &ModelCatalogSnapshot) -> ProviderCatalogSummaryList<'_> {
    ProviderCatalogSummaryList {
        providers: snapshot
            .providers
            .iter()
            .map(|provider| ProviderCatalogSummary {
                provider_id: &provider.provider_id,
                state: provider.state_name(),
                model_count: provider.models.len(),
            })
            .collect(),
    }
}

#[derive(Serialize)]
struct ProviderCatalogModels<'a> {
    provider_id: &'a str,
    state: &'static str,
    models: &'a [ProviderModelInfo],
}

#[derive(Serialize)]
struct ProviderCatalogModelsList<'a> {
    providers: Vec<ProviderCatalogModels<'a>>,
}

fn provider_catalog_models<'a>(
    snapshot: &'a ModelCatalogSnapshot,
    selected_provider: Option<&str>,
) -> ProviderCatalogModelsList<'a> {
    ProviderCatalogModelsList {
        providers: snapshot
            .providers
            .iter()
            .filter(|provider| {
                selected_provider.map_or(true, |selected| provider.provider_id == selected)
            })
            .map(|provider| ProviderCatalogModels {
                provider_id: &provider.provider_id,
                state: provider.state_name(),
                models: &provider.models,
            })
            .collect(),
    }
}

fn model_catalog_snapshot(scope: &Scope) -> ModelCatalogSnapshot {
    scope
        .service::<ProviderRegistry>()
        .map_or_else(ModelCatalogSnapshot::default, |registry| {
            registry.model_catalog_snapshot()
        })
}

async fn model_catalog_refresh(
    scope: &Scope,
    root_scope: &Scope,
    source: OperationSource,
    params: Value,
) -> Result<Value, RpcError> {
    let ModelProviderParams { provider } = fixed_params(params)?;
    let registry = scope.service::<ProviderRegistry>();
    let current = registry.as_ref().map_or_else(ModelCatalogSnapshot::default, |registry| {
        registry.model_catalog_snapshot()
    });
    if provider.as_ref().is_some_and(|provider_id| {
        !current.providers.iter().any(|provider| provider.provider_id == *provider_id)
    }) {
        return Err(RpcError::invalid_params());
    }

    let (operation_id, operation) = operation_context(scope, source)?;
    let completion = operation.take_completion();
    let refreshed = match registry {
        Some(registry) => registry.refresh_model_catalog(root_scope, provider.as_deref()).await,
        None => Ok(ModelCatalogSnapshot::default()),
    };
    let (status, content) = match &refreshed {
        Ok(snapshot) => snapshot.refresh_summary(),
        Err(CoreError::Cancelled) => (
            ActivityStatus::Cancelled,
            "Model catalog refresh cancelled.".to_string(),
        ),
        Err(_) => (
            ActivityStatus::Failed,
            "Model catalog refresh failed.".to_string(),
        ),
    };
    if let Some(completion) = completion {
        publish_model_catalog_refresh_completion(
            root_scope,
            source,
            &operation_id,
            completion,
            status,
            content,
        )
        .await;
    }

    match refreshed {
        Ok(snapshot) => operation_result_value(&OperationResult {
            operation_id,
            outcome: provider_catalog_summary(&snapshot),
        }),
        Err(error) => Err(action_error(&operation_id, error)),
    }
}

async fn publish_model_catalog_refresh_completion(
    root_scope: &Scope,
    source: OperationSource,
    operation_id: &OperationId,
    completion: ActivityCompletionPermit,
    status: ActivityStatus,
    content: String,
) {
    let (message, event) = completion.into_message_and_event(
        operation_message_kinds::MODEL_CATALOG_REFRESH.to_string(),
        status,
        None,
        operation_message_kinds::MODEL_CATALOG_REFRESH,
        content,
    );
    if let Err(error) = root_scope
        .event_bus()
        .publish(
            &topics::ACTIVITY_COMPLETED,
            root_scope,
            source.to_string(),
            Some(operation_id.as_str().to_owned()),
            event,
        )
        .await
    {
        tracing::warn!(error = %error.diagnostic(), "daemon model catalog refresh activity publication failed");
    }
    if let Err(error) = message.publish(root_scope).await {
        tracing::warn!(error = %error.diagnostic(), "daemon model catalog refresh message publication failed");
    }
}

// Spec: DMN-API-03 / PROTO-API-05 / BAL-API-05. The daemon owns the outer action;
// the administration service never receives its completion authority.
async fn balance_rebalance(
    root: &Scope,
    source: OperationSource,
    params: Value,
) -> Result<Value, RpcError> {
    let ModelProviderParams { provider } = fixed_params(params)?;
    let service = root.service::<dyn BalanceService>().ok_or_else(fixed_value_error)?;
    if provider.is_some() {
        service.show(root, provider.as_deref(), None).await.map_err(|error| RpcError::business_failed(&error, None))?;
    }
    let (operation_id, operation) = operation_context(root, source)?;
    let completion = operation.take_completion();
    let result = service.rebalance(root, provider.as_deref()).await;
    let (status, content) = match &result {
        Ok(outcome) => (
            if outcome.pending > 0 { ActivityStatus::Partial } else if outcome.moved == 0 { ActivityStatus::NoOp } else { ActivityStatus::Succeeded },
            outcome.message(),
        ),
        Err(CoreError::Cancelled) => (ActivityStatus::Cancelled, "Balance rebalance cancelled.".to_string()),
        Err(_) => (ActivityStatus::Failed, "Balance rebalance failed.".to_string()),
    };
    if let Some(completion) = completion {
        let (message, event) = completion.into_message_and_event(
            operation_message_kinds::BALANCE_REBALANCE.to_string(), status, None,
            operation_message_kinds::BALANCE_REBALANCE, content,
        );
        if let Err(error) = root.event_bus().publish(
            &topics::ACTIVITY_COMPLETED, root, source.to_string(),
            Some(operation_id.as_str().to_owned()), event,
        ).await {
            tracing::warn!(error = %error.diagnostic(), "daemon rebalance activity publication failed");
        }
        if let Err(error) = message.publish(root).await {
            tracing::warn!(error = %error.diagnostic(), "daemon rebalance message publication failed");
        }
    }
    match result {
        Ok(outcome) => operation_result_value(&OperationResult { operation_id, outcome }),
        Err(error) => Err(action_error(&operation_id, error)),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageParams {
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    refresh: bool,
}

fn action_error(operation_id: &OperationId, error: CoreError) -> RpcError { RpcError::business_failed(&error, Some(operation_id)) }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyParams {}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionParams { session_id: SessionId }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalResponseParams {
    request_id: String,
    allow: bool,
    #[serde(default, deserialize_with = "deserialize_present")]
    what_to_do_instead: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalPreviewReadParams {
    session_id: SessionId,
    request_id: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    offset_chars: Option<usize>,
    #[serde(default, deserialize_with = "deserialize_present")]
    limit: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubagentViewParams { session_id: SessionId, child_agent_id: AgentId }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolListParams {
    session_id: SessionId,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolViewParams {
    session_id: SessionId,
    execution_id: String,
    #[serde(default)]
    offset_chars: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TurnStatusParams {
    session_id: SessionId,
    record_id: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    interval_index: Option<u32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateParams { #[serde(default)] title: Option<String>, #[serde(default)] metadata: BTreeMap<String, String>, #[serde(default)] directory: Option<String>, #[serde(default)] role: Option<String> }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceMoveParams { source_directory: String, destination_directory: String }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionMoveParams { session_id: SessionId, destination_directory: String }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CloseParams { session_id: SessionId, #[serde(default)] reason: Option<String> }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteParams { session_id: SessionId, confirm: bool }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitParams { session_id: SessionId, input: String, #[serde(default)] images: Vec<ImageAttachment> }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetryParams { session_id: SessionId }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelParams { session_id: SessionId, #[serde(default)] turn_id: Option<TurnId> }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionTargetParams {
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionEnqueueParams {
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
    role: InjectionRole,
    content: String,
    #[serde(default)]
    timeout_ms: Option<u64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionBatchParams {
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
    requests: Vec<InjectionRequest>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionPopParams {
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
    role: InjectionRole,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InjectionRemoveParams {
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
    id: String,
}
fn injection_target(
    session_id: SessionId,
    agent_id: AgentId,
    execution_id: String,
) -> InjectionTarget {
    InjectionTarget {
        session_id,
        agent_id,
        execution_id,
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecuteParams {
    input: String,
    #[serde(default)]
    session_id: Option<SessionId>,
}
struct CommandExecutionRequest {
    params: Result<ExecuteParams, RpcError>,
    registry: Option<CommandRegistry>,
    caller_ticket: Option<u64>,
    confirmation_proof: Option<MatchedPreviewProof>,
    request_id: Option<Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompleteParams { input: String, #[serde(default)] cursor: Option<usize>, #[serde(default)] session_id: Option<SessionId> }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelProviderParams {
    #[serde(default)]
    provider: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MetricsParams {
    session_id: SessionId,
    #[serde(default, deserialize_with = "deserialize_present")]
    after_record_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    limit: Option<usize>,
}

fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn deserialize_double_option<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where D: serde::Deserializer<'de>, T: Deserialize<'de> {
    Option::<T>::deserialize(deserializer).map(Some)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateModelParams {
    session_id: SessionId,
    #[serde(default, deserialize_with = "deserialize_double_option")] model: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")] fallbacks: Option<Option<Vec<String>>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum SelectorScope { Session(SessionId), Global, Workspace(SessionId) }
#[derive(Clone)]
struct Selector { scope: SelectorScope, events: Vec<EventName> }
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum EventName { Created, Closed, Deleted, MetadataUpdated, TurnStarted, TurnCompleted, TurnInjectionUpdated, TurnInjectionUserCommitted, TurnInjectionSystemCommitted, TurnChunk, TurnCallCompleted, Tool, ToolPresentationStarted, ToolPresentationUpdated, ToolPresentationCompleted, Subagent, Activity, OperationMessage, ConfigReloaded, ConfigReloadFailed, ConfigRestartRequired, StatusUpdated, FrontendPresentation, ModelsUpdated, WorkspaceMoved, SessionMoved }
impl EventName {
    fn as_str(self) -> &'static str { match self {
        Self::Created => "session.created", Self::Closed => "session.closed", Self::Deleted => "session.deleted",
        Self::MetadataUpdated => "session.metadata_updated", Self::TurnStarted => "session.turn.started",
        Self::TurnCompleted => "session.turn.completed",
        Self::TurnInjectionUpdated => "turn.injection.updated",
        Self::TurnInjectionUserCommitted => "turn.injection.user_committed",
        Self::TurnInjectionSystemCommitted => "turn.injection.system_committed",
        Self::TurnChunk => "turn.chunk",
        Self::TurnCallCompleted => "turn.call.completed", Self::Tool => "tool.event",
        Self::ToolPresentationStarted => "tool.presentation.started",
        Self::ToolPresentationUpdated => "tool.presentation.updated",
        Self::ToolPresentationCompleted => "tool.presentation.completed",
        Self::Subagent => "subagent.event",
        Self::Activity => "activity.completed", Self::OperationMessage => "operation.message", Self::ConfigReloaded => "config.reloaded",
        Self::ConfigReloadFailed => "config.reload.failed", Self::ConfigRestartRequired => "config.restart_required",
        Self::StatusUpdated => "status.updated", Self::FrontendPresentation => "frontend.presentation",
        Self::ModelsUpdated => "models.updated",
        Self::WorkspaceMoved => "workspace.moved", Self::SessionMoved => "session.moved",
    } }
    fn parse(name: &str, global: bool) -> Option<Self> {
        let event = match name {
            "session.created" => Self::Created, "session.closed" => Self::Closed, "session.deleted" => Self::Deleted,
            "session.metadata_updated" => Self::MetadataUpdated, "session.turn.started" => Self::TurnStarted,
            "session.turn.completed" => Self::TurnCompleted,
            "turn.injection.updated" => Self::TurnInjectionUpdated,
            "turn.injection.user_committed" => Self::TurnInjectionUserCommitted,
            "turn.injection.system_committed" => Self::TurnInjectionSystemCommitted,
            "turn.chunk" => Self::TurnChunk,
            "turn.call.completed" => Self::TurnCallCompleted, "tool.event" => Self::Tool,
            "tool.presentation.started" => Self::ToolPresentationStarted,
            "tool.presentation.updated" => Self::ToolPresentationUpdated,
            "tool.presentation.completed" => Self::ToolPresentationCompleted,
            "subagent.event" => Self::Subagent, "activity.completed" => Self::Activity, "operation.message" => Self::OperationMessage,
            "config.reloaded" => Self::ConfigReloaded, "config.reload.failed" => Self::ConfigReloadFailed,
            "config.restart_required" => Self::ConfigRestartRequired, "status.updated" => Self::StatusUpdated,
            "frontend.presentation" => Self::FrontendPresentation,
            "models.updated" => Self::ModelsUpdated,
            "workspace.moved" => Self::WorkspaceMoved, "session.moved" => Self::SessionMoved,
            _ => return None,
        };
        if global && !matches!(event, Self::Activity | Self::OperationMessage | Self::ConfigReloaded | Self::ConfigReloadFailed | Self::ConfigRestartRequired | Self::StatusUpdated | Self::ModelsUpdated | Self::WorkspaceMoved | Self::SessionMoved) { return None; }
        if !global && matches!(event, Self::ConfigReloaded | Self::ConfigReloadFailed | Self::ConfigRestartRequired | Self::OperationMessage | Self::ModelsUpdated | Self::WorkspaceMoved | Self::SessionMoved) { return None; }
        Some(event)
    }
}
// Spec: DMN-API-03 (DMN-ACC-26). Exactly one scope selector and its own event allowlist.
fn parse_selector(value: Value) -> Result<Selector, RpcError> {
    let object = value.as_object().ok_or_else(RpcError::invalid_params)?;
    let global = object.get("global");
    let session = object.get("session_id");
    let workspace = object.get("workspace_session_id");
    let (scope, is_global, is_workspace) = match (session, global, workspace) {
        (Some(Value::String(id)), None, None) => (SelectorScope::Session(SessionId::new(id.clone())), false, false),
        (None, Some(Value::Bool(true)), None) => (SelectorScope::Global, true, false),
        (None, None, Some(Value::String(id))) => (SelectorScope::Workspace(SessionId::new(id.clone())), false, true),
        _ => return Err(RpcError::invalid_params()),
    };
    if object.len() != 2 { return Err(RpcError::invalid_params()); }
    let names = object.get("events").and_then(Value::as_array).filter(|items| !items.is_empty()).ok_or_else(RpcError::invalid_params)?;
    let mut seen = HashSet::new();
    let mut events = Vec::with_capacity(names.len());
    for name in names {
        let Some(name) = name.as_str() else { return Err(RpcError::invalid_params()); };
        let parsed = if is_workspace {
            EventName::parse(name, true).filter(|event| matches!(event, EventName::OperationMessage | EventName::Activity))
        } else {
            EventName::parse(name, is_global)
        };
        let Some(event) = parsed else { return Err(RpcError::invalid_params()); };
        if !seen.insert(event) { return Err(RpcError::invalid_params()); }
        events.push(event);
    }
    Ok(Selector { scope, events })
}

fn selector_value(selector: &Selector) -> Value {
    let events: Vec<&str> = selector.events.iter().map(|event| event.as_str()).collect();
    match &selector.scope {
        SelectorScope::Session(session_id) => json!({"scope":{"session_id":session_id},"events":events}),
        SelectorScope::Global => json!({"scope":{"global":true},"events":events}),
        SelectorScope::Workspace(session_id) => json!({"scope":{"workspace_session_id":session_id},"events":events}),
    }
}
async fn dispatch(
    request: RpcRequest,
    state: &ConnectionState,
    scope: &Scope,
    root_scope: &Scope,
    delivery: &RequestDelivery,
    command_execution: Option<CommandExecutionRequest>,
) -> Result<Value, RpcError> {
    let RpcRequest { id, method, params } = request;
    if id.is_none() && matches!(method.as_str(),
        "events.subscribe" | "events.unsubscribe" |
        "status.top.watch" | "status.bottom.watch" | "status.top.unwatch" | "status.bottom.unwatch" |
        "command.list" | "command.complete" | "approval.subscribe" | "approval.unsubscribe") {
        return Ok(Value::Null);
    }
    if matches!(method.as_str(), "command.execute" | "status.top.get" | "status.bottom.get") {
        if let Some(runtime) = scope.service::<dyn rcode_protocol::ContextRuntime>() {
            runtime.bind_frontend(root_scope, scope).map_err(|_| fixed_value_error())?;
        }
    }


    match method.as_str() {
        "approval.subscribe" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let initial = controller
                .read_live_session_status(&session_id, false)
                .await
                .map_err(|_| fixed_value_error())?
                .ok_or_else(fixed_value_error)?;
            let live_scope = initial.scope_id;
            let broker = scope.service::<ApprovalBroker>().ok_or_else(fixed_value_error)?;
            {
                let mut approvals = lock_or_recover(&state.approvals);
                if approvals.disconnected
                    || approvals
                        .owners
                        .get(&session_id)
                        .is_some_and(|entry| entry.scope_id == live_scope)
                {
                    return Err(fixed_value_error());
                }
                let stale = approvals.owners.remove(&session_id);
                drop(stale);
                let owner = broker.subscribe_session(session_id.clone()).map_err(|_| fixed_value_error())?;
                approvals.owners.insert(
                    session_id.clone(),
                    ApprovalOwnership { scope_id: live_scope, owner },
                );
            }
            let live = controller.read_live_session_status(&session_id, false).await;
            if !matches!(live, Ok(Some(status)) if status.scope_id == live_scope) {
                close_session_approval(state, &session_id, live_scope);
                return Err(fixed_value_error());
            }
            if !lock_or_recover(&state.approvals)
                .owners
                .get(&session_id)
                .is_some_and(|entry| entry.scope_id == live_scope)
            {
                return Err(fixed_value_error());
            }
            Ok(json!({}))
        }
        "approval.list" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let requests = approval_snapshot(state, scope, &session_id).await?;
            let Some(id) = id.as_ref() else {
                return Ok(Value::Null);
            };
            if !result_frame_fits(id, &requests) {
                let paged: Vec<PagedApprovalRequest<'_>> = requests
                    .iter()
                    .map(|request| PagedApprovalRequest {
                        request_id: &request.request_id,
                        session_id: &request.session_id,
                        agent_id: &request.agent_id,
                        turn_id: &request.turn_id,
                        call_id: &request.call_id,
                        description: &request.description,
                        operation: &request.operation,
                        preview_paged: request.preview.is_some().then_some(true),
                    })
                    .collect();
                return serde_json::to_value(paged).map_err(|_| RpcError::internal());
            }
            serde_json::to_value(&requests).map_err(|_| RpcError::internal())
        }
        "approval.preview.read" => {
            let ApprovalPreviewReadParams {
                session_id,
                request_id,
                offset_chars,
                limit,
            } = fixed_params(params)?;
            let limit = limit.unwrap_or(APPROVAL_PREVIEW_DEFAULT_LIMIT);
            if !(1..=APPROVAL_PREVIEW_MAX_LIMIT).contains(&limit) {
                return Err(RpcError::invalid_params());
            }
            let preview_json =
                approval_preview_json(state, scope, &session_id, &request_id).await?;
            let page = preview_page(preview_json.as_ref(), offset_chars.unwrap_or(0), limit)?;
            serde_json::to_value(page).map_err(|_| RpcError::internal())
        }
        "approval.respond" => {
            let ApprovalResponseParams { request_id, allow, what_to_do_instead } = fixed_params(params)?;
            let (session_id, owner_scope) = {
                let approvals = lock_or_recover(&state.approvals);
                approvals.owners.iter()
                    .find(|(_, entry)| entry.owner.contains_request(&request_id))
                    .map(|(session_id, entry)| (session_id.clone(), entry.scope_id))
                    .ok_or_else(fixed_value_error)?
            };
            let controller = session_controller(scope)?;
            match controller
                .read_live_session_status(&session_id, false)
                .await
                .map_err(|_| fixed_value_error())?
            {
                Some(status) if status.scope_id == owner_scope => {}
                Some(_) => return Err(fixed_value_error()),
                None => {
                    close_session_approval(state, &session_id, owner_scope);
                    return Err(fixed_value_error());
                }
            }
            let approvals = lock_or_recover(&state.approvals);
            let entry = approvals
                .owners
                .get(&session_id)
                .filter(|entry| entry.scope_id == owner_scope)
                .ok_or_else(fixed_value_error)?;
            entry.owner.respond(&request_id, allow, what_to_do_instead).map_err(|_| fixed_value_error())?;
            Ok(json!({}))
        }
        "approval.unsubscribe" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let ownership = lock_or_recover(&state.approvals).owners.remove(&session_id).ok_or_else(fixed_value_error)?;
            ownership.owner.unsubscribe();
            Ok(json!({}))
        }
        "health" => {
            strict_empty(params)?;
            let metrics = scope.service::<dyn MetricsReader>().map(|reader| reader.global_snapshot());
            serde_json::to_value(json!({"status":"ok","config_version":scope.config().version(),"metrics":metrics}))
                .map_err(|_| RpcError::internal())
        }
        "session.create" => {
            let params: CreateParams = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.create_session(
                operation,
                params.title,
                Vec::new(),
                params.metadata,
                params.directory.map(std::path::PathBuf::from),
                params.role,
            ).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "session.list" => {
            strict_empty(params)?;
            let sessions = if let Some(controller) = scope.service::<dyn SessionController>() {
                controller.list_active_sessions().await.map_err(|_| RpcError::internal())?
            } else if let Some(store) = scope.service::<dyn SessionStore>() {
                store.list_sessions().await.map_err(|_| RpcError::internal())?
            } else {
                return Err(RpcError::internal());
            };
            serde_json::to_value(sessions).map_err(|_| RpcError::internal())
        }
        "workspace.list" => {
            strict_empty(params)?;
            let storage = root_scope.service::<dyn WorkspaceStorage>().ok_or_else(fixed_value_error)?;
            let entries = storage.list().await.map_err(|error| RpcError::business_failed(&error, None))?;
            let rows: Vec<Value> = entries.into_iter().map(|entry| json!({
                "workspace_id": entry.id,
                "directory": entry.directory,
            })).collect();
            serde_json::to_value(rows).map_err(|_| RpcError::internal())
        }
        "workspace.move" => {
            let WorkspaceMoveParams { source_directory, destination_directory } = fixed_params(params)?;
            let moves = root_scope.service::<dyn WorkspaceMoves>().ok_or_else(fixed_value_error)?;
            let (operation_id, operation) = operation_context(root_scope, state.source)?;
            match moves.move_workspace(
                operation,
                std::path::Path::new(&source_directory),
                std::path::Path::new(&destination_directory),
            ).await {
                Ok(result) => operation_result_value(&OperationResult {
                    operation_id: result.operation_id,
                    outcome: rcode_protocol::MoveOutcome {
                        value: json!({
                            "workspace_id": result.outcome.value.id,
                            "directory": result.outcome.value.directory,
                        }),
                        durability_warning: result.outcome.durability_warning,
                    },
                }),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "session.move" => {
            let SessionMoveParams { session_id, destination_directory } = fixed_params(params)?;
            let moves = root_scope.service::<dyn WorkspaceMoves>().ok_or_else(fixed_value_error)?;
            let (operation_id, operation) = operation_context(root_scope, state.source)?;
            match moves.move_session(
                operation,
                &session_id,
                std::path::Path::new(&destination_directory),
            ).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "session.stored.list" => {
            fixed_params::<EmptyParams>(params)?;
            status_api::list_stored(scope).await.map_err(|error| RpcError::business_failed(&error, None))
        }
        "session.attach" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.attach_session(operation, &session_id).await {
                Ok(result) => {
                    let outcome = status_api::project_attached_session(&result.outcome);
                    serde_json::to_value(OperationResult { operation_id: result.operation_id, outcome }).map_err(|_| RpcError::internal())
                }
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "session.close" => {
            let CloseParams { session_id, reason } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            let closing_scope = controller
                .read_live_session_status(&session_id, false)
                .await
                .ok()
                .flatten()
                .map(|status| status.scope_id);
            match controller.close_session(operation, &session_id, reason.unwrap_or_default()).await {
                Ok(result) => {
                    if result.outcome.closed {
                        if let Some(scope_id) = closing_scope {
                            close_session_approval(state, &session_id, scope_id);
                        }
                    }
                    operation_result_value(&result)
                }
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "session.delete" => {
            let DeleteParams { session_id, confirm } = fixed_params(params)?;
            if !confirm { return Err(RpcError::invalid_params()); }
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.delete_session_confirmed(operation, &session_id).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "session.update_model" => {
            let UpdateModelParams { session_id, model, fallbacks } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let uses_alias = model.as_ref().and_then(|value| value.as_ref()).is_some_and(|value| value.starts_with('@'))
                || fallbacks.as_ref().and_then(|value| value.as_ref())
                    .is_some_and(|values| values.iter().any(|value| value.starts_with('@')));
            let aliases = if uses_alias {
                let sessions = controller.list_active_sessions().await.map_err(|_| RpcError::internal())?;
                let session = sessions.into_iter().find(|session| session.session_id == session_id)
                    .ok_or_else(RpcError::invalid_params)?;
                session.extra.get(rcode_protocol::session_metadata_keys::SESSION_SETTINGS)
                    .and_then(|settings| settings.get("agent_runtime.model_presets"))
                    .cloned().map(serde_json::from_value)
                    .transpose().map_err(|_| RpcError::invalid_params())?
                    .unwrap_or_default()
            } else {
                BTreeMap::new()
            };
            let presets = ModelPresets::new(aliases).map_err(|_| RpcError::invalid_params())?;
            let mut tail = Vec::new();
            let mut aliased = false;
            let primary = match model {
                None => ModelFieldPatch::Preserve,
                Some(None) => ModelFieldPatch::Clear,
                Some(Some(model)) => {
                    aliased = model.starts_with('@');
                    let mut resolved = presets.resolve(&model).map_err(|_| RpcError::invalid_params())?.into_iter();
                    let first = resolved.next().expect("model selection is nonempty");
                    tail.extend(resolved);
                    ModelFieldPatch::Set(first)
                }
            };
            let fallbacks = match fallbacks {
                None if !tail.is_empty() => ModelFieldPatch::Prepend(tail),
                None => ModelFieldPatch::Preserve,
                Some(None) if !tail.is_empty() => ModelFieldPatch::PrependReset(tail),
                Some(None) => ModelFieldPatch::Clear,
                Some(Some(values)) => {
                    for value in values {
                        aliased |= value.starts_with('@');
                        tail.extend(presets.resolve(&value).map_err(|_| RpcError::invalid_params())?);
                    }
                    if aliased {
                        let mut unique = Vec::new();
                        for target in tail {
                            if !matches!(&primary, ModelFieldPatch::Set(model) if *model == target)
                                && !unique.contains(&target)
                            {
                                unique.push(target);
                            }
                        }
                        if matches!(&primary, ModelFieldPatch::Set(_)) {
                            ModelFieldPatch::Set(unique)
                        } else {
                            ModelFieldPatch::SetResolved(unique)
                        }
                    } else {
                        ModelFieldPatch::Set(tail)
                    }
                }
            };
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.patch_session_model(operation, &session_id, SessionModelPatch { primary, fallbacks }).await {
                Ok(result) => {
                    let result = OperationResult { operation_id: result.operation_id, outcome: result.outcome.meta };
                    operation_result_value(&result)
                }
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
"provider.list" => {
    strict_empty(params)?;
    let snapshot = model_catalog_snapshot(scope);
    serde_json::to_value(provider_catalog_summary(&snapshot)).map_err(|_| RpcError::internal())
}
        "provider.usage" => {
            let UsageParams { provider, refresh } = fixed_params(params)?;
            let usage = root_scope.service::<ProviderRegistry>()
                .and_then(|registry| registry.usage()).ok_or_else(fixed_value_error)?;
            let snapshot = usage.query(root_scope, provider.as_deref(), refresh).await
                .map_err(|error| RpcError::business_failed(&error, None))?;
            serde_json::to_value(snapshot).map_err(|_| RpcError::internal())
        }
        "balance.show" => {
            let ModelProviderParams { provider } = fixed_params(params)?;
            let service = root_scope.service::<dyn BalanceService>().ok_or_else(fixed_value_error)?;
            let groups = service.show(root_scope, provider.as_deref(), None).await
                .map_err(|error| RpcError::business_failed(&error, None))?;
            serde_json::to_value(groups).map_err(|_| RpcError::internal())
        }
        "balance.rebalance" => balance_rebalance(root_scope, state.source, params).await,
"model.list" => {
    let ModelProviderParams { provider } = fixed_params(params)?;
    let snapshot = model_catalog_snapshot(scope);
    serde_json::to_value(provider_catalog_models(&snapshot, provider.as_deref()))
        .map_err(|_| RpcError::internal())
}
"model.refresh" => model_catalog_refresh(scope, root_scope, state.source, params).await,
        "turn.submit" => {
            let SubmitParams { session_id, input, images } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            let turn_id = next_turn_id();
            match controller.submit_turn_and_wait(operation, &session_id, turn_id, input, images.into_iter().map(ImageInput::Inline).collect(), SOURCE_FRONTEND.to_string(), None).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.retry" => {
            let RetryParams { session_id } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            let turn_id = next_turn_id();
            match controller.retry_turn(operation, &session_id, turn_id, SOURCE_FRONTEND.to_string()).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.cancel" => {
            let CancelParams { session_id, turn_id } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.cancel_turn(operation, &session_id, turn_id.as_ref()).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.injection.targets" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let controller = session_controller(scope)?;
            let targets = controller
                .list_injection_targets(&session_id)
                .await
                .map_err(|error| RpcError::business_failed(&error, None))?;
            serde_json::to_value(targets).map_err(|_| RpcError::internal())
        }
        "turn.injection.list" => {
            let InjectionTargetParams {
                session_id,
                agent_id,
                execution_id,
            } = fixed_params(params)?;
            let target = injection_target(session_id, agent_id, execution_id);
            let controller = session_controller(scope)?;
            let pending = controller
                .list_injections(&target)
                .await
                .map_err(|error| RpcError::business_failed(&error, None))?;
            serde_json::to_value(pending).map_err(|_| RpcError::internal())
        }
        "turn.injection.enqueue" => {
            let InjectionEnqueueParams {
                session_id,
                agent_id,
                execution_id,
                role,
                content,
                timeout_ms,
            } = fixed_params(params)?;
            let target = injection_target(session_id, agent_id, execution_id);
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            let request = InjectionRequest {
                role,
                content,
                timeout_ms,
            };
            match controller.enqueue_injection(operation, &target, request).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.injection.enqueue_batch" => {
            let InjectionBatchParams {
                session_id,
                agent_id,
                execution_id,
                requests,
            } = fixed_params(params)?;
            let target = injection_target(session_id, agent_id, execution_id);
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller
                .enqueue_injections(operation, &target, requests)
                .await
            {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.injection.pop" => {
            let InjectionPopParams {
                session_id,
                agent_id,
                execution_id,
                role,
            } = fixed_params(params)?;
            let target = injection_target(session_id, agent_id, execution_id);
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.pop_injection(operation, &target, role).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.injection.remove" => {
            let InjectionRemoveParams {
                session_id,
                agent_id,
                execution_id,
                id,
            } = fixed_params(params)?;
            let target = injection_target(session_id, agent_id, execution_id);
            let controller = session_controller(scope)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match controller.remove_injection(operation, &target, &id).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "turn.metrics.list" => turn_metrics_list(scope, params).await,
        "session.subagents.list" => session_subagents_list(scope, params).await,
        "session.subagents.view" => session_subagents_view(scope, params).await,
        "session.tools.list" => session_tools_list(scope, params).await,
        "session.tools.view" => session_tools_view(scope, params).await,
        "status.turn.get" => {
            if id.is_none() { return Ok(Value::Null); }
            let TurnStatusParams { session_id, record_id, interval_index } = fixed_params(params)?;
            let result = status_api::turn_status_get(scope, &session_id, record_id, interval_index).await.map_err(|_| fixed_value_error())?;
            check_serialized_size(&result, MAX_TURN_STATUS_RESPONSE_BYTES)?;
            Ok(result)
        }
        "status.top.get" | "status.bottom.get" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let bar = if method == "status.top.get" { Bar::Top } else { Bar::Bottom };
            status_api::read(scope, bar, &session_id).await.map_err(|_| fixed_value_error())
        }
        "status.top.watch" | "status.bottom.watch" | "status.top.unwatch" | "status.bottom.unwatch" => {
            let SessionParams { session_id } = fixed_params(params)?;
            let (bar, watch) = match method.as_str() {
                "status.top.watch" => (Bar::Top, true),
                "status.bottom.watch" => (Bar::Bottom, true),
                "status.top.unwatch" => (Bar::Top, false),
                _ => (Bar::Bottom, false),
            };
            state_control(state, ForwardControl::StatusWatch { bar, session_id, watch, id: id.unwrap_or(Value::Null), ack: None }, scope).await
        }
        "command.list" => {
            strict_empty(params)?;
            let registry = effective_command_registry(scope);
            let specs = registry.specs();
            serde_json::to_value(specs).map_err(|_| RpcError::internal())
        }
        "command.complete" => command_complete(scope, params).await,
        "command.execute" => {
            let Some(command_execution) = command_execution else {
                return if id.is_none() { Ok(Value::Null) } else { Err(RpcError::internal()) };
            };
            command_execute(
                scope,
                state,
                delivery,
                command_execution,
            )
            .await
        }
        "config.reload" => {
            strict_empty(params)?;
            let reloader = scope.service::<dyn OperationReloader>().ok_or_else(RpcError::internal)?;
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match reloader.reload_operation(operation).await {
                Ok(result) => operation_result_value(&result),
                Err(error) => Err(action_error(&operation_id, error)),
            }
        }
        "events.subscribe" | "events.unsubscribe" => {
            let selector = parse_selector(params)?;
            let subscribe = method == "events.subscribe";
            state_control(state, ForwardControl::EventSelector { selector, subscribe, id: id.unwrap_or(Value::Null), ack: None }, scope).await
        }
        _ => Err(RpcError::method_not_found()),
    }
}

#[derive(Serialize)]
struct PagedApprovalRequest<'a> {
    request_id: &'a str,
    session_id: &'a SessionId,
    agent_id: &'a AgentId,
    turn_id: &'a TurnId,
    call_id: &'a str,
    description: &'a str,
    operation: &'a ApprovalOperation,
    #[serde(skip_serializing_if = "Option::is_none")]
    preview_paged: Option<bool>,
}

#[derive(Serialize)]
struct ApprovalPreviewPage {
    content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_offset_chars: Option<usize>,
}

async fn approval_snapshot(
    state: &ConnectionState,
    scope: &Scope,
    session_id: &SessionId,
) -> Result<Vec<ApprovalRequest>, RpcError> {
    let local_scope = lock_or_recover(&state.approvals)
        .owners
        .get(session_id)
        .map(|entry| entry.scope_id);
    let controller = session_controller(scope)?;
    let Some(status) = controller
        .read_live_session_status(session_id, false)
        .await
        .map_err(|_| fixed_value_error())?
    else {
        if let Some(scope_id) = local_scope {
            close_session_approval(state, session_id, scope_id);
        }
        return Err(fixed_value_error());
    };
    let approvals = lock_or_recover(&state.approvals);
    let entry = approvals.owners.get(session_id).ok_or_else(fixed_value_error)?;
    if entry.scope_id != status.scope_id {
        return Err(fixed_value_error());
    }
    Ok(entry.owner.snapshot())
}

fn result_frame_fits<T: Serialize>(id: &Value, result: &T) -> bool {
    let frame = ResultFrame {
        jsonrpc: JSONRPC_VERSION,
        id,
        result,
    };
    let mut counter = SerializedSizeCounter {
        bytes: 0,
        limit: OUTBOUND_MAX_FRAME_BYTES.saturating_sub(1),
    };
    serde_json::to_writer(&mut counter, &frame).is_ok()
}

async fn approval_preview_json(
    state: &ConnectionState,
    scope: &Scope,
    session_id: &SessionId,
    request_id: &str,
) -> Result<Arc<str>, RpcError> {
    let local_scope = lock_or_recover(&state.approvals)
        .owners
        .get(session_id)
        .map(|entry| entry.scope_id);
    let controller = session_controller(scope)?;
    let Some(status) = controller
        .read_live_session_status(session_id, false)
        .await
        .map_err(|_| fixed_value_error())?
    else {
        if let Some(scope_id) = local_scope {
            close_session_approval(state, session_id, scope_id);
        }
        return Err(fixed_value_error());
    };
    let approvals = lock_or_recover(&state.approvals);
    let entry = approvals.owners.get(session_id).ok_or_else(fixed_value_error)?;
    if entry.scope_id != status.scope_id {
        return Err(fixed_value_error());
    }
    entry
        .owner
        .preview_json(request_id)
        .ok_or_else(fixed_value_error)
}

// Spec: DMN-API-03. Offsets and limits address Unicode scalar values in serialized JSON.
fn preview_page(
    json: &str,
    offset_chars: usize,
    limit: usize,
) -> Result<ApprovalPreviewPage, RpcError> {
    let mut indices = json.char_indices();
    let start = if offset_chars == 0 {
        0
    } else {
        match indices.nth(offset_chars - 1) {
            Some((index, character)) => index + character.len_utf8(),
            None => return Err(RpcError::invalid_params()),
        }
    };
    let end = indices.nth(limit).map(|(index, _)| index);
    Ok(ApprovalPreviewPage {
        content: json[start..end.unwrap_or(json.len())].to_owned(),
        next_offset_chars: end.map(|_| offset_chars + limit),
    })
}

async fn state_control(
    state: &ConnectionState,
    mut control: ForwardControl,
    _scope: &Scope,
) -> Result<Value, RpcError> {
    let (ack, response) = oneshot::channel();
    control.set_ack(ack);
    state.controls.send(control).await.map_err(|_| RpcError::internal())?;
    response.await.map_err(|_| RpcError::internal())?
}

fn session_controller(scope: &Scope) -> Result<Arc<dyn SessionController>, RpcError> {
    scope.service::<dyn SessionController>().ok_or_else(RpcError::internal)
}

fn effective_command_registry(scope: &Scope) -> CommandRegistry {
    scope
        .service::<CommandRegistry>()
        .map_or_else(CommandRegistry::new, |registry| registry.snapshot())
}

async fn command_complete(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    let CompleteParams {
        input,
        cursor,
        session_id,
    } = fixed_params(params)?;
    let registry = effective_command_registry(scope);
    let specs = registry.specs();
    let controller = scope.service::<dyn SessionController>();
    let sessions = if let Some(controller) = controller.as_ref() {
        controller.list_active_sessions().await.map_err(|_| RpcError::internal())?
    } else if let Some(store) = scope.service::<dyn SessionStore>() {
        store.list_sessions().await.map_err(|_| RpcError::internal())?
    } else {
        Vec::new()
    };
    let mut context = CommandCompletionContext {
        session_id: session_id.clone(),
        sessions: sessions
            .into_iter()
            .map(|session| rcode_protocol::CompletionSession {
                focused: session_id.as_ref() == Some(&session.session_id),
                id: session.session_id,
                title: session.title,
                directory: session.directory,
                busy: false,
            })
            .collect(),
        ..CommandCompletionContext::default()
    };
    if let Some(controller) = controller.as_ref() {
        if command_uses_context_key(&registry, &input, "session.roles") {
            let role_candidates = controller
                .available_main_roles()
                .into_iter()
                .map(|role| CommandCandidateValue {
                    value: role.name.clone(),
                    label: role.name,
                    description: role.description,
                })
                .collect::<Vec<_>>();
            if !role_candidates.is_empty() {
                context
                    .contextual_candidates
                    .insert("session.roles".to_string(), role_candidates);
            }
        }
    }
    if let (Some(session_id), Some(controller)) = (
        session_id.as_ref(),
        controller.as_ref(),
    ) {
        if let Ok(targets) = controller.list_injection_targets(session_id).await {
            if !targets.is_empty() {
                let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
                let candidates = targets
                    .iter()
                    .map(|target| {
                        let role = if target.agent_id == root_agent {
                            "root execution"
                        } else {
                            "child execution"
                        };
                        let label = format!(
                            "{} ({role})",
                            rcode_protocol::completion_id_label(&target.execution_id, None)
                        );
                        let description = format!(
                            "agent {}",
                            rcode_protocol::completion_id_label(&target.agent_id.0, None)
                        );
                        CommandCandidateValue {
                            value: target.execution_id.clone(),
                            label,
                            description,
                        }
                    })
                    .collect();
                context
                    .contextual_candidates
                    .insert("injection.targets".to_string(), candidates);

                if command_uses_context_key(&registry, &input, "injection.ids") {
                    let selected_exec = inject_selected_execution_id(&input);
                    let mut id_candidates = Vec::new();
                    let mut seen_ids = BTreeSet::new();
                    for target in &targets {
                        if let Some(exec_id) = selected_exec {
                            if target.execution_id != exec_id {
                                continue;
                            }
                        }
                        if let Ok(entries) = controller.list_injections(target).await {
                            for entry in entries {
                                if seen_ids.insert(entry.id.clone()) {
                                    let role = match entry.role {
                                        rcode_protocol::InjectionRole::User => "user",
                                        rcode_protocol::InjectionRole::System => "system",
                                    };
                                    let preview = entry
                                        .content
                                        .lines()
                                        .next()
                                        .unwrap_or("")
                                        .chars()
                                        .take(48)
                                        .collect::<String>();
                                    let description = if preview.is_empty() {
                                        format!("pending {role} injection")
                                    } else {
                                        format!("{role}: {preview}")
                                    };
                                    id_candidates.push(CommandCandidateValue {
                                        label: rcode_protocol::completion_id_label(&entry.id, None),
                                        value: entry.id,
                                        description,
                                    });
                                }
                            }
                        }
                    }
                    if !id_candidates.is_empty() {
                        context
                            .contextual_candidates
                            .insert("injection.ids".to_string(), id_candidates);
                    }
                }
            }
        }
    }
    // Spec: DMN-API-03, WTR-API-01, WTC-API-01. Zero-I/O cached snapshot and pure suggestions.
    if command_uses_context_key(&registry, &input, "workspace_trust.permissions") {
        let action = workspace_trust_action(&input);
        let dir = match (session_id.as_ref(), controller.as_ref()) {
            (Some(session_id), Some(controller)) => controller
                .live_status_paths(session_id)
                .and_then(|paths| paths.directory),
            _ => None,
        };
        let granted = match (dir, scope.service::<dyn WorkspaceTrustGate>()) {
            (Some(dir), Some(gate)) => gate.snapshot(&dir).permissions,
            _ => BTreeSet::new(),
        };
        let candidates = permission_suggestions(action, &granted)
            .into_iter()
            .map(|suggestion| CommandCandidateValue {
                value: suggestion.value,
                label: suggestion.label,
                description: suggestion.description,
            })
            .collect();
        context
            .contextual_candidates
            .insert("workspace_trust.permissions".to_string(), candidates);
    }
    if let Some(providers) = scope.service::<ProviderRegistry>() {
        for (key, description, ids) in [
            ("usage.providers", "Physical provider", providers.enabled_providers().into_iter().map(|(id, _)| id).collect::<Vec<_>>()),
            ("balance.providers", "Virtual provider group", providers.virtual_ids()),
        ] {
            if command_uses_context_key(&registry, &input, key) {
                context.contextual_candidates.insert(key.to_string(), ids.into_iter().map(|id| CommandCandidateValue {
                    value: id.clone(), label: id, description: description.to_string(),
                }).collect());
            }
        }
    }
    let snapshot = model_catalog_snapshot(scope);
    let mut catalog = rcode_protocol::model_catalog_completion_candidates(&snapshot);
    if let Some(controller) = controller.as_ref() {
        let presets = controller.available_model_presets();
        rcode_protocol::append_model_preset_candidates(&mut catalog, &presets);
    }
    context.contextual_candidates.insert(
        "model.providers".to_string(),
        std::mem::take(&mut catalog.providers),
    );
    let cursor = cursor.unwrap_or(input.len());
    if command_uses_context_key(&registry, &input, "fs.dirs") {
        if let Some(prefix) = daemon_new_dir_prefix(&input, cursor) {
            let base_dir = match (session_id.as_ref(), controller.as_ref()) {
                (Some(sid), Some(ctrl)) => ctrl
                    .live_status_paths(sid)
                    .and_then(|paths| paths.directory),
                _ => None,
            };
            let candidates = list_daemon_fs_dirs(base_dir.as_deref(), &prefix);
            if !candidates.is_empty() {
                context
                    .contextual_candidates
                    .insert("fs.dirs".to_string(), candidates);
            }
        }
    }
    let completion = if input_targets_registered_command(&registry, &input) {
        let completion_scope = scope.fork();
        completion_scope
            .register_service::<CommandContext>(Arc::new(CommandContext {
                session_id: session_id.clone(),
                extra: Default::default(),
            }))
            .map_err(|_| RpcError::internal())?;
        let inputs = registry
            .command_inputs_at(&completion_scope, &input, cursor)
            .await;
        let sources = inputs.completion_sources(&input);
        let raw_syntax = inputs.raw_syntax_sources(&input).collect::<Vec<_>>();
        complete_input_with_catalog_and_raw_syntax(
            &input,
            cursor,
            &specs,
            &context,
            &sources,
            &raw_syntax,
            &catalog,
        )
    } else {
        complete_input_with_catalog_and_raw_syntax(
            &input, cursor, &specs, &context, &[], &[], &catalog,
        )
    };
    serde_json::to_value(completion).map_err(|_| RpcError::internal())
}

fn input_targets_registered_command(registry: &CommandRegistry, input: &str) -> bool {
    classify_command_name(input)
        .filter(|classification| !classification.ambiguous)
        .and_then(|classification| registry.get(&classification.decoded_name))
        .is_some()
}

fn inject_selected_execution_id(input: &str) -> Option<&str> {
    let classification = classify_command_name(input)?;
    let mut words = input.get(classification.raw_span.end..)?.split_whitespace();
    if words.next() == Some("to") {
        words.next()
    } else {
        None
    }
}

fn daemon_new_dir_prefix(input: &str, cursor: usize) -> Option<String> {
    let slot = rcode_protocol::command_completion_slot(input, cursor)?;
    if slot.command_name != "/new" {
        return None;
    }
    if matches!(slot.completed.last().map(String::as_str), Some("--dir" | "-d")) {
        Some(slot.active_prefix)
    } else {
        None
    }
}

fn daemon_home_dir() -> Option<std::path::PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";

    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
}

fn daemon_path_is_sep(ch: char, windows_style: bool) -> bool {
    ch == '/' || (windows_style && ch == '\\')
}

fn daemon_is_windows_drive_absolute(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
}

fn daemon_same_directory(a: &std::path::Path, b: &std::path::Path) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

fn daemon_display_prefix_for_dir(
    dir: &std::path::Path,
    home: Option<&std::path::Path>,
    sep: char,
) -> String {
    if let Some(home_dir) = home {
        if let Ok(rest) = dir.strip_prefix(home_dir) {
            if rest.as_os_str().is_empty() {
                return format!("~{sep}");
            }
            let mut out = format!("~{sep}");
            for component in rest.components() {
                if let std::path::Component::Normal(part) = component {
                    out.push_str(&part.to_string_lossy());
                    out.push(sep);
                }
            }
            return out;
        }
    }
    let mut out = dir.to_string_lossy().into_owned();
    if !out.ends_with('/') && !out.ends_with('\\') {
        out.push(sep);
    }
    out
}

fn list_daemon_fs_dirs(base_dir: Option<&std::path::Path>, raw_prefix: &str) -> Vec<CommandCandidateValue> {
    let home = daemon_home_dir();
    let cwd = std::env::current_dir().ok();
    list_daemon_fs_dirs_with(
        base_dir,
        home.as_deref(),
        cwd.as_deref(),
        raw_prefix,
        std::path::MAIN_SEPARATOR,
    )
}

fn list_daemon_fs_dirs_with(
    base_dir: Option<&std::path::Path>,
    home_dir: Option<&std::path::Path>,
    cwd: Option<&std::path::Path>,
    raw_prefix: &str,
    sep: char,
) -> Vec<CommandCandidateValue> {
    use std::path::PathBuf;
    const MAX_ENTRIES: usize = 256;
    let windows_style = sep == '\\';
    let (display_dir_prefix, fs_dir, basename_prefix) =
        if let Some(rest) = raw_prefix
            .strip_prefix("~/")
            .or_else(|| windows_style.then(|| raw_prefix.strip_prefix("~\\")).flatten())
        {
            let Some(home) = home_dir else {
                return Vec::new();
            };
            let leading = &raw_prefix[..2];
            match rest.rfind(|c| daemon_path_is_sep(c, windows_style)) {
                Some(idx) => {
                    let rel_dir = &rest[..=idx];
                    (
                        format!("{leading}{rel_dir}"),
                        home.join(rel_dir),
                        &rest[idx + 1..],
                    )
                }
                None => (leading.to_string(), home.to_path_buf(), rest),
            }
        } else if raw_prefix == "~" {
            if home_dir.is_some() {
                let value = format!("~{sep}");
                return vec![CommandCandidateValue {
                    label: value.clone(),
                    value,
                    description: "Home directory".to_string(),
                }];
            }
            return Vec::new();
        } else if raw_prefix.starts_with('/')
            || (windows_style
                && (daemon_is_windows_drive_absolute(raw_prefix) || raw_prefix.starts_with("\\\\")))
        {
            let idx = raw_prefix
                .rfind(|c| daemon_path_is_sep(c, windows_style))
                .unwrap_or(0);
            let dir_str = &raw_prefix[..=idx];
            (
                dir_str.to_string(),
                PathBuf::from(dir_str),
                &raw_prefix[idx + 1..],
            )
        } else {
            let (root, fell_back_to_home) = match (base_dir, home_dir, cwd) {
                (Some(dir), _, _) => (dir, false),
                (None, Some(home), _) => (home, true),
                (None, None, Some(c)) => (c, false),
                (None, None, None) => return Vec::new(),
            };
            match raw_prefix.rfind(|c| daemon_path_is_sep(c, windows_style)) {
                Some(idx) => {
                    let rel_dir = &raw_prefix[..=idx];
                    (
                        rel_dir.to_string(),
                        root.join(rel_dir),
                        &raw_prefix[idx + 1..],
                    )
                }
                None if raw_prefix.is_empty() => {
                    let display = if fell_back_to_home {
                        format!("~{sep}")
                    } else if cwd.is_some_and(|c| daemon_same_directory(root, c)) {
                        String::new()
                    } else {
                        daemon_display_prefix_for_dir(root, home_dir, sep)
                    };
                    (display, root.to_path_buf(), "")
                }
                None => (String::new(), root.to_path_buf(), raw_prefix),
            }
        };

    let Ok(read_dir) = std::fs::read_dir(&fs_dir) else {
        return Vec::new();
    };
    let show_hidden = basename_prefix.starts_with('.');
    let mut names: Vec<String> = Vec::new();
    for entry in read_dir.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.chars().any(char::is_control) {
            continue;
        }
        if !show_hidden && name.starts_with('.') {
            continue;
        }
        if !name.starts_with(basename_prefix) {
            continue;
        }
        // Follow symlinks so symlinked directories like macOS `/tmp -> private/tmp` are included.
        if !std::fs::metadata(entry.path())
            .map(|m| m.is_dir())
            .unwrap_or(false)
        {
            continue;
        }
        names.push(name);
    }
    names.sort();
    names.truncate(MAX_ENTRIES);
    names
        .into_iter()
        .map(|name| {
            let value = format!("{display_dir_prefix}{name}{sep}");
            CommandCandidateValue {
                label: value.clone(),
                value,
                description: "Directory".to_string(),
            }
        })
        .collect()
}

fn registered_caller_command_name(registry: &CommandRegistry, input: &str) -> Option<String> {
    classify_command_name(input)
        .filter(|classification| !classification.ambiguous)
        .and_then(|classification| registry.get(&classification.decoded_name))
        .and_then(|command| match command {
            RegisteredCommand::Caller(command) => Some(command.spec().name.clone()),
            RegisteredCommand::Shared(_) => None,
        })
}

fn workspace_trust_action(input: &str) -> PermissionCommandAction {
    let action = classify_command_name(input)
        .and_then(|classification| {
            input[classification.raw_span.end..]
                .split_whitespace()
                .next()
        });
    if action == Some("revoke") {
        PermissionCommandAction::Revoke
    } else {
        PermissionCommandAction::Grant
    }
}

fn command_uses_context_key(registry: &CommandRegistry, input: &str, key: &str) -> bool {
    let Some(classification) =
        classify_command_name(input).filter(|classification| !classification.ambiguous)
    else {
        return false;
    };
    let Some(command) = registry.get(&classification.decoded_name) else {
        return false;
    };
    command.spec().grammar.alternatives.iter().any(|alternative| {
        alternative.arguments.iter().any(|argument| {
            matches!(
                &argument.candidate_source,
                Some(CommandCandidateSource::Context { key: candidate_key })
                    if candidate_key.as_str() == key
            )
        }) || alternative.options.iter().any(|option| {
            matches!(
                &option.arity,
                CommandOptionArity::Value {
                    candidate_source: Some(CommandCandidateSource::Context { key: candidate_key }),
                    ..
                } if candidate_key.as_str() == key
            )
        })
    })
}

async fn command_execute(
    scope: &Scope,
    state: &ConnectionState,
    delivery: &RequestDelivery,
    execution: CommandExecutionRequest,
) -> Result<Value, RpcError> {
    let CommandExecutionRequest {
        params,
        registry,
        caller_ticket,
        confirmation_proof,
        request_id,
    } = execution;
    let ExecuteParams {
        input,
        session_id,
    } = params?;
    let registry = registry.ok_or_else(RpcError::internal)?;
    let caller_turn = match caller_ticket {
        Some(ticket) => Some(state.caller.acquire_turn(ticket).await),
        None => None,
    };
    if caller_turn.is_some() && state.caller.is_disconnected() {
        return Err(fixed_value_error());
    }
    let prepared = registry.prepare(&input).map_err(|_| {
        let unknown_command = classify_command_name(&input).is_some_and(|classification| {
            !classification.ambiguous && registry.get(&classification.decoded_name).is_none()
        });
        if unknown_command {
            RpcError::operation_failed(None)
        } else {
            RpcError::invalid_params()
        }
    })?;
    let kind = prepared.kind();
    let confirmation = registry.confirmation(&input);
    let is_confirmation = confirmation == CommandConfirmation::Confirm;
    if is_confirmation && confirmation_proof.is_none() {
        return Err(fixed_value_error());
    }
    let context = CommandContext {
        session_id,
        extra: serde_json::Map::new(),
    };
    match kind {
        CommandKind::Query => {
            let output = registry
                .execute(scope, None, &context, prepared)
                .await
                .map_err(|error| RpcError::business_failed(&error, None))?;
            serde_json::to_value(output).map_err(|_| RpcError::internal())
        }
        CommandKind::Action => {
            let (operation_id, operation) = operation_context(scope, state.source)?;
            match registry.execute(scope, Some(operation), &context, prepared).await {
                Ok(outcome) => {
                    let result = OperationResult {
                        operation_id,
                        outcome,
                    };
                    serde_json::to_value(result).map_err(|_| RpcError::internal())
                }
                Err(error) => Err(RpcError::business_failed(&error, Some(&operation_id))),
            }
        }
        CommandKind::Caller => {
            if caller_turn.is_none() || state.caller.is_disconnected() {
                return Err(fixed_value_error());
            }
            let reload_terminal = prepared.terminal() == CommandTerminal::Reload;
            if reload_terminal && scope.service::<dyn OperationReloader>().is_none() {
                return Err(fixed_value_error());
            }
            let command_name =
                registered_caller_command_name(&registry, &input).ok_or_else(fixed_value_error)?;
            let is_preview = confirmation == CommandConfirmation::Preview;
            let mut caller = state.caller.command_caller.lock().await;
            if is_preview {
                state.caller.clear_preview();
                caller.discard_confirmation();
            }
            let mut matched_proof: Option<MatchedPreviewProof> = None;
            let mut confirm_generation: Option<u64> = None;
            if is_confirmation {
                let proof = confirmation_proof.ok_or_else(fixed_value_error)?;
                if proof.command_name != command_name
                    || !caller.has_confirmation()
                    || !state.caller.matches_confirmation(proof.generation, &command_name)
                {
                    if state.caller.fail_preview(proof.generation) {
                        caller.discard_confirmation();
                    }
                    return Err(fixed_value_error());
                }
                confirm_generation = Some(proof.generation);
                matched_proof = Some(proof);
            }
            let (issued_operation_id, operation) = if reload_terminal {
                let (operation_id, operation) = operation_context(scope, state.source)?;
                (Some(operation_id), Some(operation))
            } else {
                (None, None)
            };
            let result = match registry
                .execute_caller(scope, &mut caller, operation, &context, prepared)
                .await
            {
                Ok(result) => result,
                Err(_) => {
                    if is_confirmation || is_preview {
                        caller.discard_confirmation();
                        state.caller.clear_preview();
                    }
                    return Err(match issued_operation_id.as_ref() {
                        Some(operation_id) => RpcError::operation_failed(Some(operation_id)),
                        None => fixed_value_error(),
                    });
                }
            };
            if let Some(mut proof) = matched_proof.take() {
                proof.completed = true;
            }
            let has_pending = caller.has_confirmation();
            if is_confirmation && !has_pending {
                if let Some(generation) = confirm_generation {
                    state.caller
                        .clear_preview_generation(generation, &command_name);
                }
            }
            let preview = if is_preview && has_pending && result.operation_id.is_none() {
                match request_id {
                    Some(request_id) => {
                        let preview = state.caller.begin_preview(command_name, request_id);
                        if preview.is_none() {
                            caller.discard_confirmation();
                        }
                        preview
                    }
                    None => {
                        caller.discard_confirmation();
                        None
                    }
                }
            } else {
                if is_preview {
                    caller.discard_confirmation();
                }
                if is_preview || (!is_confirmation && !has_pending) {
                    state.caller.clear_preview();
                }
                None
            };
            if reload_terminal && result.output.is_error {
                if let Some(operation_id) = result.operation_id.as_ref() {
                    let operation_id = issued_operation_id.as_ref().unwrap_or(operation_id);
                    return Err(RpcError::operation_failed(Some(operation_id)));
                }
            }
            if let Some(operation_id) = result.operation_id {
                let operation_id = if reload_terminal {
                    issued_operation_id.unwrap_or(operation_id)
                } else {
                    operation_id
                };
                serde_json::to_value(OperationResult {
                    operation_id,
                    outcome: result.output,
                })
                .map_err(|_| RpcError::internal())
            } else {
                if let Some(acknowledgement) = preview {
                    let outbound = state.outbound.clone();
                    delivery.acknowledge_after_flush(Box::new(move || {
                        if let Some((caller, generation, request_id)) =
                            acknowledgement.ready_notification()
                        {
                            if !queue_confirmation_ready(
                                &outbound,
                                request_id,
                                caller,
                                generation,
                            ) {
                                outbound.close();
                            }
                        }
                    }));
                }
                serde_json::to_value(result.output).map_err(|_| RpcError::internal())
            }
        }
    }
}

async fn turn_metrics_list(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    let MetricsParams { session_id, after_record_id, limit } = fixed_params(params)?;
    let limit = limit.unwrap_or(rcode_protocol::TURN_METRICS_PAGE_DEFAULT_LIMIT);
    if !(1..=rcode_protocol::TURN_METRICS_PAGE_MAX_LIMIT).contains(&limit) { return Err(RpcError::invalid_params()); }
    let controller = session_controller(scope).map_err(|_| fixed_value_error())?;
    let initial = controller.read_live_session_status(&session_id, false).await.map_err(|_| fixed_value_error())?.ok_or_else(fixed_value_error)?;
    let page = controller.load_turn_metrics_page(&session_id, after_record_id.as_deref(), limit).await;
    let current = controller.read_live_session_status(&session_id, false).await.map_err(|_| fixed_value_error())?;
    if !matches!(current, Some(status) if status.scope_id == initial.scope_id) { return Err(fixed_value_error()); }
    let page = page.map_err(|_| fixed_value_error())?.ok_or_else(fixed_value_error)?;
    check_serialized_size(&page, MAX_TURN_METRICS_PAGE_BYTES)?;
    serde_json::to_value(page).map_err(|_| fixed_value_error())
}
async fn session_subagents_list(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    let SessionParams { session_id } = fixed_params(params)?;
    let controller = session_controller(scope).map_err(|_| fixed_value_error())?;
    let initial = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?
        .ok_or_else(fixed_value_error)?;
    let children = controller.list_subagents(&session_id).await;
    let current = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?;
    if !matches!(current, Some(status) if status.scope_id == initial.scope_id) {
        return Err(fixed_value_error());
    }
    let children = children.map_err(|_| fixed_value_error())?.ok_or_else(fixed_value_error)?;
    serde_json::to_value(children).map_err(|_| fixed_value_error())
}

async fn session_subagents_view(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    let SubagentViewParams { session_id, child_agent_id } = fixed_params(params)?;
    let controller = session_controller(scope).map_err(|_| fixed_value_error())?;
    let initial = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?
        .ok_or_else(fixed_value_error)?;
    let view = controller.inspect_subagent(&session_id, &child_agent_id).await;
    let current = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?;
    if !matches!(current, Some(status) if status.scope_id == initial.scope_id) {
        return Err(fixed_value_error());
    }
    let view = view.map_err(|_| fixed_value_error())?.ok_or_else(fixed_value_error)?;
    serde_json::to_value(view).map_err(|_| fixed_value_error())
}

// Spec: DMN-API-06 / PROTO-API-13. Private read-only summary page; strict params and bounds fail
// before lookup, and the live incarnation is fenced around the controller read.
async fn session_tools_list(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    let ToolListParams {
        session_id,
        cursor,
        limit,
    } = fixed_params(params)?;
    let limit = limit.unwrap_or(rcode_protocol::TOOL_PRESENTATION_PAGE_DEFAULT_LIMIT);
    if !(1..=rcode_protocol::TOOL_PRESENTATION_PAGE_MAX_LIMIT).contains(&limit) {
        return Err(RpcError::invalid_params());
    }
    let controller = session_controller(scope).map_err(|_| fixed_value_error())?;
    let initial = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?
        .ok_or_else(fixed_value_error)?;
    let page = controller
        .list_tool_presentations(&session_id, cursor.as_deref(), limit)
        .await;
    let current = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?;
    if !matches!(current, Some(status) if status.scope_id == initial.scope_id) {
        return Err(fixed_value_error());
    }
    let mut page = page.map_err(|_| fixed_value_error())?.ok_or_else(fixed_value_error)?;
    for item in &mut page.items {
        item.content = None;
        item.preview = None;
        item.result_segments.clear();
        item.result_header_suffix = None;
    }
    serde_json::to_value(page).map_err(|_| fixed_value_error())
}

// Spec: DMN-API-06 / PROTO-API-13. Private read-only detail with scalar-paged content and the same
// live incarnation fence; references stay typed and are never resolved here.
async fn session_tools_view(scope: &Scope, params: Value) -> Result<Value, RpcError> {
    let ToolViewParams {
        session_id,
        execution_id,
        offset_chars,
        limit,
    } = fixed_params(params)?;
    let offset_chars = offset_chars.unwrap_or(0);
    let limit = limit.unwrap_or(rcode_protocol::TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT);
    if !(1..=rcode_protocol::TOOL_PRESENTATION_DETAIL_MAX_LIMIT).contains(&limit) {
        return Err(RpcError::invalid_params());
    }
    let controller = session_controller(scope).map_err(|_| fixed_value_error())?;
    let initial = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?
        .ok_or_else(fixed_value_error)?;
    let detail = controller
        .view_tool_presentation(&session_id, &execution_id, offset_chars, limit)
        .await;
    let current = controller
        .read_live_session_status(&session_id, false)
        .await
        .map_err(|_| fixed_value_error())?;
    if !matches!(current, Some(status) if status.scope_id == initial.scope_id) {
        return Err(fixed_value_error());
    }
    let detail = detail.map_err(|_| fixed_value_error())?.ok_or_else(fixed_value_error)?;
    serde_json::to_value(detail).map_err(|_| fixed_value_error())
}


fn check_serialized_size<T: Serialize>(value: &T, limit: usize) -> Result<(), RpcError> {
    let mut counter = SerializedSizeCounter { bytes: 0, limit };
    serde_json::to_writer(&mut counter, value).map(|_| ()).map_err(|_| fixed_value_error())
}
struct SerializedSizeCounter { bytes: usize, limit: usize }
impl Write for SerializedSizeCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self.bytes.checked_add(bytes.len()).filter(|size| *size <= self.limit)
            .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "serialized response exceeds limit"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

/// Event names are the only selectable routes; status watches remain a separate control plane.
#[derive(Clone)]
struct EventRoute { id: u64, cutoff: u64, scope_id: Option<ScopeId> }
struct SessionRoutes {
    scope_id: Option<ScopeId>,
    live: HashMap<EventName, EventRoute>,
    retired: HashMap<EventName, EventRoute>,
    deletion: Option<EventRoute>,
}
impl SessionRoutes {
    fn new() -> Self { Self { scope_id: None, live: HashMap::new(), retired: HashMap::new(), deletion: None } }
    fn occupies_slot(&self) -> bool { !self.live.is_empty() || self.deletion.is_some() }
}
struct GlobalRoute { id: u64, cutoff: u64 }
struct WorkspaceRoutes {
    session_scope_id: ScopeId,
    workspace_scope_id: ScopeId,
    live: HashMap<EventName, EventRoute>,
}
#[derive(Clone, Copy)]
struct StatusWatch { scope_id: ScopeId, cutoff: u64, route_id: u64 }

enum ForwardControl {
    EventSelector { selector: Selector, subscribe: bool, id: Value, ack: Option<oneshot::Sender<Result<Value, RpcError>>> },
    StatusWatch { bar: Bar, session_id: SessionId, watch: bool, id: Value, ack: Option<oneshot::Sender<Result<Value, RpcError>>> },
    DrainObservers { ack: oneshot::Sender<()> },
    Disconnect,
}
impl ForwardControl {
    fn set_ack(&mut self, ack: oneshot::Sender<Result<Value, RpcError>>) {
        match self {
            Self::EventSelector { ack: slot, .. } | Self::StatusWatch { ack: slot, .. } => *slot = Some(ack),
            Self::DrainObservers { .. } | Self::Disconnect => {}
        }
    }
}

struct ConnectionSubscriptions {
    session_created: EventReceiver<SessionCreatedEvent>,
    session_closed: EventReceiver<rcode_protocol::SessionClosedEvent>,
    session_deleted: EventReceiver<SessionDeletedEvent>,
    metadata_updated: EventReceiver<SessionMetadataUpdatedEvent>,
    turn_started: EventReceiver<TurnStartedEvent>,
    turn_completed: EventReceiver<TurnCompletedEvent>,
    injection_updated: EventReceiver<TurnInjectionUpdatedEvent>,
    injection_user_committed: EventReceiver<UserInjectionCommittedEvent>,
    injection_system_committed: EventReceiver<SystemInjectionCommittedEvent>,
    chunks: EventReceiver<LlmResponseChunkEvent>,
    llm_completed: EventReceiver<LlmResponseCompletedEvent>,
    tool_started: EventReceiver<ToolCallStartedEvent>,
    tool_completed: EventReceiver<ToolCallCompletedEvent>,
    tool_presentation_started: EventReceiver<ToolPresentation>,
    tool_presentation_updated: EventReceiver<ToolPresentation>,
    tool_presentation_completed: EventReceiver<ToolPresentation>,
    subagent_spawned: EventReceiver<SubagentSpawnedEvent>,
    subagent_completed: EventReceiver<SubagentCompletedEvent>,
    status_updated: EventReceiver<StatusBarUpdatedEvent>,
    frontend_presentation: EventReceiver<FrontendPresentationEvent>,
    activity_completed: EventReceiver<ActivityCompletedEvent>,
    operation_message: EventReceiver<OperationMessage>,
    config_reloaded: EventReceiver<ConfigReloadedEvent>,
    config_reload_failed: EventReceiver<ConfigReloadFailedEvent>,
    config_restart_required: EventReceiver<ConfigRestartRequiredEvent>,
    models_updated: EventReceiver<ModelCatalogUpdatedEvent>,
    workspace_moved: EventReceiver<WorkspaceMovedEvent>,
    session_moved: EventReceiver<SessionMovedEvent>,
}
impl ConnectionSubscriptions {
    fn subscribe(bus: &EventBus) -> CoreResult<Self> {
        Ok(Self {
            session_created: bus.subscribe_observer(&topics::SESSION_CREATED, ScopeFilter::All)?,
            session_closed: bus.subscribe_observer(&topics::SESSION_CLOSED, ScopeFilter::All)?,
            session_deleted: bus.subscribe_observer(&topics::SESSION_DELETED, ScopeFilter::All)?,
            metadata_updated: bus.subscribe_observer(&topics::SESSION_METADATA_UPDATED, ScopeFilter::All)?,
            turn_started: bus.subscribe_observer(&topics::SESSION_TURN_STARTED, ScopeFilter::All)?,
            turn_completed: bus.subscribe_observer(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)?,
            injection_updated: bus.subscribe_observer(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)?,
            injection_user_committed: bus
                .subscribe_observer(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)?,
            injection_system_committed: bus
                .subscribe_observer(&topics::TURN_INJECTION_SYSTEM_COMMITTED, ScopeFilter::All)?,
            chunks: bus.subscribe_observer(&topics::LLM_RESPONSE_CHUNK, ScopeFilter::All)?,
            llm_completed: bus.subscribe_observer(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All)?,
            tool_started: bus.subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)?,
            tool_completed: bus.subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)?,
            tool_presentation_started: bus.subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)?,
            tool_presentation_updated: bus.subscribe_observer(&topics::TOOL_PRESENTATION_UPDATED, ScopeFilter::All)?,
            tool_presentation_completed: bus.subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)?,
            subagent_spawned: bus.subscribe_observer(&topics::AGENT_SUBAGENT_SPAWNED, ScopeFilter::All)?,
            subagent_completed: bus.subscribe_observer(&topics::AGENT_SUBAGENT_COMPLETED, ScopeFilter::All)?,
            status_updated: bus.subscribe_observer(&topics::STATUS_BAR_UPDATED, ScopeFilter::All)?,
            frontend_presentation: bus.subscribe_observer(&topics::FRONTEND_PRESENTATION, ScopeFilter::All)?,
            activity_completed: bus.subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)?,
            operation_message: bus.subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)?,
            config_reloaded: bus.subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?,
            config_reload_failed: bus.subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)?,
            config_restart_required: bus.subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)?,
            models_updated: bus.subscribe_observer(&topics::MODELS_UPDATED, ScopeFilter::All)?,
            workspace_moved: bus.subscribe_observer(&topics::WORKSPACE_MOVED, ScopeFilter::All)?,
            session_moved: bus.subscribe_observer(&topics::SESSION_MOVED, ScopeFilter::All)?,
        })
    }
}

enum BusEvent {
    Created(EventEnvelope<SessionCreatedEvent>),
    Closed(EventEnvelope<rcode_protocol::SessionClosedEvent>),
    Deleted(EventEnvelope<SessionDeletedEvent>),
    Metadata(EventEnvelope<SessionMetadataUpdatedEvent>),
    TurnStarted(EventEnvelope<TurnStartedEvent>),
    TurnCompleted(EventEnvelope<TurnCompletedEvent>),
    TurnInjectionUpdated(EventEnvelope<TurnInjectionUpdatedEvent>),
    TurnInjectionUserCommitted(EventEnvelope<UserInjectionCommittedEvent>),
    TurnInjectionSystemCommitted(EventEnvelope<SystemInjectionCommittedEvent>),
    Chunk(EventEnvelope<LlmResponseChunkEvent>),
    LlmCompleted(EventEnvelope<LlmResponseCompletedEvent>),
    ToolStarted(EventEnvelope<ToolCallStartedEvent>),
    ToolCompleted(EventEnvelope<ToolCallCompletedEvent>),
    ToolPresentationStarted(EventEnvelope<ToolPresentation>),
    ToolPresentationUpdated(EventEnvelope<ToolPresentation>),
    ToolPresentationCompleted(EventEnvelope<ToolPresentation>),
    SubagentSpawned(EventEnvelope<SubagentSpawnedEvent>),
    SubagentCompleted(EventEnvelope<SubagentCompletedEvent>),
    Status(EventEnvelope<StatusBarUpdatedEvent>),
    Presentation(EventEnvelope<FrontendPresentationEvent>),
    Activity(EventEnvelope<ActivityCompletedEvent>),
    OperationMessage(EventEnvelope<OperationMessage>),
    ConfigReloaded(EventEnvelope<ConfigReloadedEvent>),
    ConfigReloadFailed(EventEnvelope<ConfigReloadFailedEvent>),
    ConfigRestartRequired(EventEnvelope<ConfigRestartRequiredEvent>),
    ModelsUpdated(EventEnvelope<ModelCatalogUpdatedEvent>),
    WorkspaceMoved(EventEnvelope<WorkspaceMovedEvent>),
    SessionMoved(EventEnvelope<SessionMovedEvent>),
}
enum ForwardAction {
    Event(BusEvent),
    Control(ForwardControl),
}

// Spec: DMN-API-03 / PROTO-API-05 / PROTO-API-12. Recheck the finite catalog-observer snapshot
// before forwarding a refresh summary; this never waits for a missing update.
async fn handle_ordered_bus_event(
    state: &ConnectionState,
    scope: &Scope,
    subs: &mut ConnectionSubscriptions,
    event: BusEvent,
    sessions: &mut HashMap<SessionId, SessionRoutes>,
    globals: &HashMap<EventName, GlobalRoute>,
    workspaces: &mut HashMap<SessionId, WorkspaceRoutes>,
    watches: &mut HashMap<(Bar, SessionId), StatusWatch>,
    seen: &mut HashSet<u64>,
    seen_order: &mut VecDeque<u64>,
) {
    if let BusEvent::Closed(closed) = &event {
        close_session_approval(state, &closed.payload.session_id, closed.scope_id);
    }
    if let BusEvent::OperationMessage(message) = &event {
        if message.payload.kind == rcode_protocol::operation_message_kinds::MODEL_CATALOG_REFRESH {
            if let Some(updates) = subs.models_updated.drain_observer_snapshot() {
                for update in updates {
                    handle_bus_event(
                        state,
                        scope,
                        BusEvent::ModelsUpdated(update),
                        sessions,
                        globals,
                        workspaces,
                        watches,
                        seen,
                        seen_order,
                    )
                    .await;
                }
            }
        }
    }
    handle_bus_event(
        state,
        scope,
        event,
        sessions,
        globals,
        workspaces,
        watches,
        seen,
        seen_order,
    )
    .await;
}

async fn forward_events(
    state: Arc<ConnectionState>,
    mut subs: ConnectionSubscriptions,
    mut controls: mpsc::Receiver<ForwardControl>,
    scope: Scope,
    ingress: crate::IngressGate,
) {
    let mut sessions: HashMap<SessionId, SessionRoutes> = HashMap::new();
    let mut globals: HashMap<EventName, GlobalRoute> = HashMap::new();
    let mut workspaces: HashMap<SessionId, WorkspaceRoutes> = HashMap::new();
    let mut watches: HashMap<(Bar, SessionId), StatusWatch> = HashMap::new();
    let mut next_route = AtomicU64::new(1);
    let mut seen = HashSet::new();
    let mut seen_order = VecDeque::new();
    loop {
        let action = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            control = controls.recv() => match control {
                Some(control) => Some(ForwardAction::Control(control)),
                None => break,
            },
            event = subs.session_created.recv() => event.map(|event| ForwardAction::Event(BusEvent::Created(event))),
            event = subs.session_closed.recv() => event.map(|event| ForwardAction::Event(BusEvent::Closed(event))),
            event = subs.session_deleted.recv() => event.map(|event| ForwardAction::Event(BusEvent::Deleted(event))),
            event = subs.metadata_updated.recv() => event.map(|event| ForwardAction::Event(BusEvent::Metadata(event))),
            event = subs.turn_started.recv() => event.map(|event| ForwardAction::Event(BusEvent::TurnStarted(event))),
            event = subs.turn_completed.recv() => event.map(|event| ForwardAction::Event(BusEvent::TurnCompleted(event))),
            event = subs.injection_updated.recv() => event.map(|event| ForwardAction::Event(BusEvent::TurnInjectionUpdated(event))),
            event = subs.injection_user_committed.recv() => event.map(|event| ForwardAction::Event(BusEvent::TurnInjectionUserCommitted(event))),
            event = subs.injection_system_committed.recv() => event.map(|event| ForwardAction::Event(BusEvent::TurnInjectionSystemCommitted(event))),
            event = subs.chunks.recv() => event.map(|event| ForwardAction::Event(BusEvent::Chunk(event))),
            event = subs.llm_completed.recv() => event.map(|event| ForwardAction::Event(BusEvent::LlmCompleted(event))),
            event = subs.tool_started.recv() => event.map(|event| ForwardAction::Event(BusEvent::ToolStarted(event))),
            event = subs.tool_completed.recv() => event.map(|event| ForwardAction::Event(BusEvent::ToolCompleted(event))),
            event = subs.tool_presentation_started.recv() => event.map(|event| ForwardAction::Event(BusEvent::ToolPresentationStarted(event))),
            event = subs.tool_presentation_updated.recv() => event.map(|event| ForwardAction::Event(BusEvent::ToolPresentationUpdated(event))),
            event = subs.tool_presentation_completed.recv() => event.map(|event| ForwardAction::Event(BusEvent::ToolPresentationCompleted(event))),
            event = subs.subagent_spawned.recv() => event.map(|event| ForwardAction::Event(BusEvent::SubagentSpawned(event))),
            event = subs.subagent_completed.recv() => event.map(|event| ForwardAction::Event(BusEvent::SubagentCompleted(event))),
            event = subs.status_updated.recv() => event.map(|event| ForwardAction::Event(BusEvent::Status(event))),
            event = subs.frontend_presentation.recv() => event.map(|event| ForwardAction::Event(BusEvent::Presentation(event))),
            event = subs.activity_completed.recv() => event.map(|event| ForwardAction::Event(BusEvent::Activity(event))),
            event = subs.models_updated.recv() => event.map(|event| ForwardAction::Event(BusEvent::ModelsUpdated(event))),
            event = subs.workspace_moved.recv() => event.map(|event| ForwardAction::Event(BusEvent::WorkspaceMoved(event))),
            event = subs.session_moved.recv() => event.map(|event| ForwardAction::Event(BusEvent::SessionMoved(event))),
            event = subs.operation_message.recv() => event.map(|event| ForwardAction::Event(BusEvent::OperationMessage(event))),
            event = subs.config_reloaded.recv() => event.map(|event| ForwardAction::Event(BusEvent::ConfigReloaded(event))),
            event = subs.config_reload_failed.recv() => event.map(|event| ForwardAction::Event(BusEvent::ConfigReloadFailed(event))),
            event = subs.config_restart_required.recv() => event.map(|event| ForwardAction::Event(BusEvent::ConfigRestartRequired(event))),
        };
        match action {
            Some(ForwardAction::Event(event)) => {
                handle_ordered_bus_event(&state, &scope, &mut subs, event, &mut sessions, &globals, &mut workspaces, &mut watches, &mut seen, &mut seen_order).await;
            }
            Some(ForwardAction::Control(control)) => match control {
                ForwardControl::EventSelector { selector, subscribe, id, ack } => {
                    let result = if subscribe {
                        if ingress.is_closed() { Err(RpcError::operation_failed(None)) }
                        else { install_selector(&scope, &state, &mut sessions, &mut globals, &mut workspaces, &mut next_route, &selector).await }
                    } else {
                        remove_selector(&state, &mut sessions, &mut globals, &mut workspaces, &selector);
                        Ok(selector_value(&selector))
                    };
                    if let Ok(value) = &result {
                        if !queue_result(&state, id, value.clone()) { break; }
                    }
                    if let Some(ack) = ack { let _ = ack.send(result); }
                }
                ForwardControl::StatusWatch { bar, session_id, watch, id, ack } => {
                    let result = if watch {
                        if ingress.is_closed() { Err(RpcError::operation_failed(None)) }
                        else { install_watch(&scope, &state, &mut watches, &mut next_route, bar, &session_id).await }
                    } else {
                        remove_watch(&state, &mut watches, bar, &session_id);
                        Ok(())
                    };
                    let response = result.map(|_| json!({"watching":watch}));
                    if let Ok(value) = &response {
                        if !queue_result(&state, id, value.clone()) { break; }
                    }
                    if let Some(ack) = ack { let _ = ack.send(response); }
                }
                ForwardControl::DrainObservers { ack } => {
                    drain_queued(&state, &scope, &mut subs, &mut sessions, &globals, &mut workspaces, &mut watches, &mut seen, &mut seen_order).await;
                    let _ = ack.send(());
                }
                ForwardControl::Disconnect => break,
            },
            None => break,
        }
    }
}

async fn install_selector(
    scope: &Scope,
    state: &ConnectionState,
    sessions: &mut HashMap<SessionId, SessionRoutes>,
    globals: &mut HashMap<EventName, GlobalRoute>,
    workspaces: &mut HashMap<SessionId, WorkspaceRoutes>,
    next_route: &mut AtomicU64,
    selector: &Selector,
) -> Result<Value, RpcError> {
    match &selector.scope {
        SelectorScope::Workspace(session_id) => {
            // Spec: DMN-API-03 (DMN-ACC-26). Resolve liveness (S0) and exact association W
            // without attaching, record F, then re-verify both before mutating state.
            let service = scope
                .service::<dyn rcode_protocol::WorkspaceScopes>()
                .ok_or_else(|| RpcError::operation_failed(None))?;
            let session_scope_id = status_api::live_scope(scope, session_id)
                .await
                .map_err(|_| RpcError::operation_failed(None))?
                .ok_or_else(|| RpcError::operation_failed(None))?;
            let workspace_scope_id = service
                .workspace_for_session(session_id, session_scope_id)
                .map(|workspace| workspace.id())
                .ok_or_else(|| RpcError::operation_failed(None))?;

            if !workspaces.contains_key(session_id) {
                let mut occupying: HashSet<&SessionId> = sessions
                    .iter()
                    .filter(|(_, entry)| entry.occupies_slot())
                    .map(|(key, _)| key)
                    .collect();
                occupying.extend(workspaces.keys());
                if occupying.len() >= SESSION_SUBSCRIPTION_CAPACITY
                    && !sessions.get(session_id).is_some_and(SessionRoutes::occupies_slot)
                {
                    return Err(RpcError::capacity());
                }
            }

            let same_binding = workspaces.get(session_id).is_some_and(|entry| {
                entry.session_scope_id == session_scope_id
                    && entry.workspace_scope_id == workspace_scope_id
            });
            let mut pending = Vec::new();
            for event in &selector.events {
                if !matches!(event, EventName::OperationMessage | EventName::Activity) {
                    return Err(RpcError::invalid_params());
                }
                if same_binding
                    && workspaces.get(session_id).is_some_and(|entry| entry.live.contains_key(event))
                {
                    continue;
                }
                let cutoff = publish_fence(scope).await.map_err(|_| RpcError::operation_failed(None))?;
                pending.push((*event, EventRoute {
                    id: next_route.fetch_add(1, Ordering::Relaxed),
                    cutoff,
                    scope_id: Some(workspace_scope_id),
                }));
            }

            let live_after = status_api::live_scope(scope, session_id)
                .await
                .map_err(|_| RpcError::operation_failed(None))?;
            let workspace_after = service
                .workspace_for_session(session_id, session_scope_id)
                .map(|workspace| workspace.id());
            if live_after != Some(session_scope_id) || workspace_after != Some(workspace_scope_id) {
                return Err(RpcError::operation_failed(None));
            }

            if !same_binding {
                let mut removed = HashSet::new();
                if let Some(old) = workspaces.remove(session_id) {
                    removed.extend(old.live.into_values().map(|route| route.id));
                }
                state.outbound.remove_routes(&removed);
                workspaces.insert(session_id.clone(), WorkspaceRoutes {
                    session_scope_id,
                    workspace_scope_id,
                    live: HashMap::new(),
                });
            }
            if let Some(entry) = workspaces.get_mut(session_id) {
                for (event, route) in pending {
                    entry.live.insert(event, route);
                }
            }
        }
        SelectorScope::Global => {
            let mut pending = Vec::new();
            for event in &selector.events {
                if globals.contains_key(event) { continue; }
                let cutoff = publish_fence(scope).await.map_err(|_| RpcError::operation_failed(None))?;
                pending.push((*event, GlobalRoute { id: next_route.fetch_add(1, Ordering::Relaxed), cutoff }));
            }
            globals.extend(pending);
        }
        SelectorScope::Session(session_id) => {
            prune_retired_routes(state, sessions);
            let live_scope = status_api::live_scope(scope, session_id).await
                .map_err(|_| RpcError::operation_failed(None))?
                .ok_or_else(|| RpcError::operation_failed(None))?;
            let occupied = sessions.values().filter(|entry| entry.occupies_slot()).count();
            let current_has_slot = sessions.get(session_id).is_some_and(SessionRoutes::occupies_slot);
            if !current_has_slot && occupied >= SESSION_SUBSCRIPTION_CAPACITY { return Err(RpcError::capacity()); }

            let same_scope = sessions.get(session_id).is_some_and(|entry| entry.scope_id == Some(live_scope));
            let mut pending = Vec::new();
            for event in &selector.events {
                if *event == EventName::Deleted {
                    if sessions.get(session_id).is_some_and(|entry| entry.deletion.is_some()) { continue; }
                } else if same_scope && sessions.get(session_id).and_then(|entry| entry.live.get(event))
                    .is_some_and(|route| route.scope_id == Some(live_scope)) {
                    continue;
                }
                let cutoff = publish_fence(scope).await.map_err(|_| RpcError::operation_failed(None))?;
                pending.push((*event, EventRoute {
                    id: next_route.fetch_add(1, Ordering::Relaxed),
                    cutoff,
                    scope_id: Some(live_scope),
                }));
            }
            if status_api::live_scope(scope, session_id).await.map_err(|_| RpcError::operation_failed(None))? != Some(live_scope) {
                return Err(RpcError::operation_failed(None));
            }

            let entry = sessions.entry(session_id.clone()).or_insert_with(SessionRoutes::new);
            if entry.scope_id != Some(live_scope) {
                let mut removed = HashSet::new();
                for route in entry.live.drain().map(|(_, route)| route)
                    .chain(entry.retired.drain().map(|(_, route)| route)) {
                    removed.insert(route.id);
                }
                if !removed.is_empty() { state.outbound.remove_routes(&removed); }
                entry.scope_id = Some(live_scope);
            }
            for (event, route) in pending {
                if event == EventName::Deleted {
                    entry.deletion.get_or_insert(route);
                } else {
                    if let Some(retired) = entry.retired.remove(&event) {
                        state.outbound.remove_routes(&HashSet::from([retired.id]));
                    }
                    if event == EventName::FrontendPresentation {
                        state.outbound.register_presentation_route(route.id, session_id.clone(), live_scope);
                    }
                    entry.live.insert(event, route);
                }
            }
        }
    }
    let mut acknowledgement = selector_value(selector);
    if selector.events.contains(&EventName::OperationMessage) {
        acknowledgement["source_id"] = json!(state.source.to_string());
    }
    Ok(acknowledgement)
}

async fn publish_fence(scope: &Scope) -> CoreResult<u64> {
    scope.event_bus().publish(&SUBSCRIPTION_FENCE, scope, SOURCE_FRONTEND, None, SubscriptionFence).await
}

fn remove_selector(
    state: &ConnectionState,
    sessions: &mut HashMap<SessionId, SessionRoutes>,
    globals: &mut HashMap<EventName, GlobalRoute>,
    workspaces: &mut HashMap<SessionId, WorkspaceRoutes>,
    selector: &Selector,
) {
    let mut removed = HashSet::new();
    match &selector.scope {
        SelectorScope::Workspace(session_id) => {
            // Available without liveness after close/unbind (DMN-ACC-26).
            if let Some(entry) = workspaces.get_mut(session_id) {
                for event in &selector.events {
                    if let Some(route) = entry.live.remove(event) { removed.insert(route.id); }
                }
                if entry.live.is_empty() { workspaces.remove(session_id); }
            }
        }
        SelectorScope::Global => {
            for event in &selector.events {
                if let Some(route) = globals.remove(event) { removed.insert(route.id); }
            }
        }
        SelectorScope::Session(session_id) => {
            if let Some(entry) = sessions.get_mut(session_id) {
                for event in &selector.events {
                    if let Some(route) = entry.live.remove(event) { removed.insert(route.id); }
                    if let Some(route) = entry.retired.remove(event) { removed.insert(route.id); }
                    if *event == EventName::Deleted {
                        if let Some(route) = entry.deletion.take() { removed.insert(route.id); }
                    }
                }
                if entry.live.is_empty() { entry.scope_id = None; }
                if entry.live.is_empty() && entry.retired.is_empty() && entry.deletion.is_none() {
                    sessions.remove(session_id);
                }
            }
        }
    }
    if !removed.is_empty() { state.outbound.remove_routes(&removed); }
}

async fn install_watch(
    scope: &Scope,
    state: &ConnectionState,
    watches: &mut HashMap<(Bar, SessionId), StatusWatch>,
    next_route: &mut AtomicU64,
    bar: Bar,
    session_id: &SessionId,
) -> Result<(), RpcError> {
    let current = status_api::live_scope(scope, session_id).await.map_err(|_| fixed_value_error())?
        .ok_or_else(fixed_value_error)?;
    let key = (bar, session_id.clone());
    if watches.get(&key).is_some_and(|watch| watch.scope_id == current) { return Ok(()); }
    if let Some(old) = watches.remove(&key) { state.outbound.remove_routes(&HashSet::from([old.route_id])); }
    if watches.len() >= STATUS_WATCH_CAPACITY {
        let candidates: Vec<_> = watches.iter().map(|(key, watch)| (key.clone(), watch.scope_id, watch.route_id)).collect();
        for (candidate, expected, route_id) in candidates {
            let candidate_scope = status_api::live_scope(scope, &candidate.1).await;
            if !matches!(candidate_scope, Ok(Some(actual)) if actual == expected) {
                watches.remove(&candidate);
                state.outbound.remove_routes(&HashSet::from([route_id]));
            }
        }
        if watches.len() >= STATUS_WATCH_CAPACITY { return Err(RpcError::capacity()); }
    }
    let cutoff = publish_fence(scope).await.map_err(|_| fixed_value_error())?;
    if status_api::live_scope(scope, session_id).await.map_err(|_| fixed_value_error())? != Some(current) {
        return Err(fixed_value_error());
    }
    watches.insert(key, StatusWatch { scope_id: current, cutoff, route_id: next_route.fetch_add(1, Ordering::Relaxed) });
    Ok(())
}

fn remove_watch(state: &ConnectionState, watches: &mut HashMap<(Bar, SessionId), StatusWatch>, bar: Bar, session_id: &SessionId) {
    if let Some(watch) = watches.remove(&(bar, session_id.clone())) {
        state.outbound.remove_routes(&HashSet::from([watch.route_id]));
    }
}

async fn handle_bus_event(
    state: &ConnectionState,
    scope: &Scope,
    event: BusEvent,
    sessions: &mut HashMap<SessionId, SessionRoutes>,
    globals: &HashMap<EventName, GlobalRoute>,
    workspaces: &mut HashMap<SessionId, WorkspaceRoutes>,
    watches: &mut HashMap<(Bar, SessionId), StatusWatch>,
    seen: &mut HashSet<u64>,
    seen_order: &mut VecDeque<u64>,
) {
    let (id, event_scope, lineage, event_name, session_id, payload, global_sessionless, closes) = match event {
        BusEvent::Created(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Created, Some(event.payload.meta.session_id.clone()), lifecycle_params(&event.payload.meta.session_id, event.payload.operation_id.as_ref()), false, false),
        BusEvent::Closed(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Closed, Some(event.payload.session_id.clone()), lifecycle_params(&event.payload.session_id, event.payload.operation_id.as_ref()), false, true),
        BusEvent::Deleted(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Deleted, Some(event.payload.session_id.clone()), lifecycle_params(&event.payload.session_id, event.payload.operation_id.as_ref()), false, false),
        BusEvent::Metadata(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::MetadataUpdated, Some(event.payload.meta.session_id.clone()), lifecycle_params(&event.payload.meta.session_id, event.payload.operation_id.as_ref()), false, false),
        BusEvent::TurnStarted(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnStarted, Some(event.payload.session_id.clone()), serde_json::to_value(event.payload.as_ref()).unwrap_or(Value::Null), false, false),
        BusEvent::TurnCompleted(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnCompleted, Some(event.payload.session_id.clone()), serde_json::to_value(event.payload.as_ref()).unwrap_or(Value::Null), false, false),
        BusEvent::TurnInjectionUpdated(event) => {
            let payload = event.payload.as_ref();
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnInjectionUpdated, Some(payload.target.session_id.clone()), serde_json::to_value(payload).unwrap_or(Value::Null), false, false)
        }
        BusEvent::TurnInjectionUserCommitted(event) => {
            let payload = event.payload.as_ref();
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnInjectionUserCommitted, Some(payload.target.session_id.clone()), serde_json::to_value(payload).unwrap_or(Value::Null), false, false)
        }
        BusEvent::TurnInjectionSystemCommitted(event) => {
            let payload = event.payload.as_ref();
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnInjectionSystemCommitted, Some(payload.target.session_id.clone()), serde_json::to_value(payload).unwrap_or(Value::Null), false, false)
        }
        BusEvent::Chunk(event) => {
            let p = event.payload.as_ref();
            let mut value = json!({"session_id":p.session_id,"agent_id":p.agent_id,"turn_id":p.turn_id,"delta":p.delta});
            if let Some(id) = p.llm_call_id { value["llm_call_id"] = json!(id); }
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnChunk, Some(p.session_id.clone()), value, false, false)
        }
        BusEvent::LlmCompleted(event) => {
            let p = event.payload.as_ref();
            let value = p.llm_call_id.map(|llm_call_id| json!({"session_id":p.session_id,"agent_id":p.agent_id,"turn_id":p.turn_id,"llm_call_id":llm_call_id})).unwrap_or(Value::Null);
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::TurnCallCompleted, Some(p.session_id.clone()), value, false, false)
        }
        BusEvent::ToolStarted(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Tool, Some(event.payload.session_id.clone()), json!({"topic":"tool.call.started","payload":event.payload.as_ref()}), false, false),
        BusEvent::ToolCompleted(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Tool, Some(event.payload.session_id.clone()), json!({"topic":"tool.call.completed","payload":event.payload.as_ref()}), false, false),
        BusEvent::ToolPresentationStarted(event) => {
            let presentation = event.payload.as_ref();
            if !is_root_tool_presentation(event.owner.as_ref(), presentation)
                || !root_turn_presentation_eligible(
                    scope,
                    &presentation.session_id,
                    event.scope_id,
                    &event.scope_lineage,
                )
                .await
            {
                return;
            }
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::ToolPresentationStarted, Some(presentation.session_id.clone()), serde_json::to_value(presentation).unwrap_or(Value::Null), false, false)
        }
        BusEvent::ToolPresentationUpdated(event) => {
            let presentation = event.payload.as_ref();
            if !is_root_tool_presentation(event.owner.as_ref(), presentation)
                || !root_turn_presentation_eligible(
                    scope,
                    &presentation.session_id,
                    event.scope_id,
                    &event.scope_lineage,
                )
                .await
            {
                return;
            }
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::ToolPresentationUpdated, Some(presentation.session_id.clone()), serde_json::to_value(presentation).unwrap_or(Value::Null), false, false)
        }
        BusEvent::ToolPresentationCompleted(event) => {
            let presentation = event.payload.as_ref();
            if !is_root_tool_presentation(event.owner.as_ref(), presentation)
                || !root_turn_presentation_eligible(
                    scope,
                    &presentation.session_id,
                    event.scope_id,
                    &event.scope_lineage,
                )
                .await
            {
                return;
            }
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::ToolPresentationCompleted, Some(presentation.session_id.clone()), serde_json::to_value(presentation).unwrap_or(Value::Null), false, false)
        }
        BusEvent::SubagentSpawned(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Subagent, Some(event.payload.session_id.clone()), json!({"topic":"agent.subagent.spawned","payload":event.payload.as_ref()}), false, false),
        BusEvent::SubagentCompleted(event) => (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Subagent, Some(event.payload.session_id.clone()), json!({"topic":"agent.subagent.completed","payload":event.payload.as_ref()}), false, false),
        BusEvent::Status(event) => {
            let p = event.payload.as_ref();
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::StatusUpdated, p.session_id.clone(), json!({"session_id":p.session_id,"key":p.key}), p.session_id.is_none(), false)
        }
        BusEvent::Presentation(event) => {
            let p = event.payload.as_ref();
            let value = json!({
                "session_id": &p.session_id,
                "presentation": &p.presentation,
                "content": p.presentation.plain_text(),
            });
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::FrontendPresentation, Some(p.session_id.clone()), value, false, false)
        }
        BusEvent::Activity(event) => {
            let p = event.payload.as_ref();
            (event.id, event.scope_id, event.scope_lineage.to_vec(), EventName::Activity, p.session_id.clone(), json!({"operation_id":p.operation_id,"kind":p.kind,"status":p.status}), p.session_id.is_none(), false)
        }
        // Spec: DMN-API-03 / PROTO-API-12.
        BusEvent::OperationMessage(event) => {
            let message = event.payload.as_ref();
            let mut payload = json!({
                "source_id": message.source.to_string(),
                "kind": message.kind,
                "status": message.status,
                "content": message.content,
            });
            if let Some(operation_id) = &message.operation_id {
                payload["operation_id"] = json!(operation_id);
            }
            (
                event.id,
                event.scope_id,
                event.scope_lineage.to_vec(),
                EventName::OperationMessage,
                None,
                payload,
                true,
                false,
            )
        }
        // Spec: DMN-API-03 / PROTO-API-05.
        BusEvent::ModelsUpdated(event) => {
            let update = event.payload.as_ref();
            (
                event.id,
                event.scope_id,
                event.scope_lineage.to_vec(),
                EventName::ModelsUpdated,
                None,
                json!({
                    "provider_id": update.provider_id,
                    "generation": update.generation,
                    "count": update.count,
                }),
                true,
                false,
            )
        }
        // Spec: DMN-API-03 (DMN-ACC-28). Root-scoped committed move facts, global-only.
        BusEvent::WorkspaceMoved(event) => (
            event.id,
            event.scope_id,
            event.scope_lineage.to_vec(),
            EventName::WorkspaceMoved,
            None,
            serde_json::to_value(event.payload.as_ref()).unwrap_or(Value::Null),
            true,
            false,
        ),
        BusEvent::SessionMoved(event) => (
            event.id,
            event.scope_id,
            event.scope_lineage.to_vec(),
            EventName::SessionMoved,
            None,
            serde_json::to_value(event.payload.as_ref()).unwrap_or(Value::Null),
            true,
            false,
        ),
        BusEvent::ConfigReloaded(event) => {
            let payload = event.payload.as_ref();
            (
                event.id,
                event.scope_id,
                event.scope_lineage.to_vec(),
                EventName::ConfigReloaded,
                None,
                json!({
                    "previous_version": payload.previous_version,
                    "new_version": payload.new_version,
                    "changed_sections": payload.changed_sections.as_slice(),
                }),
                true,
                false,
            )
        }
        BusEvent::ConfigReloadFailed(event) => {
            let payload = event.payload.as_ref();
            (
                event.id,
                event.scope_id,
                event.scope_lineage.to_vec(),
                EventName::ConfigReloadFailed,
                None,
                json!({
                    "active_version": payload.active_version,
                    "reason": payload.reason.as_str(),
                }),
                true,
                false,
            )
        }
        BusEvent::ConfigRestartRequired(event) => {
            let payload = event.payload.as_ref();
            let pending_paths: Vec<_> = payload.pending_paths.iter().map(|path| path.segments()).collect();
            (
                event.id,
                event.scope_id,
                event.scope_lineage.to_vec(),
                EventName::ConfigRestartRequired,
                None,
                json!({
                    "version": payload.version,
                    "pending_paths": pending_paths,
                }),
                true,
                false,
            )
        }
    };
    if event_name == EventName::TurnCallCompleted && payload.is_null() { return; }
    if seen.contains(&id) { return; }
    while seen_order.len() >= EVENT_DEDUP_CAPACITY {
        if let Some(expired) = seen_order.pop_front() { seen.remove(&expired); }
    }
    seen.insert(id);
    seen_order.push_back(id);
    let root_scope = scope.id();
    let is_root = event_scope == root_scope && lineage.len() == 1 && lineage[0] == root_scope;
    if event_name == EventName::FrontendPresentation {
        if let Some(session_id) = session_id.as_ref() {
            if let Some(route) = sessions
                .get(session_id)
                .and_then(|routes| routes.live.get(&event_name))
                .filter(|route| id > route.cutoff && route.scope_id == Some(event_scope))
            {
                if live_scope_matches(scope, session_id, route.scope_id).await {
                    let _ = queue_presentation(state, session_id, event_scope, route.id, &payload);
                }
            }
        }
    } else if event_name == EventName::Deleted && is_root {
        if let Some(session_id) = session_id.as_ref() {
            if let Some(route) = sessions.get(session_id).and_then(|routes| routes.deletion.as_ref()) {
                if id > route.cutoff { enqueue_routed(state, event_name, payload.clone(), HashSet::from([route.id])); }
            }
        }
    } else if let Some(session_id) = session_id.as_ref() {
        if let Some(routes) = sessions.get(session_id) {
            if lineage.len() > 1 {
                for (name, route) in &routes.live {
                    if *name == event_name && event_route_authorizes(route, id, event_scope, &lineage) {
                        if session_scope_eligible(scope, session_id, route.scope_id, event_name == EventName::Closed).await {
                            enqueue_routed(state, event_name, payload.clone(), HashSet::from([route.id]));
                        }
                    }
                }
            }
        }
    } else if is_root && global_sessionless {
        if let Some(route) = globals.get(&event_name).filter(|route| id > route.cutoff) {
            enqueue_routed(state, event_name, payload.clone(), HashSet::from([route.id]));
        }
    }
    // Spec: DMN-API-03 / DMN-EXC-04 (DMN-ACC-26). Workspace envelopes match ONLY exact
    // `envelope.scope_id == W` on authorized workspace routes, never root or session routes.
    if matches!(event_name, EventName::OperationMessage | EventName::Activity) {
        let candidates: Vec<(SessionId, ScopeId, u64, u64)> = workspaces
            .iter()
            .filter(|(_, entry)| entry.workspace_scope_id == event_scope)
            .filter_map(|(anchor, entry)| {
                entry.live.get(&event_name).map(|route| (anchor.clone(), entry.session_scope_id, route.cutoff, route.id))
            })
            .collect();
        if !candidates.is_empty() {
            let service = scope.service::<dyn rcode_protocol::WorkspaceScopes>();
            let mut routes = HashSet::new();
            let mut stale = Vec::new();
            for (anchor, session_scope_id, cutoff, route_id) in candidates {
                if id <= cutoff { continue; }
                let live_now = status_api::live_scope(scope, &anchor).await.ok().flatten();
                let workspace_now = match (live_now, service.as_ref()) {
                    (Some(current), Some(service)) if current == session_scope_id => service
                        .workspace_for_session(&anchor, session_scope_id)
                        .map(|workspace| workspace.id()),
                    _ => None,
                };
                if live_now == Some(session_scope_id) && workspace_now == Some(event_scope) {
                    routes.insert(route_id);
                } else {
                    stale.push((anchor, session_scope_id, event_scope));
                }
            }
            for (anchor, _, _) in stale {
                retire_workspace_binding(state, workspaces, &anchor);
            }
            if !routes.is_empty() {
                enqueue_routed(state, event_name, payload.clone(), routes);
            }
        }
    }
    if event_name == EventName::FrontendPresentation {
        return;
    }

    if event_name == EventName::Closed {
        if let Some(session_id) = session_id.as_ref() {
            let close_workspace = workspaces
                .get(session_id)
                .is_some_and(|entry| entry.session_scope_id == event_scope || lineage.contains(&entry.session_scope_id));
            if close_workspace {
                retire_workspace_binding(state, workspaces, session_id);
            }
            retire_closed_session(state, sessions, session_id, event_scope, &lineage);
            retire_closed_watches(state, watches, session_id, event_scope, &lineage, id);
        }
    }
    let status_key = if event_name == EventName::StatusUpdated { payload.get("key").and_then(Value::as_str) } else { None };
    let scoped_status_invalidation = matches!(
        event_name,
        EventName::Created
            | EventName::Closed
            | EventName::MetadataUpdated
            | EventName::TurnStarted
            | EventName::TurnCompleted
            | EventName::StatusUpdated
    );
    if let Some(session_id) = session_id.as_ref() {
        if scoped_status_invalidation {
            send_scoped_watch_hints(state, scope, watches, session_id, event_scope, &lineage, id).await;
        }
        if closes || status_key == Some("session_state") || matches!(event_name, EventName::Created | EventName::MetadataUpdated | EventName::TurnStarted | EventName::TurnCompleted) {
            send_background_watch_hints(state, scope, watches, session_id, event_scope, &lineage, id, closes).await;
        }
    } else if is_root && (matches!(event_name, EventName::ConfigReloaded | EventName::ConfigReloadFailed | EventName::ConfigRestartRequired) || (event_name == EventName::StatusUpdated && status_key != Some("live_session_count"))) {
        send_global_watch_hints(state, scope, watches, id).await;
    }
}

// Spec: DMN-API-06 / PROTO-API-13. Root provenance is verified from the captured publication
// owner and payload; this fence independently keeps delivery within the current live session's
// scope lineage and requires the event scope to be the lineage end. It checks lineage
// containment against the authoritative live session scope and the shared scope lineage head so
// nested daemon and intermediate wrapper scopes remain safe without positional depth checks.
async fn root_turn_presentation_eligible(
    scope: &Scope,
    session_id: &SessionId,
    event_scope: ScopeId,
    lineage: &[ScopeId],
) -> bool {
    let Ok(Some(live_scope)) = status_api::live_scope(scope, session_id).await else {
        return false;
    };
    let scope_lineage = scope.lineage();
    lineage.contains(&live_scope)
        && lineage.last().copied() == Some(event_scope)
        && scope_lineage.first().copied() == lineage.first().copied()
}

fn lifecycle_params(session_id: &SessionId, operation_id: Option<&OperationId>) -> Value {
    let mut params = json!({"session_id":session_id});
    if let Some(operation_id) = operation_id {
        params["operation_id"] = json!(operation_id);
    }
    params
}

async fn session_scope_eligible(
    scope: &Scope,
    session_id: &SessionId,
    expected: Option<ScopeId>,
    closing_event: bool,
) -> bool {
    match status_api::live_scope(scope, session_id).await {
        Ok(Some(current)) => Some(current) == expected,
        Ok(None) => closing_event,
        Err(_) => false,
    }
}

fn route_scope_matches(route: &EventRoute, event_scope: ScopeId, lineage: &[ScopeId]) -> bool {
    lineage.len() > 1 && route.scope_id.is_some_and(|expected| expected == event_scope || lineage.contains(&expected))
}
fn event_route_authorizes(route: &EventRoute, event_id: u64, event_scope: ScopeId, lineage: &[ScopeId]) -> bool {
    event_id > route.cutoff && route_scope_matches(route, event_scope, lineage)
}
async fn live_scope_matches(scope: &Scope, session_id: &SessionId, expected: Option<ScopeId>) -> bool {
    matches!(status_api::live_scope(scope, session_id).await, Ok(Some(current)) if Some(current) == expected)
}
fn enqueue_routed(state: &ConnectionState, name: EventName, payload: Value, routes: HashSet<u64>) {
    let _ = queue_notification(state, name.as_str(), &payload, routes);
}

fn retire_workspace_binding(
    state: &ConnectionState,
    workspaces: &mut HashMap<SessionId, WorkspaceRoutes>,
    anchor: &SessionId,
) {
    if let Some(entry) = workspaces.remove(anchor) {
        let removed: HashSet<u64> = entry.live.into_values().map(|route| route.id).collect();
        state.outbound.remove_routes(&removed);
    }
}

fn prune_retired_routes(state: &ConnectionState, sessions: &mut HashMap<SessionId, SessionRoutes>) {
    let pending = state.outbound.pending_notification_routes();
    let mut empty = Vec::new();
    for (session_id, routes) in sessions.iter_mut() {
        routes.retired.retain(|_, route| pending.contains(&route.id));
        if !routes.occupies_slot() && routes.retired.is_empty() {
            empty.push(session_id.clone());
        }
    }
    for session_id in empty { sessions.remove(&session_id); }
}

fn retire_closed_session(state: &ConnectionState, sessions: &mut HashMap<SessionId, SessionRoutes>, session_id: &SessionId, event_scope: ScopeId, lineage: &[ScopeId]) {
    let remove = {
        let Some(routes) = sessions.get_mut(session_id) else { return; };
        if routes.scope_id != Some(event_scope) && !lineage.contains(&routes.scope_id.unwrap_or(event_scope)) { return; }
        if let Some(route) = routes.live.remove(&EventName::FrontendPresentation) {
            state.outbound.remove_routes(&HashSet::from([route.id]));
        }
        routes.retired.extend(routes.live.drain());
        routes.scope_id = None;
        let pending = state.outbound.pending_notification_routes();
        routes.retired.retain(|_, route| pending.contains(&route.id));
        !routes.occupies_slot() && routes.retired.is_empty()
    };
    if remove { sessions.remove(session_id); }
}

fn retire_closed_watches(state: &ConnectionState, watches: &mut HashMap<(Bar, SessionId), StatusWatch>, session_id: &SessionId, event_scope: ScopeId, lineage: &[ScopeId], event_id: u64) {
    let targets: Vec<_> = watches.iter().filter_map(|(key, watch)| {
        (key.1 == *session_id && event_id > watch.cutoff && (watch.scope_id == event_scope || lineage.contains(&watch.scope_id))).then_some((key.clone(), *watch))
    }).collect();
    for (key, watch) in targets {
        let _ = queue_notification(state, watch_bar_method(key.0), &json!({"session_id":session_id}), HashSet::from([watch.route_id]));
    }
}

fn watch_bar_method(bar: Bar) -> &'static str { bar.updated_method() }

async fn send_scoped_watch_hints(state: &ConnectionState, scope: &Scope, watches: &HashMap<(Bar, SessionId), StatusWatch>, session_id: &SessionId, event_scope: ScopeId, lineage: &[ScopeId], event_id: u64) {
    for ((bar, target), watch) in watches {
        if target != session_id || event_id <= watch.cutoff || !(watch.scope_id == event_scope || lineage.contains(&watch.scope_id)) { continue; }
        if live_scope_matches(scope, target, Some(watch.scope_id)).await {
            let _ = queue_notification(state, bar.updated_method(), &json!({"session_id":target}), HashSet::from([watch.route_id]));
        }
    }
}

async fn send_background_watch_hints(state: &ConnectionState, scope: &Scope, watches: &HashMap<(Bar, SessionId), StatusWatch>, source: &SessionId, event_scope: ScopeId, lineage: &[ScopeId], event_id: u64, closing: bool) {
    let source_matches = match status_api::live_scope(scope, source).await {
        Ok(Some(current)) => current == event_scope || lineage.contains(&current),
        Ok(None) => closing,
        Err(_) => false,
    };
    if !source_matches { return; }
    for bar in [Bar::Top, Bar::Bottom] {
        if !status_api::mentions_background_busy(scope, bar) { continue; }
        let mut targets: HashMap<SessionId, HashSet<u64>> = HashMap::new();
        for ((watch_bar, target), watch) in watches {
            if *watch_bar == bar && target != source && event_id > watch.cutoff && live_scope_matches(scope, target, Some(watch.scope_id)).await {
                targets.entry(target.clone()).or_default().insert(watch.route_id);
            }
        }
        for (target, routes) in targets {
            let _ = queue_notification(state, bar.updated_method(), &json!({"session_id":target}), routes);
        }
    }
}

async fn send_global_watch_hints(state: &ConnectionState, scope: &Scope, watches: &HashMap<(Bar, SessionId), StatusWatch>, event_id: u64) {
    for bar in [Bar::Top, Bar::Bottom] {
        let mut routes = HashSet::new();
        for ((watch_bar, session_id), watch) in watches {
            if *watch_bar == bar && event_id > watch.cutoff && live_scope_matches(scope, session_id, Some(watch.scope_id)).await {
                routes.insert(watch.route_id);
            }
        }
        if !routes.is_empty() { let _ = queue_notification(state, bar.updated_method(), &json!({}), routes); }
    }
}

async fn drain_queued(
    state: &ConnectionState,
    scope: &Scope,
    subs: &mut ConnectionSubscriptions,
    sessions: &mut HashMap<SessionId, SessionRoutes>,
    globals: &HashMap<EventName, GlobalRoute>,
    workspaces: &mut HashMap<SessionId, WorkspaceRoutes>,
    watches: &mut HashMap<(Bar, SessionId), StatusWatch>,
    seen: &mut HashSet<u64>,
    seen_order: &mut VecDeque<u64>,
) {
    macro_rules! drain {
        ($receiver:expr, $variant:ident) => {
            if let Some(events) = $receiver.drain_observer_snapshot() {
                for event in events {
                    handle_ordered_bus_event(state, scope, subs, BusEvent::$variant(event), sessions, globals, workspaces, watches, seen, seen_order).await;
                }
            }
        };
    }
    drain!(subs.session_created, Created);
    drain!(subs.session_closed, Closed);
    drain!(subs.session_deleted, Deleted);
    drain!(subs.metadata_updated, Metadata);
    drain!(subs.turn_started, TurnStarted);
    drain!(subs.turn_completed, TurnCompleted);
    drain!(subs.injection_updated, TurnInjectionUpdated);
    drain!(subs.injection_user_committed, TurnInjectionUserCommitted);
    drain!(subs.injection_system_committed, TurnInjectionSystemCommitted);
    drain!(subs.chunks, Chunk);
    drain!(subs.llm_completed, LlmCompleted);
    drain!(subs.tool_started, ToolStarted);
    drain!(subs.tool_completed, ToolCompleted);
    drain!(subs.tool_presentation_started, ToolPresentationStarted);
    drain!(subs.tool_presentation_updated, ToolPresentationUpdated);
    drain!(subs.tool_presentation_completed, ToolPresentationCompleted);
    drain!(subs.subagent_spawned, SubagentSpawned);
    drain!(subs.subagent_completed, SubagentCompleted);
    drain!(subs.status_updated, Status);
    drain!(subs.activity_completed, Activity);
    drain!(subs.models_updated, ModelsUpdated);
    drain!(subs.workspace_moved, WorkspaceMoved);
    drain!(subs.session_moved, SessionMoved);
    drain!(subs.operation_message, OperationMessage);
    drain!(subs.config_reloaded, ConfigReloaded);
    drain!(subs.config_reload_failed, ConfigReloadFailed);
    drain!(subs.config_restart_required, ConfigRestartRequired);
}

pub(crate) async fn drain_observers(connections: Vec<Arc<ConnectionState>>) {
    let mut drains = tokio::task::JoinSet::new();
    for state in connections {
        drains.spawn(async move {
            let (ack, rx) = oneshot::channel();
            if state.controls.send(ForwardControl::DrainObservers { ack }).await.is_ok() { let _ = rx.await; }
        });
    }
    while drains.join_next().await.is_some() {}
}
#[cfg(test)]
mod tests {
    use super::*;

    struct TestBalance;

    #[async_trait::async_trait]
    impl BalanceService for TestBalance {
        async fn show(&self, _scope: &Scope, group: Option<&str>, focused: Option<&SessionId>) -> CoreResult<Vec<rcode_protocol::BalanceGroup>> {
            assert!(focused.is_none());
            if group == Some("missing") {
                return Err(CoreError::Config("unknown group".to_string()));
            }
            Ok(Vec::new())
        }

        async fn rebalance(&self, _scope: &Scope, group: Option<&str>) -> CoreResult<rcode_protocol::RebalanceOutcome> {
            if group == Some("fail") {
                return Err(CoreError::Config("private failure".to_string()));
            }
            if group == Some("noop") {
                return Ok(rcode_protocol::RebalanceOutcome { moved: 0, pending: 0, unchanged: 4 });
            }
            Ok(rcode_protocol::RebalanceOutcome { moved: 1, pending: 2, unchanged: 3 })
        }

        fn validate_move(&self, _proposed: &rcode_protocol::RoutePreferenceMove) -> bool {
            true
        }

        fn move_applied(&self, _proposed: &rcode_protocol::RoutePreferenceMove, _revision: u64) -> bool { true }

        fn session_closed(&self, _session_id: &SessionId, _incarnation: ScopeId) {}
    }

    #[tokio::test]
    async fn balance_show_rpc_is_strict_and_never_exposes_focused_binding() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn BalanceService>(Arc::new(TestBalance)).unwrap();
        let (controls, _rx) = mpsc::channel(1);
        let state = ConnectionState::new(OutboundQueue::new(), controls, OperationSource::rpc(), IngressGate::new());
        let request = |params| RpcRequest { id: Some(json!(1)), method: "balance.show".to_string(), params };
        let delivery = RequestDelivery::default();
        let result = dispatch(request(json!({})), &state, &root, &root, &delivery, None).await.unwrap();
        assert_eq!(result, json!([]));
        let error = dispatch(request(json!({"session_id": "private"})), &state, &root, &root, &delivery, None).await.unwrap_err();
        assert_eq!(serde_json::to_value(error).unwrap()["code"], -32602);
        let error = dispatch(request(json!({"provider": "missing"})), &state, &root, &root, &delivery, None).await.unwrap_err();
        assert_eq!(serde_json::to_value(error).unwrap()["code"], -32000);
    }

    #[tokio::test]
    async fn rebalance_action_emits_one_correlated_root_completion_and_message() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn BalanceService>(Arc::new(TestBalance)).unwrap();
        root.register_service::<OperationIdIssuer>(Arc::new(OperationIdIssuer::new())).unwrap();
        let mut activity = root.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
        let mut messages = root.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
        let source = OperationSource::rpc();
        let result = balance_rebalance(&root, source, json!({})).await.unwrap();
        assert_eq!(result["outcome"], json!({"moved": 1, "pending": 2, "unchanged": 3}));
        let events = activity.drain_observer_snapshot().unwrap();
        let notices = messages.drain_observer_snapshot().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(notices.len(), 1);
        assert_eq!(events[0].scope_id, root.id());
        assert_eq!(notices[0].scope_id, root.id());
        assert_eq!(events[0].payload.operation_id.as_str(), result["operation_id"].as_str().unwrap());
        assert_eq!(events[0].payload.status, ActivityStatus::Partial);
        assert_eq!(notices[0].payload.operation_id.as_ref().unwrap(), &events[0].payload.operation_id);
        assert_eq!(notices[0].payload.kind, operation_message_kinds::BALANCE_REBALANCE);
        assert_eq!(notices[0].payload.source, source);
        assert_eq!(notices[0].payload.content, rcode_protocol::RebalanceOutcome { moved: 1, pending: 2, unchanged: 3 }.message());

        // Spec: BAL-API-05 / PROTO-API-05 — pending == 0 uses the concise wording and status mapping.
        let result = balance_rebalance(&root, source, json!({"provider": "noop"})).await.unwrap();
        assert_eq!(result["outcome"], json!({"moved": 0, "pending": 0, "unchanged": 4}));
        let events = activity.drain_observer_snapshot().unwrap();
        let notices = messages.drain_observer_snapshot().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(notices.len(), 1);
        assert_eq!(events[0].payload.status, ActivityStatus::NoOp);
        assert_eq!(notices[0].payload.content, "Balance rebalance: 0 moved, 0 pending, 4 unchanged.");
    }

    #[tokio::test]
    async fn rebalance_rejects_bad_targets_before_admission_and_correlates_failures() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn BalanceService>(Arc::new(TestBalance)).unwrap();
        root.register_service::<OperationIdIssuer>(Arc::new(OperationIdIssuer::new())).unwrap();
        let mut activity = root.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
        let mut messages = root.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
        let source = OperationSource::rpc();
        assert!(balance_rebalance(&root, source, json!({"provider": "missing"})).await.is_err());
        assert!(balance_rebalance(&root, source, json!({"operation_id": "forged"})).await.is_err());
        assert!(activity.drain_observer_snapshot().unwrap().is_empty());
        assert!(messages.drain_observer_snapshot().unwrap().is_empty());
        let error = balance_rebalance(&root, source, json!({"provider": "fail"})).await.unwrap_err();
        let events = activity.drain_observer_snapshot().unwrap();
        let notices = messages.drain_observer_snapshot().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(notices.len(), 1);
        assert_eq!(events[0].payload.status, ActivityStatus::Failed);
        let wire = serde_json::to_value(error).unwrap();
        assert_eq!(wire["data"]["operation_id"], events[0].payload.operation_id.as_str());
        assert_eq!(notices[0].payload.operation_id.as_ref().unwrap(), &events[0].payload.operation_id);
        assert!(!notices[0].payload.content.contains("private failure"));
    }

    #[test]
    fn session_event_routes_require_post_fence_exact_scope_lineage() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let session = root.fork();
        let descendant = session.fork();
        let replacement = root.fork();
        let route = EventRoute { id: 1, cutoff: 5, scope_id: Some(session.id()) };
        let root_lineage = root.lineage();
        let session_lineage = session.lineage();
        let descendant_lineage = descendant.lineage();
        let replacement_lineage = replacement.lineage();

        assert!(!event_route_authorizes(&route, 6, root.id(), &root_lineage));
        assert!(!event_route_authorizes(&route, 5, session.id(), &session_lineage));
        assert!(event_route_authorizes(&route, 6, descendant.id(), &descendant_lineage));
        assert!(!event_route_authorizes(&route, 6, replacement.id(), &replacement_lineage));
    }

    #[test]
    fn selector_names_keep_the_global_allowlist_separate() {
        assert_eq!(EventName::parse("config.reloaded", true), Some(EventName::ConfigReloaded));
        assert_eq!(EventName::parse("session.created", true), None);
        assert_eq!(EventName::parse("config.reloaded", false), None);
        assert_eq!(EventName::parse("turn.chunk", false), Some(EventName::TurnChunk));
        assert_eq!(
            EventName::parse("turn.injection.updated", false),
            Some(EventName::TurnInjectionUpdated)
        );
        assert_eq!(
            EventName::parse("turn.injection.user_committed", false),
            Some(EventName::TurnInjectionUserCommitted)
        );
        assert_eq!(
            EventName::parse("turn.injection.system_committed", false),
            Some(EventName::TurnInjectionSystemCommitted)
        );
        assert_eq!(EventName::parse("turn.injection.updated", true), None);
        assert_eq!(
            EventName::parse("turn.injection.user_committed", true),
            None
        );
        assert_eq!(
            EventName::parse("turn.injection.system_committed", true),
            None
        );
        assert_eq!(
            EventName::parse("tool.presentation.started", false),
            Some(EventName::ToolPresentationStarted)
        );
        assert_eq!(
            EventName::parse("tool.presentation.updated", false),
            Some(EventName::ToolPresentationUpdated)
        );
        assert_eq!(
            EventName::parse("tool.presentation.completed", false),
            Some(EventName::ToolPresentationCompleted)
        );
        assert_eq!(EventName::parse("tool.presentation.started", true), None);
        assert_eq!(EventName::parse("tool.presentation.updated", true), None);
        assert_eq!(EventName::parse("tool.presentation.completed", true), None);
        assert_eq!(EventName::parse("workspace.moved", true), Some(EventName::WorkspaceMoved));
        assert_eq!(EventName::parse("session.moved", true), Some(EventName::SessionMoved));
        assert_eq!(EventName::parse("workspace.moved", false), None);
        assert_eq!(EventName::parse("session.moved", false), None);
        assert_eq!(
            EventName::parse("workspace.moved", true).map(EventName::as_str),
            Some("workspace.moved")
        );
        assert_eq!(
            EventName::parse("session.moved", true).map(EventName::as_str),
            Some("session.moved")
        );
        for name in ["workspace.moved", "session.moved"] {
            assert!(parse_selector(json!({"global": true, "events": [name]})).is_ok());
            assert!(parse_selector(json!({"session_id": "s-1", "events": [name]})).is_err());
            assert!(parse_selector(json!({"workspace_session_id": "s-1", "events": [name]})).is_err());
        }
    }

    #[test]
    fn removing_one_authorization_preserves_another_route() {
        let queue = OutboundQueue::new();
        assert!(queue.try_enqueue_notification(b"{}".to_vec(), HashSet::from([11, 12])));
        queue.remove_routes(&HashSet::from([11]));
        assert_eq!(queue.pending_notification_routes(), HashSet::from([12]));
    }

    #[test]
    fn saturated_notifications_do_not_block_replies() {
        let queue = OutboundQueue::new();
        for route in 1..=128 {
            assert!(queue.try_enqueue_notification(b"{}".to_vec(), HashSet::from([route])));
        }
        assert!(queue.try_enqueue_notification(b"{}".to_vec(), HashSet::from([129])));
        assert!(queue.enqueue_reply(b"{}".to_vec()));
        let pending = queue.pending_notification_routes();
        assert_eq!(pending.len(), 128);
        assert!(!pending.contains(&129));
    }
    #[tokio::test]
    async fn idless_llm_completions_do_not_grow_observer_state_or_notify() {
        use rcode_protocol::{AgentId, DialogMessage, FinishReason, TokenUsage};

        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let session_scope = root.fork();
        let outbound = OutboundQueue::new();
        let (controls, _control_rx) = mpsc::channel(1);
        let state = ConnectionState::new(
            outbound.clone(),
            controls,
            OperationSource::rpc(),
            IngressGate::new(),
        );
        let mut sessions = HashMap::<SessionId, SessionRoutes>::new();
        let globals = HashMap::<EventName, GlobalRoute>::new();
        let mut workspaces = HashMap::new();
        let mut watches = HashMap::<(Bar, SessionId), StatusWatch>::new();
        let mut seen = HashSet::new();
        let mut seen_order = VecDeque::new();
        let session_id = SessionId::new("idless-completion-session");

        for event_id in 1..=(EVENT_DEDUP_CAPACITY as u64 + 64) {
            let event = EventEnvelope {
                id: event_id,
                correlation_id: None,
                scope_id: session_scope.id(),
                scope_lineage: session_scope.lineage(),
                owner: None,
                topic: topics::LLM_RESPONSE_COMPLETED.name(),
                source: "rpc-test".to_string(),
                timestamp_ms: 0,
                payload: Arc::new(LlmResponseCompletedEvent {
                    session_id: session_id.clone(),
                    agent_id: AgentId::new("agent-idless"),
                    turn_id: TurnId::new(format!("turn-{event_id}")),
                    llm_call_id: None,
                    message: DialogMessage::assistant("private", Vec::new(), 0),
                    finish_reason: FinishReason::Stop,
                    usage: TokenUsage::default(),
                }),
            };
            handle_bus_event(
                &state,
                &root,
                BusEvent::LlmCompleted(event),
                &mut sessions,
                &globals,
                &mut workspaces,
                &mut watches,
                &mut seen,
                &mut seen_order,
            )
            .await;
        }

        assert!(seen.is_empty());
        assert!(seen_order.is_empty());
        assert!(outbound.pending_notification_routes().is_empty());
    }
    #[tokio::test]
    async fn queued_catalog_update_is_rechecked_before_selected_refresh_notice() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let mut subscriptions =
            ConnectionSubscriptions::subscribe(root.event_bus()).expect("subscribe observers");
        let update_id = root
            .event_bus()
            .publish(
                &topics::MODELS_UPDATED,
                &root,
                "catalog_test",
                None,
                ModelCatalogUpdatedEvent {
                    provider_id: "provider-instance".to_string(),
                    generation: 1,
                    count: 1,
                },
            )
            .await
            .expect("publish catalog update");
        let notice_id = root
            .event_bus()
            .publish(
                &topics::OPERATION_MESSAGE,
                &root,
                "internal",
                None,
                OperationMessage::background(
                    OperationSource::Internal,
                    rcode_protocol::ActivityStatus::Succeeded,
                    rcode_protocol::operation_message_kinds::MODEL_CATALOG_REFRESH,
                    "catalog refresh completed".to_string(),
                ),
            )
            .await
            .expect("publish refresh notice");
        let notice = subscriptions
            .operation_message
            .recv()
            .await
            .expect("receive selected refresh notice");

        let outbound = OutboundQueue::new();
        let (controls, _control_rx) = mpsc::channel(1);
        let state = ConnectionState::new(
            outbound,
            controls,
            OperationSource::Internal,
            IngressGate::new(),
        );
        let mut sessions = HashMap::new();
        let globals = HashMap::new();
        let mut workspaces = HashMap::new();
        let mut watches = HashMap::new();
        let mut seen = HashSet::new();
        let mut seen_order = VecDeque::new();

        handle_ordered_bus_event(
            &state,
            &root,
            &mut subscriptions,
            BusEvent::OperationMessage(notice),
            &mut sessions,
            &globals,
            &mut workspaces,
            &mut watches,
            &mut seen,
            &mut seen_order,
        )
        .await;

        assert_eq!(
            seen_order.into_iter().collect::<Vec<_>>(),
            vec![update_id, notice_id]
        );
    }

    struct Ws03Storage {
        fail: bool,
        entries: Vec<rcode_protocol::WorkspaceStorageEntry>,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::WorkspaceStorage for Ws03Storage {
        async fn lookup(&self, _directory: &std::path::Path) -> CoreResult<Option<rcode_protocol::WorkspaceStorageEntry>> {
            unimplemented!()
        }
        async fn list(&self) -> CoreResult<Vec<rcode_protocol::WorkspaceStorageEntry>> {
            if self.fail {
                Err(CoreError::Config("private storage failure".to_string()))
            } else {
                Ok(self.entries.clone())
            }
        }
        async fn ensure(&self, _directory: &std::path::Path) -> CoreResult<rcode_protocol::WorkspaceStorageEntry> {
            unimplemented!()
        }
        async fn transaction(&self) -> CoreResult<Box<dyn rcode_protocol::WorkspaceStorageTransaction>> {
            unimplemented!()
        }
        fn workspace_namespaces(
            &self,
            _entry: &rcode_protocol::WorkspaceStorageEntry,
        ) -> CoreResult<Arc<dyn rcode_protocol::WorkspaceNamespaces>> {
            unimplemented!()
        }
    }

    struct Ws03Moves {
        calls: Mutex<Vec<(String, std::path::PathBuf, Option<std::path::PathBuf>)>>,
        fail: bool,
        warning: bool,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::WorkspaceMoves for Ws03Moves {
        async fn move_workspace(
            &self,
            _operation: OperationContext,
            from: &std::path::Path,
            to: &std::path::Path,
        ) -> CoreResult<OperationResult<rcode_protocol::MoveOutcome<rcode_protocol::WorkspaceStorageEntry>>> {
            self.calls.lock().unwrap().push(("workspace".to_string(), from.to_path_buf(), Some(to.to_path_buf())));
            if self.fail {
                return Err(CoreError::Config("private move failure".to_string()));
            }
            Ok(OperationResult {
                operation_id: OperationIdIssuer::new().issue().unwrap(),
                outcome: rcode_protocol::MoveOutcome {
                    value: rcode_protocol::WorkspaceStorageEntry {
                        id: "123e4567-e89b-42d3-a456-426614174000".to_string(),
                        directory: to.to_path_buf(),
                        root: std::path::PathBuf::from("/private/store/root"),
                    },
                    durability_warning: self.warning,
                },
            })
        }

        async fn move_session(
            &self,
            _operation: OperationContext,
            session_id: &SessionId,
            to: &std::path::Path,
        ) -> CoreResult<OperationResult<rcode_protocol::MoveOutcome<rcode_protocol::SessionMeta>>> {
            self.calls.lock().unwrap().push((session_id.0.clone(), to.to_path_buf(), None));
            if self.fail {
                return Err(CoreError::Config("private move failure".to_string()));
            }
            Ok(OperationResult {
                operation_id: OperationIdIssuer::new().issue().unwrap(),
                outcome: rcode_protocol::MoveOutcome {
                    value: rcode_protocol::SessionMeta {
                        session_id: session_id.clone(),
                        title: Some("kept".to_string()),
                        directory: Some(to.to_path_buf()),
                        created_at_ms: 0,
                        tags: Vec::new(),
                        metadata: BTreeMap::new(),
                        extra: serde_json::Map::new(),
                    },
                    durability_warning: self.warning,
                },
            })
        }
    }

    fn ws03_request(method: &str, params: Value) -> RpcRequest {
        RpcRequest { id: Some(json!(1)), method: method.to_string(), params }
    }

    #[tokio::test]
    async fn ws03_workspace_list_projects_safe_rows_and_fails_closed() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let (controls, _rx) = mpsc::channel(1);
        let state = ConnectionState::new(OutboundQueue::new(), controls, OperationSource::rpc(), IngressGate::new());
        let delivery = RequestDelivery::default();

        let missing = dispatch(ws03_request("workspace.list", json!({})), &state, &root, &root, &delivery, None).await.unwrap_err();
        let wire = serde_json::to_value(missing).unwrap();
        assert_eq!(wire["code"], -32000);
        assert!(wire.get("data").is_none());

        for params in [json!({"extra": 1}), json!([])] {
            let err = dispatch(ws03_request("workspace.list", params), &state, &root, &root, &delivery, None).await.unwrap_err();
            assert_eq!(serde_json::to_value(err).unwrap()["code"], -32602);
        }

        root.register_service::<dyn WorkspaceStorage>(Arc::new(Ws03Storage {
            fail: false,
            entries: vec![
                rcode_protocol::WorkspaceStorageEntry {
                    id: "123e4567-e89b-42d3-a456-426614174000".to_string(),
                    directory: std::path::PathBuf::from("/alpha"),
                    root: std::path::PathBuf::from("/private/data/workspaces/uuid-1"),
                },
            ],
        })).unwrap();
        let listed = dispatch(ws03_request("workspace.list", json!({})), &state, &root, &root, &delivery, None).await.unwrap();
        assert_eq!(listed, json!([{"workspace_id": "123e4567-e89b-42d3-a456-426614174000", "directory": "/alpha"}]));
        assert!(!listed.to_string().contains("/private/data"));

        let failing = Scope::new_root(rcode_core::ConfigDocument::new());
        failing.register_service::<dyn WorkspaceStorage>(Arc::new(Ws03Storage { fail: true, entries: Vec::new() })).unwrap();
        let err = dispatch(ws03_request("workspace.list", json!({})), &state, &failing, &failing, &delivery, None).await.unwrap_err();
        let wire = serde_json::to_value(err).unwrap();
        assert_eq!(wire["code"], -32000);
        assert!(wire.get("data").is_none());
    }

    #[tokio::test]
    async fn ws03_move_rpcs_gate_missing_service_and_project_outcomes() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<OperationIdIssuer>(Arc::new(OperationIdIssuer::new())).unwrap();
        let (controls, _rx) = mpsc::channel(1);
        let state = ConnectionState::new(OutboundQueue::new(), controls, OperationSource::rpc(), IngressGate::new());
        let delivery = RequestDelivery::default();

        for (method, params) in [
            ("workspace.move", json!({"source_directory": "/a", "destination_directory": "/b"})),
            ("session.move", json!({"session_id": "s-1", "destination_directory": "/b"})),
        ] {
            let err = dispatch(ws03_request(method, params), &state, &root, &root, &delivery, None).await.unwrap_err();
            let wire = serde_json::to_value(err).unwrap();
            assert_eq!(wire["code"], -32000);
            assert!(wire.get("data").is_none());
        }

        let moves = Arc::new(Ws03Moves {
            calls: Mutex::new(Vec::new()),
            fail: false,
            warning: true,
        });
        root.register_service::<dyn WorkspaceMoves>(moves.clone()).unwrap();
        let from = "/gone/../source";
        let to = "/verbatim/./destination";
        let result = dispatch(
            ws03_request("workspace.move", json!({"source_directory": from, "destination_directory": to})),
            &state, &root, &root, &delivery, None,
        ).await.unwrap();
        assert_eq!(result["outcome"]["value"], json!({
            "workspace_id": "123e4567-e89b-42d3-a456-426614174000",
            "directory": to,
        }));
        assert_eq!(result["outcome"]["durability_warning"], json!(true));
        assert!(result["operation_id"].is_string());

        let bad = dispatch(
            ws03_request("workspace.move", json!({"source_directory": from, "destination_directory": to, "extra": 1})),
            &state, &root, &root, &delivery, None,
        ).await.unwrap_err();
        assert_eq!(serde_json::to_value(bad).unwrap()["code"], -32602);

        let moves_ok = Arc::new(Ws03Moves { calls: Mutex::new(Vec::new()), fail: false, warning: false });
        let other = Scope::new_root(rcode_core::ConfigDocument::new());
        other.register_service::<OperationIdIssuer>(Arc::new(OperationIdIssuer::new())).unwrap();
        other.register_service::<dyn WorkspaceMoves>(moves_ok.clone()).unwrap();
        let session_result = dispatch(
            ws03_request("session.move", json!({"session_id": "s-exact", "destination_directory": to})),
            &state, &other, &other, &delivery, None,
        ).await.unwrap();
        assert_eq!(session_result["outcome"]["durability_warning"], json!(false));
        assert_eq!(session_result["outcome"]["value"]["directory"], json!(to));
        assert_eq!(session_result["outcome"]["value"]["session_id"], json!("s-exact"));

        let failing = Scope::new_root(rcode_core::ConfigDocument::new());
        failing.register_service::<OperationIdIssuer>(Arc::new(OperationIdIssuer::new())).unwrap();
        failing.register_service::<dyn WorkspaceMoves>(Arc::new(Ws03Moves { calls: Mutex::new(Vec::new()), fail: true, warning: false })).unwrap();
        let err = dispatch(
            ws03_request("session.move", json!({"session_id": "s-exact", "destination_directory": to})),
            &state, &failing, &failing, &delivery, None,
        ).await.unwrap_err();
        let wire = serde_json::to_value(err).unwrap();
        assert_eq!(wire["code"], -32000);
        assert!(wire["data"]["operation_id"].is_string());
        assert_eq!(wire["message"], "private move failure");

        assert_eq!(moves.calls.lock().unwrap().len(), 1);
        let calls = moves.calls.lock().unwrap();
        assert_eq!(calls[0].1, std::path::PathBuf::from(from));
        assert_eq!(calls[0].2.as_deref(), Some(std::path::Path::new(to)));
    }

    #[tokio::test]
    async fn ws03_move_events_require_global_root_routes_and_dedup() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let child = root.fork();
        let outbound = OutboundQueue::new();
        let (controls, _control_rx) = mpsc::channel(1);
        let state = ConnectionState::new(outbound.clone(), controls, OperationSource::rpc(), IngressGate::new());
        let mut sessions = HashMap::<SessionId, SessionRoutes>::new();
        let mut globals = HashMap::<EventName, GlobalRoute>::new();
        let mut workspaces = HashMap::new();
        let mut watches = HashMap::<(Bar, SessionId), StatusWatch>::new();
        let mut seen = HashSet::new();
        let mut seen_order = VecDeque::new();

        let envelope = |id: u64, scope: &Scope| EventEnvelope {
            id,
            correlation_id: None,
            scope_id: scope.id(),
            scope_lineage: scope.lineage(),
            owner: None,
            topic: topics::WORKSPACE_MOVED.name(),
            source: "ws03-test".to_string(),
            timestamp_ms: 0,
            payload: Arc::new(WorkspaceMovedEvent {
                operation_id: OperationIdIssuer::new().issue().unwrap(),
                source_directory: std::path::PathBuf::from("/from"),
                destination_directory: std::path::PathBuf::from("/to"),
                workspace_id: "123e4567-e89b-42d3-a456-426614174000".to_string(),
            }),
        };

        // Not enrolled: nothing delivered.
        handle_bus_event(&state, &root, BusEvent::WorkspaceMoved(envelope(10, &root)), &mut sessions, &globals, &mut workspaces, &mut watches, &mut seen, &mut seen_order).await;
        assert!(outbound.pending_notification_routes().is_empty());

        let route_id = 77;
        globals.insert(EventName::WorkspaceMoved, GlobalRoute { id: route_id, cutoff: 10 });
        // Non-root envelope is not eligible.
        handle_bus_event(&state, &root, BusEvent::WorkspaceMoved(envelope(11, &child)), &mut sessions, &globals, &mut workspaces, &mut watches, &mut seen, &mut seen_order).await;
        assert!(outbound.pending_notification_routes().is_empty());

        handle_bus_event(&state, &root, BusEvent::WorkspaceMoved(envelope(12, &root)), &mut sessions, &globals, &mut workspaces, &mut watches, &mut seen, &mut seen_order).await;
        assert_eq!(outbound.pending_notification_routes(), HashSet::from([route_id]));
    }

}

#[cfg(test)]
mod w10_preview_tests {
    use super::*;

    #[test]
    fn w10_preview_claim_clears_only_matching_generation_and_command() {
        let connection = CallerConnection::new(OperationSource::rpc(), IngressGate::new());
        let install = |generation: u64, published: bool| {
            lock_or_recover(&connection.preview).current = Some(PreviewProof {
                generation,
                command_name: "/w10-save".to_string(),
                response_flushed: published,
                published,
            });
        };

        install(7, true);
        assert!(connection.matches_confirmation(7, "/w10-save"));
        assert!(!connection.matches_confirmation(6, "/w10-save"));
        assert!(!connection.matches_confirmation(7, "/other"));

        install(7, false);
        assert!(!connection.matches_confirmation(7, "/w10-save"));

        install(8, true);
        connection.clear_preview_generation(7, "/w10-save");
        assert!(lock_or_recover(&connection.preview)
            .current
            .as_ref()
            .is_some_and(|current| current.generation == 8));
        assert!(connection.matches_confirmation(8, "/w10-save"));

        connection.clear_preview_generation(8, "/other");
        assert!(connection.matches_confirmation(8, "/w10-save"));
        connection.clear_preview_generation(8, "/w10-save");
        assert!(lock_or_recover(&connection.preview).current.is_none());
        assert!(!connection.matches_confirmation(8, "/w10-save"));
    }

    #[test]
    fn business_failed_projects_safe_reason_and_preserves_correlation() {
        let id: OperationId = serde_json::from_value(json!("op-test-1")).unwrap();
        let error = RpcError::business_failed(&CoreError::Config("session is not idle".to_string()), Some(&id));
        let wire = serde_json::to_value(&error).unwrap();
        assert_eq!(wire["code"], -32000);
        assert_eq!(wire["message"], "session is not idle");
        assert_eq!(wire["data"], json!({"operation_id": id.as_str()}));

        let uncorrelated = RpcError::business_failed(&CoreError::Config("upstream unavailable".to_string()), None);
        let wire = serde_json::to_value(uncorrelated).unwrap();
        assert_eq!(wire["code"], -32000);
        assert!(wire.get("data").is_none());
    }

    #[test]
    fn business_failed_redacts_credentials_and_falls_back_on_blank_reason() {
        let error = RpcError::business_failed(
            &CoreError::Config("request failed api_key=sk-supersecretvalue at https://user:pw@example.test/v1".to_string()),
            None,
        );
        assert!(!error.message.contains("sk-supersecretvalue"));
        assert!(!error.message.contains("pw@"));
        assert_ne!(error.message, "Operation failed");

        let blank = RpcError::business_failed(&CoreError::Config("   \t  ".to_string()), None);
        assert_eq!(blank.message, "Operation failed");
        assert_eq!(blank.code, -32000);
    }

    #[test]
    fn fixed_protocol_errors_keep_exact_messages_and_omit_data() {
        for (error, code, message) in [
            (RpcError::parse_error(), -32700, "Parse error"),
            (RpcError::invalid_request(), -32600, "Invalid Request"),
            (RpcError::method_not_found(), -32601, "Method not found"),
            (RpcError::invalid_params(), -32602, "Invalid params"),
            (RpcError::internal(), -32603, "Internal error"),
            (RpcError::rate_limited(), -32029, "Rate limit exceeded"),
            (RpcError::capacity(), -32030, "Request capacity exceeded"),
        ] {
            let wire = serde_json::to_value(error).unwrap();
            assert_eq!(wire, json!({"code": code, "message": message}));
        }
        let fallback = serde_json::to_value(RpcError::operation_failed(None)).unwrap();
        assert_eq!(fallback, json!({"code": -32000, "message": "Operation failed"}));
    }

    #[tokio::test]
    async fn command_complete_invokes_shared_command_completion_sources() {
        struct FakeMcpShared {
            spec: rcode_protocol::CommandSpec,
        }
        #[async_trait::async_trait]
        impl rcode_protocol::SharedCommand for FakeMcpShared {
            fn spec(&self) -> &rcode_protocol::CommandSpec {
                &self.spec
            }
            fn kind(&self, _: &rcode_protocol::CommandInvocation) -> rcode_protocol::CommandKind {
                rcode_protocol::CommandKind::Action
            }
            fn completion_sources(&self, scope: &Scope) -> Vec<rcode_protocol::CommandInputSource> {
                let mut candidates = vec![rcode_protocol::SegmentedCandidate {
                    value: "global-docs".into(),
                    boundaries: Vec::new(),
                    label: "global-docs".into(),
                    description: "MCP server".into(),
                }];
                if scope
                    .service::<CommandContext>()
                    .and_then(|c| c.session_id.clone())
                    .is_some_and(|s| s.0 == "sess-1")
                {
                    candidates.push(rcode_protocol::SegmentedCandidate {
                        value: "ws-proj-db".into(),
                        boundaries: Vec::new(),
                        label: "ws-proj-db".into(),
                        description: "MCP server".into(),
                    });
                }
                vec![rcode_protocol::CommandInputSource {
                    key: "mcp.servers",
                    candidates,
                    list_separator: None,
                }]
            }
            async fn execute(
                &self,
                _: &Scope,
                _: Option<OperationContext>,
                _: &CommandContext,
                _: &rcode_protocol::CommandInvocation,
            ) -> CoreResult<rcode_protocol::CommandOutput> {
                unreachable!()
            }
        }

        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let registry = Arc::new(CommandRegistry::new());
        registry
            .register(Arc::new(FakeMcpShared {
                spec: rcode_protocol::CommandSpec {
                    name: "/mcp".into(),
                    aliases: Vec::new(),
                    summary: "mcp".into(),
                    grammar: rcode_protocol::CommandGrammar {
                        alternatives: vec![rcode_protocol::CommandAlternative {
                            arguments: vec![
                                rcode_protocol::CommandArgSpec {
                                    name: "action".into(),
                                    syntax_label: None,
                                    kind: rcode_protocol::CommandArgKind::Literal {
                                        value: "enable".into(),
                                        description: "enable".into(),
                                    },
                                    cardinality: rcode_protocol::CommandArgCardinality::Required,
                                    candidate_source: None,
                                    raw_syntax: None,
                                },
                                rcode_protocol::CommandArgSpec {
                                    name: "id".into(),
                                    syntax_label: None,
                                    kind: rcode_protocol::CommandArgKind::Token,
                                    cardinality: rcode_protocol::CommandArgCardinality::Required,
                                    candidate_source: Some(CommandCandidateSource::Context {
                                        key: "mcp.servers".into(),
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
            }))
            .unwrap();
        scope.register_service(registry).unwrap();

        let result = command_complete(
            &scope,
            json!({ "input": "/mcp enable ", "session_id": "sess-1" }),
        )
        .await
        .expect("command.complete succeeds for SharedCommand");
        let inserts: Vec<&str> = result["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["insert_text"].as_str().unwrap())
            .collect();
        assert!(inserts.contains(&"global-docs"), "{inserts:?}");
        assert!(inserts.contains(&"ws-proj-db"), "{inserts:?}");
        assert!(scope.service::<CommandContext>().is_none());
    }

    #[test]
    fn daemon_fs_dirs_completion_handles_quotes_symlinks_home_fallback_and_windows_sep() {
        assert_eq!(
            daemon_new_dir_prefix(r#"/new -d "My Folder/sub""#, r#"/new -d "My Folder/sub"#.len())
                .as_deref(),
            Some("My Folder/sub")
        );
        assert_eq!(
            daemon_new_dir_prefix(r"/new -d My\ Folder/sub", r"/new -d My\ Folder/sub".len())
                .as_deref(),
            Some("My Folder/sub")
        );
        assert_eq!(
            daemon_new_dir_prefix(r"/new -d 'C:\My Folder\'", r"/new -d 'C:\My Folder\".len())
                .as_deref(),
            Some(r"C:\My Folder\")
        );

        let dir = std::env::temp_dir().join(format!(
            "rcode-daemon-fs-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let home = dir.join("home");
        let project = home.join("work");
        let target = dir.join("target");
        std::fs::create_dir_all(project.join("sub")).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, project.join("sym")).unwrap();

        let same_cwd = list_daemon_fs_dirs_with(Some(&project), Some(&home), Some(&project), "", '/');
        assert!(same_cwd.iter().any(|c| c.value == "sub/"), "{same_cwd:?}");
        #[cfg(unix)]
        assert!(same_cwd.iter().any(|c| c.value == "sym/"), "{same_cwd:?}");

        let fallback_home = list_daemon_fs_dirs_with(None, Some(&home), Some(&dir), "", '/');
        assert!(fallback_home.iter().any(|c| c.value == "~/work/"), "{fallback_home:?}");

        let fallback_home_win = list_daemon_fs_dirs_with(None, Some(&home), Some(&dir), "", '\\');
        assert!(fallback_home_win.iter().any(|c| c.value == r"~\work\"), "{fallback_home_win:?}");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
