//! Multi-session manager and `dyn SessionController` implementation.
//!
//! Owns the live session registry, per-session scope trees, turn queues, per-agent mailboxes, and
//! hierarchical cancellation. Turns are serialized per session worker; distinct sessions (and
//! subagents) execute concurrently.
//!
//! Spec: AGT-API-01, AGT-API-03, AGT-ACC-01, AGT-ACC-04, AGT-ACC-08, AGT-ACC-09,
//! Session model metadata is validated before persistence and updated atomically for live sessions.
//! CTR-INV-01

use crate::config::{read_config, AgentRuntimeConfig};
use crate::memory::InMemorySessionStore;
use crate::util::{lock_or_recover, now_ms};
use crate::SOURCE;
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, EventEnvelope, EventReceiver, EventTopic, Scope};
use rcode_protocol::{keys, session_metadata_keys};
use rcode_protocol::topics;
use rcode_protocol::{
    AgentContextState, AgentId, AgentMailbox, AgentMailboxMessage, ArtifactStore, ContextMode,
    DialogMessage, LiveSessionStatus, ModelSpec, SessionClosedEvent, SessionController,
    SessionCreatedEvent,
    SessionId, SessionMeta, SessionMetadataUpdatedEvent, SessionModelConfig, SessionStore,
    StatusBarItemProvider, StatusBarRegistry, StatusBarUpdatedEvent, SubagentSpawner, TokenUsage,
    TurnCompletedEvent, TurnCompletionStatus, TurnId, TurnMetricsPage, TurnMetricsSummary,
    TurnSubmittedEvent,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::{mpsc, oneshot, watch, OwnedMutexGuard};
use tokio::task::JoinHandle;
use uuid::Uuid;

/// One shared per-session subagent permit pool (`AGT-API-05`, `AGT-ACC-05`, `AGT-DEC-03`).
///
/// The pool is never replaced: changing the turn-pinned `max_concurrent_subagents` updates the
/// limit in place, so permits already held by running subagents keep counting against the session
/// quota. Main-agent spawns wait; nested spawns fail fast in `spawn_subagent`.
pub(crate) struct SessionQuota {
    state: Mutex<QuotaState>,
    wakeup: watch::Sender<u64>,
}

struct QuotaState {
    limit: usize,
    active: usize,
}

/// One active subagent slot; releasing it wakes a waiting main-agent spawn.
pub(crate) struct QuotaPermit {
    quota: Arc<SessionQuota>,
}

impl SessionQuota {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        let (wakeup, _) = watch::channel(0u64);
        Arc::new(Self {
            state: Mutex::new(QuotaState {
                limit: limit.max(1),
                active: 0,
            }),
            wakeup,
        })
    }

    /// Applies a new turn-pinned limit without replacing the pool or its active permits.
    pub(crate) fn set_limit(&self, limit: usize) {
        let limit = limit.max(1);
        {
            let mut state = lock_or_recover(&self.state);
            if state.limit == limit {
                return;
            }
            state.limit = limit;
        }
        self.notify_waiters();
    }

    pub(crate) fn limit(&self) -> usize {
        lock_or_recover(&self.state).limit
    }

    /// Number of active subagent permits currently held by this session's tree.
    pub(crate) fn active(&self) -> usize {
        lock_or_recover(&self.state).active
    }

    /// Subscribes before the caller checks for a permit, so a release between the check and the
    /// wait cannot be lost.
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.wakeup.subscribe()
    }

    pub(crate) fn try_acquire(self: &Arc<Self>) -> Option<QuotaPermit> {
        let mut state = lock_or_recover(&self.state);
        if state.active >= state.limit {
            return None;
        }
        state.active += 1;
        drop(state);
        Some(QuotaPermit {
            quota: Arc::clone(self),
        })
    }

    fn notify_waiters(&self) {
        self.wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

impl Drop for QuotaPermit {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.quota.state);
        debug_assert!(
            state.active > 0,
            "a session quota permit was released without an active slot"
        );
        state.active = state.active.saturating_sub(1);
        drop(state);
        self.quota.notify_waiters();
    }
}

/// Ingress fence shared by `SessionController` calls and admitted runtime events (`AGT-API-08`).
///
/// `StopIngress` changes no admission. `DrainObservers` installs the one durable seal at its
/// start: calls/events admitted before it hold a guard and settle during the final drain, while
/// later controller calls are rejected with `CoreError::Cancelled` and the ingress never dequeues
/// an event after it. Dequeue and admission are linearized with the seal by the runtime's
/// synchronous `ingress_seal_gate`, so an event is either dequeued and admitted before the seal
/// or left in its reliable receiver for the phase's final fence; the `run` loop never dequeues
/// after the seal (`AGT-ACC-10`).
pub(crate) struct RuntimeAdmission {
    state: Mutex<AdmissionState>,
    wakeup: watch::Sender<u64>,
}

struct AdmissionState {
    sealed: bool,
    active: usize,
}

/// One admitted lifecycle call or event dispatch; dropping it wakes drain waiters.
pub(crate) struct AdmissionGuard {
    admission: Arc<RuntimeAdmission>,
}

impl RuntimeAdmission {
    fn new() -> Arc<Self> {
        let (wakeup, _) = watch::channel(0u64);
        Arc::new(Self {
            state: Mutex::new(AdmissionState {
                sealed: false,
                active: 0,
            }),
            wakeup,
        })
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.wakeup.subscribe()
    }

    /// Installs the seal; callers must hold the runtime's synchronous `ingress_seal_gate`.
    fn seal(&self) {
        let newly_sealed = {
            let mut state = lock_or_recover(&self.state);
            if state.sealed {
                false
            } else {
                state.sealed = true;
                true
            }
        };
        if newly_sealed {
            self.notify_waiters();
        }
    }

    pub(crate) fn sealed(&self) -> bool {
        lock_or_recover(&self.state).sealed
    }

    pub(crate) fn active(&self) -> usize {
        lock_or_recover(&self.state).active
    }

    /// Admits one lifecycle call or event unless the final seal was installed.
    pub(crate) fn try_admit(self: Arc<Self>) -> CoreResult<AdmissionGuard> {
        let mut state = lock_or_recover(&self.state);
        if state.sealed {
            return Err(CoreError::Cancelled);
        }
        state.active += 1;
        drop(state);
        Ok(AdmissionGuard { admission: self })
    }

    /// Waits until every admitted call/event has settled; used by both drain phases.
    pub(crate) async fn wait_settled(&self) -> CoreResult<()> {
        let mut wakeup = self.subscribe();
        loop {
            if self.active() == 0 {
                return Ok(());
            }
            wakeup.changed().await.map_err(|_| {
                CoreError::Checkpoint(
                    "agent runtime admission waiters were dropped".to_string(),
                )
            })?;
        }
    }

    fn notify_waiters(&self) {
        self.wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        {
            let mut state = lock_or_recover(&self.admission.state);
            state.active = state.active.saturating_sub(1);
        }
        self.admission.notify_waiters();
    }
}

/// Per-worker turn activity and final idle-publication fence for producer quiescence.
#[derive(Default)]
pub(crate) struct WorkerActivity {
    pub(crate) queued: usize,
    pub(crate) running: bool,
    /// Display is idle while the final scoped status invalidation is still pending.
    pub(crate) idle_publication_pending: bool,
}
impl WorkerActivity {
    fn is_busy(&self) -> bool {
        self.queued > 0 || self.running
    }

    fn finish_running_job(&mut self) -> bool {
        let was_busy = self.is_busy();
        self.running = false;
        let became_idle = was_busy && !self.is_busy();
        if became_idle {
            self.idle_publication_pending = true;
        }
        became_idle
    }

    fn finish_idle_publication(&mut self) {
        self.idle_publication_pending = false;
    }

    fn is_drained(&self) -> bool {
        self.queued == 0 && !self.running && !self.idle_publication_pending
    }
}

/// The two reliable receivers this extension consumes, owned by whichever task drains them.
pub(crate) struct IngressReceivers {
    pub(crate) turn_events: EventReceiver<TurnSubmittedEvent>,
    pub(crate) mailbox_events: EventReceiver<AgentMailboxMessage>,
}

/// One deterministic reliable-receiver fence driven through the `run` task (`AGT-API-08`).
pub(crate) enum DrainCommand {
    /// Drain queued work now and keep consuming (`DrainProducers`).
    Fence(oneshot::Sender<DrainReport>),
    /// Drain queued work now, then stop consuming at the final seal (`DrainObservers`).
    Seal(oneshot::Sender<DrainReport>),
}

/// What one reliable-receiver fence handled; `dispatched_turns == 0` proves no turn remains queued.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DrainReport {
    pub(crate) dispatched_turns: usize,
}

/// Unread root-mailbox contents moved into the capture buffer, with the creation capacity.
#[derive(Clone)]
pub(crate) struct CapturedMailbox {
    pub(crate) capacity: usize,
    pub(crate) unread: Vec<AgentMailboxMessage>,
}

/// Outcome of one seal-gated reliable receive (`AGT-API-08`/`AGT-ACC-10`).
pub(crate) enum GatedIngress<T: Send + Sync + 'static> {
    /// Dequeued and admitted before the seal; the guard spans routing/dispatch.
    Event(EventEnvelope<T>, AdmissionGuard),
    /// The seal linearized first. Nothing was dequeued, so the final fence drains the queue.
    Sealed,
    /// The reliable channel closed.
    Closed,
    /// Fail-closed invariant violation: an envelope was dequeued while the shared gate ruled out
    /// an interleaved seal, yet admission still failed.
    ///
    /// The run task propagates this value-free error, so the engine treats the runtime as failed
    /// and skips checkpoint commit instead of silently turning the dequeue into a successful
    /// sealed receive. The envelope is intentionally not carried.
    Fatal(CoreError),
}

/// Test-only deterministic pause before the initial seal-gated receives poll their receivers.
#[cfg(test)]
pub(crate) struct IngressBoundary {
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
    released: AtomicBool,
}

#[cfg(test)]
impl IngressBoundary {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            arrived: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            released: AtomicBool::new(false),
        })
    }

    pub(crate) async fn wait_arrived(&self) {
        self.arrived.notified().await;
    }

    pub(crate) fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.release.notify_waiters();
    }
}

/// One registered live session and its isolated scope tree.
pub(crate) struct SessionHandle {
    pub(crate) meta: Mutex<SessionMeta>,
    pub(crate) session_id: SessionId,
    pub(crate) agent_id: AgentId,
    /// Session `Scope` (`session.meta`, `shared.artifacts`).
    pub(crate) scope: Scope,
    /// Root `AgentContext Scope` for this session's main agent.
    pub(crate) agent_scope: Scope,
    /// Registered root mailbox, owned here and in the agent scope.
    pub(crate) root_mailbox: Arc<AgentMailbox>,
    /// Root mailbox creation capacity (`AGT-DEC-04`/`AGT-DEC-07`), captured for checkpointing.
    pub(crate) mailbox_capacity: usize,
    pub(crate) store: Arc<dyn SessionStore>,
    /// One shared per-session subagent permit pool; active permits survive limit changes.
    pub(crate) quota: Arc<SessionQuota>,
    pub(crate) queue: mpsc::UnboundedSender<Arc<TurnSubmittedEvent>>,
    /// Child IDs currently executing, shared by every turn in this session.
    pub(crate) active_children: Mutex<HashSet<AgentId>>,
    pub(crate) worker: Mutex<Option<JoinHandle<()>>>,
    /// Queued/running producer state for the graceful drain fence.
    pub(crate) activity: Mutex<WorkerActivity>,
    pub(crate) active_turn: Mutex<Option<ActiveTurn>>,
}

impl SessionHandle {
    /// Returns one coherent snapshot of the live session metadata.
    pub(crate) fn meta(&self) -> SessionMeta {
        lock_or_recover(&self.meta).clone()
    }
}

pub(crate) enum CloseDeleteOutcome {
    Deleted { live_closed: bool },
    Unknown,
    InProgress,
    Unavailable,
    LookupFailed,
    CloseFailed { live_closed: bool },
    DeleteFailed { live_closed: bool },
}

struct SessionGate {
    runtime: Arc<RuntimeCore>,
    session_id: SessionId,
    gate: Arc<tokio::sync::Mutex<()>>,
}

impl Drop for SessionGate {
    fn drop(&mut self) {
        self.runtime
            .release_attach_gate_if_idle(&self.session_id, &self.gate);
    }
}

struct SessionGateGuard {
    lock: Option<OwnedMutexGuard<()>>,
    _gate: SessionGate,
}

impl Drop for SessionGateGuard {
    fn drop(&mut self) {
        drop(self.lock.take());
    }
}

struct DeletionGuard {
    runtime: Arc<RuntimeCore>,
    session_id: SessionId,
}

impl Drop for DeletionGuard {
    fn drop(&mut self) {
        lock_or_recover(&self.runtime.deleting_sessions).remove(&self.session_id);
        self.runtime.wake_deletion_waiters();
    }
}

fn deleting_session_error() -> CoreError {
    CoreError::Config("session deletion in progress".to_string())
}


/// Deterministic session root agent identity: `<session_id>.agent-0`.
///
/// The `.` separator keeps the derived ID inside the session store's safe path-character set
/// (`[A-Za-z0-9._-]`), so it is persisted verbatim without encoding (`AGT-ACC-09`, `STR-API-03`).
pub(crate) fn root_agent_id(session_id: &SessionId) -> AgentId {
    AgentId::new(format!("{}.agent-0", session_id.0))
}

/// In-flight turn handle used by single-turn cancellation.
pub(crate) struct ActiveTurn {
    pub(crate) turn_id: TurnId,
    pub(crate) scope: Scope,
}

#[derive(Clone, Copy)]
enum RuntimeStatusKind {
    TurnStatus,
    Model,
    Session,
    BackgroundBusy,
}

impl RuntimeStatusKind {
    fn key(self) -> &'static str {
        match self {
            Self::TurnStatus => "turn_status",
            Self::Model => "model",
            Self::Session => "session",
            Self::BackgroundBusy => "background_busy",
        }
    }
}

struct RuntimeStatusProvider {
    kind: RuntimeStatusKind,
    runtime: Weak<RuntimeCore>,
}

pub(crate) fn register_status_providers(
    registry: &StatusBarRegistry,
    runtime: &Arc<RuntimeCore>,
) -> CoreResult<()> {
    let runtime = Arc::downgrade(runtime);
    for kind in [
        RuntimeStatusKind::TurnStatus,
        RuntimeStatusKind::Model,
        RuntimeStatusKind::Session,
        RuntimeStatusKind::BackgroundBusy,
    ] {
        registry.register(Arc::new(RuntimeStatusProvider {
            kind,
            runtime: runtime.clone(),
        }))?;
    }
    Ok(())
}

impl StatusBarItemProvider for RuntimeStatusProvider {
    fn key(&self) -> &'static str {
        self.kind.key()
    }

    fn value(&self, scope: &Scope, session_id: Option<&SessionId>) -> Option<String> {
        let Some(runtime) = self.runtime.upgrade() else {
            return Some(String::new());
        };
        let value = match self.kind {
            RuntimeStatusKind::TurnStatus => session_id
                .and_then(|id| live_session(&runtime, id))
                .filter(|session| lock_or_recover(&session.active_turn).is_some())
                .map_or_else(String::new, |session| {
                    format!("turn running in {}", status_session_label(&session))
                }),
            RuntimeStatusKind::Model => session_id
                .and_then(|id| live_session(&runtime, id))
                .map_or_else(String::new, |session| model_status(scope, &session)),
            RuntimeStatusKind::Session => session_id
                .and_then(|id| live_session(&runtime, id))
                .map_or_else(String::new, |session| status_session_label(&session)),
            RuntimeStatusKind::BackgroundBusy => {
                background_busy_status(&runtime, session_id)
            }
        };
        Some(value)
    }
}

fn live_session(runtime: &RuntimeCore, session_id: &SessionId) -> Option<Arc<SessionHandle>> {
    lock_or_recover(&runtime.sessions).get(session_id).cloned()
}

fn status_session_label(session: &SessionHandle) -> String {
    let meta = lock_or_recover(&session.meta);
    match meta.title.as_deref().filter(|title| !title.is_empty()) {
        Some(title) => title.to_string(),
        None => session.session_id.0.clone(),
    }
}

fn model_status(scope: &Scope, session: &SessionHandle) -> String {
    {
        let meta = lock_or_recover(&session.meta);
        if let Some(raw) = meta.metadata.get(session_metadata_keys::MODEL) {
            return ModelSpec::parse(raw)
                .map(|model| model.to_string())
                .unwrap_or_default();
        }
    }

    read_config(scope)
        .map(|config| ModelSpec {
            provider: config.default_provider,
            model: config.default_model,
            thinking_level: None,
        })
        .map(|model| model.to_string())
        .unwrap_or_default()
}

/// Counts active or queued turns, but not `WorkerActivity::running`, which remains set until
/// after `session.turn.completed` is published.
fn background_busy_status(runtime: &RuntimeCore, focused: Option<&SessionId>) -> String {
    let sessions = lock_or_recover(&runtime.sessions);
    let mut busy_count = 0;
    for (session_id, session) in sessions.iter() {
        if focused == Some(session_id) {
            continue;
        }
        let active = lock_or_recover(&session.active_turn).is_some();
        let queued = lock_or_recover(&session.activity).queued > 0;
        if active || queued {
            busy_count += 1;
        }
    }
    if busy_count == 0 {
        String::new()
    } else {
        format!("{busy_count} background session(s) busy")
    }
}

/// Shared runtime state registered as `SessionController` and `SubagentSpawner` services.
pub(crate) struct RuntimeCore {
    pub(crate) root: Scope,
    pub(crate) fallback_store: Arc<InMemorySessionStore>,
    pub(crate) sessions: Mutex<HashMap<SessionId, Arc<SessionHandle>>>,
    /// Weak per-agent mailbox directory used to route `agent.mailbox.message` events.
    pub(crate) agent_mailboxes: Mutex<HashMap<(SessionId, AgentId), Weak<AgentMailbox>>>,
    /// Serializes session creation so the concurrency limit cannot be raced.
    creation: tokio::sync::Mutex<()>,
    /// Per-session gates serialize attachment, creation, and close/delete operations.
    attach_gates: Mutex<HashMap<SessionId, Arc<tokio::sync::Mutex<()>>>>,
    deleting_sessions: Mutex<HashSet<SessionId>>,
    deletion_wakeup: watch::Sender<u64>,
    /// Graceful checkpoint ingress/admission fence (`AGT-API-08`).
    pub(crate) admission: Arc<RuntimeAdmission>,
    /// Wakes drain waiters whenever a session worker queue/running state changes.
    pub(crate) producer_wakeup: watch::Sender<u64>,
    /// One-shot drain fences handed to the `run` ingress loop.
    drain_requests: mpsc::UnboundedSender<DrainCommand>,
    drain_receiver: Mutex<Option<mpsc::UnboundedReceiver<DrainCommand>>>,
    /// Reliable receivers before `run` takes them over; phases drain them when it never started.
    ingress_receivers: Mutex<Option<IngressReceivers>>,
    /// Serializes `run` taking the reliable receivers with a phase draining them locally.
    receiver_gate: tokio::sync::Mutex<()>,
    /// Short synchronous gate linearizing reliable dequeue+admission with the final seal.
    ///
    /// Holding this across the non-awaiting `recv` poll and admission record makes the seal and a
    /// dequeue atomic: no envelope can be removed from a receiver after the seal linearizes. It
    /// is never held across an await.
    ingress_seal_gate: Mutex<()>,
    /// Whether the `run` ingress loop is alive; drain requests fall back to local draining once
    /// it is gone.
    pub(crate) run_alive: watch::Sender<bool>,
    /// Runtime-owned sealed root-mailbox capture buffer (`AGT-API-08`/`AGT-DEC-07`).
    pub(crate) captured_mailboxes: Mutex<Option<Vec<(SessionId, CapturedMailbox)>>>,
    /// `StopIngress` recorded that graceful checkpoint preparation has begun.
    preparation_started: AtomicBool,
    /// `DrainObservers` completed its final reliable-receiver fence.
    final_fence_done: AtomicBool,
    /// `DrainObservers` moved the unread root mailboxes into the capture buffer.
    observers_drained: AtomicBool,
    /// Test-only deterministic pause before the `run` loop's first gated receive.
    #[cfg(test)]
    test_boundary: Mutex<Option<Arc<IngressBoundary>>>,
    /// Test-only wakeup once the `run` loop observes the seal (for the post-seal regression).
    #[cfg(test)]
    sealed_observed: tokio::sync::Notify,
    self_ref: OnceLock<Weak<RuntimeCore>>,
}

impl RuntimeCore {
    pub(crate) fn new(root: Scope) -> Arc<Self> {
        let (drain_requests, drain_receiver) = mpsc::unbounded_channel();
        let (producer_wakeup, _) = watch::channel(0u64);
        let (run_alive, _) = watch::channel(false);
        let (deletion_wakeup, _) = watch::channel(0u64);
        let runtime = Arc::new(Self {
            root,
            fallback_store: Arc::new(InMemorySessionStore::new()),
            sessions: Mutex::new(HashMap::new()),
            agent_mailboxes: Mutex::new(HashMap::new()),
            creation: tokio::sync::Mutex::new(()),
            attach_gates: Mutex::new(HashMap::new()),
            deleting_sessions: Mutex::new(HashSet::new()),
            deletion_wakeup,
            admission: RuntimeAdmission::new(),
            producer_wakeup,
            drain_requests,
            drain_receiver: Mutex::new(Some(drain_receiver)),
            ingress_receivers: Mutex::new(None),
            receiver_gate: tokio::sync::Mutex::new(()),
            ingress_seal_gate: Mutex::new(()),
            run_alive,
            captured_mailboxes: Mutex::new(None),
            preparation_started: AtomicBool::new(false),
            final_fence_done: AtomicBool::new(false),
            observers_drained: AtomicBool::new(false),
            #[cfg(test)]
            test_boundary: Mutex::new(None),
            #[cfg(test)]
            sealed_observed: tokio::sync::Notify::new(),
            self_ref: OnceLock::new(),
        });
        let _ = runtime.self_ref.set(Arc::downgrade(&runtime));
        runtime
    }

    pub(crate) fn this(&self) -> Arc<Self> {
        self.self_ref
            .get()
            .and_then(Weak::upgrade)
            .expect("agent runtime self reference must outlive the runtime")
    }

    /// Registers the public session/subagent services on the root scope (`CTR-API-02`).
    pub(crate) fn register(&self, scope: &Scope) -> CoreResult<()> {
        let this = self.this();
        let controller: Arc<RuntimeCore> = Arc::clone(&this);
        let controller: Arc<dyn SessionController> = controller;
        scope.register_service::<dyn SessionController>(controller)?;
        let spawner: Arc<RuntimeCore> = Arc::clone(&this);
        let spawner: Arc<dyn SubagentSpawner> = spawner;
        scope.register_service::<dyn SubagentSpawner>(spawner)?;
        scope.register_service::<RuntimeCore>(this)
    }

    /// Publishes a typed event under the caller's scope, returning its event id.
    pub(crate) async fn publish<T: Send + Sync + 'static>(
        &self,
        scope: &Scope,
        topic: &EventTopic<T>,
        payload: T,
    ) -> CoreResult<u64> {
        scope
            .event_bus()
            .publish(topic, scope, SOURCE, None, payload)
            .await
    }

    /// Publishes an observational event; failures are logged instead of aborting a turn.
    pub(crate) async fn publish_logged<T: Send + Sync + 'static>(
        &self,
        scope: &Scope,
        topic: &EventTopic<T>,
        payload: T,
    ) {
        if let Err(error) = self.publish(scope, topic, payload).await {
            tracing::warn!(topic = topic.name(), %error, "failed to publish agent runtime event");
        }
    }

    async fn publish_live_session_count_updated(&self) {
        self.publish_logged(
            &self.root,
            &topics::STATUS_BAR_UPDATED,
            StatusBarUpdatedEvent {
                session_id: None,
                key: Some("live_session_count".to_string()),
            },
        )
        .await;
    }
    async fn publish_session_status_updated(
        &self,
        handle: &SessionHandle,
        key: Option<&'static str>,
    ) {
        self.publish_logged(
            &handle.scope,
            &topics::STATUS_BAR_UPDATED,
            StatusBarUpdatedEvent {
                session_id: Some(handle.session_id.clone()),
                key: key.map(str::to_string),
            },
        )
        .await;
    }

    pub(crate) fn register_agent_mailbox(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        mailbox: &Arc<AgentMailbox>,
    ) {
        lock_or_recover(&self.agent_mailboxes).insert(
            (session_id.clone(), agent_id.clone()),
            Arc::downgrade(mailbox),
        );
    }

    pub(crate) fn unregister_agent_mailbox(&self, session_id: &SessionId, agent_id: &AgentId) {
        lock_or_recover(&self.agent_mailboxes).remove(&(session_id.clone(), agent_id.clone()));
    }

    pub(crate) fn spawn_worker(
        &self,
        handle: &Arc<SessionHandle>,
        mut queue: mpsc::UnboundedReceiver<Arc<TurnSubmittedEvent>>,
    ) {
        let runtime = self.this();
        let worker_handle = Arc::clone(handle);
        let worker = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = worker_handle.scope.cancellation().cancelled() => break,
                    job = queue.recv() => match job {
                        Some(job) => {
                            runtime.begin_job(&worker_handle);
                            runtime.run_turn(&worker_handle, &job).await;
                            runtime.end_job(&worker_handle).await;
                        }
                        None => break,
                    },
                }
            }
        });
        *lock_or_recover(&handle.worker) = Some(worker);
    }

    /// Prefers an externally registered store, else keeps the internal fallback (`AGT-DEC-02`).
    pub(crate) fn resolve_store(&self) -> Arc<dyn SessionStore> {
        match self.root.service::<dyn SessionStore>() {
            Some(store) => store,
            None => {
                let fallback: Arc<dyn SessionStore> = self.fallback_store.clone();
                fallback
            }
        }
    }

    fn session_gate(&self, session_id: &SessionId) -> SessionGate {
        let gate = {
            let mut gates = lock_or_recover(&self.attach_gates);
            Arc::clone(
                gates
                    .entry(session_id.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        SessionGate {
            runtime: self.this(),
            session_id: session_id.clone(),
            gate,
        }
    }

    async fn lock_session(&self, session_id: &SessionId) -> SessionGateGuard {
        let gate = self.session_gate(session_id);
        let lock = Arc::clone(&gate.gate).lock_owned().await;
        SessionGateGuard {
            lock: Some(lock),
            _gate: gate,
        }
    }

    async fn lock_available_session(&self, session_id: &SessionId) -> CoreResult<SessionGateGuard> {
        let gate = self.session_gate(session_id);
        let mut wakeup = self.deletion_wakeup.subscribe();
        loop {
            if self.session_is_deleting(session_id) {
                return Err(deleting_session_error());
            }
            tokio::select! {
                biased;
                changed = wakeup.changed() => {
                    changed.map_err(|_| CoreError::Cancelled)?;
                }
                lock = Arc::clone(&gate.gate).lock_owned() => {
                    if self.session_is_deleting(session_id) {
                        drop(lock);
                        return Err(deleting_session_error());
                    }
                    return Ok(SessionGateGuard {
                        lock: Some(lock),
                        _gate: gate,
                    });
                }
            }
        }
    }

    fn session_is_deleting(&self, session_id: &SessionId) -> bool {
        lock_or_recover(&self.deleting_sessions).contains(session_id)
    }

    fn wake_deletion_waiters(&self) {
        self.deletion_wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    fn begin_deletion(&self, session_id: &SessionId) -> Option<DeletionGuard> {
        if !lock_or_recover(&self.deleting_sessions).insert(session_id.clone()) {
            return None;
        }
        self.wake_deletion_waiters();
        Some(DeletionGuard {
            runtime: self.this(),
            session_id: session_id.clone(),
        })
    }

    fn begin_close_session(&self, session_id: &SessionId) -> CoreResult<Arc<SessionHandle>> {
        let handle = lock_or_recover(&self.sessions)
            .remove(session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        handle.scope.cancel();
        lock_or_recover(&self.agent_mailboxes).retain(|(id, _), _| id != session_id);
        Ok(handle)
    }

    async fn publish_session_closed(&self, handle: &SessionHandle, reason: String) {
        self.publish_logged(
            &handle.scope,
            &topics::SESSION_CLOSED,
            SessionClosedEvent {
                session_id: handle.session_id.clone(),
                reason,
            },
        )
        .await;
    }

    async fn settle_closed_session(&self, handle: &SessionHandle) -> CoreResult<()> {
        let worker = lock_or_recover(&handle.worker).take();
        let worker_result = match worker {
            Some(worker) => worker.await,
            None => Ok(()),
        };
        let mut wakeup = handle.quota.subscribe();
        while handle.quota.active() != 0 {
            wakeup.changed().await.map_err(|_| CoreError::Cancelled)?;
        }
        worker_result.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session worker failed to settle".to_string(),
        })
    }

    pub(crate) async fn close_and_delete(&self, session_id: &SessionId) -> CloseDeleteOutcome {
        let admission = match self.admit_lifecycle() {
            Ok(admission) => admission,
            Err(_) => return CloseDeleteOutcome::Unavailable,
        };
        // Unknown targets must not interfere with another operation on the same ID.
        let live = lock_or_recover(&self.sessions).contains_key(session_id);
        if !live {
            match self.resolve_store().list_sessions().await {
                Ok(sessions) if sessions.iter().any(|meta| &meta.session_id == session_id) => {}
                Ok(_) => return CloseDeleteOutcome::Unknown,
                Err(_) => return CloseDeleteOutcome::LookupFailed,
            }
        }
        let Some(deletion) = self.begin_deletion(session_id) else {
            return CloseDeleteOutcome::InProgress;
        };
        let runtime = self.this();
        let session_id = session_id.clone();
        match tokio::spawn(async move {
            let _admission = admission;
            let _deletion = deletion;
            runtime.close_and_delete_inner(&session_id).await
        })
        .await
        {
            Ok(outcome) => outcome,
            Err(_) => CloseDeleteOutcome::Unavailable,
        }
    }

    async fn close_and_delete_inner(&self, session_id: &SessionId) -> CloseDeleteOutcome {
        let _gate = self.lock_session(session_id).await;
        let store = self.resolve_store();
        let live = lock_or_recover(&self.sessions).contains_key(session_id);
        if !live {
            match store.list_sessions().await {
                Ok(sessions) if sessions.iter().any(|meta| &meta.session_id == session_id) => {}
                Ok(_) => return CloseDeleteOutcome::Unknown,
                Err(_) => return CloseDeleteOutcome::LookupFailed,
            }
        }

        if live {
            let handle = match self.begin_close_session(session_id) {
                Ok(handle) => handle,
                Err(_) => return CloseDeleteOutcome::CloseFailed { live_closed: false },
            };
            self.publish_live_session_count_updated().await;
            self.publish_session_closed(&handle, "closed via command".to_string())
                .await;
            if self.settle_closed_session(&handle).await.is_err() {
                return CloseDeleteOutcome::CloseFailed { live_closed: true };
            }
        }

        match store.delete_session(session_id).await {
            Ok(()) => CloseDeleteOutcome::Deleted { live_closed: live },
            Err(_) => CloseDeleteOutcome::DeleteFailed { live_closed: live },
        }
    }

    /// Records one accepted turn submission before it is offered to the session worker.
    pub(crate) async fn enqueue_turn(
        &self,
        handle: &Arc<SessionHandle>,
        job: Arc<TurnSubmittedEvent>,
    ) -> bool {
        let (accepted, became_busy) = {
            let mut activity = lock_or_recover(&handle.activity);
            let was_busy = activity.is_busy();
            activity.queued += 1;
            self.wake_producers();
            match handle.queue.send(job) {
                Ok(()) => (true, !was_busy),
                Err(_) => {
                    activity.queued = activity.queued.saturating_sub(1);
                    self.wake_producers();
                    (false, false)
                }
            }
        };
        if became_busy {
            self.publish_session_status_updated(handle, Some("session_state"))
                .await;
        }
        accepted
    }

    fn begin_job(&self, handle: &SessionHandle) {
        {
            let mut activity = lock_or_recover(&handle.activity);
            debug_assert!(
                activity.queued > 0,
                "a session worker started a job that was never queued"
            );
            activity.queued = activity.queued.saturating_sub(1);
            activity.running = true;
        }
        self.wake_producers();
    }

    fn mark_job_finished(&self, handle: &SessionHandle) -> bool {
        let became_idle = lock_or_recover(&handle.activity).finish_running_job();
        self.wake_producers();
        became_idle
    }

    async fn publish_idle_status(&self, handle: &SessionHandle) {
        self.publish_session_status_updated(handle, Some("session_state"))
            .await;
        lock_or_recover(&handle.activity).finish_idle_publication();
        self.wake_producers();
    }

    async fn end_job(&self, handle: &SessionHandle) {
        if self.mark_job_finished(handle) {
            self.publish_idle_status(handle).await;
        }
    }

    pub(crate) fn wake_producers(&self) {
        self.producer_wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    /// Every live session worker is drained, including its final idle-state invalidation.
    pub(crate) fn workers_idle(&self) -> bool {
        lock_or_recover(&self.sessions)
            .values()
            .all(|handle| lock_or_recover(&handle.activity).is_drained())
    }
    pub(crate) async fn wait_workers_idle(&self) -> CoreResult<()> {
        let mut wakeup = self.producer_wakeup.subscribe();
        loop {
            if self.workers_idle() {
                return Ok(());
            }
            wakeup.changed().await.map_err(|_| {
                CoreError::Checkpoint(
                    "agent runtime producer waiters were dropped".to_string(),
                )
            })?;
        }
    }

    pub(crate) fn live_sessions(&self) -> Vec<Arc<SessionHandle>> {
        lock_or_recover(&self.sessions).values().cloned().collect()
    }

    pub(crate) fn take_drain_receiver(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<DrainCommand>> {
        lock_or_recover(&self.drain_receiver).take()
    }

    /// Installs the reliable receivers before `run` takes them over (`AGT-API-08`).
    pub(crate) fn install_ingress_receivers(&self, receivers: IngressReceivers) {
        *lock_or_recover(&self.ingress_receivers) = Some(receivers);
    }

    /// Takes the reliable receivers when no `run` task has consumed them yet.
    pub(crate) fn take_ingress_receivers(&self) -> Option<IngressReceivers> {
        lock_or_recover(&self.ingress_receivers).take()
    }

    /// Takes the reliable receivers for `run`, serialized against a local phase drain.
    pub(crate) async fn take_ingress_receivers_for_run(&self) -> Option<IngressReceivers> {
        let _gate = self.receiver_gate.lock().await;
        lock_or_recover(&self.ingress_receivers).take()
    }

    pub(crate) fn set_run_alive(&self, alive: bool) {
        self.run_alive.send_modify(|current| *current = alive);
    }

    pub(crate) fn run_alive(&self) -> bool {
        *self.run_alive.borrow()
    }

    pub(crate) fn subscribe_run_alive(&self) -> watch::Receiver<bool> {
        self.run_alive.subscribe()
    }

    /// Records that external ingress latched and graceful preparation has begun (`StopIngress`).
    pub(crate) fn begin_preparation(&self) {
        self.preparation_started.store(true, Ordering::SeqCst);
    }

    pub(crate) fn preparation_started(&self) -> bool {
        self.preparation_started.load(Ordering::SeqCst)
    }

    /// Records that the final reliable-receiver fence ran (`DrainObservers`).
    pub(crate) fn mark_final_fence_done(&self) {
        self.final_fence_done.store(true, Ordering::SeqCst);
    }

    pub(crate) fn final_fence_done(&self) -> bool {
        self.final_fence_done.load(Ordering::SeqCst)
    }

    /// Records that the unread root mailboxes were moved into the capture buffer.
    pub(crate) fn mark_observers_drained(&self) {
        self.observers_drained.store(true, Ordering::SeqCst);
    }

    pub(crate) fn observers_drained(&self) -> bool {
        self.observers_drained.load(Ordering::SeqCst)
    }

    /// Admits one lifecycle call under the ingress fence (`AGT-API-08`).
    pub(crate) fn admit_lifecycle(&self) -> CoreResult<AdmissionGuard> {
        Arc::clone(&self.admission).try_admit()
    }

    /// Admits one event dispatch under the same fence as lifecycle calls (`AGT-API-08`).
    pub(crate) fn admit_ingress(&self) -> CoreResult<AdmissionGuard> {
        Arc::clone(&self.admission).try_admit()
    }

    /// Installs the one durable ingress seal at the start of `DrainObservers` (`AGT-API-08`).
    ///
    /// The synchronous gate is shared with `gated_recv`, so a dequeue+admission either completes
    /// before the seal linearizes or observes it and never dequeues.
    pub(crate) fn seal_ingress(&self) {
        let _gate = lock_or_recover(&self.ingress_seal_gate);
        self.admission.seal();
    }

    /// Installs a per-runtime deterministic pause before the first seal-gated receive.
    #[cfg(test)]
    pub(crate) fn install_test_boundary(&self) -> Arc<IngressBoundary> {
        let boundary = IngressBoundary::new();
        *lock_or_recover(&self.test_boundary) = Some(Arc::clone(&boundary));
        boundary
    }

    /// Parks the `run` loop before it polls any receiver until the test releases it.
    ///
    /// Both initial gated receives park at the same boundary; the boundary stays installed and
    /// its released flag makes later receives pass through. This keeps every pre-seal
    /// publication queued until the test installs the seal and releases the loop.
    #[cfg(test)]
    pub(crate) async fn await_test_boundary(&self) {
        let boundary = { lock_or_recover(&self.test_boundary).clone() };
        if let Some(boundary) = boundary {
            if !boundary.released.load(Ordering::Acquire) {
                boundary.arrived.notify_one();
                boundary.release.notified().await;
            }
        }
    }

    /// Signals that the `run` loop observed the seal instead of dequeuing an event.
    #[cfg(test)]
    pub(crate) fn note_test_sealed_observed(&self) {
        self.sealed_observed.notify_one();
    }

    /// Waits until the `run` loop observed the seal instead of dequeuing an event.
    #[cfg(test)]
    pub(crate) async fn wait_test_sealed_observed(&self) {
        self.sealed_observed.notified().await;
    }

    /// Dequeues one reliable event only while the durable ingress seal is observably open.
    ///
    /// The short synchronous `ingress_seal_gate` is held across the non-awaiting `recv` poll and
    /// the admission record for a ready envelope, so `DrainObservers` cannot seal between them.
    /// Pending, closed, and sealed polls take no admission guard, eliminating counter and
    /// notification churn. The pinned `recv` future is retained across pending polls (preserving
    /// its waker registration) and the gate is released before yielding; no lock is held across
    /// an await. Once the seal is observed, nothing is dequeued and any queued event is left to
    /// the phase's authoritative final fence (`AGT-ACC-10`).
    ///
    /// If a ready envelope cannot be admitted even though the shared gate ruled out an
    /// interleaved seal, the receive fails closed with a value-free `Fatal` error. The run task
    /// propagates it so the engine skips checkpoint commit rather than silently accepting a
    /// corrupted state.
    pub(crate) async fn gated_recv<T: Send + Sync + 'static>(
        &self,
        receiver: &mut EventReceiver<T>,
    ) -> GatedIngress<T> {
        #[cfg(test)]
        self.await_test_boundary().await;
        let recv = receiver.recv();
        tokio::pin!(recv);
        poll_fn(|cx| {
            let _gate = lock_or_recover(&self.ingress_seal_gate);
            if self.admission.sealed() {
                return std::task::Poll::Ready(GatedIngress::Sealed);
            }
            match recv.as_mut().poll(cx) {
                std::task::Poll::Pending => std::task::Poll::Pending,
                std::task::Poll::Ready(None) => std::task::Poll::Ready(GatedIngress::Closed),
                std::task::Poll::Ready(Some(envelope)) => match self.admit_ingress() {
                    Ok(admission) => {
                        std::task::Poll::Ready(GatedIngress::Event(envelope, admission))
                    }
                    // Unreachable while every seal holds this gate. Do not convert an already
                    // dequeued envelope into a successful seal; fail the run task instead.
                    Err(_) => std::task::Poll::Ready(GatedIngress::Fatal(CoreError::External {
                        extension: SOURCE.to_string(),
                        message: "agent runtime ingress seal invariant violated".to_string(),
                    })),
                },
            }
        })
        .await
    }

    /// Deterministically drains both reliable receivers until an immediate poll finds them empty.
    ///
    /// This is a single-poll fence, not a yield/sleep budget: each call below polls `recv` exactly
    /// once (`biased` order) and stops the loop when the channel has no queued envelope. Only this
    /// extension's consumer drains a receiver, so an empty poll is authoritative for that instant.
    /// Mailbox messages are routed before turns are dispatched so a turn queued in the same fence
    /// observes its already-routed delivery on its first iteration.
    pub(crate) async fn drain_reliable_work(
        &self,
        receivers: &mut IngressReceivers,
    ) -> DrainReport {
        let mut report = DrainReport::default();
        while let Some(envelope) = poll_buffered(&mut receivers.mailbox_events).await {
            self.route_mailbox((*envelope.payload).clone());
        }
        while let Some(envelope) = poll_buffered(&mut receivers.turn_events).await {
            self.dispatch_turn(envelope.payload.clone()).await;
            report.dispatched_turns += 1;
        }
        report
    }

    /// Runs one reliable-receiver fence through the `run` task (`AGT-API-08`).
    ///
    /// When the `run` task never started, the phase drains the receivers it is holding instead of
    /// blocking on a queue nobody services. Returns an empty report once no receiver remains.
    pub(crate) async fn fence_ingress(&self, seal: bool) -> CoreResult<DrainReport> {
        if self.run_alive() {
            return Ok(self.request_ingress_drain(seal).await?.unwrap_or_default());
        }
        let gate = self.receiver_gate.lock().await;
        if self.run_alive() {
            // `run` started while this phase waited for ownership; let it take the receivers and
            // fence through it instead of draining them locally.
            drop(gate);
            return Ok(self.request_ingress_drain(seal).await?.unwrap_or_default());
        }
        let Some(mut receivers) = self.take_ingress_receivers() else {
            return Ok(DrainReport::default());
        };
        let report = self.drain_reliable_work(&mut receivers).await;
        self.install_ingress_receivers(receivers);
        drop(gate);
        Ok(report)
    }

    /// Requests one fence from the `run` loop; `None` means no live consumer remains.
    async fn request_ingress_drain(&self, seal: bool) -> CoreResult<Option<DrainReport>> {
        let mut alive = self.subscribe_run_alive();
        if !*alive.borrow() {
            return Ok(None);
        }
        let (ack, mut ack_rx) = oneshot::channel();
        let command = if seal {
            DrainCommand::Seal(ack)
        } else {
            DrainCommand::Fence(ack)
        };
        if self.drain_requests.send(command).is_err() {
            return Ok(None);
        }
        loop {
            tokio::select! {
                biased;
                result = &mut ack_rx => {
                    return match result {
                        Ok(report) => Ok(Some(report)),
                        // The consumer exited with the fence before acknowledging it; no receiver
                        // remains for this extension.
                        Err(_) => Ok(None),
                    };
                }
                changed = alive.changed() => {
                    if changed.is_err() || !*alive.borrow() {
                        return Ok(None);
                    }
                }
            }
        }
    }

    /// Builds the live session/agent scope tree without touching the store.
    ///
    /// Used by both create and attach so a stored session admitted by `attach_session` receives
    /// exactly the same isolated scopes, root agent identity, and worker plumbing as a created
    /// one (`AGT-API-03`, `AGT-DEC-05`).
    fn build_live_handle(
        &self,
        meta: SessionMeta,
        store: Arc<dyn SessionStore>,
        config: &AgentRuntimeConfig,
    ) -> (Arc<SessionHandle>, mpsc::UnboundedReceiver<Arc<TurnSubmittedEvent>>) {
        let session_id = meta.session_id.clone();
        // Session Scope: session metadata + collaborative artifacts (`CTR-API-03`).
        let scope = self.root.fork();
        scope.set_local(&keys::SESSION_META, meta.clone());
        scope.set_local(&keys::SHARED_ARTIFACTS, Arc::new(ArtifactStore::new()));

        // Root AgentContext Scope with its bounded mailbox (`AGT-API-03`). The root agent ID is
        // deterministic and path-safe: `<session_id>.agent-0` (`AGT-ACC-09`, `STR-API-03`).
        let agent_scope = scope.fork();
        let agent_id = root_agent_id(&session_id);
        let mailbox = Arc::new(AgentMailbox::new(config.mailbox_capacity));
        agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        agent_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&mailbox));

        let (queue, queue_rx) = mpsc::unbounded_channel();
        let handle = Arc::new(SessionHandle {
            meta: Mutex::new(meta),
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            scope,
            agent_scope,
            root_mailbox: Arc::clone(&mailbox),
            mailbox_capacity: config.mailbox_capacity,
            store,
            quota: SessionQuota::new(config.max_concurrent_subagents),
            active_children: Mutex::new(HashSet::new()),
            queue,
            worker: Mutex::new(None),
            activity: Mutex::new(WorkerActivity::default()),
            active_turn: Mutex::new(None),
        });

        (handle, queue_rx)
    }

    async fn create_session_inner(
        &self,
        requested_id: Option<SessionId>,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<(Arc<SessionHandle>, u64)> {
        // A caller-supplied ID is preserved verbatim; a minted one is a random UUIDv4 so
        // cooperating processes sharing one session namespace cannot collide (`PROTO-API-01`).
        let session_id = requested_id
            .unwrap_or_else(|| SessionId::new(format!("session-{}", Uuid::new_v4())));
        let _gate = self.lock_available_session(&session_id).await?;
        let _creating = self.creation.lock().await;
        if self.session_is_deleting(&session_id) {
            return Err(deleting_session_error());
        }
        let config = read_config(&self.root)?;
        {
            let sessions = lock_or_recover(&self.sessions);
            if sessions.contains_key(&session_id) {
                return Err(CoreError::Config(format!(
                    "session already exists: {}",
                    session_id.0
                )));
            }
            if sessions.len() >= config.max_concurrent_sessions {
                return Err(CoreError::LimitExceeded {
                    resource: "concurrent_sessions".to_string(),
                    limit: config.max_concurrent_sessions,
                });
            }
        }

        let meta = SessionMeta {
            session_id: session_id.clone(),
            title,
            created_at_ms: now_ms(),
            tags,
            metadata,
            extra: serde_json::Map::new(),
        };

        // Spec: AGT-API-03, AGT-ACC-15
        SessionModelConfig::from_metadata(&meta.metadata)?;
        let store = self.resolve_store();
        store.create_session(meta.clone()).await?;
        let (handle, queue_rx) = self.build_live_handle(meta.clone(), store, &config);
        {
            let deleting = lock_or_recover(&self.deleting_sessions);
            if deleting.contains(&session_id) {
                return Err(deleting_session_error());
            }
            let mut sessions = lock_or_recover(&self.sessions);
            self.spawn_worker(&handle, queue_rx);
            sessions.insert(session_id.clone(), Arc::clone(&handle));
            self.register_agent_mailbox(&session_id, &handle.agent_id, &handle.root_mailbox);
        }


        self.publish_live_session_count_updated().await;
        // The receipt is exactly this publication's bus-local ID, never a derived value.
        match self
            .publish(
                &handle.scope,
                &topics::SESSION_CREATED,
                SessionCreatedEvent {
                    meta,
                    scope_id: handle.scope.id(),
                },
            )
            .await
        {
            Ok(event_id) => Ok((handle, event_id)),
            Err(error) => {
                let removed = lock_or_recover(&self.sessions).remove(&session_id).is_some();
                self.unregister_agent_mailbox(&session_id, &handle.agent_id);
                handle.scope.cancel();
                if removed {
                    self.publish_live_session_count_updated().await;
                }
                Err(error)
            }
        }
    }

    /// Admits an already-stored session without re-creating it or publishing `session.created`
    /// (`AGT-API-03`, `AGT-ACC-08`).
    async fn attach_session_inner(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        let _gate = self.lock_available_session(session_id).await?;

        // Idempotent fast path: an already-live session needs no store read.
        let existing = lock_or_recover(&self.sessions).get(session_id).cloned();
        if let Some(handle) = existing {
            return Ok(handle.meta());
        }

        let config = read_config(&self.root)?;
        let store = self.resolve_store();
        // Standalone leased metadata read (`PROTO-API-06`); attach holds no lease across
        // handle construction and never overwrites stored metadata or history.
        let meta = store.load_session(session_id).await?;
        let (handle, queue_rx) = self.build_live_handle(meta.clone(), store, &config);

        {
            let deleting = lock_or_recover(&self.deleting_sessions);
            if deleting.contains(session_id) {
                return Err(deleting_session_error());
            }
            let mut sessions = lock_or_recover(&self.sessions);
            if let Some(existing) = sessions.get(session_id) {
                return Ok(existing.meta());
            }
            self.spawn_worker(&handle, queue_rx);
            sessions.insert(session_id.clone(), Arc::clone(&handle));
            self.register_agent_mailbox(session_id, &handle.agent_id, &handle.root_mailbox);
        }

        self.publish_live_session_count_updated().await;
        self.publish_session_status_updated(&handle, None).await;
        Ok(meta)
    }

    /// Drops a per-session gate once no operation or waiter retains it.
    fn release_attach_gate_if_idle(
        &self,
        session_id: &SessionId,
        gate: &Arc<tokio::sync::Mutex<()>>,
    ) {
        let mut gates = lock_or_recover(&self.attach_gates);
        if gates
            .get(session_id)
            .map_or(false, |current| Arc::ptr_eq(current, gate))
            && Arc::strong_count(gate) == 2
        {
            gates.remove(session_id);
        }
    }

    /// Routes a submitted turn to its session, auto-creating it when configured (`AGT-API-03`).
    pub(crate) async fn dispatch_turn(&self, event: Arc<TurnSubmittedEvent>) {
        let existing = lock_or_recover(&self.sessions)
            .get(&event.session_id)
            .cloned();
        let session = match existing {
            Some(session) => session,
            None => {
                let config = match read_config(&self.root) {
                    Ok(config) => config,
                    Err(error) => {
                        self.fail_unknown_turn(&event, error.to_string()).await;
                        return;
                    }
                };
                if !config.auto_create_session {
                    self.fail_unknown_turn(
                        &event,
                        format!(
                            "unknown session '{}' and auto_create_session is disabled",
                            event.session_id.0
                        ),
                    )
                    .await;
                    return;
                }
                match self
                    .create_session_inner(
                        Some(event.session_id.clone()),
                        None,
                        Vec::new(),
                        BTreeMap::new(),
                    )
                    .await
                {
                    Ok((session, _receipt)) => session,
                    Err(error) => {
                        self.fail_unknown_turn(&event, error.to_string()).await;
                        return;
                    }
                }
            }
        };

        if !self.enqueue_turn(&session, Arc::clone(&event)).await {
            self.fail_unknown_turn(&event, "session worker is no longer running".to_string())
                .await;
        }
    }

    async fn fail_unknown_turn(&self, event: &TurnSubmittedEvent, error: String) {
        let payload = TurnCompletedEvent {
            session_id: event.session_id.clone(),
            agent_id: root_agent_id(&event.session_id),
            turn_id: event.turn_id.clone(),
            status: TurnCompletionStatus::Failed,
            final_content: None,
            error: Some(error),
            total_usage: TokenUsage::default(),
            turn_metrics: None,
        };
        self.publish_logged(&self.root, &topics::SESSION_TURN_COMPLETED, payload)
            .await;
    }

    /// Delivers `agent.mailbox.message` payloads into the target agent's inbox (`AGT-API-04`).
    pub(crate) fn route_mailbox(&self, message: AgentMailboxMessage) {
        let key = (message.session_id.clone(), message.to.clone());
        let mailbox = lock_or_recover(&self.agent_mailboxes)
            .get(&key)
            .and_then(Weak::upgrade);
        match mailbox {
            Some(mailbox) => {
                if mailbox.push(message) {
                    tracing::warn!(
                        session = %key.0.0,
                        agent = %key.1.0,
                        "agent mailbox overflow: dropped the oldest unread message"
                    );
                }
            }
            None => tracing::warn!(
                session = %key.0.0,
                agent = %key.1.0,
                "agent mailbox message dropped: target agent is not active"
            ),
        }
    }

    /// Cancels every live session scope, emits `session.closed`, and drains session workers
    /// (`AGT-API-01`).
    pub(crate) async fn shutdown(&self) {
        let sessions: Vec<Arc<SessionHandle>> = {
            let mut sessions = lock_or_recover(&self.sessions);
            sessions.drain().map(|(_, handle)| handle).collect()
        };
        if !sessions.is_empty() {
            self.publish_live_session_count_updated().await;
        }
        for handle in &sessions {
            handle.scope.cancel();
            self.publish_logged(
                &handle.scope,
                &topics::SESSION_CLOSED,
                SessionClosedEvent {
                    session_id: handle.session_id.clone(),
                    reason: "agent runtime shutting down".to_string(),
                },
            )
            .await;
        }
        lock_or_recover(&self.agent_mailboxes).clear();
        for handle in sessions {
            let worker = lock_or_recover(&handle.worker).take();
            if let Some(worker) = worker {
                let _ = worker.await;
            }
        }
    }
}

#[async_trait]
impl SessionController for RuntimeCore {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let _admission = self.admit_lifecycle()?;
        let (handle, _) = self
            .create_session_inner(None, title, tags, metadata)
            .await?;
        Ok(handle.meta())
    }

    /// Returns the exact bus-local ID of the single `session.created` publication performed by
    /// this create call (`PROTO-API-06`, `AGT-API-03`); never a derived or fabricated value.
    async fn create_session_with_receipt(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<(SessionMeta, Option<u64>)> {
        let _admission = self.admit_lifecycle()?;
        let (handle, event_id) = self
            .create_session_inner(None, title, tags, metadata)
            .await?;
        Ok((handle.meta(), Some(event_id)))
    }

    async fn attach_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        let _admission = self.admit_lifecycle()?;
        self.attach_session_inner(session_id).await
    }

    /// Replaces a live session's metadata and updates all runtime views of it.
    ///
    /// Spec: AGT-API-03, AGT-ACC-15
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let _admission = self.admit_lifecycle()?;
        SessionModelConfig::from_metadata(&metadata)?;
        let handle = lock_or_recover(&self.sessions)
            .get(session_id)
            .cloned()
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let updated = handle.store.update_session_metadata(session_id, metadata).await?;
        *lock_or_recover(&handle.meta) = updated.clone();
        handle.scope.set_local(&keys::SESSION_META, updated.clone());
        self.publish_logged(
            &handle.scope,
            &topics::SESSION_METADATA_UPDATED,
            SessionMetadataUpdatedEvent {
                meta: updated.clone(),
            },
        )
        .await;
        Ok(updated)
    }


    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut metas: Vec<SessionMeta> = lock_or_recover(&self.sessions)
            .values()
            .map(|handle| handle.meta())
            .collect();
        metas.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        Ok(metas)
    }
    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let store = self.resolve_store();
        store.list_sessions().await
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        let Some(handle) = live_session(self, session_id) else {
            return Ok(None);
        };
        let (title, created_at_ms, session_model) = {
            let meta = lock_or_recover(&handle.meta);
            (
                meta.title.clone(),
                meta.created_at_ms,
                SessionModelConfig::from_metadata(&meta.metadata).ok(),
            )
        };
        let primary_model = match session_model {
            Some(session_model) => match session_model.primary {
                Some(primary) => Some(primary),
                None => read_config(&self.root).ok().and_then(|config| {
                    let configured = ModelSpec {
                        provider: config.default_provider,
                        model: config.default_model,
                        thinking_level: None,
                    };
                    ModelSpec::parse(&configured.to_string())
                        .ok()
                        .filter(|parsed| parsed == &configured)
                }),
            },
            None => None,
        };
        let busy = lock_or_recover(&handle.activity).is_busy();
        let turn_active = lock_or_recover(&handle.active_turn).is_some();
        let background_busy_count = include_background_busy.then(|| {
            let sessions = lock_or_recover(&self.sessions);
            sessions.iter().fold(0, |count, (id, handle)| {
                if id != session_id && lock_or_recover(&handle.activity).is_busy() {
                    count + 1
                } else {
                    count
                }
            })
        });
        Ok(Some(LiveSessionStatus {
            scope_id: handle.scope.id(),
            title,
            created_at_ms,
            busy,
            turn_active,
            primary_model,
            background_busy_count,
        }))
    }

    async fn close_session(&self, session_id: &SessionId, reason: String) -> CoreResult<()> {
        let admission = self.admit_lifecycle()?;
        let gate = self.lock_available_session(session_id).await?;
        let handle = self.begin_close_session(session_id)?;
        let runtime = self.this();
        let (published, received) = oneshot::channel();
        tokio::spawn(async move {
            let _admission = admission;
            let _gate = gate;
            runtime.publish_live_session_count_updated().await;
            runtime.publish_session_closed(&handle, reason).await;
            let _ = published.send(());
            if let Err(error) = runtime.settle_closed_session(&handle).await {
                tracing::warn!(%error, "failed to settle closed session");
            }
        });
        received.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session close failed".to_string(),
        })
    }

    async fn cancel_turn(
        &self,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<bool> {
        let _admission = self.admit_lifecycle()?;
        let handle = lock_or_recover(&self.sessions)
            .get(session_id)
            .cloned()
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let active = lock_or_recover(&handle.active_turn);
        match active.as_ref() {
            Some(active) if turn_id.map_or(true, |wanted| wanted == &active.turn_id) => {
                // Cancels only this turn's scope, leaving the session alive (`AGT-API-03`).
                active.scope.cancel();
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Loads committed turn metrics with a standalone lease, without attaching the session.
    /// Spec: AGT-API-03, PROTO-API-06.
    async fn load_turn_metrics_summary(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        let _admission = self.admit_lifecycle()?;
        let store = self.resolve_store();
        let lease = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = store.lease_session(session_id) => result?,
        };
        let summary = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = lease.summarize_turn_metrics() => result,
        };
        let release = lease.release().await;
        match (summary, release) {
            (Ok(summary), Ok(())) => Ok(summary),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }
    /// Loads one committed turn-metrics page with a standalone lease, without attaching the session.
    /// Spec: AGT-API-03, PROTO-API-06.
    async fn load_turn_metrics_page(
        &self,
        session_id: &SessionId,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        let _admission = self.admit_lifecycle()?;
        let store = self.resolve_store();
        let lease = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = store.lease_session(session_id) => result?,
        };
        let page = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = lease.load_turn_metrics_page(after_record_id, limit) => result,
        };
        let release = lease.release().await;
        match (page, release) {
            (Ok(page), Ok(())) => Ok(page),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }


    /// Loads historical messages for the session's root agent via the active or fallback store
    /// (`AGT-API-03`).
    async fn load_session_messages(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<DialogMessage>> {
        let _admission = self.admit_lifecycle()?;
        let store = self.resolve_store();
        let agent_id = root_agent_id(session_id);
        let lease = store.lease_session(session_id).await?;
        let messages = lease.load_messages(&agent_id).await;
        let release = lease.release().await;
        match (messages, release) {
            (Ok(messages), Ok(())) => Ok(messages),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }
}

/// Polls a reliable receiver exactly once: a queued envelope wins (`biased`), otherwise the
/// immediately-ready branch reports an empty channel. No yield loop, sleep, or retry budget.
async fn poll_buffered<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> Option<EventEnvelope<T>> {
    tokio::select! {
        biased;
        envelope = receiver.recv() => envelope,
        _ = std::future::ready(()) => None,
    }
}

#[cfg(test)]
mod quota_tests {
    use super::SessionQuota;

    #[test]
    fn limit_changes_update_the_shared_pool_and_keep_active_permits() {
        // One pool per session, mutated in place (`AGT-API-05`, `AGT-ACC-05`). Replacing it with a
        // fresh pool would let active subagents escape the new limit.
        let quota = SessionQuota::new(1);
        let first = quota.try_acquire().expect("first slot");
        assert!(quota.try_acquire().is_none());

        quota.set_limit(2);
        assert_eq!(quota.limit(), 2);
        let second = quota
            .try_acquire()
            .expect("a limit increase admits a second active slot");
        assert!(quota.try_acquire().is_none());

        quota.set_limit(1);
        assert_eq!(quota.limit(), 1);
        assert!(quota.try_acquire().is_none());

        drop(first);
        assert!(
            quota.try_acquire().is_none(),
            "the surviving permit still occupies the only slot"
        );
        drop(second);
        let third = quota
            .try_acquire()
            .expect("the released slot is reusable");
        assert!(quota.try_acquire().is_none());
        drop(third);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_producers_waits_for_pending_idle_status_publication() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = RuntimeCore::new(root.clone());
        let config = AgentRuntimeConfig::default();
        let session_id = SessionId::new("pending-idle-status");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let (handle, _queue) = runtime.build_live_handle(meta, store, &config);
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        lock_or_recover(&handle.activity).running = true;

        assert!(runtime.mark_job_finished(&handle));
        let status = SessionController::read_live_session_status(
            runtime.as_ref(),
            &session_id,
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!status.busy);
        assert!(!runtime.workers_idle());

        let mut status_updates = root
            .event_bus()
            .subscribe(
                &topics::STATUS_BAR_UPDATED,
                rcode_core::ScopeFilter::Exact(handle.scope.id()),
            )
            .unwrap();
        let receivers_before = runtime.producer_wakeup.receiver_count();
        let draining_runtime = Arc::clone(&runtime);
        let drain = tokio::spawn(async move { draining_runtime.drain_producers().await });
        let mut drain_waiting = false;
        for _ in 0..100_000 {
            assert!(
                !drain.is_finished(),
                "DrainProducers passed a pending idle publication"
            );
            if runtime.producer_wakeup.receiver_count() > receivers_before {
                drain_waiting = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(drain_waiting, "DrainProducers did not wait for worker idle");
        assert!(!drain.is_finished());

        runtime.publish_idle_status(&handle).await;
        let update = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            status_updates.recv(),
        )
        .await
        .expect("final idle-state invalidation was not published")
        .expect("status receiver closed");
        assert_eq!(update.scope_id, handle.scope.id());
        assert_eq!(update.payload.session_id, Some(session_id));
        assert_eq!(update.payload.key.as_deref(), Some("session_state"));
        tokio::time::timeout(std::time::Duration::from_secs(1), drain)
            .await
            .expect("DrainProducers remained blocked after publication")
            .unwrap()
            .unwrap();
        assert!(runtime.workers_idle());
    }
}
