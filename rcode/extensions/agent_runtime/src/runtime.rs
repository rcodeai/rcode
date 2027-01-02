//! Multi-session manager and `dyn SessionController` implementation.
//!
//! Owns the live session registry, per-session scope trees, turn queues, per-agent mailboxes, and
//! hierarchical cancellation. Turns are serialized per session worker; distinct sessions (and
//! subagents) execute concurrently.
//!
//! Spec: AGT-API-01, AGT-API-03, AGT-ACC-01, AGT-ACC-04, AGT-ACC-08, AGT-ACC-09,
//! Session model metadata is validated before persistence and updated atomically for live sessions.
//! CTR-INV-01

use crate::MAX_TURN_METRICS_RECORD_IDS;
use crate::MAX_SESSION_REPLAY_CHILD_REPLIES;
use crate::config_bindings::{
    selected_role, selected_role_model_defaults, session_model_presets, AgentRuntimeBindings, SessionSettingsInit,
};
use crate::config::{AgentRuntimeConfig, SelectedRole};
use crate::injection::{InjectionCloseGuard, InjectionQueue};
use crate::memory::InMemorySessionStore;
use crate::util::{lock_or_recover, now_ms};
use crate::SOURCE;
use async_trait::async_trait;
use rcode_config_contract::{SourcedConfigReader, WorkspaceProjectionLease};
use rcode_core::{ConfigSnapshot, CoreError, CoreResult, EventEnvelope, EventReceiver, EventTopic, Scope};
use futures_util::FutureExt;
use rcode_protocol::topics;
use rcode_protocol::{
    keys, session_metadata_keys, ActivityStatus, AgentContextState, AgentId, AgentLaunchKind,
    AgentMailbox, AgentMailboxMessage, AgentRecovery, AgentRetryProvenance, AgentRoleInfo,
    ArtifactStore,
    ChildConversation, ContextMode, DialogMessage, InjectionRequest, InjectionRole, InjectionTarget,
    LiveSessionStatus, ModelFieldPatch, ModelSpec, OperationContext, OperationId,
    OperationResult, PendingInjection,
    SessionCloseOutcome, SessionClosedEvent, SessionController, SessionCreatedEvent,
    SessionDeleteOutcome, SessionDeleteStatus, SessionDeletedEvent, SessionId, SessionLease,
    SessionCreateResult, SessionMeta, SessionMetadataUpdatedEvent, SessionModelPatch, SessionReplay,
    SessionReplayChildReply, SessionReplayRootRetry, SessionSettingsInitializer, SessionStore,
    ApprovalBroker,
    StatusBarUpdatedEvent, StatusPaths, StoreDeleteOutcome,
    StoreModelPatchOutcome,
    SubagentActivity, SubagentMessage, SubagentSpawner, SubagentSummary, SubagentView, TokenUsage,
    ToolPresentation, ToolPresentationDetail, ToolPresentationPage, ToolPresentationStatus,
    ToolRegistry, TurnCancelOutcome, TurnCompletedEvent, TurnCompletionStatus, TurnDisplayAnchor,
    TurnSubmitResult,
    TurnDisplayAnchorKind, TurnId, TurnMetricsPage, TurnMetricsRecord, TurnMetricsSummary,
    TurnMetricsView, TurnSubmittedEvent, ContextManager, ImageAttachment, ImageInput,
    TurnAdmissionObserver, ModelPresets, SessionModelConfig,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::{poll_fn, Future};
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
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

/// Admission fence for controller/event dispatch and shutdown-only direct spawner work.
///
/// `StopIngress` changes no admission. `DrainObservers` installs the one durable seal at its
/// start: calls/events admitted before it hold a guard and settle during the final drain;
/// later mutating controller calls are rejected with `CoreError::Cancelled`, while passive
/// `list_active_sessions` reads remain available. The ingress never dequeues an event after it.
/// Dequeue and admission are linearized with the seal by the runtime's synchronous
/// `ingress_seal_gate`, so an event is either dequeued and admitted before the seal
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

/// One admitted lifecycle call, event dispatch, or spawner call; drop wakes drain waiters.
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
            wakeup.changed().await.map_err(|_| CoreError::External {
                extension: crate::SOURCE.to_string(),
                message: "agent runtime admission waiters were dropped".to_string(),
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

/// One admitted autonomous wake dispatch, tracked until its lease or queued job is released.
///
/// The global admission guard keeps `DrainObservers` waiting, while the per-session count makes
/// close/delete and producer quiescence wait for the same dispatch even before it owns a
/// session lease. Dropping releases both and wakes every drain/close waiter.
pub(crate) struct WakeDispatchReservation {
    admission: Option<AdmissionGuard>,
    handle: Arc<SessionHandle>,
    wakeup: watch::Sender<u64>,
}

impl Drop for WakeDispatchReservation {
    fn drop(&mut self) {
        drop(self.admission.take());
        {
            let mut activity = lock_or_recover(&self.handle.activity);
            debug_assert!(
                activity.wake_dispatches > 0,
                "a wake dispatch reservation was released without an active count"
            );
            activity.wake_dispatches = activity.wake_dispatches.saturating_sub(1);
        }
        self.wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

/// Tracks one standalone child lease acquisition from before the gate through release.
struct LeaseAcquisitionGuard {
    handle: Arc<SessionHandle>,
    wakeup: watch::Sender<u64>,
    active: bool,
}

impl LeaseAcquisitionGuard {
    fn complete_locked(&mut self, activity: &mut WorkerActivity) {
        if !self.active {
            return;
        }
        self.active = false;
        activity.lease_acquisitions_in_progress =
            activity.lease_acquisitions_in_progress.saturating_sub(1);
    }
}

impl Drop for LeaseAcquisitionGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        {
            let mut activity = lock_or_recover(&self.handle.activity);
            debug_assert!(
                activity.lease_acquisitions_in_progress > 0,
                "a lease acquisition was released without an active count"
            );
            activity.lease_acquisitions_in_progress =
                activity.lease_acquisitions_in_progress.saturating_sub(1);
        }
        self.wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

/// Per-worker turn activity and final idle-publication fence for producer quiescence.
#[derive(Default)]
pub(crate) struct WorkerActivity {
    pub(crate) queued: usize,
    pub(crate) running: bool,
    accepting_turns: bool,
    /// A panicked turn leaves the worker unusable for destructive session deletion.
    worker_failed: bool,
    /// Current serialized turn's terminal state, retained across unwind recovery.
    pub(crate) current_turn_id: Option<TurnId>,
    pub(crate) terminal_event: Option<TurnCompletedEvent>,
    /// Shared session lease admitted while at least one tracked participant remains.
    pub(crate) turn_lease: Option<Arc<dyn SessionLease>>,
    /// Tracked participants sharing `turn_lease` (worker turn plus transferred tasks).
    pub(crate) lease_participants: usize,
    /// Last-participant backend `SessionLease::release` calls still awaiting completion.
    pub(crate) lease_releases_in_progress: usize,
    /// Standalone child-lease acquisitions counted from before the gate through registration
    /// or safe release.
    pub(crate) lease_acquisitions_in_progress: usize,
    /// Admitted wake dispatches counted from before lease acquisition or root queue claim
    /// through settlement.
    pub(crate) wake_dispatches: usize,
    /// Active worker-turn participant identity for idempotent turn release.
    pub(crate) turn_lease_participant: Option<TurnId>,
    /// Serializes worker lease acquisition/release with child-inspection access.
    lease_access_gate: Arc<tokio::sync::Mutex<()>>,
    /// Display is idle while the final scoped status invalidation is still pending.
    pub(crate) idle_publication_pending: bool,
}
impl WorkerActivity {
    pub(crate) fn new_accepting() -> Self {
        Self {
            accepting_turns: true,
            ..Self::default()
        }
    }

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

    fn finish_queued_job(&mut self) -> bool {
        let was_busy = self.is_busy();
        self.queued = self.queued.saturating_sub(1);
        let became_idle = was_busy && !self.is_busy();
        if became_idle {
            self.idle_publication_pending = true;
        }
        became_idle
    }

    fn finish_idle_publication(&mut self) {
        self.idle_publication_pending = false;
    }

    fn has_active_lease_work(&self) -> bool {
        self.lease_participants > 0
            || self.lease_releases_in_progress > 0
            || self.lease_acquisitions_in_progress > 0
            || self.wake_dispatches > 0
    }

    fn is_drained(&self) -> bool {
        self.queued == 0
            && !self.running
            && !self.idle_publication_pending
            && !self.has_active_lease_work()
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
    /// instead of silently turning the dequeue into a successful sealed receive. The envelope is
    /// intentionally not carried.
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

/// One execution's weak queue registration plus its execution-scope cancellation fence.
struct InjectionRegistration {
    queue: Weak<InjectionQueue>,
    execution_cancelled: Box<dyn Fn() -> bool + Send + Sync>,
}

/// Exact per-execution injection registry keyed by the full target identity.
///
/// Values hold only a weak queue reference plus a cloned cancellation token (through a closure),
/// so a live session never owns an execution queue or its scope tree; entries are pruned when
/// the execution scope cancels or the queue drops/closes.
type InjectionRegistry = HashMap<(SessionId, AgentId, String), InjectionRegistration>;

/// Runtime-owned weak injection registry for one live session incarnation.
pub(crate) struct SessionInjections {
    entries: Mutex<InjectionRegistry>,
}

impl SessionInjections {
    /// Creates an empty registry for a newly built or restored live session.
    pub(crate) fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }
}

fn injection_target_error() -> CoreError {
    CoreError::Config("injection target is not live".to_string())
}

fn ordinary_injection_disabled_error() -> CoreError {
    CoreError::Config(
        "ordinary injection is disabled by agent_runtime configuration".to_string(),
    )
}

fn prune_injection_registry(registry: &mut InjectionRegistry) {
    registry.retain(|_, registration| {
        !(registration.execution_cancelled)()
            && registration
                .queue
                .upgrade()
                .is_some_and(|queue| queue.is_open())
    });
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
    pub(crate) store: Arc<dyn SessionStore>,
    /// One shared per-session subagent permit pool; active permits survive limit changes.
    pub(crate) quota: Arc<SessionQuota>,
    pub(crate) queue: mpsc::UnboundedSender<TurnJob>,
    /// Current execution-scoped display projections for registered children.
    pub(crate) child_displays: crate::child_display::ChildDisplays,
    /// Live root and child tool invocation snapshots for controller and settlement reads.
    pub(crate) tool_presentations: Arc<crate::tool_presentation::ToolPresentationLive>,
    /// Per-session background task book (task identities, acknowledgements, and persistence).
    pub(crate) background: Arc<crate::background::TaskBook>,
    /// Child IDs currently executing, shared by every turn in this session.
    pub(crate) active_children: Mutex<HashSet<AgentId>>,
    pub(crate) worker: Mutex<Option<JoinHandle<()>>>,
    /// Queued/running producer state for the graceful drain fence.
    pub(crate) activity: Mutex<WorkerActivity>,
    pub(crate) active_turn: Mutex<Option<ActiveTurn>>,
    /// Whether missing-only session settings/model initialization has completed for this handle.
    pub(crate) settings_initialized: AtomicBool,
    /// Weak live execution injection queues for this exact session incarnation.
    pub(crate) injections: SessionInjections,
    pub(crate) routes: tokio::sync::Mutex<crate::route_state::RouteState>,
    /// Memory-only per-agent diagnostics of the last actual provider invocation (`PROTO-API-14`).
    pub(crate) dispatch_traces: crate::dispatch_trace::DispatchTraces,
    /// Workspace projection lease held for this live incarnation and released once on close.
    pub(crate) workspace_lease: Mutex<Option<WorkspaceProjectionLease>>,
    /// Shared Workspace Scope membership token held for this live incarnation (`PROTO-API-06`).
    pub(crate) workspace_membership:
        Mutex<Option<crate::workspace_scopes::WorkspaceMembership>>,
}

impl SessionHandle {
    /// Returns one coherent snapshot of the live session metadata.
    pub(crate) fn meta(&self) -> SessionMeta {
        lock_or_recover(&self.meta).clone()
    }

    /// Whether a worker job is running or queued, or a root turn is active.
    pub(crate) fn worker_is_busy(&self) -> bool {
        lock_or_recover(&self.activity).is_busy()
            || lock_or_recover(&self.active_turn).is_some()
    }

    /// Whether any tracked participant or last-participant release still owns the session lease.
    pub(crate) fn has_active_worker_lease(&self) -> bool {
        lock_or_recover(&self.activity).has_active_lease_work()
    }

    /// Whether the worker still accepts new turns or autonomous wake dispatches.
    pub(crate) fn is_accepting_turns(&self) -> bool {
        lock_or_recover(&self.activity).accepting_turns
    }

    pub(crate) fn publish_route_move(&self, proposed: &rcode_protocol::RoutePreferenceMove, revision: u64) -> bool {
        let activity = lock_or_recover(&self.activity);
        activity.accepting_turns && !self.scope.cancellation().is_cancelled()
            && self.scope.service::<dyn rcode_protocol::BalanceService>().is_some_and(|service| service.move_applied(proposed, revision))
    }

    pub(crate) fn settle_route(&self, router: &dyn rcode_protocol::ProviderRouter, selection: &rcode_protocol::RouteSelection, revision: Option<u64>) -> bool {
        let activity = lock_or_recover(&self.activity);
        let admitted = activity.accepting_turns && !self.scope.cancellation().is_cancelled();
        router.settle(selection, if admitted { revision } else { None });
        admitted
    }

    fn lease_access_gate(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&lock_or_recover(&self.activity).lease_access_gate)
    }

    /// Tracks one more synchronous participant joining the already-admitted shared lease.
    fn register_lease_participant(&self) -> CoreResult<Arc<dyn SessionLease>> {
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let mut activity = lock_or_recover(&self.activity);
        if activity.lease_participants == 0 {
            return Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: "no active session worker lease to join".to_string(),
            });
        }
        let lease = activity.turn_lease.as_ref().ok_or_else(|| CoreError::External {
            extension: SOURCE.to_string(),
            message: "active session worker lease is missing".to_string(),
        })?;
        if lease.session_id() != &self.session_id {
            return Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: "active session worker lease belongs to a different session".to_string(),
            });
        }
        let lease = Arc::clone(lease);
        activity.lease_participants = activity.lease_participants.saturating_add(1);
        Ok(lease)
    }

    /// Removes one tracked participant; returns the lease only when it was the last one.
    ///
    /// When a lease is returned, its backend release is now counted as in progress until the
    /// caller completes or cancels it, so drain never observes zero before release finishes.
    fn remove_lease_participant(&self) -> Option<Arc<dyn SessionLease>> {
        let mut activity = lock_or_recover(&self.activity);
        if activity.lease_participants == 0 {
            return None;
        }
        activity.lease_participants -= 1;
        if activity.lease_participants == 0 {
            activity.turn_lease_participant = None;
            let lease = activity.turn_lease.take();
            if lease.is_some() {
                activity.lease_releases_in_progress += 1;
            }
            lease
        } else {
            None
        }
    }

    /// Registers one fresh live execution injection target and returns its queue plus close guard.
    ///
    /// The registry lock is held across queue opening (including synchronous `Opened`
    /// publication) and weak installation so discovery cannot observe an unopened target or a
    /// mutation before `Opened`. The registry retains only a weak queue reference and its
    /// execution-scope cancellation fence, never a scope tree.
    ///
    /// Spec: PROTO-API-06, AGT-API-04
    pub(crate) fn open_injections(
        &self,
        turn_scope: &Scope,
        agent_id: &AgentId,
    ) -> (Arc<InjectionQueue>, InjectionCloseGuard) {
        let execution_id = format!("execution-{}", Uuid::new_v4());
        let target = InjectionTarget {
            session_id: self.session_id.clone(),
            agent_id: agent_id.clone(),
            execution_id: execution_id.clone(),
        };
        let key = (
            self.session_id.clone(),
            agent_id.clone(),
            execution_id,
        );
        let cancellation_token = turn_scope.cancellation().clone();
        let mut registry = lock_or_recover(&self.injections.entries);
        let (queue, guard) = InjectionQueue::open(target, turn_scope.clone());
        if let Ok(Some(executions)) = turn_scope.get_inherited(&crate::context::ACTIVE_EXECUTIONS) {
            executions.register(&self.session_id, agent_id, Arc::downgrade(&queue));
        }
        registry.insert(
            key,
            InjectionRegistration {
                queue: Arc::downgrade(&queue),
                execution_cancelled: Box::new(move || cancellation_token.is_cancelled()),
            },
        );
        prune_injection_registry(&mut registry);
        drop(registry);
        (queue, guard)
    }

    /// Lists this live session incarnation's open targets in deterministic order.
    pub(crate) fn injection_targets(&self) -> Vec<InjectionTarget> {
        let mut registry = lock_or_recover(&self.injections.entries);
        prune_injection_registry(&mut registry);
        let mut targets: Vec<InjectionTarget> = registry
            .values()
            .filter_map(|registration| {
                if (registration.execution_cancelled)() {
                    return None;
                }
                let queue = registration.queue.upgrade()?;
                queue.is_open().then(|| queue.target().clone())
            })
            .collect();
        targets.sort_by(|left, right| {
            left.agent_id
                .0
                .cmp(&right.agent_id.0)
                .then_with(|| left.execution_id.cmp(&right.execution_id))
        });
        targets
    }

    /// Resolves an exact live open queue for one target, pruning closed, cancelled or dead entries.
    pub(crate) fn injection_queue(&self, target: &InjectionTarget) -> CoreResult<Arc<InjectionQueue>> {
        if target.session_id != self.session_id {
            return Err(injection_target_error());
        }
        let key = (
            target.session_id.clone(),
            target.agent_id.clone(),
            target.execution_id.clone(),
        );
        let mut registry = lock_or_recover(&self.injections.entries);
        prune_injection_registry(&mut registry);
        let Some(registration) = registry.get(&key) else {
            return Err(injection_target_error());
        };
        if (registration.execution_cancelled)() {
            registry.remove(&key);
            return Err(injection_target_error());
        }
        let Some(queue) = registration.queue.upgrade() else {
            registry.remove(&key);
            return Err(injection_target_error());
        };
        if !queue.is_open() || queue.target() != target {
            registry.remove(&key);
            return Err(injection_target_error());
        }
        Ok(queue)
    }
}

/// Owned participant in one session's shared worker lease (`AGT-API-07`, `STR-API-05`).
///
/// Obtained synchronously while the original worker turn holds the admitted lease. Dropping the
/// last participant releases the store/kernel lease synchronously without an asynchronous flush;
/// prefer [`SessionLeaseParticipant::release`] when cleanup errors must be observed.
pub(crate) struct SessionLeaseParticipant {
    handle: Arc<SessionHandle>,
    lease: Option<Arc<dyn SessionLease>>,
    wakeup: watch::Sender<u64>,
    released: bool,
}

impl SessionLeaseParticipant {
    /// The shared admitted lease handle bound to this participant.
    pub(crate) fn lease(&self) -> &Arc<dyn SessionLease> {
        self.lease
            .as_ref()
            .expect("an owned lease participant retains its lease until release")
    }

    /// Leaves the shared lease; the last participant awaits one fenced store release.
    pub(crate) async fn release(mut self) -> CoreResult<()> {
        let gate = self.handle.lease_access_gate();
        let _lease_access = gate.lock_owned().await;
        self.released = true;
        let lease_to_release = self.handle.remove_lease_participant();
        let Some(lease) = lease_to_release else {
            drop(self.lease.take());
            self.wakeup
                .send_modify(|version| *version = version.wrapping_add(1));
            return Ok(());
        };
        // Release-in-progress is already counted under the activity lock. The completion guard
        // drops the lease handle and clears the count on normal completion or future cancellation.
        let completion = LeaseReleaseCompletion::new(
            Arc::clone(&self.handle),
            self.wakeup.clone(),
            lease,
        );
        // Drop this token's clone before awaiting the last-participant backend release.
        drop(self.lease.take());
        let outcome = match AssertUnwindSafe(completion.lease().release()).catch_unwind().await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                tracing::warn!(error = %error.diagnostic(), "failed to release the shared session lease");
                lock_or_recover(&self.handle.activity).worker_failed = true;
                Err(error)
            }
            Err(_) => {
                tracing::error!("shared session lease release panicked");
                lock_or_recover(&self.handle.activity).worker_failed = true;
                let _ = AssertUnwindSafe(completion.lease().release())
                    .catch_unwind()
                    .await;
                Err(CoreError::External {
                    extension: SOURCE.to_string(),
                    message: "shared session lease release panicked".to_string(),
                })
            }
        };
        completion.finish();
        outcome
    }
}

impl Drop for SessionLeaseParticipant {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let last_lease = self.handle.remove_lease_participant();
        // Drop this token's clone before a last-participant synchronous release completes.
        drop(self.lease.take());
        if let Some(lease) = last_lease {
            // Dropping the last handles releases the store/kernel lease synchronously
            // (`STR-API-05`); the guard clears release-in-progress after both clones drop.
            drop(LeaseReleaseCompletion::new(
                Arc::clone(&self.handle),
                self.wakeup.clone(),
                lease,
            ));
        } else {
            self.wakeup
                .send_modify(|version| *version = version.wrapping_add(1));
        }
    }
}

/// Clears tracked release-in-progress after the backend lease handle is dropped or released.
///
/// Dropping the guard without [`LeaseReleaseCompletion::finish`] covers cancellation of an
/// explicit last-participant release future: the lease handle drops synchronously, then the
/// release count is cleared and drain waiters are woken (`STR-API-05`).
struct LeaseReleaseCompletion {
    handle: Arc<SessionHandle>,
    wakeup: watch::Sender<u64>,
    lease: Option<Arc<dyn SessionLease>>,
    active: bool,
}

impl LeaseReleaseCompletion {
    fn new(
        handle: Arc<SessionHandle>,
        wakeup: watch::Sender<u64>,
        lease: Arc<dyn SessionLease>,
    ) -> Self {
        Self {
            handle,
            wakeup,
            lease: Some(lease),
            active: true,
        }
    }

    fn lease(&self) -> &Arc<dyn SessionLease> {
        self.lease
            .as_ref()
            .expect("active lease release completion retains its lease")
    }

    fn finish(mut self) {
        drop(self.lease.take());
        self.active = false;
        self.clear();
    }

    fn clear(&self) {
        {
            let mut activity = lock_or_recover(&self.handle.activity);
            activity.lease_releases_in_progress =
                activity.lease_releases_in_progress.saturating_sub(1);
        }
        self.wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

impl Drop for LeaseReleaseCompletion {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            drop(self.lease.take());
            self.clear();
        }
    }
}

/// A session lease held for one read-only child inspection.
pub(crate) struct ChildInspectionLease {
    pub(crate) lease: Arc<dyn SessionLease>,
    standalone: bool,
    _access_guard: Option<OwnedMutexGuard<()>>,
}

impl ChildInspectionLease {
    fn lease(&self) -> &dyn SessionLease {
        self.lease.as_ref()
    }

    pub(crate) async fn finish<T>(self, outcome: CoreResult<T>) -> CoreResult<T> {
        if !self.standalone {
            return outcome;
        }
        match (outcome, self.lease.release().await) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    #[cfg(test)]
    pub(crate) fn test(
        lease: Arc<dyn SessionLease>,
        standalone: bool,
        access_guard: Option<OwnedMutexGuard<()>>,
    ) -> Self {
        Self { lease, standalone, _access_guard: access_guard }
    }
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
/// One admitted turn, with its correlation and optional direct result route.
pub(crate) struct TurnJob {
    event: Arc<TurnSubmittedEvent>,
    images: Vec<ImageAttachment>,
    admission_observer: Option<Arc<dyn TurnAdmissionObserver>>,
    event_origin: bool,
    operation: Option<OperationContext>,
    terminal: Option<oneshot::Sender<CoreResult<TurnCompletedEvent>>>,
    completion: Option<TurnCompletedEvent>,
    failure: Option<CoreError>,
    activity_attempted: bool,
    terminal_settled: bool,
    terminal_event_published: bool,
    worker_started: bool,
    worker_ended: bool,
    /// Input-free root retry: eligibility is bound and consumed under the turn's single lease.
    retry: bool,
    /// Retry turn scope reserved synchronously with idle reservation so `cancel_turn` reaches
    /// preflight and the running transition without gaps.
    retry_scope: Option<Scope>,
    /// Autonomous root continuation over already-durable background reports: no bus submission,
    /// no synthetic user input, and no retry consumption.
    report_wake: bool,
    /// Actual root wake job outcome handed to the scheduler after worker settlement.
    wake_outcome: Option<crate::injection_wake::RootWakeJobOutcome>,
    /// Admission reservation held from root wake queue claim through worker settlement.
    wake_reservation: Option<WakeDispatchReservation>,
}

impl TurnJob {
    pub(crate) fn from_event(event: Arc<TurnSubmittedEvent>) -> Self {
        let operation = event
            .operation_id
            .clone()
            .map(|operation_id| {
                OperationContext::new(operation_id).with_source(event.source)
            });
        Self {
            event,
            images: Vec::new(),
            admission_observer: None,
            event_origin: true,
            operation,
            terminal: None,
            completion: None,
            failure: None,
            activity_attempted: false,
            terminal_settled: false,
            terminal_event_published: false,
            worker_started: false,
            worker_ended: false,
            retry: false,
            retry_scope: None,
            report_wake: false,
            wake_outcome: None,
            wake_reservation: None,
        }
    }

    /// Builds one autonomous root continuation job for durable background reports.
    pub(crate) fn for_report_wake(session_id: SessionId) -> Self {
        let event = Arc::new(TurnSubmittedEvent {
            session_id,
            turn_id: crate::injection_wake::root_continuation_turn_id(),
            input: String::new(),
            images: Vec::new(),
            source_frontend: "internal".to_string(),
            source: rcode_protocol::OperationSource::Internal,
            operation_id: None,
        });
        Self {
            event,
            images: Vec::new(),
            admission_observer: None,
            event_origin: false,
            operation: None,
            terminal: None,
            completion: None,
            failure: None,
            activity_attempted: false,
            terminal_settled: false,
            terminal_event_published: false,
            worker_started: false,
            worker_ended: false,
            retry: false,
            retry_scope: None,
            report_wake: true,
            wake_outcome: None,
            wake_reservation: None,
        }
    }

    fn operation_id(&self) -> Option<OperationId> {
        self.operation
            .as_ref()
            .map(|operation| operation.operation_id().clone())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum SessionOperationAction {
    Create,
    Close,
    Delete,
    UpdateModel,
}

impl SessionOperationAction {
    fn activity_kind(self) -> &'static str {
        match self {
            Self::Create => "session.create",
            Self::Close => "session.close",
            Self::Delete => "session.delete",
            Self::UpdateModel => "session.update_model",
        }
    }

    // Spec: PROTO-API-12
    fn message_kind(self) -> &'static str {
        match self {
            Self::Create => rcode_protocol::operation_message_kinds::SESSION_CREATE,
            Self::Close => rcode_protocol::operation_message_kinds::SESSION_CLOSE,
            Self::Delete => rcode_protocol::operation_message_kinds::SESSION_DELETE,
            Self::UpdateModel => rcode_protocol::operation_message_kinds::SESSION_MODEL_UPDATE,
        }
    }
}

fn session_operation_summary(
    action: SessionOperationAction,
    status: ActivityStatus,
    summary_session_id: Option<&SessionId>,
    failure_reason: Option<&str>,
) -> String {
    // Spec: AGT-API-03, PROTO-API-12
    let target = match (action, status, summary_session_id) {
        (SessionOperationAction::Create, ActivityStatus::Succeeded, Some(session_id)) => {
            format!(
                "session {}",
                rcode_protocol::short_session_id(session_id)
            )
        }
        _ => "session".to_string(),
    };

    match status {
        ActivityStatus::Succeeded => match action {
            SessionOperationAction::Create => format!("Created {target}"),
            SessionOperationAction::Close => format!("Closed {target}"),
            SessionOperationAction::Delete => format!("Deleted {target}"),
            SessionOperationAction::UpdateModel => {
                format!("Updated model settings for {target}")
            }
        },
        ActivityStatus::NoOp => match action {
            SessionOperationAction::Create => format!("{target} was not created"),
            SessionOperationAction::Close => format!("{target} was already closed"),
            SessionOperationAction::Delete => {
                format!("{target} was not found; nothing was deleted")
            }
            SessionOperationAction::UpdateModel => {
                format!("Model settings for {target} were unchanged")
            }
        },
        ActivityStatus::Partial => match action {
            SessionOperationAction::Create => format!("Partially created {target}"),
            SessionOperationAction::Close => format!("Partially closed {target}"),
            SessionOperationAction::Delete => {
                format!("Closed {target}, but deletion could not be completed")
            }
            SessionOperationAction::UpdateModel => {
                format!("Partially updated model settings for {target}")
            }
        },
        ActivityStatus::Failed => {
            let summary = match action {
                SessionOperationAction::Create => format!("Failed to create {target}"),
                SessionOperationAction::Close => format!("Failed to close {target}"),
                SessionOperationAction::Delete => format!("Failed to delete {target}"),
                SessionOperationAction::UpdateModel => {
                    format!("Failed to update model settings for {target}")
                }
            };
            match failure_reason {
                Some(reason) if !reason.is_empty() => format!("{summary}: {reason}"),
                _ => summary,
            }
        }
        ActivityStatus::Cancelled => match action {
            SessionOperationAction::Create => format!("Cancelled creating {target}"),
            SessionOperationAction::Close => format!("Cancelled closing {target}"),
            SessionOperationAction::Delete => format!("Cancelled deleting {target}"),
            SessionOperationAction::UpdateModel => {
                format!("Cancelled updating model settings for {target}")
            }
        },
    }
}

pub(crate) async fn complete_session_operation(
    root_scope: Option<&Scope>,
    activity_scope: &Scope,
    operation: OperationContext,
    action: SessionOperationAction,
    status: ActivityStatus,
    activity_session_id: Option<SessionId>,
    summary_session_id: Option<SessionId>,
    failure_reason: Option<&str>,
) {
    let Some(permit) = operation.take_completion() else {
        return;
    };
    let content =
        session_operation_summary(action, status, summary_session_id.as_ref(), failure_reason);
    let (message, activity) = permit.into_message_and_event(
        action.activity_kind().to_string(),
        status,
        activity_session_id,
        action.message_kind(),
        content,
    );
    if let Some(root_scope) = root_scope {
        if let Err(error) = message.publish(root_scope).await {
            tracing::warn!(
                topic = topics::OPERATION_MESSAGE.name(),
                error = %error.diagnostic(),
                "failed to publish agent runtime operation message"
            );
        }
    }
    if let Err(error) = activity_scope
        .event_bus()
        .publish(
            &topics::ACTIVITY_COMPLETED,
            activity_scope,
            SOURCE,
            None,
            activity,
        )
        .await
    {
        tracing::warn!(
            topic = topics::ACTIVITY_COMPLETED.name(),
            error = %error.diagnostic(),
            "failed to publish agent runtime activity completion"
        );
    }
}

pub(crate) fn live_session(runtime: &RuntimeCore, session_id: &SessionId) -> Option<Arc<SessionHandle>> {
    lock_or_recover(&runtime.sessions).get(session_id).cloned()
}

/// Attaches one live-only frozen interval to an already projected terminal presentation when its
/// exact session, agent, turn, lineage shape and execution identity match an active snapshot.
fn attach_active_tool_interval(
    active: &crate::execution_metrics::ActiveTurnIntervals,
    session_id: &SessionId,
    presentation: &mut ToolPresentation,
) {
    if presentation.turn_interval.is_some()
        || presentation.session_id != *session_id
        || presentation.execution_id.is_empty()
        || matches!(presentation.status, ToolPresentationStatus::Running)
    {
        return;
    }
    if let Some(interval) = active.matching_tool_interval(
        session_id,
        &presentation.agent_id,
        &presentation.turn_id,
        presentation.is_root,
        &presentation.execution_id,
    ) {
        presentation.turn_interval = Some(interval);
    }
}

/// Merges frozen active intervals into one journal child metric row without replacing terminal
/// identity, totals, or duplicate interval indexes.
fn merge_active_intervals(target: &mut TurnMetricsRecord, active: &TurnMetricsRecord) {
    if !target.response_ledger || !active.response_ledger {
        return;
    }
    if target.validate_intervals().is_err() || active.validate_intervals().is_err() {
        return;
    }
    let original = target.intervals.clone();
    let mut changed = false;
    for interval in &active.intervals {
        if target
            .intervals
            .iter()
            .any(|existing| existing.index == interval.index)
        {
            continue;
        }
        target.intervals.push(interval.clone());
        changed = true;
    }
    if !changed {
        return;
    }
    target.intervals.sort_by_key(|interval| interval.index);
    if target.validate_intervals().is_err() {
        target.intervals = original;
    }
}

fn attach_active_tool_interval_to_message(
    active: &crate::execution_metrics::ActiveTurnIntervals,
    session_id: &SessionId,
    message: &mut SubagentMessage,
) {
    if let Some(presentation) = message.presentation.as_mut() {
        attach_active_tool_interval(active, session_id, presentation);
    }
}

fn attach_active_tool_intervals_to_view(
    active: &crate::execution_metrics::ActiveTurnIntervals,
    session_id: &SessionId,
    view: &mut SubagentView,
) {
    for message in &mut view.messages {
        attach_active_tool_interval_to_message(active, session_id, message);
    }
    for activity in &mut view.live {
        match activity {
            SubagentActivity::Message(message) => {
                attach_active_tool_interval_to_message(active, session_id, message);
            }
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            }
            | SubagentActivity::ToolChunk {
                presentation: Some(presentation),
                ..
            }
            | SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                ..
            } => attach_active_tool_interval(active, session_id, presentation),
            _ => {}
        }
    }
}

/// Replaces one view presentation only from the exact authoritative invocation and a newer
/// revision, never regressing or borrowing another session/owner/turn/execution snapshot.
fn refresh_live_presentation(
    session_id: &SessionId,
    live: &[ToolPresentation],
    current: &mut ToolPresentation,
) {
    if current.session_id != *session_id {
        return;
    }
    let replacement = live
        .iter()
        .filter_map(|candidate| {
            (candidate.session_id == *session_id
                && candidate.agent_id == current.agent_id
                && candidate.turn_id == current.turn_id
                && candidate.execution_id == current.execution_id
                && candidate.revision > current.revision
                && current.accepts(candidate))
            .then_some(candidate)
        })
        .max_by_key(|candidate| candidate.revision);
    if let Some(candidate) = replacement {
        *current = candidate.clone();
    }
}

fn refresh_view_presentations(
    session_id: &SessionId,
    live: &[ToolPresentation],
    messages: &mut [SubagentMessage],
    activities: &mut [SubagentActivity],
) {
    for message in messages.iter_mut() {
        if let Some(presentation) = message.presentation.as_mut() {
            refresh_live_presentation(session_id, live, presentation);
        }
    }
    for activity in activities.iter_mut() {
        match activity {
            SubagentActivity::Message(message) => {
                if let Some(presentation) = message.presentation.as_mut() {
                    refresh_live_presentation(session_id, live, presentation);
                }
            }
            SubagentActivity::ToolStarted { presentation, .. }
            | SubagentActivity::ToolChunk { presentation, .. }
            | SubagentActivity::ToolCompleted { presentation, .. } => {
                if let Some(presentation) = presentation.as_mut() {
                    refresh_live_presentation(session_id, live, presentation);
                }
            }
            _ => {}
        }
    }
}

/// Rejects adopting stored role metadata that does not match the frozen root context or its
/// tool ceiling; absent and null selections both mean unroled (`AGT-API-03`, `AGT-API-08`).
fn verify_root_role_context(
    session: &SessionHandle,
    selected: Option<&SelectedRole>,
) -> CoreResult<()> {
    let context = session
        .agent_scope
        .get_local(&keys::AGENT_CONTEXT)?
        .ok_or_else(|| CoreError::Config("session root agent context is missing".to_string()))?;
    let expected_role = selected.map(|role| role.name.clone());
    let expected_tools = selected.and_then(|role| role.config.allowed_tools.clone());
    if context.role != expected_role || context.allowed_tools != expected_tools {
        return Err(CoreError::Config(
            "session role selection does not match the frozen root context".to_string(),
        ));
    }
    Ok(())
}

/// Rejects a store result that changed the full frozen main role selection; absent settings and
/// explicit `null` both normalize to unroled (`AGT-API-03`, `CQC-INV-90`).
fn verify_role_selection_unchanged(
    before: &SessionMeta,
    after: &SessionMeta,
) -> CoreResult<()> {
    if selected_role(before)? != selected_role(after)? {
        return Err(CoreError::Config(
            "session role selection changed during session update".to_string(),
        ));
    }
    Ok(())
}

/// Frozen main role name from the live root agent context, if any (`AGT-API-10`).
fn session_role(session: &SessionHandle) -> Option<String> {
    session
        .agent_scope
        .get_local(&keys::AGENT_CONTEXT)
        .ok()
        .flatten()
        .and_then(|context| context.role)
        .filter(|role| !role.is_empty())
}

fn config_fallback_models(config: &AgentRuntimeConfig) -> CoreResult<Vec<ModelSpec>> {
    config.default_fallbacks()
}

/// Resolves model reset defaults from the frozen main role defaults or, without a role, one
/// current effective config snapshot (`AGT-API-03`).
fn model_reset_defaults(
    runtime: &RuntimeCore,
    handle: &SessionHandle,
    meta: &SessionMeta,
) -> CoreResult<(ModelSpec, Vec<ModelSpec>)> {
    if let Some(defaults) = selected_role_model_defaults(meta)? {
        return Ok(defaults);
    }
    let config = runtime.read_config_snapshot(&runtime.session_current_snapshot(handle))?;
    Ok((config.default_primary()?, config_fallback_models(&config)?))
}

/// Resolves controller `Clear` resets to `Set` from the frozen role or current defaults
/// (`AGT-API-03`).
fn resolve_model_patch(
    runtime: &RuntimeCore,
    handle: &SessionHandle,
    meta: &SessionMeta,
    patch: SessionModelPatch,
) -> CoreResult<SessionModelPatch> {
    if matches!(&patch.fallbacks, ModelFieldPatch::PrependReset(_))
        && !matches!(&patch.primary, ModelFieldPatch::Set(_)) {
        return Err(CoreError::Config("prepend reset requires an explicit primary model".to_string()));
    }
    let primary_clear = matches!(&patch.primary, ModelFieldPatch::Clear);
    let fallbacks_clear = matches!(&patch.fallbacks, ModelFieldPatch::Clear | ModelFieldPatch::PrependReset(_));
    if !primary_clear && !fallbacks_clear {
        return Ok(patch);
    }
    let (primary_default, fallbacks_default) = model_reset_defaults(runtime, handle, meta)?;
    let primary = match patch.primary {
        ModelFieldPatch::Clear => ModelFieldPatch::Set(primary_default),
        other => other,
    };
    let fallbacks = match patch.fallbacks {
        ModelFieldPatch::Clear => ModelFieldPatch::Set(fallbacks_default),
        ModelFieldPatch::PrependReset(mut models) => {
            models.extend(fallbacks_default);
            let ModelFieldPatch::Set(effective_primary) = &primary else {
                unreachable!("prepend reset requires an explicit primary")
            };
            let mut unique = Vec::new();
            for model in models {
                if &model != effective_primary && !unique.contains(&model) {
                    unique.push(model);
                }
            }
            ModelFieldPatch::Set(unique)
        }
        other => other,
    };
    Ok(SessionModelPatch { primary, fallbacks })
}

fn validate_metadata_patch(patch: &BTreeMap<String, Option<String>>) -> CoreResult<()> {
    if let Some(Some(raw)) = patch.get(session_metadata_keys::MODEL) {
        ModelSpec::parse(raw)?;
    }
    if let Some(Some(raw)) = patch.get(session_metadata_keys::MODEL_FALLBACKS) {
        ModelSpec::parse_list(raw)?;
    }
    Ok(())
}

/// Resolves null model-key deletions to frozen role or current defaults (`AGT-API-03`).
fn resolve_metadata_patch(
    runtime: &RuntimeCore,
    handle: &SessionHandle,
    meta: &SessionMeta,
    mut patch: BTreeMap<String, Option<String>>,
) -> CoreResult<(BTreeMap<String, Option<String>>, Option<SessionModelPatch>)> {
    let resets_primary = matches!(patch.get(session_metadata_keys::MODEL), Some(None));
    let resets_fallbacks =
        matches!(patch.get(session_metadata_keys::MODEL_FALLBACKS), Some(None));
    let has_alias = [session_metadata_keys::MODEL, session_metadata_keys::MODEL_FALLBACKS]
        .iter()
        .any(|key| patch.get(*key).and_then(Option::as_deref)
            .is_some_and(|raw| raw.split(',').any(|item| item.trim().starts_with('@'))));
    let presets = if has_alias { Some(session_model_presets(meta)?) } else { None };
    if resets_primary || resets_fallbacks {
        let (primary_default, fallbacks_default) = model_reset_defaults(runtime, handle, meta)?;
        if resets_primary {
            patch.insert(session_metadata_keys::MODEL.to_string(), Some(primary_default.to_string()));
        }
        if resets_fallbacks {
            patch.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), Some(ModelSpec::format_list(&fallbacks_default)));
        }
    }
    let mut tail = Vec::new();
    let mut primary_alias = false;
    let mut fallback_alias = false;
    if let Some(Some(raw)) = patch.get(session_metadata_keys::MODEL) {
        if raw.starts_with('@') {
            primary_alias = true;
            let mut targets = presets.as_ref().expect("alias presets captured").resolve(raw)?;
            let primary = targets.remove(0);
            tail = targets;
            patch.insert(session_metadata_keys::MODEL.to_string(), Some(primary.to_string()));
        }
    }
    if let Some(Some(raw)) = patch.get(session_metadata_keys::MODEL_FALLBACKS) {
        if raw.split(',').any(|item| item.trim().starts_with('@')) {
            fallback_alias = true;
            let primary = match patch.get(session_metadata_keys::MODEL) {
                Some(Some(raw)) => Some(ModelSpec::parse(raw)?),
                _ => None,
            };
            let mut expanded = Vec::new();
            for item in raw.split(',') {
                for target in presets.as_ref().expect("alias presets captured").resolve(item.trim())? {
                    if primary.as_ref() != Some(&target) && !expanded.contains(&target) {
                        expanded.push(target);
                    }
                }
            }
            patch.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), Some(ModelSpec::format_list(&expanded)));
        }
    }
    validate_metadata_patch(&patch)?;
    if fallback_alias && !patch.contains_key(session_metadata_keys::MODEL) {
        let raw = patch.remove(session_metadata_keys::MODEL_FALLBACKS).and_then(|value| value)
            .expect("resolved fallback preset");
        return Ok((patch, Some(SessionModelPatch {
            primary: ModelFieldPatch::Preserve,
            fallbacks: ModelFieldPatch::SetResolved(ModelSpec::parse_list(&raw)?),
        })));
    }
    if !primary_alias {
        return Ok((patch, None));
    }
    let primary = ModelSpec::parse(patch.remove(session_metadata_keys::MODEL).and_then(|v| v).as_deref().expect("resolved preset primary"))?;
    let fallbacks = match patch.remove(session_metadata_keys::MODEL_FALLBACKS) {
        Some(Some(raw)) => {
            tail.extend(ModelSpec::parse_list(&raw)?);
            let mut unique = Vec::new();
            for target in tail {
                if target != primary && !unique.contains(&target) {
                    unique.push(target);
                }
            }
            ModelFieldPatch::Set(unique)
        }
        _ => ModelFieldPatch::Prepend(tail),
    };
    Ok((patch, Some(SessionModelPatch {
        primary: ModelFieldPatch::Set(primary),
        fallbacks,
    })))
}

/// Shared runtime state behind weak root-service bindings.
pub(crate) struct RuntimeCore {
    pub(crate) root: Scope,
    pub(crate) workspace_scopes: Arc<crate::workspace_scopes::WorkspaceScopeRegistry>,
    pub(crate) fallback_store: Arc<InMemorySessionStore>,
    /// Composition-local CQC registration retained for effective and pinned snapshot reads.
    pub(crate) config_bindings: Arc<AgentRuntimeBindings>,
    /// Main-role discovery cache for one currently validated snapshot, avoiding graph verification
    /// on every UI status refresh (`AGT-API-02`, `AGT-API-03`).
    main_roles_cache: Mutex<Option<(Arc<ConfigSnapshot>, Vec<AgentRoleInfo>)>>,
    /// Controller and subagent work remains sealed until validated effective settings activate.
    activated: AtomicBool,
    shutdown_started: AtomicBool,
    pub(crate) sessions: Mutex<HashMap<SessionId, Arc<SessionHandle>>>,
    /// Live frozen display intervals for active root and child executions, keyed by exact
    /// session and record identity; retired after each terminal journal handoff.
    pub(crate) active_turn_intervals:
        Arc<crate::execution_metrics::ActiveTurnIntervals>,
    /// Weak per-agent mailbox directory used to route `agent.mailbox.message` events.
    pub(crate) agent_mailboxes: Mutex<HashMap<(SessionId, AgentId), Weak<AgentMailbox>>>,
    /// Serializes session creation so the concurrency limit cannot be raced.
    creation: tokio::sync::Mutex<()>,
    /// Per-session gates serialize attachment, creation, and close/delete operations.
    attach_gates: Mutex<HashMap<SessionId, Arc<tokio::sync::Mutex<()>>>>,
    deleting_sessions: Mutex<HashSet<SessionId>>,
    pub(crate) move_admission: Arc<crate::workspace_moves::MoveAdmissionRegistry>,
    deletion_wakeup: watch::Sender<u64>,
    /// Graceful ingress/admission fence (`AGT-API-08`).
    pub(crate) admission: Arc<RuntimeAdmission>,
    /// Shutdown-only gate for direct spawner calls; graceful drain leaves it open.
    shutdown_admission: Arc<RuntimeAdmission>,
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
    /// `DrainObservers` completed its final reliable-receiver fence.
    final_fence_done: AtomicBool,
    /// `DrainObservers` completed its final seal/drain fence.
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
    pub(crate) fn new_with_bindings(
        root: Scope,
        config_bindings: Arc<AgentRuntimeBindings>,
    ) -> Arc<Self> {
        let (drain_requests, drain_receiver) = mpsc::unbounded_channel();
        let (producer_wakeup, _) = watch::channel(0u64);
        let (run_alive, _) = watch::channel(false);
        let (deletion_wakeup, _) = watch::channel(0u64);
        let workspace_scopes = crate::workspace_scopes::WorkspaceScopeRegistry::new(root.clone());
        let runtime = Arc::new(Self {
            root,
            workspace_scopes,
            config_bindings,
            main_roles_cache: Mutex::new(None),
            activated: AtomicBool::new(false),
            shutdown_started: AtomicBool::new(false),
            fallback_store: Arc::new(InMemorySessionStore::new()),
            sessions: Mutex::new(HashMap::new()),
            active_turn_intervals: Arc::new(
                crate::execution_metrics::ActiveTurnIntervals::default(),
            ),
            agent_mailboxes: Mutex::new(HashMap::new()),
            creation: tokio::sync::Mutex::new(()),
            attach_gates: Mutex::new(HashMap::new()),
            deleting_sessions: Mutex::new(HashSet::new()),
            move_admission: Arc::new(crate::workspace_moves::MoveAdmissionRegistry::default()),
            deletion_wakeup,
            admission: RuntimeAdmission::new(),
            shutdown_admission: RuntimeAdmission::new(),
            producer_wakeup,
            drain_requests,
            drain_receiver: Mutex::new(Some(drain_receiver)),
            ingress_receivers: Mutex::new(None),
            receiver_gate: tokio::sync::Mutex::new(()),
            ingress_seal_gate: Mutex::new(()),
            run_alive,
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

    pub(crate) fn read_config_snapshot(
        &self,
        snapshot: &Arc<ConfigSnapshot>,
    ) -> CoreResult<AgentRuntimeConfig> {
        self.config_bindings.evaluate(Arc::clone(snapshot))
    }

    /// Lists configured main-eligible roles from one current startup-validated snapshot
    /// (`AGT-API-03`). Read-only and available before runtime activation; retains the projected
    /// names for the same snapshot Arc so repeated UI refreshes avoid graph verification.
    pub(crate) fn main_roles_snapshot(&self) -> Vec<AgentRoleInfo> {
        if self.is_shutting_down() || !self.root.config_store().is_startup_frozen() {
            return Vec::new();
        }
        let snapshot = self.root.config();
        {
            let cache = lock_or_recover(&self.main_roles_cache);
            if let Some((cached_snapshot, roles)) = cache.as_ref() {
                if Arc::ptr_eq(cached_snapshot, &snapshot) {
                    return roles.clone();
                }
            }
        }
        match self.read_config_snapshot(&snapshot) {
            Ok(config) => {
                let roles = config.main_roles();
                *lock_or_recover(&self.main_roles_cache) =
                    Some((Arc::clone(&snapshot), roles.clone()));
                roles
            }
            Err(error) => {
                tracing::error!(
                    error = %error.diagnostic(),
                    "failed to read startup-validated agent runtime config for available main roles"
                );
                Vec::new()
            }
        }
    }

    pub(crate) fn activate_config(
        &self,
        snapshot: &Arc<ConfigSnapshot>,
    ) -> CoreResult<()> {
        if self.shutdown_started.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        if self.activated.load(Ordering::Acquire) {
            return Err(CoreError::InvalidLifecycleState {
                expected: "inactive runtime",
                actual: "active runtime",
            });
        }
        self.read_config_snapshot(snapshot)?.validate()?;
        if self.shutdown_started.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        self.activated.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) fn ensure_activated(&self) -> CoreResult<()> {
        if self.shutdown_started.load(Ordering::Acquire) {
            return Err(CoreError::Cancelled);
        }
        if self.activated.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(CoreError::InvalidLifecycleState {
                expected: "post_init activation",
                actual: "initialized",
            })
        }
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutdown_started.load(Ordering::Acquire)
    }

    /// Completes missing runtime-owned session settings and model selections once before the
    /// first executable use of a restored session, before any execution lease is acquired
    /// (`AGT-API-08`, `PROTO-API-06`). Serializes the store operation and live metadata
    /// publication with metadata/model updates through the session gate; cancellation stops
    /// admission without losing reconciliation of an already-committed store result.
    pub(crate) async fn ensure_session_settings_initialized(
        &self,
        session: &Arc<SessionHandle>,
        snapshot: Arc<ConfigSnapshot>,
        scope: &Scope,
    ) -> CoreResult<()> {
        if session.settings_initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let _gate = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            guard = self.lock_available_session(&session.session_id) => guard?,
        };
        self.ensure_session_settings_initialized_locked(session, snapshot, scope)
            .await
    }

    /// Completes missing session settings while the caller already holds the session gate
    /// (`AGT-API-08`, `PROTO-API-06`). Sessions with complete settings only update the local
    /// initialized flag and never acquire a store lease.
    pub(crate) async fn ensure_session_settings_initialized_locked(
        &self,
        session: &Arc<SessionHandle>,
        snapshot: Arc<ConfigSnapshot>,
        scope: &Scope,
    ) -> CoreResult<()> {
        if session.settings_initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        let meta = session.meta();
        let frozen_role = selected_role(&meta)?;
        let init = SessionSettingsInit::new(&self.config_bindings, snapshot)?;
        let existing = init.validate_stored_settings(&meta)?;
        init.validate_models(&meta)?;
        let mut authoritative = None;
        if init.needs_initialization(&meta, existing.as_ref()) {
            if scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let outcome = tokio::select! {
                biased;
                result = session
                    .store
                    .initialize_session_settings(&session.session_id, &init) => Some(result),
                _ = scope.cancellation().cancelled() => None,
            };
            let Some(outcome) = outcome else {
                return Err(CoreError::Cancelled);
            };
            let outcome = outcome?;
            init.validate_stored_settings(&outcome.meta)?;
            init.validate_models(&outcome.meta)?;
            let adopted_role = selected_role(&outcome.meta)?;
            if adopted_role != frozen_role {
                return Err(CoreError::Config(
                    "session role selection changed during settings initialization".to_string(),
                ));
            }
            verify_root_role_context(session, adopted_role.as_ref())?;
            authoritative = Some(outcome.meta);
        }
        if let Some(meta) = authoritative {
            *lock_or_recover(&session.meta) = meta.clone();
            session
                .scope
                .set_local(&keys::SESSION_META, meta);
        }
        session.settings_initialized.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) fn admit_subagent_work(&self) -> CoreResult<AdmissionGuard> {
        self.ensure_activated()?;
        Arc::clone(&self.shutdown_admission).try_admit()
    }

    pub(crate) fn this(&self) -> Arc<Self> {
        self.self_ref
            .get()
            .and_then(Weak::upgrade)
            .expect("agent runtime self reference must outlive the runtime")
    }

    /// Registers weak public controller/spawner handles and owner bindings on root services.
    pub(crate) fn register(&self, scope: &Scope) -> CoreResult<()> {
        let runtime = self.this();

        let workspace_scopes: Arc<dyn rcode_protocol::WorkspaceScopes> =
            self.workspace_scopes.clone();
        scope.register_service::<dyn rcode_protocol::WorkspaceScopes>(workspace_scopes)?;
        let service = Arc::new(RuntimeServiceBinding::new(&runtime));
        scope.register_service::<RuntimeServiceBinding>(Arc::clone(&service))?;
        let controller: Arc<dyn SessionController> = service.clone();
        scope.register_service::<dyn SessionController>(controller)?;
        let routes: Arc<dyn rcode_protocol::RoutePreferenceRuntime> = service.clone();
        scope.register_service::<dyn rcode_protocol::RoutePreferenceRuntime>(routes)?;
        let spawner: Arc<dyn SubagentSpawner> = service;
        scope.register_service::<dyn SubagentSpawner>(spawner)?;
        let moves: Arc<dyn rcode_protocol::WorkspaceMoves> = Arc::new(
            crate::workspace_moves::WorkspaceMoveBinding::new(&runtime),
        );
        scope.register_service::<dyn rcode_protocol::WorkspaceMoves>(moves)?;
        let wake_runtime = Arc::downgrade(&runtime);
        scope.config_store().register_observer(
            "agent_runtime.child_wakes",
            move |_active, _effective| {
                let Some(runtime) = wake_runtime.upgrade() else {
                    return;
                };
                let Ok(handle) = tokio::runtime::Handle::try_current() else {
                    return;
                };
                handle.spawn(async move {
                    let sessions: Vec<_> = lock_or_recover(&runtime.sessions)
                        .values()
                        .cloned()
                        .collect();
                    for session in sessions {
                        if session.scope.cancellation().is_cancelled() {
                            continue;
                        }
                        crate::injection_wake::reconsider_pending_children(&runtime, &session)
                            .await;
                    }
                });
            },
        )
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
            tracing::warn!(topic = topic.name(), error = %error.diagnostic(), "failed to publish agent runtime event");
        }
    }

    async fn attempt_operation_completion(
        &self,
        operation: OperationContext,
        kind: &'static str,
        status: ActivityStatus,
        session_id: Option<SessionId>,
        scope: &Scope,
    ) {
        if let Some(permit) = operation.take_completion() {
            self.publish_logged(
                scope,
                &topics::ACTIVITY_COMPLETED,
                permit.into_event(kind.to_string(), status, session_id),
            )
            .await;
        }
    }

    pub(crate) async fn lock_worker_turn_lease_access(
        &self,
        handle: &SessionHandle,
    ) -> OwnedMutexGuard<()> {
        handle.lease_access_gate().lock_owned().await
    }

    /// Registers one tracked participant in an active shared worker session lease.
    ///
    /// Synchronous: while the current worker turn holds the admitted lease, transferred
    /// background execution joins it without re-acquiring the exclusive store lease
    /// (`AGT-API-07`, `STR-API-05`). The returned owned token must be explicitly released or
    /// dropped when its execution settles.
    pub(crate) fn acquire_worker_lease_participant(
        &self,
        handle: &Arc<SessionHandle>,
    ) -> CoreResult<SessionLeaseParticipant> {
        if self.is_shutting_down() || handle.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let lease = handle.register_lease_participant()?;
        self.wake_producers();
        Ok(SessionLeaseParticipant {
            handle: Arc::clone(handle),
            lease: Some(lease),
            wakeup: self.producer_wakeup.clone(),
            released: false,
        })
    }

    /// Acquires or joins the shared session lease for an autonomous continuation without a
    /// session-worker turn (`AGT-API-04`, `AGT-API-07`, `STR-API-05`).
    ///
    /// Cancellation-safe on `scope`. Root worker turns join an already-admitted autonomous lease
    /// through the normal worker lease gate, so the child continuation does not block next turns.
    pub(crate) async fn acquire_autonomous_lease_participant(
        &self,
        handle: &Arc<SessionHandle>,
        scope: &Scope,
    ) -> CoreResult<SessionLeaseParticipant> {
        if self.is_shutting_down()
            || self.admission.sealed()
            || handle.scope.cancellation().is_cancelled()
            || scope.cancellation().is_cancelled()
        {
            return Err(CoreError::Cancelled);
        }
        {
            let sessions = lock_or_recover(&self.sessions);
            if !sessions
                .get(&handle.session_id)
                .is_some_and(|current| Arc::ptr_eq(current, handle))
            {
                return Err(CoreError::Cancelled);
            }
        }
        let mut acquisition = self.begin_lease_acquisition(handle)?;
        let gate = handle.lease_access_gate();
        let _lease_access = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            guard = gate.lock_owned() => guard,
        };
        if self.is_shutting_down()
            || self.admission.sealed()
            || handle.scope.cancellation().is_cancelled()
            || scope.cancellation().is_cancelled()
            || !handle.is_accepting_turns()
        {
            return Err(CoreError::Cancelled);
        }
        let existing = {
            let mut activity = lock_or_recover(&handle.activity);
            if let Some(existing) = activity.turn_lease.as_ref() {
                if existing.session_id() != &handle.session_id {
                    return Err(CoreError::External {
                        extension: SOURCE.to_string(),
                        message: "active session worker lease belongs to a different session"
                            .to_string(),
                    });
                }
                let lease = Arc::clone(existing);
                activity.lease_participants = activity.lease_participants.saturating_add(1);
                acquisition.complete_locked(&mut *activity);
                Some(lease)
            } else if activity.lease_participants > 0 {
                return Err(CoreError::External {
                    extension: SOURCE.to_string(),
                    message: "active session worker lease participant has no lease handle"
                        .to_string(),
                });
            } else {
                None
            }
        };
        if let Some(lease) = existing {
            self.wake_producers();
            return Ok(SessionLeaseParticipant {
                handle: Arc::clone(handle),
                lease: Some(lease),
                wakeup: self.producer_wakeup.clone(),
                released: false,
            });
        }
        let acquired = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = handle.store.lease_session(&handle.session_id) => result,
        };
        let lease = acquired.map_err(|error| CoreError::External {
            extension: SOURCE.to_string(),
            message: format!("failed to acquire session lease for background continuation: {error}"),
        })?;
        if lease.session_id() != &handle.session_id {
            let _ = lease.release().await;
            return Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: "acquired continuation lease belongs to a different session".to_string(),
            });
        }
        if self.is_shutting_down()
            || self.admission.sealed()
            || handle.scope.cancellation().is_cancelled()
            || scope.cancellation().is_cancelled()
            || !handle.is_accepting_turns()
        {
            let _ = lease.release().await;
            return Err(CoreError::Cancelled);
        }
        let registered = {
            let mut activity = lock_or_recover(&handle.activity);
            if !activity.accepting_turns || handle.scope.cancellation().is_cancelled() {
                false
            } else {
                activity.turn_lease = Some(Arc::clone(&lease));
                activity.lease_participants = 1;
                activity.turn_lease_participant = None;
                acquisition.complete_locked(&mut *activity);
                true
            }
        };
        if !registered {
            let _ = lease.release().await;
            return Err(CoreError::Cancelled);
        }
        self.wake_producers();
        Ok(SessionLeaseParticipant {
            handle: Arc::clone(handle),
            lease: Some(lease),
            wakeup: self.producer_wakeup.clone(),
            released: false,
        })
    }

    /// Tracks one standalone child lease acquisition before the lease gate through release.
    fn begin_lease_acquisition(
        &self,
        handle: &Arc<SessionHandle>,
    ) -> CoreResult<LeaseAcquisitionGuard> {
        let mut activity = lock_or_recover(&handle.activity);
        if !activity.accepting_turns || handle.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        activity.lease_acquisitions_in_progress =
            activity.lease_acquisitions_in_progress.saturating_add(1);
        drop(activity);
        self.wake_producers();
        Ok(LeaseAcquisitionGuard {
            handle: Arc::clone(handle),
            wakeup: self.producer_wakeup.clone(),
            active: true,
        })
    }

    /// Atomically reserves one wake dispatch against the durable ingress seal and close.
    ///
    /// Holds the synchronous ingress gate across the seal check and admission increment, then
    /// tracks the dispatch on the live session until the returned reservation drops.
    pub(crate) fn reserve_wake_admission(
        &self,
        handle: &Arc<SessionHandle>,
    ) -> CoreResult<WakeDispatchReservation> {
        self.ensure_activated()?;
        let _gate = lock_or_recover(&self.ingress_seal_gate);
        if self.is_shutting_down() {
            return Err(CoreError::Cancelled);
        }
        let admission = Arc::clone(&self.admission).try_admit()?;
        {
            let mut activity = lock_or_recover(&handle.activity);
            if !activity.accepting_turns || handle.scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            activity.wake_dispatches = activity.wake_dispatches.saturating_add(1);
        }
        self.wake_producers();
        Ok(WakeDispatchReservation {
            admission: Some(admission),
            handle: Arc::clone(handle),
            wakeup: self.producer_wakeup.clone(),
        })
    }

    pub(crate) fn prepare_worker_turn(&self, handle: &SessionHandle, turn_id: &TurnId) {
        {
            let mut activity = lock_or_recover(&handle.activity);
            activity.current_turn_id = Some(turn_id.clone());
            activity.terminal_event = None;
            // An admitted shared lease for transferred participants is retained across turns.
        }
        self.wake_producers();
    }

    pub(crate) fn record_worker_terminal(
        &self,
        handle: &SessionHandle,
        event: &TurnCompletedEvent,
    ) {
        let recorded = {
            let mut activity = lock_or_recover(&handle.activity);
            if activity.current_turn_id.as_ref() == Some(&event.turn_id) {
                activity.terminal_event = Some(event.clone());
                true
            } else {
                false
            }
        };
        if recorded {
            self.wake_producers();
        }
    }

    pub(crate) fn mark_worker_failed(&self, handle: &SessionHandle) {
        lock_or_recover(&handle.activity).worker_failed = true;
    }

    #[cfg(test)]
    pub(crate) fn set_worker_turn_lease(
        &self,
        handle: &SessionHandle,
        turn_id: &TurnId,
        lease: Option<Arc<dyn SessionLease>>,
    ) {
        let updated = {
            let mut activity = lock_or_recover(&handle.activity);
            if activity.current_turn_id.as_ref() != Some(turn_id) {
                false
            } else {
                match lease {
                    Some(lease) => {
                        if activity.turn_lease_participant.as_ref() == Some(turn_id) {
                            activity.turn_lease = Some(lease);
                        } else if activity.turn_lease.is_some()
                            && activity.lease_participants > 0
                        {
                            // Join the already-admitted shared lease; keep its single handle.
                            activity.lease_participants += 1;
                            activity.turn_lease_participant = Some(turn_id.clone());
                        } else {
                            activity.turn_lease = Some(lease);
                            activity.lease_participants = 1;
                            activity.turn_lease_participant = Some(turn_id.clone());
                        }
                        true
                    }
                    None => {
                        let removed_turn =
                            activity.turn_lease_participant.as_ref() == Some(turn_id);
                        if removed_turn {
                            activity.turn_lease_participant = None;
                            activity.lease_participants =
                                activity.lease_participants.saturating_sub(1);
                            if activity.lease_participants == 0 {
                                activity.turn_lease = None;
                            }
                        } else if activity.lease_participants == 0 {
                            activity.turn_lease = None;
                        }
                        removed_turn
                    }
                }
            }
        };
        if updated {
            self.wake_producers();
        }
    }

    fn worker_terminal(&self, handle: &SessionHandle, turn_id: &TurnId) -> Option<TurnCompletedEvent> {
        let activity = lock_or_recover(&handle.activity);
        if activity.current_turn_id.as_ref() == Some(turn_id) {
            activity.terminal_event.clone()
        } else {
            None
        }
    }

    async fn release_panicked_turn_lease(&self, handle: &SessionHandle, turn_id: &TurnId) {
        self.release_worker_turn_lease(handle, turn_id, None).await;
    }

    fn clear_worker_turn(&self, handle: &SessionHandle, turn_id: &TurnId) {
        let cleared = {
            let mut activity = lock_or_recover(&handle.activity);
            if activity.current_turn_id.as_ref() == Some(turn_id) {
                activity.current_turn_id = None;
                activity.terminal_event = None;
                // Release paths own the shared lease; transferred participants may still hold it.
                true
            } else {
                false
            }
        };
        if cleared {
            self.wake_producers();
        }
    }

    fn ensure_current_inspection_session(
        &self,
        handle: &Arc<SessionHandle>,
        scope_id: rcode_core::ScopeId,
    ) -> CoreResult<()> {
        if handle.scope.id() != scope_id || handle.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let sessions = lock_or_recover(&self.sessions);
        if sessions
            .get(&handle.session_id)
            .is_some_and(|current| Arc::ptr_eq(current, handle))
        {
            Ok(())
        } else {
            Err(CoreError::Cancelled)
        }
    }

    fn inspection_root_agent(handle: &SessionHandle) -> CoreResult<AgentId> {
        let expected = root_agent_id(&handle.session_id);
        if handle.agent_id == expected {
            Ok(expected)
        } else {
            Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: "live session root agent identity is invalid".to_string(),
            })
        }
    }

    pub(crate) async fn acquire_child_inspection_lease(
        &self,
        handle: &Arc<SessionHandle>,
    ) -> CoreResult<ChildInspectionLease> {
        self.acquire_inspection_lease(handle, true).await
    }

    /// Borrows only the already-active session lease, fencing its final release.
    pub(crate) async fn borrow_context_lease(
        &self,
        handle: &Arc<SessionHandle>,
        scope: &Scope,
        expected: &Arc<dyn SessionLease>,
    ) -> CoreResult<ChildInspectionLease> {
        let access_guard = tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            _ = handle.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            guard = self.lock_worker_turn_lease_access(handle) => guard,
        };
        self.ensure_current_inspection_session(handle, handle.scope.id())?;
        let lease = lock_or_recover(&handle.activity).turn_lease.clone()
            .filter(|lease| Arc::ptr_eq(lease, expected))
            .ok_or_else(|| CoreError::Config("context turn lease is no longer active".to_string()))?;
        Ok(ChildInspectionLease {
            lease,
            standalone: false,
            _access_guard: Some(access_guard),
        })
    }

    /// Acquires a genuinely standalone lease for idle context operations; waits for any active
    /// turn rather than borrowing its lease.
    pub(crate) async fn acquire_standalone_lease(
        &self,
        handle: &Arc<SessionHandle>,
    ) -> CoreResult<ChildInspectionLease> {
        self.acquire_inspection_lease(handle, false).await
    }

    async fn acquire_inspection_lease(
        &self,
        handle: &Arc<SessionHandle>,
        allow_borrow: bool,
    ) -> CoreResult<ChildInspectionLease> {
        let mut wakeup = self.producer_wakeup.subscribe();
        loop {
            let _ = *wakeup.borrow_and_update();
            let access_guard = tokio::select! {
                biased;
                _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
                _ = handle.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
                guard = self.lock_worker_turn_lease_access(handle) => guard,
            };
            let (turn_lease, wait_for_turn) = {
                let activity = lock_or_recover(&handle.activity);
                let active_turn = activity.turn_lease.is_some()
                    || (activity.terminal_event.is_none()
                        && (activity.current_turn_id.is_some() || activity.running));
                (
                    activity.turn_lease.clone(),
                    if allow_borrow {
                        activity.turn_lease.is_none()
                            && activity.terminal_event.is_none()
                            && (activity.current_turn_id.is_some() || activity.running)
                    } else {
                        active_turn || activity.has_active_lease_work()
                    },
                )
            };

            if let Some(lease) = turn_lease {
                if !allow_borrow {
                    drop(access_guard);
                    tokio::select! {
                        biased;
                        _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
                        _ = handle.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
                        changed = wakeup.changed() => {
                            changed.map_err(|_| CoreError::External {
                                extension: SOURCE.to_string(),
                                message: "worker lease coordination channel closed".to_string(),
                            })?;
                        }
                    }
                    continue;
                }
                if lease.session_id() != &handle.session_id {
                    return Err(CoreError::External {
                        extension: SOURCE.to_string(),
                        message: "active turn lease belongs to a different session".to_string(),
                    });
                }
                return Ok(ChildInspectionLease {
                    lease,
                    standalone: false,
                    _access_guard: Some(access_guard),
                });
            }

            if wait_for_turn {
                drop(access_guard);
                tokio::select! {
                    biased;
                    _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
                    _ = handle.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
                    changed = wakeup.changed() => {
                        changed.map_err(|_| CoreError::External {
                            extension: SOURCE.to_string(),
                            message: "worker lease coordination channel closed".to_string(),
                        })?;
                    }
                }
                continue;
            }

            let lease = tokio::select! {
                biased;
                _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
                _ = handle.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
                result = handle.store.lease_session(&handle.session_id) => result?,
            };
            if lease.session_id() != &handle.session_id {
                if let Err(error) = lease.release().await {
                    tracing::warn!(error = %error.diagnostic(), "failed to release a mismatched child-inspection lease");
                }
                return Err(CoreError::External {
                    extension: SOURCE.to_string(),
                    message: "child-inspection lease belongs to a different session".to_string(),
                });
            }
            return Ok(ChildInspectionLease {
                lease,
                standalone: true,
                _access_guard: Some(access_guard),
            });
        }
    }

    /// Reads the ordered live snapshot and durable root history for passive tool views.
    ///
    /// The live snapshot is captured before the durable read, and retirement happens only after
    /// canonical append, so a committed row cannot disappear between the two reads. The
    /// cancellable inspection lease waits for the lease coordination gate and borrows an active
    /// turn lease instead of acquiring it recursively.
    async fn read_root_tool_state(
        &self,
        handle: &Arc<SessionHandle>,
    ) -> CoreResult<(Vec<ToolPresentation>, Vec<DialogMessage>)> {
        let root_agent = root_agent_id(&handle.session_id);
        let inspection_lease = self.acquire_child_inspection_lease(handle).await?;
        let outcome: CoreResult<(Vec<ToolPresentation>, Vec<DialogMessage>)> = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            _ = handle.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = async {
                let live = handle.tool_presentations.snapshots();
                let messages = inspection_lease.lease().load_messages(&root_agent).await?;
                Ok((live, messages))
            } => result,
        };
        inspection_lease.finish(outcome).await
    }

    pub(crate) async fn finish_operation<T: Send>(
        &self,
        operation: OperationContext,
        kind: &'static str,
        session_id: Option<SessionId>,
        scope: &Scope,
        outcome: CoreResult<T>,
        success_status: ActivityStatus,
    ) -> CoreResult<OperationResult<T>> {
        let operation_id = operation.operation_id().clone();
        let status = match &outcome {
            Ok(_) => success_status,
            Err(CoreError::Cancelled) => ActivityStatus::Cancelled,
            Err(_) => ActivityStatus::Failed,
        };
        self.attempt_operation_completion(operation, kind, status, session_id, scope)
            .await;
        outcome.map(|outcome| OperationResult {
            operation_id,
            outcome,
        })
    }

    async fn finish_session_operation<T: Send>(
        &self,
        operation: OperationContext,
        action: SessionOperationAction,
        activity_session_id: Option<SessionId>,
        summary_session_id: Option<SessionId>,
        scope: &Scope,
        outcome: CoreResult<T>,
        success_status: ActivityStatus,
    ) -> CoreResult<OperationResult<T>> {
        let operation_id = operation.operation_id().clone();
        let status = match &outcome {
            Ok(_) => success_status,
            Err(CoreError::Cancelled) => ActivityStatus::Cancelled,
            Err(_) => ActivityStatus::Failed,
        };
        let failure_reason = outcome.as_ref().err().map(|error| error.to_string());
        complete_session_operation(
            Some(&self.root),
            scope,
            operation,
            action,
            status,
            activity_session_id,
            summary_session_id,
            failure_reason.as_deref(),
        )
        .await;
        outcome.map(|outcome| OperationResult {
            operation_id,
            outcome,
        })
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


    fn turn_terminal(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        job: &TurnJob,
        status: TurnCompletionStatus,
        error: Option<String>,
    ) -> TurnCompletedEvent {
        TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: job.event.turn_id.clone(),
            status,
            final_content: None,
            error,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: job.operation_id(),
        }
    }

    async fn publish_turn_terminal(
        &self,
        scope: &Scope,
        job: &mut TurnJob,
        completion: TurnCompletedEvent,
    ) {
        if !job.terminal_event_published {
            job.terminal_event_published = true;
            self.publish_logged(scope, &topics::SESSION_TURN_COMPLETED, completion.clone())
                .await;
        }
        job.completion = Some(completion);
    }

    async fn settle_turn_job(&self, scope: &Scope, job: &mut TurnJob) {
        if !job.activity_attempted {
            job.activity_attempted = true;
            if let Some(operation) = job.operation.take() {
                let status = job
                    .completion
                    .as_ref()
                    .map(|completion| match &completion.status {
                        TurnCompletionStatus::Completed
                        | TurnCompletionStatus::ShortCircuited
                        | TurnCompletionStatus::MaxIterationsReached => ActivityStatus::Succeeded,
                        TurnCompletionStatus::Cancelled => ActivityStatus::Cancelled,
                        TurnCompletionStatus::Failed => ActivityStatus::Failed,
                    })
                    .or_else(|| {
                        job.failure.as_ref().map(|error| match error {
                            CoreError::Cancelled => ActivityStatus::Cancelled,
                            _ => ActivityStatus::Failed,
                        })
                    })
                    .unwrap_or(ActivityStatus::Failed);
                self.attempt_operation_completion(
                    operation,
                    "turn.submit",
                    status,
                    Some(job.event.session_id.clone()),
                    scope,
                )
                .await;
            }
        }

        if !job.terminal_settled {
            job.terminal_settled = true;
            if let Some(sender) = job.terminal.take() {
                let result = match (job.completion.take(), job.failure.take()) {
                    (Some(completion), _) => Ok(completion),
                    (None, Some(error)) => Err(error),
                    (None, None) => Err(CoreError::External {
                        extension: SOURCE.to_string(),
                        message: "session worker did not produce a terminal turn".to_string(),
                    }),
                };
                let _ = sender.send(result);
            }
        }
        job.completion.take();
        job.failure.take();
    }

    async fn process_worker_job(&self, handle: &Arc<SessionHandle>, job: &mut TurnJob) {
        self.begin_job(handle);
        job.worker_started = true;
        self.prepare_worker_turn(handle, &job.event.turn_id);
        let operation_id = job.operation_id();
        let retry = job.retry;
        let report_wake = job.report_wake;
        let mut wake_outcome = job.wake_outcome.take();
        let retry_scope = job.retry_scope.take();
        let terminal = if retry {
            AssertUnwindSafe(self.run_retry_turn(
                handle,
                &job.event,
                operation_id.as_ref(),
                retry_scope,
            ))
            .catch_unwind()
            .await
        } else {
            AssertUnwindSafe(async {
                Ok::<TurnCompletedEvent, CoreError>(
                    self.run_turn(
                        handle,
                        &job.event,
                        &job.images,
                        operation_id.as_ref(),
                        report_wake,
                        &mut wake_outcome,
                    )
                    .await,
                )
            })
            .catch_unwind()
            .await
        };
        job.wake_outcome = wake_outcome;
        match terminal {
            Ok(Ok(completion)) => {
                job.terminal_event_published = true;
                job.completion = Some(completion);
            }
            Ok(Err(error)) => {
                // Pre-dispatch retry rejection: no turn started/completed event is fabricated.
                debug_assert!(retry);
                job.failure = Some(error);
            }
            Err(_) => {
                tracing::error!(
                    session = %handle.session_id.0,
                    turn = %job.event.turn_id.0,
                    "session worker turn panicked"
                );
                self.complete_panicked_worker_job(handle, job).await;
            }
        }
        self.end_job(handle).await;
        job.worker_ended = true;
        self.settle_turn_job(&handle.scope, job).await;
        self.clear_worker_turn(handle, &job.event.turn_id);
    }

    async fn recover_worker_job(&self, handle: &Arc<SessionHandle>, job: &mut TurnJob) {
        if !job.worker_started {
            self.begin_job(handle);
            job.worker_started = true;
        }
        let needs_prepare = {
            lock_or_recover(&handle.activity).current_turn_id.as_ref()
                != Some(&job.event.turn_id)
        };
        if needs_prepare {
            self.prepare_worker_turn(handle, &job.event.turn_id);
        }
        self.complete_panicked_worker_job(handle, job).await;
        if !job.worker_ended {
            self.end_job(handle).await;
            job.worker_ended = true;
        }
        self.settle_turn_job(&handle.scope, job).await;
        self.clear_worker_turn(handle, &job.event.turn_id);
    }

    async fn complete_panicked_worker_job(&self, handle: &SessionHandle, job: &mut TurnJob) {
        self.mark_worker_failed(handle);
        self.cleanup_panicked_turn(handle, job).await;
        if job.completion.is_none() {
            if let Some(completion) = self.worker_terminal(handle, &job.event.turn_id) {
                job.terminal_event_published = true;
                job.completion = Some(completion);
            } else {
                let completion = self.turn_terminal(
                    &handle.session_id,
                    &handle.agent_id,
                    job,
                    TurnCompletionStatus::Failed,
                    Some("session worker panicked".to_string()),
                );
                self.record_worker_terminal(handle, &completion);
                self.publish_turn_terminal(&handle.scope, job, completion)
                    .await;
            }
        }
        job.failure = None;
        self.release_panicked_turn_lease(handle, &job.event.turn_id)
            .await;
    }

    async fn cleanup_panicked_turn(&self, handle: &SessionHandle, job: &TurnJob) {
        let mut wakeup = handle.quota.subscribe();
        let active = {
            let mut active_turn = lock_or_recover(&handle.active_turn);
            if active_turn
                .as_ref()
                .is_some_and(|active| active.turn_id == job.event.turn_id)
            {
                active_turn.take()
            } else {
                None
            }
        };
        if let Some(active) = active {
            active.scope.cancel();
            while handle.quota.active() != 0 {
                if wakeup.changed().await.is_err() {
                    break;
                }
            }
        }
    }

    async fn settle_cancelled_queue(
        &self,
        handle: &Arc<SessionHandle>,
        queue: &mut mpsc::UnboundedReceiver<TurnJob>,
    ) {
        while let Ok(mut job) = queue.try_recv() {
            let cleanup = if job.retry || job.report_wake {
                // An unstarted retry or autonomous continuation never began a turn: settle it
                // with the direct cancellation error and no turn lifecycle event.
                job.failure = Some(CoreError::Cancelled);
                self.clear_active_turn_if_matching(handle, &job.event.turn_id);
                AssertUnwindSafe(async {
                    self.end_queued_job(handle).await;
                })
                .catch_unwind()
                .await
            } else {
                let completion = self.turn_terminal(
                    &handle.session_id,
                    &handle.agent_id,
                    &job,
                    TurnCompletionStatus::Cancelled,
                    None,
                );
                job.completion = Some(completion.clone());
                AssertUnwindSafe(async {
                    self.publish_turn_terminal(&handle.scope, &mut job, completion)
                        .await;
                    self.end_queued_job(handle).await;
                })
                .catch_unwind()
                .await
            };
            if cleanup.is_err()
                && lock_or_recover(&handle.activity).idle_publication_pending
            {
                let _ = AssertUnwindSafe(self.publish_idle_status(handle))
                    .catch_unwind()
                    .await;
            }
            if AssertUnwindSafe(self.settle_turn_job(&handle.scope, &mut job))
                .catch_unwind()
                .await
                .is_err()
            {
                let _ = AssertUnwindSafe(self.settle_turn_job(&handle.scope, &mut job))
                    .catch_unwind()
                    .await;
            }
        }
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
        mut queue: mpsc::UnboundedReceiver<TurnJob>,
    ) {
        let runtime = self.this();
        let worker_handle = Arc::clone(handle);
        let worker = tokio::spawn(async move {
            loop {
                let next = tokio::select! {
                    biased;
                    _ = worker_handle.scope.cancellation().cancelled() => {
                        runtime.settle_cancelled_queue(&worker_handle, &mut queue).await;
                        break;
                    }
                    job = queue.recv() => job,
                };
                let Some(mut job) = next else {
                    break;
                };

                let processed = AssertUnwindSafe(
                    runtime.process_worker_job(&worker_handle, &mut job),
                )
                .catch_unwind()
                .await;
                if processed.is_err() {
                    runtime.recover_worker_job(&worker_handle, &mut job).await;
                }
                if job.report_wake {
                    let outcome = job.wake_outcome.unwrap_or(
                        crate::injection_wake::RootWakeJobOutcome::Attempted,
                    );
                    crate::injection_wake::owner_job_finished(
                        &runtime,
                        &worker_handle,
                        outcome,
                    )
                    .await;
                } else {
                    crate::injection_wake::owner_settled(
                        &runtime,
                        &worker_handle,
                        &worker_handle.agent_id,
                    )
                    .await;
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

    /// Cancels an already-live restored handle waiting to finish deferred settings initialization
    /// so its session gate cannot block close/delete while the store lease is unavailable.
    fn cancel_pending_restored_session(&self, session_id: &SessionId) {
        let pending = lock_or_recover(&self.sessions)
            .get(session_id)
            .filter(|handle| !handle.settings_initialized.load(Ordering::Acquire))
            .map(|handle| handle.scope.clone());
        if let Some(scope) = pending {
            scope.cancel();
        }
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

    /// Retires in-memory approval ownership when a live session handle actually leaves the
    /// authoritative live set (`PROTO-API-04`). Session creation and rebind leave live approvals
    /// intact; only live close, live confirmed delete, failed-creation rollback, and shutdown do.
    fn close_session_approvals(&self, session_id: &SessionId) {
        if let Some(broker) = self.root.service::<ApprovalBroker>() {
            broker.close_session(session_id);
        }
    }

    fn begin_close_session(&self, session_id: &SessionId) -> Option<Arc<SessionHandle>> {
        let handle = lock_or_recover(&self.sessions).remove(session_id)?;
        self.active_turn_intervals.retire_session(session_id);
        lock_or_recover(&handle.activity).accepting_turns = false;
        handle.scope.cancel();
        if let Some(balance) = self.root.service::<dyn rcode_protocol::BalanceService>() {
            balance.session_closed(session_id, handle.scope.id());
        }
        self.close_session_approvals(session_id);
        lock_or_recover(&self.agent_mailboxes).retain(|(id, _), _| id != session_id);
        Self::release_workspace_membership(&handle);
        Some(handle)
    }

    /// Seals admission and cancels active work while keeping the handle live for close retry.
    fn seal_live_session_for_close(&self, session_id: &SessionId) -> Option<Arc<SessionHandle>> {
        let handle = lock_or_recover(&self.sessions).get(session_id).cloned()?;
        lock_or_recover(&handle.activity).accepting_turns = false;
        handle.scope.cancel();
        lock_or_recover(&self.agent_mailboxes).retain(|(id, _), _| id != session_id);
        Some(handle)
    }

    /// Removes a successfully closed handle and publishes its live-count change.
    async fn retire_live_session(&self, handle: &Arc<SessionHandle>) -> bool {
        let removed = {
            let mut sessions = lock_or_recover(&self.sessions);
            if sessions
                .get(&handle.session_id)
                .is_some_and(|current| Arc::ptr_eq(current, handle))
            {
                sessions.remove(&handle.session_id);
                true
            } else {
                false
            }
        };
        if !removed {
            return false;
        }
        self.active_turn_intervals.retire_session(&handle.session_id);
        lock_or_recover(&self.agent_mailboxes).retain(|(id, _), _| id != &handle.session_id);
        if let Some(balance) = self.root.service::<dyn rcode_protocol::BalanceService>() {
            balance.session_closed(&handle.session_id, handle.scope.id());
        }
        self.close_session_approvals(&handle.session_id);
        Self::release_workspace_membership(handle);
        Self::release_workspace_lease(handle);
        self.publish_live_session_count_updated().await;
        true
    }

    async fn publish_session_closed(
        &self,
        handle: &SessionHandle,
        reason: String,
        operation_id: Option<OperationId>,
    ) {
        self.publish_logged(
            &handle.scope,
            &topics::SESSION_CLOSED,
            SessionClosedEvent {
                session_id: handle.session_id.clone(),
                reason,
                operation_id,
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
        })?;
        // Session closure cancels supervised work; drain every shared lease participant and any
        // last-participant backend release before reporting closure so close/delete never observe
        // zero while the lease is still being released (`AGT-API-07`, `STR-API-05`).
        let mut lease_wakeup = self.producer_wakeup.subscribe();
        loop {
            if !handle.has_active_worker_lease() {
                break;
            }
            lease_wakeup.changed().await.map_err(|_| CoreError::Cancelled)?;
        }
        if lock_or_recover(&handle.activity).worker_failed {
            return Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: "session worker failed to settle".to_string(),
            });
        }
        Ok(())
    }

    async fn close_session_operation(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        let operation_id = operation.operation_id().clone();
        let _admission = self.admit_lifecycle()?;
        let live_dir = lock_or_recover(&self.sessions)
            .get(session_id)
            .and_then(|handle| handle.meta().directory);
        let _move_lifecycle =
            self.begin_lifecycle_move_reservation(session_id, live_dir)?;
        let mut owner_scope = lock_or_recover(&self.sessions)
            .get(session_id)
            .map(|handle| handle.scope.clone())
            .unwrap_or_else(|| self.root.clone());
        self.cancel_pending_restored_session(session_id);
        let mut gate = None;
        let result = match self.lock_available_session(session_id).await {
            Err(error) => Err(error),
            Ok(guard) => {
                gate = Some(guard);
                async {
                    let Some(handle) = self.seal_live_session_for_close(session_id) else {
                        return Ok(SessionCloseOutcome { closed: false });
                    };
                    owner_scope = handle.scope.clone();
                    self.settle_closed_session(&handle).await?;
                    if !self.retire_live_session(&handle).await {
                        return Ok(SessionCloseOutcome { closed: false });
                    }
                    self.publish_session_closed(&handle, reason, Some(operation_id))
                        .await;
                    Ok(SessionCloseOutcome { closed: true })
                }
                .await
            }
        };
        let status = if matches!(&result, Ok(SessionCloseOutcome { closed: false })) {
            ActivityStatus::NoOp
        } else {
            ActivityStatus::Succeeded
        };
        let summary_session_id = match &result {
            Ok(SessionCloseOutcome { closed: true }) => Some(session_id.clone()),
            _ => None,
        };
        let finished = self
            .finish_session_operation(
                operation,
                SessionOperationAction::Close,
                Some(session_id.clone()),
                summary_session_id,
                &owner_scope,
                result,
                status,
            )
            .await;
        drop(gate);
        finished
    }

    async fn delete_session_inner(
        &self,
        session_id: &SessionId,
        operation_id: Option<OperationId>,
        owner_scope: &mut Scope,
        scope_slot: Option<Arc<OnceLock<Scope>>>,
    ) -> CoreResult<SessionDeleteOutcome> {
        self.cancel_pending_restored_session(session_id);
        let _gate = self.lock_session(session_id).await;
        let handle = self.begin_close_session(session_id);
        let was_live = handle.is_some();
        if let Some(handle) = handle {
            *owner_scope = handle.scope.clone();
            if let Some(slot) = scope_slot.as_ref() {
                let _ = slot.set(handle.scope.clone());
            }
            self.publish_live_session_count_updated().await;
            let settled = self.settle_closed_session(&handle).await;
            Self::release_workspace_lease(&handle);
            self.active_turn_intervals.retire_session(session_id);
            self.publish_session_closed(
                &handle,
                "closed before confirmed deletion".to_string(),
                operation_id.clone(),
            )
            .await;
            if settled.is_err() {
                return Ok(SessionDeleteOutcome {
                    session_id: session_id.clone(),
                    status: SessionDeleteStatus::ClosedButNotDeleted,
                    was_live: true,
                });
            }
        }

        let store = self.resolve_store();
        match store.delete_session(session_id).await {
            Ok(StoreDeleteOutcome::Deleted) => {
                self.publish_logged(
                    &self.root,
                    &topics::SESSION_DELETED,
                    SessionDeletedEvent {
                        session_id: session_id.clone(),
                        operation_id,
                    },
                )
                .await;
                Ok(SessionDeleteOutcome {
                    session_id: session_id.clone(),
                    status: SessionDeleteStatus::Deleted,
                    was_live,
                })
            }
            Ok(StoreDeleteOutcome::NotFound) if was_live => Ok(SessionDeleteOutcome {
                session_id: session_id.clone(),
                status: SessionDeleteStatus::ClosedButNotDeleted,
                was_live: true,
            }),
            Ok(StoreDeleteOutcome::NotFound) => Ok(SessionDeleteOutcome {
                session_id: session_id.clone(),
                status: SessionDeleteStatus::NotFound,
                was_live: false,
            }),
            Err(_) if was_live => Ok(SessionDeleteOutcome {
                session_id: session_id.clone(),
                status: SessionDeleteStatus::ClosedButNotDeleted,
                was_live: true,
            }),
            Err(error) => Err(error),
        }
    }

    async fn delete_session_operation(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        scope_slot: Option<Arc<OnceLock<Scope>>>,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        let operation_id = operation.operation_id().clone();
        let _admission = self.admit_lifecycle()?;
        let live_dir = lock_or_recover(&self.sessions)
            .get(session_id)
            .and_then(|handle| handle.meta().directory);
        let _move_lifecycle =
            self.begin_lifecycle_move_reservation(session_id, live_dir)?;
        let mut owner_scope = lock_or_recover(&self.sessions)
            .get(session_id)
            .map(|handle| handle.scope.clone())
            .unwrap_or_else(|| self.root.clone());
        let Some(_deletion) = self.begin_deletion(session_id) else {
            return self
                .finish_session_operation(
                    operation,
                    SessionOperationAction::Delete,
                    Some(session_id.clone()),
                    None,
                    &owner_scope,
                    Err(deleting_session_error()),
                    ActivityStatus::Failed,
                )
                .await;
        };
        let result = self
            .delete_session_inner(session_id, Some(operation_id), &mut owner_scope, scope_slot)
            .await;
        let status = match &result {
            Ok(SessionDeleteOutcome {
                status: SessionDeleteStatus::Deleted,
                ..
            }) => ActivityStatus::Succeeded,
            Ok(SessionDeleteOutcome {
                status: SessionDeleteStatus::NotFound,
                ..
            }) => ActivityStatus::NoOp,
            Ok(SessionDeleteOutcome {
                status: SessionDeleteStatus::ClosedButNotDeleted,
                ..
            }) => ActivityStatus::Partial,
            Err(_) => ActivityStatus::Failed,
        };
        let summary_session_id = result.as_ref().ok().and_then(|outcome| {
            match (&outcome.status, outcome.was_live) {
                (SessionDeleteStatus::Deleted, _)
                | (SessionDeleteStatus::ClosedButNotDeleted, true) => {
                    Some(outcome.session_id.clone())
                }
                _ => None,
            }
        });
        self.finish_session_operation(
            operation,
            SessionOperationAction::Delete,
            Some(session_id.clone()),
            summary_session_id,
            &owner_scope,
            result,
            status,
        )
        .await
    }

    /// Atomically reserves one idle live session worker for a direct retry or root wake job.
    ///
    /// The check and queue admission share the worker activity lock with ordinary turn
    /// admission and the close accepting seal. A busier or closing worker is rejected without
    /// waiting or queueing behind existing work; an accepted job becomes the sole busy job.
    /// Root wake jobs atomically reserve wake admission with the durable seal and retain it
    /// through worker settlement.
    pub(crate) async fn claim_idle_turn(
        &self,
        handle: &Arc<SessionHandle>,
        mut job: TurnJob,
    ) -> Result<(), TurnJob> {
        let mut reservation = if job.report_wake {
            match self.reserve_wake_admission(handle) {
                Ok(reservation) => Some(reservation),
                Err(_) => return Err(job),
            }
        } else {
            None
        };
        let (accepted, became_busy, rejected) = {
            let mut activity = lock_or_recover(&handle.activity);
            if !activity.accepting_turns || activity.is_busy() {
                (false, false, Some(job))
            } else {
                // Publish the exact cancellable pending retry synchronously with reservation,
                // before the first suspension in this method.
                if let Some(scope) = job.retry_scope.as_ref() {
                    *lock_or_recover(&handle.active_turn) = Some(ActiveTurn {
                        turn_id: job.event.turn_id.clone(),
                        scope: scope.clone(),
                    });
                }
                activity.queued += 1;
                self.wake_producers();
                job.wake_reservation = reservation.take();
                match handle.queue.send(job) {
                    Ok(()) => (true, true, None),
                    Err(error) => {
                        let job = error.0;
                        activity.queued = activity.queued.saturating_sub(1);
                        if job.retry_scope.is_some() {
                            self.clear_active_turn_if_matching(handle, &job.event.turn_id);
                        }
                        self.wake_producers();
                        (false, false, Some(job))
                    }
                }
            }
        };
        if let Some(mut job) = rejected {
            // Releasing a wake reservation re-enters the activity lock; drop it outside the lock.
            job.wake_reservation.take();
            drop(reservation);
            return Err(job);
        }
        drop(reservation);
        if became_busy {
            self.publish_session_status_updated(handle, Some("session_state"))
                .await;
        }
        if accepted {
            Ok(())
        } else {
            unreachable!("rejected idle claim returned its job")
        }
    }

    /// Clears the active-turn entry when it still names the exact completed turn.
    fn clear_active_turn_if_matching(&self, handle: &SessionHandle, turn_id: &TurnId) {
        let mut active = lock_or_recover(&handle.active_turn);
        if active
            .as_ref()
            .is_some_and(|active| &active.turn_id == turn_id)
        {
            *active = None;
        }
    }

    /// Records one accepted turn submission before it is offered to the session worker.
    pub(crate) async fn enqueue_turn(
        &self,
        handle: &Arc<SessionHandle>,
        job: TurnJob,
    ) -> Result<(), TurnJob> {
        let (accepted, became_busy, rejected) = {
            let mut activity = lock_or_recover(&handle.activity);
            if !activity.accepting_turns {
                (false, false, Some(job))
            } else {
                let was_busy = activity.is_busy();
                activity.queued += 1;
                self.wake_producers();
                let observer = job.admission_observer.clone();
                let session_id = job.event.session_id.clone();
                let turn_id = job.event.turn_id.clone();
                match handle.queue.send(job) {
                    Ok(()) => {
                        if let Some(observer) = observer {
                            observer.accepted(&session_id, &turn_id);
                        }
                        (true, !was_busy, None)
                    }
                    Err(error) => {
                        activity.queued = activity.queued.saturating_sub(1);
                        self.wake_producers();
                        (false, false, Some(error.0))
                    }
                }
            }
        };
        if became_busy {
            self.publish_session_status_updated(handle, Some("session_state"))
                .await;
        }
        if accepted {
            Ok(())
        } else {
            Err(rejected.expect("rejected turn admission retains its job"))
        }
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
        self.mark_job_finished(handle);
        let idle_publication_pending =
            lock_or_recover(&handle.activity).idle_publication_pending;
        if idle_publication_pending {
            self.publish_idle_status(handle).await;
        }
    }

    async fn end_queued_job(&self, handle: &SessionHandle) {
        lock_or_recover(&handle.activity).finish_queued_job();
        self.wake_producers();
        let idle_publication_pending =
            lock_or_recover(&handle.activity).idle_publication_pending;
        if idle_publication_pending {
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
            wakeup.changed().await.map_err(|_| CoreError::External {
                extension: crate::SOURCE.to_string(),
                message: "agent runtime producer waiters were dropped".to_string(),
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
        self.ensure_activated()?;
        Arc::clone(&self.admission).try_admit()
    }

    /// Admits one event dispatch under the same fence as lifecycle calls (`AGT-API-08`).
    pub(crate) fn admit_ingress(&self) -> CoreResult<AdmissionGuard> {
        self.ensure_activated()?;
        Arc::clone(&self.admission).try_admit()
    }

    /// Whether ordinary new injection requests are enabled by the current accepted snapshot.
    fn ordinary_injection_enabled(&self) -> CoreResult<bool> {
        Ok(self
            .read_config_snapshot(&self.root.config())?
            .enable_injection)
    }

    /// Live session owner scope for an injection target, falling back to the root scope.
    fn injection_owner_scope(&self, target: &InjectionTarget) -> Scope {
        lock_or_recover(&self.sessions)
            .get(&target.session_id)
            .map(|handle| handle.scope.clone())
            .unwrap_or_else(|| self.root.clone())
    }

    /// Runs one synchronous injection action against the exact current live session incarnation.
    ///
    /// Holding the live-session registry lock across lookup and the queue operation fences
    /// close/delete/removal and same-ID recreation: the target can never redirect to a later
    /// session generation or an already-removed handle. The returned session scope is the
    /// owner scope for outer operation completion.
    fn with_live_injection_queue<T>(
        &self,
        target: &InjectionTarget,
        action: impl FnOnce(&Arc<InjectionQueue>) -> CoreResult<T>,
    ) -> (Scope, CoreResult<T>) {
        let sessions = lock_or_recover(&self.sessions);
        let Some(handle) = sessions.get(&target.session_id) else {
            return (self.root.clone(), Err(injection_target_error()));
        };
        let scope = handle.scope.clone();
        if handle.scope.cancellation().is_cancelled() {
            return (scope, Err(injection_target_error()));
        }
        let queue = match handle.injection_queue(target) {
            Ok(queue) => queue,
            Err(error) => return (scope, Err(error)),
        };
        let result = action(&queue);
        (scope, result)
    }

    /// Returns the exact current live session scope for one exact live injection target.
    ///
    /// Read-only: returns `None` for a non-live session, cancelled session, stale/closed/cancelled
    /// execution target, or mismatched target identity without mutating queue state or attaching.
    pub(crate) fn injection_completion_scope(&self, target: &InjectionTarget) -> Option<Scope> {
        let sessions = lock_or_recover(&self.sessions);
        let handle = sessions.get(&target.session_id)?;
        if handle.scope.cancellation().is_cancelled() {
            return None;
        }
        let key = (
            target.session_id.clone(),
            target.agent_id.clone(),
            target.execution_id.clone(),
        );
        let registry = lock_or_recover(&handle.injections.entries);
        let registration = registry.get(&key)?;
        if (registration.execution_cancelled)() {
            return None;
        }
        let queue = registration.queue.upgrade()?;
        if !queue.is_open() || queue.target() != target {
            return None;
        }
        Some(handle.scope.clone())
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
    /// propagates it so the engine treats the runtime as failed rather than silently accepting a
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
            if let Err(error) = self.route_mailbox((*envelope.payload).clone()).await {
                tracing::error!(error = %error.diagnostic(), "agent mailbox routing failed");
            }
        }
        while let Some(envelope) = poll_buffered(&mut receivers.turn_events).await {
            self.dispatch_turn(TurnJob::from_event(envelope.payload.clone()), None)
                .await;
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
        role: Option<&SelectedRole>,
    ) -> (Arc<SessionHandle>, mpsc::UnboundedReceiver<TurnJob>) {
        self.build_live_handle_with_state(meta, store, config, role, None, None)
    }

    fn build_live_handle_with_state(
        &self,
        meta: SessionMeta,
        store: Arc<dyn SessionStore>,
        config: &AgentRuntimeConfig,
        role: Option<&SelectedRole>,
        restored: Option<&crate::runtime_state::LoadedRuntimeState>,
        restored_mailbox: Option<AgentMailbox>,
    ) -> (Arc<SessionHandle>, mpsc::UnboundedReceiver<TurnJob>) {
        let session_id = meta.session_id.clone();
        // Session Scope: session metadata + collaborative artifacts (`CTR-API-03`).
        let scope = self.root.fork();
        scope.set_local(&keys::SESSION_META, meta.clone());
        // Spec: AGT-API-01, PROTO-API-04: process-local handle on the exact live Session Scope
        // only, missing-only so live re-attach never resets selections and cold re-attach is empty.
        if matches!(scope.get_local(&keys::NATIVE_TOOL_SELECTIONS), Ok(None)) {
            scope.set_local(
                &keys::NATIVE_TOOL_SELECTIONS,
                rcode_protocol::NativeToolSelections::new(session_id.clone()),
            );
        }
        let artifacts = restored
            .map(|state| ArtifactStore::from_snapshot(&state.artifacts))
            .unwrap_or_default();
        scope.set_local(&keys::SHARED_ARTIFACTS, Arc::new(artifacts));

        // Root AgentContext Scope with its bounded mailbox (`AGT-API-03`). The root agent ID is
        // deterministic and path-safe: `<session_id>.agent-0` (`AGT-ACC-09`, `STR-API-03`).
        // Durable restores use the directly `AgentMailbox::load`ed handle so stored slot keys and
        // sequence values survive overflow permutations (`PROTO-API-02`).
        let agent_scope = scope.fork();
        let agent_id = root_agent_id(&session_id);
        let mailbox_capacity = restored_mailbox
            .as_ref()
            .map(AgentMailbox::capacity)
            .or_else(|| restored.map(|state| state.mailbox.capacity))
            .unwrap_or(config.mailbox_capacity);
        let mailbox = Arc::new(match restored_mailbox {
            Some(mailbox) => mailbox,
            None => AgentMailbox::new(mailbox_capacity),
        });
        agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: role.map(|selected| selected.name.clone()),
                allowed_tools: role.and_then(|selected| selected.config.allowed_tools.clone()),
            },
        );
        agent_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&mailbox));
        let _ = agent_scope.register_service(Arc::new(
            crate::volatile::AgentPromptBindings::new(),
        ));

        let (queue, queue_rx) = mpsc::unbounded_channel();
        let handle = Arc::new(SessionHandle {
            meta: Mutex::new(meta),
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            scope,
            agent_scope,
            root_mailbox: Arc::clone(&mailbox),
            store,
            quota: SessionQuota::new(config.max_concurrent_subagents),
            child_displays: crate::child_display::ChildDisplays::default(),
            tool_presentations: Arc::new(
                crate::tool_presentation::ToolPresentationLive::default(),
            ),
            background: Arc::new(crate::background::TaskBook::default()),
            active_children: Mutex::new(HashSet::new()),
            queue,
            worker: Mutex::new(None),
            activity: Mutex::new(WorkerActivity::new_accepting()),
            active_turn: Mutex::new(None),
            settings_initialized: AtomicBool::new(true),
            injections: SessionInjections::new(),
            routes: tokio::sync::Mutex::new(crate::route_state::RouteState::default()),
            dispatch_traces: crate::dispatch_trace::DispatchTraces::new(),
            workspace_lease: Mutex::new(None),
            workspace_membership: Mutex::new(None),
        });

        (handle, queue_rx)
    }

    async fn create_session_inner(
        &self,
        session_id: SessionId,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<PathBuf>,
        role: Option<String>,
        operation_id: Option<OperationId>,
    ) -> CoreResult<(Arc<SessionHandle>, String)> {
        let _gate = self.lock_available_session(&session_id).await?;
        let _creating = self.creation.lock().await;
        if self.session_is_deleting(&session_id) {
            return Err(deleting_session_error());
        }
        let snapshot = self.root.config();
        let config = self.read_config_snapshot(&snapshot)?;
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
        let directory = canonical_session_directory(directory)?;
        let _move_lifecycle =
            self.begin_lifecycle_move_reservation(&session_id, Some(directory.clone()))?;
        let workspace_lease = self.acquire_workspace_lease(Some(&directory)).await;
        let capture_snapshot =
            Self::workspace_capture_snapshot(workspace_lease.as_ref(), &snapshot);
        let capture_config = self.read_config_snapshot(&capture_snapshot)?;
        if let Some(role_name) = role.as_deref() {
            if capture_config.selected_main_role(role_name).is_none() {
                return Err(CoreError::Config(format!(
                    "unknown or ineligible main role '{role_name}'"
                )));
            }
        }

        let mut meta = SessionMeta {
            session_id: session_id.clone(),
            title,
            directory: Some(directory),
            created_at_ms: now_ms(),
            tags,
            metadata,
            extra: serde_json::Map::new(),
        };
        // Resolve user selections against the same snapshot used for session settings.
        let presets = ModelPresets::new(capture_config.model_presets.clone())?;
        let mut preset_tail = Vec::new();
        let mut primary_alias = false;
        if let Some(raw) = meta.metadata.get(session_metadata_keys::MODEL) {
            if raw.starts_with('@') {
                primary_alias = true;
                let mut models = presets.resolve(raw)?;
                let primary = models.remove(0);
                preset_tail = models;
                meta.metadata.insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
            }
        }
        let mut expanded_fallbacks = false;
        if let Some(raw) = meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS) {
            if raw.split(',').any(|item| item.trim().starts_with('@')) {
                let mut models = Vec::new();
                for item in raw.split(',') {
                    models.extend(presets.resolve(item.trim())?);
                }
                meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), ModelSpec::format_list(&models));
                expanded_fallbacks = true;
            }
        }
        let init = SessionSettingsInit::new(&self.config_bindings, capture_snapshot)?
            .with_role(role.as_deref());
        init.initialize(&mut meta)?;
        if primary_alias || expanded_fallbacks {
            let models = SessionModelConfig::from_metadata(&meta.metadata)?;
            preset_tail.extend(models.fallbacks);
            let mut unique = Vec::new();
            for model in preset_tail {
                if models.primary.as_ref() != Some(&model) && !unique.contains(&model) {
                    unique.push(model);
                }
            }
            meta.metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), ModelSpec::format_list(&unique));
        }
        let selected = selected_role(&meta)?;
        let store = self.resolve_store();
        store.create_session(meta.clone()).await?;
        let (handle, queue_rx) =
            self.build_live_handle(meta.clone(), store, &config, selected.as_ref());
        *lock_or_recover(&handle.workspace_lease) = workspace_lease;

        // Spec: AGT-API-03, WTR-API-01: compute the creation trust summary once for this
        // genuinely fresh session, inline only, after its Session Scope and settings exist but
        // before live registration, worker start, or creator announcement exposes it.
        let trust_summary = self.workspace_trust_summary(meta.directory.as_deref()).await;
        {
            let deleting = lock_or_recover(&self.deleting_sessions);
            if deleting.contains(&session_id) {
                handle.scope.cancel();
                return Err(deleting_session_error());
            }
            let mut sessions = lock_or_recover(&self.sessions);
            self.bind_workspace_membership(&handle);
            self.spawn_worker(&handle, queue_rx);
            sessions.insert(session_id.clone(), Arc::clone(&handle));
            self.register_agent_mailbox(&session_id, &handle.agent_id, &handle.root_mailbox);
        }

        self.publish_live_session_count_updated().await;
        match self
            .publish(
                &handle.scope,
                &topics::SESSION_CREATED,
                SessionCreatedEvent {
                    meta,
                    scope_id: handle.scope.id(),
                    operation_id,
                },
            )
            .await
        {
            Ok(_) => Ok((handle, trust_summary)),
            Err(error) => {
                let removed = lock_or_recover(&self.sessions).remove(&session_id).is_some();
                self.unregister_agent_mailbox(&session_id, &handle.agent_id);
                handle.scope.cancel();
                Self::release_workspace_lease(&handle);
                Self::release_workspace_membership(&handle);
                if removed {
                    if let Some(balance) = self.root.service::<dyn rcode_protocol::BalanceService>() {
                        balance.session_closed(&session_id, handle.scope.id());
                    }
                    self.close_session_approvals(&session_id);
                    self.publish_live_session_count_updated().await;
                }
                Err(error)
            }
        }
    }

    /// Computes the fresh-creation trust summary via one inline `gate.load` read; never fails
    /// creation and never emits a broadcast (`AGT-API-03`, `WTC-API-01`).
    async fn workspace_trust_summary(&self, directory: Option<&std::path::Path>) -> String {
        let Some(gate) = self
            .root
            .service::<dyn rcode_workspace_trust_contract::WorkspaceTrustGate>()
        else {
            return "none".to_string();
        };
        let Some(directory) = directory else {
            return "none".to_string();
        };
        match gate.load(directory).await {
            Ok(snapshot) => snapshot.summary(),
            Err(_) => "none".to_string(),
        }
    }

    /// Acquires one workspace projection lease for the exact canonical persisted directory
    /// before settings capture (`AGT-API-03`, `CQC-API-05`).
    async fn acquire_workspace_lease(
        &self,
        directory: Option<&std::path::Path>,
    ) -> Option<WorkspaceProjectionLease> {
        let directory = directory?;
        let reader = self.root.service::<dyn SourcedConfigReader>()?;
        reader.acquire_workspace(directory).await
    }

    /// Selects the lease's published projection snapshot (including a global-only fallback
    /// snapshot as-is) when available, else the supplied root snapshot.
    fn workspace_capture_snapshot(
        lease: Option<&WorkspaceProjectionLease>,
        root: &Arc<ConfigSnapshot>,
    ) -> Arc<ConfigSnapshot> {
        lease
            .and_then(WorkspaceProjectionLease::read)
            .map(|read| Arc::clone(read.snapshot()))
            .unwrap_or_else(|| Arc::clone(root))
    }

    /// Samples one current snapshot from this session's held lease projection (global-only
    /// fallback snapshot used as-is), falling back to current root config only when there is no
    /// lease or `lease.read()` is `None` (`AGT-API-03`, `AGT-API-04`, `CTR-INV-04`).
    pub(crate) fn session_current_snapshot(
        &self,
        handle: &SessionHandle,
    ) -> Arc<ConfigSnapshot> {
        let lease = lock_or_recover(&handle.workspace_lease);
        Self::workspace_capture_snapshot(lease.as_ref(), &self.root.config())
    }

    /// Releases the handle's held projection lease at most once.
    fn release_workspace_lease(handle: &SessionHandle) {
        if let Some(lease) = lock_or_recover(&handle.workspace_lease).take() {
            lease.release();
        }
    }

    /// Acquires and attaches this handle's shared Workspace Scope membership before live
    /// admission (`AGT-API-03`, `PROTO-API-06`). Independent of `WorkspaceProjectionLease`.
    fn bind_workspace_membership(&self, handle: &Arc<SessionHandle>) {
        let meta = handle.meta();
        let membership = self.workspace_scopes.bind(
            &handle.session_id,
            handle.scope.id(),
            meta.directory.as_deref(),
        );
        *lock_or_recover(&handle.workspace_membership) = membership;
    }

    /// Releases the handle's Workspace Scope membership at most once; never fails or blocks close.
    fn release_workspace_membership(handle: &SessionHandle) {
        if let Some(mut membership) = lock_or_recover(&handle.workspace_membership).take() {
            membership.release();
        }
    }

    /// Admits an already-stored session without re-creating it or publishing `session.created`
    /// (`AGT-API-03`, `AGT-ACC-08`).
    async fn attach_session_inner(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<(Arc<SessionHandle>, bool)> {
        let _gate = self.lock_available_session(session_id).await?;
        let existing_live = lock_or_recover(&self.sessions).get(session_id).cloned();
        if let Some(handle) = existing_live {
            let directory = handle.meta().directory;
            if !self.session_move_clear(session_id, directory.as_deref()) {
                return Err(crate::workspace_moves::move_admission_error(
                    "session workspace has a pending move",
                ));
            }
            return Ok((handle, false));
        }
        let mut move_lifecycle = self.begin_lifecycle_move_reservation(session_id, None)?;

        let snapshot = self.root.config();
        let config = self.read_config_snapshot(&snapshot)?;
        let store = self.resolve_store();
        let mut meta = store.load_session(session_id).await?;
        move_lifecycle.narrow(meta.directory.clone())?;
        // Acquire after load_session yields the persisted canonical directory and before any
        // missing-settings/model initialization (`AGT-API-03`, `CQC-API-05`).
        let workspace_lease = self.acquire_workspace_lease(meta.directory.as_deref()).await;
        let capture_snapshot =
            Self::workspace_capture_snapshot(workspace_lease.as_ref(), &snapshot);
        let init = SessionSettingsInit::new(&self.config_bindings, capture_snapshot)?;
        // Spec: AGT-API-03, PROTO-API-01, PROTO-API-06
        init.validate_models(&meta)?;
        let existing = init.validate_stored_settings(&meta)?;
        let loaded_role = selected_role(&meta)?;
        if init.needs_initialization(&meta, existing.as_ref()) {
            let outcome = store.initialize_session_settings(session_id, &init).await?;
            init.validate_stored_settings(&outcome.meta)?;
            init.validate_models(&outcome.meta)?;
            let adopted_role = selected_role(&outcome.meta)?;
            if adopted_role != loaded_role {
                return Err(CoreError::Config(
                    "session role selection changed during settings initialization".to_string(),
                ));
            }
            meta = outcome.meta;
        }
        // One standalone attach lease reads the saved runtime state read-only and materializes
        // unresolved background outcomes before any handle joins the live set (`AGT-API-08`).
        let lease = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = store.lease_session(session_id) => result?,
        };
        let root_agent = root_agent_id(session_id);
        let (capability, revoker) = rcode_protocol::SessionDataGrant::new(Arc::clone(&lease));
        let restored = async {
            let state = crate::runtime_state::load_root_runtime_state(
                &capability,
                &root_agent,
                config.mailbox_capacity,
            )
            .await?;
            let binding = crate::runtime_state::mailbox_binding(&capability, &root_agent)?;
            let mailbox = AgentMailbox::load(&binding, config.mailbox_capacity).await?;
            CoreResult::Ok((state, mailbox))
        }
        .await;
        revoker.revoke();
        let (restored, restored_mailbox) = match restored {
            Ok(data) => data,
            Err(error) => {
                let _ = lease.release().await;
                return Err(error);
            }
        };
        let (handle, queue_rx) = self.build_live_handle_with_state(
            meta,
            Arc::clone(&store),
            &config,
            loaded_role.as_ref(),
            Some(&restored),
            Some(restored_mailbox),
        );
        // Materialize unresolved durable background outcomes from the attached history; recovered
        // rows are `OutcomeUnknown` and never wake.
        let recovery = async {
            if lease.session_id() != session_id {
                return Err(CoreError::External {
                    extension: SOURCE.to_string(),
                    message: "acquired attach lease belongs to a different session".to_string(),
                });
            }
            let descendants = match lease.list_child_conversations().await? {
                Some(registrations) => registered_descendants(&handle.agent_id, registrations),
                None => Vec::new(),
            };
            let runtime = self.this();
            crate::attach_recovery::materialize_unresolved(
                &runtime,
                &handle,
                &lease,
                descendants,
            )
            .await
        }
        .await;
        let release = lease.release().await;
        match (recovery, release) {
            (Ok(()), Ok(())) => {}
            (Ok(()), Err(error)) => return Err(error),
            (Err(error), _) => return Err(error),
        }
        {
            let deleting = lock_or_recover(&self.deleting_sessions);
            if deleting.contains(session_id) {
                return Err(deleting_session_error());
            }
            let mut sessions = lock_or_recover(&self.sessions);
            if let Some(existing) = sessions.get(session_id) {
                return Ok((Arc::clone(existing), false));
            }
            *lock_or_recover(&handle.workspace_lease) = workspace_lease;
            self.bind_workspace_membership(&handle);
            self.spawn_worker(&handle, queue_rx);
            sessions.insert(session_id.clone(), Arc::clone(&handle));
            self.register_agent_mailbox(session_id, &handle.agent_id, &handle.root_mailbox);
        }

        self.publish_live_session_count_updated().await;
        self.publish_session_status_updated(&handle, None).await;
        Ok((handle, true))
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

    /// Routes a submitted turn through the same admission and worker path for bus and direct work.
    pub(crate) async fn dispatch_turn(
        &self,
        mut job: TurnJob,
        auto_create_summary: Option<&Mutex<Option<String>>>,
    ) {
        let event = Arc::clone(&job.event);
        let existing = lock_or_recover(&self.sessions)
            .get(&event.session_id)
            .cloned();
        if !event.images.is_empty() {
            let scope = existing.as_ref().map_or(&self.root, |session| &session.scope);
            let result = scope.service::<dyn ContextManager>()
                .ok_or(CoreError::ServiceMissing("ContextManager"))
                .and_then(|manager| manager.normalize_images(&event.images));
            match result {
                Ok(images) => job.images = images,
                Err(error) => {
                    let event_error = error.to_string();
                    self.fail_unknown_turn(job, error, event_error).await;
                    return;
                }
            }
        }
        let operation_id = job.operation_id();
        let session = match existing {
            Some(session) => session,
            None => {
                let config = match self.read_config_snapshot(&self.root.config()) {
                    Ok(config) => config,
                    Err(error) => {
                        let event_error = if job.event_origin {
                            error.to_string()
                        } else {
                            String::new()
                        };
                        self.fail_unknown_turn(job, error, event_error).await;
                        return;
                    }
                };
                if !config.auto_create_session {
                    self.fail_unknown_turn(
                        job,
                        CoreError::Config(format!(
                            "unknown session '{}' and auto_create_session is disabled",
                            event.session_id.0
                        )),
                        "unknown session".to_string(),
                    )
                    .await;
                    return;
                }
                match self
                    .create_session_inner(
                        event.session_id.clone(),
                        None,
                        Vec::new(),
                        BTreeMap::new(),
                        None,
                        None,
                        operation_id,
                    )
                    .await
                {
                    Ok((session, summary)) => {
                        if let Some(slot) = auto_create_summary {
                            *lock_or_recover(slot) = Some(summary);
                        }
                        session
                    }
                    Err(error) => {
                        let event_error = if job.event_origin {
                            error.to_string()
                        } else {
                            String::new()
                        };
                        self.fail_unknown_turn(job, error, event_error).await;
                        return;
                    }
                }
            }
        };

        if !self.move_turn_admitted(&session) {
            let scope = session.scope.clone();
            self.fail_turn_job(
                &scope,
                job,
                crate::workspace_moves::move_admission_error(
                    "session is no longer the live incarnation or has a pending move",
                ),
            )
            .await;
            return;
        }
        if let Err(job) = self.enqueue_turn(&session, job).await {
            self.fail_turn_job(
                &session.scope,
                job,
                CoreError::External {
                    extension: SOURCE.to_string(),
                    message: "session worker is no longer accepting turns".to_string(),
                },
            )
            .await;
        }
    }

    async fn fail_turn_job(&self, scope: &Scope, mut job: TurnJob, error: CoreError) {
        job.failure = Some(error);
        self.settle_turn_job(scope, &mut job).await;
    }

    async fn fail_unknown_turn(
        &self,
        mut job: TurnJob,
        error: CoreError,
        event_error: String,
    ) {
        if job.event_origin {
            let agent_id = root_agent_id(&job.event.session_id);
            let completion = self.turn_terminal(
                &job.event.session_id,
                &agent_id,
                &job,
                TurnCompletionStatus::Failed,
                Some(event_error),
            );
            self.publish_turn_terminal(&self.root, &mut job, completion)
                .await;
        }
        self.fail_turn_job(&self.root, job, error).await;
    }

    async fn submit_turn_operation(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        input: String,
        images: Vec<ImageInput>,
        source_frontend: String,
        observer: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        let operation_id = operation.operation_id().clone();
        let source = operation.source();
        let admission = self.admit_lifecycle()?;
        let (sender, receiver) = oneshot::channel();
        let event = Arc::new(TurnSubmittedEvent {
            session_id: session_id.clone(),
            turn_id,
            input,
            images,
            source_frontend,
            source,
            operation_id: Some(operation_id.clone()),
        });
        let auto_create_summary = Mutex::new(None);
        self.dispatch_turn(TurnJob {
            event,
            images: Vec::new(),
            admission_observer: observer,
            event_origin: false,
            operation: Some(operation),
            terminal: Some(sender),
            completion: None,
            failure: None,
            activity_attempted: false,
            terminal_settled: false,
            terminal_event_published: false,
            worker_started: false,
            worker_ended: false,
            retry: false,
            retry_scope: None,
            report_wake: false,
            wake_outcome: None,
            wake_reservation: None,
        }, Some(&auto_create_summary))
        .await;
        let completion = receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session worker dropped the direct turn result".to_string(),
        })??;
        let workspace_trust_summary = lock_or_recover(&auto_create_summary).take();
        drop(admission);
        Ok(OperationResult {
            operation_id,
            outcome: TurnSubmitResult {
                turn: completion,
                workspace_trust_summary,
            },
        })
    }

    async fn retry_turn_operation(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        let operation_id = operation.operation_id().clone();
        let source = operation.source();
        let admission = self.admit_lifecycle()?;
        let (sender, receiver) = oneshot::channel();
        let event = Arc::new(TurnSubmittedEvent {
            session_id: session_id.clone(),
            turn_id,
            input: String::new(),
            images: Vec::new(),
            source_frontend,
            source,
            operation_id: Some(operation_id.clone()),
        });
        let mut job = TurnJob {
            event,
            images: Vec::new(),
            admission_observer: None,
            event_origin: false,
            operation: Some(operation),
            terminal: Some(sender),
            completion: None,
            failure: None,
            activity_attempted: false,
            terminal_settled: false,
            terminal_event_published: false,
            worker_started: false,
            worker_ended: false,
            retry: true,
            retry_scope: None,
            report_wake: false,
            wake_outcome: None,
            wake_reservation: None,
        };
        let Some(handle) = live_session(self, session_id) else {
            let error = CoreError::Config(format!("unknown session: {}", session_id.0));
            self.fail_turn_job(&self.root, job, error).await;
            let result = direct_turn_terminal(receiver)
                .await
                .map(|outcome| OperationResult {
                    operation_id: operation_id.clone(),
                    outcome,
                });
            drop(admission);
            return result;
        };
        // The exact retry scope exists before idle reservation; `claim_idle_turn` installs the
        // cancellable active-turn entry synchronously with the reservation, before any await.
        job.retry_scope = Some(
            handle
                .agent_scope
                .fork_with_pinned_config(self.session_current_snapshot(&handle)),
        );
        if let Err(job) = self.claim_idle_turn(&handle, job).await {
            let error = CoreError::Config(format!("session '{}' is not idle", session_id.0));
            self.fail_turn_job(&handle.scope, job, error).await;
            let result = direct_turn_terminal(receiver)
                .await
                .map(|outcome| OperationResult {
                    operation_id: operation_id.clone(),
                    outcome,
                });
            drop(admission);
            return result;
        }
        let result = direct_turn_terminal(receiver)
            .await
            .map(|outcome| OperationResult {
                operation_id,
                outcome,
            });
        drop(admission);
        result
    }

    /// Durably sends one mailbox message to the target live agent and returns the exact Protocol
    /// outcome. Active-turn routing borrows the existing lease through the runtime lease fence;
    /// idle routing uses nonblocking `try_lease_session` and never waits for a turn lease.
    pub(crate) async fn send_agent_mailbox_message(
        &self,
        message: AgentMailboxMessage,
    ) -> CoreResult<rcode_protocol::MailboxPushOutcome> {
        let config = self.read_config_snapshot(&self.root.config())?;
        if !config.enable_mailbox {
            return Err(CoreError::Config(
                "agent mailbox is disabled by agent_runtime configuration".to_string(),
            ));
        }
        let key = (message.session_id.clone(), message.to.clone());
        let Some(mailbox) = lock_or_recover(&self.agent_mailboxes)
            .get(&key)
            .and_then(Weak::upgrade)
        else {
            return Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: "agent mailbox target is not live".to_string(),
            });
        };
        let handle = lock_or_recover(&self.sessions).get(&key.0).cloned();
        let mut participant = None;
        let lease = match handle.as_ref() {
            Some(handle) if handle.has_active_worker_lease() => {
                let joined = self.acquire_worker_lease_participant(handle)?;
                let lease = Arc::clone(joined.lease());
                participant = Some(joined);
                lease
            }
            _ => self.resolve_store().try_lease_session(&key.0).await?,
        };
        let (capability, revoker) = rcode_protocol::SessionDataGrant::new(Arc::clone(&lease));
        let binding = crate::runtime_state::mailbox_binding(&capability, &key.1)?;
        let outcome = mailbox.push(&binding, message).await;
        revoker.revoke();
        let release = match participant {
            Some(participant) => participant.release().await,
            None => lease.release().await,
        };
        let outcome = outcome?;
        release?;
        Ok(outcome)
    }

    /// Event-bus routing path: notification only; durable senders use `send_agent_mailbox_message`.
    pub(crate) async fn route_mailbox(&self, message: AgentMailboxMessage) -> CoreResult<()> {
        let key = (message.session_id.clone(), message.to.clone());
        let outcome = match self.send_agent_mailbox_message(message).await {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(
                    session = %key.0.0,
                    agent = %key.1.0,
                    error = %error.diagnostic(),
                    "agent mailbox message routing failed"
                );
                return Ok(());
            }
        };
        if !matches!(
            outcome.mutation,
            rcode_protocol::DataMutationOutcome::Applied(_)
        ) {
            tracing::warn!(
                session = %key.0.0,
                agent = %key.1.0,
                "agent mailbox message was not durably applied"
            );
        } else if outcome.overflowed {
            tracing::warn!(
                session = %key.0.0,
                agent = %key.1.0,
                "agent mailbox overflow: evicted the oldest unread message"
            );
        }
        Ok(())
    }

    /// Closes admission and drains accepted work before tearing down sessions.
    ///
    /// Spec: AGT-API-01, AGT-API-03
    pub(crate) async fn shutdown(&self) -> CoreResult<()> {
        {
            let _gate = lock_or_recover(&self.ingress_seal_gate);
            if self.shutdown_started.swap(true, Ordering::AcqRel) {
                return Ok(());
            }
            self.activated.store(false, Ordering::Release);
            self.shutdown_admission.seal();
            self.admission.seal();
        }

        for handle in self.live_sessions() {
            lock_or_recover(&handle.activity).accepting_turns = false;
            handle.scope.cancel();
        }
        lock_or_recover(&self.agent_mailboxes).clear();

        if let Err(error) = self.shutdown_admission.wait_settled().await {
            tracing::warn!(error = %error.diagnostic(), "failed to drain subagent service calls during shutdown");
        }
        if let Err(error) = self.admission.wait_settled().await {
            tracing::warn!(error = %error.diagnostic(), "failed to drain agent lifecycle calls during shutdown");
        }

        let mut sessions: Vec<Arc<SessionHandle>> = self.live_sessions();
        sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        for handle in &sessions {
            lock_or_recover(&handle.activity).accepting_turns = false;
            handle.scope.cancel();
        }
        lock_or_recover(&self.agent_mailboxes).clear();
        let mut failures = Vec::new();
        for handle in sessions {
            if let Err(error) = self.settle_closed_session(&handle).await {
                failures.push(error);
            }
            let _ = self.retire_live_session(&handle).await;
            self.publish_session_closed(
                &handle,
                "agent runtime shutting down".to_string(),
                None,
            )
            .await;
        }
        self.workspace_scopes.retire_all();
        if !failures.is_empty() {
            return Err(CoreError::External {
                extension: SOURCE.to_string(),
                message: format!(
                    "{} live session(s) failed graceful shutdown settlement",
                    failures.len()
                ),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ReplayExecutionKey {
    agent_id: AgentId,
    record_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReplayExecutionIdentity {
    session_id: SessionId,
    agent_id: AgentId,
    turn_id: TurnId,
    record_id: String,
    root_record_id: String,
    parent_record_id: Option<String>,
    parent_agent_id: Option<AgentId>,
}

struct ReplayRootInput {
    order: usize,
    anchor: TurnDisplayAnchor,
}

struct ReplayRootExecution {
    original_record_id: String,
    root_input_order: usize,
    attempt_order: usize,
    turn_id: TurnId,
}

struct ReplayRootRetryCandidate {
    entry: SessionReplayRootRetry,
    identity: ReplayExecutionIdentity,
}

struct ReplayCandidate {
    root_order: usize,
    attempt_order: usize,
    ordinal: u64,
    anchor: TurnDisplayAnchor,
    content: String,
}

fn message_turn_display_anchor(message: &DialogMessage) -> Option<TurnDisplayAnchor> {
    message.turn_display_anchor()
}

fn replay_execution_identity(anchor: &TurnDisplayAnchor) -> ReplayExecutionIdentity {
    ReplayExecutionIdentity {
        session_id: anchor.session_id.clone(),
        agent_id: anchor.agent_id.clone(),
        turn_id: anchor.turn_id.clone(),
        record_id: anchor.record_id.clone(),
        root_record_id: anchor.root_record_id.clone(),
        parent_record_id: anchor.parent_record_id.clone(),
        parent_agent_id: anchor.parent_agent_id.clone(),
    }
}

fn note_record_owner_identity(
    record_id: &str,
    identity: ReplayExecutionIdentity,
    owners: &mut HashMap<String, ReplayExecutionIdentity>,
    ambiguous_record_ids: &mut HashSet<String>,
) {
    if ambiguous_record_ids.contains(record_id) {
        return;
    }
    match owners.get(record_id) {
        Some(existing) if existing != &identity => {
            owners.remove(record_id);
            ambiguous_record_ids.insert(record_id.to_string());
        }
        Some(_) => {}
        None => {
            owners.insert(record_id.to_string(), identity);
        }
    }
}

fn note_record_owner(
    anchor: &TurnDisplayAnchor,
    owners: &mut HashMap<String, ReplayExecutionIdentity>,
    ambiguous_record_ids: &mut HashSet<String>,
) {
    note_record_owner_identity(
        &anchor.record_id,
        replay_execution_identity(anchor),
        owners,
        ambiguous_record_ids,
    );
}

fn mark_record_ambiguous(
    record_id: &str,
    owners: &mut HashMap<String, ReplayExecutionIdentity>,
    ambiguous_record_ids: &mut HashSet<String>,
) {
    owners.remove(record_id);
    ambiguous_record_ids.insert(record_id.to_string());
}

fn is_root_anchor(
    anchor: &TurnDisplayAnchor,
    session_id: &SessionId,
    root_agent_id: &AgentId,
) -> bool {
    &anchor.session_id == session_id
        && &anchor.agent_id == root_agent_id
        && !anchor.record_id.is_empty()
        && anchor.record_id == anchor.root_record_id
        && anchor.parent_record_id.is_none()
        && anchor.parent_agent_id.is_none()
        && anchor.root_reply_ordinal.is_none()
}

fn is_child_anchor_for_owner(
    anchor: &TurnDisplayAnchor,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> bool {
    &anchor.session_id == session_id
        && &anchor.agent_id == child_agent_id
        && !anchor.record_id.is_empty()
        && !anchor.root_record_id.is_empty()
        && anchor.record_id != anchor.root_record_id
        && anchor.parent_record_id.as_deref().is_some_and(|id| !id.is_empty())
        && anchor
            .parent_agent_id
            .as_ref()
            .is_some_and(|parent| parent != child_agent_id)
}

fn is_child_execution_input(
    anchor: &TurnDisplayAnchor,
    registration: &ChildConversation,
    session_id: &SessionId,
) -> bool {
    is_child_anchor_for_owner(anchor, session_id, &registration.child_agent_id)
        && anchor.kind == TurnDisplayAnchorKind::ExecutionInput
        && anchor.parent_agent_id.as_ref() == Some(&registration.parent_agent_id)
        && anchor.root_reply_ordinal.is_none()
}

fn is_child_final_reply(
    anchor: &TurnDisplayAnchor,
    registration: &ChildConversation,
    session_id: &SessionId,
) -> bool {
    is_child_anchor_for_owner(anchor, session_id, &registration.child_agent_id)
        && anchor.kind == TurnDisplayAnchorKind::FinalReply
        && anchor.parent_agent_id.as_ref() == Some(&registration.parent_agent_id)
        && anchor.root_reply_ordinal.is_some_and(|ordinal| ordinal > 0)
}

fn same_execution_identity(left: &TurnDisplayAnchor, right: &TurnDisplayAnchor) -> bool {
    left.session_id == right.session_id
        && left.agent_id == right.agent_id
        && left.turn_id == right.turn_id
        && left.record_id == right.record_id
        && left.root_record_id == right.root_record_id
        && left.parent_record_id == right.parent_record_id
        && left.parent_agent_id == right.parent_agent_id
}

fn registration_reaches_root(
    start: &AgentId,
    root_agent_id: &AgentId,
    registrations: &HashMap<AgentId, ChildConversation>,
    ambiguous_registrations: &HashSet<AgentId>,
    cache: &mut HashMap<AgentId, bool>,
) -> bool {
    let mut path = Vec::new();
    let mut visited = HashSet::new();
    let mut current = start.clone();
    let reaches_root = loop {
        if &current == root_agent_id {
            break true;
        }
        if let Some(reaches_root) = cache.get(&current) {
            break *reaches_root;
        }
        if ambiguous_registrations.contains(&current) || !visited.insert(current.clone()) {
            break false;
        }
        let Some(registration) = registrations.get(&current) else {
            break false;
        };
        path.push(current);
        current = registration.parent_agent_id.clone();
    };
    for agent_id in path {
        cache.insert(agent_id, reaches_root);
    }
    reaches_root
}

fn registered_descendants(
    root_agent_id: &AgentId,
    registrations: Vec<ChildConversation>,
) -> Vec<ChildConversation> {
    let mut by_child = HashMap::with_capacity(registrations.len());
    let mut ambiguous = HashSet::new();
    for registration in registrations {
        let child_agent_id = registration.child_agent_id.clone();
        if &child_agent_id == root_agent_id
            || child_agent_id.0.is_empty()
            || registration.parent_agent_id.0.is_empty()
        {
            continue;
        }
        if by_child.contains_key(&child_agent_id) {
            by_child.remove(&child_agent_id);
            ambiguous.insert(child_agent_id);
        } else if !ambiguous.contains(&child_agent_id) {
            by_child.insert(child_agent_id, registration);
        }
    }

    let mut reaches_root = HashMap::with_capacity(by_child.len());
    for child_agent_id in by_child.keys() {
        registration_reaches_root(
            child_agent_id,
            root_agent_id,
            &by_child,
            &ambiguous,
            &mut reaches_root,
        );
    }

    let mut descendants: Vec<_> = by_child
        .into_iter()
        .filter_map(|(child_agent_id, registration)| {
            reaches_root
                .get(&child_agent_id)
                .copied()
                .unwrap_or(false)
                .then_some(registration)
        })
        .collect();
    descendants.sort_by(|left, right| left.child_agent_id.0.cmp(&right.child_agent_id.0));
    descendants
}

fn subagent_summary(
    registration: &ChildConversation,
    running: bool,
    task_summary: Option<String>,
    failed: Option<bool>,
    retryable: Option<bool>,
) -> SubagentSummary {
    SubagentSummary {
        child_agent_id: registration.child_agent_id.clone(),
        parent_agent_id: registration.parent_agent_id.clone(),
        role: registration.role.clone(),
        title: registration.title.clone(),
        context_mode: registration.context_mode.clone(),
        created_at: registration.created_at,
        resumed_at: registration.resumed_at,
        running,
        task_summary: if running { task_summary } else { None },
        failed: if running { None } else { failed },
        retryable: if running { None } else { retryable },
    }
}

/// Builds one child summary from the same observed activity and authoritative recovery evidence
/// for list and view reads. Active execution takes precedence over historical recovery state.
async fn observed_subagent_summary(
    lease: &dyn SessionLease,
    session_id: &SessionId,
    registration: &ChildConversation,
    running: bool,
    task_summary: Option<String>,
) -> SubagentSummary {
    let (failed, retryable) = if running {
        (None, None)
    } else {
        let inspection = crate::recovery::inspect_recovery_from_lease(
            lease,
            session_id,
            &registration.child_agent_id,
        )
        .await;
        (inspection.failed, inspection.retryable)
    };
    subagent_summary(registration, running, task_summary, failed, retryable)
}

async fn load_replay_recovery(
    lease: &dyn SessionLease,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Option<AgentRecovery> {
    let record = lease.load_agent_recovery(agent_id).await.ok().flatten()?;
    record.validate_for(session_id, agent_id).ok()?;
    Some(record)
}

fn validated_root_retries(
    session_id: &SessionId,
    root_agent_id: &AgentId,
    root_inputs: &HashMap<String, ReplayRootInput>,
    ambiguous_root_inputs: &HashSet<String>,
    record_owners: &mut HashMap<String, ReplayExecutionIdentity>,
    ambiguous_record_ids: &mut HashSet<String>,
    links: Vec<AgentRetryProvenance>,
) -> Vec<ReplayRootRetryCandidate> {
    let mut candidates: Vec<ReplayRootRetryCandidate> = Vec::new();
    let mut seen_attempt_ids = HashSet::new();
    let mut duplicate_attempt_ids = HashSet::new();
    for link in links {
        let anchor = &link.original_input_anchor;
        if !is_root_anchor(anchor, session_id, root_agent_id)
            || anchor.kind != TurnDisplayAnchorKind::ExecutionInput
            || ambiguous_root_inputs.contains(&anchor.record_id)
        {
            continue;
        }
        let Some(root_input) = root_inputs.get(&anchor.record_id) else {
            continue;
        };
        if &root_input.anchor != anchor {
            continue;
        }
        if record_owners.get(&anchor.record_id) != Some(&replay_execution_identity(anchor))
            || ambiguous_record_ids.contains(&anchor.record_id)
        {
            continue;
        }
        if link.parent_record_id.is_some() || link.parent_agent_id.is_some() {
            continue;
        }
        if link.attempt_record_id.is_empty()
            || link.attempt_turn_id.0.is_empty()
            || link.attempt_record_id == anchor.record_id
        {
            continue;
        }
        if root_inputs.contains_key(&link.attempt_record_id)
            || ambiguous_root_inputs.contains(&link.attempt_record_id)
        {
            mark_record_ambiguous(
                &link.attempt_record_id,
                record_owners,
                ambiguous_record_ids,
            );
            continue;
        }
        if !seen_attempt_ids.insert(link.attempt_record_id.clone()) {
            duplicate_attempt_ids.insert(link.attempt_record_id.clone());
            continue;
        }
        let identity = ReplayExecutionIdentity {
            session_id: session_id.clone(),
            agent_id: root_agent_id.clone(),
            turn_id: link.attempt_turn_id.clone(),
            record_id: link.attempt_record_id.clone(),
            root_record_id: link.attempt_record_id.clone(),
            parent_record_id: None,
            parent_agent_id: None,
        };
        candidates.push(ReplayRootRetryCandidate {
            entry: SessionReplayRootRetry {
                original_record_id: anchor.record_id.clone(),
                attempt_record_id: link.attempt_record_id.clone(),
                attempt_turn_id: link.attempt_turn_id.clone(),
            },
            identity,
        });
    }

    if !duplicate_attempt_ids.is_empty() {
        candidates.retain(|candidate| {
            !duplicate_attempt_ids.contains(&candidate.entry.attempt_record_id)
        });
        for attempt_id in &duplicate_attempt_ids {
            mark_record_ambiguous(attempt_id, record_owners, ambiguous_record_ids);
        }
    }
    let mut accepted = Vec::new();
    for candidate in candidates {
        if ambiguous_record_ids.contains(&candidate.entry.attempt_record_id)
            || ambiguous_record_ids.contains(&candidate.entry.original_record_id)
        {
            continue;
        }
        let Some(root_input) = root_inputs.get(&candidate.entry.original_record_id) else {
            continue;
        };
        if record_owners.get(&candidate.entry.original_record_id)
            != Some(&replay_execution_identity(&root_input.anchor))
        {
            continue;
        }
        note_record_owner_identity(
            &candidate.entry.attempt_record_id,
            candidate.identity.clone(),
            record_owners,
            ambiguous_record_ids,
        );
        if ambiguous_record_ids.contains(&candidate.entry.attempt_record_id) {
            continue;
        }
        accepted.push(candidate);
    }
    accepted
}

fn build_replay_root_state(
    session_id: &SessionId,
    root_agent_id: &AgentId,
    root_inputs: &HashMap<String, ReplayRootInput>,
    record_owners: &HashMap<String, ReplayExecutionIdentity>,
    ambiguous_record_ids: &HashSet<String>,
    candidates: &[ReplayRootRetryCandidate],
) -> (Vec<SessionReplayRootRetry>, HashMap<String, ReplayRootExecution>) {
    let mut root_retries = Vec::new();
    for candidate in candidates {
        let entry = &candidate.entry;
        if ambiguous_record_ids.contains(&entry.original_record_id)
            || ambiguous_record_ids.contains(&entry.attempt_record_id)
        {
            continue;
        }
        let Some(root_input) = root_inputs.get(&entry.original_record_id) else {
            continue;
        };
        if record_owners.get(&entry.original_record_id)
            != Some(&replay_execution_identity(&root_input.anchor))
        {
            continue;
        }
        let attempt_owner_ok = record_owners.get(&entry.attempt_record_id).is_some_and(|owner| {
            owner.session_id == *session_id
                && owner.agent_id == *root_agent_id
                && owner.turn_id == entry.attempt_turn_id
                && owner.record_id == entry.attempt_record_id
                && owner.root_record_id == entry.attempt_record_id
                && owner.parent_record_id.is_none()
                && owner.parent_agent_id.is_none()
        });
        if !attempt_owner_ok {
            continue;
        }
        root_retries.push(entry.clone());
    }

    let mut root_executions = HashMap::new();
    for (record_id, input) in root_inputs {
        if ambiguous_record_ids.contains(record_id)
            || record_owners.get(record_id)
                != Some(&replay_execution_identity(&input.anchor))
        {
            continue;
        }
        root_executions.insert(
            record_id.clone(),
            ReplayRootExecution {
                original_record_id: record_id.clone(),
                root_input_order: input.order,
                attempt_order: 0,
                turn_id: input.anchor.turn_id.clone(),
            },
        );
    }
    for (index, entry) in root_retries.iter().enumerate() {
        let Some(input) = root_inputs.get(&entry.original_record_id) else {
            continue;
        };
        root_executions.entry(entry.attempt_record_id.clone()).or_insert(
            ReplayRootExecution {
                original_record_id: entry.original_record_id.clone(),
                root_input_order: input.order,
                attempt_order: index + 1,
                turn_id: entry.attempt_turn_id.clone(),
            },
        );
    }
    (root_retries, root_executions)
}

#[derive(Clone, Debug)]
enum ReplayParentRef {
    Root(String),
    Child(ReplayExecutionKey),
}

struct ReplayNodePlan {
    turn_id: TurnId,
    declared_root_id: Option<String>,
    original_input_key: Option<ReplayExecutionKey>,
    parent: ReplayParentRef,
}

#[derive(Clone)]
struct ReplayAuthInfo {
    turn_id: TurnId,
    root_record_id: String,
    root_input_order: usize,
    root_attempt_order: usize,
}

struct ReplayAuthContext<'a> {
    session_id: &'a SessionId,
    root_agent_id: &'a AgentId,
    root_inputs: &'a HashMap<String, ReplayRootInput>,
    root_executions: &'a HashMap<String, ReplayRootExecution>,
    registrations: &'a HashMap<AgentId, ChildConversation>,
    registration_cache: &'a HashMap<AgentId, bool>,
    record_owners: &'a HashMap<String, ReplayExecutionIdentity>,
    ambiguous_record_ids: &'a HashSet<String>,
    child_inputs: &'a HashMap<ReplayExecutionKey, TurnDisplayAnchor>,
    ambiguous_child_inputs: &'a HashSet<ReplayExecutionKey>,
    child_retry_links: &'a HashMap<ReplayExecutionKey, AgentRetryProvenance>,
    ambiguous_child_links: &'a HashSet<ReplayExecutionKey>,
}

#[derive(Clone)]
enum ReplayDep {
    Root(String),
    Original(ReplayExecutionKey),
    Parent(ReplayExecutionKey),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplayDepKind {
    Original,
    Parent,
}

struct ReplayResolveFrame {
    key: ReplayExecutionKey,
    plan: ReplayNodePlan,
    deps: Vec<ReplayDep>,
    next_dep: usize,
    awaiting: Option<ReplayDepKind>,
    original_ok: bool,
    parent_info: Option<ReplayAuthInfo>,
}

enum ReplayFrameStep {
    Continue,
    Fail,
    Push {
        key: ReplayExecutionKey,
        plan: ReplayNodePlan,
    },
    Finalized(Option<ReplayAuthInfo>),
}

fn replay_node_plan(
    key: &ReplayExecutionKey,
    ctx: &ReplayAuthContext<'_>,
) -> Result<ReplayNodePlan, ()> {
    if ctx.ambiguous_record_ids.contains(&key.record_id)
        || ctx.ambiguous_child_inputs.contains(key)
        || ctx.ambiguous_child_links.contains(key)
    {
        return Err(());
    }
    if ctx.registration_cache.get(&key.agent_id) != Some(&true) {
        return Err(());
    }
    let Some(registration) = ctx.registrations.get(&key.agent_id) else {
        return Err(());
    };
    match (
        ctx.child_inputs.get(key),
        ctx.child_retry_links.get(key),
    ) {
        (Some(anchor), None) => {
            if !is_child_execution_input(anchor, registration, ctx.session_id) {
                return Err(());
            }
            if ctx.record_owners.get(&anchor.record_id)
                != Some(&replay_execution_identity(anchor))
            {
                return Err(());
            }
            let parent_agent_id = anchor.parent_agent_id.clone().ok_or(())?;
            let parent_record_id = anchor.parent_record_id.clone().ok_or(())?;
            let parent = if &parent_agent_id == ctx.root_agent_id {
                ReplayParentRef::Root(parent_record_id)
            } else {
                if parent_agent_id == key.agent_id {
                    return Err(());
                }
                ReplayParentRef::Child(ReplayExecutionKey {
                    agent_id: parent_agent_id,
                    record_id: parent_record_id,
                })
            };
            Ok(ReplayNodePlan {
                turn_id: anchor.turn_id.clone(),
                declared_root_id: Some(anchor.root_record_id.clone()),
                original_input_key: None,
                parent,
            })
        }
        (None, Some(link)) => {
            let original_anchor = &link.original_input_anchor;
            if !is_child_execution_input(original_anchor, registration, ctx.session_id) {
                return Err(());
            }
            if link.parent_agent_id.as_ref() != Some(&registration.parent_agent_id) {
                return Err(());
            }
            let parent_agent_id = link.parent_agent_id.clone().ok_or(())?;
            let parent_record_id = link
                .parent_record_id
                .clone()
                .filter(|record_id| !record_id.is_empty())
                .ok_or(())?;
            let original_key = ReplayExecutionKey {
                agent_id: key.agent_id.clone(),
                record_id: original_anchor.record_id.clone(),
            };
            if original_key == *key
                || ctx.ambiguous_child_inputs.contains(&original_key)
                || ctx.ambiguous_child_links.contains(&original_key)
                || ctx.child_retry_links.contains_key(&original_key)
                || ctx.child_inputs.get(&original_key) != Some(original_anchor)
            {
                return Err(());
            }
            if ctx.record_owners.get(&original_anchor.record_id)
                != Some(&replay_execution_identity(original_anchor))
            {
                return Err(());
            }
            if let Some(owner) = ctx.record_owners.get(&key.record_id) {
                if owner.session_id != *ctx.session_id
                    || owner.agent_id != key.agent_id
                    || owner.turn_id != link.attempt_turn_id
                    || owner.record_id != key.record_id
                    || owner.parent_record_id != link.parent_record_id
                    || owner.parent_agent_id != link.parent_agent_id
                {
                    return Err(());
                }
            }
            let parent = if &parent_agent_id == ctx.root_agent_id {
                ReplayParentRef::Root(parent_record_id)
            } else {
                if parent_agent_id == key.agent_id {
                    return Err(());
                }
                ReplayParentRef::Child(ReplayExecutionKey {
                    agent_id: parent_agent_id,
                    record_id: parent_record_id,
                })
            };
            Ok(ReplayNodePlan {
                turn_id: link.attempt_turn_id.clone(),
                declared_root_id: None,
                original_input_key: Some(original_key),
                parent,
            })
        }
        _ => Err(()),
    }
}

fn replay_plan_deps(plan: &ReplayNodePlan) -> Vec<ReplayDep> {
    let mut deps = Vec::with_capacity(2);
    if let Some(key) = &plan.original_input_key {
        deps.push(ReplayDep::Original(key.clone()));
    }
    deps.push(match &plan.parent {
        ReplayParentRef::Root(record_id) => ReplayDep::Root(record_id.clone()),
        ReplayParentRef::Child(key) => ReplayDep::Parent(key.clone()),
    });
    deps
}

fn replay_root_auth(record_id: &str, ctx: &ReplayAuthContext<'_>) -> Option<ReplayAuthInfo> {
    if ctx.ambiguous_record_ids.contains(record_id) {
        return None;
    }
    let entry = ctx.root_executions.get(record_id)?;
    let expected = ReplayExecutionIdentity {
        session_id: ctx.session_id.clone(),
        agent_id: ctx.root_agent_id.clone(),
        turn_id: entry.turn_id.clone(),
        record_id: record_id.to_string(),
        root_record_id: record_id.to_string(),
        parent_record_id: None,
        parent_agent_id: None,
    };
    if ctx.record_owners.get(record_id) != Some(&expected) {
        return None;
    }
    if ctx.ambiguous_record_ids.contains(&entry.original_record_id) {
        return None;
    }
    let root_input = ctx.root_inputs.get(&entry.original_record_id)?;
    if ctx.record_owners.get(&entry.original_record_id)
        != Some(&replay_execution_identity(&root_input.anchor))
    {
        return None;
    }
    Some(ReplayAuthInfo {
        turn_id: entry.turn_id.clone(),
        root_record_id: record_id.to_string(),
        root_input_order: entry.root_input_order,
        root_attempt_order: entry.attempt_order,
    })
}

fn finalize_replay_frame(
    frame: &ReplayResolveFrame,
    ctx: &ReplayAuthContext<'_>,
) -> Option<ReplayAuthInfo> {
    let parent = frame.parent_info.as_ref()?;
    if let Some(declared_root_id) = frame.plan.declared_root_id.as_ref() {
        if declared_root_id != &parent.root_record_id {
            return None;
        }
    } else {
        if !frame.original_ok {
            return None;
        }
        if let Some(owner) = ctx.record_owners.get(&frame.key.record_id) {
            if owner.root_record_id != parent.root_record_id {
                return None;
            }
        }
    }
    Some(ReplayAuthInfo {
        turn_id: frame.plan.turn_id.clone(),
        root_record_id: parent.root_record_id.clone(),
        root_input_order: parent.root_input_order,
        root_attempt_order: parent.root_attempt_order,
    })
}

fn resolve_replay_execution(
    start: &ReplayExecutionKey,
    ctx: &ReplayAuthContext<'_>,
    cache: &mut HashMap<ReplayExecutionKey, Option<ReplayAuthInfo>>,
) -> Option<ReplayAuthInfo> {
    if let Some(cached) = cache.get(start) {
        return cached.clone();
    }
    let plan = match replay_node_plan(start, ctx) {
        Ok(plan) => plan,
        Err(()) => {
            cache.insert(start.clone(), None);
            return None;
        }
    };
    let mut stack = vec![ReplayResolveFrame {
        key: start.clone(),
        deps: replay_plan_deps(&plan),
        plan,
        next_dep: 0,
        awaiting: None,
        original_ok: false,
        parent_info: None,
    }];
    let mut visiting = HashSet::new();
    visiting.insert(start.clone());
    let mut resolved: Option<ReplayAuthInfo> = None;
    let mut has_resolved = false;

    loop {
        if has_resolved {
            has_resolved = false;
            let frame = stack.last_mut().expect("replay resolver stack is non-empty");
            let kind = frame.awaiting.take().expect("awaiting dependency kind");
            let ok = resolved.is_some();
            if kind == ReplayDepKind::Parent {
                frame.parent_info = resolved.take();
            } else if ok {
                frame.original_ok = true;
                resolved = None;
            }
            if !ok {
                let key = frame.key.clone();
                stack.pop();
                visiting.remove(&key);
                cache.insert(key, None);
                if stack.is_empty() {
                    return None;
                }
                has_resolved = true;
                resolved = None;
                continue;
            }
        }

        let step = {
            let frame = stack.last_mut().expect("replay resolver stack is non-empty");
            if frame.next_dep < frame.deps.len() {
                let dep = frame.deps[frame.next_dep].clone();
                frame.next_dep += 1;
                match dep {
                    ReplayDep::Root(record_id) => match replay_root_auth(&record_id, ctx) {
                        Some(info) => {
                            frame.parent_info = Some(info);
                            ReplayFrameStep::Continue
                        }
                        None => ReplayFrameStep::Fail,
                    },
                    ReplayDep::Original(key) => {
                        let is_direct = ctx.child_inputs.contains_key(&key)
                            && !ctx.child_retry_links.contains_key(&key)
                            && !ctx.ambiguous_child_links.contains(&key);
                        if !is_direct || visiting.contains(&key) {
                            ReplayFrameStep::Fail
                        } else if let Some(cached) = cache.get(&key).cloned() {
                            if cached.is_some() {
                                frame.original_ok = true;
                                ReplayFrameStep::Continue
                            } else {
                                ReplayFrameStep::Fail
                            }
                        } else {
                            match replay_node_plan(&key, ctx) {
                                Err(()) => {
                                    cache.insert(key, None);
                                    ReplayFrameStep::Fail
                                }
                                Ok(plan) => {
                                    frame.awaiting = Some(ReplayDepKind::Original);
                                    ReplayFrameStep::Push { key, plan }
                                }
                            }
                        }
                    }
                    ReplayDep::Parent(key) => {
                        if visiting.contains(&key) {
                            ReplayFrameStep::Fail
                        } else if let Some(cached) = cache.get(&key).cloned() {
                            match cached {
                                Some(info) => {
                                    frame.parent_info = Some(info);
                                    ReplayFrameStep::Continue
                                }
                                None => ReplayFrameStep::Fail,
                            }
                        } else {
                            match replay_node_plan(&key, ctx) {
                                Err(()) => {
                                    cache.insert(key, None);
                                    ReplayFrameStep::Fail
                                }
                                Ok(plan) => {
                                    frame.awaiting = Some(ReplayDepKind::Parent);
                                    ReplayFrameStep::Push { key, plan }
                                }
                            }
                        }
                    }
                }
            } else {
                ReplayFrameStep::Finalized(finalize_replay_frame(frame, ctx))
            }
        };

        match step {
            ReplayFrameStep::Continue => {}
            ReplayFrameStep::Fail => {
                let key = stack.pop().expect("frame").key;
                visiting.remove(&key);
                cache.insert(key, None);
                if stack.is_empty() {
                    return None;
                }
                has_resolved = true;
                resolved = None;
            }
            ReplayFrameStep::Push { key, plan } => {
                let deps = replay_plan_deps(&plan);
                visiting.insert(key.clone());
                stack.push(ReplayResolveFrame {
                    key,
                    plan,
                    deps,
                    next_dep: 0,
                    awaiting: None,
                    original_ok: false,
                    parent_info: None,
                });
            }
            ReplayFrameStep::Finalized(result) => {
                let key = stack.pop().expect("frame").key;
                visiting.remove(&key);
                cache.insert(key, result.clone());
                if stack.is_empty() {
                    return result;
                }
                resolved = result;
                has_resolved = true;
            }
        }
    }
}

async fn build_session_replay(
    lease: &dyn SessionLease,
    session_id: &SessionId,
    max_child_replies: usize,
) -> CoreResult<SessionReplay> {
    let root_agent_id = root_agent_id(session_id);
    let root_messages = lease.load_messages(&root_agent_id).await?;

    let mut root_inputs = HashMap::new();
    let mut ambiguous_root_inputs = HashSet::new();
    let mut record_owners = HashMap::new();
    let mut ambiguous_record_ids = HashSet::new();
    for (order, message) in root_messages.iter().enumerate() {
        let Some(anchor) = message_turn_display_anchor(message) else {
            continue;
        };
        if !is_root_anchor(&anchor, session_id, &root_agent_id) {
            continue;
        }
        note_record_owner(&anchor, &mut record_owners, &mut ambiguous_record_ids);
        if anchor.kind != TurnDisplayAnchorKind::ExecutionInput {
            continue;
        }
        let record_id = anchor.record_id.clone();
        if ambiguous_root_inputs.contains(&record_id) {
            continue;
        }
        if root_inputs.contains_key(&record_id) {
            root_inputs.remove(&record_id);
            ambiguous_root_inputs.insert(record_id);
        } else {
            root_inputs.insert(record_id, ReplayRootInput { order, anchor });
        }
    }

    let root_links = match load_replay_recovery(lease, session_id, &root_agent_id).await {
        Some(record)
            if record.launch_kind == AgentLaunchKind::Root
                && record.parent_agent_id.is_none()
                && record.depth == 0 =>
        {
            crate::recovery::verified_retry_links(&record).unwrap_or_default()
        }
        _ => Vec::new(),
    };
    let root_retry_candidates = validated_root_retries(
        session_id,
        &root_agent_id,
        &root_inputs,
        &ambiguous_root_inputs,
        &mut record_owners,
        &mut ambiguous_record_ids,
        root_links,
    );
    let (root_retries, _) = build_replay_root_state(
        session_id,
        &root_agent_id,
        &root_inputs,
        &record_owners,
        &ambiguous_record_ids,
        &root_retry_candidates,
    );
    if max_child_replies == 0 || root_inputs.is_empty() {
        return Ok(SessionReplay {
            root_messages,
            child_replies: Vec::new(),
            root_retries,
            tool_results: BTreeMap::new(),
        });
    }

    let registrations = match lease.list_child_conversations().await {
        Ok(Some(registrations)) => registrations,
        Ok(None) | Err(_) => {
            return Ok(SessionReplay {
                root_messages,
                child_replies: Vec::new(),
                root_retries,
                tool_results: BTreeMap::new(),
            });
        }
    };
    let mut registration_by_child = HashMap::new();
    let mut ambiguous_registrations = HashSet::new();
    for registration in registrations {
        let child_agent_id = registration.child_agent_id.clone();
        if child_agent_id == root_agent_id || ambiguous_registrations.contains(&child_agent_id) {
            continue;
        }
        if registration_by_child.contains_key(&child_agent_id) {
            registration_by_child.remove(&child_agent_id);
            ambiguous_registrations.insert(child_agent_id);
        } else {
            registration_by_child.insert(child_agent_id, registration);
        }
    }

    let mut registration_cache = HashMap::with_capacity(registration_by_child.len());
    for child_agent_id in registration_by_child.keys() {
        registration_reaches_root(
            child_agent_id,
            &root_agent_id,
            &registration_by_child,
            &ambiguous_registrations,
            &mut registration_cache,
        );
    }

    let mut child_inputs = HashMap::new();
    let mut ambiguous_child_inputs = HashSet::new();
    let mut seen_final_keys = HashSet::new();
    let mut ambiguous_final_keys = HashSet::new();
    let mut seen_indexed_final_keys: HashSet<(ReplayExecutionKey, u32)> = HashSet::new();
    let mut ambiguous_indexed_final_keys: HashSet<(ReplayExecutionKey, u32)> = HashSet::new();
    let mut finals = Vec::new();
    let mut pending_child_links: Vec<(ReplayExecutionKey, AgentRetryProvenance)> = Vec::new();
    for registration in registration_by_child.values() {
        let messages = match lease.load_messages(&registration.child_agent_id).await {
            Ok(messages) => messages,
            Err(_) => continue,
        };
        for mut message in messages {
            let Some(anchor) = message_turn_display_anchor(&message) else {
                continue;
            };
            if is_child_anchor_for_owner(
                &anchor,
                session_id,
                &registration.child_agent_id,
            ) {
                note_record_owner(&anchor, &mut record_owners, &mut ambiguous_record_ids);
            }
            if is_child_execution_input(&anchor, registration, session_id) {
                let key = ReplayExecutionKey {
                    agent_id: anchor.agent_id.clone(),
                    record_id: anchor.record_id.clone(),
                };
                if ambiguous_child_inputs.contains(&key) {
                    continue;
                }
                if child_inputs.contains_key(&key) {
                    child_inputs.remove(&key);
                    ambiguous_child_inputs.insert(key);
                } else {
                    child_inputs.insert(key, anchor);
                }
            } else if is_child_final_reply(&anchor, registration, session_id) {
                let key = ReplayExecutionKey {
                    agent_id: anchor.agent_id.clone(),
                    record_id: anchor.record_id.clone(),
                };
                if let Some(interval_index) = anchor.interval_index {
                    let indexed_key = (key, interval_index);
                    if !seen_indexed_final_keys.insert(indexed_key.clone()) {
                        ambiguous_indexed_final_keys.insert(indexed_key);
                    }
                } else if !seen_final_keys.insert(key.clone()) {
                    ambiguous_final_keys.insert(key);
                }
                let Some(ordinal) = anchor.root_reply_ordinal else {
                    continue;
                };
                finals.push(ReplayCandidate {
                    root_order: 0,
                    attempt_order: 0,
                    ordinal,
                    anchor,
                    content: std::mem::take(&mut message.content),
                });
            }
        }

        let Some(record) =
            load_replay_recovery(lease, session_id, &registration.child_agent_id).await
        else {
            continue;
        };
        if record.launch_kind == AgentLaunchKind::Root
            || record.parent_agent_id.as_ref() != Some(&registration.parent_agent_id)
        {
            continue;
        }
        let Ok(links) = crate::recovery::verified_retry_links(&record) else {
            continue;
        };
        for link in links {
            let original_anchor = &link.original_input_anchor;
            if !is_child_execution_input(original_anchor, registration, session_id)
                || link.parent_agent_id.as_ref() != Some(&registration.parent_agent_id)
                || !link
                    .parent_record_id
                    .as_ref()
                    .is_some_and(|record_id| !record_id.is_empty())
                || link.attempt_record_id.is_empty()
                || link.attempt_turn_id.0.is_empty()
                || link.attempt_record_id == original_anchor.record_id
            {
                continue;
            }
            let original_key = ReplayExecutionKey {
                agent_id: registration.child_agent_id.clone(),
                record_id: original_anchor.record_id.clone(),
            };
            if ambiguous_child_inputs.contains(&original_key)
                || child_inputs.get(&original_key) != Some(original_anchor)
            {
                continue;
            }
            if record_owners.get(&original_anchor.record_id)
                != Some(&replay_execution_identity(original_anchor))
            {
                continue;
            }
            let attempt_key = ReplayExecutionKey {
                agent_id: registration.child_agent_id.clone(),
                record_id: link.attempt_record_id.clone(),
            };
            pending_child_links.push((attempt_key, link));
        }
    }

    let mut child_retry_links: HashMap<ReplayExecutionKey, AgentRetryProvenance> = HashMap::new();
    let mut ambiguous_child_links: HashSet<ReplayExecutionKey> = HashSet::new();
    let mut links_by_record: HashMap<String, Vec<(ReplayExecutionKey, AgentRetryProvenance)>> =
        HashMap::new();
    for (key, link) in pending_child_links {
        if child_inputs.contains_key(&key) || ambiguous_child_inputs.contains(&key) {
            child_inputs.remove(&key);
            ambiguous_child_inputs.insert(key.clone());
            ambiguous_child_links.insert(key.clone());
            mark_record_ambiguous(&key.record_id, &mut record_owners, &mut ambiguous_record_ids);
            continue;
        }
        if ambiguous_record_ids.contains(&key.record_id) {
            ambiguous_child_links.insert(key);
            continue;
        }
        links_by_record
            .entry(key.record_id.clone())
            .or_default()
            .push((key, link));
    }
    for (record_id, mut entries) in links_by_record {
        if entries.len() != 1 {
            mark_record_ambiguous(&record_id, &mut record_owners, &mut ambiguous_record_ids);
            for (key, _) in entries {
                ambiguous_child_links.insert(key);
            }
            continue;
        }
        let (key, link) = entries.pop().expect("single retry link entry");
        if ambiguous_record_ids.contains(&record_id) {
            ambiguous_child_links.insert(key);
            continue;
        }
        if let Some(owner) = record_owners.get(&record_id) {
            if owner.session_id != *session_id
                || owner.agent_id != key.agent_id
                || owner.turn_id != link.attempt_turn_id
                || owner.record_id != record_id
                || owner.parent_record_id != link.parent_record_id
                || owner.parent_agent_id != link.parent_agent_id
            {
                mark_record_ambiguous(&record_id, &mut record_owners, &mut ambiguous_record_ids);
                ambiguous_child_links.insert(key);
                continue;
            }
        }
        child_retry_links.insert(key, link);
    }

    let (root_retries, root_executions) = build_replay_root_state(
        session_id,
        &root_agent_id,
        &root_inputs,
        &record_owners,
        &ambiguous_record_ids,
        &root_retry_candidates,
    );
    let auth_ctx = ReplayAuthContext {
        session_id,
        root_agent_id: &root_agent_id,
        root_inputs: &root_inputs,
        root_executions: &root_executions,
        registrations: &registration_by_child,
        registration_cache: &registration_cache,
        record_owners: &record_owners,
        ambiguous_record_ids: &ambiguous_record_ids,
        child_inputs: &child_inputs,
        ambiguous_child_inputs: &ambiguous_child_inputs,
        child_retry_links: &child_retry_links,
        ambiguous_child_links: &ambiguous_child_links,
    };

    let mut execution_cache = HashMap::new();
    let mut eligible = Vec::new();
    for mut candidate in finals {
        let key = ReplayExecutionKey {
            agent_id: candidate.anchor.agent_id.clone(),
            record_id: candidate.anchor.record_id.clone(),
        };
        let ambiguous_indexed = candidate.anchor.interval_index.is_some_and(|interval_index| {
            ambiguous_indexed_final_keys.contains(&(key.clone(), interval_index))
        });
        if ambiguous_final_keys.contains(&key)
            || ambiguous_indexed
            || ambiguous_child_inputs.contains(&key)
            || ambiguous_child_links.contains(&key)
            || ambiguous_record_ids.contains(&candidate.anchor.record_id)
            || record_owners.get(&candidate.anchor.record_id)
                != Some(&replay_execution_identity(&candidate.anchor))
        {
            continue;
        }
        let direct_input = child_inputs.get(&key);
        let retry_link = child_retry_links.get(&key);
        if direct_input.is_some() == retry_link.is_some() {
            continue;
        }
        if let Some(link) = retry_link {
            if candidate.anchor.turn_id != link.attempt_turn_id
                || candidate.anchor.parent_record_id != link.parent_record_id
                || candidate.anchor.parent_agent_id != link.parent_agent_id
            {
                continue;
            }
        }
        let Some(auth) = resolve_replay_execution(&key, &auth_ctx, &mut execution_cache) else {
            continue;
        };
        if candidate.anchor.root_record_id != auth.root_record_id {
            continue;
        }
        if let Some(input_anchor) = direct_input {
            if !same_execution_identity(input_anchor, &candidate.anchor) {
                continue;
            }
        } else if candidate.anchor.turn_id != auth.turn_id {
            continue;
        }
        candidate.root_order = auth.root_input_order;
        candidate.attempt_order = auth.root_attempt_order;
        eligible.push(candidate);
    }

    let mut seen_ordinals = HashSet::new();
    let mut ambiguous_ordinals = HashSet::new();
    for candidate in &eligible {
        let key = (candidate.anchor.root_record_id.clone(), candidate.ordinal);
        if !seen_ordinals.insert(key.clone()) {
            ambiguous_ordinals.insert(key);
        }
    }
    eligible.retain(|candidate| {
        !ambiguous_ordinals.contains(&(
            candidate.anchor.root_record_id.clone(),
            candidate.ordinal,
        ))
    });

    let mut newest =
        std::collections::BinaryHeap::with_capacity(max_child_replies.saturating_add(1));
    for (index, candidate) in eligible.iter().enumerate() {
        newest.push(std::cmp::Reverse((
            candidate.root_order,
            candidate.attempt_order,
            candidate.ordinal,
            index,
        )));
        if newest.len() > max_child_replies {
            newest.pop();
        }
    }
    let mut selected: Vec<_> = newest
        .into_iter()
        .map(|std::cmp::Reverse(rank)| rank)
        .collect();
    selected.sort_by_key(|(root_order, attempt_order, ordinal, _)| {
        (*root_order, *attempt_order, *ordinal)
    });

    let mut eligible: Vec<_> = eligible.into_iter().map(Some).collect();
    let child_replies = selected
        .into_iter()
        .filter_map(|(_, _, _, index)| eligible[index].take())
        .map(|candidate| SessionReplayChildReply {
            content: candidate.content,
            anchor: candidate.anchor,
        })
        .collect();

    Ok(SessionReplay {
        root_messages,
        child_replies,
        root_retries,
        tool_results: BTreeMap::new(),
    })
}


/// Accepts exactly one journal row for the requested exact record identity; duplicate or
/// mismatched rows are rejected rather than selected arbitrarily.
fn exact_journal_turn_status(
    views: Option<Vec<TurnMetricsView>>,
    record_id: &str,
) -> Option<TurnMetricsView> {
    let views = views?;
    let mut views = views.into_iter();
    let first = views.next()?;
    if first.record.record_id != record_id || views.next().is_some() {
        return None;
    }
    Some(first)
}

#[derive(Debug)]
struct SessionDirectoryError {
    path: PathBuf,
    source: std::io::Error,
}

impl std::fmt::Display for SessionDirectoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "session directory '{}' cannot be accessed: {}",
            self.path.display(),
            self.source
        )
    }
}

impl std::error::Error for SessionDirectoryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

pub(crate) fn process_home_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";

    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

pub(crate) fn canonical_session_directory(directory: Option<PathBuf>) -> CoreResult<PathBuf> {
    let home = process_home_dir();
    let expanded = match directory {
        Some(path) => Some(rcode_protocol::expand_tilde(&path, home.as_deref())?),
        None => None,
    };
    let path = match expanded {
        Some(path) if path.is_absolute() => path,
        Some(path) => std::env::current_dir()?.join(path),
        None => std::env::current_dir()?,
    };
    let canonical = std::fs::canonicalize(&path).map_err(|error| {
        let kind = error.kind();
        CoreError::Io(std::io::Error::new(
            kind,
            SessionDirectoryError {
                path: path.clone(),
                source: error,
            },
        ))
    })?;
    if !canonical.is_dir() {
        return Err(CoreError::Config(format!(
            "session directory '{}' is not a directory",
            canonical.display()
        )));
    }
    if canonical.to_str().is_none() {
        return Err(CoreError::Config(format!(
            "session directory '{}' must be representable as UTF-8",
            canonical.display()
        )));
    }
    Ok(canonical)
}

#[async_trait]
impl SessionController for RuntimeCore {
    fn available_main_roles(&self) -> Vec<AgentRoleInfo> {
        self.main_roles_snapshot()
    }

    fn available_all_roles(&self) -> Vec<AgentRoleInfo> {
        if self.is_shutting_down() || !self.root.config_store().is_startup_frozen() {
            return Vec::new();
        }
        let snapshot = self.root.config();
        self.read_config_snapshot(&snapshot)
            .map(|config| config.all_roles())
            .unwrap_or_default()
    }

    fn available_model_presets(&self) -> Vec<(String, String)> {
        if self.is_shutting_down() || !self.root.config_store().is_startup_frozen() {
            return Vec::new();
        }
        let snapshot = self.root.config();
        self.read_config_snapshot(&snapshot)
            .map(|config| config.model_preset_summaries())
            .unwrap_or_default()
    }

    fn live_status_paths(&self, session_id: &SessionId) -> Option<StatusPaths> {
        let handle = lock_or_recover(&self.sessions)
            .get(session_id)
            .cloned()?;
        let directory = lock_or_recover(&handle.meta).directory.clone();
        let policy = handle
            .scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .ok()
            .flatten();
        let (workspace_root, base_directory) = match policy {
            Some(policy) => (Some(policy.workspace_root), policy.base_directory),
            None => (None, None),
        };
        Some(StatusPaths {
            scope_id: handle.scope.id(),
            directory,
            workspace_root,
            base_directory,
        })
    }

    async fn send_agent_mailbox_message(
        &self,
        message: AgentMailboxMessage,
    ) -> CoreResult<rcode_protocol::MailboxPushOutcome> {
        RuntimeCore::send_agent_mailbox_message(self, message).await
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
        let _admission = self.admit_lifecycle()?;
        let operation_id = operation.operation_id().clone();
        let session_id = SessionId::new(format!("session-{}", Uuid::new_v4()));
        match self
            .create_session_inner(
                session_id.clone(),
                title,
                tags,
                metadata,
                directory,
                role,
                Some(operation_id.clone()),
            )
            .await
        {
            Ok((handle, workspace_trust_summary)) => {
                if let Some(slot) = crate::commands::command_scope_slot(&operation_id) {
                    let _ = slot.set(handle.scope.clone());
                }
                let meta = handle.meta();
                self.finish_session_operation(
                    operation,
                    SessionOperationAction::Create,
                    Some(session_id.clone()),
                    Some(session_id),
                    &handle.scope,
                    Ok(SessionCreateResult {
                        meta,
                        workspace_trust_summary,
                    }),
                    ActivityStatus::Succeeded,
                )
                .await
            }
            Err(error) => {
                self.finish_session_operation(
                    operation,
                    SessionOperationAction::Create,
                    Some(session_id),
                    None,
                    &self.root,
                    Err(error),
                    ActivityStatus::Succeeded,
                )
                .await
            }
        }
    }

    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let _admission = self.admit_lifecycle()?;
        match self.attach_session_inner(session_id).await {
            Ok((handle, attached)) => {
                let meta = handle.meta();
                self.finish_operation(
                    operation,
                    "session.attach",
                    Some(session_id.clone()),
                    &handle.scope,
                    Ok(meta),
                    if attached {
                        ActivityStatus::Succeeded
                    } else {
                        ActivityStatus::NoOp
                    },
                )
                .await
            }
            Err(error) => {
                self.finish_operation(
                    operation,
                    "session.attach",
                    Some(session_id.clone()),
                    &self.root,
                    Err(error),
                    ActivityStatus::Failed,
                )
                .await
            }
        }
    }

    /// Applies a key-level metadata patch to a live session and updates all runtime views of it.
    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let _admission = self.admit_lifecycle()?;
        let operation_id = operation.operation_id().clone();
        let mut owner_scope = lock_or_recover(&self.sessions)
            .get(session_id)
            .map(|handle| handle.scope.clone())
            .unwrap_or_else(|| self.root.clone());
        let mut changed = false;
        let mut session_guard = None;
        let result = async {
            session_guard = Some(self.lock_available_session(session_id).await?);
            let handle = lock_or_recover(&self.sessions)
                .get(session_id)
                .cloned()
                .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
            owner_scope = handle.scope.clone();
            let resets_model = matches!(
                metadata.get(session_metadata_keys::MODEL),
                Some(None)
            ) || matches!(
                metadata.get(session_metadata_keys::MODEL_FALLBACKS),
                Some(None)
            );
            if resets_model {
                let snapshot = self.session_current_snapshot(&handle);
                self.ensure_session_settings_initialized_locked(&handle, snapshot, &handle.scope)
                    .await?;
            }
            let previous = handle.meta();
            let (resolved, model_patch) =
                resolve_metadata_patch(self, &handle, &previous, metadata)?;
            let updated = if let Some(model_patch) = model_patch {
                handle.store.patch_session_metadata_and_model(session_id, resolved, model_patch).await?.meta
            } else {
                handle.store.update_session_metadata(session_id, resolved).await?
            };
            verify_role_selection_unchanged(&previous, &updated)?;
            changed = previous.metadata != updated.metadata;
            *lock_or_recover(&handle.meta) = updated.clone();
            handle.scope.set_local(&keys::SESSION_META, updated.clone());
            if changed {
                self.publish_logged(
                    &handle.scope,
                    &topics::SESSION_METADATA_UPDATED,
                    SessionMetadataUpdatedEvent {
                        meta: updated.clone(),
                        operation_id: Some(operation_id),
                    },
                )
                .await;
            }
            Ok(updated)
        }
        .await;
        let finished = self
            .finish_operation(
                operation,
                "session.update_metadata",
                Some(session_id.clone()),
                &owner_scope,
                result,
                if changed {
                    ActivityStatus::Succeeded
                } else {
                    ActivityStatus::NoOp
                },
            )
            .await;
        drop(session_guard);
        finished
    }


    /// Passive reads remain available after admission seals for drain and inspection.
    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut metas: Vec<SessionMeta> = lock_or_recover(&self.sessions)
            .values()
            .map(|handle| handle.meta())
            .collect();
        metas.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        Ok(metas)
    }
    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let _admission = self.admit_lifecycle()?;
        let store = self.resolve_store();
        store.list_sessions().await
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        let _admission = self.admit_lifecycle()?;
        let Some(handle) = live_session(self, session_id) else {
            return Ok(None);
        };
        let (raw_title, created_at_ms, primary_model) = {
            let meta = lock_or_recover(&handle.meta);
            (
                meta.title.clone(),
                meta.created_at_ms,
                meta.metadata
                    .get(session_metadata_keys::MODEL)
                    .and_then(|raw| ModelSpec::parse(raw).ok()),
            )
        };
        let title = raw_title.and_then(|title| {
            let sessions = lock_or_recover(&self.sessions);
            rcode_protocol::safe_status_title(&title, sessions.keys())
                .map(std::borrow::Cow::into_owned)
        });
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
            role: session_role(&handle),
            created_at_ms,
            busy,
            turn_active,
            primary_model,
            background_busy_count,
        }))
    }

    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        let runtime = self.this();
        let session_id = session_id.clone();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime
                .close_session_operation(operation, &session_id, reason)
                .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session close failed".to_string(),
        })?
    }

    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        let runtime = self.this();
        let scope_slot = crate::commands::command_scope_slot(operation.operation_id());
        let session_id = session_id.clone();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime
                .delete_session_operation(operation, &session_id, scope_slot)
                .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session deletion failed".to_string(),
        })?
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let _admission = self.admit_lifecycle()?;
        let operation_id = operation.operation_id().clone();
        let mut owner_scope = lock_or_recover(&self.sessions)
            .get(session_id)
            .map(|handle| handle.scope.clone())
            .unwrap_or_else(|| self.root.clone());
        let mut changed = false;
        let mut session_guard = None;
        let result = async {
            session_guard = Some(self.lock_available_session(session_id).await?);
            let handle = lock_or_recover(&self.sessions)
                .get(session_id)
                .cloned()
                .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
            owner_scope = handle.scope.clone();
            if let Some(slot) = crate::commands::command_scope_slot(&operation_id) {
                let _ = slot.set(handle.scope.clone());
            }
            if matches!(&patch.fallbacks, ModelFieldPatch::PrependReset(_))
                && !matches!(&patch.primary, ModelFieldPatch::Set(_)) {
                return Err(CoreError::Config("prepend reset requires an explicit primary model".to_string()));
            }
            let resets_model = matches!(&patch.primary, ModelFieldPatch::Clear)
                || matches!(&patch.fallbacks, ModelFieldPatch::Clear | ModelFieldPatch::PrependReset(_));
            if resets_model {
                let snapshot = self.session_current_snapshot(&handle);
                self.ensure_session_settings_initialized_locked(&handle, snapshot, &handle.scope)
                    .await?;
            }

            let current_meta = handle.meta();
            let resolved_patch = resolve_model_patch(self, &handle, &current_meta, patch)?;
            let outcome = handle
                .store
                .patch_session_model(session_id, resolved_patch)
                .await?;
            verify_role_selection_unchanged(&current_meta, &outcome.meta)?;
            changed = outcome.changed;
            *lock_or_recover(&handle.meta) = outcome.meta.clone();
            handle
                .scope
                .set_local(&keys::SESSION_META, outcome.meta.clone());
            if outcome.changed {
                self.publish_logged(
                    &handle.scope,
                    &topics::SESSION_METADATA_UPDATED,
                    SessionMetadataUpdatedEvent {
                        meta: outcome.meta.clone(),
                        operation_id: Some(operation_id),
                    },
                )
                .await;
            }
            Ok(outcome)
        }
        .await;
        let summary_session_id = result
            .as_ref()
            .ok()
            .map(|outcome| outcome.meta.session_id.clone());
        let finished = self
            .finish_session_operation(
                operation,
                SessionOperationAction::UpdateModel,
                Some(session_id.clone()),
                summary_session_id,
                &owner_scope,
                result,
                if changed {
                    ActivityStatus::Succeeded
                } else {
                    ActivityStatus::NoOp
                },
            )
            .await;
        drop(session_guard);
        finished
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        let _admission = self.admit_lifecycle()?;
        let mut owner_scope = lock_or_recover(&self.sessions)
            .get(session_id)
            .map(|handle| handle.scope.clone())
            .unwrap_or_else(|| self.root.clone());
        let mut accepted = false;
        let result = async {
            let handle = lock_or_recover(&self.sessions)
                .get(session_id)
                .cloned()
                .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
            owner_scope = handle.scope.clone();
            let active = lock_or_recover(&handle.active_turn);
            accepted = match active.as_ref() {
                Some(active) if turn_id.map_or(true, |wanted| wanted == &active.turn_id) => {
                    active.scope.cancel();
                    true
                }
                _ => false,
            };
            Ok(TurnCancelOutcome { accepted })
        }
        .await;
        self.finish_operation(
            operation,
            "turn.cancel",
            Some(session_id.clone()),
            &owner_scope,
            result,
            if accepted {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
        )
        .await
    }

    /// Lists live open injection targets for the exact live session; never attaches or creates.
    ///
    /// Spec: PROTO-API-06
    async fn list_injection_targets(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<InjectionTarget>> {
        let _admission = self.admit_lifecycle()?;
        let sessions = lock_or_recover(&self.sessions);
        let Some(handle) = sessions.get(session_id) else {
            return Ok(Vec::new());
        };
        if handle.scope.cancellation().is_cancelled() {
            return Ok(Vec::new());
        }
        Ok(handle.injection_targets())
    }

    /// Admits one injection entry and completes the outer operation without `operation.message`.
    ///
    /// Spec: PROTO-API-06, PROTO-API-12
    async fn enqueue_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        request: InjectionRequest,
    ) -> CoreResult<OperationResult<PendingInjection>> {
        let _admission = self.admit_lifecycle()?;
        let source_id = operation.source().to_string();
        let (owner_scope, result) = match self.ordinary_injection_enabled() {
            Ok(true) => self.with_live_injection_queue(target, |queue| {
                queue.enqueue(request, source_id)
            }),
            Ok(false) => (
                self.injection_owner_scope(target),
                Err(ordinary_injection_disabled_error()),
            ),
            Err(error) => (self.injection_owner_scope(target), Err(error)),
        };
        self.finish_operation(
            operation,
            "injection.enqueue",
            Some(target.session_id.clone()),
            &owner_scope,
            result,
            ActivityStatus::Succeeded,
        )
        .await
    }

    /// Atomically admits a nonempty batch in request order and completes the outer operation.
    ///
    /// Spec: PROTO-API-06, PROTO-API-12
    async fn enqueue_injections(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        requests: Vec<InjectionRequest>,
    ) -> CoreResult<OperationResult<Vec<PendingInjection>>> {
        let _admission = self.admit_lifecycle()?;
        let source_id = operation.source().to_string();
        let (owner_scope, result) = match self.ordinary_injection_enabled() {
            Ok(true) => self.with_live_injection_queue(target, |queue| {
                queue.enqueue_batch(requests, source_id)
            }),
            Ok(false) => (
                self.injection_owner_scope(target),
                Err(ordinary_injection_disabled_error()),
            ),
            Err(error) => (self.injection_owner_scope(target), Err(error)),
        };
        self.finish_operation(
            operation,
            "injection.enqueue_batch",
            Some(target.session_id.clone()),
            &owner_scope,
            result,
            ActivityStatus::Succeeded,
        )
        .await
    }

    /// Lists pending entries for the exact target in delivery order.
    ///
    /// Spec: PROTO-API-06
    async fn list_injections(
        &self,
        target: &InjectionTarget,
    ) -> CoreResult<Vec<PendingInjection>> {
        let _admission = self.admit_lifecycle()?;
        let (_owner_scope, result) =
            self.with_live_injection_queue(target, |queue| queue.list_pending());
        result
    }

    /// Withdraws the newest pending entry of one role and completes the outer operation.
    ///
    /// Spec: PROTO-API-06, PROTO-API-12
    async fn pop_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        role: InjectionRole,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        let _admission = self.admit_lifecycle()?;
        let (owner_scope, result) =
            self.with_live_injection_queue(target, |queue| queue.pop(role));
        let success_status = if matches!(&result, Ok(None)) {
            ActivityStatus::NoOp
        } else {
            ActivityStatus::Succeeded
        };
        self.finish_operation(
            operation,
            "injection.pop",
            Some(target.session_id.clone()),
            &owner_scope,
            result,
            success_status,
        )
        .await
    }

    /// Withdraws the matching pending entry and completes the outer operation.
    ///
    /// Spec: PROTO-API-06, PROTO-API-12
    async fn remove_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        id: &str,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        let _admission = self.admit_lifecycle()?;
        let (owner_scope, result) =
            self.with_live_injection_queue(target, |queue| queue.remove(id));
        let success_status = if matches!(&result, Ok(None)) {
            ActivityStatus::NoOp
        } else {
            ActivityStatus::Succeeded
        };
        self.finish_operation(
            operation,
            "injection.remove",
            Some(target.session_id.clone()),
            &owner_scope,
            result,
            success_status,
        )
        .await
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        input: String,
        images: Vec<ImageInput>,
        source_frontend: String,
        admission: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        let runtime = self.this();
        let session_id = session_id.clone();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime
                .submit_turn_operation(
                    operation,
                    &session_id,
                    turn_id,
                    input,
                    images,
                    source_frontend,
                    admission,
                )
                .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "direct turn submission failed".to_string(),
        })?
    }

    async fn retry_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        let runtime = self.this();
        let session_id = session_id.clone();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result = runtime
                .retry_turn_operation(operation, &session_id, turn_id, source_frontend)
                .await;
            let _ = sender.send(result);
        });
        receiver.await.map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "direct turn retry failed".to_string(),
        })?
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

    /// Loads an exact batch of committed metrics with one standalone lease.
    /// Spec: AGT-API-03, PROTO-API-06.
    async fn load_turn_metrics_by_record_ids(
        &self,
        session_id: &SessionId,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        let _admission = self.admit_lifecycle()?;
        let store = self.resolve_store();
        let lease = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = store.lease_session(session_id) => result?,
        };
        let result = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = async {
                if record_ids.len() > MAX_TURN_METRICS_RECORD_IDS {
                    Err(CoreError::LimitExceeded {
                        resource: "turn_metrics_record_ids".to_string(),
                        limit: MAX_TURN_METRICS_RECORD_IDS,
                    })
                } else {
                    lease.load_turn_metrics_by_record_ids(record_ids).await
                }
            } => result,
        };
        let release = lease.release().await;
        match (result, release) {
            (Ok(records), Ok(())) => Ok(records),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    /// Loads one exact execution status projection from live frozen snapshots first, then the
    /// exact same-session journal row. Active reads never acquire a lease; journal fallback
    /// borrows an active turn lease through the inspection coordination instead of waiting for it.
    /// Spec: AGT-API-03, PROTO-API-06.
    async fn load_turn_status(
        &self,
        session_id: &SessionId,
        record_id: &str,
        interval_index: Option<u32>,
    ) -> CoreResult<Option<TurnMetricsView>> {
        let _admission = self.admit_lifecycle()?;
        let handle = live_session(self, session_id);
        if handle.is_some() {
            match self
                .active_turn_intervals
                .lookup(session_id, record_id, interval_index)
            {
                crate::execution_metrics::ActiveIntervalLookup::Selected(view) => {
                    if view.record.record_id != record_id
                        || view.record.validate_intervals().is_err()
                    {
                        return Ok(None);
                    }
                    return Ok(Some(view));
                }
                crate::execution_metrics::ActiveIntervalLookup::MissingInterval => {
                    return Ok(None);
                }
                crate::execution_metrics::ActiveIntervalLookup::Absent => {}
            }
        }
        let record_id = record_id.to_string();
        let record_ids = [record_id.clone()];
        let record = match handle.as_ref() {
            Some(handle) => {
                let inspection = self.acquire_child_inspection_lease(handle).await?;
                let outcome: CoreResult<Option<TurnMetricsView>> = tokio::select! {
                    biased;
                    _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
                    _ = handle.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
                    result = inspection
                        .lease()
                        .load_turn_metrics_by_record_ids(&record_ids) => {
                        result.map(|records| {
                            exact_journal_turn_status(records, &record_id)
                        })
                    }
                };
                inspection.finish(outcome).await?
            }
            None => {
                let store = self.resolve_store();
                let lease = tokio::select! {
                    biased;
                    _ = self.root.cancellation().cancelled() => {
                        return Err(CoreError::Cancelled)
                    }
                    result = store.lease_session(session_id) => result?,
                };
                let outcome: CoreResult<Option<TurnMetricsView>> = tokio::select! {
                    biased;
                    _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
                    result = lease.load_turn_metrics_by_record_ids(&record_ids) => {
                        result.map(|records| {
                            exact_journal_turn_status(records, &record_id)
                        })
                    }
                };
                let release = lease.release().await;
                match (outcome, release) {
                    (Ok(value), Ok(())) => value,
                    (Err(error), _) => return Err(error),
                    (Ok(_), Err(error)) => return Err(error),
                }
            }
        };
        Ok(record.and_then(|view| view.select_interval(interval_index)))
    }

    /// Loads root history and authenticated registered child replies using one standalone lease.
    /// Spec: AGT-API-03, PROTO-API-06.
    async fn load_session_replay(
        &self,
        session_id: &SessionId,
        max_child_replies: usize,
    ) -> CoreResult<Option<SessionReplay>> {
        let _admission = self.admit_lifecycle()?;
        let store = self.resolve_store();
        let lease = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = store.lease_session(session_id) => result?,
        };
        let replay = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = async {
                if max_child_replies > MAX_SESSION_REPLAY_CHILD_REPLIES {
                    Err(CoreError::LimitExceeded {
                        resource: "session_replay_child_replies".to_string(),
                        limit: MAX_SESSION_REPLAY_CHILD_REPLIES,
                    })
                } else {
                    build_session_replay(lease.as_ref(), session_id, max_child_replies)
                        .await
                        .map(Some)
                }
            } => result,
        };
        let release = lease.release().await;
        match (replay, release) {
            (Ok(Some(mut replay)), Ok(())) => {
                let registry = live_session(self, session_id)
                    .and_then(|handle| handle.scope.service::<ToolRegistry>())
                    .or_else(|| self.root.service::<ToolRegistry>());
                let root_agent = root_agent_id(session_id);
                replay.tool_results = crate::tool_presentation::project_replay_messages(
                    session_id,
                    &root_agent,
                    &mut replay.root_messages,
                    registry.as_deref(),
                );
                Ok(Some(replay))
            }
            (Ok(None), Ok(())) => Ok(None),
            (Ok(_), Err(error)) => Err(error),
            (Err(error), _) => Err(error),
        }
    }

    /// Lists live child conversations using this session's active turn lease when present.
    /// Spec: AGT-API-03, PROTO-API-06.
    async fn list_subagents(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<Vec<SubagentSummary>>> {
        let _admission = self.admit_lifecycle()?;
        let handle = live_session(self, session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let scope_id = handle.scope.id();
        self.ensure_current_inspection_session(&handle, scope_id)?;
        let root_agent_id = Self::inspection_root_agent(&handle)?;
        let inspection_lease = self.acquire_child_inspection_lease(&handle).await?;

        let outcome: CoreResult<Option<Vec<SubagentSummary>>> = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            _ = handle.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = async {
                let Some(registrations) = inspection_lease
                    .lease()
                    .list_child_conversations()
                    .await?
                else {
                    return Ok(None);
                };
                let descendants = registered_descendants(&root_agent_id, registrations);
                let active_children = lock_or_recover(&handle.active_children).clone();
                let mut summaries = Vec::with_capacity(descendants.len());
                for registration in &descendants {
                    let display = handle.child_displays.snapshot(&registration.child_agent_id);
                    let running = active_children.contains(&registration.child_agent_id)
                        || display.running;
                    summaries.push(
                        observed_subagent_summary(
                            inspection_lease.lease(),
                            session_id,
                            registration,
                            running,
                            display.task_summary,
                        )
                        .await,
                    );
                }
                Ok(Some(summaries))
            } => result,
        };
        let outcome = inspection_lease.finish(outcome).await?;
        self.ensure_current_inspection_session(&handle, scope_id)?;
        Ok(outcome)
    }

    /// Loads the exact registered child's display projection and matching execution metrics.
    /// Spec: AGT-API-03, AGT-API-05, PROTO-API-06.
    async fn inspect_subagent(
        &self,
        session_id: &SessionId,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<SubagentView>> {
        let _admission = self.admit_lifecycle()?;
        let handle = live_session(self, session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let scope_id = handle.scope.id();
        self.ensure_current_inspection_session(&handle, scope_id)?;
        let root_agent_id = Self::inspection_root_agent(&handle)?;
        let tool_registry = handle
            .scope
            .service::<ToolRegistry>()
            .or_else(|| self.root.service::<ToolRegistry>());
        let inspection_lease = self.acquire_child_inspection_lease(&handle).await?;

        let outcome: CoreResult<Option<SubagentView>> = tokio::select! {
            biased;
            _ = self.root.cancellation().cancelled() => Err(CoreError::Cancelled),
            _ = handle.scope.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = async {
                let Some(registrations) = inspection_lease
                    .lease()
                    .list_child_conversations()
                    .await?
                else {
                    return Ok(None);
                };
                let registration = registered_descendants(&root_agent_id, registrations)
                    .into_iter()
                    .find(|registration| &registration.child_agent_id == child_agent_id)
                    .ok_or_else(|| {
                        CoreError::Config(
                            "subagent is not a registered descendant of this session".to_string(),
                        )
                    })?;
                let display = handle.child_displays.snapshot(child_agent_id);
                let display_generation = display.generation;
                let active_children = lock_or_recover(&handle.active_children).clone();
                let running = active_children.contains(child_agent_id) || display.running;
                let task_summary = display.task_summary;
                let (mut messages, mut live, mut truncated) = if display.running {
                    (display.messages, display.live, display.truncated)
                } else {
                    let (messages, truncated) = {
                        let history = inspection_lease
                            .lease()
                            .load_messages(child_agent_id)
                            .await?;
                        if !handle
                            .child_displays
                            .is_current_generation(child_agent_id, &display_generation)
                        {
                            return Err(CoreError::Cancelled);
                        }
                        crate::child_display::ChildDisplays::project_history(
                            session_id,
                            child_agent_id,
                            &history,
                            tool_registry.as_deref(),
                        )
                    };
                    (messages, Vec::new(), truncated)
                };

                let is_child_anchor = |anchor: &TurnDisplayAnchor| {
                    is_child_execution_input(anchor, &registration, session_id)
                        || is_child_final_reply(anchor, &registration, session_id)
                };
                let mut record_ids = Vec::new();
                let mut selected_record_ids = HashSet::new();
                let mut metrics_truncated = false;
                for message in live
                    .iter()
                    .rev()
                    .filter_map(|activity| match activity {
                        SubagentActivity::Message(message) => Some(message),
                        _ => None,
                    })
                    .chain(messages.iter().rev())
                {
                    let Some(anchor) = message.anchor.as_ref() else {
                        continue;
                    };
                    if !is_child_anchor(anchor) || selected_record_ids.contains(&anchor.record_id) {
                        continue;
                    }
                    if record_ids.len() == MAX_TURN_METRICS_RECORD_IDS {
                        metrics_truncated = true;
                        break;
                    }
                    selected_record_ids.insert(anchor.record_id.clone());
                    record_ids.push(anchor.record_id.clone());
                }

                let mut metric_owners = HashMap::with_capacity(record_ids.len());
                let mut ambiguous_metric_ids = HashSet::new();
                let mut final_reply_record_ids = HashSet::new();
                for message in messages.iter().chain(live.iter().filter_map(|activity| {
                    match activity {
                        SubagentActivity::Message(message) => Some(message),
                        _ => None,
                    }
                })) {
                    let Some(anchor) = message.anchor.as_ref() else {
                        continue;
                    };
                    if selected_record_ids.contains(&anchor.record_id)
                        && is_child_anchor(anchor)
                    {
                        if anchor.kind == TurnDisplayAnchorKind::FinalReply {
                            final_reply_record_ids.insert(anchor.record_id.clone());
                        }
                        note_record_owner(
                            anchor,
                            &mut metric_owners,
                            &mut ambiguous_metric_ids,
                        );
                    }
                }
                record_ids.retain(|record_id| {
                    metric_owners.contains_key(record_id)
                        && !ambiguous_metric_ids.contains(record_id)
                });
                let active_record_ids = record_ids
                    .iter()
                    .filter(|record_id| final_reply_record_ids.contains(*record_id))
                    .cloned()
                    .collect::<Vec<_>>();

                let mut metrics: Vec<TurnMetricsView> = if record_ids.is_empty() {
                    Vec::new()
                } else {
                    inspection_lease
                        .lease()
                        .load_turn_metrics_by_record_ids(&record_ids)
                        .await?
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|metric| {
                            let record = &metric.record;
                            metric_owners.get(&record.record_id).is_some_and(|owner| {
                                !ambiguous_metric_ids.contains(&record.record_id)
                                    && owner.session_id == *session_id
                                    && owner.agent_id == registration.child_agent_id
                                    && record.agent_id == registration.child_agent_id
                                    && owner.turn_id == record.turn_id
                                    && owner.parent_record_id == record.parent_record_id
                            })
                        })
                        .collect()
                };
                for active_view in self
                    .active_turn_intervals
                    .scoped_record_views(session_id, &active_record_ids)
                {
                    let identity_matches = {
                        let record = &active_view.record;
                        metric_owners.get(&record.record_id).is_some_and(|owner| {
                            !ambiguous_metric_ids.contains(&record.record_id)
                                && owner.session_id == *session_id
                                && owner.agent_id == registration.child_agent_id
                                && record.agent_id == registration.child_agent_id
                                && owner.turn_id == record.turn_id
                                && owner.parent_record_id == record.parent_record_id
                        })
                    };
                    if !identity_matches {
                        continue;
                    }
                    let active_record_id = active_view.record.record_id.clone();
                    if let Some(position) = metrics
                        .iter()
                        .position(|metric| metric.record.record_id == active_record_id)
                    {
                        merge_active_intervals(
                            &mut metrics[position].record,
                            &active_view.record,
                        );
                    } else {
                        metrics.push(active_view);
                    }
                }
                if !handle
                    .child_displays
                    .is_current_generation(child_agent_id, &display_generation)
                {
                    return Err(CoreError::Cancelled);
                }
                truncated |= metrics_truncated;
                let summary = observed_subagent_summary(
                    inspection_lease.lease(),
                    session_id,
                    &registration,
                    running,
                    task_summary,
                )
                .await;
                if !handle
                    .child_displays
                    .is_current_generation(child_agent_id, &display_generation)
                {
                    return Err(CoreError::Cancelled);
                }
                let live_tool_snapshots = handle.tool_presentations.snapshots();
                refresh_view_presentations(
                    session_id,
                    &live_tool_snapshots,
                    &mut messages,
                    &mut live,
                );
                Ok(Some(SubagentView {
                    summary,
                    messages,
                    live,
                    metrics,
                    truncated,
                }))
            } => result,
        };
        let mut outcome = inspection_lease.finish(outcome).await?;
        self.ensure_current_inspection_session(&handle, scope_id)?;
        if let Some(view) = outcome.as_mut() {
            attach_active_tool_intervals_to_view(
                &self.active_turn_intervals,
                session_id,
                view,
            );
        }
        Ok(outcome)
    }



    /// Lists root tool presentations as an ordered live-plus-persisted projection.
    /// Spec: PROTO-API-13, AGT-API-03, CTR-EVT-02.
    async fn list_tool_presentations(
        &self,
        session_id: &SessionId,
        cursor: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationPage>> {
        let _admission = self.admit_lifecycle()?;
        let handle = live_session(self, session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let scope_id = handle.scope.id();
        self.ensure_current_inspection_session(&handle, scope_id)?;
        let root_agent_id = Self::inspection_root_agent(&handle)?;
        let (live, messages) = self.read_root_tool_state(&handle).await?;
        self.ensure_current_inspection_session(&handle, scope_id)?;
        let persisted = ToolPresentation::history_summaries(session_id, &messages);
        let live = live
            .into_iter()
            .map(|mut row| {
                row.content = None;
                row
            })
            .collect::<Vec<_>>();
        let mut rows = crate::tool_presentation::merge_root_presentations(
            session_id,
            &root_agent_id,
            live,
            persisted,
        );
        for row in &mut rows {
            row.content = None;
            attach_active_tool_interval(&self.active_turn_intervals, session_id, row);
        }
        let mut page = rcode_protocol::tool_presentation_page(&rows, cursor, limit)?;
        for item in &mut page.items {
            item.content = None;
        }
        Ok(Some(page))
    }

    /// Returns one root tool presentation's detail from live or persisted state.
    /// Spec: PROTO-API-13, AGT-API-03, CTR-EVT-02.
    async fn view_tool_presentation(
        &self,
        session_id: &SessionId,
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        let _admission = self.admit_lifecycle()?;
        let handle = live_session(self, session_id)
            .ok_or_else(|| CoreError::Config(format!("unknown session: {}", session_id.0)))?;
        let scope_id = handle.scope.id();
        self.ensure_current_inspection_session(&handle, scope_id)?;
        let root_agent_id = Self::inspection_root_agent(&handle)?;
        let tool_registry = handle
            .scope
            .service::<ToolRegistry>()
            .or_else(|| self.root.service::<ToolRegistry>());
        let (live, messages) = self.read_root_tool_state(&handle).await?;
        self.ensure_current_inspection_session(&handle, scope_id)?;
        if let Some(mut detail) =
            ToolPresentation::history_detail(session_id, &messages, execution_id, offset, limit)?
        {
            if let Some(registry) = tool_registry.as_deref() {
                if let Some(index) = crate::tool_presentation::persisted_tool_message_index(
                    session_id,
                    &messages,
                    execution_id,
                ) {
                    if let Some(display) = crate::tool_presentation::history_result_display_at(
                        session_id,
                        &messages,
                        Some(registry),
                        index,
                    ) {
                        detail.presentation.set_result_display(Some(display));
                    }
                }
            }
            attach_active_tool_interval(
                &self.active_turn_intervals,
                session_id,
                &mut detail.presentation,
            );
            return Ok(Some(detail));
        }
        let mut row = live
            .into_iter()
            .find(|row| {
                row.session_id == *session_id
                    && row.agent_id == root_agent_id
                    && row.is_root
                    && row.execution_id == execution_id
            })
            .ok_or_else(|| {
                CoreError::Config(format!("unknown tool presentation: {execution_id}"))
            })?;
        attach_active_tool_interval(&self.active_turn_intervals, session_id, &mut row);
        let detail = rcode_protocol::tool_presentation_detail(&row, offset, limit)?;
        Ok(Some(detail))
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

/// Awaits the terminal result routed to a direct controller turn submission or retry.
async fn direct_turn_terminal(
    receiver: oneshot::Receiver<CoreResult<TurnCompletedEvent>>,
) -> CoreResult<TurnCompletedEvent> {
    receiver
        .await
        .map_err(|_| CoreError::External {
            extension: SOURCE.to_string(),
            message: "session worker dropped the direct turn result".to_string(),
        })?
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
pub(crate) fn activated_test_runtime(root: Scope) -> Arc<RuntimeCore> {
    let bindings =
        crate::config_bindings::register(&root).expect("register runtime test config bindings");
    let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
    runtime.register(&root).expect("register runtime test services");
    runtime
        .activate_config(&root.config())
        .expect("activate runtime test config");
    runtime
}

#[cfg(test)]
fn base_test_recovery_record(
    session_id: &SessionId,
    agent_id: &AgentId,
    launch_kind: AgentLaunchKind,
    parent_agent_id: Option<AgentId>,
) -> AgentRecovery {
    let depth = if launch_kind == AgentLaunchKind::Root {
        0
    } else {
        1
    };
    AgentRecovery {
        version: rcode_protocol::AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        launch_kind,
        parent_agent_id,
        depth,
        context_mode: ContextMode::Isolated,
        role: None,
        settings: rcode_protocol::AgentRecoverySettings {
            system_prompt: None,
            models: rcode_protocol::AgentModelSettings {
                candidates: vec![ModelSpec {
                    provider: "test".to_string(),
                    model: "test-model".to_string(),
                    thinking_level: None,
                }],
            },
            temperature: None,
            max_tokens: None,
            request_timeout_ms: 120_000,
            streaming_timeout_ms: None,
            max_retries: 1,
            tool_batch_timeout_ms: 120_000,
        },
        ceiling: rcode_protocol::AgentRecoveryCeiling {
            allowed_tools: None,
            max_iterations: 8,
            timeout_ms: None,
            workspace_policy: None,
        },
        mailbox: rcode_protocol::AgentMailboxSnapshot::default(),
        shared_artifacts: Default::default(),
        latest_request_anchor: None,
        history_binding: rcode_protocol::AgentHistoryBinding::new(0, "0".repeat(64))
            .expect("valid test history binding"),
        phase: rcode_protocol::AgentRecoveryPhase::Idle,
        retry: rcode_protocol::AgentRetryState {
            remaining_budget: 0,
            remaining_iterations: 0,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
        explicit_model_snapshot: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_operation_summary_appends_reason_only_for_nonempty_failed_reason() {
        assert_eq!(
            session_operation_summary(
                SessionOperationAction::Create,
                ActivityStatus::Failed,
                None,
                Some("missing directory"),
            ),
            "Failed to create session: missing directory"
        );
        assert_eq!(
            session_operation_summary(
                SessionOperationAction::Create,
                ActivityStatus::Failed,
                None,
                Some(""),
            ),
            "Failed to create session"
        );
        assert_eq!(
            session_operation_summary(
                SessionOperationAction::Create,
                ActivityStatus::Failed,
                None,
                None,
            ),
            "Failed to create session"
        );
        assert_eq!(
            session_operation_summary(
                SessionOperationAction::UpdateModel,
                ActivityStatus::Failed,
                None,
                Some("limit exceeded"),
            ),
            "Failed to update model settings for session: limit exceeded"
        );
        for status in [
            ActivityStatus::Succeeded,
            ActivityStatus::NoOp,
            ActivityStatus::Partial,
            ActivityStatus::Cancelled,
        ] {
            assert_eq!(
                session_operation_summary(
                    SessionOperationAction::Create,
                    status,
                    None,
                    Some("reason"),
                ),
                session_operation_summary(SessionOperationAction::Create, status, None, None),
            );
        }
    }

    #[test]
    fn canonical_session_directory_missing_path_preserves_io_kind_and_source_chain() {
        let relative = format!("rcode-missing-session-dir-{}", Uuid::new_v4());
        let resolved = std::env::current_dir()
            .expect("current directory")
            .join(&relative);
        let expected_io = std::fs::canonicalize(&resolved)
            .expect_err("missing directory must not canonicalize");
        let error = canonical_session_directory(Some(PathBuf::from(&relative)))
            .expect_err("missing session directory must fail");
        let CoreError::Io(io_error) = &error else {
            panic!("expected CoreError::Io, got {error:?}");
        };
        assert_eq!(io_error.kind(), expected_io.kind());
        assert_eq!(io_error.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(
            error.to_string(),
            format!(
                "session directory '{}' cannot be accessed: {}",
                resolved.display(),
                expected_io
            )
        );
        let inner = io_error
            .get_ref()
            .and_then(|source| source.downcast_ref::<SessionDirectoryError>())
            .expect("structured SessionDirectoryError source");
        assert_eq!(inner.path, resolved);
        assert_eq!(inner.source.kind(), expected_io.kind());
        assert!(std::error::Error::source(inner).is_some());
    }

    struct RouteTestRouter {
        settlements: Mutex<Vec<(u64, Option<u64>)>>,
        notified: tokio::sync::Notify,
    }
    #[async_trait]
    impl rcode_protocol::ProviderRouter for RouteTestRouter {
        async fn resolve(&self, _: &Scope, _: &rcode_protocol::RouteRequest) -> CoreResult<rcode_protocol::RouteSelection> { Err(CoreError::Cancelled) }
        fn feedback(&self, _: &rcode_protocol::RouteSelection, _: &rcode_protocol::ProviderFailure, _: Option<&str>) -> rcode_protocol::RouteFeedback { rcode_protocol::RouteFeedback::OrdinaryRetry }
        fn settle(&self, selection: &rcode_protocol::RouteSelection, revision: Option<u64>) {
            lock_or_recover(&self.settlements).push((selection.reservation, revision));
            self.notified.notify_one();
        }
        fn project_catalog(&self, _: &str, _: &rcode_protocol::ModelCatalogSnapshot) -> Option<rcode_protocol::ProviderModelCatalog> { None }
        fn catalog_members(&self, _: &str) -> Vec<String> { Vec::new() }
    }

    fn route_selection(member: &str, token: u64) -> rcode_protocol::RouteSelection {
        rcode_protocol::RouteSelection {
            physical_provider: member.into(), physical_model: "model".into(), thinking_level: None,
            outcome: rcode_protocol::RouteOutcome { group_id: "pool".into(), member_id: member.into(), model: "model".into(), generation: 0, activation_identity: "id".into(), account_identity: None, revision: 0 },
            retry_policy: Default::default(), cooldown_secs: 0, respect_retry_after: false,
            preference: rcode_protocol::RoutePreference { group: "pool".into(), model: None, member: member.into() },
            reservation: token,
            effective_window: None,
            segment_scoped: false,
        }
    }

    struct PausedRouteLease {
        inner: Arc<dyn SessionLease>,
        meta: Mutex<SessionMeta>,
        entered: tokio::sync::Notify,
        proceed: tokio::sync::Notify,
    }
    #[async_trait]
    impl SessionLease for PausedRouteLease {
        fn session_id(&self) -> &SessionId { self.inner.session_id() }
        async fn route_metadata(&self) -> CoreResult<SessionMeta> { Ok(lock_or_recover(&self.meta).clone()) }
        async fn patch_route_preference(&self, expected: Option<rcode_protocol::RoutePreference>, replacement: rcode_protocol::RoutePreference) -> CoreResult<(SessionMeta, bool)> {
            self.entered.notify_one();
            self.proceed.notified().await;
            let mut meta = lock_or_recover(&self.meta);
            let matched = rcode_protocol::patch_route_preference(&mut meta, expected.as_ref(), &replacement)?;
            Ok((meta.clone(), matched))
        }
        async fn restore_route_preference(&self, expected: rcode_protocol::RoutePreference, replacement: Option<rcode_protocol::RoutePreference>) -> CoreResult<(SessionMeta, bool)> {
            let mut meta = lock_or_recover(&self.meta);
            let matched = rcode_protocol::restore_route_preference(&mut meta, &expected, replacement.as_ref())?;
            Ok((meta.clone(), matched))
        }
        async fn append_message(&self, agent: &AgentId, message: DialogMessage) -> CoreResult<()> { self.inner.append_message(agent, message).await }
        async fn load_messages(&self, agent: &AgentId) -> CoreResult<Vec<DialogMessage>> { self.inner.load_messages(agent).await }
        async fn fork_messages(&self, source: &AgentId, target: &AgentId) -> CoreResult<()> { self.inner.fork_messages(source, target).await }
        async fn release(&self) -> CoreResult<()> { self.inner.release().await }
    }

    // Spec: AGT-API-04, PROTO-API-05
    #[tokio::test]
    async fn dropped_route_cas_retains_lease_until_commit_and_settlement() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        root.register_service::<dyn SessionStore>(store.clone()).unwrap();
        let id = SessionId::new("paused-route-cas");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        store.create_session(meta.clone()).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta.clone(), store.clone(), &AgentRuntimeConfig::default(), None);
        let wrapped = Arc::new(PausedRouteLease { inner: store.lease_session(&id).await.unwrap(), meta: Mutex::new(meta), entered: tokio::sync::Notify::new(), proceed: tokio::sync::Notify::new() });
        let lease: Arc<dyn SessionLease> = wrapped.clone();
        let turn = TurnId::new("turn");
        runtime.prepare_worker_turn(&handle, &turn);
        runtime.set_worker_turn_lease(&handle, &turn, Some(lease.clone()));
        let router = Arc::new(RouteTestRouter { settlements: Mutex::new(Vec::new()), notified: tokio::sync::Notify::new() });
        let future = handle.commit_route_preference(lease, None, route_selection("one", 1), router.clone());
        wrapped.entered.notified().await;
        drop(future);
        runtime.set_worker_turn_lease(&handle, &turn, None);
        assert!(handle.has_active_worker_lease());
        assert!(lock_or_recover(&router.settlements).is_empty());
        let mut wakeup = runtime.producer_wakeup.subscribe();
        wrapped.proceed.notify_one();
        router.notified.notified().await;
        assert_eq!(*lock_or_recover(&router.settlements), vec![(1, Some(1))]);
        assert_eq!(rcode_protocol::route_preferences(&lock_or_recover(&wrapped.meta)).unwrap()[0].member, "one");
        while handle.has_active_worker_lease() { wakeup.changed().await.unwrap(); }
    }

    // Spec: AGT-API-04, BAL-API-05
    #[tokio::test]
    async fn cancelled_pending_read_finishes_started_move_and_preserves_unstarted() {
        struct Balance;
        #[async_trait]
        impl rcode_protocol::BalanceService for Balance {
            async fn show(&self, _: &Scope, _: Option<&str>, _: Option<&SessionId>) -> CoreResult<Vec<rcode_protocol::BalanceGroup>> { Ok(Vec::new()) }
            async fn rebalance(&self, _: &Scope, _: Option<&str>) -> CoreResult<rcode_protocol::RebalanceOutcome> { Ok(Default::default()) }
            fn validate_move(&self, _: &rcode_protocol::RoutePreferenceMove) -> bool { true }
            fn move_applied(&self, _: &rcode_protocol::RoutePreferenceMove, _: u64) -> bool { true }
            fn session_closed(&self, _: &SessionId, _: rcode_core::ScopeId) {}
        }
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn rcode_protocol::BalanceService>(Arc::new(Balance)).unwrap();
        let runtime = activated_test_runtime(root.clone());
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        root.register_service::<dyn SessionStore>(store.clone()).unwrap();
        let id = SessionId::new("cancel-pending-routes");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        store.create_session(meta.clone()).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta.clone(), store.clone(), &AgentRuntimeConfig::default(), None);
        let wrapped = Arc::new(PausedRouteLease { inner: store.lease_session(&id).await.unwrap(), meta: Mutex::new(meta), entered: tokio::sync::Notify::new(), proceed: tokio::sync::Notify::new() });
        let lease: Arc<dyn SessionLease> = wrapped.clone();
        let turn = TurnId::new("turn");
        runtime.prepare_worker_turn(&handle, &turn);
        runtime.set_worker_turn_lease(&handle, &turn, Some(lease.clone()));
        {
            let mut state = handle.routes.lock().await;
            for model in [None, Some("model".to_string())] {
                state.pending.push((rcode_protocol::RoutePreferenceMove {
                    session_id: id.clone(), incarnation: handle.scope.id(), revision: 0, generation: 0,
                    expected: None, replacement: rcode_protocol::RoutePreference { group: "pool".into(), model, member: "one".into() },
                }, 0));
            }
        }
        let task_handle = handle.clone();
        let task = tokio::spawn(async move { task_handle.route_preferences(lease).await });
        wrapped.entered.notified().await;
        task.abort();
        let _ = task.await;
        runtime.set_worker_turn_lease(&handle, &turn, None);
        let mut wakeup = runtime.producer_wakeup.subscribe();
        wrapped.proceed.notify_one();
        while handle.has_active_worker_lease() { wakeup.changed().await.unwrap(); }
        let state = handle.routes.lock().await;
        assert_eq!(state.preferences.len(), 1);
        assert_eq!(state.pending.len(), 1);
        assert_eq!(state.pending[0].1, state.revision);
    }

    // Spec: AGT-API-04, BAL-API-05
    #[tokio::test]
    async fn stale_admin_move_restores_metadata_after_paused_write() {
        struct ReloadBalance(AtomicBool);
        #[async_trait]
        impl rcode_protocol::BalanceService for ReloadBalance {
            async fn show(&self, _: &Scope, _: Option<&str>, _: Option<&SessionId>) -> CoreResult<Vec<rcode_protocol::BalanceGroup>> { Ok(Vec::new()) }
            async fn rebalance(&self, _: &Scope, _: Option<&str>) -> CoreResult<rcode_protocol::RebalanceOutcome> { Ok(Default::default()) }
            fn validate_move(&self, _: &rcode_protocol::RoutePreferenceMove) -> bool { self.0.load(Ordering::Acquire) }
            fn move_applied(&self, _: &rcode_protocol::RoutePreferenceMove, _: u64) -> bool { self.0.load(Ordering::Acquire) }
            fn session_closed(&self, _: &SessionId, _: rcode_core::ScopeId) {}
        }
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let balance = Arc::new(ReloadBalance(AtomicBool::new(true)));
        root.register_service::<dyn rcode_protocol::BalanceService>(balance.clone()).unwrap();
        let runtime = activated_test_runtime(root.clone());
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        root.register_service::<dyn SessionStore>(store.clone()).unwrap();
        let id = SessionId::new("stale-admin-route");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        store.create_session(meta.clone()).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta.clone(), store.clone(), &AgentRuntimeConfig::default(), None);
        let lease = Arc::new(PausedRouteLease { inner: store.lease_session(&id).await.unwrap(), meta: Mutex::new(meta), entered: tokio::sync::Notify::new(), proceed: tokio::sync::Notify::new() });
        let proposed = rcode_protocol::RoutePreferenceMove { session_id: id, incarnation: handle.scope.id(), revision: 0, generation: 0, expected: None, replacement: route_selection("one", 1).preference };
        let task_handle = handle.clone();
        let task_lease = lease.clone();
        let task = tokio::spawn(async move { task_handle.apply_route_move_inner(task_lease.as_ref(), &proposed).await });
        lease.entered.notified().await;
        balance.0.store(false, Ordering::Release);
        lease.proceed.notify_one();
        assert!(!task.await.unwrap().unwrap());
        assert!(rcode_protocol::route_preferences(&lock_or_recover(&lease.meta)).unwrap().is_empty());
        lease.release().await.unwrap();
    }

    // Spec: AGT-API-04, PROTO-API-05
    #[tokio::test]
    async fn route_noop_cas_advances_commit_revision_before_older_reservation() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let id = SessionId::new("route-revision-order");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        store.create_session(meta.clone()).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta, store.clone(), &AgentRuntimeConfig::default(), None);
        let lease = store.lease_session(&id).await.unwrap();
        let turn = TurnId::new("turn");
        runtime.prepare_worker_turn(&handle, &turn);
        runtime.set_worker_turn_lease(&handle, &turn, Some(lease.clone()));
        let router = Arc::new(RouteTestRouter { settlements: Mutex::new(Vec::new()), notified: tokio::sync::Notify::new() });
        let a = route_selection("a", 1).preference;
        assert!(handle.test_patch_route(lease.as_ref(), None, a.clone()).await.unwrap());
        assert!(handle.commit_route_preference(lease.clone(), Some(a.clone()), route_selection("a", 3), router.clone()).await.unwrap());
        assert!(handle.commit_route_preference(lease.clone(), Some(a), route_selection("b", 2), router.clone()).await.unwrap());
        assert_eq!(*lock_or_recover(&router.settlements), vec![(3, Some(2)), (2, Some(3))]);
        runtime.set_worker_turn_lease(&handle, &turn, None);
        lease.release().await.unwrap();
    }

    struct NoopLoadGuard;
    impl rcode_protocol::RouteLoadGuard for NoopLoadGuard {}

    async fn quick<F: std::future::Future>(future: F) -> F::Output {
        tokio::time::timeout(std::time::Duration::from_secs(5), future)
            .await
            .expect("route test wait exceeded 5s")
    }

    struct PermitRouter {
        events: Mutex<Vec<String>>,
    }
    #[async_trait]
    impl rcode_protocol::ProviderRouter for PermitRouter {
        async fn resolve(&self, _: &Scope, _: &rcode_protocol::RouteRequest) -> CoreResult<rcode_protocol::RouteSelection> { Err(CoreError::Cancelled) }
        fn feedback(&self, _: &rcode_protocol::RouteSelection, _: &rcode_protocol::ProviderFailure, _: Option<&str>) -> rcode_protocol::RouteFeedback { rcode_protocol::RouteFeedback::OrdinaryRetry }
        fn settle(&self, _: &rcode_protocol::RouteSelection, revision: Option<u64>) {
            lock_or_recover(&self.events).push(format!("settle:{revision:?}"));
        }
        fn retain_load(&self, _: &rcode_protocol::RouteSelection, scope: rcode_protocol::RouteLoadScope) -> Option<Arc<dyn rcode_protocol::RouteLoadGuard>> {
            lock_or_recover(&self.events).push(format!("retain:{scope:?}"));
            Some(Arc::new(NoopLoadGuard))
        }
        fn project_catalog(&self, _: &str, _: &rcode_protocol::ModelCatalogSnapshot) -> Option<rcode_protocol::ProviderModelCatalog> { None }
        fn catalog_members(&self, _: &str) -> Vec<String> { Vec::new() }
    }

    // Spec: AGT-API-04, PROTO-API-05, BAL-API-03
    #[tokio::test]
    async fn segment_epochs_are_per_agent_and_safe_cutover_checks_current_epoch() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let id = SessionId::new("segment-epoch-permit");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let (handle, _) = runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        let root_agent = AgentId::new("root-agent");
        let child_agent = AgentId::new("child-agent");
        let logical_a = ModelSpec { provider: "pool".into(), model: "a".into(), thinking_level: None };
        let logical_b = ModelSpec { provider: "pool".into(), model: "b".into(), thinking_level: None };
        assert_eq!(quick(handle.segment_epoch_for(&root_agent, &logical_a, true)).await.unwrap(), 0);
        assert_eq!(quick(handle.segment_epoch_for(&child_agent, &logical_a, true)).await.unwrap(), 0);
        assert_eq!(quick(handle.advance_segment_epoch(&root_agent)).await.unwrap(), 1);
        assert_eq!(quick(handle.segment_epoch_for(&root_agent, &logical_a, true)).await.unwrap(), 1);
        assert_eq!(quick(handle.segment_epoch_for(&child_agent, &logical_a, true)).await.unwrap(), 0);
        assert_eq!(quick(handle.segment_epoch_for(&root_agent, &logical_b, true)).await.unwrap(), 2);
        assert_eq!(quick(handle.segment_epoch_for(&root_agent, &logical_b, true)).await.unwrap(), 2);

        let router = Arc::new(PermitRouter { events: Mutex::new(Vec::new()) });
        let router_dyn: Arc<dyn rcode_protocol::ProviderRouter> = router.clone();
        let mut selection = route_selection("one", 41);
        selection.segment_scoped = true;
        let (attempt, segment, committed) = quick(handle.adopt_segment_route(&root_agent, 2, &router_dyn, &selection)).await;
        assert!(committed && attempt.is_some() && segment.is_some());
        assert_eq!(*lock_or_recover(&router.events), vec!["retain:Attempt", "settle:Some(1)", "retain:Segment"]);
        // Stale epoch is fenced without taking an Attempt guard or committing affinity.
        let (attempt, segment, committed) = quick(handle.adopt_segment_route(&root_agent, 1, &router_dyn, &selection)).await;
        assert!(!committed && attempt.is_none() && segment.is_none());
        assert_eq!(lock_or_recover(&router.events).last().map(String::as_str), Some("settle:None"));
    }

    // Spec: AGT-API-04, PROTO-API-05 — dropped/abandoned iteration never persists tentative CAS.
    #[tokio::test]
    async fn fenced_cas_restores_in_flight_tentative_write_on_abandonment() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        root.register_service::<dyn SessionStore>(store.clone()).unwrap();
        let id = SessionId::new("fenced-cas-abandon");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        quick(store.create_session(meta.clone())).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta.clone(), store.clone(), &AgentRuntimeConfig::default(), None);
        let inner_lease = quick(store.lease_session(&id)).await.unwrap();
        let wrapped = Arc::new(PausedRouteLease { inner: inner_lease, meta: Mutex::new(meta), entered: tokio::sync::Notify::new(), proceed: tokio::sync::Notify::new() });
        let lease: Arc<dyn SessionLease> = wrapped.clone();
        let turn = TurnId::new("turn");
        runtime.prepare_worker_turn(&handle, &turn);
        runtime.set_worker_turn_lease(&handle, &turn, Some(lease.clone()));
        let router = Arc::new(RouteTestRouter { settlements: Mutex::new(Vec::new()), notified: tokio::sync::Notify::new() });
        let abandoned = Arc::new(AtomicBool::new(false));
        let future = handle.commit_route_preference_fenced(
            lease, None, route_selection("one", 9), router.clone(), abandoned.clone(), handle.scope.clone(),
        );
        let task = tokio::spawn(future);
        quick(wrapped.entered.notified()).await;
        abandoned.store(true, Ordering::Release);
        wrapped.proceed.notify_one();
        let outcome: CoreResult<bool> = quick(task).await.expect("commit task join");
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        assert_eq!(*lock_or_recover(&router.settlements), vec![(9, None)]);
        assert!(rcode_protocol::route_preferences(&lock_or_recover(&wrapped.meta)).unwrap().is_empty());
        // Participant release leaves the base worker lease (participants == 1); release it before store reads.
        runtime.set_worker_turn_lease(&handle, &turn, None);
        quick(wrapped.inner.release()).await.unwrap();
        let stored = quick(store.load_session(&id)).await.unwrap();
        assert!(rcode_protocol::route_preferences(&stored).unwrap().is_empty());
    }

    // Spec: AGT-API-04, PROTO-API-05 — CAS loser settles None without clobbering winning preference.
    #[tokio::test]
    async fn fenced_cas_conflict_preserves_winner_and_settles_without_commit() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let id = SessionId::new("fenced-cas-loser");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        quick(store.create_session(meta.clone())).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta, store.clone(), &AgentRuntimeConfig::default(), None);
        let lease = quick(store.lease_session(&id)).await.unwrap();
        let turn = TurnId::new("turn");
        runtime.prepare_worker_turn(&handle, &turn);
        runtime.set_worker_turn_lease(&handle, &turn, Some(lease.clone()));
        let winner = rcode_protocol::RoutePreference { group: "pool".into(), model: None, member: "winner".into() };
        assert!(quick(handle.test_patch_route(lease.as_ref(), None, winner.clone())).await.unwrap());
        let router = Arc::new(RouteTestRouter { settlements: Mutex::new(Vec::new()), notified: tokio::sync::Notify::new() });
        let committed = quick(handle.commit_route_preference_fenced(
            lease.clone(), None, route_selection("loser", 11), router.clone(),
            Arc::new(AtomicBool::new(false)), handle.scope.clone(),
        )).await.unwrap();
        assert!(!committed);
        assert_eq!(*lock_or_recover(&router.settlements), vec![(11, None)]);
        assert_eq!(quick(handle.route_preferences(lease.clone())).await.unwrap(), vec![winner]);
        runtime.set_worker_turn_lease(&handle, &turn, None);
        quick(lease.release()).await.unwrap();
    }

    fn queued_test_job(
        session_id: &SessionId,
        turn: &str,
        retry: bool,
    ) -> (
        TurnJob,
        oneshot::Receiver<CoreResult<TurnCompletedEvent>>,
        OperationId,
    ) {
        let (sender, receiver) = oneshot::channel();
        let operation_id = rcode_protocol::OperationIdIssuer::new()
            .issue()
            .expect("issue test operation ID");
        let operation = OperationContext::new(operation_id.clone());
        let event = Arc::new(TurnSubmittedEvent {
            session_id: session_id.clone(),
            turn_id: TurnId::new(turn),
            input: if retry {
                String::new()
            } else {
                "queued".to_string()
            },
            images: Vec::new(),
            source_frontend: "test".to_string(),
            source: operation.source(),
            operation_id: Some(operation_id.clone()),
        });
        let job = TurnJob {
            event,
            images: Vec::new(),
            admission_observer: None,
            event_origin: false,
            operation: Some(operation),
            terminal: Some(sender),
            completion: None,
            failure: None,
            activity_attempted: false,
            terminal_settled: false,
            terminal_event_published: false,
            worker_started: false,
            worker_ended: false,
            retry,
            retry_scope: None,
            report_wake: false,
            wake_outcome: None,
            wake_reservation: None,
        };
        (job, receiver, operation_id)
    }

    // Spec: AGT-API-04, PROTO-API-05
    #[tokio::test]
    async fn no_store_route_preferences_are_shared_but_never_stored() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let id = SessionId::new("ephemeral-routes");
        let meta = SessionMeta {
            session_id: id.clone(), directory: None, title: None, created_at_ms: 0,
            tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store.create_session(meta.clone()).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta.clone(), store.clone(), &AgentRuntimeConfig::default(), None);
        let lease = store.lease_session(&id).await.unwrap();
        let first = rcode_protocol::RoutePreference { group: "pool".into(), model: None, member: "one".into() };
        let next = rcode_protocol::RoutePreference { member: "two".into(), ..first.clone() };
        assert!(handle.test_patch_route(lease.as_ref(), None, first.clone()).await.unwrap());
        assert!(!handle.test_patch_route(lease.as_ref(), None, next).await.unwrap());
        assert_eq!(handle.read_route_preferences_inner(lease.as_ref(), false).await.unwrap(), vec![first]);
        lease.release().await.unwrap();
        assert!(!store.load_session(&id).await.unwrap().extra.contains_key(rcode_protocol::PROVIDER_ROUTES_KEY));
        let (reopened, _) = runtime.build_live_handle(meta, store.clone(), &AgentRuntimeConfig::default(), None);
        let lease = store.lease_session(&id).await.unwrap();
        assert!(reopened.read_route_preferences_inner(lease.as_ref(), true).await.unwrap().is_empty());
        lease.release().await.unwrap();
    }

    // Spec: AGT-API-04, BAL-API-05
    #[tokio::test]
    async fn pending_route_moves_wait_for_safe_boundary_and_keep_distinct_bindings() {
        use rcode_protocol::{BalanceService, RouteMoveResult, RoutePreference, RoutePreferenceMove, RoutePreferenceRuntime};
        struct Balance;
        #[async_trait]
        impl BalanceService for Balance {
            async fn show(&self, _: &Scope, _: Option<&str>, _: Option<&SessionId>) -> CoreResult<Vec<rcode_protocol::BalanceGroup>> { Ok(Vec::new()) }
            async fn rebalance(&self, _: &Scope, _: Option<&str>) -> CoreResult<rcode_protocol::RebalanceOutcome> { Ok(Default::default()) }
            fn validate_move(&self, _: &RoutePreferenceMove) -> bool { true }
            fn move_applied(&self, _: &RoutePreferenceMove, _: u64) -> bool { true }
            fn session_closed(&self, _: &SessionId, _: rcode_core::ScopeId) {}
        }
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn BalanceService>(Arc::new(Balance)).unwrap();
        let runtime = activated_test_runtime(root.clone());
        let id = SessionId::new("pending-routes");
        let meta = SessionMeta { session_id: id.clone(), directory: None, title: None, created_at_ms: 0, tags: Vec::new(), metadata: BTreeMap::new(), extra: serde_json::Map::new() };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store.create_session(meta.clone()).await.unwrap();
        let (handle, _) = runtime.build_live_handle(meta, store.clone(), &AgentRuntimeConfig::default(), None);
        lock_or_recover(&runtime.sessions).insert(id.clone(), handle.clone());
        lock_or_recover(&handle.activity).queued = 1;
        let service = root.service::<dyn RoutePreferenceRuntime>().unwrap();
        for model in [None, Some("model".to_string())] {
            let proposed = RoutePreferenceMove {
                session_id: id.clone(), incarnation: handle.scope.id(), revision: 0, generation: 0,
                expected: None, replacement: RoutePreference { group: "pool".into(), model, member: "member".into() },
            };
            assert_eq!(service.apply_move(&root, proposed).await.unwrap(), RouteMoveResult::Pending);
        }
        let lease = store.lease_session(&id).await.unwrap();
        assert!(handle.read_route_preferences_inner(lease.as_ref(), false).await.unwrap().is_empty());
        assert_eq!(handle.read_route_preferences_inner(lease.as_ref(), true).await.unwrap().len(), 2);
        lease.release().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_queue_drain_rejects_unstarted_retry_without_turn_events() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let session_id = SessionId::new("drain-unstarted-retry");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let (handle, mut queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        let (retry_job, retry_terminal, _) = queued_test_job(&session_id, "queued-retry", true);
        let (ordinary_job, ordinary_terminal, ordinary_operation_id) =
            queued_test_job(&session_id, "queued-ordinary", false);
        lock_or_recover(&handle.activity).queued = 2;
        handle.queue.send(retry_job).expect("queue unstarted retry");
        handle
            .queue
            .send(ordinary_job)
            .expect("queue ordinary turn");
        let mut completed = root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                rcode_core::ScopeFilter::All,
            )
            .expect("subscribe turn completions");
        let mut started = root
            .event_bus()
            .subscribe(&topics::SESSION_TURN_STARTED, rcode_core::ScopeFilter::All)
            .expect("subscribe turn starts");
        handle.scope.cancel();

        runtime.settle_cancelled_queue(&handle, &mut queue).await;

        assert!(matches!(
            retry_terminal.await.expect("retry terminal route"),
            Err(CoreError::Cancelled)
        ));
        let ordinary = ordinary_terminal
            .await
            .expect("ordinary terminal route")
            .expect("ordinary queued turn retains its cancelled completion");
        assert_eq!(ordinary.turn_id, TurnId::new("queued-ordinary"));
        assert_eq!(ordinary.status, TurnCompletionStatus::Cancelled);
        assert_eq!(ordinary.operation_id, Some(ordinary_operation_id));

        let event = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            completed.recv(),
        )
        .await
        .expect("ordinary queued turn completion event")
        .expect("turn completed receiver closed");
        assert_eq!(event.payload.turn_id, TurnId::new("queued-ordinary"));
        assert_eq!(event.payload.status, TurnCompletionStatus::Cancelled);
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("unstarted retry published a turn.completed event"),
            _ = std::future::ready(()) => {}
        }
        tokio::select! {
            biased;
            _ = started.recv() => panic!("queued drain published a turn.started event"),
            _ = std::future::ready(()) => {}
        }
        let activity = lock_or_recover(&handle.activity);
        assert_eq!(activity.queued, 0);
        assert!(!activity.running);
        assert!(!activity.idle_publication_pending);
    }

    #[tokio::test]
    async fn restored_settings_initialization_cancels_before_lease_and_retries() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("restored-init-cancel");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("seed fallback session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store.clone(), &AgentRuntimeConfig::default(), None);
        handle
            .settings_initialized
            .store(false, Ordering::Release);
        let held_lease = store
            .lease_session(&session_id)
            .await
            .expect("hold the session lease");
        let cancelled_scope = handle.agent_scope.fork();
        let ensure = {
            let runtime = Arc::clone(&runtime);
            let handle = Arc::clone(&handle);
            let scope = cancelled_scope.clone();
            tokio::spawn(async move {
                runtime
                    .ensure_session_settings_initialized(
                        &handle,
                        runtime.root.config(),
                        &scope,
                    )
                    .await
            })
        };
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        cancelled_scope.cancel();
        let cancelled = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            ensure,
        )
        .await
        .expect("initialization cancellation must interrupt the lease wait")
        .expect("initialization task joins");
        assert!(matches!(cancelled, Err(CoreError::Cancelled)));
        assert!(!handle.settings_initialized.load(Ordering::Acquire));
        assert!(handle
            .meta()
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)
            .is_none());

        held_lease.release().await.expect("release held lease");
        let retry_scope = handle.agent_scope.fork();
        runtime
            .ensure_session_settings_initialized(
                &handle,
                runtime.root.config(),
                &retry_scope,
            )
            .await
            .expect("retry completes deferred initialization");
        assert!(handle.settings_initialized.load(Ordering::Acquire));
        let authoritative = store
            .load_session(&session_id)
            .await
            .expect("authoritative initialized metadata");
        assert_eq!(handle.meta(), authoritative);
        assert!(authoritative
            .extra
            .get(session_metadata_keys::SESSION_SETTINGS)
            .is_some());
        assert_eq!(
            handle
                .scope
                .get_local(&keys::SESSION_META)
                .expect("session meta lookup")
                .expect("session meta present"),
            authoritative
        );
    }

    #[tokio::test]
    async fn deferred_initialization_rejects_changed_frozen_role_selection() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("deferred-role-change");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let selected_role_value = serde_json::to_value(crate::config::SelectedRole {
            name: "reviewer".to_string(),
            config: crate::config::AgentRoleConfig {
                scope: crate::config::RoleScope::All,
                description: "Frozen reviewer".to_string(),
                ..crate::config::AgentRoleConfig::default()
            },
        })
        .expect("serialize selected role");
        let mut stored_meta = meta.clone();
        stored_meta.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::json!({ "agent_runtime.roles": selected_role_value }),
        );
        let store = runtime.fallback_store.clone();
        store
            .create_session(stored_meta)
            .await
            .expect("seed stored session with changed role selection");
        let (handle, _queue) =
            runtime.build_live_handle(meta.clone(), store, &AgentRuntimeConfig::default(), None);
        handle
            .settings_initialized
            .store(false, Ordering::Release);
        let scope = handle.agent_scope.fork();
        let error = runtime
            .ensure_session_settings_initialized(&handle, runtime.root.config(), &scope)
            .await
            .expect_err("changed role selection must fail deferred initialization");
        assert!(matches!(error, CoreError::Config(_)), "unexpected error: {error:?}");
        assert_eq!(handle.meta(), meta);
        assert!(!handle.settings_initialized.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn drain_producers_waits_for_pending_idle_status_publication() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let config = AgentRuntimeConfig::default();
        let session_id = SessionId::new("pending-idle-status");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let (handle, _queue) = runtime.build_live_handle(meta, store, &config, None);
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

#[cfg(test)]
mod child_inspection_tests {
    use super::*;
    use std::future::Future;
    use std::task::Poll;

    fn child_registration(child: &str, parent: &str) -> ChildConversation {
        ChildConversation {
            child_agent_id: AgentId::new(child),
            parent_agent_id: AgentId::new(parent),
            role: None,
            title: None,
            context_mode: ContextMode::Isolated,
            created_at: None,
            resumed_at: None,
        }
    }

    #[test]
    fn inspection_lineage_rejects_cycles_and_unrooted_parents() {
        let root = AgentId::new("session.agent-0");
        let descendants = registered_descendants(
            &root,
            vec![
                child_registration("agent-parent", "session.agent-0"),
                child_registration("agent-child", "agent-parent"),
                child_registration("agent-orphan", "unknown-parent"),
                child_registration("agent-cycle-a", "agent-cycle-b"),
                child_registration("agent-cycle-b", "agent-cycle-a"),
                child_registration("agent-ambiguous", "session.agent-0"),
                child_registration("agent-ambiguous", "unknown-parent"),
                child_registration("agent-under-ambiguous", "agent-ambiguous"),
            ],
        );

        let child_ids: Vec<_> = descendants
            .iter()
            .map(|registration| registration.child_agent_id.0.as_str())
            .collect();
        assert_eq!(child_ids, ["agent-child", "agent-parent"]);
    }

    #[tokio::test]
    async fn turn_lease_release_waits_for_borrowed_inspection_access() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("inspection-release-fence");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create lease-backed test session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        let lease = handle
            .store
            .lease_session(&session_id)
            .await
            .expect("acquire test turn lease");
        let turn_id = TurnId::new("inspection-release-turn");
        runtime.prepare_worker_turn(&handle, &turn_id);
        runtime.set_worker_turn_lease(&handle, &turn_id, Some(Arc::clone(&lease)));

        let access = runtime.lock_worker_turn_lease_access(&handle).await;
        let release = runtime.release_worker_turn_lease(&handle, &turn_id, Some(lease));
        tokio::pin!(release);
        let blocked = std::future::poll_fn(|context| {
            Poll::Ready(release.as_mut().poll(context).is_pending())
        })
        .await;
        assert!(blocked, "turn lease release bypassed an active inspection read");

        drop(access);
        release.await;
        assert!(
            lock_or_recover(&handle.activity).turn_lease.is_none(),
            "released turn lease remained available to later inspections"
        );
    }

    #[tokio::test]
    async fn idle_inspection_holds_lease_gate_until_standalone_release() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("inspection-acquisition-fence");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create lease-backed test session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);

        let inspection = runtime
            .acquire_child_inspection_lease(&handle)
            .await
            .expect("acquire standalone inspection lease");
        assert!(inspection.standalone);

        let turn_id = TurnId::new("inspection-acquisition-turn");
        runtime.prepare_worker_turn(&handle, &turn_id);
        let worker_runtime = Arc::clone(&runtime);
        let worker_handle = Arc::clone(&handle);
        let worker_turn_id = turn_id.clone();
        let worker = async move {
            let _access = worker_runtime
                .lock_worker_turn_lease_access(&worker_handle)
                .await;
            let lease = worker_handle
                .store
                .lease_session(&worker_handle.session_id)
                .await
                .expect("acquire worker turn lease");
            worker_runtime.set_worker_turn_lease(
                &worker_handle,
                &worker_turn_id,
                Some(Arc::clone(&lease)),
            );
            lease
        };
        tokio::pin!(worker);
        let blocked = std::future::poll_fn(|context| {
            Poll::Ready(worker.as_mut().poll(context).is_pending())
        })
        .await;
        assert!(
            blocked,
            "worker acquired a lease before standalone inspection released its fence"
        );

        inspection
            .finish::<()>(Ok(()))
            .await
            .expect("release standalone inspection lease");
        let worker_lease = worker.await;
        runtime
            .release_worker_turn_lease(&handle, &turn_id, Some(worker_lease))
            .await;
    }

    #[tokio::test]
    async fn child_inspection_cancels_while_waiting_for_lease_gate() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("inspection-cancel-fence");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create lease-backed test session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        let access = runtime.lock_worker_turn_lease_access(&handle).await;

        let inspection = runtime.acquire_child_inspection_lease(&handle);
        tokio::pin!(inspection);
        let waiting = std::future::poll_fn(|context| {
            Poll::Ready(inspection.as_mut().poll(context).is_pending())
        })
        .await;
        assert!(waiting, "inspection bypassed a held lease coordination gate");

        handle.scope.cancel();
        assert!(matches!(inspection.await, Err(CoreError::Cancelled)));
        drop(access);
    }

    async fn active_shared_lease_session(
        runtime: &Arc<RuntimeCore>,
        id: &str,
        turn: &str,
    ) -> (SessionId, Arc<SessionHandle>, Arc<dyn SessionLease>, TurnId) {
        let session_id = SessionId::new(id);
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create shared-lease test session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        let turn_id = TurnId::new(turn);
        runtime.prepare_worker_turn(&handle, &turn_id);
        let lease = handle
            .store
            .lease_session(&session_id)
            .await
            .expect("acquire active turn lease");
        runtime.set_worker_turn_lease(&handle, &turn_id, Some(Arc::clone(&lease)));
        (session_id, handle, lease, turn_id)
    }

    struct GatedReleaseLease {
        inner: Arc<dyn SessionLease>,
        release_started: watch::Sender<bool>,
        release_gate: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl SessionLease for GatedReleaseLease {
        fn session_id(&self) -> &SessionId {
            self.inner.session_id()
        }

        async fn append_message(
            &self,
            agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<()> {
            self.inner.append_message(agent_id, message).await
        }

        async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            self.inner.load_messages(agent_id).await
        }

        async fn fork_messages(
            &self,
            source_agent: &AgentId,
            target_agent: &AgentId,
        ) -> CoreResult<()> {
            self.inner.fork_messages(source_agent, target_agent).await
        }

        async fn release(&self) -> CoreResult<()> {
            self.release_started.send_replace(true);
            self.release_gate.notified().await;
            self.inner.release().await
        }
    }

    async fn gated_release_lease_session(
        runtime: &Arc<RuntimeCore>,
        id: &str,
    ) -> (
        SessionId,
        Arc<SessionHandle>,
        TurnId,
        Arc<tokio::sync::Notify>,
        tokio::sync::watch::Receiver<bool>,
    ) {
        let session_id = SessionId::new(id);
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create gated-release test session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        let inner = handle
            .store
            .lease_session(&session_id)
            .await
            .expect("acquire inner test lease");
        let (release_started, started_rx) = watch::channel(false);
        let release_gate = Arc::new(tokio::sync::Notify::new());
        let gated: Arc<dyn SessionLease> = Arc::new(GatedReleaseLease {
            inner,
            release_started,
            release_gate: Arc::clone(&release_gate),
        });
        let turn_id = TurnId::new(format!("{id}-turn"));
        runtime.prepare_worker_turn(&handle, &turn_id);
        runtime.set_worker_turn_lease(&handle, &turn_id, Some(gated));
        (session_id, handle, turn_id, release_gate, started_rx)
    }

    #[tokio::test]
    async fn shared_worker_lease_tracks_participants_and_later_turn_joins() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, lease, turn_id) =
            active_shared_lease_session(&runtime, "shared-lease-join", "turn-one").await;

        let participant = runtime
            .acquire_worker_lease_participant(&handle)
            .expect("background participant joins the active turn lease");
        assert!(Arc::ptr_eq(participant.lease(), &lease));
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 2);
            assert!(activity.turn_lease.is_some());
        }

        runtime
            .release_worker_turn_lease(&handle, &turn_id, Some(lease))
            .await;
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 1);
            assert!(activity.turn_lease.is_some());
            assert!(activity.turn_lease_participant.is_none());
        }

        let joined_turn = TurnId::new("turn-two");
        runtime.prepare_worker_turn(&handle, &joined_turn);
        let turn_scope = handle.agent_scope.fork_pinned();
        let joined = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.acquire_turn_lease(&turn_scope, &handle, &joined_turn),
        )
        .await
        .expect("a later same-session turn must join the shared lease without store acquisition");
        let joined_lease = match joined {
            crate::turn::LeaseAcquisition::Acquired(lease) => lease,
            _ => panic!("later turn did not join the active shared lease"),
        };
        assert!(Arc::ptr_eq(&joined_lease, participant.lease()));
        assert_eq!(lock_or_recover(&handle.activity).lease_participants, 2);

        runtime
            .release_worker_turn_lease(&handle, &joined_turn, Some(joined_lease))
            .await;
        assert_eq!(lock_or_recover(&handle.activity).lease_participants, 1);

        participant.release().await.expect("release last participant");
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 0);
            assert!(activity.turn_lease.is_none());
        }
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("last participant release must free the store lease")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    #[tokio::test]
    async fn shared_worker_lease_drop_keeps_lease_until_last_participant_and_releases_on_abort() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, lease, turn_id) =
            active_shared_lease_session(&runtime, "shared-lease-drop", "turn-drop").await;
        let first = runtime
            .acquire_worker_lease_participant(&handle)
            .expect("first background participant");
        let second = runtime
            .acquire_worker_lease_participant(&handle)
            .expect("second background participant");
        runtime
            .release_worker_turn_lease(&handle, &turn_id, Some(lease))
            .await;
        assert_eq!(lock_or_recover(&handle.activity).lease_participants, 2);

        drop(first);
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 1);
            assert!(activity.turn_lease.is_some());
        }

        let task = tokio::spawn(async move {
            let _token = second;
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
        task.abort();
        let _ = task.await;
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 0);
            assert!(activity.turn_lease.is_none());
        }
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("cancellation drop of the last participant must free the store lease")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    #[tokio::test]
    async fn shared_worker_lease_panic_release_preserves_background_and_fences_last_release() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, lease, turn_id) =
            active_shared_lease_session(&runtime, "shared-lease-panic", "turn-panic").await;
        let participant = runtime
            .acquire_worker_lease_participant(&handle)
            .expect("background participant");
        runtime
            .release_worker_turn_lease(&handle, &turn_id, None)
            .await;
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 1);
            assert!(activity.turn_lease.is_some());
        }

        let access = runtime.lock_worker_turn_lease_access(&handle).await;
        let release = participant.release();
        tokio::pin!(release);
        let blocked = std::future::poll_fn(|context| {
            Poll::Ready(release.as_mut().poll(context).is_pending())
        })
        .await;
        assert!(blocked, "last participant release bypassed an active inspection fence");
        drop(access);
        release.await.expect("fenced release of last participant");
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 0);
            assert!(activity.turn_lease.is_none());
        }
        drop(lease);
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("fenced release must free the store lease")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    #[tokio::test]
    async fn close_and_drain_wait_for_pending_last_lease_release() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, turn_id, release_gate, mut started_rx) =
            gated_release_lease_session(&runtime, "gated-last-release").await;
        let participant = runtime
            .acquire_worker_lease_participant(&handle)
            .expect("background participant");
        runtime
            .release_worker_turn_lease(&handle, &turn_id, None)
            .await;
        assert_eq!(lock_or_recover(&handle.activity).lease_participants, 1);

        let release_task = tokio::spawn(async move { participant.release().await });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            started_rx.wait_for(|started| *started),
        )
        .await
        .expect("gated last release must start")
        .expect("release-start watch");
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 0);
            assert_eq!(activity.lease_releases_in_progress, 1);
        }
        assert!(
            !runtime.workers_idle(),
            "runtime drain observed zero before the last backend release finished"
        );
        let close_runtime = Arc::clone(&runtime);
        let close_handle = Arc::clone(&handle);
        let close_task = tokio::spawn(async move {
            close_runtime.settle_closed_session(&close_handle).await
        });
        tokio::task::yield_now().await;
        assert!(
            !close_task.is_finished(),
            "session close observed zero before the last backend release finished"
        );

        release_gate.notify_one();
        release_task
            .await
            .expect("release task join")
            .expect("release participant");
        close_task
            .await
            .expect("close task join")
            .expect("settle closed session");
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 0);
            assert_eq!(activity.lease_releases_in_progress, 0);
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.wait_workers_idle(),
        )
        .await
        .expect("drain must wake after the last backend release finished")
        .expect("workers drained");
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("completed release must free the store lease")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    #[tokio::test]
    async fn cancelling_pending_last_lease_release_clears_drain_gate_and_wakes_close() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, turn_id, _release_gate, mut started_rx) =
            gated_release_lease_session(&runtime, "cancelled-last-release").await;
        let participant = runtime
            .acquire_worker_lease_participant(&handle)
            .expect("background participant");
        runtime
            .release_worker_turn_lease(&handle, &turn_id, None)
            .await;

        let release_task = tokio::spawn(async move { participant.release().await });
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            started_rx.wait_for(|started| *started),
        )
        .await
        .expect("gated last release must start")
        .expect("release-start watch");
        let close_runtime = Arc::clone(&runtime);
        let close_handle = Arc::clone(&handle);
        let close_task = tokio::spawn(async move {
            close_runtime.settle_closed_session(&close_handle).await
        });
        tokio::task::yield_now().await;
        assert!(!close_task.is_finished());

        release_task.abort();
        let _ = release_task.await;
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_participants, 0);
            assert_eq!(activity.lease_releases_in_progress, 0);
        }
        close_task
            .await
            .expect("close task join")
            .expect("cancelled release must wake close drain");
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.wait_workers_idle(),
        )
        .await
        .expect("drain must wake after a cancelled last release")
        .expect("workers drained");
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("dropped release handles must free the store lease")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    fn summary_facts(
        summary: &SubagentSummary,
    ) -> (bool, Option<String>, Option<bool>, Option<bool>) {
        (
            summary.running,
            summary.task_summary.clone(),
            summary.failed,
            summary.retryable,
        )
    }

    #[tokio::test]
    async fn list_and_view_share_running_and_recovery_summary_facts() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("inspection-recovery-summary");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store.clone(), &AgentRuntimeConfig::default(), None);
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        let root_agent = root_agent_id(&session_id);
        let retryable_child = AgentId::new("child-retryable");
        let missing_child = AgentId::new("child-missing");
        let completed_child = AgentId::new("child-completed");
        let lease = store.lease_session(&session_id).await.expect("lease session");
        for child_id in [&retryable_child, &missing_child, &completed_child] {
            lease
                .register_child_conversation(&ChildConversation {
                    child_agent_id: (*child_id).clone(),
                    parent_agent_id: root_agent.clone(),
                    role: None,
                    title: None,
                    context_mode: ContextMode::Isolated,
                    created_at: None,
                    resumed_at: None,
                })
                .await
                .expect("register child");
        }

        let input_anchor = TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: retryable_child.clone(),
            turn_id: TurnId::new("child-retryable-turn"),
            record_id: "child-retryable-input".to_string(),
            root_record_id: "root-exec".to_string(),
            parent_record_id: Some("root-exec".to_string()),
            parent_agent_id: Some(root_agent.clone()),
            kind: TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        };
        let mut input_message = DialogMessage::user("retryable task", 1);
        input_message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(&input_anchor).expect("serialize anchor"),
        );
        lease
            .append_message(&retryable_child, input_message.clone())
            .await
            .expect("append child input");
        let history = vec![input_message];

        let mut retryable_record = base_test_recovery_record(
            &session_id,
            &retryable_child,
            AgentLaunchKind::Direct,
            Some(root_agent.clone()),
        );
        retryable_record.latest_request_anchor = Some(input_anchor.clone());
        retryable_record.history_binding =
            crate::recovery::history_binding(&history).expect("history binding");
        retryable_record.phase = rcode_protocol::AgentRecoveryPhase::Terminal;
        retryable_record.terminal_outcome = Some(rcode_protocol::AgentTerminalOutcome {
            status: TurnCompletionStatus::Failed,
            retryable_interruption: true,
        });
        retryable_record.retry = rcode_protocol::AgentRetryState {
            remaining_budget: 1,
            remaining_iterations: 1,
            eligible: true,
            block_reason: None,
            provenance: Some(AgentRetryProvenance {
                original_input_anchor: input_anchor.clone(),
                attempt_turn_id: input_anchor.turn_id.clone(),
                attempt_record_id: input_anchor.record_id.clone(),
                parent_record_id: input_anchor.parent_record_id.clone(),
                parent_agent_id: input_anchor.parent_agent_id.clone(),
            }),
        };
        lease
            .store_agent_recovery(&retryable_child, &retryable_record)
            .await
            .expect("store retryable recovery");

        let mut completed_record = base_test_recovery_record(
            &session_id,
            &completed_child,
            AgentLaunchKind::Direct,
            Some(root_agent.clone()),
        );
        completed_record.phase = rcode_protocol::AgentRecoveryPhase::Terminal;
        completed_record.terminal_outcome = Some(rcode_protocol::AgentTerminalOutcome {
            status: TurnCompletionStatus::Completed,
            retryable_interruption: false,
        });
        lease
            .store_agent_recovery(&completed_child, &completed_record)
            .await
            .expect("store completed recovery");
        lease.release().await.expect("release setup lease");

        let expected: [(&AgentId, (bool, Option<String>, Option<bool>, Option<bool>)); 3] = [
            (
                &retryable_child,
                (false, None, Some(true), Some(true)),
            ),
            (&missing_child, (false, None, None, None)),
            (
                &completed_child,
                (false, None, Some(false), Some(false)),
            ),
        ];
        let summaries = runtime
            .list_subagents(&session_id)
            .await
            .expect("list subagents")
            .expect("subagent listing supported");
        assert_eq!(summaries.len(), expected.len());
        for (child_id, facts) in expected {
            let listed = summaries
                .iter()
                .find(|summary| &summary.child_agent_id == child_id)
                .expect("listed child summary");
            assert_eq!(summary_facts(listed), facts);
            let viewed = runtime
                .inspect_subagent(&session_id, child_id)
                .await
                .expect("inspect subagent")
                .expect("registered child view");
            assert_eq!(summary_facts(&viewed.summary), facts);
        }

        let active = handle.child_displays.begin(
            &session_id,
            retryable_child.clone(),
            Some("active task".to_string()),
            TurnId::new("active-child-turn"),
            None,
            &[],
            false,
            None,
        );
        let listed_active = runtime
            .list_subagents(&session_id)
            .await
            .expect("list subagents")
            .expect("subagent listing supported")
            .into_iter()
            .find(|summary| summary.child_agent_id == retryable_child)
            .expect("listed active child");
        assert_eq!(
            summary_facts(&listed_active),
            (
                true,
                Some("active task".to_string()),
                None,
                None,
            )
        );
        let viewed_active = runtime
            .inspect_subagent(&session_id, &retryable_child)
            .await
            .expect("inspect active subagent")
            .expect("registered active child view");
        assert_eq!(summary_facts(&viewed_active.summary), summary_facts(&listed_active));
        drop(active);
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    use rcode_protocol::TURN_DISPLAY_ANCHOR_KEY;
    use std::sync::atomic::AtomicUsize;

    fn display_anchor(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &str,
        record_id: &str,
        root_record_id: &str,
        parent: Option<(&AgentId, &str)>,
        kind: TurnDisplayAnchorKind,
        root_reply_ordinal: Option<u64>,
    ) -> TurnDisplayAnchor {
        TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: TurnId::new(turn_id),
            record_id: record_id.to_string(),
            root_record_id: root_record_id.to_string(),
            parent_record_id: parent.map(|(_, record_id)| record_id.to_string()),
            parent_agent_id: parent.map(|(agent_id, _)| agent_id.clone()),
            kind,
            root_reply_ordinal,
            interval_index: None,
        }
    }

    fn anchored_message(mut message: DialogMessage, anchor: TurnDisplayAnchor) -> DialogMessage {
        message.extra.insert(
            TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(anchor).expect("serialize test anchor"),
        );
        message
    }

    fn root_input(
        session_id: &SessionId,
        root_agent_id: &AgentId,
        turn_id: &str,
        record_id: &str,
    ) -> DialogMessage {
        anchored_message(
            DialogMessage::user(format!("task-{record_id}"), 1),
            display_anchor(
                session_id,
                root_agent_id,
                turn_id,
                record_id,
                record_id,
                None,
                TurnDisplayAnchorKind::ExecutionInput,
                None,
            ),
        )
    }

    fn child_input(
        session_id: &SessionId,
        child_agent_id: &AgentId,
        parent_agent_id: &AgentId,
        turn_id: &str,
        record_id: &str,
        root_record_id: &str,
        parent_record_id: &str,
    ) -> DialogMessage {
        anchored_message(
            DialogMessage::user(format!("task-{record_id}"), 1),
            display_anchor(
                session_id,
                child_agent_id,
                turn_id,
                record_id,
                root_record_id,
                Some((parent_agent_id, parent_record_id)),
                TurnDisplayAnchorKind::ExecutionInput,
                None,
            ),
        )
    }

    fn child_final(
        session_id: &SessionId,
        child_agent_id: &AgentId,
        parent_agent_id: &AgentId,
        turn_id: &str,
        record_id: &str,
        root_record_id: &str,
        parent_record_id: &str,
        ordinal: u64,
        content: &str,
    ) -> DialogMessage {
        anchored_message(
            DialogMessage::assistant(content, Vec::new(), 2),
            display_anchor(
                session_id,
                child_agent_id,
                turn_id,
                record_id,
                root_record_id,
                Some((parent_agent_id, parent_record_id)),
                TurnDisplayAnchorKind::FinalReply,
                Some(ordinal),
            ),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn indexed_child_final(
        session_id: &SessionId,
        child_agent_id: &AgentId,
        parent_agent_id: &AgentId,
        turn_id: &str,
        record_id: &str,
        root_record_id: &str,
        parent_record_id: &str,
        ordinal: u64,
        interval_index: u32,
        content: &str,
    ) -> DialogMessage {
        let mut anchor = display_anchor(
            session_id,
            child_agent_id,
            turn_id,
            record_id,
            root_record_id,
            Some((parent_agent_id, parent_record_id)),
            TurnDisplayAnchorKind::FinalReply,
            Some(ordinal),
        );
        anchor.interval_index = Some(interval_index);
        anchored_message(
            DialogMessage::assistant(content, Vec::new(), 2),
            anchor,
        )
    }

    async fn new_replay_session(
        id: &str,
    ) -> (Arc<RuntimeCore>, SessionId, AgentId, Arc<dyn SessionLease>) {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new(id);
        runtime
            .fallback_store
            .create_session(SessionMeta {
                session_id: session_id.clone(),
                directory: None,
                title: None,
                created_at_ms: 1,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            })
            .await
            .expect("create fallback session");
        let root_agent_id = root_agent_id(&session_id);
        let lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("acquire fixture lease");
        (runtime, session_id, root_agent_id, lease)
    }

    async fn register_child(lease: &dyn SessionLease, child: &AgentId, parent: &AgentId) {
        let registered = lease
            .register_child_conversation(&ChildConversation {
                child_agent_id: child.clone(),
                parent_agent_id: parent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            })
            .await
            .expect("register child");
        assert!(registered);
    }

    async fn append_child_execution(
        lease: &dyn SessionLease,
        session_id: &SessionId,
        child: &AgentId,
        parent: &AgentId,
        turn_id: &str,
        record_id: &str,
        root_record_id: &str,
        parent_record_id: &str,
        ordinal: u64,
        content: &str,
    ) {
        register_child(lease, child, parent).await;
        lease
            .append_message(
                child,
                child_input(
                    session_id,
                    child,
                    parent,
                    turn_id,
                    record_id,
                    root_record_id,
                    parent_record_id,
                ),
            )
            .await
            .expect("append child task");
        lease
            .append_message(
                child,
                child_final(
                    session_id,
                    child,
                    parent,
                    turn_id,
                    record_id,
                    root_record_id,
                    parent_record_id,
                    ordinal,
                    content,
                ),
            )
            .await
            .expect("append child final");
    }

    fn retry_link(
        original_input_anchor: &TurnDisplayAnchor,
        attempt_turn_id: &str,
        attempt_record_id: &str,
        parent: Option<(&AgentId, &str)>,
    ) -> AgentRetryProvenance {
        AgentRetryProvenance {
            original_input_anchor: original_input_anchor.clone(),
            attempt_turn_id: TurnId::new(attempt_turn_id),
            attempt_record_id: attempt_record_id.to_string(),
            parent_record_id: parent.map(|(_, record_id)| record_id.to_string()),
            parent_agent_id: parent.map(|(agent_id, _)| agent_id.clone()),
        }
    }

    async fn store_retry_recovery(
        lease: &dyn SessionLease,
        session_id: &SessionId,
        agent_id: &AgentId,
        launch_kind: AgentLaunchKind,
        parent_agent_id: Option<AgentId>,
        retry_links: Vec<AgentRetryProvenance>,
        legacy_provenance: Option<AgentRetryProvenance>,
    ) {
        let mut record =
            base_test_recovery_record(session_id, agent_id, launch_kind, parent_agent_id);
        record.retry_links = retry_links;
        record.retry.provenance = legacy_provenance;
        lease
            .store_agent_recovery(agent_id, &record)
            .await
            .expect("store recovery record");
    }

    #[tokio::test]
    async fn replay_orders_retries_after_original_input_and_retains_root_retries_at_zero_limit() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-root-retries").await;
        let root_input_anchor = display_anchor(
            &session_id,
            &root_agent_id,
            "root-turn-1",
            "root-input-1",
            "root-input-1",
            None,
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        let root_input_message = root_input(&session_id, &root_agent_id, "root-turn-1", "root-input-1");
        let root_retry_final = anchored_message(
            DialogMessage::assistant("retry answer", Vec::new(), 2),
            display_anchor(
                &session_id,
                &root_agent_id,
                "root-turn-2",
                "root-attempt-2",
                "root-attempt-2",
                None,
                TurnDisplayAnchorKind::FinalReply,
                None,
            ),
        );
        for message in [&root_input_message, &root_retry_final] {
            lease
                .append_message(&root_agent_id, message.clone())
                .await
                .expect("append root history");
        }
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &root_agent_id,
            AgentLaunchKind::Root,
            None,
            vec![retry_link(
                &root_input_anchor,
                "root-turn-2",
                "root-attempt-2",
                None,
            )],
            None,
        )
        .await;

        let original_child = AgentId::new("original-child");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &original_child,
            &root_agent_id,
            "original-turn",
            "original-exec",
            "root-input-1",
            "root-input-1",
            10,
            "original-child-reply",
        )
        .await;
        let retry_child = AgentId::new("retry-child");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &retry_child,
            &root_agent_id,
            "retry-child-turn",
            "retry-child-exec",
            "root-attempt-2",
            "root-attempt-2",
            1,
            "retry-child-reply",
        )
        .await;
        lease.release().await.expect("release fixture lease");

        let expected_root_retries = vec![SessionReplayRootRetry {
            original_record_id: "root-input-1".to_string(),
            attempt_record_id: "root-attempt-2".to_string(),
            attempt_turn_id: TurnId::new("root-turn-2"),
        }];
        let root_only = runtime
            .load_session_replay(&session_id, 0)
            .await
            .expect("load root-only replay")
            .expect("runtime supports replay");
        assert!(root_only.child_replies.is_empty());
        assert_eq!(root_only.root_retries, expected_root_retries);

        let replay = runtime
            .load_session_replay(&session_id, 10)
            .await
            .expect("load replay")
            .expect("runtime supports replay");
        assert_eq!(replay.root_retries, expected_root_retries);
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| reply.content.as_str())
                .collect::<Vec<_>>(),
            vec!["original-child-reply", "retry-child-reply"]
        );
        assert_eq!(replay.child_replies[1].anchor.root_record_id, "root-attempt-2");
    }

    #[tokio::test]
    async fn replay_authenticates_child_retry_links_legacy_provenance_and_nested_retry_parents() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-child-retry-links").await;
        let root_input_anchor = display_anchor(
            &session_id,
            &root_agent_id,
            "root-turn-1",
            "root-input-1",
            "root-input-1",
            None,
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        lease
            .append_message(
                &root_agent_id,
                root_input(&session_id, &root_agent_id, "root-turn-1", "root-input-1"),
            )
            .await
            .expect("append root input");
        lease
            .append_message(
                &root_agent_id,
                anchored_message(
                    DialogMessage::assistant("root retry", Vec::new(), 2),
                    display_anchor(
                        &session_id,
                        &root_agent_id,
                        "root-turn-2",
                        "root-attempt-2",
                        "root-attempt-2",
                        None,
                        TurnDisplayAnchorKind::FinalReply,
                        None,
                    ),
                ),
            )
            .await
            .expect("append root retry final");
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &root_agent_id,
            AgentLaunchKind::Root,
            None,
            vec![retry_link(
                &root_input_anchor,
                "root-turn-2",
                "root-attempt-2",
                None,
            )],
            None,
        )
        .await;

        let child = AgentId::new("retry-child");
        register_child(lease.as_ref(), &child, &root_agent_id).await;
        let child_input_anchor = display_anchor(
            &session_id,
            &child,
            "child-turn-1",
            "child-input",
            "root-input-1",
            Some((&root_agent_id, "root-input-1")),
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        lease
            .append_message(
                &child,
                child_input(
                    &session_id,
                    &child,
                    &root_agent_id,
                    "child-turn-1",
                    "child-input",
                    "root-input-1",
                    "root-input-1",
                ),
            )
            .await
            .expect("append child input");
        lease
            .append_message(
                &child,
                child_final(
                    &session_id,
                    &child,
                    &root_agent_id,
                    "child-turn-2",
                    "child-attempt",
                    "root-attempt-2",
                    "root-attempt-2",
                    1,
                    "child-retry-reply",
                ),
            )
            .await
            .expect("append child retry final");
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &child,
            AgentLaunchKind::Direct,
            Some(root_agent_id.clone()),
            vec![retry_link(
                &child_input_anchor,
                "child-turn-2",
                "child-attempt",
                Some((&root_agent_id, "root-attempt-2")),
            )],
            None,
        )
        .await;

        let nested = AgentId::new("nested-child");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &nested,
            &child,
            "nested-turn",
            "nested-exec",
            "root-attempt-2",
            "child-attempt",
            2,
            "nested-retry-reply",
        )
        .await;

        let legacy = AgentId::new("legacy-child");
        register_child(lease.as_ref(), &legacy, &root_agent_id).await;
        let legacy_input_anchor = display_anchor(
            &session_id,
            &legacy,
            "legacy-turn-1",
            "legacy-input",
            "root-input-1",
            Some((&root_agent_id, "root-input-1")),
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        lease
            .append_message(
                &legacy,
                child_input(
                    &session_id,
                    &legacy,
                    &root_agent_id,
                    "legacy-turn-1",
                    "legacy-input",
                    "root-input-1",
                    "root-input-1",
                ),
            )
            .await
            .expect("append legacy input");
        lease
            .append_message(
                &legacy,
                child_final(
                    &session_id,
                    &legacy,
                    &root_agent_id,
                    "legacy-turn-2",
                    "legacy-attempt",
                    "root-input-1",
                    "root-input-1",
                    3,
                    "legacy-retry-reply",
                ),
            )
            .await
            .expect("append legacy final");
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &legacy,
            AgentLaunchKind::Direct,
            Some(root_agent_id.clone()),
            Vec::new(),
            Some(retry_link(
                &legacy_input_anchor,
                "legacy-turn-2",
                "legacy-attempt",
                Some((&root_agent_id, "root-input-1")),
            )),
        )
        .await;
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 10)
            .await
            .expect("load replay")
            .expect("runtime supports replay");
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| reply.content.as_str())
                .collect::<Vec<_>>(),
            vec![
                "legacy-retry-reply",
                "child-retry-reply",
                "nested-retry-reply"
            ]
        );
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| reply.anchor.record_id.as_str())
                .collect::<Vec<_>>(),
            vec!["legacy-attempt", "child-attempt", "nested-exec"]
        );
    }

    #[tokio::test]
    async fn replay_rejects_colliding_forged_and_foreign_retry_evidence() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-retry-rejections").await;
        let root_input_anchor = display_anchor(
            &session_id,
            &root_agent_id,
            "root-turn-1",
            "root-input-1",
            "root-input-1",
            None,
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        lease
            .append_message(
                &root_agent_id,
                root_input(&session_id, &root_agent_id, "root-turn-1", "root-input-1"),
            )
            .await
            .expect("append root input");
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &root_agent_id,
            AgentLaunchKind::Root,
            None,
            vec![retry_link(
                &root_input_anchor,
                "root-attempt-turn",
                "shared-attempt",
                None,
            )],
            None,
        )
        .await;

        let colliding = AgentId::new("colliding");
        register_child(lease.as_ref(), &colliding, &root_agent_id).await;
        let colliding_input_anchor = display_anchor(
            &session_id,
            &colliding,
            "colliding-turn-1",
            "colliding-input",
            "root-input-1",
            Some((&root_agent_id, "root-input-1")),
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        lease
            .append_message(
                &colliding,
                child_input(
                    &session_id,
                    &colliding,
                    &root_agent_id,
                    "colliding-turn-1",
                    "colliding-input",
                    "root-input-1",
                    "root-input-1",
                ),
            )
            .await
            .expect("append colliding input");
        lease
            .append_message(
                &colliding,
                child_final(
                    &session_id,
                    &colliding,
                    &root_agent_id,
                    "colliding-attempt-turn",
                    "shared-attempt",
                    "root-input-1",
                    "root-input-1",
                    1,
                    "colliding-retry-reply",
                ),
            )
            .await
            .expect("append colliding final");
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &colliding,
            AgentLaunchKind::Direct,
            Some(root_agent_id.clone()),
            vec![retry_link(
                &colliding_input_anchor,
                "colliding-attempt-turn",
                "shared-attempt",
                Some((&root_agent_id, "root-input-1")),
            )],
            None,
        )
        .await;

        let forged = AgentId::new("forged-binding");
        register_child(lease.as_ref(), &forged, &root_agent_id).await;
        lease
            .append_message(
                &forged,
                child_input(
                    &session_id,
                    &forged,
                    &root_agent_id,
                    "forged-turn-1",
                    "forged-input",
                    "root-input-1",
                    "root-input-1",
                ),
            )
            .await
            .expect("append forged input");
        lease
            .append_message(
                &forged,
                child_final(
                    &session_id,
                    &forged,
                    &root_agent_id,
                    "forged-attempt-turn",
                    "forged-attempt",
                    "root-input-1",
                    "root-input-1",
                    2,
                    "forged-binding-reply",
                ),
            )
            .await
            .expect("append forged final");
        let forged_anchor = display_anchor(
            &session_id,
            &forged,
            "forged-turn-1",
            "forged-input",
            "root-input-1",
            Some((&root_agent_id, "wrong-parent-record")),
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &forged,
            AgentLaunchKind::Direct,
            Some(root_agent_id.clone()),
            vec![retry_link(
                &forged_anchor,
                "forged-attempt-turn",
                "forged-attempt",
                Some((&root_agent_id, "wrong-parent-record")),
            )],
            None,
        )
        .await;

        let foreign = AgentId::new("foreign-parent");
        register_child(lease.as_ref(), &foreign, &root_agent_id).await;
        let foreign_input_anchor = display_anchor(
            &session_id,
            &foreign,
            "foreign-turn-1",
            "foreign-input",
            "root-input-1",
            Some((&root_agent_id, "root-input-1")),
            TurnDisplayAnchorKind::ExecutionInput,
            None,
        );
        lease
            .append_message(
                &foreign,
                child_input(
                    &session_id,
                    &foreign,
                    &root_agent_id,
                    "foreign-turn-1",
                    "foreign-input",
                    "root-input-1",
                    "root-input-1",
                ),
            )
            .await
            .expect("append foreign input");
        lease
            .append_message(
                &foreign,
                child_final(
                    &session_id,
                    &foreign,
                    &root_agent_id,
                    "foreign-attempt-turn",
                    "foreign-attempt",
                    "unknown-root",
                    "unknown-root",
                    3,
                    "foreign-parent-reply",
                ),
            )
            .await
            .expect("append foreign final");
        store_retry_recovery(
            lease.as_ref(),
            &session_id,
            &foreign,
            AgentLaunchKind::Direct,
            Some(root_agent_id.clone()),
            vec![retry_link(
                &foreign_input_anchor,
                "foreign-attempt-turn",
                "foreign-attempt",
                Some((&root_agent_id, "unknown-root")),
            )],
            None,
        )
        .await;
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 10)
            .await
            .expect("load replay")
            .expect("runtime supports replay");
        assert!(replay.root_retries.is_empty());
        assert!(replay.child_replies.is_empty());
    }

    #[tokio::test]
    async fn replay_groups_nested_replies_by_root_order_and_caps_latest_without_metrics() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-grouping").await;
        let root_a = root_input(&session_id, &root_agent_id, "reused-turn", "root-a");
        let root_a_final = anchored_message(
            DialogMessage::assistant("root answer", Vec::new(), 2),
            display_anchor(
                &session_id,
                &root_agent_id,
                "reused-turn",
                "root-a",
                "root-a",
                None,
                TurnDisplayAnchorKind::FinalReply,
                None,
            ),
        );
        let root_b = root_input(&session_id, &root_agent_id, "reused-turn", "root-b");
        for message in [&root_a, &root_a_final, &root_b] {
            lease
                .append_message(&root_agent_id, message.clone())
                .await
                .expect("append root history");
        }

        let child_a = AgentId::new("child-a");
        let child_b = AgentId::new("child-b");
        let grandchild = AgentId::new("grandchild");
        let child_c = AgentId::new("child-c");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &child_a,
            &root_agent_id,
            "child-turn-a",
            "child-a-exec",
            "root-a",
            "root-a",
            2,
            "reply-a2",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &child_b,
            &root_agent_id,
            "child-turn-b",
            "child-b-exec",
            "root-a",
            "root-a",
            1,
            "reply-a1",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &grandchild,
            &child_a,
            "grandchild-turn",
            "grandchild-exec",
            "root-a",
            "child-a-exec",
            3,
            "reply-a3",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &child_c,
            &root_agent_id,
            "child-turn-c",
            "child-c-exec",
            "root-b",
            "root-b",
            1,
            "reply-b1",
        )
        .await;
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 3)
            .await
            .expect("load replay")
            .expect("runtime supports replay");
        assert_eq!(replay.root_messages, vec![root_a, root_a_final, root_b]);
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| reply.content.as_str())
                .collect::<Vec<_>>(),
            vec!["reply-a2", "reply-a3", "reply-b1"]
        );
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| {
                    (
                        reply.anchor.root_record_id.as_str(),
                        reply.anchor.root_reply_ordinal.unwrap(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![("root-a", 2), ("root-a", 3), ("root-b", 1)]
        );

        let empty_replay = runtime
            .load_session_replay(&session_id, 0)
            .await
            .expect("load root-only replay")
            .expect("runtime supports replay");
        assert!(empty_replay.child_replies.is_empty());
        assert_eq!(empty_replay.root_messages, replay.root_messages);

        let error = runtime
            .load_session_replay(&session_id, MAX_SESSION_REPLAY_CHILD_REPLIES + 1)
            .await
            .expect_err("oversized replay limit must fail");
        assert!(matches!(
            error,
            CoreError::LimitExceeded {
                resource,
                limit: MAX_SESSION_REPLAY_CHILD_REPLIES
            } if resource == "session_replay_child_replies"
        ));
    }

    #[tokio::test]
    async fn replay_allows_multiple_indexed_replies_per_execution_and_rejects_duplicate_index() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-indexed-replies").await;
        let root = root_input(&session_id, &root_agent_id, "root-turn", "root-exec");
        lease
            .append_message(&root_agent_id, root)
            .await
            .expect("append root input");

        let child = AgentId::new("indexed-child");
        register_child(lease.as_ref(), &child, &root_agent_id).await;
        lease
            .append_message(
                &child,
                child_input(
                    &session_id,
                    &child,
                    &root_agent_id,
                    "child-turn",
                    "child-exec",
                    "root-exec",
                    "root-exec",
                ),
            )
            .await
            .expect("append indexed child task");
        for (ordinal, interval_index, content) in [
            (1, 0, "first indexed reply"),
            (2, 1, "second indexed reply"),
        ] {
            lease
                .append_message(
                    &child,
                    indexed_child_final(
                        &session_id,
                        &child,
                        &root_agent_id,
                        "child-turn",
                        "child-exec",
                        "root-exec",
                        "root-exec",
                        ordinal,
                        interval_index,
                        content,
                    ),
                )
                .await
                .expect("append indexed child reply");
        }

        let duplicate = AgentId::new("duplicate-indexed-child");
        register_child(lease.as_ref(), &duplicate, &root_agent_id).await;
        lease
            .append_message(
                &duplicate,
                child_input(
                    &session_id,
                    &duplicate,
                    &root_agent_id,
                    "duplicate-turn",
                    "duplicate-exec",
                    "root-exec",
                    "root-exec",
                ),
            )
            .await
            .expect("append duplicate-index child task");
        for (ordinal, content) in [(3, "duplicate first"), (4, "duplicate second")] {
            lease
                .append_message(
                    &duplicate,
                    indexed_child_final(
                        &session_id,
                        &duplicate,
                        &root_agent_id,
                        "duplicate-turn",
                        "duplicate-exec",
                        "root-exec",
                        "root-exec",
                        ordinal,
                        0,
                        content,
                    ),
                )
                .await
                .expect("append duplicate-index child reply");
        }
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 10)
            .await
            .expect("load indexed replay")
            .expect("runtime supports replay");
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| reply.content.as_str())
                .collect::<Vec<_>>(),
            vec!["first indexed reply", "second indexed reply"]
        );
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| (
                    reply.anchor.record_id.as_str(),
                    reply.anchor.interval_index,
                    reply.anchor.root_reply_ordinal,
                ))
                .collect::<Vec<_>>(),
            vec![
                ("child-exec", Some(0), Some(1)),
                ("child-exec", Some(1), Some(2)),
            ]
        );
    }

    #[tokio::test]
    async fn replay_rejects_unregistered_copied_duplicate_malformed_and_unanchored_lineage() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-filtering").await;
        let root = root_input(&session_id, &root_agent_id, "root-turn", "root-exec");
        lease
            .append_message(&root_agent_id, root.clone())
            .await
            .expect("append root input");

        let copied = AgentId::new("copied");
        register_child(lease.as_ref(), &copied, &root_agent_id).await;
        lease
            .append_message(&copied, root.clone())
            .await
            .expect("append copied root anchor");
        let root_final = anchored_message(
            DialogMessage::assistant("copied root answer", Vec::new(), 2),
            display_anchor(
                &session_id,
                &root_agent_id,
                "root-turn",
                "root-exec",
                "root-exec",
                None,
                TurnDisplayAnchorKind::FinalReply,
                None,
            ),
        );
        lease
            .append_message(&copied, root_final)
            .await
            .expect("append copied root final");

        let unregistered = AgentId::new("unregistered");
        lease
            .append_message(
                &unregistered,
                child_input(
                    &session_id,
                    &unregistered,
                    &root_agent_id,
                    "unregistered-turn",
                    "unregistered-exec",
                    "root-exec",
                    "root-exec",
                ),
            )
            .await
            .expect("append unregistered task");
        lease
            .append_message(
                &unregistered,
                child_final(
                    &session_id,
                    &unregistered,
                    &root_agent_id,
                    "unregistered-turn",
                    "unregistered-exec",
                    "root-exec",
                    "root-exec",
                    10,
                    "unregistered answer",
                ),
            )
            .await
            .expect("append unregistered final");

        let duplicate_input = AgentId::new("duplicate-input");
        register_child(lease.as_ref(), &duplicate_input, &root_agent_id).await;
        let duplicate_task = child_input(
            &session_id,
            &duplicate_input,
            &root_agent_id,
            "duplicate-input-turn",
            "duplicate-input-exec",
            "root-exec",
            "root-exec",
        );
        for _ in 0..2 {
            lease
                .append_message(&duplicate_input, duplicate_task.clone())
                .await
                .expect("append duplicate child task");
        }
        lease
            .append_message(
                &duplicate_input,
                child_final(
                    &session_id,
                    &duplicate_input,
                    &root_agent_id,
                    "duplicate-input-turn",
                    "duplicate-input-exec",
                    "root-exec",
                    "root-exec",
                    11,
                    "duplicate input answer",
                ),
            )
            .await
            .expect("append duplicate input final");

        let duplicate_final = AgentId::new("duplicate-final");
        register_child(lease.as_ref(), &duplicate_final, &root_agent_id).await;
        lease
            .append_message(
                &duplicate_final,
                child_input(
                    &session_id,
                    &duplicate_final,
                    &root_agent_id,
                    "duplicate-final-turn",
                    "duplicate-final-exec",
                    "root-exec",
                    "root-exec",
                ),
            )
            .await
            .expect("append duplicate final task");
        for ordinal in [12, 13] {
            lease
                .append_message(
                    &duplicate_final,
                    child_final(
                        &session_id,
                        &duplicate_final,
                        &root_agent_id,
                        "duplicate-final-turn",
                        "duplicate-final-exec",
                        "root-exec",
                        "root-exec",
                        ordinal,
                        "duplicate final answer",
                    ),
                )
                .await
                .expect("append duplicate final");
        }

        let malformed = AgentId::new("malformed");
        register_child(lease.as_ref(), &malformed, &root_agent_id).await;
        let mut malformed_task = child_input(
            &session_id,
            &malformed,
            &root_agent_id,
            "malformed-turn",
            "malformed-exec",
            "root-exec",
            "root-exec",
        );
        malformed_task
            .extra
            .get_mut(TURN_DISPLAY_ANCHOR_KEY)
            .and_then(serde_json::Value::as_object_mut)
            .expect("test anchor object")
            .insert("untrusted".to_string(), serde_json::Value::Bool(true));
        lease
            .append_message(&malformed, malformed_task)
            .await
            .expect("append malformed task");
        lease
            .append_message(
                &malformed,
                child_final(
                    &session_id,
                    &malformed,
                    &root_agent_id,
                    "malformed-turn",
                    "malformed-exec",
                    "root-exec",
                    "root-exec",
                    14,
                    "malformed answer",
                ),
            )
            .await
            .expect("append malformed final");

        let orphan = AgentId::new("orphan");
        let missing_parent = AgentId::new("missing-parent");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &orphan,
            &missing_parent,
            "orphan-turn",
            "orphan-exec",
            "root-exec",
            "missing-parent-exec",
            15,
            "orphan answer",
        )
        .await;

        let cycle_a = AgentId::new("cycle-a");
        let cycle_b = AgentId::new("cycle-b");
        register_child(lease.as_ref(), &cycle_a, &cycle_b).await;
        register_child(lease.as_ref(), &cycle_b, &cycle_a).await;

        let wrong_root = AgentId::new("wrong-root");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &wrong_root,
            &root_agent_id,
            "wrong-root-turn",
            "wrong-root-exec",
            "unknown-root-exec",
            "unknown-root-exec",
            16,
            "wrong root answer",
        )
        .await;

        let duplicate_ordinal_a = AgentId::new("duplicate-ordinal-a");
        let duplicate_ordinal_b = AgentId::new("duplicate-ordinal-b");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &duplicate_ordinal_a,
            &root_agent_id,
            "duplicate-ordinal-turn-a",
            "duplicate-ordinal-exec-a",
            "root-exec",
            "root-exec",
            17,
            "duplicate ordinal a",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &duplicate_ordinal_b,
            &root_agent_id,
            "duplicate-ordinal-turn-b",
            "duplicate-ordinal-exec-b",
            "root-exec",
            "root-exec",
            17,
            "duplicate ordinal b",
        )
        .await;
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 100)
            .await
            .expect("load filtered replay")
            .expect("runtime supports replay");
        assert_eq!(replay.root_messages, vec![root]);
        assert!(replay.child_replies.is_empty());
    }

    fn failure_error(message: &str) -> CoreError {
        CoreError::External {
            extension: "replay_failure".to_string(),
            message: message.to_string(),
        }
    }

    struct FailingReplayLease {
        session_id: SessionId,
        loads: Arc<AtomicUsize>,
        releases: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl SessionLease for FailingReplayLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(failure_error("root history failed"))
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn release(&self) -> CoreResult<()> {
            self.releases
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(failure_error("release failed"))
        }
    }

    struct FailingReplayStore {
        lease: Arc<FailingReplayLease>,
    }

    #[async_trait::async_trait]
    impl SessionStore for FailingReplayStore {
        async fn create_session(&self, _meta: SessionMeta) -> CoreResult<()> {
            Ok(())
        }

        async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
            Ok(Vec::new())
        }

        async fn load_session(&self, _session_id: &SessionId) -> CoreResult<SessionMeta> {
            Err(failure_error("metadata unavailable"))
        }


        async fn patch_session_model(
            &self,
            _session_id: &SessionId,
            _patch: SessionModelPatch,
        ) -> CoreResult<StoreModelPatchOutcome> {
            Err(failure_error("model patch unavailable"))
        }
        async fn delete_session(&self, _session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
            Ok(StoreDeleteOutcome::NotFound)
        }

        async fn lease_session(
            &self,
            _session_id: &SessionId,
        ) -> CoreResult<Arc<dyn SessionLease>> {
            let lease: Arc<dyn SessionLease> = self.lease.clone();
            Ok(lease)
        }
    }

    #[tokio::test]
    async fn replay_propagates_root_history_failure_and_releases_with_original_error_precedence() {
        let session_id = SessionId::new("replay-root-failure");
        let loads = Arc::new(AtomicUsize::new(0));
        let releases = Arc::new(AtomicUsize::new(0));
        let lease = Arc::new(FailingReplayLease {
            session_id: session_id.clone(),
            loads: Arc::clone(&loads),
            releases: Arc::clone(&releases),
        });
        let store: Arc<dyn SessionStore> = Arc::new(FailingReplayStore { lease });
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        root.register_service::<dyn SessionStore>(store)
            .expect("register failing store");
        let runtime = activated_test_runtime(root);

        let error = runtime
            .load_session_replay(&session_id, 10)
            .await
            .expect_err("root history read must fail");
        assert!(matches!(
            error,
            CoreError::External { extension, message }
                if extension == "replay_failure" && message == "root history failed"
        ));
        assert_eq!(loads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(releases.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    fn metric_record(record_id: &str, agent_id: &AgentId) -> rcode_protocol::TurnMetricsRecord {
        rcode_protocol::TurnMetricsRecord {
            record_id: record_id.to_string(),
            parent_record_id: None,
            agent_id: agent_id.clone(),
            turn_id: TurnId::new("reused-turn"),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 1,
            duration_ms: 1,
            totals: Default::default(),
            intervals: Vec::new(),
            response_ledger: false,
        }
    }

    #[tokio::test]
    async fn exact_metrics_controller_batch_deduplicates_bounds_and_releases_lease() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("metrics-batch").await;
        lease
            .record_turn_metrics(&metric_record("first", &root_agent_id))
            .await
            .expect("append first record");
        lease
            .record_turn_metrics(&metric_record("second", &root_agent_id))
            .await
            .expect("append second record");
        lease.release().await.expect("release fixture lease");

        let ids = vec![
            "second".to_string(),
            "first".to_string(),
            "second".to_string(),
            "missing".to_string(),
        ];
        let records = runtime
            .load_turn_metrics_by_record_ids(&session_id, &ids)
            .await
            .expect("exact metrics read")
            .expect("fallback supports exact metrics");
        assert_eq!(
            records
                .iter()
                .map(|view| view.record.record_id.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
        assert!(runtime
            .load_turn_metrics_by_record_ids(&session_id, &[])
            .await
            .expect("empty exact read")
            .expect("fallback supports exact metrics")
            .is_empty());

        let oversized = vec!["not-read".to_string(); MAX_TURN_METRICS_RECORD_IDS + 1];
        let error = runtime
            .load_turn_metrics_by_record_ids(&session_id, &oversized)
            .await
            .expect_err("oversized metrics batch must fail");
        assert!(matches!(
            error,
            CoreError::LimitExceeded {
                resource,
                limit: MAX_TURN_METRICS_RECORD_IDS
            } if resource == "turn_metrics_record_ids"
        ));

        let reacquired = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.fallback_store.lease_session(&session_id),
        )
        .await
        .expect("controller read released its lease")
        .expect("reacquire session lease");
        reacquired.release().await.expect("release reacquired lease");
    }
    #[tokio::test]
    async fn replay_rejects_global_root_and_child_record_collisions_and_descendants() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-global-collisions").await;
        let root_a = root_input(&session_id, &root_agent_id, "root-a-turn", "root-a");
        let root_b = root_input(&session_id, &root_agent_id, "root-b-turn", "root-b");
        lease
            .append_message(&root_agent_id, root_a.clone())
            .await
            .expect("append root a");
        lease
            .append_message(&root_agent_id, root_b.clone())
            .await
            .expect("append root b");

        let child_a = AgentId::new("collision-child-a");
        let child_b = AgentId::new("collision-child-b");
        let descendant = AgentId::new("collision-descendant");
        let root_collision = AgentId::new("root-record-collision");
        let root_descendant = AgentId::new("root-collision-descendant");
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &child_a,
            &root_agent_id,
            "child-a-turn",
            "shared-child-record",
            "root-a",
            "root-a",
            1,
            "child a",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &child_b,
            &root_agent_id,
            "child-b-turn",
            "shared-child-record",
            "root-b",
            "root-b",
            1,
            "child b",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &descendant,
            &child_a,
            "descendant-turn",
            "descendant-record",
            "root-a",
            "shared-child-record",
            2,
            "dependent descendant",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &root_collision,
            &root_agent_id,
            "root-collision-turn",
            "root-b",
            "root-a",
            "root-a",
            3,
            "root collision",
        )
        .await;
        append_child_execution(
            lease.as_ref(),
            &session_id,
            &root_descendant,
            &root_collision,
            "root-descendant-turn",
            "root-descendant-record",
            "root-a",
            "root-b",
            4,
            "dependent root descendant",
        )
        .await;
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 100)
            .await
            .expect("load replay")
            .expect("runtime supports replay");
        assert_eq!(replay.root_messages, vec![root_a, root_b]);
        assert!(replay.child_replies.is_empty());
    }

    #[tokio::test]
    async fn replay_resolves_deep_and_cyclic_registration_lineage_iteratively() {
        let (runtime, session_id, root_agent_id, lease) =
            new_replay_session("replay-deep-lineage").await;
        let root = root_input(&session_id, &root_agent_id, "root-turn", "root-deep");
        lease
            .append_message(&root_agent_id, root.clone())
            .await
            .expect("append root input");

        let depth = 4_096;
        let mut parent_agent = root_agent_id.clone();
        let mut parent_record = "root-deep".to_string();
        for index in 0..depth {
            let child = AgentId::new(format!("deep-agent-{index:05}"));
            let record_id = format!("deep-record-{index:05}");
            register_child(lease.as_ref(), &child, &parent_agent).await;
            lease
                .append_message(
                    &child,
                    child_input(
                        &session_id,
                        &child,
                        &parent_agent,
                        &format!("deep-turn-{index:05}"),
                        &record_id,
                        "root-deep",
                        &parent_record,
                    ),
                )
                .await
                .expect("append deep execution input");
            if index + 1 == depth {
                lease
                    .append_message(
                        &child,
                        child_final(
                            &session_id,
                            &child,
                            &parent_agent,
                            &format!("deep-turn-{index:05}"),
                            &record_id,
                            "root-deep",
                            &parent_record,
                            1,
                            "deep final answer",
                        ),
                    )
                    .await
                    .expect("append deep final");
            }
            parent_agent = child;
            parent_record = record_id;
        }
        let leaf_agent = AgentId::new(format!("deep-agent-{:05}", depth - 1));
        let leaf_record = format!("deep-record-{:05}", depth - 1);

        let cycle_a = AgentId::new("lineage-cycle-a");
        let cycle_b = AgentId::new("lineage-cycle-b");
        register_child(lease.as_ref(), &cycle_a, &cycle_b).await;
        register_child(lease.as_ref(), &cycle_b, &cycle_a).await;
        lease
            .append_message(
                &cycle_a,
                child_input(
                    &session_id,
                    &cycle_a,
                    &cycle_b,
                    "cycle-a-turn",
                    "cycle-a-record",
                    "root-deep",
                    "cycle-b-record",
                ),
            )
            .await
            .expect("append cycle a input");
        lease
            .append_message(
                &cycle_a,
                child_final(
                    &session_id,
                    &cycle_a,
                    &cycle_b,
                    "cycle-a-turn",
                    "cycle-a-record",
                    "root-deep",
                    "cycle-b-record",
                    2,
                    "cycle a answer",
                ),
            )
            .await
            .expect("append cycle a final");
        lease
            .append_message(
                &cycle_b,
                child_input(
                    &session_id,
                    &cycle_b,
                    &cycle_a,
                    "cycle-b-turn",
                    "cycle-b-record",
                    "root-deep",
                    "cycle-a-record",
                ),
            )
            .await
            .expect("append cycle b input");
        lease
            .append_message(
                &cycle_b,
                child_final(
                    &session_id,
                    &cycle_b,
                    &cycle_a,
                    "cycle-b-turn",
                    "cycle-b-record",
                    "root-deep",
                    "cycle-a-record",
                    3,
                    "cycle b answer",
                ),
            )
            .await
            .expect("append cycle b final");
        lease.release().await.expect("release fixture lease");

        let replay = runtime
            .load_session_replay(&session_id, 10)
            .await
            .expect("load replay")
            .expect("runtime supports replay");
        assert_eq!(replay.root_messages, vec![root]);
        assert_eq!(
            replay
                .child_replies
                .iter()
                .map(|reply| (reply.content.as_str(), reply.anchor.agent_id.clone()))
                .collect::<Vec<_>>(),
            vec![("deep final answer", leaf_agent)]
        );
        assert_eq!(replay.child_replies[0].anchor.record_id, leaf_record);
    }

    struct ReplayRegistryProbe {
        label: &'static str,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::Tool for ReplayRegistryProbe {
        fn definition(&self) -> rcode_protocol::ToolDefinition {
            rcode_protocol::ToolDefinition {
                name: "replay_probe".to_string(),
                description: "Replay registry projection probe".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &rcode_protocol::WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            Err(CoreError::Config(
                "replay probe must not execute during projection".to_string(),
            ))
        }

        fn render_result(
            &self,
            call: &rcode_protocol::ToolCallRequest,
            result: &rcode_protocol::ToolCallResult,
            _extra: Option<&serde_json::Map<String, serde_json::Value>>,
            _hook_rewritten: bool,
        ) -> Option<rcode_protocol::ToolResultDisplay> {
            Some(rcode_protocol::ToolResultDisplay {
                segments: vec![rcode_protocol::ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: format!("{}:{}:{}", self.label, call.id, result.output),
                    max_lines: None,
                }],
                header_suffix: None,
                failure_reason: None,
            })
        }
    }

    #[tokio::test]
    async fn replay_prefers_live_session_tool_registry_and_falls_back_to_root() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let root_registry = Arc::new(ToolRegistry::new());
        root_registry
            .register(Arc::new(ReplayRegistryProbe { label: "root" }))
            .expect("register root replay probe");
        root.register_service::<ToolRegistry>(Arc::clone(&root_registry))
            .expect("root tool registry service");
        let runtime = activated_test_runtime(root);
        let session_id = SessionId::new("replay-session-tool-registry");
        let root_agent_id = root_agent_id(&session_id);
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        store
            .create_session(meta.clone())
            .await
            .expect("create session");
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease session");
        lease
            .append_message(
                &root_agent_id,
                DialogMessage::assistant(
                    "",
                    vec![rcode_protocol::ToolCallRequest {
                        id: "call-1".to_string(),
                        name: "replay_probe".to_string(),
                        arguments: serde_json::Map::new(),
                    }],
                    1,
                ),
            )
            .await
            .expect("append assistant tool call");
        lease
            .append_message(
                &root_agent_id,
                DialogMessage::tool_result(
                    &rcode_protocol::ToolCallResult {
                        call_id: "call-1".to_string(),
                        name: "replay_probe".to_string(),
                        output: "out".to_string(),
                        is_error: false,
                        truncated: false,
                        images: Vec::new(),
                    },
                    2,
                ),
            )
            .await
            .expect("append tool result");
        lease.release().await.expect("release fixture lease");

        let (handle, _queue) = runtime.build_live_handle(
            meta,
            store,
            &AgentRuntimeConfig::default(),
            None,
        );
        let session_registry = Arc::new(ToolRegistry::new());
        session_registry
            .register(Arc::new(ReplayRegistryProbe { label: "session" }))
            .expect("register session replay probe");
        handle
            .scope
            .register_service::<ToolRegistry>(session_registry)
            .expect("session tool registry shadow");
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), handle);

        let live = runtime
            .load_session_replay(&session_id, 0)
            .await
            .expect("load live replay")
            .expect("runtime supports replay");
        assert_eq!(
            live.tool_results
                .get(&1)
                .and_then(|display| display.segments.first())
                .map(|segment| segment.text.as_str()),
            Some("session:call-1:out")
        );

        lock_or_recover(&runtime.sessions).remove(&session_id);
        let fallback = runtime
            .load_session_replay(&session_id, 0)
            .await
            .expect("load fallback replay")
            .expect("runtime supports replay");
        assert_eq!(
            fallback
                .tool_results
                .get(&1)
                .and_then(|display| display.segments.first())
                .map(|segment| segment.text.as_str()),
            Some("root:call-1:out")
        );
    }
}

#[cfg(test)]
mod turn_status_tests {
    use super::*;
    use crate::execution_metrics::ExecutionMetrics;
    use rcode_protocol::{
        TokenMeasurements, ToolCallResult, ToolReference, TurnInterval, TurnMetricCount,
        TurnMetricsTotals,
    };

    fn status_totals(completed: u64, input: u64, output: u64) -> TurnMetricsTotals {
        TurnMetricsTotals {
            completed_responses: completed,
            input_tokens: TurnMetricCount {
                known_sum: input,
                reported_responses: completed,
                overflowed: false,
            },
            output_tokens: TurnMetricCount {
                known_sum: output,
                reported_responses: completed,
                overflowed: false,
            },
            ..TurnMetricsTotals::default()
        }
    }

    fn status_interval(
        record_id: &str,
        index: u32,
        tool_execution_id: Option<&str>,
        duration_ms: u64,
        completed_at_ms: u64,
        input: u64,
        output: u64,
    ) -> TurnInterval {
        TurnInterval {
            record_id: record_id.to_string(),
            index,
            tool_execution_id: tool_execution_id.map(str::to_string),
            duration_ms,
            completed_at_ms,
            totals: status_totals(1, input, output),
        }
    }

    fn status_record(
        record_id: &str,
        agent_id: &AgentId,
        turn_id: &str,
        duration_ms: u64,
        completed_at_ms: u64,
        totals: TurnMetricsTotals,
        intervals: Vec<TurnInterval>,
    ) -> TurnMetricsRecord {
        TurnMetricsRecord {
            record_id: record_id.to_string(),
            parent_record_id: None,
            agent_id: agent_id.clone(),
            turn_id: TurnId::new(turn_id),
            status: TurnCompletionStatus::Completed,
            completed_at_ms,
            duration_ms,
            totals,
            intervals,
            response_ledger: false,
        }
    }

    async fn live_status_session(
        runtime: &Arc<RuntimeCore>,
        id: &str,
    ) -> (SessionId, AgentId, Arc<SessionHandle>) {
        let session_id = SessionId::new(id);
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create status test session");
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        lock_or_recover(&runtime.sessions)
            .insert(session_id.clone(), Arc::clone(&handle));
        let agent_id = root_agent_id(&session_id);
        (session_id, agent_id, handle)
    }

    #[test]
    fn journal_status_rejects_duplicate_and_mismatched_rows() {
        let agent = AgentId::new("status-agent");
        let wanted = TurnMetricsView::from(status_record(
            "wanted",
            &agent,
            "turn",
            10,
            10,
            status_totals(1, 1, 1),
            Vec::new(),
        ));
        assert!(exact_journal_turn_status(None, "wanted").is_none());
        assert!(exact_journal_turn_status(Some(Vec::new()), "wanted").is_none());
        assert!(exact_journal_turn_status(Some(vec![wanted.clone()]), "wanted").is_some());
        assert!(exact_journal_turn_status(
            Some(vec![wanted.clone(), wanted.clone()]),
            "wanted"
        )
        .is_none());
        assert!(exact_journal_turn_status(Some(vec![wanted]), "other").is_none());
        let mismatched = TurnMetricsView::from(status_record(
            "other",
            &agent,
            "turn",
            10,
            10,
            status_totals(1, 1, 1),
            Vec::new(),
        ));
        assert!(exact_journal_turn_status(Some(vec![mismatched]), "wanted").is_none());
    }

    /// Active root and child intervals are served from live snapshots without acquiring the
    /// turn's exclusive lease, missing indexes stay absent, and another live session cannot read
    /// them by the same record ID.
    #[tokio::test]
    async fn active_status_serves_root_and_child_without_waiting_for_turn_lease() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, root_agent_id, _handle) =
            live_status_session(&runtime, "active-status-session").await;
        let held_lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("hold active turn lease");

        let root_metrics = ExecutionMetrics::root(
            root_agent_id.clone(),
            TurnId::new("root-turn"),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        root_metrics.observe_provider_with_request_output(
            TokenMeasurements {
                input_tokens: Some(10),
                output_tokens: Some(4),
                ..TokenMeasurements::default()
            },
            None,
        );
        let first_interval = root_metrics
            .freeze_interval(Some("tool-root-1".to_string()))
            .expect("first root interval");
        root_metrics.observe_provider_with_request_output(
            TokenMeasurements {
                input_tokens: Some(20),
                output_tokens: Some(6),
                ..TokenMeasurements::default()
            },
            None,
        );
        let second_interval = root_metrics
            .freeze_interval(None)
            .expect("second root interval");
        assert_eq!(first_interval.index, 0);
        assert_eq!(second_interval.index, 1);
        let root_record_id = root_metrics.execution_record_id().to_string();

        let child_agent_id = AgentId::new("active-status-child");
        let child_metrics = ExecutionMetrics::child(
            child_agent_id.clone(),
            TurnId::new("child-turn"),
            Some(&root_metrics),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        child_metrics.observe_provider_with_request_output(TokenMeasurements::default(), None);
        child_metrics.observe_tools(&[ToolCallResult { call_id: "child-call".to_string(),
        name: "tool".to_string(),
        output: "ok".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  }]);
        child_metrics
            .freeze_interval(Some("tool-child-1".to_string()))
            .expect("child interval");
        let child_record_id = child_metrics.execution_record_id().to_string();

        let latest = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.load_turn_status(&session_id, &root_record_id, None),
        )
        .await
        .expect("active latest read must not wait for the held turn lease")
        .expect("active latest status")
        .expect("active root snapshot");
        assert_eq!(latest.record.record_id, root_record_id);
        assert_eq!(latest.record.turn_id, TurnId::new("root-turn"));
        assert_eq!(latest.record.parent_record_id, None);
        assert_eq!(latest.record.totals.input_tokens.known_sum, 20);
        assert_eq!(latest.record.totals.output_tokens.known_sum, 6);
        assert_eq!(latest.total_tokens, Some(26));
        assert!(latest.record.intervals.is_empty());

        let first = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.load_turn_status(&session_id, &root_record_id, Some(0)),
        )
        .await
        .expect("active selected read must not wait for the held turn lease")
        .expect("active selected status")
        .expect("first root interval");
        assert_eq!(first.record.totals.input_tokens.known_sum, 10);
        assert_eq!(first.record.totals.output_tokens.known_sum, 4);
        assert_eq!(first.total_tokens, Some(14));

        let missing = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.load_turn_status(&session_id, &root_record_id, Some(2)),
        )
        .await
        .expect("missing active index must not wait for the held turn lease")
        .expect("missing active index status");
        assert!(missing.is_none());

        let child = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.load_turn_status(&session_id, &child_record_id, None),
        )
        .await
        .expect("active child read must not wait for the held turn lease")
        .expect("active child status")
        .expect("active child snapshot");
        assert_eq!(child.record.agent_id, child_agent_id);
        assert_eq!(child.record.turn_id, TurnId::new("child-turn"));
        assert_eq!(
            child.record.parent_record_id.as_deref(),
            Some(root_record_id.as_str())
        );
        assert_eq!(child.record.totals.tool_successes, 1);

        let (other_session, _, _other_handle) =
            live_status_session(&runtime, "active-status-other").await;
        let cross_session = runtime
            .load_turn_status(&other_session, &root_record_id, None)
            .await
            .expect("cross-session status read");
        assert!(
            cross_session.is_none(),
            "an active snapshot must never leak across sessions"
        );

        held_lease.release().await.expect("release active turn lease");
    }

    /// Journal fallback selects the exact same-session row, keeps legacy rows whole-execution
    /// only without an explicit index, and never mixes identical record IDs across sessions.
    #[tokio::test]
    async fn journal_status_projects_exact_session_intervals_and_legacy_rows() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");
        let session_a = SessionId::new("status-journal-a");
        let session_b = SessionId::new("status-journal-b");
        for session_id in [&session_a, &session_b] {
            runtime
                .fallback_store
                .create_session(SessionMeta {
                    session_id: session_id.clone(),
                    directory: None,
                    title: None,
                    created_at_ms: 1,
                    tags: Vec::new(),
                    metadata: BTreeMap::new(),
                    extra: serde_json::Map::new(),
                })
                .await
                .expect("create journal status session");
        }
        let agent_a = root_agent_id(&session_a);
        let agent_b = root_agent_id(&session_b);

        let lease_a = runtime
            .fallback_store
            .lease_session(&session_a)
            .await
            .expect("lease session a");
        lease_a
            .record_turn_metrics(&status_record(
                "shared",
                &agent_a,
                "turn-a",
                200,
                1_080,
                status_totals(2, 30, 10),
                vec![
                    status_interval("shared", 0, Some("tool-a-0"), 120, 1_000, 10, 4),
                    status_interval("shared", 1, None, 80, 1_080, 20, 6),
                ],
            ))
            .await
            .expect("record session a intervals");
        lease_a
            .record_turn_metrics(&status_record(
                "legacy",
                &agent_a,
                "legacy-turn",
                500,
                555,
                status_totals(1, 7, 3),
                Vec::new(),
            ))
            .await
            .expect("record session a legacy row");
        lease_a.release().await.expect("release session a lease");

        let lease_b = runtime
            .fallback_store
            .lease_session(&session_b)
            .await
            .expect("lease session b");
        lease_b
            .record_turn_metrics(&status_record(
                "shared",
                &agent_b,
                "turn-b",
                900,
                9_000,
                status_totals(1, 99, 1),
                vec![status_interval("shared", 0, None, 900, 9_000, 99, 1)],
            ))
            .await
            .expect("record session b shared row");
        lease_b
            .record_turn_metrics(&status_record(
                "only-b",
                &agent_b,
                "turn-b-only",
                321,
                3_210,
                status_totals(1, 5, 5),
                Vec::new(),
            ))
            .await
            .expect("record session b only row");
        lease_b.release().await.expect("release session b lease");

        let latest = controller
            .load_turn_status(&session_a, "shared", None)
            .await
            .expect("controller latest status")
            .expect("session a shared row");
        assert_eq!(latest.record.record_id, "shared");
        assert_eq!(latest.record.agent_id, agent_a);
        assert_eq!(latest.record.duration_ms, 80);
        assert_eq!(latest.record.completed_at_ms, 1_080);
        assert_eq!(latest.record.totals.input_tokens.known_sum, 20);
        assert_eq!(latest.record.totals.output_tokens.known_sum, 6);
        assert_eq!(latest.total_tokens, Some(26));

        let first = runtime
            .load_turn_status(&session_a, "shared", Some(0))
            .await
            .expect("runtime first status")
            .expect("session a first interval");
        assert_eq!(first.record.duration_ms, 120);
        assert_eq!(first.record.completed_at_ms, 1_000);
        assert_eq!(first.record.totals.input_tokens.known_sum, 10);
        assert_eq!(first.record.totals.output_tokens.known_sum, 4);
        assert_eq!(first.total_tokens, Some(14));

        let missing = controller
            .load_turn_status(&session_a, "shared", Some(2))
            .await
            .expect("missing journal interval status");
        assert!(missing.is_none());

        let legacy = controller
            .load_turn_status(&session_a, "legacy", None)
            .await
            .expect("legacy status")
            .expect("legacy row");
        assert_eq!(legacy.record.duration_ms, 500);
        assert_eq!(legacy.record.totals.input_tokens.known_sum, 7);
        assert_eq!(legacy.record.totals.output_tokens.known_sum, 3);
        assert_eq!(legacy.total_tokens, Some(10));
        assert!(controller
            .load_turn_status(&session_a, "legacy", Some(0))
            .await
            .expect("legacy selected status")
            .is_none());

        let other_session = controller
            .load_turn_status(&session_b, "shared", None)
            .await
            .expect("session b shared status")
            .expect("session b shared row");
        assert_eq!(other_session.record.agent_id, agent_b);
        assert_eq!(other_session.record.duration_ms, 900);
        assert_eq!(other_session.record.totals.input_tokens.known_sum, 99);
        assert!(controller
            .load_turn_status(&session_a, "only-b", None)
            .await
            .expect("cross-session absent status")
            .is_none());
        assert!(controller
            .load_turn_status(&session_b, "only-b", None)
            .await
            .expect("session b only status")
            .is_some());
    }

    /// A live session's journal fallback borrows the active turn's lease instead of waiting for
    /// its release, and retires the active snapshot only after the journal append.
    #[tokio::test]
    async fn live_journal_fallback_borrows_active_lease_and_retires_after_handoff() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, agent_id, handle) =
            live_status_session(&runtime, "status-live-fallback").await;

        let lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("acquire active turn lease");
        let turn_id = TurnId::new("active-turn");
        runtime.prepare_worker_turn(&handle, &turn_id);
        runtime.set_worker_turn_lease(&handle, &turn_id, Some(Arc::clone(&lease)));
        lease
            .record_turn_metrics(&status_record(
                "journaled",
                &agent_id,
                "journaled-turn",
                500,
                555,
                status_totals(1, 7, 3),
                Vec::new(),
            ))
            .await
            .expect("append journal row under active lease");

        let view = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.load_turn_status(&session_id, "journaled", None),
        )
        .await
        .expect("journal fallback must borrow the active turn lease, not wait for release")
        .expect("live journal fallback status")
        .expect("journal row");
        assert_eq!(view.record.record_id, "journaled");
        assert_eq!(view.record.duration_ms, 500);
        let missing = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.load_turn_status(&session_id, "absent", None),
        )
        .await
        .expect("absent journal lookup must borrow the active turn lease")
        .expect("absent journal fallback status");
        assert!(missing.is_none());
        runtime
            .release_worker_turn_lease(&handle, &turn_id, Some(lease))
            .await;
        runtime.clear_worker_turn(&handle, &turn_id);

        let metrics = ExecutionMetrics::root(
            agent_id.clone(),
            TurnId::new("handoff-turn"),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        metrics.observe_provider_with_request_output(
            TokenMeasurements {
                input_tokens: Some(5),
                output_tokens: Some(2),
                ..TokenMeasurements::default()
            },
            None,
        );
        metrics
            .freeze_interval(None)
            .expect("handoff response interval");
        let record_id = metrics.execution_record_id().to_string();
        let active = runtime
            .load_turn_status(&session_id, &record_id, None)
            .await
            .expect("active handoff status")
            .expect("active handoff snapshot");
        assert_eq!(active.record.totals.input_tokens.known_sum, 5);

        let terminal = metrics
            .record(TurnCompletionStatus::Completed)
            .expect("terminal record");
        let handoff_lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("lease for journal handoff");
        handoff_lease
            .record_turn_metrics(&terminal)
            .await
            .expect("append terminal journal row");
        handoff_lease.release().await.expect("release handoff lease");
        metrics.retire_active();

        let journal = runtime
            .load_turn_status(&session_id, &record_id, None)
            .await
            .expect("journal status after retirement")
            .expect("journaled row after retirement");
        assert_eq!(journal.record.record_id, record_id);
        assert_eq!(journal.record.totals.input_tokens.known_sum, 5);
        assert_eq!(journal.record.totals.output_tokens.known_sum, 2);
        assert_eq!(journal.total_tokens, Some(7));
        assert!(runtime
            .load_turn_status(&session_id, &record_id, Some(1))
            .await
            .expect("missing retired index status")
            .is_none());
    }

    /// Closing/removing a live session retires its active snapshots so a reattached incarnation
    /// with the same session ID cannot observe stale in-memory status.
    #[tokio::test]
    async fn closing_session_retires_active_snapshots_before_same_id_reattach() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, agent_id, _handle) =
            live_status_session(&runtime, "status-close-retire").await;
        let metrics = ExecutionMetrics::root(
            agent_id,
            TurnId::new("close-retire-turn"),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        metrics.observe_provider_with_request_output(
            TokenMeasurements {
                input_tokens: Some(3),
                output_tokens: Some(1),
                ..TokenMeasurements::default()
            },
            None,
        );
        metrics
            .freeze_interval(None)
            .expect("close-retire response interval");
        let record_id = metrics.execution_record_id().to_string();
        assert!(runtime
            .load_turn_status(&session_id, &record_id, None)
            .await
            .expect("pre-close active status")
            .is_some());

        let closed = runtime
            .begin_close_session(&session_id)
            .expect("close live session");
        assert!(matches!(
            runtime
                .active_turn_intervals
                .lookup(&session_id, &record_id, None),
            crate::execution_metrics::ActiveIntervalLookup::Absent
        ));

        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let (reattached, _queue) = runtime.build_live_handle(
            closed.meta(),
            store,
            &AgentRuntimeConfig::default(),
            None,
        );
        lock_or_recover(&runtime.sessions)
            .insert(session_id.clone(), Arc::clone(&reattached));
        assert!(runtime
            .load_turn_status(&session_id, &record_id, None)
            .await
            .expect("post-reattach status")
            .is_none());
    }

    fn projected_tool_presentation(
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &str,
        execution_id: &str,
        call_id: &str,
        is_root: bool,
    ) -> ToolPresentation {
        let mut presentation = ToolPresentation::running(
            session_id.clone(),
            agent_id.clone(),
            TurnId::new(turn_id),
            execution_id.to_string(),
            None,
            is_root,
            &rcode_protocol::ToolCallRequest {
                id: call_id.to_string(),
                name: "tool".to_string(),
                arguments: serde_json::Map::new(),
            },
        );
        presentation.status = ToolPresentationStatus::Succeeded;
        presentation.revision = 1;
        presentation
    }

    fn projected_tool_message(presentation: &ToolPresentation, output: &str) -> DialogMessage {
        let mut message = DialogMessage::tool_result(
            &ToolCallResult { call_id: presentation.call_id.clone(),
            name: presentation.name.clone(),
            output: output.to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            1,
        );
        presentation.write_metadata(&mut message);
        message
    }

    #[test]
    fn active_interval_attachment_rejects_mismatched_identity_lineage_and_running_status() {
        let session_a = SessionId::new("attach-session-a");
        let session_b = SessionId::new("attach-session-b");
        let active = Arc::new(crate::execution_metrics::ActiveTurnIntervals::default());
        let root_agent = AgentId::new("attach-root");
        let root_turn = TurnId::new("attach-turn");
        let root = ExecutionMetrics::root(
            root_agent.clone(),
            root_turn.clone(),
            session_a.clone(),
            Arc::clone(&active),
        );
        root.observe_provider_with_request_output(TokenMeasurements::default(), None);
        let root_interval = root
            .freeze_interval(Some("exec-last".to_string()))
            .expect("root interval");
        let child_agent = AgentId::new("attach-child");
        let child_turn = TurnId::new("attach-child-turn");
        let child = ExecutionMetrics::child(
            child_agent.clone(),
            child_turn.clone(),
            Some(&root),
            session_a.clone(),
            Arc::clone(&active),
        );
        child.observe_provider_with_request_output(TokenMeasurements::default(), None);
        let child_interval = child
            .freeze_interval(Some("child-exec-last".to_string()))
            .expect("child interval");

        let mut exact = projected_tool_presentation(
            &session_a,
            &root_agent,
            "attach-turn",
            "exec-last",
            "call-root",
            true,
        );
        attach_active_tool_interval(&active, &session_a, &mut exact);
        assert_eq!(exact.turn_interval.as_ref(), Some(&root_interval));

        for mut presentation in [
            projected_tool_presentation(
                &session_b,
                &root_agent,
                "attach-turn",
                "exec-last",
                "call-cross-session",
                true,
            ),
            projected_tool_presentation(
                &session_a,
                &AgentId::new("other-agent"),
                "attach-turn",
                "exec-last",
                "call-other-agent",
                true,
            ),
            projected_tool_presentation(
                &session_a,
                &root_agent,
                "other-turn",
                "exec-last",
                "call-other-turn",
                true,
            ),
            projected_tool_presentation(
                &session_a,
                &root_agent,
                "attach-turn",
                "exec-last",
                "call-other-lineage",
                false,
            ),
            projected_tool_presentation(
                &session_a,
                &root_agent,
                "attach-turn",
                "exec-other",
                "call-other-execution",
                true,
            ),
        ] {
            attach_active_tool_interval(&active, &session_a, &mut presentation);
            assert!(presentation.turn_interval.is_none());
        }

        let mut running = projected_tool_presentation(
            &session_a,
            &root_agent,
            "attach-turn",
            "exec-last",
            "call-running",
            true,
        );
        running.status = ToolPresentationStatus::Running;
        attach_active_tool_interval(&active, &session_a, &mut running);
        assert!(running.turn_interval.is_none());

        let mut child_exact = projected_tool_presentation(
            &session_a,
            &child_agent,
            "attach-child-turn",
            "child-exec-last",
            "call-child",
            false,
        );
        attach_active_tool_interval(&active, &session_a, &mut child_exact);
        assert_eq!(
            child_exact.turn_interval.as_ref(),
            Some(&child_interval)
        );
    }

    #[test]
    fn active_interval_attachment_scopes_live_child_activity_snapshots() {
        let session_a = SessionId::new("live-attach-a");
        let session_b = SessionId::new("live-attach-b");
        let active = Arc::new(crate::execution_metrics::ActiveTurnIntervals::default());
        let root_agent = AgentId::new("live-attach-root");
        let root = ExecutionMetrics::root(
            root_agent.clone(),
            TurnId::new("live-root-turn"),
            session_a.clone(),
            Arc::clone(&active),
        );
        let child_agent = AgentId::new("live-attach-child");
        let child_turn = TurnId::new("live-child-turn");
        let child = ExecutionMetrics::child(
            child_agent.clone(),
            child_turn.clone(),
            Some(&root),
            session_a.clone(),
            Arc::clone(&active),
        );
        child.observe_provider_with_request_output(TokenMeasurements::default(), None);
        let child_interval = child
            .freeze_interval(Some("live-child-exec".to_string()))
            .expect("live child interval");
        let terminal = projected_tool_presentation(
            &session_a,
            &child_agent,
            "live-child-turn",
            "live-child-exec",
            "live-call",
            false,
        );
        let mut running = terminal.clone();
        running.status = ToolPresentationStatus::Running;
        let foreign = projected_tool_presentation(
            &session_b,
            &child_agent,
            "live-child-turn",
            "live-child-exec",
            "live-call",
            false,
        );
        let mut view = SubagentView {
            summary: SubagentSummary {
                child_agent_id: child_agent.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                running: true,
                task_summary: None,
                created_at: None,
                resumed_at: None,
                failed: None,
                retryable: None,
            },
            messages: vec![SubagentMessage {
                role: rcode_protocol::Role::Tool,
                content: String::new(),
                tool_call_names: Vec::new(),
                thinking: None,
                anchor: None,
                presentation: Some(terminal.clone()),
            }],
            live: vec![
                SubagentActivity::ToolCompleted {
                    call_id: "live-call".to_string(),
                    name: "tool".to_string(),
                    is_error: false,
                    content: String::new(),
                    truncated: false,
                    duration_ms: 1,
                    delegated: false,
                    presentation: Some(terminal),
                },
                SubagentActivity::ToolStarted {
                    call_id: "live-call".to_string(),
                    name: "tool".to_string(),
                    presentation: Some(running),
                },
                SubagentActivity::ToolChunk {
                    call_id: "live-call".to_string(),
                    stream: "stdout".to_string(),
                    text: String::new(),
                    presentation: Some(foreign),
                },
            ],
            metrics: Vec::new(),
            truncated: false,
        };
        attach_active_tool_intervals_to_view(&active, &session_a, &mut view);
        assert_eq!(
            view.messages[0]
                .presentation
                .as_ref()
                .and_then(|presentation| presentation.turn_interval.as_ref()),
            Some(&child_interval)
        );
        match &view.live[0] {
            SubagentActivity::ToolCompleted {
                presentation: Some(presentation),
                ..
            } => assert_eq!(
                presentation.turn_interval.as_ref(),
                Some(&child_interval)
            ),
            _ => panic!("expected completed live tool presentation"),
        }
        match &view.live[1] {
            SubagentActivity::ToolStarted { presentation, .. } => assert!(presentation
                .as_ref()
                .is_some_and(|presentation| presentation.turn_interval.is_none())),
            _ => panic!("expected started live tool presentation"),
        }
        match &view.live[2] {
            SubagentActivity::ToolChunk { presentation, .. } => assert!(presentation
                .as_ref()
                .is_some_and(|presentation| presentation.turn_interval.is_none())),
            _ => panic!("expected chunk live tool presentation"),
        }
    }

    #[tokio::test]
    async fn active_tool_intervals_attach_to_live_root_views_without_waiting_for_journal() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_a, root_a, handle_a) =
            live_status_session(&runtime, "interval-root-a").await;
        let (session_b, root_b, _handle_b) =
            live_status_session(&runtime, "interval-root-b").await;
        let first = projected_tool_presentation(
            &session_a,
            &root_a,
            "turn-tools",
            "exec-a-first",
            "call-1",
            true,
        );
        let last = projected_tool_presentation(
            &session_a,
            &root_a,
            "turn-tools",
            "exec-a-last",
            "call-2",
            true,
        );
        let lease_a = runtime
            .fallback_store
            .lease_session(&session_a)
            .await
            .expect("lease session a");
        lease_a
            .append_message(&root_a, projected_tool_message(&first, "first output"))
            .await
            .expect("append first tool message");
        lease_a
            .append_message(&root_a, projected_tool_message(&last, "last output"))
            .await
            .expect("append last tool message");
        lease_a.release().await.expect("release session a");

        let other = projected_tool_presentation(
            &session_b,
            &root_b,
            "turn-tools",
            "exec-a-last",
            "call-b",
            true,
        );
        let lease_b = runtime
            .fallback_store
            .lease_session(&session_b)
            .await
            .expect("lease session b");
        lease_b
            .append_message(&root_b, projected_tool_message(&other, "other output"))
            .await
            .expect("append session b tool message");
        lease_b.release().await.expect("release session b");

        let metrics = ExecutionMetrics::root(
            root_a.clone(),
            TurnId::new("turn-tools"),
            session_a.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        metrics.observe_provider_with_request_output(TokenMeasurements::default(), None);
        metrics.observe_tools(&[ToolCallResult { call_id: "call-2".to_string(),
        name: "tool".to_string(),
        output: "last output".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  }]);
        let interval = metrics
            .freeze_interval(Some("exec-a-last".to_string()))
            .expect("tool list response interval");

        let held = runtime
            .fallback_store
            .lease_session(&session_a)
            .await
            .expect("hold active turn lease");
        let turn_id = TurnId::new("turn-tools");
        runtime.prepare_worker_turn(&handle_a, &turn_id);
        runtime.set_worker_turn_lease(&handle_a, &turn_id, Some(Arc::clone(&held)));

        let page = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.list_tool_presentations(&session_a, None, 50),
        )
        .await
        .expect("live tool list must not wait for the active turn lease")
        .expect("live tool list")
        .expect("tool presentations are supported");
        let by_call = page
            .items
            .iter()
            .map(|row| (row.call_id.as_str(), row))
            .collect::<HashMap<_, _>>();
        assert_eq!(by_call["call-2"].turn_interval.as_ref(), Some(&interval));
        assert!(by_call["call-1"].turn_interval.is_none());

        let detail = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.view_tool_presentation(&session_a, "exec-a-last", 0, 64),
        )
        .await
        .expect("live tool detail must not wait for the active turn lease")
        .expect("live tool detail")
        .expect("tool detail is supported");
        assert_eq!(detail.presentation.turn_interval.as_ref(), Some(&interval));
        let first_detail = runtime
            .view_tool_presentation(&session_a, "exec-a-first", 0, 64)
            .await
            .expect("first tool detail")
            .expect("tool detail is supported");
        assert!(first_detail.presentation.turn_interval.is_none());

        let other_page = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.list_tool_presentations(&session_b, None, 50),
        )
        .await
        .expect("other session tool list")
        .expect("other session tool list")
        .expect("tool presentations are supported");
        assert!(other_page
            .items
            .iter()
            .all(|row| row.turn_interval.is_none()));

        metrics.retire_active();
        let retired_page = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.list_tool_presentations(&session_a, None, 50),
        )
        .await
        .expect("retired tool list must not wait for the active turn lease")
        .expect("retired tool list")
        .expect("tool presentations are supported");
        assert!(retired_page
            .items
            .iter()
            .all(|row| row.turn_interval.is_none()));

        runtime
            .release_worker_turn_lease(&handle_a, &turn_id, Some(held))
            .await;
        runtime.clear_worker_turn(&handle_a, &turn_id);
    }

    #[tokio::test]
    async fn inspect_subagent_attaches_active_interval_to_projected_child_tool_presentation() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, root_agent, handle) =
            live_status_session(&runtime, "interval-child-inspect").await;
        let child = AgentId::new("interval-child");
        let child_presentation = projected_tool_presentation(
            &session_id,
            &child,
            "child-turn",
            "exec-child-last",
            "child-call",
            false,
        );
        let lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("lease child session");
        lease
            .register_child_conversation(&ChildConversation {
                child_agent_id: child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            })
            .await
            .expect("register child conversation");
        lease
            .append_message(
                &child,
                projected_tool_message(&child_presentation, "child output"),
            )
            .await
            .expect("append child tool message");
        lease.release().await.expect("release child session");

        let root_metrics = ExecutionMetrics::root(
            root_agent.clone(),
            TurnId::new("root-turn"),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        let child_metrics = ExecutionMetrics::child(
            child.clone(),
            TurnId::new("child-turn"),
            Some(&root_metrics),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        child_metrics.observe_provider_with_request_output(TokenMeasurements::default(), None);
        child_metrics.observe_tools(&[ToolCallResult { call_id: "child-call".to_string(),
        name: "tool".to_string(),
        output: "child output".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  }]);
        let interval = child_metrics
            .freeze_interval(Some("exec-child-last".to_string()))
            .expect("child inspection response interval");

        let held = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("hold active turn lease");
        let root_turn = TurnId::new("root-turn");
        runtime.prepare_worker_turn(&handle, &root_turn);
        runtime.set_worker_turn_lease(&handle, &root_turn, Some(Arc::clone(&held)));
        let view = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            runtime.inspect_subagent(&session_id, &child),
        )
        .await
        .expect("child inspection must not wait for the active turn lease")
        .expect("child inspection")
        .expect("registered child view");
        assert!(
            view.metrics.is_empty(),
            "active intervals must not fabricate journal metric records"
        );
        let presentation = view
            .messages
            .iter()
            .find_map(|message| {
                message.presentation.as_ref().filter(|presentation| {
                    presentation.execution_id == "exec-child-last"
                })
            })
            .expect("projected child tool presentation");
        assert_eq!(presentation.turn_interval.as_ref(), Some(&interval));

        child_metrics.retire_active();
        root_metrics.retire_active();
        runtime
            .release_worker_turn_lease(&handle, &root_turn, Some(held))
            .await;
        runtime.clear_worker_turn(&handle, &root_turn);
    }

    #[tokio::test]
    async fn inspect_subagent_merges_active_and_journal_reply_metrics_by_index() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, root_agent, _handle) =
            live_status_session(&runtime, "active-reply-metrics").await;
        let child = AgentId::new("active-reply-child");
        let child_turn = TurnId::new("active-reply-turn");
        let lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("lease child session");
        lease
            .register_child_conversation(&ChildConversation {
                child_agent_id: child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            })
            .await
            .expect("register child conversation");
        let root_metrics = ExecutionMetrics::root(
            root_agent.clone(),
            TurnId::new("active-reply-root-turn"),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        let child_metrics = ExecutionMetrics::child(
            child.clone(),
            child_turn.clone(),
            Some(&root_metrics),
            session_id.clone(),
            Arc::clone(&runtime.active_turn_intervals),
        );
        child_metrics.observe_provider_with_request_output(
            TokenMeasurements {
                input_tokens: Some(9),
                output_tokens: Some(3),
                ..TokenMeasurements::default()
            },
            None,
        );
        let interval = child_metrics
            .freeze_reply_interval(0)
            .expect("active child reply interval");
        let anchor = child_metrics
            .final_reply_anchor(&session_id, 0)
            .expect("child reply anchor");
        let mut message = DialogMessage::assistant("active child answer", Vec::new(), 2);
        message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(&anchor).expect("child anchor json"),
        );
        lease
            .append_message(&child, message)
            .await
            .expect("append child reply");
        lease.release().await.expect("release child session");

        let active_view = runtime
            .inspect_subagent(&session_id, &child)
            .await
            .expect("inspect active child")
            .expect("registered active child");
        assert_eq!(active_view.metrics.len(), 1);
        let active_record = &active_view.metrics[0].record;
        assert_eq!(active_record.record_id, child_metrics.execution_record_id());
        assert_eq!(active_record.agent_id, child);
        assert_eq!(active_record.turn_id, child_turn);
        assert!(active_record.response_ledger);
        assert_eq!(active_record.intervals, vec![interval.clone()]);
        let selected = active_view.metrics[0]
            .select_interval(Some(0))
            .expect("active selected reply interval");
        assert_eq!(selected.record.totals.input_tokens.known_sum, 9);
        assert_eq!(selected.record.totals.output_tokens.known_sum, 3);

        let terminal_record = child_metrics
            .record(TurnCompletionStatus::Completed)
            .expect("terminal child metrics");
        let lease = runtime
            .fallback_store
            .lease_session(&session_id)
            .await
            .expect("lease child session for journal");
        lease
            .record_turn_metrics(&terminal_record)
            .await
            .expect("record child journal row");
        lease.release().await.expect("release journal child session");

        let journal_view = runtime
            .inspect_subagent(&session_id, &child)
            .await
            .expect("inspect journal child")
            .expect("registered journal child");
        assert_eq!(journal_view.metrics.len(), 1);
        assert_eq!(
            journal_view.metrics[0].record.record_id,
            child_metrics.execution_record_id()
        );
        assert_eq!(
            journal_view.metrics[0].record.intervals,
            vec![interval]
        );

        child_metrics.retire_active();
        root_metrics.retire_active();
    }

    #[test]
    fn child_view_refresh_uses_exact_newer_live_snapshot_without_foreign_or_regressing_data() {
        let session = SessionId::new("refresh-session");
        let child = AgentId::new("refresh-child");
        let turn = TurnId::new("refresh-turn");
        let nested = AgentId::new("refresh-nested");
        let request = rcode_protocol::ToolCallRequest {
            id: "call-refresh".to_string(),
            name: "spawn".to_string(),
            arguments: serde_json::Map::new(),
        };
        let mut stale = ToolPresentation::running(
            session.clone(),
            child.clone(),
            turn.clone(),
            "exec-refresh".to_string(),
            None,
            false,
            &request,
        );
        stale.revision = 1;
        let mut newer = stale.clone();
        newer.revision = 3;
        newer.references = vec![ToolReference::Subagent {
            child_agent_id: nested.clone(),
        }];
        let mut foreign_session = newer.clone();
        foreign_session.session_id = SessionId::new("foreign-refresh-session");
        foreign_session.revision = 9;
        let mut foreign_owner = newer.clone();
        foreign_owner.agent_id = AgentId::new("foreign-refresh-owner");
        foreign_owner.revision = 9;
        let mut foreign_turn = newer.clone();
        foreign_turn.turn_id = TurnId::new("foreign-refresh-turn");
        foreign_turn.revision = 9;
        let mut foreign_execution = newer.clone();
        foreign_execution.execution_id = "exec-foreign-refresh".to_string();
        foreign_execution.revision = 9;

        let mut messages = vec![SubagentMessage {
            role: rcode_protocol::Role::Assistant,
            content: String::new(),
            tool_call_names: Vec::new(),
            thinking: None,
            anchor: None,
            presentation: Some(stale.clone()),
        }];
        let mut activities = vec![SubagentActivity::ToolStarted {
            call_id: "call-refresh".to_string(),
            name: "spawn".to_string(),
            presentation: Some(stale.clone()),
        }];
        refresh_view_presentations(
            &session,
            &[
                foreign_session,
                foreign_owner,
                foreign_turn,
                foreign_execution,
                newer.clone(),
            ],
            &mut messages,
            &mut activities,
        );
        let refreshed_message = messages[0]
            .presentation
            .as_ref()
            .expect("message presentation");
        assert_eq!(refreshed_message.revision, 3);
        assert_eq!(
            refreshed_message.references,
            vec![ToolReference::Subagent {
                child_agent_id: nested
            }]
        );
        match &activities[0] {
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } => {
                assert_eq!(presentation.revision, 3);
                assert_eq!(presentation.references, refreshed_message.references);
            }
            other => panic!("expected refreshed tool started presentation, got {other:?}"),
        }

        let mut high = stale.clone();
        high.revision = 5;
        messages[0].presentation = Some(high.clone());
        let mut high_activity = vec![SubagentActivity::ToolStarted {
            call_id: "call-refresh".to_string(),
            name: "spawn".to_string(),
            presentation: Some(high.clone()),
        }];
        refresh_view_presentations(
            &session,
            std::slice::from_ref(&newer),
            &mut messages,
            &mut high_activity,
        );
        assert_eq!(
            messages[0]
                .presentation
                .as_ref()
                .expect("message presentation")
                .revision,
            5
        );
        match &high_activity[0] {
            SubagentActivity::ToolStarted {
                presentation: Some(presentation),
                ..
            } => assert_eq!(presentation.revision, 5),
            other => panic!("expected preserved high revision, got {other:?}"),
        }
    }

}
/// Weak root-service binding to `RuntimeCore`; service registrations never retain their scope.
pub(crate) struct RuntimeServiceBinding {
    runtime: Weak<RuntimeCore>,
}

impl RuntimeServiceBinding {
    fn new(runtime: &Arc<RuntimeCore>) -> Self {
        Self {
            runtime: Arc::downgrade(runtime),
        }
    }

    pub(crate) fn upgrade_runtime(&self) -> CoreResult<Arc<RuntimeCore>> {
        let runtime = self.runtime.upgrade().ok_or(CoreError::Cancelled)?;
        runtime.ensure_activated()?;
        Ok(runtime)
    }

    pub(crate) fn upgrade_for_roles(&self) -> CoreResult<Arc<RuntimeCore>> {
        self.runtime.upgrade().ok_or(CoreError::Cancelled)
    }

    pub(crate) fn injection_completion_scope(&self, target: &InjectionTarget) -> Option<Scope> {
        self.upgrade_for_roles()
            .ok()?
            .injection_completion_scope(target)
    }
}

#[async_trait]
impl rcode_protocol::RoutePreferenceRuntime for RuntimeServiceBinding {
    async fn snapshots(&self, _scope: &Scope) -> CoreResult<Vec<rcode_protocol::RoutePreferenceSnapshot>> {
        let runtime = self.upgrade_runtime()?;
        let handles: Vec<_> = lock_or_recover(&runtime.sessions).values().cloned().collect();
        let mut snapshots = Vec::with_capacity(handles.len());
        for handle in handles {
            let mut state = handle.routes.lock().await;
            if !state.initialized {
                if runtime.root.service::<dyn SessionStore>().is_some() {
                    state.preferences = rcode_protocol::route_preferences(&handle.meta())?;
                }
                state.initialized = true;
            }
            snapshots.push(rcode_protocol::RoutePreferenceSnapshot {
                session_id: handle.session_id.clone(),
                incarnation: handle.scope.id(),
                revision: state.revision,
                busy: handle.worker_is_busy() || handle.has_active_worker_lease(),
                preferences: state.preferences.clone(),
            });
        }
        snapshots.sort_by(|a, b| a.session_id.0.cmp(&b.session_id.0));
        Ok(snapshots)
    }

    async fn apply_move(&self, scope: &Scope, proposed: rcode_protocol::RoutePreferenceMove) -> CoreResult<rcode_protocol::RouteMoveResult> {
        use rcode_protocol::RouteMoveResult;
        let runtime = self.upgrade_runtime()?;
        let scope = scope.clone();
        tokio::spawn(async move {
        let _admission = Arc::clone(&runtime.admission).try_admit()?;
        let _session_gate = runtime.lock_available_session(&proposed.session_id).await?;
        let Some(handle) = live_session(&runtime, &proposed.session_id) else { return Ok(RouteMoveResult::Stale); };
        if handle.scope.id() != proposed.incarnation || handle.scope.cancellation().is_cancelled() {
            return Ok(RouteMoveResult::Stale);
        }
        let access = handle.lease_access_gate();
        let _access = tokio::select! {
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            guard = access.lock_owned() => guard,
        };
        {
            let mut state = handle.routes.lock().await;
            if !state.initialized {
                if runtime.root.service::<dyn SessionStore>().is_some() {
                    state.preferences = rcode_protocol::route_preferences(&handle.meta())?;
                }
                state.initialized = true;
            }
            let current = state.preferences.iter().find(|p| p.group == proposed.replacement.group && p.model == proposed.replacement.model);
            if state.revision != proposed.revision || current != proposed.expected.as_ref()
                || !runtime.root.service::<dyn rcode_protocol::BalanceService>().is_some_and(|service| service.validate_move(&proposed)) {
                return Ok(RouteMoveResult::Stale);
            }
            if handle.worker_is_busy() || handle.has_active_worker_lease() {
                state.pending.retain(|(old, _)| old.replacement.group != proposed.replacement.group || old.replacement.model != proposed.replacement.model);
                let revision = state.revision;
                state.pending.push((proposed, revision));
                return Ok(RouteMoveResult::Pending);
            }
        }
        let lease = tokio::select! {
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            result = handle.store.lease_session(&handle.session_id) => result?,
        };
        let result = async {
            let _ = handle.read_route_preferences_inner(lease.as_ref(), true).await?;
            if handle.apply_route_move_inner(lease.as_ref(), &proposed).await? {
                Ok(RouteMoveResult::Moved)
            } else { Ok(RouteMoveResult::Stale) }
        }.await;
        let released = lease.release().await;
        match (result, released) {
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
            (Ok(value), Ok(())) => Ok(value),
        }
        }).await.map_err(|_| CoreError::Cancelled)?
    }
}
#[async_trait]
impl SessionController for RuntimeServiceBinding {
    fn available_main_roles(&self) -> Vec<AgentRoleInfo> {
        let Ok(runtime) = self.upgrade_for_roles() else {
            return Vec::new();
        };
        runtime.main_roles_snapshot()
    }

    fn live_status_paths(&self, session_id: &SessionId) -> Option<StatusPaths> {
        let runtime = self.upgrade_for_roles().ok()?;
        runtime.live_status_paths(session_id)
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
        let runtime = self.upgrade_runtime()?;
        runtime
            .create_session(operation, title, tags, metadata, directory, role)
            .await
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let runtime = self.upgrade_runtime()?;
        runtime.list_active_sessions().await
    }

    async fn send_agent_mailbox_message(
        &self,
        message: AgentMailboxMessage,
    ) -> CoreResult<rcode_protocol::MailboxPushOutcome> {
        let runtime = self.upgrade_runtime()?;
        runtime.send_agent_mailbox_message(message).await
    }

    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let runtime = self.upgrade_runtime()?;
        runtime.list_stored_sessions().await
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .read_live_session_status(session_id, include_background_busy)
            .await
    }

    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let runtime = self.upgrade_runtime()?;
        runtime.attach_session(operation, session_id).await
    }

    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        let runtime = self.upgrade_runtime()?;
        runtime.close_session(operation, session_id, reason).await
    }

    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .delete_session_confirmed(operation, session_id)
            .await
    }

    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .update_session_metadata(operation, session_id, metadata)
            .await
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let runtime = self.upgrade_runtime()?;
        runtime.patch_session_model(operation, session_id, patch).await
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        let runtime = self.upgrade_runtime()?;
        runtime.cancel_turn(operation, session_id, turn_id).await
    }

    async fn list_injection_targets(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<InjectionTarget>> {
        let runtime = self.upgrade_runtime()?;
        runtime.list_injection_targets(session_id).await
    }

    async fn enqueue_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        request: InjectionRequest,
    ) -> CoreResult<OperationResult<PendingInjection>> {
        let runtime = self.upgrade_runtime()?;
        runtime.enqueue_injection(operation, target, request).await
    }

    async fn enqueue_injections(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        requests: Vec<InjectionRequest>,
    ) -> CoreResult<OperationResult<Vec<PendingInjection>>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .enqueue_injections(operation, target, requests)
            .await
    }

    async fn list_injections(
        &self,
        target: &InjectionTarget,
    ) -> CoreResult<Vec<PendingInjection>> {
        let runtime = self.upgrade_runtime()?;
        runtime.list_injections(target).await
    }

    async fn pop_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        role: InjectionRole,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        let runtime = self.upgrade_runtime()?;
        runtime.pop_injection(operation, target, role).await
    }

    async fn remove_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        id: &str,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        let runtime = self.upgrade_runtime()?;
        runtime.remove_injection(operation, target, id).await
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        input: String,
        images: Vec<ImageInput>,
        source_frontend: String,
        admission: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .submit_turn_and_wait(operation, session_id, turn_id, input, images, source_frontend, admission)
            .await
    }

    async fn retry_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .retry_turn(operation, session_id, turn_id, source_frontend)
            .await
    }

    async fn load_session_messages(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<DialogMessage>> {
        let runtime = self.upgrade_runtime()?;
        runtime.load_session_messages(session_id).await
    }

    async fn load_turn_metrics_summary(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        let runtime = self.upgrade_runtime()?;
        runtime.load_turn_metrics_summary(session_id).await
    }

    async fn load_turn_metrics_page(
        &self,
        session_id: &SessionId,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .load_turn_metrics_page(session_id, after_record_id, limit)
            .await
    }

    async fn load_turn_metrics_by_record_ids(
        &self,
        session_id: &SessionId,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .load_turn_metrics_by_record_ids(session_id, record_ids)
            .await
    }

    async fn load_turn_status(
        &self,
        session_id: &SessionId,
        record_id: &str,
        interval_index: Option<u32>,
    ) -> CoreResult<Option<TurnMetricsView>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .load_turn_status(session_id, record_id, interval_index)
            .await
    }

    async fn load_session_replay(
        &self,
        session_id: &SessionId,
        max_child_replies: usize,
    ) -> CoreResult<Option<SessionReplay>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .load_session_replay(session_id, max_child_replies)
            .await
    }

    async fn list_subagents(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<Vec<SubagentSummary>>> {
        let runtime = self.upgrade_runtime()?;
        runtime.list_subagents(session_id).await
    }

    async fn inspect_subagent(
        &self,
        session_id: &SessionId,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<SubagentView>> {
        let runtime = self.upgrade_runtime()?;
        runtime.inspect_subagent(session_id, child_agent_id).await
    }

    async fn list_tool_presentations(
        &self,
        session_id: &SessionId,
        cursor: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationPage>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .list_tool_presentations(session_id, cursor, limit)
            .await
    }

    async fn view_tool_presentation(
        &self,
        session_id: &SessionId,
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .view_tool_presentation(session_id, execution_id, offset, limit)
            .await
    }
}
#[cfg(test)]
mod runtime_service_lifecycle_tests {
    use super::*;

    #[tokio::test]
    async fn root_services_do_not_retain_runtime_and_shutdown_seals_admission() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let bindings = crate::config_bindings::register(&root)
            .expect("register agent runtime configuration");
        let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
        runtime.register(&root).expect("register weak runtime services");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");
        let spawner = root
            .require_service::<dyn SubagentSpawner>()
            .expect("subagent spawner service");
        let weak_runtime = Arc::downgrade(&runtime);
        assert!(matches!(
            controller.list_active_sessions().await,
            Err(CoreError::InvalidLifecycleState { .. })
        ));

        runtime
            .activate_config(&root.config())
            .expect("activate valid default configuration");
        runtime.seal_ingress();
        assert!(runtime.admission.sealed());
        assert!(
            controller
                .list_active_sessions()
                .await
                .expect("passive listing remains available after the ingress seal")
                .is_empty()
        );
        let sealed_operation = OperationContext::new(
            rcode_protocol::OperationIdIssuer::new()
                .issue()
                .expect("issue sealed test operation ID"),
        );
        assert!(matches!(
            controller
                .create_session(sealed_operation, None, Vec::new(), BTreeMap::new(), None, None)
                .await,
            Err(CoreError::Cancelled)
        ));
        runtime.shutdown().await.expect("shutdown");
        assert!(matches!(
            controller.list_active_sessions().await,
            Err(CoreError::Cancelled)
        ));
        assert!(runtime.admission.sealed());
        assert!(runtime.shutdown_admission.sealed());
        let operation = OperationContext::new(
            rcode_protocol::OperationIdIssuer::new()
                .issue()
                .expect("issue test operation ID"),
        );
        assert!(matches!(
            controller
                .create_session(operation, None, Vec::new(), BTreeMap::new(), None, None)
                .await,
            Err(CoreError::Cancelled)
        ));
        let spec = rcode_protocol::SubagentSpec {
            name: "shutdown guard child".to_string(),
            task: "must not run during shutdown".to_string(),
            context_mode: rcode_protocol::ContextMode::Isolated,
            role: None,
            system_prompt_override: None,
            provider_override: None,
            model_override: None,
            thinking_level: None,
            allowed_tools: None,
            max_iterations: None,
            timeout_ms: None,
            extra: serde_json::Map::new(),
        };
        assert!(matches!(
            spawner.run_subagent(&root, None, spec).await,
            Err(CoreError::Cancelled)
        ));
        assert!(spawner.available_roles().is_empty());

        drop(runtime);
        assert!(weak_runtime.upgrade().is_none());
        assert!(matches!(
            controller.list_active_sessions().await,
            Err(CoreError::Cancelled)
        ));
    }
}

#[cfg(test)]
mod wake_admission_tests {
    use super::*;
    use rcode_core::ConfigDocument;

    fn test_meta(id: &str) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    async fn live_handle(
        runtime: &Arc<RuntimeCore>,
        id: &str,
    ) -> (
        SessionId,
        Arc<SessionHandle>,
        mpsc::UnboundedReceiver<TurnJob>,
    ) {
        let session_id = SessionId::new(id);
        let meta = test_meta(id);
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create wake admission test session");
        let (handle, queue_rx) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        (session_id, handle, queue_rx)
    }

    async fn wait_until(mut condition: impl FnMut() -> bool) {
        for _ in 0..10_000 {
            if condition() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition was not reached");
    }

    #[tokio::test]
    async fn wake_reservation_blocks_drain_and_close_until_release() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (_, handle, _queue) = live_handle(&runtime, "wake-reservation-drain").await;

        let reservation = runtime
            .reserve_wake_admission(&handle)
            .expect("reserve wake admission before seal");
        assert_eq!(runtime.admission.active(), 1);
        assert!(!runtime.workers_idle());
        assert_eq!(lock_or_recover(&handle.activity).wake_dispatches, 1);

        let drain_runtime = Arc::clone(&runtime);
        let drain = tokio::spawn(async move { drain_runtime.drain_observers().await });
        wait_until(|| runtime.admission.sealed()).await;
        for _ in 0..100 {
            assert!(
                !drain.is_finished(),
                "DrainObservers passed an admitted wake reservation"
            );
            tokio::task::yield_now().await;
        }

        drop(reservation);
        tokio::time::timeout(std::time::Duration::from_secs(1), drain)
            .await
            .expect("DrainObservers remained blocked after wake reservation release")
            .expect("drain task join")
            .expect("drain observers");
        assert!(runtime.observers_drained());
        assert!(runtime.reserve_wake_admission(&handle).is_err());
        assert_eq!(runtime.admission.active(), 0);
        assert_eq!(lock_or_recover(&handle.activity).wake_dispatches, 0);

        // A live session close likewise waits for an admitted wake dispatch to release.
        let close_root = Scope::new_root(ConfigDocument::new());
        let close_runtime = activated_test_runtime(close_root);
        let (_, close_handle, _close_queue) =
            live_handle(&close_runtime, "wake-reservation-close").await;
        let reservation = close_runtime
            .reserve_wake_admission(&close_handle)
            .expect("reserve close wake admission");
        let settle_runtime = Arc::clone(&close_runtime);
        let settle_handle = Arc::clone(&close_handle);
        let settle = tokio::spawn(async move {
            settle_runtime.settle_closed_session(&settle_handle).await
        });
        for _ in 0..100 {
            assert!(
                !settle.is_finished(),
                "session close passed an admitted wake reservation"
            );
            tokio::task::yield_now().await;
        }
        drop(reservation);
        tokio::time::timeout(std::time::Duration::from_secs(1), settle)
            .await
            .expect("session close remained blocked after wake reservation release")
            .expect("settle task join")
            .expect("settle closed session");
    }

    #[tokio::test]
    async fn root_wake_claim_is_atomic_with_seal_and_holds_job_admission() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, mut queue_rx) =
            live_handle(&runtime, "root-wake-claim").await;

        if runtime
            .claim_idle_turn(&handle, TurnJob::for_report_wake(session_id.clone()))
            .await
            .is_err()
        {
            panic!("claim idle root wake was rejected");
        }
        assert_eq!(runtime.admission.active(), 1);
        assert_eq!(lock_or_recover(&handle.activity).wake_dispatches, 1);
        let job = queue_rx.try_recv().expect("root wake job queued");
        assert!(job.report_wake);
        drop(job);
        assert_eq!(runtime.admission.active(), 0);
        assert_eq!(lock_or_recover(&handle.activity).wake_dispatches, 0);

        runtime.seal_ingress();
        let (_, sealed_handle, mut sealed_queue) =
            live_handle(&runtime, "root-wake-sealed").await;
        let rejected = TurnJob::for_report_wake(SessionId::new("root-wake-sealed"));
        assert!(runtime.claim_idle_turn(&sealed_handle, rejected).await.is_err());
        assert_eq!(runtime.admission.active(), 0);
        assert_eq!(lock_or_recover(&sealed_handle.activity).wake_dispatches, 0);
        assert!(sealed_queue.try_recv().is_err());
    }

    #[tokio::test]
    async fn close_waits_for_pending_child_lease_acquisition_and_release() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, _queue) = live_handle(&runtime, "child-lease-close").await;
        let access = runtime.lock_worker_turn_lease_access(&handle).await;

        let acquire_runtime = Arc::clone(&runtime);
        let acquire_handle = Arc::clone(&handle);
        let scope = handle.agent_scope.fork_pinned();
        let acquisition = tokio::spawn(async move {
            acquire_runtime
                .acquire_autonomous_lease_participant(&acquire_handle, &scope)
                .await
        });
        wait_until(|| lock_or_recover(&handle.activity).lease_acquisitions_in_progress == 1)
            .await;
        assert!(!runtime.workers_idle());

        let settle_runtime = Arc::clone(&runtime);
        let settle_handle = Arc::clone(&handle);
        let settle = tokio::spawn(async move {
            settle_runtime.settle_closed_session(&settle_handle).await
        });
        for _ in 0..100 {
            assert!(
                !settle.is_finished(),
                "session close passed a pending child lease acquisition"
            );
            tokio::task::yield_now().await;
        }

        drop(access);
        let participant = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            acquisition,
        )
        .await
        .expect("child lease acquisition remained blocked after gate release")
        .expect("acquisition task join")
        .expect("child lease acquisition");
        for _ in 0..100 {
            assert!(
                !settle.is_finished(),
                "session close passed an acquired child lease participant"
            );
            tokio::task::yield_now().await;
        }

        participant.release().await.expect("release child lease participant");
        tokio::time::timeout(std::time::Duration::from_secs(1), settle)
            .await
            .expect("session close remained blocked after child lease release")
            .expect("settle task join")
            .expect("settle closed session");
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("store lease remained blocked after close settled")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    #[tokio::test]
    async fn sealed_gate_cancels_child_lease_acquisition_without_leaking() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, _queue) = live_handle(&runtime, "child-lease-seal").await;
        let access = runtime.lock_worker_turn_lease_access(&handle).await;

        let acquire_runtime = Arc::clone(&runtime);
        let acquire_handle = Arc::clone(&handle);
        let scope = handle.agent_scope.fork_pinned();
        let acquisition = tokio::spawn(async move {
            acquire_runtime
                .acquire_autonomous_lease_participant(&acquire_handle, &scope)
                .await
        });
        wait_until(|| lock_or_recover(&handle.activity).lease_acquisitions_in_progress == 1)
            .await;

        let drain_runtime = Arc::clone(&runtime);
        let drain = tokio::spawn(async move { drain_runtime.drain_observers().await });
        wait_until(|| runtime.admission.sealed()).await;
        for _ in 0..100 {
            assert!(
                !drain.is_finished(),
                "DrainObservers passed a pending child lease acquisition"
            );
            tokio::task::yield_now().await;
        }

        drop(access);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            acquisition,
        )
        .await
        .expect("sealed child lease acquisition did not settle")
        .expect("acquisition task join");
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_acquisitions_in_progress, 0);
            assert_eq!(activity.lease_participants, 0);
            assert!(activity.turn_lease.is_none());
        }
        tokio::time::timeout(std::time::Duration::from_secs(1), drain)
            .await
            .expect("DrainObservers remained blocked after child acquisition cancelled")
            .expect("drain task join")
            .expect("drain observers");
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("store lease leaked after sealed acquisition")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }

    #[tokio::test]
    async fn aborted_child_lease_acquisition_releases_pending_tracking() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root);
        let (session_id, handle, _queue) = live_handle(&runtime, "child-lease-abort").await;
        let access = runtime.lock_worker_turn_lease_access(&handle).await;
        let acquire_runtime = Arc::clone(&runtime);
        let acquire_handle = Arc::clone(&handle);
        let scope = handle.agent_scope.fork_pinned();
        let acquisition = tokio::spawn(async move {
            acquire_runtime
                .acquire_autonomous_lease_participant(&acquire_handle, &scope)
                .await
        });
        wait_until(|| lock_or_recover(&handle.activity).lease_acquisitions_in_progress == 1)
            .await;
        acquisition.abort();
        let _ = acquisition.await;
        drop(access);
        {
            let activity = lock_or_recover(&handle.activity);
            assert_eq!(activity.lease_acquisitions_in_progress, 0);
            assert!(activity.turn_lease.is_none());
        }
        let fresh = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle.store.lease_session(&session_id),
        )
        .await
        .expect("store lease leaked after aborted acquisition")
        .expect("acquire fresh lease");
        fresh.release().await.expect("release fresh lease");
    }
}

#[cfg(test)]
mod injection_tests {
    use super::*;
    use rcode_core::{ConfigDocument, ScopeFilter};
    use rcode_protocol::{ActivityCompletedEvent, OperationSource, TurnInjectionStatus};

    fn injection_test_meta(session_id: &SessionId) -> SessionMeta {
        SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    fn injection_test_handle(
        runtime: &Arc<RuntimeCore>,
        meta: SessionMeta,
    ) -> Arc<SessionHandle> {
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let (handle, _queue) =
            runtime.build_live_handle(meta, store, &AgentRuntimeConfig::default(), None);
        handle
    }

    fn injection_operation() -> (OperationContext, OperationId) {
        let operation_id = rcode_protocol::OperationIdIssuer::new()
            .issue()
            .expect("issue injection operation ID");
        let operation =
            OperationContext::new(operation_id.clone()).with_source(OperationSource::cli(true));
        (operation, operation_id)
    }

    fn injection_request(role: InjectionRole, content: &str) -> InjectionRequest {
        InjectionRequest {
            role,
            content: content.to_string(),
            timeout_ms: None,
        }
    }

    fn injection_activity_events(
        receiver: &mut EventReceiver<ActivityCompletedEvent>,
    ) -> Vec<ActivityCompletedEvent> {
        receiver
            .drain_observer_snapshot()
            .expect("activity observer drains")
            .into_iter()
            .map(|envelope| envelope.payload.as_ref().clone())
            .collect()
    }

    #[tokio::test]
    async fn injection_controller_completes_operations_and_prunes_closed_targets() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let session_id = SessionId::new("injection-session");
        let handle = injection_test_handle(&runtime, injection_test_meta(&session_id));
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");

        let mut updates = root
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe injection updates");
        let mut activities = root
            .event_bus()
            .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
            .expect("subscribe activity completions");
        let mut operation_messages = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("subscribe operation messages");

        let turn_scope = handle.agent_scope.fork_pinned();
        let (queue, guard) = handle.open_injections(&turn_scope, &handle.agent_id);
        let target = queue.target().clone();
        assert_eq!(target.session_id, session_id);
        assert_eq!(target.agent_id, handle.agent_id);
        assert_eq!(target.agent_id.0, format!("{}.agent-0", session_id.0));

        let opened: Vec<TurnInjectionStatus> = updates
            .drain_observer_snapshot()
            .expect("injection observer drains")
            .into_iter()
            .map(|envelope| envelope.payload.status)
            .collect();
        assert_eq!(opened, vec![TurnInjectionStatus::Opened]);
        assert_eq!(
            controller
                .list_injection_targets(&session_id)
                .await
                .expect("list live injection targets"),
            vec![target.clone()]
        );

        let (operation, operation_id) = injection_operation();
        let source_id = operation.source().to_string();
        let admitted = controller
            .enqueue_injection(
                operation,
                &target,
                injection_request(InjectionRole::User, "injected user"),
            )
            .await
            .expect("enqueue injection")
            .outcome;
        assert_eq!(admitted.source_id, source_id);
        assert_eq!(admitted.content, "injected user");
        let queued: Vec<TurnInjectionStatus> = updates
            .drain_observer_snapshot()
            .expect("injection observer drains")
            .into_iter()
            .map(|envelope| envelope.payload.status)
            .collect();
        assert_eq!(queued, vec![TurnInjectionStatus::Queued]);
        let completed = injection_activity_events(&mut activities);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].operation_id, operation_id);
        assert_eq!(completed[0].kind, "injection.enqueue");
        assert_eq!(completed[0].status, ActivityStatus::Succeeded);
        assert_eq!(completed[0].session_id, Some(session_id.clone()));

        assert_eq!(
            controller
                .list_injections(&target)
                .await
                .expect("list pending injections"),
            vec![admitted.clone()]
        );

        let (operation, operation_id) = injection_operation();
        let popped = controller
            .pop_injection(operation, &target, InjectionRole::User)
            .await
            .expect("pop injection");
        assert_eq!(popped.operation_id, operation_id);
        assert_eq!(popped.outcome, Some(admitted.clone()));
        let completed = injection_activity_events(&mut activities);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].kind, "injection.pop");
        assert_eq!(completed[0].status, ActivityStatus::Succeeded);

        let (operation, operation_id) = injection_operation();
        let empty = controller
            .pop_injection(operation, &target, InjectionRole::User)
            .await
            .expect("pop empty injection queue");
        assert_eq!(empty.operation_id, operation_id);
        assert_eq!(empty.outcome, None);
        let completed = injection_activity_events(&mut activities);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].kind, "injection.pop");
        assert_eq!(completed[0].status, ActivityStatus::NoOp);

        let (operation, _) = injection_operation();
        let second = controller
            .enqueue_injection(
                operation,
                &target,
                injection_request(InjectionRole::System, "injected system"),
            )
            .await
            .expect("enqueue system injection")
            .outcome;
        let _ = injection_activity_events(&mut activities);
        let (operation, operation_id) = injection_operation();
        let removed = controller
            .remove_injection(operation, &target, &second.id)
            .await
            .expect("remove injection");
        assert_eq!(removed.operation_id, operation_id);
        assert_eq!(removed.outcome, Some(second));
        let completed = injection_activity_events(&mut activities);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].kind, "injection.remove");
        assert_eq!(completed[0].status, ActivityStatus::Succeeded);

        let (operation, operation_id) = injection_operation();
        let batch = controller
            .enqueue_injections(
                operation,
                &target,
                vec![
                    injection_request(InjectionRole::User, "batch user"),
                    injection_request(InjectionRole::System, "batch system"),
                ],
            )
            .await
            .expect("enqueue injection batch");
        assert_eq!(batch.operation_id, operation_id);
        assert_eq!(batch.outcome.len(), 2);
        assert_eq!(batch.outcome[0].content, "batch user");
        assert_eq!(batch.outcome[1].content, "batch system");
        let completed = injection_activity_events(&mut activities);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].kind, "injection.enqueue_batch");
        assert_eq!(completed[0].status, ActivityStatus::Succeeded);

        let (operation, operation_id) = injection_operation();
        let missing = controller
            .remove_injection(operation, &target, "missing-injection")
            .await
            .expect("remove missing injection");
        assert_eq!(missing.operation_id, operation_id);
        assert_eq!(missing.outcome, None);
        let completed = injection_activity_events(&mut activities);
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].kind, "injection.remove");
        assert_eq!(completed[0].status, ActivityStatus::NoOp);
        assert!(operation_messages
            .drain_observer_snapshot()
            .expect("operation message observer drains")
            .is_empty());

        drop(guard);
        drop(queue);
        assert!(controller
            .list_injection_targets(&session_id)
            .await
            .expect("list injection targets after close")
            .is_empty());
        let (operation, _) = injection_operation();
        assert!(matches!(
            controller
                .enqueue_injection(
                    operation,
                    &target,
                    injection_request(InjectionRole::User, "stale")
                )
                .await,
            Err(CoreError::Config(_))
        ));
    }

    #[tokio::test]
    async fn injection_generation_fence_never_redirects_to_a_new_session_handle() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let session_id = SessionId::new("injection-generation");
        let meta = injection_test_meta(&session_id);
        let first_handle = injection_test_handle(&runtime, meta.clone());
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&first_handle));
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");

        let first_scope = first_handle.agent_scope.fork_pinned();
        let (first_queue, first_guard) =
            first_handle.open_injections(&first_scope, &first_handle.agent_id);
        let first_target = first_queue.target().clone();
        lock_or_recover(&runtime.sessions).remove(&session_id);
        assert!(controller
            .list_injection_targets(&session_id)
            .await
            .expect("list removed session targets")
            .is_empty());
        assert!(matches!(
            controller.list_injections(&first_target).await,
            Err(CoreError::Config(_))
        ));

        let second_handle = injection_test_handle(&runtime, meta);
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), second_handle.clone());
        let second_scope = second_handle.agent_scope.fork_pinned();
        let (second_queue, second_guard) =
            second_handle.open_injections(&second_scope, &second_handle.agent_id);
        let second_target = second_queue.target().clone();
        assert_ne!(first_target, second_target);
        assert_eq!(
            controller
                .list_injection_targets(&session_id)
                .await
                .expect("list replacement generation targets"),
            vec![second_target.clone()]
        );
        let (operation, _) = injection_operation();
        assert!(matches!(
            controller
                .enqueue_injection(
                    operation,
                    &first_target,
                    injection_request(InjectionRole::User, "old generation")
                )
                .await,
            Err(CoreError::Config(_))
        ));
        let (operation, _) = injection_operation();
        assert!(controller
            .enqueue_injection(
                operation,
                &second_target,
                injection_request(InjectionRole::User, "new generation")
            )
            .await
            .is_ok());

        drop(first_guard);
        drop(first_queue);
        drop(second_guard);
        drop(second_queue);
    }

    #[tokio::test]
    async fn injection_execution_cancellation_fences_target_and_keeps_new_execution_selectable() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let session_id = SessionId::new("injection-cancelled-execution");
        let handle = injection_test_handle(&runtime, injection_test_meta(&session_id));
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");

        let cancelled_scope = handle.agent_scope.fork_pinned();
        let (cancelled_queue, cancelled_guard) =
            handle.open_injections(&cancelled_scope, &handle.agent_id);
        let cancelled_target = cancelled_queue.target().clone();
        cancelled_scope.cancel();
        assert!(matches!(
            controller.list_injections(&cancelled_target).await,
            Err(CoreError::Config(_))
        ));
        assert!(controller
            .list_injection_targets(&session_id)
            .await
            .expect("list injection targets after execution cancellation")
            .is_empty());
        let (operation, _) = injection_operation();
        assert!(matches!(
            controller
                .enqueue_injection(
                    operation,
                    &cancelled_target,
                    injection_request(InjectionRole::User, "cancelled execution")
                )
                .await,
            Err(CoreError::Config(_))
        ));

        let next_scope = handle.agent_scope.fork_pinned();
        let (next_queue, next_guard) = handle.open_injections(&next_scope, &handle.agent_id);
        let next_target = next_queue.target().clone();
        assert_ne!(cancelled_target, next_target);
        assert_eq!(
            controller
                .list_injection_targets(&session_id)
                .await
                .expect("list replacement execution target"),
            vec![next_target.clone()]
        );
        assert!(matches!(
            controller
                .list_injections(&cancelled_target)
                .await,
            Err(CoreError::Config(_))
        ));
        let (operation, _) = injection_operation();
        assert!(controller
            .enqueue_injection(
                operation,
                &next_target,
                injection_request(InjectionRole::User, "live execution")
            )
            .await
            .is_ok());

        drop(cancelled_guard);
        drop(cancelled_queue);
        drop(next_guard);
        drop(next_queue);
    }

    #[tokio::test]
    async fn injection_root_target_identity_is_selectable_from_live_target_list() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let session_id = SessionId::new("injection-root-selection");
        let handle = injection_test_handle(&runtime, injection_test_meta(&session_id));
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");

        let root_scope = handle.agent_scope.fork_pinned();
        let (root_queue, root_guard) = handle.open_injections(&root_scope, &handle.agent_id);
        let root_target = root_queue.target().clone();
        let child_scope = handle.scope.fork_pinned();
        let child_agent_id = AgentId::new("agent-injection-child");
        let (child_queue, child_guard) =
            handle.open_injections(&child_scope, &child_agent_id);
        let child_target = child_queue.target().clone();
        let expected_root = AgentId::new(format!("{}.agent-0", session_id.0));
        let targets = controller
            .list_injection_targets(&session_id)
            .await
            .expect("list live injection targets");
        assert_eq!(targets.len(), 2);
        let selected_root = targets
            .iter()
            .find(|target| target.agent_id == expected_root)
            .expect("root target is selectable by the deterministic root agent ID");
        assert_eq!(selected_root, &root_target);
        assert_eq!(child_target.agent_id, child_agent_id);

        drop(root_guard);
        drop(root_queue);
        drop(child_guard);
        drop(child_queue);
    }

    #[tokio::test]
    async fn injection_stored_only_listing_and_mutation_never_attach() {
        let root = Scope::new_root(ConfigDocument::new());
        let runtime = activated_test_runtime(root.clone());
        let session_id = SessionId::new("injection-stored-only");
        runtime
            .fallback_store
            .create_session(injection_test_meta(&session_id))
            .await
            .expect("store session without attach");
        let controller = root
            .require_service::<dyn SessionController>()
            .expect("session controller service");
        assert!(controller
            .list_injection_targets(&session_id)
            .await
            .expect("list stored-only injection targets")
            .is_empty());
        assert!(!lock_or_recover(&runtime.sessions).contains_key(&session_id));

        let (operation, _) = injection_operation();
        let target = InjectionTarget {
            session_id: session_id.clone(),
            agent_id: root_agent_id(&session_id),
            execution_id: "execution-stored-only".to_string(),
        };
        assert!(matches!(
            controller
                .enqueue_injection(
                    operation,
                    &target,
                    injection_request(InjectionRole::User, "must not attach")
                )
                .await,
            Err(CoreError::Config(_))
        ));
        assert!(!lock_or_recover(&runtime.sessions).contains_key(&session_id));
    }
}

#[cfg(test)]
mod w09_session_projection_tests {
    use super::*;
    use crate::config::{AgentRoleConfig, RoleScope};
    use rcode_config_contract::{
        ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourceFlags,
        WorkspaceLeaseFuture, WorkspaceProjectionSource, WorkspaceProjectionSubscription,
        WorkspaceRevisionFuture,
    };
    use rcode_core::ConfigDocument;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicU64;

    struct W09Source {
        read: Mutex<Option<Arc<SourcedConfigRead>>>,
        revision: AtomicU64,
    }

    impl W09Source {
        fn new(read: Option<Arc<SourcedConfigRead>>) -> Arc<Self> {
            Arc::new(Self {
                read: Mutex::new(read),
                revision: AtomicU64::new(1),
            })
        }

        fn set(&self, read: Option<Arc<SourcedConfigRead>>) {
            *self.read.lock().unwrap() = read;
            self.revision.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl WorkspaceProjectionSource for W09Source {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            self.read.lock().unwrap().clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            (self.current_revision(), self.read())
        }

        fn current_revision(&self) -> u64 {
            self.revision.load(Ordering::SeqCst)
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            Box::pin(async move { self.current_revision() })
        }

        fn release_lease(&self) {}
    }

    struct W09Reader {
        source: Arc<W09Source>,
    }

    impl SourcedConfigReader for W09Reader {
        fn read(&self, _scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
            self.source.read()
        }

        fn acquire_workspace<'a>(
            &'a self,
            canonical_cwd: &'a Path,
        ) -> WorkspaceLeaseFuture<'a> {
            let source: Arc<dyn WorkspaceProjectionSource> = self.source.clone();
            let cwd = canonical_cwd.to_path_buf();
            Box::pin(async move {
                Some(WorkspaceProjectionLease::from_source(cwd, source))
            })
        }

        fn subscribe_workspace(
            &self,
            _canonical_cwd: &Path,
        ) -> Option<WorkspaceProjectionSubscription> {
            None
        }
    }

    fn w09_doc(config: &AgentRuntimeConfig) -> ConfigDocument {
        let mut doc = ConfigDocument::new();
        doc.insert(
            crate::config::SECTION.to_string(),
            serde_json::to_value(config).expect("serialize agent runtime config"),
        );
        doc
    }

    fn w09_snapshot(config: &AgentRuntimeConfig, version: u64) -> Arc<ConfigSnapshot> {
        ConfigSnapshot::detached(w09_doc(config), version, 10_000 + version)
    }

    fn w09_read(
        cwd: &Path,
        snapshot: &Arc<ConfigSnapshot>,
        global_fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace {
                canonical_cwd: cwd.to_path_buf(),
            },
            snapshot: Arc::clone(snapshot),
            global_layer: None,
            project_shared: None,
            project_local: None,
            aggregate_source: Disclosure::Known(SourceFlags::default()),
            field_sources: Vec::new(),
            trust_generation: Some(1),
            global_fallback,
        }))
    }

    fn w09_lease(cwd: &Path, source: &Arc<W09Source>) -> WorkspaceProjectionLease {
        WorkspaceProjectionLease::from_source(cwd.to_path_buf(), source.clone())
    }

    fn w09_meta(id: &str, directory: Option<PathBuf>) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: None,
            directory,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    #[tokio::test]
    async fn w09_create_unifies_role_preset_and_capture_on_lease_snapshot() {
        let canonical_dir = std::fs::canonicalize(std::env::temp_dir()).unwrap();
        let mut root_cfg = AgentRuntimeConfig {
            default_provider: "rootp".to_string(),
            default_model: "rootm".to_string(),
            default_thinking_level: "low".to_string(),
            ..AgentRuntimeConfig::default()
        };
        root_cfg.model_presets.insert(
            "fast".to_string(),
            vec!["rootp/rootm:high".to_string()],
        );
        root_cfg.roles.insert(
            "wsbuilder".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Subagent,
                description: "Root-only subagent scope".to_string(),
                ..AgentRoleConfig::default()
            },
        );
        root_cfg.roles.insert(
            "rootonly".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Main,
                description: "Root main role".to_string(),
                ..AgentRoleConfig::default()
            },
        );

        let mut ws_cfg = AgentRuntimeConfig {
            default_provider: "wsp".to_string(),
            default_model: "wsm".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["wsp/fb:high".to_string()],
            ..AgentRuntimeConfig::default()
        };
        ws_cfg.model_presets.insert(
            "fast".to_string(),
            vec!["wsp/m1:high".to_string(), "wsp/m2:low".to_string()],
        );
        ws_cfg.roles.insert(
            "wsbuilder".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Main,
                description: "Workspace main builder".to_string(),
                model: Some("wsp/rolem:high".to_string()),
                ..AgentRoleConfig::default()
            },
        );

        let root = Scope::new_root(w09_doc(&root_cfg));
        let root_snapshot = root.config();
        let runtime = activated_test_runtime(root.clone());
        let ws_snapshot = w09_snapshot(&ws_cfg, 7);
        let source = W09Source::new(Some(w09_read(
            &canonical_dir,
            &ws_snapshot,
            false,
        )));
        root.register_service::<dyn SourcedConfigReader>(Arc::new(W09Reader {
            source: Arc::clone(&source),
        }))
        .unwrap();

        let mut metadata = BTreeMap::new();
        metadata.insert(session_metadata_keys::MODEL.to_string(), "@fast".to_string());
        let (handle, _) = runtime
            .create_session_inner(
                SessionId::new("w09-create-main"),
                None,
                Vec::new(),
                metadata,
                Some(canonical_dir.clone()),
                Some("wsbuilder".to_string()),
                None,
            )
            .await
            .expect("create with workspace-only main role and workspace preset");
        let meta = handle.meta();
        assert_eq!(
            meta.metadata.get(session_metadata_keys::MODEL).map(String::as_str),
            Some("wsp/m1:high")
        );
        assert_eq!(
            meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str),
            Some("wsp/m2:low,wsp/fb:high")
        );
        let frozen_role = selected_role(&meta).unwrap().expect("frozen role");
        assert_eq!(frozen_role.name, "wsbuilder");
        assert_eq!(frozen_role.config.model.as_deref(), Some("wsp/rolem:high"));
        let captured_presets = session_model_presets(&meta).unwrap();
        assert_eq!(
            captured_presets.resolve("@fast").unwrap()[0].to_string(),
            "wsp/m1:high"
        );
        assert!(Arc::ptr_eq(
            &runtime.session_current_snapshot(&handle),
            &ws_snapshot
        ));

        // Role defaults stay frozen even after the lease stops serving a projection.
        source.set(None);
        let (role_primary, _) = model_reset_defaults(&runtime, &handle, &meta).unwrap();
        assert_eq!(role_primary.to_string(), "wsp/rolem:high");
        assert!(Arc::ptr_eq(
            &runtime.session_current_snapshot(&handle),
            &root_snapshot
        ));
        handle.scope.cancel();

        // Root-only role/preset selections are rejected when the lease projection omits them.
        source.set(Some(w09_read(&canonical_dir, &ws_snapshot, false)));
        let role_err = runtime
            .create_session_inner(
                SessionId::new("w09-create-root-role"),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(canonical_dir.clone()),
                Some("rootonly".to_string()),
                None,
            )
            .await
            .err()
            .expect("root-only main role must not validate against root config");
        assert!(role_err.to_string().contains("unknown or ineligible main role"));

        let mut root_preset_meta = BTreeMap::new();
        root_preset_meta.insert(
            session_metadata_keys::MODEL.to_string(),
            "@rootmissing".to_string(),
        );
        assert!(runtime
            .create_session_inner(
                SessionId::new("w09-create-root-preset"),
                None,
                Vec::new(),
                root_preset_meta,
                Some(canonical_dir),
                None,
                None,
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn w09_session_current_snapshot_fallback_and_pin_isolation() {
        let canonical_dir = std::env::temp_dir();
        let root_cfg = AgentRuntimeConfig {
            default_provider: "rootp".to_string(),
            default_model: "rootm".to_string(),
            default_thinking_level: "low".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let root = Scope::new_root(w09_doc(&root_cfg));
        let root_snapshot = root.config();
        let runtime = activated_test_runtime(root);

        let ws_a1 = w09_snapshot(
            &AgentRuntimeConfig {
                default_model: "wsa1".to_string(),
                ..root_cfg.clone()
            },
            11,
        );
        let ws_a2 = w09_snapshot(
            &AgentRuntimeConfig {
                default_model: "wsa2".to_string(),
                ..root_cfg.clone()
            },
            12,
        );
        let source_a = W09Source::new(Some(w09_read(&canonical_dir, &ws_a1, false)));
        let meta_a = w09_meta("w09-pin-a", Some(canonical_dir.clone()));
        let (handle_a, _rx_a) = runtime.build_live_handle(
            meta_a,
            runtime.fallback_store.clone(),
            &root_cfg,
            None,
        );
        *lock_or_recover(&handle_a.workspace_lease) =
            Some(w09_lease(&canonical_dir, &source_a));

        // Unbound handle falls back to the exact root snapshot.
        let (unbound, _rx_u) = runtime.build_live_handle(
            w09_meta("w09-unbound", None),
            runtime.fallback_store.clone(),
            &root_cfg,
            None,
        );
        assert!(Arc::ptr_eq(
            &runtime.session_current_snapshot(&unbound),
            &root_snapshot
        ));

        // Pinned scope keeps snap A1 across republication; a new fork sees A2 from the lease.
        let pinned_a = handle_a
            .agent_scope
            .fork_with_pinned_config(runtime.session_current_snapshot(&handle_a));
        assert!(Arc::ptr_eq(&pinned_a.config(), &ws_a1));
        source_a.set(Some(w09_read(&canonical_dir, &ws_a2, false)));
        assert!(Arc::ptr_eq(&pinned_a.config(), &ws_a1));
        assert!(Arc::ptr_eq(
            &runtime.session_current_snapshot(&handle_a),
            &ws_a2
        ));
        assert!(Arc::ptr_eq(&runtime.root.config(), &root_snapshot));

        // A global-only fallback snapshot is consumed as-is, never replaced by root config.
        let global_fb = w09_snapshot(
            &AgentRuntimeConfig {
                default_model: "globalfb".to_string(),
                ..root_cfg.clone()
            },
            13,
        );
        source_a.set(Some(w09_read(&canonical_dir, &global_fb, true)));
        assert!(Arc::ptr_eq(
            &runtime.session_current_snapshot(&handle_a),
            &global_fb
        ));

        // lease.read() == None falls back to current root config.
        source_a.set(None);
        assert!(Arc::ptr_eq(
            &runtime.session_current_snapshot(&handle_a),
            &root_snapshot
        ));
    }

    #[tokio::test]
    async fn w09_unroled_model_reset_samples_lease_then_root_fallback() {
        let canonical_dir = std::env::temp_dir();
        let root_cfg = AgentRuntimeConfig {
            default_provider: "rootp".to_string(),
            default_model: "rootm".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["rootp/rfb:low".to_string()],
            ..AgentRuntimeConfig::default()
        };
        let root = Scope::new_root(w09_doc(&root_cfg));
        let runtime = activated_test_runtime(root);
        let ws_cfg = AgentRuntimeConfig {
            default_provider: "wsp".to_string(),
            default_model: "wsm".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["wsp/wfb:low".to_string()],
            ..root_cfg.clone()
        };
        let ws_snapshot = w09_snapshot(&ws_cfg, 21);
        let source = W09Source::new(Some(w09_read(
            &canonical_dir,
            &ws_snapshot,
            false,
        )));
        let meta = w09_meta("w09-reset-unroled", Some(canonical_dir.clone()));
        let (handle, _rx) = runtime.build_live_handle(
            meta.clone(),
            runtime.fallback_store.clone(),
            &root_cfg,
            None,
        );
        *lock_or_recover(&handle.workspace_lease) = Some(w09_lease(&canonical_dir, &source));

        let clear = SessionModelPatch {
            primary: ModelFieldPatch::Clear,
            fallbacks: ModelFieldPatch::Clear,
        };
        let resolved = resolve_model_patch(&runtime, &handle, &meta, clear).unwrap();
        assert!(matches!(
            &resolved.primary,
            ModelFieldPatch::Set(spec) if spec.to_string() == "wsp/wsm:high"
        ));
        match &resolved.fallbacks {
            ModelFieldPatch::Set(models) => {
                assert_eq!(ModelSpec::format_list(models), "wsp/wfb:low");
            }
            other => panic!("expected Set fallbacks, got {other:?}"),
        }

        let mut raw_patch = BTreeMap::new();
        raw_patch.insert(session_metadata_keys::MODEL.to_string(), None);
        let (resolved_meta, _) =
            resolve_metadata_patch(&runtime, &handle, &meta, raw_patch).unwrap();
        assert_eq!(
            resolved_meta.get(session_metadata_keys::MODEL).and_then(|v| v.as_deref()),
            Some("wsp/wsm:high")
        );

        // Global-only fallback lease read uses its snapshot as-is; read()==None falls back to root.
        let fb_cfg = AgentRuntimeConfig {
            default_provider: "fbp".to_string(),
            default_model: "fbm".to_string(),
            ..root_cfg.clone()
        };
        let global_only = w09_snapshot(&fb_cfg, 22);
        source.set(Some(w09_read(&canonical_dir, &global_only, true)));
        let (primary, _) = model_reset_defaults(&runtime, &handle, &meta).unwrap();
        assert_eq!(primary.to_string(), "fbp/fbm:low");

        source.set(None);
        let (primary, fallbacks) = model_reset_defaults(&runtime, &handle, &meta).unwrap();
        assert_eq!(primary.to_string(), "rootp/rootm:low");
        assert_eq!(ModelSpec::format_list(&fallbacks), "rootp/rfb:low");
    }
}
