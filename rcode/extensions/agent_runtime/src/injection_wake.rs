//! Per-owner trailing-edge wake scheduling for durable background task reports.
//!
//! Reports are persisted independently of wake policy. This module only decides whether an idle
//! owner (root agent or completed child) should receive one autonomous continuation after a quiet
//! window, coalescing trailing eligible completions. Busy owners ingest durable report rows at
//! their next safe history boundary without an extra wake.
//!
//! Spec: AGT-API-04, AGT-API-05, PROTO-API-01, PROTO-API-04

use crate::background_store::ReportPublished;
use crate::runtime::{RuntimeCore, SessionHandle, TurnJob};
use crate::util::lock_or_recover;
use futures_util::FutureExt;
use rcode_protocol::{AgentId, BgTaskId, BgTaskReport, BgTaskStatus, DialogMessage, Role, TurnId};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Per-live-session wake scheduler state; dropped with the owning `SessionHandle`.
#[derive(Default)]
pub(crate) struct SessionWake {
    state: Mutex<SessionWakeState>,
}

#[derive(Default)]
struct SessionWakeState {
    owners: HashMap<AgentId, OwnerWake>,
}

#[derive(Default)]
struct OwnerWake {
    /// Generation token for the single live trailing-edge timer.
    generation: u64,
    timer: Option<tokio::task::JoinHandle<()>>,
    /// Eligible reports not yet seen by an owner model request, keyed by task ID.
    pending: HashMap<BgTaskId, PendingWake>,
    /// Reports already observed in committed history or handled for wake purposes.
    known: HashSet<BgTaskId>,
    /// Trailing-edge quiet deadline for the current pending group.
    deadline: Option<Instant>,
    /// A root continuation job is queued/running or a child continuation task was spawned.
    dispatching: bool,
    /// A child execution or wait settled while its continuation dispatch was in flight.
    settled_during_dispatch: bool,
    /// Active management waits owned by this context; their consumption suppresses duplicates.
    waiters: usize,
}

/// RAII mark for one management wait owned by an agent context.
pub(crate) struct WakeWaitGuard {
    wake: Arc<SessionWake>,
    runtime: std::sync::Weak<RuntimeCore>,
    handle: std::sync::Weak<SessionHandle>,
    agent_id: AgentId,
}

impl Drop for WakeWaitGuard {
    fn drop(&mut self) {
        {
            let mut state = lock_or_recover(&self.wake.state);
            if let Some(owner) = state.owners.get_mut(&self.agent_id) {
                owner.waiters = owner.waiters.saturating_sub(1);
            }
        }
        // Reconsider pending reports even if the wait future was dropped/cancelled before its
        // normal post-wait settlement line ran.
        if let (Some(runtime), Some(handle), Ok(tokio_handle)) = (
            self.runtime.upgrade(),
            self.handle.upgrade(),
            tokio::runtime::Handle::try_current(),
        ) {
            let agent_id = self.agent_id.clone();
            let _joiner = tokio_handle.spawn(async move {
                owner_settled(&runtime, &handle, &agent_id).await;
            });
        }
    }
}

/// Marks an owner context as actively waiting on a management wait tool.
///
/// A background wait consumes completed target results and suppresses their extra wake; while it
/// is waiting, wake dispatch for that owner defers until the wait settles.
pub(crate) fn begin_owner_wait(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    agent_id: &AgentId,
) -> WakeWaitGuard {
    let wake = Arc::clone(&handle.background.wake);
    {
        let mut state = lock_or_recover(&wake.state);
        let owner = state.owners.entry(agent_id.clone()).or_default();
        owner.waiters = owner.waiters.saturating_add(1);
    }
    WakeWaitGuard {
        wake,
        runtime: Arc::downgrade(runtime),
        handle: Arc::downgrade(handle),
        agent_id: agent_id.clone(),
    }
}

struct PendingWake {
    /// One automatic continuation attempt is currently dispatched for this report.
    attempted: bool,
    /// Confirmed durable report retained for Recovery's exact boundary validation.
    report: BgTaskReport,
}

impl SessionWake {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

fn next_generation(owner: &mut OwnerWake) -> u64 {
    owner.generation = owner
        .generation
        .checked_add(1)
        .unwrap_or_else(|| {
            owner.generation = 1;
            1
        });
    owner.generation
}

fn clear_pending(owner: &mut OwnerWake) {
    owner.pending.clear();
    owner.deadline = None;
    if let Some(timer) = owner.timer.take() {
        timer.abort();
    }
    next_generation(owner);
}

fn is_owner_busy(handle: &SessionHandle, agent_id: &AgentId) -> bool {
    if agent_id == &handle.agent_id {
        handle.worker_is_busy()
    } else {
        lock_or_recover(&handle.active_children).contains(agent_id)
    }
}

/// Records eligible report completions for trailing-edge scheduling.
///
/// Sync and non-blocking: schedules a detached timer task that holds only weak references to the
/// runtime and session, and never waits for the shared session lease. Must be called after the
/// report row is durable and published; the lease participant may still be held by the caller.
///
/// Spec: AGT-API-04, PROTO-API-04
pub(crate) fn report_committed(published: &ReportPublished<'_>) {
    let report = published.report;
    let handle = &published.handle;
    let agent_id = report.origin.agent_id.clone();
    let task_id = report.task_id.clone();
    if report.origin.session_id != handle.session_id || handle.scope.cancellation().is_cancelled()
    {
        return;
    }
    // OutcomeUnknown reports are durable model-visible records but never auto-execute tools or
    // trigger an autonomous continuation.
    let eligible = report.status != BgTaskStatus::OutcomeUnknown
        && report.policy.wakes(report.status)
        && !published.wake_suppressed
        && !handle
            .background
            .result_consumed(&agent_id, &task_id)
        && !handle
            .background
            .persistence
            .wake_suppressed(&agent_id, &task_id);
    let now = Instant::now();
    let delay_ms = published.wake_delay_ms;
    let generation = {
        let mut state = lock_or_recover(&handle.background.wake.state);
        let owner = state.owners.entry(agent_id.clone()).or_default();
        // A history boundary may have observed the durable row before notification; never loop
        // on an already-seen report or re-notify the same task.
        if !owner.known.insert(task_id.clone()) {
            return;
        }
        if !eligible {
            return;
        }
        owner.pending.insert(
            task_id,
            PendingWake {
                attempted: false,
                report: report.clone(),
            },
        );
        // Trailing edge: each new eligible completion resets the quiet window using its pinned
        // delay and invalidates the previous timer.
        owner.deadline = Some(now + Duration::from_millis(delay_ms));
        if let Some(timer) = owner.timer.take() {
            timer.abort();
        }
        next_generation(owner)
    };
    spawn_timer(
        published.runtime.clone(),
        handle,
        agent_id,
        generation,
        Duration::from_millis(delay_ms),
    );
}

fn spawn_timer(
    runtime: Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    agent_id: AgentId,
    generation: u64,
    delay: Duration,
) {
    let Ok(tokio_handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let wake = Arc::clone(&handle.background.wake);
    let runtime = Arc::downgrade(&runtime);
    let handle = Arc::downgrade(handle);
    let timer_agent = agent_id.clone();
    let joiner = tokio_handle.spawn(async move {
        let Some(session) = handle.upgrade() else {
            return;
        };
        let cancelled = session.scope.cancellation().clone();
        tokio::select! {
            biased;
            _ = cancelled.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }
        let (Some(runtime), Some(handle)) = (runtime.upgrade(), handle.upgrade()) else {
            return;
        };
        timer_fired(runtime, handle, timer_agent, generation).await;
    });
    let mut joiner = Some(joiner);
    let mut state = lock_or_recover(&wake.state);
    match state.owners.get_mut(&agent_id) {
        Some(owner)
            if owner.generation == generation
                && owner.deadline.is_some()
                && !owner.pending.is_empty() =>
        {
            if let Some(handle) = joiner.take() {
                if let Some(previous) = owner.timer.replace(handle) {
                    previous.abort();
                }
            }
        }
        _ => {}
    }
    drop(state);
    if let Some(handle) = joiner {
        handle.abort();
    }
}

async fn timer_fired(
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    agent_id: AgentId,
    generation: u64,
) {
    {
        let mut state = lock_or_recover(&handle.background.wake.state);
        let Some(owner) = state.owners.get_mut(&agent_id) else {
            return;
        };
        if owner.generation != generation {
            // A newer completion reset the trailing edge or the group was ingested/suppressed.
            return;
        }
        owner.timer = None;
    }
    reconcile_owner(runtime, handle, agent_id).await;
}

/// Returns the confirmed durable reports currently awaiting an autonomous continuation.
///
/// Drops results consumed by management APIs before returning. Unknown outcomes are never
/// scheduled.
pub(crate) fn pending_reports(
    handle: &SessionHandle,
    agent_id: &AgentId,
) -> Vec<BgTaskReport> {
    let mut state = lock_or_recover(&handle.background.wake.state);
    let Some(owner) = state.owners.get_mut(agent_id) else {
        return Vec::new();
    };
    prune_consumed(handle, agent_id, owner);
    if owner.pending.is_empty() {
        clear_pending(owner);
        return Vec::new();
    }
    let mut reports: Vec<BgTaskReport> = owner
        .pending
        .values()
        .map(|pending| pending.report.clone())
        .filter(|report| report.status != BgTaskStatus::OutcomeUnknown)
        .collect();
    reports.sort_by(|left, right| left.task_id.as_str().cmp(right.task_id.as_str()));
    reports
}

/// Whether a continuation for this owner should still execute now.
pub(crate) fn should_run_continuation(handle: &SessionHandle, agent_id: &AgentId) -> bool {
    let mut state = lock_or_recover(&handle.background.wake.state);
    let Some(owner) = state.owners.get_mut(agent_id) else {
        return false;
    };
    prune_consumed(handle, agent_id, owner);
    if owner.pending.is_empty() {
        clear_pending(owner);
        return false;
    }
    owner.waiters == 0
}

/// Acknowledges only reports that a provider-bound request actually carries.
///
/// Called immediately as an admitted provider request is dispatched to its provider (never at a
/// raw history load or after a short-circuited hook). Reports present in the committed history
/// but omitted/rewritten by the request remain pending for a later wake.
pub(crate) fn acknowledge_request_reports(
    handle: &SessionHandle,
    agent_id: &AgentId,
    authoritative_history: &[DialogMessage],
    request_messages: &[DialogMessage],
) {
    let mut carried = Vec::new();
    for message in authoritative_history {
        let Some(report) = message.bg_task_report() else {
            continue;
        };
        if report.origin.session_id != handle.session_id || report.origin.agent_id != *agent_id {
            continue;
        }
        if request_messages
            .iter()
            .any(|candidate| candidate.role == Role::System && candidate.content == message.content)
        {
            carried.push(report.task_id);
        }
    }
    if carried.is_empty() {
        return;
    }
    let mut state = lock_or_recover(&handle.background.wake.state);
    let owner = state.owners.entry(agent_id.clone()).or_default();
    let mut changed = false;
    for task_id in carried {
        owner.known.insert(task_id.clone());
        if owner.pending.remove(&task_id).is_some() {
            changed = true;
        }
    }
    if changed && owner.pending.is_empty() {
        clear_pending(owner);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootWakeJobOutcome {
    /// The queued wake ran a root turn (its retirement happens at provider request only).
    Attempted,
    /// The wake was skipped because a management wait was active; preserve the pending claim.
    Deferred,
    /// No pending report remained when the job started.
    Consumed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootWakeRunCheck {
    Run,
    Deferred,
    Nothing,
}

/// Decides whether a queued root wake job should run, preserving deferred claims when a wait is
/// active.
pub(crate) fn check_root_wake_run(
    handle: &SessionHandle,
    agent_id: &AgentId,
) -> RootWakeRunCheck {
    let mut state = lock_or_recover(&handle.background.wake.state);
    let Some(owner) = state.owners.get_mut(agent_id) else {
        return RootWakeRunCheck::Nothing;
    };
    prune_consumed(handle, agent_id, owner);
    if owner.pending.is_empty() {
        clear_pending(owner);
        return RootWakeRunCheck::Nothing;
    }
    if owner.waiters > 0 {
        RootWakeRunCheck::Deferred
    } else {
        RootWakeRunCheck::Run
    }
}

fn prune_consumed(handle: &SessionHandle, agent_id: &AgentId, owner: &mut OwnerWake) {
    let removed: Vec<BgTaskId> = owner
        .pending
        .keys()
        .filter(|task_id| {
            handle
                .background
                .persistence
                .wake_suppressed(agent_id, task_id)
                || handle.background.result_consumed(agent_id, task_id)
        })
        .cloned()
        .collect();
    for task_id in removed {
        owner.pending.remove(&task_id);
    }
}

/// Drops the dispatch claim and resolves pending reports according to the dispatch outcome.
///
/// Busy/deferred dispatches keep the attempted reports pending so the next real owner
/// settlement or configuration enable re-evaluates them; skipped or failed dispatches stop
/// without spinning.
fn settle_dispatch_claim(
    handle: &SessionHandle,
    agent_id: &AgentId,
    owner: &mut OwnerWake,
    outcome: crate::subagent::ReportContinuationOutcome,
) {
    owner.dispatching = false;
    prune_consumed(handle, agent_id, owner);
    match outcome {
        crate::subagent::ReportContinuationOutcome::Busy
        | crate::subagent::ReportContinuationOutcome::Deferred => {
            for pending in owner.pending.values_mut() {
                pending.attempted = false;
            }
        }
        crate::subagent::ReportContinuationOutcome::Skipped
        | crate::subagent::ReportContinuationOutcome::Attempted => {
            owner.pending.retain(|_, pending| !pending.attempted);
        }
    }
}

/// Called after a root turn or child execution settles, or after a continuation attempt ends.
///
/// A root wake job's dispatch claim is settled separately by [`owner_job_finished`] so only the
/// job's actual outcome can release it. A child settlement re-evaluates pending reports when the
/// child is idle.
///
/// Spec: AGT-API-04, AGT-API-05
pub(crate) async fn owner_settled(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    agent_id: &AgentId,
) {
    {
        let mut state = lock_or_recover(&handle.background.wake.state);
        if let Some(owner) = state.owners.get_mut(agent_id) {
            if owner.dispatching {
                owner.settled_during_dispatch = true;
            }
        }
    }
    reconcile_owner(runtime.clone(), handle.clone(), agent_id.clone()).await;
}

/// Re-evaluates pending child wakes after a session quota permit is released or configuration is
/// reloaded.
///
/// Respects each owner's trailing-edge deadline, and never waits on quota itself: a child whose
/// continuation finds no permit returns `Busy` without re-arming or spinning until the next real
/// settlement/permit release. An in-flight dispatch is flagged for one post-release
/// re-evaluation so a reload committed before the dispatch returns cannot stall its pending wake.
pub(crate) async fn reconsider_pending_children(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
) {
    let children: Vec<AgentId> = {
        let state = lock_or_recover(&handle.background.wake.state);
        state
            .owners
            .iter()
            .filter(|(agent_id, owner)| {
                *agent_id != &handle.agent_id && !owner.pending.is_empty()
            })
            .map(|(agent_id, _)| agent_id.clone())
            .collect()
    };
    for agent_id in children {
        reconcile_owner(runtime.clone(), handle.clone(), agent_id).await;
    }
}

/// Settles the root wake job claim with its actual worker outcome.
pub(crate) async fn owner_job_finished(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    outcome: RootWakeJobOutcome,
) {
    let agent_id = handle.agent_id.clone();
    {
        let mut state = lock_or_recover(&handle.background.wake.state);
        if let Some(owner) = state.owners.get_mut(&agent_id) {
            if owner.dispatching {
                prune_consumed(handle, &agent_id, owner);
                match outcome {
                    RootWakeJobOutcome::Deferred => {
                        for pending in owner.pending.values_mut() {
                            pending.attempted = false;
                        }
                    }
                    RootWakeJobOutcome::Attempted | RootWakeJobOutcome::Consumed => {
                        owner.pending.retain(|_, pending| !pending.attempted);
                    }
                }
                owner.dispatching = false;
            }
        }
    }
    reconcile_owner(runtime.clone(), handle.clone(), agent_id).await;
}

async fn finish_child_dispatch(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    agent_id: &AgentId,
    outcome: crate::subagent::ReportContinuationOutcome,
) {
    let reconcile = {
        let mut state = lock_or_recover(&handle.background.wake.state);
        let Some(owner) = state.owners.get_mut(agent_id) else {
            return;
        };
        if !owner.dispatching {
            return;
        }
        let settled = owner.settled_during_dispatch;
        owner.settled_during_dispatch = false;
        settle_dispatch_claim(handle, agent_id, owner, outcome);
        match outcome {
            // Busy/deferred wait for an actual settlement, permit release, or config enable.
            crate::subagent::ReportContinuationOutcome::Busy
            | crate::subagent::ReportContinuationOutcome::Deferred => settled,
            crate::subagent::ReportContinuationOutcome::Skipped
            | crate::subagent::ReportContinuationOutcome::Attempted => true,
        }
    };
    if reconcile {
        reconcile_owner(runtime.clone(), handle.clone(), agent_id.clone()).await;
    }
}

enum ReconcileAction {
    Wait,
    Schedule { generation: u64, delay: Duration },
    Dispatch,
}

async fn reconcile_owner(
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    agent_id: AgentId,
) {
    if handle.scope.cancellation().is_cancelled()
        || runtime.is_shutting_down()
        || runtime.admission.sealed()
    {
        return;
    }
    if agent_id != handle.agent_id
        && !matches!(
            runtime.read_config_snapshot(&handle.scope.config()),
            Ok(config) if config.enable_subagents
        )
    {
        return;
    }
    let now = Instant::now();
    let action = {
        let mut state = lock_or_recover(&handle.background.wake.state);
        let Some(owner) = state.owners.get_mut(&agent_id) else {
            return;
        };
        if owner.dispatching {
            owner.settled_during_dispatch = true;
            return;
        }
        prune_consumed(&handle, &agent_id, owner);
        if owner.pending.is_empty() {
            clear_pending(owner);
            return;
        }
        if owner.waiters > 0 || is_owner_busy(&handle, &agent_id) {
            return;
        }
        match owner.deadline {
            Some(deadline) if now < deadline => {
                if owner.timer.is_some() {
                    ReconcileAction::Wait
                } else {
                    ReconcileAction::Schedule {
                        generation: owner.generation,
                        delay: deadline.saturating_duration_since(now),
                    }
                }
            }
            Some(_) | None => {
                owner.deadline = None;
                if let Some(timer) = owner.timer.take() {
                    timer.abort();
                }
                owner.dispatching = true;
                owner.settled_during_dispatch = false;
                for pending in owner.pending.values_mut() {
                    pending.attempted = true;
                }
                ReconcileAction::Dispatch
            }
        }
    };
    match action {
        ReconcileAction::Wait => {}
        ReconcileAction::Schedule { generation, delay } => {
            spawn_timer(runtime, &handle, agent_id, generation, delay);
        }
        ReconcileAction::Dispatch => dispatch_owner(runtime, handle, agent_id).await,
    }
}

fn dispatch_owner(
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    agent_id: AgentId,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        if agent_id == handle.agent_id {
            let session_id = handle.session_id.clone();
            let job = TurnJob::for_report_wake(session_id);
            if runtime.claim_idle_turn(&handle, job).await.is_err() {
                let mut state = lock_or_recover(&handle.background.wake.state);
                if let Some(owner) = state.owners.get_mut(&agent_id) {
                    owner.dispatching = false;
                    for pending in owner.pending.values_mut() {
                        pending.attempted = false;
                    }
                }
            }
            return;
        }
        {
            let state = lock_or_recover(&handle.background.wake.state);
            let Some(owner) = state.owners.get(&agent_id) else {
                return;
            };
            if !owner.dispatching {
                return;
            }
        }
        let Ok(tokio_handle) = tokio::runtime::Handle::try_current() else {
            let mut state = lock_or_recover(&handle.background.wake.state);
            if let Some(owner) = state.owners.get_mut(&agent_id) {
                owner.dispatching = false;
                for pending in owner.pending.values_mut() {
                    pending.attempted = false;
                }
            }
            return;
        };
        let reservation = match runtime.reserve_wake_admission(&handle) {
            Ok(reservation) => reservation,
            Err(_error) => {
                let mut state = lock_or_recover(&handle.background.wake.state);
                if let Some(owner) = state.owners.get_mut(&agent_id) {
                    owner.dispatching = false;
                    for pending in owner.pending.values_mut() {
                        pending.attempted = false;
                    }
                }
                return;
            }
        };
        let task_runtime = Arc::clone(&runtime);
        let task_handle = Arc::clone(&handle);
        let task_agent = agent_id.clone();
        let _joiner = tokio_handle.spawn(async move {
            // The wake admission reservation spans lease acquisition through settlement.
            let _reservation = reservation;
            let result = AssertUnwindSafe(crate::subagent::continue_report(
                Arc::clone(&task_runtime),
                Arc::clone(&task_handle),
                task_agent.clone(),
            ))
            .catch_unwind()
            .await;
            let outcome = match result {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => {
                    tracing::warn!(
                        session = %task_handle.session_id.0,
                        agent = %task_agent.0,
                        error = %error.diagnostic(),
                        "child report continuation failed"
                    );
                    crate::subagent::ReportContinuationOutcome::Skipped
                }
                Err(_) => {
                    tracing::error!(
                        session = %task_handle.session_id.0,
                        agent = %task_agent.0,
                        "child report continuation panicked"
                    );
                    crate::subagent::ReportContinuationOutcome::Skipped
                }
            };
            finish_child_dispatch(&task_runtime, &task_handle, &task_agent, outcome).await;
        });
    })
}

/// Fresh root continuation identity: no bus submission and no synthetic user input.
pub(crate) fn root_continuation_turn_id() -> TurnId {
    TurnId::new(format!("turn-{}", uuid::Uuid::new_v4()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{root_agent_id, SessionInjections, SessionQuota, WorkerActivity};
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::{
        keys, AgentContextState, AgentMailbox, BgTaskOrigin, BgTaskPolicy, BgTaskReport,
        ContextMode, SessionId, SessionMeta, SessionStore, ToolCallRequest, ToolCallResult,
        ToolPresentation, BGTASK_RECORD_VERSION,
    };
    use std::collections::{BTreeMap, HashSet};
    use tokio::sync::mpsc;

    struct WakeFixture {
        runtime: Arc<RuntimeCore>,
        handle: Arc<SessionHandle>,
        queue_rx: mpsc::UnboundedReceiver<TurnJob>,
        session_id: SessionId,
        agent_id: AgentId,
    }

    fn wake_fixture(name: &str) -> WakeFixture {
        let root = Scope::new_root(ConfigDocument::new());
        let bindings = crate::config_bindings::register(&root).expect("test bindings");
        let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
        runtime.register(&root).expect("register test runtime");
        runtime
            .activate_config(&root.config())
            .expect("activate test runtime");
        let session_id = SessionId::new(name);
        let agent_id = root_agent_id(&session_id);
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let scope = runtime.root.fork();
        let agent_scope = scope.fork();
        let mailbox = Arc::new(AgentMailbox::new(4));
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
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        let handle = Arc::new(SessionHandle {
            meta: Mutex::new(meta),
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            scope,
            agent_scope,
            root_mailbox: mailbox,
            store,
            quota: SessionQuota::new(4),
            queue,
            child_displays: crate::child_display::ChildDisplays::default(),
            tool_presentations: Arc::new(
                crate::tool_presentation::ToolPresentationLive::default(),
            ),
            background: Arc::new(crate::background::TaskBook::default()),
            active_children: Mutex::new(HashSet::new()),
            worker: Mutex::new(None),
            activity: Mutex::new(WorkerActivity::new_accepting()),
            active_turn: Mutex::new(None),
            settings_initialized: std::sync::atomic::AtomicBool::new(true),
            injections: SessionInjections::new(),
            routes: tokio::sync::Mutex::new(crate::route_state::RouteState::default()),
            dispatch_traces: crate::dispatch_trace::DispatchTraces::new(),
            workspace_lease: Mutex::new(None),
            workspace_membership: Mutex::new(None),
        });
        WakeFixture {
            runtime,
            handle,
            queue_rx,
            session_id,
            agent_id,
        }
    }

    fn test_report(fixture: &WakeFixture, task_id: &str) -> BgTaskReport {
        let call = ToolCallRequest {
            id: "call-1".to_string(),
            name: "mock".to_string(),
            arguments: serde_json::Map::new(),
        };
        BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new(task_id),
            description: "job".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin: BgTaskOrigin {
                session_id: fixture.session_id.clone(),
                agent_id: fixture.agent_id.clone(),
                turn_id: TurnId::new("turn-origin"),
                execution_id: "exec-origin".to_string(),
                call_id: call.id.clone(),
                tool_name: call.name.clone(),
                is_root: true,
                parent_execution_id: None,
            },
            request: call.clone(),
            result: Some(ToolCallResult { call_id: call.id,
            name: call.name,
            output: "done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(1),
        }
    }

    fn publish_report(
        fixture: &WakeFixture,
        report: &BgTaskReport,
        wake_delay_ms: u64,
        wake_suppressed: bool,
    ) {
        let presentation = ToolPresentation::running(
            fixture.session_id.clone(),
            fixture.agent_id.clone(),
            report.origin.turn_id.clone(),
            report.origin.execution_id.clone(),
            None,
            true,
            &report.request,
        );
        report_committed(&ReportPublished {
            runtime: Arc::clone(&fixture.runtime),
            handle: Arc::clone(&fixture.handle),
            scope: fixture.handle.scope.clone(),
            report,
            wake_delay_ms,
            wake_suppressed,
            presentation: &presentation,
        });
    }

    async fn next_job(receiver: &mut mpsc::UnboundedReceiver<TurnJob>) -> TurnJob {
        for _ in 0..100 {
            if let Ok(job) = receiver.try_recv() {
                return job;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("expected a root continuation job");
    }

    #[tokio::test]
    async fn trailing_edge_debounce_resets_and_claims_one_root_continuation() {
        let mut fixture = wake_fixture("wake-debounce");
        let first = test_report(&fixture, "job-1");
        let second = test_report(&fixture, "job-2");
        publish_report(&fixture, &first, 160, false);
        tokio::time::sleep(Duration::from_millis(90)).await;
        publish_report(&fixture, &second, 160, false);
        // The first timer's old deadline elapsed, but the trailing edge was reset.
        tokio::time::sleep(Duration::from_millis(90)).await;
        assert!(fixture.queue_rx.try_recv().is_err());
        let _job = next_job(&mut fixture.queue_rx).await;
        // The queued continuation owns the idle claim; a second dispatch cannot queue.
        let duplicate = TurnJob::for_report_wake(fixture.session_id.clone());
        assert!(fixture.runtime.claim_idle_turn(&fixture.handle, duplicate).await.is_err());
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(fixture.queue_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn consumed_or_ingested_reports_suppress_and_never_loop() {
        let mut fixture = wake_fixture("wake-suppress");
        let consumed = test_report(&fixture, "job-consumed");
        publish_report(&fixture, &consumed, 40, false);
        fixture
            .handle
            .background
            .persistence
            .suppress_wake(&fixture.agent_id, &consumed.task_id);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(fixture.queue_rx.try_recv().is_err());

        let ingested = test_report(&fixture, "job-ingested");
        publish_report(&fixture, &ingested, 40, false);
        let message = crate::background_store::report_message(&ingested).expect("report message");
        acknowledge_request_reports(
            &fixture.handle,
            &fixture.agent_id,
            std::slice::from_ref(&message),
            std::slice::from_ref(&message),
        );
        publish_report(&fixture, &ingested, 40, false);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(fixture.queue_rx.try_recv().is_err());

        // If a request body carried the durable row before Wake's notification raced in, the
        // late notification must not schedule a continuation for an old report.
        let raced = test_report(&fixture, "job-raced");
        let raced_message = crate::background_store::report_message(&raced).expect("report");
        acknowledge_request_reports(
            &fixture.handle,
            &fixture.agent_id,
            std::slice::from_ref(&raced_message),
            std::slice::from_ref(&raced_message),
        );
        publish_report(&fixture, &raced, 20, false);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(fixture.queue_rx.try_recv().is_err());

        // Recovery unknown outcomes are durable reports but never trigger autonomous tools.
        let mut unknown = test_report(&fixture, "job-unknown");
        unknown.status = BgTaskStatus::OutcomeUnknown;
        unknown.result = None;
        publish_report(&fixture, &unknown, 20, false);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(fixture.queue_rx.try_recv().is_err());

        // Suppression is scoped to the owning agent context, not just the control ID.
        let scoped = test_report(&fixture, "job-scoped");
        publish_report(&fixture, &scoped, 300, false);
        let other_agent = AgentId::new("other-agent");
        fixture
            .handle
            .background
            .persistence
            .suppress_wake(&other_agent, &scoped.task_id);
        assert_eq!(pending_reports(&fixture.handle, &fixture.agent_id).len(), 1);
        fixture
            .handle
            .background
            .persistence
            .suppress_wake(&fixture.agent_id, &scoped.task_id);
        assert!(pending_reports(&fixture.handle, &fixture.agent_id).is_empty());
    }

    #[tokio::test]
    async fn provider_request_acknowledges_only_carried_reports() {
        let fixture = wake_fixture("wake-provider-ack");
        let report = test_report(&fixture, "job-carried");
        publish_report(&fixture, &report, 5_000, false);
        let message = crate::background_store::report_message(&report).expect("report message");
        let unrelated = DialogMessage::system("unrelated system notice", 1);
        acknowledge_request_reports(
            &fixture.handle,
            &fixture.agent_id,
            std::slice::from_ref(&message),
            std::slice::from_ref(&unrelated),
        );
        assert_eq!(pending_reports(&fixture.handle, &fixture.agent_id).len(), 1);
        acknowledge_request_reports(
            &fixture.handle,
            &fixture.agent_id,
            std::slice::from_ref(&message),
            std::slice::from_ref(&message),
        );
        assert!(pending_reports(&fixture.handle, &fixture.agent_id).is_empty());
    }

    #[tokio::test]
    async fn deferred_root_wake_preserves_pending_when_wait_ends() {
        let fixture = wake_fixture("wake-deferred-root");
        let report = test_report(&fixture, "job-deferred");
        publish_report(&fixture, &report, 5_000, false);
        let guard = begin_owner_wait(&fixture.runtime, &fixture.handle, &fixture.agent_id);
        assert_eq!(
            check_root_wake_run(&fixture.handle, &fixture.agent_id),
            RootWakeRunCheck::Deferred
        );
        {
            let mut state = lock_or_recover(&fixture.handle.background.wake.state);
            let owner = state.owners.get_mut(&fixture.agent_id).expect("owner wake");
            owner.dispatching = true;
            for pending in owner.pending.values_mut() {
                pending.attempted = true;
            }
        }
        drop(guard);
        owner_job_finished(
            &fixture.runtime,
            &fixture.handle,
            RootWakeJobOutcome::Deferred,
        )
        .await;
        assert_eq!(pending_reports(&fixture.handle, &fixture.agent_id).len(), 1);
        assert_eq!(
            check_root_wake_run(&fixture.handle, &fixture.agent_id),
            RootWakeRunCheck::Run
        );
    }

    #[tokio::test]
    async fn busy_child_dispatch_waits_for_actual_settlement_without_respinning() {
        let fixture = wake_fixture("wake-busy-child");
        let child = AgentId::new("child-agent");
        let mut report = test_report(&fixture, "job-busy-child");
        report.origin.agent_id = child.clone();
        publish_report(&fixture, &report, 5_000, false);
        {
            let mut state = lock_or_recover(&fixture.handle.background.wake.state);
            let owner = state.owners.get_mut(&child).expect("child owner wake");
            owner.dispatching = true;
            for pending in owner.pending.values_mut() {
                pending.attempted = true;
            }
        }
        finish_child_dispatch(
            &fixture.runtime,
            &fixture.handle,
            &child,
            crate::subagent::ReportContinuationOutcome::Busy,
        )
        .await;
        let state = lock_or_recover(&fixture.handle.background.wake.state);
        let owner = state.owners.get(&child).expect("child owner wake");
        assert!(!owner.dispatching);
        assert!(owner.pending.values().all(|pending| !pending.attempted));
        drop(state);
        // A Busy dispatch must not immediately respawn; pending stays intact until settlement.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(pending_reports(&fixture.handle, &child).len(), 1);
    }

    #[tokio::test]
    async fn deferred_child_claim_reload_rearms_one_reconciliation() {
        let fixture = wake_fixture("wake-deferred-reload");
        let child = AgentId::new("child-agent");
        let mut report = test_report(&fixture, "job-deferred-reload");
        report.origin.agent_id = child.clone();
        publish_report(&fixture, &report, 5_000, false);
        {
            let mut state = lock_or_recover(&fixture.handle.background.wake.state);
            let owner = state.owners.get_mut(&child).expect("child owner wake");
            if let Some(timer) = owner.timer.take() {
                timer.abort();
            }
            owner.deadline = None;
            owner.dispatching = true;
            owner.settled_during_dispatch = false;
            for pending in owner.pending.values_mut() {
                pending.attempted = true;
            }
        }
        reconsider_pending_children(&fixture.runtime, &fixture.handle).await;
        {
            let mut state = lock_or_recover(&fixture.handle.background.wake.state);
            let owner = state.owners.get_mut(&child).expect("child owner wake");
            assert!(
                owner.settled_during_dispatch,
                "reload during dispatch must signal retry without losing the pending wake"
            );
            owner.deadline = Some(Instant::now() + Duration::from_secs(5));
        }
        finish_child_dispatch(
            &fixture.runtime,
            &fixture.handle,
            &child,
            crate::subagent::ReportContinuationOutcome::Deferred,
        )
        .await;
        let state = lock_or_recover(&fixture.handle.background.wake.state);
        let owner = state.owners.get(&child).expect("child owner wake");
        assert!(!owner.dispatching);
        assert!(
            owner.timer.is_some(),
            "deferred release after reload must schedule re-evaluation exactly once"
        );
        drop(state);
        assert_eq!(pending_reports(&fixture.handle, &child).len(), 1);
    }

    #[tokio::test]
    async fn session_close_cancels_pending_wake_and_restart_is_clean() {
        let mut fixture = wake_fixture("wake-close");
        let report = test_report(&fixture, "job-close");
        publish_report(&fixture, &report, 40, false);
        fixture.handle.scope.cancel();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(fixture.queue_rx.try_recv().is_err());

        // A fresh session incarnation starts with no carried-over wake state.
        let mut restarted = wake_fixture("wake-close");
        assert!(pending_reports(&restarted.handle, &restarted.agent_id).is_empty());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(restarted.queue_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn active_wait_defers_dispatch_until_consumed() {
        let mut fixture = wake_fixture("wake-wait");
        let report = test_report(&fixture, "job-wait");
        publish_report(&fixture, &report, 30, false);
        let guard = begin_owner_wait(&fixture.runtime, &fixture.handle, &fixture.agent_id);
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(fixture.queue_rx.try_recv().is_err());
        fixture
            .handle
            .background
            .persistence
            .suppress_wake(&fixture.agent_id, &report.task_id);
        drop(guard);
        owner_settled(&fixture.runtime, &fixture.handle, &fixture.agent_id).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(fixture.queue_rx.try_recv().is_err());
    }
}
