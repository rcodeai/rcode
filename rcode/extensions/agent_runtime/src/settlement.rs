//! Root-owned continuation and cancellation settlement for tool-call batches.

use crate::execution_metrics::{ExecutionMetrics, EXECUTION_METRICS};
use crate::injection::{
    AppendCommitGuard, DeliveryEnvelope, HistoryWriteFence, MandatoryReportCommit,
};
pub(crate) use crate::injection::PendingInjectionDelivery;
use crate::recovery::RecoveryExecution;
use crate::tool_presentation::ToolPresentationLive;
use crate::util::{lock_or_recover, now_ms};
use futures_util::FutureExt;
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{
    keys, AgentId, AgentRecoveryPhase, AgentRetryBlockReason, BgTaskAck, BgTaskFuture,
    BgTaskTransferReason, DialogMessage, OperationMessage, Role, SessionLease, ToolCallRequest, ToolCallResult,
    ToolPresentation, ToolPresentationOwner, ToolPresentationStatus, TurnCompletionStatus,
    WorkspacePolicy, TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY,
};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use tokio::sync::{watch, Notify, OwnedMutexGuard};

type AppendFuture = Pin<Box<dyn Future<Output = CoreResult<()>> + Send + 'static>>;


#[derive(Clone, PartialEq, Eq)]
struct BatchIdentity {
    scope_id: ScopeId,
    agent_id: AgentId,
    batch_id: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchOutcome {
    PreDispatch,
    Dispatched,
    Recording,
    Known,
    Unknown,
    Invalid,
    Complete,
}

struct BatchState {
    outcome: BatchOutcome,
    writes: VecDeque<AppendFuture>,
    failure: Option<String>,
    metrics_observed: bool,
    pending_presentations: VecDeque<ToolPresentation>,
    pending_acks: Vec<BgTaskAck>,
    turn_interval_frozen: bool,
    /// Whether validated executor results were recorded for this batch (`record_results`),
    /// making a durable Complete eligible for committing accepted management-wait receipts.
    results_recorded: bool,
    /// Whether deferred wait receipts were already committed or released for this batch.
    wait_receipts_finalized: bool,
}

struct AppendState {
    write: Option<AppendFuture>,
    failure: Option<String>,
    reply_interval: Option<(ExecutionMetrics, u32)>,
}

struct StandaloneAppendEntry {
    agent_id: AgentId,
    scope_lineage: Arc<[ScopeId]>,
    state: Mutex<AppendState>,
    polling: AtomicBool,
    wakeup: Notify,
}

struct ToolBatchEntry {
    identity: BatchIdentity,
    scope: Scope,
    scope_lineage: Arc<[ScopeId]>,
    calls: Vec<ToolCallRequest>,
    presentations: Vec<ToolPresentationOwner>,
    call_ids: Arc<[String]>,
    lease: Arc<dyn SessionLease>,
    background: Option<Arc<crate::background::TaskBook>>,
    live_presentations: Option<Arc<ToolPresentationLive>>,
    history_guard: Mutex<Option<OwnedMutexGuard<()>>>,
    state: Mutex<BatchState>,
    polling: AtomicBool,
    wakeup: Notify,
}

enum ChildDiagnosticState {
    Running,
    Ready(Option<OperationMessage>),
    Abandoned,
    Settled,
}

struct ChildDiagnosticEntry {
    agent_id: AgentId,
    scope_lineage: Arc<[ScopeId]>,
    cancellation_message: OperationMessage,
    state: Mutex<ChildDiagnosticState>,
    publish: tokio::sync::Mutex<()>,
}

pub(crate) struct ChildDiagnostic {
    registry: Arc<SettlementRegistry>,
    entry: Arc<ChildDiagnosticEntry>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChildRecoveryState {
    Running,
    Abandoned,
    Started,
    Finalized,
    Failed,
}

#[derive(Clone)]
struct ChildFinalizationOutcome {
    result: Result<(), Arc<CoreError>>,
    requested_status: TurnCompletionStatus,
    settlement_failed: bool,
    execution_present: bool,
    phase_before: Option<AgentRecoveryPhase>,
    terminal_status: Option<TurnCompletionStatus>,
    block_reason: Option<AgentRetryBlockReason>,
}

impl ChildFinalizationOutcome {
    /// Uses settlement facts rather than only the stored block reason, which may already be a
    /// non-sticky block such as `BudgetExhausted` while effects remained unsettled.
    fn needs_ancestor_uncertainty(&self) -> bool {
        let effective_status = self.terminal_status.unwrap_or(self.requested_status);
        self.result.is_err()
            || self.settlement_failed
            || !self.execution_present
            || matches!(
                effective_status,
                TurnCompletionStatus::Failed
                    | TurnCompletionStatus::Cancelled
                    | TurnCompletionStatus::MaxIterationsReached
            )
            || self.phase_before == Some(AgentRecoveryPhase::ToolDispatching)
            || matches!(
                self.block_reason,
                Some(
                    AgentRetryBlockReason::UnknownOutcome
                        | AgentRetryBlockReason::DescendantUncertainty
                )
            )
    }
}

type SharedChildFinalization = futures_util::future::Shared<
    Pin<Box<dyn Future<Output = ChildFinalizationOutcome> + Send + 'static>>,
>;

struct ChildRecoveryProgress {
    state: ChildRecoveryState,
    finalization: Option<SharedChildFinalization>,
    failure: Option<Arc<CoreError>>,
}

struct ChildRecoveryEntry {
    agent_id: AgentId,
    scope_lineage: Arc<[ScopeId]>,
    scope: Scope,
    ancestor: Option<RecoveryExecution>,
    state: Mutex<ChildRecoveryProgress>,
}

enum ChildRecoveryRequest {
    Owner {
        status: TurnCompletionStatus,
        settlement_failed: bool,
    },
    Drain {
        settlement_failed: bool,
    },
}

/// Lease-owned settlement handle for one child execution's recovery barrier.
///
/// Dropping the handle before the execution finalizes its recovery marks the child as abandoned
/// so the owner turn's settlement registry completes it under the propagated session lease.
pub(crate) struct ChildRecoverySettlement {
    registry: Arc<SettlementRegistry>,
    entry: Arc<ChildRecoveryEntry>,
}

/// Per-child supervision barrier registered in the inherited `SettlementRegistry` before spawn.
/// Waiter drop marks it abandoned; ancestor drains await only matching abandoned entries and
/// propagate their recorded settlement/sticky failure after claim release.
struct ChildAbandonmentBarrierEntry {
    agent_id: AgentId,
    caller_lineage: Arc<[ScopeId]>,
    abandoned: AtomicBool,
    sender: watch::Sender<Option<Result<(), Arc<CoreError>>>>,
}

#[derive(Clone)]
pub(crate) struct ChildAbandonmentRegistration {
    entry: Arc<ChildAbandonmentBarrierEntry>,
    registry: Weak<SettlementRegistry>,
}

enum ChildBarrierMatch<'a> {
    All,
    Agent(&'a AgentId),
    Scope(ScopeId),
}

impl ChildAbandonmentRegistration {
    /// Marks the child abandoned by its caller; idempotent and synchronous (drop-guard safe).
    pub(crate) fn mark_abandoned(&self) {
        self.entry.abandoned.store(true, Ordering::SeqCst);
    }

    /// Publishes terminal settlement outcome after claim release and retires the registration.
    pub(crate) fn complete(self, result: CoreResult<()>) {
        self.entry
            .sender
            .send_replace(Some(result.map_err(Arc::new)));
        if let Some(registry) = self.registry.upgrade() {
            lock_or_recover(&registry.child_barriers)
                .retain(|candidate| !Arc::ptr_eq(candidate, &self.entry));
        }
    }
}

/// Inherited registry whose owned append futures and child feedback outlive nested callers.
pub(crate) struct SettlementRegistry {
    entries: Mutex<Vec<Arc<ToolBatchEntry>>>,
    appends: Mutex<Vec<Arc<StandaloneAppendEntry>>>,
    child_diagnostics: Mutex<Vec<Arc<ChildDiagnosticEntry>>>,
    child_recoveries: Mutex<Vec<Arc<ChildRecoveryEntry>>>,
    child_barriers: Mutex<Vec<Arc<ChildAbandonmentBarrierEntry>>>,
    supervised: Mutex<Vec<Arc<SupervisedSettlementEntry>>>,
    background: Option<Arc<crate::background::TaskBook>>,
    live_presentations: Option<Arc<ToolPresentationLive>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SupervisedSettlementState {
    Pending,
    Abandoned,
    Transferred,
    Draining,
    Drained,
}

enum SupervisedDrain {
    All,
    Scope(ScopeId),
    Abandoned,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SupervisedDrainAction {
    Drain,
    Remove,
    Skip,
}

struct SupervisedSettlementEntry {
    registry: Arc<SettlementRegistry>,
    scope: Scope,
    scope_lineage: Arc<[ScopeId]>,
    state: Mutex<SupervisedSettlementState>,
    caller: Weak<SettlementRegistry>,
}

/// Opaque ownership token for one pending background admission's private settlement registry.
///
/// The caller registry tracks the entry before the first poll. Successful transfer claims it
/// atomically; abandonment marks it for caller settlement so nested descendant writes and their
/// acknowledgement signals are never stranded.
#[derive(Clone)]
pub(crate) struct PendingAdmissionSettlement {
    entry: Arc<SupervisedSettlementEntry>,
}

impl PendingAdmissionSettlement {
    /// Atomically claims the task registry for a successful background transfer.
    pub(crate) fn claim_transfer(&self) -> Option<Arc<SettlementRegistry>> {
        {
            let mut state = lock_or_recover(&self.entry.state);
            if *state != SupervisedSettlementState::Pending {
                return None;
            }
            *state = SupervisedSettlementState::Transferred;
        }
        if let Some(caller) = self.entry.caller.upgrade() {
            lock_or_recover(&caller.supervised)
                .retain(|candidate| !Arc::ptr_eq(candidate, &self.entry));
        }
        Some(Arc::clone(&self.entry.registry))
    }

    /// Atomically marks the pending admission abandoned so caller settlement drains it and
    /// later transfer claims fail.
    pub(crate) fn abandon(&self) {
        let mut state = lock_or_recover(&self.entry.state);
        if *state == SupervisedSettlementState::Pending {
            *state = SupervisedSettlementState::Abandoned;
        }
    }
}

/// Enrolls a pending admission's private registry with the caller registry visible on
/// `caller_scope`; returns `None` when no caller registry is installed.
pub(crate) fn enroll_pending_admission_for_scope(
    caller_scope: &Scope,
    task_scope: &Scope,
    agent_id: &AgentId,
    registry: Arc<SettlementRegistry>,
) -> CoreResult<Option<PendingAdmissionSettlement>> {
    let Some(caller) = caller_scope.service::<SettlementRegistry>() else {
        return Ok(None);
    };
    caller
        .enroll_pending_admission(caller_scope, task_scope, agent_id, registry)
        .map(Some)
}

/// Handle for the current turn-loop tool batch.
pub(crate) struct ToolBatch {
    registry: Arc<SettlementRegistry>,
    entry: Arc<ToolBatchEntry>,
}

impl SettlementRegistry {
    #[cfg(test)]
    pub(crate) fn new(live_presentations: Option<Arc<ToolPresentationLive>>) -> Arc<Self> {
        Self::with_background(live_presentations, None)
    }

    pub(crate) fn with_background(
        live_presentations: Option<Arc<ToolPresentationLive>>,
        background: Option<Arc<crate::background::TaskBook>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(Vec::new()),
            appends: Mutex::new(Vec::new()),
            child_diagnostics: Mutex::new(Vec::new()),
            child_recoveries: Mutex::new(Vec::new()),
            child_barriers: Mutex::new(Vec::new()),
            supervised: Mutex::new(Vec::new()),
            background,
            live_presentations,
        })
    }

    /// Enrolls one pending admission's private settlement registry with this caller registry.
    ///
    /// `task_scope` must be supervised from `caller_scope`; the token claims or abandons the
    /// enrollment atomically before transfer visibility or pending abandonment.
    pub(crate) fn enroll_pending_admission(
        self: &Arc<Self>,
        caller_scope: &Scope,
        task_scope: &Scope,
        agent_id: &AgentId,
        registry: Arc<SettlementRegistry>,
    ) -> CoreResult<PendingAdmissionSettlement> {
        let task_lineage = task_scope.lineage();
        let caller_lineage = caller_scope.lineage();
        if task_lineage.len() <= caller_lineage.len()
            || !task_lineage.starts_with(caller_lineage.as_ref())
        {
            return Err(CoreError::Config(
                "pending admission settlement scope must be supervised from its caller scope"
                    .to_string(),
            ));
        }
        if let Some(visible) = caller_scope.service::<SettlementRegistry>() {
            if !Arc::ptr_eq(&visible, self) {
                return Err(CoreError::Config(
                    "pending admission caller scope does not resolve this settlement registry"
                        .to_string(),
                ));
            }
        } else {
            return Err(CoreError::Config(
                "pending admission caller scope has no settlement registry".to_string(),
            ));
        }
        if let Some(context) = task_scope.get_inherited(&keys::AGENT_CONTEXT)? {
            if &context.agent_id != agent_id {
                return Err(CoreError::Config(
                    "pending admission agent context does not match its enrollment".to_string(),
                ));
            }
        }
        let entry = Arc::new(SupervisedSettlementEntry {
            registry,
            scope: task_scope.clone(),
            scope_lineage: task_lineage,
            state: Mutex::new(SupervisedSettlementState::Pending),
            caller: Arc::downgrade(self),
        });
        lock_or_recover(&self.supervised).push(Arc::clone(&entry));
        Ok(PendingAdmissionSettlement { entry })
    }

    async fn settle_supervised(
        &self,
        root_scope: &Scope,
        mode: SupervisedDrain,
    ) -> CoreResult<()> {
        let entries = lock_or_recover(&self.supervised).clone();
        let mut first_error = None;
        for entry in entries {
            let scope_matches = match &mode {
                SupervisedDrain::All | SupervisedDrain::Abandoned => true,
                SupervisedDrain::Scope(scope_id) => entry.scope_lineage.contains(scope_id),
            };
            if !scope_matches {
                continue;
            }
            let action = {
                let mut state = lock_or_recover(&entry.state);
                let current = *state;
                let action = match current {
                    SupervisedSettlementState::Pending
                        if matches!(&mode, SupervisedDrain::Abandoned) =>
                    {
                        SupervisedDrainAction::Skip
                    }
                    SupervisedSettlementState::Pending
                    | SupervisedSettlementState::Abandoned => SupervisedDrainAction::Drain,
                    SupervisedSettlementState::Transferred
                    | SupervisedSettlementState::Drained => SupervisedDrainAction::Remove,
                    SupervisedSettlementState::Draining => SupervisedDrainAction::Skip,
                };
                if matches!(action, SupervisedDrainAction::Drain) {
                    *state = SupervisedSettlementState::Draining;
                }
                action
            };
            match action {
                SupervisedDrainAction::Skip => continue,
                SupervisedDrainAction::Remove => {
                    self.remove_supervised(&entry);
                    continue;
                }
                SupervisedDrainAction::Drain => {}
            }
            let result = entry
                .registry
                .settle_registry_scope_tree_boxed(&entry.scope, root_scope)
                .await;
            *lock_or_recover(&entry.state) = SupervisedSettlementState::Drained;
            self.remove_supervised(&entry);
            if let Err(error) = result {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn remove_supervised(&self, entry: &Arc<SupervisedSettlementEntry>) {
        lock_or_recover(&self.supervised)
            .retain(|candidate| !Arc::ptr_eq(candidate, entry));
    }

    fn settle_registry_scope_tree_boxed<'a>(
        &'a self,
        scope: &'a Scope,
        root_scope: &'a Scope,
    ) -> Pin<Box<dyn Future<Output = CoreResult<()>> + Send + 'a>> {
        Box::pin(self.settle_scope_tree(scope, root_scope))
    }

    pub(crate) async fn append_message(
        &self,
        scope: &Scope,
        agent_id: &AgentId,
        lease: &Arc<dyn SessionLease>,
        message: DialogMessage,
    ) -> CoreResult<()> {
        let message = crate::runtime_state::assign_dialog_id(message);
        let reply_interval = scope
            .get_inherited(&EXECUTION_METRICS)
            .ok()
            .flatten()
            .and_then(|metrics| {
                let anchor = message.turn_display_anchor()?;
                metrics
                    .reply_interval_index(&anchor)
                    .map(|index| (metrics, index))
            });
        let fence = self
            .background
            .as_ref()
            .map(|background| background.persistence.history_fence());
        let write = match fence {
            Some(fence) => {
                let lease = Arc::clone(lease);
                let agent_id = agent_id.clone();
                Box::pin(async move {
                    let _fence = fence.lock(&agent_id).await;
                    lease.append_message(&agent_id, message).await
                })
            }
            None => append_owned(Arc::clone(lease), agent_id.clone(), message),
        };
        let entry = Arc::new(StandaloneAppendEntry {
            agent_id: agent_id.clone(),
            scope_lineage: scope.lineage(),
            state: Mutex::new(AppendState {
                write: Some(write),
                failure: None,
                reply_interval,
            }),
            polling: AtomicBool::new(false),
            wakeup: Notify::new(),
        });
        lock_or_recover(&self.appends).push(Arc::clone(&entry));
        let result = drive_append(&entry).await;
        if result.is_ok() {
            self.remove_append(&entry);
        }
        result
    }

    /// Retains one claimed live-injection history append and transfers its commit outcome guard
    /// into the registry-owned write future.
    ///
    /// The caller receives success only from the actual write result; dropping the caller future
    /// leaves the retained write to finish or drop its guard (reporting `Failed`) independently.
    pub(crate) async fn append_injection(
        &self,
        scope: &Scope,
        agent_id: &AgentId,
        lease: &Arc<dyn SessionLease>,
        message: DialogMessage,
        commit_guard: AppendCommitGuard,
    ) -> CoreResult<()> {
        let recovery = crate::recovery::RecoveryExecution::from_scope(scope).or_else(|| {
            scope
                .get_inherited(&crate::recovery::RECOVERY_EXECUTION)
                .ok()
                .flatten()
        });
        let fence = self
            .background
            .as_ref()
            .map(|background| background.persistence.history_fence());
        let delivery = DeliveryEnvelope::ordinary(agent_id.clone(), message, commit_guard);
        self.append_delivery(scope, lease, agent_id, fence, delivery, recovery)
            .await
    }

    /// Retains one mandatory durable report append through the same ordered write path as
    /// ordinary live injections.
    ///
    /// Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
    pub(crate) async fn append_mandatory_report(
        &self,
        scope: &Scope,
        lease: &Arc<dyn SessionLease>,
        fence: Arc<HistoryWriteFence>,
        agent_id: &AgentId,
        message: DialogMessage,
        commit: Arc<dyn MandatoryReportCommit>,
    ) -> CoreResult<()> {
        let delivery = DeliveryEnvelope::mandatory_report(agent_id.clone(), message, commit);
        self.append_delivery(scope, lease, agent_id, Some(fence), delivery, None)
            .await
    }

    async fn append_delivery(
        &self,
        scope: &Scope,
        lease: &Arc<dyn SessionLease>,
        agent_id: &AgentId,
        fence: Option<Arc<HistoryWriteFence>>,
        delivery: DeliveryEnvelope,
        recovery: Option<crate::recovery::RecoveryExecution>,
    ) -> CoreResult<()> {
        let write = crate::injection::retained_delivery_future(
            scope.clone(),
            Arc::clone(lease),
            fence,
            delivery,
            recovery,
        );
        let entry = Arc::new(StandaloneAppendEntry {
            agent_id: agent_id.clone(),
            scope_lineage: scope.lineage(),
            state: Mutex::new(AppendState {
                write: Some(write),
                failure: None,
                reply_interval: None,
            }),
            polling: AtomicBool::new(false),
            wakeup: Notify::new(),
        });
        lock_or_recover(&self.appends).push(Arc::clone(&entry));
        let result = drive_append(&entry).await;
        if result.is_ok() {
            self.remove_append(&entry);
        }
        result
    }

    pub(crate) fn enroll(
        self: &Arc<Self>,
        scope: &Scope,
        agent_id: &AgentId,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationOwner>,
        lease: Arc<dyn SessionLease>,
        assistant: DialogMessage,
        history_guard: Option<OwnedMutexGuard<()>>,
    ) -> CoreResult<ToolBatch> {
        if presentations.len() != calls.len() {
            return Err(CoreError::Config(
                "tool presentation handles are not aligned with the tool batch".to_string(),
            ));
        }
        for (call, owner) in calls.iter().zip(&presentations) {
            let snapshot = owner.handle().snapshot();
            if snapshot.call_id != call.id || snapshot.name != call.name {
                return Err(CoreError::Config(
                    "tool presentation owner does not match its call identity".to_string(),
                ));
            }
        }
        let identity = BatchIdentity {
            scope_id: scope.id(),
            agent_id: agent_id.clone(),
            batch_id,
        };
        let call_ids: Arc<[String]> = calls
            .iter()
            .map(|call| call.id.clone())
            .collect::<Vec<_>>()
            .into();
        let assistant_write =
            append_owned(Arc::clone(&lease), agent_id.clone(), assistant);
        let entry = Arc::new(ToolBatchEntry {
            identity: identity.clone(),
            scope: scope.clone(),
            scope_lineage: scope.lineage(),
            calls,
            presentations,
            call_ids,
            lease,
            background: self.background.clone(),
            live_presentations: self.live_presentations.clone(),
            history_guard: Mutex::new(history_guard),
            state: Mutex::new(BatchState {
                outcome: BatchOutcome::PreDispatch,
                writes: VecDeque::from([assistant_write]),
                failure: None,
                metrics_observed: false,
                pending_presentations: VecDeque::new(),
                pending_acks: Vec::new(),
                turn_interval_frozen: false,
                results_recorded: false,
                wait_receipts_finalized: false,
            }),
            polling: AtomicBool::new(false),
            wakeup: Notify::new(),
        });
        let mut entries = lock_or_recover(&self.entries);
        if entries.iter().any(|existing| existing.identity == identity) {
            return Err(CoreError::Config(
                "tool batch execution identity was registered more than once".to_string(),
            ));
        }
        entries.push(Arc::clone(&entry));
        drop(entries);
        Ok(ToolBatch {
            registry: Arc::clone(self),
            entry,
        })
    }
    pub(crate) fn enroll_child_diagnostic(
        self: &Arc<Self>,
        child_scope: &Scope,
        agent_id: &AgentId,
        cancellation_message: OperationMessage,
    ) -> ChildDiagnostic {
        let entry = Arc::new(ChildDiagnosticEntry {
            agent_id: agent_id.clone(),
            // Exclude the child's own Turn Scope so its pre-hook settlement leaves this entry
            // pending; ancestor scope-tree settlement still includes it.
            scope_lineage: child_scope.lineage(),
            cancellation_message,
            state: Mutex::new(ChildDiagnosticState::Running),
            publish: tokio::sync::Mutex::new(()),
        });
        lock_or_recover(&self.child_diagnostics).push(Arc::clone(&entry));
        ChildDiagnostic {
            registry: Arc::clone(self),
            entry,
        }
    }

    /// Registers one child execution's recovery barrier for lease-owned settlement on abandon.
    pub(crate) fn enroll_child_recovery(
        self: &Arc<Self>,
        scope: &Scope,
        agent_id: &AgentId,
    ) -> ChildRecoverySettlement {
        let entry = Arc::new(ChildRecoveryEntry {
            agent_id: agent_id.clone(),
            scope_lineage: scope.lineage(),
            scope: scope.clone(),
            ancestor: crate::recovery::parent_recovery_execution(scope),
            state: Mutex::new(ChildRecoveryProgress {
                state: ChildRecoveryState::Running,
                finalization: None,
                failure: None,
            }),
        });
        lock_or_recover(&self.child_recoveries).push(Arc::clone(&entry));
        ChildRecoverySettlement {
            registry: Arc::clone(self),
            entry,
        }
    }

    pub(crate) fn register_child_abandonment(
        self: &Arc<Self>,
        agent_id: &AgentId,
        caller_scope: &Scope,
    ) -> ChildAbandonmentRegistration {
        let (sender, _receiver) = watch::channel(None);
        let entry = Arc::new(ChildAbandonmentBarrierEntry {
            agent_id: agent_id.clone(),
            caller_lineage: caller_scope.lineage(),
            abandoned: AtomicBool::new(false),
            sender,
        });
        lock_or_recover(&self.child_barriers).push(Arc::clone(&entry));
        ChildAbandonmentRegistration {
            entry,
            registry: Arc::downgrade(self),
        }
    }

    async fn wait_abandoned_child_barriers(
        &self,
        filter: ChildBarrierMatch<'_>,
    ) -> CoreResult<()> {
        // Clone handles out of the registry lock before awaiting; never hold locks across waits.
        let candidates: Vec<Arc<ChildAbandonmentBarrierEntry>> =
            lock_or_recover(&self.child_barriers)
                .iter()
                .filter(|entry| {
                    if !entry.abandoned.load(Ordering::SeqCst) {
                        return false;
                    }
                    match &filter {
                        ChildBarrierMatch::All => true,
                        ChildBarrierMatch::Agent(agent_id) => &entry.agent_id == *agent_id,
                        ChildBarrierMatch::Scope(scope_id) => {
                            entry.caller_lineage.contains(scope_id)
                        }
                    }
                })
                .cloned()
                .collect();
        let mut first_error = None;
        for entry in candidates {
            if !entry.abandoned.load(Ordering::SeqCst) {
                continue;
            }
            let mut receiver = entry.sender.subscribe();
            let outcome = loop {
                let current = receiver.borrow().clone();
                if let Some(result) = current {
                    break result;
                }
                if receiver.changed().await.is_err() {
                    break Ok(());
                }
            };
            if let Err(error) = outcome {
                if first_error.is_none() {
                    first_error = Some(clone_recovery_error(&error));
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    pub(crate) async fn settle_all(&self, root_scope: &Scope) -> CoreResult<()> {
        let barrier_result = self
            .wait_abandoned_child_barriers(ChildBarrierMatch::All)
            .await;
        let result = self.settle_matching(|_| true, |_| true).await;
        let supervised_result = self
            .settle_supervised(root_scope, SupervisedDrain::All)
            .await;
        let settlement_failed = result.is_err() || supervised_result.is_err();
        let recovery_result = self
            .settle_child_recoveries(|_| true, settlement_failed)
            .await;
        self.settle_child_diagnostics(|_| true, root_scope).await;
        barrier_result
            .and(result)
            .and(supervised_result)
            .and(recovery_result)
    }

    pub(crate) async fn settle_agent(
        &self,
        agent_id: &AgentId,
        root_scope: &Scope,
    ) -> CoreResult<()> {
        let barrier_result = self
            .wait_abandoned_child_barriers(ChildBarrierMatch::Agent(agent_id))
            .await;
        let supervised_result = self
            .settle_supervised(root_scope, SupervisedDrain::Abandoned)
            .await;
        let subtree_lineages: Vec<Arc<[ScopeId]>> = lock_or_recover(&self.child_recoveries)
            .iter()
            .filter(|entry| &entry.agent_id == agent_id)
            .map(|entry| Arc::clone(&entry.scope_lineage))
            .collect();
        let result = self
            .settle_matching(
                |entry| {
                    &entry.identity.agent_id == agent_id
                        || lineage_in_prefixes(&entry.scope_lineage, &subtree_lineages)
                },
                |entry| {
                    &entry.agent_id == agent_id
                        || lineage_in_prefixes(&entry.scope_lineage, &subtree_lineages)
                },
            )
            .await;
        let settlement_failed = result.is_err() || supervised_result.is_err();
        let recovery_result = self
            .settle_child_recoveries(
                |entry| {
                    &entry.agent_id == agent_id
                        || lineage_in_prefixes(&entry.scope_lineage, &subtree_lineages)
                },
                settlement_failed,
            )
            .await;
        self.settle_child_diagnostics(
            |entry| {
                &entry.agent_id == agent_id
                    || subtree_lineages.iter().any(|prefix| {
                        entry.scope_lineage.starts_with(prefix.as_ref())
                            || prefix.starts_with(entry.scope_lineage.as_ref())
                    })
            },
            root_scope,
        )
        .await;
        barrier_result
            .and(result)
            .and(supervised_result)
            .and(recovery_result)
    }

    /// Publishes cancellation diagnostics for child executions whose owning future was dropped.
    ///
    /// Only explicitly abandoned entries are settled here; running or ready children remain with
    /// their owners. Each entry publishes at most once, and distinct children with identical
    /// content are never coalesced.
    pub(crate) async fn settle_abandoned_diagnostics(&self, root_scope: &Scope) {
        self.settle_child_diagnostics(
            |entry| {
                matches!(
                    *lock_or_recover(&entry.state),
                    ChildDiagnosticState::Abandoned
                )
            },
            root_scope,
        )
        .await;
    }

    pub(crate) async fn settle_scope_tree(
        &self,
        scope: &Scope,
        root_scope: &Scope,
    ) -> CoreResult<()> {
        let scope_id = scope.id();
        let barrier_result = self
            .wait_abandoned_child_barriers(ChildBarrierMatch::Scope(scope_id))
            .await;
        let result = self
            .settle_matching(
                |entry| entry.scope_lineage.contains(&scope_id),
                |entry| entry.scope_lineage.contains(&scope_id),
            )
            .await;
        let supervised_result = self
            .settle_supervised(root_scope, SupervisedDrain::Scope(scope_id))
            .await;
        let settlement_failed = result.is_err() || supervised_result.is_err();
        let recovery_result = self
            .settle_child_recoveries(
                |entry| entry.scope_lineage.contains(&scope_id),
                settlement_failed,
            )
            .await;
        self.settle_child_diagnostics(
            |entry| entry.scope_lineage.contains(&scope_id),
            root_scope,
        )
        .await;
        barrier_result
            .and(result)
            .and(supervised_result)
            .and(recovery_result)
    }

    async fn settle_matching(
        &self,
        matches_batch: impl Fn(&ToolBatchEntry) -> bool + Send,
        matches_append: impl Fn(&StandaloneAppendEntry) -> bool + Send,
    ) -> CoreResult<()> {
        let entries = lock_or_recover(&self.entries)
            .iter()
            .filter(|entry| matches_batch(entry))
            .cloned()
            .collect::<Vec<_>>();
        let appends = lock_or_recover(&self.appends)
            .iter()
            .filter(|entry| matches_append(entry))
            .cloned()
            .collect::<Vec<_>>();
        let mut first_error = None;
        for entry in entries {
            if let Err(error) = drive_entry(&entry, true, true).await {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            } else if matches!(
                lock_or_recover(&entry.state).outcome,
                BatchOutcome::Complete | BatchOutcome::Invalid
            ) {
                self.remove(&entry);
            }
        }
        for entry in appends {
            if let Err(error) = drive_append(&entry).await {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            } else {
                self.remove_append(&entry);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn remove(&self, entry: &Arc<ToolBatchEntry>) {
        lock_or_recover(&self.entries).retain(|candidate| !Arc::ptr_eq(candidate, entry));
    }

    fn remove_append(&self, entry: &Arc<StandaloneAppendEntry>) {
        lock_or_recover(&self.appends).retain(|candidate| !Arc::ptr_eq(candidate, entry));
    }

    async fn settle_child_recoveries(
        &self,
        matches: impl Fn(&ChildRecoveryEntry) -> bool + Send,
        settlement_failed: bool,
    ) -> CoreResult<()> {
        let entries = lock_or_recover(&self.child_recoveries)
            .iter()
            .filter(|entry| matches(entry))
            .cloned()
            .collect::<Vec<_>>();
        let mut first_error = None;
        for entry in entries {
            if let Err(error) = self
                .drive_child_recovery(
                    &entry,
                    ChildRecoveryRequest::Drain { settlement_failed },
                )
                .await
            {
                tracing::error!(error = %error.diagnostic(), "failed to settle an abandoned child recovery barrier");
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Drives the one registry-owned finalization future for a child execution.
    ///
    /// The future remains in the entry while callers are dropped, so a later drain or same-ID
    /// admission resumes or joins it instead of stranding the barrier. Write failures stick on
    /// the entry for the lease owner and same-ID admission.
    async fn drive_child_recovery(
        &self,
        entry: &Arc<ChildRecoveryEntry>,
        request: ChildRecoveryRequest,
    ) -> CoreResult<()> {
        let (shared, retained_failure) = {
            let mut progress = lock_or_recover(&entry.state);
            match progress.state {
                ChildRecoveryState::Finalized => return Ok(()),
                ChildRecoveryState::Failed => {
                    let retained = progress.failure.clone();
                    let Some(shared) = progress.finalization.clone() else {
                        let Some(failure) = retained.as_ref() else {
                            return Err(child_recovery_missing_failure());
                        };
                        return Err(clone_recovery_error(failure));
                    };
                    (shared, retained)
                }
                ChildRecoveryState::Started => {
                    let Some(shared) = progress.finalization.clone() else {
                        return Err(child_recovery_missing_failure());
                    };
                    (shared, None)
                }
                ChildRecoveryState::Running | ChildRecoveryState::Abandoned => {
                    let (status, settlement_failed, record_abandoned_metrics) = match request {
                        ChildRecoveryRequest::Owner {
                            status,
                            settlement_failed,
                        } => (status, settlement_failed, false),
                        ChildRecoveryRequest::Drain { settlement_failed } => {
                            if progress.state == ChildRecoveryState::Running {
                                return Ok(());
                            }
                            (
                                TurnCompletionStatus::Cancelled,
                                settlement_failed,
                                progress.state == ChildRecoveryState::Abandoned,
                            )
                        }
                    };
                    let shared = start_child_finalization(
                        entry.scope.clone(),
                        status,
                        settlement_failed,
                        record_abandoned_metrics,
                    );
                    progress.state = ChildRecoveryState::Started;
                    progress.finalization = Some(shared.clone());
                    (shared, None)
                }
            }
        };
        let outcome = shared.await;
        let mut failure = retained_failure.or_else(|| outcome.result.as_ref().err().cloned());
        if outcome.needs_ancestor_uncertainty() {
            if let Some(ancestor) = entry.ancestor.as_ref() {
                if let Err(error) = ancestor.mark_descendant_uncertainty().await {
                    tracing::error!(error = %error.diagnostic(), "failed to propagate child recovery uncertainty");
                    if failure.is_none() {
                        failure = Some(Arc::new(error));
                    }
                }
            }
        }
        if let Some(failure) = failure {
            let retained = {
                let mut progress = lock_or_recover(&entry.state);
                progress.state = ChildRecoveryState::Failed;
                if progress.failure.is_none() {
                    progress.failure = Some(Arc::clone(&failure));
                }
                progress.failure.clone().unwrap_or(failure)
            };
            return Err(clone_recovery_error(&retained));
        }
        {
            let mut progress = lock_or_recover(&entry.state);
            progress.state = ChildRecoveryState::Finalized;
            progress.failure = None;
        }
        self.remove_child_recovery(entry);
        Ok(())
    }

    fn remove_child_recovery(&self, entry: &Arc<ChildRecoveryEntry>) {
        lock_or_recover(&self.child_recoveries)
            .retain(|candidate| !Arc::ptr_eq(candidate, entry));
    }
    async fn settle_child_diagnostics(
        &self,
        matches_child: impl Fn(&ChildDiagnosticEntry) -> bool + Send,
        root_scope: &Scope,
    ) {
        let entries = lock_or_recover(&self.child_diagnostics).clone();
        for entry in entries {
            if !matches_child(&entry) {
                continue;
            }
            self.settle_child_diagnostic_entry(&entry, root_scope).await;
        }
    }

    async fn settle_child_diagnostic_entry(
        &self,
        entry: &Arc<ChildDiagnosticEntry>,
        root_scope: &Scope,
    ) {
        let _publish = entry.publish.lock().await;
        let message = {
            let state = lock_or_recover(&entry.state);
            match &*state {
                ChildDiagnosticState::Running | ChildDiagnosticState::Settled => return,
                ChildDiagnosticState::Ready(message) => message.clone(),
                ChildDiagnosticState::Abandoned => Some(entry.cancellation_message.clone()),
            }
        };
        if let Some(message) = message {
            if let Err(error) = message.publish(root_scope).await {
                tracing::warn!(error = %error.diagnostic(), "failed to publish child operation message");
            }
        }
        *lock_or_recover(&entry.state) = ChildDiagnosticState::Settled;
        self.remove_child_diagnostic(entry);
    }

    fn remove_child_diagnostic(&self, entry: &Arc<ChildDiagnosticEntry>) {
        lock_or_recover(&self.child_diagnostics).retain(|candidate| !Arc::ptr_eq(candidate, entry));
    }
}

impl ChildDiagnostic {
    pub(crate) fn complete(&self, message: Option<OperationMessage>) {
        let mut state = lock_or_recover(&self.entry.state);
        if matches!(*state, ChildDiagnosticState::Running) {
            *state = ChildDiagnosticState::Ready(message);
        }
    }

    pub(crate) async fn settle(&self, root_scope: &Scope) {
        self.registry
            .settle_child_diagnostic_entry(&self.entry, root_scope)
            .await;
    }
}

impl Drop for ChildDiagnostic {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.entry.state);
        if matches!(*state, ChildDiagnosticState::Running) {
            *state = ChildDiagnosticState::Abandoned;
        }
    }
}

impl ChildRecoverySettlement {
    /// Finalizes the child's recovery barrier on the child's own exit path and disarms settlement.
    pub(crate) async fn finalize(
        &self,
        status: TurnCompletionStatus,
        settlement_failed: bool,
    ) -> CoreResult<()> {
        self.registry
            .drive_child_recovery(
                &self.entry,
                ChildRecoveryRequest::Owner {
                    status,
                    settlement_failed,
                },
            )
            .await
    }
}

impl Drop for ChildRecoverySettlement {
    fn drop(&mut self) {
        let mut progress = lock_or_recover(&self.entry.state);
        if progress.state == ChildRecoveryState::Running {
            progress.state = ChildRecoveryState::Abandoned;
        }
    }
}

/// Shared child recovery finalization. Dropped children drained by the lease owner journal their
/// already-frozen intervals once through the inherited lease here.
fn start_child_finalization(
    scope: Scope,
    status: TurnCompletionStatus,
    settlement_failed: bool,
    record_abandoned_metrics: bool,
) -> SharedChildFinalization {
    let future: Pin<Box<dyn Future<Output = ChildFinalizationOutcome> + Send + 'static>> =
        Box::pin(async move {
            let (execution_metrics, lease) = if record_abandoned_metrics {
                (
                    scope.get_inherited(&EXECUTION_METRICS).ok().flatten(),
                    scope.get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE).ok().flatten(),
                )
            } else {
                (None, None)
            };
            let execution = RecoveryExecution::from_scope(&scope);
            let (execution_present, phase_before, terminal_before, block_before) =
                match execution.as_ref() {
                    Some(execution) => {
                        let record = execution.snapshot().await;
                        (
                            true,
                            Some(record.phase),
                            record.terminal_outcome.as_ref().map(|outcome| outcome.status),
                            record.retry.block_reason,
                        )
                    }
                    None => (false, None, None, None),
                };
            let result = match execution.as_ref() {
                Some(_) if phase_before == Some(AgentRecoveryPhase::Terminal) => Ok(()),
                Some(execution) => {
                    execution
                        .finalize(&scope, status, settlement_failed)
                        .await
                }
                None => Ok(()),
            };
            let (terminal_after, block_after) = match execution.as_ref() {
                Some(execution) => {
                    let record = execution.snapshot().await;
                    (
                        record.terminal_outcome.as_ref().map(|outcome| outcome.status),
                        record.retry.block_reason,
                    )
                }
                None => (None, None),
            };
            let outcome = ChildFinalizationOutcome {
                result: result.map_err(Arc::new),
                requested_status: status,
                settlement_failed,
                execution_present,
                phase_before,
                terminal_status: terminal_after.or(terminal_before),
                block_reason: block_after.or(block_before),
            };
            if let Some(execution_metrics) = execution_metrics.as_ref() {
                let final_status = outcome.terminal_status.unwrap_or(outcome.requested_status);
                if let Some(record) = execution_metrics.record(final_status) {
                    match lease.as_ref() {
                        Some(lease) => {
                            if lease.record_turn_metrics(&record).await.is_err() {
                                tracing::warn!("failed to record dropped child turn metrics");
                            }
                        }
                        None => {
                            tracing::warn!("dropped child turn metrics lease is unavailable");
                        }
                    }
                }
                execution_metrics.retire_active();
            }
            // Retire only this child scope's exact local generation after final settlement and
            // metrics; retained descendants or parent executions must stay untouched.
            crate::recovery::release_recovery_generation(&scope);
            outcome
        });
    future.shared()
}

fn clone_recovery_error(error: &CoreError) -> CoreError {
    match error {
        CoreError::External { extension, message } => CoreError::External {
            extension: extension.clone(),
            message: message.clone(),
        },
        other => CoreError::External {
            extension: "rcode-agent-runtime".to_string(),
            message: other.to_string(),
        },
    }
}

fn child_recovery_missing_failure() -> CoreError {
    CoreError::External {
        extension: "rcode-agent-runtime".to_string(),
        message: "child recovery finalization failed without a retained failure".to_string(),
    }
}

fn lineage_in_prefixes(lineage: &[ScopeId], prefixes: &[Arc<[ScopeId]>]) -> bool {
    prefixes
        .iter()
        .any(|prefix| lineage.starts_with(prefix.as_ref()))
}

fn background_ack(entry: &ToolBatchEntry, owner: &ToolPresentationOwner) -> Option<BgTaskAck> {
    let background = entry.background.as_ref()?;
    background.ack(&owner.handle().snapshot().execution_id)
}

/// Discards one unaccepted inline delivery action without running it.
fn discard_inline_delivery(owner: &ToolPresentationOwner) {
    if owner.handle().is_enrolled() {
        let _ = owner.take_delivery();
    }
}

fn discard_batch_deliveries(entry: &ToolBatchEntry) {
    for owner in &entry.presentations {
        discard_inline_delivery(owner);
    }
}

fn background_ack_reason(
    entry: &ToolBatchEntry,
    owner: &ToolPresentationOwner,
) -> Option<BgTaskTransferReason> {
    let background = entry.background.as_ref()?;
    background.ack_reason(&owner.handle().snapshot().execution_id)
}

/// Seals one transferred invocation as its paired background acknowledgement row.
///
/// The original row never carries final content, a provider callback frame, or provider extra;
/// its sealed display record stays display-ineligible while the accepted extra remains readable
/// for the terminal report.
fn settle_background_ack(
    owner: &ToolPresentationOwner,
    ack: &BgTaskAck,
    reason: Option<BgTaskTransferReason>,
    timestamp_ms: u64,
) -> CoreResult<(DialogMessage, Option<ToolPresentation>)> {
    discard_inline_delivery(owner);
    let result = match reason {
        Some(reason) => ack.tool_result_for_reason(reason),
        None => ack.tool_result(),
    };
    let mut message = DialogMessage::tool_result(&result, timestamp_ms);
    ack.write_to_message(&mut message)?;
    let _ = owner.mark_backgrounded();
    let sealed = crate::tool_presentation::seal_invocation(
        owner,
        ToolPresentationStatus::Backgrounded,
        Some(&result),
    );
    owner.write_metadata(&mut message);
    Ok((message, sealed))
}

fn abandon_acks(entry: &ToolBatchEntry, acks: &[BgTaskAck]) {
    if acks.is_empty() {
        return;
    }
    if let Some(background) = entry.background.as_ref() {
        for ack in acks {
            background.persistence.ack_abandoned(ack);
        }
    }
}

fn abandon_pending_acks(entry: &ToolBatchEntry) {
    let acks: Vec<BgTaskAck> = lock_or_recover(&entry.state)
        .pending_acks
        .drain(..)
        .collect();
    abandon_acks(entry, &acks);
}

fn signal_settled_acks(entry: &ToolBatchEntry) {
    let acks: Vec<BgTaskAck> = lock_or_recover(&entry.state)
        .pending_acks
        .drain(..)
        .collect();
    if let Some(background) = entry.background.as_ref() {
        for ack in &acks {
            background.persistence.settled(ack);
        }
    }
}

fn release_history_guard(entry: &ToolBatchEntry) {
    lock_or_recover(&entry.history_guard).take();
}

/// Finalizes the deferred management-wait consumption receipts for one batch exactly once.
///
/// Validated recorded results may commit only the non-transferred invocations' accepted receipts;
/// transferred invocations are settled by the background executor after their own report is
/// durable. Every failure/unresolved/malformed path releases without durable consumption.
fn settle_wait_receipts(entry: &ToolBatchEntry, commit: bool) {
    {
        let mut state = lock_or_recover(&entry.state);
        if state.wait_receipts_finalized {
            return;
        }
        state.wait_receipts_finalized = true;
    }
    if commit {
        let owners: Vec<ToolPresentationOwner> = entry
            .presentations
            .iter()
            .filter(|owner| background_ack(entry, owner).is_none())
            .cloned()
            .collect();
        if !owners.is_empty() {
            crate::background::commit_wait_receipts(&entry.scope, &owners);
        }
    } else {
        crate::background::release_wait_receipts(&entry.scope, &entry.presentations);
    }
}

impl Drop for ToolBatchEntry {
    fn drop(&mut self) {
        for owner in &self.presentations {
            discard_inline_delivery(owner);
        }
        if !lock_or_recover(&self.state).wait_receipts_finalized {
            crate::background::release_wait_receipts(&self.scope, &self.presentations);
        }
    }
}

fn abandon_entry(entry: &ToolBatchEntry) {
    abandon_pending_acks(entry);
    let pending_writes: Vec<AppendFuture> = {
        let mut state = lock_or_recover(&entry.state);
        state.writes.drain(..).collect()
    };
    drop(pending_writes);
    release_history_guard(entry);
    settle_wait_receipts(entry, false);
}

enum ResultPlan {
    Ack {
        message: DialogMessage,
        sealed: Option<ToolPresentation>,
    },
    Delivery {
        index: usize,
        fallback: ToolCallResult,
        future: BgTaskFuture,
    },
    Plain {
        index: usize,
    },
}

struct PreparedResultRow {
    message: DialogMessage,
    sealed: Option<ToolPresentation>,
    wait_commit: Option<(String, Vec<String>)>,
}

/// Seals one validated inline result and builds its paired history row and provisional wait links.
fn build_result_row(
    scope: &Scope,
    owner: &ToolPresentationOwner,
    result: &ToolCallResult,
) -> PreparedResultRow {
    let execution_id = owner.handle().snapshot().execution_id;
    let accepted_report_execution_ids =
        rcode_protocol::accepted_bgtask_wait_report_execution_ids(scope, &execution_id);
    let sealed = crate::tool_presentation::seal_invocation(
        owner,
        crate::tool_presentation::status_for_result(result),
        Some(result),
    );
    let mut message = DialogMessage::tool_result(result, now_ms());
    // Links stay provisional in the queued metadata only; live handles and child
    // capture remain link-free until this paired row append succeeds.
    let wait_commit = match accepted_report_execution_ids {
        Some(report_execution_ids) if !report_execution_ids.is_empty() => {
            match owner.write_metadata_with_consumed_report_execution_ids(
                &mut message,
                &report_execution_ids,
            ) {
                Ok(()) => Some((execution_id, report_execution_ids)),
                Err(error) => {
                    rcode_protocol::release_bgtask_wait_receipt(scope, &execution_id);
                    tracing::warn!(
                        execution_id = %execution_id,
                        error = %error.diagnostic(),
                        "failed to link consumed background reports to wait result"
                    );
                    owner.write_metadata(&mut message);
                    None
                }
            }
        }
        Some(report_execution_ids) => {
            owner.write_metadata(&mut message);
            Some((execution_id, report_execution_ids))
        }
        None => {
            owner.write_metadata(&mut message);
            None
        }
    };
    PreparedResultRow {
        message,
        sealed,
        wait_commit,
    }
}

/// Defers terminal presentation insertion until its ordered row is polled in a staged batch.
fn defer_snapshot_write(
    entry: Weak<ToolBatchEntry>,
    snapshot: Option<ToolPresentation>,
    write: AppendFuture,
) -> AppendFuture {
    let Some(snapshot) = snapshot else {
        return write;
    };
    Box::pin(async move {
        if let Some(entry) = entry.upgrade() {
            crate::child_display::apply_settled_presentation(&entry.scope, &snapshot);
            lock_or_recover(&entry.state)
                .pending_presentations
                .push_back(snapshot);
        }
        write.await
    })
}

/// Awaits one admitted inline delivery once, then seals and appends its delivered result.
///
/// The delivery future stays owned by the queued append future, so an interrupted settlement
/// driver resumes the same action instead of running it again.
#[allow(clippy::too_many_arguments)]
fn inline_delivery_write(
    entry: Weak<ToolBatchEntry>,
    scope: Scope,
    lease: Arc<dyn SessionLease>,
    agent_id: AgentId,
    owner: ToolPresentationOwner,
    call_id: String,
    call_name: String,
    fallback: ToolCallResult,
    delivery: BgTaskFuture,
    record_metrics: bool,
) -> AppendFuture {
    Box::pin(async move {
        let delivered = std::panic::AssertUnwindSafe(delivery)
            .catch_unwind()
            .await;
        let result = match delivered {
            Ok(delivered)
                if delivered.call_id == call_id && delivered.name == call_name =>
            {
                delivered
            }
            Ok(_) => {
                tracing::warn!(
                    call_id = %call_id,
                    "inline result delivery returned a mismatched invocation identity"
                );
                fallback
            }
            Err(_) => {
                tracing::error!(
                    call_id = %call_id,
                    "inline result delivery panicked"
                );
                fallback
            }
        };
        if !record_metrics {
            owner.handle().discard_extra();
        }
        let PreparedResultRow {
            message,
            sealed,
            wait_commit,
        } = build_result_row(&scope, &owner, &result);
        if let Some(snapshot) = sealed {
            crate::child_display::apply_settled_presentation(&scope, &snapshot);
            if let Some(entry) = entry.upgrade() {
                lock_or_recover(&entry.state)
                    .pending_presentations
                    .push_back(snapshot);
            }
        }
        match wait_commit {
            Some((execution_id, report_execution_ids)) => match entry.upgrade() {
                Some(entry) => {
                    append_wait_result(
                        lease,
                        agent_id,
                        message,
                        entry,
                        owner,
                        execution_id,
                        report_execution_ids,
                    )
                    .await
                }
                None => append_owned(lease, agent_id, message).await,
            },
            None => append_owned(lease, agent_id, message).await,
        }
    })
}

impl ToolBatch {
    /// Polls the registered assistant append to completion without resolving the tool outcomes.
    pub(crate) async fn flush_assistant(&self) -> CoreResult<()> {
        drive_entry(&self.entry, false, false).await
    }

    /// Records that the executor is about to receive its first actual poll.
    pub(crate) fn mark_dispatched(&self) -> CoreResult<()> {
        let mut state = lock_or_recover(&self.entry.state);
        if let Some(message) = &state.failure {
            return Err(previous_write_error(message));
        }
        if state.outcome != BatchOutcome::PreDispatch {
            return Err(CoreError::Config(
                "tool batch is not awaiting executor dispatch".to_string(),
            ));
        }
        state.outcome = BatchOutcome::Dispatched;
        Ok(())
    }


    pub(crate) fn call_ids(&self) -> Arc<[String]> {
        Arc::clone(&self.entry.call_ids)
    }

    /// Enrolls ordered, validated result messages before their first append poll.
    pub(crate) fn record_results(
        &self,
        results: &[ToolCallResult],
        lease: &Arc<dyn SessionLease>,
        execution_metrics: &ExecutionMetrics,
        record_metrics: bool,
    ) -> CoreResult<()> {
        if results.len() != self.entry.calls.len()
            || results.len() != self.entry.presentations.len()
        {
            discard_batch_deliveries(&self.entry);
            return Err(CoreError::Config(
                "tool results are not aligned with the enrolled tool batch".to_string(),
            ));
        }
        if self
            .entry
            .calls
            .iter()
            .zip(results)
            .any(|(call, result)| result.call_id != call.id || result.name != call.name)
        {
            discard_batch_deliveries(&self.entry);
            return Err(CoreError::Config(
                "tool results are not aligned with the enrolled tool batch".to_string(),
            ));
        }
        {
            let mut state = lock_or_recover(&self.entry.state);
            if state.failure.is_some()
                || !matches!(
                    state.outcome,
                    BatchOutcome::PreDispatch | BatchOutcome::Dispatched
                )
            {
                drop(state);
                discard_batch_deliveries(&self.entry);
                return Err(CoreError::Config(
                    "tool batch no longer accepts validated results".to_string(),
                ));
            }
            state.outcome = BatchOutcome::Recording;
        }
        let mut acks = Vec::new();
        let mut ack_prepared: Vec<Option<(DialogMessage, Option<ToolPresentation>)>> =
            (0..results.len()).map(|_| None).collect();
        // Settle all transferred acknowledgements first so no inline action is admitted before
        // every fallible acknowledgement path has succeeded.
        for (index, owner) in self.entry.presentations.iter().enumerate() {
            let Some(ack) = background_ack(&self.entry, owner) else {
                continue;
            };
            match settle_background_ack(
                owner,
                &ack,
                background_ack_reason(&self.entry, owner),
                now_ms(),
            ) {
                Ok((message, sealed)) => {
                    acks.push(ack);
                    ack_prepared[index] = Some((message, sealed));
                }
                Err(error) => {
                    acks.push(ack);
                    abandon_acks(&self.entry, &acks);
                    discard_batch_deliveries(&self.entry);
                    let mut state = lock_or_recover(&self.entry.state);
                    state.failure = Some(error.to_string());
                    state.outcome = BatchOutcome::Invalid;
                    return Err(error);
                }
            }
        }
        let mut plans = Vec::with_capacity(results.len());
        for (index, (result, owner)) in results
            .iter()
            .zip(&self.entry.presentations)
            .enumerate()
        {
            if let Some((message, sealed)) = ack_prepared[index].take() {
                plans.push(ResultPlan::Ack { message, sealed });
                continue;
            }
            let delivery = if record_metrics {
                owner
                    .handle()
                    .is_enrolled()
                    .then(|| owner.take_delivery())
                    .flatten()
            } else {
                // Synthetic error rows are not the invocation's winning result; never run an
                // inline capture action against them.
                discard_inline_delivery(owner);
                None
            };
            match delivery {
                Some(action) => {
                    let fallback = result.clone();
                    let action_result = result.clone();
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        action(action_result)
                    })) {
                        Ok(future) => plans.push(ResultPlan::Delivery {
                            index,
                            fallback,
                            future,
                        }),
                        Err(_) => {
                            tracing::error!(
                                call_id = %result.call_id,
                                "inline result delivery action panicked during admission"
                            );
                            plans.push(ResultPlan::Plain { index });
                        }
                    }
                }
                None => plans.push(ResultPlan::Plain { index }),
            }
        }
        let staged = plans
            .iter()
            .any(|plan| matches!(plan, ResultPlan::Delivery { .. }));
        let weak_entry = Arc::downgrade(&self.entry);
        let mut pending = Vec::with_capacity(results.len());
        let mut writes = Vec::with_capacity(results.len());
        for plan in plans {
            match plan {
                ResultPlan::Ack { message, sealed } => {
                    let write = append_owned(
                        Arc::clone(lease),
                        self.entry.identity.agent_id.clone(),
                        message,
                    );
                    if staged {
                        writes.push(defer_snapshot_write(weak_entry.clone(), sealed, write));
                    } else {
                        if let Some(snapshot) = sealed {
                            crate::child_display::apply_settled_presentation(
                                &self.entry.scope,
                                &snapshot,
                            );
                            pending.push(snapshot);
                        }
                        writes.push(write);
                    }
                }
                ResultPlan::Delivery {
                    index,
                    fallback,
                    future,
                } => {
                    let owner = self.entry.presentations[index].clone();
                    writes.push(inline_delivery_write(
                        weak_entry.clone(),
                        self.entry.scope.clone(),
                        Arc::clone(lease),
                        self.entry.identity.agent_id.clone(),
                        owner,
                        self.entry.calls[index].id.clone(),
                        self.entry.calls[index].name.clone(),
                        fallback,
                        future,
                        record_metrics,
                    ));
                }
                ResultPlan::Plain { index } => {
                    let owner = &self.entry.presentations[index];
                    if !record_metrics {
                        owner.handle().discard_extra();
                    }
                    let PreparedResultRow {
                        message,
                        sealed,
                        wait_commit,
                    } = build_result_row(&self.entry.scope, owner, &results[index]);
                    let write = match wait_commit {
                        Some((execution_id, report_execution_ids)) => append_wait_result(
                            Arc::clone(lease),
                            self.entry.identity.agent_id.clone(),
                            message,
                            Arc::clone(&self.entry),
                            owner.clone(),
                            execution_id,
                            report_execution_ids,
                        ),
                        None => append_owned(
                            Arc::clone(lease),
                            self.entry.identity.agent_id.clone(),
                            message,
                        ),
                    };
                    if staged {
                        writes.push(defer_snapshot_write(weak_entry.clone(), sealed, write));
                    } else {
                        if let Some(snapshot) = sealed {
                            crate::child_display::apply_settled_presentation(
                                &self.entry.scope,
                                &snapshot,
                            );
                            pending.push(snapshot);
                        }
                        writes.push(write);
                    }
                }
            }
        }
        let observe;
        {
            let mut state = lock_or_recover(&self.entry.state);
            state.outcome = BatchOutcome::Known;
            state.results_recorded = true;
            state.writes.extend(writes);
            state.pending_presentations.extend(pending);
            state.pending_acks.extend(acks);
            observe = record_metrics && !state.metrics_observed;
            state.metrics_observed |= record_metrics;
        }
        self.entry.wakeup.notify_waiters();
        if observe {
            execution_metrics.observe_tools(results);
        }
        Ok(())
    }

    /// Preserves the existing malformed-result failure behavior without inventing outcomes.
    pub(crate) async fn discard_malformed_results(&self) {
        let mut snapshots = Vec::new();
        let mut abandoned = {
            let mut state = lock_or_recover(&self.entry.state);
            if matches!(
                state.outcome,
                BatchOutcome::PreDispatch | BatchOutcome::Dispatched
            ) {
                state.outcome = BatchOutcome::Invalid;
            }
            snapshots.extend(state.pending_presentations.drain(..));
            state.pending_acks.drain(..).collect::<Vec<_>>()
        };
        for owner in &self.entry.presentations {
            if let Some(ack) = background_ack(&self.entry, owner) {
                let _ = owner.mark_backgrounded();
                if !abandoned.iter().any(|existing| existing.task_id == ack.task_id) {
                    abandoned.push(ack);
                }
            }
            discard_inline_delivery(owner);
            if let Some(snapshot) = crate::tool_presentation::seal_invocation(
                owner,
                ToolPresentationStatus::OutcomeUnknown,
                None,
            ) {
                snapshots.push(snapshot);
            }
        }
        abandon_acks(&self.entry, &abandoned);
        release_history_guard(&self.entry);
        settle_wait_receipts(&self.entry, false);
        self.registry.remove(&self.entry);
        for snapshot in snapshots {
            crate::child_display::apply_settled_presentation(
                &self.entry.scope,
                &snapshot,
            );
            crate::tool_presentation::publish_completed(&self.entry.scope, snapshot).await;
        }
    }

    /// Finishes known result writes and removes the settled batch from the root registry.
    pub(crate) async fn flush_results(&self) -> CoreResult<()> {
        let result = drive_entry(&self.entry, false, true).await;
        if result.is_ok()
            && matches!(
                lock_or_recover(&self.entry.state).outcome,
                BatchOutcome::Complete | BatchOutcome::Invalid
            )
        {
            self.registry.remove(&self.entry);
        }
        result
    }
}

fn append_owned(
    lease: Arc<dyn SessionLease>,
    agent_id: AgentId,
    message: DialogMessage,
) -> AppendFuture {
    let message = crate::runtime_state::assign_dialog_id(message);
    Box::pin(async move { lease.append_message(&agent_id, message).await })
}

/// Appends one accepted wait result row and commits its report links and receipt only after the
/// exact row becomes durable. Live handles and child capture were link-free until this point.
fn append_wait_result(
    lease: Arc<dyn SessionLease>,
    agent_id: AgentId,
    message: DialogMessage,
    entry: Arc<ToolBatchEntry>,
    owner: ToolPresentationOwner,
    execution_id: String,
    report_execution_ids: Vec<String>,
) -> AppendFuture {
    let message = crate::runtime_state::assign_dialog_id(message);
    Box::pin(async move {
        lease.append_message(&agent_id, message).await?;
        if !report_execution_ids.is_empty() {
            match owner.commit_consumed_report_execution_ids(report_execution_ids) {
                Ok(snapshot) => {
                    {
                        let mut state = lock_or_recover(&entry.state);
                        if let Some(pending) = state
                            .pending_presentations
                            .iter_mut()
                            .find(|pending| pending.execution_id == snapshot.execution_id)
                        {
                            *pending = snapshot.clone();
                        }
                    }
                    crate::child_display::apply_settled_presentation(&entry.scope, &snapshot);
                }
                Err(error) => {
                    tracing::warn!(
                        execution_id = %execution_id,
                        error = %error.diagnostic(),
                        "failed to commit consumed report links on durable wait result"
                    );
                }
            }
        }
        rcode_protocol::commit_bgtask_wait_receipt(&entry.scope, &execution_id);
        Ok(())
    })
}

async fn publish_pending_presentations(entry: &Arc<ToolBatchEntry>) {
    loop {
        let next = {
            let mut state = lock_or_recover(&entry.state);
            state.pending_presentations.pop_front()
        };
        let Some(presentation) = next else {
            break;
        };
        crate::tool_presentation::publish_completed(&entry.scope, presentation).await;
    }
}

/// Freezes the batch interval once its ordered writes are durable, attaches it to the last
/// ordered terminal snapshot, retires live handles, and publishes those terminal snapshots.
async fn publish_completed_batch(entry: &Arc<ToolBatchEntry>) {
    let last_execution_id = entry
        .presentations
        .last()
        .map(|owner| owner.handle().snapshot().execution_id);
    if let Some(last_execution_id) = last_execution_id {
        let should_freeze = {
            let state = lock_or_recover(&entry.state);
            !state.turn_interval_frozen && !state.pending_presentations.is_empty()
        };
        if should_freeze {
            let metrics = entry
                .scope
                .get_inherited(&EXECUTION_METRICS)
                .ok()
                .flatten();
            let mut state = lock_or_recover(&entry.state);
            if !state.turn_interval_frozen && !state.pending_presentations.is_empty() {
                state.turn_interval_frozen = true;
                if let Some(metrics) = metrics.as_ref() {
                    if let Some(interval) =
                        metrics.freeze_interval(Some(last_execution_id.clone()))
                    {
                        if let Some(presentation) = state
                            .pending_presentations
                            .iter_mut()
                            .find(|presentation| presentation.execution_id == last_execution_id)
                        {
                            presentation.turn_interval = Some(interval);
                        }
                    }
                }
            }
        }
    }
    if let Some(live) = &entry.live_presentations {
        let handles = entry
            .presentations
            .iter()
            .map(|owner| owner.handle())
            .collect::<Vec<_>>();
        live.retire(&handles);
    }
    publish_pending_presentations(entry).await;
}

/// Publishes terminal snapshots after a failed append without freezing a batch interval or
/// inventing result messages for unsealed invocations.
async fn publish_interrupted_presentations(entry: &Arc<ToolBatchEntry>) {
    let mut presentations = {
        let mut state = lock_or_recover(&entry.state);
        state.pending_presentations.drain(..).collect::<Vec<_>>()
    };
    for owner in &entry.presentations {
        discard_inline_delivery(owner);
        if let Some(snapshot) = crate::tool_presentation::seal_invocation(
            owner,
            ToolPresentationStatus::OutcomeUnknown,
            None,
        ) {
            presentations.push(snapshot);
        }
    }
    for presentation in presentations {
        // Wait links are committed only after their exact paired row append succeeds, so any
        // links here are already durable; uncommitted rows remain link-free.
        crate::child_display::apply_settled_presentation(&entry.scope, &presentation);
        crate::tool_presentation::publish_completed(&entry.scope, presentation).await;
    }
}

/// Builds one durable paired result row for an observed handoff receipt outcome, preserving its
/// metadata (`TOOL_RESULT_IS_ERROR_KEY`, presentation metadata and wait links) verbatim.
fn build_handoff_result_write(
    entry: &Arc<ToolBatchEntry>,
    owner: &ToolPresentationOwner,
    result: &ToolCallResult,
) -> (AppendFuture, Option<ToolPresentation>) {
    let PreparedResultRow {
        message,
        sealed,
        wait_commit,
    } = build_result_row(&entry.scope, owner, result);
    let write = match wait_commit {
        Some((execution_id, report_execution_ids)) => append_wait_result(
            Arc::clone(&entry.lease),
            entry.identity.agent_id.clone(),
            message,
            Arc::clone(entry),
            owner.clone(),
            execution_id,
            report_execution_ids,
        ),
        None => append_owned(
            Arc::clone(&entry.lease),
            entry.identity.agent_id.clone(),
            message,
        ),
    };
    (write, sealed)
}

async fn drive_entry(
    entry: &Arc<ToolBatchEntry>,
    settle_unresolved: bool,
    finish_known: bool,
) -> CoreResult<()> {
    let _poller = acquire_poller(&entry.polling, &entry.wakeup).await;
    loop {
        match poll_next_write(entry).await {
            Ok(true) => continue,
            Ok(false) => {}
            Err(error) => {
                // An interrupted append path still seals outstanding displays without
                // inventing result messages, so no managed invocation remains running.
                abandon_entry(entry);
                publish_interrupted_presentations(entry).await;
                return Err(error);
            }
        }
        let mut observed_tools: Vec<ToolCallResult> = Vec::new();
        let mut observe_harvested_metrics = false;
        let next = {
            let mut state = lock_or_recover(&entry.state);
            if state.outcome == BatchOutcome::Recording {
                DriveNext::WaitRecording
            } else if let Some(message) = &state.failure {
                DriveNext::Fail(previous_write_error(message))
            } else if !state.writes.is_empty() {
                DriveNext::Continue
            } else {
                match state.outcome {
                    BatchOutcome::PreDispatch if settle_unresolved => {
                        state.outcome = BatchOutcome::Recording;
                        DriveNext::SealUndispatched
                    }
                    BatchOutcome::Dispatched if settle_unresolved => {
                        state.outcome = BatchOutcome::Unknown;
                        let handoff_receipt = entry
                            .scope
                            .get_inherited(&keys::TOOL_HANDOFF_RECEIPT)
                            .ok()
                            .flatten();
                        let max_output_chars = entry
                            .scope
                            .get_inherited::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                            .ok()
                            .flatten()
                            .map(|policy| policy.max_output_chars);
                        let mut failure = None;
                        for (call, owner) in entry.calls.iter().zip(&entry.presentations) {
                            let ack = background_ack(entry, owner);
                            if let Some(ack) = ack {
                                let (message, sealed) =
                                    match settle_background_ack(
                                        owner,
                                        &ack,
                                        background_ack_reason(entry, owner),
                                        now_ms(),
                                    ) {
                                        Ok(built) => built,
                                        Err(error) => {
                                            state.failure = Some(error.to_string());
                                            state.outcome = BatchOutcome::Invalid;
                                            state.pending_acks.push(ack);
                                            failure = Some(error);
                                            break;
                                        }
                                    };
                                state.pending_acks.push(ack);
                                if let Some(snapshot) = sealed {
                                    crate::child_display::apply_settled_presentation(
                                        &entry.scope,
                                        &snapshot,
                                    );
                                    state.pending_presentations.push_back(snapshot);
                                }
                                state.writes.push_back(append_owned(
                                    Arc::clone(&entry.lease),
                                    entry.identity.agent_id.clone(),
                                    message,
                                ));
                                continue;
                            }
                            discard_inline_delivery(owner);
                            // AGT-API-04, AGT-ACC-29: harvest an observed executor outcome once,
                            // before the unknown fallback, verbatim and never replaced.
                            if let Some(result) = handoff_receipt
                                .as_ref()
                                .and_then(|receipt| receipt.outcome(&call.id))
                            {
                                if result.call_id == call.id && result.name == call.name {
                                    let mut result = result;
                                    // Enforce the captured output ceiling when persisting a
                                    // harvested receipt; already-bounded outputs never re-clip.
                                    if let Some(max_output_chars) = max_output_chars {
                                        if let Some((boundary, _)) =
                                            result.output.char_indices().nth(max_output_chars)
                                        {
                                            result.output.truncate(boundary);
                                            result.truncated = true;
                                        }
                                    }
                                    let (write, sealed) = build_handoff_result_write(
                                        entry,
                                        owner,
                                        &result,
                                    );
                                    if let Some(snapshot) = sealed {
                                        crate::child_display::apply_settled_presentation(
                                            &entry.scope,
                                            &snapshot,
                                        );
                                        state.pending_presentations.push_back(snapshot);
                                    }
                                    state.writes.push_back(write);
                                    observed_tools.push(result);
                                    continue;
                                }
                            }
                            let sealed = crate::tool_presentation::seal_invocation(
                                owner,
                                ToolPresentationStatus::OutcomeUnknown,
                                None,
                            );
                            let mut marker =
                                DialogMessage::tool_outcome_unknown(call.id.clone(), now_ms());
                            owner.write_metadata(&mut marker);
                            if let Some(snapshot) = sealed {
                                crate::child_display::apply_settled_presentation(
                                    &entry.scope,
                                    &snapshot,
                                );
                                state.pending_presentations.push_back(snapshot);
                            }
                            state.writes.push_back(append_owned(
                                Arc::clone(&entry.lease),
                                entry.identity.agent_id.clone(),
                                marker,
                            ));
                        }
                        match failure {
                            Some(error) => DriveNext::Fail(error),
                            None => {
                                if !observed_tools.is_empty() && !state.metrics_observed {
                                    state.metrics_observed = true;
                                    observe_harvested_metrics = true;
                                }
                                DriveNext::Continue
                            }
                        }
                    }
                    BatchOutcome::Known if finish_known || settle_unresolved => {
                        state.outcome = BatchOutcome::Complete;
                        DriveNext::Complete
                    }
                    BatchOutcome::Unknown if settle_unresolved => {
                        state.outcome = BatchOutcome::Complete;
                        DriveNext::Complete
                    }
                    BatchOutcome::Invalid => {
                        state.outcome = BatchOutcome::Complete;
                        DriveNext::ReleaseAndReturn
                    }
                    BatchOutcome::Complete => {
                        state.outcome = BatchOutcome::Complete;
                        DriveNext::Complete
                    }
                    _ => DriveNext::Return,
                }
            }
        };
        if observe_harvested_metrics {
            if let Some(metrics) = entry
                .scope
                .get_inherited(&EXECUTION_METRICS)
                .ok()
                .flatten()
            {
                metrics.observe_tools(&observed_tools);
            }
        }
        match next {
            DriveNext::Continue => continue,
            DriveNext::WaitRecording => {
                wait_while_recording(entry).await;
                continue;
            }
            DriveNext::Fail(error) => {
                abandon_entry(entry);
                publish_interrupted_presentations(entry).await;
                return Err(error);
            }
            DriveNext::SealUndispatched => {
                let mut pending = Vec::with_capacity(entry.calls.len());
                let mut writes = Vec::with_capacity(entry.calls.len());
                for (call, owner) in entry.calls.iter().zip(&entry.presentations) {
                    let result = ToolCallResult { call_id: call.id.clone(),
                    name: call.name.clone(),
                    output: "tool call was not dispatched".to_string(),
                    is_error: true, truncated: false, images: Vec::new(),  };
                    discard_inline_delivery(owner);
                    owner.handle().discard_extra();
                    let sealed = crate::tool_presentation::seal_invocation(
                        owner,
                        ToolPresentationStatus::Failed,
                        Some(&result),
                    );
                    let mut message = DialogMessage::tool_result(&result, now_ms());
                    owner.write_metadata(&mut message);
                    if let Some(snapshot) = sealed {
                        crate::child_display::apply_settled_presentation(
                            &entry.scope,
                            &snapshot,
                        );
                        pending.push(snapshot);
                    }
                    writes.push(append_owned(
                        Arc::clone(&entry.lease),
                        entry.identity.agent_id.clone(),
                        message,
                    ));
                }
                {
                    let mut state = lock_or_recover(&entry.state);
                    state.outcome = BatchOutcome::Known;
                    state.pending_presentations.extend(pending);
                    state.writes.extend(writes);
                }
                entry.wakeup.notify_waiters();
                continue;
            }
            DriveNext::Complete => {
                let commit_waits = lock_or_recover(&entry.state).results_recorded;
                release_history_guard(entry);
                signal_settled_acks(entry);
                settle_wait_receipts(entry, commit_waits);
                publish_completed_batch(entry).await;
                return Ok(());
            }
            DriveNext::ReleaseAndReturn => {
                settle_wait_receipts(entry, false);
                return Ok(());
            }
            DriveNext::Return => return Ok(()),
        }
    }
}

async fn wait_while_recording(entry: &ToolBatchEntry) {
    loop {
        let notified = entry.wakeup.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if lock_or_recover(&entry.state).outcome != BatchOutcome::Recording {
            return;
        }
        notified.await;
    }
}

enum DriveNext {
    Continue,
    WaitRecording,
    Fail(CoreError),
    SealUndispatched,
    Complete,
    ReleaseAndReturn,
    Return,
}

async fn drive_append(entry: &Arc<StandaloneAppendEntry>) -> CoreResult<()> {
    let _poller = acquire_poller(&entry.polling, &entry.wakeup).await;
    std::future::poll_fn(|cx| {
        let mut write = {
            let mut state = lock_or_recover(&entry.state);
            if let Some(message) = &state.failure {
                return Poll::Ready(Err(previous_append_error(message)));
            }
            match state.write.take() {
                Some(write) => write,
                None => return Poll::Ready(Ok(())),
            }
        };
        // Poll the retained write outside the entry lock so commit-outcome resolution and
        // reliable event publication never run while holding runtime state.
        match write.as_mut().poll(cx) {
            Poll::Pending => {
                let mut state = lock_or_recover(&entry.state);
                state.write = Some(write);
                Poll::Pending
            }
            Poll::Ready(Ok(())) => {
                let reply_interval = {
                    let mut state = lock_or_recover(&entry.state);
                    state.reply_interval.take()
                };
                if let Some((metrics, interval_index)) = reply_interval {
                    if let Err(error) = metrics.freeze_reply_interval(interval_index) {
                        let mut state = lock_or_recover(&entry.state);
                        state.failure = Some(error.to_string());
                        return Poll::Ready(Err(error));
                    }
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => {
                let mut state = lock_or_recover(&entry.state);
                state.failure = Some(error.to_string());
                state.reply_interval = None;
                Poll::Ready(Err(error))
            }
        }
    })
    .await
}

async fn poll_next_write(entry: &Arc<ToolBatchEntry>) -> CoreResult<bool> {
    std::future::poll_fn(|cx| {
        let mut write = {
            let mut state = lock_or_recover(&entry.state);
            if let Some(message) = &state.failure {
                return Poll::Ready(Err(previous_write_error(message)));
            }
            match state.writes.pop_front() {
                Some(write) => write,
                None => return Poll::Ready(Ok(false)),
            }
        };
        match write.as_mut().poll(cx) {
            Poll::Pending => {
                lock_or_recover(&entry.state).writes.push_front(write);
                Poll::Pending
            }
            Poll::Ready(Ok(())) => Poll::Ready(Ok(true)),
            Poll::Ready(Err(error)) => {
                lock_or_recover(&entry.state).failure = Some(error.to_string());
                Poll::Ready(Err(error))
            }
        }
    })
    .await
}

fn previous_write_error(message: &str) -> CoreError {
    CoreError::External {
        extension: "agent_runtime".to_string(),
        message: format!("tool-batch settlement append previously failed: {message}"),
    }
}

fn previous_append_error(message: &str) -> CoreError {
    CoreError::External {
        extension: "agent_runtime".to_string(),
        message: format!("history append previously failed: {message}"),
    }
}

struct PollerGuard<'a> {
    polling: &'a AtomicBool,
    wakeup: &'a Notify,
}

impl Drop for PollerGuard<'_> {
    fn drop(&mut self) {
        self.polling.store(false, Ordering::Release);
        self.wakeup.notify_waiters();
    }
}

async fn acquire_poller<'a>(polling: &'a AtomicBool, wakeup: &'a Notify) -> PollerGuard<'a> {
    loop {
        let notified = wakeup.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if polling
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            return PollerGuard { polling, wakeup };
        }
        notified.await;
    }
}

#[derive(Clone)]
struct ActiveBatch {
    owner_scope_id: ScopeId,
    owner_scope_lineage: Arc<[ScopeId]>,
    agent_id: AgentId,
    call_ids: Arc<[String]>,
}

impl ActiveBatch {
    fn matches(&self, scope_lineage: &[ScopeId], agent_id: &AgentId) -> bool {
        &self.agent_id == agent_id
            && scope_lineage.starts_with(self.owner_scope_lineage.as_ref())
    }
}

struct ActiveBatchState {
    active: Option<ActiveBatch>,
    carried: Option<ActiveBatch>,
}

pub(crate) struct ActiveToolBatchState {
    state: Mutex<ActiveBatchState>,
}

impl Default for ActiveToolBatchState {
    fn default() -> Self {
        Self {
            state: Mutex::new(ActiveBatchState {
                active: None,
                carried: None,
            }),
        }
    }
}

impl ActiveToolBatchState {
    fn with_carried(carried: Option<ActiveBatch>) -> Self {
        Self {
            state: Mutex::new(ActiveBatchState {
                active: None,
                carried,
            }),
        }
    }

    pub(crate) fn activate(
        self: &Arc<Self>,
        owner_scope_id: ScopeId,
        owner_scope_lineage: Arc<[ScopeId]>,
        agent_id: AgentId,
        call_ids: Arc<[String]>,
    ) -> CoreResult<ActiveToolBatchGuard> {
        let mut state = lock_or_recover(&self.state);
        if state.active.is_some() {
            return Err(CoreError::Config(
                "a tool executor batch is already active in this execution scope".to_string(),
            ));
        }
        state.active = Some(ActiveBatch {
            owner_scope_id,
            owner_scope_lineage,
            agent_id: agent_id.clone(),
            call_ids,
        });
        Ok(ActiveToolBatchGuard {
            state: Arc::clone(self),
            owner_scope_id,
            agent_id,
        })
    }

    fn provenance_for_lineage(&self, scope_lineage: &[ScopeId]) -> Option<ActiveBatch> {
        let state = lock_or_recover(&self.state);
        for batch in [state.active.as_ref(), state.carried.as_ref()]
            .into_iter()
            .flatten()
        {
            if scope_lineage.starts_with(batch.owner_scope_lineage.as_ref()) {
                return Some(batch.clone());
            }
        }
        None
    }

    fn current_provenance(
        &self,
        scope_lineage: &[ScopeId],
        agent_id: &AgentId,
    ) -> Option<ActiveBatch> {
        let state = lock_or_recover(&self.state);
        for batch in [state.active.as_ref(), state.carried.as_ref()]
            .into_iter()
            .flatten()
        {
            if batch.matches(scope_lineage, agent_id) {
                return Some(batch.clone());
            }
        }
        None
    }

    fn current_for(
        &self,
        scope_lineage: &[ScopeId],
        agent_id: &AgentId,
    ) -> Option<Arc<[String]>> {
        self.current_provenance(scope_lineage, agent_id)
            .map(|batch| batch.call_ids)
    }
}

pub(crate) struct ActiveToolBatchGuard {
    state: Arc<ActiveToolBatchState>,
    owner_scope_id: ScopeId,
    agent_id: AgentId,
}

impl Drop for ActiveToolBatchGuard {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.state.state);
        if state.active.as_ref().is_some_and(|batch| {
            batch.owner_scope_id == self.owner_scope_id && batch.agent_id == self.agent_id
        }) {
            state.active = None;
        }
    }
}

pub(crate) fn install_root_state(
    scope: &Scope,
    live_presentations: Option<Arc<ToolPresentationLive>>,
    background: Option<Arc<crate::background::TaskBook>>,
) -> CoreResult<Arc<SettlementRegistry>> {
    let registry = SettlementRegistry::with_background(live_presentations, background);
    scope.register_service(Arc::clone(&registry))?;
    install_execution_state(scope)?;
    Ok(registry)
}

/// Installs a fresh settlement registry and carried active-batch provenance for one supervised
/// background task.
///
/// The task admission scope shadows any inherited caller/turn registry so nested child writes
/// remain supervised independently of the root batch lifecycle, while the exact owner-issued
/// batch provenance stays available to default-auto presented launches and snapshot forks.
pub(crate) fn install_task_supervision(
    scope: &Scope,
    live_presentations: Option<Arc<ToolPresentationLive>>,
    background: Option<Arc<crate::background::TaskBook>>,
) -> CoreResult<Arc<SettlementRegistry>> {
    let carried = scope
        .service::<ActiveToolBatchState>()
        .and_then(|state| state.provenance_for_lineage(&scope.lineage()));
    let registry = SettlementRegistry::with_background(live_presentations, background);
    scope.register_service(Arc::clone(&registry))?;
    scope.register_service(Arc::new(ActiveToolBatchState::with_carried(carried)))?;
    Ok(registry)
}

pub(crate) fn install_execution_state(scope: &Scope) -> CoreResult<()> {
    scope.register_service(Arc::new(ActiveToolBatchState::default()))
}

pub(crate) fn current_batch_call_ids(
    scope: &Scope,
    agent_id: &AgentId,
) -> Option<Arc<[String]>> {
    let lineage = scope.lineage();
    scope
        .service::<ActiveToolBatchState>()
        .and_then(|state| state.current_for(&lineage, agent_id))
}

/// Resolves a validated active-batch boundary for a `ForkedSnapshot` child fork.
///
/// Returns the exact carried/active batch call IDs only while they still match the trailing
/// unpaired assistant batch in the parent history; an already-settled batch yields `None` so the
/// fork validates the complete history instead of reusing expired call IDs.
pub(crate) async fn validated_fork_call_ids(
    scope: &Scope,
    agent_id: &AgentId,
    lease: &Arc<dyn SessionLease>,
) -> CoreResult<Option<Arc<[String]>>> {
    let lineage = scope.lineage();
    let Some(provenance) = scope
        .service::<ActiveToolBatchState>()
        .and_then(|state| state.current_provenance(&lineage, agent_id))
    else {
        return Ok(None);
    };
    let history = lease.load_messages(agent_id).await?;
    if trailing_batch_matches(&history, &provenance.call_ids) {
        Ok(Some(provenance.call_ids))
    } else {
        Ok(None)
    }
}

fn trailing_batch_matches(history: &[DialogMessage], call_ids: &[String]) -> bool {
    let Some(last) = history.last() else {
        return false;
    };
    last.role == Role::Assistant
        && !last.tool_calls.is_empty()
        && !last.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY)
        && !last.extra.contains_key(TOOL_RESULT_OUTCOME_KEY)
        && last.tool_calls.len() == call_ids.len()
        && last
            .tool_calls
            .iter()
            .zip(call_ids)
            .all(|(call, id)| call.id.as_str() == id.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use rcode_core::{ConfigDocument, ScopeFilter};
    use rcode_protocol::{
        topics, InjectionRequest, InjectionRole, InjectionTarget, SessionId, TurnId,
        TurnInjectionStatus, TurnMetricsRecord,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;

    struct TestLease {
        session_id: SessionId,
        records: StdMutex<Vec<TurnMetricsRecord>>,
        messages: StdMutex<Vec<DialogMessage>>,
    }

    impl TestLease {
        fn new(session_id: SessionId) -> Self {
            Self {
                session_id,
                records: StdMutex::new(Vec::new()),
                messages: StdMutex::new(Vec::new()),
            }
        }

        fn records(&self) -> Vec<TurnMetricsRecord> {
            self.records.lock().unwrap().clone()
        }

        fn messages(&self) -> Vec<DialogMessage> {
            self.messages.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl SessionLease for TestLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<()> {
            self.messages.lock().unwrap().push(message);
            Ok(())
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(self.messages())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
            self.records.lock().unwrap().push(record.clone());
            Ok(true)
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    fn call(id: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.to_string(),
            name: "tool".to_string(),
            arguments: serde_json::Map::new(),
        }
    }

    fn batch_entry(
        outcome: BatchOutcome,
        sealed_results: bool,
    ) -> (Arc<ToolBatchEntry>, ExecutionMetrics) {
        let session_id = SessionId::new("settlement-session");
        let lease: Arc<dyn SessionLease> = Arc::new(TestLease::new(session_id.clone()));
        batch_entry_with_lease(outcome, sealed_results, lease)
    }

    fn batch_entry_with_lease(
        outcome: BatchOutcome,
        sealed_results: bool,
        lease: Arc<dyn SessionLease>,
    ) -> (Arc<ToolBatchEntry>, ExecutionMetrics) {
        batch_entry_with_enrollment(outcome, sealed_results, lease, false)
    }

    fn enrolled_batch_entry(
        outcome: BatchOutcome,
    ) -> (Arc<ToolBatchEntry>, ExecutionMetrics, Arc<TestLease>) {
        let lease = Arc::new(TestLease::new(SessionId::new("settlement-session")));
        let lease_handle: Arc<dyn SessionLease> = lease.clone();
        let (entry, metrics) =
            batch_entry_with_enrollment(outcome, false, lease_handle, true);
        (entry, metrics, lease)
    }

    fn batch_entry_with_enrollment(
        outcome: BatchOutcome,
        sealed_results: bool,
        lease: Arc<dyn SessionLease>,
        enrolled: bool,
    ) -> (Arc<ToolBatchEntry>, ExecutionMetrics) {
        let session_id = SessionId::new("settlement-session");
        let agent_id = AgentId::new("settlement-session.agent-0");
        let turn_id = TurnId::new("settlement-turn");
        let scope = Scope::new_root(ConfigDocument::new());
        let metrics = ExecutionMetrics::root(
            agent_id.clone(),
            turn_id.clone(),
            session_id.clone(),
            Arc::new(crate::execution_metrics::ActiveTurnIntervals::default()),
        );
        metrics.observe_provider_with_request_output(
            rcode_protocol::TokenMeasurements::default(),
            None,
        );
        scope.set_local(&EXECUTION_METRICS, metrics.clone());
        let calls = vec![call("first-call"), call("second-call")];
        let presentations = calls
            .iter()
            .enumerate()
            .map(|(position, call)| {
                if enrolled {
                    crate::tool_presentation::new_invocation_owner(
                        metrics.execution_record_id(),
                        0,
                        position,
                        &session_id,
                        &agent_id,
                        &turn_id,
                        None,
                        true,
                        call,
                    )
                } else {
                    crate::tool_presentation::new_direct_invocation_owner(
                        metrics.execution_record_id(),
                        0,
                        position,
                        &session_id,
                        &agent_id,
                        &turn_id,
                        None,
                        true,
                        call,
                    )
                }
            })
            .collect::<Vec<_>>();
        let mut pending = VecDeque::new();
        if sealed_results {
            for (call, owner) in calls.iter().zip(&presentations) {
                let result = ToolCallResult { call_id: call.id.clone(),
                name: call.name.clone(),
                output: format!("output-{}", call.id),
                is_error: false, truncated: false, images: Vec::new(),  };
                if let Some(snapshot) = crate::tool_presentation::seal_invocation(
                    owner,
                    ToolPresentationStatus::Succeeded,
                    Some(&result),
                ) {
                    pending.push_back(snapshot);
                }
            }
        }
        let call_ids: Arc<[String]> = calls
            .iter()
            .map(|call| call.id.clone())
            .collect::<Vec<_>>()
            .into();
        let entry = Arc::new(ToolBatchEntry {
            identity: BatchIdentity {
                scope_id: scope.id(),
                agent_id,
                batch_id: "settlement-batch".to_string(),
            },
            scope_lineage: scope.lineage(),
            scope,
            calls,
            presentations,
            call_ids,
            lease,
            background: None,
            live_presentations: None,
            history_guard: Mutex::new(None),
            state: Mutex::new(BatchState {
                outcome,
                writes: VecDeque::new(),
                failure: None,
                metrics_observed: false,
                pending_presentations: pending,
                pending_acks: Vec::new(),
                turn_interval_frozen: false,
                results_recorded: false,
                wait_receipts_finalized: false,
            }),
            polling: AtomicBool::new(false),
            wakeup: Notify::new(),
        });
        (entry, metrics)
    }

    #[tokio::test]
    async fn settled_batch_publishes_once_after_append_with_interval_on_last_snapshot() {
        let (entry, metrics) = batch_entry(BatchOutcome::Known, true);
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe");
        let (release, release_rx) = tokio::sync::oneshot::channel::<()>();
        let write: AppendFuture = Box::pin(async move {
            let _ = release_rx.await;
            Ok::<(), CoreError>(())
        });
        entry.state.lock().unwrap().writes.push_back(write);

        let mut drive = Box::pin(drive_entry(&entry, false, true));
        assert!(drive.as_mut().now_or_never().is_none());
        assert!(
            receiver.recv().now_or_never().is_none(),
            "terminal presentations must wait for the ordered append"
        );
        assert_eq!(
            metrics
                .record(TurnCompletionStatus::Completed)
                .expect("record")
                .intervals
                .len(),
            0
        );

        release.send(()).expect("release append");
        drive.await.expect("committed batch");

        let first = receiver
            .recv()
            .now_or_never()
            .expect("first terminal event")
            .expect("receiver open")
            .payload;
        let second = receiver
            .recv()
            .now_or_never()
            .expect("second terminal event")
            .expect("receiver open")
            .payload;
        assert_ne!(first.execution_id, second.execution_id);
        assert!(first.turn_interval.is_none());
        let interval = second
            .turn_interval
            .as_ref()
            .expect("last ordered snapshot carries the interval");
        assert_eq!(interval.record_id, metrics.execution_record_id());
        assert_eq!(interval.index, 0);
        assert_eq!(
            interval.tool_execution_id.as_deref(),
            Some(second.execution_id.as_str())
        );
        assert!(receiver.recv().now_or_never().is_none());

        drive_entry(&entry, false, true).await.expect("idempotent");
        assert!(receiver.recv().now_or_never().is_none());
        assert_eq!(
            metrics
                .record(TurnCompletionStatus::Completed)
                .expect("record")
                .intervals
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn failed_append_publishes_terminal_snapshots_without_freezing_interval() {
        let (entry, metrics) = batch_entry(BatchOutcome::Known, true);
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe");
        let write: AppendFuture = Box::pin(async {
            Err::<(), CoreError>(CoreError::External {
                extension: "test".to_string(),
                message: "append failed".to_string(),
            })
        });
        entry.state.lock().unwrap().writes.push_back(write);

        assert!(drive_entry(&entry, false, true).await.is_err());
        let first = receiver
            .recv()
            .now_or_never()
            .expect("first terminal event")
            .expect("receiver open")
            .payload;
        let second = receiver
            .recv()
            .now_or_never()
            .expect("second terminal event")
            .expect("receiver open")
            .payload;
        assert!(first.turn_interval.is_none());
        assert!(second.turn_interval.is_none());
        assert!(metrics
            .record(TurnCompletionStatus::Failed)
            .expect("record")
            .intervals
            .is_empty());

        assert!(drive_entry(&entry, false, true).await.is_err());
        assert!(
            receiver.recv().now_or_never().is_none(),
            "failed settlement must not publish duplicates"
        );
    }

    #[tokio::test]
    async fn settled_undispatched_and_unknown_batches_freeze_interval_without_success_counts() {
        for (outcome, expected_status) in [
            (BatchOutcome::PreDispatch, ToolPresentationStatus::Failed),
            (BatchOutcome::Dispatched, ToolPresentationStatus::OutcomeUnknown),
        ] {
            let (entry, metrics) = batch_entry(outcome, false);
            let mut receiver = entry
                .scope
                .event_bus()
                .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
                .expect("subscribe");

            drive_entry(&entry, true, true).await.expect("settlement");

            let first = receiver
                .recv()
                .now_or_never()
                .expect("first terminal event")
                .expect("receiver open")
                .payload;
            let second = receiver
                .recv()
                .now_or_never()
                .expect("second terminal event")
                .expect("receiver open")
                .payload;
            assert_eq!(first.status, expected_status);
            assert_eq!(second.status, expected_status);
            assert!(first.turn_interval.is_none());
            let interval = second
                .turn_interval
                .as_ref()
                .expect("settled batch closes its interval");
            assert_eq!(interval.tool_execution_id.as_deref(), Some(second.execution_id.as_str()));

            let record = metrics.record(TurnCompletionStatus::Completed).expect("record");
            assert_eq!(record.intervals.len(), 1);
            assert_eq!(record.totals.tool_successes, 0);
            assert_eq!(record.totals.tool_failures, 0);
        }
    }

    #[tokio::test]
    async fn abandoned_child_intervals_are_journaled_once_by_shared_finalization() {
        let root_scope = Scope::new_root(ConfigDocument::new());
        let registry = install_root_state(&root_scope, None, None).expect("root state");
        let session_id = SessionId::new("child-session");
        let active_intervals =
            Arc::new(crate::execution_metrics::ActiveTurnIntervals::default());
        let turn_id = TurnId::new("child-turn");
        let parent_metrics = ExecutionMetrics::root(
            AgentId::new("root-agent"),
            turn_id.clone(),
            session_id.clone(),
            Arc::clone(&active_intervals),
        );
        let child_agent = AgentId::new("child-agent");
        let child_metrics = ExecutionMetrics::child(
            child_agent.clone(),
            turn_id,
            Some(&parent_metrics),
            session_id.clone(),
            active_intervals,
        );
        let lease = Arc::new(TestLease::new(session_id));
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let child_scope = root_scope.fork();
        child_scope.set_local(&crate::runtime_state::RUNTIME_SESSION_LEASE, lease_dyn);
        child_scope.set_local(&EXECUTION_METRICS, child_metrics.clone());

        let settlement = registry.enroll_child_recovery(&child_scope, &child_agent);
        child_metrics.observe_provider_with_request_output(
            rcode_protocol::TokenMeasurements::default(),
            None,
        );
        let frozen = child_metrics
            .freeze_interval(Some("last-tool-execution".to_string()))
            .expect("accepted response interval");
        assert_eq!(frozen.index, 0);
        assert_eq!(
            frozen.tool_execution_id.as_deref(),
            Some("last-tool-execution")
        );
        drop(settlement);

        registry
            .settle_scope_tree(&child_scope, &root_scope)
            .await
            .expect("drain abandoned child");
        let records = lease.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, TurnCompletionStatus::Cancelled);
        assert!(records[0].response_ledger);
        assert_eq!(records[0].intervals, vec![frozen]);

        registry
            .settle_scope_tree(&child_scope, &root_scope)
            .await
            .expect("repeat drain");
        assert_eq!(lease.records().len(), 1);
    }

    #[tokio::test]
    async fn abandoned_child_diagnostics_settle_once_without_content_dedup() {
        let root_scope = Scope::new_root(ConfigDocument::new());
        let registry = install_root_state(&root_scope, None, None).expect("root state");
        let mut receiver = root_scope
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("subscribe");
        let cancellation = || OperationMessage {
            operation_id: None,
            source: rcode_protocol::OperationSource::Internal,
            status: rcode_protocol::ActivityStatus::Cancelled,
            kind: rcode_protocol::operation_message_kinds::SUBAGENT_CANCELLED,
            content: "Child cancelled".to_string(),
        };
        let child_a_scope = root_scope.fork();
        let child_a = registry.enroll_child_diagnostic(
            &child_a_scope,
            &AgentId::new("child-a"),
            cancellation(),
        );
        let child_b_scope = root_scope.fork();
        let child_b = registry.enroll_child_diagnostic(
            &child_b_scope,
            &AgentId::new("child-b"),
            cancellation(),
        );
        let live_scope = root_scope.fork();
        let live = registry.enroll_child_diagnostic(
            &live_scope,
            &AgentId::new("child-live"),
            cancellation(),
        );

        child_a.settle(&root_scope).await;
        assert!(receiver.recv().now_or_never().is_none());
        drop(child_a);
        drop(child_b);

        registry.settle_abandoned_diagnostics(&root_scope).await;
        let first = receiver
            .recv()
            .now_or_never()
            .expect("first abandoned notice")
            .expect("receiver open");
        let second = receiver
            .recv()
            .now_or_never()
            .expect("second identical-content notice is not deduplicated")
            .expect("receiver open");
        assert_eq!(first.payload.content, "Child cancelled");
        assert_eq!(second.payload.content, "Child cancelled");
        assert!(
            receiver.recv().now_or_never().is_none(),
            "live child remains with its owner"
        );

        registry.settle_abandoned_diagnostics(&root_scope).await;
        assert!(
            receiver.recv().now_or_never().is_none(),
            "abandoned notices settle once"
        );
        drop(live);
    }

    struct GatedAppendLease {
        session_id: SessionId,
        release: tokio::sync::Semaphore,
        messages: StdMutex<Vec<DialogMessage>>,
        removed_positions: Vec<usize>,
        receipt_plan: Option<StdMutex<std::collections::VecDeque<Vec<usize>>>>,
    }

    impl GatedAppendLease {
        async fn commit_message(
            &self,
            message: DialogMessage,
        ) -> CoreResult<rcode_protocol::MessageAppendReceipt> {
            let _permit = self.release.acquire().await.map_err(|_| CoreError::External {
                extension: "test".to_string(),
                message: "gated append closed".to_string(),
            })?;
            let removed_positions = match &self.receipt_plan {
                Some(plan) => plan.lock().unwrap().pop_front().unwrap_or_default(),
                None => self.removed_positions.clone(),
            };
            let mut messages = self.messages.lock().unwrap();
            messages.push(message);
            for &position in removed_positions.iter().rev() {
                messages.remove(position);
            }
            Ok(rcode_protocol::MessageAppendReceipt {
                removed_positions,
            })
        }
    }

    #[async_trait::async_trait]
    impl SessionLease for GatedAppendLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<()> {
            self.commit_message(message).await?;
            Ok(())
        }

        async fn append_message_with_receipt(
            &self,
            _agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<rcode_protocol::MessageAppendReceipt> {
            self.commit_message(message).await
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(self.messages.lock().unwrap().clone())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Err(CoreError::Config("unsupported".to_string()))
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    struct FailingAppendLease {
        session_id: SessionId,
    }

    #[async_trait::async_trait]
    impl SessionLease for FailingAppendLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Err(CoreError::External {
                extension: "test".to_string(),
                message: "append failed".to_string(),
            })
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Err(CoreError::Config("unsupported".to_string()))
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    fn injection_target(session_id: &SessionId, agent_id: &AgentId) -> InjectionTarget {
        InjectionTarget {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            execution_id: "injection-execution".to_string(),
        }
    }

    fn claim_one_injection(
        queue: &Arc<crate::injection::InjectionQueue>,
        role: InjectionRole,
        content: &str,
    ) -> crate::injection::AppendCommitGuard {
        queue
            .enqueue(
                InjectionRequest {
                    role,
                    content: content.to_string(),
                    timeout_ms: None,
                },
                "source".to_string(),
            )
            .expect("enqueue injection");
        let crate::injection::ClaimOutcome::Claimed(entries) =
            queue.claim_or_close(false).expect("claim injection")
        else {
            panic!("expected a claimed injection");
        };
        assert_eq!(entries.len(), 1);
        queue.begin_append(&entries[0].id).expect("begin append")
    }

    fn drain_injection_statuses(
        receiver: &mut rcode_core::EventReceiver<rcode_protocol::TurnInjectionUpdatedEvent>,
    ) -> Vec<TurnInjectionStatus> {
        let mut statuses = Vec::new();
        while let Some(envelope) = receiver.recv().now_or_never() {
            statuses.push(envelope.expect("receiver open").payload.status);
        }
        statuses
    }

    async fn armed_injection_execution(
        session_id: &SessionId,
        agent_id: &AgentId,
        scope: &Scope,
        lease: &Arc<dyn SessionLease>,
        baseline: &[DialogMessage],
        record_id: &str,
    ) -> crate::recovery::RecoveryExecution {
        let agent = rcode_protocol::AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: rcode_protocol::ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let execution = crate::recovery::prepare_root_turn(
            lease,
            scope,
            session_id,
            &agent,
            vec![rcode_protocol::ModelSpec {
                provider: "p".to_string(),
                model: "m".to_string(),
                thinking_level: None,
            }],
            None,
            None,
            None,
            120_000,
            120_000,
            0,
            120_000,
            4,
            Arc::new(rcode_protocol::AgentMailbox::new(4)),
        )
        .await
        .expect("prepare recovery execution");
        let turn_id = TurnId::new(format!("{record_id}-turn"));
        let anchor = rcode_protocol::TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: record_id.to_string(),
            parent_record_id: None,
            parent_agent_id: None,
            kind: rcode_protocol::TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        };
        let provenance = rcode_protocol::AgentRetryProvenance {
            original_input_anchor: anchor.clone(),
            attempt_turn_id: turn_id,
            attempt_record_id: record_id.to_string(),
            parent_record_id: None,
            parent_agent_id: None,
        };
        execution
            .record_input_boundary(
                scope,
                &anchor,
                &provenance,
                baseline,
                2,
                rcode_protocol::AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
            .prepare_boundary(
                baseline,
                &anchor,
                rcode_protocol::AgentRecoveryPhase::Prepared,
                rcode_protocol::AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
    }

    #[tokio::test]
    async fn standalone_append_message_uses_shared_history_fence() {
        let session_id = SessionId::new("standalone-fence");
        let agent_id = AgentId::new("standalone-fence.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let background = Arc::new(crate::background::TaskBook::default());
        let fence = background.persistence.history_fence();
        let registry = SettlementRegistry::with_background(None, Some(Arc::clone(&background)));
        let lease = Arc::new(GatedAppendLease {
            session_id,
            release: tokio::sync::Semaphore::new(1),
            messages: StdMutex::new(Vec::new()),
            removed_positions: Vec::new(),
            receipt_plan: None,
        });
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let held = fence.lock(&agent_id).await;
        let mut append = Box::pin(registry.append_message(
            &scope,
            &agent_id,
            &lease_dyn,
            DialogMessage::system("standalone assistant", 2),
        ));
        assert!(
            append.as_mut().now_or_never().is_none(),
            "standalone assistant append must wait for the shared history fence"
        );
        assert!(lease.messages.lock().unwrap().is_empty());
        drop(held);
        append.await.expect("standalone append commits");
        assert_eq!(lease.messages.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn retained_reply_append_freezes_stamped_interval_after_dropped_waiter() {
        let session_id = SessionId::new("retained-reply");
        let agent_id = AgentId::new("retained-reply.agent-0");
        let turn_id = TurnId::new("retained-reply-turn");
        let root = Scope::new_root(ConfigDocument::new());
        let scope = root.fork();
        let metrics = ExecutionMetrics::root(
            agent_id.clone(),
            turn_id,
            session_id.clone(),
            Arc::new(crate::execution_metrics::ActiveTurnIntervals::default()),
        );
        metrics.observe_provider_with_request_output(
            rcode_protocol::TokenMeasurements {
                input_tokens: Some(11),
                output_tokens: Some(4),
                ..rcode_protocol::TokenMeasurements::default()
            },
            None,
        );
        scope.set_local(&EXECUTION_METRICS, metrics.clone());
        let interval_index = metrics.next_interval_index().expect("pending interval index");
        let anchor = metrics
            .final_reply_anchor(&session_id, interval_index)
            .expect("reply anchor");
        let mut message = DialogMessage::assistant("retained reply", Vec::new(), 2);
        message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(&anchor).expect("anchor json"),
        );
        let lease = Arc::new(GatedAppendLease {
            session_id,
            release: tokio::sync::Semaphore::new(0),
            messages: StdMutex::new(Vec::new()),
            removed_positions: Vec::new(),
            receipt_plan: None,
        });
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let registry = SettlementRegistry::new(None);
        let mut waiter = Box::pin(registry.append_message(
            &scope,
            &agent_id,
            &lease_dyn,
            message,
        ));
        assert!(waiter.as_mut().now_or_never().is_none());
        assert!(
            metrics
                .record(TurnCompletionStatus::Completed)
                .expect("recordable root")
                .intervals
                .is_empty(),
            "reply interval must wait for the retained append commit"
        );
        drop(waiter);
        lease.release.add_permits(1);
        registry
            .settle_scope_tree(&scope, &root)
            .await
            .expect("settle retained reply append");
        assert_eq!(lease.messages.lock().unwrap().len(), 1);
        let record = metrics
            .record(TurnCompletionStatus::Completed)
            .expect("recordable root");
        assert!(record.response_ledger);
        assert_eq!(record.intervals.len(), 1);
        assert_eq!(record.intervals[0].index, interval_index);
        assert_eq!(record.intervals[0].totals.completed_responses, 1);
        assert_eq!(record.intervals[0].totals.input_tokens.known_sum, 11);
        assert_eq!(record.intervals[0].totals.output_tokens.known_sum, 4);
        assert!(record.intervals[0].tool_execution_id.is_none());
        record.validate_intervals().expect("valid retained interval");
    }

    #[tokio::test]
    async fn retained_reply_append_failure_keeps_usage_out_of_intervals() {
        let session_id = SessionId::new("retained-reply-failure");
        let agent_id = AgentId::new("retained-reply-failure.agent-0");
        let turn_id = TurnId::new("retained-reply-failure-turn");
        let root = Scope::new_root(ConfigDocument::new());
        let scope = root.fork();
        let metrics = ExecutionMetrics::root(
            agent_id.clone(),
            turn_id.clone(),
            session_id.clone(),
            Arc::new(crate::execution_metrics::ActiveTurnIntervals::default()),
        );
        metrics.observe_provider_with_request_output(
            rcode_protocol::TokenMeasurements {
                input_tokens: Some(7),
                output_tokens: Some(3),
                ..rcode_protocol::TokenMeasurements::default()
            },
            None,
        );
        scope.set_local(&EXECUTION_METRICS, metrics.clone());
        let anchor = metrics
            .final_reply_anchor(&session_id, 0)
            .expect("reply anchor");
        let mut message = DialogMessage::assistant("failed reply", Vec::new(), 2);
        message.extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(&anchor).expect("anchor json"),
        );
        let lease: Arc<dyn SessionLease> = Arc::new(FailingAppendLease {
            session_id: session_id.clone(),
        });
        let registry = SettlementRegistry::new(None);
        registry
            .append_message(&scope, &agent_id, &lease, message)
            .await
            .expect_err("failed retained reply append must fail");
        let record = metrics
            .record(TurnCompletionStatus::Failed)
            .expect("recordable root");
        assert!(record.response_ledger);
        assert!(record.intervals.is_empty());
        assert_eq!(record.totals.completed_responses, 1);
        assert_eq!(record.totals.input_tokens.known_sum, 7);
        assert_eq!(record.totals.output_tokens.known_sum, 3);
        record.validate_intervals().expect("valid failure totals");
    }

    #[tokio::test]
    async fn retained_injection_append_reports_inserted_only_after_commit_and_not_on_dropped_waiter() {
        let session_id = SessionId::new("injection-session");
        let agent_id = AgentId::new("injection-session.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let target = injection_target(&session_id, &agent_id);
        let (queue, _close) = crate::injection::InjectionQueue::open(target, scope.clone());
        let mut receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe");
        let mut committed_receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe committed");
        let guard = claim_one_injection(&queue, InjectionRole::User, "hello");
        let expected_target = guard.target().clone();
        let expected_id = guard.id().to_string();
        let expected_source = guard.source_id().to_string();
        let lease = Arc::new(GatedAppendLease {
            session_id,
            release: tokio::sync::Semaphore::new(0),
            messages: StdMutex::new(Vec::new()),
            removed_positions: Vec::new(),
            receipt_plan: None,
        });
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let registry = SettlementRegistry::new(None);
        let mut waiter = Box::pin(registry.append_injection(
            &scope,
            &agent_id,
            &lease_dyn,
            DialogMessage::user("hello", 1),
            guard,
        ));
        assert!(waiter.as_mut().now_or_never().is_none());
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(!statuses.contains(&TurnInjectionStatus::Inserted));
        assert!(!statuses.contains(&TurnInjectionStatus::Failed));
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "pending injection must not publish committed content"
        );
        drop(waiter);

        // Dropping the caller waiter leaves the registry-owned write holding the guard.
        let mut settle = Box::pin(registry.settle_all(&scope));
        assert!(settle.as_mut().now_or_never().is_none());
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(!statuses.contains(&TurnInjectionStatus::Inserted));
        assert!(!statuses.contains(&TurnInjectionStatus::Failed));
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "uncommitted injection must not publish before the lease append commits"
        );
        lease.release.add_permits(1);
        settle.await.expect("settle retained injection append");
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(statuses.contains(&TurnInjectionStatus::Inserted));
        assert!(!statuses.contains(&TurnInjectionStatus::Failed));
        let committed = committed_receiver
            .recv()
            .now_or_never()
            .expect("committed user injection event")
            .expect("receiver open");
        assert_eq!(committed.payload.target, expected_target);
        assert_eq!(committed.payload.id, expected_id);
        assert_eq!(committed.payload.source_id, expected_source);
        assert_eq!(committed.payload.content, "hello");
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "committed user injection must publish exactly once"
        );
        registry
            .settle_all(&scope)
            .await
            .expect("repeat retained settlement");
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "repeat settlement must not republish committed user content"
        );
        assert_eq!(lease.messages.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn retained_injection_receipt_is_recorded_for_dropped_waiter_before_boundary() {
        let session_id = SessionId::new("injection-receipt-session");
        let agent_id = AgentId::new("injection-receipt-session.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let lease = Arc::new(GatedAppendLease {
            session_id: session_id.clone(),
            release: tokio::sync::Semaphore::new(0),
            messages: StdMutex::new(vec![DialogMessage::user("input", 1)]),
            removed_positions: vec![0],
            receipt_plan: None,
        });
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let agent = rcode_protocol::AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: rcode_protocol::ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        };
        let execution = crate::recovery::prepare_root_turn(
            &lease_dyn,
            &scope,
            &session_id,
            &agent,
            vec![rcode_protocol::ModelSpec {
                provider: "p".to_string(),
                model: "m".to_string(),
                thinking_level: None,
            }],
            None,
            None,
            None,
            120_000,
            120_000,
            0,
            120_000,
            4,
            Arc::new(rcode_protocol::AgentMailbox::new(4)),
        )
        .await
        .expect("prepare recovery execution");
        let baseline = lease.load_messages(&agent_id).await.unwrap();
        let turn_id = TurnId::new("injection-receipt-turn");
        let anchor = rcode_protocol::TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: "record-injection-receipt".to_string(),
            root_record_id: "record-injection-receipt".to_string(),
            parent_record_id: None,
            parent_agent_id: None,
            kind: rcode_protocol::TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        };
        let provenance = rcode_protocol::AgentRetryProvenance {
            original_input_anchor: anchor.clone(),
            attempt_turn_id: turn_id,
            attempt_record_id: "record-injection-receipt".to_string(),
            parent_record_id: None,
            parent_agent_id: None,
        };
        execution
            .record_input_boundary(
                &scope,
                &anchor,
                &provenance,
                &baseline,
                2,
                rcode_protocol::AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();
        execution
            .prepare_boundary(
                &baseline,
                &anchor,
                rcode_protocol::AgentRecoveryPhase::Prepared,
                rcode_protocol::AgentArtifactSnapshot::default(),
            )
            .await
            .unwrap();

        let target = injection_target(&session_id, &agent_id);
        let (queue, _close) = crate::injection::InjectionQueue::open(target, scope.clone());
        let guard = claim_one_injection(&queue, InjectionRole::User, "receipt hello");
        let entry = rcode_protocol::PendingInjection {
            id: guard.id().to_string(),
            sequence: 1,
            role: InjectionRole::User,
            content: "receipt hello".to_string(),
            timeout_ms: None,
            created_at_ms: 1,
            source_id: guard.source_id().to_string(),
        };
        let message = crate::recovery::injection_dialog_message(&entry, 10);
        execution
            .begin_injection_commit(std::slice::from_ref(&message))
            .await
            .unwrap();
        let registry = SettlementRegistry::new(None);
        let mut waiter = Box::pin(registry.append_injection(
            &scope,
            &agent_id,
            &lease_dyn,
            message,
            guard,
        ));
        assert!(waiter.as_mut().now_or_never().is_none());
        drop(waiter);
        let mut settle = Box::pin(registry.settle_all(&scope));
        assert!(settle.as_mut().now_or_never().is_none());
        lease.release.add_permits(1);
        settle.await.expect("settle retained injection append");
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].content, "receipt hello");
        execution
            .commit_injection_boundary(&history, true)
            .await
            .expect("dropped waiter must retain its ordered append receipt");
        let record = execution.snapshot().await;
        assert_eq!(record.retry.remaining_iterations, 3);
        assert_eq!(
            record.history_binding,
            crate::recovery::history_binding(&history).unwrap()
        );
    }

    #[tokio::test]
    async fn retained_injection_self_prune_fails_closed_without_committed_or_inserted() {
        let session_id = SessionId::new("injection-self-prune");
        let agent_id = AgentId::new("injection-self-prune.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let baseline = vec![DialogMessage::user("input", 1)];
        let lease = Arc::new(GatedAppendLease {
            session_id: session_id.clone(),
            release: tokio::sync::Semaphore::new(1),
            messages: StdMutex::new(baseline.clone()),
            // Appending the injection creates [input, injection]; retention removes the injection.
            removed_positions: vec![1],
            receipt_plan: None,
        });
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let execution = armed_injection_execution(
            &session_id,
            &agent_id,
            &scope,
            &lease_dyn,
            &baseline,
            "record-injection-self-prune",
        )
        .await;
        let target = injection_target(&session_id, &agent_id);
        let (queue, _close) = crate::injection::InjectionQueue::open(target, scope.clone());
        let mut receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe");
        let mut committed_receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe committed");
        let _ = drain_injection_statuses(&mut receiver);
        let guard = claim_one_injection(&queue, InjectionRole::User, "self pruned");
        let entry = rcode_protocol::PendingInjection {
            id: guard.id().to_string(),
            sequence: 1,
            role: InjectionRole::User,
            content: "self pruned".to_string(),
            timeout_ms: None,
            created_at_ms: 1,
            source_id: guard.source_id().to_string(),
        };
        let message = crate::recovery::injection_dialog_message(&entry, 10);
        execution
            .begin_injection_commit(std::slice::from_ref(&message))
            .await
            .unwrap();
        let registry = SettlementRegistry::new(None);
        let result = registry
            .append_injection(&scope, &agent_id, &lease_dyn, message, guard)
            .await;
        assert!(result.is_err(), "self-pruned injection must fail closed");
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(statuses.contains(&TurnInjectionStatus::Failed));
        assert!(!statuses.contains(&TurnInjectionStatus::Inserted));
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "self-pruned user injection must not publish committed content"
        );
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].content, "input");
        assert!(
            execution
                .commit_injection_boundary(&history, true)
                .await
                .is_err(),
            "a pruned injection claim must not commit"
        );
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .expect("retained receipt must reconcile final history");
        let record = execution.snapshot().await;
        assert_eq!(record.phase, rcode_protocol::AgentRecoveryPhase::Terminal);
        assert_eq!(record.retry.remaining_iterations, 4);
        assert_eq!(
            record.history_binding,
            crate::recovery::history_binding(&history).unwrap()
        );
        assert!(!record.retry.eligible);
    }

    #[tokio::test]
    async fn retained_injection_pruning_prior_in_same_claim_reports_neither_delivered() {
        let session_id = SessionId::new("injection-prior-prune");
        let agent_id = AgentId::new("injection-prior-prune.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let baseline = vec![DialogMessage::user("input", 1)];
        let lease = Arc::new(GatedAppendLease {
            session_id: session_id.clone(),
            release: tokio::sync::Semaphore::new(2),
            messages: StdMutex::new(baseline.clone()),
            removed_positions: Vec::new(),
            // First append keeps everything; second append removes the prior injection at index 1.
            receipt_plan: Some(StdMutex::new(std::collections::VecDeque::from(vec![
                Vec::new(),
                vec![1],
            ]))),
        });
        let lease_dyn: Arc<dyn SessionLease> = lease.clone();
        let execution = armed_injection_execution(
            &session_id,
            &agent_id,
            &scope,
            &lease_dyn,
            &baseline,
            "record-injection-prior-prune",
        )
        .await;
        let target = injection_target(&session_id, &agent_id);
        let (queue, _close) = crate::injection::InjectionQueue::open(target, scope.clone());
        let mut receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe");
        let mut committed_receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe committed");
        let _ = drain_injection_statuses(&mut receiver);
        for content in ["first", "second"] {
            queue
                .enqueue(
                    InjectionRequest {
                        role: InjectionRole::User,
                        content: content.to_string(),
                        timeout_ms: None,
                    },
                    "source".to_string(),
                )
                .expect("enqueue injection");
        }
        let crate::injection::ClaimOutcome::Claimed(entries) = queue
            .claim_or_close(false)
            .expect("claim injections")
        else {
            panic!("expected claimed injections");
        };
        assert_eq!(entries.len(), 2);
        let mut guards = entries
            .iter()
            .map(|entry| queue.begin_append(&entry.id).expect("begin append"))
            .collect::<Vec<_>>();
        let mut messages = entries
            .iter()
            .map(|entry| crate::recovery::injection_dialog_message(entry, 10))
            .collect::<Vec<_>>();
        execution.begin_injection_commit(&messages).await.unwrap();
        let registry = SettlementRegistry::new(None);
        let first = registry
            .append_injection(
                &scope,
                &agent_id,
                &lease_dyn,
                messages.remove(0),
                guards.remove(0),
            )
            .await;
        assert!(first.is_ok(), "first append itself is retained");
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(!statuses.contains(&TurnInjectionStatus::Inserted));
        assert!(!statuses.contains(&TurnInjectionStatus::Failed));
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "staged claim must not publish before claim completion"
        );
        let second = registry
            .append_injection(
                &scope,
                &agent_id,
                &lease_dyn,
                messages.remove(0),
                guards.remove(0),
            )
            .await;
        assert!(second.is_err(), "pruning a prior injection must fail closed");
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(!statuses.contains(&TurnInjectionStatus::Inserted));
        assert_eq!(
            statuses
                .iter()
                .filter(|status| **status == TurnInjectionStatus::Failed)
                .count(),
            2,
            "both the discarded prior entry and the failing append are undelivered"
        );
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "pruned claim entries must not publish committed content"
        );
        let history = lease.load_messages(&agent_id).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].content, "input");
        assert_eq!(history[1].content, "second");
        assert!(
            execution
                .commit_injection_boundary(&history, true)
                .await
                .is_err(),
            "a pruned injection claim must not commit"
        );
        execution
            .finalize(&scope, TurnCompletionStatus::Failed, false)
            .await
            .expect("retained receipts must reconcile final history");
        let record = execution.snapshot().await;
        assert_eq!(record.phase, rcode_protocol::AgentRecoveryPhase::Terminal);
        assert_eq!(record.retry.remaining_iterations, 4);
        assert_eq!(
            record.history_binding,
            crate::recovery::history_binding(&history).unwrap()
        );
        assert!(!record.retry.eligible);
    }

    #[tokio::test]
    async fn retained_injection_append_failure_reports_failed_guard() {
        let session_id = SessionId::new("injection-failure");
        let agent_id = AgentId::new("injection-failure.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let target = injection_target(&session_id, &agent_id);
        let (queue, _close) = crate::injection::InjectionQueue::open(target, scope.clone());
        let mut receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe");
        let mut committed_receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe committed");
        let guard = claim_one_injection(&queue, InjectionRole::User, "failed user");
        let lease: Arc<dyn SessionLease> = Arc::new(FailingAppendLease {
            session_id: session_id.clone(),
        });
        let registry = SettlementRegistry::new(None);
        let result = registry
            .append_injection(
                &scope,
                &agent_id,
                &lease,
                DialogMessage::user("failed user", 1),
                guard,
            )
            .await;
        assert!(result.is_err());
        let statuses = drain_injection_statuses(&mut receiver);
        assert!(statuses.contains(&TurnInjectionStatus::Failed));
        assert!(!statuses.contains(&TurnInjectionStatus::Inserted));
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "failed user injection must not publish committed content"
        );
    }

    #[tokio::test]
    async fn retained_injection_append_never_publishes_system_content() {
        let session_id = SessionId::new("injection-system");
        let agent_id = AgentId::new("injection-system.agent-0");
        let scope = Scope::new_root(ConfigDocument::new());
        let target = injection_target(&session_id, &agent_id);
        let (queue, _close) = crate::injection::InjectionQueue::open(target, scope.clone());
        let mut committed_receiver = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe committed");
        let guard = claim_one_injection(&queue, InjectionRole::System, "system only");
        let lease: Arc<dyn SessionLease> = Arc::new(TestLease::new(session_id));
        let registry = SettlementRegistry::new(None);
        registry
            .append_injection(
                &scope,
                &agent_id,
                &lease,
                DialogMessage::system("system only", 1),
                guard,
            )
            .await
            .expect("append system injection");
        assert!(
            committed_receiver.recv().now_or_never().is_none(),
            "system injection content must never publish on the user-committed topic"
        );
    }

    #[tokio::test]
    async fn interrupted_scope_settlement_finds_iteration_batch_after_child_drop_for_injection_continuation() {
        let root_scope = Scope::new_root(ConfigDocument::new());
        let registry = install_root_state(&root_scope, None, None).expect("root state");
        let turn_scope = root_scope.fork();
        let parent_iteration = turn_scope.fork();
        let child_base = parent_iteration.fork();
        let child_turn = child_base.fork();
        let child_iteration = child_turn.fork();
        let sibling_iteration = turn_scope.fork();
        let session_id = SessionId::new("scope-settlement-session");
        let agent_id = AgentId::new("scope-settlement-session.child");
        let lease: Arc<dyn SessionLease> = Arc::new(TestLease::new(session_id));
        let batch = registry
            .enroll(
                &child_iteration,
                &agent_id,
                "scope-settlement-batch".to_string(),
                Vec::new(),
                Vec::new(),
                lease,
                DialogMessage::assistant("done", Vec::new(), 1),
                None,
            )
            .expect("enroll iteration batch");
        drop(batch);
        drop(child_iteration);
        drop(child_turn);
        drop(child_base);

        registry
            .settle_scope_tree(&sibling_iteration, &root_scope)
            .await
            .expect("settle sibling iteration");
        assert_eq!(
            lock_or_recover(&registry.entries).len(),
            1,
            "a sibling iteration must not settle another iteration's batch"
        );

        // The parent turn stays alive after the child execution is dropped; its retained batch
        // is still found by ancestor interrupted-scope settlement.
        registry
            .settle_scope_tree(&parent_iteration, &root_scope)
            .await
            .expect("settle interrupted parent iteration");
        assert!(lock_or_recover(&registry.entries).is_empty());
        assert!(!turn_scope.cancellation().is_cancelled());
    }

    fn wait_snapshot(task: &str) -> rcode_protocol::BgTaskSnapshot {
        rcode_protocol::BgTaskSnapshot {
            task_id: rcode_protocol::BgTaskId::new(task),
            description: format!("task {task}"),
            policy: rcode_protocol::BgTaskPolicy::Always,
            status: rcode_protocol::BgTaskStatus::Succeeded,
            origin: rcode_protocol::BgTaskOrigin {
                session_id: SessionId::new("settlement-session"),
                agent_id: AgentId::new("settlement-session.agent-0"),
                turn_id: TurnId::new("settlement-turn"),
                execution_id: format!("origin-{task}"),
                call_id: format!("call-{task}"),
                tool_name: "tool".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
            started_at_ms: 1,
            finished_at_ms: Some(2),
            result: Some(ToolCallResult { call_id: format!("call-{task}"),
            name: "tool".to_string(),
            output: "done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
        }
    }

    fn observed_wait_receipt(
        snapshots: &[rcode_protocol::BgTaskSnapshot],
    ) -> (
        rcode_protocol::BgTaskWaitReceipt,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ) {
        let committed = Arc::new(AtomicUsize::new(0));
        let released = Arc::new(AtomicUsize::new(0));
        let committed_in = Arc::clone(&committed);
        let released_in = Arc::clone(&released);
        let receipt = rcode_protocol::BgTaskWaitReceipt::for_snapshots(
            snapshots,
            move |value| {
                if value {
                    committed_in.fetch_add(1, Ordering::SeqCst);
                } else {
                    released_in.fetch_add(1, Ordering::SeqCst);
                }
            },
        );
        (receipt, committed, released)
    }

    fn wait_results(entry: &Arc<ToolBatchEntry>) -> Vec<ToolCallResult> {
        entry
            .calls
            .iter()
            .map(|call| ToolCallResult { call_id: call.id.clone(),
            name: call.name.clone(),
            output: format!("output-{}", call.id),
            is_error: false, truncated: false, images: Vec::new(),  })
            .collect()
    }

    fn failed_write() -> AppendFuture {
        Box::pin(async {
            Err::<(), CoreError>(CoreError::External {
                extension: "test".to_string(),
                message: "append failed".to_string(),
            })
        })
    }

    fn drain_presentations(
        receiver: &mut rcode_core::EventReceiver<ToolPresentation>,
    ) -> Vec<Arc<ToolPresentation>> {
        let mut published = Vec::new();
        while let Some(envelope) = receiver.recv().now_or_never() {
            published.push(envelope.expect("receiver open").payload);
        }
        published
    }

    #[tokio::test]
    async fn accepted_wait_report_links_commit_only_after_paired_row_append() {
        let session_id = SessionId::new("settlement-session");
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let lease_handle: Arc<dyn SessionLease> = lease.clone();
        let (entry, metrics) =
            batch_entry_with_lease(BatchOutcome::Dispatched, false, lease_handle);
        let first_execution = entry.presentations[0].handle().snapshot().execution_id;
        rcode_protocol::install_bgtask_wait_receipts(&entry.scope);
        let accepted_ids = vec![
            "bgtask-report:first@origin-first".to_string(),
            "bgtask-report:second@origin-second".to_string(),
        ];
        let snapshots = vec![wait_snapshot("first"), wait_snapshot("second")];
        let (accepted, committed, released) = observed_wait_receipt(&snapshots);
        rcode_protocol::register_bgtask_wait_receipt(
            &entry.scope,
            &first_execution,
            accepted,
        )
        .expect("register accepted receipt");
        rcode_protocol::accept_bgtask_wait_receipt(&entry.scope, &first_execution);

        let results = wait_results(&entry);
        let registry = SettlementRegistry::new(None);
        let batch = ToolBatch {
            registry,
            entry: Arc::clone(&entry),
        };
        batch
            .record_results(&results, &entry.lease, &metrics, true)
            .expect("record wait results");

        let before = entry.presentations[0].handle().snapshot();
        assert_eq!(before.status, ToolPresentationStatus::Succeeded);
        assert!(
            before.consumed_report_execution_ids.is_empty(),
            "accepted links must not appear on live handles before append"
        );
        {
            let state = lock_or_recover(&entry.state);
            let pending = state
                .pending_presentations
                .iter()
                .find(|presentation| presentation.execution_id == first_execution)
                .expect("pending terminal wait presentation");
            assert!(
                pending.consumed_report_execution_ids.is_empty(),
                "accepted links must not appear in terminal pending state before append"
            );
        }
        assert_eq!(committed.load(Ordering::SeqCst), 0);

        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe completions");
        drive_entry(&entry, false, true)
            .await
            .expect("settle accepted wait results");

        assert_eq!(committed.load(Ordering::SeqCst), 1);
        assert_eq!(released.load(Ordering::SeqCst), 0);
        let committed_snapshot = entry.presentations[0].handle().snapshot();
        assert_eq!(
            committed_snapshot.consumed_report_execution_ids,
            accepted_ids
        );
        let history = lease.messages();
        let wait_row = history
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("first-call"))
            .expect("durable wait result row");
        assert_eq!(
            wait_row
                .extra
                .get(rcode_protocol::TOOL_PRESENTATION_KEY)
                .and_then(|metadata| metadata.get("consumed_report_execution_ids"))
                .cloned(),
            Some(serde_json::json!(accepted_ids))
        );
        let hydrated = ToolPresentation::history_indexed(
            &session_id,
            &[
                DialogMessage::assistant("calling", vec![entry.calls[0].clone()], 1),
                wait_row.clone(),
            ],
        );
        assert_eq!(
            hydrated
                .get(&1)
                .expect("hydrated wait presentation")
                .consumed_report_execution_ids,
            accepted_ids
        );
        let published = drain_presentations(&mut receiver);
        let terminal = published
            .iter()
            .find(|presentation| presentation.execution_id == first_execution)
            .expect("terminal wait publication");
        assert_eq!(terminal.consumed_report_execution_ids, accepted_ids);
    }

    #[tokio::test]
    async fn wait_links_stay_committed_when_later_sibling_append_fails() {
        let lease = Arc::new(TestLease::new(SessionId::new("settlement-session")));
        let lease_handle: Arc<dyn SessionLease> = lease.clone();
        let (entry, metrics) =
            batch_entry_with_lease(BatchOutcome::Dispatched, false, lease_handle);
        let first_execution = entry.presentations[0].handle().snapshot().execution_id;
        let second_execution = entry.presentations[1].handle().snapshot().execution_id;
        rcode_protocol::install_bgtask_wait_receipts(&entry.scope);
        let accepted_ids = vec!["bgtask-report:first@origin-first".to_string()];
        let (accepted, committed, released) =
            observed_wait_receipt(&[wait_snapshot("first")]);
        rcode_protocol::register_bgtask_wait_receipt(
            &entry.scope,
            &first_execution,
            accepted,
        )
        .expect("register accepted receipt");
        rcode_protocol::accept_bgtask_wait_receipt(&entry.scope, &first_execution);

        let results = wait_results(&entry);
        let registry = SettlementRegistry::new(None);
        let batch = ToolBatch {
            registry,
            entry: Arc::clone(&entry),
        };
        batch
            .record_results(&results, &entry.lease, &metrics, true)
            .expect("record wait results");
        {
            let mut state = entry.state.lock().unwrap();
            assert_eq!(state.writes.len(), 2);
            let _ = state.writes.pop_back();
            state.writes.push_back(failed_write());
            drop(state);
        }
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe completions");
        assert!(
            drive_entry(&entry, false, true).await.is_err(),
            "second result append failure must fail durable settlement"
        );

        assert_eq!(committed.load(Ordering::SeqCst), 1);
        assert_eq!(released.load(Ordering::SeqCst), 0);
        assert_eq!(
            entry.presentations[0]
                .handle()
                .snapshot()
                .consumed_report_execution_ids,
            accepted_ids
        );
        let history = lease.messages();
        assert_eq!(history.len(), 1);
        assert_eq!(
            history[0]
                .extra
                .get(rcode_protocol::TOOL_PRESENTATION_KEY)
                .and_then(|metadata| metadata.get("consumed_report_execution_ids"))
                .cloned(),
            Some(serde_json::json!(accepted_ids))
        );
        let published = drain_presentations(&mut receiver);
        let first = published
            .iter()
            .find(|presentation| presentation.execution_id == first_execution)
            .expect("first terminal presentation");
        assert_eq!(first.consumed_report_execution_ids, accepted_ids);
        let second = published
            .iter()
            .find(|presentation| presentation.execution_id == second_execution)
            .expect("second terminal presentation");
        assert!(second.consumed_report_execution_ids.is_empty());
    }

    #[tokio::test]
    async fn wait_links_stay_absent_when_paired_row_append_fails() {
        let lease = Arc::new(TestLease::new(SessionId::new("settlement-session")));
        let lease_handle: Arc<dyn SessionLease> = lease.clone();
        let (entry, metrics) =
            batch_entry_with_lease(BatchOutcome::Dispatched, false, lease_handle);
        let first_execution = entry.presentations[0].handle().snapshot().execution_id;
        rcode_protocol::install_bgtask_wait_receipts(&entry.scope);
        let (accepted, committed, released) =
            observed_wait_receipt(&[wait_snapshot("first")]);
        rcode_protocol::register_bgtask_wait_receipt(
            &entry.scope,
            &first_execution,
            accepted,
        )
        .expect("register accepted receipt");
        rcode_protocol::accept_bgtask_wait_receipt(&entry.scope, &first_execution);

        let results = wait_results(&entry);
        let registry = SettlementRegistry::new(None);
        let batch = ToolBatch {
            registry,
            entry: Arc::clone(&entry),
        };
        batch
            .record_results(&results, &entry.lease, &metrics, true)
            .expect("record wait results");
        entry.state.lock().unwrap().writes.push_front(failed_write());
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe completions");
        assert!(
            drive_entry(&entry, false, true).await.is_err(),
            "failed first row append must fail durable settlement"
        );

        assert_eq!(committed.load(Ordering::SeqCst), 0);
        assert_eq!(released.load(Ordering::SeqCst), 1);
        assert!(
            entry.presentations[0]
                .handle()
                .snapshot()
                .consumed_report_execution_ids
                .is_empty()
        );
        assert!(lease.messages().is_empty());
        let published = drain_presentations(&mut receiver);
        let interrupted = published
            .iter()
            .find(|presentation| presentation.execution_id == first_execution)
            .expect("interrupted terminal presentation");
        assert!(interrupted.consumed_report_execution_ids.is_empty());
    }

    #[tokio::test]
    async fn enrolled_inline_delivery_seals_and_records_delivered_result() {
        let (entry, metrics, lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        assert!(entry.presentations[0].handle().is_enrolled());
        let seen = Arc::new(StdMutex::new(None::<ToolCallResult>));
        let runs = Arc::new(AtomicUsize::new(0));
        let seen_in = Arc::clone(&seen);
        let runs_in = Arc::clone(&runs);
        assert!(entry.presentations[0]
            .handle()
            .stage_delivery(Box::new(move |result: ToolCallResult| -> BgTaskFuture {
                let seen = Arc::clone(&seen_in);
                let runs = Arc::clone(&runs_in);
                Box::pin(async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    *seen.lock().unwrap() = Some(result.clone());
                    let mut delivered = result;
                    delivered.output = format!(
                        "artifact://private-1 (tool: tool; completeness: complete)\n{}",
                        delivered.output
                    );
                    delivered.truncated = true;
                    delivered
                })
            })));

        let results = wait_results(&entry);
        let first_execution = entry.presentations[0].handle().snapshot().execution_id;
        let registry = SettlementRegistry::new(None);
        let batch = ToolBatch {
            registry,
            entry: Arc::clone(&entry),
        };
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe completions");
        batch
            .record_results(&results, &entry.lease, &metrics, true)
            .expect("record results");

        assert_eq!(
            entry.presentations[0].handle().snapshot().status,
            ToolPresentationStatus::Running,
            "enrolled result must not seal before its delivery completes"
        );
        assert!(lease.messages().is_empty());

        batch.flush_results().await.expect("flush delivered result");

        assert_eq!(runs.load(Ordering::SeqCst), 1);
        let raw_input = seen.lock().unwrap().clone().expect("delivery input");
        assert_eq!(raw_input.output, results[0].output);
        assert!(!raw_input.truncated);

        let messages = lease.messages();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].tool_call_id.as_deref(), Some("first-call"));
        assert!(messages[0].content.starts_with("artifact://private-1 "));
        assert!(messages[0].content.contains("output-first-call"));
        assert_eq!(messages[1].tool_call_id.as_deref(), Some("second-call"));
        assert_eq!(messages[1].content, "output-second-call");

        let snapshot = entry.presentations[0].handle().snapshot();
        assert_eq!(snapshot.status, ToolPresentationStatus::Succeeded);
        assert_eq!(snapshot.content.as_deref(), Some(messages[0].content.as_str()));
        let published = drain_presentations(&mut receiver);
        let terminal = published
            .iter()
            .find(|presentation| presentation.execution_id == first_execution)
            .expect("terminal presentation");
        assert_eq!(
            terminal.content.as_deref(),
            Some(messages[0].content.as_str())
        );
    }

    #[tokio::test]
    async fn enrolled_inline_delivery_survives_driver_interruption_and_retains_writes() {
        let (entry, metrics, lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        let runs = Arc::new(AtomicUsize::new(0));
        let runs_in = Arc::clone(&runs);
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        assert!(entry.presentations[0]
            .handle()
            .stage_delivery(Box::new(move |result: ToolCallResult| -> BgTaskFuture {
                let runs = Arc::clone(&runs_in);
                Box::pin(async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    let _ = gate_rx.await;
                    let mut result = result;
                    result.output = format!("artifact://late {}", result.output);
                    result
                })
            })));

        let results = wait_results(&entry);
        let registry = SettlementRegistry::new(None);
        let batch = ToolBatch {
            registry,
            entry: Arc::clone(&entry),
        };
        batch
            .record_results(&results, &entry.lease, &metrics, true)
            .expect("record results");

        let mut drive = Box::pin(drive_entry(&entry, false, true));
        assert!(drive.as_mut().now_or_never().is_none());
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        drop(drive);

        assert!(
            lease.messages().is_empty(),
            "no row may record before the retained delivery completes"
        );
        assert_eq!(
            entry.presentations[0].handle().snapshot().status,
            ToolPresentationStatus::Running
        );

        gate_tx.send(()).expect("release delivery");
        batch.flush_results().await.expect("resume settlement");

        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "retained delivery future must not execute twice"
        );
        let messages = lease.messages();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].tool_call_id.as_deref(), Some("first-call"));
        assert!(messages[0].content.starts_with("artifact://late "));
        assert_eq!(messages[1].tool_call_id.as_deref(), Some("second-call"));
        assert_eq!(messages[1].content, "output-second-call");
        assert_eq!(
            entry.presentations[0].handle().snapshot().status,
            ToolPresentationStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn enrolled_inline_delivery_never_runs_for_unknown_outcome_or_acknowledgement() {
        let (entry, _metrics, lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        let runs = Arc::new(AtomicUsize::new(0));
        let runs_in = Arc::clone(&runs);
        assert!(entry.presentations[0]
            .handle()
            .stage_delivery(Box::new(move |result: ToolCallResult| -> BgTaskFuture {
                let runs = Arc::clone(&runs_in);
                Box::pin(async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    result
                })
            })));
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe completions");

        drive_entry(&entry, true, true).await.expect("settle unknown");

        assert_eq!(runs.load(Ordering::SeqCst), 0);
        let messages = lease.messages();
        assert_eq!(messages.len(), 2);
        for message in &messages {
            assert_eq!(
                message
                    .extra
                    .get(TOOL_RESULT_OUTCOME_KEY)
                    .and_then(|value| value.as_str()),
                Some(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN)
            );
        }
        for owner in &entry.presentations {
            assert_eq!(
                owner.handle().snapshot().status,
                ToolPresentationStatus::OutcomeUnknown
            );
        }
        let published = drain_presentations(&mut receiver);
        assert_eq!(published.len(), 2);
        assert!(published
            .iter()
            .all(|presentation| presentation.status == ToolPresentationStatus::OutcomeUnknown));

        let (ack_entry, _ack_metrics, _ack_lease) =
            enrolled_batch_entry(BatchOutcome::Dispatched);
        let ack_runs = Arc::new(AtomicUsize::new(0));
        let ack_runs_in = Arc::clone(&ack_runs);
        assert!(ack_entry.presentations[0]
            .handle()
            .stage_delivery(Box::new(move |result: ToolCallResult| -> BgTaskFuture {
                let runs = Arc::clone(&ack_runs_in);
                Box::pin(async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    result
                })
            })));
        let ack = BgTaskAck {
            version: rcode_protocol::BGTASK_RECORD_VERSION,
            task_id: rcode_protocol::BgTaskId::new("job-1"),
            description: "run lookup".to_string(),
            policy: rcode_protocol::BgTaskPolicy::Always,
            origin: rcode_protocol::BgTaskOrigin {
                session_id: SessionId::new("settlement-session"),
                agent_id: AgentId::new("settlement-session.agent-0"),
                turn_id: TurnId::new("settlement-turn"),
                execution_id: ack_entry.presentations[0]
                    .handle()
                    .snapshot()
                    .execution_id,
                call_id: "first-call".to_string(),
                tool_name: "tool".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
        };
        let (message, sealed) =
            settle_background_ack(
                &ack_entry.presentations[0],
                &ack,
                None,
                now_ms(),
            )
                .expect("settle acknowledgement");
        assert_eq!(ack_runs.load(Ordering::SeqCst), 0);
        assert_eq!(sealed.expect("sealed ack").status, ToolPresentationStatus::Backgrounded);
        assert_eq!(message.tool_call_id.as_deref(), Some("first-call"));
        assert!(ack_entry.presentations[0].take_delivery().is_none());
    }

    #[tokio::test]
    async fn bg_wait_interrupted_settlement_persists_exact_transfer_reason_without_extra_field() {
        let (base, _metrics, lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        let book = Arc::new(crate::background::TaskBook::default());
        let execution_id = base.presentations[0].handle().snapshot().execution_id;
        let ack = BgTaskAck {
            version: rcode_protocol::BGTASK_RECORD_VERSION,
            task_id: rcode_protocol::BgTaskId::new("job-pending-reason"),
            description: "run lookup".to_string(),
            policy: rcode_protocol::BgTaskPolicy::Always,
            origin: rcode_protocol::BgTaskOrigin {
                session_id: SessionId::new("settlement-session"),
                agent_id: AgentId::new("settlement-session.agent-0"),
                turn_id: TurnId::new("settlement-turn"),
                execution_id,
                call_id: "first-call".to_string(),
                tool_name: "tool".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
        };
        book.seed_ack_with_reason(ack.clone(), BgTaskTransferReason::AutoApprovalPending);
        let entry = Arc::new(ToolBatchEntry {
            identity: base.identity.clone(),
            scope_lineage: base.scope_lineage.clone(),
            scope: base.scope.clone(),
            calls: base.calls.clone(),
            presentations: base.presentations.clone(),
            call_ids: base.call_ids.clone(),
            lease: base.lease.clone(),
            background: Some(book),
            live_presentations: None,
            history_guard: Mutex::new(None),
            state: Mutex::new(BatchState {
                outcome: BatchOutcome::Dispatched,
                writes: VecDeque::new(),
                failure: None,
                metrics_observed: false,
                pending_presentations: VecDeque::new(),
                pending_acks: Vec::new(),
                turn_interval_frozen: false,
                results_recorded: false,
                wait_receipts_finalized: false,
            }),
            polling: AtomicBool::new(false),
            wakeup: Notify::new(),
        });

        drive_entry(&entry, true, true)
            .await
            .expect("interrupted batch settles transferred ack and sibling");

        let messages = lease.messages();
        assert_eq!(messages.len(), 2);
        let expected = ack.tool_result_for_reason(BgTaskTransferReason::AutoApprovalPending);
        assert_eq!(messages[0].content, expected.output);
        assert_eq!(
            messages[0].content,
            format!(
                "Background task `{}` moved to background: Auto timeout while waiting for user approval, not a stalled execution: {}",
                ack.task_id.0, ack.description
            )
        );
        assert!(!messages[0].content.contains("USER APPROVAL"));
        assert_eq!(BgTaskAck::from_message(&messages[0]), Some(ack));
        assert_eq!(
            messages[0].extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(false))
        );
    }

    #[tokio::test]
    async fn bg_wait_settle_background_ack_renders_each_reason_distinctly() {
        let (entry, _metrics, _lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        let owner = &entry.presentations[0];
        let ack = BgTaskAck {
            version: rcode_protocol::BGTASK_RECORD_VERSION,
            task_id: rcode_protocol::BgTaskId::new("job-reasons"),
            description: "run lookup".to_string(),
            policy: rcode_protocol::BgTaskPolicy::Always,
            origin: rcode_protocol::BgTaskOrigin {
                session_id: SessionId::new("settlement-session"),
                agent_id: AgentId::new("settlement-session.agent-0"),
                turn_id: TurnId::new("settlement-turn"),
                execution_id: owner.handle().snapshot().execution_id,
                call_id: "first-call".to_string(),
                tool_name: "tool".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
        };
        let reasons = [
            BgTaskTransferReason::ExplicitBackground,
            BgTaskTransferReason::AutoImmediate,
            BgTaskTransferReason::AutoThreshold,
            BgTaskTransferReason::AutoApprovalPending,
        ];
        let mut outputs = Vec::new();
        for reason in reasons {
            let (message, _) = settle_background_ack(owner, &ack, Some(reason), now_ms())
                .expect("settle ack with reason");
            assert_eq!(
                message.content,
                ack.tool_result_for_reason(reason).output
            );
            assert!(!outputs.contains(&message.content));
            outputs.push(message.content);
        }
    }

    #[tokio::test]
    async fn dispatched_interruption_harvests_receipt_outcomes_before_unknown_fallback_once() {
        let (entry, metrics, lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        let receipt = rcode_protocol::ToolHandoffReceipt::new();
        entry
            .scope
            .set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());
        let observed = ToolCallResult {
            call_id: "first-call".to_string(),
            name: "tool".to_string(),
            output: "observed-real".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        };
        assert!(receipt.try_settle(observed.clone()));
        let mut receiver = entry
            .scope
            .event_bus()
            .subscribe(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
            .expect("subscribe completions");

        drive_entry(&entry, true, true)
            .await
            .expect("settle interrupted batch");

        let messages = lease.messages();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].tool_call_id.as_deref(), Some("first-call"));
        assert_eq!(messages[0].content, "observed-real");
        assert_eq!(
            messages[0].extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(false))
        );
        assert!(messages[0].extra.get(TOOL_RESULT_OUTCOME_KEY).is_none());
        assert!(messages[0]
            .extra
            .contains_key(rcode_protocol::TOOL_PRESENTATION_KEY));
        assert_eq!(messages[1].tool_call_id.as_deref(), Some("second-call"));
        assert_eq!(
            messages[1]
                .extra
                .get(TOOL_RESULT_OUTCOME_KEY)
                .and_then(|value| value.as_str()),
            Some(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN)
        );
        assert_eq!(
            messages[1].extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(true))
        );
        assert_eq!(
            entry.presentations[0].handle().snapshot().status,
            ToolPresentationStatus::Succeeded
        );
        assert_eq!(
            entry.presentations[1].handle().snapshot().status,
            ToolPresentationStatus::OutcomeUnknown
        );
        let published = drain_presentations(&mut receiver);
        assert_eq!(published.len(), 2);
        let record = metrics
            .record(TurnCompletionStatus::Completed)
            .expect("record");
        assert_eq!(record.totals.tool_successes, 1);
        assert_eq!(record.totals.tool_failures, 0);

        // First-wins receipt: duplicate settle never mutates; a later settle for the
        // unobserved call is permitted in the receipt but never rewrites persisted history.
        assert!(!receipt.try_settle(ToolCallResult {
            call_id: "first-call".to_string(),
            name: "tool".to_string(),
            output: "poison".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        }));
        assert_eq!(
            receipt.outcome("first-call").expect("observed").output,
            "observed-real"
        );
        assert!(receipt.try_settle(ToolCallResult {
            call_id: "second-call".to_string(),
            name: "tool".to_string(),
            output: "late-remote".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        }));
        drive_entry(&entry, true, true).await.expect("idempotent");
        assert_eq!(lease.messages().len(), 2);
        assert!(receiver.recv().now_or_never().is_none());
    }

    #[tokio::test]
    async fn interrupted_settlement_caps_harvested_receipt_output_to_captured_policy() {
        let (entry, _metrics, lease) = enrolled_batch_entry(BatchOutcome::Dispatched);
        entry.scope.set_local(
            &keys::WORKSPACE_POLICY,
            WorkspacePolicy {
                ancestor_roots: Vec::<std::path::PathBuf>::new().into(),
                base_directory: None,
                workspace_root: std::path::PathBuf::from("/tmp"),
                default_timeout_ms: 1_000,
                max_output_chars: 100,
                shell: rcode_protocol::ShellPolicy::default(),
                files: rcode_protocol::FilePolicy::default(),
                virtual_files: Default::default(),
            },
        );
        let receipt = rcode_protocol::ToolHandoffReceipt::new();
        entry
            .scope
            .set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());
        let raw_output = "é😀".repeat(300);
        assert!(receipt.try_settle(ToolCallResult {
            call_id: "first-call".to_string(),
            name: "tool".to_string(),
            output: raw_output.clone(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        }));

        drive_entry(&entry, true, true)
            .await
            .expect("settle interrupted batch");

        let messages = lease.messages();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content.chars().count(), 100);
        assert_eq!(messages[0].content, raw_output[..messages[0].content.len()]);
        assert_eq!(
            messages[0].extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(true)),
            "capping persisted receipt output preserves raw error classification"
        );
        // The shared one-shot receipt itself is not rewritten by persistence.
        assert_eq!(
            receipt.outcome("first-call").expect("receipt kept").output,
            raw_output
        );
    }

    #[tokio::test]
    async fn dropped_batch_harvests_receipt_and_keeps_executor_unknown_result_verbatim() {
        let session_id = SessionId::new("settlement-session");
        let lease = Arc::new(TestLease::new(session_id.clone()));
        let lease_handle: Arc<dyn SessionLease> = lease.clone();
        let agent_id = AgentId::new("settlement-session.agent-0");
        let turn_id = TurnId::new("settlement-turn");
        let scope = Scope::new_root(ConfigDocument::new());
        let metrics = ExecutionMetrics::root(
            agent_id.clone(),
            turn_id.clone(),
            session_id.clone(),
            Arc::new(crate::execution_metrics::ActiveTurnIntervals::default()),
        );
        metrics.observe_provider_with_request_output(
            rcode_protocol::TokenMeasurements::default(),
            None,
        );
        scope.set_local(&EXECUTION_METRICS, metrics.clone());
        let calls = vec![call("first-call"), call("second-call")];
        let presentations = calls
            .iter()
            .enumerate()
            .map(|(position, call)| {
                crate::tool_presentation::new_invocation_owner(
                    metrics.execution_record_id(),
                    0,
                    position,
                    &session_id,
                    &agent_id,
                    &turn_id,
                    None,
                    true,
                    call,
                )
            })
            .collect::<Vec<_>>();
        let receipt = rcode_protocol::ToolHandoffReceipt::new();
        scope.set_local(&keys::TOOL_HANDOFF_RECEIPT, receipt.clone());
        let registry = install_root_state(&scope, None, None).expect("root state");
        let batch = registry
            .enroll(
                &scope,
                &agent_id,
                "dropped-batch".to_string(),
                calls.clone(),
                presentations,
                lease_handle,
                DialogMessage::assistant("calling", calls, 1),
                None,
            )
            .expect("enroll batch");
        batch.mark_dispatched().expect("mark dispatched");
        let executor_unknown = ToolCallResult {
            call_id: "first-call".to_string(),
            name: "tool".to_string(),
            output: "executor observed outcome-unknown".to_string(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        };
        assert!(receipt.try_settle(executor_unknown.clone()));
        // Dropping the batch handle/future leaves the lease-owned receipt and registry
        // settlement responsibility intact (AGT-ACC-29).
        drop(batch);
        assert_eq!(
            receipt.outcome("first-call").expect("observed").output,
            "executor observed outcome-unknown"
        );
        registry
            .settle_scope_tree(&scope, &scope)
            .await
            .expect("settle dropped batch");
        let messages = lease.messages();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0].role, Role::Assistant);
        assert_eq!(messages[1].tool_call_id.as_deref(), Some("first-call"));
        assert_eq!(messages[1].content, "executor observed outcome-unknown");
        assert_eq!(
            messages[1].extra.get(TOOL_RESULT_IS_ERROR_KEY),
            Some(&serde_json::json!(true))
        );
        assert!(
            messages[1].extra.get(TOOL_RESULT_OUTCOME_KEY).is_none(),
            "an observed executor result is never replaced by a synthetic unknown marker"
        );
        assert_eq!(messages[2].tool_call_id.as_deref(), Some("second-call"));
        assert_eq!(
            messages[2]
                .extra
                .get(TOOL_RESULT_OUTCOME_KEY)
                .and_then(|value| value.as_str()),
            Some(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN)
        );
        assert!(lock_or_recover(&registry.entries).is_empty());
        assert!(!receipt.try_settle(executor_unknown));
        let record = metrics
            .record(TurnCompletionStatus::Completed)
            .expect("record");
        assert_eq!(record.totals.tool_successes, 0);
        assert_eq!(record.totals.tool_failures, 1);
    }
}
