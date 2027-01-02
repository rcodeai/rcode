//! Session-owned background task book and scoped owner service.
//!
//! One [`TaskBook`] lives on every live `SessionHandle`. Control IDs are reserved atomically per
//! agent context, transferred work runs under a session-supervised scope with its own settlement
//! registry and shared worker-lease participant, and terminal state becomes observable before any
//! report persistence begins.
//!
//! Spec: PROTO-API-04, PROTO-API-06, AGT-API-04, TOOL-API-04, CTR-API-02

use crate::background_store::{report_body_budget, ReportStore};
use crate::runtime::{RuntimeCore, SessionHandle, SessionLeaseParticipant};
use crate::settlement::{PendingAdmissionSettlement, SettlementRegistry};
use crate::util::{lock_or_recover, now_ms};
use futures_util::FutureExt;
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{
    capture_bgtask_display_id, keys, AgentContextState, AgentId, ApprovalWaitTracker,
    BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskDelivery, BgTaskId,
    BgTaskInvocation, BgTaskOrigin, BgTaskOwner, BgTaskPolicy, BgTaskReport, BgTaskSnapshot,
    BgTaskStatus, BgTaskStopOutcome, BgTaskSummary, BgTaskTransferReason, BgTaskWaitMode, BgTaskWaitOutcome,
    BgTaskWaitReceipt, BgTaskWaitRequest, BgTaskWork, DialogMessage,
    SessionLease, Tool, ToolCallRequest,
    ToolCallResult, ToolPresentation, ToolPresentationHandle, ToolPresentationOwner,
    ToolPresentationStatus, BGTASK_RECORD_VERSION, publish_bgtask_wait_receipt,
};
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

fn task_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: message.into(),
    }
}

async fn validate_registered_target(
    lease: &Arc<dyn SessionLease>,
    target: &AgentId,
) -> CoreResult<()> {
    match lease.load_child_conversation(target).await? {
        Some(child) if child.child_agent_id == *target => Ok(()),
        Some(_) => Err(task_error("invalid background task agent target")),
        None => Err(task_error("unknown background task agent target")),
    }
}

type TaskKey = (AgentId, BgTaskId);

/// One pending atomic admission that is not visible to management queries.
struct PendingEntry {
    origin: BgTaskOrigin,
    description: String,
    policy: BgTaskPolicy,
    scope_id: ScopeId,
    caller_scope: Scope,
    private_grant: crate::private_results::PrivateResultGrant,
    participant: SessionLeaseParticipant,
    registry: Arc<SettlementRegistry>,
    settlement: Option<PendingAdmissionSettlement>,
    started_at_ms: u64,
    started: Instant,
}

/// Marks an enrolled pending admission abandoned when admission fails before returning.
struct PendingSettlementGuard {
    settlement: Option<PendingAdmissionSettlement>,
    armed: bool,
}

impl PendingSettlementGuard {
    fn new(settlement: Option<PendingAdmissionSettlement>) -> Self {
        Self {
            settlement,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingSettlementGuard {
    fn drop(&mut self) {
        if self.armed {
            if let Some(settlement) = &self.settlement {
                settlement.abandon();
            }
        }
    }
}

/// One visible task record, whether transferred, running, or terminal.
struct TaskEntry {
    agent_id: AgentId,
    task_id: BgTaskId,
    description: String,
    policy: BgTaskPolicy,
    origin: BgTaskOrigin,
    status: BgTaskStatus,
    started_at_ms: u64,
    finished_at_ms: Option<u64>,
    result: Option<ToolCallResult>,
    /// Whether a management query already returned this task's terminal result.
    consumed: bool,
    /// Whether this record came from a live admission in this process rather than seeded history.
    live: bool,
    /// Cancellation handle while running; cleared once terminal.
    scope: Option<Scope>,
    /// Supervised admission scope identity for exact transferred-handoff validation.
    scope_id: Option<ScopeId>,
    /// Exact owner-issued invocation handle for transferred presented-launch validation while
    /// this task is running; cleared once terminal.
    trusted_handle: Option<ToolPresentationHandle>,
}

impl TaskEntry {
    fn snapshot(&self) -> BgTaskSnapshot {
        BgTaskSnapshot {
            task_id: self.task_id.clone(),
            description: self.description.clone(),
            policy: self.policy,
            status: self.status,
            origin: self.origin.clone(),
            started_at_ms: self.started_at_ms,
            finished_at_ms: self.finished_at_ms,
            result: self.result.clone(),
        }
    }

    fn summary(&self) -> BgTaskSummary {
        BgTaskSummary {
            task_id: self.task_id.clone(),
            description: self.description.clone(),
            policy: self.policy,
            status: self.status,
            origin: self.origin.clone(),
            started_at_ms: self.started_at_ms,
            finished_at_ms: self.finished_at_ms,
        }
    }
}

#[derive(Default)]
struct BookState {
    tasks: HashMap<TaskKey, TaskEntry>,
    pending: HashMap<TaskKey, PendingEntry>,
    /// Typed acknowledgements registered synchronously by transfer, keyed by execution identity.
    acks: HashMap<String, BgTaskAck>,
    /// Transient per-invocation transfer causes for paired ack rendering; never persisted.
    ack_reasons: HashMap<String, BgTaskTransferReason>,
    /// Highest generated count observed or generated per agent context and tool name.
    counters: HashMap<(AgentId, String), u64>,
}

/// Per-session background task registry and report persistence bridge.
pub(crate) struct TaskBook {
    pub(crate) persistence: ReportStore,
    pub(crate) wake: Arc<crate::injection_wake::SessionWake>,
    state: Mutex<BookState>,
    changed: watch::Sender<u64>,
}

impl Default for TaskBook {
    fn default() -> Self {
        let (changed, _) = watch::channel(0u64);
        Self {
            persistence: ReportStore::default(),
            wake: Arc::new(crate::injection_wake::SessionWake::new()),
            state: Mutex::new(BookState::default()),
            changed,
        }
    }
}

impl TaskBook {
    fn notify_changed(&self) {
        self.changed
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    /// Returns the typed acknowledgement synchronously registered by a successful transfer.
    pub(crate) fn ack(&self, execution_id: &str) -> Option<BgTaskAck> {
        lock_or_recover(&self.state).acks.get(execution_id).cloned()
    }

    /// Returns the transient transfer cause recorded for this invocation at transfer time.
    pub(crate) fn ack_reason(&self, execution_id: &str) -> Option<BgTaskTransferReason> {
        lock_or_recover(&self.state)
            .ack_reasons
            .get(execution_id)
            .copied()
    }

    #[cfg(test)]
    pub(crate) fn seed_ack_with_reason(&self, ack: BgTaskAck, reason: BgTaskTransferReason) {
        let mut state = lock_or_recover(&self.state);
        state
            .ack_reasons
            .insert(ack.origin.execution_id.clone(), reason);
        state.acks.insert(ack.origin.execution_id.clone(), ack);
    }

    /// Returns whether a management query already consumed this task's terminal result.
    pub(crate) fn result_consumed(&self, agent_id: &AgentId, task_id: &BgTaskId) -> bool {
        lock_or_recover(&self.state)
            .tasks
            .get(&(agent_id.clone(), task_id.clone()))
            .is_some_and(|entry| entry.consumed)
    }

    /// Authorizes a presented launch carried by a running transferred background invocation.
    ///
    /// Returns the transfer acknowledgement only when `handle` is the exact owner-issued
    /// invocation handle registered by `transfer` for a live running task in `agent_id`'s
    /// context, `caller_scope` is within that task's supervised admission scope lineage with the
    /// matching inherited current-task binding, the acknowledgement registered for the snapshot's
    /// execution identity matches the snapshot, and the snapshot is still `Running` or sealed
    /// `Backgrounded`. A sealed/backgrounded original remains authorized without any write
    /// attempt; callers must not write through it.
    ///
    /// Spec: PROTO-API-04, PROTO-API-13, AGT-API-04
    pub(crate) fn authorize_transferred_presentation(
        &self,
        caller_scope: &Scope,
        agent_id: &AgentId,
        handle: &ToolPresentationHandle,
    ) -> Option<BgTaskAck> {
        let snapshot = handle.snapshot();
        if !matches!(
            snapshot.status,
            ToolPresentationStatus::Running | ToolPresentationStatus::Backgrounded
        ) || snapshot.agent_id != *agent_id
        {
            return None;
        }
        let lineage = caller_scope.lineage();
        let current = caller_scope
            .get_inherited(&keys::BGTASK_CURRENT_TASK)
            .ok()
            .flatten();
        let state = lock_or_recover(&self.state);
        let ack = state.acks.get(&snapshot.execution_id)?;
        if ack.origin.agent_id != *agent_id
            || !entry_matches_transferred(
                &state,
                agent_id,
                &ack.origin,
                &ack.task_id,
                &snapshot,
                &lineage[..],
                &current,
                handle,
            )
        {
            return None;
        }
        Some(ack.clone())
    }

    /// Restores durable acknowledgements and terminal reports for one agent context.
    ///
    /// Idempotent: live entries and already seeded rows are never replaced. Acknowledgement rows
    /// without a matching report become `OutcomeUnknown` because unresolved restart work is never
    /// replayed; report-only rows reconstruct their task. Generated counters advance past every
    /// seeded `toolname-count` identity.
    pub(crate) fn seed(&self, agent_id: &AgentId, history: &[DialogMessage]) {
        let mut rows: HashMap<BgTaskId, SeededRow> = HashMap::new();
        for message in history {
            let Some(ack) = message.bg_task_ack() else {
                continue;
            };
            if ack.origin.agent_id != *agent_id {
                continue;
            }
            rows.entry(ack.task_id.clone()).or_insert_with(|| SeededRow {
                origin: ack.origin.clone(),
                description: ack.description.clone(),
                policy: ack.policy,
                status: BgTaskStatus::OutcomeUnknown,
                result: None,
                started_at_ms: message.timestamp_ms,
                finished_at_ms: None,
                has_report: false,
            });
        }
        for message in history {
            let Some(report) = message.bg_task_report() else {
                continue;
            };
            if report.origin.agent_id != *agent_id {
                continue;
            }
            match rows.get_mut(&report.task_id) {
                Some(row) if row.origin != report.origin => continue,
                Some(row) => {
                    row.status = report.status;
                    row.result = report.result.clone();
                    row.finished_at_ms = Some(message.timestamp_ms);
                    row.has_report = true;
                }
                None => {
                    let started_at_ms = message
                        .timestamp_ms
                        .saturating_sub(report.duration_ms.unwrap_or(0));
                    rows.insert(
                        report.task_id.clone(),
                        SeededRow {
                            origin: report.origin.clone(),
                            description: report.description.clone(),
                            policy: report.policy,
                            status: report.status,
                            result: report.result.clone(),
                            started_at_ms,
                            finished_at_ms: Some(message.timestamp_ms),
                            has_report: true,
                        },
                    );
                }
            }
        }
        let mut changed = false;
        {
            let mut state = lock_or_recover(&self.state);
            for (task_id, row) in rows {
                let key = (agent_id.clone(), task_id.clone());
                note_counter(
                    &mut state.counters,
                    agent_id,
                    &row.origin.tool_name,
                    &task_id,
                );
                if state.pending.contains_key(&key) {
                    continue;
                }
                match state.tasks.entry(key) {
                    std::collections::hash_map::Entry::Occupied(mut occupied) => {
                        let existing = occupied.get_mut();
                        // A later history pass may deliver the durable report for a placeholder
                        // seeded from an acknowledgement row. Live entries are never replaced.
                        if !existing.live
                            && existing.status == BgTaskStatus::OutcomeUnknown
                            && row.has_report
                            && (existing.status != row.status
                                || existing.result != row.result
                                || existing.finished_at_ms != row.finished_at_ms)
                        {
                            existing.status = row.status;
                            existing.result = row.result;
                            existing.finished_at_ms = row.finished_at_ms;
                            changed = true;
                        }
                    }
                    std::collections::hash_map::Entry::Vacant(vacant) => {
                        vacant.insert(TaskEntry {
                            agent_id: agent_id.clone(),
                            task_id,
                            description: row.description,
                            policy: row.policy,
                            origin: row.origin,
                            status: row.status,
                            started_at_ms: row.started_at_ms,
                            finished_at_ms: row.finished_at_ms,
                            result: row.result,
                            consumed: false,
                            live: false,
                            scope: None,
                            scope_id: None,
                            trusted_handle: None,
                        });
                        changed = true;
                    }
                }
            }
        }
        if changed {
            self.notify_changed();
        }
    }

    /// Records terminal execution state and wakes waiters before any report write.
    fn finish_task(
        &self,
        agent_id: &AgentId,
        task_id: &BgTaskId,
        status: BgTaskStatus,
        result: Option<ToolCallResult>,
        finished_at_ms: u64,
    ) {
        let changed = {
            let mut state = lock_or_recover(&self.state);
            let Some(entry) = state.tasks.get_mut(&(agent_id.clone(), task_id.clone())) else {
                return;
            };
            if entry.status.is_terminal() {
                return;
            }
            entry.status = status;
            entry.result = result;
            entry.finished_at_ms = Some(finished_at_ms);
            entry.scope = None;
            entry.trusted_handle = None;
            true
        };
        if changed {
            self.notify_changed();
        }
    }

    fn mark_consumed(&self, agent_id: &AgentId, task_id: &BgTaskId) -> bool {
        let newly_consumed = {
            let mut state = lock_or_recover(&self.state);
            match state.tasks.get_mut(&(agent_id.clone(), task_id.clone())) {
                Some(entry)
                    if entry.status.is_terminal()
                        && entry.result.is_some()
                        && !entry.consumed =>
                {
                    entry.consumed = true;
                    true
                }
                _ => false,
            }
        };
        if newly_consumed {
            self.persistence.suppress_wake(agent_id, task_id);
        }
        newly_consumed
    }
}

fn entry_matches_transferred(
    state: &BookState,
    agent_id: &AgentId,
    origin: &BgTaskOrigin,
    task_id: &BgTaskId,
    snapshot: &ToolPresentation,
    lineage: &[ScopeId],
    current: &Option<BgTaskId>,
    handle: &ToolPresentationHandle,
) -> bool {
    if !origin.matches_presentation(snapshot)
        || snapshot.session_id != origin.session_id
        || snapshot.agent_id != origin.agent_id
        || current.as_ref() != Some(task_id)
    {
        return false;
    }
    let Some(entry) = state.tasks.get(&(agent_id.clone(), task_id.clone())) else {
        return false;
    };
    if entry.agent_id != *agent_id
        || &entry.origin != origin
        || !entry.live
        || entry.status != BgTaskStatus::Running
        || !entry
            .scope_id
            .is_some_and(|scope_id| lineage.contains(&scope_id))
        || !entry
            .trusted_handle
            .as_ref()
            .is_some_and(|trusted| trusted.same_invocation(handle))
    {
        return false;
    }
    true
}

struct SeededRow {
    origin: BgTaskOrigin,
    description: String,
    policy: BgTaskPolicy,
    status: BgTaskStatus,
    result: Option<ToolCallResult>,
    started_at_ms: u64,
    finished_at_ms: Option<u64>,
    has_report: bool,
}

fn note_counter(
    counters: &mut HashMap<(AgentId, String), u64>,
    agent_id: &AgentId,
    tool_name: &str,
    task_id: &BgTaskId,
) {
    let prefix = format!("{tool_name}-");
    let Some(suffix) = task_id.as_str().strip_prefix(&prefix) else {
        return;
    };
    let Ok(count) = suffix.parse::<u64>() else {
        return;
    };
    let entry = counters
        .entry((agent_id.clone(), tool_name.to_string()))
        .or_insert(0);
    if count > *entry {
        *entry = count;
    }
}

fn next_generated_id(
    state: &mut BookState,
    agent_id: &AgentId,
    tool_name: &str,
) -> CoreResult<BgTaskId> {
    loop {
        let next = {
            let counter = state
                .counters
                .entry((agent_id.clone(), tool_name.to_string()))
                .or_insert(0);
            let next = counter.checked_add(1).ok_or_else(|| {
                task_error(format!(
                    "background task id sequence exhausted for tool '{tool_name}'"
                ))
            })?;
            *counter = next;
            next
        };
        let candidate = BgTaskId::generated(tool_name, next);
        let key = (agent_id.clone(), candidate.clone());
        if !state.tasks.contains_key(&key) && !state.pending.contains_key(&key) {
            return Ok(candidate);
        }
    }
}

/// Builds one validated terminal report, preserving accepted provider extra for confirmed
/// results only.
#[allow(clippy::too_many_arguments)]
fn build_report(
    task_id: BgTaskId,
    description: String,
    policy: BgTaskPolicy,
    origin: BgTaskOrigin,
    request: ToolCallRequest,
    status: BgTaskStatus,
    result: Option<ToolCallResult>,
    presentation: &ToolPresentationHandle,
    provider: &Arc<dyn Tool>,
    duration_ms: Option<u64>,
) -> BgTaskReport {
    let confirmed = status != BgTaskStatus::OutcomeUnknown && result.is_some();
    let display_eligible = confirmed && presentation.render_result_eligible();
    let display_id = if display_eligible {
        capture_bgtask_display_id(provider.as_ref())
    } else {
        None
    };
    let provider_extra = if display_eligible && display_id.is_some() {
        presentation.accepted_extra()
    } else {
        None
    };
    let mut report = BgTaskReport {
        version: BGTASK_RECORD_VERSION,
        task_id,
        description,
        target: presentation.snapshot().target,
        policy,
        status,
        origin,
        request,
        result,
        provider_extra,
        display_eligible,
        display_id,
        hook_rewritten: presentation.hook_rewritten(),
        duration_ms,
    };
    if report.validate().is_err() {
        // Display provenance can only be attached when it validates; the report itself must
        // still persist under every policy.
        report.provider_extra = None;
        report.display_id = None;
        report.display_eligible =
            report.result.is_some() && presentation.render_result_eligible();
        if report.status == BgTaskStatus::OutcomeUnknown {
            report.result = None;
            report.display_eligible = false;
        }
    }
    report
}

struct BackgroundRun {
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    book: Arc<TaskBook>,
    agent_id: AgentId,
    task_id: BgTaskId,
    description: String,
    policy: BgTaskPolicy,
    origin: BgTaskOrigin,
    request: ToolCallRequest,
    presentation: ToolPresentationHandle,
    provider: Arc<dyn Tool>,
    scope: Scope,
    registry: Arc<SettlementRegistry>,
    private_grant: crate::private_results::PrivateResultGrant,
    participant: SessionLeaseParticipant,
    started: Instant,
    wake_delay_ms: u64,
    work: BgTaskWork,
}

enum WorkEnd {
    Result(ToolCallResult, Option<BgTaskDelivery>),
    Cancelled,
    Panicked,
}

async fn execute_transferred(run: BackgroundRun) {
    let BackgroundRun {
        runtime,
        handle,
        book,
        agent_id,
        task_id,
        description,
        policy,
        origin,
        request,
        presentation,
        provider,
        scope,
        registry,
        private_grant,
        participant,
        started,
        wake_delay_ms,
        work,
    } = run;
    let end = if scope.cancellation().is_cancelled() {
        drop(work);
        WorkEnd::Cancelled
    } else {
        match std::panic::catch_unwind(AssertUnwindSafe(|| {
            work.into_parts(scope.clone())
        })) {
            Err(_) => WorkEnd::Panicked,
            Ok((future, delivery)) => {
                let work_future = AssertUnwindSafe(future).catch_unwind();
                tokio::pin!(work_future);
                let mut delivery = delivery;
                tokio::select! {
                    biased;
                    _ = scope.cancellation().cancelled() => WorkEnd::Cancelled,
                    result = work_future.as_mut() => match result {
                        Ok(result) => WorkEnd::Result(result, delivery.take()),
                        Err(_) => WorkEnd::Panicked,
                    },
                }
            }
        }
    };
    let (mut status, mut result, delivery) = match end {
        WorkEnd::Result(result, delivery) => {
            if result.call_id == origin.call_id && result.name == origin.tool_name {
                let status = if result.is_error {
                    BgTaskStatus::Failed
                } else {
                    BgTaskStatus::Succeeded
                };
                (status, Some(result), delivery)
            } else {
                tracing::warn!(
                    task = %task_id,
                    "background tool returned a result that does not match its invocation identity"
                );
                (BgTaskStatus::Failed, None, None)
            }
        }
        WorkEnd::Cancelled => (BgTaskStatus::Cancelled, None, None),
        WorkEnd::Panicked => {
            tracing::error!(task = %task_id, "background tool execution panicked");
            (BgTaskStatus::OutcomeUnknown, None, None)
        }
    };
    if status == BgTaskStatus::Succeeded || status == BgTaskStatus::Failed {
        // Freeze provider display submission at true execution return while retaining accepted
        // extra for the terminal report.
        presentation.close_extra();
    } else {
        presentation.discard_extra();
    }
    if let Some(delivery) = delivery {
        if let Some(validated) = result.take() {
            // Delivery runs once for the winning, identity-validated transferred result, before
            // task completion or report publication. Later cancellation cannot replace the
            // delivered result.
            let budget = report_body_budget(&task_id, status, &description);
            match std::panic::catch_unwind(AssertUnwindSafe(|| {
                delivery(scope.clone(), validated, Some(budget))
            })) {
                Ok(delivery_future) => {
                    result = match AssertUnwindSafe(delivery_future).catch_unwind().await {
                        Ok(delivered)
                            if delivered.call_id == origin.call_id
                                && delivered.name == origin.tool_name =>
                        {
                            Some(delivered)
                        }
                        Ok(_) => {
                            tracing::warn!(
                                task = %task_id,
                                "background delivery returned a result that does not match its invocation identity"
                            );
                            status = BgTaskStatus::Failed;
                            None
                        }
                        Err(_) => {
                            tracing::error!(task = %task_id, "background result delivery panicked");
                            status = BgTaskStatus::OutcomeUnknown;
                            None
                        }
                    };
                }
                Err(_) => {
                    tracing::error!(task = %task_id, "background result delivery panicked");
                    status = BgTaskStatus::OutcomeUnknown;
                }
            }
        }
    }
    let finished_at_ms = now_ms();
    let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    // Termination state must be visible to get/list/stop/wait before any report write.
    book.finish_task(&agent_id, &task_id, status, result.clone(), finished_at_ms);
    match AssertUnwindSafe(registry.settle_scope_tree(&scope, &runtime.root))
        .catch_unwind()
        .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(
                task = %task_id,
                error = %error.diagnostic(),
                "failed to settle background task nested writes"
            );
        }
        Err(_) => {
            tracing::error!(
                task = %task_id,
                "background task nested write settlement panicked"
            );
        }
    }
    let delivered_result = status != BgTaskStatus::OutcomeUnknown && result.is_some();
    let execution_id = origin.execution_id.clone();
    let report = build_report(
        task_id.clone(),
        description,
        policy,
        origin,
        request,
        status,
        result,
        &presentation,
        &provider,
        Some(duration_ms),
    );
    let accepted_receipt = if delivered_result {
        rcode_protocol::accepted_bgtask_wait_report_execution_ids(&scope, &execution_id)
    } else {
        None
    };
    let (consumed_report_execution_ids, wait_receipt_execution_id) = match accepted_receipt {
        Some(report_execution_ids) => (
            report_execution_ids,
            Some(execution_id.clone()),
        ),
        None => (Vec::new(), None),
    };
    let persisted = AssertUnwindSafe(book.persistence.complete(
        runtime,
        handle,
        report,
        scope.clone(),
        provider,
        consumed_report_execution_ids,
        wait_receipt_execution_id,
        participant,
        Some(private_grant),
        wake_delay_ms,
    ))
    .catch_unwind()
    .await;
    match persisted {
        Ok(Ok(())) => {
            if !delivered_result {
                rcode_protocol::release_bgtask_wait_receipt(&scope, &execution_id);
            }
        }
        Ok(Err(error)) => {
            rcode_protocol::release_bgtask_wait_receipt(&scope, &execution_id);
            tracing::warn!(task = %task_id, error = %error.diagnostic(), "failed to persist background task report");
        }
        Err(_) => {
            rcode_protocol::release_bgtask_wait_receipt(&scope, &execution_id);
            tracing::error!(task = %task_id, "background task report persistence panicked");
        }
    }
}

struct BgSupervisor {
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    agent_id: AgentId,
    presentations: Vec<ToolPresentationOwner>,
    book: Arc<TaskBook>,
}

/// Builds the scoped `BgTaskOwner` for one invoking batch.
///
/// `presentations` must contain the exact owners for this batch; admission and transfer match an
/// invocation's origin by execution identity and never guess a presentation.
pub(crate) fn owner(
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    agent_id: AgentId,
    presentations: Vec<ToolPresentationOwner>,
) -> Arc<dyn BgTaskOwner> {
    let book = Arc::clone(&handle.background);
    Arc::new(BgSupervisor {
        runtime,
        handle,
        agent_id,
        presentations,
        book,
    })
}

/// Commits accepted management-wait receipts for the listed ordered batch invocations.
///
/// Safe no-op when no receipt exists; pending-unaccepted receipts are released by commit.
pub(crate) fn commit_wait_receipts(scope: &Scope, owners: &[ToolPresentationOwner]) {
    for owner in owners {
        let execution_id = owner.handle().snapshot().execution_id;
        rcode_protocol::commit_bgtask_wait_receipt(scope, &execution_id);
    }
}

/// Releases unresolved management-wait receipts for abandoned or failed batch invocations.
pub(crate) fn release_wait_receipts(scope: &Scope, owners: &[ToolPresentationOwner]) {
    for owner in owners {
        let execution_id = owner.handle().snapshot().execution_id;
        rcode_protocol::release_bgtask_wait_receipt(scope, &execution_id);
    }
}

impl BgSupervisor {
    fn authorize_caller(&self, caller_scope: &Scope) -> CoreResult<AgentContextState> {
        let context = caller_scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| {
                task_error(
                    "background task owner requires an authenticated agent context scope",
                )
            })?;
        if context.agent_id != self.agent_id
            || context.session_id != self.handle.session_id
        {
            return Err(task_error(
                "background task owner is not authorized for the caller agent context",
            ));
        }
        if !caller_scope
            .lineage()
            .contains(&self.handle.scope.id())
        {
            return Err(task_error(
                "background task owner requires a scope within the owning session",
            ));
        }
        Ok(context)
    }

    /// Validates an explicit target selector against the trusted live session membership.
    ///
    /// The validated caller itself and the session root are accepted directly. Other targets
    /// must resolve through the exact registered child identity, mirroring CTX target selection
    /// even on stores that cannot enumerate children. Registration is read through the live
    /// shared session lease inherited by the caller scope or joined as a temporary active
    /// worker-lease participant, never by re-acquiring the exclusive store lease.
    async fn validate_peer_target(
        &self,
        caller_scope: &Scope,
        target: &AgentId,
    ) -> CoreResult<()> {
        if target == &self.agent_id || target == &self.handle.agent_id {
            return Ok(());
        }
        if let Some(lease) =
            caller_scope.get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE)?
        {
            if lease.session_id() != &self.handle.session_id {
                return Err(task_error(
                    "background task scope lease belongs to a different session",
                ));
            }
            return validate_registered_target(&lease, target).await;
        }
        let participant = self.runtime.acquire_worker_lease_participant(&self.handle)?;
        let outcome = validate_registered_target(participant.lease(), target).await;
        let release = participant.release().await;
        match outcome {
            Err(error) => Err(error),
            Ok(()) => release,
        }
    }

    fn exact_presentation(
        &self,
        origin: &BgTaskOrigin,
        presentation: &ToolPresentationHandle,
    ) -> CoreResult<ToolPresentationOwner> {
        if origin.session_id != self.handle.session_id || origin.agent_id != self.agent_id {
            return Err(task_error(
                "background invocation origin does not belong to this session agent context",
            ));
        }
        let mut matched = None;
        for owner in &self.presentations {
            let snapshot = owner.handle().snapshot();
            if snapshot.execution_id != origin.execution_id {
                continue;
            }
            if !origin.matches_presentation(&snapshot) {
                return Err(task_error(format!(
                    "background invocation origin does not match its captured presentation for execution '{}'",
                    origin.execution_id
                )));
            }
            if matched.is_some() {
                return Err(task_error(format!(
                    "ambiguous captured presentation for background execution '{}'",
                    origin.execution_id
                )));
            }
            matched = Some(owner.clone());
        }
        let owner = matched.ok_or_else(|| {
            task_error(format!(
                "no captured presentation for background execution '{}' in this batch",
                origin.execution_id
            ))
        })?;
        if !owner.handle().same_invocation(presentation) {
            return Err(task_error(
                "background invocation presentation does not match its captured batch owner",
            ));
        }
        Ok(owner)
    }

    /// Resolves the current task bound in `caller_scope` only when the binding belongs to this
    /// owner agent context and was inherited from that task's own supervised admission scope.
    fn current_task_for_scope(&self, caller_scope: &Scope) -> CoreResult<Option<BgTaskId>> {
        let Some(task_id) = caller_scope.get_inherited(&keys::BGTASK_CURRENT_TASK)? else {
            return Ok(None);
        };
        let key = (self.agent_id.clone(), task_id.clone());
        let lineage = caller_scope.lineage();
        let state = lock_or_recover(&self.book.state);
        let scope_id = if let Some(pending) = state.pending.get(&key) {
            Some(pending.scope_id)
        } else {
            state.tasks.get(&key).and_then(|entry| entry.scope_id)
        };
        Ok(scope_id
            .is_some_and(|scope_id| lineage.contains(&scope_id))
            .then_some(task_id))
    }

    fn consume_snapshots(&self, snapshots: &[BgTaskSnapshot]) {
        for snapshot in snapshots {
            if snapshot.status.is_terminal() && snapshot.result.is_some() {
                self.book.mark_consumed(&self.agent_id, &snapshot.task_id);
            }
        }
    }

    fn collect_wait(
        &self,
        agent_id: &AgentId,
        targets: &[BgTaskId],
        groups: Option<&[Vec<usize>]>,
        mode: BgTaskWaitMode,
    ) -> (bool, Vec<BgTaskSnapshot>) {
        let state = lock_or_recover(&self.book.state);
        let mut terminal = Vec::with_capacity(targets.len());
        let mut snapshots = Vec::with_capacity(targets.len());
        for task_id in targets {
            let entry = state.tasks.get(&(agent_id.clone(), task_id.clone()));
            terminal.push(entry.is_some_and(|entry| entry.status.is_terminal()));
            if let Some(entry) = entry {
                snapshots.push(entry.snapshot());
            }
        }
        let matched = if let Some(groups) = groups {
            let complete = |group: &Vec<usize>| group.iter().all(|&index| terminal[index]);
            match mode {
                BgTaskWaitMode::Any => groups.iter().any(complete),
                BgTaskWaitMode::All => groups.iter().all(complete),
            }
        } else {
            match mode {
                BgTaskWaitMode::Any => terminal.iter().any(|&done| done),
                BgTaskWaitMode::All => !terminal.is_empty() && terminal.iter().all(|&done| done),
            }
        };
        (matched, snapshots)
    }

    async fn list_tasks(
        &self,
        caller_scope: &Scope,
        agent_id: &AgentId,
        explicit: bool,
    ) -> CoreResult<Vec<BgTaskSummary>> {
        self.authorize_caller(caller_scope)?;
        if explicit {
            self.validate_peer_target(caller_scope, agent_id).await?;
        }
        let mut summaries = {
            let state = lock_or_recover(&self.book.state);
            state
                .tasks
                .iter()
                .filter(|((owner, _), _)| owner == agent_id)
                .map(|(_, entry)| entry.summary())
                .collect::<Vec<_>>()
        };
        summaries.sort_by(|left, right| {
            left.started_at_ms
                .cmp(&right.started_at_ms)
                .then_with(|| left.task_id.as_str().cmp(right.task_id.as_str()))
        });
        Ok(summaries)
    }

    async fn get_task(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
        agent_id: &AgentId,
        consume: bool,
        explicit: bool,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        self.authorize_caller(caller_scope)?;
        task_id.validate()?;
        if explicit {
            self.validate_peer_target(caller_scope, agent_id).await?;
        }
        let snapshot = {
            let state = lock_or_recover(&self.book.state);
            state
                .tasks
                .get(&(agent_id.clone(), task_id.clone()))
                .map(TaskEntry::snapshot)
        };
        if consume {
            if let Some(snapshot) = &snapshot {
                self.consume_snapshots(std::slice::from_ref(snapshot));
            }
        }
        Ok(snapshot)
    }

    async fn wait_tasks(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
        agent_id: &AgentId,
        explicit: bool,
    ) -> CoreResult<BgTaskWaitOutcome> {
        self.authorize_caller(caller_scope)?;
        let observing_self = agent_id == &self.agent_id;
        if explicit {
            self.validate_peer_target(caller_scope, agent_id).await?;
        }
        request.validate()?;
        let current_task = if observing_self {
            self.current_task_for_scope(caller_scope)?
        } else {
            None
        };
        // Self-waits compare the complete (agent, task) identity. A peer task sharing the
        // caller's current control ID is an unrelated task, never the caller's own wait target.
        if observing_self
            && current_task
                .as_ref()
                .is_some_and(|current| request.targets(current))
        {
            return Err(task_error(
                "background task wait cannot target the caller's own current task",
            ));
        }
        let (targets, groups) = {
            let state = lock_or_recover(&self.book.state);
            if let Some(groups) = &request.groups {
                let mut targets = Vec::new();
                let mut indices = HashMap::new();
                let mut membership = Vec::with_capacity(groups.len());
                for group in groups {
                    let mut members = Vec::with_capacity(group.len());
                    for task_id in group {
                        if !state
                            .tasks
                            .contains_key(&(agent_id.clone(), task_id.clone()))
                        {
                            return Err(task_error(
                                "background task wait target is not owned by the caller",
                            ));
                        }
                        let index = *indices.entry(task_id).or_insert_with(|| {
                            let index = targets.len();
                            targets.push(task_id.clone());
                            index
                        });
                        members.push(index);
                    }
                    membership.push(members);
                }
                (targets, Some(membership))
            } else {
                let targets = match &request.ids {
                    Some(ids) if observing_self => ids
                        .iter()
                        .filter(|task_id| {
                            state
                                .tasks
                                .contains_key(&(agent_id.clone(), (*task_id).clone()))
                        })
                        .cloned()
                        .collect::<Vec<_>>(),
                    Some(ids) => {
                        for task_id in ids {
                            if !state
                                .tasks
                                .contains_key(&(agent_id.clone(), task_id.clone()))
                            {
                                return Err(task_error(
                                    "background task wait target is not owned by the caller",
                                ));
                            }
                        }
                        ids.clone()
                    }
                    None => {
                        let mut owned = state
                            .tasks
                            .iter()
                            .filter(|((owner, _), entry)| {
                                owner == agent_id
                                    && !(observing_self
                                        && current_task.as_ref() == Some(&entry.task_id))
                            })
                            .map(|(_, entry)| entry.summary())
                            .collect::<Vec<_>>();
                        owned.sort_by(|left, right| {
                            left.started_at_ms
                                .cmp(&right.started_at_ms)
                                .then_with(|| left.task_id.as_str().cmp(right.task_id.as_str()))
                        });
                        owned
                            .into_iter()
                            .map(|summary| summary.task_id)
                            .collect()
                    }
                };
                (targets, None)
            }
        };
        if targets.is_empty() {
            return Ok(BgTaskWaitOutcome {
                matched: false,
                timed_out: false,
                tasks: Vec::new(),
            });
        }
        // Own waits defer durable consumption until the authoritative result is accepted
        // unmodified after hooks and durably persisted. The wait guard stays alive inside the
        // invocation-private receipt, so pending reports are neither dispatched nor pruned
        // while delivery is unresolved; settlement commits or releases the receipt. Peer waits
        // are observational only: they never consume, suppress wake, or publish a receipt.
        let wait_guard = if observing_self {
            Some(crate::injection_wake::begin_owner_wait(
                &self.runtime,
                &self.handle,
                &self.agent_id,
            ))
        } else {
            None
        };
        let outcome = async {
            let mut receiver = self.book.changed.subscribe();
            let wait_started = tokio::time::Instant::now();
            let timeout = request.timeout_ms.map(Duration::from_millis);
            loop {
                if caller_scope.cancellation().is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                let (matched, snapshots) = self.collect_wait(
                    agent_id,
                    &targets,
                    groups.as_deref(),
                    request.mode,
                );
                if matched {
                    return Ok(BgTaskWaitOutcome {
                        matched: true,
                        timed_out: false,
                        tasks: snapshots,
                    });
                }
                if let Some(timeout) = timeout {
                    if wait_started.elapsed() >= timeout {
                        return Ok(BgTaskWaitOutcome {
                            matched: false,
                            timed_out: true,
                            tasks: snapshots,
                        });
                    }
                }
                let remaining =
                    timeout.map(|timeout| timeout.saturating_sub(wait_started.elapsed()));
                tokio::select! {
                    biased;
                    _ = caller_scope.cancellation().cancelled() => {
                        return Err(CoreError::Cancelled);
                    }
                    changed = receiver.changed() => {
                        if changed.is_err() {
                            return Err(task_error("background task notification channel closed"));
                        }
                    }
                    _ = async move {
                        match remaining {
                            Some(remaining) => tokio::time::sleep(remaining).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => {}
                }
            }
        }
        .await;
        if !observing_self {
            return outcome;
        }
        match outcome {
            Ok(outcome) => {
                let consumable: Vec<BgTaskId> = outcome
                    .tasks
                    .iter()
                    .filter(|snapshot| snapshot.status.is_terminal() && snapshot.result.is_some())
                    .map(|snapshot| snapshot.task_id.clone())
                    .collect();
                if consumable.is_empty() {
                    drop(wait_guard);
                    crate::injection_wake::owner_settled(
                        &self.runtime,
                        &self.handle,
                        &self.agent_id,
                    )
                    .await;
                } else {
                    let book = Arc::clone(&self.book);
                    let agent_id = self.agent_id.clone();
                    let receipt = BgTaskWaitReceipt::for_snapshots(&outcome.tasks, move |committed| {
                        if committed {
                            for task_id in &consumable {
                                book.mark_consumed(&agent_id, task_id);
                            }
                        }
                        // Dropping the guard triggers the existing post-wait owner settlement:
                        // committed consumption prunes pending reports; a release re-arms them.
                        drop(wait_guard);
                    });
                    publish_bgtask_wait_receipt(caller_scope, receipt);
                }
                Ok(outcome)
            }
            Err(error) => {
                drop(wait_guard);
                crate::injection_wake::owner_settled(
                    &self.runtime,
                    &self.handle,
                    &self.agent_id,
                )
                .await;
                Err(error)
            }
        }
    }
}

#[async_trait::async_trait]
impl BgTaskOwner for BgSupervisor {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        invocation.validate()?;
        let caller_context = self.authorize_caller(caller_scope)?;
        let origin = invocation.origin()?;
        self.exact_presentation(&origin, &invocation.presentation)?;
        if caller_scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if let Some(explicit) = &invocation.options.id {
            let id = BgTaskId::new(explicit.clone());
            id.validate()?;
            let key = (self.agent_id.clone(), id.clone());
            let state = lock_or_recover(&self.book.state);
            if state.tasks.contains_key(&key) || state.pending.contains_key(&key) {
                return Err(task_error(format!(
                    "background task id '{}' already exists in this agent context",
                    id.as_str()
                )));
            }
        }
        let scope = caller_scope.fork_supervised(&self.handle.scope)?;
        let registry = crate::settlement::install_task_supervision(
            &scope,
            Some(Arc::clone(&self.handle.tool_presentations)),
            Some(Arc::clone(&self.book)),
        )?;
        let participant = self
            .runtime
            .acquire_worker_lease_participant(&self.handle)?;
        if caller_scope.cancellation().is_cancelled() {
            drop(participant);
            return Err(CoreError::Cancelled);
        }
        let private_grant = match crate::private_results::install_supervised_grant(
            &scope,
            Arc::clone(participant.lease()),
            &caller_context,
            &origin.execution_id,
        ) {
            Ok(grant) => grant,
            Err(error) => {
                drop(participant);
                return Err(error);
            }
        };
        let settlement = crate::settlement::enroll_pending_admission_for_scope(
            caller_scope,
            &scope,
            &self.agent_id,
            Arc::clone(&registry),
        )?;
        let mut settlement_guard = PendingSettlementGuard::new(settlement.clone());
        let started_at_ms = now_ms();
        let started = Instant::now();
        let task_id = {
            let mut state = lock_or_recover(&self.book.state);
            if caller_scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let task_id = match &invocation.options.id {
                Some(explicit) => {
                    let id = BgTaskId::new(explicit.clone());
                    id.validate()?;
                    let key = (self.agent_id.clone(), id.clone());
                    if state.tasks.contains_key(&key) || state.pending.contains_key(&key) {
                        return Err(task_error(format!(
                            "background task id '{}' already exists in this agent context",
                            id.as_str()
                        )));
                    }
                    id
                }
                None => next_generated_id(
                    &mut state,
                    &self.agent_id,
                    &invocation.request.name,
                )?,
            };
            scope.set_local(&keys::BGTASK_CURRENT_TASK, task_id.clone());
            note_counter(
                &mut state.counters,
                &self.agent_id,
                &invocation.request.name,
                &task_id,
            );
            state.pending.insert(
                (self.agent_id.clone(), task_id.clone()),
                PendingEntry {
                    origin: origin.clone(),
                    description: invocation.options.description.clone(),
                    policy: invocation.options.policy,
                    scope_id: scope.id(),
                    caller_scope: caller_scope.clone(),
                    private_grant,
                    participant,
                    registry,
                    settlement,
                    started_at_ms,
                    started,
                },
            );
            task_id
        };
        settlement_guard.disarm();
        Ok(BgTaskAdmission::new(task_id, origin, scope))
    }

    fn abandon_pending(&self, admission: &BgTaskAdmission) {
        if admission.origin.agent_id != self.agent_id {
            return;
        }
        let key = (self.agent_id.clone(), admission.task_id.clone());
        let removed = {
            let mut state = lock_or_recover(&self.book.state);
            match state.pending.get(&key) {
                Some(pending)
                    if pending.origin == admission.origin
                        && pending.scope_id == admission.scope.id() =>
                {
                    state.pending.remove(&key)
                }
                _ => None,
            }
        };
        if let Some(pending) = removed {
            let settlement = pending.settlement.clone();
            if let Some(settlement) = &settlement {
                settlement.abandon();
            }
            if settlement.is_none() {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let scope = admission.scope.clone();
                    let root = self.runtime.root.clone();
                    let registry = Arc::clone(&pending.registry);
                    let _ = handle.spawn(async move {
                        let _ = registry.settle_scope_tree(&scope, &root).await;
                    });
                }
            }
            // Dropping the pending entry releases the session-lease participant outside the book
            // lock after the caller settlement registry owns the abandoned private registry.
            drop(pending);
        }
    }

    fn transfer(
        &self,
        admission: BgTaskAdmission,
        invocation: BgTaskInvocation,
        work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        invocation.validate()?;
        let origin = invocation.origin()?;
        if origin != admission.origin {
            return Err(task_error(
                "background transfer invocation does not match its admission origin",
            ));
        }
        let owner = self.exact_presentation(&origin, &invocation.presentation)?;
        let runtime_handle = tokio::runtime::Handle::try_current().map_err(|_| {
            task_error("background task transfer requires an active async runtime")
        })?;
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: admission.task_id.clone(),
            description: invocation.options.description.clone(),
            policy: invocation.options.policy,
            origin: admission.origin.clone(),
        };
        ack.validate()?;
        let transfer_reason = ApprovalWaitTracker::from_scope(&admission.scope)
            .and_then(|tracker| tracker.transfer_reason());
        let key = (self.agent_id.clone(), admission.task_id.clone());
        let (pending, registry, ack) = {
            let mut state = lock_or_recover(&self.book.state);
            let matches = state.pending.get(&key).is_some_and(|pending| {
                pending.origin == admission.origin
                    && pending.scope_id == admission.scope.id()
                    && pending.description == invocation.options.description
                    && pending.policy == invocation.options.policy
            });
            if !matches {
                return Err(task_error(format!(
                    "background task '{}' has no matching pending admission",
                    admission.task_id.as_str()
                )));
            }
            if state.pending.get(&key).is_some_and(|pending| {
                pending.caller_scope.cancellation().is_cancelled()
            }) {
                return Err(CoreError::Cancelled);
            }
            if state.tasks.contains_key(&key) {
                return Err(task_error(format!(
                    "background task id '{}' already exists in this agent context",
                    admission.task_id.as_str()
                )));
            }
            if state.acks.contains_key(&origin.execution_id) {
                return Err(task_error(format!(
                    "background execution '{}' already has an acknowledgement",
                    origin.execution_id
                )));
            }
            let pending = state
                .pending
                .get(&key)
                .expect("validated pending background admission must remain present");
            let claimed_registry = match &pending.settlement {
                Some(settlement) => match settlement.claim_transfer() {
                    Some(registry) => registry,
                    None => return Err(CoreError::Cancelled),
                },
                None => Arc::clone(&pending.registry),
            };
            if !owner.mark_backgrounded() {
                let scope = admission.scope.clone();
                let root = self.runtime.root.clone();
                let _ = runtime_handle.spawn(async move {
                    let _ = claimed_registry.settle_scope_tree(&scope, &root).await;
                });
                return Err(task_error(format!(
                    "background presentation for execution '{}' is no longer open",
                    origin.execution_id
                )));
            }
            let pending = state
                .pending
                .remove(&key)
                .expect("validated pending background admission must remain present");
            state.tasks.insert(
                key,
                TaskEntry {
                    agent_id: self.agent_id.clone(),
                    task_id: admission.task_id.clone(),
                    description: ack.description.clone(),
                    policy: ack.policy,
                    origin: ack.origin.clone(),
                    status: BgTaskStatus::Running,
                    started_at_ms: pending.started_at_ms,
                    finished_at_ms: None,
                    result: None,
                    consumed: false,
                    live: true,
                    scope: Some(admission.scope.clone()),
                    scope_id: Some(admission.scope.id()),
                    trusted_handle: Some(owner.handle()),
                },
            );
            state
                .acks
                .insert(origin.execution_id.clone(), ack.clone());
            if let Some(reason) = transfer_reason {
                state
                    .ack_reasons
                    .insert(origin.execution_id.clone(), reason);
            }
            (pending, claimed_registry, ack)
        };
        rcode_protocol::own_bgtask_wait_receipts(&admission.scope, &admission.origin.execution_id);
        self.book.notify_changed();
        let PendingEntry {
            participant,
            private_grant,
            started,
            ..
        } = pending;
        let run = BackgroundRun {
            runtime: Arc::clone(&self.runtime),
            handle: Arc::clone(&self.handle),
            book: Arc::clone(&self.book),
            agent_id: self.agent_id.clone(),
            task_id: ack.task_id.clone(),
            description: ack.description.clone(),
            policy: ack.policy,
            origin: ack.origin.clone(),
            request: invocation.request,
            presentation: invocation.presentation,
            provider: invocation.provider,
            scope: admission.scope,
            registry,
            private_grant,
            participant,
            started,
            wake_delay_ms: invocation.delays.wake_delay_ms,
            work,
        };
        let _task = runtime_handle.spawn(execute_transferred(run));
        Ok(ack)
    }

    async fn state(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStatus>> {
        self.authorize_caller(caller_scope)?;
        task_id.validate()?;
        let state = lock_or_recover(&self.book.state);
        Ok(state
            .tasks
            .get(&(self.agent_id.clone(), task_id.clone()))
            .map(|entry| entry.status))
    }

    async fn list(&self, caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>> {
        self.list_tasks(caller_scope, &self.agent_id, false)
            .await
    }

    async fn list_for(
        &self,
        caller_scope: &Scope,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<Vec<BgTaskSummary>> {
        let target = agent_id.unwrap_or(&self.agent_id);
        self.list_tasks(caller_scope, target, agent_id.is_some())
            .await
    }

    async fn get(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        self.get_task(caller_scope, task_id, &self.agent_id, true, false)
            .await
    }

    async fn get_for(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        let target = agent_id.unwrap_or(&self.agent_id);
        self.get_task(
            caller_scope,
            task_id,
            target,
            target == &self.agent_id,
            agent_id.is_some(),
        )
        .await
    }

    async fn stop(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStopOutcome>> {
        self.authorize_caller(caller_scope)?;
        task_id.validate()?;
        let (snapshot, cancellation_requested, scope) = {
            let mut state = lock_or_recover(&self.book.state);
            let Some(entry) = state.tasks.get_mut(&(self.agent_id.clone(), task_id.clone()))
            else {
                return Ok(None);
            };
            let snapshot = entry.snapshot();
            if entry.status.is_terminal() {
                (snapshot, false, None)
            } else {
                let scope = entry.scope.clone();
                let requested = scope.is_some();
                (snapshot, requested, scope)
            }
        };
        if let Some(scope) = scope {
            // Cancel outside the book lock; the completion lane observes it and becomes terminal.
            scope.cancel();
        }
        if snapshot.status.is_terminal() && snapshot.result.is_some() {
            self.consume_snapshots(std::slice::from_ref(&snapshot));
        }
        Ok(Some(BgTaskStopOutcome {
            snapshot,
            cancellation_requested,
        }))
    }

    async fn wait(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
    ) -> CoreResult<BgTaskWaitOutcome> {
        self.wait_tasks(caller_scope, request, &self.agent_id, false)
            .await
    }

    async fn wait_for(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<BgTaskWaitOutcome> {
        let target = agent_id.unwrap_or(&self.agent_id);
        self.wait_tasks(caller_scope, request, target, agent_id.is_some())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{root_agent_id, SessionInjections, SessionQuota, WorkerActivity};
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        take_bgtask_wait_receipt, AgentContextState, AgentMailbox, BgTaskDelays, BgTaskMode,
        BgTaskOptions, ChildConversation, ContextMode, SessionId, SessionMeta, SessionStore,
        ToolDefinition, ToolPresentation, TurnId,
    };
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::oneshot;

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct StubTool;

    #[async_trait::async_trait]
    impl Tool for StubTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "mock".to_string(),
                description: "mock".to_string(),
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
            Ok("stub".to_string())
        }

        fn display_id(&self) -> Option<&str> {
            Some("stub-display")
        }
    }

    struct TestEnv {
        runtime: Arc<RuntimeCore>,
        handle: Arc<SessionHandle>,
        session_id: SessionId,
        agent_id: AgentId,
        turn_id: TurnId,
        lease: Arc<dyn SessionLease>,
    }

    fn test_runtime() -> Arc<RuntimeCore> {
        let root = Scope::new_root(ConfigDocument::new());
        let bindings = crate::config_bindings::register(&root).expect("test bindings");
        let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
        runtime.register(&root).expect("register test runtime");
        runtime
            .activate_config(&root.config())
            .expect("activate test runtime");
        runtime
    }

    async fn test_env(name: &str) -> TestEnv {
        let runtime = test_runtime();
        let session_id = SessionId::new(name);
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: std::collections::BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create test session");
        let scope = runtime.root.fork();
        scope.set_local(&keys::SESSION_META, meta.clone());
        let agent_scope = scope.fork();
        let agent_id = root_agent_id(&session_id);
        let mailbox = Arc::new(AgentMailbox::new(8));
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
        let (queue, _queue_rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = Arc::new(SessionHandle {
            meta: Mutex::new(meta),
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            scope,
            agent_scope,
            root_mailbox: mailbox,
            store: Arc::clone(&store),
            quota: SessionQuota::new(4),
            queue,
            child_displays: crate::child_display::ChildDisplays::default(),
            tool_presentations: Arc::new(
                crate::tool_presentation::ToolPresentationLive::default(),
            ),
            background: Arc::new(TaskBook::default()),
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
        crate::settlement::install_root_state(
            &handle.agent_scope,
            Some(Arc::clone(&handle.tool_presentations)),
            Some(Arc::clone(&handle.background)),
        )
        .expect("install test caller settlement registry");
        let turn_id = TurnId::new("turn-1");
        let lease = handle
            .store
            .lease_session(&session_id)
            .await
            .expect("lease test session");
        runtime.prepare_worker_turn(&handle, &turn_id);
        runtime.set_worker_turn_lease(&handle, &turn_id, Some(Arc::clone(&lease)));
        TestEnv {
            runtime,
            handle,
            session_id,
            agent_id,
            turn_id,
            lease,
        }
    }

    fn query_scope(env: &TestEnv) -> Scope {
        env.handle.agent_scope.fork_pinned()
    }

    fn peer_scope_for(env: &TestEnv, peer_agent: &AgentId) -> Scope {
        let scope = env.handle.agent_scope.fork();
        scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: env.session_id.clone(),
                agent_id: peer_agent.clone(),
                parent_agent_id: Some(env.agent_id.clone()),
                depth: 1,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        scope
    }

    async fn register_child_agent(env: &TestEnv, child: &AgentId) {
        let registered = env
            .lease
            .register_child_conversation(&ChildConversation {
                child_agent_id: child.clone(),
                parent_agent_id: env.agent_id.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: Some(0),
                resumed_at: None,
            })
            .await
            .expect("register child conversation");
        assert!(registered, "child registration must be supported by the test store");
    }

    fn make_invocation_for(
        env: &TestEnv,
        agent_id: &AgentId,
        execution_id: &str,
        call_id: &str,
        task_id: Option<&str>,
    ) -> (BgTaskInvocation, ToolPresentationOwner) {
        let request = ToolCallRequest {
            id: call_id.to_string(),
            name: "mock".to_string(),
            arguments: serde_json::Map::new(),
        };
        let mut presentation = ToolPresentation::running(
            env.session_id.clone(),
            agent_id.clone(),
            env.turn_id.clone(),
            execution_id.to_string(),
            None,
            true,
            &request,
        );
        presentation.target = Some("mock target".to_string());
        let presentation_owner = ToolPresentationOwner::new(presentation);
        let invocation = BgTaskInvocation::new(
            request,
            BgTaskOptions {
                mode: BgTaskMode::Auto,
                policy: BgTaskPolicy::Always,
                id: task_id.map(str::to_string),
                description: format!("task {call_id}"),
            },
            BgTaskDelays::default(),
            presentation_owner.handle(),
            Arc::new(StubTool),
        );
        (invocation, presentation_owner)
    }

    fn make_invocation(
        env: &TestEnv,
        execution_id: &str,
        call_id: &str,
        task_id: Option<&str>,
    ) -> (BgTaskInvocation, ToolPresentationOwner) {
        make_invocation_for(
            env,
            &env.agent_id,
            execution_id,
            call_id,
            task_id,
        )
    }

    async fn await_status(
        owner: &Arc<dyn BgTaskOwner>,
        scope: &Scope,
        task_id: &BgTaskId,
        status: BgTaskStatus,
    ) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if owner.state(scope, task_id).await.expect("task state") == Some(status) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("task reaches expected status");
    }

    fn result_for(call_id: &str, name: &str, output: &str) -> ToolCallResult {
        ToolCallResult { call_id: call_id.to_string(),
        name: name.to_string(),
        output: output.to_string(),
        is_error: false, truncated: false, images: Vec::new(),  }
    }

    fn origin(session_id: &SessionId, agent_id: &AgentId, execution: &str, call: &str) -> BgTaskOrigin {
        BgTaskOrigin {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: TurnId::new("turn-seed"),
            execution_id: execution.to_string(),
            call_id: call.to_string(),
            tool_name: "shell".to_string(),
            is_root: true,
            parent_execution_id: None,
        }
    }

    fn request_for(origin: &BgTaskOrigin) -> ToolCallRequest {
        ToolCallRequest {
            id: origin.call_id.clone(),
            name: origin.tool_name.clone(),
            arguments: serde_json::Map::new(),
        }
    }

    fn report_for(
        origin: BgTaskOrigin,
        task_id: &str,
        status: BgTaskStatus,
        result: Option<ToolCallResult>,
    ) -> BgTaskReport {
        let request = request_for(&origin);
        let display_eligible = result.is_some() && status != BgTaskStatus::OutcomeUnknown;
        BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new(task_id),
            description: format!("seed {task_id}"),
            target: None,
            policy: BgTaskPolicy::Always,
            status,
            origin,
            request,
            result,
            provider_extra: None,
            display_eligible,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(10),
        }
    }

    fn ack_row(ack: &BgTaskAck, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::tool_result(&ack.tool_result(), timestamp_ms);
        ack.write_to_message(&mut message).expect("ack writes");
        message
    }

    fn report_row(report: &BgTaskReport, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::system("report", timestamp_ms);
        report.write_to_message(&mut message).expect("report writes");
        message
    }

    fn stored_reports(history: &[DialogMessage]) -> Vec<BgTaskReport> {
        history
            .iter()
            .filter_map(|message| message.bg_task_report())
            .collect()
    }

    #[test]
    fn seed_is_idempotent_per_agent_and_preserves_live_entries() {
        let book = TaskBook::default();
        let session_id = SessionId::new("seed-session");
        let agent_a = AgentId::new("agent-a");
        let agent_b = AgentId::new("agent-b");
        let origin_a = origin(&session_id, &agent_a, "exec-a", "call-a");
        let ack_a = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("shell-1"),
            description: "first".to_string(),
            policy: BgTaskPolicy::Always,
            origin: origin_a.clone(),
        };
        let report_a = report_for(
            origin_a.clone(),
            "shell-1",
            BgTaskStatus::Succeeded,
            Some(ToolCallResult { call_id: "call-a".to_string(),
            name: "shell".to_string(),
            output: "a done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
        );
        let origin_b = origin(&session_id, &agent_a, "exec-b", "call-b");
        let ack_b = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("shell-2"),
            description: "second".to_string(),
            policy: BgTaskPolicy::OnFailure,
            origin: origin_b.clone(),
        };
        let origin_c = origin(&session_id, &agent_a, "exec-c", "call-c");
        let report_c = report_for(
            origin_c,
            "shell-3",
            BgTaskStatus::Failed,
            None,
        );
        let live_origin = origin(&session_id, &agent_a, "exec-live", "call-live");
        let live_ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("shell-9"),
            description: "live".to_string(),
            policy: BgTaskPolicy::Never,
            origin: live_origin.clone(),
        };
        let live_report = report_for(
            live_origin.clone(),
            "shell-9",
            BgTaskStatus::Succeeded,
            Some(ToolCallResult { call_id: "call-live".to_string(),
            name: "shell".to_string(),
            output: "stale".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
        );
        {
            let mut state = lock_or_recover(&book.state);
            state.tasks.insert(
                (agent_a.clone(), BgTaskId::new("shell-9")),
                TaskEntry {
                    agent_id: agent_a.clone(),
                    task_id: BgTaskId::new("shell-9"),
                    description: "live".to_string(),
                    policy: BgTaskPolicy::Never,
                    origin: live_origin.clone(),
                    status: BgTaskStatus::Running,
                    started_at_ms: 10,
                    finished_at_ms: None,
                    result: None,
                    consumed: false,
                    live: true,
                    scope: None,
                    scope_id: None,
                    trusted_handle: None,
                },
            );
        }
        let history = vec![
            DialogMessage::user("input", 1),
            ack_row(&ack_a, 100),
            report_row(&report_a, 150),
            ack_row(&ack_b, 110),
            report_row(&report_c, 250),
            ack_row(&live_ack, 120),
            report_row(&live_report, 170),
        ];
        book.seed(&agent_a, &history);
        book.seed(&agent_a, &history);

        let origin_b_agent = origin(&session_id, &agent_b, "exec-b", "call-b");
        let ack_b_agent = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("shell-1"),
            description: "other agent".to_string(),
            policy: BgTaskPolicy::Always,
            origin: origin_b_agent.clone(),
        };
        let report_b_agent = report_for(
            origin_b_agent.clone(),
            "shell-1",
            BgTaskStatus::Succeeded,
            Some(ToolCallResult { call_id: "call-b".to_string(),
            name: "shell".to_string(),
            output: "b done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
        );
        let history_b = vec![
            ack_row(&ack_b_agent, 200),
            report_row(&report_b_agent, 260),
        ];
        book.seed(&agent_b, &history_b);

        let state = lock_or_recover(&book.state);
        let a = state
            .tasks
            .get(&(agent_a.clone(), BgTaskId::new("shell-1")))
            .expect("agent a task");
        assert_eq!(a.status, BgTaskStatus::Succeeded);
        assert_eq!(a.started_at_ms, 100);
        assert_eq!(a.finished_at_ms, Some(150));
        assert_eq!(a.result.as_ref().map(|result| result.output.as_str()), Some("a done"));
        assert!(!a.live);
        let b = state
            .tasks
            .get(&(agent_a.clone(), BgTaskId::new("shell-2")))
            .expect("ack-only task");
        assert_eq!(b.status, BgTaskStatus::OutcomeUnknown);
        assert_eq!(b.result, None);
        assert_eq!(b.finished_at_ms, None);
        let c = state
            .tasks
            .get(&(agent_a.clone(), BgTaskId::new("shell-3")))
            .expect("report-only task");
        assert_eq!(c.status, BgTaskStatus::Failed);
        assert_eq!(c.started_at_ms, 240);
        assert_eq!(c.finished_at_ms, Some(250));
        let live = state
            .tasks
            .get(&(agent_a.clone(), BgTaskId::new("shell-9")))
            .expect("live task");
        assert_eq!(live.status, BgTaskStatus::Running);
        assert!(live.live);
        assert_eq!(live.result, None);
        let other = state
            .tasks
            .get(&(agent_b.clone(), BgTaskId::new("shell-1")))
            .expect("agent b task");
        assert_eq!(other.result.as_ref().map(|result| result.output.as_str()), Some("b done"));
        drop(state);
        let mut state = lock_or_recover(&book.state);
        let next = next_generated_id(&mut state, &agent_a, "shell").expect("next generated");
        assert_eq!(next, BgTaskId::new("shell-10"));
    }

    #[test]
    fn report_building_preserves_accepted_extra_without_leaking_unknown_outcomes() {
        let session_id = SessionId::new("report-session");
        let agent_id = AgentId::new("agent-report");
        let turn_id = TurnId::new("turn-report");
        let request = ToolCallRequest {
            id: "call-1".to_string(),
            name: "mock".to_string(),
            arguments: serde_json::Map::new(),
        };
        let mut presentation = ToolPresentation::running(
            session_id.clone(),
            agent_id.clone(),
            turn_id.clone(),
            "exec-1".to_string(),
            None,
            true,
            &request,
        );
        presentation.target = Some("mock target".to_string());
        let handle = ToolPresentationOwner::new(presentation).handle();
        let mut extra = serde_json::Map::new();
        extra.insert("rows".to_string(), serde_json::json!([1, 2]));
        handle.submit_extra(extra.clone()).expect("extra accepted");
        let provider: Arc<dyn Tool> = Arc::new(StubTool);
        let origin = BgTaskOrigin {
            session_id,
            agent_id,
            turn_id,
            execution_id: "exec-1".to_string(),
            call_id: "call-1".to_string(),
            tool_name: "mock".to_string(),
            is_root: true,
            parent_execution_id: None,
        };
        let result = result_for("call-1", "mock", "ok");
        let success = build_report(
            BgTaskId::new("job-1"),
            "job".to_string(),
            BgTaskPolicy::Always,
            origin.clone(),
            request.clone(),
            BgTaskStatus::Succeeded,
            Some(result.clone()),
            &handle,
            &provider,
            Some(4),
        );
        assert!(success.validate().is_ok());
        assert_eq!(success.target.as_deref(), Some("mock target"));
        assert!(success.display_eligible);
        assert_eq!(success.display_id.as_deref(), Some("stub-display"));
        assert_eq!(success.provider_extra, Some(extra.clone()));
        assert_eq!(success.result.as_ref().map(|r| r.output.as_str()), Some("ok"));

        let cancelled = build_report(
            BgTaskId::new("job-2"),
            "job".to_string(),
            BgTaskPolicy::OnFailure,
            origin.clone(),
            request.clone(),
            BgTaskStatus::Cancelled,
            None,
            &handle,
            &provider,
            Some(2),
        );
        assert!(cancelled.validate().is_ok());
        assert_eq!(cancelled.target.as_deref(), Some("mock target"));
        assert!(!cancelled.display_eligible);
        assert_eq!(cancelled.display_id, None);
        assert_eq!(cancelled.provider_extra, None);

        let unknown = build_report(
            BgTaskId::new("job-3"),
            "job".to_string(),
            BgTaskPolicy::Never,
            origin.clone(),
            request.clone(),
            BgTaskStatus::OutcomeUnknown,
            Some(result),
            &handle,
            &provider,
            Some(1),
        );
        assert!(unknown.validate().is_ok());
        assert_eq!(unknown.target.as_deref(), Some("mock target"));
        assert_eq!(unknown.result, None);
        assert!(!unknown.display_eligible);
        assert_eq!(unknown.display_id, None);
        assert_eq!(unknown.provider_extra, None);

        handle.discard_extra();
        let revoked = build_report(
            BgTaskId::new("job-4"),
            "job".to_string(),
            BgTaskPolicy::Always,
            origin,
            request,
            BgTaskStatus::Failed,
            Some(result_for("call-1", "mock", "executor timeout")),
            &handle,
            &provider,
            Some(3),
        );
        assert!(revoked.validate().is_ok());
        assert!(!revoked.display_eligible);
        assert_eq!(revoked.display_id, None);
        assert_eq!(revoked.provider_extra, None);
        assert!(revoked.result.is_some());
    }

    #[tokio::test]
    async fn bg_wait_transfer_captures_tracker_reason_into_transient_ack_book() {
        let env = test_env("bg-wait-transfer-reason").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-reason", "call-reason", Some("job-reason"));
        let execution_id = invocation
            .origin()
            .expect("origin")
            .execution_id
            .clone();
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let caller_scope = query_scope(&env);
        let admission = owner
            .admit(&caller_scope, &invocation)
            .expect("admit background task");
        let tracker = rcode_protocol::ApprovalWaitTracker::new();
        admission
            .scope
            .set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        tracker.set_transfer_reason(BgTaskTransferReason::AutoApprovalPending);

        let work = BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>()));
        let ack = owner
            .transfer(admission, invocation, work)
            .expect("transfer background work");
        assert_eq!(ack.origin.execution_id, execution_id);
        assert_eq!(
            env.handle.background.ack(&execution_id),
            Some(ack)
        );
        assert_eq!(
            env.handle.background.ack_reason(&execution_id),
            Some(BgTaskTransferReason::AutoApprovalPending)
        );
    }

    #[tokio::test]
    async fn transfer_moves_work_marks_ack_and_persists_report_after_settlement() {
        let env = test_env("background-transfer").await;
        let (invocation, presentation_owner) = make_invocation(&env, "exec-one", "call-one", Some("job-1"));
        let origin = invocation.origin().expect("origin");
        let execution_id = origin.execution_id.clone();
        let invocation_handle = invocation.presentation.clone();
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner.clone()],
        );
        let caller_scope = query_scope(&env);
        let admission = owner
            .admit(&caller_scope, &invocation)
            .expect("admit background task");
        assert_eq!(admission.task_id, BgTaskId::new("job-1"));
        assert_ne!(admission.scope.id(), caller_scope.id());
        assert_eq!(
            admission
                .scope
                .get_local(&keys::BGTASK_CURRENT_TASK)
                .expect("current task state"),
            Some(BgTaskId::new("job-1"))
        );
        let pending_scope = query_scope(&env);
        assert!(owner.get(&pending_scope, &admission.task_id).await.expect("get pending").is_none());
        assert!(owner.list(&pending_scope).await.expect("list pending").is_empty());
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            2,
            "admission retains one shared lease participant"
        );

        let polled = Arc::new(AtomicBool::new(false));
        let polled_work = Arc::clone(&polled);
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let call_id = origin.call_id.clone();
        let tool_name = origin.tool_name.clone();
        let work = BgTaskWork::Future(Box::pin(async move {
            polled_work.store(true, Ordering::SeqCst);
            let _ = started_tx.send(());
            let _ = release_rx.await;
            let mut extra = serde_json::Map::new();
            extra.insert("rows".to_string(), serde_json::json!([1, 2]));
            invocation_handle
                .submit_extra(extra)
                .expect("provider extra accepted while running");
            invocation_handle.mark_hook_rewritten();
            result_for(&call_id, &tool_name, "finished")
        }));
        assert!(!polled.load(Ordering::SeqCst));
        let ack = owner
            .transfer(admission.clone(), invocation.clone(), work)
            .expect("transfer background work");
        assert_eq!(ack.task_id, BgTaskId::new("job-1"));
        assert_eq!(
            env.handle.background.ack(&execution_id),
            Some(ack.clone())
        );
        assert!(presentation_owner.is_backgrounded());
        caller_scope.cancel();
        assert!(
            !admission.scope.cancellation().is_cancelled(),
            "turn cancellation must not cancel already-transferred supervision"
        );
        assert_eq!(
            owner
                .state(&pending_scope, &ack.task_id)
                .await
                .expect("state"),
            Some(BgTaskStatus::Running)
        );
        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .expect("work task started")
            .expect("started signal");
        assert!(polled.load(Ordering::SeqCst), "work runs inside spawned task");
        let caller_registry = caller_scope
            .service::<SettlementRegistry>()
            .expect("caller settlement registry");
        caller_registry
            .settle_all(&env.runtime.root)
            .await
            .expect("caller settlement skips the transferred admission");
        assert_eq!(
            owner
                .state(&pending_scope, &ack.task_id)
                .await
                .expect("state after caller settle"),
            Some(BgTaskStatus::Running)
        );

        // A live task is not overwritten by stale durable history for the same task ID.
        let stale_ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-1"),
            description: "stale".to_string(),
            policy: BgTaskPolicy::Never,
            origin: origin.clone(),
        };
        let stale_report = report_for(
            origin.clone(),
            "job-1",
            BgTaskStatus::Succeeded,
            Some(result_for("call-one", "mock", "stale")),
        );
        env.handle.background.seed(
            &env.agent_id,
            &[ack_row(&stale_ack, 1), report_row(&stale_report, 2)],
        );
        assert_eq!(
            owner
                .state(&pending_scope, &ack.task_id)
                .await
                .expect("live state"),
            Some(BgTaskStatus::Running)
        );
        assert_eq!(
            env.handle
                .background
                .authorize_transferred_presentation(
                    &admission.scope,
                    &env.agent_id,
                    &presentation_owner.handle(),
                ),
            Some(ack.clone())
        );
        assert_eq!(
            env.handle
                .background
                .authorize_transferred_presentation(
                    &admission.scope.fork(),
                    &env.agent_id,
                    &presentation_owner.handle(),
                ),
            Some(ack.clone())
        );
        assert!(env
            .handle
            .background
            .authorize_transferred_presentation(
                &pending_scope,
                &env.agent_id,
                &presentation_owner.handle(),
            )
            .is_none());
        let (other_invocation, _other_presentation) =
            make_invocation(&env, "exec-unrelated", "call-unrelated", None);
        assert!(env
            .handle
            .background
            .authorize_transferred_presentation(
                &admission.scope,
                &env.agent_id,
                &other_invocation.presentation,
            )
            .is_none());
        assert!(presentation_owner
            .finish(ToolPresentationStatus::Backgrounded, None)
            .is_some());
        assert_eq!(
            env.handle
                .background
                .authorize_transferred_presentation(
                    &admission.scope,
                    &env.agent_id,
                    &presentation_owner.handle(),
                ),
            Some(ack.clone())
        );

        let _ = release_tx.send(());
        let wait = BgTaskWaitRequest {
            ids: Some(vec![ack.task_id.clone()]),
            groups: None,
            mode: BgTaskWaitMode::Any,
            timeout_ms: Some(2_000),
        };
        let outcome = owner
            .wait(&pending_scope, wait)
            .await
            .expect("wait for completion");
        assert!(outcome.matched);
        assert!(!outcome.timed_out);
        assert_eq!(outcome.tasks.len(), 1);
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Succeeded);
        assert_eq!(
            outcome.tasks[0].result.as_ref().map(|result| result.output.as_str()),
            Some("finished")
        );
        let receipt = take_bgtask_wait_receipt(&pending_scope).expect("wait receipt");
        assert!(!env
            .handle
            .background
            .result_consumed(&env.agent_id, &ack.task_id));
        receipt.accept();
        receipt.commit();
        assert!(env
            .handle
            .background
            .result_consumed(&env.agent_id, &ack.task_id));
        assert!(env
            .handle
            .background
            .authorize_transferred_presentation(
                &admission.scope,
                &env.agent_id,
                &presentation_owner.handle(),
            )
            .is_none());
        assert!(
            stored_reports(&env.lease.load_messages(&env.agent_id).await.expect("history")).is_empty(),
            "terminal state must be visible before any report write"
        );

        env.handle.background.persistence.settled(&ack);
        let report = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let history = env
                    .lease
                    .load_messages(&env.agent_id)
                    .await
                    .expect("history");
                let reports = stored_reports(&history);
                if let Some(report) = reports.into_iter().next() {
                    break report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("report appended after settlement");
        assert_eq!(report.task_id, BgTaskId::new("job-1"));
        assert_eq!(report.status, BgTaskStatus::Succeeded);
        assert!(report.display_eligible);
        assert!(report.hook_rewritten);
        assert_eq!(report.target.as_deref(), Some("mock target"));
        assert_eq!(report.display_id.as_deref(), Some("stub-display"));
        assert_eq!(
            report
                .provider_extra
                .as_ref()
                .and_then(|extra| extra.get("rows")),
            Some(&serde_json::json!([1, 2]))
        );
        assert_eq!(
            report
                .result
                .as_ref()
                .map(|result| result.output.as_str()),
            Some("finished")
        );
        assert!(presentation_owner.handle().accepted_extra().is_some());
        assert!(presentation_owner.is_backgrounded());
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if lock_or_recover(&env.handle.activity).lease_participants == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("completion releases its shared lease participant");
        env.handle.scope.cancel();
        assert!(admission.scope.cancellation().is_cancelled());
    }

    #[tokio::test]
    async fn duplicate_ids_ownership_and_pending_abandonment_are_isolated_per_agent() {
        let env = test_env("background-duplicates").await;
        let (inv_a, pres_a) = make_invocation(&env, "exec-a", "call-a", Some("job"));
        let (inv_b, pres_b) = make_invocation(&env, "exec-b", "call-b", Some("job"));
        let owner_a = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres_a.clone(), pres_b.clone()],
        );
        let scope_a = query_scope(&env);
        let first = owner_a
            .admit(&scope_a, &inv_a)
            .expect("first explicit admission");
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            2
        );
        let error = owner_a
            .admit(&scope_a, &inv_b)
            .err()
            .expect("pending duplicate must be rejected");
        assert!(error.to_string().contains("already exists"));
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            2,
            "rejected duplicate must not retain another participant"
        );
        owner_a.abandon_pending(&first);
        owner_a.abandon_pending(&first);
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            1
        );
        let second = owner_a
            .admit(&scope_a, &inv_b)
            .expect("abandoned id is reusable");
        assert_eq!(second.task_id, BgTaskId::new("job"));
        owner_a.abandon_pending(&second);
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 1);

        let (inv_gen_a, pres_gen_a) = make_invocation(&env, "exec-gen-a", "call-gen-a", None);
        let (inv_gen_b, pres_gen_b) = make_invocation(&env, "exec-gen-b", "call-gen-b", None);
        let owner_gen = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres_gen_a.clone(), pres_gen_b.clone()],
        );
        let gen_a = owner_gen.admit(&scope_a, &inv_gen_a).expect("generated a");
        owner_gen.abandon_pending(&gen_a);
        let gen_b = owner_gen.admit(&scope_a, &inv_gen_b).expect("generated b");
        assert_eq!(gen_b.task_id, BgTaskId::new("mock-2"));
        owner_gen.abandon_pending(&gen_b);

        let cancelled_scope = query_scope(&env);
        cancelled_scope.cancel();
        let cancelled = owner_gen
            .admit(&cancelled_scope, &inv_gen_a)
            .err()
            .expect("cancelled caller cannot admit");
        assert!(matches!(cancelled, CoreError::Cancelled));
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 1);

        // Ownership: same session task book, different agent context.
        let other_agent = AgentId::new("other-agent");
        let other_scope = env.handle.agent_scope.fork();
        other_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: env.session_id.clone(),
                agent_id: other_agent.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        let origin_other = origin(&env.session_id, &other_agent, "exec-other", "call-other");
        let request_other = request_for(&origin_other);
        let presentation_other = ToolPresentation::running(
            env.session_id.clone(),
            other_agent.clone(),
            env.turn_id.clone(),
            "exec-other".to_string(),
            None,
            true,
            &request_other,
        );
        let presentation_owner_other = ToolPresentationOwner::new(presentation_other);
        let invocation_other = BgTaskInvocation::new(
            request_other,
            BgTaskOptions {
                mode: BgTaskMode::Auto,
                policy: BgTaskPolicy::Always,
                id: Some("job".to_string()),
                description: "other".to_string(),
            },
            BgTaskDelays::default(),
            presentation_owner_other.handle(),
            Arc::new(StubTool),
        );
        let owner_other = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            other_agent.clone(),
            vec![presentation_owner_other.clone()],
        );
        let other_admission = owner_other
            .admit(&other_scope, &invocation_other)
            .expect("same id is separate in another agent context");
        assert_eq!(other_admission.task_id, BgTaskId::new("job"));
        owner_other
            .transfer(
                other_admission,
                invocation_other.clone(),
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            )
            .expect("transfer other agent task");
        assert!(owner_a
            .get(&scope_a, &BgTaskId::new("job"))
            .await
            .expect("owner a get")
            .is_none());
        assert!(owner_a
            .list(&scope_a)
            .await
            .expect("owner a list")
            .is_empty());
        assert!(owner_a
            .wait(
                &scope_a,
                BgTaskWaitRequest {
                    ids: None,
                    groups: Some(vec![vec![BgTaskId::new("job")]]),
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(0),
                },
            )
            .await
            .is_err());
        assert!(owner_a
            .get(&other_scope, &BgTaskId::new("job"))
            .await
            .is_err());
        assert!(owner_other
            .get(&other_scope, &BgTaskId::new("job"))
            .await
            .expect("owner other get")
            .is_some());
        let foreign = owner_a
            .admit(&scope_a, &invocation_other)
            .err()
            .expect("invocation origin must match the owner agent context");
        assert!(foreign.to_string().contains("origin"));
    }

    #[tokio::test]
    async fn transfer_rejects_mismatch_and_double_transfer() {
        let env = test_env("background-transfer-errors").await;
        let (inv, pres) = make_invocation(&env, "exec-x", "call-x", Some("job-x"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres.clone()],
        );
        let scope = query_scope(&env);
        let admission = owner.admit(&scope, &inv).expect("admit");
        let (other_inv, _other_pres) = make_invocation(&env, "exec-y", "call-y", Some("job-x"));
        let mismatch = owner
            .transfer(
                admission.clone(),
                other_inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            )
            .expect_err("origin mismatch must fail before visibility");
        assert!(mismatch.to_string().contains("admission origin"));
        assert!(owner.get(&scope, &admission.task_id).await.expect("get").is_none());
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            2,
            "failed transfer leaves the pending reservation"
        );
        let work = BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>()));
        let ack = owner
            .transfer(admission.clone(), inv.clone(), work)
            .expect("first transfer");
        let duplicate = owner
            .transfer(
                admission,
                inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            )
            .expect_err("second transfer must be rejected");
        assert!(duplicate.to_string().contains("no matching pending"));
        assert_eq!(env.handle.background.ack("exec-x"), Some(ack));
        assert!(pres.is_backgrounded());
    }

    #[tokio::test]
    async fn abandoned_pending_descendant_writes_drain_under_caller_settlement() {
        let env = test_env("background-pending-drain").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-outer", "call-outer", Some("job-outer"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner.clone()],
        );
        let scope = query_scope(&env);
        let admission = owner.admit(&scope, &invocation).expect("admit outer");
        let task_registry = admission
            .scope
            .service::<SettlementRegistry>()
            .expect("task settlement registry");
        let child_scope = admission.scope.fork();
        let child_call = ToolCallRequest {
            id: "child-call".to_string(),
            name: "mock".to_string(),
            arguments: serde_json::Map::new(),
        };
        let child_presentation = ToolPresentationOwner::new(ToolPresentation::running(
            env.session_id.clone(),
            env.agent_id.clone(),
            env.turn_id.clone(),
            "exec-child".to_string(),
            None,
            true,
            &child_call,
        ));
        let batch = task_registry
            .enroll(
                &child_scope,
                &env.agent_id,
                "child-batch".to_string(),
                vec![child_call.clone()],
                vec![child_presentation.clone()],
                Arc::clone(&env.lease),
                DialogMessage::assistant("working", vec![child_call], 10),
                None,
            )
            .expect("enroll descendant batch in pending task registry");
        drop(batch);
        assert!(env
            .lease
            .load_messages(&env.agent_id)
            .await
            .expect("history")
            .is_empty());

        owner.abandon_pending(&admission);
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 1);
        assert!(env
            .lease
            .load_messages(&env.agent_id)
            .await
            .expect("history")
            .is_empty());
        let caller_registry = scope
            .service::<SettlementRegistry>()
            .expect("caller settlement registry");
        tokio::time::timeout(
            Duration::from_secs(2),
            caller_registry.settle_agent(&env.agent_id, &env.runtime.root),
        )
        .await
        .expect("abandoned pending drain completes")
        .expect("settle agent drains abandoned pending admission");
        let history = env
            .lease
            .load_messages(&env.agent_id)
            .await
            .expect("history");
        assert!(history
            .iter()
            .any(|message| message.content.contains("was not dispatched")));
        assert_eq!(
            child_presentation.snapshot().status,
            ToolPresentationStatus::Failed
        );
    }

    #[tokio::test]
    async fn admit_rejects_forged_handle_and_caller_cancel_rejects_transfer() {
        let env = test_env("background-authority-boundary").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-auth", "call-auth", Some("job-auth"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner.clone()],
        );
        let scope = query_scope(&env);
        let forged = BgTaskInvocation::new(
            invocation.request.clone(),
            invocation.options.clone(),
            invocation.delays,
            ToolPresentationHandle::new(presentation_owner.handle().snapshot()),
            Arc::clone(&invocation.provider),
        );
        let error = owner
            .admit(&scope, &forged)
            .err()
            .expect("forged presentation handle must be rejected before polling");
        assert!(error.to_string().contains("presentation"));
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 1);
        assert!(owner.list(&scope).await.expect("list").is_empty());

        let admission = owner
            .admit(&scope, &invocation)
            .expect("exact owner handle admits");
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 2);
        scope.cancel();
        let polled = Arc::new(AtomicBool::new(false));
        let polled_work = Arc::clone(&polled);
        let work = BgTaskWork::Future(Box::pin(async move {
            polled_work.store(true, Ordering::SeqCst);
            result_for("call-auth", "mock", "never")
        }));
        let error = owner
            .transfer(admission.clone(), invocation, work)
            .err()
            .expect("caller cancellation before handoff must reject transfer");
        assert!(matches!(error, CoreError::Cancelled));
        assert!(!polled.load(Ordering::SeqCst));
        assert!(!presentation_owner.is_backgrounded());
        assert!(env.handle.background.ack("exec-auth").is_none());
        let check_scope = query_scope(&env);
        assert!(owner
            .get(&check_scope, &admission.task_id)
            .await
            .expect("get")
            .is_none());
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 2);
        owner.abandon_pending(&admission);
        assert_eq!(lock_or_recover(&env.handle.activity).lease_participants, 1);
    }

    #[tokio::test]
    async fn transfer_registers_ack_even_when_supervision_is_already_cancelled() {
        let env = test_env("background-cancelled-transfer").await;
        let (inv, pres) = make_invocation(&env, "exec-c", "call-c", Some("job-c"));
        let origin = inv.origin().expect("origin");
        let execution_id = origin.execution_id.clone();
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres.clone()],
        );
        let scope = query_scope(&env);
        let admission = owner.admit(&scope, &inv).expect("admit");
        admission.scope.cancel();
        let polled = Arc::new(AtomicBool::new(false));
        let polled_work = Arc::clone(&polled);
        let work = BgTaskWork::Future(Box::pin(async move {
            polled_work.store(true, Ordering::SeqCst);
            result_for("call-c", "mock", "never")
        }));
        let ack = owner
            .transfer(admission, inv, work)
            .expect("cancelled transfer still seals its acknowledgement");
        assert!(pres.is_backgrounded());
        assert_eq!(env.handle.background.ack(&execution_id), Some(ack.clone()));
        let check_scope = query_scope(&env);
        let outcome = owner
            .wait(
                &check_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait cancelled task");
        assert!(outcome.matched);
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Cancelled);
        assert_eq!(outcome.tasks[0].result, None);
        assert!(!polled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn wait_supports_any_all_timeout_snapshot_and_self_exclusion() {
        let env = test_env("background-wait").await;
        let (inv_one, pres_one) = make_invocation(&env, "exec-one", "call-one", Some("one"));
        let (inv_two, pres_two) = make_invocation(&env, "exec-two", "call-two", Some("two"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres_one.clone(), pres_two.clone()],
        );
        let scope = query_scope(&env);
        let empty = tokio::time::timeout(
            Duration::from_secs(1),
            owner.wait(&scope, BgTaskWaitRequest::default()),
        )
        .await
        .expect("empty wait returns immediately")
        .expect("empty wait");
        assert!(!empty.matched);
        assert!(!empty.timed_out);
        assert!(empty.tasks.is_empty());

        let admission_one = owner.admit(&scope, &inv_one).expect("admit one");
        let admission_two = owner.admit(&scope, &inv_two).expect("admit two");
        let two_scope = admission_two.scope.clone();
        let (release_one_tx, release_one_rx) = oneshot::channel();
        let work_one = BgTaskWork::Future(Box::pin(async move {
            let _ = release_one_rx.await;
            result_for("call-one", "mock", "one done")
        }));
        let ack_one = owner
            .transfer(admission_one, inv_one, work_one)
            .expect("transfer one");
        let (release_two_tx, release_two_rx) = oneshot::channel();
        let work_two = BgTaskWork::Future(Box::pin(async move {
            let _ = release_two_rx.await;
            result_for("call-two", "mock", "two done")
        }));
        let ack_two = owner
            .transfer(admission_two, inv_two, work_two)
            .expect("transfer two");

        let any_wait = owner.wait(
            &scope,
            BgTaskWaitRequest {
                ids: Some(vec![ack_one.task_id.clone(), ack_two.task_id.clone()]),
                groups: None,
                mode: BgTaskWaitMode::Any,
                timeout_ms: Some(2_000),
            },
        );
        let release_one = async {
            tokio::task::yield_now().await;
            let _ = release_one_tx.send(());
        };
        let (outcome, _) = tokio::join!(any_wait, release_one);
        let outcome = outcome.expect("any wait");
        assert!(outcome.matched);
        assert!(!outcome.timed_out);
        assert_eq!(outcome.tasks.len(), 2);
        assert_eq!(outcome.tasks[0].task_id, BgTaskId::new("one"));
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Succeeded);
        assert_eq!(outcome.tasks[1].task_id, BgTaskId::new("two"));
        assert_eq!(outcome.tasks[1].status, BgTaskStatus::Running);
        let receipt = take_bgtask_wait_receipt(&scope).expect("any wait receipt");
        assert!(!env
            .handle
            .background
            .result_consumed(&env.agent_id, &BgTaskId::new("one")));
        assert!(!env
            .handle
            .background
            .result_consumed(&env.agent_id, &BgTaskId::new("two")));
        receipt.accept();
        receipt.commit();
        assert!(env
            .handle
            .background
            .result_consumed(&env.agent_id, &BgTaskId::new("one")));
        assert!(!env
            .handle
            .background
            .result_consumed(&env.agent_id, &BgTaskId::new("two")));

        let timeout = owner
            .wait(
                &scope,
                BgTaskWaitRequest {
                    ids: None,
                    groups: None,
                    mode: BgTaskWaitMode::All,
                    timeout_ms: Some(0),
                },
            )
            .await
            .expect("timeout snapshot");
        assert!(!timeout.matched);
        assert!(timeout.timed_out);
        assert_eq!(timeout.tasks.len(), 2);
        assert_eq!(timeout.tasks[1].status, BgTaskStatus::Running);
        let timeout_receipt =
            take_bgtask_wait_receipt(&scope).expect("timeout snapshot receipt");
        timeout_receipt.accept();
        timeout_receipt.commit();

        let all_wait = owner.wait(
            &scope,
            BgTaskWaitRequest {
                ids: Some(vec![ack_one.task_id.clone(), ack_two.task_id.clone()]),
                groups: None,
                mode: BgTaskWaitMode::All,
                timeout_ms: Some(2_000),
            },
        );
        let release_two = async {
            tokio::task::yield_now().await;
            let _ = release_two_tx.send(());
        };
        let (all_outcome, _) = tokio::join!(all_wait, release_two);
        let all_outcome = all_outcome.expect("all wait");
        assert!(all_outcome.matched);
        assert!(!all_outcome.timed_out);
        assert!(all_outcome
            .tasks
            .iter()
            .all(|task| task.status == BgTaskStatus::Succeeded));
        let all_receipt = take_bgtask_wait_receipt(&scope).expect("all wait receipt");
        assert!(!env
            .handle
            .background
            .result_consumed(&env.agent_id, &BgTaskId::new("two")));
        all_receipt.accept();
        all_receipt.commit();
        assert!(env
            .handle
            .background
            .result_consumed(&env.agent_id, &BgTaskId::new("two")));

        let self_scope = two_scope.clone();
        let self_error = owner
            .wait(
                &self_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![BgTaskId::new("two")]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(0),
                },
            )
            .await
            .expect_err("self wait must be rejected");
        assert!(self_error.to_string().contains("current task"));
        assert!(take_bgtask_wait_receipt(&self_scope).is_none());
        let snapshot = owner
            .wait(
                &self_scope,
                BgTaskWaitRequest {
                    ids: None,
                    groups: None,
                    mode: BgTaskWaitMode::All,
                    timeout_ms: Some(0),
                },
            )
            .await
            .expect("snapshot excludes self");
        assert!(snapshot.matched);
        assert_eq!(snapshot.tasks.len(), 1);
        assert_eq!(snapshot.tasks[0].task_id, BgTaskId::new("one"));
        let snapshot_receipt =
            take_bgtask_wait_receipt(&self_scope).expect("self-exclusion snapshot receipt");
        snapshot_receipt.accept();
        snapshot_receipt.commit();

        // An inherited/foreign binding with the same ID but outside that task's admission scope
        // must not exclude an unrelated child task.
        let unrelated_scope = scope.fork();
        unrelated_scope.set_local(&keys::BGTASK_CURRENT_TASK, BgTaskId::new("two"));
        let unrelated_wait = owner
            .wait(
                &unrelated_scope,
                BgTaskWaitRequest {
                    ids: None,
                    groups: None,
                    mode: BgTaskWaitMode::All,
                    timeout_ms: Some(0),
                },
            )
            .await
            .expect("unrelated binding does not qualify as self");
        assert!(unrelated_wait.matched);
        assert_eq!(unrelated_wait.tasks.len(), 2);
        assert_eq!(unrelated_wait.tasks[1].task_id, BgTaskId::new("two"));
        assert_eq!(unrelated_wait.tasks[1].status, BgTaskStatus::Succeeded);
        let unrelated_receipt =
            take_bgtask_wait_receipt(&unrelated_scope).expect("unrelated wait receipt");
        unrelated_receipt.release();

        let anonymous_scope = env.handle.scope.fork();
        let anonymous_error = owner
            .list(&anonymous_scope)
            .await
            .expect_err("management requires an authenticated agent context scope");
        assert!(anonymous_error.to_string().contains("authenticated"));
        assert!(owner
            .state(&anonymous_scope, &BgTaskId::new("two"))
            .await
            .is_err());
        assert!(owner
            .get(&anonymous_scope, &BgTaskId::new("two"))
            .await
            .is_err());
        assert!(owner
            .stop(&anonymous_scope, &BgTaskId::new("two"))
            .await
            .is_err());
        assert!(owner
            .wait(&anonymous_scope, BgTaskWaitRequest::default())
            .await
            .is_err());
        let wrong_session_scope = env.handle.scope.fork();
        wrong_session_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: SessionId::new("foreign-session"),
                agent_id: env.agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        assert!(owner.list(&wrong_session_scope).await.is_err());

        let cancelled_scope = scope.fork();
        cancelled_scope.cancel();
        let cancelled = owner
            .wait(
                &cancelled_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![BgTaskId::new("one")]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: None,
                },
            )
            .await
            .expect_err("cancelled waiter returns cancellation");
        assert!(matches!(cancelled, CoreError::Cancelled));
    }

    #[tokio::test]
    async fn grouped_wait_respects_membership_and_receipts() {
        let env = test_env("background-grouped-wait").await;
        let (inv_a, pres_a) = make_invocation(&env, "exec-a", "call-a", Some("a"));
        let (inv_b, pres_b) = make_invocation(&env, "exec-b", "call-b", Some("b"));
        let (inv_c, pres_c) = make_invocation(&env, "exec-c", "call-c", Some("c"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres_a, pres_b, pres_c],
        );
        let scope = query_scope(&env);
        let mut releases = Vec::new();
        let mut ids = Vec::new();
        let mut self_scope = None;
        for (inv, call_id) in [(inv_a, "call-a"), (inv_b, "call-b"), (inv_c, "call-c")] {
            let admission = owner.admit(&scope, &inv).expect("admit");
            if self_scope.is_none() {
                self_scope = Some(admission.scope.clone());
            }
            let (tx, rx) = oneshot::channel();
            let work = BgTaskWork::Future(Box::pin(async move {
                let _ = rx.await;
                result_for(call_id, "mock", "done")
            }));
            ids.push(owner.transfer(admission, inv, work).expect("transfer").task_id);
            releases.push(Some(tx));
        }
        let groups = vec![vec![ids[0].clone(), ids[1].clone()], vec![ids[2].clone(), ids[0].clone()]];
        let request = |mode, timeout_ms| BgTaskWaitRequest {
            ids: None,
            groups: Some(groups.clone()),
            mode,
            timeout_ms: Some(timeout_ms),
        };
        let flat = |id: BgTaskId| BgTaskWaitRequest {
            ids: Some(vec![id]),
            groups: None,
            mode: BgTaskWaitMode::Any,
            timeout_ms: Some(2_000),
        };

        releases[0].take().unwrap().send(()).unwrap();
        assert!(owner.wait(&scope, flat(ids[0].clone())).await.unwrap().matched);
        take_bgtask_wait_receipt(&scope).unwrap().release();
        let partial = owner.wait(&scope, request(BgTaskWaitMode::Any, 0)).await.unwrap();
        assert!(!partial.matched && partial.timed_out);
        assert_eq!(partial.tasks.iter().map(|task| &task.task_id).collect::<Vec<_>>(),
            vec![&ids[0], &ids[1], &ids[2]]);
        assert!(!env.handle.background.result_consumed(&env.agent_id, &ids[0]));
        let receipt = take_bgtask_wait_receipt(&scope).expect("partial receipt");
        assert_eq!(
            receipt.report_execution_ids().to_vec(),
            vec!["bgtask-report:a@exec-a".to_string()],
            "only terminal result snapshots in returned order contribute report links"
        );
        receipt.accept();
        assert!(!env.handle.background.result_consumed(&env.agent_id, &ids[0]));
        receipt.commit();
        assert!(env.handle.background.result_consumed(&env.agent_id, &ids[0]));
        assert!(!env.handle.background.result_consumed(&env.agent_id, &ids[1]));
        assert!(!env.handle.background.result_consumed(&env.agent_id, &ids[2]));

        releases[2].take().unwrap().send(()).unwrap();
        let matched = owner.wait(&scope, request(BgTaskWaitMode::Any, 2_000)).await.unwrap();
        assert!(matched.matched && !matched.timed_out);
        assert_eq!(matched.tasks[1].status, BgTaskStatus::Running);
        take_bgtask_wait_receipt(&scope).unwrap().release();
        let incomplete = owner.wait(&scope, request(BgTaskWaitMode::All, 0)).await.unwrap();
        assert!(!incomplete.matched && incomplete.timed_out);
        take_bgtask_wait_receipt(&scope).unwrap().release();

        releases[1].take().unwrap().send(()).unwrap();
        let complete = owner.wait(&scope, request(BgTaskWaitMode::All, 2_000)).await.unwrap();
        assert!(complete.matched);
        assert!(complete.tasks.iter().all(|task| task.status.is_terminal()));
        take_bgtask_wait_receipt(&scope).unwrap().release();

        let unknown = BgTaskWaitRequest {
            ids: None,
            groups: Some(vec![vec![ids[0].clone(), BgTaskId::new("missing")]]),
            mode: BgTaskWaitMode::Any,
            timeout_ms: Some(0),
        };
        assert!(owner.wait(&scope, unknown).await.is_err());
        assert!(owner.wait(&self_scope.unwrap(), request(BgTaskWaitMode::Any, 0)).await.is_err());
    }

    #[tokio::test]
    async fn wait_receipt_defers_durable_consumption_until_accepted_commit() {
        let env = test_env("background-wait-receipt").await;
        let (inv, pres) =
            make_invocation(&env, "exec-wait-receipt", "call-wait-receipt", Some("job-wait-receipt"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres.clone()],
        );
        let scope = query_scope(&env);
        let admission = owner.admit(&scope, &inv).expect("admit");
        let (release_tx, release_rx) = oneshot::channel();
        let work = BgTaskWork::Future(Box::pin(async move {
            let _ = release_rx.await;
            result_for("call-wait-receipt", "mock", "wait done")
        }));
        let ack = owner.transfer(admission, inv, work).expect("transfer");
        let _ = release_tx.send(());
        let request = BgTaskWaitRequest {
            ids: Some(vec![ack.task_id.clone()]),
            groups: None,
            mode: BgTaskWaitMode::Any,
            timeout_ms: Some(2_000),
        };

        let wait_scope = scope.fork();
        let outcome = owner
            .wait(&wait_scope, request.clone())
            .await
            .expect("first wait");
        assert!(outcome.matched);
        let receipt = take_bgtask_wait_receipt(&wait_scope).expect("first wait receipt");
        assert_eq!(
            receipt.report_execution_ids().to_vec(),
            vec!["bgtask-report:job-wait-receipt@exec-wait-receipt".to_string()],
            "a terminal result snapshot links its independent report presentation identity"
        );
        assert!(!env
            .handle
            .background
            .result_consumed(&env.agent_id, &ack.task_id));
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&env.agent_id, &ack.task_id));
        drop(receipt);
        assert!(
            !env.handle.background.result_consumed(&env.agent_id, &ack.task_id),
            "dropped wait receipt must not durably consume the task"
        );
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&env.agent_id, &ack.task_id));

        let wait_scope = scope.fork();
        let outcome = owner
            .wait(&wait_scope, request.clone())
            .await
            .expect("release wait");
        assert!(outcome.matched);
        let receipt = take_bgtask_wait_receipt(&wait_scope).expect("release wait receipt");
        receipt.release();
        assert!(
            !env.handle.background.result_consumed(&env.agent_id, &ack.task_id),
            "released wait must not durably consume the task"
        );
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&env.agent_id, &ack.task_id));

        let wait_scope = scope.fork();
        let outcome = owner
            .wait(&wait_scope, request)
            .await
            .expect("accepted wait");
        assert!(outcome.matched);
        let receipt = take_bgtask_wait_receipt(&wait_scope).expect("accepted wait receipt");
        receipt.accept();
        assert!(
            !env.handle.background.result_consumed(&env.agent_id, &ack.task_id),
            "acceptance alone must not consume before durable settlement"
        );
        receipt.commit();
        assert!(env
            .handle
            .background
            .result_consumed(&env.agent_id, &ack.task_id));
        assert!(env
            .handle
            .background
            .persistence
            .wake_suppressed(&env.agent_id, &ack.task_id));
    }

    #[tokio::test]
    async fn transferred_wait_receipt_survives_batch_release_and_commits_once() {
        let env = test_env("background-wait-transfer-owner").await;
        let scope = query_scope(&env);
        rcode_protocol::install_bgtask_wait_receipts(&scope);
        let (inv, pres) = make_invocation(
            &env,
            "exec-wait-transfer-owner",
            "call-wait-transfer-owner",
            Some("job-wait-transfer-owner"),
        );
        let origin = inv.origin().expect("invocation origin");
        let snapshot = BgTaskSnapshot {
            task_id: BgTaskId::new("job-wait-transfer-owner"),
            description: inv.options.description.clone(),
            policy: inv.options.policy,
            status: BgTaskStatus::Succeeded,
            origin: origin.clone(),
            started_at_ms: 1,
            finished_at_ms: Some(2),
            result: Some(result_for(
                &origin.call_id,
                &origin.tool_name,
                "done",
            )),
        };
        let committed = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        let committed_in = Arc::clone(&committed);
        let released_in = Arc::clone(&released);
        let receipt = BgTaskWaitReceipt::for_snapshots(&[snapshot], move |value| {
            if value {
                committed_in.store(true, Ordering::SeqCst);
            } else {
                released_in.store(true, Ordering::SeqCst);
            }
        });
        let wait_scope = scope.fork();
        publish_bgtask_wait_receipt(&wait_scope, receipt);
        let receipt = take_bgtask_wait_receipt(&wait_scope).expect("wait receipt");
        rcode_protocol::register_bgtask_wait_receipt(
            &scope,
            &origin.execution_id,
            receipt,
        )
        .expect("register batch wait receipt");
        rcode_protocol::accept_bgtask_wait_receipt(&scope, &origin.execution_id);

        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres.clone()],
        );
        let admission = owner.admit(&scope, &inv).expect("admit");
        let worker_scope = admission.scope.fork();
        let work = BgTaskWork::Future(Box::pin(
            std::future::pending::<ToolCallResult>(),
        ));
        let _ack = owner.transfer(admission, inv, work).expect("transfer");
        release_wait_receipts(&scope, &[pres]);
        assert_eq!(
            rcode_protocol::accepted_bgtask_wait_report_execution_ids(
                &worker_scope,
                &origin.execution_id
            ),
            Some(vec![
                "bgtask-report:job-wait-transfer-owner@exec-wait-transfer-owner".to_string()
            ]),
            "interrupted batch cleanup must not release the transferred worker's receipt"
        );
        assert!(!committed.load(Ordering::SeqCst));
        assert!(!released.load(Ordering::SeqCst));

        rcode_protocol::commit_bgtask_wait_receipt(&worker_scope, &origin.execution_id);
        assert!(committed.load(Ordering::SeqCst));
        assert!(!released.load(Ordering::SeqCst));
        assert_eq!(
            rcode_protocol::accepted_bgtask_wait_report_execution_ids(
                &worker_scope,
                &origin.execution_id
            ),
            None
        );
    }

    #[tokio::test]
    async fn stop_requests_cancellation_and_notifies_waiters() {
        let env = test_env("background-stop").await;
        let (inv, pres) = make_invocation(&env, "exec-s", "call-s", Some("job-s"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![pres.clone()],
        );
        let scope = query_scope(&env);
        let admission = owner.admit(&scope, &inv).expect("admit");
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_work = Arc::clone(&dropped);
        let (started_tx, started_rx) = oneshot::channel();
        let work = BgTaskWork::Future(Box::pin(async move {
            let guard = DropFlag(dropped_work);
            let _ = started_tx.send(());
            let result = std::future::pending::<ToolCallResult>().await;
            drop(guard);
            result
        }));
        let ack = owner
            .transfer(admission, inv, work)
            .expect("transfer");
        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .expect("started")
            .expect("signal");
        let stop = owner
            .stop(&scope, &ack.task_id)
            .await
            .expect("stop")
            .expect("owned task");
        assert!(stop.cancellation_requested);
        assert_eq!(stop.snapshot.status, BgTaskStatus::Running);
        let wait_scope = query_scope(&env);
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            owner.wait(
                &wait_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: None,
                },
            ),
        )
        .await
        .expect("wait returns after cancellation")
        .expect("wait");
        assert!(outcome.matched);
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Cancelled);
        assert_eq!(outcome.tasks[0].result, None);
        assert!(dropped.load(Ordering::SeqCst));
        let second = owner
            .stop(&wait_scope, &ack.task_id)
            .await
            .expect("second stop")
            .expect("owned task");
        assert!(!second.cancellation_requested);
        assert_eq!(second.snapshot.status, BgTaskStatus::Cancelled);
    }

    #[tokio::test]
    async fn supervised_private_result_grant_lives_with_participant_and_revokes_on_completion() {
        let env = test_env("background-private-grant").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-private", "call-private", Some("job-private"));
        let (sibling_invocation, sibling_presentation) =
            make_invocation(&env, "exec-sibling", "call-sibling", Some("job-sibling"));
        let origin = invocation.origin().expect("origin");
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner, sibling_presentation],
        );
        let caller_scope = query_scope(&env);
        let caller_context = caller_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .expect("agent context")
            .expect("present agent context");
        let ordinary_grant = crate::private_results::install_agent_grant(
            &caller_scope,
            Arc::clone(&env.lease),
            &caller_context,
        );
        let ordinary_access = ordinary_grant.access();
        let effective_caller: Arc<dyn rcode_protocol::PrivateResultAccess> = caller_scope
            .get_inherited(&keys::PRIVATE_RESULTS)
            .expect("private result key")
            .expect("ordinary grant installed on caller scope");
        assert!(Arc::ptr_eq(&effective_caller, &ordinary_access));

        let admission = owner
            .admit(&caller_scope, &invocation)
            .expect("admit background task");
        let work_scope = admission.scope.clone();
        let supervised_access: Arc<dyn rcode_protocol::PrivateResultAccess> = work_scope
            .get_inherited(&keys::PRIVATE_RESULTS)
            .expect("private result key")
            .expect("supervised grant installed");
        assert!(!Arc::ptr_eq(&supervised_access, &ordinary_access));
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            2,
            "pending admission retains its participant"
        );

        let sibling_admission = owner
            .admit(&caller_scope, &sibling_invocation)
            .expect("admit sibling");
        let sibling_scope = sibling_admission.scope.clone();
        let sibling_access: Arc<dyn rcode_protocol::PrivateResultAccess> = sibling_scope
            .get_inherited(&keys::PRIVATE_RESULTS)
            .expect("private result key")
            .expect("sibling grant installed");
        assert!(!Arc::ptr_eq(&sibling_access, &supervised_access));
        assert!(!Arc::ptr_eq(&sibling_access, &ordinary_access));

        let (release_tx, release_rx) = oneshot::channel();
        let (captured_tx, captured_rx) = oneshot::channel();
        let (finish_tx, finish_rx) = oneshot::channel();
        let work_access = supervised_access.clone();
        let work_capture_scope = work_scope.clone();
        let call_id = origin.call_id.clone();
        let tool_name = origin.tool_name.clone();
        let expected_agent_id = env.agent_id.clone();
        let work = BgTaskWork::Future(Box::pin(async move {
            let _ = release_rx.await;
            let id = work_access
                .capture(
                    &work_capture_scope,
                    "shell",
                    "background output".to_string(),
                    true,
                )
                .await
                .expect("supervised capture");
            let recalled = work_access
                .recall(&work_capture_scope, &id)
                .await
                .expect("supervised recall");
            assert_eq!(recalled.agent_id, expected_agent_id);
            assert_eq!(recalled.execution_id.as_deref(), Some("exec-private"));
            assert_eq!(recalled.tool, "shell");
            assert_eq!(recalled.text, "background output");
            assert!(recalled.complete);
            let _ = captured_tx.send(id);
            let _ = finish_rx.await;
            result_for(&call_id, &tool_name, "background done")
        }));
        let ack = owner
            .transfer(admission, invocation, work)
            .expect("transfer background work");
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            3,
            "transfer keeps both admitted participants"
        );
        env.handle.background.persistence.settled(&ack);
        let _ = release_tx.send(());
        let id = tokio::time::timeout(Duration::from_secs(2), captured_rx)
            .await
            .expect("capture signal")
            .expect("captured id");
        assert!(id.split('-').count() == 3);

        let sibling_recalled = sibling_access
            .recall(&sibling_scope, &id)
            .await
            .expect("a same-session sibling supervised grant recalls this result");
        assert_eq!(sibling_recalled.agent_id, env.agent_id);
        assert_eq!(sibling_recalled.execution_id.as_deref(), Some("exec-private"));
        assert_eq!(sibling_recalled.tool, "shell");
        assert_eq!(sibling_recalled.text, "background output");
        assert!(sibling_recalled.complete);
        owner.abandon_pending(&sibling_admission);
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            2,
            "abandoning the sibling releases only its participant"
        );
        assert!(matches!(
            sibling_access.recall(&sibling_scope, &id).await,
            Err(CoreError::Cancelled)
        ));
        assert!(matches!(
            sibling_access
                .capture(&sibling_scope, "shell", "after abandon".to_string(), true)
                .await,
            Err(CoreError::Cancelled)
        ));

        let recalled = ordinary_access
            .recall(&caller_scope, &id)
            .await
            .expect("same-session ordinary grant reads its supervised result");
        assert_eq!(recalled.agent_id, env.agent_id);
        assert_eq!(recalled.execution_id.as_deref(), Some("exec-private"));
        assert_eq!(recalled.tool, "shell");
        assert_eq!(recalled.text, "background output");
        assert!(recalled.complete);

        ordinary_grant.revoke().await;
        drop(ordinary_grant);
        env.runtime
            .release_worker_turn_lease(&env.handle, &env.turn_id, Some(env.lease.clone()))
            .await;
        assert_eq!(
            lock_or_recover(&env.handle.activity).lease_participants,
            1,
            "the transferred task keeps the shared lease after the original turn ends"
        );
        assert_eq!(
            supervised_access
                .recall(&work_scope, &id)
                .await
                .expect("grant remains valid through transferred completion")
                .execution_id
                .as_deref(),
            Some("exec-private")
        );

        let _ = finish_tx.send(());
        let mut released = false;
        for _ in 0..2_000 {
            if lock_or_recover(&env.handle.activity).lease_participants == 0 {
                released = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(released, "background participant releases after report settlement");
        assert!(matches!(
            supervised_access.recall(&work_scope, &id).await,
            Err(CoreError::Cancelled)
        ));
        assert!(matches!(
            supervised_access
                .capture(&work_scope, "shell", "after".to_string(), true)
                .await,
            Err(CoreError::Cancelled)
        ));
    }

    struct DeliveryDropGuard {
        dropped: Arc<AtomicBool>,
        armed: bool,
    }

    impl DeliveryDropGuard {
        fn disarm(&mut self) {
            self.armed = false;
        }
    }

    impl Drop for DeliveryDropGuard {
        fn drop(&mut self) {
            if self.armed {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    async fn transferred_delivery_runs_once_with_exact_header_budget_for_tool_cap_output() {
        let env = test_env("background-delivery-budget").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-budget", "call-budget", Some("job-budget"));
        let origin = invocation.origin().expect("origin");
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let caller_scope = query_scope(&env);
        let admission = owner.admit(&caller_scope, &invocation).expect("admit");
        let work_scope = admission.scope.clone();
        let access: Arc<dyn rcode_protocol::PrivateResultAccess> = work_scope
            .get_inherited(&keys::PRIVATE_RESULTS)
            .expect("private result key")
            .expect("supervised grant");
        let output = "x".repeat(16_380);
        let call_id = origin.call_id.clone();
        let tool_name = origin.tool_name.clone();
        let budgets = Arc::new(Mutex::new(Vec::new()));
        let budgets_in = Arc::clone(&budgets);
        let delivery_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let delivery_count_in = Arc::clone(&delivery_count);
        let captured = Arc::new(Mutex::new(None::<String>));
        let captured_in = Arc::clone(&captured);
        let expected_grant = Arc::clone(&access);
        let work = BgTaskWork::SettlingFuture(
            Box::pin(async move { result_for(&call_id, &tool_name, &output) }),
            Box::new(move |delivery_scope, result, budget| {
                delivery_count_in.fetch_add(1, Ordering::SeqCst);
                budgets_in.lock().expect("budgets").push(budget);
                Box::pin(async move {
                    let mut result = result;
                    let budget = budget.expect("transferred delivery budget");
                    let grant = delivery_scope
                        .get_inherited(&keys::PRIVATE_RESULTS)
                        .expect("private result key")
                        .expect("grant alive through delivery");
                    assert!(Arc::ptr_eq(&grant, &expected_grant));
                    let id = grant
                        .capture(&delivery_scope, "mock", result.output.clone(), true)
                        .await
                        .expect("capture during delivery");
                    *captured_in.lock().expect("captured id") = Some(id.clone());
                    let prefix = format!("artifact://{id} (tool: mock; completeness: complete)\n");
                    let mut delivered = prefix;
                    let remaining = budget.saturating_sub(delivered.len());
                    delivered.push_str(&result.output[..remaining.min(result.output.len())]);
                    result.output = delivered;
                    result.truncated = true;
                    result
                })
            }),
        );
        let ack = owner
            .transfer(admission, invocation, work)
            .expect("transfer background work");
        env.handle.background.persistence.settled(&ack);
        let outcome = owner
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait for delivered result");
        assert_eq!(outcome.tasks.len(), 1);
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Succeeded);
        let receipt = take_bgtask_wait_receipt(&caller_scope).expect("wait receipt");
        receipt.accept();
        receipt.commit();
        let expected_header = crate::background_store::report_header(
            &ack.task_id,
            BgTaskStatus::Succeeded,
            "task call-budget",
        );
        let expected_budget =
            crate::background_store::BGTASK_REPORT_CONTENT_MAX_BYTES - expected_header.len();
        assert!(
            16_380 > expected_budget,
            "tool-cap output must exceed the header-aware report body budget"
        );
        assert_eq!(*budgets.lock().expect("budgets"), vec![Some(expected_budget)]);
        assert_eq!(delivery_count.load(Ordering::SeqCst), 1);
        let delivered = outcome.tasks[0]
            .result
            .as_ref()
            .expect("delivered result");
        assert_eq!(delivered.output.len(), expected_budget);
        assert!(delivered.output.starts_with("artifact://"));
        assert!(delivered.truncated);
        let id = captured
            .lock()
            .expect("captured id")
            .clone()
            .expect("captured during delivery");
        let report = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let history = env
                    .lease
                    .load_messages(&env.agent_id)
                    .await
                    .expect("history");
                if let Some(report) = stored_reports(&history).into_iter().next() {
                    break report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("report appended");
        let content = crate::background_store::report_content(&report);
        assert_eq!(
            content.len(),
            crate::background_store::BGTASK_REPORT_CONTENT_MAX_BYTES
        );
        assert!(content.starts_with(&expected_header));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if lock_or_recover(&env.handle.activity).lease_participants == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("background participant releases");
        assert!(
            matches!(
                access.recall(&work_scope, &id).await,
                Err(CoreError::Cancelled)
            ),
            "private grant revokes after delivery and completion"
        );
    }

    #[tokio::test]
    async fn transferred_delivery_drops_uninvoked_on_cancel_and_identity_mismatch() {
        let env = test_env("background-delivery-drop").await;
        let caller_scope = query_scope(&env);

        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-drop", "call-drop", Some("job-drop"));
        let owner_cancel = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let admission = owner_cancel
            .admit(&caller_scope, &invocation)
            .expect("admit");
        let cancelled_scope = admission.scope.clone();
        let invoked = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let invoked_in = Arc::clone(&invoked);
        let dropped_in = Arc::clone(&dropped);
        let mut guard = DeliveryDropGuard {
            dropped: dropped_in,
            armed: true,
        };
        let work = BgTaskWork::SettlingFuture(
            Box::pin(std::future::pending::<ToolCallResult>()),
            Box::new(move |_scope, _result, _budget| {
                invoked_in.store(true, Ordering::SeqCst);
                guard.disarm();
                Box::pin(async { result_for("never", "never", "never") })
            }),
        );
        let ack = owner_cancel
            .transfer(admission, invocation, work)
            .expect("transfer cancelled-work fixture");
        env.handle.background.persistence.settled(&ack);
        cancelled_scope.cancel();
        let outcome = owner_cancel
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait cancelled task");
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Cancelled);
        assert!(!invoked.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));

        let (invocation, presentation_owner) = make_invocation(
            &env,
            "exec-mismatch",
            "call-mismatch",
            Some("job-mismatch"),
        );
        let owner_mismatch = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let admission = owner_mismatch
            .admit(&caller_scope, &invocation)
            .expect("admit");
        let invoked = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let invoked_in = Arc::clone(&invoked);
        let dropped_in = Arc::clone(&dropped);
        let mut guard = DeliveryDropGuard {
            dropped: dropped_in,
            armed: true,
        };
        let work = BgTaskWork::SettlingFuture(
            Box::pin(async { result_for("wrong-call", "mock", "mismatched") }),
            Box::new(move |_scope, _result, _budget| {
                invoked_in.store(true, Ordering::SeqCst);
                guard.disarm();
                Box::pin(async { result_for("never", "never", "never") })
            }),
        );
        let ack = owner_mismatch
            .transfer(admission, invocation, work)
            .expect("transfer mismatched-work fixture");
        env.handle.background.persistence.settled(&ack);
        let outcome = owner_mismatch
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait mismatched task");
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Failed);
        assert_eq!(outcome.tasks[0].result, None);
        assert!(!invoked.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn transferred_delivery_winner_survives_later_cancellation() {
        let env = test_env("background-delivery-wins").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-wins", "call-wins", Some("job-wins"));
        let origin = invocation.origin().expect("origin");
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let caller_scope = query_scope(&env);
        let admission = owner.admit(&caller_scope, &invocation).expect("admit");
        let work_scope = admission.scope.clone();
        let call_id = origin.call_id.clone();
        let tool_name = origin.tool_name.clone();
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let work = BgTaskWork::SettlingFuture(
            Box::pin(async move { result_for(&call_id, &tool_name, "raw") }),
            Box::new(move |_scope, mut result, budget| {
                let _ = started_tx.send(budget);
                result.output = "delivered".to_string();
                Box::pin(async move {
                    let _ = release_rx.await;
                    result
                })
            }),
        );
        let ack = owner
            .transfer(admission, invocation, work)
            .expect("transfer background work");
        env.handle.background.persistence.settled(&ack);
        let budget = tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .expect("delivery started")
            .expect("started signal");
        assert_eq!(
            budget,
            Some(crate::background_store::report_body_budget(
                &BgTaskId::new("job-wins"),
                BgTaskStatus::Succeeded,
                "task call-wins",
            ))
        );
        work_scope.cancel();
        let _ = release_tx.send(());
        let outcome = owner
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait delivered task");
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Succeeded);
        assert_eq!(
            outcome.tasks[0]
                .result
                .as_ref()
                .map(|result| result.output.as_str()),
            Some("delivered")
        );
        let receipt = take_bgtask_wait_receipt(&caller_scope).expect("wait receipt");
        receipt.accept();
        receipt.commit();
    }

    #[tokio::test]
    async fn non_delivery_factory_preserves_transferred_result() {
        let env = test_env("background-factory-result").await;
        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-factory", "call-factory", Some("job-factory"));
        let owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let caller_scope = query_scope(&env);
        let admission = owner.admit(&caller_scope, &invocation).expect("admit");
        let call_id = "call-factory".to_string();
        let work = BgTaskWork::Factory(Box::new(move |_scope| {
            Box::pin(async move { result_for(&call_id, "mock", "factory result") })
        }));
        let ack = owner
            .transfer(admission, invocation, work)
            .expect("transfer factory work");
        env.handle.background.persistence.settled(&ack);
        let outcome = owner
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait factory task");
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::Succeeded);
        assert_eq!(
            outcome.tasks[0]
                .result
                .as_ref()
                .map(|result| result.output.as_str()),
            Some("factory result")
        );
        let receipt = take_bgtask_wait_receipt(&caller_scope).expect("wait receipt");
        receipt.accept();
        receipt.commit();
        let report = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let history = env
                    .lease
                    .load_messages(&env.agent_id)
                    .await
                    .expect("history");
                if let Some(report) = stored_reports(&history).into_iter().next() {
                    break report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("factory report appended");
        assert_eq!(
            report
                .result
                .as_ref()
                .map(|result| result.output.as_str()),
            Some("factory result")
        );
    }

    #[tokio::test]
    async fn transferred_delivery_panics_still_settle_task() {
        let env = test_env("background-delivery-panic").await;
        let caller_scope = query_scope(&env);

        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-sync-panic", "call-sync-panic", Some("job-sync-panic"));
        let owner_sync = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let admission = owner_sync
            .admit(&caller_scope, &invocation)
            .expect("admit sync panic task");
        let call_id = "call-sync-panic".to_string();
        let work = BgTaskWork::SettlingFuture(
            Box::pin(async move { result_for(&call_id, "mock", "raw") }),
            Box::new(move |_scope, _result, _budget| -> rcode_protocol::BgTaskFuture {
                panic!("synchronous delivery panic")
            }),
        );
        let ack = owner_sync
            .transfer(admission, invocation, work)
            .expect("transfer sync panic task");
        env.handle.background.persistence.settled(&ack);
        let outcome = owner_sync
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait sync panic task");
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::OutcomeUnknown);
        assert_eq!(outcome.tasks[0].result, None);
        let report = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let history = env
                    .lease
                    .load_messages(&env.agent_id)
                    .await
                    .expect("history");
                if let Some(report) = stored_reports(&history).into_iter().next() {
                    break report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("sync panic report appended");
        assert_eq!(report.status, BgTaskStatus::OutcomeUnknown);
        assert_eq!(report.result, None);

        let (invocation, presentation_owner) =
            make_invocation(&env, "exec-async-panic", "call-async-panic", Some("job-async-panic"));
        let owner_async = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![presentation_owner],
        );
        let admission = owner_async
            .admit(&caller_scope, &invocation)
            .expect("admit async panic task");
        let call_id = "call-async-panic".to_string();
        async fn panicked_result() -> ToolCallResult {
            panic!("asynchronous delivery panic")
        }
        let work = BgTaskWork::SettlingFuture(
            Box::pin(async move { result_for(&call_id, "mock", "raw") }),
            Box::new(move |_scope, _result, _budget| Box::pin(panicked_result())),
        );
        let ack = owner_async
            .transfer(admission, invocation, work)
            .expect("transfer async panic task");
        env.handle.background.persistence.settled(&ack);
        let outcome = owner_async
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![ack.task_id.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
            )
            .await
            .expect("wait async panic task");
        assert_eq!(outcome.tasks[0].status, BgTaskStatus::OutcomeUnknown);
        assert_eq!(outcome.tasks[0].result, None);
        let report = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let history = env
                    .lease
                    .load_messages(&env.agent_id)
                    .await
                    .expect("history");
                if let Some(report) = stored_reports(&history)
                    .into_iter()
                    .find(|report| report.task_id == BgTaskId::new("job-async-panic"))
                {
                    break report;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("async panic report appended");
        assert_eq!(report.status, BgTaskStatus::OutcomeUnknown);
        assert_eq!(report.result, None);
    }

    #[tokio::test]
    async fn peer_queries_isolate_overlapping_ids_and_remain_read_only() {
        let env = test_env("background-peer-queries").await;
        let caller_scope = query_scope(&env);
        let shared = BgTaskId::new("shared");
        let peer_agent = AgentId::new("peer-agent");
        register_child_agent(&env, &peer_agent).await;
        let idle_agent = AgentId::new("idle-child");
        register_child_agent(&env, &idle_agent).await;
        let peer_scope = peer_scope_for(&env, &peer_agent);

        let (own_inv, own_pres) =
            make_invocation(&env, "exec-own", "call-own", Some("shared"));
        let (peer_inv, peer_pres) = make_invocation_for(
            &env,
            &peer_agent,
            "exec-peer",
            "call-peer",
            Some("shared"),
        );
        let own_owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![own_pres],
        );
        let peer_owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            peer_agent.clone(),
            vec![peer_pres],
        );
        let own_admission = own_owner
            .admit(&caller_scope, &own_inv)
            .expect("admit own");
        let own_task_scope = own_admission.scope.clone();
        let peer_admission = peer_owner
            .admit(&peer_scope, &peer_inv)
            .expect("admit peer");
        let (own_tx, own_rx) = oneshot::channel();
        let own_ack = own_owner
            .transfer(
                own_admission,
                own_inv,
                BgTaskWork::Future(Box::pin(async move {
                    let _ = own_rx.await;
                    result_for("call-own", "mock", "own result")
                })),
            )
            .expect("transfer own");
        let (peer_tx, peer_rx) = oneshot::channel();
        let peer_ack = peer_owner
            .transfer(
                peer_admission,
                peer_inv,
                BgTaskWork::Future(Box::pin(async move {
                    let _ = peer_rx.await;
                    result_for("call-peer", "mock", "peer result")
                })),
            )
            .expect("transfer peer");

        let peer_summaries = own_owner
            .list_for(&caller_scope, Some(&peer_agent))
            .await
            .expect("peer list");
        assert_eq!(peer_summaries.len(), 1);
        assert_eq!(peer_summaries[0].task_id, shared);
        assert_eq!(peer_summaries[0].origin.agent_id, peer_agent);
        assert_eq!(peer_summaries[0].description, "task call-peer");
        let root_from_peer = peer_owner
            .list_for(&peer_scope, Some(&env.agent_id))
            .await
            .expect("peer sees session root");
        assert_eq!(root_from_peer.len(), 1);
        assert_eq!(root_from_peer[0].origin.agent_id, env.agent_id);
        assert_eq!(root_from_peer[0].description, "task call-own");
        let own_summaries = own_owner.list(&caller_scope).await.expect("own list");
        assert_eq!(own_summaries.len(), 1);
        assert_eq!(own_summaries[0].task_id, shared);
        assert_eq!(own_summaries[0].origin.agent_id, env.agent_id);
        assert_eq!(own_summaries[0].description, "task call-own");
        assert_eq!(
            own_owner
                .list_for(&caller_scope, None)
                .await
                .expect("default list")
                .len(),
            1
        );

        let idle_summaries = own_owner
            .list_for(&caller_scope, Some(&idle_agent))
            .await
            .expect("registered idle child list");
        assert!(idle_summaries.is_empty());
        assert!(own_owner
            .get_for(&caller_scope, &shared, Some(&idle_agent))
            .await
            .expect("registered idle child get")
            .is_none());
        let idle_wait = own_owner
            .wait_for(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: None,
                    groups: None,
                    mode: BgTaskWaitMode::All,
                    timeout_ms: Some(0),
                },
                Some(&idle_agent),
            )
            .await
            .expect("registered idle child snapshot");
        assert!(!idle_wait.matched);
        assert!(!idle_wait.timed_out);
        assert!(idle_wait.tasks.is_empty());
        assert!(take_bgtask_wait_receipt(&caller_scope).is_none());

        for invalid_target in [AgentId::new("missing-agent"), AgentId::new("foreign.agent-0")] {
            assert!(own_owner
                .list_for(&caller_scope, Some(&invalid_target))
                .await
                .is_err());
            assert!(own_owner
                .get_for(&caller_scope, &shared, Some(&invalid_target))
                .await
                .is_err());
            assert!(own_owner
                .wait_for(
                    &caller_scope,
                    BgTaskWaitRequest {
                        ids: Some(vec![shared.clone()]),
                        groups: None,
                        mode: BgTaskWaitMode::Any,
                        timeout_ms: Some(0),
                    },
                    Some(&invalid_target),
                )
                .await
                .is_err());
            assert!(own_owner
                .wait_for(
                    &caller_scope,
                    BgTaskWaitRequest {
                        ids: None,
                        groups: None,
                        mode: BgTaskWaitMode::All,
                        timeout_ms: Some(0),
                    },
                    Some(&invalid_target),
                )
                .await
                .is_err());
        }

        let missing_flat = BgTaskId::new("missing-flat");
        let own_missing_flat = own_owner
            .wait(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![missing_flat.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(0),
                },
            )
            .await
            .expect("unqualified wait keeps filtered flat IDs");
        assert!(!own_missing_flat.matched);
        assert!(!own_missing_flat.timed_out);
        assert!(own_missing_flat.tasks.is_empty());
        let self_missing_flat = own_owner
            .wait_for(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![missing_flat]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(0),
                },
                Some(&env.agent_id),
            )
            .await
            .expect("explicit self wait keeps filtered flat IDs");
        assert!(!self_missing_flat.matched);
        assert!(!self_missing_flat.timed_out);
        assert!(self_missing_flat.tasks.is_empty());
        assert!(take_bgtask_wait_receipt(&caller_scope).is_none());

        let peer_snapshot = own_owner
            .get_for(&caller_scope, &shared, Some(&peer_agent))
            .await
            .expect("peer get")
            .expect("peer task exists");
        assert_eq!(peer_snapshot.status, BgTaskStatus::Running);
        assert_eq!(peer_snapshot.origin.agent_id, peer_agent);
        assert_eq!(peer_snapshot.description, "task call-peer");

        let peer_via_current = own_owner
            .wait_for(
                &own_task_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![shared.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(0),
                },
                Some(&peer_agent),
            )
            .await
            .expect("peer wait with overlapping caller current task id");
        assert!(!peer_via_current.matched);
        assert!(peer_via_current.timed_out);
        assert_eq!(peer_via_current.tasks.len(), 1);
        assert_eq!(peer_via_current.tasks[0].origin.agent_id, peer_agent);
        assert!(take_bgtask_wait_receipt(&own_task_scope).is_none());
        let self_wait = own_owner
            .wait_for(
                &own_task_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![shared.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(0),
                },
                Some(&env.agent_id),
            )
            .await
            .expect_err("own current task self wait still rejects");
        assert!(self_wait.to_string().contains("current task"));

        let group_timeout = own_owner
            .wait_for(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: None,
                    groups: Some(vec![vec![shared.clone()]]),
                    mode: BgTaskWaitMode::All,
                    timeout_ms: Some(0),
                },
                Some(&peer_agent),
            )
            .await
            .expect("peer grouped timeout");
        assert!(!group_timeout.matched);
        assert!(group_timeout.timed_out);
        assert_eq!(group_timeout.tasks.len(), 1);
        assert_eq!(group_timeout.tasks[0].origin.agent_id, peer_agent);
        assert!(take_bgtask_wait_receipt(&caller_scope).is_none());

        let _ = peer_tx.send(());
        await_status(
            &peer_owner,
            &peer_scope,
            &shared,
            BgTaskStatus::Succeeded,
        )
        .await;
        let peer_done = own_owner
            .get_for(&caller_scope, &shared, Some(&peer_agent))
            .await
            .expect("peer get done")
            .expect("peer task");
        assert_eq!(peer_done.status, BgTaskStatus::Succeeded);
        assert_eq!(
            peer_done.result.as_ref().map(|result| result.output.as_str()),
            Some("peer result")
        );
        assert!(!env
            .handle
            .background
            .result_consumed(&peer_agent, &shared));
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&peer_agent, &shared));
        let peer_done_wait = own_owner
            .wait_for(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![shared.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
                Some(&peer_agent),
            )
            .await
            .expect("peer wait done");
        assert!(peer_done_wait.matched);
        assert_eq!(
            peer_done_wait.tasks[0]
                .result
                .as_ref()
                .map(|result| result.output.as_str()),
            Some("peer result")
        );
        assert!(take_bgtask_wait_receipt(&caller_scope).is_none());
        assert!(!env
            .handle
            .background
            .result_consumed(&peer_agent, &shared));
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&peer_agent, &shared));

        let _ = own_tx.send(());
        await_status(
            &own_owner,
            &caller_scope,
            &shared,
            BgTaskStatus::Succeeded,
        )
        .await;
        let own_get = own_owner
            .get_for(&caller_scope, &shared, Some(&env.agent_id))
            .await
            .expect("explicit self get")
            .expect("own task");
        assert_eq!(own_get.origin.agent_id, env.agent_id);
        assert_eq!(
            own_get.result.as_ref().map(|result| result.output.as_str()),
            Some("own result")
        );
        assert!(env
            .handle
            .background
            .result_consumed(&env.agent_id, &shared));
        assert!(env
            .handle
            .background
            .persistence
            .wake_suppressed(&env.agent_id, &shared));
        assert!(!env
            .handle
            .background
            .result_consumed(&peer_agent, &shared));
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&peer_agent, &shared));

        let own_wait = own_owner
            .wait_for(
                &caller_scope,
                BgTaskWaitRequest {
                    ids: Some(vec![shared.clone()]),
                    groups: None,
                    mode: BgTaskWaitMode::Any,
                    timeout_ms: Some(2_000),
                },
                Some(&env.agent_id),
            )
            .await
            .expect("explicit self wait");
        assert!(own_wait.matched);
        let own_receipt =
            take_bgtask_wait_receipt(&caller_scope).expect("explicit self wait receipt");
        own_receipt.accept();
        own_receipt.commit();
        assert!(env
            .handle
            .background
            .result_consumed(&env.agent_id, &shared));
        assert!(!env
            .handle
            .background
            .result_consumed(&peer_agent, &shared));
        assert!(!env
            .handle
            .background
            .persistence
            .wake_suppressed(&peer_agent, &shared));

        env.handle.background.persistence.ack_abandoned(&own_ack);
        env.handle.background.persistence.ack_abandoned(&peer_ack);
    }

    #[tokio::test]
    async fn stop_remains_caller_only_across_overlapping_task_ids() {
        let env = test_env("background-peer-stop").await;
        let caller_scope = query_scope(&env);
        let shared = BgTaskId::new("shared-stop");
        let peer_agent = AgentId::new("peer-agent");
        register_child_agent(&env, &peer_agent).await;
        let peer_scope = peer_scope_for(&env, &peer_agent);

        let (own_inv, own_pres) =
            make_invocation(&env, "exec-own-stop", "call-own-stop", Some("shared-stop"));
        let (peer_inv, peer_pres) = make_invocation_for(
            &env,
            &peer_agent,
            "exec-peer-stop",
            "call-peer-stop",
            Some("shared-stop"),
        );
        let own_owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            env.agent_id.clone(),
            vec![own_pres],
        );
        let peer_owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            peer_agent.clone(),
            vec![peer_pres],
        );
        let own_admission = own_owner
            .admit(&caller_scope, &own_inv)
            .expect("admit own stop task");
        let peer_admission = peer_owner
            .admit(&peer_scope, &peer_inv)
            .expect("admit peer stop task");
        let own_ack = own_owner
            .transfer(
                own_admission,
                own_inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            )
            .expect("transfer own stop task");
        let peer_ack = peer_owner
            .transfer(
                peer_admission,
                peer_inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            )
            .expect("transfer peer stop task");

        let stopped = own_owner
            .stop(&caller_scope, &shared)
            .await
            .expect("stop own task")
            .expect("own task exists");
        assert!(stopped.cancellation_requested);
        assert_eq!(stopped.snapshot.origin.agent_id, env.agent_id);
        await_status(
            &own_owner,
            &caller_scope,
            &shared,
            BgTaskStatus::Cancelled,
        )
        .await;
        assert_eq!(
            peer_owner
                .state(&peer_scope, &shared)
                .await
                .expect("peer state"),
            Some(BgTaskStatus::Running)
        );
        let peer_view = own_owner
            .get_for(&caller_scope, &shared, Some(&peer_agent))
            .await
            .expect("peer view")
            .expect("peer task exists");
        assert_eq!(peer_view.origin.agent_id, peer_agent);
        assert_eq!(peer_view.status, BgTaskStatus::Running);

        let peer_only = BgTaskId::new("peer-only");
        let (peer_only_inv, peer_only_pres) = make_invocation_for(
            &env,
            &peer_agent,
            "exec-peer-only",
            "call-peer-only",
            Some("peer-only"),
        );
        let peer_only_owner = owner(
            Arc::clone(&env.runtime),
            Arc::clone(&env.handle),
            peer_agent.clone(),
            vec![peer_only_pres],
        );
        let peer_only_admission = peer_only_owner
            .admit(&peer_scope, &peer_only_inv)
            .expect("admit peer-only task");
        let peer_only_ack = peer_only_owner
            .transfer(
                peer_only_admission,
                peer_only_inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            )
            .expect("transfer peer-only task");
        assert!(own_owner
            .stop(&caller_scope, &peer_only)
            .await
            .expect("caller stop peer-only")
            .is_none());
        assert_eq!(
            peer_only_owner
                .state(&peer_scope, &peer_only)
                .await
                .expect("peer-only state"),
            Some(BgTaskStatus::Running)
        );

        peer_owner
            .stop(&peer_scope, &shared)
            .await
            .expect("stop peer cleanup");
        peer_only_owner
            .stop(&peer_scope, &peer_only)
            .await
            .expect("stop peer-only cleanup");
        env.handle.background.persistence.ack_abandoned(&own_ack);
        env.handle.background.persistence.ack_abandoned(&peer_ack);
        env.handle
            .background
            .persistence
            .ack_abandoned(&peer_only_ack);
    }
}
