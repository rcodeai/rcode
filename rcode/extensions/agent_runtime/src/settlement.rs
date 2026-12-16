//! Root-owned continuation and cancellation settlement for tool-call batches.

use crate::execution_metrics::ExecutionMetrics;
use crate::util::{lock_or_recover, now_ms};
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{
    AgentId, DialogMessage, OperationMessage, SessionLease, ToolCallRequest, ToolCallResult,
};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use tokio::sync::Notify;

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
}

struct AppendState {
    write: Option<AppendFuture>,
    failure: Option<String>,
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
    scope_lineage: Arc<[ScopeId]>,
    calls: Vec<ToolCallRequest>,
    call_ids: Arc<[String]>,
    lease: Arc<dyn SessionLease>,
    state: Mutex<BatchState>,
    polling: AtomicBool,
    wakeup: Notify,
}

enum ChildDiagnosticState {
    Running,
    Ready(Option<OperationMessage>),
    Abandoned,
    Settling,
    Settled,
}

struct ChildDiagnosticEntry {
    scope_lineage: Arc<[ScopeId]>,
    cancellation_message: OperationMessage,
    state: Mutex<ChildDiagnosticState>,
}

pub(crate) struct ChildDiagnostic {
    registry: Arc<SettlementRegistry>,
    entry: Arc<ChildDiagnosticEntry>,
}


/// Inherited registry whose owned append futures and child feedback outlive nested callers.
pub(crate) struct SettlementRegistry {
    entries: Mutex<Vec<Arc<ToolBatchEntry>>>,
    appends: Mutex<Vec<Arc<StandaloneAppendEntry>>>,
    child_diagnostics: Mutex<Vec<Arc<ChildDiagnosticEntry>>>,
}

/// Handle for the current turn-loop tool batch.
pub(crate) struct ToolBatch {
    registry: Arc<SettlementRegistry>,
    entry: Arc<ToolBatchEntry>,
}

impl SettlementRegistry {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(Vec::new()),
            appends: Mutex::new(Vec::new()),
            child_diagnostics: Mutex::new(Vec::new()),
        })
    }

    pub(crate) async fn append_message(
        &self,
        scope: &Scope,
        agent_id: &AgentId,
        lease: &Arc<dyn SessionLease>,
        message: DialogMessage,
    ) -> CoreResult<()> {
        let entry = Arc::new(StandaloneAppendEntry {
            agent_id: agent_id.clone(),
            scope_lineage: scope.lineage(),
            state: Mutex::new(AppendState {
                write: Some(append_owned(
                    Arc::clone(lease),
                    agent_id.clone(),
                    message,
                )),
                failure: None,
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
        lease: Arc<dyn SessionLease>,
        assistant: DialogMessage,
    ) -> CoreResult<ToolBatch> {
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
            scope_lineage: scope.lineage(),
            calls,
            call_ids,
            lease,
            state: Mutex::new(BatchState {
                outcome: BatchOutcome::PreDispatch,
                writes: VecDeque::from([assistant_write]),
                failure: None,
                metrics_observed: false,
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
        cancellation_message: OperationMessage,
    ) -> ChildDiagnostic {
        let entry = Arc::new(ChildDiagnosticEntry {
            // Exclude the child's own Turn Scope so its pre-hook settlement leaves this entry
            // pending; ancestor scope-tree settlement still includes it.
            scope_lineage: child_scope.lineage(),
            cancellation_message,
            state: Mutex::new(ChildDiagnosticState::Running),
        });
        lock_or_recover(&self.child_diagnostics).push(Arc::clone(&entry));
        ChildDiagnostic {
            registry: Arc::clone(self),
            entry,
        }
    }


    pub(crate) async fn settle_all(&self, root_scope: &Scope) -> CoreResult<()> {
        let result = self.settle_matching(|_| true, |_| true).await;
        self.settle_child_diagnostics(|_| true, root_scope).await;
        result
    }

    pub(crate) async fn settle_agent(&self, agent_id: &AgentId) -> CoreResult<()> {
        self.settle_matching(
            |entry| &entry.identity.agent_id == agent_id,
            |entry| &entry.agent_id == agent_id,
        )
        .await
    }

    pub(crate) async fn settle_scope_tree(
        &self,
        scope: &Scope,
        root_scope: &Scope,
    ) -> CoreResult<()> {
        let scope_id = scope.id();
        let result = self
            .settle_matching(
                |entry| entry.scope_lineage.contains(&scope_id),
                |entry| entry.scope_lineage.contains(&scope_id),
            )
            .await;
        self.settle_child_diagnostics(
            |entry| entry.scope_lineage.contains(&scope_id),
            root_scope,
        )
        .await;
        result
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
    async fn settle_child_diagnostics(
        &self,
        matches_child: impl Fn(&ChildDiagnosticEntry) -> bool + Send,
        root_scope: &Scope,
    ) {
        let entries = lock_or_recover(&self.child_diagnostics)
            .iter()
            .filter(|entry| matches_child(entry))
            .cloned()
            .collect::<Vec<_>>();
        for entry in entries {
            self.settle_child_diagnostic_entry(&entry, root_scope).await;
        }
    }

    async fn settle_child_diagnostic_entry(
        &self,
        entry: &Arc<ChildDiagnosticEntry>,
        root_scope: &Scope,
    ) {
        let message = {
            let mut state = lock_or_recover(&entry.state);
            let message = match &*state {
                ChildDiagnosticState::Running
                | ChildDiagnosticState::Settling
                | ChildDiagnosticState::Settled => return,
                ChildDiagnosticState::Ready(message) => message.clone(),
                ChildDiagnosticState::Abandoned => Some(entry.cancellation_message.clone()),
            };
            *state = ChildDiagnosticState::Settling;
            message
        };
        if let Some(message) = message {
            if let Err(error) = message.publish(root_scope).await {
                tracing::warn!(%error, "failed to publish child operation message");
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
        let writes = results
            .iter()
            .map(|result| {
                append_owned(
                    Arc::clone(lease),
                    self.entry.identity.agent_id.clone(),
                    DialogMessage::tool_result(result, now_ms()),
                )
            })
            .collect::<Vec<_>>();
        let should_observe = {
            let mut state = lock_or_recover(&self.entry.state);
            if state.failure.is_some()
                || !matches!(
                    state.outcome,
                    BatchOutcome::PreDispatch | BatchOutcome::Dispatched
                )
            {
                return Err(CoreError::Config(
                    "tool batch no longer accepts validated results".to_string(),
                ));
            }
            state.outcome = BatchOutcome::Known;
            state.writes.extend(writes);
            let observe = record_metrics && !state.metrics_observed;
            state.metrics_observed |= record_metrics;
            observe
        };
        if should_observe {
            execution_metrics.observe_tools(results);
        }
        Ok(())
    }

    /// Preserves the existing malformed-result failure behavior without inventing outcomes.
    pub(crate) fn discard_malformed_results(&self) {
        let mut state = lock_or_recover(&self.entry.state);
        if matches!(
            state.outcome,
            BatchOutcome::PreDispatch | BatchOutcome::Dispatched
        ) {
            state.outcome = BatchOutcome::Invalid;
        }
        drop(state);
        self.registry.remove(&self.entry);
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
    Box::pin(async move { lease.append_message(&agent_id, message).await })
}

async fn drive_entry(
    entry: &Arc<ToolBatchEntry>,
    settle_unresolved: bool,
    finish_known: bool,
) -> CoreResult<()> {
    let _poller = acquire_poller(&entry.polling, &entry.wakeup).await;
    loop {
        if poll_next_write(entry).await? {
            continue;
        }
        let next = {
            let mut state = lock_or_recover(&entry.state);
            if let Some(message) = &state.failure {
                return Err(previous_write_error(message));
            }
            if !state.writes.is_empty() {
                continue;
            }
            match state.outcome {
                
                BatchOutcome::PreDispatch if settle_unresolved => {
                    state.outcome = BatchOutcome::Known;
                    for call in &entry.calls {
                        let result = ToolCallResult {
                            call_id: call.id.clone(),
                            name: call.name.clone(),
                            output: "tool call was not dispatched".to_string(),
                            is_error: true,
                            truncated: false,
                        };
                        state.writes.push_back(append_owned(
                            Arc::clone(&entry.lease),
                            entry.identity.agent_id.clone(),
                            DialogMessage::tool_result(&result, now_ms()),
                        ));
                    }
                    DriveNext::Continue
                }
                BatchOutcome::Dispatched if settle_unresolved => {
                    state.outcome = BatchOutcome::Unknown;
                    for call in &entry.calls {
                        let marker = DialogMessage::tool_outcome_unknown(call.id.clone(), now_ms());
                        state.writes.push_back(append_owned(
                            Arc::clone(&entry.lease),
                            entry.identity.agent_id.clone(),
                            marker,
                        ));
                    }
                    DriveNext::Continue
                }
                BatchOutcome::Known if finish_known || settle_unresolved => {
                    state.outcome = BatchOutcome::Complete;
                    DriveNext::Complete
                }
                BatchOutcome::Unknown if settle_unresolved => {
                    state.outcome = BatchOutcome::Complete;
                    DriveNext::Complete
                }
                BatchOutcome::Invalid | BatchOutcome::Complete => {
                    state.outcome = BatchOutcome::Complete;
                    DriveNext::Complete
                }
                _ => DriveNext::Return,
            }
        };
        match next {
            DriveNext::Continue => continue,
            DriveNext::Complete => return Ok(()),
            DriveNext::Return => return Ok(()),
        }
    }
}

enum DriveNext {
    Continue,
    Complete,
    Return,
}

async fn drive_append(entry: &Arc<StandaloneAppendEntry>) -> CoreResult<()> {
    let _poller = acquire_poller(&entry.polling, &entry.wakeup).await;
    std::future::poll_fn(|cx| {
        let mut state = lock_or_recover(&entry.state);
        if let Some(message) = &state.failure {
            return Poll::Ready(Err(previous_append_error(message)));
        }
        let result = match state.write.as_mut() {
            Some(write) => write.as_mut().poll(cx),
            None => return Poll::Ready(Ok(())),
        };
        match result {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                state.write = None;
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => {
                state.write = None;
                state.failure = Some(error.to_string());
                Poll::Ready(Err(error))
            }
        }
    })
    .await
}

async fn poll_next_write(entry: &ToolBatchEntry) -> CoreResult<bool> {
    std::future::poll_fn(|cx| {
        let mut state = lock_or_recover(&entry.state);
        if let Some(message) = &state.failure {
            return Poll::Ready(Err(previous_write_error(message)));
        }
        let result = match state.writes.front_mut() {
            Some(write) => write.as_mut().poll(cx),
            None => return Poll::Ready(Ok(false)),
        };
        match result {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                state.writes.pop_front();
                Poll::Ready(Ok(true))
            }
            Poll::Ready(Err(error)) => {
                state.writes.pop_front();
                state.failure = Some(error.to_string());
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
    scope_id: ScopeId,
    agent_id: AgentId,
    call_ids: Arc<[String]>,
}

#[derive(Default)]
pub(crate) struct ActiveToolBatchState {
    active: Mutex<Option<ActiveBatch>>,
}

impl ActiveToolBatchState {
    pub(crate) fn activate(
        self: &Arc<Self>,
        scope_id: ScopeId,
        agent_id: AgentId,
        call_ids: Arc<[String]>,
    ) -> CoreResult<ActiveToolBatchGuard> {
        let mut active = lock_or_recover(&self.active);
        if active.is_some() {
            return Err(CoreError::Config(
                "a tool executor batch is already active in this execution scope".to_string(),
            ));
        }
        *active = Some(ActiveBatch {
            scope_id,
            agent_id: agent_id.clone(),
            call_ids,
        });
        Ok(ActiveToolBatchGuard {
            state: Arc::clone(self),
            scope_id,
            agent_id,
        })
    }

    fn current_for(&self, scope_id: ScopeId, agent_id: &AgentId) -> Option<Arc<[String]>> {
        lock_or_recover(&self.active)
            .as_ref()
            .filter(|active| active.scope_id == scope_id && &active.agent_id == agent_id)
            .map(|active| Arc::clone(&active.call_ids))
    }
}

pub(crate) struct ActiveToolBatchGuard {
    state: Arc<ActiveToolBatchState>,
    scope_id: ScopeId,
    agent_id: AgentId,
}

impl Drop for ActiveToolBatchGuard {
    fn drop(&mut self) {
        let mut active = lock_or_recover(&self.state.active);
        if active.as_ref().is_some_and(|batch| {
            batch.scope_id == self.scope_id && batch.agent_id == self.agent_id
        }) {
            *active = None;
        }
    }
}

pub(crate) fn install_root_state(scope: &Scope) -> CoreResult<Arc<SettlementRegistry>> {
    let registry = SettlementRegistry::new();
    scope.register_service(Arc::clone(&registry))?;
    install_execution_state(scope)?;
    Ok(registry)
}

pub(crate) fn install_execution_state(scope: &Scope) -> CoreResult<()> {
    scope.register_service(Arc::new(ActiveToolBatchState::default()))
}

pub(crate) fn current_batch_call_ids(
    scope: &Scope,
    agent_id: &AgentId,
) -> Option<Arc<[String]>> {
    scope
        .service::<ActiveToolBatchState>()
        .and_then(|state| state.current_for(scope.id(), agent_id))
}

