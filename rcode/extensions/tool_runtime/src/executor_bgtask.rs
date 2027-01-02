//! Central background-task framework argument handling and owner lookup for the executor.
//!
//! Spec: PROTO-API-04, TOOL-API-03, TOOL-API-02

use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    ApprovalWaitTracker, BgTaskAck, BgTaskAdmission, BgTaskId, BgTaskInvocation, BgTaskMode,
    BgTaskOptions, BgTaskOwner, BgTaskPolicy, BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome,
    BgTaskSummary, BgTaskWaitOutcome, BgTaskWaitRequest, BgTaskWork, ToolApprovalBatchMonitor,
    BACKGROUND_TASK_ARGUMENT,
};
use serde_json::{Map, Value};
use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

/// Runs `future` under an active-execution budget that excludes pending approval intervals.
///
/// The remaining budget is recomputed from monotonic elapsed time minus the paused duration
/// accumulated since this timer started, so resuming after an approval never resets the budget.
/// `future` is polled before the deadline on every wake, and an open approval pause never times
/// out. Returns `Err(())` only when the active budget is exhausted while no approval is pending.
/// Callers race their own cancellation outside this helper with cancellation priority.
pub(crate) async fn with_approval_paused_timeout<F: Future>(
    tracker: Option<&ApprovalWaitTracker>,
    budget: Duration,
    future: F,
) -> Result<F::Output, ()> {
    let started_at = Instant::now();
    let paused_base = tracker
        .map(ApprovalWaitTracker::paused_duration)
        .unwrap_or_default();
    let remaining_now = || -> Duration {
        let Some(tracker) = tracker else {
            return budget;
        };
        let paused = tracker.paused_duration().saturating_sub(paused_base);
        let active = (Instant::now() - started_at).saturating_sub(paused);
        budget.saturating_sub(active)
    };
    let is_unpaused = || tracker.map_or(true, |tracker| !tracker.is_pending());
    let mut timer = Box::pin(tokio::time::sleep(remaining_now()));
    let mut revision = tracker.map(ApprovalWaitTracker::revision).unwrap_or(0);
    let mut future = Box::pin(future);
    poll_fn(move |cx| {
        if let Poll::Ready(value) = future.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        if let Some(tracker) = tracker {
            if let Poll::Ready(next_revision) = tracker.poll_change(revision, cx) {
                revision = next_revision;
                timer
                    .as_mut()
                    .reset(tokio::time::Instant::now() + remaining_now());
            }
        }
        if is_unpaused() && remaining_now().is_zero() {
            return Poll::Ready(Err(()));
        }
        if timer.as_mut().poll(cx).is_ready() {
            if is_unpaused() && remaining_now().is_zero() {
                return Poll::Ready(Err(()));
            }
            timer
                .as_mut()
                .reset(tokio::time::Instant::now() + remaining_now());
        }
        Poll::Pending
    })
    .await
}

/// Result of one framework argument extraction boundary.
///
/// `None` means the reserved key was absent. Explicit options have already passed strict
/// model-facing deserialization (unknown fields including nested `description` are rejected);
/// the returned error is value-free and the internal description is resolved separately.
pub(crate) fn extract_background_options(
    arguments: &mut Map<String, Value>,
) -> Result<Option<BgTaskOptions>, &'static str> {
    let Some(value) = arguments.remove(BACKGROUND_TASK_ARGUMENT) else {
        return Ok(None);
    };
    let options: BgTaskOptions =
        serde_json::from_value(value).map_err(|_| "invalid bgtask options")?;
    Ok(Some(options))
}

/// Resolves the internal background task description from the original top-level description,
/// otherwise the invocation's nonblank presentation summary, otherwise the tool name.
pub(crate) fn resolve_background_description(
    original_description: Option<&str>,
    summary: Option<&str>,
    tool_name: &str,
) -> String {
    original_description
        .filter(|description| !description.trim().is_empty())
        .or_else(|| summary.filter(|summary| !summary.trim().is_empty()))
        .unwrap_or(tool_name)
        .to_string()
}

/// Builds resolved background options from the optional extracted model controls.
///
/// Omission uses `auto` and `always`; explicit controls already passed strict deserialization.
/// The resolved internal description is filled and validated before admission.
pub(crate) fn resolve_background_options(
    extracted: Option<BgTaskOptions>,
    original_description: Option<&str>,
    summary: Option<&str>,
    tool_name: &str,
) -> CoreResult<BgTaskOptions> {
    let description = resolve_background_description(original_description, summary, tool_name);
    let options = match extracted {
        Some(mut options) => {
            options.description = description;
            options
        }
        None => BgTaskOptions {
            mode: BgTaskMode::Auto,
            policy: BgTaskPolicy::Always,
            id: None,
            description,
        },
    };
    options.validate()?;
    Ok(options)
}

/// Whether the options explicitly request a background-capable mode.
///
/// Absent options are defaulted to plain foreground behavior when no owner is available;
/// explicit `foreground` is also a plain foreground request. Any explicit other mode requires an
/// owner when the background facility is enabled.
pub(crate) fn requests_background(options: &BgTaskOptions) -> bool {
    options.mode != BgTaskMode::Foreground
}

/// Whether the options explicitly request admission and transfer to background execution.
///
/// `Auto` is not an explicit background request: a disabled background facility runs it inline
/// in the foreground.
pub(crate) fn requests_explicit_background(options: &BgTaskOptions) -> bool {
    options.mode == BgTaskMode::Background
}

/// Resolved `BgTaskOwner` service for one caller scope with a synchronous handoff signal.
pub(crate) struct ResolvedOwner {
    inner: Arc<dyn BgTaskOwner>,
    transferred: Arc<AtomicBool>,
    foreground_voter: Arc<Mutex<Option<(ToolApprovalBatchMonitor, String)>>>,
}

impl ResolvedOwner {
    /// Resolves the owner installed on the caller-visible scope, if any.
    pub(crate) fn from_scope(scope: &Scope) -> Option<Self> {
        scope.service::<dyn BgTaskOwner>().map(|inner| Self {
            inner,
            transferred: Arc::new(AtomicBool::new(false)),
            foreground_voter: Arc::new(Mutex::new(None)),
        })
    }

    /// Detaches this invocation's batch foreground voter synchronously on transfer.
    pub(crate) fn set_foreground_voter(
        &self,
        monitor: ToolApprovalBatchMonitor,
        key: String,
    ) {
        *self
            .foreground_voter
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some((monitor, key));
    }

    /// Returns a delegating owner handle that records successful transfers.
    pub(crate) fn tracker(&self) -> Arc<dyn BgTaskOwner> {
        Arc::new(TrackingOwner {
            inner: Arc::clone(&self.inner),
            transferred: Arc::clone(&self.transferred),
            foreground_voter: Arc::clone(&self.foreground_voter),
        })
    }

    /// Whether a successful transfer happened for this invocation.
    pub(crate) fn transferred(&self) -> bool {
        self.transferred.load(Ordering::SeqCst)
    }

    /// Shared flag flipped synchronously on successful transfer, observable from the moved work.
    pub(crate) fn handoff_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.transferred)
    }
}

struct TrackingOwner {
    inner: Arc<dyn BgTaskOwner>,
    transferred: Arc<AtomicBool>,
    foreground_voter: Arc<Mutex<Option<(ToolApprovalBatchMonitor, String)>>>,
}

#[async_trait]
impl BgTaskOwner for TrackingOwner {
    fn delay(&self, duration: Duration) -> rcode_protocol::BgTaskDelay {
        self.inner.delay(duration)
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        self.inner.admit(caller_scope, invocation)
    }

    fn abandon_pending(&self, admission: &BgTaskAdmission) {
        self.inner.abandon_pending(admission);
    }

    fn transfer(
        &self,
        admission: BgTaskAdmission,
        invocation: BgTaskInvocation,
        work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        let ack = self.inner.transfer(admission, invocation, work)?;
        self.transferred.store(true, Ordering::SeqCst);
        if let Some((monitor, key)) = self
            .foreground_voter
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            monitor.remove(&key);
        }
        Ok(ack)
    }

    async fn state(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStatus>> {
        self.inner.state(caller_scope, task_id).await
    }

    async fn list(&self, caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>> {
        self.inner.list(caller_scope).await
    }

    async fn get(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        self.inner.get(caller_scope, task_id).await
    }

    async fn stop(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStopOutcome>> {
        self.inner.stop(caller_scope, task_id).await
    }

    async fn wait(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
    ) -> CoreResult<BgTaskWaitOutcome> {
        self.inner.wait(caller_scope, request).await
    }
}
