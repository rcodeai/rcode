//! Background terminal report persistence and acknowledgement settlement coordination.
//!
//! Spec: PROTO-API-01, PROTO-API-04, PROTO-API-06, PROTO-API-13, AGT-API-04, AGT-API-07
//!
//! `ReportStore` is owned per live session (`TaskBook::persistence`). Terminal background reports
//! are admitted through the shared injection delivery layer: a completion lane waits for the
//! original ordered batch acknowledgement to become durable (or deterministically abandoned), then
//! appends exactly one independent model-visible `Role::System` report through the retained
//! history write path and the same per-agent write fence shared with tool-call batches and
//! ordinary live injections, reconciles the append receipt, publishes the live projection, and
//! notifies the per-owner wake scheduler.
//!
//! The store never acquires a session lease: completion appends through the supplied
//! `SessionLeaseParticipant`'s already-admitted lease handle. Recovery runs once per agent on live
//! session admission, before live work exists, under the admission's held lease and uses the same
//! shared delivery path for recovered unknown outcomes.

use crate::injection::{HistoryWriteFence, MandatoryReportCommit};
use crate::runtime::{RuntimeCore, SessionHandle, SessionLeaseParticipant};
use crate::util::{lock_or_recover, now_ms};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, AgentId, BgTaskAck, BgTaskId, BgTaskOrigin, BgTaskReport, BgTaskStatus, DialogMessage,
    SessionId, SessionLease, Tool, ToolPresentation, BGTASK_WAKE_DELAY_MS_DEFAULT,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// Maximum UTF-8 bytes of the model-visible System report body.
pub(crate) const BGTASK_REPORT_CONTENT_MAX_BYTES: usize = 16 * 1024;
/// Maximum UTF-8 bytes of the report control ID or description echoed in the System body.
const BGTASK_REPORT_FIELD_MAX_BYTES: usize = 1_024;
const REPORT_TRUNCATION_MARKER: &str = "\n[output truncated]";

fn report_store_error(message: &str) -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: format!("background report store: {message}"),
    }
}

fn ack_not_committed_error() -> CoreError {
    report_store_error("acknowledgement batch did not commit")
}

/// Exact owning-context and original-invocation identity of one background task report.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReportKey {
    session_id: SessionId,
    agent_id: AgentId,
    turn_id: rcode_protocol::TurnId,
    execution_id: String,
    call_id: String,
    tool_name: String,
    is_root: bool,
    parent_execution_id: Option<String>,
    task_id: BgTaskId,
}

impl ReportKey {
    fn new(origin: &BgTaskOrigin, task_id: &BgTaskId) -> Self {
        Self {
            session_id: origin.session_id.clone(),
            agent_id: origin.agent_id.clone(),
            turn_id: origin.turn_id.clone(),
            execution_id: origin.execution_id.clone(),
            call_id: origin.call_id.clone(),
            tool_name: origin.tool_name.clone(),
            is_root: origin.is_root,
            parent_execution_id: origin.parent_execution_id.clone(),
            task_id: task_id.clone(),
        }
    }

    fn from_ack(ack: &BgTaskAck) -> Self {
        Self::new(&ack.origin, &ack.task_id)
    }

    fn from_report(report: &BgTaskReport) -> Self {
        Self::new(&report.origin, &report.task_id)
    }
}

type WakeSuppressedKey = (AgentId, BgTaskId);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AckOutcome {
    Pending,
    Settled,
    Abandoned,
}

struct AckEntry {
    outcome: watch::Sender<AckOutcome>,
}

impl AckEntry {
    fn new() -> Self {
        let (outcome, _) = watch::channel(AckOutcome::Pending);
        Self { outcome }
    }

    fn settle(&self) {
        self.outcome.send_modify(|state| {
            if *state == AckOutcome::Pending {
                *state = AckOutcome::Settled;
            }
        });
    }

    fn abandon(&self) {
        self.outcome.send_modify(|state| {
            if *state == AckOutcome::Pending {
                *state = AckOutcome::Abandoned;
            }
        });
    }

    fn subscribe(&self) -> watch::Receiver<AckOutcome> {
        self.outcome.subscribe()
    }
}

/// Context delivered once after a terminal report row is durably appended, published to live
/// projections, and handed to the owner-context wake scheduler.
///
/// Spec: PROTO-API-04, AGT-API-04, PROTO-API-13
pub(crate) struct ReportPublished<'a> {
    pub runtime: Arc<RuntimeCore>,
    pub handle: Arc<SessionHandle>,
    pub scope: Scope,
    pub report: &'a BgTaskReport,
    pub wake_delay_ms: u64,
    pub wake_suppressed: bool,
    pub presentation: &'a ToolPresentation,
}

#[derive(Default)]
struct ReportState {
    acks: HashMap<ReportKey, Arc<AckEntry>>,
    published: HashSet<ReportKey>,
    recovered_agents: HashSet<AgentId>,
    wake_suppressed: HashSet<WakeSuppressedKey>,
}

#[derive(Default)]
struct ReportInner {
    state: Mutex<ReportState>,
    fence: Arc<HistoryWriteFence>,
}

/// Per-session background report persistence coordinator.
///
/// Spec: PROTO-API-01, PROTO-API-04, AGT-API-04
#[derive(Clone, Default)]
pub(crate) struct ReportStore {
    inner: Arc<ReportInner>,
}

/// Completion authority for one mandatory report delivered through the shared injection layer.
struct ReportDeliveryCommit {
    store: ReportStore,
    key: ReportKey,
    report: BgTaskReport,
    lease: Arc<dyn SessionLease>,
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    scope: Scope,
    provider: Option<Arc<dyn Tool>>,
    /// Ordered report presentation identities consumed by a durably accepted backgrounded wait.
    consumed_report_execution_ids: Vec<String>,
    /// Wait invocation execution identity whose accepted receipt commits with this durable report.
    wait_receipt_execution_id: Option<String>,
    wake_delay_ms: u64,
    appended: AtomicBool,
}

impl MandatoryReportCommit for ReportDeliveryCommit {
    fn report(&self) -> &BgTaskReport {
        &self.report
    }

    fn is_committed(&self) -> bool {
        let committed = self.store.is_published(&self.key);
        if committed {
            if let Some(execution_id) = self.wait_receipt_execution_id.as_deref() {
                rcode_protocol::commit_bgtask_wait_receipt(&self.scope, execution_id);
            }
        }
        committed
    }

    fn mark_committed(&self, appended: bool) {
        lock_or_recover(&self.store.inner.state)
            .published
            .insert(self.key.clone());
        if appended {
            self.appended.store(true, Ordering::Release);
        }
        if let Some(execution_id) = self.wait_receipt_execution_id.as_deref() {
            rcode_protocol::commit_bgtask_wait_receipt(&self.scope, execution_id);
        }
    }

    fn was_appended(&self) -> bool {
        self.appended.load(Ordering::Acquire)
    }

    fn publish(self: Arc<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            if let Err(error) = crate::recovery::rebind_committed_report(
                &self.lease,
                &self.report.origin.session_id,
                &self.report.origin.agent_id,
                &self.report,
            )
            .await
            {
                tracing::warn!(
                    task = %self.report.task_id.0,
                    error = %error.diagnostic(),
                    "failed to rebind committed background report recovery boundary"
                );
            }
            let mut presentation = crate::tool_presentation::report_presentation(
                &self.report,
                self.provider.as_deref(),
            );
            if let Err(error) = presentation
                .set_consumed_report_execution_ids(self.consumed_report_execution_ids.clone())
            {
                tracing::warn!(
                    task = %self.report.task_id.0,
                    error = %error.diagnostic(),
                    "skipped invalid consumed report links on live report presentation"
                );
            }
            let published = ReportPublished {
                runtime: Arc::clone(&self.runtime),
                handle: Arc::clone(&self.handle),
                scope: self.scope.clone(),
                report: &self.report,
                wake_delay_ms: self.wake_delay_ms,
                wake_suppressed: self
                    .store
                    .wake_suppressed(&self.report.origin.agent_id, &self.report.task_id),
                presentation: &presentation,
            };
            crate::tool_presentation::publish_report(&published).await;
            crate::injection_wake::report_committed(&published);
        })
    }
}

impl ReportStore {
    /// Records that the original ordered tool batch containing `ack` is durably committed.
    ///
    /// Synchronous and idempotent. Must be called only after the entire ordered assistant and
    /// tool-result batch append drained.
    ///
    /// Spec: PROTO-API-01, AGT-API-04
    pub(crate) fn settled(&self, ack: &BgTaskAck) {
        let entry = self.ack_entry(&ReportKey::from_ack(ack));
        entry.settle();
    }

    /// Records that the acknowledgement row will never become durable.
    ///
    /// Releases a pending completion lane with an error instead of hanging forever. Synchronous
    /// and idempotent; the first authoritative `settled`/`ack_abandoned` signal wins.
    pub(crate) fn ack_abandoned(&self, ack: &BgTaskAck) {
        let entry = self.ack_entry(&ReportKey::from_ack(ack));
        entry.abandon();
    }

    /// Returns the shared per-agent history write fence used by tool batches, ordinary live
    /// injections, and mandatory durable reports.
    ///
    /// Spec: PROTO-API-01, PROTO-API-13, AGT-API-04
    pub(crate) fn history_fence(&self) -> Arc<HistoryWriteFence> {
        Arc::clone(&self.inner.fence)
    }

    /// Returns the per-agent async mutex serializing multi-message history write groups with
    /// background report appends.
    ///
    /// Foreground batches acquire this before writing an assistant tool-call message and hold it
    /// until the entire ordered tool-result batch is durable (including retained settlement
    /// writes). A report append takes the same gate, so no report can split a tool-call pair.
    ///
    /// Spec: PROTO-API-01, PROTO-API-13
    pub(crate) fn history_gate(&self, agent_id: &AgentId) -> Arc<tokio::sync::Mutex<()>> {
        self.inner.fence.gate(agent_id)
    }

    /// Marks that a result was consumed by management APIs, suppressing its extra wake.
    ///
    /// Report persistence is never suppressed.
    pub(crate) fn suppress_wake(&self, agent_id: &AgentId, task_id: &BgTaskId) {
        lock_or_recover(&self.inner.state)
            .wake_suppressed
            .insert((agent_id.clone(), task_id.clone()));
    }

    /// Whether the task's result was consumed before publication.
    pub(crate) fn wake_suppressed(&self, agent_id: &AgentId, task_id: &BgTaskId) -> bool {
        lock_or_recover(&self.inner.state)
            .wake_suppressed
            .contains(&(agent_id.clone(), task_id.clone()))
    }

    fn ack_entry(&self, key: &ReportKey) -> Arc<AckEntry> {
        let mut state = lock_or_recover(&self.inner.state);
        Arc::clone(
            state
                .acks
                .entry(key.clone())
                .or_insert_with(|| Arc::new(AckEntry::new())),
        )
    }

    fn is_published(&self, key: &ReportKey) -> bool {
        lock_or_recover(&self.inner.state).published.contains(key)
    }

    fn validate_owner_scope(
        scope: &Scope,
        session_id: &SessionId,
        report: &BgTaskReport,
    ) -> CoreResult<()> {
        report.validate()?;
        if report.origin.session_id != *session_id {
            return Err(report_store_error(
                "report origin belongs to another session",
            ));
        }
        let context = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| {
                report_store_error("report delivery requires an authenticated agent context scope")
            })?;
        if context.session_id != report.origin.session_id
            || context.agent_id != report.origin.agent_id
        {
            return Err(report_store_error(
                "report origin does not match the owner agent context",
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn delivery_commit(
        &self,
        runtime: Arc<RuntimeCore>,
        handle: Arc<SessionHandle>,
        scope: Scope,
        lease: Arc<dyn SessionLease>,
        report: BgTaskReport,
        provider: Option<Arc<dyn Tool>>,
        consumed_report_execution_ids: Vec<String>,
        wait_receipt_execution_id: Option<String>,
        wake_delay_ms: u64,
    ) -> Arc<ReportDeliveryCommit> {
        let key = ReportKey::from_report(&report);
        Arc::new(ReportDeliveryCommit {
            store: self.clone(),
            key,
            report,
            lease,
            runtime,
            handle,
            scope,
            provider,
            consumed_report_execution_ids,
            wait_receipt_execution_id,
            wake_delay_ms,
            appended: AtomicBool::new(false),
        })
    }

    /// Persists one terminal report exactly once after acknowledgement settlement.
    ///
    /// Consumes and explicitly releases `participant` on every exit. Mandatory terminal report
    /// settlement is independent of execution cancellation: session close cancels the task
    /// execution, but the observed terminal result still persists once its acknowledgement is
    /// durable. The acknowledgement is awaited before the shared history fence is taken so a
    /// foreground turn can hold the fence while its batch commits the acknowledgement without
    /// deadlocking. The participant stays retained through durable append, live publication and
    /// wake scheduling, then releases.
    ///
    /// Spec: PROTO-API-01, PROTO-API-04, AGT-API-04
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn complete(
        &self,
        runtime: Arc<RuntimeCore>,
        handle: Arc<SessionHandle>,
        report: BgTaskReport,
        scope: Scope,
        provider: Arc<dyn Tool>,
        consumed_report_execution_ids: Vec<String>,
        wait_receipt_execution_id: Option<String>,
        participant: SessionLeaseParticipant,
        private_grant: Option<crate::private_results::PrivateResultGrant>,
        wake_delay_ms: u64,
    ) -> CoreResult<()> {
        let key = ReportKey::from_report(&report);
        let lease = Arc::clone(participant.lease());
        let outcome = async move {
            Self::validate_owner_scope(&scope, &handle.session_id, &report)?;
            if self.is_published(&key) {
                if let Some(execution_id) = wait_receipt_execution_id.as_deref() {
                    rcode_protocol::commit_bgtask_wait_receipt(&scope, execution_id);
                }
                return Ok(());
            }
            let entry = self.ack_entry(&key);
            wait_for_ack(&entry).await?;
            let message = report_message_with_links(
                &report,
                &consumed_report_execution_ids,
                Some(provider.as_ref()),
            )?;
            let registry = scope.require_service::<crate::settlement::SettlementRegistry>()?;
            let commit = self.delivery_commit(
                runtime,
                handle,
                scope.clone(),
                Arc::clone(&lease),
                report,
                Some(provider),
                consumed_report_execution_ids,
                wait_receipt_execution_id,
                wake_delay_ms,
            );
            let agent_id = commit.report().origin.agent_id.clone();
            registry
                .append_mandatory_report(
                    &scope,
                    &lease,
                    self.history_fence(),
                    &agent_id,
                    message,
                    commit,
                )
                .await
        }
        .await;
        if let Some(grant) = private_grant {
            grant.revoke().await;
            drop(grant);
        }
        let release = participant.release().await;
        match (outcome, release) {
            (Ok(()), Ok(())) => Ok(()),
            (Ok(()), Err(error)) => Err(error),
            (Err(error), _) => Err(error),
        }
    }

    /// Converts durable acknowledgements without a matching terminal report into
    /// `OutcomeUnknown` reports once per agent per live session incarnation.
    ///
    /// Call on admission (before any live work for the agent and before seeding the task book)
    /// while holding the session lease. Existing valid reports are never duplicated; a failed
    /// call is safe to retry because the history is rescanned under the shared delivery fence.
    ///
    /// Spec: PROTO-API-01, AGT-API-04
    pub(crate) async fn recover_unresolved_on_admission(
        &self,
        scope: &Scope,
        lease: &Arc<dyn SessionLease>,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<BgTaskReport>> {
        let (runtime, handle) = report_runtime_and_handle(scope, session_id)?;
        self.recover_unresolved_for_owner(
            runtime,
            handle,
            scope,
            lease,
            session_id,
            agent_id,
        )
        .await
    }

    /// Recovers unresolved durable acknowledgements for one exact owner using the shared
    /// mandatory delivery path, including when attaching a stored session before the handle joins
    /// `runtime.sessions`.
    ///
    /// `scope` must carry an inherited `AGENT_CONTEXT` matching `agent_id` (and `handle` must be
    /// the live session handle for `session_id`). Recovered `OutcomeUnknown` rows never trigger an
    /// autonomous wake. Existing valid reports are never duplicated; failed calls are safe to
    /// retry because history is rescanned under the shared delivery fence.
    ///
    /// Spec: PROTO-API-01, AGT-API-04
    pub(crate) async fn recover_unresolved_for_owner(
        &self,
        runtime: Arc<RuntimeCore>,
        handle: Arc<SessionHandle>,
        scope: &Scope,
        lease: &Arc<dyn SessionLease>,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<BgTaskReport>> {
        if handle.session_id != *session_id {
            return Err(report_store_error(
                "report recovery handle belongs to another session",
            ));
        }
        if lock_or_recover(&self.inner.state)
            .recovered_agents
            .contains(agent_id)
        {
            return Ok(Vec::new());
        }
        let history = lease.load_messages(agent_id).await?;
        let reports =
            crate::recovery::unresolved_background_reports(session_id, agent_id, &history)?;
        if reports.is_empty() {
            lock_or_recover(&self.inner.state)
                .recovered_agents
                .insert(agent_id.clone());
            return Ok(Vec::new());
        }
        let registry = scope.require_service::<crate::settlement::SettlementRegistry>()?;
        let mut recovered = Vec::new();
        for report in reports {
            Self::validate_owner_scope(scope, session_id, &report)?;
            let message = report_message(&report)?;
            let commit = self.delivery_commit(
                Arc::clone(&runtime),
                Arc::clone(&handle),
                scope.clone(),
                Arc::clone(lease),
                report.clone(),
                None,
                Vec::new(),
                None,
                BGTASK_WAKE_DELAY_MS_DEFAULT,
            );
            registry
                .append_mandatory_report(
                    scope,
                    lease,
                    self.history_fence(),
                    agent_id,
                    message,
                    commit.clone(),
                )
                .await?;
            if commit.was_appended() {
                recovered.push(report);
            }
        }
        lock_or_recover(&self.inner.state)
            .recovered_agents
            .insert(agent_id.clone());
        Ok(recovered)
    }
}

fn report_runtime_and_handle(
    scope: &Scope,
    session_id: &SessionId,
) -> CoreResult<(Arc<RuntimeCore>, Arc<SessionHandle>)> {
    let binding = scope
        .service::<crate::runtime::RuntimeServiceBinding>()
        .ok_or_else(|| {
            CoreError::ServiceMissing(std::any::type_name::<crate::runtime::RuntimeServiceBinding>())
        })?;
    let runtime = binding.upgrade_for_roles()?;
    let handle = lock_or_recover(&runtime.sessions)
        .get(session_id)
        .cloned()
        .ok_or_else(|| report_store_error("session is not live for background report recovery"))?;
    Ok((runtime, handle))
}

async fn wait_for_ack(entry: &AckEntry) -> CoreResult<()> {
    let mut receiver = entry.subscribe();
    loop {
        let outcome = { *receiver.borrow() };
        match outcome {
            AckOutcome::Settled => return Ok(()),
            AckOutcome::Abandoned => return Err(ack_not_committed_error()),
            AckOutcome::Pending => {}
        }
        if receiver.changed().await.is_err() {
            return Err(ack_not_committed_error());
        }
    }
}

/// Builds the validated independent `Role::System` report message for durable history.
///
/// The private provenance extra holds the true result and accepted display data; the visible
/// body carries only control ID, description, terminal status, and bounded plain output. The
/// canonical `turn_injection` marker lets positional-aware provider projection place a labelled
/// user notice at the same position for providers without positional system injection while
/// preserving native continuation prefix canonicalization.
///
/// Spec: PROTO-API-01, PROTO-API-05, PROTO-API-13
pub(crate) fn report_message(report: &BgTaskReport) -> CoreResult<DialogMessage> {
    report.validate()?;
    let mut message = DialogMessage::system(report_content(report), now_ms());
    report.write_to_message(&mut message)?;
    if let Some(result) = &report.result {
        if !result.images.is_empty() {
            message.extra.insert(
                rcode_protocol::IMAGE_ATTACHMENTS_KEY.to_string(),
                serde_json::json!({
                    "version": 1,
                    "images": result.images,
                }),
            );
        }
    }
    let mut marker = serde_json::Map::new();
    marker.insert(
        "id".to_string(),
        serde_json::Value::String(report.task_id.as_str().to_string()),
    );
    marker.insert(
        "source_id".to_string(),
        serde_json::Value::String(
            crate::injection_projection::BACKGROUND_REPORT_SOURCE_ID.to_string(),
        ),
    );
    message.extra.insert(
        crate::injection_projection::TURN_INJECTION_KEY.to_string(),
        serde_json::Value::Object(marker),
    );
    Ok(message)
}

/// Builds the persisted report message with compact runtime-owned presentation metadata from the
/// shared report projection, including consumed report links when a backgrounded wait settled
/// with accepted consumption.
///
/// The model-visible System body and private report provenance remain unchanged; the compact
/// metadata is display-only, stripped from provider requests and preserved for replay hydration.
///
/// Spec: PROTO-API-13, AGT-API-04
fn report_message_with_links(
    report: &BgTaskReport,
    consumed_report_execution_ids: &[String],
    provider: Option<&dyn Tool>,
) -> CoreResult<DialogMessage> {
    let mut message = report_message(report)?;
    let Some(mut presentation) = ToolPresentation::from_bg_task_report(
        report,
        &report.origin.session_id,
        &report.origin.agent_id,
        provider,
    ) else {
        tracing::warn!(
            task = %report.task_id.0,
            "skipped invalid report presentation provenance for persisted report metadata"
        );
        return Ok(message);
    };
    if !consumed_report_execution_ids.is_empty() {
        if let Err(error) =
            presentation.set_consumed_report_execution_ids(consumed_report_execution_ids.to_vec())
        {
            tracing::warn!(
                task = %report.task_id.0,
                error = %error.diagnostic(),
                "skipped invalid consumed report links on persisted report metadata"
            );
            return Ok(message);
        }
    }
    if !presentation.write_report_replay_metadata(&mut message) {
        tracing::warn!(
            task = %report.task_id.0,
            "failed to write persisted report presentation metadata"
        );
    }
    Ok(message)
}

/// Builds the exact formatted header prefix of a model-visible terminal report.
///
/// Shared by report rendering and transferred delivery budget calculation so the available
/// output bytes always match the actual persisted header.
pub(crate) fn report_header(
    task_id: &BgTaskId,
    status: BgTaskStatus,
    description: &str,
) -> String {
    let mut content = String::new();
    content.push_str("Background task report\n");
    content.push_str("task: ");
    content.push_str(truncate_utf8_bytes(
        task_id.as_str(),
        BGTASK_REPORT_FIELD_MAX_BYTES,
    ));
    content.push('\n');
    content.push_str("status: ");
    content.push_str(status_label(status));
    content.push('\n');
    content.push_str("description: ");
    content.push_str(truncate_utf8_bytes(
        description.trim(),
        BGTASK_REPORT_FIELD_MAX_BYTES,
    ));
    content.push_str("\noutput:\n");
    content
}

/// Exact UTF-8 bytes available for report output after its formatted header.
pub(crate) fn report_body_budget(
    task_id: &BgTaskId,
    status: BgTaskStatus,
    description: &str,
) -> usize {
    BGTASK_REPORT_CONTENT_MAX_BYTES.saturating_sub(report_header(task_id, status, description).len())
}

/// Builds the bounded, safe model-visible body for one terminal report.
pub(crate) fn report_content(report: &BgTaskReport) -> String {
    let mut content = report_header(&report.task_id, report.status, &report.description);
    let output: String = match (report.status, report.result.as_ref()) {
        (BgTaskStatus::OutcomeUnknown, _) => {
            "Outcome unknown. No confirmed result was observed; the task was not replayed."
                .to_string()
        }
        (_, Some(result)) => result.output.clone(),
        (_, None) => "No confirmed output was recorded.".to_string(),
    };
    let remaining = BGTASK_REPORT_CONTENT_MAX_BYTES.saturating_sub(content.len());
    if output.len() <= remaining {
        content.push_str(&output);
        return content;
    }
    let marker_len = REPORT_TRUNCATION_MARKER.len();
    if remaining <= marker_len {
        content.push_str(truncate_utf8_bytes(&output, remaining));
        return content;
    }
    let bounded = remaining - marker_len;
    if let Some(locator_end) = leading_locator_end(&output) {
        if locator_end > bounded && locator_end <= remaining {
            content.push_str(truncate_utf8_bytes(&output, locator_end));
            return content;
        }
    }
    content.push_str(truncate_utf8_bytes(&output, bounded));
    content.push_str(REPORT_TRUNCATION_MARKER);
    content
}

/// End byte of a leading `artifact://ID` locator line when present.
fn leading_locator_end(output: &str) -> Option<usize> {
    if !output.starts_with("artifact://") {
        return None;
    }
    Some(
        output
            .find('\n')
            .map(|index| index + 1)
            .unwrap_or(output.len()),
    )
}

fn status_label(status: BgTaskStatus) -> &'static str {
    match status {
        BgTaskStatus::Running => "running",
        BgTaskStatus::Succeeded => "succeeded",
        BgTaskStatus::Failed => "failed",
        BgTaskStatus::Cancelled => "cancelled",
        BgTaskStatus::OutcomeUnknown => "outcome_unknown",
    }
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        AgentContextState, AgentMailbox, BgTaskOrigin, BgTaskPolicy, ContextMode, SessionMeta,
        SessionStore, ToolCallRequest, ToolCallResult, ToolDefinition, ToolResultDisplay, TurnId,
        WorkspacePolicy, BGTASK_RECORD_VERSION,
    };
    use crate::background::TaskBook;
    use crate::runtime::{root_agent_id, SessionInjections, SessionQuota, WorkerActivity};
    use std::time::Duration;

    struct StubTool;

    #[async_trait]
    impl Tool for StubTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "lookup".to_string(),
                description: "lookup".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            Ok("done".to_string())
        }
    }

    struct FailureReasonTool;

    #[async_trait]
    impl Tool for FailureReasonTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "lookup".to_string(),
                description: "lookup".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        fn display_id(&self) -> Option<&str> {
            Some("stable-display")
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            Ok("done".to_string())
        }

        fn render_result(
            &self,
            _call: &ToolCallRequest,
            _result: &ToolCallResult,
            _extra: Option<&serde_json::Map<String, serde_json::Value>>,
            _hook_rewritten: bool,
        ) -> Option<ToolResultDisplay> {
            Some(ToolResultDisplay {
                segments: vec![rcode_protocol::ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: "useful confirmed body".to_string(),
                    max_lines: None,
                }],
                header_suffix: None,
                failure_reason: Some("provider failure reason".to_string()),
            })
        }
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

    struct TestEnv {
        runtime: Arc<RuntimeCore>,
        handle: Arc<SessionHandle>,
        store: ReportStore,
        session_id: SessionId,
        agent_id: AgentId,
        scope: Scope,
        lease: Arc<dyn SessionLease>,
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
        .expect("install test settlement registry");
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("lease test session");
        runtime.prepare_worker_turn(&handle, &TurnId::new("turn-1"));
        runtime.set_worker_turn_lease(&handle, &TurnId::new("turn-1"), Some(Arc::clone(&lease)));
        let store = handle.background.persistence.clone();
        let scope = handle.agent_scope.fork_pinned();
        TestEnv {
            runtime,
            handle,
            store,
            session_id,
            agent_id,
            scope,
            lease,
        }
    }

    impl TestEnv {
        async fn history(&self) -> Vec<DialogMessage> {
            self.lease
                .load_messages(&self.agent_id)
                .await
                .expect("load test history")
        }

        async fn complete_report(
            &self,
            report: BgTaskReport,
            wake_delay_ms: u64,
        ) -> CoreResult<()> {
            let participant = self
                .runtime
                .acquire_worker_lease_participant(&self.handle)
                .expect("acquire test lease participant");
            self.store
                .complete(
                    Arc::clone(&self.runtime),
                    Arc::clone(&self.handle),
                    report,
                    self.scope.clone(),
                    Arc::new(StubTool),
                    Vec::new(),
                    None,
                    participant,
                    None,
                    wake_delay_ms,
                )
                .await
        }
    }

    fn session_agent() -> (SessionId, AgentId) {
        let session = SessionId::new("bg-session");
        let agent = AgentId::new("bg-session.agent-0");
        (session, agent)
    }

    fn make_ack(task_id: &str) -> BgTaskAck {
        let (session, agent) = session_agent();
        make_ack_origin(session, agent, task_id)
    }

    fn make_ack_for(env: &TestEnv, task_id: &str) -> BgTaskAck {
        make_ack_origin(env.session_id.clone(), env.agent_id.clone(), task_id)
    }

    fn make_ack_origin(session: SessionId, agent: AgentId, task_id: &str) -> BgTaskAck {
        BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new(task_id),
            description: "run lookup".to_string(),
            policy: BgTaskPolicy::Always,
            origin: BgTaskOrigin {
                session_id: session,
                agent_id: agent,
                turn_id: TurnId::new("turn-1"),
                execution_id: "exec-1".to_string(),
                call_id: "call-1".to_string(),
                tool_name: "lookup".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
        }
    }

    fn request() -> ToolCallRequest {
        ToolCallRequest {
            id: "call-1".to_string(),
            name: "lookup".to_string(),
            arguments: serde_json::Map::new(),
        }
    }

    fn report_from_ack(ack: &BgTaskAck, status: BgTaskStatus, output: &str) -> BgTaskReport {
        let result = (status == BgTaskStatus::Succeeded).then(|| ToolCallResult { call_id: ack.origin.call_id.clone(),
        name: ack.origin.tool_name.clone(),
        output: output.to_string(),
        is_error: false, truncated: false, images: Vec::new(),  });
        let report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: ack.task_id.clone(),
            description: ack.description.clone(),
            target: None,
            policy: ack.policy,
            status,
            origin: ack.origin.clone(),
            request: request(),
            result,
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(12),
        };
        report.validate().expect("valid report");
        report
    }

    fn tool_batch_with_ack(ack: &BgTaskAck) -> Vec<DialogMessage> {
        let call = request();
        let result = ack.tool_result();
        let mut tool_message = DialogMessage::tool_result(&result, 3);
        ack.write_to_message(&mut tool_message)
            .expect("ack writes to paired row");
        vec![
            DialogMessage::user("input", 1),
            DialogMessage::assistant("working", vec![call], 2),
            tool_message,
        ]
    }

    #[test]
    fn persisted_report_metadata_keeps_direct_failure_reason_without_body() {
        let ack = make_ack("job-failure-summary");
        let mut report = report_from_ack(&ack, BgTaskStatus::Failed, "");
        report.result = Some(ToolCallResult { call_id: ack.origin.call_id.clone(),
        name: ack.origin.tool_name.clone(),
        output: "{\"targets\":[{\"error\":\"structured detail\"}]}".to_string(),
        is_error: true, truncated: false, images: Vec::new(),  });
        report.display_eligible = true;
        report.display_id = Some("stable-display".to_string());
        report.validate().expect("valid failed report");
        let message = report_message_with_links(&report, &[], Some(&FailureReasonTool))
            .expect("failed report message");
        let metadata = message
            .extra
            .get(rcode_protocol::TOOL_PRESENTATION_KEY)
            .expect("persisted report metadata");
        assert_eq!(
            metadata.get("summary").and_then(serde_json::Value::as_str),
            Some("provider failure reason")
        );
        assert_eq!(
            metadata.get("failure_reason_trusted"),
            Some(&serde_json::json!(true))
        );
        assert!(metadata.get("content").is_none());
        let encoded = serde_json::to_string(metadata).expect("metadata json");
        assert!(!encoded.contains("useful confirmed body"));
        assert!(!encoded.contains("structured detail"));
    }

    #[tokio::test]
    async fn report_waits_for_ack_settlement_either_order_and_appends_once() {
        let env = test_env("bg-session").await;
        let ack = make_ack("job-wait");
        let report = report_from_ack(&ack, BgTaskStatus::Succeeded, "done");

        // Completion arrives before acknowledgement settlement.
        let append = tokio::spawn({
            let runtime = Arc::clone(&env.runtime);
            let handle = Arc::clone(&env.handle);
            let scope = env.scope.clone();
            let store = env.store.clone();
            let report = report.clone();
            async move {
                let participant = runtime
                    .acquire_worker_lease_participant(&handle)
                    .expect("acquire test lease participant");
                store
                    .complete(
                        runtime,
                        handle,
                        report,
                        scope,
                        Arc::new(StubTool),
                        Vec::new(),
                        None,
                        participant,
                        None,
                        BGTASK_WAKE_DELAY_MS_DEFAULT,
                    )
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(
            env.history().await.is_empty(),
            "report must wait for ack settlement"
        );
        env.store.settled(&ack);
        tokio::time::timeout(Duration::from_secs(1), append)
            .await
            .expect("settled ack releases report")
            .expect("task")
            .expect("complete report");
        let history = env.history().await;
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].role, rcode_protocol::Role::System);
        assert_eq!(history[0].bg_task_report(), Some(report.clone()));
        assert_eq!(
            history[0].extra.get(crate::injection_projection::TURN_INJECTION_KEY),
            Some(&serde_json::json!({"id": "job-wait", "source_id": "background_task"}))
        );

        // Duplicate completion is idempotent and appends nothing else.
        env.store.settled(&ack);
        env.complete_report(report.clone(), BGTASK_WAKE_DELAY_MS_DEFAULT)
            .await
            .expect("duplicate completion");
        assert_eq!(env.history().await.len(), 1);

        // Acknowledgement settled before completion also persists once.
        let ack_first = make_ack("job-settled-first");
        let report_first = report_from_ack(&ack_first, BgTaskStatus::Succeeded, "first");
        env.store.settled(&ack_first);
        env.complete_report(report_first.clone(), BGTASK_WAKE_DELAY_MS_DEFAULT)
            .await
            .expect("append after settled");
        let history = env.history().await;
        assert_eq!(history.len(), 2);
        assert_eq!(history[1].bg_task_report(), Some(report_first));
    }

    #[tokio::test]
    async fn abandoned_ack_never_appends_and_duplicate_signals_are_idempotent() {
        let env = test_env("bg-session").await;

        let abandoned = make_ack("job-abandoned");
        let report = report_from_ack(&abandoned, BgTaskStatus::Succeeded, "done");
        env.store.settled(&abandoned);
        env.store.ack_abandoned(&abandoned);
        env.store.settled(&abandoned);
        env.complete_report(report, BGTASK_WAKE_DELAY_MS_DEFAULT)
            .await
            .expect("settled acknowledgement wins");
        assert_eq!(env.history().await.len(), 1);

        let second = make_ack("job-second-abandoned");
        let second_report = report_from_ack(&second, BgTaskStatus::Succeeded, "done");
        env.store.ack_abandoned(&second);
        let error = env
            .complete_report(second_report, BGTASK_WAKE_DELAY_MS_DEFAULT)
            .await
            .expect_err("abandoned ack must not hang or append");
        assert!(error.to_string().contains("did not commit"));
        assert_eq!(env.history().await.len(), 1);
    }

    #[tokio::test]
    async fn pending_ack_waits_until_abandoned_without_hanging() {
        let env = test_env("bg-session").await;
        let ack = make_ack("job-pending-close");
        let report = report_from_ack(&ack, BgTaskStatus::Cancelled, "cancelled");

        let append = tokio::spawn({
            let runtime = Arc::clone(&env.runtime);
            let handle = Arc::clone(&env.handle);
            let scope = env.scope.clone();
            let store = env.store.clone();
            let report = report.clone();
            async move {
                let participant = runtime
                    .acquire_worker_lease_participant(&handle)
                    .expect("acquire test lease participant");
                store
                    .complete(
                        runtime,
                        handle,
                        report,
                        scope,
                        Arc::new(StubTool),
                        Vec::new(),
                        None,
                        participant,
                        None,
                        BGTASK_WAKE_DELAY_MS_DEFAULT,
                    )
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(env.history().await.is_empty());
        env.store.ack_abandoned(&ack);
        let error = tokio::time::timeout(Duration::from_secs(1), append)
            .await
            .expect("abandonment releases waiting completion")
            .expect("task")
            .expect_err("abandoned ack must not append");
        assert!(error.to_string().contains("did not commit"));
        assert!(env.history().await.is_empty());
    }

    #[tokio::test]
    async fn report_append_respects_the_per_agent_history_gate() {
        let env = test_env("bg-session").await;
        let ack = make_ack("job-gate");
        let report = report_from_ack(&ack, BgTaskStatus::Succeeded, "done");
        env.store.settled(&ack);

        let gate = env.store.history_gate(&env.agent_id);
        let guard = gate.clone().lock_owned().await;
        let append = tokio::spawn({
            let runtime = Arc::clone(&env.runtime);
            let handle = Arc::clone(&env.handle);
            let scope = env.scope.clone();
            let store = env.store.clone();
            let report = report.clone();
            async move {
                let participant = runtime
                    .acquire_worker_lease_participant(&handle)
                    .expect("acquire test lease participant");
                store
                    .complete(
                        runtime,
                        handle,
                        report,
                        scope,
                        Arc::new(StubTool),
                        Vec::new(),
                        None,
                        participant,
                        None,
                        BGTASK_WAKE_DELAY_MS_DEFAULT,
                    )
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(
            env.history().await.is_empty(),
            "report must wait for a held foreground history gate"
        );
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), append)
            .await
            .expect("gate release admits report")
            .expect("task")
            .expect("complete report");
        assert_eq!(env.history().await.len(), 1);
    }

    #[tokio::test]
    async fn recovery_converts_unresolved_ack_to_unknown_once_with_paired_request() {
        let env = test_env("bg-session").await;
        let ack = make_ack("job-recover");
        let mut history = tool_batch_with_ack(&ack);
        // Carry nonempty args to prove the paired assistant request is recovered.
        history[1].tool_calls[0]
            .arguments
            .insert("path".to_string(), serde_json::json!("README.md"));
        history[1].tool_calls[0].arguments.insert(
            rcode_protocol::BACKGROUND_TASK_ARGUMENT.to_string(),
            serde_json::json!({ "description": "run lookup" }),
        );
        for message in history {
            env.lease
                .append_message(&env.agent_id, message)
                .await
                .expect("seed history");
        }

        let recovered = env
            .store
            .recover_unresolved_on_admission(
                &env.scope,
                &env.lease,
                &env.session_id,
                &env.agent_id,
            )
            .await
            .expect("recover unresolved ack");
        assert_eq!(recovered.len(), 1);
        let report = &recovered[0];
        assert_eq!(report.status, BgTaskStatus::OutcomeUnknown);
        assert_eq!(report.task_id, ack.task_id);
        assert_eq!(report.result, None);
        assert!(!report.display_eligible);
        assert_eq!(
            report.request.arguments.get("path"),
            Some(&serde_json::json!("README.md"))
        );
        assert_eq!(
            report.request
                .arguments
                .get(rcode_protocol::BACKGROUND_TASK_ARGUMENT),
            None
        );
        let history = env.history().await;
        assert_eq!(history.len(), 4);
        let persisted_report = history[3].bg_task_report().expect("persisted unknown report");
        assert_eq!(&persisted_report, report);
        assert_eq!(
            history[3].extra.get(crate::injection_projection::TURN_INJECTION_KEY),
            Some(&serde_json::json!({"id": "job-recover", "source_id": "background_task"}))
        );
        let content = &history[3].content;
        assert!(content.contains("job-recover"));
        assert!(content.contains("outcome_unknown"));
        assert!(content.contains("not replayed"));

        // Once per agent per store incarnation: no duplicate after the first pass.
        let again = env
            .store
            .recover_unresolved_on_admission(
                &env.scope,
                &env.lease,
                &env.session_id,
                &env.agent_id,
            )
            .await
            .expect("second recovery");
        assert!(again.is_empty());
        assert_eq!(env.history().await.len(), 4);

        // A fresh store rescans history and still finds the existing report.
        let fresh = ReportStore::default();
        assert!(fresh
            .recover_unresolved_on_admission(
                &env.scope,
                &env.lease,
                &env.session_id,
                &env.agent_id,
            )
            .await
            .expect("fresh recovery")
            .is_empty());
        assert_eq!(env.history().await.len(), 4);
    }

    #[tokio::test]
    async fn attach_owner_recovery_materializes_unknown_without_live_session_entry() {
        let env = test_env("bg-attach").await;
        let ack = make_ack_for(&env, "job-attach");
        for message in tool_batch_with_ack(&ack) {
            env.lease
                .append_message(&env.agent_id, message)
                .await
                .expect("seed history");
        }
        let _ = lock_or_recover(&env.runtime.sessions).remove(&env.session_id);

        let recovered = env
            .store
            .recover_unresolved_for_owner(
                Arc::clone(&env.runtime),
                Arc::clone(&env.handle),
                &env.scope,
                &env.lease,
                &env.session_id,
                &env.agent_id,
            )
            .await
            .expect("attach owner recovery");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].status, BgTaskStatus::OutcomeUnknown);
        let history = env.history().await;
        assert_eq!(history.len(), 4);
        assert_eq!(history[3].bg_task_report(), Some(recovered[0].clone()));
    }

    #[tokio::test]
    async fn report_content_is_bounded_and_utf8_safe() {
        let ack = make_ack("job-big");
        let mut report = report_from_ack(&ack, BgTaskStatus::Succeeded, "");
        report.result.as_mut().expect("result").output = "€".repeat(20_000);
        let content = report_content(&report);
        assert!(content.len() <= BGTASK_REPORT_CONTENT_MAX_BYTES);
        assert!(content.contains("job-big"));
        assert!(content.contains("succeeded"));
        assert!(content.ends_with(REPORT_TRUNCATION_MARKER));
        assert!(content.is_char_boundary(content.len()));

        let unknown = report_from_ack(&ack, BgTaskStatus::OutcomeUnknown, "");
        let content = report_content(&unknown);
        assert!(content.contains("outcome_unknown"));
        assert!(content.len() <= BGTASK_REPORT_CONTENT_MAX_BYTES);

        let locator =
            "artifact://amber-fox-glow (tool: shell; completeness: complete)\n";
        report
            .result
            .as_mut()
            .expect("result")
            .output = format!("{locator}{}", "x".repeat(40_000));
        let content = report_content(&report);
        assert!(content.len() <= BGTASK_REPORT_CONTENT_MAX_BYTES);
        assert!(content.contains(locator));
        assert!(content.ends_with(REPORT_TRUNCATION_MARKER));

        let message = report_message(&report).expect("report message");
        assert_eq!(message.bg_task_report(), Some(report.clone()));
        assert_eq!(message.role, rcode_protocol::Role::System);
        assert_eq!(
            message.extra.get(crate::injection_projection::TURN_INJECTION_KEY),
            Some(&serde_json::json!({"id": "job-big", "source_id": "background_task"}))
        );
    }

    #[test]
    fn report_body_budget_matches_shared_header_after_field_truncation() {
        let ack = make_ack("job-budget");
        let long_description = "d".repeat(BGTASK_REPORT_FIELD_MAX_BYTES * 2);
        let header = report_header(&ack.task_id, BgTaskStatus::Succeeded, &long_description);
        assert_eq!(
            report_body_budget(&ack.task_id, BgTaskStatus::Succeeded, &long_description),
            BGTASK_REPORT_CONTENT_MAX_BYTES - header.len()
        );
        let mut report = report_from_ack(&ack, BgTaskStatus::Succeeded, "");
        report.description = long_description;
        report.result.as_mut().expect("result").output =
            "x".repeat(report_body_budget(
                &report.task_id,
                report.status,
                &report.description,
            ));
        let content = report_content(&report);
        assert!(content.starts_with(&header));
        assert_eq!(content.len(), BGTASK_REPORT_CONTENT_MAX_BYTES);
    }

    #[test]
    fn backgrounded_wait_report_metadata_preserves_consumed_links_and_model_content() {
        let ack = make_ack("job-wait");
        let report = report_from_ack(&ack, BgTaskStatus::Succeeded, "done");
        let links = vec![
            "bgtask-report:job-a@exec-1".to_string(),
            "bgtask-report:job-b@exec-2".to_string(),
        ];
        let message =
            report_message_with_links(&report, &links, None).expect("linked report message");
        assert_eq!(message.content, report_content(&report));
        assert_eq!(message.bg_task_report(), Some(report.clone()));
        assert_eq!(
            message
                .extra
                .get(rcode_protocol::TOOL_PRESENTATION_KEY)
                .and_then(|metadata| metadata.get("consumed_report_execution_ids"))
                .cloned(),
            Some(serde_json::json!(links))
        );

        let (session_id, _) = session_agent();
        let rows = ToolPresentation::history_indexed(&session_id, &[message]);
        assert_eq!(
            rows.get(&0)
                .expect("hydrated report presentation")
                .consumed_report_execution_ids,
            links
        );
    }

    #[tokio::test]
    async fn backgrounded_wait_report_commits_receipt_at_durable_append() {
        let env = test_env("bg-wait-commit").await;
        let ack = make_ack_for(&env, "job-wait-commit");
        let report = report_from_ack(&ack, BgTaskStatus::Succeeded, "done");
        env.store.settled(&ack);
        rcode_protocol::install_bgtask_wait_receipts(&env.scope);
        let committed = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        let committed_in = Arc::clone(&committed);
        let released_in = Arc::clone(&released);
        let receipt = rcode_protocol::BgTaskWaitReceipt::new(move |value| {
            if value {
                committed_in.store(true, Ordering::SeqCst);
            } else {
                released_in.store(true, Ordering::SeqCst);
            }
        });
        rcode_protocol::register_bgtask_wait_receipt(&env.scope, "wait-exec-1", receipt)
            .expect("register wait receipt");
        rcode_protocol::accept_bgtask_wait_receipt(&env.scope, "wait-exec-1");
        let links = vec!["bgtask-report:linked@exec-linked".to_string()];
        let participant = env
            .runtime
            .acquire_worker_lease_participant(&env.handle)
            .expect("participant");
        env.store
            .complete(
                Arc::clone(&env.runtime),
                Arc::clone(&env.handle),
                report.clone(),
                env.scope.clone(),
                Arc::new(StubTool),
                links.clone(),
                Some("wait-exec-1".to_string()),
                participant,
                None,
                BGTASK_WAKE_DELAY_MS_DEFAULT,
            )
            .await
            .expect("complete linked backgrounded wait report");

        assert!(committed.load(Ordering::SeqCst));
        assert!(!released.load(Ordering::SeqCst));
        assert_eq!(
            rcode_protocol::accepted_bgtask_wait_report_execution_ids(
                &env.scope,
                "wait-exec-1"
            ),
            None
        );
        let history = env.history().await;
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].content, report_content(&report));
        assert_eq!(
            history[0]
                .extra
                .get(rcode_protocol::TOOL_PRESENTATION_KEY)
                .and_then(|metadata| metadata.get("consumed_report_execution_ids"))
                .cloned(),
            Some(serde_json::json!(links))
        );
    }
}
