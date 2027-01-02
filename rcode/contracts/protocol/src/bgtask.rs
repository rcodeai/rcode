//! Background tool task options, durable acknowledgement/report records, scoped owner service,
//! and the per-invocation transfer helper.
//!
//! Spec: PROTO-API-01, PROTO-API-04, PROTO-API-06, PROTO-API-13, CTR-API-02

use crate::{
    keys, AgentId, ApprovalWaitTracker, DialogMessage, Role, SessionId, Tool, ToolCallRequest,
    ToolCallResult, ToolPresentation, ToolPresentationHandle, ToolPresentationStatus, TurnId,
    TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES,
};
use rcode_core::{CoreError, CoreResult, Scope, StateKey};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

/// Current schema version of `DialogMessage.extra[BGTASK_KEY]` and
/// `DialogMessage.extra[BGTASK_REPORT_KEY]`.
///
/// Spec: PROTO-API-01
pub const BGTASK_RECORD_VERSION: u32 = 1;

/// Reserved runtime-only `DialogMessage.extra` key for the paired background acknowledgement.
///
/// Spec: PROTO-API-01
pub const BGTASK_KEY: &str = "bgtask";

/// Reserved runtime-only `DialogMessage.extra` key for terminal background report provenance.
///
/// Spec: PROTO-API-01, PROTO-API-13
pub const BGTASK_REPORT_KEY: &str = "bgtask_report";

/// Reserved runtime-only extra keys that never enter model input, hooks, cache fingerprints, or
/// public projections.
///
/// Spec: PROTO-API-01, PROTO-API-05
pub const BGTASK_PRIVATE_EXTRA_KEYS: &[&str] = &[BGTASK_KEY, BGTASK_REPORT_KEY];

/// Default transfer threshold for `BgTaskMode::Auto`, in milliseconds.
///
/// Spec: TOOL-API-02
pub const BGTASK_AUTO_AFTER_MS_DEFAULT: u64 = 120_000;

/// Default trailing-edge owner wake quiet window, in milliseconds.
///
/// Spec: TOOL-API-02
pub const BGTASK_WAKE_DELAY_MS_DEFAULT: u64 = 5_000;

/// Prefix of a terminal report's separate stable presentation execution identity.
///
/// Spec: PROTO-API-13
pub const BGTASK_REPORT_EXECUTION_PREFIX: &str = "bgtask-report:";

/// Builds the independent report presentation identity for one task invocation identity.
///
/// Spec: PROTO-API-13
fn report_execution_id(task_id: &BgTaskId, origin: &BgTaskOrigin) -> String {
    format!(
        "{}{}@{}",
        BGTASK_REPORT_EXECUTION_PREFIX, task_id.0, origin.execution_id
    )
}

fn bgtask_error(message: &str) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: format!("invalid background task metadata: {message}"),
    }
}

fn is_blank(value: &str) -> bool {
    value.trim().is_empty()
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn provider_extra_within_budget(extra: &Map<String, Value>) -> bool {
    serde_json::to_vec(extra)
        .map_or(false, |bytes| bytes.len() <= TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES)
}

/// Captures the resolved tool provider's optional stable display identity for one report.
///
/// Empty identities and provider panics yield `None`, matching the shared presentation callback
/// containment rules. Callbacks run without locks; this helper performs no I/O or mutation.
///
/// Spec: PROTO-API-13
pub fn capture_bgtask_display_id(provider: &dyn Tool) -> Option<String> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        provider.display_id().map(str::to_string)
    })) {
        Ok(Some(display_id)) if !display_id.is_empty() => Some(display_id),
        _ => None,
    }
}

/// Removes every runtime-only background task extra key from a message extra map.
///
/// Returns `true` when at least one reserved key was removed. Unrelated entries are preserved.
///
/// Spec: PROTO-API-01, PROTO-API-05
pub fn strip_bgtask_extra(extra: &mut Map<String, Value>) -> bool {
    let mut removed = false;
    for key in BGTASK_PRIVATE_EXTRA_KEYS {
        removed |= extra.remove(*key).is_some();
    }
    removed
}

/// Transfer behavior requested for one tool invocation.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BgTaskMode {
    /// Transfer the same invocation when `BgTaskDelays::auto_after_ms` elapses.
    #[default]
    Auto,
    /// Never transfer; the caller waits for the real result.
    Foreground,
    /// Transfer immediately before polling.
    Background,
}

/// Wake policy for a completed background task. Policy gates wake continuation only; the durable
/// report is persisted for every policy.
///
/// Spec: PROTO-API-04, AGT-API-04
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BgTaskPolicy {
    /// Wake on every terminal outcome.
    #[default]
    Always,
    /// Wake only on unsuccessful terminal outcomes.
    OnFailure,
    /// Never perform an automatic continuation wake.
    Never,
}

impl BgTaskPolicy {
    /// Whether this policy permits an automatic continuation wake for `status`.
    /// `Running` is never eligible.
    pub fn wakes(self, status: BgTaskStatus) -> bool {
        if !status.is_terminal() {
            return false;
        }
        match self {
            Self::Always => true,
            Self::OnFailure => !matches!(status, BgTaskStatus::Succeeded),
            Self::Never => false,
        }
    }
}

/// Reserved `bgtask` tool option object with its resolved internal task description.
///
/// Model-facing deserialization accepts only optional nonblank `id`, `mode` and `policy`;
/// unknown fields including a nested `description` are rejected. Missing `mode` and `policy`
/// default to `Auto` and `Always`. The internal `description` field is resolved by the executor
/// from the invocation's top-level description, otherwise the invocation summary or tool name,
/// and must be nonblank before [`BgTaskOptions::validate`] and storage/replay use.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BgTaskOptions {
    pub mode: BgTaskMode,
    pub policy: BgTaskPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub description: String,
}

fn deserialize_present_id<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    String::deserialize(deserializer).map(Some)
}

impl BgTaskOptions {
    /// Validates the nonblank description and optional explicit control ID.
    pub fn validate(&self) -> CoreResult<()> {
        if is_blank(&self.description) {
            return Err(bgtask_error("description must not be blank"));
        }
        if self.id.as_deref().is_some_and(is_blank) {
            return Err(bgtask_error("id must not be blank"));
        }
        Ok(())
    }
}

impl<'de> Deserialize<'de> for BgTaskOptions {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            #[serde(default)]
            mode: BgTaskMode,
            #[serde(default)]
            policy: BgTaskPolicy,
            #[serde(default, deserialize_with = "deserialize_present_id")]
            id: Option<String>,
        }

        let document = Document::deserialize(deserializer)?;
        if document.id.as_deref().is_some_and(is_blank) {
            return Err(serde::de::Error::custom("id must not be blank"));
        }
        Ok(Self {
            mode: document.mode,
            policy: document.policy,
            id: document.id,
            description: String::new(),
        })
    }
}

/// Pinned transfer and owner-wake timing values.
///
/// These control Auto transfer and trailing-edge owner wake debounce, never hard execution
/// deadlines.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskDelays {
    #[serde(default = "default_auto_after_ms")]
    pub auto_after_ms: u64,
    #[serde(default = "default_wake_delay_ms")]
    pub wake_delay_ms: u64,
}

fn default_auto_after_ms() -> u64 {
    BGTASK_AUTO_AFTER_MS_DEFAULT
}

fn default_wake_delay_ms() -> u64 {
    BGTASK_WAKE_DELAY_MS_DEFAULT
}

impl Default for BgTaskDelays {
    fn default() -> Self {
        Self {
            auto_after_ms: BGTASK_AUTO_AFTER_MS_DEFAULT,
            wake_delay_ms: BGTASK_WAKE_DELAY_MS_DEFAULT,
        }
    }
}

/// Durable control identity of one background task within one agent context.
///
/// Independent of `ToolCallRequest::id`; generated as `toolname-count` when omitted.
///
/// Spec: PROTO-API-04, PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BgTaskId(pub String);

impl BgTaskId {
    /// Wraps any string-like value as a background task control ID.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the exact control ID text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Builds the `toolname-count` generated control ID form.
    pub fn generated(tool_name: &str, count: u64) -> Self {
        Self(format!("{tool_name}-{count}"))
    }

    /// Rejects blank control IDs.
    pub fn validate(&self) -> CoreResult<()> {
        if is_blank(&self.0) {
            return Err(bgtask_error("control id must not be blank"));
        }
        Ok(())
    }
}

impl std::fmt::Display for BgTaskId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Durable terminal or running state of one background task.
///
/// Unresolved work after restart is `OutcomeUnknown` and is never replayed.
///
/// Spec: PROTO-API-01, PROTO-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BgTaskStatus {
    Running,
    Succeeded,
    Failed,
    Cancelled,
    OutcomeUnknown,
}

impl BgTaskStatus {
    /// Whether the status is terminal.
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }

    /// Maps a task status onto the shared tool-presentation lifecycle status.
    ///
    /// Spec: PROTO-API-13
    pub fn presentation_status(self) -> ToolPresentationStatus {
        match self {
            Self::Running => ToolPresentationStatus::Running,
            Self::Succeeded => ToolPresentationStatus::Succeeded,
            Self::Failed => ToolPresentationStatus::Failed,
            Self::Cancelled => ToolPresentationStatus::Cancelled,
            Self::OutcomeUnknown => ToolPresentationStatus::OutcomeUnknown,
        }
    }
}

/// Original session/agent/turn/execution/invocation context of one transferred tool call.
///
/// Spec: PROTO-API-01, PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskOrigin {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub execution_id: String,
    pub call_id: String,
    pub tool_name: String,
    pub is_root: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_execution_id: Option<String>,
}

impl BgTaskOrigin {
    /// Captures the invocation origin from its captured presentation snapshot.
    pub fn from_presentation(presentation: &ToolPresentation) -> Self {
        Self {
            session_id: presentation.session_id.clone(),
            agent_id: presentation.agent_id.clone(),
            turn_id: presentation.turn_id.clone(),
            execution_id: presentation.execution_id.clone(),
            call_id: presentation.call_id.clone(),
            tool_name: presentation.name.clone(),
            is_root: presentation.is_root,
            parent_execution_id: presentation.parent_execution_id.clone(),
        }
    }

    /// Validates execution/invocation linkage and root/child parent shape.
    pub fn validate(&self) -> CoreResult<()> {
        if self.execution_id.is_empty() || self.call_id.is_empty() || self.tool_name.is_empty() {
            return Err(bgtask_error("origin identity must not be empty"));
        }
        let parent_valid = if self.is_root {
            self.parent_execution_id.is_none()
        } else {
            match self.parent_execution_id.as_deref() {
                None => true,
                Some(parent) => !parent.is_empty() && parent != self.execution_id,
            }
        };
        if !parent_valid {
            return Err(bgtask_error("invalid origin parent linkage"));
        }
        Ok(())
    }

    /// Whether the captured presentation still matches this exact origin.
    pub fn matches_presentation(&self, presentation: &ToolPresentation) -> bool {
        self.session_id == presentation.session_id
            && self.agent_id == presentation.agent_id
            && self.turn_id == presentation.turn_id
            && self.execution_id == presentation.execution_id
            && self.call_id == presentation.call_id
            && self.tool_name == presentation.name
            && self.is_root == presentation.is_root
            && self.parent_execution_id == presentation.parent_execution_id
    }
}

/// One background-capable tool invocation passed to the transfer helper.
///
/// `request` is the provider-visible original request with the reserved `bgtask` control removed;
/// the original top-level `description` is retained for presentation, background identity and
/// replay. `presentation` is the captured per-invocation handle, and `provider` is the resolved
/// tool used for result rendering and stable display identity.
///
/// Spec: PROTO-API-04, PROTO-API-13
#[derive(Clone)]
pub struct BgTaskInvocation {
    pub request: ToolCallRequest,
    pub options: BgTaskOptions,
    pub delays: BgTaskDelays,
    pub presentation: ToolPresentationHandle,
    pub provider: Arc<dyn Tool>,
}

impl BgTaskInvocation {
    /// Builds an invocation descriptor from the per-call captured values.
    pub fn new(
        request: ToolCallRequest,
        options: BgTaskOptions,
        delays: BgTaskDelays,
        presentation: ToolPresentationHandle,
        provider: Arc<dyn Tool>,
    ) -> Self {
        Self {
            request,
            options,
            delays,
            presentation,
            provider,
        }
    }

    /// Returns the validated origin derived from the captured presentation.
    pub fn origin(&self) -> CoreResult<BgTaskOrigin> {
        let snapshot = self.presentation.snapshot();
        if snapshot.call_id != self.request.id || snapshot.name != self.request.name {
            return Err(bgtask_error(
                "invocation does not match captured presentation identity",
            ));
        }
        let origin = BgTaskOrigin::from_presentation(&snapshot);
        origin.validate()?;
        Ok(origin)
    }

    /// Validates the options, request identity, and captured running presentation.
    pub fn validate(&self) -> CoreResult<()> {
        self.options.validate()?;
        if self.request.id.is_empty() || self.request.name.is_empty() {
            return Err(bgtask_error("invocation request identity must not be empty"));
        }
        let snapshot = self.presentation.snapshot();
        if snapshot.status != ToolPresentationStatus::Running {
            return Err(bgtask_error("invocation presentation is not running"));
        }
        self.origin()?;
        Ok(())
    }
}

/// A pending atomic admission and its supervised invocation scope.
///
/// `scope` keeps the caller's lookup lineage and pinned configuration while deriving cancellation
/// from the session ancestor. The current task identity is bound under
/// `keys::BGTASK_CURRENT_TASK`. Pending admissions are not visible to list/get/wait until
/// transferred.
///
/// Spec: PROTO-API-04, PROTO-API-06, CTR-API-02
#[derive(Clone)]
pub struct BgTaskAdmission {
    pub task_id: BgTaskId,
    pub origin: BgTaskOrigin,
    pub scope: Scope,
}

impl BgTaskAdmission {
    /// Builds a pending admission returned by [`BgTaskOwner::admit`].
    pub fn new(task_id: BgTaskId, origin: BgTaskOrigin, scope: Scope) -> Self {
        Self {
            task_id,
            origin,
            scope,
        }
    }
}

/// Boxed supervised invocation future returning the ordinary real tool result.
pub type BgTaskFuture = Pin<Box<dyn Future<Output = ToolCallResult> + Send + 'static>>;

/// Factory that receives the admitted supervised scope and builds the invocation future.
pub type BgTaskFactory = Box<dyn FnOnce(Scope) -> BgTaskFuture + Send + 'static>;

/// One-shot settlement callback carried alongside work.
///
/// It receives the execution scope, the winning [`ToolCallResult`], and the actual available
/// report-body budget for transferred delivery (`Some`), otherwise `None`. It returns the final
/// future; after delivery wins, later cancellation cannot retroactively replace the result.
///
/// Spec: PROTO-API-04
pub type BgTaskDelivery =
    Box<dyn FnOnce(Scope, ToolCallResult, Option<usize>) -> BgTaskFuture + Send + 'static>;

/// Host-runtime timer future used by Auto transfer without coupling Protocol to a runtime.
pub type BgTaskDelay = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Owned work handed to the transfer helper or owner service.
///
/// Spec: PROTO-API-04
pub enum BgTaskWork {
    /// An already-running future. For `Auto`/`Background` modes it must already be built with a
    /// supervised scope; prefer [`BgTaskWork::Factory`] so the admission scope is used.
    Future(BgTaskFuture),
    /// A factory invoked with the admitted supervised invocation scope.
    Factory(BgTaskFactory),
    /// A factory plus one-shot settlement callback to invoke only for the winning result.
    SettlingFactory(BgTaskFactory, BgTaskDelivery),
    /// An already-running future plus one-shot settlement callback to invoke only for the
    /// winning result.
    SettlingFuture(BgTaskFuture, BgTaskDelivery),
}

impl BgTaskWork {
    /// Instantiates the work under `scope` and returns its future and optional settlement callback.
    ///
    /// Downstream owners invoke the callback only for the winning, identity-validated result,
    /// with the actual report-body budget for transferred delivery. Drop it uninvolved on
    /// cancellation, admission or transfer failure, panic, or identity mismatch.
    ///
    /// Spec: PROTO-API-04
    pub fn into_parts(self, scope: Scope) -> (BgTaskFuture, Option<BgTaskDelivery>) {
        match self {
            BgTaskWork::Future(future) => (future, None),
            BgTaskWork::Factory(factory) => (factory(scope), None),
            BgTaskWork::SettlingFactory(factory, delivery) => (factory(scope), Some(delivery)),
            BgTaskWork::SettlingFuture(future, delivery) => (future, Some(delivery)),
        }
    }
}

/// Cause of one background transfer, reflected only in the paired model-visible receipt text.
///
/// Never serialized into `DialogMessage.extra` or persisted as a task field: durable history keeps
/// the reason-specific text on the paired `Role::Tool` row's content while the extra record keeps
/// its exact versioned schema.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BgTaskTransferReason {
    /// Explicit `bgtask.mode = "background"` request.
    ExplicitBackground,
    /// Auto transfer before polling because `auto_after_ms` is zero.
    AutoImmediate,
    /// Auto transfer after an ordinary full threshold elapsed with no pending approval.
    AutoThreshold,
    /// Auto transfer because the threshold elapsed while a user approval was still pending.
    AutoApprovalPending,
}

/// Durable acknowledgement record stored at `DialogMessage.extra[BGTASK_KEY]`.
///
/// It settles the original paired `Role::Tool` row as a background handoff acknowledgement and
/// never carries the final result.
///
/// Spec: PROTO-API-01, PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskAck {
    pub version: u32,
    pub task_id: BgTaskId,
    pub description: String,
    pub policy: BgTaskPolicy,
    pub origin: BgTaskOrigin,
}

impl BgTaskAck {
    /// Validates version, control identity, description, policy metadata, and origin linkage.
    pub fn validate(&self) -> CoreResult<()> {
        if self.version != BGTASK_RECORD_VERSION {
            return Err(bgtask_error("unsupported acknowledgement version"));
        }
        self.task_id.validate()?;
        if is_blank(&self.description) {
            return Err(bgtask_error("description must not be blank"));
        }
        self.origin.validate()?;
        Ok(())
    }

    /// Whether this acknowledgement belongs on the supplied paired tool message.
    pub fn is_valid_for_message(&self, message: &DialogMessage) -> bool {
        message.role == Role::Tool
            && message.tool_calls.is_empty()
            && message.tool_call_id.as_deref() == Some(self.origin.call_id.as_str())
    }

    /// Builds the ordinary paired acknowledgement result for the original invocation row.
    ///
    /// The acknowledgement carries no final result, is non-error, and is never truncated here.
    /// Uses the ordinary Auto timeout receipt text; reason-aware callers pass the recorded
    /// [`BgTaskTransferReason`] to [`BgTaskAck::tool_result_for_reason`].
    ///
    /// Spec: PROTO-API-01, PROTO-API-13, PROTO-API-04
    pub fn tool_result(&self) -> ToolCallResult {
        self.tool_result_for_reason(BgTaskTransferReason::AutoThreshold)
    }

    /// Builds the paired acknowledgement result with explicit transfer-cause text.
    ///
    /// Only [`BgTaskTransferReason::AutoApprovalPending`] states that Auto timed out while waiting
    /// for user approval rather than a stalled execution; none suggests retrying or includes
    /// approval contents.
    pub fn tool_result_for_reason(&self, reason: BgTaskTransferReason) -> ToolCallResult {
        let output = match reason {
            BgTaskTransferReason::ExplicitBackground => format!(
                "Background task `{}` started (explicit background request): {}",
                self.task_id.0, self.description
            ),
            BgTaskTransferReason::AutoImmediate => format!(
                "Background task `{}` started (immediate Auto handoff, zero delay): {}",
                self.task_id.0, self.description
            ),
            BgTaskTransferReason::AutoThreshold => format!(
                "Background task `{}` moved to background after Auto timeout elapsed: {}",
                self.task_id.0, self.description
            ),
            BgTaskTransferReason::AutoApprovalPending => format!(
                "Background task `{}` moved to background: Auto timeout while waiting for user approval, not a stalled execution: {}",
                self.task_id.0, self.description
            ),
        };
        ToolCallResult {
            call_id: self.origin.call_id.clone(),
            name: self.origin.tool_name.clone(),
            output,
            is_error: false,
            truncated: false,
            images: Vec::new(),
        }
    }

    /// Validates and writes this acknowledgement into the paired tool message's reserved extra key.
    pub fn write_to_message(&self, message: &mut DialogMessage) -> CoreResult<()> {
        self.validate()?;
        if !self.is_valid_for_message(message) {
            return Err(bgtask_error(
                "acknowledgement message does not match the original invocation",
            ));
        }
        let value = serde_json::to_value(self)
            .map_err(|_| bgtask_error("acknowledgement cannot be serialized"))?;
        message.extra.insert(BGTASK_KEY.to_string(), value);
        Ok(())
    }

    /// Strictly decodes a valid acknowledgement from its paired tool message.
    pub fn from_message(message: &DialogMessage) -> Option<Self> {
        let value = message.extra.get(BGTASK_KEY)?;
        let ack: Self = serde_json::from_value(value.clone()).ok()?;
        ack.validate().ok()?;
        ack.is_valid_for_message(message).then_some(ack)
    }
}

/// Durable terminal report provenance stored at `DialogMessage.extra[BGTASK_REPORT_KEY]`.
///
/// The separate model-visible `Role::System` message carries control ID, description, status, and
/// bounded output; this record binds the original request, true result, accepted provider extra,
/// and display identity so live replay and in-place display can run the same result callback on
/// the report only. Rendered Markdown is never persisted.
///
/// Spec: PROTO-API-01, PROTO-API-13
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskReport {
    pub version: u32,
    pub task_id: BgTaskId,
    pub description: String,
    /// Compact display-only operation target captured from the original invocation presentation.
    ///
    /// Omitted when absent and preserved through report projection and replay metadata.
    ///
    /// Spec: PROTO-API-13
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub policy: BgTaskPolicy,
    pub status: BgTaskStatus,
    pub origin: BgTaskOrigin,
    /// Original provider-visible invocation request.
    pub request: ToolCallRequest,
    /// Confirmed true result; absent for an unobserved/unknown outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<ToolCallResult>,
    /// Accepted provider display object, retained privately for result rendering only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_extra: Option<Map<String, Value>>,
    /// Whether a confirmed outcome may resolve the provider display callback.
    pub display_eligible: bool,
    /// Provider's optional stable display identity, bound to `provider_extra`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_id: Option<String>,
    /// Whether before/after hooks actually changed this invocation's arguments or outcome.
    ///
    /// Retained for replay rewrite notices; omitted when false.
    #[serde(default, skip_serializing_if = "is_false")]
    pub hook_rewritten: bool,
    /// Monotonic execution duration in milliseconds when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

impl BgTaskReport {
    /// Validates version, terminal status, origin/request/result linkage, and private display
    /// provenance.
    pub fn validate(&self) -> CoreResult<()> {
        if self.version != BGTASK_RECORD_VERSION {
            return Err(bgtask_error("unsupported report version"));
        }
        self.task_id.validate()?;
        if is_blank(&self.description) {
            return Err(bgtask_error("description must not be blank"));
        }
        if !self.status.is_terminal() {
            return Err(bgtask_error("report status must be terminal"));
        }
        self.origin.validate()?;
        if self.request.id.is_empty() || self.request.name.is_empty() {
            return Err(bgtask_error("original request identity must not be empty"));
        }
        if self.request.id != self.origin.call_id || self.request.name != self.origin.tool_name {
            return Err(bgtask_error(
                "original request does not match report origin",
            ));
        }
        if let Some(result) = &self.result {
            if result.call_id != self.request.id || result.name != self.request.name {
                return Err(bgtask_error("result does not match original request"));
            }
        }
        if self.display_eligible && self.result.is_none() {
            return Err(bgtask_error(
                "display eligibility requires a confirmed result",
            ));
        }
        if let Some(display_id) = &self.display_id {
            if display_id.is_empty() {
                return Err(bgtask_error("display id must not be empty"));
            }
            if !self.display_eligible {
                return Err(bgtask_error(
                    "display id requires display eligibility",
                ));
            }
        }
        if self.status == BgTaskStatus::OutcomeUnknown
            && (self.result.is_some()
                || self.display_eligible
                || self.provider_extra.is_some()
                || self.display_id.is_some())
        {
            return Err(bgtask_error(
                "unknown outcome must not carry a result or display provenance",
            ));
        }
        if let Some(extra) = &self.provider_extra {
            if !self.display_eligible || self.display_id.is_none() {
                return Err(bgtask_error(
                    "provider extra requires display eligibility and a stable display id",
                ));
            }
            if !provider_extra_within_budget(extra) {
                return Err(bgtask_error(
                    "provider extra exceeds the compact JSON byte budget",
                ));
            }
        }
        Ok(())
    }

    /// Whether this report belongs on an independent model-visible system message.
    pub fn is_valid_for_message(&self, message: &DialogMessage) -> bool {
        message.role == Role::System
            && message.tool_calls.is_empty()
            && message.tool_call_id.is_none()
    }

    /// Separate stable presentation identity bound to the original execution and task ID.
    ///
    /// Spec: PROTO-API-13
    pub fn presentation_execution_id(&self) -> String {
        report_execution_id(&self.task_id, &self.origin)
    }

    /// Shared tool-presentation lifecycle status for the report row.
    ///
    /// Spec: PROTO-API-13
    pub fn presentation_status(&self) -> ToolPresentationStatus {
        self.status.presentation_status()
    }

    /// Validates and writes this report into its separate system message's reserved extra key.
    pub fn write_to_message(&self, message: &mut DialogMessage) -> CoreResult<()> {
        self.validate()?;
        if !self.is_valid_for_message(message) {
            return Err(bgtask_error(
                "report message must be an independent system message",
            ));
        }
        let value = serde_json::to_value(self)
            .map_err(|_| bgtask_error("report cannot be serialized"))?;
        message.extra.insert(BGTASK_REPORT_KEY.to_string(), value);
        Ok(())
    }

    /// Strictly decodes a valid report from its independent system message.
    pub fn from_message(message: &DialogMessage) -> Option<Self> {
        let value = message.extra.get(BGTASK_REPORT_KEY)?;
        let report: Self = serde_json::from_value(value.clone()).ok()?;
        report.validate().ok()?;
        report.is_valid_for_message(message).then_some(report)
    }
}

impl DialogMessage {
    /// Returns the strictly validated background acknowledgement on a paired tool row.
    pub fn bg_task_ack(&self) -> Option<BgTaskAck> {
        BgTaskAck::from_message(self)
    }

    /// Returns the strictly validated terminal background report on an independent system row.
    pub fn bg_task_report(&self) -> Option<BgTaskReport> {
        BgTaskReport::from_message(self)
    }
}

/// Compact task summary returned by list queries without result bodies.
///
/// Spec: PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskSummary {
    pub task_id: BgTaskId,
    pub description: String,
    pub policy: BgTaskPolicy,
    pub status: BgTaskStatus,
    pub origin: BgTaskOrigin,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
}

impl BgTaskSummary {
    /// Validates control identity, description, and origin linkage.
    pub fn validate(&self) -> CoreResult<()> {
        self.task_id.validate()?;
        if is_blank(&self.description) {
            return Err(bgtask_error("description must not be blank"));
        }
        self.origin.validate()?;
        Ok(())
    }
}

/// Task status and available true result returned by get/stop/wait queries.
///
/// Spec: PROTO-API-04, PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskSnapshot {
    pub task_id: BgTaskId,
    pub description: String,
    pub policy: BgTaskPolicy,
    pub status: BgTaskStatus,
    pub origin: BgTaskOrigin,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<ToolCallResult>,
}

impl BgTaskSnapshot {
    /// Validates control identity, origin linkage, and any available result identity.
    pub fn validate(&self) -> CoreResult<()> {
        self.task_id.validate()?;
        if is_blank(&self.description) {
            return Err(bgtask_error("description must not be blank"));
        }
        self.origin.validate()?;
        if let Some(result) = &self.result {
            if result.call_id != self.origin.call_id || result.name != self.origin.tool_name {
                return Err(bgtask_error("result does not match task origin"));
            }
            if self.status == BgTaskStatus::OutcomeUnknown {
                return Err(bgtask_error(
                    "unknown outcome must not expose a result",
                ));
            }
        }
        Ok(())
    }

    /// Independent report presentation identity linked by a terminal result snapshot.
    ///
    /// Only a validated terminal snapshot carrying a confirmed result produces a link; running,
    /// cancelled-without-result, unknown and malformed snapshots link nothing. The identity stays
    /// bound to this snapshot's original task and invocation identity.
    ///
    /// Spec: PROTO-API-13, TOOL-API-04
    pub fn report_presentation_execution_id(&self) -> Option<String> {
        self.validate().ok()?;
        if !self.status.is_terminal() || self.result.is_none() {
            return None;
        }
        Some(report_execution_id(&self.task_id, &self.origin))
    }

    /// Projects the body-free summary for list queries.
    pub fn summary(&self) -> BgTaskSummary {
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

impl From<&BgTaskSnapshot> for BgTaskSummary {
    fn from(snapshot: &BgTaskSnapshot) -> Self {
        snapshot.summary()
    }
}

/// Wait completion condition.
///
/// Spec: TOOL-API-04
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BgTaskWaitMode {
    /// Return when any selected task, or any complete group, is terminal.
    #[default]
    Any,
    /// Return when every selected task or group is terminal.
    All,
}

/// Management wait request. Absent `ids` and `groups` snapshots all current caller tasks
/// excluding the caller's own task; `timeout_ms` never cancels targets.
///
/// Spec: PROTO-API-06, TOOL-API-04
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskWaitRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<BgTaskId>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub groups: Option<Vec<Vec<BgTaskId>>>,
    #[serde(default)]
    pub mode: BgTaskWaitMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl BgTaskWaitRequest {
    /// Validates explicit selections and their IDs.
    pub fn validate(&self) -> CoreResult<()> {
        if self.ids.is_some() && self.groups.is_some() {
            return Err(bgtask_error("wait ids and groups are mutually exclusive"));
        }
        if let Some(ids) = &self.ids {
            if ids.is_empty() {
                return Err(bgtask_error("wait ids must not be empty when supplied"));
            }
            let mut seen = HashSet::with_capacity(ids.len());
            for id in ids {
                id.validate()?;
                if !seen.insert(id.as_str()) {
                    return Err(bgtask_error("wait ids must be unique"));
                }
            }
        }
        if let Some(groups) = &self.groups {
            if groups.is_empty() {
                return Err(bgtask_error("wait groups must not be empty when supplied"));
            }
            for group in groups {
                if group.is_empty() {
                    return Err(bgtask_error("wait groups must not contain empty groups"));
                }
                let mut seen = HashSet::with_capacity(group.len());
                for id in group {
                    id.validate()?;
                    if !seen.insert(id.as_str()) {
                        return Err(bgtask_error("wait group ids must be unique"));
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether an explicit selection includes `task_id`. The owner excludes the caller's
    /// current task from a snapshot selection.
    pub fn targets(&self, task_id: &BgTaskId) -> bool {
        self.ids.as_ref().is_some_and(|ids| ids.contains(task_id))
            || self.groups.as_ref().is_some_and(|groups| {
                groups.iter().any(|group| group.contains(task_id))
            })
    }
}

/// Observed outcome of one management wait.
///
/// `matched` and `timed_out` are mutually exclusive; a timeout returns current states without
/// cancelling any target.
///
/// Spec: TOOL-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskWaitOutcome {
    pub matched: bool,
    pub timed_out: bool,
    pub tasks: Vec<BgTaskSnapshot>,
}

/// Runtime-only receipt for deferred background wait suppression.
///
/// Stored on the invocation-private wait scope until the wait tool transfers it into the
/// per-batch receipt registry keyed by the invocation's stable execution identity. Committing
/// invokes the settle callback exactly once with `true`; releasing or dropping an unsettled
/// receipt invokes it exactly once with `false`. This is internal runtime/tool coordination,
/// not a wire or public presentation contract.
#[doc(hidden)]
pub struct BgTaskWaitReceipt {
    state: Mutex<BgTaskWaitReceiptState>,
    /// Ordered independent report presentation identities derived from the returned terminal
    /// result snapshots, bound by original task and invocation identity.
    report_execution_ids: Vec<String>,
}

struct BgTaskWaitReceiptState {
    accepted: bool,
    settled: bool,
    on_settle: Option<Box<dyn FnOnce(bool) + Send>>,
}

impl BgTaskWaitReceipt {
    #[doc(hidden)]
    pub fn new<F>(on_settle: F) -> Self
    where
        F: FnOnce(bool) + Send + 'static,
    {
        Self::with_report_execution_ids(Vec::new(), on_settle)
    }

    /// Builds a receipt linked to the returned wait snapshots' terminal report identities.
    ///
    /// Only validated terminal snapshots with confirmed results contribute links, in snapshot
    /// order, deduplicated by original task and invocation identity. Running, unknown, invalid
    /// and result-free snapshots contribute nothing; rendered output is never inspected.
    ///
    /// Spec: PROTO-API-13, TOOL-API-04
    #[doc(hidden)]
    pub fn for_snapshots<F>(snapshots: &[BgTaskSnapshot], on_settle: F) -> Self
    where
        F: FnOnce(bool) + Send + 'static,
    {
        let mut report_execution_ids = Vec::new();
        let mut seen = HashSet::new();
        for snapshot in snapshots {
            if let Some(execution_id) = snapshot.report_presentation_execution_id() {
                if seen.insert(execution_id.clone()) {
                    report_execution_ids.push(execution_id);
                }
            }
        }
        Self::with_report_execution_ids(report_execution_ids, on_settle)
    }

    fn with_report_execution_ids<F>(report_execution_ids: Vec<String>, on_settle: F) -> Self
    where
        F: FnOnce(bool) + Send + 'static,
    {
        Self {
            state: Mutex::new(BgTaskWaitReceiptState {
                accepted: false,
                settled: false,
                on_settle: Some(Box::new(on_settle)),
            }),
            report_execution_ids,
        }
    }

    /// Ordered report presentation identities linked to this receipt's wait result.
    #[doc(hidden)]
    pub fn report_execution_ids(&self) -> &[String] {
        &self.report_execution_ids
    }

    fn accepted_report_execution_ids(&self) -> Option<Vec<String>> {
        let state = self.lock();
        (state.accepted && !state.settled).then(|| self.report_execution_ids.clone())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BgTaskWaitReceiptState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Marks the wait result as accepted unmodified after hooks.
    #[doc(hidden)]
    pub fn accept(&self) {
        let mut state = self.lock();
        if !state.settled {
            state.accepted = true;
        }
    }

    /// Releases a pending suppression without durable consumption.
    #[doc(hidden)]
    pub fn release(self) {
        self.settle(false);
    }

    /// Commits durable consumption when the wait result was accepted and durably persisted.
    #[doc(hidden)]
    pub fn commit(self) {
        self.settle(true);
    }

    fn settle(&self, commit_requested: bool) {
        let callback = {
            let mut state = self.lock();
            if state.settled {
                return;
            }
            state.settled = true;
            let committed = commit_requested && state.accepted;
            state
                .on_settle
                .take()
                .map(|callback| (callback, committed))
        };
        if let Some((callback, committed)) = callback {
            callback(committed);
        }
    }
}

impl Drop for BgTaskWaitReceipt {
    fn drop(&mut self) {
        self.settle(false);
    }
}

const BGTASK_WAIT_RECEIPT: StateKey<BgTaskWaitReceipt> =
    StateKey::new("bgtask.wait_receipt");

#[derive(Default)]
struct BgTaskWaitReceiptRegistry {
    receipts: Mutex<HashMap<String, BgTaskWaitReceipt>>,
}

impl BgTaskWaitReceiptRegistry {
    fn lock(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, BgTaskWaitReceipt>> {
        self.receipts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn register(&self, execution_id: String, receipt: BgTaskWaitReceipt) -> CoreResult<()> {
        let mut receipts = self.lock();
        if receipts.contains_key(&execution_id) {
            return Err(CoreError::Config(
                "background wait receipt is already registered for this invocation".to_string(),
            ));
        }
        receipts.insert(execution_id, receipt);
        Ok(())
    }

    fn accept(&self, execution_id: &str) {
        let receipts = self.lock();
        if let Some(receipt) = receipts.get(execution_id) {
            receipt.accept();
        }
    }

    fn accepted_report_execution_ids(&self, execution_id: &str) -> Option<Vec<String>> {
        let receipts = self.lock();
        receipts
            .get(execution_id)
            .and_then(BgTaskWaitReceipt::accepted_report_execution_ids)
    }

    fn take(&self, execution_id: &str) -> Option<BgTaskWaitReceipt> {
        self.lock().remove(execution_id)
    }

    fn release(&self, execution_id: &str) {
        let receipt = {
            let mut receipts = self.lock();
            receipts.remove(execution_id)
        };
        if let Some(receipt) = receipt {
            receipt.release();
        }
    }

    fn commit(&self, execution_id: &str) {
        let receipt = {
            let mut receipts = self.lock();
            receipts.remove(execution_id)
        };
        if let Some(receipt) = receipt {
            receipt.commit();
        }
    }
}

impl Drop for BgTaskWaitReceiptRegistry {
    fn drop(&mut self) {
        let receipts: Vec<BgTaskWaitReceipt> = match self.receipts.get_mut() {
            Ok(receipts) => receipts.drain().map(|(_, receipt)| receipt).collect(),
            Err(poisoned) => poisoned
                .into_inner()
                .drain()
                .map(|(_, receipt)| receipt)
                .collect(),
        };
        for receipt in receipts {
            receipt.release();
        }
    }
}

fn wait_receipt_registry(scope: &Scope) -> Arc<BgTaskWaitReceiptRegistry> {
    scope.get_or_init_service::<BgTaskWaitReceiptRegistry, _>(|| {
        Arc::new(BgTaskWaitReceiptRegistry::default())
    })
}

/// Installs the per-batch receipt registry service on the caller-visible scope.
#[doc(hidden)]
pub fn install_bgtask_wait_receipts(scope: &Scope) {
    let _ = wait_receipt_registry(scope);
}

/// Moves one invocation's wait receipt into a local registry owned by its transferred worker.
///
/// Installs a local registry service that shadows any inherited batch registry, then migrates any
/// already-registered receipt for `execution_id` without settling it. Later registrations,
/// lookups, and commits on this scope lineage operate only on the local owner.
///
/// Spec: PROTO-API-06, PROTO-API-13
#[doc(hidden)]
pub fn own_bgtask_wait_receipts(scope: &Scope, execution_id: &str) {
    let inherited = scope.service::<BgTaskWaitReceiptRegistry>();
    let fresh = Arc::new(BgTaskWaitReceiptRegistry::default());
    let local = match scope.register_service(Arc::clone(&fresh)) {
        Ok(()) => fresh,
        Err(_) => match scope.service::<BgTaskWaitReceiptRegistry>() {
            Some(existing) => existing,
            None => return,
        },
    };
    if let Some(inherited) = inherited {
        if !Arc::ptr_eq(&inherited, &local) {
            if let Some(receipt) = inherited.take(execution_id) {
                let _ = local.register(execution_id.to_string(), receipt);
            }
        }
    }
}

/// Stores the invocation's private wait receipt on its private wait scope.
#[doc(hidden)]
pub fn publish_bgtask_wait_receipt(scope: &Scope, receipt: BgTaskWaitReceipt) {
    scope.set_local(&BGTASK_WAIT_RECEIPT, receipt);
}

/// Takes the invocation's private wait receipt from its private wait scope.
#[doc(hidden)]
pub fn take_bgtask_wait_receipt(scope: &Scope) -> Option<BgTaskWaitReceipt> {
    scope.remove_local(&BGTASK_WAIT_RECEIPT).ok().flatten()
}

/// Registers one invocation's wait receipt by stable execution identity.
#[doc(hidden)]
pub fn register_bgtask_wait_receipt(
    scope: &Scope,
    execution_id: &str,
    receipt: BgTaskWaitReceipt,
) -> CoreResult<()> {
    wait_receipt_registry(scope).register(execution_id.to_string(), receipt)
}

/// Marks one invocation's wait result accepted unmodified after hooks.
#[doc(hidden)]
pub fn accept_bgtask_wait_receipt(scope: &Scope, execution_id: &str) {
    if let Some(registry) = scope.service::<BgTaskWaitReceiptRegistry>() {
        registry.accept(execution_id);
    }
}

/// Returns the ordered report presentation identities of an accepted, still-pending wait receipt.
///
/// Returns `None` when no receipt is registered for the invocation, or when its wait result was
/// not accepted unmodified. Reading never consumes the receipt; durable settlement commits or
/// releases it exactly once.
///
/// Spec: PROTO-API-13, TOOL-API-04
#[doc(hidden)]
pub fn accepted_bgtask_wait_report_execution_ids(
    scope: &Scope,
    execution_id: &str,
) -> Option<Vec<String>> {
    scope
        .service::<BgTaskWaitReceiptRegistry>()
        .and_then(|registry| registry.accepted_report_execution_ids(execution_id))
}

/// Releases one invocation's pending wait suppression without durable consumption.
#[doc(hidden)]
pub fn release_bgtask_wait_receipt(scope: &Scope, execution_id: &str) {
    if let Some(registry) = scope.service::<BgTaskWaitReceiptRegistry>() {
        registry.release(execution_id);
    }
}

/// Commits one invocation's accepted wait suppression after durable acceptance.
#[doc(hidden)]
pub fn commit_bgtask_wait_receipt(scope: &Scope, execution_id: &str) {
    if let Some(registry) = scope.service::<BgTaskWaitReceiptRegistry>() {
        registry.commit(execution_id);
    }
}

/// Result of requesting termination of one owned task.
///
/// Spec: TOOL-API-06, TOOL-API-04
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BgTaskStopOutcome {
    pub snapshot: BgTaskSnapshot,
    pub cancellation_requested: bool,
}

/// Scoped object-safe service and session supervisor contract for background tool tasks.
///
/// One implementation is registered as `Arc<dyn BgTaskOwner>` on the caller-visible scope by the
/// session owner. All management queries authorize strictly by the caller's agent context and
/// access only that context's tasks.
///
/// Spec: PROTO-API-04, PROTO-API-06, CTR-API-02
#[async_trait::async_trait]
pub trait BgTaskOwner: Send + Sync {
    /// Host-runtime delay used by `BgTaskMode::Auto`; Protocol owns no timer runtime.
    fn delay(&self, duration: Duration) -> BgTaskDelay;

    /// Atomically admits one background-capable invocation before polling starts.
    ///
    /// Resolves an explicit ID or generates the unique `toolname-count` control ID within the
    /// caller's agent context, rejecting explicit collisions before any tool side effect. Creates
    /// a supervised invocation scope preserving caller lookup lineage, agent identity, policy,
    /// and pinned configuration while deriving cancellation from the session ancestor, and binds
    /// `keys::BGTASK_CURRENT_TASK` for management tools. Pending admissions are invisible until
    /// transfer and retain one session-lease participant acquired synchronously if needed.
    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission>;

    /// Releases a pending admission that completed before transfer or whose transfer failed.
    ///
    /// Idempotent; must never replace or affect existing admitted tasks.
    fn abandon_pending(&self, admission: &BgTaskAdmission);

    /// Transfers the still-running invocation to this owner.
    ///
    /// Takes ownership of `work`, makes the task durably visible, marks the captured original
    /// presentation as backgrounded (no final body, callback, or provider extra on that row), and
    /// starts supervised session-owned execution and wake/report scheduling. Returns the typed
    /// acknowledgement for the original paired row. A failed transfer must leave no visible task.
    fn transfer(
        &self,
        admission: BgTaskAdmission,
        invocation: BgTaskInvocation,
        work: BgTaskWork,
    ) -> CoreResult<BgTaskAck>;

    /// Returns only the current status of one caller-owned task.
    async fn state(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStatus>>;

    /// Lists caller-owned task summaries in deterministic order without result bodies.
    async fn list(&self, caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>>;

    /// Returns one caller-owned task's status and available true result by exact ID.
    async fn get(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskSnapshot>>;

    /// Requests termination of one caller-owned task. Cancellation/persistence settles under the
    /// session owner; `None` means the caller owns no such task.
    async fn stop(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStopOutcome>>;

    /// Waits for completion (never persistence or delivery) of selected caller-owned tasks.
    ///
    /// Rejects self-waits using `keys::BGTASK_CURRENT_TASK`; snapshots all current caller tasks
    /// excluding self when `ids` is absent. Waiters observe completion independently of report
    /// delivery and never acquire a competing session lease. Consumed results suppress extra
    /// automatic wake but never suppress report persistence. A timeout never cancels targets.
    async fn wait(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
    ) -> CoreResult<BgTaskWaitOutcome>;

    /// Lists one selected agent context's task summaries in deterministic order.
    ///
    /// An absent selector delegates to [`Self::list`] with the caller's own context. The default
    /// adapter rejects explicit targets because it cannot resolve another agent's task namespace.
    ///
    /// Spec: PROTO-API-06
    async fn list_for(
        &self,
        caller_scope: &Scope,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<Vec<BgTaskSummary>> {
        match agent_id {
            None => self.list(caller_scope).await,
            Some(_) => Err(bgtask_targeting_unsupported()),
        }
    }

    /// Returns one caller-selected agent context's task status and available true result.
    ///
    /// An absent selector delegates to [`Self::get`] with the caller's own context. The default
    /// adapter rejects explicit targets because it cannot resolve another agent's task namespace.
    ///
    /// Spec: PROTO-API-06
    async fn get_for(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        match agent_id {
            None => self.get(caller_scope, task_id).await,
            Some(_) => Err(bgtask_targeting_unsupported()),
        }
    }

    /// Waits for completion of selected tasks in one caller-selected agent context.
    ///
    /// An absent selector delegates to [`Self::wait`] with the caller's own context. The default
    /// adapter rejects explicit targets because it cannot resolve another agent's task namespace.
    ///
    /// Spec: PROTO-API-06
    async fn wait_for(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<BgTaskWaitOutcome> {
        match agent_id {
            None => self.wait(caller_scope, request).await,
            Some(_) => Err(bgtask_targeting_unsupported()),
        }
    }
}

fn bgtask_targeting_unsupported() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "explicit background task agent targeting is unsupported by this owner"
            .to_string(),
    }
}

struct PendingAdmissionGuard {
    owner: Arc<dyn BgTaskOwner>,
    admission: BgTaskAdmission,
    active: bool,
}

impl PendingAdmissionGuard {
    fn new(owner: &Arc<dyn BgTaskOwner>, admission: &BgTaskAdmission) -> Self {
        Self {
            owner: Arc::clone(owner),
            admission: admission.clone(),
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PendingAdmissionGuard {
    fn drop(&mut self) {
        if self.active {
            self.owner.abandon_pending(&self.admission);
        }
    }
}

fn bind_admission_scope(admission: &BgTaskAdmission) {
    admission
        .scope
        .set_local(&keys::BGTASK_CURRENT_TASK, admission.task_id.clone());
}

fn settled_work(future: BgTaskFuture, delivery: Option<BgTaskDelivery>) -> BgTaskWork {
    match delivery {
        Some(delivery) => BgTaskWork::SettlingFuture(future, delivery),
        None => BgTaskWork::Future(future),
    }
}

async fn settle_inline_delivery(
    delivery: Option<BgTaskDelivery>,
    scope: Scope,
    result: ToolCallResult,
) -> ToolCallResult {
    match delivery {
        Some(delivery) => delivery(scope, result, None).await,
        None => result,
    }
}

async fn race_cancellation_or_work(
    caller_scope: &Scope,
    future: &mut BgTaskFuture,
) -> CoreResult<ToolCallResult> {
    let mut cancelled = Box::pin(caller_scope.cancellation().cancelled());
    let outcome = poll_fn(|cx| {
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(result) = future.as_mut().poll(cx) {
            // Cancellation observed during the same poll wins before completion/delivery.
            if cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            return Poll::Ready(Some(result));
        }
        Poll::Pending
    })
    .await;
    outcome.ok_or(CoreError::Cancelled)
}

/// Runs one background-capable tool invocation for the executor.
///
/// `Foreground` never admits or transfers and forwards caller cancellation until completion.
/// `Background` admits and transfers immediately before the first poll. `Auto` admits and polls
/// the same invocation, returning the real result if it finishes before
/// `invocation.delays.auto_after_ms`, or transferring that exact running future when the threshold
/// elapses. Under `Tool::auto_during_approval` (default `true`) the Auto timer runs during pending
/// approval and a timeout while still pending reports the pending-approval cause; an opt-out
/// policy suspends Auto while pending, and once the final outstanding approval clears Auto starts
/// a fresh full interval (after repeated approvals as well). Admission authorizes the exact owner
/// handle and caller authority before the first poll; caller cancellation observed before the
/// ownership commit wins over completion or handoff, while an already-transferred task preserves
/// its acknowledgement and settles under session cancellation. Returns the ordinary real result
/// or the ordinary paired acknowledgement result, never a second execution.
///
/// The captured presentation handle is used for provider binding and is marked backgrounded by
/// the owner's `transfer` implementation on successful handoff.
///
/// Spec: PROTO-API-04, PROTO-API-06, PROTO-API-13, CTR-API-02
pub async fn run_bgtask(
    owner: &Arc<dyn BgTaskOwner>,
    caller_scope: &Scope,
    invocation: BgTaskInvocation,
    work: BgTaskWork,
) -> CoreResult<ToolCallResult> {
    invocation.validate()?;
    if caller_scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let mode = invocation.options.mode;
    match mode {
        BgTaskMode::Foreground => {
            invocation.presentation.bind_provider(
                Arc::clone(&invocation.provider),
                invocation.request.clone(),
            );
            let (mut future, delivery) = work.into_parts(caller_scope.clone());
            let result = race_cancellation_or_work(caller_scope, &mut future).await?;
            Ok(settle_inline_delivery(delivery, caller_scope.clone(), result).await)
        }
        BgTaskMode::Background => {
            let admission = owner.admit(caller_scope, &invocation)?;
            let mut guard = PendingAdmissionGuard::new(owner, &admission);
            bind_admission_scope(&admission);
            if caller_scope.cancellation().is_cancelled() {
                owner.abandon_pending(&admission);
                guard.disarm();
                return Err(CoreError::Cancelled);
            }
            invocation.presentation.bind_provider(
                Arc::clone(&invocation.provider),
                invocation.request.clone(),
            );
            let (future, delivery) = work.into_parts(admission.scope.clone());
            if caller_scope.cancellation().is_cancelled() {
                drop(future);
                drop(delivery);
                owner.abandon_pending(&admission);
                guard.disarm();
                return Err(CoreError::Cancelled);
            }
            let work = settled_work(future, delivery);
            let tracker = ApprovalWaitTracker::from_scope(&admission.scope);
            if let Some(tracker) = &tracker {
                tracker.set_transfer_reason(BgTaskTransferReason::ExplicitBackground);
            }
            let ack = owner.transfer(admission, invocation, work)?;
            guard.disarm();
            return Ok(ack.tool_result_for_reason(BgTaskTransferReason::ExplicitBackground));
        }
        BgTaskMode::Auto => {
            let admission = owner.admit(caller_scope, &invocation)?;
            let mut guard = PendingAdmissionGuard::new(owner, &admission);
            bind_admission_scope(&admission);
            if caller_scope.cancellation().is_cancelled() {
                owner.abandon_pending(&admission);
                guard.disarm();
                return Err(CoreError::Cancelled);
            }
            invocation.presentation.bind_provider(
                Arc::clone(&invocation.provider),
                invocation.request.clone(),
            );
            // Read the approval clock and policy from the work scope before work starts so a
            // factory cannot race us to the first approval transition.
            let tracker = ApprovalWaitTracker::from_scope(&admission.scope);
            let auto_during_approval = invocation.provider.auto_during_approval();
            let auto_after_ms = invocation.delays.auto_after_ms;
            if auto_after_ms == 0 {
                let (future, delivery) = work.into_parts(admission.scope.clone());
                if caller_scope.cancellation().is_cancelled() {
                    drop(future);
                    drop(delivery);
                    owner.abandon_pending(&admission);
                    guard.disarm();
                    return Err(CoreError::Cancelled);
                }
                let work = settled_work(future, delivery);
                if let Some(tracker) = &tracker {
                    tracker.set_transfer_reason(BgTaskTransferReason::AutoImmediate);
                }
                let ack = owner.transfer(admission, invocation, work)?;
                guard.disarm();
                return Ok(ack.tool_result_for_reason(BgTaskTransferReason::AutoImmediate));
            }
            let (mut future, delivery) = work.into_parts(admission.scope.clone());
            enum AutoRace {
                Completed(ToolCallResult),
                Transfer(BgTaskTransferReason),
                Cancelled,
            }
            let mut timer = owner.delay(Duration::from_millis(auto_after_ms));
            let mut tracker_revision = tracker.as_ref().map(|t| t.revision()).unwrap_or(0);
            let mut last_clear_count = tracker.as_ref().map(|t| t.final_clear_count()).unwrap_or(0);
            let mut cancelled = Box::pin(caller_scope.cancellation().cancelled());
            let race = poll_fn(|cx| {
                if cancelled.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(AutoRace::Cancelled);
                }
                if let Poll::Ready(result) = future.as_mut().poll(cx) {
                    // Cancellation observed during the same poll wins before completion/handoff.
                    if cancelled.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(AutoRace::Cancelled);
                    }
                    return Poll::Ready(AutoRace::Completed(result));
                }
                let mut pending_now = false;
                if let Some(tracker) = &tracker {
                    // Drain pending state notifications, ending on `Pending` so a waker is
                    // always registered at `tracker_revision` before returning `Poll::Pending`.
                    loop {
                        match tracker.poll_change(tracker_revision, cx) {
                            Poll::Ready(revision) => {
                                tracker_revision = revision;
                            }
                            Poll::Pending => break,
                        }
                    }
                    // Single atomic pending+clear snapshot per poll step; compare the monotonic
                    // final-clear counter so a coalesced transition between polls is never lost.
                    // Every final outstanding approval clear starts a fresh full interval.
                    let (pending_snapshot, clears) = tracker.pending_and_clear_snapshot();
                    pending_now = pending_snapshot;
                    if clears != last_clear_count {
                        last_clear_count = clears;
                        timer = owner.delay(Duration::from_millis(auto_after_ms));
                    }
                }
                if cancelled.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(AutoRace::Cancelled);
                }
                let suspended = !auto_during_approval && pending_now;
                if !suspended && timer.as_mut().poll(cx).is_ready() {
                    // The transfer timer may already be due when cancellation or the final
                    // approval transition happens during this poll; re-arbitrate before commit.
                    if cancelled.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(AutoRace::Cancelled);
                    }
                    // Read pending and final-clear generation from ONE clock snapshot after
                    // polling the timer so an approval that cleared during the timer poll (or
                    // after the pre-poll check) cannot hand off on the stale deadline.
                    let (pending_at_timeout, clears_at_timeout) = match &tracker {
                        Some(tracker) => tracker.pending_and_clear_snapshot(),
                        None => (false, last_clear_count),
                    };
                    if clears_at_timeout != last_clear_count {
                        last_clear_count = clears_at_timeout;
                        timer = owner.delay(Duration::from_millis(auto_after_ms));
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    if pending_at_timeout {
                        if !auto_during_approval {
                            // Opt-out never transfers while an approval is pending.
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        return Poll::Ready(AutoRace::Transfer(
                            BgTaskTransferReason::AutoApprovalPending,
                        ));
                    }
                    return Poll::Ready(AutoRace::Transfer(BgTaskTransferReason::AutoThreshold));
                }
                Poll::Pending
            })
            .await;
            match race {
                AutoRace::Completed(result) => {
                    let result =
                        settle_inline_delivery(delivery, admission.scope.clone(), result).await;
                    owner.abandon_pending(&admission);
                    guard.disarm();
                    Ok(result)
                }
                AutoRace::Transfer(reason) => {
                    let work = settled_work(future, delivery);
                    if let Some(tracker) = &tracker {
                        tracker.set_transfer_reason(reason);
                    }
                    let ack = owner.transfer(admission, invocation, work)?;
                    guard.disarm();
                    Ok(ack.tool_result_for_reason(reason))
                }
                AutoRace::Cancelled => {
                    drop(future);
                    drop(delivery);
                    owner.abandon_pending(&admission);
                    guard.disarm();
                    Err(CoreError::Cancelled)
                }
            }
        }
    }
}

/// Generic factory convenience wrapper around [`run_bgtask`].
///
/// The factory receives the supervised admission scope in `Auto`/`Background` modes and the
/// caller scope clone in `Foreground` mode.
pub async fn run_bgtask_factory<F, Fut>(
    owner: &Arc<dyn BgTaskOwner>,
    caller_scope: &Scope,
    invocation: BgTaskInvocation,
    factory: F,
) -> CoreResult<ToolCallResult>
where
    F: FnOnce(Scope) -> Fut + Send + 'static,
    Fut: Future<Output = ToolCallResult> + Send + 'static,
{
    let work: BgTaskWork = BgTaskWork::Factory(Box::new(move |scope| -> BgTaskFuture {
        Box::pin(factory(scope))
    }));
    run_bgtask(owner, caller_scope, invocation, work).await
}

/// Factory convenience wrapper around [`run_bgtask`] carrying one-shot settlement delivery.
///
/// The delivery callback receives the execution scope, the winning result and `None` budget for
/// inline completion, or `Some` report-body budget when the transferred owner settles it. The
/// callback is invoked once only on the winning result and its returned future is awaited before
/// return or report publication.
///
/// Spec: PROTO-API-04
pub async fn run_bgtask_factory_with_delivery<F, Fut, D>(
    owner: &Arc<dyn BgTaskOwner>,
    caller_scope: &Scope,
    invocation: BgTaskInvocation,
    factory: F,
    delivery: D,
) -> CoreResult<ToolCallResult>
where
    F: FnOnce(Scope) -> Fut + Send + 'static,
    Fut: Future<Output = ToolCallResult> + Send + 'static,
    D: FnOnce(Scope, ToolCallResult, Option<usize>) -> BgTaskFuture + Send + 'static,
{
    let work = BgTaskWork::SettlingFactory(
        Box::new(move |scope| -> BgTaskFuture { Box::pin(factory(scope)) }),
        Box::new(delivery),
    );
    run_bgtask(owner, caller_scope, invocation, work).await
}

/// Generic already-running future convenience wrapper around [`run_bgtask`].
///
/// For `Auto`/`Background` modes the supplied future must already run under a supervised scope;
/// prefer [`run_bgtask_factory`] when the call is admitted by this helper.
pub async fn run_bgtask_future<Fut>(
    owner: &Arc<dyn BgTaskOwner>,
    caller_scope: &Scope,
    invocation: BgTaskInvocation,
    future: Fut,
) -> CoreResult<ToolCallResult>
where
    Fut: Future<Output = ToolCallResult> + Send + 'static,
{
    let future: BgTaskFuture = Box::pin(future);
    run_bgtask(
        owner,
        caller_scope,
        invocation,
        BgTaskWork::Future(future),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ToolDefinition, ToolPresentationOwner, WorkspacePolicy};
    use rcode_core::{ConfigDocument, CoreError};
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::Duration;

    struct NoopWake;

    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        let mut future = Box::pin(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    fn scope() -> Scope {
        Scope::new_root(ConfigDocument::new())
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
            _workspace_policy: &WorkspacePolicy,
            _args: Map<String, Value>,
        ) -> CoreResult<String> {
            Ok("ok".to_string())
        }

        fn display_id(&self) -> Option<&str> {
            Some("mock")
        }
    }

    fn invocation(
        options: BgTaskOptions,
        delays: BgTaskDelays,
    ) -> BgTaskInvocation {
        let request = ToolCallRequest {
            id: "call-1".to_string(),
            name: "mock".to_string(),
            arguments: Map::new(),
        };
        let presentation = ToolPresentation::running(
            SessionId::new("session"),
            AgentId::new("agent"),
            TurnId::new("turn"),
            "exec-1".to_string(),
            None,
            true,
            &request,
        );
        let handle = ToolPresentationOwner::new(presentation).handle();
        BgTaskInvocation {
            request,
            options,
            delays,
            presentation: handle,
            provider: Arc::new(StubTool),
        }
    }

    fn result(output: &str) -> ToolCallResult {
        ToolCallResult {
            call_id: "call-1".to_string(),
            name: "mock".to_string(),
            output: output.to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        }
    }

    #[derive(Default)]
    struct MockState {
        admitted: Vec<BgTaskId>,
        abandoned: Vec<BgTaskId>,
        transferred: Vec<BgTaskId>,
        retained_work: Option<BgTaskWork>,
        acks: Vec<BgTaskAck>,
        observed_reasons: Vec<Option<BgTaskTransferReason>>,
    }

    #[derive(Default)]
    struct ManualTimers {
        flags: Mutex<Vec<Arc<AtomicBool>>>,
        hooks: Mutex<std::collections::VecDeque<Box<dyn FnOnce(&Arc<AtomicBool>) + Send>>>,
    }

    struct MockOwner {
        delay_ready: bool,
        fail_transfer: bool,
        state: Arc<Mutex<MockState>>,
        manual_timers: Option<Arc<ManualTimers>>,
    }

    impl MockOwner {
        fn new(delay_ready: bool) -> Self {
            Self {
                delay_ready,
                fail_transfer: false,
                state: Arc::new(Mutex::new(MockState::default())),
                manual_timers: None,
            }
        }
    }

    fn mock_owner(delay_ready: bool) -> (Arc<dyn BgTaskOwner>, Arc<Mutex<MockState>>) {
        let owner = Arc::new(MockOwner::new(delay_ready));
        let state = Arc::clone(&owner.state);
        let owner: Arc<dyn BgTaskOwner> = owner;
        (owner, state)
    }

    #[async_trait::async_trait]
    impl BgTaskOwner for MockOwner {
        fn delay(&self, _duration: Duration) -> BgTaskDelay {
            if let Some(timers) = &self.manual_timers {
                let flag = Arc::new(AtomicBool::new(false));
                timers.flags.lock().unwrap().push(Arc::clone(&flag));
                let mut hook = timers.hooks.lock().unwrap().pop_front();
                return Box::pin(poll_fn(move |_cx| {
                    if let Some(hook) = hook.take() {
                        hook(&flag);
                    }
                    if flag.load(Ordering::SeqCst) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }));
            }
            if self.delay_ready {
                return Box::pin(std::future::ready(()));
            }
            Box::pin(std::future::pending::<()>())
        }

        fn admit(
            &self,
            caller_scope: &Scope,
            invocation: &BgTaskInvocation,
        ) -> CoreResult<BgTaskAdmission> {
            let origin = invocation.origin()?;
            let mut state = self.state.lock().unwrap();
            let task_id = match &invocation.options.id {
                Some(id) => BgTaskId::new(id.clone()),
                None => {
                    let count = state.admitted.len() as u64 + 1;
                    BgTaskId::generated(&invocation.request.name, count)
                }
            };
            state.admitted.push(task_id.clone());
            let scope = caller_scope.fork_supervised(caller_scope)?;
            Ok(BgTaskAdmission::new(task_id, origin, scope))
        }

        fn abandon_pending(&self, admission: &BgTaskAdmission) {
            self.state
                .lock()
                .unwrap()
                .abandoned
                .push(admission.task_id.clone());
        }

        fn transfer(
            &self,
            admission: BgTaskAdmission,
            invocation: BgTaskInvocation,
            work: BgTaskWork,
        ) -> CoreResult<BgTaskAck> {
            if self.fail_transfer {
                return Err(bgtask_error("transfer failed"));
            }
            let mut state = self.state.lock().unwrap();
            state.transferred.push(admission.task_id.clone());
            state.retained_work = Some(work);
            state.observed_reasons.push(
                ApprovalWaitTracker::from_scope(&admission.scope)
                    .and_then(|tracker| tracker.transfer_reason()),
            );
            let ack = BgTaskAck {
                version: BGTASK_RECORD_VERSION,
                task_id: admission.task_id,
                description: invocation.options.description,
                policy: invocation.options.policy,
                origin: admission.origin,
            };
            state.acks.push(ack.clone());
            Ok(ack)
        }

        async fn state(
            &self,
            _caller_scope: &Scope,
            _task_id: &BgTaskId,
        ) -> CoreResult<Option<BgTaskStatus>> {
            Err(bgtask_error("unsupported"))
        }

        async fn list(&self, _caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>> {
            Err(bgtask_error("unsupported"))
        }

        async fn get(
            &self,
            _caller_scope: &Scope,
            _task_id: &BgTaskId,
        ) -> CoreResult<Option<BgTaskSnapshot>> {
            Err(bgtask_error("unsupported"))
        }

        async fn stop(
            &self,
            _caller_scope: &Scope,
            _task_id: &BgTaskId,
        ) -> CoreResult<Option<BgTaskStopOutcome>> {
            Err(bgtask_error("unsupported"))
        }

        async fn wait(
            &self,
            _caller_scope: &Scope,
            _request: BgTaskWaitRequest,
        ) -> CoreResult<BgTaskWaitOutcome> {
            Err(bgtask_error("unsupported"))
        }
    }

    fn options(mode: BgTaskMode, id: Option<&str>) -> BgTaskOptions {
        BgTaskOptions {
            mode,
            policy: BgTaskPolicy::Always,
            id: id.map(str::to_string),
            description: "background work".to_string(),
        }
    }

    fn origin() -> BgTaskOrigin {
        BgTaskOrigin {
            session_id: SessionId::new("session"),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            execution_id: "exec-1".to_string(),
            call_id: "call-1".to_string(),
            tool_name: "mock".to_string(),
            is_root: true,
            parent_execution_id: None,
        }
    }

    fn request() -> ToolCallRequest {
        ToolCallRequest {
            id: "call-1".to_string(),
            name: "mock".to_string(),
            arguments: Map::new(),
        }
    }

    #[test]
    fn bgtask_options_strictly_validate_and_default() {
        let defaults: BgTaskOptions = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(defaults.mode, BgTaskMode::Auto);
        assert_eq!(defaults.policy, BgTaskPolicy::Always);
        assert_eq!(defaults.id, None);
        assert!(defaults.description.is_empty());
        assert!(defaults.validate().is_err());

        let explicit: BgTaskOptions = serde_json::from_value(serde_json::json!({
            "mode": "background",
            "policy": "on_failure",
            "id": "job"
        }))
        .unwrap();
        assert_eq!(explicit.mode, BgTaskMode::Background);
        assert_eq!(explicit.policy, BgTaskPolicy::OnFailure);
        assert_eq!(explicit.id.as_deref(), Some("job"));

        for invalid in [
            serde_json::json!({"description": "work"}),
            serde_json::json!({"description": "   "}),
            serde_json::json!({"id": null}),
            serde_json::json!({"id": " "}),
            serde_json::json!({"unknown": true}),
            serde_json::json!({"mode": "later"}),
            serde_json::json!({"policy": "sometimes"}),
        ] {
            assert!(serde_json::from_value::<BgTaskOptions>(invalid).is_err());
        }

        let mut manual = options(BgTaskMode::Auto, None);
        manual.description = " ".to_string();
        assert!(manual.validate().is_err());
        assert_eq!(
            serde_json::from_value::<BgTaskDelays>(serde_json::json!({})).unwrap(),
            BgTaskDelays::default()
        );
        assert_eq!(
            capture_bgtask_display_id(&StubTool).as_deref(),
            Some("mock")
        );
    }

    #[test]
    fn bgtask_policy_wake_gating_uses_terminal_status() {
        assert!(!BgTaskPolicy::Always.wakes(BgTaskStatus::Running));
        assert!(BgTaskPolicy::Always.wakes(BgTaskStatus::Succeeded));
        assert!(BgTaskPolicy::Always.wakes(BgTaskStatus::OutcomeUnknown));
        assert!(!BgTaskPolicy::OnFailure.wakes(BgTaskStatus::Succeeded));
        assert!(BgTaskPolicy::OnFailure.wakes(BgTaskStatus::Failed));
        assert!(BgTaskPolicy::OnFailure.wakes(BgTaskStatus::Cancelled));
        assert!(BgTaskPolicy::OnFailure.wakes(BgTaskStatus::OutcomeUnknown));
        assert!(!BgTaskPolicy::Never.wakes(BgTaskStatus::Failed));
        assert_eq!(
            BgTaskStatus::OutcomeUnknown.presentation_status(),
            ToolPresentationStatus::OutcomeUnknown
        );
    }

    #[test]
    fn bgtask_ack_and_report_extras_round_trip_with_private_provenance() {
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-1"),
            description: "background work".to_string(),
            policy: BgTaskPolicy::OnFailure,
            origin: origin(),
        };
        let ack_result = ack.tool_result();
        assert!(!ack_result.is_error);
        assert!(ack_result.output.contains("job-1"));
        let mut ack_message = DialogMessage::tool_result(&ack_result, 10);
        ack.write_to_message(&mut ack_message).unwrap();
        assert_eq!(ack_message.bg_task_ack(), Some(ack.clone()));
        assert!(ack_message.extra.contains_key(BGTASK_KEY));

        let mut report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-1"),
            description: "background work".to_string(),
            target: Some("mem://project/docs/…/today.md:10@301-600".to_string()),
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin: origin(),
            request: request(),
            result: Some(result("real output")),
            provider_extra: Some(serde_json::json!({"kind": "mock"}).as_object().unwrap().clone()),
            display_eligible: true,
            display_id: Some("mock".to_string()),
            hook_rewritten: true,
            duration_ms: Some(25),
        };
        report.validate().unwrap();
        let encoded_report = serde_json::to_value(&report).unwrap();
        assert_eq!(encoded_report["hook_rewritten"], serde_json::json!(true));
        assert_eq!(
            encoded_report["target"],
            serde_json::json!("mem://project/docs/…/today.md:10@301-600")
        );
        let decoded_report: BgTaskReport =
            serde_json::from_value(encoded_report.clone()).unwrap();
        assert_eq!(decoded_report, report);
        let report_id = report.presentation_execution_id();
        assert_ne!(report_id, report.origin.execution_id);
        assert!(report_id.contains("job-1"));
        assert!(report_id.contains("exec-1"));
        let mut report_message = DialogMessage::system("report body", 11);
        report.write_to_message(&mut report_message).unwrap();
        assert_eq!(report_message.bg_task_report(), Some(report.clone()));
        assert!(report_message.extra.contains_key(BGTASK_REPORT_KEY));

        let mut extra = report_message.extra.clone();
        extra.insert("unrelated".to_string(), Value::Bool(true));
        assert!(strip_bgtask_extra(&mut extra));
        assert!(!extra.contains_key(BGTASK_REPORT_KEY));
        assert!(extra.contains_key("unrelated"));
        assert!(!strip_bgtask_extra(&mut extra));

        report.display_eligible = false;
        report.display_id = None;
        report.provider_extra = None;
        report.hook_rewritten = false;
        assert!(report.validate().is_ok());
    }

    #[test]
    fn bgtask_provider_extra_budget_matches_512_kib_limit() {
        let overhead = serde_json::to_vec(&serde_json::json!({"payload": ""}))
            .unwrap()
            .len();
        let exact: Map<String, Value> = serde_json::json!({
            "payload": "x".repeat(TOOL_PRESENTATION_PROVIDER_EXTRA_MAX_BYTES - overhead)
        })
        .as_object()
        .unwrap()
        .clone();
        assert!(provider_extra_within_budget(&exact));
        let mut above = exact.clone();
        above.insert("overflow".to_string(), Value::Bool(true));
        assert!(!provider_extra_within_budget(&above));
    }

    #[test]
    fn bgtask_report_rejects_malformed_provenance_and_placement() {
        let base = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-1"),
            description: "work".to_string(),
            target: None,
            policy: BgTaskPolicy::Never,
            status: BgTaskStatus::Failed,
            origin: origin(),
            request: request(),
            result: Some(ToolCallResult {
                call_id: "call-1".to_string(),
                name: "mock".to_string(),
                output: "failed".to_string(),
                is_error: true,
                truncated: false,
                images: Vec::new(),
            }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: None,
        };
        base.validate().unwrap();
        let encoded_base = serde_json::to_value(&base).unwrap();
        assert!(encoded_base.get("hook_rewritten").is_none());
        assert!(encoded_base.get("target").is_none());
        let legacy_base: BgTaskReport = serde_json::from_value(encoded_base).unwrap();
        assert!(!legacy_base.hook_rewritten);
        assert_eq!(legacy_base.target, None);

        let mut wrong_version = base.clone();
        wrong_version.version = 2;
        assert!(wrong_version.validate().is_err());

        let mut running = base.clone();
        running.status = BgTaskStatus::Running;
        assert!(running.validate().is_err());

        let mut mismatched = base.clone();
        mismatched.request.name = "other".to_string();
        assert!(mismatched.validate().is_err());

        let mut mismatched_result = base.clone();
        if let Some(result) = mismatched_result.result.as_mut() {
            result.call_id = "other".to_string();
        }
        assert!(mismatched_result.validate().is_err());

        let mut extra_without_id = base.clone();
        extra_without_id.display_eligible = true;
        extra_without_id.provider_extra = Some(Map::new());
        assert!(extra_without_id.validate().is_err());

        let mut unknown_with_result = base.clone();
        unknown_with_result.status = BgTaskStatus::OutcomeUnknown;
        assert!(unknown_with_result.validate().is_err());

        let mut eligible_without_result = base.clone();
        eligible_without_result.result = None;
        eligible_without_result.display_eligible = true;
        assert!(eligible_without_result.validate().is_err());

        let mut wrong_placement = DialogMessage::tool_result(&result("x"), 0);
        assert!(base.write_to_message(&mut wrong_placement).is_err());
        let mut system = DialogMessage::system("report", 0);
        base.write_to_message(&mut system).unwrap();
        assert!(system.bg_task_ack().is_none());
        let mut bad_extra = system.clone();
        bad_extra.extra.insert(BGTASK_REPORT_KEY.to_string(), Value::Null);
        assert!(bad_extra.bg_task_report().is_none());
    }

    #[test]
    fn bgtask_wait_request_validation_and_self_targeting() {
        let request = BgTaskWaitRequest {
            ids: Some(vec![BgTaskId::new("one"), BgTaskId::new("two")]),
            groups: None,
            mode: BgTaskWaitMode::All,
            timeout_ms: Some(0),
        };
        request.validate().unwrap();
        assert!(request.targets(&BgTaskId::new("one")));
        assert!(!request.targets(&BgTaskId::new("three")));

        let all = BgTaskWaitRequest::default();
        assert_eq!(all.mode, BgTaskWaitMode::Any);
        assert_eq!(all.ids, None);
        assert!(!all.targets(&BgTaskId::new("one")));
        all.validate().unwrap();

        for invalid in [
            BgTaskWaitRequest {
                ids: Some(Vec::new()),
                ..BgTaskWaitRequest::default()
            },
            BgTaskWaitRequest {
                ids: Some(vec![BgTaskId::new("one"), BgTaskId::new("one")]),
                ..BgTaskWaitRequest::default()
            },
            BgTaskWaitRequest {
                ids: Some(vec![BgTaskId::new(" ")]),
                ..BgTaskWaitRequest::default()
            },
        ] {
            assert!(invalid.validate().is_err());
        }
    }

    #[test]
    fn bgtask_wait_group_validation_and_self_targeting() {
        let one = BgTaskId::new("one");
        let two = BgTaskId::new("two");
        let request = BgTaskWaitRequest {
            groups: Some(vec![vec![one.clone(), two.clone()], vec![one.clone()]]),
            ..BgTaskWaitRequest::default()
        };
        request.validate().unwrap();
        assert!(request.targets(&one));
        assert!(request.targets(&two));
        assert!(!request.targets(&BgTaskId::new("three")));
        let encoded = serde_json::to_value(&request).unwrap();
        assert_eq!(encoded["groups"], serde_json::json!([["one", "two"], ["one"]]));
        assert_eq!(serde_json::from_value::<BgTaskWaitRequest>(encoded).unwrap(), request);
        let legacy: BgTaskWaitRequest = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(legacy.groups, None);
        assert!(serde_json::to_value(legacy).unwrap().get("groups").is_none());

        for groups in [
            vec![],
            vec![vec![]],
            vec![vec![BgTaskId::new(" ")]],
            vec![vec![one.clone(), one.clone()]],
        ] {
            assert!(BgTaskWaitRequest {
                groups: Some(groups),
                ..BgTaskWaitRequest::default()
            }
            .validate()
            .is_err());
        }
        assert!(BgTaskWaitRequest {
            ids: Some(vec![one.clone()]),
            groups: Some(vec![vec![one]]),
            ..BgTaskWaitRequest::default()
        }
        .validate()
        .is_err());
    }

    #[test]
    fn bgtask_transfer_modes_return_ack_or_real_result() {
        let scope = scope();
        let (owner, state) = mock_owner(true);

        let foreground = block_on(run_bgtask_factory(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Foreground, None), BgTaskDelays::default()),
            |_scope| async move { result("real") },
        ))
        .unwrap();
        assert_eq!(foreground.output, "real");
        assert!(state.lock().unwrap().admitted.is_empty());

        let observed = Arc::new(Mutex::new(None));
        let observed_in_factory = Arc::clone(&observed);
        let background = block_on(run_bgtask_factory(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Background, Some("job")), BgTaskDelays::default()),
            move |supervised| {
                *observed_in_factory.lock().unwrap() =
                    supervised.get_inherited(&keys::BGTASK_CURRENT_TASK).unwrap();
                async move { result("not the ack") }
            },
        ))
        .unwrap();
        assert_eq!(*observed.lock().unwrap(), Some(BgTaskId::new("job")));
        assert!(!background.is_error);
        assert!(background.output.contains("job"));
        assert!(!background.output.contains("not the ack"));
    }

    #[test]
    fn bgtask_auto_completion_releases_admission_and_keeps_real_result() {
        let scope = scope();
        let (owner, state) = mock_owner(true);
        let real = block_on(run_bgtask_factory(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Auto, None), BgTaskDelays::default()),
            |_scope| async move { result("finished first") },
        ))
        .unwrap();
        assert_eq!(real.output, "finished first");
        let state = state.lock().unwrap();
        assert_eq!(state.admitted.len(), 1);
        assert!(state.abandoned.contains(&state.admitted[0]));
        assert!(state.transferred.is_empty());
    }

    #[test]
    fn bgtask_auto_cancel_during_poll_wins_over_due_transfer_timer() {
        let scope = scope();
        let (owner, state) = mock_owner(true);
        let cancel_scope = scope.clone();
        let work: BgTaskFuture = Box::pin(poll_fn(move |_cx| -> Poll<ToolCallResult> {
            cancel_scope.cancel();
            Poll::Pending
        }));
        let outcome = block_on(run_bgtask(
            &owner,
            &scope,
            invocation(
                options(BgTaskMode::Auto, Some("job")),
                BgTaskDelays {
                    auto_after_ms: 1,
                    wake_delay_ms: 5,
                },
            ),
            BgTaskWork::Future(work),
        ));
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        let state = state.lock().unwrap();
        assert_eq!(state.admitted.len(), 1);
        assert!(state.abandoned.contains(&state.admitted[0]));
        assert!(state.transferred.is_empty());
        assert!(state.retained_work.is_none());
    }

    #[test]
    fn bgtask_auto_timer_transfers_same_invocation_and_returns_ack() {
        let scope = scope();
        let (owner, state) = mock_owner(true);
        let ack = block_on(run_bgtask_future(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Auto, Some("slow")), BgTaskDelays::default()),
            std::future::pending::<ToolCallResult>(),
        ))
        .unwrap();
        assert!(!ack.is_error);
        assert!(ack.output.contains("slow"));
        let state = state.lock().unwrap();
        assert_eq!(state.transferred, vec![BgTaskId::new("slow")]);
        assert!(state.abandoned.is_empty());
        assert!(state.retained_work.is_some());
    }

    #[test]
    fn bgtask_pre_cancelled_caller_does_not_admit_or_start_work() {
        let scope = scope();
        scope.cancel();
        let (owner, state) = mock_owner(true);
        let started = Arc::new(Mutex::new(false));
        let started_in_factory = Arc::clone(&started);
        let outcome = block_on(run_bgtask_factory(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Background, None), BgTaskDelays::default()),
            move |_scope| {
                *started_in_factory.lock().unwrap() = true;
                async move { result("unreachable") }
            },
        ));
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        assert!(!*started.lock().unwrap());
        let state = state.lock().unwrap();
        assert!(state.admitted.is_empty());
        assert!(state.transferred.is_empty());
    }

    #[test]
    fn bgtask_work_into_parts_instantiates_and_preserves_delivery() {
        let scope = scope();
        let expected_scope = scope.id();
        let (future, delivery) =
            BgTaskWork::Future(Box::pin(async { result("future") })).into_parts(scope.clone());
        assert!(delivery.is_none());
        assert_eq!(block_on(future).output, "future");

        let (future, delivery) = BgTaskWork::Factory(Box::new(
            move |instantiated| -> BgTaskFuture {
                assert_eq!(instantiated.id(), expected_scope);
                Box::pin(async { result("factory") })
            },
        ))
        .into_parts(scope.clone());
        assert!(delivery.is_none());
        assert_eq!(block_on(future).output, "factory");

        let calls = Arc::new(Mutex::new(Vec::new()));
        let calls_in = Arc::clone(&calls);
        let delivery: BgTaskDelivery = Box::new(move |_scope, result, budget| {
            calls_in.lock().unwrap().push(budget);
            Box::pin(async move {
                let mut result = result;
                result.output = format!("settled:{}", result.output);
                result
            })
        });
        let (future, delivery) =
            BgTaskWork::SettlingFuture(Box::pin(async { result("won") }), delivery)
                .into_parts(scope.clone());
        let delivery = delivery.expect("settling future keeps delivery");
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(block_on(future).output, "won");
        let settled = block_on(delivery(scope.clone(), result("winner"), Some(128)));
        assert_eq!(settled.output, "settled:winner");
        assert_eq!(*calls.lock().unwrap(), vec![Some(128)]);

        let calls_factory = Arc::new(Mutex::new(Vec::new()));
        let calls_factory_in = Arc::clone(&calls_factory);
        let delivery: BgTaskDelivery = Box::new(move |_scope, result, budget| {
            calls_factory_in.lock().unwrap().push(budget);
            Box::pin(async move { result })
        });
        let (future, delivery) = BgTaskWork::SettlingFactory(
            Box::new(|_scope| -> BgTaskFuture { Box::pin(async { result("factory-settled") }) }),
            delivery,
        )
        .into_parts(scope.clone());
        let delivery = delivery.expect("settling factory keeps delivery");
        assert_eq!(block_on(future).output, "factory-settled");
        let settled = block_on(delivery(scope, result("winning"), None));
        assert_eq!(settled.output, "winning");
        assert_eq!(*calls_factory.lock().unwrap(), vec![None]);
    }

    #[test]
    fn bgtask_settling_inline_delivery_runs_once_after_winner_without_budget() {
        let scope = scope();
        let (owner, state) = mock_owner(true);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let calls_in = Arc::clone(&calls);
        let state_for_delivery = Arc::clone(&state);
        let work_done = Arc::new(AtomicBool::new(false));
        let work_done_in = Arc::clone(&work_done);
        let outcome = block_on(run_bgtask_factory_with_delivery(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Auto, Some("inline")), BgTaskDelays::default()),
            move |_scope| {
                let work_done = Arc::clone(&work_done_in);
                async move {
                    work_done.store(true, Ordering::SeqCst);
                    result("real")
                }
            },
            move |scope, result, budget| {
                assert!(!scope.cancellation().is_cancelled());
                assert!(
                    state_for_delivery.lock().unwrap().abandoned.is_empty(),
                    "inline delivery must run before pending admission release"
                );
                assert!(work_done.load(Ordering::SeqCst));
                let mut result = Some(result);
                let mut polls = 0u8;
                Box::pin(poll_fn(move |cx| -> Poll<ToolCallResult> {
                    if polls == 0 {
                        polls += 1;
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    let mut result = result.take().expect("delivery polled once after completion");
                    calls_in.lock().unwrap().push((result.output.clone(), budget));
                    result.output = "delivered".to_string();
                    Poll::Ready(result)
                }))
            },
        ))
        .unwrap();
        assert_eq!(outcome.output, "delivered");
        assert_eq!(*calls.lock().unwrap(), vec![("real".to_string(), None)]);
        let state = state.lock().unwrap();
        assert_eq!(state.admitted.len(), 1);
        assert!(state.abandoned.contains(&state.admitted[0]));
        assert!(state.transferred.is_empty());

        let (owner, foreground_state) = mock_owner(true);
        let foreground_calls = Arc::new(Mutex::new(Vec::new()));
        let foreground_calls_in = Arc::clone(&foreground_calls);
        let outcome = block_on(run_bgtask_factory_with_delivery(
            &owner,
            &scope,
            invocation(options(BgTaskMode::Foreground, None), BgTaskDelays::default()),
            |_scope| async { result("foreground") },
            move |_scope, result, budget| {
                foreground_calls_in
                    .lock()
                    .unwrap()
                    .push((result.output.clone(), budget));
                Box::pin(async move {
                    let mut result = result;
                    result.output = "foreground-settled".to_string();
                    result
                })
            },
        ))
        .unwrap();
        assert_eq!(outcome.output, "foreground-settled");
        assert_eq!(
            *foreground_calls.lock().unwrap(),
            vec![("foreground".to_string(), None)]
        );
        assert!(foreground_state.lock().unwrap().admitted.is_empty());
    }

    #[test]
    fn bgtask_settling_same_poll_cancellation_drops_delivery_inline_and_transfer() {
        let foreground_scope = scope();
        let (owner, _state) = mock_owner(true);
        let calls = Arc::new(Mutex::new(0usize));
        let calls_in = Arc::clone(&calls);
        let cancel_scope = foreground_scope.clone();
        let work = BgTaskWork::SettlingFuture(
            Box::pin(poll_fn(move |_cx| -> Poll<ToolCallResult> {
                cancel_scope.cancel();
                Poll::Ready(result("same-poll winner"))
            })),
            Box::new(move |_scope, _result, _budget| {
                *calls_in.lock().unwrap() += 1;
                Box::pin(async { result("unreachable") })
            }),
        );
        let outcome = block_on(run_bgtask(
            &owner,
            &foreground_scope,
            invocation(options(BgTaskMode::Foreground, None), BgTaskDelays::default()),
            work,
        ));
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        assert_eq!(*calls.lock().unwrap(), 0);

        let inline_scope = scope();
        let (owner, state) = mock_owner(true);
        let calls = Arc::new(Mutex::new(0usize));
        let calls_in = Arc::clone(&calls);
        let cancel_scope = inline_scope.clone();
        let work = BgTaskWork::SettlingFuture(
            Box::pin(poll_fn(move |_cx| -> Poll<ToolCallResult> {
                cancel_scope.cancel();
                Poll::Ready(result("same-poll inline winner"))
            })),
            Box::new(move |_scope, _result, _budget| {
                *calls_in.lock().unwrap() += 1;
                Box::pin(async { result("unreachable") })
            }),
        );
        let outcome = block_on(run_bgtask(
            &owner,
            &inline_scope,
            invocation(options(BgTaskMode::Auto, Some("inline")), BgTaskDelays::default()),
            work,
        ));
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        assert_eq!(*calls.lock().unwrap(), 0);
        {
            let state = state.lock().unwrap();
            assert_eq!(state.admitted.len(), 1);
            assert!(state.abandoned.contains(&state.admitted[0]));
            assert!(state.transferred.is_empty());
            assert!(state.retained_work.is_none());
        }

        let transfer_scope = scope();
        let (owner, state) = mock_owner(true);
        let calls = Arc::new(Mutex::new(0usize));
        let calls_in = Arc::clone(&calls);
        let cancel_scope = transfer_scope.clone();
        let work = BgTaskWork::SettlingFuture(
            Box::pin(poll_fn(move |_cx| -> Poll<ToolCallResult> {
                cancel_scope.cancel();
                Poll::Pending
            })),
            Box::new(move |_scope, _result, _budget| {
                *calls_in.lock().unwrap() += 1;
                Box::pin(async { result("unreachable") })
            }),
        );
        let outcome = block_on(run_bgtask(
            &owner,
            &transfer_scope,
            invocation(options(BgTaskMode::Auto, Some("job")), BgTaskDelays::default()),
            work,
        ));
        assert!(matches!(outcome, Err(CoreError::Cancelled)));
        assert_eq!(*calls.lock().unwrap(), 0);
        let state = state.lock().unwrap();
        assert_eq!(state.admitted.len(), 1);
        assert!(state.abandoned.contains(&state.admitted[0]));
        assert!(state.transferred.is_empty());
        assert!(state.retained_work.is_none());
    }

    #[test]
    fn bgtask_settling_transfer_preserves_delivery_and_drops_on_failure() {
        let transfer_scope = scope();
        let (owner, state) = mock_owner(true);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let calls_in = Arc::clone(&calls);
        let work = BgTaskWork::SettlingFuture(
            Box::pin(std::future::pending::<ToolCallResult>()),
            Box::new(move |_scope, result, budget| {
                calls_in
                    .lock()
                    .unwrap()
                    .push((result.output.clone(), budget));
                Box::pin(async move {
                    let mut result = result;
                    result.output = format!("delivered:{}", result.output);
                    result
                })
            }),
        );
        let ack = block_on(run_bgtask(
            &owner,
            &transfer_scope,
            invocation(options(BgTaskMode::Auto, Some("slow")), BgTaskDelays::default()),
            work,
        ))
        .unwrap();
        assert!(!ack.is_error);
        assert!(calls.lock().unwrap().is_empty());
        let work = state
            .lock()
            .unwrap()
            .retained_work
            .take()
            .expect("transferred work");
        let (future, delivery) = work.into_parts(transfer_scope.clone());
        assert!(calls.lock().unwrap().is_empty());
        let delivery = delivery.expect("transferred delivery preserved");
        let settled = block_on(delivery(transfer_scope.clone(), result("winning"), Some(64)));
        assert_eq!(settled.output, "delivered:winning");
        assert_eq!(
            *calls.lock().unwrap(),
            vec![("winning".to_string(), Some(64))]
        );
        drop(future);

        let zero_scope = scope();
        let (owner, zero_state) = mock_owner(true);
        let zero_calls = Arc::new(Mutex::new(0usize));
        let zero_calls_in = Arc::clone(&zero_calls);
        let work = BgTaskWork::SettlingFuture(
            Box::pin(std::future::pending::<ToolCallResult>()),
            Box::new(move |_scope, _result, _budget| {
                *zero_calls_in.lock().unwrap() += 1;
                Box::pin(async { result("unreachable") })
            }),
        );
        let ack = block_on(run_bgtask(
            &owner,
            &zero_scope,
            invocation(
                options(BgTaskMode::Auto, Some("zero")),
                BgTaskDelays {
                    auto_after_ms: 0,
                    wake_delay_ms: 5,
                },
            ),
            work,
        ))
        .unwrap();
        assert!(!ack.is_error);
        assert_eq!(*zero_calls.lock().unwrap(), 0);
        let work = zero_state
            .lock()
            .unwrap()
            .retained_work
            .take()
            .expect("zero-threshold transfer");
        let (_future, delivery) = work.into_parts(zero_scope);
        assert!(delivery.is_some());

        let background_scope = scope();
        let (owner, background_state) = mock_owner(true);
        let background_calls = Arc::new(Mutex::new(0usize));
        let background_calls_in = Arc::clone(&background_calls);
        let ack = block_on(run_bgtask_factory_with_delivery(
            &owner,
            &background_scope,
            invocation(options(BgTaskMode::Background, Some("bg")), BgTaskDelays::default()),
            |_scope| async { result("background") },
            move |_scope, result, _budget| {
                *background_calls_in.lock().unwrap() += 1;
                Box::pin(async move { result })
            },
        ))
        .unwrap();
        assert!(!ack.is_error);
        assert_eq!(*background_calls.lock().unwrap(), 0);
        let work = background_state
            .lock()
            .unwrap()
            .retained_work
            .take()
            .expect("background transfer");
        let (_future, delivery) = work.into_parts(background_scope);
        assert!(delivery.is_some());

        let fail_scope = scope();
        let fail_state = Arc::new(Mutex::new(MockState::default()));
        let owner: Arc<dyn BgTaskOwner> = Arc::new(MockOwner {
            delay_ready: true,
            fail_transfer: true,
            state: Arc::clone(&fail_state),
            manual_timers: None,
        });
        let fail_calls = Arc::new(Mutex::new(0usize));
        let fail_calls_in = Arc::clone(&fail_calls);
        let work = BgTaskWork::SettlingFuture(
            Box::pin(std::future::pending::<ToolCallResult>()),
            Box::new(move |_scope, _result, _budget| {
                *fail_calls_in.lock().unwrap() += 1;
                Box::pin(async { result("unreachable") })
            }),
        );
        let outcome = block_on(run_bgtask(
            &owner,
            &fail_scope,
            invocation(options(BgTaskMode::Background, Some("fail")), BgTaskDelays::default()),
            work,
        ));
        assert!(outcome.is_err());
        assert_eq!(*fail_calls.lock().unwrap(), 0);
        assert!(fail_state.lock().unwrap().retained_work.is_none());
    }

    #[test]
    fn wait_receipt_links_ordered_terminal_result_snapshots_once() {
        let snapshot = |id: &str, status: BgTaskStatus, result: Option<ToolCallResult>| {
            BgTaskSnapshot {
                task_id: BgTaskId::new(id),
                description: format!("task {id}"),
                policy: BgTaskPolicy::Always,
                status,
                origin: BgTaskOrigin {
                    execution_id: format!("exec-{id}"),
                    call_id: format!("call-{id}"),
                    ..origin()
                },
                started_at_ms: 1,
                finished_at_ms: status.is_terminal().then_some(2),
                result,
            }
        };
        let result = |id: &str, is_error: bool| ToolCallResult {
            call_id: format!("call-{id}"),
            name: "mock".to_string(),
            output: "real output".to_string(),
            is_error,
            truncated: false,
            images: Vec::new(),
        };
        let running = snapshot("run", BgTaskStatus::Running, None);
        let succeeded = snapshot(
            "done",
            BgTaskStatus::Succeeded,
            Some(result("done", false)),
        );
        let failed = snapshot("fail", BgTaskStatus::Failed, Some(result("fail", true)));
        let cancelled = snapshot("cancel", BgTaskStatus::Cancelled, None);
        let unknown = snapshot("unknown", BgTaskStatus::OutcomeUnknown, None);
        let mut invalid = snapshot(
            "bad",
            BgTaskStatus::Succeeded,
            Some(result("bad", false)),
        );
        invalid.description = "   ".to_string();

        assert_eq!(
            succeeded.report_presentation_execution_id().as_deref(),
            Some("bgtask-report:done@exec-done")
        );
        assert!(running.report_presentation_execution_id().is_none());
        assert!(cancelled.report_presentation_execution_id().is_none());
        assert!(unknown.report_presentation_execution_id().is_none());
        assert!(invalid.report_presentation_execution_id().is_none());

        let snapshots = vec![
            running,
            succeeded.clone(),
            failed,
            cancelled,
            unknown,
            invalid,
            succeeded,
        ];
        let expected = vec![
            "bgtask-report:done@exec-done".to_string(),
            "bgtask-report:fail@exec-fail".to_string(),
        ];
        let receipt = BgTaskWaitReceipt::for_snapshots(&snapshots, |_| {});
        assert_eq!(receipt.report_execution_ids(), expected.as_slice());
        drop(receipt);

        let scope = scope();
        install_bgtask_wait_receipts(&scope);
        let committed = Arc::new(AtomicBool::new(false));
        let committed_in_callback = Arc::clone(&committed);
        let receipt = BgTaskWaitReceipt::for_snapshots(&snapshots, move |value| {
            committed_in_callback.store(value, Ordering::SeqCst);
        });
        let wait_scope = scope.fork();
        publish_bgtask_wait_receipt(&wait_scope, receipt);
        let receipt = take_bgtask_wait_receipt(&wait_scope).expect("wait receipt");
        register_bgtask_wait_receipt(&scope, "exec-wait", receipt).expect("register receipt");
        assert_eq!(
            accepted_bgtask_wait_report_execution_ids(&scope, "exec-wait"),
            None,
            "unaccepted receipts expose no links"
        );
        accept_bgtask_wait_receipt(&scope, "exec-wait");
        assert_eq!(
            accepted_bgtask_wait_report_execution_ids(&scope, "exec-wait"),
            Some(expected.clone()),
            "accepted receipts expose ordered links without consuming them"
        );
        assert_eq!(
            accepted_bgtask_wait_report_execution_ids(&scope, "exec-wait"),
            Some(expected),
            "reading accepted links is non-consuming"
        );
        commit_bgtask_wait_receipt(&scope, "exec-wait");
        assert!(committed.load(Ordering::SeqCst));
        assert_eq!(
            accepted_bgtask_wait_report_execution_ids(&scope, "exec-wait"),
            None
        );
    }

    #[test]
    fn transferred_wait_receipt_moves_to_worker_owner_without_release() {
        let caller = scope().fork();
        install_bgtask_wait_receipts(&caller);
        let snapshot = BgTaskSnapshot {
            task_id: BgTaskId::new("linked"),
            description: "linked task".to_string(),
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin: origin(),
            started_at_ms: 1,
            finished_at_ms: Some(2),
            result: Some(result("done")),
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
        let wait_scope = caller.fork();
        publish_bgtask_wait_receipt(&wait_scope, receipt);
        let receipt = take_bgtask_wait_receipt(&wait_scope).expect("wait receipt");
        register_bgtask_wait_receipt(&caller, "exec-1", receipt).expect("register receipt");
        accept_bgtask_wait_receipt(&caller, "exec-1");

        let worker = caller.fork();
        own_bgtask_wait_receipts(&worker, "exec-1");
        release_bgtask_wait_receipt(&caller, "exec-1");
        assert_eq!(
            accepted_bgtask_wait_report_execution_ids(&worker, "exec-1"),
            Some(vec!["bgtask-report:linked@exec-1".to_string()]),
            "batch cleanup must not release a transferred worker's receipt"
        );
        assert!(!committed.load(Ordering::SeqCst));
        assert!(!released.load(Ordering::SeqCst));

        commit_bgtask_wait_receipt(&worker, "exec-1");
        assert!(committed.load(Ordering::SeqCst));
        assert!(!released.load(Ordering::SeqCst));
        assert_eq!(
            accepted_bgtask_wait_report_execution_ids(&worker, "exec-1"),
            None
        );
    }

    struct AdapterOwner {
        calls: Arc<Mutex<Vec<&'static str>>>,
    }

    impl AdapterOwner {
        fn summary() -> BgTaskSummary {
            BgTaskSummary {
                task_id: BgTaskId::new("task-1"),
                description: "background work".to_string(),
                policy: BgTaskPolicy::Always,
                status: BgTaskStatus::Running,
                origin: origin(),
                started_at_ms: 1,
                finished_at_ms: None,
            }
        }

        fn snapshot() -> BgTaskSnapshot {
            BgTaskSnapshot {
                task_id: BgTaskId::new("task-1"),
                description: "background work".to_string(),
                policy: BgTaskPolicy::Always,
                status: BgTaskStatus::Running,
                origin: origin(),
                started_at_ms: 1,
                finished_at_ms: None,
                result: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl BgTaskOwner for AdapterOwner {
        fn delay(&self, _duration: Duration) -> BgTaskDelay {
            Box::pin(std::future::pending::<()>())
        }

        fn admit(
            &self,
            _caller_scope: &Scope,
            _invocation: &BgTaskInvocation,
        ) -> CoreResult<BgTaskAdmission> {
            Err(bgtask_error("unused"))
        }

        fn abandon_pending(&self, _admission: &BgTaskAdmission) {}

        fn transfer(
            &self,
            _admission: BgTaskAdmission,
            _invocation: BgTaskInvocation,
            _work: BgTaskWork,
        ) -> CoreResult<BgTaskAck> {
            Err(bgtask_error("unused"))
        }

        async fn state(
            &self,
            _caller_scope: &Scope,
            _task_id: &BgTaskId,
        ) -> CoreResult<Option<BgTaskStatus>> {
            Err(bgtask_error("unused"))
        }

        async fn list(&self, _caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>> {
            self.calls.lock().unwrap().push("list");
            Ok(vec![Self::summary()])
        }

        async fn get(
            &self,
            _caller_scope: &Scope,
            _task_id: &BgTaskId,
        ) -> CoreResult<Option<BgTaskSnapshot>> {
            self.calls.lock().unwrap().push("get");
            Ok(Some(Self::snapshot()))
        }

        async fn stop(
            &self,
            _caller_scope: &Scope,
            _task_id: &BgTaskId,
        ) -> CoreResult<Option<BgTaskStopOutcome>> {
            Err(bgtask_error("unused"))
        }

        async fn wait(
            &self,
            _caller_scope: &Scope,
            _request: BgTaskWaitRequest,
        ) -> CoreResult<BgTaskWaitOutcome> {
            self.calls.lock().unwrap().push("wait");
            Ok(BgTaskWaitOutcome {
                matched: true,
                timed_out: false,
                tasks: Vec::new(),
            })
        }
    }

    #[test]
    fn bgtask_owner_target_adapters_delegate_absent_and_reject_explicit() {
        let scope = scope();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let owner: Arc<dyn BgTaskOwner> = Arc::new(AdapterOwner {
            calls: Arc::clone(&calls),
        });
        let task_id = BgTaskId::new("task-1");

        let summaries = block_on(owner.list_for(&scope, None)).expect("absent selector delegates");
        assert_eq!(summaries, vec![AdapterOwner::summary()]);
        let snapshot = block_on(owner.get_for(&scope, &task_id, None))
            .expect("absent selector delegates")
            .expect("mock snapshot");
        assert_eq!(snapshot, AdapterOwner::snapshot());
        let outcome = block_on(owner.wait_for(&scope, BgTaskWaitRequest::default(), None))
            .expect("absent selector delegates");
        assert!(outcome.matched);
        assert!(!outcome.timed_out);
        assert!(outcome.tasks.is_empty());
        assert_eq!(*calls.lock().unwrap(), vec!["list", "get", "wait"]);

        let peer = AgentId::new("peer");
        for error in [
            block_on(owner.list_for(&scope, Some(&peer))).expect_err("explicit list target rejected"),
            block_on(owner.get_for(&scope, &task_id, Some(&peer)))
                .expect_err("explicit get target rejected"),
            block_on(owner.wait_for(&scope, BgTaskWaitRequest::default(), Some(&peer)))
                .expect_err("explicit wait target rejected"),
        ] {
            assert!(matches!(
                error,
                CoreError::External { extension, .. } if extension == "rcode-protocol"
            ));
        }
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["list", "get", "wait"],
            "rejected explicit targets never delegate"
        );
    }

    fn invocation_for(
        exec_id: &str,
        provider: Arc<dyn Tool>,
        options: BgTaskOptions,
        delays: BgTaskDelays,
    ) -> BgTaskInvocation {
        let request = ToolCallRequest {
            id: format!("call-{exec_id}"),
            name: "mock".to_string(),
            arguments: Map::new(),
        };
        let presentation = ToolPresentation::running(
            SessionId::new("session"),
            AgentId::new("agent"),
            TurnId::new("turn"),
            exec_id.to_string(),
            None,
            true,
            &request,
        );
        BgTaskInvocation {
            request,
            options,
            delays,
            presentation: ToolPresentationOwner::new(presentation).handle(),
            provider,
        }
    }

    struct OptOutTool;

    #[async_trait::async_trait]
    impl Tool for OptOutTool {
        fn definition(&self) -> ToolDefinition {
            StubTool.definition()
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: Map<String, Value>,
        ) -> CoreResult<String> {
            Ok("ok".to_string())
        }

        fn auto_during_approval(&self) -> bool {
            false
        }
    }

    fn wait_until(condition: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !condition() {
            assert!(std::time::Instant::now() < deadline, "timed out waiting on state");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn bg_wait_auto_default_times_out_pending_approval_with_cause_specific_ack() {
        let scope = scope();
        let tracker = ApprovalWaitTracker::new();
        scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        let pending_guard = tracker.begin_pending();
        assert!(tracker.is_pending());

        let (owner, state) = mock_owner(true);
        let mut delays = BgTaskDelays::default();
        delays.auto_after_ms = 50;
        let ack_result = block_on(run_bgtask_future(
            &owner,
            &scope,
            invocation_for(
                "exec-wait-pending-ack",
                Arc::new(StubTool),
                options(BgTaskMode::Auto, Some("pending-auto")),
                delays,
            ),
            std::future::pending::<ToolCallResult>(),
        ))
        .unwrap();
        drop(pending_guard);

        assert!(!ack_result.is_error);
        assert_eq!(
            ack_result.output,
            "Background task `pending-auto` moved to background: Auto timeout while waiting for user approval, not a stalled execution: background work"
        );
        assert!(!ack_result.output.contains("USER APPROVAL"));
        assert!(!ack_result.output.contains("started"));
        assert!(!ack_result.output.to_lowercase().contains("retry"));

        // Slot was set on the per-invocation tracker before `owner.transfer` ran, and paired-row
        // settlement renders `tool_result_for_reason` while keeping the 5-field extra schema.
        let state = state.lock().unwrap();
        assert_eq!(
            state.observed_reasons,
            vec![Some(BgTaskTransferReason::AutoApprovalPending)]
        );
        assert_eq!(tracker.transfer_reason(), Some(BgTaskTransferReason::AutoApprovalPending));
        let ack = state.acks[0].clone();
        assert_eq!(
            ack.tool_result_for_reason(BgTaskTransferReason::AutoApprovalPending).output,
            ack_result.output
        );
        assert_eq!(
            ack.tool_result().output,
            ack.tool_result_for_reason(BgTaskTransferReason::AutoThreshold).output
        );
        let mut message = DialogMessage::tool_result(&ack_result, 10);
        ack.write_to_message(&mut message).unwrap();
        assert_eq!(message.content, ack_result.output);
        assert_eq!(message.bg_task_ack(), Some(ack));
        let stored = message.extra.get(BGTASK_KEY).unwrap();
        let mut keys: Vec<&str> = stored
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["description", "origin", "policy", "task_id", "version"]
        );
    }

    #[test]
    fn bg_wait_all_four_receipt_reasons_are_distinct_and_never_misclaim_pending() {
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("reasons"),
            description: "background work".to_string(),
            policy: BgTaskPolicy::Always,
            origin: origin(),
        };
        let explicit = ack.tool_result_for_reason(BgTaskTransferReason::ExplicitBackground);
        let immediate = ack.tool_result_for_reason(BgTaskTransferReason::AutoImmediate);
        let ordinary = ack.tool_result_for_reason(BgTaskTransferReason::AutoThreshold);
        let pending = ack.tool_result_for_reason(BgTaskTransferReason::AutoApprovalPending);

        assert_eq!(
            ordinary.output,
            "Background task `reasons` moved to background after Auto timeout elapsed: background work"
        );
        assert!(ordinary.output.contains("Auto timeout"));
        assert!(!ordinary.output.contains("started"));
        assert!(pending.output.contains("waiting"));
        assert!(!pending.output.contains("started"));
        assert!(!pending.output.to_lowercase().contains("retry"));
        assert_eq!(
            [&explicit.output, &immediate.output, &ordinary.output, &pending.output]
                .into_iter()
                .collect::<HashSet<_>>()
                .len(),
            4
        );
        for receipt in [&explicit, &immediate, &ordinary] {
            assert!(!receipt.output.to_lowercase().contains("approval"));
            assert!(!receipt.output.to_lowercase().contains("pending"));
            assert!(!receipt.output.to_lowercase().contains("stalled"));
        }

        // Immediate Auto and explicit Background never claim pending even while an approval
        // is pending on the work scope.
        let scope = scope();
        let tracker = ApprovalWaitTracker::new();
        scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        let guard = tracker.begin_pending();

        let (explicit_owner, _) = mock_owner(true);
        let explicit_live = block_on(run_bgtask_future(
            &explicit_owner,
            &scope,
            invocation_for(
                "exec-wait-explicit-live",
                Arc::new(StubTool),
                options(BgTaskMode::Background, Some("exp-live")),
                BgTaskDelays::default(),
            ),
            std::future::pending::<ToolCallResult>(),
        ))
        .unwrap();
        assert_eq!(explicit_live.output, explicit.output.replace("reasons", "exp-live"));

        let (imm_owner, _) = mock_owner(true);
        let imm_live = block_on(run_bgtask_future(
            &imm_owner,
            &scope,
            invocation_for(
                "exec-wait-imm-live",
                Arc::new(StubTool),
                options(BgTaskMode::Auto, Some("imm-live")),
                BgTaskDelays {
                    auto_after_ms: 0,
                    wake_delay_ms: 5,
                },
            ),
            std::future::pending::<ToolCallResult>(),
        ))
        .unwrap();
        assert_eq!(imm_live.output, immediate.output.replace("reasons", "imm-live"));
        drop(guard);

        let (ord_owner, _) = mock_owner(true);
        let ord_live = block_on(run_bgtask_future(
            &ord_owner,
            &scope,
            invocation_for(
                "exec-wait-ord-live",
                Arc::new(StubTool),
                options(BgTaskMode::Auto, Some("ord-live")),
                BgTaskDelays::default(),
            ),
            std::future::pending::<ToolCallResult>(),
        ))
        .unwrap();
        assert_eq!(
            ord_live.output,
            "Background task `ord-live` moved to background after Auto timeout elapsed: background work"
        );
    }

    #[test]
    fn bg_wait_opt_out_suspends_auto_until_final_approval_clears_then_fresh_timer() {
        let scope = scope();
        let tracker = ApprovalWaitTracker::new();
        scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        let first = tracker.begin_pending();
        let second = tracker.begin_pending();

        let timers = Arc::new(ManualTimers::default());
        let mock = Arc::new(MockOwner {
            delay_ready: false,
            fail_transfer: false,
            state: Arc::new(Mutex::new(MockState::default())),
            manual_timers: Some(Arc::clone(&timers)),
        });
        let state = Arc::clone(&mock.state);
        let owner: Arc<dyn BgTaskOwner> = mock;
        let inv = invocation_for(
            "exec-wait-opt-out",
            Arc::new(OptOutTool),
            options(BgTaskMode::Auto, Some("opt-out")),
            BgTaskDelays {
                auto_after_ms: 50,
                wake_delay_ms: 5,
            },
        );
        inv.validate().unwrap();
        let thread_scope = scope.clone();
        let handle = std::thread::spawn(move || {
            block_on(run_bgtask(
                &owner,
                &thread_scope,
                inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            ))
        });

        wait_until(|| !timers.flags.lock().unwrap().is_empty());
        timers.flags.lock().unwrap()[0].store(true, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(30));
        assert!(state.lock().unwrap().transferred.is_empty());

        // Only one of two overlapping approvals cleared: still pending and suspended.
        drop(first);
        std::thread::sleep(Duration::from_millis(30));
        assert_eq!(timers.flags.lock().unwrap().len(), 1);
        assert!(state.lock().unwrap().transferred.is_empty());

        // Final outstanding approval clears: fresh full timer replaces the already-due one.
        drop(second);
        wait_until(|| timers.flags.lock().unwrap().len() >= 2);
        std::thread::sleep(Duration::from_millis(20));
        assert!(state.lock().unwrap().transferred.is_empty());

        timers.flags.lock().unwrap()[1].store(true, Ordering::SeqCst);
        let ack = handle.join().unwrap().unwrap();
        assert_eq!(
            ack.output,
            "Background task `opt-out` moved to background after Auto timeout elapsed: background work"
        );
        assert_eq!(state.lock().unwrap().transferred, vec![BgTaskId::new("opt-out")]);
    }

    #[test]
    fn bg_wait_default_policy_restarts_interval_after_mid_call_approval_and_completes() {
        let scope = scope();
        let tracker = ApprovalWaitTracker::new();
        scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        let timers = Arc::new(ManualTimers::default());
        let mock = Arc::new(MockOwner {
            delay_ready: false,
            fail_transfer: false,
            state: Arc::new(Mutex::new(MockState::default())),
            manual_timers: Some(Arc::clone(&timers)),
        });
        let state = Arc::clone(&mock.state);
        let owner: Arc<dyn BgTaskOwner> = mock;
        let inv = invocation_for(
            "exec-wait-mid-call",
            Arc::new(StubTool),
            options(BgTaskMode::Auto, Some("mid-call")),
            BgTaskDelays {
                auto_after_ms: 50,
                wake_delay_ms: 5,
            },
        );
        let release = Arc::new(AtomicBool::new(false));
        let release_in = Arc::clone(&release);
        let thread_scope = scope.clone();
        let handle = std::thread::spawn(move || {
            let work = BgTaskWork::Future(Box::pin(poll_fn(move |_cx| {
                if release_in.load(Ordering::SeqCst) {
                    Poll::Ready(result("inline-after-approval"))
                } else {
                    Poll::Pending
                }
            })));
            block_on(run_bgtask(&owner, &thread_scope, inv, work))
        });

        wait_until(|| !timers.flags.lock().unwrap().is_empty());
        let mid = tracker.begin_pending();
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(timers.flags.lock().unwrap().len(), 1);
        drop(mid);
        wait_until(|| timers.flags.lock().unwrap().len() >= 2);

        release.store(true, Ordering::SeqCst);
        let outcome = handle.join().unwrap().unwrap();
        assert_eq!(outcome.output, "inline-after-approval");
        let state = state.lock().unwrap();
        assert!(state.transferred.is_empty());
        assert_eq!(state.admitted.len(), 1);
        assert_eq!(state.abandoned, state.admitted);
    }

    #[test]
    fn bg_wait_auto_coalesced_clear_within_one_poll_still_restarts_fresh_timer() {
        let scope = scope();
        let tracker = ApprovalWaitTracker::new();
        scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        let timers = Arc::new(ManualTimers::default());
        let mock = Arc::new(MockOwner {
            delay_ready: false,
            fail_transfer: false,
            state: Arc::new(Mutex::new(MockState::default())),
            manual_timers: Some(Arc::clone(&timers)),
        });
        let owner: Arc<dyn BgTaskOwner> = mock;
        let inv = invocation_for(
            "exec-wait-coalesced-clear",
            Arc::new(StubTool),
            options(BgTaskMode::Auto, Some("coalesced")),
            BgTaskDelays {
                auto_after_ms: 50,
                wake_delay_ms: 5,
            },
        );

        // Complete a whole pending->clear cycle inside the FIRST poll of work so two
        // `is_pending()` samples around that poll both read false (coalesced transition).
        let tracker_in_work = tracker.clone();
        let first_poll = AtomicBool::new(true);
        let work = BgTaskWork::Future(Box::pin(poll_fn(move |_cx| {
            if first_poll.swap(false, Ordering::SeqCst) {
                let guard = tracker_in_work.begin_pending();
                drop(guard);
            }
            Poll::Pending
        })));

        // Run on a thread and wait for the in-poll coalesced clear to install fresh timer #2.
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let result = block_on(run_bgtask(&owner, &scope, inv, work)).unwrap();
            tx.send(result).unwrap();
        });
        wait_until(|| timers.flags.lock().unwrap().len() >= 2);
        assert_eq!(tracker.final_clear_count(), 1);
        // Timer #0 never fires; only the fresh timer #1 can cause this transfer.
        assert!(!timers.flags.lock().unwrap()[0].load(Ordering::SeqCst));
        timers.flags.lock().unwrap()[1].store(true, Ordering::SeqCst);
        let ack = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(
            ack.output,
            "Background task `coalesced` moved to background after Auto timeout elapsed: background work"
        );
        handle.join().unwrap();
    }

    #[test]
    fn bg_wait_auto_clear_during_due_timer_poll_arms_fresh_interval_not_stale_deadline() {
        let scope = scope();
        let tracker = ApprovalWaitTracker::new();
        scope.set_local(&keys::TOOL_APPROVAL_WAIT, tracker.clone());
        // Approval is pending when Auto starts and timer #0 is armed (`last_clear_count == 0`).
        let pending_guard = tracker.begin_pending();

        let timers = Arc::new(ManualTimers::default());
        // Clear the approval inside timer #0's poll AFTER the pre-poll checks and make that
        // stale timer ready — the exact BgGate #3 window between pre-poll check and handoff.
        timers
            .hooks
            .lock()
            .unwrap()
            .push_back(Box::new(move |flag| {
                drop(pending_guard);
                flag.store(true, Ordering::SeqCst);
            }));

        let mock = Arc::new(MockOwner {
            delay_ready: false,
            fail_transfer: false,
            state: Arc::new(Mutex::new(MockState::default())),
            manual_timers: Some(Arc::clone(&timers)),
        });
        let state = Arc::clone(&mock.state);
        let owner: Arc<dyn BgTaskOwner> = mock;
        let inv = invocation_for(
            "exec-wait-in-poll-clear",
            Arc::new(StubTool),
            options(BgTaskMode::Auto, Some("in-poll-clear")),
            BgTaskDelays {
                auto_after_ms: 50,
                wake_delay_ms: 5,
            },
        );
        let handle = std::thread::spawn(move || {
            block_on(run_bgtask(
                &owner,
                &scope,
                inv,
                BgTaskWork::Future(Box::pin(std::future::pending::<ToolCallResult>())),
            ))
        });

        // Stale timer #0 became Ready while clearing approval; handoff must have armed fresh
        // timer #1 instead of transferring on the stale deadline with AutoThreshold.
        wait_until(|| timers.flags.lock().unwrap().len() >= 2);
        std::thread::sleep(Duration::from_millis(30));
        assert!(state.lock().unwrap().transferred.is_empty());
        assert!(!timers.flags.lock().unwrap()[1].load(Ordering::SeqCst));

        // Only the fresh full interval timer #1 may transfer now (with no approval pending).
        timers.flags.lock().unwrap()[1].store(true, Ordering::SeqCst);
        let ack = handle.join().unwrap().unwrap();
        assert_eq!(
            ack.output,
            "Background task `in-poll-clear` moved to background after Auto timeout elapsed: background work"
        );
        assert_eq!(
            state.lock().unwrap().transferred,
            vec![BgTaskId::new("in-poll-clear")]
        );
    }
}
