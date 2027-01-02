//! `dyn ToolExecutor` implementation: validation, hooks, policy checks, bounded concurrency, and
//! ordered results under the caller's own `&Scope`.
//!
//! Spec: TOOL-API-03, TOOL-ACC-01, TOOL-ACC-02, TOOL-ACC-05, TOOL-ACC-09, TOOL-EXC-04,
//! CTR-DEC-07

use crate::config::{self, EditMode as ConfigEditMode};
use crate::deferred;
use crate::events::{self, Identity};
use crate::executor_bgtask;
use crate::output;
use crate::policy;
use crate::private_capture::{self, CaptureGuard};
use crate::virtual_output;
use crate::tools::{
    read_extra_clipped, EditState, EditTool, ReadFileTool, ResumeSubagentTool,
    SpawnCustomSubagentTool, SpawnSubagentTool, SubagentLimits, CALL_ID_ARGUMENT,
    EDIT_MODE_ARGUMENT,
};
use crate::{BgtaskTimingSampler, EditModeSampler, ToolFlagSampler};
use futures_util::pin_mut;
use futures_util::stream::{self, StreamExt};
use rcode_core::{CoreError, CoreResult, EventTopic, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, run_bgtask_factory_with_delivery, topics, accept_bgtask_wait_receipt,
    install_bgtask_wait_receipts, release_bgtask_wait_receipt, AgentId, ApprovalWaitTracker,
    BgTaskDelays, BgTaskFuture, BgTaskInvocation, ChildDisplayEvent, InlineResultDelivery,
    PrivateResultAccess, ToolApprovalBatchMonitor,
    SessionController, SessionId, Tool, ToolBatchCompletedEvent, ToolBatchRequestedEvent,
    ToolCallCompletedEvent, ToolFileVisitedEvent,
    ToolCallRequest, ToolCallResult, ToolCallStartedEvent, ToolDefinition, ToolErrorHookPayload,
    ToolExecuteHookPayload, ToolExecutor, ToolFeedback, ToolPresentation, ToolPresentationHandle,
    ToolPresentationHints, ToolPresentationMode, ToolPresentationOwner, ToolPresentationStatus,
    ToolPreview, ToolResultDisplay, ToolOverlay, ToolRegistry, ToolResultHookPayload, TurnId,
    WorkspacePolicy, DeferredToolSet,
    DeferredToolSelectionAuthority, FileOperation, McpInvocationBinding, McpInvocationRoute,
    NativeToolSelections, ProjectedNativeToolSet,
    ToolHandoffReceipt, ToolImageOutput,
    DYNAMIC_TOOL_BRIDGE_NAME, RESERVED_TOOL_ARGUMENTS, TOOL_DESCRIPTION_ARGUMENT,
    validate_tool_description,
};
use serde_json::{Map, Value};
use std::future::{poll_fn, Future};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

static NEXT_STANDALONE_EXECUTION_ID: AtomicU64 = AtomicU64::new(1);

/// Internal-only invocation argument carrying the validated optional description to bound
/// filesystem tools for approval display. It never appears in provider schemas or tool calls.
pub(crate) const DESCRIPTION_ARGUMENT: &str = "__rcode_description";

/// Ordered per-call model-visible error for a mixed `auto_during_approval` batch rejection.
const MIXED_AUTO_DURING_APPROVAL_MESSAGE: &str = "mixed auto_during_approval policies in tool batch: tools allowing Auto during user approval and tools opting out of it cannot run together; split the batch into separate batches that each use a single auto_during_approval policy";

fn next_standalone_execution_id() -> String {
    let sequence = NEXT_STANDALONE_EXECUTION_ID.fetch_add(1, Ordering::Relaxed);
    format!("standalone-tool-{sequence}")
}

/// Registers a one-shot capture publication with an enrolled inline presentation handle.
///
/// The action retains the original caller scope and its effective grant, never the handle or
/// the handle's scope. If enrollment rejects registration, the staged preimage is discarded and
/// no locator is published.
fn stage_inline_capture(
    presentation: &ToolPresentationHandle,
    capture: &CaptureGuard,
    inline_scope: &Scope,
    max_output_chars: usize,
) {
    if !presentation.is_enrolled() || !capture.has_pending_capture() {
        return;
    }
    let action_capture = capture.clone();
    let action_scope = inline_scope.clone();
    let action_grant: Option<Arc<dyn PrivateResultAccess>> = inline_scope
        .get_inherited(&keys::PRIVATE_RESULTS)
        .ok()
        .flatten();
    let action: InlineResultDelivery = Box::new(move |mut result: ToolCallResult| -> BgTaskFuture {
        Box::pin(async move {
            action_capture
                .finalize_result_with_grant(
                    &action_scope,
                    action_grant,
                    &mut result,
                    max_output_chars,
                )
                .await;
            result
        })
    });
    if !presentation.stage_delivery(action) {
        capture.discard();
    }
}

async fn publish_presentation_start(scope: &Scope, presentation: &ToolPresentationHandle) {
    events::publish_presentation(
        scope,
        &topics::TOOL_PRESENTATION_STARTED,
        presentation.snapshot(),
    )
    .await;
}

/// Compares invocation arguments while ignoring the reserved framework arguments.
///
/// Spec: TOOL-API-03
fn hook_arguments_equal(input: &Map<String, Value>, output: &Map<String, Value>) -> bool {
    fn is_framework(key: &str) -> bool {
        RESERVED_TOOL_ARGUMENTS.contains(&key)
    }
    let input_framework = input
        .keys()
        .filter(|key| is_framework(key.as_str()))
        .count();
    let output_framework = output
        .keys()
        .filter(|key| is_framework(key.as_str()))
        .count();
    input.len().saturating_sub(input_framework)
        == output.len().saturating_sub(output_framework)
        && input
            .iter()
            .filter(|(key, _)| !is_framework(key.as_str()))
            .all(|(key, value)| output.get(key) == Some(value))
}

/// Extracts and validates the reserved top-level invocation description from one boundary.
///
/// `None` means the key was absent and the tool allows optional descriptions.
fn extract_validated_description(
    arguments: &mut Map<String, Value>,
    required: bool,
) -> Result<Option<String>, String> {
    let value = arguments.remove(TOOL_DESCRIPTION_ARGUMENT);
    validate_tool_description(value.as_ref(), required)
        .map(|description| description.map(str::to_string))
        .map_err(|error| error.to_string())
}

/// Inserts a validated top-level description into framework-aware invocation arguments.
fn insert_description(arguments: &mut Map<String, Value>, description: &str) {
    arguments.insert(
        TOOL_DESCRIPTION_ARGUMENT.to_string(),
        Value::String(description.to_string()),
    );
}

/// Selects the display title from an optional provider title and the original invocation
/// description.
///
/// A declared provider title wins; otherwise an invocation description distinct from the
/// compact operation target stands alone. The target is a separate display field and is never
/// folded into the title, and an equivalent description is not repeated. An absent title leaves
/// the normal tool-name fallback.
///
/// Spec: TOOL-API-04, PROTO-API-13
fn resolve_presentation_title(
    provider_title: Option<String>,
    description: Option<&str>,
    target: Option<&str>,
) -> Option<String> {
    if let Some(title) = provider_title.filter(|title| !title.trim().is_empty()) {
        return Some(title);
    }
    let description = description?;
    if target.is_some_and(|target| target.trim() == description.trim()) {
        return None;
    }
    Some(description.to_string())
}

/// Whether a before-execute hook changed the invocation relative to its hook input.
///
/// Framework options are executor-owned; identity and real argument changes count as rewrites.
///
/// Spec: TOOL-API-03
fn before_hook_rewrote_call(
    input: &ToolCallRequest,
    id: &str,
    name: &str,
    arguments: &Map<String, Value>,
) -> bool {
    input.id != id || input.name != name || !hook_arguments_equal(&input.arguments, arguments)
}

/// Enforces the captured output ceiling on a recovered handoff-receipt outcome without
/// reclassifying it or altering its settled error flag (`TOOL-API-03`, `MCP-ERR-01`).
fn native_tool_redirect_message(target_name: &str) -> String {
    format!(
        "tool '{target_name}' is already available natively; invoke '{target_name}' directly instead of dynamic_tool"
    )
}

fn cap_handoff_outcome(outcome: ToolCallResult, max_output_chars: usize) -> ToolCallResult {
    output::cap_result(outcome, max_output_chars)
}

/// Records whether the post-hook result is the exact authoritative wait output.
///
/// The decision is made before the post-hook output cap so a hook that rewrites or expands
/// output cannot disguise the rewrite by being truncated back to the original bytes. Returns
/// whether the receipt was accepted unmodified.
fn settle_wait_receipt_after_hooks(scope: &Scope, execution_id: &str, rewritten: bool) -> bool {
    if rewritten {
        release_bgtask_wait_receipt(scope, execution_id);
        false
    } else {
        accept_bgtask_wait_receipt(scope, execution_id);
        true
    }
}

/// Releases a still-pending wait receipt if the invocation is cancelled or abandoned before
/// hooks decide its acceptance.
struct WaitReceiptGuard {
    scope: Scope,
    execution_id: String,
    armed: bool,
}

impl WaitReceiptGuard {
    fn new(scope: &Scope, execution_id: String) -> Self {
        Self {
            scope: scope.clone(),
            execution_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WaitReceiptGuard {
    fn drop(&mut self) {
        if self.armed {
            release_bgtask_wait_receipt(&self.scope, &self.execution_id);
        }
    }
}

/// Settles or discards deferred hashline read credit for one bound `read` call.
struct ReadCreditGuard {
    state: Option<(Arc<EditState>, Scope, String, ConfigEditMode)>,
    edit: bool,
    settled: bool,
}

impl ReadCreditGuard {
    fn new(
        state: Option<Arc<EditState>>,
        mode: Option<ConfigEditMode>,
        scope: &Scope,
        edit: bool,
        credit_id: String,
    ) -> Self {
        Self {
            state: state
                .zip(mode)
                .map(|(state, mode)| (state, scope.clone(), credit_id, mode)),
            settled: false,
            edit,
        }
    }

    fn settle(&mut self, output: &str, truncated: bool) {
        if let Some((state, scope, credit_id, mode)) = &self.state {
            state.settle_read_call(scope, credit_id, output, truncated, *mode);
        }
        self.settled = true;
    }

    fn settle_virtual(&mut self, output: &str) {
        if let Some((state, scope, credit_id, mode)) = &self.state {
            if self.edit {
                if let Some(outputs) = virtual_output::edit_outputs(output) {
                    state.settle_virtual_edit_call(scope, credit_id, &outputs, *mode);
                } else {
                    state.discard_read_call(scope, credit_id);
                }
            } else if let Some((body, truncated)) = virtual_output::read_output(output) {
                state.settle_virtual_read_call(scope, credit_id, &body, truncated, *mode);
            } else {
                state.discard_read_call(scope, credit_id);
            }
        }
        self.settled = true;
    }

    fn discard(&mut self) {
        if let Some((state, scope, credit_id, _)) = &self.state {
            state.discard_read_call(scope, credit_id);
        }
        self.settled = true;
    }
}

impl Drop for ReadCreditGuard {
    fn drop(&mut self) {
        if !self.settled {
            if let Some((state, scope, credit_id, _)) = &self.state {
                state.discard_read_call(scope, credit_id);
            }
        }
    }
}

/// Per-invocation provider extra submission window guard.
///
/// The window stays open while the tool future executes. A returned tool future closes it
/// immediately so the accepted provider extras can accompany a confirmed result; rejections,
/// cancellation, timeout, and future drop discard extras instead. The guard disarms after an
/// explicit close so handing a managed confirmed result to Agent Runtime preserves its extras.
struct ExtraWindow {
    presentation: ToolPresentationHandle,
    state: ExtraWindowState,
}

enum ExtraWindowState {
    Open,
    Returned,
    Discarded,
    Finalized,
}

impl ExtraWindow {
    fn new(presentation: &ToolPresentationHandle) -> Self {
        Self {
            presentation: presentation.clone(),
            state: ExtraWindowState::Open,
        }
    }

    /// Closes submission immediately when the provider future returns.
    ///
    /// Spec: PROTO-API-13, TOOL-API-03
    fn close(&mut self) {
        if matches!(self.state, ExtraWindowState::Open) {
            self.presentation.close_extra();
            self.state = ExtraWindowState::Returned;
        }
    }

    /// Disarms drop-time discarding once the confirmed result is about to leave the executor.
    ///
    /// Spec: PROTO-API-13, TOOL-API-03
    fn finalize(&mut self) {
        if matches!(self.state, ExtraWindowState::Returned) {
            self.state = ExtraWindowState::Finalized;
        }
    }

    /// Discards any accepted or pending submission for rejection, timeout, or cancellation.
    ///
    /// Spec: PROTO-API-13, TOOL-API-03
    fn discard(&mut self) {
        if !matches!(self.state, ExtraWindowState::Discarded) {
            self.presentation.discard_extra();
            self.state = ExtraWindowState::Discarded;
        }
    }
}

impl Drop for ExtraWindow {
    fn drop(&mut self) {
        // Ownership loss while the provider future is running or its result is still being
        // settled must not retain extras or rendering eligibility.
        if matches!(
            self.state,
            ExtraWindowState::Open | ExtraWindowState::Returned
        ) {
            self.presentation.discard_extra();
        }
    }
}

/// Scoped preview notification sink for one presented invocation.
///
/// The notifier is installed on the invocation handle before the tool future runs and stays
/// scoped to this invocation's `Notify`. Coalesced notifications wake the executor's execution
/// race; the latest running snapshot is published only when its preview actually changed. The
/// guard clears the notifier and any transient preview on settlement, cancellation, or future
/// drop (ownership loss).
struct PreviewSubscription {
    presentation: ToolPresentationHandle,
    signal: Arc<Notify>,
    last_preview: Option<ToolPreview>,
    last_revision: u64,
    pending_snapshot: Option<ToolPresentation>,
    active: bool,
    closed: bool,
}

impl PreviewSubscription {
    fn new(presentation: &ToolPresentationHandle) -> Self {
        let signal = Arc::new(Notify::new());
        let notifier_signal = Arc::clone(&signal);
        let notifier: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            notifier_signal.notify_one();
        });
        presentation.set_preview_notifier(Some(notifier));
        let snapshot = presentation.snapshot();
        Self {
            presentation: presentation.clone(),
            signal,
            last_preview: snapshot.preview,
            last_revision: snapshot.revision,
            pending_snapshot: None,
            active: true,
            closed: false,
        }
    }

    /// Publishes one running replacement snapshot when its live preview changed.
    ///
    /// Coalesces notifications, ignores sealed or stale snapshots, and never manufactures raw
    /// chunk events.
    ///
    /// Spec: TOOL-API-03, PROTO-API-13
    async fn publish_if_changed(&mut self, scope: &Scope) {
        let snapshot = self.presentation.snapshot();
        self.publish_if_new(snapshot, scope).await;
    }

    async fn publish_pending(&mut self, scope: &Scope) {
        if let Some(snapshot) = self.pending_snapshot.take() {
            self.publish_if_new(snapshot, scope).await;
        }
    }

    async fn publish_if_new(&mut self, snapshot: ToolPresentation, scope: &Scope) {
        if snapshot.status != ToolPresentationStatus::Running
            || snapshot.revision <= self.last_revision
            || snapshot.preview == self.last_preview
        {
            return;
        }
        self.last_preview = snapshot.preview.clone();
        self.last_revision = snapshot.revision;
        events::publish_presentation(scope, &topics::TOOL_PRESENTATION_UPDATED, snapshot).await;
    }

    /// Atomically revokes preview writes and clears the current preview.
    ///
    /// The latest running snapshot is retained for one final coalesced publication before the
    /// clearing replacement is published. Closing happens synchronously when the tool future
    /// returns so later mutations are rejected even while settlement is delayed.
    ///
    /// Spec: TOOL-API-03, PROTO-API-13
    fn close(&mut self) {
        if self.closed {
            return;
        }
        let snapshot = self.presentation.snapshot();
        if snapshot.status == ToolPresentationStatus::Running && snapshot.preview.is_some() {
            self.pending_snapshot = Some(snapshot);
        }
        self.presentation.close_preview();
        self.closed = true;
    }

    /// Removes the scoped notifier after the final and clearing updates were published.
    ///
    /// Spec: TOOL-API-03, PROTO-API-13
    fn finish(mut self) {
        self.active = false;
        self.close();
        self.presentation.set_preview_notifier(None);
    }
}

impl Drop for PreviewSubscription {
    fn drop(&mut self) {
        if self.active {
            self.close();
            self.presentation.set_preview_notifier(None);
        }
    }
}

/// Immutable caller identity captured once per batch; tool authorization is sampled live at
/// each resolution.
#[derive(Clone)]
struct CallerContext {
    session_id: SessionId,
    agent_id: AgentId,
    turn_id: TurnId,
    is_root: bool,
}

impl CallerContext {
    fn from_scope(scope: &Scope) -> CoreResult<Self> {
        // TOOL-API-03 / TOOL-ACC-09: direct batch calls require both inherited states before
        // any batch event, hook, tool resolution, execution, or other side effect. Missing
        // state is reported by key name only and is never replaced with fallback IDs.
        let agent = events::require_agent_context(scope)?;
        let turn = events::require_turn_state(scope)?;
        let identity = Identity::from_states(&agent, &turn);
        let is_root = agent.depth == 0;
        Ok(Self {
            session_id: identity.session_id,
            agent_id: identity.agent_id,
            turn_id: identity.turn_id,
            is_root,
        })
    }
}

/// Samples the effective agent tool allowlist at the current resolution point.
///
/// Spec: TOOL-API-03
fn sample_allowed_tools(scope: &Scope) -> CoreResult<Option<Vec<String>>> {
    Ok(events::require_agent_context(scope)?.allowed_tools)
}

#[derive(Default)]
pub(crate) struct SubagentToolBindings {
    inner: Mutex<SubagentToolBindingsInner>,
}

#[derive(Default)]
struct SubagentToolBindingsInner {
    spawn_subagent: Option<(Arc<dyn Tool>, Arc<SpawnSubagentTool>)>,
    spawn_custom_subagent: Option<(Arc<dyn Tool>, Arc<SpawnCustomSubagentTool>)>,
    resume_subagent: Option<(Arc<dyn Tool>, Arc<ResumeSubagentTool>)>,
}

enum SubagentToolDispatch {
    SpawnSubagent(Arc<SpawnSubagentTool>),
    SpawnCustomSubagent(Arc<SpawnCustomSubagentTool>),
    ResumeSubagent(Arc<ResumeSubagentTool>),
}

enum ExecutionOutcome {
    Output(String),
    Subagent(SubagentToolOutcome),
}

enum ExecutionRace<T> {
    Cancelled,
    Timed(T),
    Preview,
}

pub(crate) enum SubagentToolOutcome {
    Output(String),
    ChildFailure {
        body: String,
        diagnostic: CoreError,
        feedback: ToolFeedback,
    },
}

impl SubagentToolOutcome {
    pub(crate) fn into_tool_result(self) -> CoreResult<String> {
        match self {
            Self::Output(output) => Ok(output),
            Self::ChildFailure { diagnostic, .. } => Err(diagnostic),
        }
    }
}

impl SubagentToolBindings {
    pub(crate) fn bind_spawn_subagent(
        &self,
        tool: Arc<dyn Tool>,
        implementation: Arc<SpawnSubagentTool>,
    ) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawn_subagent = Some((tool, implementation));
    }

    pub(crate) fn bind_spawn_custom_subagent(
        &self,
        tool: Arc<dyn Tool>,
        implementation: Arc<SpawnCustomSubagentTool>,
    ) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawn_custom_subagent = Some((tool, implementation));
    }

    pub(crate) fn bind_resume_subagent(
        &self,
        tool: Arc<dyn Tool>,
        implementation: Arc<ResumeSubagentTool>,
    ) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .resume_subagent = Some((tool, implementation));
    }

    fn dispatch_for(&self, tool: &Arc<dyn Tool>, name: &str) -> Option<SubagentToolDispatch> {
        let bindings = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match name {
            "spawn_subagent" => {
                if let Some((bound_tool, implementation)) = &bindings.spawn_subagent {
                    if Arc::ptr_eq(tool, bound_tool) {
                        return Some(SubagentToolDispatch::SpawnSubagent(Arc::clone(
                            implementation,
                        )));
                    }
                }
            }
            "spawn_custom_subagent" => {
                if let Some((bound_tool, implementation)) = &bindings.spawn_custom_subagent {
                    if Arc::ptr_eq(tool, bound_tool) {
                        return Some(SubagentToolDispatch::SpawnCustomSubagent(Arc::clone(
                            implementation,
                        )));
                    }
                }
            }
            "resume_subagent" => {
                if let Some((bound_tool, implementation)) = &bindings.resume_subagent {
                    if Arc::ptr_eq(tool, bound_tool) {
                        return Some(SubagentToolDispatch::ResumeSubagent(Arc::clone(
                            implementation,
                        )));
                    }
                }
            }
            _ => {}
        }
        None
    }
}

/// Identities of the bound built-in filesystem tools that receive the hidden call id.
struct BoundFsTools {
    read_file: Arc<dyn Tool>,
    write_file: Arc<dyn Tool>,
    edit: Arc<dyn Tool>,
    read_impl: Arc<ReadFileTool>,
    edit_impl: Arc<EditTool>,
}

impl BoundFsTools {
    fn contains(&self, tool: &Arc<dyn Tool>) -> bool {
        Arc::ptr_eq(tool, &self.read_file)
            || Arc::ptr_eq(tool, &self.write_file)
            || Arc::ptr_eq(tool, &self.edit)
    }

    fn is_read_file(&self, tool: &Arc<dyn Tool>) -> bool {
        Arc::ptr_eq(tool, &self.read_file)
    }

    fn is_edit(&self, tool: &Arc<dyn Tool>) -> bool {
        Arc::ptr_eq(tool, &self.edit)
    }
}

/// Executes tool batches directly under the caller's scope while preserving narrowed policy,
/// per-agent allowlists, turn cancellation, and subagent ancestry.
///
/// Spec: TOOL-API-03, TOOL-EXC-04
pub(crate) struct ToolRuntimeExecutor {
    registry: Arc<ToolRegistry>,
    shell_tool: Arc<dyn Tool>,
    subagent_tools: Arc<SubagentToolBindings>,
    max_parallel_calls: Arc<AtomicUsize>,
    bgtask_timing: Arc<BgtaskTimingSampler>,
    edit_mode_default: Arc<EditModeSampler>,
    tool_flags: Arc<ToolFlagSampler>,
    tool_runtime_owner: crate::bindings::OwnerBindings,
    subagent_limits: Arc<RwLock<SubagentLimits>>,
    edit_state: RwLock<Option<Arc<EditState>>>,
    bound_fs_tools: RwLock<Option<BoundFsTools>>,
    bound_dynamic_tool: RwLock<Option<Arc<dyn Tool>>>,
}

impl ToolRuntimeExecutor {
    pub(crate) fn new(
        registry: Arc<ToolRegistry>,
        shell_tool: Arc<dyn Tool>,
        subagent_tools: Arc<SubagentToolBindings>,
        max_parallel_calls: Arc<AtomicUsize>,
        bgtask_timing: Arc<BgtaskTimingSampler>,
        edit_mode_default: Arc<EditModeSampler>,
        subagent_limits: Arc<RwLock<SubagentLimits>>,
        tool_flags: Arc<ToolFlagSampler>,
        tool_runtime_owner: crate::bindings::OwnerBindings,
    ) -> Self {
        Self {
            registry,
            shell_tool,
            subagent_tools,
            max_parallel_calls,
            bgtask_timing,
            edit_mode_default,
            tool_flags,
            tool_runtime_owner,
            subagent_limits,
            edit_state: RwLock::new(None),
            bound_fs_tools: RwLock::new(None),
            bound_dynamic_tool: RwLock::new(None),
        }
    }

    pub(crate) fn set_bound_dynamic_tool(&self, tool: Arc<dyn Tool>) {
        *self
            .bound_dynamic_tool
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(tool);
    }

    fn is_bound_dynamic_tool(&self, tool: &Arc<dyn Tool>) -> bool {
        self.bound_dynamic_tool
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|bound| Arc::ptr_eq(tool, bound))
    }

    fn bound_dynamic_tool_handle(&self) -> Option<Arc<dyn Tool>> {
        self.bound_dynamic_tool
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Canonical registry visibility is authoritative even when a child scope overrides the
    /// registry service with a retained handle to the bound bridge.
    fn canonical_dynamic_bridge_visible(&self) -> bool {
        self.registry
            .public_names()
            .iter()
            .any(|name| name == DYNAMIC_TOOL_BRIDGE_NAME)
    }

    pub(crate) fn set_edit_state(&self, state: Arc<EditState>) {
        *self.edit_state.write().unwrap_or_else(PoisonError::into_inner) = Some(state);
    }

    pub(crate) fn set_bound_fs_tools(
        &self,
        read_file: Arc<dyn Tool>,
        write_file: Arc<dyn Tool>,
        edit: Arc<dyn Tool>,
        read_impl: Arc<ReadFileTool>,
        edit_impl: Arc<EditTool>,
    ) {
        *self
            .bound_fs_tools
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(BoundFsTools {
            read_file,
            write_file,
            edit,
            read_impl,
            edit_impl,
        });
    }

    fn fs_tool_flags(&self, tool: &Arc<dyn Tool>) -> (bool, bool, bool) {
        match self
            .bound_fs_tools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            Some(bound) => (
                bound.contains(tool),
                bound.is_read_file(tool),
                bound.is_edit(tool),
            ),
            None => (false, false, false),
        }
    }

    fn bound_read_tool(&self, tool: &Arc<dyn Tool>) -> Option<Arc<ReadFileTool>> {
        self.bound_fs_tools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|bound| {
                Arc::ptr_eq(tool, &bound.read_file).then(|| Arc::clone(&bound.read_impl))
            })
    }

    fn bound_edit_tool(&self, tool: &Arc<dyn Tool>) -> Option<Arc<EditTool>> {
        self.bound_fs_tools
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|bound| Arc::ptr_eq(tool, &bound.edit).then(|| Arc::clone(&bound.edit_impl)))
    }

    fn edit_state(&self) -> Option<Arc<EditState>> {
        self.edit_state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Presentation/provider adapter that presents a bridge target under its resolved name while
/// keeping the bound invocation and settlement identity on the outer `dynamic_tool` call.
struct TargetIdentityTool {
    target: Arc<dyn Tool>,
    target_name: String,
    definition: ToolDefinition,
    display_id: Option<String>,
}

impl TargetIdentityTool {
    fn new(target: Arc<dyn Tool>, target_name: String, definition: ToolDefinition) -> Self {
        let display_id = target.display_id().map(str::to_string);
        Self {
            target,
            target_name,
            definition,
            display_id,
        }
    }

    fn target_call(&self, call: &ToolCallRequest) -> ToolCallRequest {
        let mut call = call.clone();
        call.name = self.target_name.clone();
        call
    }

    fn target_result(&self, result: &ToolCallResult) -> ToolCallResult {
        let mut result = result.clone();
        result.name = self.target_name.clone();
        result
    }
}

#[async_trait::async_trait]
impl Tool for TargetIdentityTool {
    fn definition(&self) -> ToolDefinition {
        self.definition.clone()
    }

    fn definition_scoped(&self, _scope: &Scope) -> ToolDefinition {
        self.definition.clone()
    }

    fn requires_description(&self) -> bool {
        self.target.requires_description()
    }

    fn auto_during_approval(&self) -> bool {
        self.target.auto_during_approval()
    }

    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        self.target.presentation(&self.target_call(call))
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
    ) -> CoreResult<String> {
        self.target.execute(scope, workspace_policy, args).await
    }

    fn output_is_error(&self, output: &str) -> bool {
        self.target.output_is_error(output)
    }

    fn output_truncated(&self, output: &str) -> bool {
        self.target.output_truncated(output)
    }

    fn preserve_output(&self, output: &str) -> bool {
        self.target.preserve_output(output)
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.target
            .execute_presented(scope, workspace_policy, args, presentation)
            .await
    }

    async fn execute_with_route(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: Map<String, Value>,
        presentation: ToolPresentationHandle,
        route_binding: Option<McpInvocationBinding>,
    ) -> CoreResult<String> {
        self.target
            .execute_with_route(scope, workspace_policy, args, presentation, route_binding)
            .await
    }

    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&Map<String, Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        self.target.render_result(
            &self.target_call(call),
            &self.target_result(result),
            extra,
            hook_rewritten,
        )
    }

    fn display_id(&self) -> Option<&str> {
        self.display_id.as_deref()
    }
}

/// Result-processing metadata produced inside one managed invocation future.
struct ManagedMeta {
    status: ToolPresentationStatus,
    feedback: ToolFeedback,
    after_rewritten: bool,
}

/// Removes this call's foreground voter from the batch approval monitor on every exit path.
struct ApprovalVoterGuard {
    monitor: Option<ToolApprovalBatchMonitor>,
    key: String,
}

/// Exact initial provider resolution captured at batch preflight.
#[derive(Clone)]
struct FrozenInitialResolution {
    tool: Arc<dyn Tool>,
    definition: ToolDefinition,
    direct_native_deferred: Option<(String, u64, ToolDefinition)>,
}

/// Exact bridge target resolution captured at batch preflight.
#[derive(Clone)]
struct FrozenBridgeResolution {
    target_name: String,
    tool: Arc<dyn Tool>,
    definition: ToolDefinition,
    deferred: Option<(String, u64, ToolDefinition)>,
}

/// Provider admission pinned by batch preflight and reused through execution so hooks or
/// concurrent registry/overlay changes cannot swap in an unchecked provider or policy.
#[derive(Clone)]
struct FrozenCallAdmission {
    initial: FrozenInitialResolution,
    bridge: Option<FrozenBridgeResolution>,
    policy: bool,
}

/// Exact pre-capture rejection recorded at preflight for an unadmitted multi-batch call.
#[derive(Clone)]
struct PreflightDenial {
    message: String,
    with_start: bool,
}

impl PreflightDenial {
    fn with_start(message: String) -> Self {
        Self {
            message,
            with_start: true,
        }
    }

    fn plain(message: String) -> Self {
        Self {
            message,
            with_start: false,
        }
    }
}

/// Per-call admission decision carried from preflight into execution.
#[derive(Clone)]
enum CallAdmissionPlan {
    /// Single-call batch: unchanged preexisting resolution path, no preflight override.
    Legacy,
    /// Multi-call preflight-admitted provider: execute this exact pinned provider.
    Frozen(FrozenCallAdmission),
    /// Multi-call preflight-unresolved provider: emit this exact denial; never re-resolve.
    Denied(PreflightDenial),
}

impl CallAdmissionPlan {
    fn frozen(&self) -> Option<&FrozenCallAdmission> {
        match self {
            Self::Frozen(admission) => Some(admission),
            Self::Legacy | Self::Denied(_) => None,
        }
    }
}

impl Drop for ApprovalVoterGuard {
    fn drop(&mut self) {
        if let Some(monitor) = self.monitor.as_ref() {
            monitor.remove(&self.key);
        }
    }
}

#[async_trait::async_trait]
impl ToolExecutor for ToolRuntimeExecutor {
    async fn execute_batch(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let caller = CallerContext::from_scope(scope)?;
        let owners = calls
            .iter()
            .map(|call| {
                ToolPresentationOwner::new(ToolPresentation::running(
                    caller.session_id.clone(),
                    caller.agent_id.clone(),
                    caller.turn_id.clone(),
                    next_standalone_execution_id(),
                    None,
                    caller.is_root,
                    call,
                ))
            })
            .collect::<Vec<_>>();
        let presentations = owners
            .iter()
            .map(ToolPresentationOwner::handle)
            .collect::<Vec<_>>();
        self.execute_batch_with_presentations(
            scope,
            caller,
            batch_id,
            calls,
            presentations,
            Some(owners),
        )
        .await
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let caller = match CallerContext::from_scope(scope) {
            Ok(caller) => match validate_presented_batch(&caller, &calls, &presentations) {
                Ok(()) => caller,
                Err(error) => {
                    for presentation in &presentations {
                        presentation.discard_extra();
                    }
                    return Err(error);
                }
            },
            Err(error) => {
                for presentation in &presentations {
                    presentation.discard_extra();
                }
                return Err(error);
            }
        };
        self.execute_batch_with_presentations(
            scope,
            caller,
            batch_id,
            calls,
            presentations,
            None,
        )
        .await
    }
}

fn presentation_binding_error(message: &str) -> CoreError {
    CoreError::External {
        extension: "rcode-tool-runtime".to_string(),
        message: message.to_string(),
    }
}

fn validate_presented_batch(
    caller: &CallerContext,
    calls: &[ToolCallRequest],
    presentations: &[ToolPresentationHandle],
) -> CoreResult<()> {
    if presentations.len() != calls.len() {
        return Err(presentation_binding_error(
            "presentation handle count must match call count",
        ));
    }
    for (call, presentation) in calls.iter().zip(presentations) {
        let snapshot = presentation.snapshot();
        if snapshot.session_id != caller.session_id
            || snapshot.agent_id != caller.agent_id
            || snapshot.turn_id != caller.turn_id
            || snapshot.call_id != call.id
            || snapshot.name != call.name
            || snapshot.execution_id.is_empty()
            || snapshot.status != ToolPresentationStatus::Running
        {
            return Err(presentation_binding_error(
                "tool presentation handle does not match its call identity",
            ));
        }
    }
    for (index, presentation) in presentations.iter().enumerate() {
        if presentations[index + 1..]
            .iter()
            .any(|other| presentation.same_invocation(other))
        {
            return Err(presentation_binding_error(
                "duplicate tool presentation handle",
            ));
        }
    }
    Ok(())
}

impl ToolRuntimeExecutor {
    async fn execute_batch_with_presentations(
        &self,
        scope: &Scope,
        caller: CallerContext,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
        owners: Option<Vec<ToolPresentationOwner>>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        // TOOL-API-03 / PROTO-API-04: resolve and freeze each admitted call's provider/target at
        // preflight, rejecting mixed auto_during_approval policies before any execution, batch/call
        // event, hook effect, approval, or background owner admission. Non-admissible calls carry
        // `None` (no policy vote) and follow the ordinary pre-capture rejection path below.
        let preflight_admissions = self.preflight_batch_admissions(scope, &calls);
        let mut saw_auto_during = false;
        let mut saw_opt_out = false;
        for plan in &preflight_admissions {
            if let Some(admission) = plan.frozen() {
                if admission.policy {
                    saw_auto_during = true;
                } else {
                    saw_opt_out = true;
                }
            }
        }
        if saw_auto_during && saw_opt_out {
            for presentation in &presentations {
                presentation.discard_extra();
            }
            return Ok(calls
                .iter()
                .map(|call| ToolCallResult {
                    call_id: call.id.clone(),
                    name: call.name.clone(),
                    output: MIXED_AUTO_DURING_APPROVAL_MESSAGE.to_string(),
                    is_error: true,
                    truncated: false,
                    images: Vec::new(),
                })
                .collect());
        }

        install_bgtask_wait_receipts(scope);
        self.publish(
            scope,
            &topics::TOOL_BATCH_REQUESTED,
            ToolBatchRequestedEvent {
                session_id: caller.session_id.clone(),
                agent_id: caller.agent_id.clone(),
                turn_id: caller.turn_id.clone(),
                batch_id: batch_id.clone(),
                calls: calls.clone(),
            },
        )
        .await;

        let max_parallel = self.max_parallel_calls.load(Ordering::Relaxed).max(1);
        let expected = calls.len();
        let caller = &caller;
        let owners = match owners {
            Some(owners) => owners.into_iter().map(Some).collect::<Vec<_>>(),
            None => (0..expected).map(|_| None).collect::<Vec<_>>(),
        };
        let pairs = calls
            .into_iter()
            .zip(presentations)
            .zip(owners)
            .zip(preflight_admissions)
            .map(|(((call, presentation), owner), frozen)| (call, presentation, owner, frozen))
            .collect::<Vec<_>>();
        let ordered = stream::iter(pairs.into_iter().enumerate().map(
            |(index, (call, presentation, owner, frozen))| {
                let caller = caller;
                async move {
                    (
                        index,
                        self.execute_call_with_presentation(
                            scope,
                            caller,
                            call,
                            presentation,
                            owner,
                            frozen,
                        )
                        .await,
                    )
                }
            },
        ))
        .buffered(max_parallel)
        .collect::<Vec<_>>()
        .await;

        // `buffered` preserves input order; the index assertion also catches future regressions.
        let mut results = Vec::with_capacity(expected);
        for (index, result) in ordered {
            debug_assert_eq!(index, results.len());
            results.push(result);
        }

        self.publish(
            scope,
            &topics::TOOL_BATCH_COMPLETED,
            ToolBatchCompletedEvent {
                session_id: caller.session_id.clone(),
                agent_id: caller.agent_id.clone(),
                turn_id: caller.turn_id.clone(),
                batch_id,
                results: results.clone(),
            },
        )
        .await;

        Ok(results)
    }

    /// Resolves and freezes each call's provider admission at preflight for multi-call batches.
    /// Unadmitted calls record their exact pre-capture denial (`Denied`) so dispatch never
    /// re-resolves a provider that appeared later via hooks or registry changes. Single-call
    /// batches return `Legacy` so preexisting single-call behavior is completely unchanged.
    fn preflight_batch_admissions(
        &self,
        scope: &Scope,
        calls: &[ToolCallRequest],
    ) -> Vec<CallAdmissionPlan> {
        if calls.len() < 2 {
            return vec![CallAdmissionPlan::Legacy; calls.len()];
        }
        let Ok(allowed_tools) = sample_allowed_tools(scope) else {
            return vec![CallAdmissionPlan::Legacy; calls.len()];
        };
        let overlay = ToolOverlay::merge_inherited(scope).unwrap_or_default();
        let registry = scope
            .service::<ToolRegistry>()
            .unwrap_or_else(|| Arc::clone(&self.registry));
        let epoch = scope
            .get_inherited::<rcode_protocol::ToolCacheEpoch>(&keys::TOOL_CACHE_EPOCH)
            .ok()
            .flatten();
        let deferred_set = scope
            .get_inherited::<DeferredToolSet>(&keys::TOOL_DEFERRED)
            .ok()
            .flatten();
        let deferred_snapshot = deferred_set
            .as_ref()
            .map(|set| set.snapshot_for_scope(scope));
        let selections = scope
            .get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
            .ok()
            .flatten();
        let selection_snapshot = selections.as_ref().map(NativeToolSelections::snapshot);
        let projected_native = scope
            .get_inherited::<ProjectedNativeToolSet>(&keys::TOOL_PROJECTED_NATIVE)
            .ok()
            .flatten();
        let flags = self.tool_flags.sample();

        // Non-bridge resolution never inspects `arguments`, so caching by tool name alone cannot
        // conflate argument shapes. Bridge calls depend on outer arguments and bypass the cache.
        let mut cache: std::collections::HashMap<String, CallAdmissionPlan> =
            std::collections::HashMap::new();
        calls
            .iter()
            .map(|call| {
                if call.name != DYNAMIC_TOOL_BRIDGE_NAME {
                    if let Some(hit) = cache.get(&call.name) {
                        return hit.clone();
                    }
                }
                let plan = match self.resolve_preflight_call(
                    scope,
                    &registry,
                    &overlay,
                    allowed_tools.as_deref(),
                    epoch.as_ref(),
                    deferred_snapshot.as_ref(),
                    selection_snapshot.as_ref(),
                    projected_native.as_ref(),
                    flags.enable_dynamic_tool,
                    flags.disable_dynamic_tool_when_native_available,
                    flags.enable_bgtask,
                    call,
                ) {
                    Ok(admission) => CallAdmissionPlan::Frozen(admission),
                    Err(denial) => CallAdmissionPlan::Denied(denial),
                };
                if call.name != DYNAMIC_TOOL_BRIDGE_NAME {
                    cache.insert(call.name.clone(), plan.clone());
                }
                plan
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_preflight_call(
        &self,
        scope: &Scope,
        registry: &Arc<ToolRegistry>,
        overlay: &ToolOverlay,
        allowed_tools: Option<&[String]>,
        epoch: Option<&rcode_protocol::ToolCacheEpoch>,
        deferred_snapshot: Option<&rcode_protocol::DeferredToolSnapshot>,
        selection_snapshot: Option<&rcode_protocol::NativeToolSelectionSnapshot>,
        projected_native: Option<&ProjectedNativeToolSet>,
        enable_dynamic_tool: bool,
        disable_dynamic_tool_when_native_available: bool,
        enable_bgtask: bool,
        call: &ToolCallRequest,
    ) -> Result<FrozenCallAdmission, PreflightDenial> {
        let denied_start = |message: String| Err(PreflightDenial::with_start(message));
        if allowed_tools.is_some_and(|allowed| !allowed.iter().any(|name| name == &call.name)) {
            return denied_start(format!(
                "tool '{}' is not allowed for this agent",
                call.name
            ));
        }
        let is_deferred_name = deferred_snapshot
            .and_then(|snapshot| snapshot.get(&call.name))
            .is_some()
            || selection_snapshot
                .and_then(|snapshot| snapshot.get(&call.name))
                .is_some();
        let (tool, definition, direct_native_deferred) = if is_deferred_name {
            let resolved = match (deferred_snapshot, selection_snapshot, projected_native) {
                (Some(deferred), Some(selections), Some(projected)) => {
                    deferred::resolve_direct_native(
                        scope,
                        registry,
                        deferred,
                        selections,
                        projected,
                        epoch,
                        overlay,
                        allowed_tools,
                        &call.name,
                    )
                }
                _ => None,
            };
            let Some((tool, definition, version)) = resolved else {
                return Err(PreflightDenial::plain(format!(
                    "deferred tool '{}' is not projected for direct native dispatch",
                    call.name
                )));
            };
            let deferred_pin = Some((call.name.clone(), version, definition.clone()));
            (tool, definition, deferred_pin)
        } else {
            if epoch.is_some_and(|epoch| !epoch.contains_name(&call.name)) {
                return denied_start(format!("unknown tool '{}'", call.name));
            }
            match registry.resolve_effective_tool(scope, allowed_tools, overlay, &call.name) {
                Some((tool, definition)) => (tool, definition, None),
                None => return denied_start(format!("unknown tool '{}'", call.name)),
            }
        };
        let resolved_from_overlay = !registry.is_reserved(&call.name)
            && overlay
                .added()
                .any(|(name, _)| name == call.name.as_str());
        let bound_bridge = !resolved_from_overlay
            && call.name == DYNAMIC_TOOL_BRIDGE_NAME
            && self.is_bound_dynamic_tool(&tool);
        if !bound_bridge {
            let policy = tool.auto_during_approval();
            return Ok(FrozenCallAdmission {
                initial: FrozenInitialResolution {
                    tool,
                    definition,
                    direct_native_deferred,
                },
                bridge: None,
                policy,
            });
        }
        if !self.canonical_dynamic_bridge_visible() {
            return denied_start(format!("unknown tool '{}'", call.name));
        }

        // Mirror outer bridge framework extraction and normalization (pure, on a clone) with the
        // exact pre-capture denial messages used by `execute_call`.
        let mut outer_args = call.arguments.clone();
        let outer_background = match executor_bgtask::extract_background_options(&mut outer_args) {
            Ok(options) => options,
            Err(reason) => {
                return denied_start(format!(
                    "invalid arguments for tool '{}': {reason}",
                    call.name
                ));
            }
        };
        if !enable_bgtask
            && outer_background
                .as_ref()
                .is_some_and(executor_bgtask::requests_explicit_background)
        {
            return denied_start(format!(
                "background task execution is unavailable for tool '{}': background task execution is disabled",
                call.name
            ));
        }
        if let Err(error) = extract_validated_description(&mut outer_args, false) {
            return denied_start(format!(
                "invalid arguments for tool '{}': {error}",
                call.name
            ));
        }
        let normalized = match definition.clone().normalize_arguments(outer_args) {
            Ok(normalized) => normalized,
            Err(reason) => {
                return denied_start(format!(
                    "invalid arguments for tool '{}': {reason}",
                    call.name
                ));
            }
        };
        let target_name = match normalized.get("name").and_then(Value::as_str) {
            Some(target) if !target.trim().is_empty() => target.to_string(),
            _ => {
                return denied_start(
                    "invalid arguments for tool 'dynamic_tool': target name must be nonempty"
                        .to_string(),
                );
            }
        };
        if target_name == DYNAMIC_TOOL_BRIDGE_NAME {
            return denied_start("dynamic_tool cannot dispatch itself recursively".to_string());
        }
        let target_in_epoch = epoch.is_some_and(|epoch| epoch.contains_name(&target_name));
        let target_in_projected =
            projected_native.is_some_and(|projected| projected.get(&target_name).is_some());
        if registry.is_reserved(&target_name) {
            if disable_dynamic_tool_when_native_available && target_in_epoch {
                return denied_start(native_tool_redirect_message(&target_name));
            }
            return denied_start("dynamic_tool target is a reserved built-in name".to_string());
        }
        if overlay.is_hidden(&target_name) {
            return denied_start(
                "dynamic_tool target is hidden by the inherited tool overlay".to_string(),
            );
        }
        if allowed_tools.is_some_and(|allowed| !allowed.iter().any(|name| name == &target_name)) {
            return denied_start("dynamic_tool target is not allowed for this agent".to_string());
        }

        let target_is_deferred = deferred_snapshot
            .and_then(|snapshot| snapshot.get(&target_name))
            .is_some()
            || selection_snapshot
                .and_then(|snapshot| snapshot.get(&target_name))
                .is_some();
        let (target_tool, target_definition, bridge_deferred) = if target_is_deferred {
            if disable_dynamic_tool_when_native_available && (target_in_epoch || target_in_projected)
            {
                return denied_start(native_tool_redirect_message(&target_name));
            }
            let resolved = match (deferred_snapshot, selection_snapshot) {
                (Some(deferred), Some(selections)) => {
                    self.bound_dynamic_tool_handle().and_then(|bound_bridge| {
                        deferred::resolve_bridge_target(
                            scope,
                            registry,
                            &bound_bridge,
                            enable_dynamic_tool,
                            disable_dynamic_tool_when_native_available,
                            deferred,
                            selections,
                            projected_native,
                            epoch,
                            overlay,
                            allowed_tools,
                            &target_name,
                        )
                    })
                }
                _ => None,
            };
            let Some((tool, target_def, version)) = resolved else {
                return denied_start(
                    "dynamic_tool target is unavailable or not admitted on this route".to_string(),
                );
            };
            let deferred_pin = Some((target_name.clone(), version, target_def.clone()));
            (tool, target_def, deferred_pin)
        } else {
            if target_in_epoch {
                return denied_start(native_tool_redirect_message(&target_name));
            }
            if !overlay.added().any(|(added, _)| added == target_name.as_str()) {
                return denied_start(
                    "dynamic_tool target is not a dispatchable explicit overlay addition"
                        .to_string(),
                );
            }
            match registry.resolve_effective_tool(scope, allowed_tools, overlay, &target_name) {
                Some((tool, target_def)) => (tool, target_def, None),
                None => {
                    return denied_start(
                        "dynamic_tool target is unavailable or not admitted on this route"
                            .to_string(),
                    );
                }
            }
        };
        // Delegating bridge calls take the resolved target's policy, not the bridge wrapper's.
        let policy = target_tool.auto_during_approval();
        Ok(FrozenCallAdmission {
            initial: FrozenInitialResolution {
                tool,
                definition,
                direct_native_deferred,
            },
            bridge: Some(FrozenBridgeResolution {
                target_name,
                tool: target_tool,
                definition: target_definition,
                deferred: bridge_deferred,
            }),
            policy,
        })
    }

    async fn execute_call_with_presentation(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        call: ToolCallRequest,
        presentation: ToolPresentationHandle,
        owner: Option<ToolPresentationOwner>,
        plan: CallAdmissionPlan,
    ) -> ToolCallResult {
        let (result, status) = self
            .execute_call(scope, caller, call, presentation, plan)
            .await;
        if let Ok(Some(receipt)) =
            scope.get_inherited::<ToolHandoffReceipt>(&keys::TOOL_HANDOFF_RECEIPT)
        {
            // TOOL-API-03: first settled outcome per call_id wins; never overwrites.
            receipt.try_settle(result.clone());
        }
        if let Some(owner) = owner {
            if let Some(snapshot) = owner.finish(status, Some(&result)) {
                events::publish_presentation(
                    scope,
                    &topics::TOOL_PRESENTATION_COMPLETED,
                    snapshot,
                )
                .await;
            }
        }
        result
    }

    async fn execute_call(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        call: ToolCallRequest,
        presentation: ToolPresentationHandle,
        plan: CallAdmissionPlan,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        let started = Instant::now();
        if let CallAdmissionPlan::Denied(denial) = &plan {
            // Pinned multi-batch pre-capture denial: never re-resolve a provider that appeared
            // after preflight; preserve the exact original pre-capture error and hook path.
            return if denial.with_start {
                self.reject_pre_capture_with_start(
                    scope,
                    caller,
                    &presentation,
                    &call.id,
                    &call.name,
                    denial.message.clone(),
                    started,
                )
                .await
            } else {
                self.reject_pre_capture(
                    scope,
                    caller,
                    &presentation,
                    &call.id,
                    &call.name,
                    denial.message.clone(),
                    started,
                    ToolPresentationStatus::Failed,
                )
                .await
            };
        }
        let flags = self.tool_flags.sample();
        let default_read_chars =
            config::load_workspace_next_use(scope, &self.tool_runtime_owner)
                .map_or(flags.default_read_chars, |configuration| configuration.default_read_chars);
        let timing = self.bgtask_timing.sample();
        let bgtask_delays = BgTaskDelays {
            auto_after_ms: timing.auto_after_ms,
            wake_delay_ms: timing.wake_delay_ms,
        };
        let mut extra = ExtraWindow::new(&presentation);
        let inline_enrolled = presentation.is_enrolled();

        // CTR-API-02: every invocation (managed or direct ownerless) runs under its own child
        // scope carrying its isolated tracker; siblings never share invocation-local state, and
        // the child inherits caller policy, pinned state, lineage and cancellation hierarchy.
        let approval_tracker = ApprovalWaitTracker::new();
        let invocation_scope = scope.fork();
        invocation_scope.set_local(&keys::TOOL_APPROVAL_WAIT, approval_tracker.clone());
        let approval_monitor = ToolApprovalBatchMonitor::from_scope(scope);
        let approval_voter_key = presentation.snapshot().execution_id;
        if let Some(monitor) = approval_monitor.as_ref() {
            monitor.register(&approval_voter_key, approval_tracker.clone());
        }
        let approval_voter_guard = ApprovalVoterGuard {
            monitor: approval_monitor.clone(),
            key: approval_voter_key,
        };

        let registry = scope
            .service::<ToolRegistry>()
            .unwrap_or_else(|| Arc::clone(&self.registry));

        // TOOL-API-03 step 1: live allowlist sampled at each resolution point, inherited overlay,
        // inherited successful-candidate epoch, and one single-sample effective resolution.
        // Built-in read/edit tools derive their admitted mode from that exact definition below so
        // validation, presentation, execution, background work and read settlement all observe
        // the same mode. Foreign tools shadowing reserved names keep the original caller scope
        // and never receive internal context.
        let allowed_tools = match sample_allowed_tools(scope) {
            Ok(allowed) => allowed,
            Err(error) => {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("failed to read agent context: {error}"),
                        started,
                    )
                    .await;
            }
        };
        if let Some(allowed) = allowed_tools.as_ref() {
            if !allowed.iter().any(|allowed_name| allowed_name == &call.name) {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("tool '{}' is not allowed for this agent", call.name),
                        started,
                    )
                    .await;
            }
        }
        let overlay = match ToolOverlay::merge_inherited(scope) {
            Ok(overlay) => overlay,
            Err(error) => {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("failed to read tool overlay: {error}"),
                        started,
                    )
                    .await;
            }
        };
        let epoch = match scope.get_inherited(&keys::TOOL_CACHE_EPOCH) {
            Ok(epoch) => epoch,
            Err(error) => {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("failed to read tool cache epoch: {error}"),
                        started,
                    )
                    .await;
            }
        };
        // TOOL-API-03: read-only inherited deferred handles; never written by tool_runtime.
        let deferred_set = match scope.get_inherited::<DeferredToolSet>(&keys::TOOL_DEFERRED) {
            Ok(value) => value,
            Err(error) => {
                return self
                    .reject_pre_capture_with_start(
                        scope, caller, &presentation, &call.id, &call.name,
                        format!("failed to read deferred tool set: {error}"), started,
                    )
                    .await;
            }
        };
        let selections = match scope
            .get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
        {
            Ok(value) => value,
            Err(error) => {
                return self
                    .reject_pre_capture_with_start(
                        scope, caller, &presentation, &call.id, &call.name,
                        format!("failed to read native tool selections: {error}"), started,
                    )
                    .await;
            }
        };
        let deferred_snapshot = deferred_set
            .as_ref()
            .map(|set| set.snapshot_for_scope(scope));
        let selection_snapshot = selections.as_ref().map(NativeToolSelections::snapshot);
        let projected_native = scope
            .get_inherited::<ProjectedNativeToolSet>(&keys::TOOL_PROJECTED_NATIVE)
            .ok()
            .flatten();
        let handoff_receipt = scope
            .get_inherited::<ToolHandoffReceipt>(&keys::TOOL_HANDOFF_RECEIPT)
            .ok()
            .flatten();
        let invocation_lineage = scope.lineage();
        let is_deferred_name = deferred_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.get(&call.name))
            .is_some()
            || selection_snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.get(&call.name))
                .is_some();
        let mut direct_native_deferred: Option<(String, u64, ToolDefinition)> = None;
        let (mut tool, mut definition) = if let Some(frozen) = plan.frozen() {
            // Use the exact provider/definition batch-checked at preflight (no re-lookup).
            direct_native_deferred = frozen.initial.direct_native_deferred.clone();
            (
                Arc::clone(&frozen.initial.tool),
                frozen.initial.definition.clone(),
            )
        } else if is_deferred_name {
            let resolved = match (
                projected_native.as_ref(),
                deferred_snapshot.as_ref(),
                selection_snapshot.as_ref(),
            ) {
                (Some(projected), Some(deferred), Some(selections)) => {
                    deferred::resolve_direct_native(
                        scope,
                        &registry,
                        deferred,
                        selections,
                        projected,
                        epoch.as_ref(),
                        &overlay,
                        allowed_tools.as_deref(),
                        &call.name,
                    )
                }
                _ => None,
            };
            match resolved {
                Some((tool, definition, version)) => {
                    direct_native_deferred =
                        Some((call.name.clone(), version, definition.clone()));
                    (tool, definition)
                }
                None => {
                    return self
                        .reject_pre_capture(
                            scope,
                            caller,
                            &presentation,
                            &call.id,
                            &call.name,
                            format!("deferred tool '{}' is not projected for direct native dispatch", call.name),
                            started,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            }
        } else {
            if let Some(epoch) = epoch.as_ref() {
                if !epoch.contains_name(&call.name) {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &call.id,
                            &call.name,
                            format!("unknown tool '{}'", call.name),
                            started,
                        )
                        .await;
                }
            }
            let Some((tool, definition)) = registry.resolve_effective_tool(
                scope,
                allowed_tools.as_deref(),
                &overlay,
                &call.name,
            ) else {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("unknown tool '{}'", call.name),
                        started,
                    )
                    .await;
            };
            (tool, definition)
        };
        let mut resolved_from_overlay = !registry.is_reserved(&call.name)
            && overlay
                .added()
                .any(|(name, _)| name == call.name.as_str());
        let ToolCallRequest { id, name, mut arguments } = call;
        let outer_call_id = id.clone();
        let outer_call_name = name.clone();
        let mut bridge_target_name: Option<String> = None;
        let mut bridge_deferred: Option<(String, u64, ToolDefinition)> = None;
        let mut outer_background: Option<rcode_protocol::BgTaskOptions> = None;
        let bound_dynamic_bridge = !resolved_from_overlay
            && name == DYNAMIC_TOOL_BRIDGE_NAME
            && self.is_bound_dynamic_tool(&tool);
        if bound_dynamic_bridge && !self.canonical_dynamic_bridge_visible() {
            return self
                .reject_pre_capture_with_start(
                    scope,
                    caller,
                    &presentation,
                    &id,
                    &name,
                    format!("unknown tool '{name}'"),
                    started,
                )
                .await;
        }
        if bound_dynamic_bridge {
            // Reserved bridge arguments plus framework description/bgtask; validate the bridge
            // schema with its own sampled definition before resolving the strict target.
            outer_background = match executor_bgtask::extract_background_options(&mut arguments) {
                Ok(options) => options,
                Err(reason) => {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {reason}"),
                            started,
                        )
                        .await;
                }
            };
            // An explicit background request on the outer bridge call is rejected before any
            // target resolution regardless of inner foreground/auto overrides.
            if !flags.enable_bgtask {
                if let Some(options) = outer_background.as_ref() {
                    if executor_bgtask::requests_explicit_background(options) {
                        return self
                            .reject_disabled_background_with_start(
                                scope,
                                caller,
                                &presentation,
                                &id,
                                &name,
                                started,
                            )
                            .await;
                    }
                }
            }
            let outer_description = match extract_validated_description(&mut arguments, false) {
                Ok(description) => description,
                Err(error) => {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {error}"),
                            started,
                        )
                        .await;
                }
            };
            let mut normalized = match definition.normalize_arguments(arguments) {
                Ok(normalized) => normalized,
                Err(reason) => {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {reason}"),
                            started,
                        )
                        .await;
                }
            };
            let target_name = match normalized.get("name").and_then(Value::as_str) {
                Some(target) if !target.trim().is_empty() => target.to_string(),
                _ => {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            "invalid arguments for tool 'dynamic_tool': target name must be nonempty"
                                .to_string(),
                            started,
                        )
                        .await;
                }
            };
            let mut target_arguments = match normalized.remove("arguments") {
                Some(Value::Object(map)) => map,
                _ => {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            "invalid arguments for tool 'dynamic_tool': target arguments must be an object"
                                .to_string(),
                            started,
                        )
                        .await;
                }
            };
            let target_allowed_tools = match sample_allowed_tools(scope) {
                Ok(allowed) => allowed,
                Err(error) => {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("failed to read agent context: {error}"),
                            started,
                        )
                        .await;
                }
            };
            if target_name == DYNAMIC_TOOL_BRIDGE_NAME {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        "dynamic_tool cannot dispatch itself recursively".to_string(),
                        started,
                    )
                    .await;
            }
            let target_in_epoch = epoch.as_ref().is_some_and(|e| e.contains_name(&target_name));
            let target_in_projected = projected_native
                .as_ref()
                .is_some_and(|projected| projected.get(&target_name).is_some());
            if registry.is_reserved(&target_name) {
                let message =
                    if flags.disable_dynamic_tool_when_native_available && target_in_epoch {
                        native_tool_redirect_message(&target_name)
                    } else {
                        "dynamic_tool target is a reserved built-in name".to_string()
                    };
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        message,
                        started,
                    )
                    .await;
            }
            if overlay.is_hidden(&target_name) {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        "dynamic_tool target is hidden by the inherited tool overlay".to_string(),
                        started,
                    )
                    .await;
            }
            if let Some(allowed) = target_allowed_tools.as_ref() {
                if !allowed.iter().any(|allowed_name| allowed_name == &target_name) {
                    return self
                        .reject_pre_capture_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            "dynamic_tool target is not allowed for this agent".to_string(),
                            started,
                        )
                        .await;
                }
            }
            let target_is_deferred = deferred_snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.get(&target_name))
                .is_some()
                || selection_snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.get(&target_name))
                    .is_some();
            if target_is_deferred
                && flags.disable_dynamic_tool_when_native_available
                && (target_in_epoch || target_in_projected)
            {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        native_tool_redirect_message(&target_name),
                        started,
                    )
                    .await;
            }
            if !target_is_deferred && target_in_epoch {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        native_tool_redirect_message(&target_name),
                        started,
                    )
                    .await;
            }
            let frozen_bridge = plan.frozen().and_then(|admission| {
                admission
                    .bridge
                    .as_ref()
                    .filter(|bridge| bridge.target_name == target_name)
            });
            let resolved_bridge_target: Option<(Arc<dyn Tool>, ToolDefinition, Option<u64>)> =
                if let Some(bridge) = frozen_bridge {
                    Some((
                        Arc::clone(&bridge.tool),
                        bridge.definition.clone(),
                        bridge.deferred.as_ref().map(|(_, version, _)| *version),
                    ))
                } else if target_is_deferred {
                    match (
                        self.bound_dynamic_tool_handle(),
                        deferred_snapshot.as_ref(),
                        selection_snapshot.as_ref(),
                    ) {
                        (Some(bound_bridge), Some(deferred), Some(selections)) => {
                            deferred::resolve_bridge_target(
                                scope,
                                &registry,
                                &bound_bridge,
                                flags.enable_dynamic_tool,
                                flags.disable_dynamic_tool_when_native_available,
                                deferred,
                                selections,
                                projected_native.as_ref(),
                                epoch.as_ref(),
                                &overlay,
                                target_allowed_tools.as_deref(),
                                &target_name,
                            )
                            .map(|(tool, definition, version)| (tool, definition, Some(version)))
                        }
                        _ => None,
                    }
                } else {
                    if !overlay.added().any(|(added, _)| added == target_name.as_str()) {
                        return self
                            .reject_pre_capture_with_start(
                                scope,
                                caller,
                                &presentation,
                                &id,
                                &name,
                                "dynamic_tool target is not a dispatchable explicit overlay addition"
                                    .to_string(),
                                started,
                            )
                            .await;
                    }
                    registry
                        .resolve_effective_tool(
                            scope,
                            target_allowed_tools.as_deref(),
                            &overlay,
                            &target_name,
                        )
                        .map(|(tool, definition)| (tool, definition, None))
                };
            let Some((target_tool, target_definition, deferred_version)) = resolved_bridge_target else {
                return self
                    .reject_pre_capture_with_start(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        "dynamic_tool target is unavailable or not admitted on this route"
                            .to_string(),
                        started,
                    )
                    .await;
            };
            if let Some(version) = deferred_version {
                bridge_deferred = Some((target_name.clone(), version, target_definition.clone()));
            }
            if let Some(description) = outer_description.as_deref() {
                if !target_arguments.contains_key(TOOL_DESCRIPTION_ARGUMENT) {
                    insert_description(&mut target_arguments, description);
                }
            }
            tool = target_tool;
            definition = target_definition;
            arguments = target_arguments;
            resolved_from_overlay = true;
            bridge_target_name = Some(target_name.clone());
        }
        // A child scope may shadow the registry service with a foreign tool under the reserved
        // name, and an explicit overlay addition must never acquire built-in privileges through
        // `Arc::ptr_eq`; both identity and canonical built-in name are required.
        let resolved_tool_name = bridge_target_name
            .clone()
            .unwrap_or_else(|| name.clone());
        let is_bound_shell = !resolved_from_overlay
            && name == "shell"
            && Arc::ptr_eq(&tool, &self.shell_tool);
        let (is_bound_fs, is_bound_read_file, is_bound_edit) = if resolved_from_overlay {
            (false, false, false)
        } else {
            let (fs, read, edit) = self.fs_tool_flags(&tool);
            let canonical = match name.as_str() {
                "read" => read,
                "edit" => edit,
                "write" => fs && !read && !edit,
                _ => false,
            };
            if canonical { (fs, read, edit) } else { (false, false, false) }
        };
        let capture_eligible = private_capture::tool_eligible(&resolved_tool_name, is_bound_fs);
        let bound_read_tool = if is_bound_read_file {
            self.bound_read_tool(&tool)
        } else {
            None
        };
        let bound_edit_tool = if is_bound_edit {
            self.bound_edit_tool(&tool)
        } else {
            None
        };
        let active_edit_mode = if is_bound_edit {
            EditTool::mode_for_definition(&definition).or_else(|| {
                Some(config::effective_edit_mode(scope, self.edit_mode_default.sample()))
            })
        } else if is_bound_read_file {
            ReadFileTool::mode_for_definition(&definition).or_else(|| {
                Some(config::effective_edit_mode(scope, self.edit_mode_default.sample()))
            })
        } else {
            None
        };
        let read_credit_state = if is_bound_read_file || is_bound_edit {
            self.edit_state()
        } else {
            None
        };
        let read_credit_mode = if is_bound_read_file || is_bound_edit {
            active_edit_mode
        } else {
            None
        };
        // With the background facility disabled, implicit and explicit Auto executions stay
        // foreground and never consult a manager; an explicit background request is rejected
        // before execution below. In-flight accepted invocations keep their sampled flags.
        let resolved_owner = if flags.enable_bgtask {
            executor_bgtask::ResolvedOwner::from_scope(scope)
        } else {
            None
        };
        if let (Some(owner), Some(monitor)) =
            (resolved_owner.as_ref(), approval_voter_guard.monitor.as_ref())
        {
            owner.set_foreground_voter(monitor.clone(), approval_voter_guard.key.clone());
        }

        if let Some(allowed) = allowed_tools.as_ref() {
            if !allowed.iter().any(|allowed_name| allowed_name == &name) {
                publish_presentation_start(scope, &presentation).await;
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        format!("tool '{name}' is not allowed for this agent"),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        }

        let extracted_background = match executor_bgtask::extract_background_options(&mut arguments)
        {
            Ok(options) => options,
            Err(reason) => {
                publish_presentation_start(scope, &presentation).await;
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        format!("invalid arguments for tool '{name}': {reason}"),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        };
        let mut explicit_background = extracted_background.or(outer_background);
        if !flags.enable_bgtask {
            if let Some(options) = explicit_background.as_ref() {
                if executor_bgtask::requests_explicit_background(options) {
                    return self
                        .reject_disabled_background_with_start(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            started,
                        )
                        .await;
                }
            }
        }

        // Capture the resolved provider with the original assistant call after framework
        // extraction (and before normalization or hooks) so display rendering and reports use
        // the original request rather than post-hook arguments. The top-level description is
        // retained in the original request for presentation, background identity and replay.
        let mut original_request = Some(ToolCallRequest {
            id: id.clone(),
            name: name.clone(),
            arguments: arguments.clone(),
        });
        let bind_request = if resolved_owner.is_some() {
            original_request.clone().expect("original request retained")
        } else {
            original_request.take().expect("original request present")
        };
        let presentation_provider: Arc<dyn Tool> = match bridge_target_name.as_ref() {
            Some(target_name) => Arc::new(TargetIdentityTool::new(
                Arc::clone(&tool),
                target_name.clone(),
                definition.clone(),
            )),
            None => Arc::clone(&tool),
        };
        presentation.bind_provider(Arc::clone(&presentation_provider), bind_request);

        let original_description =
            match extract_validated_description(&mut arguments, tool.requires_description()) {
                Ok(description) => description,
                Err(error) => {
                    publish_presentation_start(scope, &presentation).await;
                    return self
                        .reject_pre_capture(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {error}"),
                            started,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            };
        // Effective intent phrase for this invocation: the validated user-supplied description,
        // or the validated post-hook rewrite when before-execute hooks are present.
        let mut effective_description = original_description.clone();

        let arguments = match definition.normalize_arguments(arguments) {
            Ok(arguments) => arguments,
            Err(reason) => {
                publish_presentation_start(scope, &presentation).await;
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &id,
                        &name,
                        format!("invalid arguments for tool '{name}': {reason}"),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        };

        // Custom display hints are consulted only after authorization and argument normalization;
        // rejected calls keep the generic collapsible start snapshot. Required-description tools
        // see the validated description alongside normalized arguments; other providers' hints
        // never receive the framework field.
        let mut presentation_arguments = arguments.clone();
        if tool.requires_description() {
            if let Some(description) = original_description.as_deref() {
                insert_description(&mut presentation_arguments, description);
            }
        }
        let presentation_call = ToolCallRequest {
            id: id.clone(),
            name: resolved_tool_name.clone(),
            arguments: presentation_arguments,
        };
        let mut hints = match active_edit_mode {
            Some(mode) if is_bound_edit => bound_edit_tool
                .as_ref()
                .map(|edit| edit.presentation_with_mode(mode, &presentation_call))
                .unwrap_or_else(|| tool.presentation(&presentation_call)),
            Some(mode) if is_bound_read_file => bound_read_tool
                .as_ref()
                .map(|read| read.presentation_with_mode(mode, &presentation_call))
                .unwrap_or_else(|| tool.presentation(&presentation_call)),
            _ => tool.presentation(&presentation_call),
        };
        let summary_hint = hints
            .summary
            .as_deref()
            .filter(|summary| !summary.trim().is_empty())
            .map(str::to_string);
        // The target is a separate display field (PROTO-API-13); the title keeps only a distinct
        // provider title or the original invocation description, captured before hooks rewrite
        // arguments so replay and live views agree.
        let provider_title = hints.title.take();
        let target = hints.target.as_deref();
        let title =
            resolve_presentation_title(provider_title, original_description.as_deref(), target);
        hints.title = title;
        presentation.configure(hints);
        publish_presentation_start(scope, &presentation).await;

        // Hooks observe the supplied top-level description so they can inspect or rewrite it; the
        // post-hook boundary revalidates it and only required tools keep it for execution.
        let mut hook_arguments = arguments;
        if let Some(description) = original_description.as_deref() {
            insert_description(&mut hook_arguments, description);
        }
        let call = ToolCallRequest {
            id,
            name: resolved_tool_name.clone(),
            arguments: hook_arguments,
        };

        // Snapshot the hook input only when a handler actually exists; no-op tool calls never
        // copy arguments for rewrite detection.
        let has_before_hooks = scope.hooks().has_handlers(&hooks::TOOL_BEFORE_EXECUTE);
        let before_hook_input = has_before_hooks.then(|| call.clone());
        let mut before = ToolExecuteHookPayload {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            call,
            short_circuit_result: None,
        };
        let before_outcome = scope
            .hooks()
            .trigger(&hooks::TOOL_BEFORE_EXECUTE, scope, &mut before)
            .await;
        let before_rewrote_raw = before_hook_input.as_ref().is_some_and(|input| {
            before_hook_rewrote_call(
                input,
                &before.call.id,
                &before.call.name,
                &before.call.arguments,
            )
        });
        match before_outcome {
            Ok(HookOutcome::Continue) => {}
            Ok(HookOutcome::ShortCircuit) => {
                // Short-circuiting replaces execution with the hook's outcome.
                presentation.mark_hook_rewritten();
                let mut result = before.short_circuit_result.take().unwrap_or_else(|| {
                    ToolCallResult {
                        call_id: before.call.id.clone(),
                        name: before.call.name.clone(),
                        output: format!(
                            "tool '{}' was denied by the tool.before_execute hook",
                            before.call.name
                        ),
                        is_error: true,
                        truncated: false,
                        images: Vec::new(),
                    }
                });
                result.images.clear();
                if bridge_target_name.is_some() {
                    result.call_id = outer_call_id.clone();
                    result.name = outer_call_name.clone();
                }
                let status = if result.is_error {
                    ToolPresentationStatus::Failed
                } else {
                    ToolPresentationStatus::Succeeded
                };
                extra.discard();
                self.publish_completed(
                    scope,
                    caller,
                    &presentation,
                    result.clone(),
                    status,
                    started,
                    ToolFeedback::Standard,
                )
                .await;
                return (result, status);
            }
            Err(error) => {
                if before_rewrote_raw {
                    presentation.mark_hook_rewritten();
                }
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &before.call.id,
                        &before.call.name,
                        format!("tool.before_execute hook failed: {error}"),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        }
        let ToolCallRequest { id, name, mut arguments } = before.call;
        let settlement_call_id = if bridge_target_name.is_some() {
            outer_call_id.clone()
        } else {
            id.clone()
        };
        let settlement_call_name = if bridge_target_name.is_some() {
            outer_call_name.clone()
        } else {
            name.clone()
        };
        let arguments = if has_before_hooks {
            match executor_bgtask::extract_background_options(&mut arguments) {
                Ok(Some(options)) => explicit_background = Some(options),
                Ok(None) => {}
                Err(reason) => {
                    if before_rewrote_raw {
                        presentation.mark_hook_rewritten();
                    }
                    return self
                        .reject_pre_capture(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {reason}"),
                            started,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            }
            let post_description = match extract_validated_description(
                &mut arguments,
                tool.requires_description(),
            ) {
                Ok(description) => description,
                Err(error) => {
                    if before_rewrote_raw {
                        presentation.mark_hook_rewritten();
                    }
                    return self
                        .reject_pre_capture(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {error}"),
                            started,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            };
            effective_description = post_description;
            match definition.normalize_arguments(arguments) {
                Ok(mut arguments) => {
                    if tool.requires_description() {
                        if let Some(description) = effective_description.as_deref() {
                            insert_description(&mut arguments, description);
                        }
                    }
                    arguments
                }
                Err(reason) => {
                    if before_rewrote_raw {
                        presentation.mark_hook_rewritten();
                    }
                    return self
                        .reject_pre_capture(
                            scope,
                            caller,
                            &presentation,
                            &id,
                            &name,
                            format!("invalid arguments for tool '{name}': {reason}"),
                            started,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            }
        } else {
            if !tool.requires_description() {
                let _ = arguments.remove(TOOL_DESCRIPTION_ARGUMENT);
            }
            arguments
        };
        let call = ToolCallRequest { id, name, arguments };
        // Compare the effective post-hook invocation against the hook input so injected
        // defaults and framework-option extraction never count as rewrites.
        let before_hook_rewrote = before_rewrote_raw
            && before_hook_input.as_ref().is_some_and(|input| {
                before_hook_rewrote_call(input, &call.id, &call.name, &call.arguments)
            });
        if before_hook_rewrote {
            presentation.mark_hook_rewritten();
        }

        if !flags.enable_bgtask {
            if let Some(options) = explicit_background.as_ref() {
                if executor_bgtask::requests_explicit_background(options) {
                    return self
                        .reject_disabled_background(
                            scope,
                            caller,
                            &presentation,
                            &call.id,
                            &call.name,
                            started,
                        )
                        .await;
                }
            }
        } else if resolved_owner.is_none() {
            if let Some(options) = explicit_background.as_ref() {
                if executor_bgtask::requests_background(options) {
                    return self
                        .reject_pre_capture(
                            scope,
                            caller,
                            &presentation,
                            &call.id,
                            &call.name,
                            format!(
                                "background task execution is unavailable for tool '{}': no background task owner is registered",
                                call.name
                            ),
                            started,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            }
        }

        // TOOL-API-03: post-TOOL_BEFORE_EXECUTE admission recheck on fresh snapshots and final
        // target arguments before emitting tool.call.started; routes never switch or fall back.
        let deferred_recheck_target = if let Some((target_name, version, pinned)) =
            bridge_deferred.as_ref()
        {
            Some((McpInvocationRoute::Bridge, target_name.clone(), *version, pinned.clone()))
        } else if let Some((target_name, version, pinned)) = direct_native_deferred.as_ref() {
            Some((McpInvocationRoute::Native, target_name.clone(), *version, pinned.clone()))
        } else {
            None
        };
        if plan.frozen().is_some() && deferred_recheck_target.is_none() {
            // Authorization revocation still rejects a frozen call before execution; a
            // provider or target revoked after preflight is never replaced mid-flight.
            let live_allowed_tools = match sample_allowed_tools(scope) {
                Ok(allowed) => allowed,
                Err(_) => {
                    return self.reject_pre_capture(
                        scope, caller, &presentation, &call.id, &call.name,
                        "failed to re-read agent allowlist".to_string(), started,
                        ToolPresentationStatus::Failed,
                    ).await;
                }
            };
            let provider_name = bridge_target_name.as_deref().unwrap_or(&resolved_tool_name);
            let allowlist_revoked = live_allowed_tools.as_ref().is_some_and(|allowed| {
                !allowed.iter().any(|name| name == provider_name)
            });
            let overlay_revoked = if let Some(target) = bridge_target_name.as_deref() {
                match ToolOverlay::merge_inherited(scope) {
                    Ok(live_overlay) => {
                        live_overlay.is_hidden(target)
                            || !live_overlay.added().any(|(name, _)| name == target)
                    }
                    Err(_) => true,
                }
            } else {
                false
            };
            if allowlist_revoked || overlay_revoked {
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("tool '{provider_name}' admission was revoked before execution"),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        }

        let route_binding: Option<McpInvocationBinding> = if let Some((
            route,
            target_name,
            pinned_version,
            pinned_definition,
        )) = deferred_recheck_target
        {
            let name_matches = call.name == target_name
                && bridge_target_name.as_deref() != Some(DYNAMIC_TOOL_BRIDGE_NAME)
                && match route {
                    McpInvocationRoute::Bridge => {
                        bridge_target_name.as_deref() == Some(target_name.as_str())
                    }
                    McpInvocationRoute::Native => bridge_target_name.is_none(),
                };
            let live_allowed_tools = match sample_allowed_tools(scope) {
                Ok(allowed) => allowed,
                Err(_) => return self.reject_pre_capture(
                    scope, caller, &presentation, &call.id, &call.name,
                    "failed to re-read agent allowlist".to_string(), started,
                    ToolPresentationStatus::Failed,
                ).await,
            };
            let live_overlay = match ToolOverlay::merge_inherited(scope) {
                Ok(overlay) => overlay,
                Err(_) => return self.reject_pre_capture(
                    scope, caller, &presentation, &call.id, &call.name,
                    "failed to re-read tool overlay".to_string(), started,
                    ToolPresentationStatus::Failed,
                ).await,
            };
            let live_deferred = scope
                .get_inherited::<DeferredToolSet>(&keys::TOOL_DEFERRED)
                .ok()
                .flatten()
                .map(|set| set.snapshot_for_scope(scope));
            let live_selections = scope
                .get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
                .ok()
                .flatten()
                .map(|set| set.snapshot());
            let live_epoch = scope
                .get_inherited(&keys::TOOL_CACHE_EPOCH)
                .ok()
                .flatten();
            let live_epoch = live_epoch.as_ref().or(epoch.as_ref());
            let rechecked = match (route, &live_deferred, &live_selections) {
                (McpInvocationRoute::Native, Some(deferred), Some(selections)) => projected_native
                    .as_ref()
                    .and_then(|projected| {
                        deferred::resolve_direct_native(
                            scope,
                            &registry,
                            deferred,
                            selections,
                            projected,
                            live_epoch,
                            &live_overlay,
                            live_allowed_tools.as_deref(),
                            &target_name,
                        )
                    })
                    .is_some_and(|(_, definition, version)| {
                        version == pinned_version && definition == pinned_definition
                    }),
                (McpInvocationRoute::Bridge, Some(deferred), Some(selections)) => {
                    let live_flags = self.tool_flags.sample();
                    self.bound_dynamic_tool_handle()
                        .and_then(|bound_bridge| {
                            deferred::resolve_bridge_target(
                                scope,
                                &registry,
                                &bound_bridge,
                                live_flags.enable_dynamic_tool,
                                live_flags.disable_dynamic_tool_when_native_available,
                                deferred,
                                selections,
                                projected_native.as_ref(),
                                live_epoch,
                                &live_overlay,
                                live_allowed_tools.as_deref(),
                                &target_name,
                            )
                        })
                        .is_some_and(|(_, definition, version)| {
                            version == pinned_version && definition == pinned_definition
                        })
                }
                _ => false,
            };
            if !name_matches || !rechecked {
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("deferred tool '{}' admission was revoked or changed before execution", target_name),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
            // Mint ONLY after final normalize_arguments and all post-hook rechecks complete.
            Some(deferred::mint_route_binding(
                route,
                &settlement_call_id,
                &call.arguments,
            ))
        } else {
            None
        };

        let started_call = if bridge_target_name.is_some() {
            ToolCallRequest {
                id: settlement_call_id.clone(),
                name: settlement_call_name.clone(),
                arguments: call.arguments.clone(),
            }
        } else {
            call.clone()
        };
        let started_event = ToolCallStartedEvent {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            call: started_call,
        };
        let started_presentation = events::capture_presentation_snapshot(&presentation);
        events::record_child_display(
            scope,
            ChildDisplayEvent::ToolStarted {
                event: &started_event,
                presentation: Some(&started_presentation),
            },
        );
        self.publish(scope, &topics::TOOL_CALL_STARTED, started_event)
            .await;

        // Effective inherited policy; every built-in tool re-checks its own boundaries too.
        let mut workspace_policy = match scope.get_inherited(&keys::WORKSPACE_POLICY) {
            Ok(Some(effective)) => effective,
            Ok(None) => {
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        "workspace policy is not initialized".to_string(),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
            Err(error) => {
                return self
                    .reject_pre_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        format!("failed to read the workspace policy: {error}"),
                        started,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        };

        if workspace_policy.base_directory.is_none() {
            match scope.get_inherited(&keys::SESSION_META) {
                Ok(Some(session_meta)) => {
                    workspace_policy.base_directory = session_meta.directory;
                }
                Ok(None) => {}
                Err(error) => {
                    return self
                        .reject_post_capture(
                            scope,
                            caller,
                            &presentation,
                            &call.id,
                            &call.name,
                            format!("failed to read session metadata: {error}"),
                            started,
                            workspace_policy.max_output_chars,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            }
        }

        // TOOL-API-02 workspace opt-in: per-use workspace limits narrow only this local captured
        // policy by `min` and never widen the inherited global or child-narrowed ceilings.
        if let Some(workspace) = config::load_workspace_next_use(scope, &self.tool_runtime_owner) {
            workspace_policy.default_timeout_ms = workspace_policy
                .default_timeout_ms
                .min(workspace.default_timeout_ms);
            workspace_policy.max_output_chars = workspace_policy
                .max_output_chars
                .min(workspace.max_output_chars);
        }

        if !is_bound_fs {
            if let Err(error) = policy::resolve_boundaries(&workspace_policy).await {
                return self
                    .reject_post_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        error.to_string(),
                        started,
                        workspace_policy.max_output_chars,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
        }

        let subagent_dispatch = if resolved_from_overlay {
            None
        } else {
            self.subagent_tools
                .dispatch_for(&tool, &resolved_tool_name)
        };
        // Pin the resume launch-kind switches at invocation admission, before any transfer can
        // move the work future away from this scope; later reloads cannot widen or revoke it.
        let resume_limits = match &subagent_dispatch {
            Some(SubagentToolDispatch::ResumeSubagent(_)) => *self
                .subagent_limits
                .read()
                .unwrap_or_else(PoisonError::into_inner),
            _ => SubagentLimits::default(),
        };

        if let Some(resolved_owner) = resolved_owner {
            let original_request = original_request
                .take()
                .expect("managed invocation retains the original request");
            let mut arguments = call.arguments;
            // Internal context for the resolved bound streaming built-in: keying on the resolved
            // tool identity (not the mutable post-hook name) keeps the per-call call id available
            // when a compliant before-execute hook renames the call. The key is still inserted only
            // after observable events/hooks and before dispatch; the shell strips it before
            // argument parsing.
            if is_bound_shell || is_bound_fs {
                arguments.insert(
                    CALL_ID_ARGUMENT.to_string(),
                    Value::String(call.id.clone()),
                );
            }
            if is_bound_fs {
                match effective_description.as_deref() {
                    Some(description) => {
                        arguments.insert(
                            DESCRIPTION_ARGUMENT.to_string(),
                            Value::String(description.to_string()),
                        );
                    }
                    None => {
                        arguments.remove(DESCRIPTION_ARGUMENT);
                    }
                }
            }
            if is_bound_read_file || is_bound_edit {
                if let Some(mode) = active_edit_mode {
                    arguments.insert(
                        EDIT_MODE_ARGUMENT.to_string(),
                        Value::String(mode.as_str().to_string()),
                    );
                }
            }
            let options = match executor_bgtask::resolve_background_options(
                explicit_background.take(),
                original_description.as_deref(),
                summary_hint.as_deref(),
                &call.name,
            ) {
                Ok(options) => options,
                Err(error) => {
                    return self
                        .reject_post_capture(
                            scope,
                            caller,
                            &presentation,
                            &call.id,
                            &call.name,
                            error.to_string(),
                            started,
                            workspace_policy.max_output_chars,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            };
            let invocation = BgTaskInvocation::new(
                original_request,
                options,
                bgtask_delays,
                presentation.clone(),
                Arc::clone(&presentation_provider),
            );
            let tracker = resolved_owner.tracker();
            let handoff_flag = resolved_owner.handoff_flag();
            let work_meta = Arc::new(Mutex::new(None::<ManagedMeta>));
            let work_meta_inner = Arc::clone(&work_meta);
            let work_presentation = presentation.clone();
            let work_caller = caller.clone();
            let work_call_id = settlement_call_id.clone();
            let work_tool_name = call.name.clone();
            let work_settlement_name = settlement_call_name.clone();
            let work_tool = Arc::clone(&tool);
            let work_read_credit_state = read_credit_state.clone();
            let work_read_credit_mode = read_credit_mode;
            let max_output_chars = workspace_policy.max_output_chars;
            let inline_scope = scope.clone();
            let capture = CaptureGuard::new(
                scope,
                &resolved_tool_name,
                capture_eligible,
                flags.enable_result_capture,
            );
            let work_capture = capture.clone();
            let work_route_binding = route_binding.clone();
            let work_handoff_receipt = handoff_receipt.clone();
            let detail_tracking = Arc::new(Mutex::new(
                virtual_output::DetailReadTracking::default(),
            ));
            let work_detail_tracking = Arc::clone(&detail_tracking);
            let delivery_capture = capture.clone();
            let delivery_inline_scope = inline_scope.clone();
            let visited_paths: Option<Arc<Mutex<Vec<PathBuf>>>> =
                is_bound_fs.then(|| Arc::new(Mutex::new(Vec::new())));
            let work_visited_paths = visited_paths.clone();
            let delivery_visited_paths = visited_paths.clone();
            let delivery_caller_scope = scope.clone();
            let delivery_caller = caller.clone();
            let delivery_call_id = outer_call_id.clone();
            let delivery_bound_fs = is_bound_fs;
            let factory = move |work_scope: Scope| async move {
                ToolRuntimeExecutor::run_managed_work(
                    work_scope,
                    work_caller,
                    work_call_id,
                    work_tool_name,
                    work_settlement_name,
                    work_tool,
                    subagent_dispatch,
                    arguments,
                    workspace_policy,
                    work_presentation,
                    extra,
                    work_meta_inner,
                    handoff_flag,
                    before_hook_rewrote,
                    resume_limits,
                    work_read_credit_state,
                    work_read_credit_mode,
                    is_bound_read_file,
                    default_read_chars,
                    is_bound_edit,
                    work_capture,
                    is_bound_fs,
                    work_route_binding,
                    work_handoff_receipt,
                    work_detail_tracking,
                    work_visited_paths,
                )
                .await
            };
            let delivery =
                move |delivery_scope: Scope,
                      mut result: ToolCallResult,
                      report_budget: Option<usize>|
                      -> BgTaskFuture {
                    Box::pin(async move {
                        match report_budget {
                            Some(budget) => {
                                delivery_capture
                                    .finalize_managed(
                                        &delivery_scope,
                                        &mut result,
                                        max_output_chars,
                                        Some(budget),
                                    )
                                    .await;
                            }
                            None if inline_enrolled => {}
                            None => {
                                delivery_capture
                                    .finalize_managed(
                                        &delivery_inline_scope,
                                        &mut result,
                                        max_output_chars,
                                        None,
                                    )
                                    .await;
                            }
                        }
                        if delivery_bound_fs && !result.is_error {
                            if let Some(slot) = delivery_visited_paths.as_ref() {
                                let paths = slot
                                    .lock()
                                    .unwrap_or_else(PoisonError::into_inner)
                                    .clone();
                                publish_file_visited(
                                    &delivery_caller_scope,
                                    &delivery_caller,
                                    &delivery_call_id,
                                    &result,
                                    &paths,
                                )
                                .await;
                            }
                        }
                        result
                    })
                };
            return match run_bgtask_factory_with_delivery(
                &tracker,
                &invocation_scope,
                invocation,
                factory,
                delivery,
            )
            .await
            {
                Ok(mut result) => {
                    if bridge_target_name.is_some() {
                        result.call_id = settlement_call_id.clone();
                        result.name = settlement_call_name.clone();
                    }
                    if resolved_owner.transferred() {
                        self.publish_completed(
                            scope,
                            caller,
                            &presentation,
                            result.clone(),
                            ToolPresentationStatus::Backgrounded,
                            started,
                            ToolFeedback::Standard,
                        )
                        .await;
                        (result, ToolPresentationStatus::Backgrounded)
                    } else {
                        if inline_enrolled {
                            stage_inline_capture(
                                &presentation,
                                &capture,
                                &inline_scope,
                                max_output_chars,
                            );
                        }
                        let meta = work_meta
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .take()
                            .unwrap_or_else(|| ManagedMeta {
                                status: if result.is_error {
                                    ToolPresentationStatus::Failed
                                } else {
                                    ToolPresentationStatus::Succeeded
                                },
                                feedback: ToolFeedback::Standard,
                                // Never select detail reads when post-hook provenance is unknown.
                                after_rewritten: true,
                            });
                        let detail_receipt = detail_tracking
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .completed
                            .take();
                        self.confirm_detail_read_if_eligible(
                            scope,
                            caller,
                            &result,
                            before_hook_rewrote || meta.after_rewritten,
                            detail_receipt,
                            &invocation_lineage,
                        );
                        self.publish_completed(
                            scope,
                            caller,
                            &presentation,
                            result.clone(),
                            meta.status,
                            started,
                            meta.feedback,
                        )
                        .await;
                        (result, meta.status)
                    }
                }
                Err(error) => {
                    // Post-handoff timeout/cancel: prefer the tool's own settled outcome in the
                    // lease-owned receipt over a generic timeout/cancel error (TOOL-API-03).
                    if let Some(outcome) = handoff_receipt
                        .as_ref()
                        .and_then(|receipt| receipt.outcome(&settlement_call_id))
                    {
                        let mut outcome = cap_handoff_outcome(outcome, max_output_chars);
                        outcome.call_id = settlement_call_id.clone();
                        outcome.name = settlement_call_name.clone();
                        let status = if outcome.is_error {
                            ToolPresentationStatus::Failed
                        } else {
                            ToolPresentationStatus::Succeeded
                        };
                        self.publish_completed(
                            scope,
                            caller,
                            &presentation,
                            outcome.clone(),
                            status,
                            started,
                            ToolFeedback::Standard,
                        )
                        .await;
                        return (outcome, status);
                    }
                    let status = match &error {
                        CoreError::Cancelled => ToolPresentationStatus::Cancelled,
                        _ => ToolPresentationStatus::Failed,
                    };
                    self.reject_post_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        error.to_string(),
                        started,
                        max_output_chars,
                        status,
                    )
                    .await
                }
            };
        }

        let mut arguments = call.arguments;
        let mut wait_receipt_guard =
            WaitReceiptGuard::new(scope, presentation.snapshot().execution_id);
        // Internal context for the resolved bound streaming built-in: keying on the resolved
        // tool identity (not the mutable post-hook name) keeps the per-call call id available
        // when a compliant before-execute hook renames the call. The key is still inserted only
        // after observable events/hooks and before dispatch; the shell strips it before
        // argument parsing.
        if is_bound_shell || is_bound_fs {
            arguments.insert(
                CALL_ID_ARGUMENT.to_string(),
                Value::String(call.id.clone()),
            );
        }
        if is_bound_fs {
            match effective_description.as_deref() {
                Some(description) => {
                    arguments.insert(
                        DESCRIPTION_ARGUMENT.to_string(),
                        Value::String(description.to_string()),
                    );
                }
                None => {
                    arguments.remove(DESCRIPTION_ARGUMENT);
                }
            }
        }
        if is_bound_read_file || is_bound_edit {
            if let Some(mode) = active_edit_mode {
                arguments.insert(
                    EDIT_MODE_ARGUMENT.to_string(),
                    Value::String(mode.as_str().to_string()),
                );
            }
        }
        let policy = &workspace_policy;
        let capture = CaptureGuard::new(
            scope,
            &resolved_tool_name,
            capture_eligible,
            flags.enable_result_capture,
        );
        let mut read_credit = ReadCreditGuard::new(
            read_credit_state,
            read_credit_mode,
            scope,
            is_bound_edit,
            presentation.snapshot().execution_id,
        );
        let execution_presentation = presentation.clone();
        let mut preview = PreviewSubscription::new(&presentation);
        let preview_signal = Arc::clone(&preview.signal);
        let virtual_dispatch = Arc::new(AtomicBool::new(false));
        let image_output = ToolImageOutput::new();
        invocation_scope.set_local(&keys::TOOL_IMAGE_OUTPUT, image_output.clone());
        let execution_tool = Arc::clone(&tool);
        let detail_tracking = Arc::new(Mutex::new(
            virtual_output::DetailReadTracking::default(),
        ));
        let future_detail_tracking = Arc::clone(&detail_tracking);
        let future_route_binding = route_binding.clone();
        let visited_paths: Option<Arc<Mutex<Vec<PathBuf>>>> =
            is_bound_fs.then(|| Arc::new(Mutex::new(Vec::new())));
        let future_visited_paths = visited_paths.clone();
        let executed = {
            let tool_scope = &invocation_scope;
            let invocation = async move {
                match subagent_dispatch {
                    Some(SubagentToolDispatch::SpawnSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            tool_scope,
                            policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    Some(SubagentToolDispatch::SpawnCustomSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            tool_scope,
                            policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    Some(SubagentToolDispatch::ResumeSubagent(bridge)) => bridge
                        .execute_for_runtime_presented_with_limits(
                            tool_scope,
                            policy,
                            arguments,
                            execution_presentation,
                            resume_limits,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    None => {
                        let executed = execution_tool.execute_with_route(
                            tool_scope,
                            policy,
                            arguments,
                            execution_presentation,
                            future_route_binding,
                        );
                        let output = if is_bound_read_file {
                            crate::DEFAULT_READ_CHARS
                                .scope(default_read_chars, executed)
                                .await
                        } else {
                            executed.await
                        };
                        output.map(ExecutionOutcome::Output)
                    }
                }
            };
            let invocation = async move {
                match future_visited_paths {
                    Some(target) => {
                        let (output, paths) =
                            crate::tools::with_visited_collector(invocation).await;
                        if output.is_ok() {
                            *target.lock().unwrap_or_else(PoisonError::into_inner) = paths;
                        }
                        output
                    }
                    None => invocation.await,
                }
            };
            let timed = executor_bgtask::with_approval_paused_timeout(
                Some(&approval_tracker),
                Duration::from_millis(workspace_policy.default_timeout_ms),
                virtual_output::track(
                    Arc::clone(&virtual_dispatch),
                    virtual_output::track_detail_read(
                        future_detail_tracking,
                        capture.track(invocation),
                    ),
                ),
            );
            pin_mut!(timed);
            let cancelled = scope.cancellation().cancelled();
            pin_mut!(cancelled);
            loop {
                let race = {
                    let notified = preview_signal.notified();
                    pin_mut!(notified);
                    poll_fn(|cx| {
                        if cancelled.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(ExecutionRace::Cancelled);
                        }
                        if let Poll::Ready(outcome) = timed.as_mut().poll(cx) {
                            return Poll::Ready(ExecutionRace::Timed(outcome));
                        }
                        if notified.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(ExecutionRace::Preview);
                        }
                        Poll::Pending
                    })
                    .await
                };
                match race {
                    ExecutionRace::Preview => preview.publish_if_changed(scope).await,
                    ExecutionRace::Cancelled => {
                        extra.discard();
                        preview.close();
                        break Err(CoreError::Cancelled);
                    }
                    ExecutionRace::Timed(Ok(result)) => {
                        // Submission and preview writes close immediately when the provider
                        // future returns, before any settlement await.
                        extra.close();
                        preview.close();
                        break result;
                    }
                    ExecutionRace::Timed(Err(_elapsed)) => {
                        extra.discard();
                        preview.close();
                        break Err(CoreError::Timeout {
                            operation: format!("tool '{}'", call.name),
                            timeout_ms: workspace_policy.default_timeout_ms,
                        })
                    }
                }
            }
        };
        // Publish the final coalesced preview for a completed tool future, then the cleared
        // replacement (or only the clearing revision for an abandoned future when a preview was
        // previously visible). The notifier stays installed until both publications finish.
        let abandoned = matches!(
            &executed,
            Err(CoreError::Cancelled | CoreError::Timeout { .. })
        );
        if !abandoned {
            preview.publish_pending(scope).await;
        }
        preview.publish_if_changed(scope).await;
        preview.finish();

        let mut output = match executed {
            Ok(ExecutionOutcome::Output(output))
            | Ok(ExecutionOutcome::Subagent(SubagentToolOutcome::Output(output))) => output,
            Ok(ExecutionOutcome::Subagent(SubagentToolOutcome::ChildFailure {
                body,
                feedback,
                ..
            })) => {
                read_credit.discard();
                capture.discard();
                extra.discard();
                return self
                    .reject_post_capture_with_feedback(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        body,
                        started,
                        workspace_policy.max_output_chars,
                        feedback,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
            Err(error) => {
                read_credit.discard();
                capture.discard();
                if matches!(&error, CoreError::Cancelled | CoreError::Timeout { .. }) {
                    extra.discard();
                    tokio::task::yield_now().await;
                    // Inner future was dropped above; a post-handoff tool may have recorded its
                    // terminal outcome-unknown settlement in the shared receipt (TOOL-API-03).
                    if let Some(outcome) = handoff_receipt
                        .as_ref()
                        .and_then(|receipt| receipt.outcome(&settlement_call_id))
                    {
                        let mut outcome =
                            cap_handoff_outcome(outcome, workspace_policy.max_output_chars);
                        outcome.call_id = settlement_call_id.clone();
                        outcome.name = settlement_call_name.clone();
                        let status = if outcome.is_error {
                            ToolPresentationStatus::Failed
                        } else {
                            ToolPresentationStatus::Succeeded
                        };
                        self.publish_completed(
                            scope,
                            caller,
                            &presentation,
                            outcome.clone(),
                            status,
                            started,
                            ToolFeedback::Standard,
                        )
                        .await;
                        extra.finalize();
                        return (outcome, status);
                    }
                }
                let status = match &error {
                    CoreError::Cancelled => ToolPresentationStatus::Cancelled,
                    _ => ToolPresentationStatus::Failed,
                };
                let outcome = self
                    .reject_post_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        error.to_string(),
                        started,
                        workspace_policy.max_output_chars,
                        status,
                    )
                    .await;
                extra.finalize();
                return outcome;
            }
        };

        let virtual_result = virtual_dispatch.load(Ordering::Relaxed);
        let read_clipped = is_bound_read_file
            && !virtual_result
            && read_extra_clipped(presentation.accepted_extra().as_ref());
        // TOOL-API-03 / MCP-ERR-01: classify raw untruncated target output BEFORE staging or
        // capping; envelope built-ins classify only on trusted virtual dispatch provenance.
        let classify_raw = !(is_bound_fs || is_bound_edit) || virtual_result;
        let raw_is_error = classify_raw && tool.output_is_error(&output);
        let raw_truncated = classify_raw && tool.output_truncated(&output);
        let mut staged_truncated = false;
        if capture.enabled()
            && !virtual_result
            && !output.is_empty()
            && crate::char_prefix(&output, workspace_policy.max_output_chars).len() < output.len()
        {
            let (bounded, truncated) =
                capture.stage_and_bound(output, workspace_policy.max_output_chars);
            output = bounded;
            staged_truncated = truncated;
        }
        let mut result = ToolCallResult {
            call_id: call.id,
            name: call.name,
            output,
            is_error: raw_is_error,
            truncated: raw_truncated,
            images: image_output.seal_and_take(),
        };
        if virtual_result && tool.preserve_output(&result.output) {
            // Preserve the valid outer envelope for envelope-aware settlement below.
        } else {
            result = output::cap_result(result, workspace_policy.max_output_chars);
            result.truncated |= read_clipped | staged_truncated;
        }
        let authoritative_result = result.clone();

        let mut after = ToolResultHookPayload {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            result,
        };
        let after_outcome = scope
            .hooks()
            .trigger(&hooks::TOOL_AFTER_EXECUTE, scope, &mut after)
            .await;
        // Compare before the post-hook cap so an expanded rewrite that is bounded back to the
        // original bytes still counts as an actual hook change.
        let after_rewritten = after.result != authoritative_result;
        if after.result.output == authoritative_result.output {
            after.result.truncated |= authoritative_result.truncated;
        }
        if after_rewritten {
            after.result.images.clear();
        } else {
            after.result.images = authoritative_result.images.clone();
        }
        if after_rewritten {
            presentation.mark_hook_rewritten();
        }
        if let Err(error) = after_outcome {
            read_credit.discard();
            capture.discard();
            extra.discard();
            return self
                .reject_post_capture(
                    scope,
                    caller,
                    &presentation,
                    &authoritative_result.call_id,
                    &authoritative_result.name,
                    format!("tool.after_execute hook failed: {error}"),
                    started,
                    workspace_policy.max_output_chars,
                    ToolPresentationStatus::Failed,
                )
                .await;
        }

        if settle_wait_receipt_after_hooks(
            scope,
            &presentation.snapshot().execution_id,
            before_hook_rewrote || after_rewritten,
        ) {
            wait_receipt_guard.disarm();
        }
        // Re-apply the cap so a post-processing hook can never expand output past policy.
        let (mut result, virtual_replaced) = if virtual_result && tool.preserve_output(&authoritative_result.output) {
            virtual_output::settle_result(&authoritative_result, &after.result, workspace_policy.max_output_chars)
        } else {
            (output::cap_result(after.result, workspace_policy.max_output_chars), false)
        };
        if !after_rewritten {
            result.is_error |= raw_is_error;
            result.truncated |= raw_truncated;
        }
        result.truncated |= read_clipped | staged_truncated;
        if bridge_target_name.is_some() {
            result.call_id = settlement_call_id.clone();
            result.name = settlement_call_name.clone();
        }
        let status = if result.is_error {
            ToolPresentationStatus::Failed
        } else {
            ToolPresentationStatus::Succeeded
        };
        if virtual_result && tool.preserve_output(&authoritative_result.output) {
            if virtual_replaced {
                read_credit.discard();
            } else {
                read_credit.settle_virtual(&result.output);
            }
        } else if !after_rewritten && !result.is_error && !is_bound_edit {
            read_credit.settle(&result.output, result.truncated);
        } else {
            read_credit.discard();
        }
        if before_hook_rewrote || after_rewritten || result.is_error || virtual_result {
            capture.discard();
        } else if inline_enrolled {
            stage_inline_capture(
                &presentation,
                &capture,
                scope,
                workspace_policy.max_output_chars,
            );
        } else {
            capture
                .finalize_result(scope, &mut result, workspace_policy.max_output_chars)
                .await;
        }
        let detail_receipt = detail_tracking
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .completed
            .take();
        self.confirm_detail_read_if_eligible(
            scope,
            caller,
            &result,
            before_hook_rewrote || after_rewritten,
            detail_receipt,
            &invocation_lineage,
        );
        if is_bound_fs && !virtual_result && !result.is_error {
            if let Some(slot) = visited_paths.as_ref() {
                let paths = slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                publish_file_visited(scope, caller, &outer_call_id, &result, &paths).await;
            }
        }
        self.publish_completed(
            scope,
            caller,
            &presentation,
            result.clone(),
            status,
            started,
            ToolFeedback::Standard,
        )
            .await;
        extra.finalize();
        (result, status)
    }

    /// Executes one admitted managed invocation inside the moved work future.
    ///
    /// Hard call timeout, output caps, result mapping, after/error hooks, preview updates, and
    /// provider-extra lifecycle all live here so they survive a background transfer. No
    /// completion event is published here: the caller publishes exactly one completion result on
    /// the original row (acknowledgement on transfer, real result otherwise).
    #[allow(clippy::too_many_arguments)]
    async fn run_managed_work(
        scope: Scope,
        caller: CallerContext,
        call_id: String,
        tool_name: String,
        settlement_name: String,
        tool: Arc<dyn Tool>,
        subagent_dispatch: Option<SubagentToolDispatch>,
        arguments: Map<String, Value>,
        policy: WorkspacePolicy,
        presentation: ToolPresentationHandle,
        mut extra: ExtraWindow,
        meta: Arc<Mutex<Option<ManagedMeta>>>,
        handed_off: Arc<AtomicBool>,
        before_hook_rewrote: bool,
        resume_limits: SubagentLimits,
        read_credit_state: Option<Arc<EditState>>,
        read_credit_mode: Option<ConfigEditMode>,
        is_bound_read_file: bool,
        default_read_chars: usize,
        is_bound_edit: bool,
        capture: CaptureGuard,
        is_bound_fs: bool,
        route_binding: Option<McpInvocationBinding>,
        handoff_receipt: Option<ToolHandoffReceipt>,
        detail_tracking: Arc<Mutex<virtual_output::DetailReadTracking>>,
        visited_paths: Option<Arc<Mutex<Vec<PathBuf>>>>,
    ) -> ToolCallResult {
        capture.observe_scope(&scope);
        let max_output_chars = policy.max_output_chars;
        let default_timeout_ms = policy.default_timeout_ms;
        let wait_execution_id = presentation.snapshot().execution_id;
        let mut wait_receipt_guard =
            WaitReceiptGuard::new(&scope, wait_execution_id.clone());
        let mut read_credit = ReadCreditGuard::new(
            read_credit_state,
            read_credit_mode,
            &scope,
            is_bound_edit,
            wait_execution_id.clone(),
        );
        let mut preview = PreviewSubscription::new(&presentation);
        let preview_signal = Arc::clone(&preview.signal);
        let execution_presentation = presentation.clone();
        let invocation_scope = scope.clone();
        let virtual_dispatch = Arc::new(AtomicBool::new(false));
        let image_output = ToolImageOutput::new();
        invocation_scope.set_local(&keys::TOOL_IMAGE_OUTPUT, image_output.clone());
        let execution_tool = Arc::clone(&tool);
        let collector_target = visited_paths.clone();
        let executed = {
            let invocation = async move {
                match subagent_dispatch {
                    Some(SubagentToolDispatch::SpawnSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            &invocation_scope,
                            &policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    Some(SubagentToolDispatch::SpawnCustomSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            &invocation_scope,
                            &policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    Some(SubagentToolDispatch::ResumeSubagent(bridge)) => bridge
                        .execute_for_runtime_presented_with_limits(
                            &invocation_scope,
                            &policy,
                            arguments,
                            execution_presentation,
                            resume_limits,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    None => {
                        let executed = execution_tool.execute_with_route(
                            &invocation_scope,
                            &policy,
                            arguments,
                            execution_presentation,
                            route_binding,
                        );
                        let output = if is_bound_read_file {
                            crate::DEFAULT_READ_CHARS
                                .scope(default_read_chars, executed)
                                .await
                        } else {
                            executed.await
                        };
                        output.map(ExecutionOutcome::Output)
                    }
                }
            };
            let invocation = async move {
                match collector_target {
                    Some(target) => {
                        let (output, paths) =
                            crate::tools::with_visited_collector(invocation).await;
                        if output.is_ok() {
                            *target.lock().unwrap_or_else(PoisonError::into_inner) = paths;
                        }
                        output
                    }
                    None => invocation.await,
                }
            };
            let approval_tracker = ApprovalWaitTracker::from_scope(&scope);
            let timed = executor_bgtask::with_approval_paused_timeout(
                approval_tracker.as_ref(),
                Duration::from_millis(default_timeout_ms),
                virtual_output::track(
                    Arc::clone(&virtual_dispatch),
                    virtual_output::track_detail_read(
                        detail_tracking,
                        capture.track(invocation),
                    ),
                ),
            );
            pin_mut!(timed);
            let cancelled = scope.cancellation().cancelled();
            pin_mut!(cancelled);
            loop {
                let race = {
                    let notified = preview_signal.notified();
                    pin_mut!(notified);
                    poll_fn(|cx| {
                        if cancelled.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(ExecutionRace::Cancelled);
                        }
                        if let Poll::Ready(outcome) = timed.as_mut().poll(cx) {
                            return Poll::Ready(ExecutionRace::Timed(outcome));
                        }
                        if notified.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(ExecutionRace::Preview);
                        }
                        Poll::Pending
                    })
                    .await
                };
                match race {
                    ExecutionRace::Preview => {
                        if !handed_off.load(Ordering::SeqCst) {
                            preview.publish_if_changed(&scope).await;
                        }
                    }
                    ExecutionRace::Cancelled => {
                        extra.discard();
                        preview.close();
                        break Err(CoreError::Cancelled);
                    }
                    ExecutionRace::Timed(Ok(result)) => {
                        extra.close();
                        preview.close();
                        break result;
                    }
                    ExecutionRace::Timed(Err(_elapsed)) => {
                        extra.discard();
                        preview.close();
                        break Err(CoreError::Timeout {
                            operation: format!("tool '{}'", tool_name),
                            timeout_ms: default_timeout_ms,
                        })
                    }
                }
            }
        };
        let abandoned = matches!(
            &executed,
            Err(CoreError::Cancelled | CoreError::Timeout { .. })
        );
        if !handed_off.load(Ordering::SeqCst) {
            if !abandoned {
                preview.publish_pending(&scope).await;
            }
            preview.publish_if_changed(&scope).await;
        }
        preview.finish();

        let mut hook_rewrote_after = before_hook_rewrote;
        let (result, status, feedback) = match executed {
            Ok(ExecutionOutcome::Output(output))
            | Ok(ExecutionOutcome::Subagent(SubagentToolOutcome::Output(output))) => {
                let virtual_result = virtual_dispatch.load(Ordering::Relaxed);
                let read_clipped = is_bound_read_file
                    && !virtual_result
                    && read_extra_clipped(presentation.accepted_extra().as_ref());
                let mut output = output;
                let mut staged_truncated = false;
                // TOOL-API-03: raw pre-budget classification on non-envelope tools (and trusted
                // virtual dispatch for envelope built-ins), never on disk-only lookalike JSON.
                let classify_raw = !(is_bound_fs || is_bound_edit) || virtual_result;
                let raw_is_error = classify_raw && tool.output_is_error(&output);
                let raw_truncated = classify_raw && tool.output_truncated(&output);
                if capture.enabled()
                    && !virtual_result
                    && !output.is_empty()
                    && crate::char_prefix(&output, max_output_chars).len() < output.len()
                {
                    let (bounded, truncated) = capture.stage_and_bound(output, max_output_chars);
                    output = bounded;
                    staged_truncated = truncated;
                }
                let mut result = ToolCallResult {
                    call_id: call_id.clone(),
                    name: tool_name.clone(),
                    output,
                    is_error: raw_is_error,
                    truncated: raw_truncated,
                    images: image_output.seal_and_take(),
                };
                if virtual_result && tool.preserve_output(&result.output) {
                    // Preserve valid outer envelope for envelope-aware settlement below.
                } else {
                    result = output::cap_result(result, max_output_chars);
                    result.truncated |= read_clipped | staged_truncated;
                }
                let authoritative_result = result.clone();
                let mut after = ToolResultHookPayload {
                    session_id: caller.session_id.clone(),
                    agent_id: caller.agent_id.clone(),
                    turn_id: caller.turn_id.clone(),
                    result,
                };
                let after_outcome = scope
                    .hooks()
                    .trigger(&hooks::TOOL_AFTER_EXECUTE, &scope, &mut after)
                    .await;
                // Compare before the post-hook cap so an expanded rewrite that is bounded back to
                // the original bytes still counts as an actual hook change.
                let after_rewritten = after.result != authoritative_result;
                hook_rewrote_after = after_rewritten;
                if after.result.output == authoritative_result.output {
                    after.result.truncated |= authoritative_result.truncated;
                }
                if after_rewritten {
                    after.result.images.clear();
                } else {
                    after.result.images = authoritative_result.images.clone();
                }
                if after_rewritten {
                    presentation.mark_hook_rewritten();
                }
                if let Err(error) = after_outcome {
                    hook_rewrote_after = true;
                    release_bgtask_wait_receipt(&scope, &wait_execution_id);
                    read_credit.discard();
                    capture.discard();
                    extra.discard();
                    let message = format!("tool.after_execute hook failed: {error}");
                    let (message, truncated) = output::truncate(message, max_output_chars);
                    trigger_tool_error(&scope, &caller, &call_id, &tool_name, &message).await;
                    let result = ToolCallResult {
                        call_id,
                        name: settlement_name.clone(),
                        output: message,
                        is_error: true,
                        truncated,
                        images: Vec::new(),
                    };
                    (
                        result,
                        ToolPresentationStatus::Failed,
                        ToolFeedback::Standard,
                    )
                } else {
                    if settle_wait_receipt_after_hooks(
                        &scope,
                        &wait_execution_id,
                        before_hook_rewrote || after_rewritten,
                    ) {
                        wait_receipt_guard.disarm();
                    }
                    // Re-apply the cap so a post-processing hook can never expand output.
                    let (mut result, virtual_replaced) = if virtual_result && tool.preserve_output(&authoritative_result.output) {
                        virtual_output::settle_result(&authoritative_result, &after.result, max_output_chars)
                    } else {
                        (output::cap_result(after.result, max_output_chars), false)
                    };
                    if !after_rewritten {
                        result.is_error |= raw_is_error;
                        result.truncated |= raw_truncated;
                    }
                    result.truncated |= read_clipped | staged_truncated;
                    result.call_id = call_id.clone();
                    result.name = settlement_name.clone();
                    let status = if result.is_error {
                        ToolPresentationStatus::Failed
                    } else {
                        ToolPresentationStatus::Succeeded
                    };
                    if virtual_result && tool.preserve_output(&authoritative_result.output) {
                        if virtual_replaced {
                            read_credit.discard();
                        } else {
                            read_credit.settle_virtual(&result.output);
                        }
                    } else if !after_rewritten && !result.is_error && !is_bound_edit {
                        read_credit.settle(&result.output, result.truncated);
                    } else {
                        read_credit.discard();
                    }
                    if before_hook_rewrote || after_rewritten || result.is_error || virtual_result {
                        capture.discard();
                    }
                    extra.finalize();
                    (result, status, ToolFeedback::Standard)
                }
            }
            Ok(ExecutionOutcome::Subagent(SubagentToolOutcome::ChildFailure {
                body,
                feedback,
                ..
            })) => {
                release_bgtask_wait_receipt(&scope, &wait_execution_id);
                read_credit.discard();
                capture.discard();
                extra.discard();
                let (message, truncated) = output::truncate(body, max_output_chars);
                trigger_tool_error(&scope, &caller, &call_id, &tool_name, &message).await;
                let result = ToolCallResult {
                    call_id,
                    name: settlement_name.clone(),
                    output: message,
                    is_error: true,
                    truncated,
                    images: Vec::new(),
                };
                (result, ToolPresentationStatus::Failed, feedback)
            }
            Err(error) => {
                release_bgtask_wait_receipt(&scope, &wait_execution_id);
                read_credit.discard();
                capture.discard();
                if matches!(&error, CoreError::Cancelled | CoreError::Timeout { .. }) {
                    extra.discard();
                    tokio::task::yield_now().await;
                    if let Some(outcome) = handoff_receipt
                        .as_ref()
                        .and_then(|receipt| receipt.outcome(&call_id))
                    {
                        let mut outcome = cap_handoff_outcome(outcome, max_output_chars);
                        outcome.call_id = call_id.clone();
                        outcome.name = settlement_name.clone();
                        if let Some(receipt) = handoff_receipt.as_ref() {
                            receipt.try_settle(outcome.clone());
                        }
                        let status = if outcome.is_error {
                            ToolPresentationStatus::Failed
                        } else {
                            ToolPresentationStatus::Succeeded
                        };
                        *meta.lock().unwrap_or_else(PoisonError::into_inner) = Some(ManagedMeta {
                            status,
                            feedback: ToolFeedback::Standard,
                            after_rewritten: true,
                        });
                        return outcome;
                    }
                }
                let status = match &error {
                    CoreError::Cancelled => ToolPresentationStatus::Cancelled,
                    _ => ToolPresentationStatus::Failed,
                };
                let (message, truncated) =
                    output::truncate(error.to_string(), max_output_chars);
                trigger_tool_error(&scope, &caller, &call_id, &tool_name, &message).await;
                let result = ToolCallResult {
                    call_id,
                    name: settlement_name.clone(),
                    output: message,
                    is_error: true,
                    truncated,
                    images: Vec::new(),
                };
                extra.finalize();
                (result, status, ToolFeedback::Standard)
            }
        };
        *meta.lock().unwrap_or_else(PoisonError::into_inner) = Some(ManagedMeta {
            status,
            feedback,
            after_rewritten: hook_rewrote_after,
        });
        if let Some(receipt) = handoff_receipt.as_ref() {
            receipt.try_settle(result.clone());
        }
        result
    }

    /// Post-final-output provider-confirmed detail selection (`TOOL-API-03`, `MCP-API-04`).
    ///
    /// Never rewrites `result`, never calls `NativeToolSelections::select`, and ignores
    /// `Ok(false)`/`Err`/absent authority without side effects on the settled read result.
    fn confirm_detail_read_if_eligible(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        result: &ToolCallResult,
        hook_rewritten: bool,
        receipt: Option<virtual_output::DetailReadReceipt>,
        expected_lineage: &[rcode_core::ScopeId],
    ) {
        let Some(receipt) = receipt else { return; };
        if hook_rewritten
            || result.is_error
            || !receipt.outer_success
            || !receipt.delivered_provider_excerpt_nonempty
            || scope.cancellation().is_cancelled()
            || scope.lineage().as_ref() != expected_lineage
        {
            return;
        }
        let request = &receipt.request;
        if request.intent != FileOperation::Read
            || !request.path.strip_prefix("tools/").is_some_and(|r| !r.is_empty())
        {
            return;
        }
        let (Ok(agent), Ok(turn)) = (
            events::require_agent_context(scope),
            events::require_turn_state(scope),
        ) else {
            return;
        };
        if agent.session_id != caller.session_id
            || turn.session_id != caller.session_id
            || request.agent.session_id != caller.session_id
            || request.turn.session_id != caller.session_id
            || request.agent.agent_id != agent.agent_id
            || request.turn.agent_id != turn.agent_id
        {
            return;
        }
        let Ok(Some(selections)) =
            scope.get_inherited::<NativeToolSelections>(&keys::NATIVE_TOOL_SELECTIONS)
        else {
            return;
        };
        if selections.session_id() != &caller.session_id {
            return;
        }
        let Some(authority) = scope.service::<dyn DeferredToolSelectionAuthority>() else {
            return;
        };
        // `request` was pinned with the exact `detail_max_chars` budget passed to provider read.
        let _ = authority.confirm_detail_read(scope, request, &receipt.version);
    }

    /// Rejects an explicit background request when the background facility is disabled.
    async fn reject_disabled_background(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        started: Instant,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        self.reject_pre_capture(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            format!(
                "background task execution is unavailable for tool '{}': background task execution is disabled",
                tool_name
            ),
            started,
            ToolPresentationStatus::Failed,
        )
        .await
    }

    /// Publishes the generic running start snapshot and rejects a disabled background request.
    async fn reject_disabled_background_with_start(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        started: Instant,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        publish_presentation_start(scope, presentation).await;
        self.reject_disabled_background(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            started,
        )
        .await
    }

    /// Publishes the generic running start snapshot and then applies the pre-capture rejection
    /// path used by early resolution, allowlist, epoch, bridge, and argument failures.
    async fn reject_pre_capture_with_start(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        message: String,
        started: Instant,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        publish_presentation_start(scope, presentation).await;
        self.reject_pre_capture(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            message,
            started,
            ToolPresentationStatus::Failed,
        )
        .await
    }

    /// Rejects a failure before the call's `WorkspacePolicy` has been captured.
    ///
    /// Pre-capture failures retain the live inherited-policy lookup so their historical
    /// behavior is unchanged.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-04
    async fn reject_pre_capture(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        message: String,
        started: Instant,
        status: ToolPresentationStatus,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        let max_output_chars = scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .ok()
            .flatten()
            .map(|policy| policy.max_output_chars);
        self.reject_with_cap(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            message,
            started,
            max_output_chars,
            ToolFeedback::Standard,
            status,
        )
        .await
    }

    /// Rejects a failure after the call captured its admitted `WorkspacePolicy`.
    ///
    /// The captured `max_output_chars` is used even if the root policy is reloaded while the
    /// call is in flight.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-04, TOOL-ACC-05
    async fn reject_post_capture(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        message: String,
        started: Instant,
        max_output_chars: usize,
        status: ToolPresentationStatus,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        self.reject_with_cap(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            message,
            started,
            Some(max_output_chars),
            ToolFeedback::Standard,
            status,
        )
        .await
    }
    async fn reject_post_capture_with_feedback(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        message: String,
        started: Instant,
        max_output_chars: usize,
        feedback: ToolFeedback,
        status: ToolPresentationStatus,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        self.reject_with_cap(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            message,
            started,
            Some(max_output_chars),
            feedback,
            status,
        )
        .await
    }

    /// Shared error result, on-error hook, and completion-event path for both rejection phases.
    ///
    /// Spec: TOOL-API-04, TOOL-ACC-04
    async fn reject_with_cap(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        call_id: &str,
        tool_name: &str,
        message: String,
        started: Instant,
        max_output_chars: Option<usize>,
        feedback: ToolFeedback,
        status: ToolPresentationStatus,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        release_bgtask_wait_receipt(scope, &presentation.snapshot().execution_id);
        // TOOL-API-04 / TOOL-ACC-04: error results are tool output too. Apply the effective
        // output cap and report truncation accurately instead of letting an error bypass it.
        let (message, truncated) = match max_output_chars {
            Some(max_output_chars) => output::truncate(message, max_output_chars),
            None => (message, false),
        };
        trigger_tool_error(scope, caller, call_id, tool_name, &message)
            .await;
        let snapshot = presentation.snapshot();
        let result = ToolCallResult {
            call_id: snapshot.call_id,
            name: snapshot.name,
            output: message,
            is_error: true,
            truncated,
            images: Vec::new(),
        };
        self.publish_completed(
            scope,
            caller,
            presentation,
            result.clone(),
            status,
            started,
            feedback,
        )
        .await;
        (result, status)
    }

    async fn publish_completed(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        result: ToolCallResult,
        status: ToolPresentationStatus,
        started: Instant,
        feedback: ToolFeedback,
    ) {
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let confirmed_reference_failure = status == ToolPresentationStatus::Failed
            && result.is_error
            && feedback == ToolFeedback::Standard;
        let completed_event = ToolCallCompletedEvent {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            result,
            duration_ms,
            feedback,
        };
        let mut presentation_snapshot = events::capture_presentation_snapshot(presentation);
        presentation_snapshot.preview = None;
        let sanitized: ToolCallCompletedEvent;
        let capture_event = match presentation_snapshot.mode {
            ToolPresentationMode::Reference if !confirmed_reference_failure => {
                sanitized = ToolCallCompletedEvent {
                    session_id: completed_event.session_id.clone(),
                    agent_id: completed_event.agent_id.clone(),
                    turn_id: completed_event.turn_id.clone(),
                    result: ToolCallResult {
                        call_id: completed_event.result.call_id.clone(),
                        name: completed_event.result.name.clone(),
                        output: String::new(),
                        is_error: completed_event.result.is_error,
                        truncated: completed_event.result.truncated,
                        images: Vec::new(),
                    },
                    duration_ms: completed_event.duration_ms,
                    feedback: completed_event.feedback,
                };
                &sanitized
            }
            _ => &completed_event,
        };
        events::record_child_display(
            scope,
            ChildDisplayEvent::ToolCompleted {
                event: capture_event,
                presentation: Some(&presentation_snapshot),
            },
        );
        self.publish(scope, &topics::TOOL_CALL_COMPLETED, completed_event)
            .await;
    }

    async fn publish<T: Send + Sync + 'static>(
        &self,
        scope: &Scope,
        topic: &EventTopic<T>,
        payload: T,
    ) {
        if let Err(error) = scope
            .event_bus()
            .publish(topic, scope, events::EVENT_SOURCE, None, payload)
            .await
        {
            tracing::warn!(
                topic = topic.name(),
                error = %error.diagnostic(),
                "failed to publish tool runtime event"
            );
        }
    }
}

/// Best-effort post-success visited-path publication on the caller's Session-lineage scope.
///
/// Never probes the filesystem and never alters results or subsequent events (`TOOL-API-03`).
async fn publish_file_visited(
    scope: &Scope,
    caller: &CallerContext,
    call_id: &str,
    result: &ToolCallResult,
    paths: &[PathBuf],
) {
    if result.is_error || paths.is_empty() {
        return;
    }
    let lineage = scope.lineage();
    let Some(root_id) = lineage.first().copied() else {
        return;
    };
    if lineage.len() < 2 {
        return;
    }
    let Some(controller) = scope.service::<dyn SessionController>() else {
        return;
    };
    let live = controller
        .read_live_session_status(&caller.session_id, false)
        .await;
    match live {
        Ok(Some(status)) if status.scope_id != root_id && lineage.contains(&status.scope_id) => {}
        _ => return,
    }

    let mut seen: Vec<PathBuf> = Vec::with_capacity(paths.len());
    for path in paths {
        if !path.is_absolute() || seen.contains(path) {
            continue;
        }
        seen.push(path.clone());
        let event = ToolFileVisitedEvent {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            call_id: call_id.to_string(),
            path: path.clone(),
        };
        if let Err(error) = scope
            .event_bus()
            .publish(&topics::TOOL_FILE_VISITED, scope, events::EVENT_SOURCE, None, event)
            .await
        {
            tracing::warn!(
                topic = topics::TOOL_FILE_VISITED.name(),
                error = %error.diagnostic(),
                "failed to publish tool runtime event"
            );
        }
    }
}

async fn trigger_tool_error(
    scope: &Scope,
    caller: &CallerContext,
    call_id: &str,
    tool_name: &str,
    message: &str,
) {
    let mut payload = ToolErrorHookPayload {
        session_id: caller.session_id.clone(),
        agent_id: caller.agent_id.clone(),
        turn_id: caller.turn_id.clone(),
        call_id: call_id.to_string(),
        tool_name: tool_name.to_string(),
        error: message.to_string(),
    };
    if let Err(error) = scope
        .hooks()
        .trigger(&hooks::TOOL_ON_ERROR, scope, &mut payload)
        .await
    {
        tracing::warn!(
            call_id,
            error = %error.diagnostic(),
            "tool.on_error hook chain failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{cap_handoff_outcome, resolve_presentation_title};
    use rcode_protocol::ToolCallResult;

    #[test]
    fn recovered_handoff_outcome_is_capped_once_preserving_raw_error() {
        let raw_json_error = format!("{{\"is_error\":true,\"content\":\"{}\"}}", "é".repeat(500));
        let settled = ToolCallResult {
            call_id: "c1".to_string(),
            name: "mcp".to_string(),
            output: raw_json_error,
            is_error: true,
            truncated: false,
            images: Vec::new(),
        };
        let capped = cap_handoff_outcome(settled, 128);
        assert!(capped.is_error);
        assert!(capped.truncated);
        assert_eq!(capped.output.chars().count(), 128);

        // Applying the ceiling again (receipt already bounded by MCP) never double-clips.
        let twice = cap_handoff_outcome(capped.clone(), 128);
        assert_eq!(twice, capped);
        assert!(twice.truncated);
    }

    #[test]
    fn presentation_title_separates_target_and_drops_equivalent_description() {
        assert_eq!(
            resolve_presentation_title(
                Some("Read parser".to_string()),
                Some("inspect the parser"),
                Some("src/parser.rs")
            ),
            Some("Read parser".to_string())
        );
        assert_eq!(
            resolve_presentation_title(
                None,
                Some("inspect the parser"),
                Some("src/parser.rs")
            ),
            Some("inspect the parser".to_string())
        );
        assert_eq!(
            resolve_presentation_title(
                Some("   ".to_string()),
                Some("src/parser.rs"),
                Some("src/parser.rs")
            ),
            None
        );
        assert_eq!(
            resolve_presentation_title(None, Some(" src/parser.rs "), Some("src/parser.rs")),
            None
        );
        assert_eq!(
            resolve_presentation_title(None, Some("inspect the parser"), None),
            Some("inspect the parser".to_string())
        );
        assert_eq!(resolve_presentation_title(None, None, None), None);
        assert_eq!(
            resolve_presentation_title(Some(String::new()), None, Some("src/parser.rs")),
            None
        );
    }
}
