//! `dyn ToolExecutor` implementation: validation, hooks, policy checks, bounded concurrency, and
//! ordered results under the caller's own `&Scope`.
//!
//! Spec: TOOL-API-03, TOOL-ACC-01, TOOL-ACC-02, TOOL-ACC-05, TOOL-ACC-09, TOOL-EXC-04,
//! CTR-DEC-07

use crate::events::{self, Identity};
use crate::output;
use crate::policy;
use crate::tools::{
    ResumeSubagentTool, SpawnCustomSubagentTool, SpawnSubagentTool, CALL_ID_ARGUMENT,
};
use futures_util::future::{self, Either};
use futures_util::stream::{self, StreamExt};
use futures_util::pin_mut;
use rcode_core::{CoreError, CoreResult, EventTopic, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, topics, AgentId, ChildDisplayEvent, SessionId, Tool, ToolBatchCompletedEvent,
    ToolBatchRequestedEvent, ToolCallCompletedEvent, ToolCallRequest, ToolCallResult,
    ToolCallStartedEvent, ToolErrorHookPayload, ToolExecuteHookPayload, ToolExecutor,
    ToolFeedback, ToolPresentation, ToolPresentationHandle, ToolPresentationMode,
    ToolPresentationOwner, ToolPresentationStatus, ToolRegistry, ToolResultHookPayload, TurnId,
};
use serde_json::Value;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

static NEXT_STANDALONE_EXECUTION_ID: AtomicU64 = AtomicU64::new(1);

fn next_standalone_execution_id() -> String {
    let sequence = NEXT_STANDALONE_EXECUTION_ID.fetch_add(1, Ordering::Relaxed);
    format!("standalone-tool-{sequence}")
}

async fn publish_presentation_start(scope: &Scope, presentation: &ToolPresentationHandle) {
    events::publish_presentation(
        scope,
        &topics::TOOL_PRESENTATION_STARTED,
        presentation.snapshot(),
    )
    .await;
}

/// Immutable identity and effective tool allowlist captured once per batch.
struct CallerContext {
    session_id: SessionId,
    agent_id: AgentId,
    turn_id: TurnId,
    allowed_tools: Option<Vec<String>>,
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
        let allowed_tools = agent.allowed_tools;
        Ok(Self {
            session_id: identity.session_id,
            agent_id: identity.agent_id,
            turn_id: identity.turn_id,
            allowed_tools,
            is_root,
        })
    }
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

    fn dispatch_for(&self, tool: &Arc<dyn Tool>) -> Option<SubagentToolDispatch> {
        let bindings = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((bound_tool, implementation)) = &bindings.spawn_subagent {
            if Arc::ptr_eq(tool, bound_tool) {
                return Some(SubagentToolDispatch::SpawnSubagent(Arc::clone(
                    implementation,
                )));
            }
        }
        if let Some((bound_tool, implementation)) = &bindings.spawn_custom_subagent {
            if Arc::ptr_eq(tool, bound_tool) {
                return Some(SubagentToolDispatch::SpawnCustomSubagent(Arc::clone(
                    implementation,
                )));
            }
        }
        if let Some((bound_tool, implementation)) = &bindings.resume_subagent {
            if Arc::ptr_eq(tool, bound_tool) {
                return Some(SubagentToolDispatch::ResumeSubagent(Arc::clone(
                    implementation,
                )));
            }
        }
        None
    }
}

/// Executes tool batches directly under the caller's scope while preserving narrowed policy,
/// per-agent allowlists, turn cancellation, and subagent ancestry.
///
/// Spec: TOOL-API-03, TOOL-EXC-04
pub(crate) struct ToolRuntimeExecutor {
    registry: Arc<ToolRegistry>,
    command_tool: Arc<dyn Tool>,
    subagent_tools: Arc<SubagentToolBindings>,
    max_parallel_calls: Arc<AtomicUsize>,
}

impl ToolRuntimeExecutor {
    pub(crate) fn new(
        registry: Arc<ToolRegistry>,
        command_tool: Arc<dyn Tool>,
        subagent_tools: Arc<SubagentToolBindings>,
        max_parallel_calls: Arc<AtomicUsize>,
    ) -> Self {
        Self { registry, command_tool, subagent_tools, max_parallel_calls }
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
        let caller = CallerContext::from_scope(scope)?;
        validate_presented_batch(&caller, &calls, &presentations)?;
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
            .map(|((call, presentation), owner)| (call, presentation, owner))
            .collect::<Vec<_>>();
        let ordered = stream::iter(pairs.into_iter().enumerate().map(
            |(index, (call, presentation, owner))| {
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

    async fn execute_call_with_presentation(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        call: ToolCallRequest,
        presentation: ToolPresentationHandle,
        owner: Option<ToolPresentationOwner>,
    ) -> ToolCallResult {
        let (result, status) = self
            .execute_call(scope, caller, call, presentation)
            .await;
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
    ) -> (ToolCallResult, ToolPresentationStatus) {
        let started = Instant::now();

        let registry = scope
            .service::<ToolRegistry>()
            .unwrap_or_else(|| Arc::clone(&self.registry));
        let resolved = registry.get_with_definition(&call.name);
        let Some((tool, definition)) = resolved else {
            publish_presentation_start(scope, &presentation).await;
            return self
                .reject_pre_capture(
                    scope,
                    caller,
                    &presentation,
                    &call.id,
                    &call.name,
                    format!("unknown tool '{}'", call.name),
                    started,
                    ToolPresentationStatus::Failed,
                )
                .await;
        };
        let ToolCallRequest { id, name, arguments } = call;
        // A child scope may shadow the registry service with a foreign tool under the reserved
        // name; name equality alone must never grant it the built-in's internal context.
        let is_bound_command = Arc::ptr_eq(&tool, &self.command_tool);

        if let Some(allowed) = caller.allowed_tools.as_ref() {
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

        let call = ToolCallRequest { id, name, arguments };
        // Custom display hints are consulted only after authorization and argument normalization;
        // rejected calls keep the generic collapsible start snapshot.
        presentation.configure(tool.presentation(&call));
        publish_presentation_start(scope, &presentation).await;

        let mut before = ToolExecuteHookPayload {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            call,
            short_circuit_result: None,
        };
        match scope
            .hooks()
            .trigger(&hooks::TOOL_BEFORE_EXECUTE, scope, &mut before)
            .await
        {
            Ok(HookOutcome::Continue) => {}
            Ok(HookOutcome::ShortCircuit) => {
                let result = before.short_circuit_result.take().unwrap_or_else(|| {
                    ToolCallResult {
                        call_id: before.call.id.clone(),
                        name: before.call.name.clone(),
                        output: format!(
                            "tool '{}' was denied by the tool.before_execute hook",
                            before.call.name
                        ),
                        is_error: true,
                        truncated: false,
                    }
                });
                let status = if result.is_error {
                    ToolPresentationStatus::Failed
                } else {
                    ToolPresentationStatus::Succeeded
                };
                self.publish_completed(
                    scope,
                    caller,
                    &presentation,
                    result.clone(),
                    started,
                    ToolFeedback::Standard,
                )
                .await;
                return (result, status);
            }
            Err(error) => {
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
        let ToolCallRequest { id, name, arguments } = before.call;
        let arguments = if scope.hooks().has_handlers(&hooks::TOOL_BEFORE_EXECUTE) {
            match definition.normalize_arguments(arguments) {
                Ok(arguments) => arguments,
                Err(reason) => {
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
            arguments
        };
        let call = ToolCallRequest { id, name, arguments };

        let started_event = ToolCallStartedEvent {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            call: call.clone(),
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
                            workspace_policy.max_output_bytes,
                            ToolPresentationStatus::Failed,
                        )
                        .await;
                }
            }
        }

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
                    workspace_policy.max_output_bytes,
                    ToolPresentationStatus::Failed,
                )
                .await;
        }

        let subagent_dispatch = self.subagent_tools.dispatch_for(&tool);
        let mut arguments = call.arguments;
        // Internal context for the resolved bound streaming built-in: keying on the resolved
        // tool identity (not the mutable post-hook name) keeps the per-call call id available
        // when a compliant before-execute hook renames the call. The key is still inserted only
        // after observable events/hooks and before dispatch; the command strips it before
        // argument parsing.
        if is_bound_command {
            arguments.insert(
                CALL_ID_ARGUMENT.to_string(),
                Value::String(call.id.clone()),
            );
        }

        let policy = &workspace_policy;
        let execution_presentation = presentation.clone();
        let executed = {
            let invocation = async move {
                match subagent_dispatch {
                    Some(SubagentToolDispatch::SpawnSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            scope,
                            policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    Some(SubagentToolDispatch::SpawnCustomSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            scope,
                            policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    Some(SubagentToolDispatch::ResumeSubagent(bridge)) => bridge
                        .execute_for_runtime_presented(
                            scope,
                            policy,
                            arguments,
                            execution_presentation,
                        )
                        .await
                        .map(ExecutionOutcome::Subagent),
                    None => tool
                        .execute_presented(scope, policy, arguments, execution_presentation)
                        .await
                        .map(ExecutionOutcome::Output),
                }
            };
            let timed = tokio::time::timeout(
                Duration::from_millis(workspace_policy.default_timeout_ms),
                invocation,
            );
            pin_mut!(timed);
            let cancelled = scope.cancellation().cancelled();
            pin_mut!(cancelled);
            match future::select(cancelled, timed).await {
                Either::Left(_) => Err(CoreError::Cancelled),
                Either::Right((Ok(result), _)) => result,
                Either::Right((Err(_elapsed), _)) => Err(CoreError::Timeout {
                    operation: format!("tool '{}'", call.name),
                    timeout_ms: workspace_policy.default_timeout_ms,
                }),
            }
        };

        let output = match executed {
            Ok(ExecutionOutcome::Output(output))
            | Ok(ExecutionOutcome::Subagent(SubagentToolOutcome::Output(output))) => output,
            Ok(ExecutionOutcome::Subagent(SubagentToolOutcome::ChildFailure {
                body,
                feedback,
                ..
            })) => {
                return self
                    .reject_post_capture_with_feedback(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        body,
                        started,
                        workspace_policy.max_output_bytes,
                        feedback,
                        ToolPresentationStatus::Failed,
                    )
                    .await;
            }
            Err(error) => {
                let status = match &error {
                    CoreError::Cancelled => ToolPresentationStatus::Cancelled,
                    _ => ToolPresentationStatus::Failed,
                };
                return self
                    .reject_post_capture(
                        scope,
                        caller,
                        &presentation,
                        &call.id,
                        &call.name,
                        error.to_string(),
                        started,
                        workspace_policy.max_output_bytes,
                        status,
                    )
                    .await;
            }
        };

        let result = output::cap_result(
            ToolCallResult {
                call_id: call.id,
                name: call.name,
                output,
                is_error: false,
                truncated: false,
            },
            workspace_policy.max_output_bytes,
        );

        let mut after = ToolResultHookPayload {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            result,
        };
        if let Err(error) = scope
            .hooks()
            .trigger(&hooks::TOOL_AFTER_EXECUTE, scope, &mut after)
            .await
        {
            return self
                .reject_post_capture(
                    scope,
                    caller,
                    &presentation,
                    &after.result.call_id,
                    &after.result.name,
                    format!("tool.after_execute hook failed: {error}"),
                    started,
                    workspace_policy.max_output_bytes,
                    ToolPresentationStatus::Failed,
                )
                .await;
        }

        // Re-apply the cap so a post-processing hook can never expand output past policy.
        let result = output::cap_result(after.result, workspace_policy.max_output_bytes);
        let status = if result.is_error {
            ToolPresentationStatus::Failed
        } else {
            ToolPresentationStatus::Succeeded
        };
        self.publish_completed(
            scope,
            caller,
            &presentation,
            result.clone(),
            started,
            ToolFeedback::Standard,
        )
            .await;
        (result, status)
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
        let max_output_bytes = scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .ok()
            .flatten()
            .map(|policy| policy.max_output_bytes);
        self.reject_with_cap(
            scope,
            caller,
            presentation,
            call_id,
            tool_name,
            message,
            started,
            max_output_bytes,
            ToolFeedback::Standard,
            status,
        )
        .await
    }

    /// Rejects a failure after the call captured its admitted `WorkspacePolicy`.
    ///
    /// The captured `max_output_bytes` is used even if the root policy is reloaded while the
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
        max_output_bytes: usize,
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
            Some(max_output_bytes),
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
        max_output_bytes: usize,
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
            Some(max_output_bytes),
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
        max_output_bytes: Option<usize>,
        feedback: ToolFeedback,
        status: ToolPresentationStatus,
    ) -> (ToolCallResult, ToolPresentationStatus) {
        // TOOL-API-04 / TOOL-ACC-04: error results are tool output too. Apply the effective
        // output cap and report truncation accurately instead of letting an error bypass it.
        let (message, truncated) = match max_output_bytes {
            Some(max_output_bytes) => output::truncate(message, max_output_bytes),
            None => (message, false),
        };
        self.trigger_error(scope, caller, call_id, tool_name, &message)
            .await;
        let result = ToolCallResult {
            call_id: call_id.to_string(),
            name: tool_name.to_string(),
            output: message,
            is_error: true,
            truncated,
        };
        self.publish_completed(scope, caller, presentation, result.clone(), started, feedback)
            .await;
        (result, status)
    }

    async fn trigger_error(
        &self,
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
            tracing::warn!(call_id, %error, "tool.on_error hook chain failed");
        }
    }

    async fn publish_completed(
        &self,
        scope: &Scope,
        caller: &CallerContext,
        presentation: &ToolPresentationHandle,
        result: ToolCallResult,
        started: Instant,
        feedback: ToolFeedback,
    ) {
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let completed_event = ToolCallCompletedEvent {
            session_id: caller.session_id.clone(),
            agent_id: caller.agent_id.clone(),
            turn_id: caller.turn_id.clone(),
            result,
            duration_ms,
            feedback,
        };
        let presentation_snapshot = events::capture_presentation_snapshot(presentation);
        let sanitized: ToolCallCompletedEvent;
        let capture_event = match presentation_snapshot.mode {
            ToolPresentationMode::Reference => {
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
            tracing::warn!(topic = topic.name(), %error, "failed to publish tool runtime event");
        }
    }
}
