//! Hierarchical, tree-supervised `dyn SubagentSpawner` implementation.
//!
//! Each subagent forks an `AgentContext Scope` from its caller, gets its own bounded mailbox, a
//! depth/concurrency-checked slot, a monotonically narrowed tool allowlist, and a workspace policy
//! derived from the trusted parent through `WorkspacePolicy::narrow` (never widened).
//!
//! Spec: AGT-API-05, AGT-ACC-03, AGT-EXC-05, AGT-DEC-03, PROTO-API-06

use crate::execution_metrics::{ExecutionMetrics, EXECUTION_METRICS};
use crate::lease::SESSION_LEASE;
use crate::prompt_cache::PromptCacheExecution;
use crate::recovery::{self, ChildLaunchParams, LoadedChildRecovery};
use crate::runtime::{RuntimeCore, RuntimeServiceBinding};
use crate::settlement::{
    current_batch_call_ids, install_execution_state, SettlementRegistry,
};
use crate::turn::{apply_settlement_failure, continuation_error, TurnOperationContext, TurnOutcome};
use crate::util::{lock_or_recover, now_ms};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::hooks;
use rcode_protocol::keys;
use rcode_protocol::topics;
use rcode_protocol::{
    validate_tool_history, ActivityStatus, AgentContextState, AgentId, AgentLaunchKind,
    AgentMailbox, AgentRetryBlockReason, ChildConversation, ChildDisplayEvent, ContextMode,
    DialogMessage, ModelSpec,
    OperationId, OperationMessage, OperationSource, SessionId, SessionModelConfig,
    SubagentCompletedEvent, SubagentResult, SubagentResultHookPayload, SubagentRoleInfo,
    SubagentResume, SubagentSpawnHookPayload, SubagentSpawner, SubagentSpec, ToolFeedback,
    ToolPresentationHandle, ToolPresentationHints, ToolPresentationStatus, ToolRegistry,
    TurnCompletionStatus, TurnId, TurnMetricsRecord, TurnMetricsView, TurnState, WorkspacePolicy,
};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// Typed, model-facing reasons an explicit child resume is rejected before dispatch.
///
/// Spec: AGT-API-05, TOOL-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
enum ResumeRejection {
    LookupMiss {
        requested: AgentId,
        session_id: SessionId,
    },
    Busy {
        requested: AgentId,
    },
    CompletedRequiresTask {
        requested: AgentId,
    },
    UnsafeRetry {
        requested: AgentId,
        reason: AgentRetryBlockReason,
    },
}

fn child_retry_guidance(reason: AgentRetryBlockReason) -> &'static str {
    match reason {
        AgentRetryBlockReason::Completed => {
            "completed; supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::MaxIterationsReached => {
            "max iterations reached; no automatic replay; supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::BudgetExhausted => {
            "retry budget exhausted; no automatic replay; supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::UnknownOutcome => {
            "unknown outcome; no automatic replay; review the result, then supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::DescendantUncertainty => {
            "descendant uncertainty; no automatic replay; review the result, then supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::UnsafePhase => {
            "unsafe phase; no automatic replay; supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::UnverifiedFreshness => {
            "unverified freshness; no automatic replay; supply a new nonempty 'task' to continue."
        }
        AgentRetryBlockReason::Mismatch => {
            "history mismatch; no automatic replay; supply a new nonempty 'task' to continue."
        }
    }
}

impl ResumeRejection {
    fn for_retry_barrier(requested: AgentId, reason: AgentRetryBlockReason) -> Self {
        match reason {
            AgentRetryBlockReason::Completed => Self::CompletedRequiresTask { requested },
            reason => Self::UnsafeRetry { requested, reason },
        }
    }

    fn message(&self) -> String {
        match self {
            Self::LookupMiss {
                requested,
                session_id,
            } => format!(
                "resume_subagent: no child '{}' in current session '{}'. Copy the exact full ID from spawn_subagent output and retry with task; do not guess another.",
                requested.0, session_id.0
            ),
            Self::Busy { requested } => format!(
                "resume_subagent: child '{}' is already executing; wait for it to finish before resuming.",
                requested.0
            ),
            Self::CompletedRequiresTask { requested } => format!(
                "resume_subagent: child '{}' completed; supply a new nonempty 'task' to continue.",
                requested.0
            ),
            Self::UnsafeRetry { requested, reason } => format!(
                "resume_subagent: child '{}' cannot retry without input: {}",
                requested.0,
                child_retry_guidance(*reason)
            ),
        }
    }

    fn into_error(self) -> CoreError {
        CoreError::Config(self.message())
    }
}

#[async_trait]
impl SubagentSpawner for RuntimeServiceBinding {
    fn failure_feedback(&self) -> ToolFeedback {
        ToolFeedback::Delegated
    }

    /// Lists configured roles only after startup validation has frozen configuration metadata.
    fn available_roles(&self) -> Vec<SubagentRoleInfo> {
        let Ok(runtime) = self.upgrade_for_roles() else {
            return Vec::new();
        };
        runtime.available_roles()
    }

    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .spawn_subagent(
                parent_scope,
                captured_policy,
                spec,
                AgentLaunchKind::Direct,
            )
            .await
    }

    async fn run_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .spawn_subagent_presented(
                parent_scope,
                captured_policy,
                spec,
                presentation,
                AgentLaunchKind::Direct,
            )
            .await
    }

    async fn run_builtin_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .spawn_subagent(
                parent_scope,
                captured_policy,
                spec,
                AgentLaunchKind::Builtin,
            )
            .await
    }

    async fn run_builtin_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .spawn_subagent_presented(
                parent_scope,
                captured_policy,
                spec,
                presentation,
                AgentLaunchKind::Builtin,
            )
            .await
    }

    async fn run_custom_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .spawn_subagent(
                parent_scope,
                captured_policy,
                spec,
                AgentLaunchKind::Custom,
            )
            .await
    }

    async fn run_custom_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .spawn_subagent_presented(
                parent_scope,
                captured_policy,
                spec,
                presentation,
                AgentLaunchKind::Custom,
            )
            .await
    }

    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>> {
        let runtime = self.upgrade_runtime()?;
        let runs = specs.into_iter().map(|spec| {
            runtime.spawn_subagent(
                parent_scope,
                captured_policy,
                spec,
                AgentLaunchKind::Direct,
            )
        });
        let results = futures_util::future::join_all(runs).await;
        let mut collected = Vec::with_capacity(results.len());
        for result in results {
            collected.push(result?);
        }
        Ok(collected)
    }

    async fn resume_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .resume_subagent(parent_scope, captured_policy, resume, None)
            .await
    }

    async fn resume_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.upgrade_runtime()?;
        runtime
            .resume_subagent(parent_scope, captured_policy, resume, Some(presentation))
            .await
    }
}

impl RuntimeCore {
    fn available_roles(&self) -> Vec<SubagentRoleInfo> {
        if self.is_shutting_down() || !self.root.config_store().is_startup_frozen() {
            return Vec::new();
        }
        let snapshot = self.root.config();
        let config = match self.read_config_snapshot(&snapshot) {
            Ok(config) => config,
            Err(error) => {
                tracing::error!(%error, "failed to read startup-validated agent runtime config for available roles");
                return Vec::new();
            }
        };
        if config.subagent_roles.is_empty() {
            return vec![SubagentRoleInfo {
                name: "task".to_string(),
                description: "General-purpose subagent matching the main agent's model and settings"
                    .to_string(),
            }];
        }
        config
            .subagent_roles
            .into_iter()
            .map(|(name, role)| SubagentRoleInfo {
                name,
                description: role.description,
            })
            .collect()
    }
}

impl RuntimeCore {
    /// Binds a tool-supplied launch handle to the currently active registered invocation.
    ///
    /// The handle must share identity with a live registered handle, belong to the active tool
    /// batch, and exactly match the calling scope's session, agent, turn, rootness, and inherited
    /// launcher linkage. This rejects forged or foreign handles before any child side effects.
    fn validate_presented_launch(
        &self,
        parent_scope: &Scope,
        parent: &AgentContextState,
        session: &crate::runtime::SessionHandle,
        candidate: ToolPresentationHandle,
    ) -> CoreResult<ToolPresentationHandle> {
        let turn_state = parent_scope
            .get_inherited(&keys::TURN_STATE)?
            .ok_or_else(|| {
                CoreError::Config(
                    "presented subagent launch requires the active turn state".to_string(),
                )
            })?;
        let active = session
            .tool_presentations
            .active_handle(&candidate)
            .ok_or_else(|| {
                CoreError::Config(
                    "presented subagent launch handle is not an active invocation".to_string(),
                )
            })?;
        let snapshot = active.snapshot();
        let expected_parent = crate::tool_presentation::parent_tool_execution_id(parent_scope)?;
        if snapshot.status != ToolPresentationStatus::Running
            || snapshot.execution_id.is_empty()
            || snapshot.session_id != session.session_id
            || snapshot.session_id != parent.session_id
            || snapshot.session_id != turn_state.session_id
            || snapshot.agent_id != parent.agent_id
            || snapshot.agent_id != turn_state.agent_id
            || snapshot.turn_id != turn_state.turn_id
            || snapshot.is_root != (parent.depth == 0)
            || snapshot.parent_execution_id != expected_parent
        {
            return Err(CoreError::Config(
                "presented subagent launch handle does not match the active invocation identity"
                    .to_string(),
            ));
        }
        let call_ids = current_batch_call_ids(parent_scope, &parent.agent_id).ok_or_else(|| {
            CoreError::Config(
                "presented subagent launch requires an active tool batch".to_string(),
            )
        })?;
        if !call_ids.iter().any(|call_id| call_id == &snapshot.call_id) {
            return Err(CoreError::Config(
                "presented subagent launch handle does not belong to the active tool batch"
                    .to_string(),
            ));
        }
        Ok(active)
    }

    async fn spawn_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        launch_kind: AgentLaunchKind,
    ) -> CoreResult<SubagentResult> {
        self.spawn_subagent_with_presentation(
            parent_scope,
            captured_policy,
            spec,
            None,
            launch_kind,
        )
        .await
    }

    async fn spawn_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: ToolPresentationHandle,
        launch_kind: AgentLaunchKind,
    ) -> CoreResult<SubagentResult> {
        self.spawn_subagent_with_presentation(
            parent_scope,
            captured_policy,
            spec,
            Some(presentation),
            launch_kind,
        )
        .await
    }

    async fn spawn_subagent_with_presentation(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: Option<ToolPresentationHandle>,
        launch_kind: AgentLaunchKind,
    ) -> CoreResult<SubagentResult> {
        let _admission = self.admit_subagent_work()?;
        if matches!(launch_kind, AgentLaunchKind::Root) {
            return Err(CoreError::Config(
                "subagent launch kind must be builtin, custom, or direct".to_string(),
            ));
        }

        let parent = parent_scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent spawn requires an inherited agent context scope".to_string(),
                )
            })?;
        let operation_context = parent_scope.service::<TurnOperationContext>();
        let (operation_id, source) = operation_context
            .map(|context| (context.operation_id.clone(), context.source))
            .unwrap_or((None, OperationSource::Internal));
        let session = {
            let sessions = lock_or_recover(&self.sessions);
            sessions.get(&parent.session_id).cloned().ok_or_else(|| {
                CoreError::Config(format!(
                    "subagent spawn rejected: session '{}' is not active",
                    parent.session_id.0
                ))
            })?
        };
        let presentation = match presentation {
            Some(candidate) => Some(self.validate_presented_launch(
                parent_scope,
                &parent,
                &session,
                candidate,
            )?),
            None => None,
        };
        let parent_tool_execution_id = presentation
            .as_ref()
            .map(|handle| handle.snapshot().execution_id)
            .filter(|execution_id| !execution_id.is_empty());
        let config = self.read_config_snapshot(&parent_scope.config())?;
        // Nested work never acquires its own lease: it must run under the spawning turn's handle
        // (`AGT-API-07`, `PROTO-INV-04`).
        let lease = parent_scope
            .get_inherited(&SESSION_LEASE)?
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent spawn requires an active turn session lease".to_string(),
                )
            })?;

        let child_depth = parent.depth.checked_add(1).ok_or(CoreError::LimitExceeded {
            resource: "subagent_depth".to_string(),
            limit: config.max_subagent_depth as usize,
        })?;
        if child_depth > config.max_subagent_depth {
            return Err(CoreError::LimitExceeded {
                resource: "subagent_depth".to_string(),
                limit: config.max_subagent_depth as usize,
            });
        }

        let child_agent_id = AgentId::new(format!("agent-{}", Uuid::new_v4()));
        let claim = ChildExecutionClaim::acquire(&session, child_agent_id.clone())?;
        // Persist the trusted launch kind before any hook can observe or mutate the request.
        recovery::reserve_child_launch(
            &lease,
            &parent.session_id,
            &child_agent_id,
            &parent.agent_id,
            child_depth,
            spec.context_mode,
            spec.role.clone(),
            launch_kind,
        )
        .await?;

        // FailFast gate: hooks may narrow the request or deny the spawn cleanly.
        let mut spawn_payload = SubagentSpawnHookPayload {
            request: spec,
            deny_reason: None,
        };
        let mut spec = match parent_scope
            .hooks()
            .trigger(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                parent_scope,
                &mut spawn_payload,
            )
            .await
        {
            Ok(HookOutcome::Continue) => spawn_payload.request,
            Ok(HookOutcome::ShortCircuit) => {
                let reason = spawn_payload
                    .deny_reason
                    .unwrap_or_else(|| "subagent spawn denied by hook".to_string());
                return Err(CoreError::Config(reason));
            }
            Err(error) => return Err(error),
        };
        // Spec: AGT-API-05, AGT-ACC-16
        let role_config = match spec.role.as_deref() {
            None => None,
            Some("task") if config.subagent_roles.is_empty() => None,
            Some(role_name) if config.subagent_roles.is_empty() => {
                return Err(CoreError::Config(format!(
                    "unknown subagent role '{role_name}'; only 'task' is available"
                )))
            }
            Some(role_name) => Some(config.subagent_roles.get(role_name).ok_or_else(|| {
                CoreError::Config(format!("unknown subagent role '{role_name}'"))
            })?),
        };
        let registered_title = spec.name.clone().filter(|name| !name.trim().is_empty());
        let task_role = spec.role.as_deref() == Some("task") && config.subagent_roles.is_empty();
        let session_model = SessionModelConfig::from_metadata(&session.meta().metadata)?;
        let session_primary = session_model.primary.ok_or_else(|| {
            CoreError::Config(
                "session metadata has no primary model selection".to_string(),
            )
        })?;
        let session_fallbacks = session_model.fallbacks;
        let role_primary = role_config
            .and_then(|role| role.model.as_deref())
            .map(ModelSpec::parse)
            .transpose()?;
        let mut primary = role_primary.unwrap_or(session_primary);
        // Precedence: explicit child override > role > session selection; an omitted model
        // retains the selected thinking level, while an explicit target clears or replaces it.
        // Spec: AGT-API-02, AGT-API-05, PROTO-API-01
        if let Some(provider) = spec.provider_override.take() {
            primary.provider = provider;
        }
        if let Some(model) = spec.model_override.take() {
            primary.model = model;
            primary.thinking_level = spec.thinking_level.take();
        } else if let Some(thinking_level) = spec.thinking_level.take() {
            primary.thinking_level = Some(thinking_level);
        }
        let fallback_candidates = match role_config {
            Some(role) if !role.fallback_models.is_empty() => {
                parse_fallback_models(&role.fallback_models)?
            }
            _ => session_fallbacks,
        };
        let mut candidates = Vec::with_capacity(1 + fallback_candidates.len());
        candidates.push(primary);
        candidates.extend(fallback_candidates);
        let system_prompt = if task_role {
            config.system_prompt.clone()
        } else {
            spec.system_prompt_override
                .take()
                .or_else(|| role_config.and_then(|role| role.system_prompt.clone()))
                .or_else(|| config.system_prompt.clone())
        };
        let max_iterations = spec
            .max_iterations
            .or_else(|| role_config.and_then(|role| role.max_iterations))
            .unwrap_or(config.max_tool_iterations)
            .clamp(1, config.max_tool_iterations.max(1));
        let temperature = role_config
            .and_then(|role| role.temperature)
            .or(config.temperature);
        let max_tokens = role_config
            .and_then(|role| role.max_tokens)
            .or(config.max_tokens);

        // Monotonic narrowing: role and request allowlists can only narrow the parent's tools.
        let mut allowed_tools = match role_config {
            Some(role) => {
                narrow_tool_allowlist(parent.allowed_tools.as_deref(), role.allowed_tools.clone())?
            }
            None => narrow_tool_allowlist(parent.allowed_tools.as_deref(), None)?,
        };
        if let Some(requested_tools) = spec.allowed_tools.take() {
            allowed_tools = narrow_tool_allowlist(allowed_tools.as_deref(), Some(requested_tools))?;
        }

        // Derive a strictly narrower workspace policy: a supplied captured snapshot is frozen and
        // authoritative; otherwise fall back to the live inherited `parent_scope` policy. Absent
        // both, the child simply has no policy (`AGT-API-05`, `PROTO-INV-02`).
        let child_policy = match captured_policy {
            Some(parent_policy) => narrow_child_workspace_policy(parent_policy)?,
            None => match parent_scope.get_inherited(&keys::WORKSPACE_POLICY)? {
                Some(parent_policy) => narrow_child_workspace_policy(&parent_policy)?,
                None => None,
            },
        };

        let child_context = AgentContextState {
            session_id: parent.session_id.clone(),
            agent_id: child_agent_id.clone(),
            parent_agent_id: Some(parent.agent_id.clone()),
            depth: child_depth,
            context_mode: spec.context_mode,
            role: spec.role.clone(),
            allowed_tools: allowed_tools.clone(),
        };
        let child_mailbox = Arc::new(AgentMailbox::new(config.mailbox_capacity));
        let params = ChildLaunchParams {
            kind: launch_kind,
            parent_agent_id: parent.agent_id.clone(),
            depth: child_depth,
            context_mode: spec.context_mode,
            role: spec.role.clone(),
            system_prompt: system_prompt.clone(),
            candidates: candidates.clone(),
            temperature,
            max_tokens,
            request_timeout_ms: config.request_timeout_ms,
            streaming_timeout_ms: config.streaming_timeout_ms,
            max_retries: config.max_retries,
            tool_batch_timeout_ms: config.tool_batch_timeout_ms,
            allowed_tools: allowed_tools.clone(),
            max_iterations,
            timeout_ms: spec.timeout_ms,
            workspace_policy: child_policy.clone(),
        };

        let request = ChildRunRequest {
            child_agent_id,
            child_depth,
            child_context,
            child_policy,
            child_mailbox,
            task: Some(spec.task),
            candidates,
            max_iterations,
            temperature,
            max_tokens,
            system_prompt,
            timeout_ms: spec.timeout_ms,
            title: registered_title,
            presentation,
            parent_tool_execution_id,
            operation_id,
            source,
            record_resume_recency: false,
            restored_artifacts: None,
            retained_history: None,
            fresh_params: Some(params),
            limits: recovery::EffectiveExecutionLimits::from_config(&config),
            config,
        };
        self.run_child(parent_scope, &parent, &session, &lease, claim, request)
            .await
    }

    async fn resume_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<SubagentResult> {
        let _admission = self.admit_subagent_work()?;

        let parent = parent_scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent resume requires an inherited agent context scope".to_string(),
                )
            })?;
        let operation_context = parent_scope.service::<TurnOperationContext>();
        let (operation_id, source) = operation_context
            .map(|context| (context.operation_id.clone(), context.source))
            .unwrap_or((None, OperationSource::Internal));
        let session = {
            let sessions = lock_or_recover(&self.sessions);
            sessions.get(&parent.session_id).cloned().ok_or_else(|| {
                CoreError::Config(format!(
                    "subagent resume rejected: session '{}' is not active",
                    parent.session_id.0
                ))
            })?
        };
        let presentation = match presentation {
            Some(candidate) => Some(self.validate_presented_launch(
                parent_scope,
                &parent,
                &session,
                candidate,
            )?),
            None => None,
        };
        let parent_tool_execution_id = presentation
            .as_ref()
            .map(|handle| handle.snapshot().execution_id)
            .filter(|execution_id| !execution_id.is_empty());
        let config = self.read_config_snapshot(&parent_scope.config())?;
        let lease = parent_scope
            .get_inherited(&SESSION_LEASE)?
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent resume requires an active turn session lease".to_string(),
                )
            })?;

        if resume.agent_id == session.agent_id || resume.agent_id == parent.agent_id {
            return Err(CoreError::Config(
                "subagent resume target cannot be the root or invoking agent".to_string(),
            ));
        }
        let child_depth = parent.depth.checked_add(1).ok_or(CoreError::LimitExceeded {
            resource: "subagent_depth".to_string(),
            limit: config.max_subagent_depth as usize,
        })?;
        if child_depth > config.max_subagent_depth {
            return Err(CoreError::LimitExceeded {
                resource: "subagent_depth".to_string(),
                limit: config.max_subagent_depth as usize,
            });
        }

        let registration = lease
            .load_child_conversation(&resume.agent_id)
            .await?
            .ok_or_else(|| {
                ResumeRejection::LookupMiss {
                    requested: resume.agent_id.clone(),
                    session_id: parent.session_id.clone(),
                }
                .into_error()
            })?;
        if registration.child_agent_id != resume.agent_id
            || registration.parent_agent_id != parent.agent_id
        {
            return Err(CoreError::Config(
                "subagent resume authorization failed".to_string(),
            ));
        }
        let claim = ChildExecutionClaim::acquire(&session, resume.agent_id.clone())?;
        // Drain the prior execution's subtree under the claim before reloading history or state.
        parent_scope
            .service::<SettlementRegistry>()
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent resume requires the turn's settlement registry".to_string(),
                )
            })?
            .settle_agent(&resume.agent_id, &self.root)
            .await?;

        let loaded = recovery::load_child_recovery(
            &lease,
            &parent.session_id,
            &resume.agent_id,
        )
        .await?
        .ok_or_else(|| {
            CoreError::Config(
                "subagent recovery record is missing its launch kind or ceilings".to_string(),
            )
        })?;
        let LoadedChildRecovery {
            record,
            params,
            mailbox,
            shared_artifacts,
        } = loaded;
        if !resume.allows_launch_kind(record.launch_kind)
            || record.parent_agent_id.as_ref() != Some(&parent.agent_id)
            || record.depth != child_depth
            || record.role != registration.role
            || record.context_mode != registration.context_mode
            || params.kind != record.launch_kind
            || params.parent_agent_id != parent.agent_id
            || params.depth != child_depth
            || params.role != registration.role
            || params.context_mode != registration.context_mode
        {
            return Err(CoreError::Config(
                "subagent resume authorization failed".to_string(),
            ));
        }

        // Spec: AGT-API-05, AGT-ACC-16
        let role_config = match registration.role.as_deref() {
            None => None,
            Some("task") if config.subagent_roles.is_empty() => None,
            Some(role_name) if config.subagent_roles.is_empty() => {
                return Err(CoreError::Config(format!(
                    "unknown subagent role '{role_name}'; only 'task' is available"
                )))
            }
            Some(role_name) => Some(config.subagent_roles.get(role_name).ok_or_else(|| {
                CoreError::Config(format!("unknown subagent role '{role_name}'"))
            })?),
        };

        let retained_history = lease.load_messages(&resume.agent_id).await?;
        validate_tool_history(&retained_history).map_err(continuation_error)?;
        // An input-free retry must match the committed history exactly. An explicit new task may
        // continue a settled paired history that advanced after the last recorded boundary (for
        // example, cancellation settlement appended validated results or ordered unknown outcomes
        // after the child future was dropped); its recorded binding must remain an exact prefix.
        let history_matches = if resume.task.is_some() {
            let recorded_count = usize::try_from(record.history_binding.message_count)
                .map_err(|_| CoreError::Config("subagent resume history mismatch".to_string()))?;
            recorded_count <= retained_history.len()
                && record.history_binding
                    == recovery::history_binding(&retained_history[..recorded_count])?
        } else {
            record.history_binding == recovery::history_binding(&retained_history)?
        };
        if !history_matches {
            return Err(CoreError::Config(
                "subagent resume history mismatch".to_string(),
            ));
        }

        // Current parent restrictions intersected with the recorded original ceilings.
        let mut allowed_tools = intersect_tool_allowlists(
            parent.allowed_tools.as_deref(),
            params.allowed_tools.as_deref(),
        );
        if let Some(role) = role_config {
            allowed_tools = intersect_tool_allowlists(
                allowed_tools.as_deref(),
                role.allowed_tools.as_deref(),
            );
        }
        let child_policy = match captured_policy {
            Some(policy) => {
                resume_child_workspace_policy(policy, params.workspace_policy.as_ref())?
            }
            None => match parent_scope.get_inherited(&keys::WORKSPACE_POLICY)? {
                Some(policy) => {
                    resume_child_workspace_policy(&policy, params.workspace_policy.as_ref())?
                }
                None => params.workspace_policy.clone(),
            },
        };
        if params.candidates.is_empty() {
            return Err(CoreError::Config(
                "subagent recovery has no model candidates".to_string(),
            ));
        }
        let child_mailbox = Arc::new(AgentMailbox::from_snapshot(&mailbox)?);
        let restored_artifacts = match parent_scope.get_inherited(&keys::SHARED_ARTIFACTS)? {
            Some(session_artifacts) => {
                recovery::reconcile_shared_artifacts(
                    &session_artifacts,
                    &shared_artifacts,
                )?;
                None
            }
            None => Some(Arc::new(shared_artifacts.restore()?)),
        };

        // Consume old eligibility before any hook or new side effect.
        if resume.task.is_some() {
            recovery::consume_child_new_input(
                &lease,
                &parent.session_id,
                &resume.agent_id,
            )
            .await?;
        } else {
            match recovery::consume_child_retry(&lease, &parent.session_id, &resume.agent_id)
                .await?
            {
                Ok(()) => {}
                Err(reason) => {
                    return Err(
                        ResumeRejection::for_retry_barrier(resume.agent_id.clone(), reason)
                            .into_error(),
                    );
                }
            }
        }

        // FailFast gate for new input. An input-free retry never reruns input hooks. A hook can
        // deny a new-task resume, but cannot retarget or elevate it.
        if let Some(task) = resume.task.as_deref() {
            let hook_request = SubagentSpec {
                name: registration.title.clone(),
                task: task.to_string(),
                context_mode: registration.context_mode,
                role: registration.role.clone(),
                system_prompt_override: params.system_prompt.clone(),
                provider_override: params
                    .candidates
                    .first()
                    .map(|candidate| candidate.provider.clone()),
                model_override: params
                    .candidates
                    .first()
                    .map(|candidate| candidate.model.clone()),
                thinking_level: params
                    .candidates
                    .first()
                    .and_then(|candidate| candidate.thinking_level.clone()),
                allowed_tools: params.allowed_tools.clone(),
                max_iterations: Some(params.max_iterations),
                timeout_ms: params.timeout_ms,
                extra: serde_json::Map::new(),
            };
            let mut spawn_payload = SubagentSpawnHookPayload {
                request: hook_request,
                deny_reason: None,
            };
            match parent_scope
                .hooks()
                .trigger(
                    &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                    parent_scope,
                    &mut spawn_payload,
                )
                .await
            {
                Ok(HookOutcome::Continue) => {}
                Ok(HookOutcome::ShortCircuit) => {
                    let reason = spawn_payload
                        .deny_reason
                        .unwrap_or_else(|| "subagent resume denied by hook".to_string());
                    return Err(CoreError::Config(reason));
                }
                Err(error) => return Err(error),
            }
        }

        let child_context = AgentContextState {
            session_id: parent.session_id.clone(),
            agent_id: resume.agent_id.clone(),
            parent_agent_id: Some(parent.agent_id.clone()),
            depth: child_depth,
            context_mode: registration.context_mode,
            role: registration.role.clone(),
            allowed_tools,
        };
        let request = ChildRunRequest {
            child_agent_id: resume.agent_id,
            child_depth,
            child_context,
            child_policy,
            child_mailbox,
            limits: recovery::EffectiveExecutionLimits::from_settings(&record.settings),
            task: resume.task,
            candidates: params.candidates,
            max_iterations: params.max_iterations,
            temperature: params.temperature,
            max_tokens: params.max_tokens,
            system_prompt: params.system_prompt,
            timeout_ms: params.timeout_ms,
            title: registration
                .title
                .clone()
                .filter(|title| !title.trim().is_empty()),
            presentation,
            parent_tool_execution_id,
            operation_id,
            source,
            record_resume_recency: true,
            restored_artifacts,
            retained_history: Some(retained_history),
            fresh_params: None,
            config,
        };
        self.run_child(parent_scope, &parent, &session, &lease, claim, request)
            .await
    }

    async fn run_child(
        &self,
        parent_scope: &Scope,
        parent: &AgentContextState,
        session: &Arc<crate::runtime::SessionHandle>,
        lease: &Arc<dyn rcode_protocol::SessionLease>,
        claim: ChildExecutionClaim<'_>,
        request: ChildRunRequest,
    ) -> CoreResult<SubagentResult> {
        let ChildRunRequest {
            child_agent_id,
            child_depth,
            child_context,
            child_policy,
            child_mailbox,
            task,
            candidates,
            max_iterations,
            temperature,
            max_tokens,
            system_prompt,
            timeout_ms,
            title,
            presentation,
            parent_tool_execution_id,
            operation_id,
            source,
            record_resume_recency,
            restored_artifacts,
            retained_history,
            fresh_params,
            limits,
            config,
        } = request;
        self.hydrate_restored_session_with_lease(session, lease)
            .await?;
        let Some(initial_candidate) = candidates.first() else {
            return Err(CoreError::Config(
                "subagent execution requires at least one model candidate".to_string(),
            ));
        };
        let initial_provider = initial_candidate.provider.clone();
        let initial_model = initial_candidate.model.clone();

        let turn_id = TurnId::new(format!("turn-{}", Uuid::new_v4()));
        let registry = parent_scope.service::<ToolRegistry>();
        let display_guard = session.child_displays.begin(
            &session.session_id,
            child_agent_id.clone(),
            task.as_deref().map(task_summary),
            turn_id.clone(),
            None,
            retained_history.as_deref().unwrap_or(&[]),
            retained_history.is_some(),
            registry.as_deref(),
        );
        if let Some(candidate) = presentation.as_ref() {
            // Bind only the exact active validated launch handle matching the child launch
            // identity; the handle retains all preview authority.
            if let Some(active) = session.tool_presentations.active_handle(candidate) {
                let snapshot = active.snapshot();
                let expected_parent =
                    crate::tool_presentation::parent_tool_execution_id(parent_scope)
                        .ok()
                        .flatten();
                let turn_state = parent_scope
                    .get_inherited(&keys::TURN_STATE)
                    .ok()
                    .flatten();
                let valid = snapshot.status == ToolPresentationStatus::Running
                    && !snapshot.execution_id.is_empty()
                    && snapshot.session_id == session.session_id
                    && snapshot.session_id == parent.session_id
                    && snapshot.agent_id == parent.agent_id
                    && snapshot.is_root == (parent.depth == 0)
                    && snapshot.parent_execution_id == expected_parent
                    && turn_state.as_ref().is_some_and(|state| {
                        snapshot.session_id == state.session_id
                            && snapshot.agent_id == state.agent_id
                            && snapshot.turn_id == state.turn_id
                    });
                if valid {
                    display_guard.bind_preview(active);
                }
            }
        }
        drop(retained_history);

        let settlement = parent_scope
            .service::<SettlementRegistry>()
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent execution requires the turn's settlement registry".to_string(),
                )
            })?;
        settlement.settle_agent(&child_agent_id, &self.root).await?;

        // One shared per-session permit pool (`AGT-API-05`, `AGT-ACC-03`, `AGT-DEC-03`).
        // A main-agent spawn waits without holding a permit; a nested spawn must never wait while
        // its parent holds one, so it fails fast when the session quota is saturated.
        if parent_scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let permit = if parent.depth == 0 {
            let mut wakeup = session.quota.subscribe();
            loop {
                if let Some(permit) = session.quota.try_acquire() {
                    if parent_scope.cancellation().is_cancelled() {
                        drop(permit);
                        return Err(CoreError::Cancelled);
                    }
                    break permit;
                }
                tokio::select! {
                    biased;
                    _ = parent_scope.cancellation().cancelled() => {
                        return Err(CoreError::Cancelled)
                    }
                    changed = wakeup.changed() => {
                        match changed {
                            Ok(()) => {}
                            Err(_) => return Err(CoreError::Cancelled),
                        }
                    }
                }
            }
        } else {
            let limit = session.quota.limit();
            session.quota.try_acquire().ok_or_else(|| CoreError::LimitExceeded {
                resource: "concurrent_subagents".to_string(),
                limit,
            })?
        };

        if record_resume_recency {
            let _ = lease
                .record_child_resume(&child_agent_id, now_ms())
                .await?;
        }

        let child_scope = parent_scope.fork();
        child_scope.set_local(&keys::AGENT_CONTEXT, child_context.clone());
        child_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&child_mailbox));
        // Carry the same handle explicitly into the child scope; the child never re-acquires it.
        child_scope.set_local(&SESSION_LEASE, Arc::clone(lease));
        crate::tool_presentation::install_parent_tool_execution_id(
            &child_scope,
            parent_tool_execution_id,
        );
        display_guard.attach(&child_scope);
        if let Some(policy) = &child_policy {
            child_scope.set_local(&keys::WORKSPACE_POLICY, policy.clone());
        }
        if let Some(artifacts) = parent_scope.get_inherited(&keys::SHARED_ARTIFACTS)? {
            child_scope.set_local(&keys::SHARED_ARTIFACTS, artifacts);
        } else if let Some(artifacts) = restored_artifacts {
            child_scope.set_local(&keys::SHARED_ARTIFACTS, artifacts);
        }

        if let Some(params) = fresh_params {
            let named_admission = match title.as_deref() {
                Some(registered_name) => {
                    let fork = if matches!(
                        child_context.context_mode,
                        ContextMode::ForkedSnapshot
                    ) {
                        Some((
                            &parent.agent_id,
                            current_batch_call_ids(parent_scope, &parent.agent_id),
                        ))
                    } else {
                        None
                    };
                    let registered = lease
                        .register_named_child_conversation(
                            &ChildConversation {
                                child_agent_id: child_agent_id.clone(),
                                parent_agent_id: parent.agent_id.clone(),
                                role: child_context.role.clone(),
                                title: Some(registered_name.to_string()),
                                context_mode: child_context.context_mode,
                                created_at: Some(now_ms()),
                                resumed_at: None,
                            },
                            fork,
                        )
                        .await?;
                    if !registered {
                        return Err(CoreError::Config(
                            "named subagent conversations are unsupported by this session store"
                                .to_string(),
                        ));
                    }
                    true
                }
                None => false,
            };
            if !named_admission
                && matches!(child_context.context_mode, ContextMode::ForkedSnapshot)
            {
                let call_ids = current_batch_call_ids(parent_scope, &parent.agent_id);
                lease
                    .fork_child_messages(&parent.agent_id, &child_agent_id, call_ids)
                    .await?;
            }
            let history = lease.load_messages(&child_agent_id).await?;
            let shared_artifacts = recovery::capture_shared_artifacts(parent_scope)?;
            recovery::register_child_recovery(
                lease,
                &session.session_id,
                &child_agent_id,
                &params,
                &history,
                child_mailbox.snapshot(),
                shared_artifacts,
            )
            .await?;
            if !named_admission {
                let _ = lease
                    .register_child_conversation(&ChildConversation {
                        child_agent_id: child_agent_id.clone(),
                        parent_agent_id: parent.agent_id.clone(),
                        role: child_context.role.clone(),
                        context_mode: child_context.context_mode,
                        title: title.clone(),
                        created_at: Some(now_ms()),
                        resumed_at: None,
                    })
                    .await?;
            }
        }

        let turn_scope = child_scope.fork_pinned();
        install_execution_state(&turn_scope)?;
        let child_recovery = settlement.enroll_child_recovery(&turn_scope, &child_agent_id);
        let execution_metrics = ExecutionMetrics::child(
            child_agent_id.clone(),
            turn_id.clone(),
            parent_scope.get_inherited(&EXECUTION_METRICS)?.as_ref(),
            session.session_id.clone(),
            Arc::clone(&self.active_turn_intervals),
        );
        turn_scope.set_local(&EXECUTION_METRICS, execution_metrics.clone());
        turn_scope.set_local(
            &keys::TURN_STATE,
            TurnState {
                session_id: parent.session_id.clone(),
                agent_id: child_agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: initial_provider,
                model: initial_model,
                started_at_ms: now_ms(),
            },
        );
        let input_anchor = execution_metrics.execution_input_anchor(&session.session_id);
        if task.is_some() {
            display_guard.set_input_anchor(input_anchor.as_ref().ok().cloned());
        }
        let mut prompt_cache = PromptCacheExecution::new(child_agent_id.clone());
        // Install the recovery owner (and its mailbox snapshot ownership) before the live mailbox
        // becomes routable, so a hard drop cannot lose accepted inbox deliveries.
        let prepared_recovery = recovery::prepare_child_execution(
            lease,
            &turn_scope,
            &child_context,
            candidates.clone(),
            system_prompt.clone(),
            temperature,
            max_tokens,
            limits.request_timeout_ms,
            limits.streaming_timeout_ms,
            limits.max_retries,
            limits.tool_batch_timeout_ms,
            max_iterations,
            Arc::clone(&child_mailbox),
        )
        .await;

        let mailbox_registered = prepared_recovery.is_ok();
        if mailbox_registered {
            self.register_agent_mailbox(&parent.session_id, &child_agent_id, &child_mailbox);
        }
        let mut mailbox_guard = AgentMailboxGuard {
            runtime: self,
            session_id: parent.session_id.clone(),
            agent_id: child_agent_id.clone(),
            registered: mailbox_registered,
        };

        let child_feedback = settlement.enroll_child_diagnostic(
            &child_scope,
            &child_agent_id,
            child_cancelled_message(operation_id.clone(), source, title.as_deref()),
        );

        if let Some(presentation) = presentation.as_ref() {
            let launch_snapshot = presentation.snapshot();
            presentation.add_child(child_agent_id.clone());
            if let Some(title) = title.as_deref() {
                if launch_snapshot.title != title {
                    presentation.configure(ToolPresentationHints {
                        mode: launch_snapshot.mode,
                        title: Some(title.to_string()),
                        summary: None,
                    });
                }
            }
            let updated = presentation.snapshot();
            if updated.revision > launch_snapshot.revision {
                crate::tool_presentation::publish_updated(parent_scope, updated).await;
            }
        }

        self.publish_logged(
            &child_scope,
            &topics::AGENT_SUBAGENT_SPAWNED,
            rcode_protocol::SubagentSpawnedEvent {
                session_id: parent.session_id.clone(),
                parent_agent_id: parent.agent_id.clone(),
                child_agent_id: child_agent_id.clone(),
                depth: child_depth,
                context_mode: child_context.context_mode,
                task_summary: task.as_deref().map(task_summary).unwrap_or_default(),
                operation_id: operation_id.clone(),
            },
        )
        .await;

        let run = self.execute_subagent_turn(
            &turn_scope,
            session,
            &child_context,
            &config,
            &turn_id,
            task.as_deref(),
            input_anchor,
            candidates,
            temperature,
            max_tokens,
            limits,
            system_prompt,
            lease,
            &mut prompt_cache,
            &execution_metrics,
            prepared_recovery,
        );
        let mut outcome = match timeout_ms {
            Some(timeout_ms) => {
                match tokio::time::timeout(Duration::from_millis(timeout_ms), run).await {
                    Ok(outcome) => outcome,
                    Err(_) => TurnOutcome::failed(format!(
                        "subagent timed out after {timeout_ms}ms"
                    )),
                }
            }
            None => run.await,
        };
        // The child execution is no longer live for preview purposes from here through
        // settlement, cancellation and completion hooks.
        display_guard.retire_preview();
        let mut settlement_failed = false;
        if let Err(error) = settlement.settle_scope_tree(&turn_scope, &self.root).await {
            settlement_failed = true;
            apply_settlement_failure(
                &mut outcome.status,
                &mut outcome.final_content,
                &mut outcome.error,
                error,
            );
        }
        let recovery_failure = child_recovery
            .finalize(outcome.status, settlement_failed)
            .await
            .err();
        if let Some(error) = recovery_failure {
            tracing::error!(%error, "failed to persist agent recovery state");
            if outcome.status != TurnCompletionStatus::Cancelled {
                outcome.status = TurnCompletionStatus::Failed;
                outcome.final_content = None;
            }
            let message = format!("agent recovery barrier failed: {error}");
            outcome.error = Some(match outcome.error.take() {
                Some(previous) => format!("{previous}; {message}"),
                None => message,
            });
        }
        match outcome.status {
            TurnCompletionStatus::Failed => crate::child_display::record(
                &turn_scope,
                ChildDisplayEvent::Error("Subagent failed"),
            ),
            TurnCompletionStatus::Cancelled => crate::child_display::record(
                &turn_scope,
                ChildDisplayEvent::Error("Subagent cancelled"),
            ),
            _ => {}
        }
        prompt_cache.store(lease.as_ref()).await;
        let metrics_record = execution_metrics.record(outcome.status);
        if let Some(record) = metrics_record.as_ref() {
            if lease.record_turn_metrics(record).await.is_err() {
                tracing::warn!("failed to record turn metrics");
            }
        }
        execution_metrics.retire_active();

        mailbox_guard.unregister();
        drop(permit);

        let actual_child_agent_id = child_agent_id.clone();
        let mut result = SubagentResult {
            child_agent_id: actual_child_agent_id.clone(),
            status: outcome.status,
            output: subagent_output(&outcome),
            total_usage: outcome.total_usage,
        };
        let mut payload = SubagentResultHookPayload {
            result: result.clone(),
        };
        if let Err(error) = parent_scope
            .hooks()
            .trigger(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                parent_scope,
                &mut payload,
            )
            .await
        {
            tracing::warn!(%error, "agent.after_subagent_complete hook chain failed");
        }
        result = payload.result;
        result.child_agent_id = actual_child_agent_id.clone();

        child_feedback.complete(child_operation_message(
            result.status,
            operation_id.clone(),
            source,
            metrics_record.as_ref(),
            title.as_deref(),
        ));

        self.publish_logged(
            &child_scope,
            &topics::AGENT_SUBAGENT_COMPLETED,
            SubagentCompletedEvent {
                session_id: parent.session_id.clone(),
                parent_agent_id: parent.agent_id.clone(),
                child_agent_id: actual_child_agent_id,
                status: result.status,
                output: result.output.clone(),
                total_usage: result.total_usage,
                turn_metrics: metrics_record.map(TurnMetricsView::from),
                operation_id,
            },
        )
        .await;

        child_feedback.settle(&self.root).await;
        drop(display_guard);

        drop(claim);
        Ok(result)
    }
}

struct ChildRunRequest {
    child_agent_id: AgentId,
    child_depth: u32,
    child_context: AgentContextState,
    child_policy: Option<WorkspacePolicy>,
    child_mailbox: Arc<AgentMailbox>,
    task: Option<String>,
    candidates: Vec<ModelSpec>,
    max_iterations: u32,
    temperature: Option<f32>,
    max_tokens: Option<u32>,
    system_prompt: Option<String>,
    timeout_ms: Option<u64>,
    title: Option<String>,
    presentation: Option<ToolPresentationHandle>,
    parent_tool_execution_id: Option<String>,
    operation_id: Option<OperationId>,
    source: OperationSource,
    record_resume_recency: bool,
    restored_artifacts: Option<Arc<rcode_protocol::ArtifactStore>>,
    retained_history: Option<Vec<DialogMessage>>,
    fresh_params: Option<ChildLaunchParams>,
    limits: recovery::EffectiveExecutionLimits,
    config: crate::config::AgentRuntimeConfig,
}

struct ChildExecutionClaim<'a> {
    session: &'a crate::runtime::SessionHandle,
    child_agent_id: AgentId,
}

impl<'a> ChildExecutionClaim<'a> {
    fn acquire(
        session: &'a crate::runtime::SessionHandle,
        child_agent_id: AgentId,
    ) -> CoreResult<Self> {
        let mut active = lock_or_recover(&session.active_children);
        if !active.insert(child_agent_id.clone()) {
            return Err(ResumeRejection::Busy {
                requested: child_agent_id,
            }
            .into_error());
        }
        Ok(Self {
            session,
            child_agent_id,
        })
    }
}

impl Drop for ChildExecutionClaim<'_> {
    fn drop(&mut self) {
        lock_or_recover(&self.session.active_children).remove(&self.child_agent_id);
    }
}

struct AgentMailboxGuard<'a> {
    runtime: &'a RuntimeCore,
    session_id: SessionId,
    agent_id: AgentId,
    registered: bool,
}

impl AgentMailboxGuard<'_> {
    fn unregister(&mut self) {
        if self.registered {
            self.runtime
                .unregister_agent_mailbox(&self.session_id, &self.agent_id);
            self.registered = false;
        }
    }
}

impl Drop for AgentMailboxGuard<'_> {
    fn drop(&mut self) {
        self.unregister();
    }
}

fn subagent_output(outcome: &TurnOutcome) -> String {
    match outcome.status {
        TurnCompletionStatus::Completed
        | TurnCompletionStatus::ShortCircuited
        | TurnCompletionStatus::MaxIterationsReached => {
            outcome.final_content.clone().unwrap_or_default()
        }
        TurnCompletionStatus::Cancelled | TurnCompletionStatus::Failed => {
            outcome.error.clone().unwrap_or_default()
        }
    }
}

/// Spec: PROTO-API-12
fn child_operation_message(
    terminal_status: TurnCompletionStatus,
    operation_id: Option<OperationId>,
    source: OperationSource,
    metrics_record: Option<&TurnMetricsRecord>,
    title: Option<&str>,
) -> Option<OperationMessage> {
    let (kind, status, label) = match terminal_status {
        TurnCompletionStatus::Cancelled => (
            rcode_protocol::operation_message_kinds::SUBAGENT_CANCELLED,
            ActivityStatus::Cancelled,
            "cancelled",
        ),
        TurnCompletionStatus::Failed => (
            rcode_protocol::operation_message_kinds::SUBAGENT_FAILED,
            ActivityStatus::Failed,
            "failed",
        ),
        TurnCompletionStatus::MaxIterationsReached => (
            rcode_protocol::operation_message_kinds::SUBAGENT_MAX_ITERATIONS,
            ActivityStatus::Failed,
            "max iterations reached",
        ),
        TurnCompletionStatus::Completed | TurnCompletionStatus::ShortCircuited => return None,
    };
    let mut content = format!("{} {label}", child_target_label(title));
    if let Some(record) = metrics_record {
        let totals = &record.totals;
        content.push_str(&format!(
            " ({} responses, {} tool successes, {} tool failures)",
            totals.completed_responses, totals.tool_successes, totals.tool_failures
        ));
    }
    Some(OperationMessage {
        operation_id,
        source,
        status,
        kind,
        content,
    })
}

/// Spec: PROTO-API-12
fn child_cancelled_message(
    operation_id: Option<OperationId>,
    source: OperationSource,
    title: Option<&str>,
) -> OperationMessage {
    OperationMessage {
        operation_id,
        source,
        status: ActivityStatus::Cancelled,
        kind: rcode_protocol::operation_message_kinds::SUBAGENT_CANCELLED,
        content: format!("{} cancelled", child_target_label(title)),
    }
}

/// Safe public target for a child diagnostic; includes only the registered public name.
fn child_target_label(title: Option<&str>) -> String {
    match title.map(str::trim).filter(|name| !name.is_empty()) {
        Some(name) => format!("Child '{name}'"),
        None => "Child".to_string(),
    }
}


fn parse_fallback_models(models: &[String]) -> CoreResult<Vec<ModelSpec>> {
    models.iter().map(|model| ModelSpec::parse(model)).collect()
}

fn task_summary(task: &str) -> String {
    task.chars().take(200).collect()
}

/// Intersects the parent's effective tool allowlist with the request, rejecting widening.
fn narrow_tool_allowlist(
    parent: Option<&[String]>,
    requested: Option<Vec<String>>,
) -> CoreResult<Option<Vec<String>>> {
    match (parent, requested) {
        (None, None) => Ok(None),
        (None, Some(requested)) => Ok(Some(dedupe(requested))),
        (Some(parent), None) => Ok(Some(dedupe(parent.to_vec()))),
        (Some(parent), Some(requested)) => {
            if let Some(widened) = requested
                .iter()
                .find(|name| !parent.iter().any(|allowed| allowed == *name))
            {
                return Err(CoreError::Config(format!(
                    "subagent allowed_tools must be a subset of the parent allowlist; \
                     '{widened}' is not permitted"
                )));
            }
            let mut allowed = Vec::with_capacity(requested.len());
            for name in parent {
                if requested.contains(name) && !allowed.contains(name) {
                    allowed.push(name.clone());
                }
            }
            Ok(Some(allowed))
        }
    }
}

fn dedupe(names: Vec<String>) -> Vec<String> {
    let mut unique = Vec::with_capacity(names.len());
    for name in names {
        if !unique.contains(&name) {
            unique.push(name);
        }
    }
    unique
}

/// Intersects current permission constraints with a recorded original ceiling.
fn intersect_tool_allowlists(
    current: Option<&[String]>,
    ceiling: Option<&[String]>,
) -> Option<Vec<String>> {
    match (current, ceiling) {
        (None, None) => None,
        (Some(current), None) => Some(dedupe(current.to_vec())),
        (None, Some(ceiling)) => Some(dedupe(ceiling.to_vec())),
        (Some(current), Some(ceiling)) => Some(dedupe(
            current
                .iter()
                .filter(|name| ceiling.iter().any(|allowed| allowed == *name))
                .cloned()
                .collect(),
        )),
    }
}

/// Narrows the current parent workspace policy and intersects it with the recorded original
/// child workspace ceiling (`AGT-API-05`, `PROTO-INV-02`).
fn resume_child_workspace_policy(
    parent: &WorkspacePolicy,
    original: Option<&WorkspacePolicy>,
) -> CoreResult<Option<WorkspacePolicy>> {
    let Some(original) = original else {
        return narrow_child_workspace_policy(parent);
    };
    let requested = WorkspacePolicy {
        ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
        base_directory: original.base_directory.clone(),
        workspace_root: original.workspace_root.clone(),
        default_timeout_ms: original.default_timeout_ms,
        max_output_bytes: original.max_output_bytes,
        allowed_commands: original.allowed_commands.clone(),
    };
    match parent.narrow(&requested) {
        Ok(policy) => Ok(Some(policy)),
        Err(error) => {
            let current_normalized = normalize_policy_path(&parent.workspace_root);
            let original_normalized = normalize_policy_path(&original.workspace_root);
            if is_current_directory_root(&parent.workspace_root) {
                let mut policy = parent.clone();
                apply_workspace_ceiling(&mut policy, original);
                return Ok(Some(policy));
            }
            if current_normalized.starts_with(&original_normalized) {
                let mut policy = narrow_child_workspace_policy(parent)?
                    .unwrap_or_else(|| parent.clone());
                apply_workspace_ceiling(&mut policy, original);
                Ok(Some(policy))
            } else {
                Err(error)
            }
        }
    }
}

fn apply_workspace_ceiling(policy: &mut WorkspacePolicy, ceiling: &WorkspacePolicy) {
    policy.default_timeout_ms = policy.default_timeout_ms.min(ceiling.default_timeout_ms);
    policy.max_output_bytes = policy.max_output_bytes.min(ceiling.max_output_bytes);
    policy
        .allowed_commands
        .retain(|command| ceiling.allowed_commands.contains(command));
}

fn normalize_policy_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match normalized.components().next_back() {
                Some(Component::Normal(_)) => {
                    normalized.pop();
                }
                Some(Component::RootDir) | Some(Component::Prefix(_)) => {}
                _ => normalized.push(Component::ParentDir.as_os_str()),
            },
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

/// Narrows the child policy from the trusted parent via `WorkspacePolicy::narrow`, which appends
/// the parent's own root to the inherited ancestor chain.
///
/// A parent root that normalizes to the current directory (`.`, `./`, or empty) cannot be narrowed
/// in place: `WorkspacePolicy::narrow` rejects a same-current-directory child root as escaping.
/// The trusted parent policy is therefore preserved unchanged (`parent.clone()`) and returned as a
/// concrete `Some` so the caller installs it explicitly on the child scope. This keeps a supplied
/// captured snapshot authoritative instead of falling back to a different live inherited policy,
/// and for the `None` fallback it still preserves the inherited policy explicitly rather than
/// widening it (inheritance never widens; `AGT-API-05`, `AGT-EXC-05`, `PROTO-INV-02`).
fn narrow_child_workspace_policy(
    parent: &WorkspacePolicy,
) -> CoreResult<Option<WorkspacePolicy>> {
    if is_current_directory_root(&parent.workspace_root) {
        return Ok(Some(parent.clone()));
    }
    let requested = WorkspacePolicy {
        ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
        base_directory: parent.base_directory.clone(),
        workspace_root: parent.workspace_root.clone(),
        default_timeout_ms: parent.default_timeout_ms,
        max_output_bytes: parent.max_output_bytes,
        allowed_commands: parent.allowed_commands.clone(),
    };
    parent.narrow(&requested).map(Some)
}

fn is_current_directory_root(path: &Path) -> bool {
    path.as_os_str().is_empty()
        || path
            .components()
            .all(|component| matches!(component, Component::CurDir))
}
#[cfg(test)]
mod startup_readiness_tests {
    use super::*;
    use crate::config_bindings;
    use rcode_core::{ConfigDocument, Scope};
    use serde_json::json;

    #[tokio::test]
    async fn roles_require_frozen_startup_but_not_post_init_activation() {
        let mut document = ConfigDocument::new();
        document.insert(
            "agent_runtime".to_string(),
            json!({
                "subagent_roles": {
                    "reviewer": {
                        "description": "Review changes"
                    }
                }
            }),
        );
        let root = Scope::new_root(document);
        let bindings =
            config_bindings::register(&root).expect("register agent runtime bindings");
        let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
        runtime.register(&root).expect("register weak runtime services");
        let spawner = root
            .require_service::<dyn SubagentSpawner>()
            .expect("early spawner service");
        let spec = SubagentSpec {
            name: None,
            task: "not executed before activation".to_string(),
            context_mode: ContextMode::Isolated,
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

        assert!(spawner.available_roles().is_empty());
        assert!(matches!(
            spawner
                .run_subagent(&root, None, spec.clone())
                .await
                .expect_err("spawning is sealed before activation"),
            CoreError::InvalidLifecycleState { .. }
        ));

        root.config_store()
            .freeze_startup()
            .expect("freeze validated startup configuration");
        assert_eq!(
            spawner.available_roles(),
            vec![SubagentRoleInfo {
                name: "reviewer".to_string(),
                description: "Review changes".to_string(),
            }]
        );
        assert!(matches!(
            spawner
                .run_subagent(&root, None, spec)
                .await
                .expect_err("spawning remains sealed until post_init"),
            CoreError::InvalidLifecycleState { .. }
        ));
    }
}
