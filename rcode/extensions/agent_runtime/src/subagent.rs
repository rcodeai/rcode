//! Hierarchical, tree-supervised `dyn SubagentSpawner` implementation.
//!
//! Each subagent forks an `AgentContext Scope` from its caller, gets its own bounded mailbox, a
//! depth/concurrency-checked slot, a monotonically narrowed tool allowlist, and a workspace policy
//! derived from the trusted parent through `WorkspacePolicy::narrow` (never widened).
//!
//! Spec: AGT-API-05, AGT-ACC-03, AGT-EXC-05, AGT-DEC-03, PROTO-API-06

use crate::execution_metrics::{ExecutionMetrics, EXECUTION_METRICS};
use crate::prompt_cache::PromptCacheExecution;
use crate::recovery::{self, ChildLaunchParams, LoadedChildRecovery, RecoveryExecution};
use crate::runtime::{
    AdmissionGuard, QuotaPermit, RuntimeCore, RuntimeServiceBinding, SessionHandle,
    SessionLeaseParticipant,
};
use crate::settlement::{
    current_batch_call_ids, install_execution_state, SettlementRegistry,
};
use crate::turn::{apply_settlement_failure, continuation_error, TurnOperationContext, TurnOutcome};
use crate::util::{lock_or_recover, now_ms};
use async_trait::async_trait;
use futures_util::FutureExt;
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::hooks;
use rcode_protocol::keys;
use rcode_protocol::topics;
use rcode_protocol::{
    validate_tool_history, ActivityStatus, AgentContextState, AgentId, AgentLaunchKind,
    AgentMailbox, AgentMailboxSnapshot, AgentRecovery, AgentRetryBlockReason, ChildConversation,
    ChildDisplayEvent, ContextMode, DialogMessage, ModelPresets, ModelSpec, OperationId, OperationMessage,
    OperationSource, SessionId, SessionModelConfig, SubagentCompletedEvent, SubagentResult,
    SubagentResultHookPayload, SubagentResume, SubagentSpawnHookPayload,
    AgentRoleInfo, SubagentSpawnHookRequest, SubagentSpawner, SubagentSpec, ToolFeedback,
    ToolPresentationHandle,
    ToolPresentationHints,
    ToolPresentationStatus, ToolRegistry, TurnCompletionStatus, TurnId, TurnMetricsRecord,
    TurnMetricsView, TurnState, WorkspaceCeiling, WorkspacePolicy,
};
use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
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

    /// Lists child-eligible roles only after startup validation has frozen configuration metadata.
    fn available_roles(&self) -> Vec<AgentRoleInfo> {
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

/// Drains retained child settlement before revoking the child's private result grant.
///
/// A paused retained inline-delivery future can hold the grant's read fence until settlement
/// drives or drops it; revoking first would wait forever for that fence.
async fn settle_child_scope_and_revoke_grant(
    settlement: &SettlementRegistry,
    turn_scope: &Scope,
    root_scope: &Scope,
    child_private_grant: crate::private_results::PrivateResultGrant,
) -> CoreResult<()> {
    let result = settlement.settle_scope_tree(turn_scope, root_scope).await;
    child_private_grant.revoke().await;
    drop(child_private_grant);
    result
}

impl RuntimeCore {
    fn available_roles(&self) -> Vec<AgentRoleInfo> {
        if self.is_shutting_down() || !self.root.config_store().is_startup_frozen() {
            return Vec::new();
        }
        let snapshot = self.root.config();
        let config = match self.read_config_snapshot(&snapshot) {
            Ok(config) => config,
            Err(error) => {
                tracing::error!(error = %error.diagnostic(), "failed to read startup-validated agent runtime config for available roles");
                return Vec::new();
            }
        };
        let roles: Vec<AgentRoleInfo> = config
            .roles
            .iter()
            .filter(|(_, role)| role.scope.allows_subagent())
            .map(|(name, role)| AgentRoleInfo {
                name: name.clone(),
                description: role.description.clone(),
            })
            .collect();
        if roles.is_empty() {
            return vec![AgentRoleInfo {
                name: "task".to_string(),
                description: "General-purpose subagent matching the main agent's model and settings"
                    .to_string(),
            }];
        }
        roles
    }
}

impl RuntimeCore {
    /// Binds a tool-supplied launch handle to the currently active registered invocation.
    ///
    /// A foreground handle must share identity with a live registered handle, belong to the
    /// active tool batch, and exactly match the calling scope's session, agent, turn, rootness,
    /// and inherited launcher linkage. A transferred handle is accepted only through the owning
    /// background task's exact trusted handoff, including sealed or retired originals. This
    /// rejects forged or foreign handles before any child side effects.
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
        let snapshot = candidate.snapshot();
        let expected_parent = crate::tool_presentation::parent_tool_execution_id(parent_scope)?;
        if snapshot.execution_id.is_empty()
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
        let active = if snapshot.status == ToolPresentationStatus::Running {
            session.tool_presentations.active_handle(&candidate)
        } else {
            None
        };
        let active_batch = if active.is_some() {
            current_batch_call_ids(parent_scope, &parent.agent_id)
        } else {
            None
        };
        if let (Some(active), Some(call_ids)) = (active.as_ref(), active_batch.as_ref()) {
            if call_ids.iter().any(|call_id| call_id == &snapshot.call_id) {
                return Ok(active.clone());
            }
        }
        // Transferred work may start before the original acknowledgement row is sealed, after it
        // is sealed, or after its handle was retired from the live registry. Accept it only
        // through the exact trusted handoff registered by the owning background task (owner
        // handle, admission scope, task binding, origin and session/execution identity); never
        // write through a sealed original.
        if session
            .background
            .authorize_transferred_presentation(parent_scope, &parent.agent_id, &candidate)
            .is_some()
        {
            return Ok(candidate);
        }
        if active.is_some() {
            if active_batch.is_none() {
                return Err(CoreError::Config(
                    "presented subagent launch requires an active tool batch".to_string(),
                ));
            }
            return Err(CoreError::Config(
                "presented subagent launch handle does not belong to the active tool batch"
                    .to_string(),
            ));
        }
        Err(CoreError::Config(
            "presented subagent launch handle is not an active invocation".to_string(),
        ))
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
        let admission = self.admit_subagent_work()?;
        if matches!(launch_kind, AgentLaunchKind::Root) {
            return Err(CoreError::Config(
                "subagent launch kind must be builtin, custom, or direct".to_string(),
            ));
        }
        let config = self.read_config_snapshot(&parent_scope.config())?;
        if !config.enable_subagents {
            return Err(CoreError::Config(
                "subagent execution is disabled by agent_runtime configuration".to_string(),
            ));
        }
        // A fresh launch requires a nonblank name before allocating or reserving a child.
        // Spec: AGT-API-05, PROTO-API-06
        let spec = SubagentSpec::try_from(SubagentSpawnHookRequest::from(spec))?;
        if spec.context_mode == ContextMode::SharedWorkspace
            && !config.enable_shared_workspace
        {
            return Err(CoreError::Config(
                "SharedWorkspace subagent admissions are disabled by agent_runtime configuration"
                    .to_string(),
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
        let presets = crate::config_bindings::session_model_presets(&session.meta())?;
        // Reject an invalid requested preset before reserving a child; hook replacements are
        // resolved separately after the trusted launch reservation.
        // Spec: AGT-API-05, PROTO-API-01
        if let Some(selection) = spec.model_override.as_deref().filter(|model| model.starts_with('@')) {
            if spec.provider_override.is_some() || spec.thinking_level.is_some() {
                return Err(CoreError::Config("preset aliases cannot be combined with provider or thinking overrides".to_string()));
            }
            presets.resolve(selection)?;
        }
        // Nested work never acquires its own lease: it must run under the spawning turn's handle
        // (`AGT-API-07`, `PROTO-INV-04`).
        let lease = parent_scope
            .get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE)?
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

        let (child_agent_id, claim) =
            claim_fresh_child_agent_id(&session, &lease, &parent.agent_id).await?;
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
            request: SubagentSpawnHookRequest::from(spec),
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
            Ok(HookOutcome::Continue) => SubagentSpec::try_from(spawn_payload.request)?,
            Ok(HookOutcome::ShortCircuit) => {
                let reason = spawn_payload
                    .deny_reason
                    .unwrap_or_else(|| "subagent spawn denied by hook".to_string());
                return Err(CoreError::Config(reason));
            }
            Err(error) => return Err(error),
        };
        if spec.context_mode == ContextMode::SharedWorkspace
            && !config.enable_shared_workspace
        {
            return Err(CoreError::Config(
                "SharedWorkspace subagent admissions are disabled by agent_runtime configuration"
                    .to_string(),
            ));
        }
        // Spec: AGT-API-05, AGT-ACC-16
        let role_config = match current_role_config(&config, spec.role.as_deref()) {
            None => {
                let role_name = spec.role.as_deref().unwrap_or_default();
                return Err(unknown_child_role_error(&config, role_name));
            }
            Some(role) => role,
        };
        let registered_title = Some(spec.name.clone());
        let task_role =
            spec.role.as_deref() == Some("task") && !has_configured_child_roles(&config);
        let session_model = SessionModelConfig::from_metadata(&session.meta().metadata)?;
        let session_primary = session_model.primary.ok_or_else(|| {
            CoreError::Config(
                "session metadata has no primary model selection".to_string(),
            )
        })?;
        let session_fallbacks = session_model.fallbacks;
        let candidates = resolve_child_models(
            &presets,
            role_config,
            session_primary,
            session_fallbacks,
            spec.provider_override.take(),
            spec.model_override.take(),
            spec.thinking_level.take(),
        )?;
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

        // Monotonic narrowing: a configured role cap intersects the parent even when the role
        // cap is larger; only an explicit request beyond that intersection is rejected.
        let mut allowed_tools = intersect_tool_allowlists(
            parent.allowed_tools.as_deref(),
            role_config.and_then(|role| role.allowed_tools.as_deref()),
        );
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
            workspace_policy: child_policy.as_ref().map(WorkspaceCeiling::from),
        };

        let request = ChildRunRequest {
            child_agent_id,
            child_depth,
            child_context,
            child_policy,
            child_mailbox,
            input: ChildRunInput::Task(spec.task),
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
            fresh_launch: Some(FreshChildLaunch {
                params,
                name: spec.name,
            }),
            limits: recovery::EffectiveExecutionLimits::from_config(&config),
            config,
            prepared_recovery: None,
            restored_execution_metrics: None,
            turn_id: None,
            preacquired_permit: None,
        };
        let participant = self.acquire_worker_lease_participant(&session)?;
        self.run_child_supervised(
            admission,
            participant,
            parent_scope,
            &parent,
            &session,
            claim,
            request,
        )
        .await
    }

    async fn resume_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<SubagentResult> {
        let admission = self.admit_subagent_work()?;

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
        if !config.enable_subagents {
            return Err(CoreError::Config(
                "subagent execution is disabled by agent_runtime configuration".to_string(),
            ));
        }
        let lease = parent_scope
            .get_inherited(&crate::runtime_state::RUNTIME_SESSION_LEASE)?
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
        if registration.context_mode == ContextMode::SharedWorkspace
            && !config.enable_shared_workspace
        {
            return Err(CoreError::Config(
                "SharedWorkspace subagent admissions are disabled by agent_runtime configuration"
                    .to_string(),
            ));
        }
        let claim = ChildExecutionClaim::acquire(Arc::clone(&session), resume.agent_id.clone())?;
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
        let role_config = match current_role_config(&config, registration.role.as_deref()) {
            None => {
                let role_name = registration.role.as_deref().unwrap_or_default();
                return Err(unknown_child_role_error(&config, role_name));
            }
            Some(role) => role,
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
                None => None,
            },
        };
        if params.candidates.is_empty() {
            return Err(CoreError::Config(
                "subagent recovery has no model candidates".to_string(),
            ));
        }
        let child_mailbox = {
            let (capability, revoker) =
                rcode_protocol::SessionDataGrant::new(Arc::clone(&lease));
            let binding = crate::runtime_state::mailbox_binding(&capability, &resume.agent_id);
            let loaded = match binding {
                Ok(binding) => AgentMailbox::load(&binding, mailbox.capacity).await,
                Err(error) => Err(error),
            };
            revoker.revoke();
            Arc::new(loaded?)
        };
        let restored_artifacts = match parent_scope.get_inherited(&keys::SHARED_ARTIFACTS)? {
            Some(session_artifacts) => {
                let (capability, revoker) =
                    rcode_protocol::SessionDataGrant::new(Arc::clone(&lease));
                let mutation = crate::runtime_state::artifact_binding(&capability)?;
                let result =
                    recovery::reconcile_shared_artifacts(&session_artifacts, &shared_artifacts, &mutation)
                        .await;
                revoker.revoke();
                result?;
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
            let hook_request = SubagentSpawnHookRequest {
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
            input: match resume.task {
                Some(task) => ChildRunInput::Task(task),
                None => ChildRunInput::Retry,
            },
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
            fresh_launch: None,
            config,
            prepared_recovery: None,
            restored_execution_metrics: None,
            turn_id: None,
            preacquired_permit: None,
        };
        let participant = self.acquire_worker_lease_participant(&session)?;
        self.run_child_supervised(
            admission,
            participant,
            parent_scope,
            &parent,
            &session,
            claim,
            request,
        )
        .await
    }

    /// Continuation entry: stays on the caller's task and owns its claim inline.
    async fn run_child(
        &self,
        parent_scope: &Scope,
        parent: &AgentContextState,
        session: &Arc<crate::runtime::SessionHandle>,
        lease: &Arc<dyn rcode_protocol::SessionLease>,
        claim: ChildExecutionClaim,
        request: ChildRunRequest,
    ) -> CoreResult<SubagentResult> {
        let settled_agent_id = request.child_agent_id.clone();
        let mut scopes = ChildExecutionScopes::default();
        let result = self
            .run_child_inner(parent_scope, parent, session, lease, request, &mut scopes)
            .await;
        // The execution claim is dropped before notifying the wake scheduler so pending reports
        // can be reconsidered once the child is idle.
        drop(claim);
        let runtime = self.this();
        // Any permit held by this execution has been released by now (including preacquired
        // continuation permits); re-evaluate child wakes that were deferred on quota.
        crate::injection_wake::reconsider_pending_children(&runtime, session).await;
        crate::injection_wake::owner_settled(&runtime, session, &settled_agent_id).await;
        result
    }

    /// Runs one fresh or explicitly resumed child in an independent supervised Tokio task.
    ///
    /// The spawned task owns the admission guard, shared-lease participant, execution claim and
    /// child lifecycle; the caller awaits its result behind a drop guard that cancels supervision
    /// instead of detaching or aborting the child (`AGT-API-05`, `AGT-ACC-47`, `AGT-DEC-17`).
    async fn run_child_supervised(
        &self,
        admission: AdmissionGuard,
        participant: SessionLeaseParticipant,
        parent_scope: &Scope,
        parent: &AgentContextState,
        session: &Arc<crate::runtime::SessionHandle>,
        claim: ChildExecutionClaim,
        request: ChildRunRequest,
    ) -> CoreResult<SubagentResult> {
        let runtime = self.this();
        let lease = Arc::clone(participant.lease());
        let parent_scope = parent_scope.clone();
        let parent = parent.clone();
        let session = Arc::clone(session);
        let settled_agent_id = request.child_agent_id.clone();
        // Register the strict-ancestry abandonment barrier before spawning so ancestor drains
        // that start after waiter drop can observe and await this child's settlement.
        let settlement_registry = parent_scope
            .service::<SettlementRegistry>()
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent execution requires the turn's settlement registry".to_string(),
                )
            })?;
        let barrier =
            settlement_registry.register_child_abandonment(&settled_agent_id, &parent_scope);
        // A child token inherits parent/session scope cancellation without propagating upward;
        // the waiter drop guard marks abandonment before cancelling supervision.
        let supervision_token = parent_scope.cancellation().child_token();
        let guard_token = supervision_token.clone();
        let barrier_for_guard = barrier.clone();
        let waiter_guard = SupervisionCancelGuard {
            cancel: Some(Box::new(move || {
                barrier_for_guard.mark_abandoned();
                guard_token.cancel();
            })),
        };

        let mut task = tokio::spawn(async move {
            let mut scopes = ChildExecutionScopes::default();
            // Bound in a block so dropping/panicking the inner future also drops its enrolled
            // `ChildRecoverySettlement` and `ChildDiagnostic` handles (marking them Abandoned)
            // before the outer task starts abandonment settlement.
            let completed = {
                let inner = runtime.run_child_inner(
                    &parent_scope,
                    &parent,
                    &session,
                    &lease,
                    request,
                    &mut scopes,
                );
                tokio::select! {
                    biased;
                    _ = supervision_token.cancelled() => None,
                    result = AssertUnwindSafe(inner).catch_unwind() => Some(result),
                }
            };

            let cleanup_result: CoreResult<()> =
                if !matches!(&completed, Some(Ok(Ok(_)))) {
                    barrier.mark_abandoned();
                    if let Some(child_scope) = scopes.child_scope.as_ref() {
                        child_scope.cancel();
                    }
                    let cleanup = async {
                        let settle_result =
                            if let Some(child_scope) = scopes.child_scope.as_ref() {
                                if let Some(settlement) =
                                    parent_scope.service::<SettlementRegistry>()
                                {
                                    match scopes.grant.take() {
                                        Some(grant) => {
                                            settle_child_scope_and_revoke_grant(
                                                &settlement,
                                                child_scope,
                                                &runtime.root,
                                                grant,
                                            )
                                            .await
                                        }
                                        None => settlement
                                            .settle_scope_tree(child_scope, &runtime.root)
                                            .await,
                                    }
                                } else {
                                    Ok(())
                                }
                            } else {
                                if let Some(grant) = scopes.grant.take() {
                                    grant.revoke().await;
                                }
                                Ok(())
                            };
                        // Keep the execution generation current through durable abandonment
                        // recovery settlement and release it only after subtree settlement.
                        if let Some(turn_scope) = scopes.turn_scope.as_ref() {
                            recovery::release_recovery_generation(turn_scope);
                        }
                        settle_result
                    };
                    match AssertUnwindSafe(cleanup).catch_unwind().await {
                        Ok(result) => result,
                        Err(_) => Err(CoreError::External {
                            extension: crate::SOURCE.to_string(),
                            message: "supervised child abandonment settlement panicked"
                                .to_string(),
                        }),
                    }
                } else {
                    Ok(())
                };
            drop(scopes);

            let result = match completed {
                Some(Ok(Ok(result))) => Ok(result),
                Some(Ok(Err(error))) => Err(error),
                Some(Err(_)) => {
                    tracing::error!(
                        agent = %settled_agent_id.0,
                        "supervised child execution panicked"
                    );
                    Err(CoreError::External {
                        extension: crate::SOURCE.to_string(),
                        message: format!(
                            "supervised child execution panicked: agent {}",
                            settled_agent_id.0
                        ),
                    })
                }
                None => Err(CoreError::Cancelled),
            };

            // Claim drops after normal or abandonment settlement; the abandonment barrier
            // signals only after claim release so drains and resumes never race a live claim.
            drop(claim);
            barrier.complete(cleanup_result);
            crate::injection_wake::reconsider_pending_children(&runtime, &session).await;
            crate::injection_wake::owner_settled(&runtime, &session, &settled_agent_id).await;
            // Participant and admission guard are released last, after all settlement work.
            if let Err(error) = participant.release().await {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "failed to release supervised child lease participant"
                );
            }
            drop(admission);
            result
        });

        // Dropping this waiter future drops `task` (detaching, never aborting the task) and then
        // runs `waiter_guard`, cancelling supervision while the task settles under its lease.
        let joined = (&mut task).await;
        waiter_guard.disarm();
        match joined {
            Ok(result) => result,
            Err(error) => Err(CoreError::External {
                extension: crate::SOURCE.to_string(),
                message: format!("supervised child task failed to complete: {error}"),
            }),
        }
    }

    async fn run_child_inner(
        &self,
        parent_scope: &Scope,
        parent: &AgentContextState,
        session: &Arc<crate::runtime::SessionHandle>,
        lease: &Arc<dyn rcode_protocol::SessionLease>,
        request: ChildRunRequest,
        scopes: &mut ChildExecutionScopes,
    ) -> CoreResult<SubagentResult> {
        let ChildRunRequest {
            child_agent_id,
            child_depth,
            child_context,
            child_policy,
            child_mailbox,
            input,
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
            fresh_launch,
            limits,
            config,
            prepared_recovery,
            restored_execution_metrics,
            turn_id,
            preacquired_permit,
        } = request;
        let report_continuation = input.is_report_continuation();
        let task_text = input.task();
        self.hydrate_restored_session_with_lease(session, lease)
            .await?;
        let Some(initial_candidate) = candidates.first() else {
            return Err(CoreError::Config(
                "subagent execution requires at least one model candidate".to_string(),
            ));
        };
        let initial_provider = initial_candidate.provider.clone();
        let initial_model = initial_candidate.model.clone();

        let turn_id =
            turn_id.unwrap_or_else(|| TurnId::new(format!("turn-{}", Uuid::new_v4())));
        let registry = parent_scope.service::<ToolRegistry>();
        let display_guard = session.child_displays.begin(
            &session.session_id,
            child_agent_id.clone(),
            task_text.map(task_summary),
            turn_id.clone(),
            None,
            retained_history.as_deref().unwrap_or(&[]),
            retained_history.is_some(),
            registry.as_deref(),
        );
        if let Some(candidate) = presentation.as_ref() {
            // Bind only the exact active validated launch handle matching the child launch
            // identity; the handle retains all preview authority. A transferred launch may carry
            // a sealed/backgrounded original whose preview is already closed, so never write to it.
            if candidate.snapshot().status == ToolPresentationStatus::Running {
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

        if parent_scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let permit = match preacquired_permit {
            Some(permit) => permit,
            None => acquire_child_quota_permit(parent_scope, session, parent.depth).await?,
        };

        if record_resume_recency {
            let _ = lease
                .record_child_resume(&child_agent_id, now_ms())
                .await?;
        }

        let child_scope = parent_scope.fork();
        child_scope.set_local(&keys::AGENT_CONTEXT, child_context.clone());
        let child_private_grant = crate::private_results::install_agent_grant(
            &child_scope,
            Arc::clone(lease),
            &child_context,
        );
        scopes.child_scope = Some(child_scope.clone());
        scopes.grant = Some(child_private_grant);
        child_scope.register_service(Arc::new(crate::volatile::AgentPromptBindings::new()))?;
        // Never expose the parent's accepted tool epoch to a new child. This empty marker is
        // not an accepted binding; the child must accept its own candidate before a tool batch.
        if parent_scope
            .get_inherited::<rcode_protocol::ToolCacheEpoch>(&keys::TOOL_CACHE_EPOCH)?
            .is_some()
        {
            child_scope.set_local(
                &keys::TOOL_CACHE_EPOCH,
                rcode_protocol::ToolCacheEpoch::new(0, 0, Vec::new())?,
            );
        }
        if let Some(primary) = candidates.first() {
            child_scope.set_local(&keys::TOOL_PRIMARY_MODEL, primary.clone());
        }
        child_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&child_mailbox));
        // Carry the same handle explicitly into the child scope; the child never re-acquires it.
        child_scope.set_local(&crate::runtime_state::RUNTIME_SESSION_LEASE, Arc::clone(lease));
        crate::tool_presentation::install_parent_tool_execution_id(
            &child_scope,
            parent_tool_execution_id,
        );
        display_guard.attach(&child_scope);
        if let Some(policy) = &child_policy {
            child_scope.set_local(&keys::WORKSPACE_POLICY, policy.clone());
        }
        let share_artifacts = child_context.context_mode != ContextMode::SharedWorkspace
            || config.enable_shared_workspace;
        if share_artifacts {
            if let Some(artifacts) = parent_scope.get_inherited(&keys::SHARED_ARTIFACTS)? {
                child_scope.set_local(&keys::SHARED_ARTIFACTS, artifacts);
            } else if let Some(artifacts) = restored_artifacts {
                child_scope.set_local(&keys::SHARED_ARTIFACTS, artifacts);
            }
        }

        if let Some(FreshChildLaunch { params, name }) = fresh_launch {
            let fork = if matches!(
                child_context.context_mode,
                ContextMode::ForkedSnapshot
            ) {
                let call_ids = crate::settlement::validated_fork_call_ids(
                    parent_scope,
                    &parent.agent_id,
                    lease,
                )
                .await?;
                Some((&parent.agent_id, call_ids))
            } else {
                None
            };
            let registered = lease
                .register_named_child_conversation(
                    &ChildConversation {
                        child_agent_id: child_agent_id.clone(),
                        parent_agent_id: parent.agent_id.clone(),
                        role: child_context.role.clone(),
                        title: Some(name),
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
        }

        let turn_scope = child_scope.fork_pinned();
        scopes.turn_scope = Some(turn_scope.clone());
        install_execution_state(&turn_scope)?;
        let child_recovery = settlement.enroll_child_recovery(&turn_scope, &child_agent_id);
        let execution_metrics = match restored_execution_metrics {
            Some(metrics) => metrics,
            None => ExecutionMetrics::child(
                child_agent_id.clone(),
                turn_id.clone(),
                parent_scope.get_inherited(&EXECUTION_METRICS)?.as_ref(),
                session.session_id.clone(),
                Arc::clone(&self.active_turn_intervals),
            ),
        };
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
        if task_text.is_some() {
            display_guard.set_input_anchor(input_anchor.as_ref().ok().cloned());
        }
        let mut prompt_cache = PromptCacheExecution::new(child_agent_id.clone());
        // Install the recovery owner (and its mailbox snapshot ownership) before the live mailbox
        // becomes routable, so a hard drop cannot lose accepted inbox deliveries. An autonomous
        // report continuation already prepared and generation-fenced its recovery execution.
        let prepared_recovery = match prepared_recovery {
            Some(execution) => {
                execution.install(&turn_scope);
                Ok(execution)
            }
            None => {
                recovery::prepare_child_execution(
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
                .await
            }
        };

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
            if launch_snapshot.status == ToolPresentationStatus::Running {
                presentation.add_child(child_agent_id.clone());
                if let Some(title) = title.as_deref() {
                    if launch_snapshot.title != title {
                        presentation.configure(ToolPresentationHints {
                            mode: launch_snapshot.mode,
                            title: Some(title.to_string()),
                            target: launch_snapshot.target.clone(),
                            summary: None,
                        });
                    }
                }
                let updated = presentation.snapshot();
                if updated.revision > launch_snapshot.revision {
                    crate::tool_presentation::publish_updated(parent_scope, updated).await;
                }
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
                task_summary: task_text.map(task_summary).unwrap_or_default(),
                operation_id: operation_id.clone(),
            },
        )
        .await;

        let run = async {
            if report_continuation {
                self.execute_subagent_report_turn(
                    &turn_scope,
                    session,
                    &child_context,
                    &config,
                    &turn_id,
                    candidates,
                    temperature,
                    max_tokens,
                    limits,
                    system_prompt,
                    lease,
                    &mut prompt_cache,
                    &execution_metrics,
                    prepared_recovery,
                )
                .await
            } else {
                self.execute_subagent_turn(
                    &turn_scope,
                    session,
                    &child_context,
                    &config,
                    &turn_id,
                    task_text,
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
                )
                .await
            }
        };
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
        let normal_settle = match scopes.grant.take() {
            Some(grant) => {
                settle_child_scope_and_revoke_grant(
                    &settlement,
                    &turn_scope,
                    &self.root,
                    grant,
                )
                .await
            }
            None => {
                settlement
                    .settle_scope_tree(&turn_scope, &self.root)
                    .await
            }
        };
        if let Err(error) = normal_settle {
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
            tracing::error!(error = %error.diagnostic(), "failed to persist agent recovery state");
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
        // Terminal recovery and descendant settlement are complete; retire this execution's
        // recovery generation even while a descendant/background scope still retains clones of
        // the child turn scope.
        recovery::release_recovery_generation(&turn_scope);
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
            tracing::warn!(error = %error.diagnostic(), "agent.after_subagent_complete hook chain failed");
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

        Ok(result)
    }
}

#[derive(Default)]
struct ChildExecutionScopes {
    child_scope: Option<Scope>,
    turn_scope: Option<Scope>,
    grant: Option<crate::private_results::PrivateResultGrant>,
}

/// Cancels supervision if the caller's waiter future is dropped before receiving the result.
struct SupervisionCancelGuard {
    cancel: Option<Box<dyn FnOnce() + Send>>,
}

impl Drop for SupervisionCancelGuard {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }
}

impl SupervisionCancelGuard {
    fn disarm(mut self) {
        drop(self.cancel.take());
    }
}

/// Lifecycle outcome of one autonomous child report continuation dispatch attempt.
///
/// Spec: AGT-API-04, AGT-API-05
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportContinuationOutcome {
    /// The child/owner is busy (active claim or active management wait); re-evaluate on actual
    /// settlement rather than retrying on a timer.
    Busy,
    /// No continuation ran and the report remains durable; Wake may drop this dispatch attempt
    /// without spinning.
    Skipped,
    /// Configuration disables this child execution; the report and pending wake stay durable
    /// until a later configuration enable re-evaluates them without timer retries.
    Deferred,
    /// `run_child` was invoked; the request boundary owns history ingestion or the run failed
    /// before a provider request and must not be retried on a timer.
    Attempted,
}

struct ChildReportContinuationPlan {
    registration: ChildConversation,
    record: AgentRecovery,
    params: ChildLaunchParams,
    mailbox: AgentMailboxSnapshot,
    parent: AgentContextState,
    child_context: AgentContextState,
    child_policy: Option<WorkspacePolicy>,
    parent_policy: Option<WorkspacePolicy>,
    config: crate::config::AgentRuntimeConfig,
}

fn continuation_denied(
    agent_id: &AgentId,
    reason: &str,
) -> CoreResult<Option<ChildReportContinuationPlan>> {
    tracing::warn!(
        agent = %agent_id.0,
        reason,
        "child report continuation unauthorized"
    );
    Ok(None)
}

fn has_configured_child_roles(config: &crate::config::AgentRuntimeConfig) -> bool {
    config
        .roles
        .values()
        .any(|role| role.scope.allows_subagent())
}

fn configured_child_role<'a>(
    config: &'a crate::config::AgentRuntimeConfig,
    name: &str,
) -> Option<&'a crate::config::AgentRoleConfig> {
    config
        .roles
        .get(name)
        .filter(|role| role.scope.allows_subagent())
}

fn unknown_child_role_error(
    config: &crate::config::AgentRuntimeConfig,
    name: &str,
) -> CoreError {
    if has_configured_child_roles(config) {
        CoreError::Config(format!("unknown subagent role '{name}'"))
    } else {
        CoreError::Config(format!(
            "unknown subagent role '{name}'; only 'task' is available"
        ))
    }
}

fn current_role_config<'a>(
    config: &'a crate::config::AgentRuntimeConfig,
    role: Option<&str>,
) -> Option<Option<&'a crate::config::AgentRoleConfig>> {
    match role {
        None => Some(None),
        Some("task") if !has_configured_child_roles(config) => Some(None),
        Some(name) => configured_child_role(config, name).map(Some),
    }
}

/// Reserves one quota permit for a fresh spawn/resume using its existing depth policy.
async fn acquire_child_quota_permit(
    parent_scope: &Scope,
    session: &Arc<SessionHandle>,
    parent_depth: u32,
) -> CoreResult<QuotaPermit> {
    // One shared per-session permit pool (`AGT-API-05`, `AGT-ACC-03`, `AGT-DEC-03`).
    // A main-agent spawn waits without holding a permit; a nested spawn must never wait while
    // its parent holds one, so it fails fast when the session quota is saturated.
    if parent_depth == 0 {
        let mut wakeup = session.quota.subscribe();
        loop {
            if let Some(permit) = session.quota.try_acquire() {
                if parent_scope.cancellation().is_cancelled() {
                    drop(permit);
                    return Err(CoreError::Cancelled);
                }
                return Ok(permit);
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
    }
    let limit = session.quota.limit();
    session
        .quota
        .try_acquire()
        .ok_or_else(|| CoreError::LimitExceeded {
            resource: "concurrent_subagents".to_string(),
            limit,
        })
}

/// Immediate quota reservation for an autonomous report continuation before any recovery
/// mutation; unavailable quota is deferred (`Busy`) until a permit release re-evaluates wakes.
enum ContinuationPermitReservation {
    Acquired(QuotaPermit),
    Unavailable,
    Cancelled,
}

fn try_reserve_continuation_permit(
    session: &Arc<SessionHandle>,
    scope: &Scope,
) -> ContinuationPermitReservation {
    if scope.cancellation().is_cancelled() || session.scope.cancellation().is_cancelled() {
        return ContinuationPermitReservation::Cancelled;
    }
    let Some(permit) = session.quota.try_acquire() else {
        return ContinuationPermitReservation::Unavailable;
    };
    if scope.cancellation().is_cancelled() || session.scope.cancellation().is_cancelled() {
        drop(permit);
        return ContinuationPermitReservation::Cancelled;
    }
    ContinuationPermitReservation::Acquired(permit)
}

/// Authorizes one idle child's autonomous report continuation from stored lineage and current
/// permissions while preserving the original narrowed model candidates and ceilings.
///
/// Spec: AGT-API-05, PROTO-API-06, PROTO-INV-02
async fn plan_child_report_continuation(
    runtime: &RuntimeCore,
    handle: &Arc<SessionHandle>,
    lease: &Arc<dyn rcode_protocol::SessionLease>,
    scope: &Scope,
    registration: ChildConversation,
) -> CoreResult<Option<ChildReportContinuationPlan>> {
    let agent_id = registration.child_agent_id.clone();
    if agent_id == handle.agent_id || registration.parent_agent_id == agent_id {
        return continuation_denied(&agent_id, "invalid child identity or parent");
    }
    let Some(loaded) =
        recovery::load_child_recovery(lease, &handle.session_id, &agent_id).await?
    else {
        return continuation_denied(&agent_id, "missing child recovery record");
    };
    let LoadedChildRecovery {
        record,
        params,
        mailbox,
        shared_artifacts: _,
    } = loaded;
    if record.launch_kind == AgentLaunchKind::Root
        || record.parent_agent_id.as_ref() != Some(&registration.parent_agent_id)
        || record.role != registration.role
        || record.context_mode != registration.context_mode
        || record.depth == 0
        || params.kind != record.launch_kind
        || params.parent_agent_id != registration.parent_agent_id
        || params.depth != record.depth
        || params.role != registration.role
        || params.context_mode != registration.context_mode
        || params.candidates.is_empty()
    {
        return continuation_denied(&agent_id, "stored child lineage or settings mismatch");
    }
    let config = runtime.read_config_snapshot(&scope.config())?;
    if record.depth > config.max_subagent_depth {
        return continuation_denied(&agent_id, "current subagent depth limit");
    }
    let root = handle
        .agent_scope
        .get_local(&keys::AGENT_CONTEXT)?
        .ok_or_else(|| {
            CoreError::Config("session root agent context is missing".to_string())
        })?;
    if root.session_id != handle.session_id
        || root.agent_id != handle.agent_id
        || root.parent_agent_id.is_some()
        || root.depth != 0
    {
        return Err(CoreError::Config(
            "session root agent context is invalid".to_string(),
        ));
    }

    // Walk every registered ancestor up to the exact session root and validate each stored
    // parent/child link before trusting any stored ceiling.
    let mut ancestors: Vec<(ChildConversation, LoadedChildRecovery)> = Vec::new();
    let mut visited = HashSet::new();
    visited.insert(agent_id.clone());
    let mut current = registration.parent_agent_id.clone();
    while current != handle.agent_id {
        if !visited.insert(current.clone()) {
            return continuation_denied(&agent_id, "child lineage cycle");
        }
        let Some(anc_reg) = lease.load_child_conversation(&current).await? else {
            return continuation_denied(&agent_id, "missing parent registration");
        };
        if anc_reg.child_agent_id != current || anc_reg.parent_agent_id == current {
            return continuation_denied(&agent_id, "invalid parent registration");
        }
        let Some(anc_loaded) =
            recovery::load_child_recovery(lease, &handle.session_id, &current).await?
        else {
            return continuation_denied(&agent_id, "missing parent recovery record");
        };
        let anc_record = &anc_loaded.record;
        if anc_record.launch_kind == AgentLaunchKind::Root
            || anc_record.parent_agent_id.as_ref() != Some(&anc_reg.parent_agent_id)
            || anc_record.role != anc_reg.role
            || anc_record.context_mode != anc_reg.context_mode
            || anc_record.depth == 0
            || anc_loaded.params.kind != anc_record.launch_kind
            || anc_loaded.params.parent_agent_id != anc_reg.parent_agent_id
            || anc_loaded.params.depth != anc_record.depth
            || anc_loaded.params.role != anc_record.role
            || anc_loaded.params.context_mode != anc_record.context_mode
        {
            return continuation_denied(&agent_id, "parent lineage mismatch");
        }
        let next = anc_reg.parent_agent_id.clone();
        ancestors.push((anc_reg, anc_loaded));
        current = next;
    }
    ancestors.reverse();
    let expected_depth = u32::try_from(ancestors.len())
        .ok()
        .and_then(|len| len.checked_add(1));
    if expected_depth != Some(record.depth) {
        return continuation_denied(&agent_id, "lineage depth mismatch");
    }
    for (index, (_, loaded)) in ancestors.iter().enumerate() {
        let expected = u32::try_from(index + 1).ok();
        if expected != Some(loaded.record.depth) {
            return continuation_denied(&agent_id, "parent depth mismatch");
        }
    }

    // Current permissions narrow, and never widen, the recorded original ceilings through the
    // exact ancestor chain and the currently configured roles.
    let mut effective_allowed = root.allowed_tools.clone();
    let mut effective_policy = handle.agent_scope.get_inherited(&keys::WORKSPACE_POLICY)?;
    let mut parent = root;
    for (anc_reg, anc_loaded) in &ancestors {
        let Some(role_config) =
            current_role_config(&config, anc_loaded.record.role.as_deref())
        else {
            return continuation_denied(&agent_id, "parent role unavailable");
        };
        effective_allowed = intersect_tool_allowlists(
            effective_allowed.as_deref(),
            anc_loaded.params.allowed_tools.as_deref(),
        );
        if let Some(role) = role_config {
            effective_allowed = intersect_tool_allowlists(
                effective_allowed.as_deref(),
                role.allowed_tools.as_deref(),
            );
        }
        effective_policy = match effective_policy.as_ref() {
            Some(parent_policy) => match resume_child_workspace_policy(
                parent_policy,
                anc_loaded.params.workspace_policy.as_ref(),
            ) {
                Ok(policy) => policy,
                Err(_) => {
                    return continuation_denied(
                        &agent_id,
                        "parent workspace policy unavailable",
                    )
                }
            },
            None => None,
        };
        parent = AgentContextState {
            session_id: handle.session_id.clone(),
            agent_id: anc_reg.child_agent_id.clone(),
            parent_agent_id: Some(anc_reg.parent_agent_id.clone()),
            depth: anc_loaded.record.depth,
            context_mode: anc_reg.context_mode,
            role: anc_reg.role.clone(),
            allowed_tools: effective_allowed.clone(),
        };
    }
    let Some(role_config) = current_role_config(&config, record.role.as_deref()) else {
        return continuation_denied(&agent_id, "child role unavailable");
    };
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
    let child_policy = match effective_policy.as_ref() {
        Some(policy) => match resume_child_workspace_policy(
            policy,
            params.workspace_policy.as_ref(),
        ) {
            Ok(policy) => policy,
            Err(_) => {
                return continuation_denied(&agent_id, "child workspace policy unavailable")
            }
        },
        None => None,
    };
    let child_context = AgentContextState {
        session_id: handle.session_id.clone(),
        agent_id: agent_id.clone(),
        parent_agent_id: Some(registration.parent_agent_id.clone()),
        depth: record.depth,
        context_mode: registration.context_mode,
        role: registration.role.clone(),
        allowed_tools,
    };
    Ok(Some(ChildReportContinuationPlan {
        registration,
        record,
        params,
        mailbox,
        parent,
        child_context,
        child_policy,
        parent_policy: effective_policy,
        config,
    }))
}

/// Runs one autonomous continuation for an idle completed child over durable report rows.
///
/// Called by the wake scheduler after its trailing-edge timer; never creates synthetic user or
/// tool input, never consumes retry budget, and never redirects a child report to its parent.
/// Spec: AGT-API-04, AGT-API-05, PROTO-API-06
pub(crate) async fn continue_report(
    runtime: Arc<RuntimeCore>,
    handle: Arc<SessionHandle>,
    agent_id: AgentId,
) -> CoreResult<ReportContinuationOutcome> {
    if agent_id == handle.agent_id
        || runtime.is_shutting_down()
        || runtime.admission.sealed()
        || runtime.ensure_activated().is_err()
        || handle.scope.cancellation().is_cancelled()
    {
        return Ok(ReportContinuationOutcome::Skipped);
    }
    let config = runtime.read_config_snapshot(&handle.scope.config())?;
    if !config.enable_subagents {
        return Ok(ReportContinuationOutcome::Deferred);
    }
    // Busy children are left to their active execution's own settlement; never mark history on
    // Busy because that execution may still receive the report at its next request boundary.
    let Some(claim) = ChildExecutionClaim::try_acquire(Arc::clone(&handle), agent_id.clone()) else {
        return Ok(ReportContinuationOutcome::Busy);
    };
    let scope = handle
        .agent_scope
        .fork_with_pinned_config(runtime.session_current_snapshot(&handle));
    run_continuation_with_lease(
        &runtime,
        &handle,
        &agent_id,
        &scope,
        claim,
    )
    .await
}

async fn run_continuation_with_lease(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    agent_id: &AgentId,
    scope: &Scope,
    claim: ChildExecutionClaim,
) -> CoreResult<ReportContinuationOutcome> {
    match runtime
        .ensure_session_settings_initialized(handle, scope.config(), scope)
        .await
    {
        Ok(()) => {}
        Err(CoreError::Cancelled) => return Ok(ReportContinuationOutcome::Skipped),
        Err(error) => return Err(error),
    }
    let participant = match runtime
        .acquire_autonomous_lease_participant(handle, scope)
        .await
    {
        Ok(participant) => participant,
        Err(CoreError::Cancelled) => return Ok(ReportContinuationOutcome::Skipped),
        Err(error) => return Err(error),
    };
    let lease = Arc::clone(participant.lease());
    let result = continue_report_with_lease(runtime, handle, agent_id, scope, &lease, claim).await;
    let release = participant.release().await;
    match (result, release) {
        (Ok(outcome), Ok(())) => Ok(outcome),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), _) => Err(error),
    }
}

fn permanent_continuation_denial(
    error: CoreError,
) -> CoreResult<ReportContinuationOutcome> {
    match error {
        CoreError::Config(_) => Ok(ReportContinuationOutcome::Skipped),
        other => Err(other),
    }
}

async fn continue_report_with_lease(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    agent_id: &AgentId,
    scope: &Scope,
    lease: &Arc<dyn rcode_protocol::SessionLease>,
    claim: ChildExecutionClaim,
) -> CoreResult<ReportContinuationOutcome> {
    let config = runtime.read_config_snapshot(&scope.config())?;
    if !config.enable_subagents {
        return Ok(ReportContinuationOutcome::Deferred);
    }
    if !crate::injection_wake::should_run_continuation(handle, agent_id) {
        let pending = crate::injection_wake::pending_reports(handle, agent_id);
        return Ok(if pending.is_empty() {
            ReportContinuationOutcome::Skipped
        } else {
            ReportContinuationOutcome::Busy
        });
    }
    let history = lease.load_messages(agent_id).await?;
    let confirmed_reports = crate::injection_wake::pending_reports(handle, agent_id);
    // History is marked ingested only by the request boundary in `execute_loop_inner`, after
    // recovery/history validation and immediately before provider dispatch. Marking it here
    // would erase Wake's pending group on any early denial or retryable failure.
    if validate_tool_history(&history).is_err() {
        return Ok(ReportContinuationOutcome::Skipped);
    }
    if confirmed_reports.is_empty() {
        return Ok(ReportContinuationOutcome::Skipped);
    }
    if confirmed_reports.iter().any(|report| {
        report.origin.session_id != handle.session_id
            || report.origin.agent_id != *agent_id
            || report.origin.is_root
            || report.status == rcode_protocol::BgTaskStatus::OutcomeUnknown
    }) {
        return Ok(ReportContinuationOutcome::Skipped);
    }
    let Some(registration) = lease.load_child_conversation(agent_id).await? else {
        return Ok(ReportContinuationOutcome::Skipped);
    };
    if registration.child_agent_id != *agent_id {
        return Ok(ReportContinuationOutcome::Skipped);
    }
    if registration.context_mode == ContextMode::SharedWorkspace
        && !config.enable_shared_workspace
    {
        return Ok(ReportContinuationOutcome::Deferred);
    }
    let plan = match plan_child_report_continuation(runtime, handle, lease, scope, registration)
        .await
    {
        Ok(Some(plan)) => plan,
        Ok(None) => return Ok(ReportContinuationOutcome::Skipped),
        Err(error) => return permanent_continuation_denial(error),
    };
    let ChildReportContinuationPlan {
        registration,
        record,
        params,
        mailbox,
        parent,
        child_context,
        child_policy,
        parent_policy,
        config,
    } = plan;

    let lineage = match recovery::report_continuation_lineage(lease, &handle.session_id, agent_id)
        .await
    {
        Ok(lineage) => lineage,
        Err(error) => return permanent_continuation_denial(error),
    };
    let turn_id = TurnId::new(format!("turn-{}", Uuid::new_v4()));
    let execution_metrics = ExecutionMetrics::restored_child(
        agent_id.clone(),
        turn_id.clone(),
        handle.session_id.clone(),
        lineage.root_record_id,
        lineage.parent_record_id,
        lineage.parent_agent_id,
        lineage.root_reply_ordinal_seed,
        Arc::clone(&runtime.active_turn_intervals),
    );
    let record_id = execution_metrics.execution_record_id().to_string();
    let child_mailbox = {
        let (capability, revoker) =
            rcode_protocol::SessionDataGrant::new(Arc::clone(lease));
        let binding = crate::runtime_state::mailbox_binding(&capability, agent_id);
        let loaded = match binding {
            Ok(binding) => AgentMailbox::load(&binding, mailbox.capacity).await,
            Err(error) => Err(error),
        };
        revoker.revoke();
        Arc::new(loaded?)
    };

    // The continuation executes under a fresh pinned scope carrying the reconstructed exact
    // direct-parent context and current effective policy.
    let parent_scope = scope.clone();
    parent_scope.set_local(&keys::AGENT_CONTEXT, parent.clone());
    if let Some(policy) = parent_policy.as_ref() {
        parent_scope.set_local(&keys::WORKSPACE_POLICY, policy.clone());
    }
    parent_scope.register_service(Arc::new(TurnOperationContext {
        operation_id: None,
        source: OperationSource::Internal,
    }))?;
    let settlement = crate::settlement::install_root_state(
        &parent_scope,
        Some(Arc::clone(&handle.tool_presentations)),
        Some(Arc::clone(&handle.background)),
    )?;
    // Reserve quota before changing recovery state; unavailable quota leaves the child in its
    // terminal recovered state and wakes re-evaluate on permit release.
    let permit = match try_reserve_continuation_permit(handle, scope) {
        ContinuationPermitReservation::Acquired(permit) => permit,
        ContinuationPermitReservation::Cancelled => return Ok(ReportContinuationOutcome::Skipped),
        ContinuationPermitReservation::Unavailable => {
            return Ok(ReportContinuationOutcome::Busy)
        }
    };
    // Prepare on a sibling scratch scope so its installed recovery execution is not inherited as
    // this child's ancestor; run_child installs the returned execution locally on its turn scope.
    let recovery_scope = handle.agent_scope.fork();
    let prepared_recovery = match recovery::prepare_report_continuation(
        lease,
        &recovery_scope,
        &handle.session_id,
        agent_id,
        Arc::clone(&child_mailbox),
        &confirmed_reports,
        &turn_id,
        &record_id,
    )
    .await
    {
        Ok(execution) => execution,
        Err(error) => {
            drop(permit);
            crate::injection_wake::reconsider_pending_children(runtime, handle).await;
            return permanent_continuation_denial(error);
        }
    };
    let limits = recovery::EffectiveExecutionLimits::from_settings(&record.settings);
    let request = ChildRunRequest {
        child_agent_id: agent_id.clone(),
        child_depth: record.depth,
        child_context,
        child_policy,
        child_mailbox,
        input: ChildRunInput::ReportContinuation,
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
        presentation: None,
        parent_tool_execution_id: None,
        operation_id: None,
        source: OperationSource::Internal,
        record_resume_recency: false,
        restored_artifacts: None,
        retained_history: Some(history),
        fresh_launch: None,
        limits,
        config,
        prepared_recovery: Some(prepared_recovery),
        restored_execution_metrics: Some(execution_metrics),
        turn_id: Some(turn_id.clone()),
        preacquired_permit: Some(permit),
    };
    let outcome = runtime
        .run_child(&parent_scope, &parent, handle, lease, claim, request)
        .await;
    let settled = settlement.settle_all(&runtime.root).await;
    match (outcome, settled) {
        (Ok(_), Ok(())) => Ok(ReportContinuationOutcome::Attempted),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
    }
}

/// What starts one child execution over its committed history.
#[derive(Clone, Debug)]
enum ChildRunInput {
    /// A spawn or explicit resume task message (already authorized before dismissal).
    Task(String),
    /// An input-free retry of the latest interrupted request.
    Retry,
    /// An autonomous report-only continuation over durable report rows.
    ReportContinuation,
}

impl ChildRunInput {
    fn task(&self) -> Option<&str> {
        match self {
            Self::Task(task) => Some(task),
            Self::Retry | Self::ReportContinuation => None,
        }
    }

    fn is_report_continuation(&self) -> bool {
        matches!(self, Self::ReportContinuation)
    }
}

/// Validated identity and parameters of a fresh launch, admitted atomically before recovery.
struct FreshChildLaunch {
    params: ChildLaunchParams,
    name: String,
}

struct ChildRunRequest {
    child_agent_id: AgentId,
    child_depth: u32,
    child_context: AgentContextState,
    child_policy: Option<WorkspacePolicy>,
    child_mailbox: Arc<AgentMailbox>,
    input: ChildRunInput,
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
    fresh_launch: Option<FreshChildLaunch>,
    limits: recovery::EffectiveExecutionLimits,
    config: crate::config::AgentRuntimeConfig,
    /// Pre-bound recovery execution for an autonomous report continuation.
    prepared_recovery: Option<RecoveryExecution>,
    /// Restored-lineage execution metrics for an autonomous report continuation.
    restored_execution_metrics: Option<ExecutionMetrics>,
    /// Continuation turn identity shared by recovery, journal and live execution.
    turn_id: Option<TurnId>,
    /// Quota permit reserved before continuation recovery mutation.
    preacquired_permit: Option<QuotaPermit>,
}

/// Curated lowercase vocabulary for readable child IDs (`PROTO-API-01`).
///
/// The length is a power of two so one uniformly random UUID byte selects one word without
/// modulo bias.
const CHILD_ID_WORDS: [&str; 256] = [
    "acorn", "actor", "agate", "amber", "anvil", "apple", "apron", "arbor", "arena", "arrow",
    "aspen", "atlas", "attic", "badge", "bagel", "baker", "barge", "basil", "basin", "beach",
    "beech", "bell", "bench", "berry", "birch", "blade", "blaze", "bloom", "board", "boat", "book",
    "booth", "bough", "boxer", "brick", "brook", "broom", "brush", "bud", "bugle", "cabin", "cable",
    "camel", "canoe", "cargo", "carol", "cedar", "cello", "chalk", "charm", "chess", "chest",
    "chime", "cider", "clove", "cocoa", "comet", "coral", "crane", "creek", "crown", "cup", "daisy",
    "dawn", "delta", "denim", "depot", "dew", "dock", "dome", "dove", "drift", "drum", "dune",
    "eagle", "earth", "easel", "ebony", "echo", "edge", "elm", "ember", "falcon", "fable", "fence",
    "fern", "ferry", "field", "fig", "finch", "flame", "flint", "flute", "foam", "forge", "fossil",
    "fox", "frost", "fruit", "fudge", "galaxy", "garden", "gate", "gecko", "gem", "ginger", "glade",
    "glass", "glen", "globe", "glow", "gold", "goose", "grain", "grape", "grass", "grove", "gull",
    "harp", "haze", "hazel", "heath", "hedge", "heron", "hill", "holly", "honey", "horn", "horse",
    "house", "ice", "icon", "iris", "ivory", "ivy", "jade", "jasper", "jelly", "jewel", "kayak",
    "kelp", "key", "kite", "koala", "lake", "lark", "laser", "latch", "lava", "lawn", "leaf",
    "lemon", "lily", "lime", "linen", "lion", "lotus", "lunar", "lynx", "mango", "maple", "marsh",
    "melon", "mint", "mist", "moss", "moth", "mural", "nest", "night", "north", "oak", "oasis",
    "ocean", "olive", "onyx", "opal", "orbit", "otter", "owl", "paper", "pansy", "peach", "pearl",
    "petal", "piano", "pine", "plum", "pond", "poppy", "prism", "pulse", "quail", "raft", "rain",
    "raven", "reed", "reef", "ridge", "river", "robin", "rock", "rose", "ruby", "sage", "sail",
    "sand", "seed", "shade", "shell", "shore", "silk", "silver", "sky", "slate", "smoke", "solar",
    "spark", "spring", "star", "steam", "steel", "stem", "stone", "storm", "stream", "sugar",
    "sun", "swan", "table", "tea", "thorn", "tiger", "timber", "toad", "torch", "tower", "trail",
    "tree", "tulip", "vale", "vase", "vine", "violet", "wagon", "walnut", "water", "wave", "wheat",
    "willow", "wind", "winter", "wolf", "wood", "wool", "zinc",
];

const MAX_CHILD_ID_ATTEMPTS: usize = 64;

/// Three random lowercase ASCII words separated by hyphens (`CTR-INV-12`).
///
/// Shared by child agent IDs (which prefix `agent-`) and private tool result IDs, which use the
/// bare three-word token.
pub(crate) fn random_word_handle() -> String {
    let bytes = *Uuid::new_v4().as_bytes();
    let first = CHILD_ID_WORDS[bytes[0] as usize];
    let second = CHILD_ID_WORDS[bytes[1] as usize];
    let third = CHILD_ID_WORDS[bytes[2] as usize];
    format!("{first}-{second}-{third}")
}

fn random_child_agent_id() -> AgentId {
    AgentId::new(format!("agent-{}", random_word_handle()))
}

fn child_id_exhaustion_error() -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: format!(
            "failed to allocate a unique child agent ID after {MAX_CHILD_ID_ATTEMPTS} attempts"
        ),
    }
}

/// Claims one random child identity before any recovery or history mutation.
///
/// The per-session execution claim serializes candidate probing across sibling work. Existing
/// registrations, recovery records (including same-kind reservations), and non-empty history are
/// collisions; storage errors propagate instead of retrying as collisions. Retries are bounded
/// and use fresh words only.
async fn claim_fresh_child_agent_id(
    session: &Arc<crate::runtime::SessionHandle>,
    lease: &Arc<dyn rcode_protocol::SessionLease>,
    parent_agent_id: &AgentId,
) -> CoreResult<(AgentId, ChildExecutionClaim)> {
    for _ in 0..MAX_CHILD_ID_ATTEMPTS {
        let candidate = random_child_agent_id();
        if candidate == session.agent_id || candidate == *parent_agent_id {
            continue;
        }
        let Some(claim) = ChildExecutionClaim::try_acquire(Arc::clone(session), candidate.clone()) else {
            continue;
        };
        if lease.load_child_conversation(&candidate).await?.is_some() {
            continue;
        }
        if recovery::load_record(lease, &session.session_id, &candidate)
            .await?
            .is_some()
        {
            continue;
        }
        if !lease.load_messages(&candidate).await?.is_empty() {
            continue;
        }
        return Ok((candidate, claim));
    }
    Err(child_id_exhaustion_error())
}

struct ChildExecutionClaim {
    session: Arc<crate::runtime::SessionHandle>,
    child_agent_id: AgentId,
}

impl ChildExecutionClaim {
    fn acquire(
        session: Arc<crate::runtime::SessionHandle>,
        child_agent_id: AgentId,
    ) -> CoreResult<Self> {
        Self::try_acquire(session, child_agent_id.clone()).ok_or_else(|| {
            ResumeRejection::Busy {
                requested: child_agent_id,
            }
            .into_error()
        })
    }

    fn try_acquire(
        session: Arc<crate::runtime::SessionHandle>,
        child_agent_id: AgentId,
    ) -> Option<Self> {
        {
            let mut active = lock_or_recover(&session.active_children);
            if !active.insert(child_agent_id.clone()) {
                return None;
            }
        }
        Some(Self {
            session,
            child_agent_id,
        })
    }
}

impl Drop for ChildExecutionClaim {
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


/// Resolves and freezes child candidates against the pinned configuration.
///
/// Spec: AGT-API-02, AGT-API-05, PROTO-API-01
fn resolve_child_models(
    presets: &ModelPresets,
    role: Option<&crate::config::AgentRoleConfig>,
    session_primary: ModelSpec,
    session_fallbacks: Vec<ModelSpec>,
    provider_override: Option<String>,
    model_override: Option<String>,
    thinking_level: Option<rcode_protocol::ThinkingLevel>,
) -> CoreResult<Vec<ModelSpec>> {
    let role_selection = role.and_then(|role| role.model.as_deref());
    let mut uses_alias = role_selection.is_some_and(|model| model.starts_with('@'));
    let mut selected = match role_selection {
        Some(model) => presets.resolve(model)?,
        None => vec![session_primary],
    };
    if provider_override.as_deref().is_some_and(|provider| provider.starts_with('@')) {
        return Err(CoreError::Config("preset aliases cannot be used as providers".to_string()));
    }
    if let Some(model) = model_override {
        if model.starts_with('@') {
            uses_alias = true;
            if provider_override.is_some() || thinking_level.is_some() {
                return Err(CoreError::Config("preset aliases cannot be combined with provider or thinking overrides".to_string()));
            }
            selected = presets.resolve(&model)?;
        } else {
            selected.truncate(1);
            if let Some(provider) = provider_override {
                selected[0].provider = provider;
            }
            selected[0].model = model;
            selected[0].thinking_level = thinking_level;
        }
    } else {
        if let Some(provider) = provider_override {
            selected[0].provider = provider;
        }
        if let Some(thinking_level) = thinking_level {
            selected[0].thinking_level = Some(thinking_level);
        }
    }
    match role {
        Some(role) if !role.fallback_models.is_empty() => {
            for fallback in &role.fallback_models {
                uses_alias |= fallback.starts_with('@');
                selected.extend(presets.resolve(fallback)?);
            }
        }
        _ => selected.extend(session_fallbacks),
    }
    if uses_alias {
        let mut unique = Vec::with_capacity(selected.len());
        for candidate in selected {
            if !unique.contains(&candidate) {
                unique.push(candidate);
            }
        }
        Ok(unique)
    } else {
        Ok(selected)
    }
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
                    "subagent allowed_tools must be a subset of the parent and role allowlist; \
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
pub(crate) fn intersect_tool_allowlists(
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

#[derive(Debug, Clone)]
struct ResolvedPolicyBoundary {
    resolved: PathBuf,
    output: PathBuf,
}

fn boundary_display(normalized: PathBuf) -> PathBuf {
    if normalized.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalized
    }
}

/// Resolves one policy boundary against its own captured base for comparison, while keeping an
/// output representation that remains valid under the current parent base.
fn resolve_policy_boundary(
    base: Option<&Path>,
    output_base: Option<&Path>,
    boundary: &Path,
) -> CoreResult<ResolvedPolicyBoundary> {
    let normalized = normalize_policy_path(boundary);
    if boundary.is_absolute() {
        return Ok(ResolvedPolicyBoundary {
            output: boundary_display(normalized.clone()),
            resolved: normalized,
        });
    }
    let Some(base) = base else {
        return Ok(ResolvedPolicyBoundary {
            output: boundary_display(normalized.clone()),
            resolved: normalized,
        });
    };
    if !base.is_absolute() {
        return Err(CoreError::Config(
            "workspace policy ceiling cannot resolve a relative boundary against a non-absolute base"
                .to_string(),
        ));
    }
    let resolved = normalize_policy_path(&base.join(boundary));
    let output = if output_base == Some(base) {
        boundary_display(normalized)
    } else {
        resolved.clone()
    };
    Ok(ResolvedPolicyBoundary { resolved, output })
}

/// Lexical containment for already-resolved policy boundaries. Mixing relative legacy-cwd
/// boundaries with absolute boundaries cannot be proven without ambient filesystem state.
fn resolved_path_contains(parent: &Path, child: &Path) -> CoreResult<bool> {
    if parent.is_absolute() != child.is_absolute() {
        return Err(CoreError::Config(
            "workspace policy ceiling intersection cannot be proven across relative and absolute boundaries"
                .to_string(),
        ));
    }
    if parent.is_absolute() {
        return Ok(child.starts_with(parent));
    }
    if parent.as_os_str().is_empty() {
        return Ok(!matches!(
            child.components().next(),
            Some(Component::ParentDir)
        ));
    }
    Ok(child.starts_with(parent))
}

/// Rebinds a resumed child workspace policy from the current trusted parent and the persisted
/// original ceiling as restrictions (`AGT-API-05`, `PROTO-API-06`, `PROTO-INV-02`, `CTR-INV-13`).
///
/// Each side resolves against its own captured base. The current parent supplies the shell and
/// file policies; the persisted ceiling never carries shell or file state and grants no
/// authority when the current parent has none. The current parent's original policy root stays
/// the first strict ancestor so relative file rules never shift to broader historical ancestry;
/// only historical boundaries nested at or below that root are retained. The result never
/// repeats the effective root, keeps the lower timeout and output bounds, and rejects an
/// intersection that cannot be proven.
pub(crate) fn resume_child_workspace_policy(
    parent: &WorkspacePolicy,
    original: Option<&WorkspaceCeiling>,
) -> CoreResult<Option<WorkspacePolicy>> {
    let Some(original) = original else {
        return narrow_child_workspace_policy(parent);
    };
    let output_base = parent.base_directory.as_deref();
    let parent_ancestors = parent
        .ancestor_roots
        .iter()
        .map(|ancestor| {
            resolve_policy_boundary(
                parent.base_directory.as_deref(),
                output_base,
                ancestor,
            )
        })
        .collect::<CoreResult<Vec<_>>>()?;
    let parent_root = resolve_policy_boundary(
        parent.base_directory.as_deref(),
        output_base,
        &parent.workspace_root,
    )?;
    let original_ancestors = original
        .ancestor_roots
        .iter()
        .map(|ancestor| {
            resolve_policy_boundary(
                original.base_directory.as_deref(),
                output_base,
                ancestor,
            )
        })
        .collect::<CoreResult<Vec<_>>>()?;
    let original_root = resolve_policy_boundary(
        original.base_directory.as_deref(),
        output_base,
        &original.workspace_root,
    )?;
    let parent_contains_original =
        resolved_path_contains(&parent_root.resolved, &original_root.resolved)?;
    let original_contains_parent =
        resolved_path_contains(&original_root.resolved, &parent_root.resolved)?;
    if !parent_contains_original && !original_contains_parent {
        return Err(CoreError::Config(
            "workspace policy ceiling intersection is empty or unprovable".to_string(),
        ));
    }
    let effective_root = if parent_contains_original {
        original_root.clone()
    } else {
        parent_root.clone()
    };
    let current_rule_base = parent_ancestors
        .first()
        .map(|boundary| boundary.resolved.clone())
        .unwrap_or_else(|| parent_root.resolved.clone());
    if !resolved_path_contains(&current_rule_base, &effective_root.resolved)? {
        return Err(CoreError::Config(
            "workspace policy ceiling boundary does not contain the proven intersection"
                .to_string(),
        ));
    }

    let mut candidates = parent_ancestors;
    candidates.push(parent_root);
    for candidate in original_ancestors.into_iter().chain(std::iter::once(original_root)) {
        if !resolved_path_contains(&candidate.resolved, &effective_root.resolved)? {
            return Err(CoreError::Config(
                "workspace policy ceiling boundary does not contain the proven intersection"
                    .to_string(),
            ));
        }
        if !resolved_path_contains(&current_rule_base, &candidate.resolved)? {
            continue;
        }
        candidates.push(candidate);
    }

    let mut boundaries: Vec<ResolvedPolicyBoundary> = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        if !resolved_path_contains(&candidate.resolved, &effective_root.resolved)? {
            return Err(CoreError::Config(
                "workspace policy ceiling boundary does not contain the proven intersection"
                    .to_string(),
            ));
        }
        if candidate.resolved == effective_root.resolved {
            continue;
        }
        if !boundaries
            .iter()
            .any(|existing| existing.resolved == candidate.resolved)
        {
            boundaries.push(candidate);
        }
    }
    boundaries.sort_by_key(|boundary| boundary.resolved.components().count());

    Ok(Some(WorkspacePolicy {
        ancestor_roots: boundaries
            .into_iter()
            .map(|boundary| boundary.output)
            .collect::<Vec<_>>()
            .into(),
        base_directory: parent.base_directory.clone(),
        workspace_root: effective_root.output,
        default_timeout_ms: parent.default_timeout_ms.min(original.default_timeout_ms),
        max_output_chars: parent.max_output_chars.min(original.max_output_chars),
        shell: parent.shell.clone(),
        files: parent.files.clone(),
        virtual_files: parent.virtual_files.clone(),
    }))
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

/// Narrows the child policy from the trusted parent via `WorkspacePolicy::narrow`, which keeps the
/// inherited ancestor chain unchanged for an equal root and appends the parent's own root only for
/// a strictly narrower child.
///
/// A supplied captured snapshot stays authoritative because the derived policy is returned as a
/// concrete `Some` and installed explicitly on the child scope, instead of falling back to a
/// different live inherited policy. For the `None` fallback this still preserves the inherited
/// policy explicitly rather than widening it (inheritance never widens; `AGT-API-05`,
/// `AGT-EXC-05`, `PROTO-INV-02`).
fn narrow_child_workspace_policy(
    parent: &WorkspacePolicy,
) -> CoreResult<Option<WorkspacePolicy>> {
    let requested = WorkspacePolicy {
        ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
        base_directory: parent.base_directory.clone(),
        workspace_root: parent.workspace_root.clone(),
        default_timeout_ms: parent.default_timeout_ms,
        max_output_chars: parent.max_output_chars,
        shell: parent.shell.clone(),
        files: parent.files.clone(),
        virtual_files: parent.virtual_files.clone(),
    };
    parent.narrow(&requested).map(Some)
}

#[cfg(test)]
mod resume_workspace_policy_tests {
    use super::*;
    use rcode_protocol::{
        FileAction, FileOperation, FilePolicy, FileRule, ShellAction, ShellMatch,
        ShellOperationKind, ShellPolicy, ShellRule,
    };

    fn shell(command: &str) -> ShellPolicy {
        ShellPolicy {
            load_profile: false,
            load_bashrc: false,
            default_action: ShellAction::Deny,
            execute_policy: vec![ShellRule {
                kind: ShellOperationKind::External,
                target: command.to_string(),
                args: None,
                match_mode: ShellMatch::Exact,
                action: ShellAction::Allow,
            }],
        }
    }

    fn policy(
        base: Option<&str>,
        root: &str,
        ancestors: &[&str],
        default_timeout_ms: u64,
        max_output_chars: usize,
        shell: ShellPolicy,
    ) -> WorkspacePolicy {
        WorkspacePolicy {
            ancestor_roots: ancestors
                .iter()
                .map(|ancestor| PathBuf::from(*ancestor))
                .collect::<Vec<_>>()
                .into(),
            base_directory: base.map(PathBuf::from),
            workspace_root: PathBuf::from(root),
            default_timeout_ms,
            max_output_chars,
            shell,
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        }
    }

    fn ceiling(
        base: Option<&str>,
        root: &str,
        ancestors: &[&str],
        default_timeout_ms: u64,
        max_output_chars: usize,
    ) -> WorkspaceCeiling {
        WorkspaceCeiling {
            ancestor_roots: ancestors
                .iter()
                .map(|ancestor| PathBuf::from(*ancestor))
                .collect::<Vec<_>>()
                .into(),
            base_directory: base.map(PathBuf::from),
            workspace_root: PathBuf::from(root),
            default_timeout_ms,
            max_output_chars,
            allowed_commands: vec!["legacy".to_string()],
        }
    }

    #[test]
    fn resume_keeps_original_narrow_root_when_parent_is_dot() {
        let parent = policy(Some("/workspace"), ".", &[], 5_000, 4_096, shell("ls"));
        let original = ceiling(
            None,
            "/workspace/project/narrow",
            &["/workspace", "/workspace/project"],
            9_000,
            1_024,
        );
        let resumed = resume_child_workspace_policy(&parent, Some(&original))
            .expect("proven intersection")
            .expect("resumed policy");
        assert_eq!(
            resumed.workspace_root,
            PathBuf::from("/workspace/project/narrow"),
            "the original narrower root must not be lost when the current parent is `.`"
        );
        assert_eq!(resumed.base_directory, Some(PathBuf::from("/workspace")));
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[PathBuf::from("."), PathBuf::from("/workspace/project")]
        );
        assert_eq!(resumed.default_timeout_ms, 5_000);
        assert_eq!(resumed.max_output_chars, 1_024);
        assert_eq!(resumed.shell, parent.shell);
    }

    #[test]
    fn resume_resolves_relative_roots_against_their_own_bases() {
        let parent = policy(Some("/parent"), "project", &[], 5_000, 2_048, shell("ls"));
        let same_base = ceiling(Some("/parent"), "project/child", &["project"], 9_000, 1_024);
        let resumed = resume_child_workspace_policy(&parent, Some(&same_base))
            .expect("same captured base proves containment")
            .expect("resumed policy");
        assert_eq!(resumed.workspace_root, PathBuf::from("project/child"));
        assert_eq!(resumed.base_directory, Some(PathBuf::from("/parent")));
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[PathBuf::from("project")]
        );

        let nested_base = ceiling(Some("/parent/project"), "child", &[], 9_000, 1_024);
        let resumed = resume_child_workspace_policy(&parent, Some(&nested_base))
            .expect("nested captured base proves containment")
            .expect("resumed policy");
        assert_eq!(resumed.workspace_root, PathBuf::from("/parent/project/child"));
        assert_eq!(resumed.base_directory, Some(PathBuf::from("/parent")));
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[PathBuf::from("project")]
        );

        let disjoint_base =
            ceiling(Some("/original"), "project/child", &[], 9_000, 1_024);
        assert!(matches!(
            resume_child_workspace_policy(&parent, Some(&disjoint_base)),
            Err(CoreError::Config(_))
        ));
    }

    #[test]
    fn resume_rejects_unprovable_intersections_and_invalid_bases() {
        let absolute_parent = policy(None, "/a", &[], 5_000, 2_048, shell("ls"));
        let disjoint = ceiling(None, "/b", &[], 9_000, 1_024);
        assert!(matches!(
            resume_child_workspace_policy(&absolute_parent, Some(&disjoint)),
            Err(CoreError::Config(_))
        ));

        let mixed_ceiling = ceiling(None, "sub", &[], 9_000, 1_024);
        assert!(matches!(
            resume_child_workspace_policy(&absolute_parent, Some(&mixed_ceiling)),
            Err(CoreError::Config(_))
        ));

        let relative_parent = policy(None, "project", &[], 5_000, 2_048, shell("ls"));
        let absolute_ceiling = ceiling(None, "/abs", &[], 9_000, 1_024);
        assert!(matches!(
            resume_child_workspace_policy(&relative_parent, Some(&absolute_ceiling)),
            Err(CoreError::Config(_))
        ));

        let invalid_base_parent = policy(Some("relative"), ".", &[], 5_000, 2_048, shell("ls"));
        let valid_ceiling = ceiling(Some("/abs"), ".", &[], 9_000, 1_024);
        assert!(matches!(
            resume_child_workspace_policy(&invalid_base_parent, Some(&valid_ceiling)),
            Err(CoreError::Config(_))
        ));

        let outer_bad_ceiling = ceiling(None, "/a/b", &["/outside"], 9_000, 1_024);
        assert!(matches!(
            resume_child_workspace_policy(&absolute_parent, Some(&outer_bad_ceiling)),
            Err(CoreError::Config(_))
        ));
    }

    #[test]
    fn resume_keeps_valid_legacy_relative_dot_intersection() {
        let parent = policy(None, ".", &[], 5_000, 2_048, shell("ls"));
        let original = ceiling(None, "project", &[], 9_000, 1_024);
        let resumed = resume_child_workspace_policy(&parent, Some(&original))
            .expect("relative child stays inside legacy current directory")
            .expect("resumed policy");
        assert_eq!(resumed.workspace_root, PathBuf::from("project"));
        assert_eq!(resumed.base_directory, None);
        assert_eq!(resumed.ancestor_roots.as_ref(), &[PathBuf::from(".")]);
        assert_eq!(resumed.shell, parent.shell);
    }

    #[test]
    fn resume_preserves_current_rule_base_and_narrows_limits_with_parent_shell() {
        let parent = policy(None, "/a/b", &["/a"], 7_000, 3_000, shell("ls"));
        let original = ceiling(None, "/a", &["/"], 9_000, 2_000);
        let resumed = resume_child_workspace_policy(&parent, Some(&original))
            .expect("original contains current parent")
            .expect("resumed policy");
        assert_eq!(resumed.workspace_root, PathBuf::from("/a/b"));
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[PathBuf::from("/a")],
            "current rule base stays first and broader historical ancestry is dropped"
        );
        assert!(!resumed.ancestor_roots.contains(&resumed.workspace_root));
        assert_eq!(resumed.default_timeout_ms, 7_000);
        assert_eq!(resumed.max_output_chars, 2_000);
        assert_eq!(resumed.shell, parent.shell);
        assert_eq!(resumed.files, parent.files);
    }

    #[test]
    fn resume_anchors_relative_rules_to_current_root_despite_broader_history() {
        let parent = policy(
            Some("/workspace"),
            "/workspace/project",
            &["/workspace"],
            5_000,
            2_000,
            shell("ls"),
        );
        let original = ceiling(
            Some("/workspace"),
            "/workspace/project/narrow",
            &["/", "/workspace"],
            9_000,
            4_000,
        );
        let resumed = resume_child_workspace_policy(&parent, Some(&original))
            .expect("proven intersection")
            .expect("resumed policy");
        assert_eq!(
            resumed.ancestor_roots.first(),
            Some(&PathBuf::from("/workspace")),
            "relative file rules must stay anchored to the current trusted parent root"
        );
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[
                PathBuf::from("/workspace"),
                PathBuf::from("/workspace/project"),
            ]
        );
        assert_eq!(
            resumed.workspace_root,
            PathBuf::from("/workspace/project/narrow")
        );
    }

    #[test]
    fn resume_preserves_lexically_strict_ceiling_for_symlink_alias_roots() {
        let parent = policy(
            Some("/workspace"),
            "/workspace",
            &[],
            5_000,
            2_000,
            shell("ls"),
        );
        let original = ceiling(
            Some("/workspace"),
            "/workspace/alias",
            &["/workspace"],
            9_000,
            4_000,
        );
        let resumed = resume_child_workspace_policy(&parent, Some(&original))
            .expect("proven intersection")
            .expect("resumed policy");
        assert_eq!(resumed.workspace_root, PathBuf::from("/workspace/alias"));
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[PathBuf::from("/workspace")],
            "a lexically strict alias root keeps a narrowing chain even if it resolves elsewhere"
        );

        let strict_parent = policy(
            Some("/workspace"),
            "/workspace/alias",
            &["/workspace"],
            5_000,
            2_000,
            shell("ls"),
        );
        let equal_ceiling = ceiling(
            Some("/workspace"),
            "/workspace/alias",
            &["/workspace"],
            9_000,
            4_000,
        );
        let resumed = resume_child_workspace_policy(&strict_parent, Some(&equal_ceiling))
            .expect("equal alias intersection")
            .expect("resumed policy");
        assert_eq!(resumed.workspace_root, PathBuf::from("/workspace/alias"));
        assert_eq!(
            resumed.ancestor_roots.as_ref(),
            &[PathBuf::from("/workspace")],
            "resuming a strict alias-rooted ceiling retains its narrowing chain"
        );
    }

    #[test]
    fn resume_inherits_current_parent_file_policy_and_never_regrants_ceilings() {
        let parent_files = FilePolicy {
            rules: vec![FileRule {
                path: PathBuf::from("secret"),
                operation: Some(FileOperation::Read),
                recursive: true,
                action: FileAction::Deny,
            }],
        };
        let mut parent = policy(Some("/workspace"), "/workspace/project", &["/workspace"], 5_000, 2_000, shell("ls"));
        parent.files = parent_files.clone();
        let original = ceiling(Some("/workspace"), "/workspace/project", &["/workspace"], 9_000, 4_000);
        let resumed = resume_child_workspace_policy(&parent, Some(&original))
            .expect("equal policy intersection")
            .expect("resumed policy");
        assert_eq!(resumed.files, parent_files);
        assert_eq!(resumed.ancestor_roots.as_ref(), &[PathBuf::from("/workspace")]);
        assert_eq!(resumed.workspace_root, PathBuf::from("/workspace/project"));

        let broadened_ceiling = ceiling(Some("/workspace"), "/workspace", &[], 20_000, 9_000);
        let narrowed = resume_child_workspace_policy(&parent, Some(&broadened_ceiling))
            .expect("stored broader ceiling is only a restriction")
            .expect("resumed policy");
        assert_eq!(narrowed.workspace_root, PathBuf::from("/workspace/project"));
        assert_eq!(narrowed.default_timeout_ms, 5_000);
        assert_eq!(narrowed.max_output_chars, 2_000);
        assert_eq!(narrowed.shell, parent.shell);
        assert_eq!(narrowed.files, parent_files);
    }

    #[test]
    fn equal_dot_policy_narrows_without_a_clone_shortcut() {
        let mut parent = policy(Some("/workspace"), ".", &[], 5_000, 2_000, shell("ls"));
        parent.files = FilePolicy {
            rules: vec![FileRule {
                path: PathBuf::from("notes"),
                operation: None,
                recursive: false,
                action: FileAction::Ask,
            }],
        };
        let narrowed = narrow_child_workspace_policy(&parent)
            .expect("equal dot root is allowed")
            .expect("explicit narrowed policy");
        assert!(narrowed.workspace_root.as_os_str().is_empty());
        assert!(narrowed.ancestor_roots.is_empty());
        assert_eq!(narrowed.base_directory, parent.base_directory);
        assert_eq!(narrowed.default_timeout_ms, parent.default_timeout_ms);
        assert_eq!(narrowed.max_output_chars, parent.max_output_chars);
        assert_eq!(narrowed.shell, parent.shell);
        assert_eq!(narrowed.files, parent.files);
    }

    #[test]
    fn recovery_allowlist_ceiling_never_regrants_beyond_current_permissions() {
        let current = vec!["read".to_string()];
        let broader_ceiling = vec!["read".to_string(), "write".to_string()];
        assert_eq!(
            intersect_tool_allowlists(Some(&current), Some(&broader_ceiling)),
            Some(current.clone()),
            "a persisted broader ceiling must not widen current permissions"
        );
        assert_eq!(
            intersect_tool_allowlists(None, Some(&broader_ceiling)),
            Some(broader_ceiling.clone()),
            "a stored ceiling still restricts an unrestricted current allowlist"
        );
        assert_eq!(
            intersect_tool_allowlists(Some(&current), None),
            Some(current),
            "current permissions remain when the stored ceiling is absent"
        );
    }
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
                "roles": {
                    "main_helper": {
                        "scope": "main",
                        "description": "Main only"
                    },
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
            name: "startup readiness child".to_string(),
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
            vec![AgentRoleInfo {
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

#[cfg(test)]
mod role_routing_tests {
    #[test]
    fn child_preset_expands_before_inherited_fallbacks() {
        let mut config = crate::config::AgentRuntimeConfig::default();
        config.model_presets.insert(
            "fast".to_string(),
            vec!["p/a:default".to_string(), "p/b:high".to_string()],
        );
        let presets = super::ModelPresets::new(config.model_presets).unwrap();
        let primary = super::ModelSpec::parse("p/root:default").unwrap();
        let fallback = super::ModelSpec::parse("p/b:high").unwrap();
        let models = super::resolve_child_models(
            &presets, None, primary.clone(), vec![fallback], None,
            Some("@fast".to_string()), None,
        ).unwrap();
        assert_eq!(super::ModelSpec::format_list(&models), "p/a:default,p/b:high");
        assert!(super::resolve_child_models(
            &presets, None, primary, Vec::new(), None,
            Some("@missing".to_string()), None,
        ).is_err());
    }

    #[test]
    fn role_preset_tail_precedes_role_fallback_and_explicit_model_replaces_it() {
        let mut config = crate::config::AgentRuntimeConfig::default();
        config.model_presets.insert(
            "role".to_string(),
            vec!["p/a:default".to_string(), "p/b:high".to_string()],
        );
        let presets = super::ModelPresets::new(config.model_presets).unwrap();
        let role = crate::config::AgentRoleConfig {
            model: Some("@role".to_string()),
            fallback_models: vec!["p/c:default".to_string()],
            ..Default::default()
        };
        let primary = super::ModelSpec::parse("p/root:default").unwrap();
        let models = super::resolve_child_models(
            &presets, Some(&role), primary.clone(), Vec::new(), None, None, None,
        ).unwrap();
        assert_eq!(super::ModelSpec::format_list(&models), "p/a:default,p/b:high,p/c:default");
        let models = super::resolve_child_models(
            &presets, Some(&role), primary, Vec::new(), Some("other".to_string()),
            Some("explicit".to_string()), None,
        ).unwrap();
        assert_eq!(super::ModelSpec::format_list(&models), "other/explicit:default,p/c:default");
    }

    use super::*;
    use crate::config::{AgentRoleConfig, AgentRuntimeConfig, RoleScope};

    #[test]
    fn child_role_routing_filters_scope_and_only_synthesizes_task_when_empty() {
        let mut config = AgentRuntimeConfig::default();
        config.roles.insert(
            "main_only".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Main,
                description: "Main only".to_string(),
                ..Default::default()
            },
        );
        assert!(!has_configured_child_roles(&config));
        assert!(current_role_config(&config, None).unwrap().is_none());
        assert!(
            current_role_config(&config, Some("task")).unwrap().is_none(),
            "task is synthesized only when no child-eligible role exists"
        );
        assert!(
            current_role_config(&config, Some("main_only")).is_none(),
            "a main-only role is not selectable for a child"
        );
        assert!(current_role_config(&config, Some("missing")).is_none());

        config.roles.insert(
            "worker".to_string(),
            AgentRoleConfig {
                scope: RoleScope::Subagent,
                description: "Worker".to_string(),
                ..Default::default()
            },
        );
        assert!(has_configured_child_roles(&config));
        assert!(
            current_role_config(&config, Some("task")).is_none(),
            "configured child roles replace the synthesized task role"
        );
        assert_eq!(
            current_role_config(&config, Some("worker"))
                .expect("worker is child-eligible")
                .expect("configured role")
                .description,
            "Worker"
        );
        assert!(current_role_config(&config, Some("main_only")).is_none());

        config.roles.insert(
            "task".to_string(),
            AgentRoleConfig {
                scope: RoleScope::All,
                description: "Configured task".to_string(),
                ..Default::default()
            },
        );
        assert_eq!(
            current_role_config(&config, Some("task"))
                .expect("configured task role resolves")
                .expect("configured role")
                .description,
            "Configured task"
        );
    }

    #[test]
    fn role_cap_intersection_rejects_only_excess_explicit_requests() {
        let parent = vec!["read".to_string()];
        let role_cap = vec!["read".to_string(), "write".to_string()];
        let effective = intersect_tool_allowlists(Some(&parent), Some(&role_cap));
        assert_eq!(effective, Some(parent.clone()));
        assert_eq!(
            narrow_tool_allowlist(effective.as_deref(), Some(vec!["read".to_string()])).unwrap(),
            Some(vec!["read".to_string()])
        );
        assert!(
            narrow_tool_allowlist(effective.as_deref(), Some(vec!["write".to_string()])).is_err(),
            "an explicit request beyond the intersected role ceiling is rejected"
        );
        assert!(narrow_tool_allowlist(
            effective.as_deref(),
            Some(vec!["read".to_string(), "write".to_string()])
        )
        .is_err());

        let unrestricted_parent = intersect_tool_allowlists(None, Some(&role_cap));
        assert_eq!(unrestricted_parent, Some(role_cap.clone()));
        assert_eq!(
            narrow_tool_allowlist(
                unrestricted_parent.as_deref(),
                Some(vec!["write".to_string()])
            )
            .unwrap(),
            Some(vec!["write".to_string()])
        );
        assert_eq!(
            intersect_tool_allowlists(Some(&parent), None),
            Some(parent)
        );
    }
}

#[cfg(test)]
mod report_continuation_quota_tests {
    use super::*;
    use crate::background::TaskBook;
    use crate::child_display::ChildDisplays;
    use crate::config_bindings;
    use crate::runtime::{SessionInjections, SessionQuota, WorkerActivity};
    use crate::tool_presentation::ToolPresentationLive;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        AgentArtifactSnapshot, AgentModelSettings, AgentRecoveryCeiling, AgentRecoveryPhase,
        AgentRecoverySettings, AgentRetryProvenance, AgentRetryState, AgentTerminalOutcome,
        BgTaskId, BgTaskOrigin, BgTaskPolicy, BgTaskReport, BgTaskStatus, SessionMeta, SessionStore,
        ToolCallRequest, ToolCallResult, TurnDisplayAnchor, TurnDisplayAnchorKind,
        AGENT_RECOVERY_VERSION, BGTASK_RECORD_VERSION, TURN_DISPLAY_ANCHOR_KEY,
    };
    use std::collections::BTreeMap;
    use std::sync::Mutex as StdMutex;

    #[tokio::test]
    async fn quota_unavailable_defers_before_recovery_mutation() {
        let root = Scope::new_root(ConfigDocument::new());
        let bindings =
            config_bindings::register(&root).expect("register agent runtime bindings");
        let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
        runtime.register(&root).expect("register weak runtime services");
        runtime
            .activate_config(&root.config())
            .expect("activate runtime config");

        let session_id = SessionId::new("quota-contention-session");
        let root_agent_id = AgentId::new(format!("{}.agent-0", session_id.0));
        let child_agent_id = AgentId::new("agent-quota-child");
        let meta = SessionMeta {
            session_id: session_id.clone(),
            directory: None,
            title: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        let store: Arc<dyn SessionStore> = runtime.fallback_store.clone();
        store
            .create_session(meta.clone())
            .await
            .expect("create fallback session");

        let anchor = TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: child_agent_id.clone(),
            turn_id: TurnId::new("child-turn"),
            record_id: "child-record".to_string(),
            root_record_id: "root-record".to_string(),
            parent_record_id: Some("root-record".to_string()),
            parent_agent_id: Some(root_agent_id.clone()),
            kind: TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        };
        let mut task_message = DialogMessage::user("child task", 1);
        task_message.extra.insert(
            TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(&anchor).expect("anchor json"),
        );
        let history = vec![task_message];
        let binding = recovery::history_binding(&history).expect("history binding");
        let record = AgentRecovery {
            version: AGENT_RECOVERY_VERSION,
            session_id: session_id.clone(),
            agent_id: child_agent_id.clone(),
            launch_kind: AgentLaunchKind::Direct,
            parent_agent_id: Some(root_agent_id.clone()),
            depth: 1,
            context_mode: ContextMode::Isolated,
            role: None,
            settings: AgentRecoverySettings {
                system_prompt: None,
                models: AgentModelSettings {
                    candidates: vec![ModelSpec {
                        provider: "fake".to_string(),
                        model: "gpt-4o-mini".to_string(),
                        thinking_level: None,
                    }],
                },
                temperature: None,
                max_tokens: None,
                request_timeout_ms: 120_000,
                streaming_timeout_ms: Some(120_000),
                max_retries: 2,
                tool_batch_timeout_ms: 120_000,
            },
            ceiling: AgentRecoveryCeiling {
                allowed_tools: None,
                max_iterations: 8,
                timeout_ms: None,
                workspace_policy: None,
            },
            mailbox: AgentMailboxSnapshot {
                capacity: 4,
                unread: Vec::new(),
            },
            shared_artifacts: AgentArtifactSnapshot::default(),
            latest_request_anchor: Some(anchor.clone()),
            history_binding: binding,
            phase: AgentRecoveryPhase::Terminal,
            retry: AgentRetryState {
                remaining_budget: 0,
                remaining_iterations: 8,
                eligible: false,
                block_reason: Some(AgentRetryBlockReason::Completed),
                provenance: Some(AgentRetryProvenance {
                    original_input_anchor: anchor.clone(),
                    attempt_turn_id: anchor.turn_id.clone(),
                    attempt_record_id: anchor.record_id.clone(),
                    parent_record_id: anchor.parent_record_id.clone(),
                    parent_agent_id: anchor.parent_agent_id.clone(),
                }),
            },
            retry_links: Vec::new(),
            terminal_outcome: Some(AgentTerminalOutcome {
                status: TurnCompletionStatus::Completed,
                retryable_interruption: false,
            }),
            explicit_model_snapshot: None,
        };
        record.validate().expect("valid terminal child recovery");
        let registration = ChildConversation {
            child_agent_id: child_agent_id.clone(),
            parent_agent_id: root_agent_id.clone(),
            role: None,
            title: None,
            context_mode: ContextMode::Isolated,
            created_at: Some(1),
            resumed_at: None,
        };
        let lease = store
            .lease_session(&session_id)
            .await
            .expect("seed lease");
        assert!(lease
            .register_child_conversation(&registration)
            .await
            .expect("register child"));
        assert!(lease
            .store_agent_recovery(&child_agent_id, &record)
            .await
            .expect("store recovery"));
        for message in &history {
            lease
                .append_message(&child_agent_id, message.clone())
                .await
                .expect("append history");
        }
        lease.release().await.expect("release seed lease");

        let scope = runtime.root.fork();
        let agent_scope = scope.fork();
        let mailbox = Arc::new(AgentMailbox::new(4));
        agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: root_agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        agent_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&mailbox));
        let (queue, _queue_rx) = tokio::sync::mpsc::unbounded_channel::<crate::runtime::TurnJob>();
        let handle = Arc::new(SessionHandle {
            meta: StdMutex::new(meta),
            session_id: session_id.clone(),
            agent_id: root_agent_id,
            scope,
            agent_scope,
            root_mailbox: mailbox,
            store: Arc::clone(&store),
            quota: SessionQuota::new(1),
            queue,
            child_displays: ChildDisplays::default(),
            tool_presentations: Arc::new(ToolPresentationLive::default()),
            background: Arc::new(TaskBook::default()),
            active_children: StdMutex::new(HashSet::new()),
            worker: StdMutex::new(None),
            activity: StdMutex::new(WorkerActivity::new_accepting()),
            active_turn: StdMutex::new(None),
            settings_initialized: std::sync::atomic::AtomicBool::new(true),
            injections: SessionInjections::new(),
            routes: tokio::sync::Mutex::new(crate::route_state::RouteState::default()),
            dispatch_traces: crate::dispatch_trace::DispatchTraces::new(),
            workspace_lease: StdMutex::new(None),
            workspace_membership: StdMutex::new(None),
        });
        lock_or_recover(&runtime.sessions).insert(session_id.clone(), Arc::clone(&handle));

        let call = ToolCallRequest {
            id: "call-1".to_string(),
            name: "lookup".to_string(),
            arguments: serde_json::Map::new(),
        };
        let report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("bg-1"),
            description: "background job".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin: BgTaskOrigin {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                turn_id: TurnId::new("child-turn"),
                execution_id: "exec-1".to_string(),
                call_id: call.id.clone(),
                tool_name: call.name.clone(),
                is_root: false,
                parent_execution_id: None,
            },
            request: call.clone(),
            result: Some(ToolCallResult {
                call_id: call.id.clone(),
                name: call.name.clone(),
                output: "background output".to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(1),
        };
        report.validate().expect("valid report");
        let presentation = crate::tool_presentation::report_presentation(&report, None);
        let published = crate::background_store::ReportPublished {
            runtime: Arc::clone(&runtime),
            handle: Arc::clone(&handle),
            scope: handle.scope.clone(),
            report: &report,
            wake_delay_ms: 60_000,
            wake_suppressed: false,
            presentation: &presentation,
        };
        crate::injection_wake::report_committed(&published);

        let held_permit = handle.quota.try_acquire().expect("hold sole quota permit");
        let outcome = continue_report(runtime.clone(), Arc::clone(&handle), child_agent_id.clone())
            .await
            .expect("quota contention outcome");
        assert_eq!(outcome, ReportContinuationOutcome::Busy);
        assert_eq!(
            crate::injection_wake::pending_reports(&handle, &child_agent_id).len(),
            1,
            "deferred report stays pending for permit-release re-evaluation"
        );

        let lease = store
            .lease_session(&session_id)
            .await
            .expect("verify lease");
        let stored = lease
            .load_agent_recovery(&child_agent_id)
            .await
            .expect("load recovery")
            .expect("recovery record");
        assert_eq!(
            stored, record,
            "quota denial must not mutate recovery to a non-terminal continuation state"
        );
        lease.release().await.expect("release verify lease");

        let cancelled_scope = handle.agent_scope.fork();
        cancelled_scope.cancel();
        assert!(matches!(
            try_reserve_continuation_permit(&handle, &cancelled_scope),
            ContinuationPermitReservation::Cancelled
        ));

        drop(held_permit);
        match try_reserve_continuation_permit(&handle, &handle.scope) {
            ContinuationPermitReservation::Acquired(permit) => drop(permit),
            _ => panic!("released quota permit must be reservable"),
        }
        handle.scope.cancel();
    }
}

#[cfg(test)]
mod child_private_grant_settlement_tests {
    use super::*;
    use crate::execution_metrics::{ActiveTurnIntervals, ExecutionMetrics};
    use crate::private_results::install_agent_grant;
    use crate::tool_presentation::new_invocation_owner;
    use futures_util::FutureExt;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        keys, AgentContextState, BgTaskFuture, ContextMode, DialogMessage, PrivateToolResult,
        SessionId, SessionLease, SessionMeta, TokenMeasurements, ToolCallRequest, ToolCallResult,
        TurnId,
    };
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use tokio::sync::Notify;

    struct BlockingPrivateLease {
        session_id: SessionId,
        results: Mutex<Vec<PrivateToolResult>>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl SessionLease for BlockingPrivateLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(&self, _source: &AgentId, _target: &AgentId) -> CoreResult<()> {
            Ok(())
        }

        async fn put_private_result(&self, result: &PrivateToolResult) -> CoreResult<bool> {
            self.entered.notify_one();
            self.release.notified().await;
            let mut results = self.results.lock().unwrap();
            if results.iter().any(|existing| existing.id == result.id) {
                Ok(false)
            } else {
                results.push(result.clone());
                Ok(true)
            }
        }

        async fn get_private_result(&self, id: &str) -> CoreResult<Option<PrivateToolResult>> {
            Ok(self
                .results
                .lock()
                .unwrap()
                .iter()
                .find(|stored| stored.id == id)
                .cloned())
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn child_settlement_drains_paused_private_capture_before_grant_revoke() {
        let session_id = SessionId::new("child-timeout-retained");
        let agent_id = AgentId::new("child-timeout-retained.agent-1");
        let turn_id = TurnId::new("child-timeout-retained-turn");
        let scope = Scope::new_root(ConfigDocument::new());
        scope.set_local(
            &keys::SESSION_META,
            SessionMeta {
                session_id: session_id.clone(),
                directory: None,
                title: None,
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            },
        );
        let context = AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id: None,
            depth: 1,
            context_mode: ContextMode::Isolated,
            role: None,
            allowed_tools: None,
        };
        scope.set_local(&keys::AGENT_CONTEXT, context.clone());
        let metrics = ExecutionMetrics::root(
            agent_id.clone(),
            turn_id.clone(),
            session_id.clone(),
            Arc::new(ActiveTurnIntervals::default()),
        );
        metrics.observe_provider_with_request_output(TokenMeasurements::default(), None);
        scope.set_local(&EXECUTION_METRICS, metrics.clone());
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let lease: Arc<dyn SessionLease> = Arc::new(BlockingPrivateLease {
            session_id: session_id.clone(),
            results: Mutex::new(Vec::new()),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let grant = install_agent_grant(&scope, Arc::clone(&lease), &context);
        let grant_access = grant.access();
        let action_grant = Arc::clone(&grant_access);

        let call = ToolCallRequest {
            id: "call-1".to_string(),
            name: "shell".to_string(),
            arguments: serde_json::Map::new(),
        };
        let owner = new_invocation_owner(
            metrics.execution_record_id(),
            0,
            0,
            &session_id,
            &agent_id,
            &turn_id,
            None,
            true,
            &call,
        );
        let action_scope = scope.clone();
        assert!(owner
            .handle()
            .stage_delivery(Box::new(move |result: ToolCallResult| -> BgTaskFuture {
                let grant = Arc::clone(&action_grant);
                let scope = action_scope.clone();
                Box::pin(async move {
                    let mut result = result;
                    let id = grant
                        .capture(&scope, "shell", "payload".to_string(), true)
                        .await
                        .expect("capture paused in settlement");
                    result.output = format!(
                        "artifact://{id} (tool: shell; completeness: complete)\n{}",
                        result.output
                    );
                    result
                })
            })));
        let registry = SettlementRegistry::new(None);
        let batch = registry
            .enroll(
                &scope,
                &agent_id,
                "batch-1".to_string(),
                vec![call.clone()],
                vec![owner],
                Arc::clone(&lease),
                DialogMessage::assistant("working", Vec::new(), 0),
                None,
            )
            .expect("enroll batch");
        batch.mark_dispatched().expect("mark dispatched");
        let results = vec![ToolCallResult {
            call_id: call.id.clone(),
            name: call.name.clone(),
            output: "output".to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        }];
        batch
            .record_results(&results, &lease, &metrics, true)
            .expect("record results");

        let mut drive = Box::pin(batch.flush_results());
        assert!(
            drive.as_mut().now_or_never().is_none(),
            "inline capture must pause at the blocked private store"
        );
        drop(drive);
        tokio::time::timeout(Duration::from_millis(200), entered.notified())
            .await
            .expect("paused capture must hold the grant read fence before settlement");
        release.notify_one();

        tokio::time::timeout(
            Duration::from_secs(2),
            settle_child_scope_and_revoke_grant(&registry, &scope, &scope, grant),
        )
        .await
        .expect("child settlement must drain paused capture before grant revocation")
        .expect("settlement and revocation succeed");
        assert!(matches!(
            grant_access.recall(&scope, "amber-fox-glow").await,
            Err(CoreError::Cancelled)
        ));
    }
}

#[cfg(test)]
mod supervised_waiter_tests {
    use super::*;
    use rcode_core::ConfigDocument;

    #[tokio::test]
    async fn supervision_guard_cancels_on_drop_unless_disarmed() {
        let root = Scope::new_root(ConfigDocument::new());

        let armed_token = root.cancellation().child_token();
        let armed_clone = armed_token.clone();
        let armed = SupervisionCancelGuard {
            cancel: Some(Box::new(move || armed_clone.cancel())),
        };
        assert!(!armed_token.is_cancelled());
        drop(armed);
        assert!(armed_token.is_cancelled());

        let disarmed_token = root.cancellation().child_token();
        let disarmed_clone = disarmed_token.clone();
        let mut disarmed = SupervisionCancelGuard {
            cancel: Some(Box::new(move || disarmed_clone.cancel())),
        };
        disarmed.cancel = None;
        drop(disarmed);
        assert!(!disarmed_token.is_cancelled());
    }

    #[tokio::test]
    async fn dropped_waiter_detaches_task_and_cancels_supervision_for_cleanup() {
        let root = Scope::new_root(ConfigDocument::new());
        let supervision_token = root.cancellation().child_token();
        let guard_token = supervision_token.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (settled_tx, settled_rx) = tokio::sync::oneshot::channel::<bool>();

        // The task is never aborted: supervision cancellation lets it run its own settlement.
        let task = tokio::spawn(async move {
            let _ = started_tx.send(());
            supervision_token.cancelled().await;
            let _ = settled_tx.send(true);
            Ok::<(), CoreError>(())
        });

        let mut task = task;
        let guard = SupervisionCancelGuard {
            cancel: Some(Box::new(move || guard_token.cancel())),
        };
        let mut waiter = Box::pin(async move {
            let joined = (&mut task).await;
            guard.disarm();
            joined
        });

        tokio::select! {
            biased;
            _ = started_rx => {}
            _ = &mut waiter => panic!("supervised task must outlive a cancelled child"),
        }
        drop(waiter);

        let settled = tokio::time::timeout(Duration::from_secs(2), settled_rx)
            .await
            .expect("supervised task settles after supervision cancellation")
            .expect("cleanup sender completes");
        assert!(settled);
    }
}
