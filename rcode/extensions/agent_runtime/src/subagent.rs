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
    ActivityStatus, AgentContextState, AgentId, AgentMailbox, ChildConversation,
    ChildDisplayEvent, ContextMode, ModelSpec, OperationId, OperationMessage, OperationSource,
    SessionId, SessionModelConfig, SubagentCompletedEvent, SubagentResult,
    SubagentResultHookPayload, SubagentRoleInfo, SubagentSpawnHookPayload, SubagentSpawner,
    SubagentSpec, ToolFeedback, ToolPresentationHandle, ToolPresentationStatus,
    TurnCompletionStatus, TurnId,
    TurnMetricsRecord, TurnMetricsView, TurnState, WorkspacePolicy, validate_tool_history,
};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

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
            .spawn_subagent(parent_scope, captured_policy, spec)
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
            .spawn_subagent_presented(parent_scope, captured_policy, spec, presentation)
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
            runtime.spawn_subagent(parent_scope, captured_policy, spec)
        });
        let results = futures_util::future::join_all(runs).await;
        let mut collected = Vec::with_capacity(results.len());
        for result in results {
            collected.push(result?);
        }
        Ok(collected)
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
    ) -> CoreResult<SubagentResult> {
        self.spawn_subagent_with_presentation(parent_scope, captured_policy, spec, None)
            .await
    }

    async fn spawn_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.spawn_subagent_with_presentation(
            parent_scope,
            captured_policy,
            spec,
            Some(presentation),
        )
        .await
    }

    async fn spawn_subagent_with_presentation(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<SubagentResult> {
        let _admission = self.admit_subagent_work()?;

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

        if let Some(child_agent_id) = spec.resume_agent_id.as_ref() {
            if child_agent_id == &session.agent_id || child_agent_id == &parent.agent_id {
                return Err(CoreError::Config(
                    "subagent resume target cannot be the root or invoking agent".to_string(),
                ));
            }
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

        // FailFast gate: hooks may narrow the request or deny the spawn cleanly.
        let requested_resume_id = spec.resume_agent_id.clone();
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
        spec.resume_agent_id = requested_resume_id.clone();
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
        if let Some(child_agent_id) = &requested_resume_id {
            let child = lease
                .load_child_conversation(child_agent_id)
                .await?
                .ok_or_else(|| CoreError::Config("subagent is not registered".to_string()))?;
            if child.child_agent_id != *child_agent_id
                || child.parent_agent_id != parent.agent_id
                || child.role != spec.role
                || child.context_mode != spec.context_mode
            {
                return Err(CoreError::Config(
                    "subagent resume authorization failed".to_string(),
                ));
            }
        }
        let child_agent_id = requested_resume_id
            .clone()
            .unwrap_or_else(|| AgentId::new(format!("agent-{}", Uuid::new_v4())));
        let claim = ChildExecutionClaim::acquire(&session, child_agent_id.clone())?;
        let turn_id = TurnId::new(format!("turn-{}", Uuid::new_v4()));
        let display_guard = session.child_displays.begin(
            child_agent_id.clone(),
            Some(task_summary(&spec.task)),
            turn_id.clone(),
            None,
            &[],
            false,
        );

        let settlement = parent_scope
            .service::<SettlementRegistry>()
            .ok_or_else(|| {
                CoreError::Config(
                    "subagent spawn requires the turn's settlement registry".to_string(),
                )
            })?;
        settlement.settle_agent(&child_agent_id).await?;
        if requested_resume_id.is_some() {
            let retained_history = lease.load_messages(&child_agent_id).await?;
            validate_tool_history(&retained_history).map_err(continuation_error)?;
        }
        let inherits_session_model =
            spec.role.as_deref() == Some("task") && config.subagent_roles.is_empty();
        let session_model = if inherits_session_model {
            Some(SessionModelConfig::from_metadata(&session.meta().metadata)?)
        } else {
            None
        };
        let (session_primary, session_fallbacks) = match session_model {
            Some(settings) => (settings.primary, settings.fallbacks),
            None => (None, Vec::new()),
        };
        let role_primary = role_config
            .and_then(|role| role.model.as_deref())
            .map(ModelSpec::parse)
            .transpose()?;
        let mut primary = session_primary
            .or(role_primary)
            .unwrap_or(ModelSpec {
                provider: config.default_provider.clone(),
                model: config.default_model.clone(),
                thinking_level: None,
            });
        // Spec: AGT-API-02, PROTO-API-01
        if !inherits_session_model
            || spec.provider_override.is_some()
            || spec.model_override.is_some()
            || spec.thinking_level.is_some()
        {
            if let Some(provider) = spec.provider_override.take() {
                primary.provider = provider;
            }
            if let Some(model) = spec.model_override.take() {
                primary.model = model;
                primary.thinking_level = spec.thinking_level.take();
            } else if let Some(thinking_level) = spec.thinking_level.take() {
                primary.thinking_level = Some(thinking_level);
            }
        }
        let fallback_candidates = if inherits_session_model {
            if session_fallbacks.is_empty() {
                parse_fallback_models(&config.fallback_models)?
            } else {
                session_fallbacks
            }
        } else {
            let fallback_models = role_config
                .map(|role| role.fallback_models.as_slice())
                .filter(|fallbacks| !fallbacks.is_empty())
                .unwrap_or(config.fallback_models.as_slice());
            parse_fallback_models(fallback_models)?
        };
        let mut candidates = Vec::with_capacity(1 + fallback_candidates.len());
        candidates.push(primary);
        candidates.extend(fallback_candidates);
        let system_prompt = if inherits_session_model {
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

        if requested_resume_id.is_some() {
            let _ = lease
                .record_child_resume(&child_agent_id, now_ms())
                .await?;
        }

        let child_scope = parent_scope.fork();
        let child_mailbox = Arc::new(AgentMailbox::new(config.mailbox_capacity));
        let child_context = AgentContextState {
            session_id: parent.session_id.clone(),
            agent_id: child_agent_id.clone(),
            parent_agent_id: Some(parent.agent_id.clone()),
            depth: child_depth,
            context_mode: spec.context_mode,
            role: spec.role.clone(),
            allowed_tools: allowed_tools.clone(),
        };
        child_scope.set_local(&keys::AGENT_CONTEXT, child_context.clone());
        child_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&child_mailbox));
        // Carry the same handle explicitly into the child scope; the child never re-acquires it.
        child_scope.set_local(&SESSION_LEASE, Arc::clone(&lease));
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
        }

        if requested_resume_id.is_none() && matches!(spec.context_mode, ContextMode::ForkedSnapshot) {
            let call_ids = current_batch_call_ids(parent_scope, &parent.agent_id);
            lease
                .fork_child_messages(&parent.agent_id, &child_agent_id, call_ids)
                .await?;
        }

        if requested_resume_id.is_none() {
            let _ = lease
                .register_child_conversation(&ChildConversation {
                    child_agent_id: child_agent_id.clone(),
                    parent_agent_id: parent.agent_id.clone(),
                    role: spec.role.clone(),
                    context_mode: spec.context_mode,
                    title: spec.name.clone().filter(|name| !name.trim().is_empty()),
                    created_at: Some(now_ms()),
                    resumed_at: None,
                })
                .await?;
        }

        self.register_agent_mailbox(&parent.session_id, &child_agent_id, &child_mailbox);

        if let Some(presentation) = presentation.as_ref() {
            presentation.add_child(child_agent_id.clone());
        }

        let mut mailbox_guard = AgentMailboxGuard {
            runtime: self,
            session_id: parent.session_id.clone(),
            agent_id: child_agent_id.clone(),
            registered: true,
        };

        let child_feedback = settlement.enroll_child_diagnostic(
            &child_scope,
            OperationMessage {
                operation_id: operation_id.clone(),
                source,
                status: ActivityStatus::Cancelled,
                kind: rcode_protocol::operation_message_kinds::SUBAGENT_CANCELLED,
                content: "Child cancelled".to_string(),
            },
        );
        self.publish_logged(
            &child_scope,
            &topics::AGENT_SUBAGENT_SPAWNED,
            rcode_protocol::SubagentSpawnedEvent {
                session_id: parent.session_id.clone(),
                parent_agent_id: parent.agent_id.clone(),
                child_agent_id: child_agent_id.clone(),
                depth: child_depth,
                context_mode: spec.context_mode,
                task_summary: task_summary(&spec.task),
                operation_id: operation_id.clone(),
            },
        )
        .await;

        let turn_scope = child_scope.fork_pinned();
        install_execution_state(&turn_scope)?;
        let execution_metrics = ExecutionMetrics::child(
            child_agent_id.clone(),
            turn_id.clone(),
            parent_scope.get_inherited(&EXECUTION_METRICS)?.as_ref(),
        );
        turn_scope.set_local(&EXECUTION_METRICS, execution_metrics.clone());
        turn_scope.set_local(
            &keys::TURN_STATE,
            TurnState {
                session_id: parent.session_id.clone(),
                agent_id: child_agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: candidates[0].provider.clone(),
                model: candidates[0].model.clone(),
                started_at_ms: now_ms(),
            },
        );
        let input_anchor = execution_metrics.execution_input_anchor(&session.session_id);
        display_guard.set_input_anchor(input_anchor.as_ref().ok().cloned());
        let mut prompt_cache = PromptCacheExecution::new(child_agent_id.clone());

        let run = self.execute_subagent_turn(
            &turn_scope,
            &session,
            &child_context,
            &config,
            &turn_id,
            &spec.task,
            input_anchor,
            candidates,
            max_iterations,
            temperature,
            max_tokens,
            system_prompt,
            &lease,
            &mut prompt_cache,
            &execution_metrics,
        );
        let mut outcome = match spec.timeout_ms {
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
        if let Err(error) = settlement.settle_scope_tree(&turn_scope, &self.root).await {
            apply_settlement_failure(
                &mut outcome.status,
                &mut outcome.final_content,
                &mut outcome.error,
                error,
            );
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
            return Err(CoreError::Config(
                "subagent is already executing".to_string(),
            ));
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
    let mut content = format!("Child {label}");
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
            resume_agent_id: None,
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
