//! Homogeneous multi-iteration agent loop shared by submitted turns and subagents.
//!
//! One `Turn Scope` pins configuration, drains the agent mailbox, drives `LlmProvider` streaming,
//! runs tool batches directly through `dyn ToolExecutor` under the caller scope, and emits the
//! canonical typed turn/LLM events in deterministic order.
//!
//! Spec: AGT-API-04, AGT-ACC-01, AGT-ACC-02, AGT-DEC-01, CTR-DEC-07
//! Session metadata selects main-agent models; candidates fall back only before streamed output.

use crate::config::{read_config_snapshot, AgentRuntimeConfig};
use crate::lease::SESSION_LEASE;
use crate::runtime::{ActiveTurn, RuntimeCore, SessionHandle};
use crate::util::{lock_or_recover, now_ms};
use futures_util::StreamExt;
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::hooks;
use rcode_protocol::keys;
use rcode_protocol::topics;
use rcode_protocol::{
    AgentContextState, DialogMessage, FinishReason, LlmErrorEvent, LlmErrorHookPayload,
    LlmProvider, LlmRequest, LlmRequestHookPayload, LlmRequestSentEvent, LlmResponse,
    LlmResponseChunkEvent, LlmResponseCompletedEvent, LlmResponseHookPayload, LlmStreamEvent,
    LlmThinkingChunkEvent, ModelSpec, ProviderRegistry, SessionLease, SessionModelConfig,
    ThinkingDisplay, TokenUsage, ToolCallRequest, ToolCallResult, ToolDefinition, ToolExecutor,
    ToolRegistry, TurnCompleteHookPayload, TurnCompletionStatus, TurnId, TurnInputHookPayload,
    TurnStartedEvent, TurnState, TurnSubmittedEvent, THINKING_DISPLAY_KEY,
};
use std::sync::Arc;
use std::time::Duration;

/// Terminal result of one homogeneous agent turn.
#[derive(Debug, Clone)]
pub(crate) struct TurnOutcome {
    pub(crate) status: TurnCompletionStatus,
    pub(crate) final_content: Option<String>,
    pub(crate) error: Option<String>,
    pub(crate) total_usage: TokenUsage,
}

impl TurnOutcome {
    pub(crate) fn completed(content: String, total_usage: TokenUsage) -> Self {
        Self {
            status: TurnCompletionStatus::Completed,
            final_content: Some(content),
            error: None,
            total_usage,
        }
    }

    pub(crate) fn cancelled(total_usage: TokenUsage) -> Self {
        Self {
            status: TurnCompletionStatus::Cancelled,
            final_content: None,
            error: None,
            total_usage,
        }
    }

    pub(crate) fn failed(error: impl std::fmt::Display) -> Self {
        Self {
            status: TurnCompletionStatus::Failed,
            final_content: None,
            error: Some(error.to_string()),
            total_usage: TokenUsage::default(),
        }
    }
}

enum LlmFailure {
    Cancelled,
    Error {
        error: CoreError,
        emitted_progress: bool,
    },
}

/// One successful provider attempt plus whether that attempt already streamed thinking.
struct LlmSuccess {
    response: LlmResponse,
    thinking_streamed: bool,
}

enum ToolFailure {
    Cancelled,
    Error(CoreError),
}

/// Outcome of acquiring the turn-scoped lease before the first store access.
enum LeaseAcquisition {
    Acquired(Arc<dyn SessionLease>),
    Cancelled,
    Failed(String),
}

/// Clears the active-turn pointer before its completion event and on every early exit.
struct ActiveTurnGuard<'a> {
    session: &'a SessionHandle,
    turn_id: &'a TurnId,
}

impl ActiveTurnGuard<'_> {
    fn clear(&self) {
        let mut active = lock_or_recover(&self.session.active_turn);
        if active
            .as_ref()
            .map_or(false, |active| &active.turn_id == self.turn_id)
        {
            *active = None;
        }
    }
}

impl Drop for ActiveTurnGuard<'_> {
    fn drop(&mut self) {
        self.clear();
    }
}

impl RuntimeCore {
    /// Executes one frontend-submitted turn inside a pinned `Turn Scope` (`AGT-API-04`).
    pub(crate) async fn run_turn(
        &self,
        session: &Arc<SessionHandle>,
        job: &TurnSubmittedEvent,
    ) {
        let turn_scope = session.agent_scope.fork_pinned();
        // Visible to `cancel_turn` before any await, including while the lease is pending.
        *lock_or_recover(&session.active_turn) = Some(ActiveTurn {
            turn_id: job.turn_id.clone(),
            scope: turn_scope.clone(),
        });
        let active_turn_guard = ActiveTurnGuard {
            session: session.as_ref(),
            turn_id: &job.turn_id,
        };

        let agent = match session.agent_scope.get_local(&keys::AGENT_CONTEXT) {
            Ok(Some(agent)) => agent,
            Ok(None) => {
                active_turn_guard.clear();
                self.fail_session_turn(session, job, "agent context state is missing".to_string())
                    .await;
                return;
            }
            Err(error) => {
                active_turn_guard.clear();
                self.fail_session_turn(session, job, error.to_string()).await;
                return;
            }
        };

        let config = match read_config_snapshot(&turn_scope.config()) {
            Ok(config) => config,
            Err(error) => {
                active_turn_guard.clear();
                self.fail_session_turn(session, job, error.to_string()).await;
                return;
            }
        };

        // Apply the new turn's pinned quota to the one shared session pool. The limit changes in
        // place; permits held by already-running subagents remain counted (`AGT-ACC-05`).
        session.quota.set_limit(config.max_concurrent_subagents);

        let config_version = turn_scope.config().version();
        self.publish_logged(
            &turn_scope,
            &topics::SESSION_TURN_STARTED,
            TurnStartedEvent {
                session_id: session.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: job.turn_id.clone(),
                config_version,
            },
        )
        .await;

        // Acquire exactly one lease before any store access and carry it through the whole turn
        // (`AGT-API-07`, `PROTO-INV-04`). Acquisition is cancellation-safe.
        let (outcome, lease) = match self.acquire_turn_lease(&turn_scope, session).await {
            LeaseAcquisition::Acquired(lease) => {
                turn_scope.set_local(&SESSION_LEASE, Arc::clone(&lease));
                let outcome = self
                    .execute_session_turn(&turn_scope, session, &agent, &config, job, &lease)
                    .await;
                (outcome, Some(lease))
            }
            LeaseAcquisition::Cancelled => {
                (TurnOutcome::cancelled(TokenUsage::default()), None)
            }
            LeaseAcquisition::Failed(error) => (TurnOutcome::failed(error), None),
        };

        let event = rcode_protocol::TurnCompletedEvent {
            session_id: session.session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: job.turn_id.clone(),
            status: outcome.status,
            final_content: outcome.final_content,
            error: outcome.error,
            total_usage: outcome.total_usage,
        };
        let mut payload = TurnCompleteHookPayload { event };
        if let Err(error) = turn_scope
            .hooks()
            .trigger(&hooks::SESSION_AFTER_TURN, &turn_scope, &mut payload)
            .await
        {
            tracing::warn!(%error, "session.after_turn hook chain failed");
        }
        // Let the existing completion event refresh status after the active-turn pointer clears.
        active_turn_guard.clear();
        self.publish_logged(
            &turn_scope,
            &topics::SESSION_TURN_COMPLETED,
            payload.event,
        )
        .await;

        // The turn owner releases exactly once on every exit path, after its last store access
        // and hook (`AGT-API-07`). Nested work never releases this handle.
        if let Some(lease) = lease {
            if let Err(error) = lease.release().await {
                tracing::warn!(%error, "failed to release the turn session lease");
            }
        }
    }

    /// Acquires the session's exclusive lease, dropping the waiter on turn cancellation without
    /// disturbing a lease held by another turn or process (`AGT-API-07`).
    async fn acquire_turn_lease(
        &self,
        turn_scope: &Scope,
        session: &SessionHandle,
    ) -> LeaseAcquisition {
        let acquisition = tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => return LeaseAcquisition::Cancelled,
            result = session.store.lease_session(&session.session_id) => result,
        };
        match acquisition {
            Ok(lease) => LeaseAcquisition::Acquired(lease),
            Err(error) => LeaseAcquisition::Failed(error.to_string()),
        }
    }

    async fn fail_session_turn(
        &self,
        session: &SessionHandle,
        job: &TurnSubmittedEvent,
        error: String,
    ) {
        let payload = rcode_protocol::TurnCompletedEvent {
            session_id: session.session_id.clone(),
            agent_id: session.agent_id.clone(),
            turn_id: job.turn_id.clone(),
            status: TurnCompletionStatus::Failed,
            final_content: None,
            error: Some(error),
            total_usage: TokenUsage::default(),
        };
        self.publish_logged(
            &session.scope,
            &topics::SESSION_TURN_COMPLETED,
            payload,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_session_turn(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        job: &TurnSubmittedEvent,
        lease: &Arc<dyn SessionLease>,
    ) -> TurnOutcome {
        // Spec: AGT-ACC-15
        let session_meta = session.meta();
        let session_model = match SessionModelConfig::from_metadata(&session_meta.metadata) {
            Ok(session_model) => session_model,
            Err(error) => return TurnOutcome::failed(error),
        };
        let SessionModelConfig {
            primary,
            fallbacks: session_fallbacks,
        } = session_model;
        let fallbacks = if session_fallbacks.is_empty() {
            match config
                .fallback_models
                .iter()
                .map(|fallback| ModelSpec::parse(fallback))
                .collect::<CoreResult<Vec<_>>>()
            {
                Ok(fallbacks) => fallbacks,
                Err(error) => return TurnOutcome::failed(error),
            }
        } else {
            session_fallbacks
        };
        let primary = primary.unwrap_or(ModelSpec {
            provider: config.default_provider.clone(),
            model: config.default_model.clone(),
            thinking_level: None,
        });
        let mut candidates = Vec::with_capacity(1 + fallbacks.len());
        candidates.push(primary);
        candidates.extend(fallbacks);

        let mut hook_payload = TurnInputHookPayload {
            session_id: session.session_id.clone(),
            turn_id: job.turn_id.clone(),
            input: job.input.clone(),
            short_circuit_reply: None,
        };
        match turn_scope
            .hooks()
            .trigger(&hooks::SESSION_BEFORE_TURN, turn_scope, &mut hook_payload)
            .await
        {
            Ok(HookOutcome::Continue) => {}
            Ok(HookOutcome::ShortCircuit) => {
                // AGT-API-04 step 1: no LLM call, no history mutation.
                return TurnOutcome {
                    status: TurnCompletionStatus::ShortCircuited,
                    final_content: hook_payload.short_circuit_reply,
                    error: None,
                    total_usage: TokenUsage::default(),
                };
            }
            Err(error) => return TurnOutcome::failed(error),
        }

        let user_message = DialogMessage::user(hook_payload.input, now_ms());
        if let Err(error) = lease.append_message(&agent.agent_id, user_message).await {
            return TurnOutcome::failed(error);
        }

        self.execute_loop(
            turn_scope,
            session,
            agent,
            config,
            &job.turn_id,
            candidates,
            config.system_prompt.clone(),
            config.max_tool_iterations,
            config.temperature,
            config.max_tokens,
            lease,
        )
        .await
    }

    /// Appends the subagent task prompt and runs the same homogeneous loop (`AGT-DEC-01`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_subagent_turn(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        turn_id: &TurnId,
        task: &str,
        candidates: Vec<ModelSpec>,
        max_iterations: u32,
        temperature: Option<f32>,
        max_tokens: Option<u32>,
        system_prompt: Option<String>,
        lease: &Arc<dyn SessionLease>,
    ) -> TurnOutcome {
        let task_message = DialogMessage::user(task.to_string(), now_ms());
        if let Err(error) = lease.append_message(&agent.agent_id, task_message).await {
            return TurnOutcome::failed(error);
        }
        self.execute_loop(
            turn_scope,
            session,
            agent,
            config,
            turn_id,
            candidates,
            system_prompt,
            max_iterations,
            temperature,
            max_tokens,
            lease,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_loop(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        turn_id: &TurnId,
        candidates: Vec<ModelSpec>,
        system_prompt: Option<String>,
        max_iterations: u32,
        temperature: Option<f32>,
        max_tokens: Option<u32>,
        lease: &Arc<dyn SessionLease>,
    ) -> TurnOutcome {
        let Some(initial_candidate) = candidates.first() else {
            return TurnOutcome::failed("no model candidates are configured");
        };
        let mailbox = match turn_scope.get_inherited(&keys::AGENT_MAILBOX) {
            Ok(Some(mailbox)) => mailbox,
            Ok(None) => {
                return TurnOutcome::failed(
                    "agent mailbox state is missing from the agent context scope",
                )
            }
            Err(error) => return TurnOutcome::failed(error),
        };

        turn_scope.set_local(
            &keys::TURN_STATE,
            TurnState {
                session_id: session.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration: 0,
                provider: initial_candidate.provider.clone(),
                model: initial_candidate.model.clone(),
                started_at_ms: now_ms(),
            },
        );

        let mut total_usage = TokenUsage::default();
        let mut last_content: Option<String> = None;

        for iteration in 1..=max_iterations.max(1) {
            if turn_scope.cancellation().is_cancelled() {
                return TurnOutcome::cancelled(total_usage);
            }

            // Mailbox delivery notices become structured system messages for this iteration.
            for message in mailbox.drain_all() {
                let mut notice = DialogMessage::system(message.body, now_ms());
                notice
                    .extra
                    .insert("mailbox_from".to_string(), message.from.0.clone().into());
                notice
                    .extra
                    .insert("mailbox_kind".to_string(), message.kind.clone().into());
                notice
                    .extra
                    .insert("mailbox_to".to_string(), message.to.0.clone().into());
                if let Err(error) = lease.append_message(&agent.agent_id, notice).await {
                    return TurnOutcome::failed(error);
                }
            }


            let mut messages = match lease.load_messages(&agent.agent_id).await {
                Ok(messages) => messages,
                Err(error) => return TurnOutcome::failed(error),
            };
            // Persisted display-only thinking stays in history but never reaches hooks or providers.
            for message in &mut messages {
                message.extra.remove(THINKING_DISPLAY_KEY);
            }
            let tools: Vec<ToolDefinition> = match turn_scope.service::<ToolRegistry>() {
                Some(registry) => registry.definitions(agent.allowed_tools.as_deref()),
                None => Vec::new(),
            };
            let mut candidate_messages = Some(messages);
            let mut candidate_tools = Some(tools);
            let mut fallback_messages = None;
            let mut fallback_tools = None;
            let mut response = None;
            let mut thinking_streamed = false;
            for (candidate_index, candidate) in candidates.iter().enumerate() {
                if let Err(error) = turn_scope.update_local(&keys::TURN_STATE, |state| {
                    state.iteration = iteration;
                    state.provider = candidate.provider.clone();
                    state.model = candidate.model.clone();
                }) {
                    return TurnOutcome::failed(error);
                }

                let (messages, tools) = if candidate_index == 0 {
                    let messages = candidate_messages
                        .take()
                        .expect("the first candidate owns the loaded turn messages");
                    let tools = candidate_tools
                        .take()
                        .expect("the first candidate owns the loaded tool definitions");
                    if candidates.len() > 1 {
                        fallback_messages = Some(messages.clone());
                        fallback_tools = Some(tools.clone());
                    }
                    (messages, tools)
                } else {
                    (
                        fallback_messages
                            .as_ref()
                            .expect("fallback candidates retain the original turn messages")
                            .clone(),
                        fallback_tools
                            .as_ref()
                            .expect("fallback candidates retain the original tool definitions")
                            .clone(),
                    )
                };
                let request = LlmRequest {
                    provider: candidate.provider.clone(),
                    model: candidate.model.clone(),
                    system_prompt: system_prompt.clone(),
                    messages,
                    tools,
                    temperature,
                    max_tokens,
                    timeout_ms: Some(config.request_timeout_ms),
                    max_retries: Some(config.max_retries),
                    thinking_level: candidate.thinking_level.clone(),
                    extra: serde_json::Map::new(),
                };

                let mut request_payload = LlmRequestHookPayload {
                    session_id: session.session_id.clone(),
                    agent_id: agent.agent_id.clone(),
                    turn_id: turn_id.clone(),
                    request,
                    short_circuit_response: None,
                };
                match turn_scope
                    .hooks()
                    .trigger(&hooks::LLM_BEFORE_REQUEST, turn_scope, &mut request_payload)
                    .await
                {
                    Err(error) => return TurnOutcome::failed(error),
                    Ok(HookOutcome::ShortCircuit) => {
                        response = Some(request_payload.short_circuit_response.unwrap_or_else(|| {
                            LlmResponse {
                                message: DialogMessage::assistant(
                                    String::new(),
                                    Vec::new(),
                                    now_ms(),
                                ),
                                finish_reason: FinishReason::Stop,
                                usage: TokenUsage::default(),
                                extra: serde_json::Map::new(),
                            }
                        }));
                        break;
                    }
                    Ok(HookOutcome::Continue) => {}
                }

                let request = request_payload.request;
                let provider_impl = match self.resolve_provider(turn_scope, &request.provider) {
                    Ok(provider_impl) => provider_impl,
                    Err(error) => {
                        if candidate_index + 1 < candidates.len() {
                            tracing::warn!(
                                provider = %request.provider,
                                model = %request.model,
                                %error,
                                "LLM provider resolution failed before streaming; trying the next candidate"
                            );
                            continue;
                        }
                        self.report_llm_error(
                            turn_scope,
                            session,
                            agent,
                            turn_id,
                            &request.provider,
                            error.to_string(),
                            false,
                        )
                        .await;
                        return TurnOutcome::failed(error);
                    }
                };
                self.publish_logged(
                    turn_scope,
                    &topics::LLM_REQUEST_SENT,
                    LlmRequestSentEvent {
                        session_id: session.session_id.clone(),
                        agent_id: agent.agent_id.clone(),
                        turn_id: turn_id.clone(),
                        provider: request.provider.clone(),
                        model: request.model.clone(),
                        message_count: request.messages.len(),
                        tool_count: request.tools.len(),
                    },
                )
                .await;

                match self
                    .invoke_llm(
                        turn_scope,
                        session,
                        agent,
                        turn_id,
                        &provider_impl,
                        &request,
                        config,
                    )
                    .await
                {
                    Ok(LlmSuccess {
                        response: llm_response,
                        thinking_streamed: llm_thinking_streamed,
                    }) => {
                        response = Some(llm_response);
                        thinking_streamed = llm_thinking_streamed;
                        break;
                    }
                    Err(LlmFailure::Cancelled) => {
                        self.report_llm_error(
                            turn_scope,
                            session,
                            agent,
                            turn_id,
                            &request.provider,
                            "LLM call cancelled".to_string(),
                            false,
                        )
                        .await;
                        return TurnOutcome::cancelled(total_usage);
                    }
                    Err(LlmFailure::Error {
                        error,
                        emitted_progress,
                    }) => {
                        if !emitted_progress && candidate_index + 1 < candidates.len() {
                            tracing::warn!(
                                provider = %request.provider,
                                model = %request.model,
                                %error,
                                "LLM candidate failed before emitting stream output; trying the next candidate"
                            );
                            continue;
                        }
                        self.report_llm_error(
                            turn_scope,
                            session,
                            agent,
                            turn_id,
                            &request.provider,
                            error.to_string(),
                            false,
                        )
                        .await;
                        return TurnOutcome::failed(error);
                    }
                }
            }
            let response = match response {
                Some(response) => response,
                None => return TurnOutcome::failed("no model candidate produced a response"),
            };

            let mut response_payload = LlmResponseHookPayload {
                session_id: session.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: turn_id.clone(),
                response,
            };
            if let Err(error) = turn_scope
                .hooks()
                .trigger(&hooks::LLM_AFTER_RESPONSE, turn_scope, &mut response_payload)
                .await
            {
                return TurnOutcome::failed(error);
            }
            let response = response_payload.response;
            // Completed thinking contributes only when it is a valid nonempty string (`AGT-API-04`).
            let completed_thinking = response
                .extra
                .get("thinking")
                .and_then(|value| value.as_str())
                .filter(|thinking| !thinking.is_empty())
                .map(str::to_string);
            // Completed thinking is a fallback for attempts that never streamed it (`AGT-API-04`).
            if !thinking_streamed {
                if let Some(thinking) = completed_thinking.as_deref() {
                    self.publish_logged(
                        turn_scope,
                        &topics::LLM_THINKING_CHUNK,
                        LlmThinkingChunkEvent {
                            session_id: session.session_id.clone(),
                            agent_id: agent.agent_id.clone(),
                            turn_id: turn_id.clone(),
                            delta: thinking.to_string(),
                        },
                    )
                    .await;
                }
            }
            total_usage.input_tokens = total_usage
                .input_tokens
                .saturating_add(response.usage.input_tokens);
            total_usage.output_tokens = total_usage
                .output_tokens
                .saturating_add(response.usage.output_tokens);

            let mut assistant = response.message;
            // Only this turn's completed thinking may persist; provider-supplied keys never survive.
            assistant.extra.remove(THINKING_DISPLAY_KEY);
            if let Some(thinking) = completed_thinking {
                if let Ok(display) = serde_json::to_value(ThinkingDisplay {
                    turn_id: turn_id.clone(),
                    text: thinking,
                }) {
                    assistant.extra.insert(THINKING_DISPLAY_KEY.to_string(), display);
                }
            }
            let content = assistant.content.clone();
            let has_tool_calls = !assistant.tool_calls.is_empty();
            let tool_calls = if has_tool_calls {
                assistant.tool_calls.clone()
            } else {
                Vec::new()
            };
            if let Err(error) = lease
                .append_message(&agent.agent_id, assistant.clone())
                .await
            {
                return TurnOutcome::failed(error);
            }
            self.publish_logged(
                turn_scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session.session_id.clone(),
                    agent_id: agent.agent_id.clone(),
                    turn_id: turn_id.clone(),
                    message: assistant,
                    finish_reason: response.finish_reason,
                    usage: response.usage,
                },
            )
            .await;

            if !has_tool_calls {
                return TurnOutcome::completed(content, total_usage);
            }
            last_content = Some(content);

            let batch_id = format!("{}:batch-{}", turn_id.0, iteration);
            match self
                .invoke_tools(turn_scope, batch_id, &tool_calls, config)
                .await
            {
                Ok(results) => {
                    if let Err(error) = self
                        .append_tool_results(lease, agent, &results)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                }
                Err(ToolFailure::Cancelled) => return TurnOutcome::cancelled(total_usage),
                Err(ToolFailure::Error(error)) => {
                    let results = error_results(&tool_calls, &error);
                    if let Err(error) = self
                        .append_tool_results(lease, agent, &results)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                }
            }
        }

        TurnOutcome {
            status: TurnCompletionStatus::MaxIterationsReached,
            final_content: last_content,
            error: None,
            total_usage,
        }
    }

    async fn append_tool_results(
        &self,
        lease: &Arc<dyn SessionLease>,
        agent: &AgentContextState,
        results: &[ToolCallResult],
    ) -> CoreResult<()> {
        for result in results {
            let message = DialogMessage::tool_result(result, now_ms());
            lease.append_message(&agent.agent_id, message).await?;
        }
        Ok(())
    }

    fn resolve_provider(
        &self,
        turn_scope: &Scope,
        provider_id: &str,
    ) -> CoreResult<Arc<dyn LlmProvider>> {
        let registry = turn_scope
            .service::<ProviderRegistry>()
            .ok_or(CoreError::ServiceMissing("rcode_protocol::ProviderRegistry"))?;
        registry.get(provider_id).ok_or_else(|| CoreError::External {
            extension: "rcode-agent-runtime".to_string(),
            message: format!("LLM provider '{provider_id}' is not registered"),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_llm(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        turn_id: &TurnId,
        provider: &Arc<dyn LlmProvider>,
        request: &LlmRequest,
        config: &AgentRuntimeConfig,
    ) -> Result<LlmSuccess, LlmFailure> {
        let timeout_ms = config.request_timeout_ms;
        let mut attempt = 0u32;
        let mut emitted_progress = false;
        loop {
            if turn_scope.cancellation().is_cancelled() {
                return Err(LlmFailure::Cancelled);
            }
            let result = if config.stream_responses {
                self.stream_llm(
                    turn_scope,
                    session,
                    agent,
                    turn_id,
                    provider,
                    request,
                    timeout_ms,
                )
                .await
            } else {
                tokio::select! {
                    biased;
                    _ = turn_scope.cancellation().cancelled() => {
                        return Err(LlmFailure::Cancelled);
                    }
                    result = tokio::time::timeout(
                        Duration::from_millis(timeout_ms),
                        provider.complete(turn_scope, request),
                    ) => match result {
                        Ok(response) => response
                            .map(|response| LlmSuccess {
                                response,
                                thinking_streamed: false,
                            })
                            .map_err(|error| LlmFailure::Error {
                                error,
                                emitted_progress: false,
                            }),
                        Err(_) => Err(LlmFailure::Error {
                            error: CoreError::Timeout {
                                operation: "llm.complete".to_string(),
                                timeout_ms,
                            },
                            emitted_progress: false,
                        }),
                    },
                }
            };
            match result {
                Ok(success) => return Ok(success),
                Err(LlmFailure::Cancelled) => return Err(LlmFailure::Cancelled),
                Err(LlmFailure::Error {
                    error,
                    emitted_progress: attempt_emitted_progress,
                }) => {
                    emitted_progress |= attempt_emitted_progress;
                    if emitted_progress || attempt >= config.max_retries {
                        return Err(LlmFailure::Error {
                            error,
                            emitted_progress,
                        });
                    }
                    attempt += 1;
                    tracing::debug!(attempt, %error, "retrying LLM call");
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_llm(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        turn_id: &TurnId,
        provider: &Arc<dyn LlmProvider>,
        request: &LlmRequest,
        timeout_ms: u64,
    ) -> Result<LlmSuccess, LlmFailure> {
        let stream = tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => {
                return Err(LlmFailure::Cancelled);
            }
            result = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                provider.stream(turn_scope, request),
            ) => match result {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => return Err(LlmFailure::Error {
                    error,
                    emitted_progress: false,
                }),
                Err(_) => {
                    return Err(LlmFailure::Error {
                        error: CoreError::Timeout {
                            operation: "llm.stream".to_string(),
                            timeout_ms,
                        },
                        emitted_progress: false,
                    });
                }
            },
        };
        let mut stream = stream;
        let mut emitted_progress = false;
        let mut thinking_streamed = false;

        let collect = async {
            while let Some(item) = stream.next().await {
                let event = match item {
                    Ok(event) => event,
                    Err(error) => return Err(error),
                };
                match event {
                    LlmStreamEvent::TextDelta(delta) => {
                        emitted_progress = true;
                        self.publish_logged(
                            turn_scope,
                            &topics::LLM_RESPONSE_CHUNK,
                            LlmResponseChunkEvent {
                                session_id: session.session_id.clone(),
                                agent_id: agent.agent_id.clone(),
                                turn_id: turn_id.clone(),
                                delta,
                            },
                        )
                        .await;
                    }
                    LlmStreamEvent::ThinkingDelta(delta) => {
                        if !delta.is_empty() {
                            emitted_progress = true;
                            thinking_streamed = true;
                            self.publish_logged(
                                turn_scope,
                                &topics::LLM_THINKING_CHUNK,
                                LlmThinkingChunkEvent {
                                    session_id: session.session_id.clone(),
                                    agent_id: agent.agent_id.clone(),
                                    turn_id: turn_id.clone(),
                                    delta,
                                },
                            )
                            .await;
                        }
                    }
                    LlmStreamEvent::Completed(response) => {
                        return Ok::<Option<LlmResponse>, CoreError>(Some(response));
                    }
                }
            }
            Ok::<Option<LlmResponse>, CoreError>(None)
        };

        let collection_result = tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => {
                return Err(LlmFailure::Cancelled);
            }
            result = tokio::time::timeout(Duration::from_millis(timeout_ms), collect) => result,
        };
        let collected = match collection_result {
            Ok(Ok(collected)) => collected,
            Ok(Err(error)) => {
                return Err(LlmFailure::Error {
                    error,
                    emitted_progress,
                });
            }
            Err(_) => {
                return Err(LlmFailure::Error {
                    error: CoreError::Timeout {
                        operation: "llm.stream".to_string(),
                        timeout_ms,
                    },
                    emitted_progress,
                });
            }
        };

        match collected {
            Some(response) => Ok(LlmSuccess {
                response,
                thinking_streamed,
            }),
            None => Err(LlmFailure::Error {
                error: CoreError::External {
                    extension: "rcode-agent-runtime".to_string(),
                    message: "LLM stream ended without a completed response".to_string(),
                },
                emitted_progress,
            }),
        }
    }

    async fn invoke_tools(
        &self,
        turn_scope: &Scope,
        batch_id: String,
        calls: &[ToolCallRequest],
        config: &AgentRuntimeConfig,
    ) -> Result<Vec<ToolCallResult>, ToolFailure> {
        // Minimal compositions may omit tool_runtime: model the calls as errored results
        // instead of failing the whole turn (`AGT-API-04`).
        let executor: Arc<dyn ToolExecutor> = turn_scope
            .service::<dyn ToolExecutor>()
            .ok_or(ToolFailure::Error(CoreError::ServiceMissing(
                "rcode_protocol::ToolExecutor",
            )))?;
        let timeout_ms = config.tool_batch_timeout_ms;
        tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => Err(ToolFailure::Cancelled),
            result = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                executor.execute_batch(turn_scope, batch_id, calls.to_vec()),
            ) => match result {
                Ok(results) => results.map_err(ToolFailure::Error),
                Err(_) => Err(ToolFailure::Error(CoreError::Timeout {
                    operation: "tool.batch".to_string(),
                    timeout_ms,
                })),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn report_llm_error(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        turn_id: &TurnId,
        provider: &str,
        message: String,
        retryable: bool,
    ) {
        let event = LlmErrorEvent {
            session_id: session.session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: turn_id.clone(),
            provider: provider.to_string(),
            message,
            retryable,
        };
        self.publish_logged(turn_scope, &topics::LLM_ERROR, event.clone())
            .await;
        let mut payload = LlmErrorHookPayload { event };
        if let Err(error) = turn_scope
            .hooks()
            .trigger(&hooks::LLM_ON_ERROR, turn_scope, &mut payload)
            .await
        {
            tracing::warn!(%error, "llm.on_error hook chain failed");
        }
    }
}

fn error_results(calls: &[ToolCallRequest], error: &CoreError) -> Vec<ToolCallResult> {
    calls
        .iter()
        .map(|call| ToolCallResult {
            call_id: call.id.clone(),
            name: call.name.clone(),
            output: format!("tool execution failed: {error}"),
            is_error: true,
            truncated: false,
        })
        .collect()
}
