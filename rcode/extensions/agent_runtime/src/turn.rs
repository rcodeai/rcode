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
    LlmThinkingChunkEvent, ModelSpec, NativeContinuationCapability, NativeContinuationDialect,
    ProviderContinuation, ProviderRegistry, Role, SessionLease, SessionModelConfig, ThinkingDisplay,
    TokenUsage, ToolCallRequest, ToolCallResult, ToolDefinition, ToolExecutor, ToolRegistry,
    TurnCompleteHookPayload, TurnCompletionStatus, TurnId, TurnInputHookPayload,
    TurnStartedEvent, TurnState, TurnSubmittedEvent, PROVIDER_CONTINUATION_KEY,
    THINKING_DISPLAY_KEY, TOOL_RESULT_IS_ERROR_KEY,
};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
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

struct NativeHistoryEntry {
    index: usize,
    value: serde_json::Value,
    continuation: ProviderContinuation,
}

struct ProviderAttempt {
    request: LlmRequest,
    provider: Arc<dyn LlmProvider>,
    capability: Option<NativeContinuationCapability>,
}

struct PinnedNativeProvider {
    provider: Arc<dyn LlmProvider>,
    provider_id: String,
    model: String,
    capability: NativeContinuationCapability,
}

struct NativeResponseState {
    value: serde_json::Value,
    content: String,
    tool_calls: Vec<ToolCallRequest>,
}

struct CommittedNativeState {
    index: usize,
    value: serde_json::Value,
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

fn continuation_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: "rcode-agent-runtime".to_string(),
        message: message.into(),
    }
}

fn validate_tool_calls(calls: &[ToolCallRequest]) -> CoreResult<()> {
    let mut ids = HashSet::with_capacity(calls.len());
    for call in calls {
        if call.id.is_empty() || call.name.is_empty() {
            return Err(continuation_error(
                "tool-call batch contains an empty call ID or name",
            ));
        }
        if !ids.insert(call.id.as_str()) {
            return Err(continuation_error(format!(
                "tool-call batch contains duplicate call ID '{}'",
                call.id
            )));
        }
    }
    Ok(())
}

fn validate_tool_history(messages: &[DialogMessage]) -> CoreResult<()> {
    let mut index = 0usize;
    while index < messages.len() {
        let message = &messages[index];
        if message.role != Role::Tool && message.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY) {
            return Err(continuation_error(format!(
                "'{TOOL_RESULT_IS_ERROR_KEY}' is reserved for tool-result history messages"
            )));
        }
        if message.role == Role::Tool {
            return Err(continuation_error(format!(
                "unmatched tool result at history message {index}"
            )));
        }
        if message.tool_calls.is_empty() {
            index += 1;
            continue;
        }
        if message.role != Role::Assistant {
            return Err(continuation_error(format!(
                "non-assistant history message {index} contains tool calls"
            )));
        }
        validate_tool_calls(&message.tool_calls)?;
        for (call_index, call) in message.tool_calls.iter().enumerate() {
            let result_index = index + call_index + 1;
            let Some(result) = messages.get(result_index) else {
                return Err(continuation_error(format!(
                    "tool-call batch from history message {index} is missing ordered results"
                )));
            };
            if result.role != Role::Tool {
                return Err(continuation_error(format!(
                    "tool-call batch from history message {index} is missing its ordered result before history message {result_index}"
                )));
            }
            if result
                .extra
                .get(TOOL_RESULT_IS_ERROR_KEY)
                .map_or(false, |value| !value.is_boolean())
            {
                return Err(continuation_error(format!(
                    "tool result at history message {result_index} has a malformed '{TOOL_RESULT_IS_ERROR_KEY}' marker"
                )));
            }
            if !result.tool_calls.is_empty() {
                return Err(continuation_error(format!(
                    "tool result at history message {result_index} contains tool calls"
                )));
            }
            if result.tool_call_id.as_deref() != Some(call.id.as_str()) {
                return Err(continuation_error(format!(
                    "tool result at history message {result_index} does not match call '{}' from history message {index}",
                    call.id
                )));
            }
        }
        index += message.tool_calls.len() + 1;
    }
    Ok(())
}

fn validate_tool_results(calls: &[ToolCallRequest], results: &[ToolCallResult]) -> CoreResult<()> {
    validate_tool_calls(calls)?;
    if results.len() != calls.len() {
        return Err(continuation_error(format!(
            "tool executor returned {} results for {} calls",
            results.len(),
            calls.len()
        )));
    }
    for (index, (call, result)) in calls.iter().zip(results).enumerate() {
        if result.call_id != call.id || result.name != call.name {
            return Err(continuation_error(format!(
                "tool result {index} does not match call '{}' in order",
                call.id
            )));
        }
    }
    Ok(())
}

fn snapshot_native_history(messages: &[DialogMessage]) -> CoreResult<Vec<NativeHistoryEntry>> {
    validate_tool_history(messages)?;
    let mut continuations = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        let Some(value) = message.extra.get(PROVIDER_CONTINUATION_KEY) else {
            continue;
        };
        if message.role != Role::Assistant {
            return Err(continuation_error(format!(
                "'{PROVIDER_CONTINUATION_KEY}' is only valid on assistant history messages (message {index})"
            )));
        }
        let continuation: ProviderContinuation = serde_json::from_value(value.clone())
            .map_err(|_| {
                continuation_error(format!(
                    "malformed native continuation at history message {index}"
                ))
            })?;
        if continuation.version != 1 {
            return Err(continuation_error(format!(
                "unsupported native continuation version {} at history message {index}",
                continuation.version
            )));
        }
        if continuation.scope.is_empty() {
            return Err(continuation_error(format!(
                "native continuation at history message {index} has no stable scope"
            )));
        }
        if continuation.prefix.len() != 64
            || !continuation
                .prefix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(continuation_error(format!(
                "native continuation at history message {index} has a malformed SHA-256 prefix"
            )));
        }
        continuations.push(NativeHistoryEntry {
            index,
            value: value.clone(),
            continuation,
        });
    }
    Ok(continuations)
}

fn native_prefix_digest(request: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, prefix_len).map_err(
        |error| {
            continuation_error(format!(
                "cannot fingerprint native continuation request prefix: {error:?}"
            ))
        },
    )?;
    let digest = Sha256::digest(bytes);
    let hex = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        encoded.push(hex[(byte >> 4) as usize] as char);
        encoded.push(hex[(byte & 0x0f) as usize] as char);
    }
    Ok(encoded)
}

fn validate_native_binding(
    continuation: &ProviderContinuation,
    provider: &dyn LlmProvider,
    request: &LlmRequest,
    capability: &NativeContinuationCapability,
    prefix_len: usize,
) -> CoreResult<()> {
    if continuation.version != 1 {
        return Err(continuation_error(format!(
            "unsupported native continuation version {}",
            continuation.version
        )));
    }
    if provider.id() != request.provider || continuation.provider != provider.id() {
        return Err(continuation_error(format!(
            "native continuation provider source '{}' does not match final target '{}'",
            continuation.provider, request.provider
        )));
    }
    if continuation.model != request.model {
        return Err(continuation_error(format!(
            "native continuation model '{}' does not match final target '{}'",
            continuation.model, request.model
        )));
    }
    if capability.scope.is_empty()
        || continuation.dialect != capability.dialect
        || continuation.scope != capability.scope
    {
        return Err(continuation_error(
            "native continuation dialect or scope does not match provider capability",
        ));
    }
    let expected_prefix = native_prefix_digest(request, prefix_len)?;
    if continuation.prefix != expected_prefix {
        return Err(continuation_error(
            "native continuation SHA-256 request-prefix fingerprint does not match",
        ));
    }
    Ok(())
}

fn mask_request_message_keys(request: &mut LlmRequest) {
    request.extra.remove(THINKING_DISPLAY_KEY);
    request.extra.remove(PROVIDER_CONTINUATION_KEY);
    for message in &mut request.messages {
        message.extra.remove(THINKING_DISPLAY_KEY);
        message.extra.remove(PROVIDER_CONTINUATION_KEY);
    }
}

fn mask_response_keys(response: &mut LlmResponse) {
    response.extra.remove(THINKING_DISPLAY_KEY);
    response.extra.remove(PROVIDER_CONTINUATION_KEY);
    response.message.extra.remove(THINKING_DISPLAY_KEY);
    response.message.extra.remove(PROVIDER_CONTINUATION_KEY);
}


fn attach_native_history(
    request: &mut LlmRequest,
    authoritative_messages: &[DialogMessage],
    continuations: &[NativeHistoryEntry],
    provider: &dyn LlmProvider,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<()> {
    if continuations.is_empty() {
        return Ok(());
    }
    let capability = capability.ok_or_else(|| {
        continuation_error("native continuation history requires a compatible provider capability")
    })?;

    for entry in continuations {
        let Some(authoritative) = authoritative_messages.get(entry.index) else {
            return Err(continuation_error(format!(
                "native continuation assistant at history index {} is missing from leased history",
                entry.index
            )));
        };
        let Some(message) = request.messages.get(entry.index) else {
            return Err(continuation_error(format!(
                "native continuation assistant at history index {} was removed from the final request",
                entry.index
            )));
        };
        if authoritative.role != Role::Assistant
            || message.role != authoritative.role
            || message.content != authoritative.content
            || message.tool_calls != authoritative.tool_calls
            || message.tool_call_id != authoritative.tool_call_id
        {
            return Err(continuation_error(format!(
                "final request changed the assistant message carrying native continuation at index {}",
                entry.index
            )));
        }
        validate_native_binding(
            &entry.continuation,
            provider,
            request,
            capability,
            entry.index,
        )?;
    }

    for entry in continuations {
        request.messages[entry.index]
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.to_string(), entry.value.clone());
    }
    Ok(())
}

fn native_history_entry_at(
    continuations: &[NativeHistoryEntry],
    index: usize,
) -> Option<&NativeHistoryEntry> {
    continuations
        .binary_search_by_key(&index, |entry| entry.index)
        .ok()
        .map(|position| &continuations[position])
}

fn validate_anthropic_tool_history(
    authoritative_messages: &[DialogMessage],
    request: &LlmRequest,
    continuations: &[NativeHistoryEntry],
) -> CoreResult<()> {
    for (index, message) in authoritative_messages.iter().enumerate() {
        if message.role == Role::Assistant
            && !message.tool_calls.is_empty()
            && native_history_entry_at(continuations, index).is_none()
        {
            return Err(continuation_error(format!(
                "Anthropic Messages requires matching native continuation state for prior assistant tool-call at history index {index}"
            )));
        }
    }
    for (index, message) in request.messages.iter().enumerate() {
        if message.role != Role::Assistant || message.tool_calls.is_empty() {
            continue;
        }
        let Some(entry) = native_history_entry_at(continuations, index) else {
            return Err(continuation_error(format!(
                "Anthropic Messages requires matching native continuation state for final-request assistant tool-call at history index {index}"
            )));
        };
        if message.extra.get(PROVIDER_CONTINUATION_KEY) != Some(&entry.value) {
            return Err(continuation_error(format!(
                "Anthropic Messages is missing valid native continuation state for final-request assistant tool-call at history index {index}"
            )));
        }
    }
    Ok(())
}

fn capture_native_response(
    response: &mut LlmResponse,
    attempt: Option<&ProviderAttempt>,
    authoritative_message_count: usize,
) -> CoreResult<Option<NativeResponseState>> {
    if attempt.is_some() {
        if response.extra.contains_key(PROVIDER_CONTINUATION_KEY) {
            return Err(continuation_error(format!(
                "provider response placed '{PROVIDER_CONTINUATION_KEY}' outside its assistant message"
            )));
        }
    }
    let value = response.message.extra.get(PROVIDER_CONTINUATION_KEY).cloned();
    let native = match (attempt, value) {
        (Some(attempt), Some(value)) => {
            if response.message.role != Role::Assistant {
                return Err(continuation_error(format!(
                    "provider response placed '{PROVIDER_CONTINUATION_KEY}' on a non-assistant message"
                )));
            }
            if attempt.request.messages.len() != authoritative_message_count {
                return Err(continuation_error(
                    "native response prefix does not map to authoritative leased history",
                ));
            }
            let continuation: ProviderContinuation = serde_json::from_value(value.clone()).map_err(
                |error| {
                    continuation_error(format!(
                        "provider returned a malformed native continuation: {error}"
                    ))
                },
            )?;
            let capability = attempt.capability.as_ref().ok_or_else(|| {
                continuation_error(
                    "provider returned native continuation without an advertised capability",
                )
            })?;
            validate_native_binding(
                &continuation,
                attempt.provider.as_ref(),
                &attempt.request,
                capability,
                attempt.request.messages.len(),
            )?;
            Some(NativeResponseState {
                value,
                content: response.message.content.clone(),
                tool_calls: response.message.tool_calls.clone(),
            })
        }
        (None, _) | (Some(_), None) => None,
    };
    mask_response_keys(response);
    Ok(native)
}

fn reattach_native_response(
    response: &mut LlmResponse,
    native: Option<NativeResponseState>,
) -> CoreResult<Option<serde_json::Value>> {
    mask_response_keys(response);
    let Some(native) = native else {
        return Ok(None);
    };
    if response.message.role != Role::Assistant
        || response.message.content != native.content
        || response.message.tool_calls != native.tool_calls
    {
        return Err(continuation_error(
            "LLM_AFTER_RESPONSE changed native assistant content or tool calls",
        ));
    }
    response
        .message
        .extra
        .insert(PROVIDER_CONTINUATION_KEY.to_string(), native.value.clone());
    Ok(Some(native.value))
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
        let mut pinned_provider: Option<PinnedNativeProvider> = None;
        let mut committed_native: Vec<CommittedNativeState> = Vec::new();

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

            // Keep the leased source immutable across hooks and every candidate fallback.
            let authoritative_messages = match lease.load_messages(&agent.agent_id).await {
                Ok(messages) => messages,
                Err(error) => return TurnOutcome::failed(error),
            };
            let native_history = match snapshot_native_history(&authoritative_messages) {
                Ok(continuations) => continuations,
                Err(error) => return TurnOutcome::failed(error),
            };
            for required in &committed_native {
                if !native_history.iter().any(|entry| {
                    entry.index == required.index && entry.value == required.value
                }) {
                    return TurnOutcome::failed(format!(
                        "native continuation committed during this turn is missing or changed at history index {}",
                        required.index
                    ));
                }
            }

            let tools: Vec<ToolDefinition> = match turn_scope.service::<ToolRegistry>() {
                Some(registry) => registry.definitions(agent.allowed_tools.as_deref()),
                None => Vec::new(),
            };
            let mut response = None;
            let mut attempt = None;
            let mut thinking_streamed = false;
            let mut last_candidate_error = None;
            let mut last_candidate_provider = initial_candidate.provider.clone();

            for (candidate_index, candidate) in candidates.iter().enumerate() {
                if let Err(error) = turn_scope.update_local(&keys::TURN_STATE, |state| {
                    state.iteration = iteration;
                    state.provider = candidate.provider.clone();
                    state.model = candidate.model.clone();
                }) {
                    return TurnOutcome::failed(error);
                }

                let mut request = LlmRequest {
                    provider: candidate.provider.clone(),
                    model: candidate.model.clone(),
                    system_prompt: system_prompt.clone(),
                    messages: authoritative_messages.clone(),
                    tools: tools.clone(),
                    temperature,
                    max_tokens,
                    timeout_ms: Some(config.request_timeout_ms),
                    max_retries: Some(config.max_retries),
                    thinking_level: candidate.thinking_level.clone(),
                    extra: serde_json::Map::new(),
                };
                mask_request_message_keys(&mut request);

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
                        mask_request_message_keys(&mut request_payload.request);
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

                let mut request = request_payload.request;
                // Hook-injected reserved keys are never authoritative native state.
                mask_request_message_keys(&mut request);

                let provider_impl = if let Some(pinned) = pinned_provider.as_ref() {
                    if request.provider != pinned.provider_id
                        || request.model != pinned.model
                        || pinned.provider.id() != pinned.provider_id
                    {
                        let error = continuation_error(format!(
                            "final target '{}/{}' does not match the provider pinned for native continuation '{}/{}'",
                            request.provider, request.model, pinned.provider_id, pinned.model
                        ));
                        last_candidate_error = Some(error.to_string());
                        last_candidate_provider = request.provider.clone();
                        if candidate_index + 1 < candidates.len() {
                            tracing::warn!(
                                provider = %request.provider,
                                model = %request.model,
                                %error,
                                "candidate does not match the turn-pinned native continuation target"
                            );
                        }
                        continue;
                    }
                    Arc::clone(&pinned.provider)
                } else {
                    match self.resolve_provider(turn_scope, &request.provider) {
                        Ok(provider) => provider,
                        Err(error) => {
                            last_candidate_error = Some(error.to_string());
                            last_candidate_provider = request.provider.clone();
                            if candidate_index + 1 < candidates.len() {
                                tracing::warn!(
                                    provider = %request.provider,
                                    model = %request.model,
                                    %error,
                                    "LLM provider resolution failed before streaming; trying the next candidate"
                                );
                            }
                            continue;
                        }
                    }
                };
                let capability = if let Some(pinned) = pinned_provider.as_ref() {
                    Some(pinned.capability.clone())
                } else {
                    provider_impl.native_continuation().cloned()
                };

                if provider_impl.id() != request.provider {
                    let error = continuation_error(format!(
                        "resolved provider source '{}' does not match final target '{}'",
                        provider_impl.id(), request.provider
                    ));
                    last_candidate_error = Some(error.to_string());
                    last_candidate_provider = request.provider.clone();
                    if candidate_index + 1 < candidates.len() {
                        tracing::warn!(
                            provider = %request.provider,
                            model = %request.model,
                            %error,
                            "resolved provider source does not match the final request target"
                        );
                    }
                    continue;
                }

                let continuation_validation = validate_tool_history(&request.messages)
                    .and_then(|()| {
                        attach_native_history(
                            &mut request,
                            &authoritative_messages,
                            &native_history,
                            provider_impl.as_ref(),
                            capability.as_ref(),
                        )
                    })
                    .and_then(|()| {
                        if capability.as_ref().map_or(false, |capability| {
                            capability.dialect == NativeContinuationDialect::AnthropicMessages
                        }) {
                            validate_anthropic_tool_history(
                                &authoritative_messages,
                                &request,
                                &native_history,
                            )
                        } else {
                            Ok(())
                        }
                    });
                if let Err(error) = continuation_validation {
                    last_candidate_error = Some(error.to_string());
                    last_candidate_provider = request.provider.clone();
                    if candidate_index + 1 < candidates.len() {
                        tracing::warn!(
                            provider = %request.provider,
                            model = %request.model,
                            %error,
                            "candidate request failed pre-dispatch validation; trying the next candidate"
                        );
                    }
                    continue;
                }

                if let Err(error) = turn_scope.update_local(&keys::TURN_STATE, |state| {
                    state.iteration = iteration;
                    state.provider = request.provider.clone();
                    state.model = request.model.clone();
                }) {
                    return TurnOutcome::failed(error);
                }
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
                    Ok(success) => {
                        response = Some(success.response);
                        thinking_streamed = success.thinking_streamed;
                        attempt = Some(ProviderAttempt {
                            request,
                            provider: provider_impl,
                            capability,
                        });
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

            let mut response = match response {
                Some(response) => response,
                None => {
                    let error = last_candidate_error
                        .unwrap_or_else(|| "no model candidate produced a response".to_string());
                    self.report_llm_error(
                        turn_scope,
                        session,
                        agent,
                        turn_id,
                        &last_candidate_provider,
                        error.clone(),
                        false,
                    )
                    .await;
                    return TurnOutcome::failed(error);
                }
            };
            let native_response = match capture_native_response(
                &mut response,
                attempt.as_ref(),
                authoritative_messages.len(),
            ) {
                Ok(native) => native,
                Err(error) => return TurnOutcome::failed(error),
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
            let mut response = response_payload.response;
            let native_value = match reattach_native_response(&mut response, native_response) {
                Ok(value) => value,
                Err(error) => return TurnOutcome::failed(error),
            };
            if !response.message.tool_calls.is_empty()
                && response.message.role != Role::Assistant
            {
                return TurnOutcome::failed(
                    "non-assistant response message contains tool calls",
                );
            }
            if let Err(error) = validate_tool_calls(&response.message.tool_calls) {
                return TurnOutcome::failed(error);
            }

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
            let tool_calls = assistant.tool_calls.clone();
            if let Err(error) = lease
                .append_message(&agent.agent_id, assistant.clone())
                .await
            {
                return TurnOutcome::failed(error);
            }
            if let Some(value) = native_value {
                committed_native.push(CommittedNativeState {
                    index: authoritative_messages.len(),
                    value,
                });
            }
            if !native_history.is_empty() || committed_native.last().map_or(false, |state| {
                state.index == authoritative_messages.len()
            }) {
                if let Some(attempt) = attempt.as_ref() {
                    let Some(capability) = attempt.capability.as_ref() else {
                        return TurnOutcome::failed(
                            "native continuation was committed without a provider capability",
                        );
                    };
                    pinned_provider = Some(PinnedNativeProvider {
                        provider: Arc::clone(&attempt.provider),
                        provider_id: attempt.request.provider.clone(),
                        model: attempt.request.model.clone(),
                        capability: capability.clone(),
                    });
                }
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
                        .append_tool_results(lease, agent, &tool_calls, &results)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                }
                Err(ToolFailure::Cancelled) => return TurnOutcome::cancelled(total_usage),
                Err(ToolFailure::Error(error)) => {
                    let results = error_results(&tool_calls, &error);
                    if let Err(error) = self
                        .append_tool_results(lease, agent, &tool_calls, &results)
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
        calls: &[ToolCallRequest],
        results: &[ToolCallResult],
    ) -> CoreResult<()> {
        validate_tool_results(calls, results)?;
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
