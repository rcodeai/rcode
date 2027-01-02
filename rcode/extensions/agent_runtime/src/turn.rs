//! Homogeneous multi-iteration agent loop shared by submitted turns and subagents.
//!
//! One `Turn Scope` pins configuration, drains the agent mailbox, drives `LlmProvider` streaming,
//! runs tool batches directly through `dyn ToolExecutor` under the caller scope, and emits the
//! canonical typed turn/LLM events in deterministic order.
//!
//! Spec: AGT-API-04, AGT-ACC-01, AGT-ACC-02, AGT-DEC-01, CTR-DEC-07
//! Session metadata selects main-agent models; candidates fall back only before streamed output.

mod dispatch;

use crate::config::AgentRuntimeConfig;
use crate::config_bindings::selected_role;
use crate::execution_metrics::ExecutionMetrics;
use crate::injection::{ClaimOutcome, InjectionQueue, IterationRace};
use crate::prompt_cache::PromptCacheExecution;
use crate::recovery::{self, RecoveryExecution};
use crate::runtime::{ActiveTurn, RuntimeCore, SessionHandle};
use crate::util::{lock_or_recover, now_ms};
use crate::settlement::{
    install_root_state, ActiveToolBatchState, SettlementRegistry, ToolBatch,
};
use futures_util::{FutureExt, StreamExt};
use rcode_protocol::prompt_cache::PromptCacheStreamCandidate;
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::hooks;
use rcode_protocol::keys;
use rcode_protocol::topics;
use rcode_protocol::{
    AcceptedReplyProof, AgentContextState, AgentId, ContextExecution, AgentRecoveryPhase, AgentRetryBlockReason, AgentRetryProvenance,
    ChildDisplayEvent, DialogMessage, FinishReason, LlmErrorEvent,
    LlmErrorHookPayload, LlmProvider, LlmRequest, LlmRequestHookPayload, LlmRequestSentEvent,
    LlmResponse, LlmResponseChunkEvent, LlmResponseCompletedEvent, LlmResponseHookPayload,
    LlmStreamEvent, LlmThinkingChunkEvent, ModelSpec, NativeContinuationCapability,
    NativeContinuationDialect, OperationId, OperationSource, ProviderContinuation,
    ProviderRegistry, Role, SessionId, SessionLease, SessionMeta, SessionModelConfig, ThinkingDisplay,
    InvocationFailureFeedback, InvocationRetryPolicy, ProviderAdmission, ProviderFailure,
    RouteFeedback, RouteLoadGuard, RouteSelection,
    TurnDisplayAnchor, PromptCacheCandidate, PromptCacheContext, TokenUsage, ToolCallRequest,
    ToolCallResult, ToolExecutor, ToolOverlay, ToolPresentationHandle, ToolRegistry,
    TurnCompleteHookPayload, TurnCompletionStatus, TurnId, TurnInputHookPayload, TurnMetricsView,
    TurnStartedEvent, TurnState, TurnSubmittedEvent, ImageAttachment, ImageAttachments,
    IMAGE_ATTACHMENTS_KEY, PROVIDER_CONTINUATION_KEY, ACCEPTED_REPLY_KEY,
    THINKING_DISPLAY_KEY, TURN_DISPLAY_ANCHOR_KEY, TOOL_PRESENTATION_KEY, TOOL_RESULT_IS_ERROR_KEY,
    TOOL_RESULT_OUTCOME_KEY, BGTASK_PRIVATE_EXTRA_KEYS, active_tool_history_start,
    strip_bgtask_extra, validate_tool_history, WorkspacePolicy,
};
use rcode_system_prompt_contract::BeforeIterationPromptPayload;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::panic::AssertUnwindSafe;
use std::task::Poll;
use std::time::Duration;

/// Applies the frozen main role overrides over the pinned runtime configuration for one root
/// execution, keeping omitted role fields at their normal behavior (`AGT-API-03`, `AGT-ACC-16`).
fn root_role_execution_settings(
    meta: &rcode_protocol::SessionMeta,
    config: &AgentRuntimeConfig,
) -> CoreResult<(Option<String>, u32, Option<f32>, Option<u32>)> {
    let selected = selected_role(meta)?;
    let system_prompt = selected
        .as_ref()
        .and_then(|role| role.config.system_prompt.clone())
        .or_else(|| config.system_prompt.clone());
    let max_iterations = selected
        .as_ref()
        .and_then(|role| role.config.max_iterations)
        .unwrap_or(config.max_tool_iterations);
    let temperature = selected
        .as_ref()
        .and_then(|role| role.config.temperature)
        .or(config.temperature);
    let max_tokens = selected
        .as_ref()
        .and_then(|role| role.config.max_tokens)
        .or(config.max_tokens);
    Ok((system_prompt, max_iterations, temperature, max_tokens))
}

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

enum InterruptionContinuation {
    Continue,
    Exhausted,
    Cancelled,
}

pub(crate) fn apply_settlement_failure(
    status: &mut TurnCompletionStatus,
    final_content: &mut Option<String>,
    error: &mut Option<String>,
    settlement_error: CoreError,
) {
    tracing::error!(settlement_error = %settlement_error.diagnostic(), "failed to settle an abandoned tool batch");
    if *status != TurnCompletionStatus::Cancelled {
        *status = TurnCompletionStatus::Failed;
        *final_content = None;
    }
    let message = format!("tool batch settlement failed: {settlement_error}");
    *error = Some(match error.take() {
        Some(previous) => format!("{previous}; {message}"),
        None => message,
    });
}

fn apply_recovery_failure(
    status: &mut TurnCompletionStatus,
    final_content: &mut Option<String>,
    error: &mut Option<String>,
    recovery_error: CoreError,
) {
    tracing::error!(recovery_error = %recovery_error.diagnostic(), "failed to persist agent recovery state");
    if *status != TurnCompletionStatus::Cancelled {
        *status = TurnCompletionStatus::Failed;
        *final_content = None;
    }
    let message = format!("agent recovery barrier failed: {recovery_error}");
    *error = Some(match error.take() {
        Some(previous) => format!("{previous}; {message}"),
        None => message,
    });
}

fn build_retry_provenance(
    original_anchor: &TurnDisplayAnchor,
    turn_id: &TurnId,
    execution_metrics: &ExecutionMetrics,
) -> AgentRetryProvenance {
    let parent_record_id = execution_metrics
        .parent_record_id()
        .map(str::to_string)
        .or_else(|| original_anchor.parent_record_id.clone());
    let parent_agent_id = execution_metrics
        .parent_agent_id()
        .cloned()
        .or_else(|| original_anchor.parent_agent_id.clone());
    AgentRetryProvenance {
        original_input_anchor: original_anchor.clone(),
        attempt_turn_id: turn_id.clone(),
        attempt_record_id: execution_metrics.execution_record_id().to_string(),
        parent_record_id,
        parent_agent_id,
    }
}

fn retryable_model_failure(error: &CoreError) -> bool {
    !matches!(error, CoreError::LimitExceeded { .. })
}
fn context_route_window(snapshot: &rcode_protocol::ModelCatalogSnapshot, logical: &ModelSpec) -> Option<u64> {
    snapshot.providers.iter()
        .find(|catalog| catalog.provider_id == logical.provider)
        .and_then(|catalog| catalog.models.iter().find(|model| model.id == logical.model))
        .and_then(|model| model.context_window)
}


enum LlmFailure {
    Cancelled,
    Unavailable(CoreError),
    Overflow(CoreError),
    PreDispatch(CoreError),
    Terminal(CoreError),
    Error {
        error: CoreError,
        emitted_progress: bool,
    },
}

/// Candidate metadata returned by one successful provider attempt.
enum ProviderCacheCandidate {
    Immediate(PromptCacheCandidate),
    Stream(PromptCacheStreamCandidate),
}

/// One successful provider attempt plus whether that attempt already streamed thinking.
struct LlmSuccess {
    response: LlmResponse,
    request: LlmRequest,
    post_hook_request: LlmRequest,
    provider: Arc<dyn LlmProvider>,
    logical: ModelSpec,
    admission: Arc<ProviderAdmission>,
    capability: Option<NativeContinuationCapability>,
    llm_call_id: u64,
    thinking_streamed: bool,
    request_output_duration_ns: Option<NonZeroU64>,
    cache_candidate: Option<ProviderCacheCandidate>,
    effective_window: Option<u64>,
    prompt_binding: crate::volatile::AcceptedPromptBinding,
    routed: Option<(Arc<dyn rcode_protocol::ProviderRouter>, RouteSelection)>,
}

enum ToolFailure {
    Cancelled,
    Timeout,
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
    logical: ModelSpec,
    admission: Arc<ProviderAdmission>,
    capability: Option<NativeContinuationCapability>,
    llm_call_id: u64,
    request_output_duration_ns: Option<NonZeroU64>,
    cache_candidate: Option<ProviderCacheCandidate>,
    effective_window: Option<u64>,
    prompt_binding: crate::volatile::AcceptedPromptBinding,
    routed: Option<(Arc<dyn rcode_protocol::ProviderRouter>, RouteSelection)>,
}

struct PinnedNativeProvider {
    provider: Arc<dyn LlmProvider>,
    provider_id: String,
    model: String,
    capability: NativeContinuationCapability,
    logical: ModelSpec,
    admission: Option<Arc<ProviderAdmission>>,
    effective_window: Option<u64>,
    routed: Option<(Arc<dyn rcode_protocol::ProviderRouter>, RouteSelection)>,
}

struct ResumedNativeDispatch {
    provider: Arc<dyn LlmProvider>,
    capability: Option<NativeContinuationCapability>,
    admission: Arc<ProviderAdmission>,
    physical_provider: String,
    physical_model: String,
    routed: Option<(Arc<dyn rcode_protocol::ProviderRouter>, rcode_protocol::RouteSelection)>,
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
pub(crate) enum LeaseAcquisition {
    Acquired(Arc<dyn SessionLease>),
    Cancelled,
    Failed(String),
}
/// Immutable, turn-local correlation inherited by nested subagent scopes.
pub(crate) struct TurnOperationContext {
    pub(crate) operation_id: Option<OperationId>,
    pub(crate) source: OperationSource,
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

pub(crate) fn continuation_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: "rcode-agent-runtime".to_string(),
        message: message.into(),
    }
}

/// Trusted pre-hook acceptance shared by response intervals, reply anchors, and real-completion
/// `llm_call_id` assignment.
///
/// Stop is accepted for both shapes, tool-call responses require ToolCalls (or Stop), tool-free
/// visible replies additionally accept MaxTokens truncation, and failed finishes never qualify.
fn trusted_display_accepts(finish_reason: FinishReason, tool_free: bool) -> bool {
    match finish_reason {
        FinishReason::Stop => true,
        FinishReason::ToolCalls => !tool_free,
        FinishReason::MaxTokens => tool_free,
        FinishReason::Error | FinishReason::Cancelled => false,
    }
}

/// Publishes one actual provider invocation after all request shaping, as its future starts.
#[allow(clippy::too_many_arguments)]
fn publish_provider_dispatch_trace(
    session: &SessionHandle,
    agent: &AgentContextState,
    turn_id: &TurnId,
    execution: &crate::context::TurnContextExecution,
    llm_call_id: u64,
    target: ModelSpec,
    effective_window: Option<u64>,
    provider_request: &LlmRequest,
) {
    let counts = crate::dispatch_trace::request_counts(provider_request);
    let decisions = execution.take_pending_decisions();
    session.dispatch_traces.publish(
        agent.agent_id.clone(),
        turn_id.clone(),
        llm_call_id,
        target,
        effective_window,
        counts,
        decisions,
    );
}

async fn append_history_message(
    turn_scope: &Scope,
    session: &SessionHandle,
    agent_id: &AgentId,
    lease: &Arc<dyn SessionLease>,
    mut message: DialogMessage,
    anchor: Option<&TurnDisplayAnchor>,
) -> CoreResult<()> {
    if let Some(anchor) = anchor {
        set_turn_display_anchor(&mut message, anchor)?;
    } else {
        message.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
    }
    let message = crate::runtime_state::assign_dialog_id(message);
    if let Some(settlement) = turn_scope.service::<SettlementRegistry>() {
        settlement
            .append_message(turn_scope, agent_id, lease, message)
            .await
    } else {
        let gate = session.background.persistence.history_gate(agent_id);
        let _guard = gate.lock_owned().await;
        lease.append_message(agent_id, message).await
    }
}

async fn acknowledge_mailbox_message(
    scope: &Scope,
    mailbox: &rcode_protocol::AgentMailbox,
    agent_id: &AgentId,
    recovery: Option<&RecoveryExecution>,
    message_id: &rcode_protocol::MessageId,
) -> CoreResult<()> {
    let outcome = if let Some(recovery) = recovery {
        recovery.acknowledge_mailbox_message(message_id).await?
    } else {
        let capability = scope.get_inherited(&keys::SESSION_DATA)?
            .ok_or_else(|| CoreError::Config("session data capability is missing".into()))?;
        crate::runtime_state::acknowledge_consumed_mailbox(&capability, mailbox, agent_id, message_id).await?
    };
    match outcome {
        rcode_protocol::DataMutationOutcome::Applied(_) | rcode_protocol::DataMutationOutcome::Unchanged => Ok(()),
        rcode_protocol::DataMutationOutcome::Conflict { .. } => Err(CoreError::Config("mailbox acknowledgement conflicted".into())),
        rcode_protocol::DataMutationOutcome::CommittedDurabilityFailure { source, .. } => Err(source),
    }
}

fn set_turn_display_anchor(
    message: &mut DialogMessage,
    anchor: &TurnDisplayAnchor,
) -> CoreResult<()> {
    message.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
    let value = serde_json::to_value(anchor)
        .map_err(|_| CoreError::Config("failed to serialize turn display anchor".to_string()))?;
    message
        .extra
        .insert(TURN_DISPLAY_ANCHOR_KEY.to_string(), value);
    Ok(())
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
    validate_tool_history(messages).map_err(continuation_error)?;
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
    Ok(hash_native_prefix(&bytes))
}

fn hash_native_prefix(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let hex = b"0123456789abcdef";
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        encoded.push(hex[(byte >> 4) as usize] as char);
        encoded.push(hex[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn native_replay_prefix_digest(request: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_replay_prefix_bytes(request, prefix_len)
        .map_err(|error| continuation_error(format!("cannot fingerprint native replay prefix: {error:?}")))?;
    Ok(hash_native_prefix(&bytes))
}

fn validate_replay_request(
    request: &mut LlmRequest,
    target: &ModelSpec,
    authoritative: &[DialogMessage],
    continuations: &[NativeHistoryEntry],
    provider: &Arc<dyn LlmProvider>,
    capability: Option<&NativeContinuationCapability>,
    active_history_start: usize,
    native_override: Option<Option<rcode_protocol::NativeCompaction>>,
) -> CoreResult<Option<rcode_protocol::NativeCompaction>> {
    if request.provider != target.provider || request.model != target.model {
        return Err(continuation_error("context replay target does not match the admitted attempt"));
    }
    validate_tool_history(&request.messages).map_err(continuation_error)?;
    if request.extra.contains_key(ACCEPTED_REPLY_KEY) {
        return Err(continuation_error("effective request carries untrusted accepted reply proof metadata"));
    }
    let mut projected_ids = HashSet::new();
    for id in request.messages.iter().filter_map(|message| message.id.as_ref()) {
        if id.as_str().is_empty() || !projected_ids.insert(id.clone()) {
            return Err(continuation_error("effective request contains an invalid or duplicate message ID"));
        }
    }
    for message in &request.messages {
        if let Some(value) = message.extra.get(ACCEPTED_REPLY_KEY) {
            let Some(id) = message.id.as_ref() else {
                return Err(continuation_error("derived message carries accepted reply proof metadata"));
            };
            let Some(canonical) = authoritative.iter().find(|candidate| candidate.id.as_ref() == Some(id)) else {
                return Err(continuation_error("derived message carries accepted reply proof metadata"));
            };
            if canonical.extra.get(ACCEPTED_REPLY_KEY) != Some(value) {
                return Err(continuation_error("effective request altered accepted reply proof metadata"));
            }
        }
    }
    let native = match native_override {
        Some(native) => native,
        None => match request.extra.remove(rcode_protocol::NATIVE_COMPACTION_KEY) {
            Some(value) => Some(serde_json::from_value(value)
                .map_err(|_| continuation_error("trusted replay carries malformed native compaction"))?),
            None => None,
        },
    };
    if let Some(native) = native.as_ref() {
        attach_compaction(request, native, provider.as_ref(), capability)?;
    }
    attach_native_history(
        request, authoritative, continuations, active_history_start,
        provider.as_ref(), capability,
    )?;
    if capability.map_or(false, |capability| capability.dialect == NativeContinuationDialect::AnthropicMessages) {
        validate_anthropic_tool_history(authoritative, request, continuations, active_history_start)?;
    }
    Ok(native)
}

fn attach_compaction(
    request: &mut LlmRequest,
    native: &rcode_protocol::NativeCompaction,
    provider: &dyn LlmProvider,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<()> {
    let capability = capability.ok_or_else(|| continuation_error("native compaction capability is unavailable"))?;
    if native.version != 1 || provider.id() != request.provider
        || native.provider != request.provider || native.model != request.model
        || capability.scope.is_empty() || native.scope != capability.scope
        || native.dialect != capability.dialect
    {
        return Err(continuation_error("native compaction does not match the physical provider capability"));
    }
    let active_start = active_tool_history_start(&request.messages);
    let mut boundary = None;
    for index in 1..=active_start {
        if native_prefix_digest(request, index)? == native.source_prefix
            && validate_tool_history(&request.messages[..index]).is_ok()
        {
            if boundary.replace(index).is_some() {
                return Err(continuation_error("native compaction source boundary is ambiguous"));
            }
        }
    }
    if boundary.is_none() {
        return Err(continuation_error("native compaction source prefix does not match a settled request boundary"));
    }
    let value = serde_json::to_value(native)
        .map_err(|_| continuation_error("cannot encode native compaction"))?;
    request.extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.to_string(), value);
    Ok(())
}

enum NativeBinding {
    Matched,
    PrefixMismatch,
}

fn native_prefix_mismatch_error() -> CoreError {
    continuation_error("native continuation SHA-256 request-prefix fingerprint does not match")
}

fn validate_native_binding(
    continuation: &ProviderContinuation,
    provider: &dyn LlmProvider,
    request: &LlmRequest,
    capability: &NativeContinuationCapability,
    prefix_len: usize,
) -> CoreResult<NativeBinding> {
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
    let expected_prefix = native_replay_prefix_digest(request, prefix_len)?;
    if continuation.prefix != expected_prefix {
        return Ok(NativeBinding::PrefixMismatch);
    }
    Ok(NativeBinding::Matched)
}

fn mask_request_message_keys(request: &mut LlmRequest) {
    request.extra.remove(ACCEPTED_REPLY_KEY);
    request.extra.remove(THINKING_DISPLAY_KEY);
    request.extra.remove(PROVIDER_CONTINUATION_KEY);
    request.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
    request.extra.remove(TOOL_PRESENTATION_KEY);
    request.extra.remove(rcode_protocol::NATIVE_COMPACTION_KEY);
    request.extra.remove(rcode_protocol::VOLATILE_TAIL_KEY);
    strip_bgtask_extra(&mut request.extra);
    for message in &mut request.messages {
        message.extra.remove(ACCEPTED_REPLY_KEY);
        message.extra.remove(THINKING_DISPLAY_KEY);
        message.extra.remove(PROVIDER_CONTINUATION_KEY);
        message.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
        message.extra.remove(TOOL_PRESENTATION_KEY);
        message.extra.remove(rcode_protocol::NATIVE_COMPACTION_KEY);
        message.extra.remove(rcode_protocol::VOLATILE_TAIL_KEY);
        strip_bgtask_extra(&mut message.extra);
    }
}

fn mask_response_keys(response: &mut LlmResponse) {
    response.extra.remove(ACCEPTED_REPLY_KEY);
    response.extra.remove(THINKING_DISPLAY_KEY);
    response.extra.remove(PROVIDER_CONTINUATION_KEY);
    response.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
    response.extra.remove(TOOL_PRESENTATION_KEY);
    response.extra.remove(rcode_protocol::VOLATILE_TAIL_KEY);
    strip_bgtask_extra(&mut response.extra);
    response.message.extra.remove(ACCEPTED_REPLY_KEY);
    response.message.extra.remove(THINKING_DISPLAY_KEY);
    response.message.extra.remove(PROVIDER_CONTINUATION_KEY);
    response.message.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
    response.message.extra.remove(TOOL_PRESENTATION_KEY);
    response.message.extra.remove(rcode_protocol::VOLATILE_TAIL_KEY);
    strip_bgtask_extra(&mut response.message.extra);
}

/// Builds a provider-facing copy with canonical projection and the trusted runtime volatile tail.
fn projected_provider_request(
    provider: &dyn LlmProvider,
    canonical: &LlmRequest,
    tail: &[DialogMessage],
) -> Option<LlmRequest> {
    crate::volatile::projected_provider_request(provider, canonical, tail)
}

/// Canonical message count excluding trailing trusted `VOLATILE_TAIL_KEY` notices (`PROTO-API-05`).
fn canonical_message_count(messages: &[DialogMessage]) -> usize {
    let mut end = messages.len();
    while end > 0
        && messages[end - 1]
            .extra
            .get(rcode_protocol::VOLATILE_TAIL_KEY)
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    {
        end -= 1;
    }
    end
}

/// Active ledger definitions keyed by name, paired with the exact accepted declaration version.
/// Entries lacking recorded provenance are never admitted by definition/schema equality alone.
fn fold_ledger_active_provenance(
    ledger: &[rcode_protocol::NativeToolAppend],
    provenance: &[Vec<(String, u64)>],
) -> std::collections::BTreeMap<String, (u64, rcode_protocol::ToolDefinition)> {
    let mut active = std::collections::BTreeMap::new();
    for (index, entry) in ledger.iter().enumerate() {
        let entry_provenance = provenance.get(index);
        for definition in &entry.add {
            let version = entry_provenance.and_then(|items| {
                items
                    .iter()
                    .find(|(name, _)| name == &definition.name)
                    .map(|(_, version)| *version)
            });
            match version {
                Some(version) => {
                    active.insert(definition.name.clone(), (version, definition.clone()));
                }
                None => {
                    active.remove(&definition.name);
                }
            }
        }
        for name in &entry.remove {
            active.remove(name);
        }
    }
    active
}

fn ledger_admits_selection(
    selection: &rcode_protocol::NativeToolSelection,
    epoch: &rcode_protocol::ToolCacheEpoch,
    active_prior: &std::collections::BTreeMap<String, (u64, rcode_protocol::ToolDefinition)>,
) -> bool {
    !epoch.contains_name(selection.name())
        && active_prior.get(selection.name()).is_some_and(|(version, definition)| {
            *version == selection.version() && definition == selection.definition()
        })
}

/// Whether a supported same-lineage append delta can legally place this selection on the current
/// dispatch (before considering append preflight). Replacement of an active or previously
/// introduced name requires `supports_replace`, even when the wire definition is byte-identical.
fn append_plan_places_selection(
    selection: &rcode_protocol::NativeToolSelection,
    epoch: &rcode_protocol::ToolCacheEpoch,
    active_prior: &std::collections::BTreeMap<String, (u64, rcode_protocol::ToolDefinition)>,
    prior_added: &HashSet<String>,
    base_tools: &[rcode_protocol::ToolDefinition],
    cap: Option<&rcode_protocol::NativeToolAppendCapability>,
) -> bool {
    let Some(cap) = cap else {
        return false;
    };
    if epoch.contains_name(selection.name())
        || base_tools
            .iter()
            .any(|definition| definition.name == selection.name())
    {
        return false;
    }
    if let Some((version, definition)) = active_prior.get(selection.name()) {
        if *version == selection.version() && definition == selection.definition() {
            return true;
        }
        return cap.supports_replace;
    }
    if prior_added.contains(selection.name()) {
        return cap.supports_replace;
    }
    true
}

/// Whether a projection transition may reset the retained ledger as a verified cold lineage
/// reset. False means some retained native continuation envelope (or the projection's native
/// compaction layer) still depends on the old ledger, so it must be retained verbatim or the
/// projection declined.
fn projection_ledger_reset_safe(
    projection: &rcode_protocol::ContextProjection,
    request: &LlmRequest,
    authoritative_messages: &[DialogMessage],
    native_history: &[NativeHistoryEntry],
    prior_ledger: &[rcode_protocol::NativeToolAppend],
    provider: &dyn LlmProvider,
    capability: Option<&NativeContinuationCapability>,
) -> bool {
    if prior_ledger.is_empty() {
        return true;
    }
    for entry in native_history {
        let Some(authoritative) = authoritative_messages.get(entry.index) else {
            continue;
        };
        let Ok(effective_index) = effective_message_index(authoritative, &projection.messages) else {
            return false;
        };
        let Some(effective_index) = effective_index else {
            continue;
        };
        let previous_index = effective_message_index(authoritative, &request.messages)
            .ok()
            .flatten();
        if prior_ledger.iter().any(|item| {
            item.before_message <= effective_index
                || previous_index.is_some_and(|index| item.before_message <= index)
        }) {
            return false;
        }
    }
    if let Some(native) = projection.native.as_ref() {
        let mut probe = request.clone();
        probe.messages = projection.messages.clone();
        probe.native_tool_appends.clear();
        probe.extra.remove(rcode_protocol::NATIVE_COMPACTION_KEY);
        if attach_compaction(&mut probe, native, provider, capability).is_err() {
            return false;
        }
    }
    true
}

/// Proposed ledger delta from the currently admitted native set to target native selections:
/// `add` for new/replacement definitions (replacement only when `supports_replace`), and
/// `remove` ONLY for active prior-ledger names that leave the target when `supports_remove`
/// (`AGT-API-11`, `PROTO-API-05`). Unsupported swaps/removals are deferred (never emitted).
struct NativeAppendDeltaPlan {
    add: Vec<rcode_protocol::ToolDefinition>,
    provenance: Vec<(String, u64)>,
    remove: Vec<String>,
}

fn plan_native_append_delta(
    eligible: &[rcode_protocol::NativeToolSelection],
    mode_of: &dyn Fn(&str) -> rcode_protocol::DeferredToolMode,
    epoch: &rcode_protocol::ToolCacheEpoch,
    cold_placed: &[rcode_protocol::NativeToolSelection],
    base_tools: &[rcode_protocol::ToolDefinition],
    prior_ledger: &[rcode_protocol::NativeToolAppend],
    prior_ledger_provenance: &[Vec<(String, u64)>],
    prior_projected_native: &[(String, u64, rcode_protocol::ToolDefinition)],
    cap: Option<&rcode_protocol::NativeToolAppendCapability>,
) -> NativeAppendDeltaPlan {
    let active_prior = fold_ledger_active_provenance(prior_ledger, prior_ledger_provenance);
    let prior_added: std::collections::HashSet<&str> = prior_ledger
        .iter()
        .flat_map(|entry| entry.add.iter().map(|definition| definition.name.as_str()))
        .collect();
    let base_names: std::collections::HashSet<&str> = base_tools
        .iter()
        .map(|definition| definition.name.as_str())
        .collect();
    let supports_replace = cap.is_some_and(|cap| cap.supports_replace);
    let supports_remove = cap.is_some_and(|cap| cap.supports_remove);

    let mut target: std::collections::BTreeMap<&str, &rcode_protocol::NativeToolSelection> =
        std::collections::BTreeMap::new();
    for selection in eligible {
        let name = selection.name();
        if mode_of(name) == rcode_protocol::DeferredToolMode::Dynamic
            || cold_placed.iter().any(|placed| placed.name() == name)
            || epoch.contains_name(name)
            || base_names.contains(name)
        {
            continue;
        }
        target.insert(name, selection);
    }

    let mut add = Vec::new();
    let mut provenance = Vec::new();
    let mut remove = Vec::new();
    let mut add_names = std::collections::HashSet::new();
    if cap.is_some() {
        for (name, selection) in &target {
            let definition = selection.definition();
            if active_prior
                .get(*name)
                .is_some_and(|(version, active_definition)| {
                    *version == selection.version() && active_definition == definition
                })
            {
                continue;
            }
            if prior_added.contains(*name) && !supports_replace {
                continue;
            }
            add.push(definition.clone());
            provenance.push((name.to_string(), selection.version()));
            add_names.insert(name.to_string());
        }
        for (name, (active_version, active_definition)) in &active_prior {
            if base_names.contains(name.as_str()) || add_names.contains(name) {
                continue;
            }
            let retained = target.get(name.as_str()).is_some_and(|selection| {
                selection.version() == *active_version
                    && selection.definition() == active_definition
            });
            if retained {
                continue;
            }
            let replaced_in_add = add_names.contains(name);
            if replaced_in_add {
                continue;
            }
            if supports_remove {
                remove.push(name.clone());
            }
        }
        // Previously projected cold-epoch selections are never in the ledger; their revocation
        // or definition change emits a supported remove for the still base-admitted name.
        if supports_remove {
            for (name, _version, _definition) in prior_projected_native {
                if add_names.contains(name) || remove.contains(name) {
                    continue;
                }
                if !base_tools.iter().any(|tool| tool.name == *name) {
                    continue;
                }
                if cold_placed
                    .iter()
                    .any(|selection| selection.name() == name.as_str())
                {
                    continue;
                }
                remove.push(name.clone());
            }
        }
    }
    add.sort_by(|left, right| left.name.cmp(&right.name));
    provenance.sort_by(|left, right| left.0.cmp(&right.0));
    remove.sort();
    remove.dedup();
    NativeAppendDeltaPlan {
        add,
        provenance,
        remove,
    }
}

/// Builds exact accepted `P` only from `E_live` triples placed in this candidate's cold epoch
/// or active cumulative append ledger, excluding `Dynamic` and superseded selections (`AGT-API-11`).
fn build_projected_native_set(
    eligible: &[rcode_protocol::NativeToolSelection],
    policy: Option<&dyn rcode_protocol::DeferredToolPresentationPolicy>,
    scope: &Scope,
    epoch: &rcode_protocol::ToolCacheEpoch,
    cold_placed: &[rcode_protocol::NativeToolSelection],
    ledger: &[rcode_protocol::NativeToolAppend],
    ledger_provenance: &[Vec<(String, u64)>],
    native_append_supported: bool,
) -> CoreResult<rcode_protocol::ProjectedNativeToolSet> {
    let active = fold_ledger_active_provenance(ledger, ledger_provenance);
    let mut projected = std::collections::BTreeMap::new();
    for selection in eligible {
        let mode = policy
            .map_or(rcode_protocol::DeferredToolMode::Auto, |policy| {
                policy.tool_mode_for_scope(scope, selection.name())
            })
            .effective(native_append_supported);
        if mode == rcode_protocol::DeferredToolMode::Dynamic {
            continue;
        }
        let in_cold = cold_placed.iter().any(|placed| {
            placed.name() == selection.name()
                && placed.version() == selection.version()
                && placed.definition() == selection.definition()
        });
        let in_ledger = !epoch.contains_name(selection.name())
            && active.get(selection.name()).is_some_and(|(version, definition)| {
                *version == selection.version() && definition == selection.definition()
            });
        if in_cold || in_ledger {
            projected.insert(selection.name().to_string(), selection.clone());
        }
    }
    rcode_protocol::ProjectedNativeToolSet::with_native_append_supported(
        projected.into_values().collect(),
        native_append_supported,
    )
}

/// Unified nonempty-ledger capability/dialect guard plus adapter preflight on the exact final
/// outgoing request (`AGT-API-11`, `PROTO-API-05`).
fn native_append_preflight_passes(
    provider: &dyn LlmProvider,
    request: &LlmRequest,
    target_dialect: Option<NativeContinuationDialect>,
) -> bool {
    (request.native_tool_appends.is_empty()
        || provider
            .native_tool_append_capability(&request.model)
            .is_some_and(|cap| Some(cap.dialect) == target_dialect))
        && provider.preflight_native_tool_appends(request)
}

/// Spec: PROTO-API-05, AGT-API-11: continuation preimages are compared ONLY at retained/bound
/// original envelope boundaries and retained ledger boundaries, never every `0..=N` boundary.
fn original_boundary_preimages_preserved(
    before: &LlmRequest,
    after: &LlmRequest,
    authoritative: &[DialogMessage],
    continuations: &[NativeHistoryEntry],
    provider: &dyn LlmProvider,
    capability: Option<&NativeContinuationCapability>,
) -> bool {
    let mut boundaries = std::collections::BTreeSet::new();
    for entry in continuations {
        if !native_identity_matches(&entry.continuation, provider, before, capability) {
            continue;
        }
        if let Some(message) = authoritative.get(entry.index) {
            match effective_message_index(message, &before.messages) {
                Ok(Some(index)) => {
                    boundaries.insert(index);
                }
                Ok(None) => {}
                Err(_) => return false,
            }
        }
    }
    for item in &before.native_tool_appends {
        boundaries.insert(item.before_message);
    }
    let after_canonical = canonical_message_count(&after.messages);
    for boundary in boundaries {
        if boundary > after_canonical {
            return false;
        }
        let (Ok(before_prefix), Ok(after_prefix), Ok(before_replay), Ok(after_replay)) = (
            rcode_protocol::native_continuation_prefix_bytes(before, boundary),
            rcode_protocol::native_continuation_prefix_bytes(after, boundary),
            rcode_protocol::native_continuation_replay_prefix_bytes(before, boundary),
            rcode_protocol::native_continuation_replay_prefix_bytes(after, boundary),
        ) else {
            return false;
        };
        if before_prefix != after_prefix || before_replay != after_replay {
            return false;
        }
    }
    true
}


fn native_identity_matches(
    continuation: &ProviderContinuation,
    provider: &dyn LlmProvider,
    request: &LlmRequest,
    capability: Option<&NativeContinuationCapability>,
) -> bool {
    provider.id() == request.provider
        && continuation.provider == provider.id()
        && continuation.model == request.model
        && capability.map_or(false, |capability| {
            !capability.scope.is_empty()
                && continuation.dialect == capability.dialect
                && continuation.scope == capability.scope
        })
}

fn native_history_message_matches(authoritative: &DialogMessage, request: &DialogMessage) -> bool {
    let is_runtime_key = |key: &str| {
        matches!(
            key,
            ACCEPTED_REPLY_KEY
                | THINKING_DISPLAY_KEY
                | PROVIDER_CONTINUATION_KEY
                | TURN_DISPLAY_ANCHOR_KEY
                | TOOL_PRESENTATION_KEY
                | rcode_protocol::VOLATILE_TAIL_KEY
        ) || BGTASK_PRIVATE_EXTRA_KEYS.contains(&key)
    };
    authoritative.role == request.role
        && authoritative.content == request.content
        && authoritative.tool_calls == request.tool_calls
        && authoritative.tool_call_id == request.tool_call_id
        && authoritative
            .extra
            .iter()
            .filter(|(key, _)| !is_runtime_key(key.as_str()))
            .all(|(key, value)| request.extra.get(key) == Some(value))
        && request
            .extra
            .keys()
            .filter(|key| !is_runtime_key(key.as_str()))
            .all(|key| authoritative.extra.contains_key(key))
}

fn canonical_request_matches(canonical: &[DialogMessage], dispatched: &[DialogMessage]) -> bool {
    if canonical.len() != dispatched.len() {
        return false;
    }
    canonical.iter().zip(dispatched).all(|(authoritative, message)| {
        let Some(id) = authoritative.id.as_ref().filter(|id| !id.as_str().is_empty()) else {
            return false;
        };
        message.id.as_ref() == Some(id) && native_history_message_matches(authoritative, message)
    })
}

#[allow(clippy::too_many_arguments)]
fn accepted_reply_proof(
    session_id: &SessionId,
    agent_id: &AgentId,
    authoritative: &[DialogMessage],
    post_hook: &LlmRequest,
    effective: &LlmRequest,
    trusted_finish_reason: FinishReason,
    trusted_message: &DialogMessage,
    assistant: &DialogMessage,
) -> Option<AcceptedReplyProof> {
    if !matches!(trusted_finish_reason, FinishReason::Stop | FinishReason::ToolCalls)
        || trusted_message.role != assistant.role
        || trusted_message.content != assistant.content
        || trusted_message.tool_calls != assistant.tool_calls
        || trusted_message.tool_call_id != assistant.tool_call_id
        || !canonical_request_matches(authoritative, &post_hook.messages)
    {
        return None;
    }
    let confirmed = rcode_protocol::confirmed_prefix_end(authoritative, session_id);
    if confirmed >= authoritative.len() {
        return None;
    }
    let tail = &authoritative[confirmed..];
    if effective.messages.len() < tail.len() {
        return None;
    }
    let tail_start = effective.messages.len() - tail.len();
    if !canonical_request_matches(tail, &effective.messages[tail_start..]) {
        return None;
    }
    let mut canonical_ids = std::collections::HashMap::new();
    for (index, message) in authoritative.iter().enumerate() {
        let id = message.id.as_ref().filter(|id| !id.as_str().is_empty())?;
        canonical_ids.insert(id.as_str().to_string(), index);
    }
    let mut last_canonical = None;
    let mut seen = HashSet::new();
    for message in &effective.messages[..tail_start] {
        let id = message.id.as_ref().filter(|id| !id.as_str().is_empty())?;
        if !seen.insert(id.as_str().to_string()) {
            return None;
        }
        if let Some(index) = canonical_ids.get(id.as_str()).copied() {
            if index >= confirmed
                || !native_history_message_matches(&authoritative[index], message)
                || last_canonical.is_some_and(|previous| index <= previous)
            {
                return None;
            }
            last_canonical = Some(index);
        }
    }
    let input_id = authoritative.last()?.id.clone()?;
    let reply_id = assistant.id.clone()?;
    let proof = AcceptedReplyProof::new(
        session_id.clone(),
        agent_id.clone(),
        reply_id,
        input_id,
    );
    proof.is_valid_for_message(assistant).then_some(proof)
}

fn validate_hook_message_ids(authoritative: &[DialogMessage], request: &[DialogMessage]) -> CoreResult<()> {
    let mut known = HashSet::new();
    for id in authoritative.iter().filter_map(|message| message.id.as_ref()) {
        if id.as_str().is_empty() || !known.insert(id) {
            return Err(continuation_error("authoritative history contains an invalid or duplicate message ID"));
        }
    }
    let mut seen = HashSet::new();
    for id in request.iter().filter_map(|message| message.id.as_ref()) {
        if !known.contains(id) || !seen.insert(id) {
            return Err(continuation_error("request hook supplied an unknown or duplicate message ID"));
        }
    }
    Ok(())
}

fn effective_message_index(authoritative: &DialogMessage, messages: &[DialogMessage]) -> CoreResult<Option<usize>> {
    let Some(id) = authoritative.id.as_ref() else {
        return Ok(None);
    };
    let mut matches = messages.iter().enumerate().filter(|(_, message)| message.id.as_ref() == Some(id));
    let first = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        return Err(continuation_error("effective request contains a duplicate message ID"));
    }
    Ok(first)
}

fn attach_native_history(
    request: &mut LlmRequest,
    authoritative_messages: &[DialogMessage],
    continuations: &[NativeHistoryEntry],
    active_history_start: usize,
    provider: &dyn LlmProvider,
    capability: Option<&NativeContinuationCapability>,
) -> CoreResult<()> {
    if continuations.is_empty() {
        return Ok(());
    }

    let mut attach = Vec::with_capacity(continuations.len());
    for entry in continuations {
        if !native_identity_matches(&entry.continuation, provider, request, capability) {
            if entry.index >= active_history_start {
                return Err(continuation_error(
                    "active native continuation identity does not match the final provider capability",
                ));
            }
            continue;
        }
        let Some(authoritative) = authoritative_messages.get(entry.index) else {
            return Err(continuation_error(format!(
                "native continuation assistant at history index {} is missing from leased history",
                entry.index
            )));
        };
        let Some(effective_index) = effective_message_index(authoritative, &request.messages)? else {
            if entry.index >= active_history_start {
                return Err(continuation_error("active native continuation has no matching effective message ID"));
            }
            continue;
        };
        let message = &request.messages[effective_index];
        if authoritative.role != Role::Assistant
            || !native_history_message_matches(authoritative, message)
        {
            if entry.index >= active_history_start {
                return Err(continuation_error("active native continuation message changed in the effective request"));
            }
            continue;
        }
        match validate_native_binding(
            &entry.continuation,
            provider,
            request,
            capability.expect("matching native identity requires a capability"),
            effective_index,
        )? {
            NativeBinding::Matched => attach.push((effective_index, entry)),
            NativeBinding::PrefixMismatch if entry.index >= active_history_start => {
                return Err(native_prefix_mismatch_error());
            }
            NativeBinding::PrefixMismatch => {}
        }
    }

    for (effective_index, entry) in attach {
        request.messages[effective_index]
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
    active_history_start: usize,
) -> CoreResult<()> {
    for (index, message) in authoritative_messages
        .iter()
        .enumerate()
        .skip(active_history_start)
    {
        if message.role != Role::Assistant || message.tool_calls.is_empty() {
            continue;
        }
        let Some(entry) = native_history_entry_at(continuations, index) else {
            return Err(continuation_error(format!(
                "Anthropic Messages requires matching native continuation state for active assistant tool-call at history index {index}"
            )));
        };
        let Some(effective_index) = effective_message_index(message, &request.messages)? else {
            return Err(continuation_error(format!(
                "Anthropic Messages final request omitted active assistant tool-call at history index {index}"
            )));
        };
        let request_message = &request.messages[effective_index];
        if !native_history_message_matches(message, request_message)
            || request_message.extra.get(PROVIDER_CONTINUATION_KEY) != Some(&entry.value)
        {
            return Err(continuation_error(format!(
                "Anthropic Messages is missing valid native continuation state for active assistant tool-call at history index {index}"
            )));
        }
    }
    for (index, message) in request.messages.iter().enumerate() {
        if index < active_tool_history_start(&request.messages)
            || message.role != Role::Assistant
            || message.tool_calls.is_empty()
        {
            continue;
        }
        let Some(canonical_index) = effective_message_index(message, authoritative_messages)? else {
            return Err(continuation_error(format!(
                "Anthropic Messages final request added an active assistant tool-call at history index {index}"
            )));
        };
        let authoritative = &authoritative_messages[canonical_index];
        let Some(entry) = native_history_entry_at(continuations, canonical_index) else {
            return Err(continuation_error(format!(
                "Anthropic Messages requires matching native continuation state for active assistant tool-call at history index {index}"
            )));
        };
        if !native_history_message_matches(authoritative, message)
            || message.extra.get(PROVIDER_CONTINUATION_KEY) != Some(&entry.value)
        {
            return Err(continuation_error(format!(
                "Anthropic Messages is missing valid native continuation state for active assistant tool-call at history index {index}"
            )));
        }
    }
    Ok(())
}


fn capture_native_response(
    response: &mut LlmResponse,
    attempt: Option<&ProviderAttempt>,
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
            let continuation: ProviderContinuation =
                serde_json::from_value(value.clone()).map_err(|_| {
                    continuation_error("provider returned a malformed native continuation")
                })?;
            let capability = attempt.capability.as_ref().ok_or_else(|| {
                continuation_error(
                    "provider returned native continuation without an advertised capability",
                )
            })?;
            match validate_native_binding(
                &continuation,
                attempt.provider.as_ref(),
                &attempt.request,
                capability,
                attempt.request.messages.len(),
            )? {
                NativeBinding::Matched => {}
                NativeBinding::PrefixMismatch => return Err(native_prefix_mismatch_error()),
            }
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

fn pin_active_native_provider(
    request: &LlmRequest,
    authoritative_messages: &[DialogMessage],
    native_history: &[NativeHistoryEntry],
    active_history_start: usize,
    provider: Arc<dyn LlmProvider>,
) -> CoreResult<PinnedNativeProvider> {
    if provider.id() != request.provider {
        return Err(continuation_error(format!(
            "resolved provider source '{}' does not match final target '{}'",
            provider.id(),
            request.provider
        )));
    }
    let capability = provider.native_continuation().ok_or_else(|| {
        continuation_error(
            "active native history requires a provider with a compatible native continuation capability",
        )
    })?;
    if capability.scope.is_empty() {
        return Err(continuation_error(
            "active native history requires a nonempty provider continuation scope",
        ));
    }
    let mut validation_request = request.clone();
    mask_request_message_keys(&mut validation_request);
    validate_tool_history(&validation_request.messages).map_err(continuation_error)?;
    attach_native_history(
        &mut validation_request,
        authoritative_messages,
        native_history,
        active_history_start,
        provider.as_ref(),
        Some(&capability),
    )?;
    if capability.dialect == NativeContinuationDialect::AnthropicMessages {
        validate_anthropic_tool_history(
            authoritative_messages,
            &validation_request,
            native_history,
            active_history_start,
        )?;
    }
    Ok(PinnedNativeProvider {
        provider,
        provider_id: request.provider.clone(),
        model: request.model.clone(),
        capability,
        logical: ModelSpec {
            provider: request.provider.clone(),
            model: request.model.clone(),
            thinking_level: request.thinking_level.clone(),
        },
        admission: None,
        effective_window: None,
        routed: None,
    })
}

impl RuntimeCore {

    /// Leaves the active worker turn participant while fencing borrowed inspection reads.
    ///
    /// The shared lease is released exactly once, by the last remaining participant; a
    /// transferred background participant keeps it admitted (`AGT-API-07`, `STR-API-05`).
    pub(crate) async fn release_worker_turn_lease(
        &self,
        session: &SessionHandle,
        turn_id: &TurnId,
        lease: Option<Arc<dyn SessionLease>>,
    ) {
        let _lease_access = self.lock_worker_turn_lease_access(session).await;
        let (lease_to_release, changed) = {
            let mut activity = lock_or_recover(&session.activity);
            let mut changed = false;
            let mut provided = lease;
            let mut lease_to_release = None;
            if activity.turn_lease_participant.as_ref() == Some(turn_id) {
                activity.turn_lease_participant = None;
                activity.lease_participants = activity.lease_participants.saturating_sub(1);
                changed = true;
                if activity.lease_participants == 0 {
                    let tracked = activity.turn_lease.take();
                    lease_to_release = provided.take().or(tracked);
                } else {
                    // Another tracked participant still owns the shared lease; this turn's
                    // clone is not a release.
                    let _ = provided.take();
                }
            } else if activity.turn_lease_participant.is_none()
                && activity.lease_participants == 0
                && activity.turn_lease.is_none()
            {
                // Idempotent repeat release, or an untracked early lease never admitted here.
                lease_to_release = provided.take();
                changed = lease_to_release.is_some();
            } else {
                let _ = provided.take();
            }
            if lease_to_release.is_none()
                && activity.lease_participants == 0
                && activity.turn_lease.is_some()
            {
                lease_to_release = activity.turn_lease.take();
                changed = true;
            }
            (lease_to_release, changed)
        };
        if let Some(lease) = lease_to_release {
            match AssertUnwindSafe(lease.release()).catch_unwind().await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(error = %error.diagnostic(), "failed to release the turn session lease");
                    self.mark_worker_failed(session);
                }
                Err(_) => {
                    tracing::error!("turn session lease release panicked");
                    self.mark_worker_failed(session);
                    let _ = AssertUnwindSafe(lease.release()).catch_unwind().await;
                }
            }
        }
        if changed {
            self.wake_producers();
        }
    }

    /// Executes one explicit root retry of the latest proven interrupted logical request.
    ///
    /// Eligibility is loaded and consumed durably under the turn's single lease before any turn
    /// event or active-turn state is published, so pre-dispatch rejection returns `Err` without
    /// fabricating lifecycle events.
    pub(crate) async fn run_retry_turn(
        &self,
        session: &Arc<SessionHandle>,
        job: &TurnSubmittedEvent,
        operation_id: Option<&OperationId>,
        reserved_scope: Option<Scope>,
    ) -> CoreResult<rcode_protocol::TurnCompletedEvent> {
        let turn_scope = reserved_scope.unwrap_or_else(|| {
            session.agent_scope.fork_with_pinned_config(
                self.session_current_snapshot(session),
            )
        });
        // The retry is already reserved and cancellable; keep the exact scope visible and clear
        // the active-turn pointer on every preflight, rejection, panic, and completion exit.
        *lock_or_recover(&session.active_turn) = Some(ActiveTurn {
            turn_id: job.turn_id.clone(),
            scope: turn_scope.clone(),
        });
        let active_turn_guard = ActiveTurnGuard {
            session: session.as_ref(),
            turn_id: &job.turn_id,
        };
        turn_scope.register_service(Arc::new(TurnOperationContext {
            operation_id: operation_id.cloned(),
            source: job.source,
        }))?;
        let agent = session
            .agent_scope
            .get_local(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| CoreError::Config("agent context state is missing".to_string()))?;
        let snapshot = turn_scope.config();
        let config = self.read_config_snapshot(&snapshot)?;
        session.quota.set_limit(config.max_concurrent_subagents);
        self.ensure_session_settings_initialized(session, snapshot, &turn_scope)
            .await?;

        let lease = match self.acquire_turn_lease(&turn_scope, session, &job.turn_id).await {
            LeaseAcquisition::Acquired(lease) => lease,
            LeaseAcquisition::Cancelled => return Err(CoreError::Cancelled),
            LeaseAcquisition::Failed(error) => {
                return Err(CoreError::External {
                    extension: crate::SOURCE.to_string(),
                    message: error,
                })
            }
        };
        if turn_scope.cancellation().is_cancelled() {
            self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
                .await;
            return Err(CoreError::Cancelled);
        }
        let hydration = tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => Err(CoreError::Cancelled),
            result = self.hydrate_restored_session_with_lease(session, &lease) => result,
        };
        if let Err(error) = hydration {
            self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
                .await;
            return Err(error);
        }
        // Cancellation observed before the durable eligibility boundary consumes nothing.
        if turn_scope.cancellation().is_cancelled() {
            self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
                .await;
            return Err(CoreError::Cancelled);
        }
        // Do not cancel this durable write. Once eligibility is consumed, cancellation proceeds
        // through the started turn so terminal recovery records the cancelled interruption.
        let consumed =
            match recovery::consume_root_retry(&lease, &session.session_id, &agent.agent_id).await
            {
                Ok(record) => record,
                Err(error) => {
                    self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
                        .await;
                    return Err(error);
                }
            };

        let settlement = match install_root_state(
            &turn_scope,
            Some(Arc::clone(&session.tool_presentations)),
            Some(Arc::clone(&session.background)),
        ) {
            Ok(settlement) => settlement,
            Err(error) => {
                self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
                    .await;
                return Err(error);
            }
        };
        if let Err(error) = recovery::prepare_retry_execution(
            &lease,
            &turn_scope,
            &session.session_id,
            &agent.agent_id,
            Arc::clone(&session.root_mailbox),
            consumed,
        ) {
            self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
                .await;
            return Err(error);
        }
        let recovery_generation_guard = recovery::recovery_generation_guard(&turn_scope);

        let grant = crate::runtime_state::RuntimeSessionDataGrant::new(Arc::clone(&lease));
        turn_scope.set_local(&crate::runtime_state::RUNTIME_SESSION_LEASE, Arc::clone(&lease));
        turn_scope.set_local(&keys::SESSION_DATA, grant.capability());
        let private_grant = crate::private_results::install_agent_grant(
            &turn_scope,
            Arc::clone(&lease),
            &agent,
        );
        let execution_metrics = ExecutionMetrics::root(
            agent.agent_id.clone(),
            job.turn_id.clone(),
            session.session_id.clone(),
            Arc::clone(&self.active_turn_intervals),
        );
        turn_scope.set_local(
            &crate::execution_metrics::EXECUTION_METRICS,
            execution_metrics.clone(),
        );
        let mut prompt_cache = PromptCacheExecution::new(agent.agent_id.clone());

        let config_version = turn_scope.config().version();
        self.publish_logged(
            &turn_scope,
            &topics::SESSION_TURN_STARTED,
            TurnStartedEvent {
                session_id: session.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: job.turn_id.clone(),
                config_version,
                operation_id: operation_id.cloned(),
            },
        )
        .await;

        let execution = AssertUnwindSafe(self.execute_retry_session_turn(
            &turn_scope,
            session,
            &agent,
            &config,
            job,
            &lease,
            &mut prompt_cache,
            &execution_metrics,
        ))
        .catch_unwind()
        .await;
        let mut outcome = match execution {
            Ok(outcome) => outcome,
            Err(_) => {
                tracing::error!(
                    session = %session.session_id.0,
                    turn = %job.turn_id.0,
                    "session retry execution panicked"
                );
                self.mark_worker_failed(session);
                TurnOutcome::failed("session worker panicked")
            }
        };
        let mut settlement_failed = false;
        if let Err(error) = settlement.settle_all(&self.root).await {
            settlement_failed = true;
            apply_settlement_failure(
                &mut outcome.status,
                &mut outcome.final_content,
                &mut outcome.error,
                error,
            );
        }
        if let Err(error) =
            recovery::finalize_execution_recovery(&turn_scope, outcome.status, settlement_failed)
                .await
        {
            apply_recovery_failure(
                &mut outcome.status,
                &mut outcome.final_content,
                &mut outcome.error,
                error,
            );
        }
        prompt_cache.store(lease.as_ref()).await;
        let metrics_record = execution_metrics.record(outcome.status);
        if let Some(record) = metrics_record.as_ref() {
            if lease.record_turn_metrics(record).await.is_err() {
                tracing::warn!("failed to record turn metrics");
            }
        }
        execution_metrics.retire_active();

        let event = rcode_protocol::TurnCompletedEvent {
            session_id: session.session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: job.turn_id.clone(),
            status: outcome.status,
            final_content: outcome.final_content,
            error: outcome.error,
            total_usage: outcome.total_usage,
            turn_metrics: None,
            operation_id: operation_id.cloned(),
        };
        let mut payload = TurnCompleteHookPayload { event };
        if let Err(error) = turn_scope
            .hooks()
            .trigger(&hooks::SESSION_AFTER_TURN, &turn_scope, &mut payload)
            .await
        {
            tracing::warn!(error = %error.diagnostic(), "session.after_turn hook chain failed");
        }
        payload.event.turn_metrics = None;
        if let Some(record) = metrics_record {
            if payload.event.session_id == session.session_id
                && payload.event.agent_id == agent.agent_id
                && payload.event.turn_id == job.turn_id
            {
                payload.event.turn_metrics = Some(TurnMetricsView::from(record));
            }
        }
        if let Err(error) = settlement.settle_all(&self.root).await {
            apply_settlement_failure(
                &mut payload.event.status,
                &mut payload.event.final_content,
                &mut payload.event.error,
                error,
            );
            if let Err(recovery_error) = recovery::finalize_execution_recovery(
                &turn_scope,
                payload.event.status,
                true,
            )
            .await
            {
                apply_recovery_failure(
                    &mut payload.event.status,
                    &mut payload.event.final_content,
                    &mut payload.event.error,
                    recovery_error,
                );
            }
        }
        payload.event.operation_id = operation_id.cloned();
        active_turn_guard.clear();
        let event = payload.event;
        self.record_worker_terminal(session, &event);
        self.publish_logged(
            &turn_scope,
            &topics::SESSION_TURN_COMPLETED,
            event.clone(),
        )
        .await;
        private_grant.revoke().await;
        drop(private_grant);
        grant.revoke();
        self.release_worker_turn_lease(session, &job.turn_id, Some(lease))
            .await;
        recovery::release_recovery_generation(&turn_scope);
        drop(recovery_generation_guard);
        Ok(event)
    }

    /// Runs the input-free retry loop using recorded effective settings and remaining budget.
    #[allow(clippy::too_many_arguments)]
    async fn execute_retry_session_turn(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        job: &TurnSubmittedEvent,
        lease: &Arc<dyn SessionLease>,
        prompt_cache: &mut PromptCacheExecution,
        execution_metrics: &ExecutionMetrics,
    ) -> TurnOutcome {
        let Some(recovery_execution) = RecoveryExecution::from_scope(turn_scope) else {
            return TurnOutcome::failed("agent recovery context is missing for retry");
        };
        tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => {
                recovery_execution.note_retryable_interruption().await;
                return TurnOutcome::cancelled(TokenUsage::default());
            }
            _ = prompt_cache.load(lease.as_ref()) => {}
        }
        let record = recovery_execution.snapshot().await;
        let Some(original_anchor) = record.latest_request_anchor.clone() else {
            return TurnOutcome::failed("agent retry has no persisted input anchor");
        };
        if record.retry.remaining_iterations == 0 {
            return TurnOutcome::failed("agent retry has no remaining logical iterations");
        }
        let history = match lease.load_messages(&agent.agent_id).await {
            Ok(history) => history,
            Err(error) => return TurnOutcome::failed(error),
        };
        if let Err(error) = validate_tool_history(&history).map_err(continuation_error) {
            return TurnOutcome::failed(error);
        }
        if let Err(error) = crate::runtime_state::reconcile_root_inbox_with_record(
            &session.root_mailbox,
            &record.mailbox,
            &record.history_binding,
            &history,
        ) {
            return TurnOutcome::failed(error);
        }
        let provenance = build_retry_provenance(&original_anchor, &job.turn_id, execution_metrics);
        let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
            Ok(artifacts) => artifacts,
            Err(error) => return TurnOutcome::failed(error),
        };
        if let Err(error) = recovery_execution
            .record_retry_attempt(
                turn_scope,
                &original_anchor,
                &provenance,
                &history,
                artifacts,
            )
            .await
        {
            return TurnOutcome::failed(error);
        }
        let mut effective_agent = agent.clone();
        effective_agent.allowed_tools = crate::subagent::intersect_tool_allowlists(
            agent.allowed_tools.as_deref(),
            record.ceiling.allowed_tools.as_deref(),
        );
        // The retry scope must expose the intersected ceiling to discovery, hooks, tools and
        // child derivation instead of inheriting the root context's wider allowlist.
        turn_scope.set_local(&keys::AGENT_CONTEXT, effective_agent.clone());
        if let Some(ceiling) = record.ceiling.workspace_policy.as_ref() {
            match turn_scope.get_inherited(&keys::WORKSPACE_POLICY) {
                Ok(Some(current_policy)) => match crate::subagent::resume_child_workspace_policy(
                    &current_policy,
                    Some(ceiling),
                ) {
                    Ok(Some(policy)) => {
                        turn_scope.set_local(&keys::WORKSPACE_POLICY, policy);
                    }
                    Ok(None) => {}
                    Err(error) => return TurnOutcome::failed(error),
                },
                Ok(None) => {}
                Err(error) => return TurnOutcome::failed(error),
            }
        }
        self.execute_loop(
            turn_scope,
            session,
            &effective_agent,
            config,
            &job.turn_id,
            record.settings.models.candidates.clone(),
            record.settings.system_prompt.clone(),
            record.retry.remaining_iterations,
            record.settings.temperature.map(|temperature| temperature.as_f32()),
            record.settings.max_tokens,
            recovery::EffectiveExecutionLimits::from_settings(&record.settings),
            lease,
            prompt_cache,
            execution_metrics,
        )
        .await
    }

    /// Executes one frontend-submitted turn inside a pinned `Turn Scope` (`AGT-API-04`).
    pub(crate) async fn run_turn(
        &self,
        session: &Arc<SessionHandle>,
        job: &TurnSubmittedEvent,
        images: &[ImageAttachment],
        operation_id: Option<&OperationId>,
        report_wake: bool,
        wake_outcome: &mut Option<crate::injection_wake::RootWakeJobOutcome>,
    ) -> rcode_protocol::TurnCompletedEvent {
        if report_wake {
            match crate::injection_wake::check_root_wake_run(session, &session.agent_id) {
                crate::injection_wake::RootWakeRunCheck::Deferred => {
                    *wake_outcome = Some(crate::injection_wake::RootWakeJobOutcome::Deferred);
                    // A management wait is active; preserve the pending claim and skip without
                    // emitting synthetic turn events. Re-evaluation follows actual settlement.
                    return rcode_protocol::TurnCompletedEvent {
                        session_id: session.session_id.clone(),
                        agent_id: session.agent_id.clone(),
                        turn_id: job.turn_id.clone(),
                        status: TurnCompletionStatus::Completed,
                        final_content: None,
                        error: None,
                        total_usage: TokenUsage::default(),
                        turn_metrics: None,
                        operation_id: operation_id.cloned(),
                    };
                }
                crate::injection_wake::RootWakeRunCheck::Nothing => {
                    *wake_outcome = Some(crate::injection_wake::RootWakeJobOutcome::Consumed);
                    return rcode_protocol::TurnCompletedEvent {
                        session_id: session.session_id.clone(),
                        agent_id: session.agent_id.clone(),
                        turn_id: job.turn_id.clone(),
                        status: TurnCompletionStatus::Completed,
                        final_content: None,
                        error: None,
                        total_usage: TokenUsage::default(),
                        turn_metrics: None,
                        operation_id: operation_id.cloned(),
                    };
                }
                crate::injection_wake::RootWakeRunCheck::Run => {
                    *wake_outcome = Some(crate::injection_wake::RootWakeJobOutcome::Attempted);
                }
            }
        }
        let turn_scope = session
            .agent_scope
            .fork_with_pinned_config(self.session_current_snapshot(session));
        if let Err(error) = turn_scope.register_service(Arc::new(TurnOperationContext {
            operation_id: operation_id.cloned(),
            source: job.source,
        })) {
            return self
                .fail_session_turn(session, job, operation_id, error.to_string())
                .await;
        }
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
                return self
                    .fail_session_turn(
                        session,
                        job,
                        operation_id,
                        "agent context state is missing".to_string(),
                    )
                    .await;
            }
            Err(error) => {
                active_turn_guard.clear();
                return self
                    .fail_session_turn(session, job, operation_id, error.to_string())
                    .await;
            }
        };

        let snapshot = turn_scope.config();
        let config = match self.read_config_snapshot(&snapshot) {
            Ok(config) => config,
            Err(error) => {
                active_turn_guard.clear();
                return self
                    .fail_session_turn(session, job, operation_id, error.to_string())
                    .await;
            }
        };
        match self
            .ensure_session_settings_initialized(session, snapshot, &turn_scope)
            .await
        {
            Ok(()) => {}
            Err(CoreError::Cancelled) => {
                active_turn_guard.clear();
                return self
                    .reject_session_turn(
                        session,
                        job,
                        operation_id,
                        TurnCompletionStatus::Cancelled,
                        None,
                    )
                    .await;
            }
            Err(error) => {
                active_turn_guard.clear();
                return self
                    .fail_session_turn(session, job, operation_id, error.to_string())
                    .await;
            }
        }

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
                operation_id: operation_id.cloned(),
            },
        )
        .await;

        // Acquire exactly one lease before any store access and carry it through the whole turn
        // (`AGT-API-07`, `PROTO-INV-04`). Acquisition is cancellation-safe.
        let mut recovery_generation_guard = None;
        let mut session_data_grant = None;
        let mut private_result_grant = None;
        let (outcome, lease, settlement, metrics_record) =
            match self
                .acquire_turn_lease(&turn_scope, session, &job.turn_id)
                .await
            {
                LeaseAcquisition::Acquired(lease) => {
                    let grant = crate::runtime_state::RuntimeSessionDataGrant::new(Arc::clone(&lease));
                    turn_scope.set_local(&crate::runtime_state::RUNTIME_SESSION_LEASE, Arc::clone(&lease));
                    turn_scope.set_local(&keys::SESSION_DATA, grant.capability());
                    session_data_grant = Some(grant);
                    private_result_grant = Some(crate::private_results::install_agent_grant(
                        &turn_scope,
                        Arc::clone(&lease),
                        &agent,
                    ));
                    let execution_metrics = ExecutionMetrics::root(
                        agent.agent_id.clone(),
                        job.turn_id.clone(),
                        session.session_id.clone(),
                        Arc::clone(&self.active_turn_intervals),
                    );
                    turn_scope.set_local(
                        &crate::execution_metrics::EXECUTION_METRICS,
                        execution_metrics.clone(),
                    );
                    let mut prompt_cache = PromptCacheExecution::new(agent.agent_id.clone());
                    let (outcome, settlement) = match install_root_state(
                        &turn_scope,
                        Some(Arc::clone(&session.tool_presentations)),
                        Some(Arc::clone(&session.background)),
                    ) {
                        Ok(settlement) => {
                            let execution = AssertUnwindSafe(self.execute_session_turn(
                                &turn_scope,
                                session,
                                &agent,
                                &config,
                                job,
                                images,
                                &lease,
                                &mut prompt_cache,
                                &execution_metrics,
                                report_wake,
                            ))
                            .catch_unwind()
                            .await;
                            // Hold the generation release guard through final settlement and
                            // recovery finalization so a panic cannot leave the context busy
                            // while an ancestor admission scope retains the turn scope.
                            recovery_generation_guard =
                                recovery::recovery_generation_guard(&turn_scope);
                            let mut outcome = match execution {
                                Ok(outcome) => outcome,
                                Err(_) => {
                                    tracing::error!(
                                        session = %session.session_id.0,
                                        turn = %job.turn_id.0,
                                        "session turn execution panicked"
                                    );
                                    self.mark_worker_failed(session);
                                    TurnOutcome::failed("session worker panicked")
                                }
                            };
                            let mut settlement_failed = false;
                            if let Err(error) = settlement.settle_all(&self.root).await {
                                settlement_failed = true;
                                apply_settlement_failure(
                                    &mut outcome.status,
                                    &mut outcome.final_content,
                                    &mut outcome.error,
                                    error,
                                );
                            }
                            if let Err(error) = recovery::finalize_execution_recovery(
                                &turn_scope,
                                outcome.status,
                                settlement_failed,
                            )
                            .await
                            {
                                apply_recovery_failure(
                                    &mut outcome.status,
                                    &mut outcome.final_content,
                                    &mut outcome.error,
                                    error,
                                );
                            }
                            (outcome, Some(settlement))
                        }
                        Err(error) => (TurnOutcome::failed(error), None),
                    };
                    prompt_cache.store(lease.as_ref()).await;
                    let metrics_record = execution_metrics.record(outcome.status);
                    if let Some(record) = metrics_record.as_ref() {
                        if lease.record_turn_metrics(record).await.is_err() {
                            tracing::warn!("failed to record turn metrics");
                        }
                    }
                    execution_metrics.retire_active();
                    (outcome, Some(lease), settlement, metrics_record)
                }
                LeaseAcquisition::Cancelled => (
                    TurnOutcome::cancelled(TokenUsage::default()),
                    None,
                    None,
                    None,
                ),
                LeaseAcquisition::Failed(error) => {
                    (TurnOutcome::failed(error), None, None, None)
                }
            };

        let event = rcode_protocol::TurnCompletedEvent {
            session_id: session.session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: job.turn_id.clone(),
            status: outcome.status,
            final_content: outcome.final_content,
            error: outcome.error,
            total_usage: outcome.total_usage,
            turn_metrics: None,
            operation_id: operation_id.cloned(),
        };
        let mut payload = TurnCompleteHookPayload { event };
        if let Err(error) = turn_scope
            .hooks()
            .trigger(&hooks::SESSION_AFTER_TURN, &turn_scope, &mut payload)
            .await
        {
            tracing::warn!(error = %error.diagnostic(), "session.after_turn hook chain failed");
        }
        payload.event.turn_metrics = None;
        if let Some(record) = metrics_record {
            if payload.event.session_id == session.session_id
                && payload.event.agent_id == agent.agent_id
                && payload.event.turn_id == job.turn_id
            {
                payload.event.turn_metrics = Some(TurnMetricsView::from(record));
            }
        }


        if let Some(settlement) = settlement {
            if let Err(error) = settlement.settle_all(&self.root).await {
                apply_settlement_failure(
                    &mut payload.event.status,
                    &mut payload.event.final_content,
                    &mut payload.event.error,
                    error,
                );
                if let Err(recovery_error) = recovery::finalize_execution_recovery(
                    &turn_scope,
                    payload.event.status,
                    true,
                )
                .await
                {
                    apply_recovery_failure(
                        &mut payload.event.status,
                        &mut payload.event.final_content,
                        &mut payload.event.error,
                        recovery_error,
                    );
                }
            }
        }
        payload.event.operation_id = operation_id.cloned();
        // Let the existing completion event refresh status after the active-turn pointer clears.
        active_turn_guard.clear();
        let event = payload.event;
        self.record_worker_terminal(session, &event);
        self.publish_logged(
            &turn_scope,
            &topics::SESSION_TURN_COMPLETED,
            event.clone(),
        )
        .await;

        if let Some(grant) = private_result_grant.take() {
            grant.revoke().await;
            drop(grant);
        }
        if let Some(grant) = session_data_grant.as_ref() {
            grant.revoke();
        }
        if lease.is_some() {
            self.release_worker_turn_lease(session, &job.turn_id, lease)
                .await;
        }
        recovery::release_recovery_generation(&turn_scope);
        drop(recovery_generation_guard);
        event
    }

    /// Acquires the session's exclusive lease or joins the already-admitted shared lease,
    /// dropping the waiter on turn cancellation without disturbing a lease held by another turn,
    /// transferred task or process (`AGT-API-07`, `STR-API-05`).
    pub(crate) async fn acquire_turn_lease(
        &self,
        turn_scope: &Scope,
        session: &SessionHandle,
        turn_id: &TurnId,
    ) -> LeaseAcquisition {
        let _lease_access = tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => return LeaseAcquisition::Cancelled,
            guard = self.lock_worker_turn_lease_access(session) => guard,
        };
        let joined = {
            let mut activity = lock_or_recover(&session.activity);
            if let Some(existing) = activity.turn_lease.as_ref() {
                if existing.session_id() != &session.session_id {
                    return LeaseAcquisition::Failed(
                        "active worker lease belongs to a different session".to_string(),
                    );
                }
                if activity.turn_lease_participant.is_some() {
                    return LeaseAcquisition::Failed(
                        "another turn already participates in the worker session lease"
                            .to_string(),
                    );
                }
                let lease = Arc::clone(existing);
                activity.lease_participants = activity.lease_participants.saturating_add(1);
                activity.turn_lease_participant = Some(turn_id.clone());
                Some(lease)
            } else if activity.lease_participants > 0 {
                return LeaseAcquisition::Failed(
                    "active session worker lease participant has no lease handle".to_string(),
                );
            } else {
                None
            }
        };
        if let Some(lease) = joined {
            self.wake_producers();
            return LeaseAcquisition::Acquired(lease);
        }
        let acquisition = tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => return LeaseAcquisition::Cancelled,
            result = session.store.lease_session(&session.session_id) => result,
        };
        match acquisition {
            Ok(lease) => {
                if lease.session_id() != &session.session_id {
                    if let Err(error) = lease.release().await {
                        tracing::warn!(error = %error.diagnostic(), "failed to release a mismatched turn session lease");
                    }
                    return LeaseAcquisition::Failed(
                        "acquired turn lease belongs to a different session".to_string(),
                    );
                }
                {
                    let mut activity = lock_or_recover(&session.activity);
                    activity.turn_lease = Some(Arc::clone(&lease));
                    activity.lease_participants = 1;
                    activity.turn_lease_participant = Some(turn_id.clone());
                }
                self.wake_producers();
                LeaseAcquisition::Acquired(lease)
            }
            Err(error) => LeaseAcquisition::Failed(error.to_string()),
        }
    }

    async fn fail_session_turn(
        &self,
        session: &SessionHandle,
        job: &TurnSubmittedEvent,
        operation_id: Option<&OperationId>,
        error: String,
    ) -> rcode_protocol::TurnCompletedEvent {
        self.reject_session_turn(
            session,
            job,
            operation_id,
            TurnCompletionStatus::Failed,
            Some(error),
        )
        .await
    }

    async fn reject_session_turn(
        &self,
        session: &SessionHandle,
        job: &TurnSubmittedEvent,
        operation_id: Option<&OperationId>,
        status: TurnCompletionStatus,
        error: Option<String>,
    ) -> rcode_protocol::TurnCompletedEvent {
        let payload = rcode_protocol::TurnCompletedEvent {
            session_id: session.session_id.clone(),
            agent_id: session.agent_id.clone(),
            turn_id: job.turn_id.clone(),
            status,
            final_content: None,
            error,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: operation_id.cloned(),
        };
        self.record_worker_terminal(session, &payload);
        self.publish_logged(
            &session.scope,
            &topics::SESSION_TURN_COMPLETED,
            payload.clone(),
        )
        .await;
        payload
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_session_turn(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        job: &TurnSubmittedEvent,
        images: &[ImageAttachment],
        lease: &Arc<dyn SessionLease>,
        prompt_cache: &mut PromptCacheExecution,
        execution_metrics: &ExecutionMetrics,
        report_wake: bool,
    ) -> TurnOutcome {
        if let Err(error) = self
            .hydrate_restored_session_with_lease(session, lease)
            .await
        {
            return TurnOutcome::failed(error);
        }
        let root_mailbox = match turn_scope.get_inherited(&keys::AGENT_MAILBOX) {
            Ok(Some(mailbox)) => mailbox,
            Ok(None) => {
                return TurnOutcome::failed(
                    "agent mailbox state is missing from the agent context scope",
                )
            }
            Err(error) => return TurnOutcome::failed(error),
        };
        if report_wake {
            // Autonomous continuation over durable reports: no user message, no input anchor,
            // and no session.before_turn user-input hook. Settings and remaining iterations come
            // from the preserved recovery record; Recovery validates the report boundary.
            let confirmed_reports =
                crate::injection_wake::pending_reports(session, &agent.agent_id);
            if confirmed_reports.is_empty() {
                return TurnOutcome::completed(String::new(), TokenUsage::default());
            }
            let recovery_execution = match recovery::prepare_report_continuation(
                lease,
                turn_scope,
                &session.session_id,
                &agent.agent_id,
                root_mailbox,
                &confirmed_reports,
                &job.turn_id,
                execution_metrics.execution_record_id(),
            )
            .await
            {
                Ok(execution) => execution,
                Err(error) => return TurnOutcome::failed(error),
            };
            tokio::select! {
                biased;
                _ = turn_scope.cancellation().cancelled() => {
                    return TurnOutcome::cancelled(TokenUsage::default());
                }
                _ = prompt_cache.load(lease.as_ref()) => {}
            }
            let record = recovery_execution.snapshot().await;
            let max_iterations = record.retry.remaining_iterations;
            if max_iterations == 0 {
                return TurnOutcome::failed(
                    "root report continuation has no remaining logical iterations",
                );
            }
            let candidates = record.settings.models.candidates.clone();
            let system_prompt = record.settings.system_prompt.clone();
            let temperature = record.settings.temperature.map(|value| value.as_f32());
            let max_tokens = record.settings.max_tokens;
            let limits = recovery::EffectiveExecutionLimits::from_settings(&record.settings);
            let mut effective_agent = agent.clone();
            effective_agent.allowed_tools = crate::subagent::intersect_tool_allowlists(
                agent.allowed_tools.as_deref(),
                record.ceiling.allowed_tools.as_deref(),
            );
            turn_scope.set_local(&keys::AGENT_CONTEXT, effective_agent.clone());
            return self
                .execute_loop(
                    turn_scope,
                    session,
                    &effective_agent,
                    config,
                    &job.turn_id,
                    candidates,
                    system_prompt,
                    max_iterations,
                    temperature,
                    max_tokens,
                    limits,
                    lease,
                    prompt_cache,
                    execution_metrics,
                )
                .await;
        }
        // Spec: AGT-ACC-15
        let session_meta = session.meta();
        let session_model = match SessionModelConfig::from_metadata(&session_meta.metadata) {
            Ok(session_model) => session_model,
            Err(error) => return TurnOutcome::failed(error),
        };
        let SessionModelConfig {
            primary,
            fallbacks,
        } = session_model;
        let primary = match primary {
            Some(primary) => primary,
            None => {
                return TurnOutcome::failed(
                    "session metadata has no primary model selection",
                )
            }
        };
        let mut candidates = Vec::with_capacity(1 + fallbacks.len());
        candidates.push(primary);
        candidates.extend(fallbacks);
        let (system_prompt, max_iterations, temperature, max_tokens) =
            match root_role_execution_settings(&session_meta, config) {
                Ok(settings) => settings,
                Err(error) => return TurnOutcome::failed(error),
            };
        let recovery_execution = match recovery::prepare_root_turn(
            lease,
            turn_scope,
            &session.session_id,
            agent,
            candidates.clone(),
            system_prompt.clone(),
            temperature,
            max_tokens,
            config.request_timeout_ms,
            config.streaming_timeout_ms,
            config.max_retries,
            config.tool_batch_timeout_ms,
            max_iterations,
            root_mailbox,
        )
        .await
        {
            Ok(execution) => execution,
            Err(error) => return TurnOutcome::failed(error),
        };

        tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => {
                return TurnOutcome::cancelled(TokenUsage::default());
            }
            _ = prompt_cache.load(lease.as_ref()) => {}
        }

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

        let mut user_message = DialogMessage::user(hook_payload.input, now_ms());
        if !images.is_empty() {
            let envelope = ImageAttachments { version: 1, images: images.to_vec() };
            match serde_json::to_value(envelope) {
                Ok(value) => { user_message.extra.insert(IMAGE_ATTACHMENTS_KEY.to_string(), value); }
                Err(error) => return TurnOutcome::failed(error),
            }
        }
        let input_anchor = match execution_metrics.execution_input_anchor(&session.session_id) {
            Ok(anchor) => anchor,
            Err(error) => return TurnOutcome::failed(error),
        };
        if let Err(error) = append_history_message(
            turn_scope,
            session,
            &agent.agent_id,
            lease,
            user_message,
            Some(&input_anchor),
        )
        .await
        {
            return TurnOutcome::failed(error);
        }
        let history = match lease.load_messages(&agent.agent_id).await {
            Ok(history) => history,
            Err(error) => return TurnOutcome::failed(error),
        };
        let provenance = build_retry_provenance(&input_anchor, &job.turn_id, execution_metrics);
        let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
            Ok(artifacts) => artifacts,
            Err(error) => return TurnOutcome::failed(error),
        };
        if let Err(error) = recovery_execution
            .record_input_boundary(
                turn_scope,
                &input_anchor,
                &provenance,
                &history,
                config.max_retries,
                artifacts,
            )
            .await
        {
            return TurnOutcome::failed(error);
        }

        self.execute_loop(
            turn_scope,
            session,
            agent,
            config,
            &job.turn_id,
            candidates,
            system_prompt,
            max_iterations,
            temperature,
            max_tokens,
            recovery::EffectiveExecutionLimits::from_config(config),
            lease,
            prompt_cache,
            execution_metrics,
        )
        .await
    }

    /// Appends a supplied subagent task (or resumes an input-free retry) and runs the shared loop.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_subagent_turn(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        turn_id: &TurnId,
        task: Option<&str>,
        input_anchor: CoreResult<TurnDisplayAnchor>,
        candidates: Vec<ModelSpec>,
        temperature: Option<f32>,
        max_tokens: Option<u32>,
        limits: recovery::EffectiveExecutionLimits,
        system_prompt: Option<String>,
        lease: &Arc<dyn SessionLease>,
        prompt_cache: &mut PromptCacheExecution,
        execution_metrics: &ExecutionMetrics,
        prepared_recovery: CoreResult<recovery::RecoveryExecution>,
    ) -> TurnOutcome {
        let recovery_execution = match prepared_recovery {
            Ok(execution) => execution,
            Err(error) => return TurnOutcome::failed(error),
        };

        tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => {
                if task.is_none() {
                    recovery_execution.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(TokenUsage::default());
            }
            _ = prompt_cache.load(lease.as_ref()) => {}
        }

        match task {
            Some(task) => {
                let task_message = DialogMessage::user(task.to_string(), now_ms());
                let input_anchor = match input_anchor {
                    Ok(anchor) => anchor,
                    Err(error) => return TurnOutcome::failed(error),
                };
                if let Err(error) = append_history_message(
                    turn_scope,
                    session,
                    &agent.agent_id,
                    lease,
                    task_message,
                    Some(&input_anchor),
                )
                .await
                {
                    return TurnOutcome::failed(error);
                }
                crate::child_display::record(turn_scope, ChildDisplayEvent::Input(task));
                let history = match lease.load_messages(&agent.agent_id).await {
                    Ok(history) => history,
                    Err(error) => return TurnOutcome::failed(error),
                };
                let provenance =
                    build_retry_provenance(&input_anchor, turn_id, execution_metrics);
                let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
                    Ok(artifacts) => artifacts,
                    Err(error) => return TurnOutcome::failed(error),
                };
                if let Err(error) = recovery_execution
                    .record_input_boundary(
                        turn_scope,
                        &input_anchor,
                        &provenance,
                        &history,
                        config.max_retries,
                        artifacts,
                    )
                    .await
                {
                    return TurnOutcome::failed(error);
                }
            }
            None => {
                let record = recovery_execution.snapshot().await;
                let Some(original_anchor) = record.latest_request_anchor.clone() else {
                    return TurnOutcome::failed(
                        "subagent retry has no persisted input anchor",
                    );
                };
                let history = match lease.load_messages(&agent.agent_id).await {
                    Ok(history) => history,
                    Err(error) => return TurnOutcome::failed(error),
                };
                let provenance =
                    build_retry_provenance(&original_anchor, turn_id, execution_metrics);
                let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
                    Ok(artifacts) => artifacts,
                    Err(error) => return TurnOutcome::failed(error),
                };
                if let Err(error) = recovery_execution
                    .record_retry_attempt(
                        turn_scope,
                        &original_anchor,
                        &provenance,
                        &history,
                        artifacts,
                    )
                    .await
                {
                    return TurnOutcome::failed(error);
                }
            }
        }

        let loop_iterations = recovery_execution
            .snapshot()
            .await
            .retry
            .remaining_iterations;
        if loop_iterations == 0 {
            return TurnOutcome::failed("subagent execution has no remaining logical iterations");
        }
        self.boxed_execute_loop(
            turn_scope,
            session,
            agent,
            config,
            turn_id,
            candidates,
            system_prompt,
            loop_iterations,
            temperature,
            max_tokens,
            limits,
            lease,
            prompt_cache,
            execution_metrics,
        )
        .await
    }

    /// Runs an autonomous child report continuation over existing committed history.
    ///
    /// No input message is appended, no retry attempt is consumed, and no synthetic tool or user
    /// message is created. The prepared recovery record must already be rebound by Recovery to
    /// the exact child and confirmed durable report boundary.
    ///
    /// Spec: AGT-API-04, AGT-API-05
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_subagent_report_turn(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        config: &AgentRuntimeConfig,
        turn_id: &TurnId,
        candidates: Vec<ModelSpec>,
        temperature: Option<f32>,
        max_tokens: Option<u32>,
        limits: recovery::EffectiveExecutionLimits,
        system_prompt: Option<String>,
        lease: &Arc<dyn SessionLease>,
        prompt_cache: &mut PromptCacheExecution,
        execution_metrics: &ExecutionMetrics,
        prepared_recovery: CoreResult<recovery::RecoveryExecution>,
    ) -> TurnOutcome {
        let recovery_execution = match prepared_recovery {
            Ok(execution) => execution,
            Err(error) => return TurnOutcome::failed(error),
        };
        tokio::select! {
            biased;
            _ = turn_scope.cancellation().cancelled() => {
                return TurnOutcome::cancelled(TokenUsage::default());
            }
            _ = prompt_cache.load(lease.as_ref()) => {}
        }
        let loop_iterations = recovery_execution
            .snapshot()
            .await
            .retry
            .remaining_iterations;
        if loop_iterations == 0 {
            return TurnOutcome::failed(
                "subagent report continuation has no remaining logical iterations",
            );
        }
        self.boxed_execute_loop(
            turn_scope,
            session,
            agent,
            config,
            turn_id,
            candidates,
            system_prompt,
            loop_iterations,
            temperature,
            max_tokens,
            limits,
            lease,
            prompt_cache,
            execution_metrics,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    fn boxed_execute_loop<'a>(
        &'a self,
        turn_scope: &'a Scope,
        session: &'a Arc<SessionHandle>,
        agent: &'a AgentContextState,
        config: &'a AgentRuntimeConfig,
        turn_id: &'a TurnId,
        candidates: Vec<ModelSpec>,
        system_prompt: Option<String>,
        max_iterations: u32,
        temperature: Option<f32>,
        max_tokens: Option<u32>,
        limits: recovery::EffectiveExecutionLimits,
        lease: &'a Arc<dyn SessionLease>,
        prompt_cache: &'a mut PromptCacheExecution,
        execution_metrics: &'a ExecutionMetrics,
    ) -> std::pin::Pin<Box<dyn Future<Output = TurnOutcome> + Send + 'a>> {
        Box::pin(self.execute_loop(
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
            limits,
            lease,
            prompt_cache,
            execution_metrics,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn boxed_execute_loop_inner<'a>(
        &'a self,
        turn_scope: &'a Scope,
        session: &'a Arc<SessionHandle>,
        agent: &'a AgentContextState,
        config: &'a AgentRuntimeConfig,
        turn_id: &'a TurnId,
        candidates: Vec<ModelSpec>,
        system_prompt: Option<String>,
        max_iterations: u32,
        temperature: Option<f32>,
        max_tokens: Option<u32>,
        limits: recovery::EffectiveExecutionLimits,
        lease: &'a Arc<dyn SessionLease>,
        prompt_cache: &'a mut PromptCacheExecution,
        execution_metrics: &'a ExecutionMetrics,
        queue: &'a Arc<InjectionQueue>,
    ) -> std::pin::Pin<Box<dyn Future<Output = TurnOutcome> + Send + 'a>> {
        Box::pin(self.execute_loop_inner(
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
            limits,
            lease,
            prompt_cache,
            execution_metrics,
            queue,
        ))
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
        limits: recovery::EffectiveExecutionLimits,
        lease: &Arc<dyn SessionLease>,
        prompt_cache: &mut PromptCacheExecution,
        execution_metrics: &ExecutionMetrics,
    ) -> TurnOutcome {
        let (queue, close_guard) = session.open_injections(turn_scope, &agent.agent_id);
        let outcome = self
            .boxed_execute_loop_inner(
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
                limits,
                lease,
                prompt_cache,
                execution_metrics,
                &queue,
            )
            .await;
        queue.close();
        drop(close_guard);
        outcome
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_loop_inner(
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
        limits: recovery::EffectiveExecutionLimits,
        lease: &Arc<dyn SessionLease>,
        prompt_cache: &mut PromptCacheExecution,
        execution_metrics: &ExecutionMetrics,
        queue: &Arc<InjectionQueue>,
    ) -> TurnOutcome {
        let Some(initial_candidate) = candidates.first() else {
            return TurnOutcome::failed("no model candidates are configured");
        };
        if max_iterations == 0 {
            return TurnOutcome::failed("agent execution has no remaining logical iterations");
        }
        // The primary tool identity is the first ordered candidate, independent of hooks,
        // provider resolution, retries, fallbacks, and availability (`PROTO-API-04`).
        turn_scope.set_local(&keys::TOOL_PRIMARY_MODEL, initial_candidate.clone());
        if let Err(error) = session
            .background
            .persistence
            .recover_unresolved_on_admission(
                turn_scope,
                lease,
                &session.session_id,
                &agent.agent_id,
            )
            .await
        {
            return TurnOutcome::failed(error);
        }
        let mailbox = match turn_scope.get_inherited(&keys::AGENT_MAILBOX) {
            Ok(Some(mailbox)) => mailbox,
            Ok(None) => {
                return TurnOutcome::failed(
                    "agent mailbox state is missing from the agent context scope",
                )
            }
            Err(error) => return TurnOutcome::failed(error),
        };
        let parent_execution_id = match crate::tool_presentation::parent_tool_execution_id(turn_scope) {
            Ok(parent_execution_id) => parent_execution_id,
            Err(error) => return TurnOutcome::failed(error),
        };
        let recovery = RecoveryExecution::from_scope(turn_scope);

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
        let mut projection_native_pin: Option<(String, String)> = None;
        let mut committed_native: Vec<CommittedNativeState> = Vec::new();
        let mut next_llm_call_id = Some(0_u64);
        let prompt_bindings = turn_scope
            .service::<crate::volatile::AgentPromptBindings>()
            .unwrap_or_else(|| Arc::new(crate::volatile::AgentPromptBindings::new()));
        let mut prompt_binding_guard = prompt_bindings.inner.lock().await;
        let prompt_state = &mut *prompt_binding_guard;
        let mut lease_tool_handoff_receipts: Vec<rcode_protocol::ToolHandoffReceipt> = Vec::new();
        if let Some(bound) = prompt_state.bound.as_ref() {
            turn_scope.set_local(&keys::TOOL_CACHE_EPOCH, bound.epoch.clone());
            turn_scope.set_local(&keys::TOOL_PROJECTED_NATIVE, bound.projected_native.clone());
        }

        'iterations: for iteration in 1..=max_iterations {
            if turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery.as_ref() {
                    recovery.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(total_usage);
            }
            if let Err(error) = turn_scope.update_local(&keys::TURN_STATE, |state| {
                state.iteration = iteration;
                state.provider = initial_candidate.provider.clone();
                state.model = initial_candidate.model.clone();
            }) {
                return TurnOutcome::failed(error);
            }
            let iteration_scope = turn_scope.fork();

            // Snapshot unread messages; acknowledge each only after its history notice commits.
            // Disabled mailboxes keep queued messages intact without consuming or injecting them.
            let drained = if config.enable_mailbox {
                match recovery.as_ref() {
                    Some(recovery) => match recovery.begin_mailbox_commit().await {
                        Ok(batch) => batch,
                        Err(error) => return TurnOutcome::failed(error),
                    },
                    None => mailbox.unread(),
                }
            } else {
                Vec::new()
            };
            let mailbox_history = if drained.is_empty() {
                Vec::new()
            } else {
                match lease.load_messages(&agent.agent_id).await {
                    Ok(history) => history,
                    Err(error) => return TurnOutcome::failed(error),
                }
            };
            let mut committed_mailbox_ids = HashSet::new();
            for message in drained {
                let message_id = crate::runtime_state::mailbox_message_id(&message);
                let already_committed = match crate::runtime_state::committed_mailbox_message_id(&mailbox_history, &message_id) {
                    Ok(committed) => committed || committed_mailbox_ids.contains(&message_id),
                    Err(error) => return TurnOutcome::failed(error),
                };
                if already_committed {
                    if let Err(error) = acknowledge_mailbox_message(turn_scope, &mailbox, &agent.agent_id, recovery.as_ref(), &message.message_id).await {
                        return TurnOutcome::failed(error);
                    }
                    continue;
                }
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
                notice.extra.insert(rcode_protocol::MAILBOX_MESSAGE_ID_KEY.to_string(), message_id.clone().into());
                crate::child_display::record(
                    turn_scope,
                    ChildDisplayEvent::System(&notice.content),
                );
                if let Err(error) = append_history_message(
                    turn_scope,
                    session,
                    &agent.agent_id,
                    lease,
                    notice,
                    None,
                )
                .await
                {
                    return TurnOutcome::failed(error);
                }
                committed_mailbox_ids.insert(message_id.clone());
                if let Err(error) = acknowledge_mailbox_message(turn_scope, &mailbox, &agent.agent_id, recovery.as_ref(), &message.message_id).await {
                    return TurnOutcome::failed(error);
                }
            }

            // Keep the report-ordered history boundary from the request history read through
            // assistant and ordered batch settlement (or abandonment).
            let history_boundary = session
                .background
                .persistence
                .history_fence()
                .begin_boundary(&agent.agent_id)
                .await;
            // Keep the leased source immutable across hooks and every candidate fallback.
            let authoritative_messages = match lease.load_messages(&agent.agent_id).await {
                Ok(messages) => messages,
                Err(error) => return TurnOutcome::failed(error),
            };
            crate::child_display::seed_history(turn_scope, &authoritative_messages);
            session
                .background
                .seed(&agent.agent_id, &authoritative_messages);
            let native_history = match snapshot_native_history(&authoritative_messages) {
                Ok(continuations) => continuations,
                Err(error) => return TurnOutcome::failed(error),
            };
            let active_history_start = active_tool_history_start(&authoritative_messages);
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
            if let Some(recovery) = recovery.as_ref() {
                let Some(anchor) = recovery.snapshot().await.latest_request_anchor else {
                    return TurnOutcome::failed("agent recovery request anchor is missing");
                };
                let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
                    Ok(artifacts) => artifacts,
                    Err(error) => return TurnOutcome::failed(error),
                };
                let phase = if iteration == 1 {
                    AgentRecoveryPhase::Prepared
                } else {
                    AgentRecoveryPhase::Committed
                };
                if let Err(error) = recovery
                    .prepare_boundary(&authoritative_messages, &anchor, phase, artifacts)
                    .await
                {
                    return TurnOutcome::failed(error);
                }
            }

            let overlay = match ToolOverlay::merge_inherited(&iteration_scope) {
                Ok(overlay) => overlay,
                Err(error) => return TurnOutcome::failed(error),
            };
            let iteration_agent = match turn_scope
                .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)
            {
                Ok(Some(context)) => context,
                Ok(None) => agent.clone(),
                Err(error) => return TurnOutcome::failed(error),
            };
            let (effective_tools, registry_generation) = match turn_scope.service::<ToolRegistry>() {
                Some(registry) => (
                    registry.definitions_effective_scoped(
                        &iteration_scope,
                        iteration_agent.allowed_tools.as_deref(),
                        &overlay,
                    ),
                    registry.generation(),
                ),
                None => (Vec::new(), 0),
            };
            let session_meta = match turn_scope.get_inherited::<SessionMeta>(&keys::SESSION_META) {
                Ok(meta) => meta,
                Err(error) => return TurnOutcome::failed(error),
            };
            let workspace_policy = match turn_scope.get_inherited::<WorkspacePolicy>(&keys::WORKSPACE_POLICY) {
                Ok(policy) => policy,
                Err(error) => return TurnOutcome::failed(error),
            };
            let pinned_config = turn_scope.config();
            let turn_data = crate::volatile::PromptTurnData {
                session_id: session.session_id.clone(),
                turn_id: turn_id.clone(),
                session_meta,
                primary_model: initial_candidate.clone(),
                workspace_policy,
                pinned_config,
                iteration,
            };
            let turn_state = match turn_scope.get_inherited::<TurnState>(&keys::TURN_STATE) {
                Ok(Some(state)) => state,
                Ok(None) => return TurnOutcome::failed("turn state is missing from the turn scope"),
                Err(error) => return TurnOutcome::failed(error),
            };
            let volatile_target = prompt_state
                .bound
                .as_ref()
                .map(|bound| bound.target.spec.clone())
                .unwrap_or_else(|| initial_candidate.clone());
            let volatile_base = match turn_data.compose_turn_volatile(
                turn_scope,
                &iteration_agent,
                &turn_state,
                &volatile_target,
                config,
                &effective_tools,
            ) {
                Ok(sections) => sections,
                Err(error) => return TurnOutcome::failed(error),
            };
            let initial_volatile_ids = crate::prompt::initial_volatile_ids(&volatile_base);
            let mut prompt_payload = BeforeIterationPromptPayload {
                session_id: session.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: turn_id.clone(),
                iteration,
                primary_model: initial_candidate.clone(),
                volatile_sections: volatile_base,
            };
            let prompt_hook_outcome = turn_scope
                .hooks()
                .trigger(
                    &rcode_system_prompt_contract::hooks::BEFORE_ITERATION,
                    turn_scope,
                    &mut prompt_payload,
                )
                .await;
            if turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery.as_ref() {
                    recovery.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(total_usage);
            }
            if let Err(error) = prompt_hook_outcome {
                return TurnOutcome::failed(error);
            }
            let volatile_sections = match turn_data.finalize_turn_volatile(
                turn_scope,
                &iteration_agent,
                &turn_state,
                &volatile_target,
                config,
                &initial_volatile_ids,
                prompt_payload.volatile_sections,
            ) {
                Ok(sections) => sections,
                Err(error) => return TurnOutcome::failed(error),
            };
            let iteration_prompt = crate::volatile::IterationPromptState {
                turn: turn_data,
                volatile_sections,
                effective_tools: effective_tools.clone(),
                registry_generation,
                legacy_prompt: system_prompt.clone(),
            };
            let mut response = None;
            let mut trusted_post_hook = None;
            let mut attempt = None;
            let mut thinking_streamed = false;
            let mut last_candidate_error = None;
            let mut last_candidate_provider = initial_candidate.provider.clone();
            let mut context_recovery_used = false;

            for (candidate_index, candidate) in candidates.iter().enumerate() {
                if let Err(error) = turn_scope.update_local(&keys::TURN_STATE, |state| {
                    state.iteration = iteration;
                    state.provider = candidate.provider.clone();
                    state.model = candidate.model.clone();
                }) {
                    return TurnOutcome::failed(error);
                }

                let turn_state = match turn_scope.get_inherited::<TurnState>(&keys::TURN_STATE) {
                    Ok(Some(state)) => state,
                    Ok(None) => return TurnOutcome::failed("turn state is missing from the turn scope"),
                    Err(error) => return TurnOutcome::failed(error),
                };
                let (pre_hook_epoch, pre_hook_target, reusable_static) =
                    if let Some(bound) = prompt_state.bound.as_ref().cloned() {
                        let reusable = (bound.turn_id == *turn_id)
                            .then_some(bound.static_prefix.clone());
                        (bound.epoch, bound.target.spec, reusable)
                    } else {
                        let epoch = match prompt_state.allocate_epoch(
                            iteration_prompt.registry_generation,
                            &iteration_prompt.effective_tools,
                        ) {
                            Ok(epoch) => epoch,
                            Err(error) => return TurnOutcome::failed(error),
                        };
                        (epoch, candidate.clone(), None)
                    };
                let pre_hook_static = match reusable_static {
                    Some(prefix) => prefix,
                    None => match iteration_prompt.turn.compose_static(
                        turn_scope,
                        &iteration_agent,
                        &turn_state,
                        &pre_hook_target,
                        config,
                        &iteration_prompt.effective_tools,
                        iteration_prompt.legacy_prompt.as_deref(),
                    ) {
                        Ok(prefix) => prefix,
                        Err(error) => return TurnOutcome::failed(error),
                    },
                };
                let mut request = LlmRequest {
                    provider: candidate.provider.clone(),
                    model: candidate.model.clone(),
                    system_prompt: pre_hook_static.clone(),
                    messages: authoritative_messages.clone(),
                    tools: pre_hook_epoch.definitions().to_vec(),
                    native_tool_appends: Vec::new(),
                    temperature,
                    max_tokens,
                    timeout_ms: Some(limits.request_timeout_ms),
                    streaming_timeout_ms: Some(limits.streaming_timeout_ms),
                    max_retries: Some(limits.max_retries),
                    thinking_level: candidate.thinking_level.clone(),
                    extra: serde_json::Map::new(),
                };
                mask_request_message_keys(&mut request);
                if let Err(error) = validate_hook_message_ids(&authoritative_messages, &request.messages) {
                    return TurnOutcome::failed(error);
                }

                let mut request_payload = LlmRequestHookPayload {
                    session_id: session.session_id.clone(),
                    agent_id: agent.agent_id.clone(),
                    turn_id: turn_id.clone(),
                    request,
                    short_circuit_response: None,
                };
                if turn_scope.cancellation().is_cancelled() {
                    if let Some(recovery) = recovery.as_ref() {
                        recovery.note_retryable_interruption().await;
                    }
                    return TurnOutcome::cancelled(total_usage);
                }
                let before_outcome = turn_scope
                    .hooks()
                    .trigger(&hooks::LLM_BEFORE_REQUEST, turn_scope, &mut request_payload)
                    .await;
                if turn_scope.cancellation().is_cancelled() {
                    if let Some(recovery) = recovery.as_ref() {
                        recovery.note_retryable_interruption().await;
                    }
                    return TurnOutcome::cancelled(total_usage);
                }
                if let Err(error) = validate_hook_message_ids(&authoritative_messages, &request_payload.request.messages) {
                    return TurnOutcome::failed(error);
                }
                if request_payload.request.extra.contains_key(ACCEPTED_REPLY_KEY)
                    || request_payload.request.messages.iter().any(|message| message.extra.contains_key(ACCEPTED_REPLY_KEY))
                {
                    return TurnOutcome::failed("request hook supplied reserved accepted reply proof metadata");
                }
                match before_outcome {
                    Err(error) => return TurnOutcome::failed(error),
                    Ok(HookOutcome::ShortCircuit) => {
                        mask_request_message_keys(&mut request_payload.request);
                        request_payload.request.native_tool_appends.clear();
                        let active_native_history = native_history
                            .iter()
                            .any(|entry| entry.index >= active_history_start);
                        let mut new_pin = None;
                        let mut native_error = None;
                        if let Some(pinned) = pinned_provider.as_ref() {
                            if request_payload.request.provider != pinned.logical.provider
                                || request_payload.request.model != pinned.logical.model
                                || request_payload.request.thinking_level != pinned.logical.thinking_level
                                || pinned.provider.id() != pinned.provider_id
                            {
                                native_error = Some(continuation_error(format!(
                                    "final target '{}/{}' does not match the provider pinned for native continuation '{}/{}'",
                                    request_payload.request.provider,
                                    request_payload.request.model,
                                    pinned.provider_id,
                                    pinned.model
                                )));
                            } else if let Err(error) = turn_scope.require_service::<ProviderRegistry>()
                                .and_then(|registry| {
                                    let admission = pinned.admission.as_ref().ok_or_else(|| continuation_error("native provider admission is missing"))?;
                                    let provider = registry.admit_pinned(admission).ok_or_else(|| continuation_error("native provider is no longer available"))?;
                                    if !Arc::ptr_eq(&provider, &pinned.provider) || provider.native_continuation().as_ref() != Some(&pinned.capability) {
                                        return Err(continuation_error("native provider changed before synthetic response"));
                                    }
                                    Ok(())
                                }) {
                                return TurnOutcome::failed(error);
                            } else if active_native_history {
                                let mut physical_request = request_payload.request.clone();
                                physical_request.provider = pinned.provider_id.clone();
                                physical_request.model = pinned.model.clone();
                                match pin_active_native_provider(
                                    &physical_request,
                                    &authoritative_messages,
                                    &native_history,
                                    active_history_start,
                                    Arc::clone(&pinned.provider),
                                ) {
                                    Ok(validated)
                                        if validated.capability == pinned.capability => {}
                                    Ok(_) => {
                                        native_error = Some(continuation_error(
                                            "provider native continuation capability changed for the turn-pinned provider",
                                        ));
                                    }
                                    Err(error) => native_error = Some(error),
                                }
                            }
                        } else if active_native_history {
                            let registry = match turn_scope.require_service::<ProviderRegistry>() {
                                Ok(registry) => registry,
                                Err(error) => return TurnOutcome::failed(error),
                            };
                            let logical = ModelSpec {
                                provider: request_payload.request.provider.clone(),
                                model: request_payload.request.model.clone(),
                                thinking_level: request_payload.request.thinking_level.clone(),
                            };
                            let native_target = native_history.iter().find(|entry| entry.index >= active_history_start)
                                .map(|entry| (entry.continuation.provider.as_str(), entry.continuation.model.as_str()));
                            let segment_epoch = session.segment_epoch_for(&iteration_agent.agent_id, &logical, false).await.unwrap_or(0);
                            let resolved = tokio::select! {
                                biased;
                                _ = turn_scope.cancellation().cancelled() => return TurnOutcome::cancelled(total_usage),
                                result = dispatch::resolve(turn_scope, &registry, session, lease, &logical, &[], native_target, native_target.is_some(), &iteration_agent, segment_epoch) => result,
                            };
                            match resolved {
                                Ok(resolved) => {
                                    let mut physical_request = request_payload.request.clone();
                                    physical_request.provider = resolved.physical_provider.clone();
                                    physical_request.model = resolved.physical_model.clone();
                                    match registry.admit(&resolved.admission).ok_or_else(|| continuation_error("provider ownership changed before native pin"))
                                        .and_then(|provider| pin_active_native_provider(&physical_request, &authoritative_messages, &native_history, active_history_start, provider)) {
                                        Ok(mut pinned) => {
                                            pinned.effective_window = match resolved.routed.as_ref() {
                                                Some((_, selection)) => selection.effective_window,
                                                None => context_route_window(&registry.model_catalog_snapshot(), &logical),
                                            };
                                            pinned.logical = logical;
                                            pinned.admission = Some(Arc::clone(&resolved.admission));
                                            pinned.routed = resolved.routed.clone();
                                            new_pin = Some(pinned);
                                        }
                                        Err(error) => native_error = Some(error),
                                    }
                                }
                                Err(error) => native_error = Some(error),
                            }
                        }
                        if let Some(error) = native_error {
                            last_candidate_error = Some(error.to_string());
                            last_candidate_provider =
                                request_payload.request.provider.clone();
                            if candidate_index + 1 < candidates.len() {
                                tracing::warn!(
                                    provider = %request_payload.request.provider,
                                    model = %request_payload.request.model,
                                    error = %error.diagnostic(),
                                    "synthetic response candidate cannot pin or match active native continuation history"
                                );
                            }
                            continue;
                        }
                        if let Some(pinned) = new_pin {
                            pinned_provider = Some(pinned);
                        }
                        let synthetic_response =
                            request_payload.short_circuit_response.unwrap_or_else(|| LlmResponse {
                                message: DialogMessage::assistant(
                                    String::new(),
                                    Vec::new(),
                                    now_ms(),
                                ),
                                finish_reason: FinishReason::Stop,
                                usage: TokenUsage::default(),
                                request_output_duration_ns: None,
                                extra: serde_json::Map::new(),
                            });
                        if !synthetic_response.message.tool_calls.is_empty()
                            && pinned_provider.as_ref().map_or(false, |pinned| {
                                pinned.capability.dialect
                                    == NativeContinuationDialect::AnthropicMessages
                            })
                        {
                            return TurnOutcome::failed(
                                "Anthropic Messages cannot accept a synthetic tool-call response without native continuation",
                            );
                        }
                        response = Some(synthetic_response);
                        break;
                    }
                    Ok(HookOutcome::Continue) => {}
                }

                let mut request = request_payload.request;
                // Hook-injected reserved keys are never authoritative native state.
                mask_request_message_keys(&mut request);
                // Spec: PROTO-API-05, AGT-API-11: hook-supplied append ledgers are ignored;
                // only the trusted retained cumulative ledger is restored in invoke_llm.
                request.native_tool_appends.clear();
                let prompt_baseline = crate::volatile::PromptBaseline {
                    system_prompt_edited: request.system_prompt != pre_hook_static,
                    tools_edited: request.tools != pre_hook_epoch.definitions(),
                    pre_hook_static,
                    pre_hook_target,
                    pre_hook_epoch,
                };

                if let Some(pinned) = pinned_provider.as_ref() {
                    if request.provider != pinned.logical.provider
                        || request.model != pinned.logical.model
                        || request.thinking_level != pinned.logical.thinking_level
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
                                error = %error.diagnostic(),
                                "candidate does not match the turn-pinned native continuation target"
                            );
                        }
                        continue;
                    }
                }

                if let Err(error) = turn_scope.update_local(&keys::TURN_STATE, |state| {
                    state.iteration = iteration;
                    state.provider = request.provider.clone();
                    state.model = request.model.clone();
                }) {
                    return TurnOutcome::failed(error);
                }
                if let Some(recovery) = recovery.as_ref() {
                    if let Err(error) = recovery.begin_model_dispatch().await {
                        return TurnOutcome::failed(error);
                    }
                }
                let mut model_guard = recovery
                    .as_ref()
                    .map(|recovery| recovery.model_dispatch_guard());
                let context_execution = crate::context::TurnContextExecution::new(
                    iteration_scope.clone(), Arc::clone(lease), agent.agent_id.clone(),
                ).with_trace_handle(Arc::downgrade(session));
                let raced = queue
                    .race_iteration(
                        &iteration_scope,
                        self.invoke_llm(
                            turn_scope,
                            &iteration_scope,
                            &context_execution,
                            session,
                            agent,
                            turn_id,
                            lease,
                            pinned_provider.as_ref(),
                            &request,
                            &authoritative_messages,
                            &native_history,
                            active_history_start,
                            prompt_cache.context(),
                            config,
                            limits,
                            &iteration_prompt,
                            &prompt_baseline,
                            prompt_state,
                            &mut context_recovery_used,
                            &mut projection_native_pin,
                            &mut next_llm_call_id,
                        ),
                    )
                    .await;
                let save_settlement = context_execution.settle_save().await;
                let llm_result = match raced {
                    IterationRace::Completed(result) => {
                        if let Some(guard) = model_guard.as_mut() {
                            guard.disarm();
                        }
                        if let Err(error) = save_settlement {
                            return TurnOutcome::failed(error);
                        }
                        result
                    }
                    IterationRace::Interrupted => {
                        if let Some(guard) = model_guard.as_mut() {
                            guard.disarm();
                        }
                        drop(model_guard.take());
                        if let Err(error) = save_settlement {
                            return TurnOutcome::failed(error);
                        }
                        if let Err(error) = self
                            .settle_interrupted_iteration(
                                turn_scope,
                                &iteration_scope,
                                recovery.as_ref(),
                                false,
                            )
                            .await
                        {
                            return TurnOutcome::failed(error);
                        }
                        drop(history_boundary);
                        match self
                            .claim_after_interruption(
                                turn_scope,
                                &agent.agent_id,
                                lease,
                                queue,
                                recovery.as_ref(),
                                iteration,
                                max_iterations,
                            )
                            .await
                        {
                            Ok(InterruptionContinuation::Continue) => continue 'iterations,
                            Ok(InterruptionContinuation::Exhausted) => {
                                return TurnOutcome {
                                    status: TurnCompletionStatus::MaxIterationsReached,
                                    final_content: last_content.clone(),
                                    error: None,
                                    total_usage,
                                }
                            }
                            Ok(InterruptionContinuation::Cancelled) => {
                                return TurnOutcome::cancelled(total_usage)
                            }
                            Err(error) => return TurnOutcome::failed(error),
                        }
                    }
                    IterationRace::Cancelled => {
                        drop(model_guard.take());
                        if let Err(error) = save_settlement {
                            return TurnOutcome::failed(error);
                        }
                        if let Some(recovery) = recovery.as_ref() {
                            recovery.note_retryable_interruption().await;
                        }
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
                    IterationRace::Closed => {
                        drop(model_guard.take());
                        if let Err(error) = save_settlement {
                            return TurnOutcome::failed(error);
                        }
                        if let Some(recovery) = recovery.as_ref() {
                            if let Err(barrier) = recovery
                                .mark_block_reason(AgentRetryBlockReason::UnsafePhase)
                                .await
                            {
                                return TurnOutcome::failed(barrier);
                            }
                        }
                        self.report_llm_error(
                            turn_scope,
                            session,
                            agent,
                            turn_id,
                            &request.provider,
                            "turn injection target closed".to_string(),
                            false,
                        )
                        .await;
                        return TurnOutcome::failed("turn injection target is closed");
                    }
                };
                match llm_result {
                    Ok(success) => {
                        let LlmSuccess {
                            response: success_response,
                            request,
                            post_hook_request,
                            provider,
                            capability,
                            logical,
                            admission,
                            llm_call_id,
                            thinking_streamed: success_thinking_streamed,
                            request_output_duration_ns,
                            cache_candidate,
                            effective_window,
                            prompt_binding,
                            routed,
                        } = success;
                        trusted_post_hook = Some(post_hook_request);
                        response = Some(success_response);
                        thinking_streamed = success_thinking_streamed;
                        attempt = Some(ProviderAttempt {
                            request,
                            provider,
                            capability,
                            logical,
                            admission,
                            llm_call_id,
                            request_output_duration_ns,
                            cache_candidate,
                            effective_window,
                            prompt_binding,
                            routed,
                        });
                        break;
                    }
                    Err(LlmFailure::PreDispatch(error)) => {
                        if let Some(recovery) = recovery.as_ref() {
                            if let Err(barrier) = recovery.abandon_model_dispatch().await {
                                return TurnOutcome::failed(barrier);
                            }
                        }
                        if turn_scope.cancellation().is_cancelled()
                            || pinned_provider.is_some()
                            || projection_native_pin.is_some()
                            || native_history.iter().any(|entry| entry.index >= active_history_start)
                        {
                            self.report_llm_error(turn_scope, session, agent, turn_id, &request.provider, error.to_string(), false).await;
                            return TurnOutcome::failed(error);
                        }
                        last_candidate_error = Some(error.to_string());
                        last_candidate_provider = request.provider.clone();
                        if candidate_index + 1 < candidates.len() {
                            tracing::warn!(
                                provider = %request.provider,
                                model = %request.model,
                                error = %error.diagnostic(),
                                "candidate request failed pre-dispatch validation; trying the next candidate"
                            );
                        }
                        continue;
                    }
                    Err(LlmFailure::Terminal(error)) => {
                        if let Some(recovery) = recovery.as_ref() {
                            if let Err(barrier) = recovery.abandon_model_dispatch().await {
                                return TurnOutcome::failed(barrier);
                            }
                        }
                        self.report_llm_error(turn_scope, session, agent, turn_id, &request.provider, error.to_string(), false).await;
                        return TurnOutcome::failed(error);
                    }
                    Err(LlmFailure::Unavailable(error)) => {
                        if let Some(recovery) = recovery.as_ref() {
                            if let Err(barrier) = recovery.abandon_model_dispatch().await {
                                return TurnOutcome::failed(barrier);
                            }
                        }
                        if pinned_provider.is_some() || projection_native_pin.is_some() || native_history.iter().any(|entry| entry.index >= active_history_start) {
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
                        if candidate_index + 1 < candidates.len() {
                            tracing::warn!(
                                provider = %request.provider,
                                model = %request.model,
                                error = %error.diagnostic(),
                                "LLM provider became unavailable before dispatch; trying the next candidate"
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
                    Err(LlmFailure::Overflow(error)) => {
                        self.report_llm_error(turn_scope, session, agent, turn_id, &request.provider, error.to_string(), false).await;
                        return TurnOutcome::failed(error);
                    }
                    Err(LlmFailure::Cancelled) => {
                        if let Some(recovery) = recovery.as_ref() {
                            recovery.note_retryable_interruption().await;
                        }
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
                        if !emitted_progress && pinned_provider.is_none()
                            && projection_native_pin.is_none()
                            && !native_history.iter().any(|entry| entry.index >= active_history_start)
                            && candidate_index + 1 < candidates.len() {
                            tracing::warn!(
                                provider = %request.provider,
                                model = %request.model,
                                error = %error.diagnostic(),
                                "LLM candidate failed before emitting stream output; trying the next candidate"
                            );
                            continue;
                        }
                        if let Some(recovery) = recovery.as_ref() {
                            if retryable_model_failure(&error) {
                                recovery.note_retryable_interruption().await;
                            } else if let Err(barrier) = recovery
                                .mark_block_reason(AgentRetryBlockReason::UnsafePhase)
                                .await
                            {
                                return TurnOutcome::failed(barrier);
                            }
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
            if response.message.id.is_some() {
                return TurnOutcome::failed("provider or short-circuit response supplied a reserved message ID");
            }
            if response.extra.contains_key(ACCEPTED_REPLY_KEY)
                || response.message.extra.contains_key(ACCEPTED_REPLY_KEY)
            {
                return TurnOutcome::failed("provider supplied a reserved accepted reply proof");
            }
            let native_response = match capture_native_response(
                &mut response,
                attempt.as_ref(),
            ) {
                Ok(native) => native,
                Err(error) => return TurnOutcome::failed(error),
            };
            let trusted_response_message = response.message.clone();
            let provider_usage = response.usage.measured;
            let trusted_finish_reason = response.finish_reason;
            if !response.message.tool_calls.is_empty()
                && !trusted_display_accepts(trusted_finish_reason, false)
            {
                return TurnOutcome::failed(
                    "provider returned tool calls with an incomplete or failed finish reason",
                );
            }
            let real_response = attempt.is_some();
            let trusted_completion_accepted = real_response
                && trusted_display_accepts(
                    trusted_finish_reason,
                    response.message.tool_calls.is_empty(),
                );
            let observed_response = (trusted_completion_accepted && agent.parent_agent_id.is_none())
                .then(|| response.clone());
            if let Some(attempt) = attempt.as_ref() {
                execution_metrics.observe_provider_with_request_output(
                    provider_usage,
                    attempt.request_output_duration_ns,
                );
            }

            let mut response_payload = LlmResponseHookPayload {
                session_id: session.session_id.clone(),
                agent_id: agent.agent_id.clone(),
                turn_id: turn_id.clone(),
                response,
            };
            if turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery.as_ref() {
                    recovery.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(total_usage);
            }
            let response_hook = turn_scope
                .hooks()
                .trigger(&hooks::LLM_AFTER_RESPONSE, turn_scope, &mut response_payload)
                .await;
            if turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery.as_ref() {
                    recovery.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(total_usage);
            }
            if let Err(error) = response_hook {
                return TurnOutcome::failed(error);
            }
            let mut response = response_payload.response;
            if response.message.id.is_some() {
                return TurnOutcome::failed("response hook supplied a reserved message ID");
            }
            if response.extra.contains_key(ACCEPTED_REPLY_KEY)
                || response.message.extra.contains_key(ACCEPTED_REPLY_KEY)
            {
                return TurnOutcome::failed("response hook supplied a reserved accepted reply proof");
            }
            let native_value = match reattach_native_response(&mut response, native_response) {
                Ok(value) => value,
                Err(error) => return TurnOutcome::failed(error),
            };
            let native_response_present = native_value.is_some();
            if !response.message.tool_calls.is_empty()
                && (attempt.as_ref().map_or(false, |attempt| {
                    attempt.capability.as_ref().map_or(false, |capability| {
                        capability.dialect == NativeContinuationDialect::AnthropicMessages
                    })
                }) || pinned_provider.as_ref().map_or(false, |pinned| {
                    pinned.capability.dialect == NativeContinuationDialect::AnthropicMessages
                }))
                && native_value.is_none()
            {
                return TurnOutcome::failed(
                    "Anthropic Messages tool-call response has no native continuation",
                );
            }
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
            if response.message.role == Role::Assistant
                && (response.message.extra.contains_key(TOOL_RESULT_IS_ERROR_KEY)
                    || response.message.extra.contains_key(TOOL_RESULT_OUTCOME_KEY))
            {
                return TurnOutcome::failed(
                    "assistant response contains reserved tool-result metadata",
                );
            }
            if !response.message.tool_calls.is_empty()
                && (!trusted_display_accepts(trusted_finish_reason, false)
                    || !trusted_display_accepts(response.finish_reason, false))
            {
                return TurnOutcome::failed(
                    "tool-call response has an incomplete or failed finish reason",
                );
            }
            if trusted_completion_accepted {
                if let Some(binding) = attempt.as_ref().map(|attempt| attempt.prompt_binding.clone()) {
                    prompt_state.bind(turn_scope, binding, turn_id);
                }
            }
            if matches!(
                trusted_finish_reason,
                FinishReason::Stop | FinishReason::ToolCalls
            ) {
                let candidate = attempt
                    .as_mut()
                    .and_then(|attempt| attempt.cache_candidate.take())
                    .and_then(|candidate| match candidate {
                        ProviderCacheCandidate::Immediate(candidate) => Some(candidate),
                        ProviderCacheCandidate::Stream(candidate) => candidate.into_approved(),
                    });
                if let Some(candidate) = candidate {
                    prompt_cache.accept(candidate, provider_usage);
                }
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
                    crate::child_display::record(
                        turn_scope,
                        ChildDisplayEvent::Thinking(thinking),
                    );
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

            let mut assistant = crate::runtime_state::assign_dialog_id(response.message);
            // Only this turn's completed thinking may persist; provider-supplied keys never survive.
            assistant.extra.remove(ACCEPTED_REPLY_KEY);
            assistant.extra.remove(THINKING_DISPLAY_KEY);
            assistant.extra.remove(TURN_DISPLAY_ANCHOR_KEY);
            assistant.extra.remove(TOOL_PRESENTATION_KEY);
            assistant.extra.remove(rcode_protocol::VOLATILE_TAIL_KEY);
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
            if trusted_completion_accepted {
                if let (Some(post_hook), Some(attempt)) = (trusted_post_hook.as_ref(), attempt.as_ref()) {
                if let Some(proof) = accepted_reply_proof(
                    &session.session_id,
                    &agent.agent_id,
                    &authoritative_messages,
                    post_hook,
                    &attempt.request,
                    trusted_finish_reason,
                    &trusted_response_message,
                    &assistant,
                ) {
                    if let Err(error) = proof.write_to_message(&mut assistant) {
                        return TurnOutcome::failed(error);
                    }
                }
            }
            }
            let batch = if has_tool_calls {
                let own_epoch = match (
                    prompt_state.bound.as_ref(),
                    turn_scope.get_inherited::<rcode_protocol::ToolCacheEpoch>(&keys::TOOL_CACHE_EPOCH),
                ) {
                    (Some(bound), Ok(Some(installed))) => {
                        bound.epoch.epoch_id() == installed.epoch_id()
                            && bound.epoch.registry_generation() == installed.registry_generation()
                    }
                    (_, Ok(_)) => false,
                    (_, Err(error)) => return TurnOutcome::failed(error),
                };
                if !own_epoch {
                    return TurnOutcome::failed(
                        "cannot execute a tool batch without the agent's own accepted tool cache epoch",
                    );
                }
                let batch_id = format!("{}:batch-{}", turn_id.0, iteration);
                let registry = match turn_scope.service::<SettlementRegistry>() {
                    Some(registry) => registry,
                    None => {
                        return TurnOutcome::failed(
                            "tool batch settlement registry is missing from the execution scope",
                        )
                    }
                };
                let presentations = tool_calls
                    .iter()
                    .enumerate()
                    .map(|(position, call)| {
                        crate::tool_presentation::new_invocation_owner(
                            execution_metrics.execution_record_id(),
                            iteration,
                            position,
                            &session.session_id,
                            &agent.agent_id,
                            turn_id,
                            parent_execution_id.clone(),
                            agent.depth == 0,
                            call,
                        )
                    })
                    .collect::<Vec<_>>();
                let presentation_handles = presentations
                    .iter()
                    .map(|owner| owner.handle())
                    .collect::<Vec<_>>();
                if let Err(error) = crate::tool_presentation::validate_invocation_handles(
                    &session.session_id,
                    &agent.agent_id,
                    turn_id,
                    &tool_calls,
                    &presentation_handles,
                ) {
                    return TurnOutcome::failed(error);
                }
                let history_gate = session
                    .background
                    .persistence
                    .history_gate(&agent.agent_id);
                let history_guard = history_gate.lock_owned().await;
                let batch_scope = iteration_scope.fork();
                // Spec: AGT-API-04, PROTO-API-04: one receipt per batch on the batch child Scope;
                // batch_scope is retained by the lease-owned ToolBatchEntry (independent of the
                // execute_batch future) and passed directly to execute_batch_presented below.
                batch_scope.set_local(
                    &keys::TOOL_HANDOFF_RECEIPT,
                    rcode_protocol::ToolHandoffReceipt::new(),
                );
                if let Ok(Some(receipt)) =
                    batch_scope.get_local(&keys::TOOL_HANDOFF_RECEIPT)
                {
                    // Root-turn execution state owning the shared lease retains this handle
                    // independently of the batch future's frame and lifetime.
                    lease_tool_handoff_receipts.push(receipt);
                }
                let owner = crate::background::owner(
                    self.this(),
                    Arc::clone(session),
                    agent.agent_id.clone(),
                    presentations.clone(),
                );
                if let Err(error) = batch_scope.register_service(owner) {
                    return TurnOutcome::failed(error);
                }
                let batch = match registry.enroll(
                    &batch_scope,
                    &agent.agent_id,
                    batch_id.clone(),
                    tool_calls.clone(),
                    presentations,
                    Arc::clone(lease),
                    assistant.clone(),
                    Some(history_guard),
                ) {
                    Ok(batch) => batch,
                    Err(error) => return TurnOutcome::failed(error),
                };
                for handle in &presentation_handles {
                    session.tool_presentations.register(handle.clone());
                }
                Some((batch_id, batch, presentation_handles, batch_scope))
            } else {
                None
            };
            let mut continuation_injections = None;
            if !has_tool_calls && iteration < max_iterations {
                if turn_scope.cancellation().is_cancelled() {
                    if let Some(recovery) = recovery.as_ref() {
                        recovery.note_retryable_interruption().await;
                    }
                    return TurnOutcome::cancelled(total_usage);
                }
                match queue.claim_or_close(true) {
                    Ok(ClaimOutcome::Closed) => {}
                    Ok(ClaimOutcome::Claimed(entries)) => {
                        if !entries.is_empty() {
                            continuation_injections = Some(entries);
                        }
                    }
                    Err(error) => return TurnOutcome::failed(error),
                }
            }
            if !has_tool_calls && turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery.as_ref() {
                    recovery.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(total_usage);
            }
            let final_reply_display_accepted = real_response
                && trusted_display_accepts(trusted_finish_reason, true)
                && assistant.role == Role::Assistant
                && !assistant.content.is_empty()
                && !has_tool_calls
                && assistant.tool_call_id.is_none();
            if real_response && !has_tool_calls && !final_reply_display_accepted {
                execution_metrics.discard_pending_interval();
            }
            let final_reply_anchor = if final_reply_display_accepted {
                let interval_index = match execution_metrics.next_interval_index() {
                    Ok(index) => index,
                    Err(error) => return TurnOutcome::failed(error),
                };
                match execution_metrics.final_reply_anchor(&session.session_id, interval_index) {
                    Ok(anchor) => {
                        if let Err(error) = set_turn_display_anchor(&mut assistant, &anchor) {
                            return TurnOutcome::failed(error);
                        }
                        Some(anchor)
                    }
                    Err(error) => return TurnOutcome::failed(error),
                }
            } else {
                None
            };
            if let Some((_, batch, _, _)) = batch.as_ref() {
                if let Err(error) = batch.flush_assistant().await {
                    return TurnOutcome::failed(error);
                }
            } else if let Err(error) = append_history_message(
                turn_scope,
                session,
                &agent.agent_id,
                lease,
                assistant.clone(),
                final_reply_anchor.as_ref(),
            )
            .await
            {
                return TurnOutcome::failed(error);
            }
            if trusted_completion_accepted && config.enable_context_trace {
                if let Some(attempt) = attempt.as_ref() {
                    session.dispatch_traces.attach_measurements(
                        &agent.agent_id,
                        &turn_id,
                        attempt.llm_call_id,
                        provider_usage,
                    );
                }
            }
            if agent.parent_agent_id.is_none() {
                if let (Some(manager), Some(attempt), Some(observed)) = (
                    turn_scope.service::<dyn rcode_protocol::ContextManager>(),
                    attempt.as_ref(),
                    observed_response.as_ref(),
                ) {
                    let execution = crate::context::TurnContextExecution::new(
                        turn_scope.clone(), Arc::clone(lease), agent.agent_id.clone(),
                    ).with_trace_handle(Arc::downgrade(session));
                    let target = ModelSpec {
                        provider: attempt.request.provider.clone(),
                        model: attempt.request.model.clone(),
                        thinking_level: attempt.request.thinking_level.clone(),
                    };
                    let after_result = {
                        let callback = manager.after_response(
                            &execution, &target, attempt.effective_window, observed,
                        );
                        tokio::select! {
                            biased;
                            _ = turn_scope.cancellation().cancelled() => None,
                            result = callback => Some(result),
                        }
                    };
                    match after_result {
                        Some(Ok(())) => {}
                        Some(Err(CoreError::Cancelled)) | None => {
                            if let Err(error) = execution.settle_save().await {
                                return TurnOutcome::failed(error);
                            }
                            if let Some(recovery) = recovery.as_ref() {
                                recovery.note_retryable_interruption().await;
                            }
                            return TurnOutcome::cancelled(total_usage);
                        }
                        Some(Err(error)) => return TurnOutcome::failed(error),
                    }
                    let status_result = {
                        let callback = manager.status(&execution);
                        tokio::select! {
                            biased;
                            _ = turn_scope.cancellation().cancelled() => None,
                            result = callback => Some(result),
                        }
                    };
                    let status = match status_result {
                        Some(Ok(status)) => status,
                        Some(Err(CoreError::Cancelled)) | None => {
                            if let Err(error) = execution.settle_save().await {
                                return TurnOutcome::failed(error);
                            }
                            if let Some(recovery) = recovery.as_ref() {
                                recovery.note_retryable_interruption().await;
                            }
                            return TurnOutcome::cancelled(total_usage);
                        }
                        Some(Err(error)) => return TurnOutcome::failed(error),
                    };
                    crate::context::publish_status(turn_scope, &agent.agent_id, status);
                    self.publish_logged(
                        turn_scope,
                        &topics::STATUS_BAR_UPDATED,
                        rcode_protocol::StatusBarUpdatedEvent {
                            session_id: Some(session.session_id.clone()),
                            key: Some("context".to_string()),
                        },
                    ).await;
                }
            }
            if let Some(anchor) = final_reply_anchor.as_ref() {
                let interval_index = match anchor.interval_index {
                    Some(index) => index,
                    None => {
                        return TurnOutcome::failed(
                            "final reply anchor is missing its response interval index",
                        )
                    }
                };
                match execution_metrics.freeze_reply_interval(interval_index) {
                    Ok(interval) if interval.index == interval_index => {}
                    Ok(_) => {
                        return TurnOutcome::failed(
                            "final reply anchor does not match the frozen response interval",
                        )
                    }
                    Err(error) => return TurnOutcome::failed(error),
                }
            }
            crate::child_display::record(
                turn_scope,
                ChildDisplayEvent::Completed(&assistant),
            );
            if let Some(value) = native_value {
                committed_native.push(CommittedNativeState {
                    index: authoritative_messages.len(),
                    value,
                });
            }
            let active_native_history = attempt.as_ref().map_or(false, |attempt| {
                native_history.iter().any(|entry| {
                    entry.index >= active_history_start
                        && authoritative_messages.get(entry.index)
                            .and_then(|message| effective_message_index(message, &attempt.request.messages).ok().flatten())
                            .and_then(|index| attempt.request.messages.get(index))
                            .and_then(|message| message.extra.get(PROVIDER_CONTINUATION_KEY))
                            == Some(&entry.value)
                })
            });
            if active_native_history || native_response_present {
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
                        logical: attempt.logical.clone(),
                        admission: Some(Arc::clone(&attempt.admission)),
                        capability: capability.clone(),
                        effective_window: attempt.effective_window,
                        routed: attempt.routed.clone(),
                    });
                }
            }
            if has_tool_calls {
                if let Some(recovery) = recovery.as_ref() {
                    let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
                        Ok(artifacts) => artifacts,
                        Err(error) => return TurnOutcome::failed(error),
                    };
                    let mut committed_history = authoritative_messages.clone();
                    committed_history.push(assistant.clone());
                    if let Err(error) = recovery
                        .begin_tool_dispatch(&committed_history, artifacts)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                }
            }
            self.publish_logged(
                turn_scope,
                &topics::LLM_RESPONSE_COMPLETED,
                LlmResponseCompletedEvent {
                    session_id: session.session_id.clone(),
                    agent_id: agent.agent_id.clone(),
                    turn_id: turn_id.clone(),
                    llm_call_id: attempt
                        .as_ref()
                        .filter(|_| trusted_completion_accepted)
                        .map(|attempt| attempt.llm_call_id),
                    message: assistant,
                    finish_reason: response.finish_reason,
                    usage: response.usage,
                },
            )
            .await;

            if !has_tool_calls {
                if let Some(entries) = continuation_injections {
                    match self
                        .append_claimed_injections(
                            turn_scope,
                            &agent.agent_id,
                            lease,
                            queue,
                            entries,
                            recovery.as_ref(),
                            true,
                        )
                        .await
                    {
                        Ok(()) => {
                            drop(history_boundary);
                            last_content = Some(content.clone());
                            continue 'iterations;
                        }
                        Err(CoreError::Cancelled) => {
                            if let Some(recovery) = recovery.as_ref() {
                                recovery.note_retryable_interruption().await;
                            }
                            return TurnOutcome::cancelled(total_usage);
                        }
                        Err(error) => return TurnOutcome::failed(error),
                    }
                }
                if turn_scope.cancellation().is_cancelled() {
                    if let Some(recovery) = recovery.as_ref() {
                        recovery.note_retryable_interruption().await;
                    }
                    return TurnOutcome::cancelled(total_usage);
                }
                queue.close();
                if turn_scope.cancellation().is_cancelled() {
                    if let Some(recovery) = recovery.as_ref() {
                        recovery.note_retryable_interruption().await;
                    }
                    return TurnOutcome::cancelled(total_usage);
                }
                if let Some(recovery) = recovery.as_ref() {
                    if let Err(error) = recovery
                        .finalize(turn_scope, TurnCompletionStatus::Completed, false)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                }
                drop(history_boundary);
                return TurnOutcome::completed(content, total_usage);
            }
            last_content = Some(content);

            let (batch_id, batch, presentations, batch_scope) = match batch {
                Some(batch) => batch,
                None => return TurnOutcome::failed("tool batch settlement state is missing"),
            };
            let raced_tools = queue
                .race_iteration(
                    &iteration_scope,
                    self.invoke_tools(
                        &batch_scope,
                        batch_id,
                        &agent.agent_id,
                        &batch,
                        &tool_calls,
                        presentations,
                        limits.tool_batch_timeout_ms,
                    ),
                )
                .await;
            // AGT-API-04, AGT-ACC-29: a `tool_batch_timeout_ms` expiry after dispatch settles
            // under the same lease (harvesting observed receipt outcomes, unknown only for
            // unobserved calls), then retains the existing batch continuation strategy.
            let raced_tools = match raced_tools {
                IterationRace::Completed(Err(ToolFailure::Timeout)) => {
                    if let Err(error) = self
                        .settle_interrupted_iteration(
                            turn_scope,
                            &iteration_scope,
                            recovery.as_ref(),
                            true,
                        )
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                    drop(history_boundary);
                    match self
                        .claim_after_interruption(
                            turn_scope,
                            &agent.agent_id,
                            lease,
                            queue,
                            recovery.as_ref(),
                            iteration,
                            max_iterations,
                        )
                        .await
                    {
                        Ok(InterruptionContinuation::Continue) => continue 'iterations,
                        Ok(InterruptionContinuation::Exhausted) => {
                            return TurnOutcome {
                                status: TurnCompletionStatus::MaxIterationsReached,
                                final_content: last_content.clone(),
                                error: None,
                                total_usage,
                            }
                        }
                        Ok(InterruptionContinuation::Cancelled) => {
                            return TurnOutcome::cancelled(total_usage)
                        }
                        Err(error) => return TurnOutcome::failed(error),
                    }
                }
                other => other,
            };
            let tool_results = match raced_tools {
                IterationRace::Completed(result) => result,
                IterationRace::Interrupted => {
                    if let Err(error) = self
                        .settle_interrupted_iteration(
                            turn_scope,
                            &iteration_scope,
                            recovery.as_ref(),
                            true,
                        )
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                    drop(history_boundary);
                    match self
                        .claim_after_interruption(
                            turn_scope,
                            &agent.agent_id,
                            lease,
                            queue,
                            recovery.as_ref(),
                            iteration,
                            max_iterations,
                        )
                        .await
                    {
                        Ok(InterruptionContinuation::Continue) => continue 'iterations,
                        Ok(InterruptionContinuation::Exhausted) => {
                            return TurnOutcome {
                                status: TurnCompletionStatus::MaxIterationsReached,
                                final_content: last_content.clone(),
                                error: None,
                                total_usage,
                            }
                        }
                        Ok(InterruptionContinuation::Cancelled) => {
                            return TurnOutcome::cancelled(total_usage)
                        }
                        Err(error) => return TurnOutcome::failed(error),
                    }
                }
                IterationRace::Cancelled => {
                    // AGT-ACC-29: explicit cancellation still settles an already-dispatched
                    // batch under the owning lease before returning Cancelled; settlement
                    // errors are retained without replacing the authoritative cancellation.
                    let mut outcome = TurnOutcome::cancelled(total_usage);
                    if let Err(error) = self
                        .settle_interrupted_scope(turn_scope, &iteration_scope)
                        .await
                    {
                        apply_settlement_failure(
                            &mut outcome.status,
                            &mut outcome.final_content,
                            &mut outcome.error,
                            error,
                        );
                    }
                    if let Some(recovery) = recovery.as_ref() {
                        if let Err(error) = recovery
                            .mark_block_reason(AgentRetryBlockReason::UnknownOutcome)
                            .await
                        {
                            apply_recovery_failure(
                                &mut outcome.status,
                                &mut outcome.final_content,
                                &mut outcome.error,
                                error,
                            );
                        }
                    }
                    return outcome;
                }
                IterationRace::Closed => {
                    if let Err(error) = self
                        .settle_interrupted_scope(turn_scope, &iteration_scope)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                    if let Some(recovery) = recovery.as_ref() {
                        if let Err(error) = recovery
                            .mark_block_reason(AgentRetryBlockReason::UnknownOutcome)
                            .await
                        {
                            return TurnOutcome::failed(error);
                        }
                    }
                    return TurnOutcome::failed("turn injection target is closed");
                }
            };
            if let Some(settlement) = turn_scope.service::<SettlementRegistry>() {
                settlement
                    .settle_abandoned_diagnostics(&self.root)
                    .await;
            }
            let tool_results = match tool_results {
                Ok(results) => (results, true),
                Err(ToolFailure::Cancelled) => {
                    if let Err(error) = self
                        .settle_interrupted_scope(turn_scope, &iteration_scope)
                        .await
                    {
                        return TurnOutcome::failed(error);
                    }
                    if let Some(recovery) = recovery.as_ref() {
                        if let Err(error) = recovery
                            .mark_block_reason(AgentRetryBlockReason::UnknownOutcome)
                            .await
                        {
                            return TurnOutcome::failed(error);
                        }
                    }
                    return TurnOutcome::cancelled(total_usage);
                }
                Err(ToolFailure::Timeout) => {
                    unreachable!("tool batch timeout is converted before dispatch result handling")
                }
                Err(ToolFailure::Error(error)) => {
                    if let Some(recovery) = recovery.as_ref() {
                        if let Err(barrier) = recovery
                            .mark_block_reason(AgentRetryBlockReason::UnknownOutcome)
                            .await
                        {
                            return TurnOutcome::failed(barrier);
                        }
                    }
                    (error_results(&tool_calls, &error), false)
                }
            };
            let (results, record_metrics) = tool_results;
            if let Err(error) = validate_tool_results(&tool_calls, &results) {
                batch.discard_malformed_results().await;
                return TurnOutcome::failed(error);
            }
            if let Err(error) =
                batch.record_results(&results, lease, execution_metrics, record_metrics)
            {
                return TurnOutcome::failed(error);
            }
            if let Err(error) = batch.flush_results().await {
                return TurnOutcome::failed(error);
            }
            if let Some(recovery) = recovery.as_ref() {
                let history = match lease.load_messages(&agent.agent_id).await {
                    Ok(history) => history,
                    Err(error) => return TurnOutcome::failed(error),
                };
                let artifacts = match recovery::capture_shared_artifacts(turn_scope) {
                    Ok(artifacts) => artifacts,
                    Err(error) => return TurnOutcome::failed(error),
                };
                let block_reason = results
                    .iter()
                    .any(|result| result.is_error)
                    .then_some(AgentRetryBlockReason::UnknownOutcome);
                if let Err(error) = recovery
                    .commit_tool_boundary(&history, block_reason, artifacts)
                    .await
                {
                    return TurnOutcome::failed(error);
                }
            }
            if turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery.as_ref() {
                    recovery.note_retryable_interruption().await;
                }
                return TurnOutcome::cancelled(total_usage);
            }
            drop(history_boundary);
            if iteration < max_iterations {
                match queue.claim_or_close(false) {
                    Ok(ClaimOutcome::Claimed(entries)) => {
                        if !entries.is_empty() {
                            match self
                                .append_claimed_injections(
                                    turn_scope,
                                    &agent.agent_id,
                                    lease,
                                    queue,
                                    entries,
                                    recovery.as_ref(),
                                    false,
                                )
                                .await
                            {
                                Ok(()) => {}
                                Err(CoreError::Cancelled) => {
                                    if let Some(recovery) = recovery.as_ref() {
                                        recovery.note_retryable_interruption().await;
                                    }
                                    return TurnOutcome::cancelled(total_usage);
                                }
                                Err(error) => return TurnOutcome::failed(error),
                            }
                        }
                    }
                    Ok(ClaimOutcome::Closed) => {
                        return TurnOutcome::failed("turn injection target is closed")
                    }
                    Err(error) => return TurnOutcome::failed(error),
                }
            } else {
                // Exhaustion: do not claim work that cannot continue.
                queue.close();
                if turn_scope.cancellation().is_cancelled() {
                    if let Some(recovery) = recovery.as_ref() {
                        recovery.note_retryable_interruption().await;
                    }
                    return TurnOutcome::cancelled(total_usage);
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

    async fn settle_interrupted_iteration(
        &self,
        turn_scope: &Scope,
        iteration_scope: &Scope,
        recovery: Option<&RecoveryExecution>,
        tool_uncertain: bool,
    ) -> CoreResult<()> {
        let settlement = turn_scope.require_service::<SettlementRegistry>()?;
        if let Err(error) = settlement
            .settle_scope_tree(iteration_scope, &self.root)
            .await
        {
            if let Some(recovery) = recovery {
                if let Err(barrier) = recovery
                    .mark_block_reason(AgentRetryBlockReason::UnknownOutcome)
                    .await
                {
                    tracing::error!(
                        barrier = %barrier.diagnostic(),
                        "failed to persist interrupted tool-batch uncertainty"
                    );
                }
            }
            return Err(error);
        }
        if let Some(recovery) = recovery {
            if let Err(error) = recovery
                .complete_interrupted_iteration(tool_uncertain)
                .await
            {
                if let Err(barrier) = recovery
                    .mark_block_reason(AgentRetryBlockReason::UnsafePhase)
                    .await
                {
                    tracing::error!(
                        barrier = %barrier.diagnostic(),
                        "failed to persist failed interruption debit uncertainty"
                    );
                }
                return Err(error);
            }
        }
        Ok(())
    }

    /// Settles retained batch writes under the owning lease without debiting or rewriting
    /// recovery iteration state (`AGT-API-04`, `AGT-ACC-29` cancellation/drop paths).
    async fn settle_interrupted_scope(
        &self,
        turn_scope: &Scope,
        iteration_scope: &Scope,
    ) -> CoreResult<()> {
        let settlement = turn_scope.require_service::<SettlementRegistry>()?;
        settlement.settle_scope_tree(iteration_scope, &self.root).await
    }

    async fn claim_after_interruption(
        &self,
        turn_scope: &Scope,
        agent_id: &AgentId,
        lease: &Arc<dyn SessionLease>,
        queue: &Arc<InjectionQueue>,
        recovery: Option<&RecoveryExecution>,
        iteration: u32,
        max_iterations: u32,
    ) -> CoreResult<InterruptionContinuation> {
        if turn_scope.cancellation().is_cancelled() {
            if let Some(recovery) = recovery {
                recovery.note_retryable_interruption().await;
            }
            return Ok(InterruptionContinuation::Cancelled);
        }
        let budget_available = if iteration < max_iterations {
            match recovery {
                Some(recovery) => recovery.snapshot().await.retry.remaining_iterations > 0,
                None => true,
            }
        } else {
            false
        };
        if turn_scope.cancellation().is_cancelled() {
            if let Some(recovery) = recovery {
                recovery.note_retryable_interruption().await;
            }
            return Ok(InterruptionContinuation::Cancelled);
        }
        if !budget_available {
            queue.close();
            if turn_scope.cancellation().is_cancelled() {
                if let Some(recovery) = recovery {
                    recovery.note_retryable_interruption().await;
                }
                return Ok(InterruptionContinuation::Cancelled);
            }
            return Ok(InterruptionContinuation::Exhausted);
        }
        match queue.claim_or_close(false)? {
            ClaimOutcome::Closed => Err(CoreError::External {
                extension: "rcode-agent-runtime".to_string(),
                message: "turn injection target is closed".to_string(),
            }),
            ClaimOutcome::Claimed(entries) => {
                if !entries.is_empty() {
                    match self
                        .append_claimed_injections(
                            turn_scope,
                            agent_id,
                            lease,
                            queue,
                            entries,
                            recovery,
                            false,
                        )
                        .await
                    {
                        Ok(()) => {}
                        Err(CoreError::Cancelled) => {
                            if let Some(recovery) = recovery {
                                recovery.note_retryable_interruption().await;
                            }
                            return Ok(InterruptionContinuation::Cancelled);
                        }
                        Err(error) => return Err(error),
                    }
                }
                Ok(InterruptionContinuation::Continue)
            }
        }
    }

    async fn append_claimed_injections(
        &self,
        turn_scope: &Scope,
        agent_id: &AgentId,
        lease: &Arc<dyn SessionLease>,
        queue: &Arc<InjectionQueue>,
        entries: Vec<rcode_protocol::PendingInjection>,
        recovery: Option<&RecoveryExecution>,
        debit_iteration: bool,
    ) -> CoreResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if turn_scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let registry = turn_scope.require_service::<SettlementRegistry>()?;
        let messages = entries
            .iter()
            .map(|entry| recovery::injection_dialog_message(entry, now_ms()))
            .collect::<Vec<_>>();
        if let Some(recovery) = recovery {
            recovery.begin_injection_commit(&messages).await?;
        }
        for (entry, message) in entries.into_iter().zip(messages) {
            if turn_scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let guard = queue.begin_append(&entry.id)?;
            registry
                .append_injection(turn_scope, agent_id, lease, message, guard)
                .await?;
        }
        if let Some(recovery) = recovery {
            let history = lease.load_messages(agent_id).await?;
            recovery
                .commit_injection_boundary(&history, debit_iteration)
                .await?;
        }
        Ok(())
    }



    fn ensure_provider_available(&self, turn_scope: &Scope, provider_id: &str) -> CoreResult<()> {
        let registry = turn_scope
            .service::<ProviderRegistry>()
            .ok_or(CoreError::ServiceMissing("rcode_protocol::ProviderRegistry"))?;
        if registry.get(provider_id).is_some() {
            Ok(())
        } else {
            Err(CoreError::External {
                extension: "rcode-agent-runtime".to_string(),
                message: format!("LLM provider '{provider_id}' is not registered"),
            })
        }
    }

    fn ensure_provider_dispatch(
        &self,
        turn_scope: &Scope,
        provider: &Arc<dyn LlmProvider>,
        capability: Option<&NativeContinuationCapability>,
        admission: &ProviderAdmission,
        pinned: bool,
    ) -> Result<(), LlmFailure> {
        let registry = turn_scope.require_service::<ProviderRegistry>().map_err(LlmFailure::Unavailable)?;
        let admitted = if pinned { registry.admit_pinned(admission) } else { registry.admit(admission) };
        if !admitted.as_ref().is_some_and(|current| Arc::ptr_eq(current, provider)) {
            return Err(LlmFailure::Unavailable(continuation_error("provider ownership changed before dispatch")));
        }
        if provider.native_continuation().as_ref() != capability {
            return Err(LlmFailure::PreDispatch(continuation_error(
                "provider native-continuation capability changed before dispatch",
            )));
        }
        Ok(())
    }

    fn llm_call_id_exhausted() -> CoreError {
        CoreError::LimitExceeded {
            resource: "llm_call_id".to_string(),
            limit: usize::MAX,
        }
    }

    fn ensure_llm_call_id_available(next_llm_call_id: &Option<u64>) -> CoreResult<()> {
        if next_llm_call_id.is_some() {
            Ok(())
        } else {
            Err(Self::llm_call_id_exhausted())
        }
    }

    fn allocate_llm_call_id(next_llm_call_id: &mut Option<u64>) -> CoreResult<u64> {
        match *next_llm_call_id {
            Some(id) => {
                *next_llm_call_id = id.checked_add(1);
                Ok(id)
            }
            None => Err(Self::llm_call_id_exhausted()),
        }
    }

    async fn publish_llm_request_sent(
        &self,
        turn_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        turn_id: &TurnId,
        request: &LlmRequest,
    ) {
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
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_llm(
        &self,
        turn_scope: &Scope,
        dispatch_scope: &Scope,
        execution: &crate::context::TurnContextExecution,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        turn_id: &TurnId,
        lease: &Arc<dyn SessionLease>,
        pinned_provider: Option<&PinnedNativeProvider>,
        request: &LlmRequest,
        authoritative_messages: &[DialogMessage],
        native_history: &[NativeHistoryEntry],
        active_history_start: usize,
        cache_context: &PromptCacheContext,
        config: &AgentRuntimeConfig,
        limits: recovery::EffectiveExecutionLimits,
        iteration_prompt: &crate::volatile::IterationPromptState,
        prompt_baseline: &crate::volatile::PromptBaseline,
        prompt_state: &mut crate::volatile::PromptBindingState,
        context_recovery_used: &mut bool,
        projection_native_pin: &mut Option<(String, String)>,
        next_llm_call_id: &mut Option<u64>,
    ) -> Result<LlmSuccess, LlmFailure> {
        let timeout_ms = limits.request_timeout_ms;
        let mut attempt = 0u32;
        let mut cas_retries = 0u8;
        let mut native_replay_pin: Option<(String, String)> = projection_native_pin.clone();
        let mut emitted_progress = false;
        let mut excluded = Vec::new();
        let mut last_failure = None;
        let mut resumed_provider: Option<ResumedNativeDispatch> = None;
        let mut prompt_static_cache = std::collections::BTreeMap::new();
        let mut prompt_epoch_cache = std::collections::BTreeMap::new();
        let mut cold_boundary = false;
        let mut cold_ledger_reset = false;
        let registry = turn_scope.require_service::<ProviderRegistry>().map_err(LlmFailure::Unavailable)?;
        let logical = ModelSpec {
            provider: request.provider.clone(),
            model: request.model.clone(),
            thinking_level: request.thinking_level.clone(),
        };
        let direct_window = context_route_window(&registry.model_catalog_snapshot(), &logical);
        let manager = turn_scope.service::<dyn rcode_protocol::ContextManager>();
        let mut recovered_projection = None;
        let mut pending_epoch_tools: Option<Vec<rcode_protocol::ToolDefinition>> = None;
        let mut segment_guard: Option<Arc<dyn RouteLoadGuard>> = None;
        loop {
            if dispatch_scope.cancellation().is_cancelled() {
                return Err(LlmFailure::Cancelled);
            }
            let mut provisional: Option<dispatch::ProvisionalRoute> = None;
            let mut segment_epoch = 0u64;
            let resumed = resumed_provider.is_some();
            let (mut provider, mut capability, mut admission, mut routed, mut attempt_request) = if let Some(pinned) = pinned_provider {
                let admission = pinned.admission.as_ref().ok_or_else(|| LlmFailure::Unavailable(continuation_error("native provider admission is missing")))?;
                let mut physical = request.clone();
                physical.provider = pinned.provider_id.clone();
                physical.model = pinned.model.clone();
                (Arc::clone(&pinned.provider), Some(pinned.capability.clone()), Arc::clone(admission), pinned.routed.clone(), physical)
            } else if let Some(pinned) = resumed_provider.as_ref() {
                let mut physical = request.clone();
                physical.provider = pinned.physical_provider.clone();
                physical.model = pinned.physical_model.clone();
                (Arc::clone(&pinned.provider), pinned.capability.clone(), Arc::clone(&pinned.admission), pinned.routed.clone(), physical)
            } else {
                let native_target = native_history.iter().find(|entry| entry.index >= active_history_start)
                    .map(|entry| (entry.continuation.provider.as_str(), entry.continuation.model.as_str()));
                let pin_target = native_target.or_else(|| native_replay_pin.as_ref().map(|(p, m)| (p.as_str(), m.as_str())));
                segment_epoch = match session.segment_epoch_for(&agent.agent_id, &logical, pin_target.is_none()).await {
                    Ok(epoch) => epoch,
                    Err(CoreError::Cancelled) => return Err(LlmFailure::Cancelled),
                    Err(error) => return Err(LlmFailure::Unavailable(error)),
                };
                let candidate = match dispatch::resolve(
                    dispatch_scope, &registry, session, lease, &logical, &excluded,
                    pin_target, pin_target.is_some(), agent, segment_epoch,
                ).await {
                    Ok(resolved) => resolved,
                    Err(CoreError::Cancelled) => return Err(LlmFailure::Cancelled),
                    Err(error) => return Err(last_failure.unwrap_or(LlmFailure::Unavailable(error))),
                };
                let provider = registry.admit(&candidate.admission).ok_or_else(|| LlmFailure::Unavailable(continuation_error("provider ownership changed during resolution")))?;
                let capability = provider.native_continuation();
                let mut physical = request.clone();
                physical.provider = candidate.physical_provider.clone();
                physical.model = candidate.physical_model.clone();
                physical.thinking_level = candidate.thinking_level.clone();
                let admission = Arc::clone(&candidate.admission);
                let routed = candidate.routed.clone();
                provisional = Some(candidate);
                (provider, capability, admission, routed, physical)
            };
            let mut effective_window = if let Some(pinned) = pinned_provider {
                pinned.effective_window
            } else if let Some((_, selection)) = routed.as_ref() {
                selection.effective_window
            } else {
                direct_window
            };
            let prompt_turn_state = match turn_scope.get_inherited::<TurnState>(&keys::TURN_STATE) {
                Ok(Some(state)) => state,
                Ok(None) => {
                    return Err(LlmFailure::PreDispatch(CoreError::Config(
                        "turn state is missing from the turn scope".to_string(),
                    )))
                }
                Err(error) => return Err(LlmFailure::PreDispatch(error)),
            };
            let final_spec = ModelSpec {
                provider: attempt_request.provider.clone(),
                model: attempt_request.model.clone(),
                thinking_level: attempt_request.thinking_level.clone(),
            };
            let mut final_target = crate::volatile::ResolvedTarget::physical(
                final_spec,
                capability.as_ref(),
            );
            let mut prompt_binding = match crate::volatile::resolve_final_prompt_binding(
                iteration_prompt,
                config,
                turn_scope,
                agent,
                &prompt_turn_state,
                prompt_baseline,
                prompt_state,
                &final_target,
                cold_boundary,
                pending_epoch_tools
                    .as_deref()
                    .unwrap_or(iteration_prompt.effective_tools.as_slice()),
                &mut prompt_static_cache,
                &mut prompt_epoch_cache,
            ) {
                Ok(binding) => binding,
                Err(error) => return Err(LlmFailure::PreDispatch(error)),
            };
            if !prompt_baseline.system_prompt_edited {
                attempt_request.system_prompt = prompt_binding.static_prefix.clone();
            }
            if !prompt_baseline.tools_edited {
                attempt_request.tools = prompt_binding.epoch.definitions().to_vec();
            }
            // Spec: PROTO-API-05: restore trusted retained ledger before context replay and
            // native envelope hash verification; hook-supplied ledgers were already cleared.
            attempt_request.native_tool_appends =
                prompt_state.prior_native_ledger(&final_target).0;
            let reused_bound_epoch =
                !cold_boundary && prompt_state.is_reused_bound_epoch(&prompt_binding);
            let pre_manager_tools = attempt_request.tools.clone();
            let probe_effective_tools = manager.is_some()
                && recovered_projection.is_none()
                && reused_bound_epoch
                && !prompt_state.has_seen_native()
                && !prompt_baseline.tools_edited
                && iteration_prompt.effective_tools != attempt_request.tools;
            if probe_effective_tools {
                attempt_request.tools = iteration_prompt.effective_tools.clone();
            }
            let mut overflow_request = attempt_request.clone();
            let mut target = ModelSpec {
                provider: attempt_request.provider.clone(),
                model: attempt_request.model.clone(),
                thinking_level: attempt_request.thinking_level.clone(),
            };
            let mut attempt_execution = execution.with_native_attempt(
                target.clone(), Arc::clone(&provider), Arc::clone(&admission),
            );
            let replay_authoritative = Arc::new(authoritative_messages.to_vec());
            let replay_continuations = Arc::new(native_history.iter().map(|entry| NativeHistoryEntry {
                index: entry.index, value: entry.value.clone(), continuation: entry.continuation.clone(),
            }).collect::<Vec<_>>());
            let replay_provider = Arc::clone(&provider);
            let replay_capability = capability.clone();
            let replay_target = target.clone();
            let validator_authoritative = Arc::clone(&replay_authoritative);
            let validator_continuations = Arc::clone(&replay_continuations);
            let validator_provider = Arc::clone(&replay_provider);
            let validator_capability = replay_capability.clone();
            let validator_target = replay_target.clone();
            attempt_execution.with_replay_callbacks(
                Arc::new(move |request: &LlmRequest, projection: &rcode_protocol::ContextProjection| {
                    let mut projected = request.clone();
                    projected.messages = projection.messages.clone();
                    validate_replay_request(
                        &mut projected, &validator_target, &validator_authoritative,
                        &validator_continuations, &validator_provider, validator_capability.as_ref(),
                        active_history_start, Some(projection.native.clone()),
                    )?;
                    Ok(())
                }),
                Arc::new(move |scope: &Scope, request: &LlmRequest, target: &ModelSpec| {
                    let mut prepared = request.clone();
                    let native = validate_replay_request(
                        &mut prepared, target, &replay_authoritative, &replay_continuations,
                        &replay_provider, replay_capability.as_ref(), active_history_start, None,
                    )?;
                    mask_request_message_keys(&mut prepared);
                    if let Some(native) = native.as_ref() {
                        attach_compaction(
                            &mut prepared, native, replay_provider.as_ref(), replay_capability.as_ref(),
                        )?;
                    }
                    attach_native_history(
                        &mut prepared, &replay_authoritative, &replay_continuations,
                        active_history_start, replay_provider.as_ref(), replay_capability.as_ref(),
                    )?;
                    let child = scope.fork();
                    if let Some(native) = native {
                        child.register_service(Arc::new(rcode_protocol::NativeCompactionBinding(native)))?;
                    }
                    Ok((child, prepared))
                }),
            );
            let recovering = recovered_projection.is_some();
            let recovered_now = recovering;
            let mut non_native_rebuild = false;
            let mut native_binding = None;
            if let Some(manager) = manager.as_ref() {
                let projection = if let Some(projection) = recovered_projection.take() {
                    projection
                } else {
                    execution.clear_pending_decisions();
                    let result = {
                        let callback = manager.before_dispatch(
                            &attempt_execution, &attempt_request, &target, effective_window,
                        );
                        tokio::select! {
                            biased;
                            _ = dispatch_scope.cancellation().cancelled() => None,
                            result = callback => Some(result),
                        }
                    };
                    match result {
                        Some(Ok(projection)) => projection,
                        Some(Err(CoreError::Cancelled)) | None => {
                            if let Err(error) = attempt_execution.settle_save().await {
                                return Err(LlmFailure::Terminal(error));
                            }
                            return Err(LlmFailure::Cancelled);
                        }
                        Some(Err(error)) => return Err(LlmFailure::Terminal(error)),
                    }
                };
                let transition = prompt_state
                    .projection_transition(&projection)
                    .map_err(LlmFailure::Terminal)?;
                let mut declined_projection = false;
                if transition && reused_bound_epoch && !cold_boundary {
                    let prior_ledger_before_transition =
                        prompt_state.prior_native_ledger(&final_target);
                    let reset_safe = projection_ledger_reset_safe(
                        &projection,
                        &attempt_request,
                        authoritative_messages,
                        native_history,
                        &prior_ledger_before_transition.0,
                        provider.as_ref(),
                        capability.as_ref(),
                    );
                    if reset_safe {
                        cold_boundary = true;
                        cold_ledger_reset = true;
                        prompt_epoch_cache.clear();
                        let epoch_tools = if projection.native.is_some()
                            && !prompt_baseline.tools_edited
                        {
                            attempt_request.tools.clone()
                        } else {
                            iteration_prompt.effective_tools.clone()
                        };
                        pending_epoch_tools = if projection.native.is_some() {
                            Some(epoch_tools.clone())
                        } else {
                            None
                        };
                        prompt_binding = match crate::volatile::resolve_final_prompt_binding(
                            iteration_prompt,
                            config,
                            turn_scope,
                            agent,
                            &prompt_turn_state,
                            prompt_baseline,
                            prompt_state,
                            &final_target,
                            cold_boundary,
                            &epoch_tools,
                            &mut prompt_static_cache,
                            &mut prompt_epoch_cache,
                        ) {
                            Ok(binding) => binding,
                            Err(error) => return Err(LlmFailure::PreDispatch(error)),
                        };
                        if !prompt_baseline.system_prompt_edited {
                            attempt_request.system_prompt = prompt_binding.static_prefix.clone();
                            overflow_request.system_prompt = attempt_request.system_prompt.clone();
                        }
                        if !prompt_baseline.tools_edited {
                            attempt_request.tools = prompt_binding.epoch.definitions().to_vec();
                            overflow_request.tools = attempt_request.tools.clone();
                        }
                        attempt_request.native_tool_appends.clear();
                        overflow_request.native_tool_appends.clear();
                    } else {
                        // Decline the incompatible projection without advancing its witness:
                        // retain the previous valid request/ledger and keep the ordinary candidate.
                        declined_projection = true;
                    }
                }
                if declined_projection {
                    if probe_effective_tools && !cold_boundary {
                        attempt_request.tools = pre_manager_tools.clone();
                        overflow_request.tools = pre_manager_tools;
                    }
                } else {
                    prompt_state
                        .observe_projection(&projection)
                        .map_err(LlmFailure::Terminal)?;
                    if probe_effective_tools && !cold_boundary {
                        attempt_request.tools = pre_manager_tools.clone();
                        overflow_request.tools = pre_manager_tools;
                    }
                    if cold_ledger_reset {
                        attempt_request.native_tool_appends.clear();
                        overflow_request.native_tool_appends.clear();
                    }
                    if projection.native.is_none() {
                        if let Err(error) = attempt_execution.validate_projection(&overflow_request, &projection).await {
                            if matches!(error, CoreError::Cancelled) {
                                if let Err(settle_error) = attempt_execution.settle_save().await {
                                    return Err(LlmFailure::Terminal(settle_error));
                                }
                                return Err(LlmFailure::Cancelled);
                            }
                            return Err(LlmFailure::Terminal(error));
                        }
                    }
                    if projection.native.is_none() && transition {
                        non_native_rebuild = true;
                    }
                    let rcode_protocol::ContextProjection { messages, native } = projection;
                    attempt_request.messages = messages;
                    mask_request_message_keys(&mut attempt_request);
                    native_binding = native;
                }
            }
            macro_rules! apply_candidate {
                ($candidate:expr) => {{
                    let candidate: dispatch::ProvisionalRoute = $candidate;
                    provider = registry.admit(&candidate.admission)
                        .ok_or_else(|| LlmFailure::Unavailable(continuation_error("provider ownership changed after route cutover")))?;
                    capability = provider.native_continuation();
                    admission = Arc::clone(&candidate.admission);
                    routed = candidate.routed.clone();
                    attempt_request.provider = candidate.physical_provider.clone();
                    attempt_request.model = candidate.physical_model.clone();
                    attempt_request.thinking_level = candidate.thinking_level.clone();
                    overflow_request.provider = candidate.physical_provider.clone();
                    overflow_request.model = candidate.physical_model.clone();
                    effective_window = routed.as_ref().map_or(direct_window, |(_, selection)| selection.effective_window);
                    target = ModelSpec {
                        provider: attempt_request.provider.clone(),
                        model: attempt_request.model.clone(),
                        thinking_level: attempt_request.thinking_level.clone(),
                    };
                    final_target = crate::volatile::ResolvedTarget::physical(target.clone(), capability.as_ref());
                    prompt_binding = crate::volatile::resolve_final_prompt_binding(
                        iteration_prompt, config, turn_scope, agent, &prompt_turn_state, prompt_baseline,
                        prompt_state, &final_target, true, iteration_prompt.effective_tools.as_slice(),
                        &mut prompt_static_cache, &mut prompt_epoch_cache,
                    ).map_err(LlmFailure::PreDispatch)?;
                    if !prompt_baseline.system_prompt_edited {
                        attempt_request.system_prompt = prompt_binding.static_prefix.clone();
                        overflow_request.system_prompt = prompt_binding.static_prefix.clone();
                    }
                    if !prompt_baseline.tools_edited {
                        attempt_request.tools = prompt_binding.epoch.definitions().to_vec();
                        overflow_request.tools = attempt_request.tools.clone();
                    }
                    provisional = Some(candidate);
                }};
            }
            let effective_native_pinned = pinned_provider.is_some() || resumed
                || native_history.iter().any(|entry| entry.index >= active_history_start)
                || native_replay_pin.is_some()
                || native_binding.is_some();
            // Native replay established: at most one pinned re-resolution, never an epoch advance.
            // Spec: AGT-API-04, PROTO-API-05
            if let Some(native) = native_binding.as_ref() {
                let history_pin = native_history.iter().find(|entry| entry.index >= active_history_start)
                    .map(|entry| (entry.continuation.provider.as_str(), entry.continuation.model.as_str()));
                let existing_pin = pinned_provider.as_ref().map(|p| (p.provider_id.as_str(), p.model.as_str()))
                    .or(history_pin)
                    .or_else(|| resumed_provider.as_ref().map(|p| (p.physical_provider.as_str(), p.physical_model.as_str())))
                    .or_else(|| native_replay_pin.as_ref().map(|(p, m)| (p.as_str(), m.as_str())));
                if existing_pin.is_some_and(|(provider, model)| provider != native.provider || model != native.model) {
                    let error = continuation_error("native compaction replay conflicts with the pinned physical route");
                    return Err(if recovering { LlmFailure::Overflow(error) } else { LlmFailure::PreDispatch(error) });
                }
                if pinned_provider.is_none() && !resumed
                    && (attempt_request.provider != native.provider || attempt_request.model != native.model)
                {
                    drop(provisional.take());
                    segment_guard = None;
                    let candidate = dispatch::resolve(
                        dispatch_scope, &registry, session, lease, &logical, &excluded,
                        Some((native.provider.as_str(), native.model.as_str())), true, agent, segment_epoch,
                    ).await.map_err(|error| {
                        if matches!(error, CoreError::Cancelled) { LlmFailure::Cancelled }
                        else if recovering { LlmFailure::Overflow(error) } else { LlmFailure::PreDispatch(error) }
                    })?;
                    apply_candidate!(candidate);
                }
                native_replay_pin = Some((native.provider.clone(), native.model.clone()));
                *projection_native_pin = native_replay_pin.clone();
            }
            // Committed non-native prefix rebuild: settle prior token None, advance once, re-resolve once.
            // Spec: AGT-API-04, BAL-API-03
            if non_native_rebuild && !recovered_now && !effective_native_pinned && provisional.is_some() {
                drop(provisional.take());
                segment_guard = None;
                segment_epoch = session.advance_segment_epoch(&agent.agent_id).await.map_err(|error| {
                    if matches!(error, CoreError::Cancelled) { LlmFailure::Cancelled } else { LlmFailure::PreDispatch(error) }
                })?;
                let candidate = dispatch::resolve(
                    dispatch_scope, &registry, session, lease, &logical, &excluded,
                    None, false, agent, segment_epoch,
                ).await.map_err(|error| {
                    if matches!(error, CoreError::Cancelled) { LlmFailure::Cancelled } else { LlmFailure::PreDispatch(error) }
                })?;
                cold_boundary = true;
                apply_candidate!(candidate);
            }
            if let Some(native) = native_binding.as_ref() {
                // Validate native envelope only after pinned re-resolution bound the final physical target.
                // Spec: AGT-API-04, PROTO-API-05
                let mut validated = attempt_request.clone();
                validate_replay_request(
                    &mut validated, &target, authoritative_messages, native_history,
                    &provider, capability.as_ref(), active_history_start, Some(Some(native.clone())),
                ).map_err(|error| {
                    if matches!(error, CoreError::Cancelled) { LlmFailure::Cancelled }
                    else if recovering { LlmFailure::Overflow(error) } else { LlmFailure::Terminal(error) }
                })?;
                attach_compaction(&mut attempt_request, native, provider.as_ref(), capability.as_ref())
                    .map_err(LlmFailure::Terminal)?;
            }
            let invocation_scope = dispatch_scope.fork();
            let feedback = Arc::new(InvocationFailureFeedback::default());
            invocation_scope.register_service(Arc::clone(&feedback)).map_err(LlmFailure::PreDispatch)?;
            if let Some((_, selection)) = routed.as_ref() {
                invocation_scope.register_service(Arc::new(selection.retry_policy.clone())).map_err(LlmFailure::PreDispatch)?;
            } else {
                invocation_scope.register_service(Arc::new(InvocationRetryPolicy::default())).map_err(LlmFailure::PreDispatch)?;
            }
            let recovery_route = ResumedNativeDispatch {
                provider: Arc::clone(&provider),
                capability: capability.clone(),
                admission: Arc::clone(&admission),
                physical_provider: attempt_request.provider.clone(),
                physical_model: attempt_request.model.clone(),
                routed: routed.clone(),
            };
            let (planning_prior_ledger, planning_prior_provenance) = if cold_ledger_reset {
                (Vec::new(), Vec::new())
            } else {
                prompt_state.prior_native_ledger(&final_target)
            };
            let prior_ledger = planning_prior_ledger;
            let prior_ledger_provenance = planning_prior_provenance;
            attempt_request.native_tool_appends = prior_ledger.clone();
            let continuation_validation = validate_tool_history(&attempt_request.messages)
                .map_err(continuation_error)
                .and_then(|()| {
                    attach_native_history(
                        &mut attempt_request,
                        authoritative_messages,
                        native_history,
                        active_history_start,
                        provider.as_ref(),
                        capability.as_ref(),
                    )
                })
                .and_then(|()| {
                    if capability.as_ref().map_or(false, |capability| {
                        capability.dialect == NativeContinuationDialect::AnthropicMessages
                    }) {
                        validate_anthropic_tool_history(
                            authoritative_messages,
                            &attempt_request,
                            native_history,
                            active_history_start,
                        )
                    } else {
                        Ok(())
                    }
                });
            if let Err(error) = continuation_validation {
                return Err(if recovering { LlmFailure::Overflow(error) } else { LlmFailure::PreDispatch(error) });
            }
            if let Some(native) = native_binding {
                invocation_scope.register_service(Arc::new(rcode_protocol::NativeCompactionBinding(native)))
                    .map_err(LlmFailure::PreDispatch)?;
            }
            if pinned_provider.is_none() && !resumed && native_history.iter().any(|entry| entry.index >= active_history_start) {
                resumed_provider = Some(ResumedNativeDispatch {
                    provider: Arc::clone(&provider),
                    capability: capability.clone(),
                    admission: Arc::clone(&admission),
                    physical_provider: attempt_request.provider.clone(),
                    physical_model: attempt_request.model.clone(),
                    routed: routed.clone(),
                });
            }
            // Spec: AGT-API-11, PROTO-API-04/05: per-candidate native placement and candidate-tail
            // P/ledger plan after hooks, physical route resolution and history hash verification.
            let policy = dispatch_scope
                .service::<dyn rcode_protocol::DeferredToolPresentationPolicy>();
            let append_cap = provider.native_tool_append_capability(&attempt_request.model);
            let matching_cap = append_cap
                .as_ref()
                .filter(|cap| Some(cap.dialect) == final_target.dialect);
            let native_append_supported = matching_cap.is_some();
            let mode_of = |name: &str| {
                policy
                    .as_deref()
                    .map_or(rcode_protocol::DeferredToolMode::Auto, |policy| {
                        policy.tool_mode_for_scope(dispatch_scope, name)
                    })
                    .effective(native_append_supported)
            };
            let overlay_now = ToolOverlay::merge_inherited(dispatch_scope)
                .map_err(LlmFailure::PreDispatch)?;
            let (eligible, _) = crate::volatile::live_eligible_selections(
                dispatch_scope,
                &session.session_id,
                agent,
                &overlay_now,
            )
            .map_err(LlmFailure::PreDispatch)?;
            let active_prior =
                fold_ledger_active_provenance(&prior_ledger, &prior_ledger_provenance);
            let mut prior_added_names = HashSet::new();
            for item in &prior_ledger {
                for definition in &item.add {
                    prior_added_names.insert(definition.name.clone());
                }
            }
            let prior_projected_native = prompt_state.prior_projected_native(&final_target);
            let prior_epoch_provenance =
                prompt_state.prior_epoch_placement_provenance(&final_target);
            let canonical_count = canonical_message_count(&attempt_request.messages);
            let last_boundary = prior_ledger
                .last()
                .map_or(0, |item| item.before_message);
            let tail_closed = canonical_count > 0
                && validate_tool_history(&attempt_request.messages[..canonical_count]).is_ok()
                && attempt_request.messages[..canonical_count].last().map_or(false, |last| {
                    !(last.role == Role::Assistant && !last.tool_calls.is_empty())
                });
            let boundary_fresh = canonical_count > last_boundary
                && canonical_count >= 1
                && !prior_ledger
                    .iter()
                    .any(|item| item.before_message == canonical_count);
            let append_legal_now = matching_cap.is_some() && tail_closed && boundary_fresh;
            let mut cold_placed: Vec<rcode_protocol::NativeToolSelection> = Vec::new();
            if !prompt_baseline.tools_edited {
                for selection in &eligible {
                    if mode_of(selection.name()) == rcode_protocol::DeferredToolMode::Dynamic {
                        continue;
                    }
                    let in_epoch = prompt_binding.epoch.definitions().iter().any(|definition| {
                        definition.name == selection.name()
                            && definition == selection.definition()
                    });
                    let accepted_provenance =
                        prior_epoch_provenance
                            .iter()
                            .any(|(name, version, definition)| {
                                name == selection.name()
                                    && *version == selection.version()
                                    && definition == selection.definition()
                            });
                    if in_epoch && accepted_provenance {
                        cold_placed.push(selection.clone());
                    }
                }
            }
            let fresh_epoch = !prompt_state.is_reused_bound_epoch(&prompt_binding);
            let mut placement_candidates: Vec<rcode_protocol::NativeToolSelection> = Vec::new();
            if !prompt_baseline.tools_edited {
                for selection in &eligible {
                    if mode_of(selection.name()) == rcode_protocol::DeferredToolMode::Dynamic {
                        continue;
                    }
                    if cold_placed.iter().any(|placed| {
                        placed.name() == selection.name()
                            && placed.version() == selection.version()
                            && placed.definition() == selection.definition()
                    }) {
                        continue;
                    }
                    if ledger_admits_selection(selection, &prompt_binding.epoch, &active_prior) {
                        continue;
                    }
                    let name = selection.name();
                    if prior_added_names.contains(name) {
                        continue;
                    }
                    if prompt_binding.epoch.contains_name(name) {
                        // Only a known deferred placement may be replaced by a successor epoch;
                        // never replace a base-registry tool pinned in the bound epoch.
                        if !prior_epoch_provenance
                            .iter()
                            .any(|(projected_name, _, _)| projected_name == name)
                        {
                            continue;
                        }
                    } else if !fresh_epoch
                        && append_legal_now
                        && append_plan_places_selection(
                            selection,
                            &prompt_binding.epoch,
                            &active_prior,
                            &prior_added_names,
                            &attempt_request.tools,
                            matching_cap,
                        )
                    {
                        // Prefer a supported same-lineage append when it can legally place this
                        // selection on the current dispatch.
                        continue;
                    }
                    placement_candidates.push(selection.clone());
                }
            }
            // Native-safe boundary (4): a changed eligible native selection may advance to a
            // provisional successor epoch even when the current epoch is already bound. Bind it
            // only when every existing active continuation proof still validates on the exact
            // candidate wire tools; acceptance remains the normal real candidate binding.
            if !placement_candidates.is_empty() {
                let mut final_defs = prompt_binding.epoch.definitions().to_vec();
                let native_compaction_bound = attempt_request
                    .extra
                    .contains_key(rcode_protocol::NATIVE_COMPACTION_KEY);
                let mut accepted_placements = Vec::new();
                for selection in placement_candidates {
                    let mut next_defs = final_defs.clone();
                    match next_defs
                        .iter()
                        .position(|definition| definition.name == selection.name())
                    {
                        Some(index) => {
                            if next_defs[index] != *selection.definition() {
                                if native_compaction_bound {
                                    continue;
                                }
                                next_defs[index] = selection.definition().clone();
                            }
                        }
                        None => {
                            if native_compaction_bound {
                                continue;
                            }
                            next_defs.push(selection.definition().clone());
                        }
                    }
                    let mut probe = attempt_request.clone();
                    probe.tools = next_defs.clone();
                    let probe_ok = attach_native_history(
                        &mut probe,
                        authoritative_messages,
                        native_history,
                        active_history_start,
                        provider.as_ref(),
                        capability.as_ref(),
                    )
                    .and_then(|()| {
                        if capability.as_ref().map_or(false, |capability| {
                            capability.dialect == NativeContinuationDialect::AnthropicMessages
                        }) {
                            validate_anthropic_tool_history(
                                authoritative_messages,
                                &probe,
                                native_history,
                                active_history_start,
                            )
                        } else {
                            Ok(())
                        }
                    })
                    .is_ok();
                    if probe_ok {
                        final_defs = next_defs;
                        accepted_placements.push(selection);
                    }
                }
                if !accepted_placements.is_empty() {
                    if let Ok(candidate_epoch) = prompt_state.allocate_epoch(
                        iteration_prompt.registry_generation,
                        &final_defs,
                    ) {
                        prompt_binding.epoch = candidate_epoch;
                        if !prompt_baseline.tools_edited {
                            attempt_request.tools = prompt_binding.epoch.definitions().to_vec();
                            overflow_request.tools = attempt_request.tools.clone();
                        }
                        cold_placed.extend(accepted_placements);
                        for message in &mut attempt_request.messages {
                            message.extra.remove(PROVIDER_CONTINUATION_KEY);
                        }
                        if let Err(error) = attach_native_history(
                            &mut attempt_request,
                            authoritative_messages,
                            native_history,
                            active_history_start,
                            provider.as_ref(),
                            capability.as_ref(),
                        ) {
                            return Err(LlmFailure::PreDispatch(error));
                        }
                    }
                }
            }

            // Same-turn append ledger proposal: verbatim retained prior plus at most one fresh
            // canonical tail entry, gated on adapter trait capability, dialect and wire rules.
            let delta_plan = plan_native_append_delta(
                &eligible,
                &mode_of,
                &prompt_binding.epoch,
                &cold_placed,
                &attempt_request.tools,
                &prior_ledger,
                &prior_ledger_provenance,
                &prior_projected_native,
                matching_cap,
            );
            let proposed_add = delta_plan.add;
            let proposed_provenance = delta_plan.provenance;
            let proposed_remove = delta_plan.remove;
            let mut previously_projected: Vec<String> = active_prior.keys().cloned().collect();
            previously_projected.extend(
                prior_projected_native
                    .iter()
                    .map(|(name, _, _)| name.clone()),
            );
            previously_projected.extend(
                prior_epoch_provenance
                    .iter()
                    .map(|(name, _, _)| name.clone()),
            );
            previously_projected.sort();
            previously_projected.dedup();

            let mut candidate_ledger = prior_ledger.clone();
            let mut candidate_provenance = prior_ledger_provenance.clone();
            candidate_provenance.resize(candidate_ledger.len(), Vec::new());
            let mut proposed_new = false;
            if matching_cap.is_some()
                && (!proposed_add.is_empty() || !proposed_remove.is_empty())
                && tail_closed
                && boundary_fresh
            {
                let mut candidate = prior_ledger.clone();
                candidate.push(rcode_protocol::NativeToolAppend {
                    before_message: canonical_count,
                    add: proposed_add,
                    remove: proposed_remove,
                });
                let mut after_request = attempt_request.clone();
                after_request.native_tool_appends = candidate.clone();
                if rcode_protocol::native_tool_appends_preserve_prefixes(
                    &attempt_request,
                    &after_request,
                ) && original_boundary_preimages_preserved(
                    &attempt_request,
                    &after_request,
                    authoritative_messages,
                    native_history,
                    provider.as_ref(),
                    capability.as_ref(),
                ) {
                    candidate_ledger = candidate;
                    candidate_provenance.push(proposed_provenance);
                    proposed_new = true;
                }
            }

            let target_dialect = final_target.dialect;
            let preflight_passes = |request: &LlmRequest| -> bool {
                native_append_preflight_passes(provider.as_ref(), request, target_dialect)
            };
            let build_outgoing = |ledger: &[rcode_protocol::NativeToolAppend],
                                  projected: &rcode_protocol::ProjectedNativeToolSet,
                                  attempt: &LlmRequest|
             -> CoreResult<(LlmRequest, Vec<DialogMessage>)> {
                let mut canonical = attempt.clone();
                canonical.native_tool_appends = ledger.to_vec();
                let tail = crate::volatile::build_tail_messages(
                    iteration_prompt,
                    dispatch_scope,
                    agent,
                    &prompt_binding.epoch,
                    prompt_turn_state.started_at_ms,
                    Some(&crate::volatile::DeferredTailInput {
                        eligible: &eligible,
                        projected_native: projected,
                        previously_projected: &previously_projected,
                        // Wire handoff: a NEW tail-boundary append block cannot sit before
                        // trailing volatile notices; omit redundant direct-native-only hint
                        // cards so a native-only tail can empty and preflight succeeds, while
                        // bridge/pending/unrelated notices stay and force the existing replan.
                        suppress_native_hints: ledger.len() > prior_ledger.len(),
                    }),
                )?;
                let outgoing = projected_provider_request(provider.as_ref(), &canonical, &tail)
                    .unwrap_or_else(|| canonical);
                Ok((outgoing, tail))
            };

            let mut projected_native = build_projected_native_set(
                &eligible,
                policy.as_deref(),
                dispatch_scope,
                &prompt_binding.epoch,
                &cold_placed,
                &candidate_ledger,
                &candidate_provenance,
                native_append_supported,
            )
            .map_err(LlmFailure::PreDispatch)?;
            let (mut provider_request, _tail) = build_outgoing(
                &candidate_ledger,
                &projected_native,
                &attempt_request,
            )
            .map_err(LlmFailure::PreDispatch)?;
            if !preflight_passes(&provider_request) {
                if !proposed_new {
                    // Never strip or rewrite a required retained cumulative ledger to pass.
                    return Err(LlmFailure::PreDispatch(continuation_error(
                        "native tool append preflight failed for the retained ledger plan",
                    )));
                }
                // Replan by omitting ONLY the proposed new delta and replay retained verbatim.
                candidate_ledger = prior_ledger.clone();
                candidate_provenance = prior_ledger_provenance.clone();
                candidate_provenance.resize(candidate_ledger.len(), Vec::new());
                projected_native = build_projected_native_set(
                    &eligible,
                    policy.as_deref(),
                    dispatch_scope,
                    &prompt_binding.epoch,
                    &cold_placed,
                    &candidate_ledger,
                    &candidate_provenance,
                    native_append_supported,
                )
                .map_err(LlmFailure::PreDispatch)?;
                provider_request = build_outgoing(
                    &candidate_ledger,
                    &projected_native,
                    &attempt_request,
                )
                .map_err(LlmFailure::PreDispatch)?
                .0;
                if !preflight_passes(&provider_request) {
                    return Err(LlmFailure::PreDispatch(continuation_error(
                        "native tool append preflight failed for retained-only bridge/pending plan",
                    )));
                }
            }
            prompt_binding.projected_native_provenance = eligible
                .iter()
                .filter_map(|selection| {
                    let projected = projected_native.get(selection.name())?;
                    Some((
                        selection.name().to_string(),
                        projected.version(),
                        projected.definition().clone(),
                    ))
                })
                .collect();
            let epoch_changed = prompt_state.prior_bound_epoch_id(&final_target)
                != Some(prompt_binding.epoch.epoch_id());
            let mut epoch_placement_provenance = if epoch_changed {
                Vec::new()
            } else {
                prompt_state.prior_epoch_placement_provenance(&final_target)
            };
            for selection in &cold_placed {
                let triple = (
                    selection.name().to_string(),
                    selection.version(),
                    selection.definition().clone(),
                );
                if !epoch_placement_provenance.iter().any(
                    |(name, version, definition)| {
                        name == &triple.0
                            && *version == triple.1
                            && definition == &triple.2
                    },
                ) {
                    epoch_placement_provenance.push(triple);
                }
            }
            epoch_placement_provenance.sort_by(|left, right| left.0.cmp(&right.0));
            prompt_binding.epoch_placement_provenance = epoch_placement_provenance;
            prompt_binding.projected_native = projected_native;
            prompt_binding.native_tool_appends = candidate_ledger;
            prompt_binding.native_ledger_provenance = candidate_provenance;
            attempt_request.native_tool_appends = prompt_binding.native_tool_appends.clone();

            let handoff = if let Some(candidate) = provisional.as_ref() {
                let selection = candidate.selection().cloned();
                if let Some(selection) = selection {
                    let router = candidate.routed.as_ref().map(|(router, _)| Arc::clone(router));
                    if let Some(router) = router {
                        if effective_native_pinned {
                            Some(dispatch::Handoff::Native { router, selection })
                        } else if selection.segment_scoped {
                            Some(dispatch::Handoff::Segment { router, selection, epoch: segment_epoch })
                        } else {
                            Some(dispatch::Handoff::Least { router, selection })
                        }
                    } else { None }
                } else { None }
            } else if pinned_provider.is_some() || resumed {
                routed.as_ref().map(|(router, selection)| dispatch::Handoff::Native {
                    router: Arc::clone(router), selection: selection.clone(),
                })
            } else { None };
            let trace_execution = manager
                .as_ref()
                .filter(|_| config.enable_context_trace)
                .map(|_| execution);
            let overflow_provider = Arc::clone(&provider);
            let overflow_capability = capability.clone();
            let mut retry_cas = false;
            let result = if config.stream_responses {
                self.stream_llm(
                    turn_scope,
                    &invocation_scope,
                    session,
                    agent,
                    turn_id,
                    provider,
                    attempt_request,
                    &overflow_request,
                    authoritative_messages,
                    capability,
                    Arc::clone(&admission),
                    pinned_provider.is_some() || resumed,
                    logical.clone(),
                    cache_context,
                    timeout_ms,
                    provider_request.clone(),
                    prompt_binding,
                    effective_window,
                    trace_execution,
                    handoff,
                    &mut provisional,
                    &mut segment_guard,
                    routed.clone(),
                    lease,
                    &mut retry_cas,
                    next_llm_call_id,
                )
                .await
            } else {
                self.ensure_provider_available(turn_scope, &attempt_request.provider)
                    .map_err(LlmFailure::Unavailable)?;
                Self::ensure_llm_call_id_available(next_llm_call_id).map_err(|error| {
                    LlmFailure::Error {
                        error,
                        emitted_progress,
                    }
                })?;
                self.publish_llm_request_sent(
                    turn_scope,
                    session,
                    agent,
                    turn_id,
                    &attempt_request,
                )
                .await;
                if dispatch_scope.cancellation().is_cancelled() {
                    return Err(LlmFailure::Cancelled);
                }
                self.ensure_provider_dispatch(
                    turn_scope,
                    &provider,
                    capability.as_ref(),
                    &admission,
                    pinned_provider.is_some() || resumed,
                )?;
                let llm_call_id = match Self::allocate_llm_call_id(next_llm_call_id) {
                    Ok(id) => id,
                    Err(error) => {
                        return Err(LlmFailure::Error {
                            error,
                            emitted_progress,
                        });
                    }
                };
                let attempt_guard = match &handoff {
                    Some(plan) => match dispatch::execute_handoff(
                        plan, session, lease, dispatch_scope, &mut provisional, &agent.agent_id, &mut segment_guard,
                    ).await {
                        dispatch::HandoffOutcome::Adopted(guard) => guard,
                        dispatch::HandoffOutcome::RetryCas => {
                            drop(provisional.take());
                            if cas_retries >= 4 {
                                return Err(LlmFailure::Terminal(continuation_error("session route preference CAS did not converge")));
                            }
                            cas_retries += 1;
                            continue;
                        }
                        dispatch::HandoffOutcome::Cancelled => return Err(LlmFailure::Cancelled),
                        dispatch::HandoffOutcome::Rejected => {
                            return Err(LlmFailure::Unavailable(continuation_error("segment route safe-cutover permit rejected adoption")));
                        }
                    },
                    None => None,
                };
                let _attempt_guard = attempt_guard;
                let provider_call = async {
                    if let Some(execution) = trace_execution {
                        publish_provider_dispatch_trace(
                            session,
                            agent,
                            turn_id,
                            execution,
                            llm_call_id,
                            target.clone(),
                            effective_window,
                            &provider_request,
                        );
                    }
                    crate::injection_wake::acknowledge_request_reports(
                        session,
                        &agent.agent_id,
                        authoritative_messages,
                        &attempt_request.messages,
                    );
                    provider
                        .complete_with_cache(&invocation_scope, &provider_request, cache_context)
                        .await
                };
                let result = tokio::select! {
                    biased;
                    _ = dispatch_scope.cancellation().cancelled() => {
                        return Err(LlmFailure::Cancelled);
                    }
                    result = tokio::time::timeout(
                        Duration::from_millis(timeout_ms),
                        provider_call,
                    ) => match result {
                        Ok(Ok(cached)) => Ok(cached),
                        Ok(Err(error)) => Err(LlmFailure::Error {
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
                };
                match result {
                    Ok(cached) => Ok(LlmSuccess {
                        response: cached.response,
                        request: attempt_request,
                        post_hook_request: overflow_request.clone(),
                        provider,
                        logical: logical.clone(),
                        admission: Arc::clone(&admission),
                        capability,
                        llm_call_id,
                        thinking_streamed: false,
                        request_output_duration_ns: None,
                        cache_candidate: cached
                            .candidate
                            .map(ProviderCacheCandidate::Immediate),
                        effective_window,
                        prompt_binding: prompt_binding.clone(),
                        routed: routed.clone(),
                    }),
                    Err(failure) => Err(failure),
                }
            };

            if retry_cas {
                drop(provisional.take());
                if cas_retries >= 4 {
                    return Err(LlmFailure::Terminal(continuation_error("session route preference CAS did not converge")));
                }
                cas_retries += 1;
                continue;
            }

            match result {
                Ok(mut success) => {
                    success.effective_window = effective_window;
                    return Ok(success);
                }
                Err(LlmFailure::Cancelled) => return Err(LlmFailure::Cancelled),
                Err(LlmFailure::Terminal(error)) => return Err(LlmFailure::Terminal(error)),
                Err(LlmFailure::Unavailable(error)) => {
                    return Err(if recovering { LlmFailure::Overflow(error) } else { LlmFailure::Unavailable(error) });
                }
                Err(LlmFailure::PreDispatch(error)) => {
                    return Err(if recovering { LlmFailure::Overflow(error) } else { LlmFailure::PreDispatch(error) });
                }
                Err(LlmFailure::Overflow(error)) => return Err(LlmFailure::Overflow(error)),
                Err(LlmFailure::Error {
                    error,
                    emitted_progress: attempt_emitted_progress,
                }) => {
                    let failure = feedback.take().or_else(|| match &error {
                        CoreError::Timeout { .. } => Some(ProviderFailure::Timeout),
                        CoreError::Cancelled => Some(ProviderFailure::Cancelled),
                        _ => None,
                    });
                    if manager.is_some() && matches!(failure.as_ref(), Some(ProviderFailure::ContextOverflow)) {
                        if *context_recovery_used {
                            return Err(LlmFailure::Overflow(error));
                        }
                        if let Some(manager) = manager.as_ref() {
                            execution.clear_pending_decisions();
                            let result = {
                                let callback = manager.on_overflow(
                                    &attempt_execution, &overflow_request, &target, effective_window,
                                );
                                tokio::select! {
                                    biased;
                                    _ = dispatch_scope.cancellation().cancelled() => None,
                                    result = callback => Some(result),
                                }
                            };
                            let projection = match result {
                                Some(Ok(projection)) => projection,
                                Some(Err(CoreError::Cancelled)) | None => {
                                    if let Err(error) = attempt_execution.settle_save().await {
                                        return Err(LlmFailure::Overflow(error));
                                    }
                                    return Err(LlmFailure::Cancelled);
                                }
                                Some(Err(error)) => return Err(LlmFailure::Overflow(error)),
                            };
                            if let Some(projection) = projection {
                                let prior_before_recovery = if cold_ledger_reset {
                                    Vec::new()
                                } else {
                                    prompt_state.prior_native_ledger(&final_target).0
                                };
                                let reset_safe = projection_ledger_reset_safe(
                                    &projection,
                                    &overflow_request,
                                    authoritative_messages,
                                    native_history,
                                    &prior_before_recovery,
                                    overflow_provider.as_ref(),
                                    overflow_capability.as_ref(),
                                );
                                if !reset_safe {
                                    // Decline the incompatible overflow projection before
                                    // advancing its witness and preserve the original overflow.
                                    return Err(LlmFailure::Overflow(error));
                                }
                                prompt_state
                                    .observe_projection(&projection)
                                    .map_err(LlmFailure::Overflow)?;
                                cold_ledger_reset = true;
                                overflow_request.native_tool_appends.clear();
                                if projection.native.is_none() && !prompt_baseline.tools_edited {
                                    overflow_request.tools =
                                        iteration_prompt.effective_tools.clone();
                                }
                                pending_epoch_tools = if projection.native.is_some() {
                                    Some(overflow_request.tools.clone())
                                } else {
                                    None
                                };
                                if let Err(error) = attempt_execution.validate_projection(&overflow_request, &projection).await {
                                    if matches!(error, CoreError::Cancelled) {
                                        if let Err(settle_error) = attempt_execution.settle_save().await {
                                            return Err(LlmFailure::Overflow(settle_error));
                                        }
                                        return Err(LlmFailure::Cancelled);
                                    }
                                    return Err(LlmFailure::Overflow(error));
                                }
                                if !cold_boundary {
                                    cold_boundary = true;
                                    prompt_epoch_cache.clear();
                                }
                                *context_recovery_used = true;
                                // Non-native overflow rebuild advances once and re-resolves once on the reused projection;
                                // native replay stays pinned to its captured recovery route.
                                // Spec: AGT-API-04, BAL-API-03
                                if projection.native.is_none() && pinned_provider.is_none()
                                    && !native_history.iter().any(|entry| entry.index >= active_history_start)
                                {
                                    session.advance_segment_epoch(&agent.agent_id).await.map_err(LlmFailure::Overflow)?;
                                    segment_guard = None;
                                    resumed_provider = None;
                                } else {
                                    resumed_provider = Some(recovery_route);
                                }
                                recovered_projection = Some(projection);
                                continue;
                            }
                        }
                        // No recovery candidate (`Ok(None)`): keep the original overflow error
                        // eligible for ordinary bounded retry/fallback without consuming recovery.
                    }
                    if matches!(failure.as_ref(), Some(ProviderFailure::Cancelled)) {
                        return Err(LlmFailure::Cancelled);
                    }
                    if recovering {
                        return Err(LlmFailure::Overflow(error));
                    }
                    let can_switch = pinned_provider.is_none()
                        && native_replay_pin.is_none()
                        && !effective_native_pinned
                        && !native_history.iter().any(|entry| entry.index >= active_history_start)
                        && !attempt_emitted_progress
                        && !matches!(failure.as_ref(), Some(ProviderFailure::Cancelled));
                    if let (Some((router, selection)), Some(failure)) = (routed.as_ref(), failure.as_ref()) {
                        let decision = router.feedback(selection, failure, feedback.dispatch_identity().as_deref());
                        if can_switch && decision == RouteFeedback::Failover {
                            excluded.push(selection.physical_provider.clone());
                            last_failure = Some(LlmFailure::Error { error, emitted_progress: false });
                            continue;
                        }
                    }
                    emitted_progress |= attempt_emitted_progress;
                    if emitted_progress || attempt >= limits.max_retries {
                        return Err(LlmFailure::Error {
                            error,
                            emitted_progress,
                        });
                    }
                    attempt += 1;
                    tracing::debug!(attempt, error = %error.diagnostic(), "retrying LLM call");
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_llm(
        &self,
        turn_scope: &Scope,
        dispatch_scope: &Scope,
        session: &Arc<SessionHandle>,
        agent: &AgentContextState,
        turn_id: &TurnId,
        provider: Arc<dyn LlmProvider>,
        request: LlmRequest,
        post_hook_request: &LlmRequest,
        authoritative_messages: &[DialogMessage],
        capability: Option<NativeContinuationCapability>,
        admission: Arc<ProviderAdmission>,
        pinned: bool,
        logical: ModelSpec,
        cache_context: &PromptCacheContext,
        timeout_ms: u64,
        provider_request: LlmRequest,
        prompt_binding: crate::volatile::AcceptedPromptBinding,
        effective_window: Option<u64>,
        trace_execution: Option<&crate::context::TurnContextExecution>,
        handoff: Option<dispatch::Handoff>,
        provisional: &mut Option<dispatch::ProvisionalRoute>,
        segment_guard: &mut Option<Arc<dyn RouteLoadGuard>>,
        routed: Option<(Arc<dyn rcode_protocol::ProviderRouter>, RouteSelection)>,
        lease: &Arc<dyn SessionLease>,
        retry_cas: &mut bool,
        next_llm_call_id: &mut Option<u64>,
    ) -> Result<LlmSuccess, LlmFailure> {
        self.ensure_provider_available(turn_scope, &request.provider)
            .map_err(LlmFailure::Unavailable)?;
        Self::ensure_llm_call_id_available(next_llm_call_id).map_err(|error| {
            LlmFailure::Error {
                error,
                emitted_progress: false,
            }
        })?;
        self.publish_llm_request_sent(turn_scope, session, agent, turn_id, &request)
            .await;
        if dispatch_scope.cancellation().is_cancelled() {
            return Err(LlmFailure::Cancelled);
        }
        self.ensure_provider_dispatch(turn_scope, &provider, capability.as_ref(), &admission, pinned)?;
        let llm_call_id = match Self::allocate_llm_call_id(next_llm_call_id) {
            Ok(id) => id,
            Err(error) => {
                return Err(LlmFailure::Error {
                    error,
                    emitted_progress: false,
                });
            }
        };
        let attempt_guard = match &handoff {
            Some(plan) => match dispatch::execute_handoff(
                plan, session, lease, dispatch_scope, provisional, &agent.agent_id, segment_guard,
            ).await {
                dispatch::HandoffOutcome::Adopted(guard) => guard,
                dispatch::HandoffOutcome::RetryCas => {
                    *retry_cas = true;
                    return Err(LlmFailure::Unavailable(continuation_error("session route preference CAS conflict")));
                }
                dispatch::HandoffOutcome::Cancelled => return Err(LlmFailure::Cancelled),
                dispatch::HandoffOutcome::Rejected => {
                    return Err(LlmFailure::Unavailable(continuation_error("segment route safe-cutover permit rejected adoption")));
                }
            },
            None => None,
        };
        let _attempt_guard = attempt_guard;
        let trace_target = ModelSpec {
            provider: request.provider.clone(),
            model: request.model.clone(),
            thinking_level: request.thinking_level.clone(),
        };
        let provider_call = async {
            if let Some(execution) = trace_execution {
                publish_provider_dispatch_trace(
                    session,
                    agent,
                    turn_id,
                    execution,
                    llm_call_id,
                    trace_target,
                    effective_window,
                    &provider_request,
                );
            }
            crate::injection_wake::acknowledge_request_reports(
                session,
                &agent.agent_id,
                authoritative_messages,
                &request.messages,
            );
            provider
                .stream_with_cache(dispatch_scope, &provider_request, cache_context)
                .await
        };
        let stream = tokio::select! {
            biased;
            _ = dispatch_scope.cancellation().cancelled() => {
                return Err(LlmFailure::Cancelled);
            }
            result = tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                provider_call,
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
        let candidate = stream
            .candidate
            .map(ProviderCacheCandidate::Stream);
        let mut stream = stream.stream;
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
                        if !delta.is_empty() {
                            crate::child_display::record(
                                turn_scope,
                                ChildDisplayEvent::Answer(&delta),
                            );
                            emitted_progress = true;
                            self.publish_logged(
                                turn_scope,
                                &topics::LLM_RESPONSE_CHUNK,
                                LlmResponseChunkEvent {
                                    session_id: session.session_id.clone(),
                                    agent_id: agent.agent_id.clone(),
                                    turn_id: turn_id.clone(),
                                    llm_call_id: Some(llm_call_id),
                                    delta,
                                },
                            )
                            .await;
                        }
                    }
                    LlmStreamEvent::ThinkingDelta(delta) => {
                        if !delta.is_empty() {
                            crate::child_display::record(
                                turn_scope,
                                ChildDisplayEvent::Thinking(&delta),
                            );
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

        let collected = tokio::select! {
            biased;
            _ = dispatch_scope.cancellation().cancelled() => {
                return Err(LlmFailure::Cancelled);
            }
            collected = collect => collected,
        };
        let collected = match collected {
            Ok(collected) => collected,
            Err(error) => {
                return Err(LlmFailure::Error {
                    error,
                    emitted_progress,
                });
            }
        };

        match collected {
            Some(response) => {
                let request_output_duration_ns = response.request_output_duration_ns;
                Ok(LlmSuccess {
                    response,
                    request,
                    post_hook_request: post_hook_request.clone(),
                    provider,
                    logical,
                    admission,
                    capability,
                    llm_call_id,
                    thinking_streamed,
                    request_output_duration_ns,
                    cache_candidate: candidate,
                    effective_window: None,
                    prompt_binding,
                    routed,
                })
            }
            None => Err(LlmFailure::Error {
                error: CoreError::External {
                    extension: "rcode-agent-runtime".to_string(),
                    message: "LLM stream ended without a completed response".to_string(),
                },
                emitted_progress,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_tools(
        &self,
        turn_scope: &Scope,
        batch_id: String,
        agent_id: &AgentId,
        batch: &ToolBatch,
        calls: &[ToolCallRequest],
        presentations: Vec<ToolPresentationHandle>,
        tool_batch_timeout_ms: u64,
    ) -> Result<Vec<ToolCallResult>, ToolFailure> {
        // Minimal compositions may omit tool_runtime: model the calls as errored results
        // instead of failing the whole turn (`AGT-API-04`).
        let executor: Arc<dyn ToolExecutor> = turn_scope
            .service::<dyn ToolExecutor>()
            .ok_or(ToolFailure::Error(CoreError::ServiceMissing(
                "rcode_protocol::ToolExecutor",
            )))?;
        let active_state = match turn_scope.service::<ActiveToolBatchState>() {
            Some(state) => state,
            None => {
                return Err(ToolFailure::Error(CoreError::Config(
                    "active tool-batch state is missing from the execution scope".to_string(),
                )))
            }
        };
        let owner_scope_id = turn_scope.id();
        let owner_scope_lineage = turn_scope.lineage();
        let agent_id = agent_id.clone();
        // PROTO-API-04, AGT-API-04: one batch monitor per batch child Scope, shared with the
        // executor through that exact Scope so ScopeId, lineage, and cancellation are unchanged.
        let monitor = rcode_protocol::ToolApprovalBatchMonitor::new();
        turn_scope.set_local(&keys::TOOL_APPROVAL_MONITOR, monitor.clone());
        let mut execution = Box::pin(executor.execute_batch_presented(
            turn_scope,
            batch_id,
            calls.to_vec(),
            presentations,
        ));
        let call_ids = batch.call_ids();
        let mut active_guard = None;
        let mut dispatched = false;
        let execution = std::future::poll_fn(move |cx| {
            if active_guard.is_none() {
                match active_state.activate(
                    owner_scope_id,
                    Arc::clone(&owner_scope_lineage),
                    agent_id.clone(),
                    Arc::clone(&call_ids),
                ) {
                    Ok(guard) => active_guard = Some(guard),
                    Err(error) => return Poll::Ready(Err(error)),
                }
            }
            if !dispatched {
                if let Err(error) = batch.mark_dispatched() {
                    return Poll::Ready(Err(error));
                }
                dispatched = true;
            }
            execution.as_mut().poll(cx)
        });
        run_batch_clock(execution, tool_batch_timeout_ms, &monitor, turn_scope).await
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
        crate::child_display::record(
            turn_scope,
            ChildDisplayEvent::Error(&event.message),
        );
        self.publish_logged(turn_scope, &topics::LLM_ERROR, event.clone())
            .await;
        let mut payload = LlmErrorHookPayload { event };
        if let Err(error) = turn_scope
            .hooks()
            .trigger(&hooks::LLM_ON_ERROR, turn_scope, &mut payload)
            .await
        {
            tracing::warn!(error = %error.diagnostic(), "llm.on_error hook chain failed");
        }
    }
}

/// Bounds a tool batch by unpaused budget time (`PROTO-API-04`, `AGT-API-04`).
///
/// Paused intervals (all active foreground calls awaiting approval) are excluded from the
/// elapsed budget. The sleep deadline only triggers a recomputation, so a notification race
/// while paused can never cause an early timeout; cancellation is never paused.
async fn run_batch_clock<F>(
    execution: F,
    timeout_ms: u64,
    monitor: &rcode_protocol::ToolApprovalBatchMonitor,
    scope: &Scope,
) -> Result<Vec<ToolCallResult>, ToolFailure>
where
    F: Future<Output = CoreResult<Vec<ToolCallResult>>>,
{
    tokio::pin!(execution);
    let budget = Duration::from_millis(timeout_ms);
    let started = std::time::Instant::now();
    loop {
        let revision = monitor.revision();
        let remaining = monitor.remaining_budget(budget, started);
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => return Err(ToolFailure::Cancelled),
            result = &mut execution => return result.map_err(ToolFailure::Error),
            _ = monitor.wait_for_change(revision) => continue,
            _ = tokio::time::sleep(remaining) => {
                if remaining.is_zero() {
                    return Err(ToolFailure::Timeout);
                }
                continue;
            }
        }
    }
}

fn error_results(calls: &[ToolCallRequest], error: &CoreError) -> Vec<ToolCallResult> {
    calls
        .iter()
        .map(|call| ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: format!("tool execution failed: {error}"),
        is_error: true, truncated: false, images: Vec::new(),  })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{ApprovalWaitTracker, ToolApprovalBatchMonitor};

    fn batch_clock_results(ids: &[&str]) -> Vec<ToolCallResult> {
        ids.iter()
            .map(|id| ToolCallResult {
                call_id: (*id).to_string(),
                name: "lookup".to_string(),
                output: format!("result-{id}"),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            })
            .collect()
    }

    #[tokio::test]
    async fn bg_wait_batch_clock_running_sibling_prevents_pause() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let monitor = ToolApprovalBatchMonitor::new();
        let pending_tracker = ApprovalWaitTracker::new();
        let running_tracker = ApprovalWaitTracker::new();
        monitor.register("call-pending", pending_tracker.clone());
        monitor.register("call-running", running_tracker);
        let _pending_guard = pending_tracker.begin_pending();
        assert!(!monitor.is_paused());

        let task_scope = scope.clone();
        let mut handle = tokio::spawn(async move {
            run_batch_clock(
                std::future::pending::<CoreResult<Vec<ToolCallResult>>>(),
                250,
                &monitor,
                &task_scope,
            )
            .await
        });
        let outcome = tokio::time::timeout(Duration::from_millis(2_000), &mut handle).await;
        assert!(matches!(
            outcome,
            Ok(Ok(Err(ToolFailure::Timeout)))
        ));
    }

    #[tokio::test]
    async fn bg_wait_batch_clock_paused_budget_resumes_remaining_after_detach() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let monitor = ToolApprovalBatchMonitor::new();
        let tracker = ApprovalWaitTracker::new();
        monitor.register("call-a", tracker.clone());

        let task_scope = scope.clone();
        let task_monitor = monitor.clone();
        let mut handle = tokio::spawn(async move {
            run_batch_clock(
                std::future::pending::<CoreResult<Vec<ToolCallResult>>>(),
                900,
                &task_monitor,
                &task_scope,
            )
            .await
        });

        // Consume ~300ms of unpaused budget, then pause beyond the full 900ms budget.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _pending_guard = tracker.begin_pending();
        tokio::task::yield_now().await;
        assert!(monitor.is_paused());
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert!(!handle.is_finished(), "paused approval time must not burn batch budget");

        // Detaching the voter (transfer/completion) ends pause even with the tracker still pending;
        // the clock resumes the ~600ms remaining budget rather than resetting to 900ms.
        let resumed_at = std::time::Instant::now();
        assert!(monitor.remove("call-a"));
        assert!(!monitor.is_paused());
        let outcome = tokio::time::timeout(Duration::from_millis(2_000), &mut handle).await;
        let elapsed = resumed_at.elapsed();
        assert!(matches!(outcome, Ok(Ok(Err(ToolFailure::Timeout)))));
        assert!(
            elapsed >= Duration::from_millis(350) && elapsed < Duration::from_millis(780),
            "remaining budget should resume (~600ms expected, full reset is 900ms), took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn bg_wait_batch_clock_cancellation_is_never_paused() {
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());
        let monitor = ToolApprovalBatchMonitor::new();
        let tracker = ApprovalWaitTracker::new();
        monitor.register("call-a", tracker.clone());
        let _pending_guard = tracker.begin_pending();
        assert!(monitor.is_paused());

        let task_scope = scope.clone();
        let mut handle = tokio::spawn(async move {
            run_batch_clock(
                std::future::pending::<CoreResult<Vec<ToolCallResult>>>(),
                60_000,
                &monitor,
                &task_scope,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        scope.cancel();
        let outcome = tokio::time::timeout(Duration::from_millis(1_000), &mut handle).await;
        assert!(matches!(outcome, Ok(Ok(Err(ToolFailure::Cancelled)))));
    }

    #[tokio::test]
    async fn bg_wait_batch_clock_scope_isolation_lineage_and_ordered_results() {
        let root = Scope::new_root(rcode_core::ConfigDocument::new());
        let iteration_scope = root.fork();
        let batch_scope = iteration_scope.fork();
        let sibling_scope = iteration_scope.fork();
        let scope_id = batch_scope.id();
        let parent_id = batch_scope.parent_id();
        let lineage = batch_scope.lineage();

        let monitor = ToolApprovalBatchMonitor::new();
        batch_scope.set_local(&keys::TOOL_APPROVAL_MONITOR, monitor.clone());
        let inherited = ToolApprovalBatchMonitor::from_scope(&batch_scope)
            .expect("batch scope carries its monitor");
        inherited.register("call-1", ApprovalWaitTracker::new());
        assert_eq!(monitor.active_count(), 1);
        assert!(ToolApprovalBatchMonitor::from_scope(&sibling_scope).is_none());
        assert!(ToolApprovalBatchMonitor::from_scope(&iteration_scope).is_none());

        let expected = batch_clock_results(&["call-2", "call-1"]);
        let result = match run_batch_clock(
            std::future::ready(Ok(expected.clone())),
            60_000,
            &monitor,
            &batch_scope,
        )
        .await
        {
            Ok(results) => results,
            Err(_) => panic!("ready batch finishes before timeout"),
        };
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].call_id, expected[0].call_id);
        assert_eq!(result[1].call_id, expected[1].call_id);
        assert_eq!(batch_scope.id(), scope_id);
        assert_eq!(batch_scope.parent_id(), parent_id);
        assert_eq!(batch_scope.lineage(), lineage);
    }


    #[test]
    fn ctx_acc_02_logical_route_window_preserves_unknown() {
        let mut snapshot = rcode_protocol::ModelCatalogSnapshot::default();
        let logical = ModelSpec::parse("group/model:default").unwrap();
        assert_eq!(context_route_window(&snapshot, &logical), None);
        snapshot.providers.push(rcode_protocol::ProviderModelCatalog {
            provider_id: "group".into(),
            status: rcode_protocol::ModelCatalogStatus::Available,
            generation: None,
            models: vec![rcode_protocol::ProviderModelInfo {
                id: "model".into(), display_name: None, context_window: Some(128),
                max_output_tokens: None, thinking_levels: None, vision: None, tool_calling: None,
            }],
            refreshed_at_ms: None,
        });
        assert_eq!(context_route_window(&snapshot, &logical), Some(128));
        snapshot.providers[0].models[0].context_window = None;
        assert_eq!(context_route_window(&snapshot, &logical), None);
    }


    struct PinTestProvider {
        id: &'static str,
        capability: Option<NativeContinuationCapability>,
    }

    #[async_trait::async_trait]
    impl LlmProvider for PinTestProvider {
        fn id(&self) -> &str {
            self.id
        }

        fn native_continuation(&self) -> Option<NativeContinuationCapability> {
            self.capability.clone()
        }

        async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Config(
                "test provider must not be called".to_string(),
            ))
        }

        async fn stream(
            &self,
            _scope: &Scope,
            _req: &LlmRequest,
        ) -> CoreResult<rcode_protocol::LlmEventStream> {
            Err(CoreError::Config(
                "test provider must not be called".to_string(),
            ))
        }
    }

    fn hex_digest(bytes: &[u8]) -> String {
        let digest = Sha256::digest(bytes);
        let mut encoded = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            write!(&mut encoded, "{byte:02x}").expect("write SHA-256 hex");
        }
        encoded
    }

    #[test]
    fn ctx_acc_04_hook_message_ids_are_unique_authoritative_subset() {
        let mut user = DialogMessage::user("input", 1);
        user.id = Some(rcode_protocol::MessageId::new("canonical-user"));
        let authoritative = vec![user.clone()];
        assert!(validate_hook_message_ids(&authoritative, &[user.clone()]).is_ok());
        let mut forged = user.clone();
        forged.id = Some(rcode_protocol::MessageId::new("forged"));
        assert!(validate_hook_message_ids(&authoritative, &[forged]).is_err());
        assert!(validate_hook_message_ids(&authoritative, &[user.clone(), user.clone()]).is_err());
        let mut draft = DialogMessage::user("hook injection", 2);
        draft.id = None;
        assert!(validate_hook_message_ids(&authoritative, &[user, draft]).is_ok());
    }

    #[test]
    fn ctx_acc_05_accepted_reply_proof_requires_exact_tail() {
        let session_id = SessionId("s-1".to_string());
        let agent_id = AgentId("a-1".to_string());
        let mut user = DialogMessage::user("first", 1);
        user.id = Some(rcode_protocol::MessageId::new("u1"));
        let mut assistant = DialogMessage::assistant("answer", Vec::new(), 2);
        assistant.id = Some(rcode_protocol::MessageId::new("a1"));
        AcceptedReplyProof::new(
            session_id.clone(),
            agent_id.clone(),
            rcode_protocol::MessageId::new("a1"),
            rcode_protocol::MessageId::new("u1"),
        ).write_to_message(&mut assistant).unwrap();
        let mut user2 = DialogMessage::user("second", 3);
        user2.id = Some(rcode_protocol::MessageId::new("u2"));
        let authoritative = vec![user.clone(), assistant.clone(), user2.clone()];
        let mut request = LlmRequest {
            provider: "p".into(), model: "m".into(), system_prompt: None,
            messages: authoritative.clone(), tools: Vec::new(), native_tool_appends: Vec::new(), temperature: None,
            max_tokens: None, timeout_ms: None, streaming_timeout_ms: None,
            max_retries: None, thinking_level: None, extra: serde_json::Map::new(),
        };
        let mut reply = DialogMessage::assistant("reply", Vec::new(), 4);
        reply.id = Some(rcode_protocol::MessageId::new("a2"));
        let proof = accepted_reply_proof(
            &session_id, &agent_id, &authoritative, &request, &request,
            FinishReason::Stop, &reply, &reply,
        ).expect("exact canonical input proves accepted reply");
        assert_eq!(proof.input_id.as_str(), "u2");
        let mut summary = DialogMessage::user("summary", 5);
        summary.id = Some(rcode_protocol::MessageId::new("derived-1"));
        let mut projected = request.clone();
        projected.messages = vec![summary, user2];
        assert!(accepted_reply_proof(
            &session_id, &agent_id, &authoritative, &request, &projected,
            FinishReason::Stop, &reply, &reply,
        ).is_some());
        request.messages.push(DialogMessage::user("hook injection", 6));
        assert!(accepted_reply_proof(
            &session_id, &agent_id, &authoritative, &request, &projected,
            FinishReason::Stop, &reply, &reply,
        ).is_none());
        let mut legacy = user;
        legacy.id = None;
        let legacy_history = vec![legacy];
        let mut legacy_request = projected;
        legacy_request.messages = legacy_history.clone();
        assert!(accepted_reply_proof(
            &session_id, &agent_id, &legacy_history, &legacy_request, &legacy_request,
            FinishReason::Stop, &reply, &reply,
        ).is_none());
    }

    fn native_pin_fixture() -> (LlmRequest, Vec<DialogMessage>, Vec<NativeHistoryEntry>) {
        let call = ToolCallRequest {
            id: "call-1".to_string(),
            name: "lookup".to_string(),
            arguments: serde_json::Map::new(),
        };
        let result = ToolCallResult { call_id: "call-1".to_string(),
        name: "lookup".to_string(),
        output: "ok".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let request = LlmRequest {
            provider: "p".to_string(),
            model: "m".to_string(),
            system_prompt: None,
            messages: vec![
                {
                    let mut message = DialogMessage::user("input", 1);
                    message.id = Some(rcode_protocol::MessageId::new("msg-user"));
                    message
                },
                {
                    let mut message = DialogMessage::assistant("calling", vec![call], 2);
                    message.id = Some(rcode_protocol::MessageId::new("msg-assistant"));
                    message
                },
                {
                    let mut message = DialogMessage::tool_result(&result, 3);
                    message.id = Some(rcode_protocol::MessageId::new("msg-result"));
                    message
                },
            ],
            tools: Vec::new(),
            native_tool_appends: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: serde_json::Map::new(),
        };
        let prefix_bytes =
            rcode_protocol::native_continuation_prefix_bytes(&request, 1).unwrap();
        let continuation = ProviderContinuation {
            version: 1,
            provider: "p".to_string(),
            model: "m".to_string(),
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "scope".to_string(),
            payload: serde_json::json!({ "opaque": true }),
            prefix: hex_digest(&prefix_bytes),
        };
        let value = serde_json::to_value(&continuation).unwrap();
        let mut authoritative = request.messages.clone();
        authoritative[1]
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.to_string(), value.clone());
        let native_history = vec![NativeHistoryEntry {
            index: 1,
            value,
            continuation,
        }];
        (request, authoritative, native_history)
    }

    #[test]
    fn agt_api_11_ledger_restore_proves_second_append_and_preserves_original_boundaries() {
        let (base_request, _, first_history) = native_pin_fixture();
        let (_, mut first_authoritative, _) = native_pin_fixture();
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "scope".into(),
        };
        let provider = PinTestProvider {
            id: "p",
            capability: Some(capability.clone()),
        };
        let tool_a = rcode_protocol::ToolDefinition {
            name: "deferred_a".to_string(),
            description: "Deferred A".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        };
        let tool_b = rcode_protocol::ToolDefinition {
            name: "deferred_b".to_string(),
            description: "Deferred B".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        };
        let entry_a = rcode_protocol::NativeToolAppend {
            before_message: 3,
            add: vec![tool_a],
            remove: Vec::new(),
        };

        // Grow canonical history past the first ledger boundary to a later assistant reply.
        let mut full = base_request.clone();
        full.native_tool_appends = vec![entry_a.clone()];
        full.messages.push(DialogMessage::user("follow up", 4));
        // Active assistant tool-call so `active_tool_history_start` keeps the second envelope
        // active instead of letting a final assistant reply settle it as inactive history.
        let second_call = ToolCallRequest {
            id: "call-2".to_string(),
            name: "lookup".to_string(),
            arguments: serde_json::Map::new(),
        };
        let mut second_assistant =
            DialogMessage::assistant("second reply", vec![second_call], 5);
        second_assistant.id = Some(rcode_protocol::MessageId::new("msg-second-assistant"));
        full.messages.push(second_assistant);
        let second_index = 4usize;
        let second_prefix = native_replay_prefix_digest(&full, second_index).unwrap();
        let second_continuation = ProviderContinuation {
            version: 1,
            provider: "p".to_string(),
            model: "m".to_string(),
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "scope".to_string(),
            payload: serde_json::json!({ "second": true }),
            prefix: second_prefix,
        };
        let second_value = serde_json::to_value(&second_continuation).unwrap();
        first_authoritative.push(full.messages[3].clone());
        let mut marked_assistant = full.messages[second_index].clone();
        marked_assistant
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.to_string(), second_value.clone());
        first_authoritative.push(marked_assistant.clone());
        let full_authoritative = first_authoritative;
        let mut full_request = full;
        full_request.messages[second_index] = marked_assistant;
        let mut history = first_history;
        history.push(NativeHistoryEntry {
            index: second_index,
            value: second_value,
            continuation: second_continuation,
        });
        let active_start = active_tool_history_start(&full_request.messages);

        // A hook-dropped ledger fails active envelope verification at the second assistant.
        let mut dropped = full_request.clone();
        dropped.native_tool_appends.clear();
        assert!(attach_native_history(
            &mut dropped,
            &full_authoritative,
            &history,
            active_start,
            &provider,
            Some(&capability),
        )
        .is_err());

        // Restoring the retained ledger verbatim before attach_native_history passes, and a
        // new tail delta at fresh canonical boundary 5 preserves all original boundaries.
        let mut restored = full_request.clone();
        restored.native_tool_appends = vec![entry_a];
        attach_native_history(
            &mut restored,
            &full_authoritative,
            &history,
            active_start,
            &provider,
            Some(&capability),
        )
        .expect("restored retained ledger validates active continuation");
        let mut after = restored.clone();
        after.native_tool_appends.push(rcode_protocol::NativeToolAppend {
            before_message: 5,
            add: vec![tool_b],
            remove: Vec::new(),
        });
        assert!(rcode_protocol::native_tool_appends_preserve_prefixes(
            &restored, &after
        ));
        // A dropped or rewritten retained ledger is never a pure tail append.
        let mut dropped_candidate = restored.clone();
        dropped_candidate.native_tool_appends.clear();
        assert!(!rcode_protocol::native_tool_appends_preserve_prefixes(
            &restored,
            &dropped_candidate
        ));
        let mut replaced_ledger = after.clone();
        replaced_ledger.native_tool_appends.remove(0);
        assert!(!rcode_protocol::native_tool_appends_preserve_prefixes(
            &restored,
            &replaced_ledger
        ));
        assert!(original_boundary_preimages_preserved(
            &restored,
            &after,
            &full_authoritative,
            &history,
            &provider,
            Some(&capability),
        ));
        attach_native_history(
            &mut after,
            &full_authoritative,
            &history,
            active_start,
            &provider,
            Some(&capability),
        )
        .expect("prior envelope still matches at its original boundary after tail delta");
        // New reply's own bound preimage at boundary 5 DOES include the new ledger entry.
        assert_ne!(
            rcode_protocol::native_continuation_prefix_bytes(&restored, 5).unwrap(),
            rcode_protocol::native_continuation_prefix_bytes(&after, 5).unwrap(),
        );
        assert_eq!(canonical_message_count(&after.messages), 5);
    }

    struct PlannerStubTool {
        definition: rcode_protocol::ToolDefinition,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::Tool for PlannerStubTool {
        fn definition(&self) -> rcode_protocol::ToolDefinition {
            self.definition.clone()
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &rcode_protocol::WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            Ok("ok".to_string())
        }
    }

    fn planner_selection(name: &str, description: &str) -> rcode_protocol::NativeToolSelection {
        let definition = rcode_protocol::ToolDefinition {
            name: name.to_string(),
            description: description.to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        };
        let tool: Arc<dyn rcode_protocol::Tool> = Arc::new(PlannerStubTool {
            definition: definition.clone(),
        });
        let declaration =
            rcode_protocol::DeferredToolDeclaration::new(tool, definition).unwrap();
        let selections = rcode_protocol::NativeToolSelections::new(SessionId::new(
            "planner-session",
        ));
        selections.select(&declaration, None).unwrap();
        selections.snapshot().get(name).unwrap().clone()
    }

    fn planner_base() -> (
        rcode_protocol::ToolCacheEpoch,
        Vec<rcode_protocol::ToolDefinition>,
    ) {
        let definition = rcode_protocol::ToolDefinition {
            name: "base".to_string(),
            description: "base tool".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        };
        let epoch = rcode_protocol::ToolCacheEpoch::new(1, 0, vec![definition.clone()])
            .expect("base epoch");
        (epoch, vec![definition])
    }

    #[test]
    fn agt_api_11_delta_emits_supported_remove_and_replace_and_defers_unsupported() {
        let (epoch, base_tools) = planner_base();
        let auto = |_: &str| rcode_protocol::DeferredToolMode::Auto;
        let x_v1 = planner_selection("x", "x v1");
        let y_v1 = planner_selection("y", "y v1");
        let prior_ledger = vec![rcode_protocol::NativeToolAppend {
            before_message: 2,
            add: vec![x_v1.definition().clone(), y_v1.definition().clone()],
            remove: Vec::new(),
        }];
        let prior_provenance = vec![vec![
            ("x".to_string(), x_v1.version()),
            ("y".to_string(), y_v1.version()),
        ]];
        let x_v2 = planner_selection("x", "x v2");
        let z = planner_selection("z", "z v1");
        let eligible = vec![x_v2.clone(), z.clone()];
        let anthropic = rcode_protocol::NativeToolAppendCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            endpoint: "https://example.test/v1/messages".to_string(),
            supports_replace: true,
            supports_remove: true,
        };
        let supported = plan_native_append_delta(
            &eligible,
            &auto,
            &epoch,
            &[],
            &base_tools,
            &prior_ledger,
            &prior_provenance,
            &[],
            Some(&anthropic),
        );
        assert_eq!(
            supported
                .add
                .iter()
                .map(|definition| definition.name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "z"]
        );
        assert_eq!(supported.add[0], x_v2.definition().clone());
        assert_eq!(
            supported
                .provenance
                .iter()
                .map(|(name, version)| (name.as_str(), *version))
                .collect::<Vec<_>>(),
            vec![("x", x_v2.version()), ("z", z.version())]
        );
        assert_eq!(supported.remove, vec!["y".to_string()]);
        let mut with_supported = prior_ledger.clone();
        with_supported.push(rcode_protocol::NativeToolAppend {
            before_message: 4,
            add: supported.add.clone(),
            remove: supported.remove.clone(),
        });
        let mut with_supported_provenance = prior_provenance.clone();
        with_supported_provenance.push(supported.provenance.clone());
        let active = fold_ledger_active_provenance(&with_supported, &with_supported_provenance);
        assert!(!active.contains_key("y"));
        assert!(active.get("x").is_some_and(|(version, definition)| {
            *version == x_v2.version() && definition == x_v2.definition()
        }));
        assert!(active.get("z").is_some_and(|(version, definition)| {
            *version == z.version() && definition == z.definition()
        }));

        let responses = rcode_protocol::NativeToolAppendCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            endpoint: "https://example.test/v1/responses".to_string(),
            supports_replace: false,
            supports_remove: false,
        };
        let unsupported = plan_native_append_delta(
            &eligible,
            &auto,
            &epoch,
            &[],
            &base_tools,
            &prior_ledger,
            &prior_provenance,
            &[],
            Some(&responses),
        );
        assert_eq!(
            unsupported
                .add
                .iter()
                .map(|definition| definition.name.as_str())
                .collect::<Vec<_>>(),
            vec!["z"],
            "changed definition replacement must be deferred without supports_replace"
        );
        assert!(unsupported.remove.is_empty());
        // Stale wire entries stay excluded from the exact projected set `P`.
        let root = Scope::new_root(Default::default());
        let projected = build_projected_native_set(
            &eligible,
            None,
            &root,
            &epoch,
            &[],
            &prior_ledger,
            &prior_provenance,
            true,
        )
        .expect("projected set");
        assert!(projected.get("x").is_none());
        assert!(projected.get("y").is_none());
        assert!(projected.get("z").is_none());
        let projected_supported = build_projected_native_set(
            &eligible,
            None,
            &root,
            &epoch,
            &[],
            &with_supported,
            &with_supported_provenance,
            true,
        )
        .expect("projected set");
        assert!(projected_supported.get("x").is_some());
        assert!(projected_supported.get("z").is_some());
        assert!(projected_supported.get("y").is_none());
    }

    #[test]
    fn agt_api_11_delta_remove_only_revocation_and_remove_without_replace() {
        let (epoch, base_tools) = planner_base();
        let auto = |_: &str| rcode_protocol::DeferredToolMode::Auto;
        let y = planner_selection("y", "y v1");
        let prior_ledger = vec![rcode_protocol::NativeToolAppend {
            before_message: 1,
            add: vec![y.definition().clone()],
            remove: Vec::new(),
        }];
        let prior_provenance = vec![vec![("y".to_string(), y.version())]];
        let remover = rcode_protocol::NativeToolAppendCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            endpoint: "https://example.test/v1/messages".to_string(),
            supports_replace: false,
            supports_remove: true,
        };
        let revoked = plan_native_append_delta(
            &[],
            &auto,
            &epoch,
            &[],
            &base_tools,
            &prior_ledger,
            &prior_provenance,
            &[],
            Some(&remover),
        );
        assert!(revoked.add.is_empty());
        assert!(revoked.provenance.is_empty());
        assert_eq!(revoked.remove, vec!["y".to_string()]);

        let no_remove = plan_native_append_delta(
            &[],
            &auto,
            &epoch,
            &[],
            &base_tools,
            &prior_ledger,
            &prior_provenance,
            &[],
            None,
        );
        assert!(no_remove.add.is_empty());
        assert!(no_remove.remove.is_empty());

        let y_v2 = planner_selection("y", "y v2");
        let eligible = vec![y_v2.clone()];
        let changed = plan_native_append_delta(
            &eligible,
            &auto,
            &epoch,
            &[],
            &base_tools,
            &prior_ledger,
            &prior_provenance,
            &[],
            Some(&remover),
        );
        assert!(changed.add.is_empty(), "replace deferred without supports_replace");
        assert_eq!(changed.remove, vec!["y".to_string()]);
        // Base-epoch collisions never enter the ledger delta.
        let base_selection = planner_selection("base", "base tool");
        let blocked = plan_native_append_delta(
            &[base_selection],
            &auto,
            &epoch,
            &[],
            &base_tools,
            &[],
            &[],
            &[],
            Some(&remover),
        );
        assert!(blocked.add.is_empty());
        assert!(blocked.remove.is_empty());

        // Previously projected cold-epoch selection: an ineligible one gets a supported
        // remove while a retained cold placement emits nothing.
        let cold = planner_selection("cold", "cold v1");
        let base_tools_with_cold = vec![base_tools[0].clone(), cold.definition().clone()];
        let prior_cold = vec![(
            "cold".to_string(),
            cold.version(),
            cold.definition().clone(),
        )];
        let cold_revoked = plan_native_append_delta(
            &[],
            &auto,
            &epoch,
            &[],
            &base_tools_with_cold,
            &[],
            &[],
            &prior_cold,
            Some(&remover),
        );
        assert!(cold_revoked.add.is_empty());
        assert_eq!(cold_revoked.remove, vec!["cold".to_string()]);
        let cold_retained = plan_native_append_delta(
            &[cold.clone()],
            &auto,
            &epoch,
            &[cold],
            &base_tools_with_cold,
            &[],
            &[],
            &prior_cold,
            Some(&remover),
        );
        assert!(cold_retained.add.is_empty());
        assert!(cold_retained.remove.is_empty());
    }

    struct AppendWireProvider {
        id: &'static str,
        capability: Option<rcode_protocol::NativeToolAppendCapability>,
    }

    #[async_trait::async_trait]
    impl LlmProvider for AppendWireProvider {
        fn id(&self) -> &str {
            self.id
        }

        fn native_tool_append_capability(
            &self,
            _model: &str,
        ) -> Option<rcode_protocol::NativeToolAppendCapability> {
            self.capability.clone()
        }

        fn preflight_native_tool_appends(&self, request: &LlmRequest) -> bool {
            if request.native_tool_appends.is_empty() {
                return true;
            }
            let Some(capability) = self.native_tool_append_capability(&request.model) else {
                return false;
            };
            if capability.dialect != rcode_protocol::NativeContinuationDialect::AnthropicMessages
                || request
                    .extra
                    .contains_key(rcode_protocol::NATIVE_COMPACTION_KEY)
            {
                return false;
            }
            // Adapter placement rule under test: a tail-boundary append block cannot coexist
            // with trailing volatile notices; earlier/retained boundaries and empty tails pass.
            let canonical = canonical_message_count(&request.messages);
            let trailing_volatile = request.messages.len() > canonical;
            let tail_boundary = request
                .native_tool_appends
                .last()
                .is_some_and(|entry| entry.before_message == canonical);
            !(trailing_volatile && tail_boundary)
        }

        async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Config(
                "test provider must not be called".to_string(),
            ))
        }

        async fn stream(
            &self,
            _scope: &Scope,
            _req: &LlmRequest,
        ) -> CoreResult<rcode_protocol::LlmEventStream> {
            Err(CoreError::Config(
                "test provider must not be called".to_string(),
            ))
        }
    }

    #[test]
    fn agt_api_11_new_tail_append_reachable_with_suppressed_native_hint_and_bridge_replan_keeps_cards() {
        use crate::volatile::{
            build_tail_messages, projected_provider_request, DeferredTailInput,
            IterationPromptState, PromptTurnData,
        };
        let root = Scope::new_root(Default::default());
        let registry = Arc::new(rcode_protocol::ToolRegistry::new());
        root.register_service::<rcode_protocol::ToolRegistry>(registry.clone())
            .unwrap();
        let bridge_definition = rcode_protocol::ToolDefinition {
            name: rcode_protocol::DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            description: "bridge".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        };
        let bridge_tool: Arc<dyn rcode_protocol::Tool> = Arc::new(PlannerStubTool {
            definition: bridge_definition.clone(),
        });
        let bridge_reservation = registry
            .reserve(rcode_protocol::DYNAMIC_TOOL_BRIDGE_NAME)
            .unwrap();
        registry
            .register_reserved(
                &bridge_reservation,
                bridge_tool,
                rcode_protocol::ToolVisibility::Visible,
            )
            .unwrap();
        let epoch = rcode_protocol::ToolCacheEpoch::new(
            1,
            registry.generation(),
            vec![bridge_definition],
        )
        .unwrap();
        let alpha = planner_selection("alpha", "alpha tool");
        let beta = planner_selection("beta", "beta tool");
        let gamma = planner_selection("gamma", "gamma tool");
        let prior_entry = rcode_protocol::NativeToolAppend {
            before_message: 2,
            add: vec![gamma.definition().clone()],
            remove: Vec::new(),
        };
        let new_entry = rcode_protocol::NativeToolAppend {
            before_message: 3,
            add: vec![alpha.definition().clone()],
            remove: Vec::new(),
        };
        let candidate_ledger = vec![prior_entry.clone(), new_entry];
        let candidate_provenance = vec![
            vec![("gamma".to_string(), gamma.version())],
            vec![("alpha".to_string(), alpha.version())],
        ];
        let retained_provenance = vec![vec![("gamma".to_string(), gamma.version())]];
        let provider = AppendWireProvider {
            id: "p",
            capability: Some(rcode_protocol::NativeToolAppendCapability {
                dialect: rcode_protocol::NativeContinuationDialect::AnthropicMessages,
                endpoint: "messages".to_string(),
                supports_replace: true,
                supports_remove: true,
            }),
        };
        let session_id = SessionId::new("reach");
        let agent = rcode_protocol::AgentContextState {
            session_id: session_id.clone(),
            agent_id: rcode_protocol::AgentId("reach.agent-0".to_string()),
            parent_agent_id: None,
            depth: 0,
            context_mode: rcode_protocol::ContextMode::Isolated,
            role: None,
            allowed_tools: None,
        };
        let iteration = IterationPromptState {
            turn: PromptTurnData {
                session_id: session_id.clone(),
                turn_id: TurnId("reach".to_string()),
                session_meta: None,
                primary_model: ModelSpec::parse("p/m:default").unwrap(),
                workspace_policy: None,
                pinned_config: root.config(),
                iteration: 1,
            },
            volatile_sections: Vec::new(),
            effective_tools: Vec::new(),
            registry_generation: registry.generation(),
            legacy_prompt: None,
        };
        let mut canonical = native_pin_fixture().0;
        canonical.native_tool_appends = candidate_ledger.clone();
        let dialect = Some(rcode_protocol::NativeContinuationDialect::AnthropicMessages);

        // Native-only candidate: suppressing the redundant native usage hint empties the tail,
        // so the adapter preflight accepts the NEW tail-boundary ledger entry (reachable).
        let projected_native = build_projected_native_set(
            std::slice::from_ref(&alpha),
            None,
            &root,
            &epoch,
            &[],
            &candidate_ledger,
            &candidate_provenance,
            true,
        )
        .unwrap();
        let native_tail = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: std::slice::from_ref(&alpha),
                projected_native: &projected_native,
                previously_projected: &[],
                suppress_native_hints: true,
            }),
        )
        .unwrap();
        assert!(native_tail.is_empty());
        let native_request =
            projected_provider_request(&provider, &canonical, &native_tail)
                .unwrap_or_else(|| canonical.clone());
        assert!(native_append_preflight_passes(
            &provider,
            &native_request,
            dialect
        ));

        // Without suppression, the native hint card itself conflicts with the new tail block.
        let hint_tail = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: std::slice::from_ref(&alpha),
                projected_native: &projected_native,
                previously_projected: &[],
                suppress_native_hints: false,
            }),
        )
        .unwrap();
        assert_eq!(hint_tail.len(), 1);
        assert!(hint_tail[0].content.contains("available natively"));
        let hint_request = projected_provider_request(&provider, &canonical, &hint_tail).unwrap();
        assert!(!native_append_preflight_passes(
            &provider,
            &hint_request,
            dialect
        ));

        // Mixed native + bridge + unrelated notice: only the native hint is omitted; real cards
        // remain and force the existing replan to defer the new delta.
        let eligible = vec![alpha.clone(), beta];
        let mixed_projected = build_projected_native_set(
            &eligible,
            None,
            &root,
            &epoch,
            &[],
            &candidate_ledger,
            &candidate_provenance,
            true,
        )
        .unwrap();
        let ghost = vec!["ghost".to_string()];
        let mixed_tail = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: &eligible,
                projected_native: &mixed_projected,
                previously_projected: &ghost,
                suppress_native_hints: true,
            }),
        )
        .unwrap();
        assert!(mixed_tail
            .iter()
            .all(|message| !message.content.contains("available natively")));
        assert!(mixed_tail
            .iter()
            .any(|message| message.content.contains("through dynamic_tool")));
        assert!(mixed_tail
            .iter()
            .any(|message| message.content.contains("Tool 'ghost' is no longer available")));
        let mixed_request = projected_provider_request(&provider, &canonical, &mixed_tail).unwrap();
        assert!(!native_append_preflight_passes(
            &provider,
            &mixed_request,
            dialect
        ));

        // Retained-only replan (earlier-boundary ledger) keeps rebuilt bridge cards and passes
        // adapter preflight; no real volatile instruction is dropped.
        let retained_ledger = vec![prior_entry];
        let retained_projected = build_projected_native_set(
            &eligible,
            None,
            &root,
            &epoch,
            &[],
            &retained_ledger,
            &retained_provenance,
            true,
        )
        .unwrap();
        let replan_tail = build_tail_messages(
            &iteration,
            &root,
            &agent,
            &epoch,
            1,
            Some(&DeferredTailInput {
                eligible: &eligible,
                projected_native: &retained_projected,
                previously_projected: &ghost,
                suppress_native_hints: false,
            }),
        )
        .unwrap();
        assert!(!replan_tail.is_empty());
        assert!(replan_tail
            .iter()
            .all(|message| !message.content.contains("available natively")));
        let mut retained_canonical = canonical.clone();
        retained_canonical.native_tool_appends = retained_ledger;
        let replan_request =
            projected_provider_request(&provider, &retained_canonical, &replan_tail).unwrap();
        assert!(native_append_preflight_passes(
            &provider,
            &replan_request,
            dialect
        ));
    }

    #[test]
    fn ctx_acc_03_native_compaction_requires_bound_settled_prefix() {
        let (source, _, _) = native_pin_fixture();
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "scope".into(),
        };
        let provider = PinTestProvider { id: "p", capability: Some(capability.clone()) };
        let native = rcode_protocol::NativeCompaction {
            version: 1, provider: "p".into(), model: "m".into(),
            dialect: capability.dialect, scope: "scope".into(),
            source_prefix: native_prefix_digest(&source, 1).unwrap(),
            payload: serde_json::json!([{"type": "compaction", "encrypted_content": "opaque"}]),
        };
        let mut request = source.clone();
        attach_compaction(&mut request, &native, &provider, Some(&capability)).unwrap();
        assert_eq!(request.extra.get(rcode_protocol::NATIVE_COMPACTION_KEY), Some(&serde_json::to_value(&native).unwrap()));
        request.messages[0].extra.insert(rcode_protocol::NATIVE_COMPACTION_KEY.into(), serde_json::json!("forged"));
        mask_request_message_keys(&mut request);
        assert!(!request.extra.contains_key(rcode_protocol::NATIVE_COMPACTION_KEY));
        assert!(!request.messages[0].extra.contains_key(rcode_protocol::NATIVE_COMPACTION_KEY));

        let mut changed = source.clone();
        changed.messages[0].content = "hook changed the prefix".into();
        assert!(attach_compaction(&mut changed, &native, &provider, Some(&capability)).is_err());
        let mut layered = native.clone();
        layered.source_prefix = native_prefix_digest(&changed, 1).unwrap();
        attach_compaction(&mut changed, &layered, &provider, Some(&capability)).unwrap();
        let mut wrong = native.clone();
        wrong.scope = "other".into();
        assert!(attach_compaction(&mut source.clone(), &wrong, &provider, Some(&capability)).is_err());
        wrong = native.clone();
        wrong.source_prefix = native_prefix_digest(&source, 3).unwrap();
        assert!(attach_compaction(&mut source.clone(), &wrong, &provider, Some(&capability)).is_err());
    }

    #[test]
    fn active_native_pin_validation_requires_compatible_provider_before_synthetic_response() {
        let (request, authoritative, native_history) = native_pin_fixture();
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::AnthropicMessages,
            scope: "scope".to_string(),
        };
        let compatible: Arc<dyn LlmProvider> = Arc::new(PinTestProvider {
            id: "p",
            capability: Some(capability.clone()),
        });
        let pin = pin_active_native_provider(&request, &authoritative, &native_history, 1, compatible)
            .expect("compatible provider pins active native history");
        assert_eq!(pin.provider_id, "p");
        assert_eq!(pin.model, "m");
        assert_eq!(pin.capability, capability);

        let incompatible_scope: Arc<dyn LlmProvider> = Arc::new(PinTestProvider {
            id: "p",
            capability: Some(NativeContinuationCapability {
                dialect: NativeContinuationDialect::AnthropicMessages,
                scope: "other".to_string(),
            }),
        });
        assert!(pin_active_native_provider(
            &request,
            &authoritative,
            &native_history,
            1,
            incompatible_scope
        )
        .is_err());

        let no_capability: Arc<dyn LlmProvider> = Arc::new(PinTestProvider {
            id: "p",
            capability: None,
        });
        assert!(pin_active_native_provider(
            &request,
            &authoritative,
            &native_history,
            1,
            no_capability
        )
        .is_err());

        let wrong_provider: Arc<dyn LlmProvider> = Arc::new(PinTestProvider {
            id: "other",
            capability: Some(capability.clone()),
        });
        assert!(pin_active_native_provider(
            &request,
            &authoritative,
            &native_history,
            1,
            wrong_provider
        )
        .is_err());

        let mut changed_request = request.clone();
        changed_request.messages[1].content = "changed".to_string();
        let compatible: Arc<dyn LlmProvider> = Arc::new(PinTestProvider {
            id: "p",
            capability: Some(capability),
        });
        assert!(pin_active_native_provider(
            &changed_request,
            &authoritative,
            &native_history,
            1,
            compatible
        )
        .is_err());
    }

    #[test]
    fn w08_projected_native_set_consults_tool_mode_for_scope() {
        struct ModeByDir;
        impl rcode_protocol::DeferredToolPresentationPolicy for ModeByDir {
            fn tool_mode(&self, _name: &str) -> rcode_protocol::DeferredToolMode {
                panic!("unscoped tool_mode must not be used for P projection")
            }
            fn tool_mode_for_scope(
                &self,
                scope: &Scope,
                _name: &str,
            ) -> rcode_protocol::DeferredToolMode {
                let dir = scope
                    .get_inherited(&rcode_protocol::keys::SESSION_META)
                    .ok()
                    .flatten()
                    .and_then(|meta| meta.directory);
                if dir.as_deref() == Some(std::path::Path::new("/tmp/w08-p-dynamic")) {
                    rcode_protocol::DeferredToolMode::Dynamic
                } else {
                    rcode_protocol::DeferredToolMode::Auto
                }
            }
            fn always_show_schema(&self) -> bool { false }
        }

        let make_scope = |dir: &str| {
            let scope = Scope::new_root(Default::default());
            scope.set_local(
                &rcode_protocol::keys::SESSION_META,
                rcode_protocol::SessionMeta {
                    session_id: SessionId::new("w08-p-session"),
                    title: None,
                    directory: Some(std::path::PathBuf::from(dir)),
                    created_at_ms: 1,
                    tags: Vec::new(),
                    metadata: Default::default(),
                    extra: serde_json::Map::new(),
                },
            );
            scope
        };
        let scope_dyn = make_scope("/tmp/w08-p-dynamic");
        let scope_auto = make_scope("/tmp/w08-p-auto");
        let selection = planner_selection("ws-tool", "ws-tool def");
        let (epoch, _) = planner_base();
        let policy = ModeByDir;
        let dynamic_p = build_projected_native_set(
            std::slice::from_ref(&selection),
            Some(&policy),
            &scope_dyn,
            &epoch,
            std::slice::from_ref(&selection),
            &[],
            &[],
            false,
        )
        .unwrap();
        assert!(dynamic_p.get("ws-tool").is_none());
        let auto_p = build_projected_native_set(
            std::slice::from_ref(&selection),
            Some(&policy),
            &scope_auto,
            &epoch,
            std::slice::from_ref(&selection),
            &[],
            &[],
            false,
        )
        .unwrap();
        assert_eq!(auto_p.get("ws-tool").map(|entry| entry.version()), Some(selection.version()));

        struct NativeIfSupportPolicy;
        impl rcode_protocol::DeferredToolPresentationPolicy for NativeIfSupportPolicy {
            fn tool_mode(&self, _name: &str) -> rcode_protocol::DeferredToolMode {
                rcode_protocol::DeferredToolMode::NativeIfSupport
            }
            fn always_show_schema(&self) -> bool {
                false
            }
        }
        let nis_policy = NativeIfSupportPolicy;
        let unsupported_p = build_projected_native_set(
            std::slice::from_ref(&selection),
            Some(&nis_policy),
            &scope_auto,
            &epoch,
            std::slice::from_ref(&selection),
            &[],
            &[],
            false,
        )
        .unwrap();
        assert!(!unsupported_p.native_append_supported());
        assert!(
            unsupported_p.get("ws-tool").is_none(),
            "native_if_support acts like dynamic when native append is unsupported"
        );
        let supported_p = build_projected_native_set(
            std::slice::from_ref(&selection),
            Some(&nis_policy),
            &scope_auto,
            &epoch,
            std::slice::from_ref(&selection),
            &[],
            &[],
            true,
        )
        .unwrap();
        assert!(supported_p.native_append_supported());
        assert_eq!(
            supported_p.get("ws-tool").map(|entry| entry.version()),
            Some(selection.version()),
            "native_if_support projects natively when native append is supported"
        );
    }
}
