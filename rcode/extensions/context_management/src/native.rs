//! Provider-native compaction strategy and strict replay binding (`CTX-API-03`, `CTX-API-04`).
//!
//! Spec: CTX-API-03, CTX-API-04, CTX-API-05, PROTO-API-05, PROTO-API-14

use super::projection;
use crate::planner::{
    BindingParams, StrategyChange, StrategyContext, StrategyOutcome, Trigger,
};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    keys, validate_tool_history, ContextExecution, DialogMessage, LlmRequest, ModelSpec,
    NativeCompaction, Role, NATIVE_COMPACTION_KEY,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const VERSION: u32 = 1;
pub(crate) const REASON_UNSUPPORTED: &str = "native compaction unsupported";
pub(crate) const REASON_ALREADY_APPLIED: &str = "native compaction is already applied";

fn error(message: impl Into<String>) -> CoreError {
    CoreError::External { extension: "context_management".into(), message: message.into() }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ScopeBinding {
    session_id: String,
    agent_id: String,
}

fn execution_scope_binding(execution: &dyn ContextExecution) -> CoreResult<ScopeBinding> {
    let session = execution.lease().session_id();
    let agent = execution.agent_id();
    if let Some(identity) = execution.scope().get_inherited(&keys::AGENT_CONTEXT)? {
        if &identity.session_id != session || &identity.agent_id != agent {
            return Err(error("context agent scope identity is inconsistent"));
        }
    }
    Ok(ScopeBinding { session_id: session.0.clone(), agent_id: agent.0.clone() })
}

fn validate_context_binding(context: &StrategyContext<'_>) -> CoreResult<()> {
    let binding = execution_scope_binding(context.execution)?;
    if binding.session_id != context.session_id || binding.agent_id != context.agent_id {
        return Err(error("context execution identity does not match the strategy binding"));
    }
    Ok(())
}

/// Largest confirmed-prefix boundary eligible for contiguous native compaction.
///
/// Uses the shared projection eligibility check so unanswered/pending inputs, accepted
/// tool-call batches waiting for their next reply, unresolved tool outcomes and protected
/// evidence remain outside the covered prefix. `None` when no settled eligible unit exists.
pub(crate) fn safe_boundary(
    messages: &[DialogMessage],
    session_id: &str,
) -> Option<usize> {
    projection::eligible_prefix_end(messages, 0, session_id)
        .ok()
        .filter(|end| *end > 0)
}

/// Lowercase SHA-256 hex of the exact request prefix used by the provider's source-prefix proof.
pub(crate) fn prefix_digest(request: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, prefix_len)
        .map_err(|_| error("cannot fingerprint native compaction request prefix"))?;
    Ok(sha256_hex(&bytes))
}

fn valid_prefix(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn truncated_request(request: &LlmRequest, covered: usize) -> LlmRequest {
    let mut source = LlmRequest {
        provider: request.provider.clone(),
        model: request.model.clone(),
        system_prompt: request.system_prompt.clone(),
        messages: request.messages[..covered].to_vec(),
        tools: request.tools.clone(),
        native_tool_appends: request.native_tool_appends.clone(),
        temperature: request.temperature,
        max_tokens: request.max_tokens,
        timeout_ms: request.timeout_ms,
        streaming_timeout_ms: request.streaming_timeout_ms,
        max_retries: request.max_retries,
        thinking_level: request.thinking_level.clone(),
        extra: request.extra.clone(),
    };
    source.extra.remove(NATIVE_COMPACTION_KEY);
    source
}

/// Finds the unique settled complete boundary of `request` whose prefix digest equals
/// `source_prefix` and which does not exceed `max_boundary`. Returns `Ok(None)` when no boundary
/// matches or the match is ambiguous.
fn matched_boundary(
    request: &LlmRequest,
    source_prefix: &str,
    max_boundary: usize,
) -> CoreResult<Option<usize>> {
    let limit = max_boundary.min(request.messages.len());
    let mut matched = None;
    for index in 1..=limit {
        if validate_tool_history(&request.messages[..index]).is_err() {
            continue;
        }
        if prefix_digest(request, index)? == source_prefix {
            if matched.is_some() {
                return Ok(None);
            }
            matched = Some(index);
        }
    }
    Ok(matched)
}

fn canonical_source_indices(
    canonical: &[DialogMessage],
    eligible_end: usize,
) -> Option<HashMap<&str, usize>> {
    if eligible_end == 0 || eligible_end > canonical.len() {
        return None;
    }
    if validate_tool_history(&canonical[..eligible_end]).is_err() {
        return None;
    }
    let mut indices = HashMap::with_capacity(eligible_end);
    for (index, message) in canonical[..eligible_end].iter().enumerate() {
        let Some(id) = message
            .id
            .as_ref()
            .filter(|id| !id.as_str().is_empty())
        else {
            return None;
        };
        if indices.insert(id.as_str(), index).is_some() {
            return None;
        }
    }
    Some(indices)
}

fn origin_source_range(
    replacement: &crate::state::Replacement,
    source_ids: &[rcode_protocol::MessageId],
    indices: &HashMap<&str, usize>,
) -> Option<(usize, usize)> {
    if source_ids.is_empty() || source_ids.len() != replacement.source.len() {
        return None;
    }
    let mut start = None;
    for (offset, source_id) in source_ids.iter().enumerate() {
        if replacement.source[offset].id.as_ref() != Some(source_id) {
            return None;
        }
        let &canonical_index = indices.get(source_id.as_str())?;
        match start {
            None => start = Some(canonical_index),
            Some(start) if canonical_index != start + offset => return None,
            Some(_) => {}
        }
    }
    let start = start?;
    Some((start, start + source_ids.len()))
}

/// Returns the largest contiguous prefix of the effective messages whose stable-ID provenance
/// maps wholly into the confirmed canonical eligible source and whose effective units are whole
/// and unprotected. Derived replacements must be complete replacement blocks. A validated derived
/// replacement whose confirmed source contains an assistant reply counts as progress even when
/// rendered as a system message.
fn origins_eligible_prefix_len(
    canonical: &[DialogMessage],
    eligible_end: usize,
    state: &crate::state::ProjectionState,
    effective: &[DialogMessage],
    origins: &[projection::EffectiveOrigin],
) -> Option<usize> {
    if origins.is_empty() || origins.len() > effective.len() {
        return None;
    }
    let indices = canonical_source_indices(canonical, eligible_end)?;
    let mut cursor = 0usize;
    let mut open_derived: Option<(usize, usize, usize, usize, usize)> = None;
    let mut last_unit_end = 0usize;
    let mut last_valid = None;
    let mut advanced = false;
    for (position, origin) in origins.iter().enumerate() {
        let mut derived_assistant_progress = false;
        match origin {
            projection::EffectiveOrigin::Canonical { id, canonical_index } => {
                if open_derived.is_some()
                    || *canonical_index >= eligible_end
                    || *canonical_index < cursor
                    || canonical
                        .get(*canonical_index)
                        .and_then(|message| message.id.as_ref())
                        != Some(id)
                {
                    break;
                }
                cursor = *canonical_index + 1;
            }
            projection::EffectiveOrigin::Derived {
                derived_id,
                replacement_reference,
                source_ids,
            } => {
                let Some(replacement_index) = state
                    .replacements
                    .iter()
                    .position(|replacement| replacement.reference == *replacement_reference)
                else {
                    break;
                };
                let replacement = &state.replacements[replacement_index];
                let Some(derived_position) = replacement
                    .replacement
                    .iter()
                    .position(|message| message.id.as_ref() == Some(derived_id))
                else {
                    break;
                };
                let Some((start, end)) = origin_source_range(replacement, source_ids, &indices)
                else {
                    break;
                };
                if end > eligible_end {
                    break;
                }
                let Some(source) = canonical.get(start..end) else {
                    break;
                };
                derived_assistant_progress =
                    source.iter().any(|message| message.role == Role::Assistant);
                match open_derived {
                    Some((open_index, open_position, open_total, open_start, open_end)) => {
                        if open_index != replacement_index
                            || derived_position != open_position + 1
                            || start != open_start
                            || end != open_end
                        {
                            break;
                        }
                        open_derived = if derived_position + 1 == open_total {
                            None
                        } else {
                            Some((
                                replacement_index,
                                derived_position,
                                open_total,
                                start,
                                end,
                            ))
                        };
                    }
                    None => {
                        if derived_position != 0 || start < cursor {
                            break;
                        }
                        cursor = end;
                        if replacement.replacement.len() > 1 {
                            open_derived = Some((
                                replacement_index,
                                0,
                                replacement.replacement.len(),
                                start,
                                end,
                            ));
                        }
                    }
                }
            }
        }
        if !matches!(effective[position].role, Role::System | Role::User)
            || derived_assistant_progress
        {
            advanced = true;
        }
        if open_derived.is_none() && validate_tool_history(&effective[..=position]).is_ok() {
            if projection::protected_unit_reason(effective, last_unit_end, position + 1).is_some()
            {
                break;
            }
            last_unit_end = position + 1;
            if advanced {
                last_valid = Some(position + 1);
            }
        }
    }
    last_valid
}

/// Finds the longest prefix of `effective` whose IDs are known canonical or derived IDs and maps
/// it through the shared stable-ID provenance helper. Unknown trailing messages are preserved
/// outside the native prefix; incomplete trailing tool groups are trimmed before mapping.
fn effective_provenance_prefix(
    state: &crate::state::ProjectionState,
    canonical: &[DialogMessage],
    effective: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> Option<Vec<projection::EffectiveOrigin>> {
    let canonical_ids: std::collections::HashSet<&str> = canonical
        .iter()
        .filter_map(|message| {
            message
                .id
                .as_ref()
                .filter(|id| !id.as_str().is_empty())
                .map(|id| id.as_str())
        })
        .collect();
    let mut derived_ids = std::collections::HashSet::new();
    for replacement in &state.replacements {
        for message in &replacement.replacement {
            if let Some(id) = message.id.as_ref().filter(|id| !id.as_str().is_empty()) {
                derived_ids.insert(id.as_str());
            }
        }
    }
    let mut known = 0usize;
    while let Some(message) = effective.get(known) {
        let Some(id) = message.id.as_ref().filter(|id| !id.as_str().is_empty()) else {
            break;
        };
        if canonical_ids.contains(id.as_str()) || derived_ids.contains(id.as_str()) {
            known += 1;
        } else {
            break;
        }
    }
    while known > 0 && validate_tool_history(&effective[..known]).is_err() {
        known -= 1;
    }
    if known == 0 {
        return None;
    }
    projection::effective_prefix_origins(state, canonical, &effective[..known], binding).ok()
}

/// Returns the exact effective-prefix boundary covered by a validated native layer.
///
/// Native layers bind only prefixes covered by an actual accepted reply and mapped through stable
/// message IDs (canonical survivors or validated derived replacements). `None` means the layer
/// does not bind the current provider, model, dialect, scope, effective source prefix and
/// confirmed stable-ID provenance; inspect only this verified boundary, never the opaque payload
/// bytes. `Err` is reserved for infrastructure failures.
pub(crate) fn validated_boundary(
    native: &NativeCompaction,
    canonical: &[DialogMessage],
    effective_request: &LlmRequest,
    target: &ModelSpec,
    state: &crate::state::ProjectionState,
    binding: &BindingParams<'_>,
) -> CoreResult<Option<usize>> {
    if native.version != VERSION
        || native.provider != target.provider
        || native.provider != effective_request.provider
        || native.model != target.model
        || native.model != effective_request.model
        || native.scope.is_empty()
        || !valid_prefix(&native.source_prefix)
    {
        return Ok(None);
    }
    let Some(eligible_end) = safe_boundary(canonical, binding.session_id) else {
        return Ok(None);
    };
    let Some(boundary) = matched_boundary(
        effective_request,
        &native.source_prefix,
        effective_request.messages.len(),
    )?
    else {
        return Ok(None);
    };
    let Ok(origins) = projection::effective_prefix_origins(
        state,
        canonical,
        &effective_request.messages[..boundary],
        binding,
    ) else {
        return Ok(None);
    };
    if origins.len() != boundary {
        return Ok(None);
    }
    if origins_eligible_prefix_len(
        canonical,
        eligible_end,
        state,
        &effective_request.messages,
        &origins,
    ) != Some(boundary)
    {
        return Ok(None);
    }
    Ok(Some(boundary))
}

/// Validates a stored native layer against the effective request, its stable-ID provenance and
/// the canonical confirmed eligible source.
pub(crate) fn validate_stored(
    native: &NativeCompaction,
    canonical: &[DialogMessage],
    effective_request: &LlmRequest,
    target: &ModelSpec,
    state: &crate::state::ProjectionState,
    binding: &BindingParams<'_>,
) -> CoreResult<bool> {
    Ok(validated_boundary(native, canonical, effective_request, target, state, binding)?.is_some())
}

/// Native compaction strategy: attempt provider-native compaction on the confirmed effective
/// prefix proven through stable message IDs. Unanswered/pending inputs, the active tool batch
/// and protected evidence are never covered.
///
/// Returns `Inapplicable` when a valid native layer is already present or no confirmed eligible
/// effective boundary exists, `Unavailable` for unsupported/manual templates without an admitted
/// physical dispatch, `Failed` for provider errors so the strategy chain advances without partial
/// publication, and a terminal `Err` when the provider returns a binding that does not match the
/// confirmed effective prefix.
pub(crate) async fn compact(context: &StrategyContext<'_>) -> CoreResult<StrategyOutcome> {
    validate_context_binding(context)?;
    let binding = BindingParams {
        session_id: context.session_id,
        agent_id: context.agent_id,
        target: context.target,
        config: context.config_value,
    };
    if let Some(existing) = context.state.native.as_ref() {
        if validate_stored(
            existing,
            context.canonical,
            context.effective,
            context.target,
            context.state,
            &binding,
        )? {
            return Ok(StrategyOutcome::Inapplicable(REASON_ALREADY_APPLIED.into()));
        }
    }
    if context.trigger == Trigger::Manual {
        return Ok(StrategyOutcome::Unavailable(
            "manual native compaction requires an admitted physical dispatch template".into(),
        ));
    }
    if context.execution.scope().cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if context.effective.provider != context.target.provider || context.effective.model != context.target.model {
        return Ok(StrategyOutcome::Failed("effective request does not target the selected physical model".into()));
    }
    let Some(canonical_eligible) =
        safe_boundary(context.canonical, context.session_id)
    else {
        return Ok(StrategyOutcome::Inapplicable(
            "no confirmed eligible context boundary for native compaction".into(),
        ));
    };
    let Some(origins) = effective_provenance_prefix(
        context.state,
        context.canonical,
        &context.effective.messages,
        &binding,
    ) else {
        return Ok(StrategyOutcome::Inapplicable(
            "effective request has no stable-ID provenance for native compaction".into(),
        ));
    };
    let Some(covered) = origins_eligible_prefix_len(
        context.canonical,
        canonical_eligible,
        context.state,
        &context.effective.messages,
        &origins,
    ) else {
        return Ok(StrategyOutcome::Inapplicable(
            "no confirmed eligible effective prefix for native compaction".into(),
        ));
    };
    let source = truncated_request(context.effective, covered);
    let result = context.execution.compact_native(context.target, &source).await;
    if context.execution.scope().cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let native = match result {
        Ok(None) => return Ok(StrategyOutcome::Unavailable(REASON_UNSUPPORTED.into())),
        Ok(Some(native)) => native,
        Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
        Err(error) => {
            return Ok(StrategyOutcome::Failed(format!("native compaction failed: {}", error.diagnostic())));
        }
    };
    match validate_stored(
        &native,
        context.canonical,
        context.effective,
        context.target,
        context.state,
        &binding,
    )? {
        true => Ok(StrategyOutcome::Applied(StrategyChange::Native(native))),
        false => Err(error(
            "native compaction binding does not match the confirmed effective prefix",
        )),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        encoded.push_str(&format!("{byte:02x}"));
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ContextConfig;
    use crate::state::ProjectionState;
    use rcode_core::Scope;
    use rcode_protocol::{
        native_continuation_prefix_bytes, AcceptedReplyProof, AgentContextState, AgentId,
        ContextMode, MessageId, NativeContinuationDialect, SessionId, SessionLease,
        ToolCallRequest, ToolCallResult,
    };
    use std::future::Future;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};

    fn user(id: &str, content: impl Into<String>, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::user(content, timestamp_ms);
        message.id = Some(MessageId::new(id));
        message
    }

    fn assistant(
        id: &str,
        content: impl Into<String>,
        tool_calls: Vec<ToolCallRequest>,
        timestamp_ms: u64,
    ) -> DialogMessage {
        let mut message = DialogMessage::assistant(content, tool_calls, timestamp_ms);
        message.id = Some(MessageId::new(id));
        message
    }

    fn system(id: &str, content: impl Into<String>, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::system(content, timestamp_ms);
        message.id = Some(MessageId::new(id));
        message
    }

    fn tool_result_message(
        id: &str,
        result: &ToolCallResult,
        timestamp_ms: u64,
    ) -> DialogMessage {
        let mut message = DialogMessage::tool_result(result, timestamp_ms);
        message.id = Some(MessageId::new(id));
        message
    }

    const TEST_SESSION: &str = "session-1";
    const TEST_AGENT: &str = "session-1.agent-0";

    fn proven(mut message: DialogMessage, input_id: &str) -> DialogMessage {
        let reply_id = message.id.clone().expect("assistant fixture requires an id");
        let proof = AcceptedReplyProof::new(
            SessionId::new(TEST_SESSION),
            AgentId::new(TEST_AGENT),
            reply_id,
            MessageId::new(input_id),
        );
        proof
            .write_to_message(&mut message)
            .expect("assistant fixture must be an accepted reply shape");
        message
    }

    fn binding_for<'a>(
        target: &'a ModelSpec,
        config: &'a serde_json::Value,
    ) -> BindingParams<'a> {
        BindingParams {
            session_id: TEST_SESSION,
            agent_id: TEST_AGENT,
            target,
            config,
        }
    }

    fn replacement_fixture(
        canonical: &[DialogMessage],
        start: usize,
        end: usize,
        target: &ModelSpec,
        config: &serde_json::Value,
    ) -> (ProjectionState, Vec<DialogMessage>) {
        let source = canonical[start..end].to_vec();
        let scope = crate::files::scope_fingerprint(TEST_SESSION, TEST_AGENT);
        let derived_id = crate::files::derived_message_id("prune", scope, &source).unwrap();
        let mut summary = DialogMessage::assistant("summary", Vec::new(), source[0].timestamp_ms);
        summary.id = Some(derived_id.clone());
        let reference = crate::files::replacement_reference(scope, &derived_id, &source).unwrap();
        let source_generation =
            crate::planner::projection::source_generation(&canonical[..end]).unwrap();
        let replacement = crate::state::Replacement {
            reference,
            start,
            end,
            source,
            replacement: vec![summary.clone()],
            strategy: "prune".into(),
            model: target.clone(),
            config: config.clone(),
            session_id: TEST_SESSION.into(),
            agent_id: TEST_AGENT.into(),
            source_generation,
        };
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: None,
        };
        let effective = vec![canonical[0].clone(), summary, canonical[end].clone()];
        (state, effective)
    }

    fn summary_replacement_fixture(
        canonical: &[DialogMessage],
        start: usize,
        end: usize,
        target: &ModelSpec,
        config: &serde_json::Value,
    ) -> (ProjectionState, Vec<DialogMessage>) {
        let source = canonical[start..end].to_vec();
        let scope = crate::files::scope_fingerprint(TEST_SESSION, TEST_AGENT);
        let derived_id = crate::files::derived_message_id(
            crate::planner::SUMMARY_STRATEGY,
            scope,
            &source,
        )
        .unwrap();
        let mut summary = DialogMessage::system("summary", source[0].timestamp_ms);
        summary.id = Some(derived_id.clone());
        let reference = crate::files::replacement_reference(scope, &derived_id, &source).unwrap();
        let source_generation =
            crate::planner::projection::source_generation(&canonical[..end]).unwrap();
        let replacement = crate::state::Replacement {
            reference,
            start,
            end,
            source,
            replacement: vec![summary],
            strategy: crate::planner::SUMMARY_STRATEGY.into(),
            model: target.clone(),
            config: config.clone(),
            session_id: TEST_SESSION.into(),
            agent_id: TEST_AGENT.into(),
            source_generation,
        };
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: None,
        };
        let mut effective = canonical[..start].to_vec();
        effective.extend(state.replacements[0].replacement.iter().cloned());
        effective.extend_from_slice(&canonical[end..]);
        (state, effective)
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => {}
            }
        }
    }

    fn make_request(messages: Vec<DialogMessage>) -> LlmRequest {
        LlmRequest {
            provider: "p".into(),
            model: "m".into(),
            system_prompt: None,
            messages,
            tools: Vec::new(),
            native_tool_appends: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: serde_json::Map::new(),
        }
    }

    fn target() -> ModelSpec {
        ModelSpec::parse("p/m:default").unwrap()
    }

    fn agent_context(session: &SessionId, agent: &AgentId) -> Scope {
        let scope = Scope::new_root(Default::default());
        scope.set_local(&keys::AGENT_CONTEXT, AgentContextState {
            session_id: session.clone(),
            agent_id: agent.clone(),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        });
        scope
    }

    struct FakeLease { session_id: SessionId }

    #[async_trait::async_trait]
    impl SessionLease for FakeLease {
        fn session_id(&self) -> &SessionId { &self.session_id }
        async fn append_message(&self, _: &AgentId, _: DialogMessage) -> CoreResult<()> { Ok(()) }
        async fn load_messages(&self, _: &AgentId) -> CoreResult<Vec<DialogMessage>> { Ok(Vec::new()) }
        async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> { Ok(()) }
        async fn release(&self) -> CoreResult<()> { Ok(()) }
    }

    type CompactReply = Box<dyn Fn(&ModelSpec, &LlmRequest) -> CoreResult<Option<NativeCompaction>> + Send + Sync>;

    struct FakeExecution {
        scope: Scope,
        lease: FakeLease,
        agent: AgentId,
        compact: CompactReply,
    }

    impl FakeExecution {
        fn new(
            scope: Scope,
            session: SessionId,
            agent: AgentId,
            compact: impl Fn(&ModelSpec, &LlmRequest) -> CoreResult<Option<NativeCompaction>> + Send + Sync + 'static,
        ) -> Self {
            Self { scope, lease: FakeLease { session_id: session }, agent, compact: Box::new(compact) }
        }
    }

    #[async_trait::async_trait]
    impl ContextExecution for FakeExecution {
        fn scope(&self) -> &Scope { &self.scope }
        fn lease(&self) -> &dyn SessionLease { &self.lease }
        fn agent_id(&self) -> &AgentId { &self.agent }
        fn resolve_models(&self, _: Option<&str>) -> CoreResult<Vec<ModelSpec>> { Ok(Vec::new()) }
        async fn summarize(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<rcode_protocol::LlmResponse> {
            Err(error("summarize is not used by native strategy tests"))
        }
        async fn compact_native(&self, target: &ModelSpec, request: &LlmRequest) -> CoreResult<Option<NativeCompaction>> {
            (self.compact)(target, request)
        }
        async fn close(self: Box<Self>) -> CoreResult<()> { Ok(()) }
    }

    fn compaction_for(request: &LlmRequest, target: &ModelSpec, payload: serde_json::Value) -> NativeCompaction {
        NativeCompaction {
            version: 1,
            provider: target.provider.clone(),
            model: target.model.clone(),
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "adapter-scope".into(),
            source_prefix: prefix_digest(request, request.messages.len()).unwrap(),
            payload,
        }
    }

    fn empty_fixture<'a>(
        execution: &'a FakeExecution,
        target: &'a ModelSpec,
        canonical: &'a [DialogMessage],
        _request: &'a LlmRequest,
        effective: &'a LlmRequest,
        state: &'a ProjectionState,
        _config: &'a ContextConfig,
        config_value: &'a serde_json::Value,
        session_id: &'a str,
        agent_id: &'a str,
    ) -> StrategyContext<'a> {
        StrategyContext {
            execution,
            config_value,
            target,
            canonical,
            effective,
            session_id,
            agent_id,
            state,
            trigger: Trigger::Automatic,
        }
    }

    #[test]
    fn prefix_digest_matches_protocol_preimage_hash() {
        let req = make_request(vec![user("u-hello", "hello", 1), assistant("a-hi", "hi", Vec::new(), 2)]);
        let bytes = native_continuation_prefix_bytes(&req, 1).unwrap();
        let expected = Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(prefix_digest(&req, 1).unwrap(), expected);
        assert_eq!(expected.len(), 64);
        assert!(expected.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
        assert!(prefix_digest(&req, 3).is_err());
    }

    #[test]
    fn safe_boundary_requires_confirmed_eligible_prefix() {
        let call = || ToolCallRequest { id: "call-1".into(), name: "read".into(), arguments: serde_json::Map::new() };
        let result = ToolCallResult { call_id: "call-1".into(), name: "read".into(), output: "ok".into(), is_error: false, truncated: false, images: Vec::new() };
        // First turn has no accepted reply: the current user prompt is never compacted.
        assert_eq!(safe_boundary(&[user("u-task", "task", 1)], TEST_SESSION), None);
        assert_eq!(safe_boundary(&[], TEST_SESSION), None);
        assert_eq!(safe_boundary(&[tool_result_message("t-orphan", &result, 1)], TEST_SESSION), None);

        // The active turn and its unaccepted tool batch are preserved.
        let current_turn = vec![
            user("u-task", "task", 1),
            proven(assistant("a-done", "done", Vec::new(), 2), "u-task"),
            user("u-next", "next", 3),
            assistant("a-call", "", vec![call()], 4),
            tool_result_message("t-result", &result, 5),
        ];
        assert_eq!(safe_boundary(&current_turn, TEST_SESSION), Some(2));

        // Unanswered consecutive user inputs after the last accepted reply are never inferred.
        let pending = vec![
            user("u-a", "a", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-a"),
            user("u-pending-1", "pending one", 3),
            user("u-pending-2", "pending two", 4),
        ];
        assert_eq!(safe_boundary(&pending, TEST_SESSION), Some(2));

        // Accepted complete ToolCalls confirm the prior input; a later unaccepted tool batch
        // and its results stay protected as a whole.
        let accepted_tool_calls = vec![
            user("u-a", "a", 1),
            proven(assistant("a-read", "", vec![call()], 2), "u-a"),
            tool_result_message("t-read", &result, 3),
            proven(assistant("a-file", "", vec![call()], 4), "t-read"),
            tool_result_message("t-file", &result, 5),
            proven(assistant("a-test", "", vec![call()], 6), "t-file"),
            tool_result_message("t-test", &result, 7),
        ];
        assert_eq!(safe_boundary(&accepted_tool_calls, TEST_SESSION), Some(5));
        assert_eq!(safe_boundary(&accepted_tool_calls[..6], TEST_SESSION), Some(5));

        // Incomplete prior tool history is not settled even with a later proof attempt.
        let incomplete = vec![
            user("u-task", "task", 1),
            assistant("a-call", "", vec![call()], 2),
            user("u-next", "next", 3),
        ];
        assert_eq!(safe_boundary(&incomplete, TEST_SESSION), None);

        // Unresolved outcomes and required evidence stop the contiguous prefix.
        let mut unresolved = tool_result_message("t-unresolved", &result, 3);
        unresolved.extra.insert(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY.to_string(), serde_json::json!(true));
        unresolved.extra.insert(
            rcode_protocol::TOOL_RESULT_OUTCOME_KEY.to_string(),
            serde_json::json!(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN),
        );
        let blocked = vec![
            user("u-task", "task", 1),
            assistant("a-call", "", vec![call()], 2),
            unresolved,
            proven(assistant("a-final", "done", Vec::new(), 4), "t-unresolved"),
        ];
        assert_eq!(safe_boundary(&blocked, TEST_SESSION), None);

        let mut unresolved = tool_result_message("t-unresolved", &result, 4);
        unresolved.extra.insert(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY.to_string(), serde_json::json!(true));
        unresolved.extra.insert(
            rcode_protocol::TOOL_RESULT_OUTCOME_KEY.to_string(),
            serde_json::json!(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN),
        );
        let mixed = vec![
            user("u-task", "task", 1),
            proven(assistant("a-done", "done", Vec::new(), 2), "u-task"),
            assistant("a-call", "", vec![call()], 3),
            unresolved,
            proven(assistant("a-final", "done", Vec::new(), 5), "t-unresolved"),
        ];
        assert_eq!(safe_boundary(&mixed, TEST_SESSION), Some(2));

        // Settled provider continuations are semantic history; pending input after the reply
        // remains outside the confirmed prefix.
        let mut continued = assistant("a-continued", "done", Vec::new(), 2);
        continued.extra.insert(
            rcode_protocol::PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({"id":"resp_1"}),
        );
        let with_continuation = vec![
            user("u-task", "task", 1),
            proven(continued, "u-task"),
            user("u-next", "next", 3),
        ];
        assert_eq!(safe_boundary(&with_continuation, TEST_SESSION), Some(2));

        // Legacy messages without stable identities cannot produce a confirmed prefix.
        let mut legacy = vec![
            user("u-legacy", "legacy", 1),
            proven(assistant("a-legacy", "reply", Vec::new(), 2), "u-legacy"),
        ];
        legacy[0].id = None;
        assert_eq!(safe_boundary(&legacy, TEST_SESSION), None);
    }

    #[test]
    fn execution_binding_requires_consistent_agent_and_session() {
        let session = SessionId::new("session-1");
        let agent = AgentId::new("session-1.agent-0");
        let execution = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), |_, _| Ok(None));
        assert_eq!(
            execution_scope_binding(&execution).unwrap(),
            ScopeBinding { session_id: "session-1".into(), agent_id: "session-1.agent-0".into() }
        );
        let wrong_agent = FakeExecution::new(agent_context(&session, &agent), session.clone(), AgentId::new("other"), |_, _| Ok(None));
        assert!(execution_scope_binding(&wrong_agent).is_err());
        let wrong_session = FakeExecution::new(agent_context(&session, &agent), SessionId::new("other-session"), agent.clone(), |_, _| Ok(None));
        assert!(execution_scope_binding(&wrong_session).is_err());
        let missing_scope = FakeExecution::new(Scope::new_root(Default::default()), session, agent.clone(), |_, _| Ok(None));
        assert_eq!(
            execution_scope_binding(&missing_scope).unwrap(),
            ScopeBinding { session_id: "session-1".into(), agent_id: agent.0 }
        );
    }

    #[test]
    fn compact_sends_only_confirmed_prefix_and_strips_replay_key() {
        let session = SessionId::new(TEST_SESSION);
        let agent = AgentId::new(TEST_AGENT);
        let call = ToolCallRequest { id: "call-1".into(), name: "read".into(), arguments: serde_json::Map::new() };
        let result = ToolCallResult { call_id: "call-1".into(), name: "read".into(), output: "ok".into(), is_error: false, truncated: false, images: Vec::new() };
        let messages = vec![
            user("u-task", "task", 1),
            proven(assistant("a-call", "", vec![call], 2), "u-task"),
            tool_result_message("t-result", &result, 3),
            proven(assistant("a-final", "done", Vec::new(), 4), "t-result"),
            user("u-follow", "follow-up", 5),
        ];
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&seen);
        let execution = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), move |target, req| {
            captured.lock().unwrap().push((target.clone(), req.clone()));
            Ok(Some(compaction_for(req, target, serde_json::json!([{"type":"compacted"}]))))
        });
        let mut effective = make_request(messages.clone());
        effective.extra.insert(NATIVE_COMPACTION_KEY.to_string(), serde_json::json!({"caller":"stale"}));
        let request = make_request(messages.clone());
        let config = ContextConfig::default();
        let config_value = serde_json::json!({});
        let target = target();
        let state = ProjectionState::default();
        let context = empty_fixture(
            &execution, &target, &messages, &request, &effective, &state,
            &config, &config_value, &session.0, &agent.0,
        );
        let outcome = block_on(compact(&context)).unwrap();
        match outcome {
            StrategyOutcome::Applied(StrategyChange::Native(native)) => {
                assert_eq!(native.version, 1);
                assert_eq!(native.provider, "p");
                assert_eq!(native.model, "m");
                assert_eq!(native.source_prefix, prefix_digest(&effective, 4).unwrap());
            }
            other => panic!("expected applied native change, got {}", outcome_label(&other)),
        }
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, target);
        assert_eq!(seen[0].1.messages.len(), 4);
        assert_eq!(seen[0].1.messages[0].content, "task");
        assert_eq!(seen[0].1.messages[3].content, "done");
        assert!(!seen[0].1.extra.contains_key(NATIVE_COMPACTION_KEY));
    }

    fn outcome_label(outcome: &StrategyOutcome) -> &'static str {
        match outcome {
            StrategyOutcome::Applied(_) => "Applied",
            StrategyOutcome::Unavailable(_) => "Unavailable",
            StrategyOutcome::Inapplicable(_) => "Inapplicable",
            StrategyOutcome::Failed(_) => "Failed",
        }
    }

    #[test]
    fn compact_uses_effective_replacement_source_by_stable_ids() {
        let session = SessionId::new(TEST_SESSION);
        let agent = AgentId::new(TEST_AGENT);
        let canonical = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let target = target();
        let config = ContextConfig::default();
        let config_value = serde_json::json!({});
        let (state, effective_messages) =
            replacement_fixture(&canonical, 1, 2, &target, &config_value);
        let effective = make_request(effective_messages);
        let request = make_request(canonical.clone());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&seen);
        let execution = FakeExecution::new(
            agent_context(&session, &agent),
            session.clone(),
            agent.clone(),
            move |target, req| {
                captured.lock().unwrap().push(req.clone());
                Ok(Some(compaction_for(req, target, serde_json::json!([]))))
            },
        );
        let context = empty_fixture(
            &execution,
            &target,
            &canonical,
            &request,
            &effective,
            &state,
            &config,
            &config_value,
            TEST_SESSION,
            TEST_AGENT,
        );
        let outcome = block_on(compact(&context)).unwrap();
        match outcome {
            StrategyOutcome::Applied(StrategyChange::Native(native)) => {
                assert_eq!(native.source_prefix, prefix_digest(&effective, 2).unwrap());
            }
            other => panic!("expected applied native change, got {}", outcome_label(&other)),
        }
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].messages.len(), 2);
        assert_eq!(seen[0].messages[0].content, "one");
        assert_eq!(seen[0].messages[1].content, "summary");
        assert!(seen[0].messages[1].id.as_ref().is_some_and(|id| id.as_str().starts_with("context-prune-")));
    }

    #[test]
    fn compact_skips_valid_existing_native_and_maps_outcomes() {
        let session = SessionId::new("session-1");
        let agent = AgentId::new("session-1.agent-0");
        let messages = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let effective = make_request(messages.clone());
        let request = make_request(messages.clone());
        let target = target();
        let config = ContextConfig::default();
        let config_value = serde_json::json!({});
        let calls = Arc::new(Mutex::new(0usize));
        let captured = Arc::clone(&calls);
        let execution = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), move |target, req| {
            *captured.lock().unwrap() += 1;
            Ok(Some(compaction_for(req, target, serde_json::json!([]))))
        });
        let mut existing = compaction_for(&effective, &target, serde_json::json!([]));
        existing.source_prefix = prefix_digest(&effective, 2).unwrap();
        let state = ProjectionState { logical_start: 0, replacements: Vec::new(), native: Some(existing) };
        let context = empty_fixture(
            &execution, &target, &messages, &request, &effective, &state,
            &config, &config_value, &session.0, &agent.0,
        );
        let outcome = block_on(compact(&context)).unwrap();
        assert_eq!(outcome_label(&outcome), "Inapplicable");
        assert_eq!(*calls.lock().unwrap(), 0);

        let empty_state = ProjectionState::default();
        let mut manual = empty_fixture(
            &execution, &target, &messages, &request, &effective, &empty_state,
            &config, &config_value, &session.0, &agent.0,
        );
        manual.trigger = Trigger::Manual;
        assert_eq!(outcome_label(&block_on(compact(&manual)).unwrap()), "Unavailable");
        assert_eq!(*calls.lock().unwrap(), 0);

        let unsupported = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), |_, _| Ok(None));
        let context = empty_fixture(
            &unsupported, &target, &messages, &request, &effective, &empty_state,
            &config, &config_value, &session.0, &agent.0,
        );
        assert_eq!(outcome_label(&block_on(compact(&context)).unwrap()), "Unavailable");

        let failing = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), |_, _| Err(error("provider down")));
        let context = empty_fixture(
            &failing, &target, &messages, &request, &effective, &empty_state,
            &config, &config_value, &session.0, &agent.0,
        );
        assert_eq!(outcome_label(&block_on(compact(&context)).unwrap()), "Failed");

        let cancelled = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), |_, _| Err(CoreError::Cancelled));
        let context = empty_fixture(
            &cancelled, &target, &messages, &request, &effective, &empty_state,
            &config, &config_value, &session.0, &agent.0,
        );
        assert!(matches!(block_on(compact(&context)), Err(CoreError::Cancelled)));
    }

    #[test]
    fn compact_rejects_mismatched_bindings_terminally() {
        let session = SessionId::new("session-1");
        let agent = AgentId::new("session-1.agent-0");
        let messages = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let effective = make_request(messages.clone());
        let request = make_request(messages.clone());
        let target = target();
        let config = ContextConfig::default();
        let config_value = serde_json::json!({});
        let state = ProjectionState::default();

        let bads: [fn(&mut NativeCompaction); 6] = [
            |value| value.version = 2,
            |value| value.provider = "other".into(),
            |value| value.model = "other".into(),
            |value| value.scope = String::new(),
            |value| value.source_prefix = "0".repeat(64),
            |value| value.source_prefix = "not-hex".into(),
        ];
        for mutate in bads {
            let execution = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), move |target, req| {
                let mut value = compaction_for(req, target, serde_json::json!([]));
                mutate(&mut value);
                Ok(Some(value))
            });
            let context = empty_fixture(
                &execution, &target, &messages, &request, &effective, &state,
                &config, &config_value, &session.0, &agent.0,
            );
            let failure = block_on(compact(&context))
                .err()
                .expect("native binding mismatch must be a terminal error");
            let diagnostic = failure.diagnostic().to_string();
            assert!(
                diagnostic
                    .contains("native compaction binding does not match the confirmed effective prefix"),
                "unexpected failure: {diagnostic}"
            );
        }

        // Ordinary provider failures remain an ordinary Failed outcome for fallback.
        let failing = FakeExecution::new(
            agent_context(&session, &agent),
            session.clone(),
            agent.clone(),
            |_, _| Err(error("provider down")),
        );
        let context = empty_fixture(
            &failing, &target, &messages, &request, &effective, &state,
            &config, &config_value, &session.0, &agent.0,
        );
        assert_eq!(outcome_label(&block_on(compact(&context)).unwrap()), "Failed");

        let execution = FakeExecution::new(agent_context(&session, &agent), session.clone(), agent.clone(), |_, _| Ok(None));
        let context = empty_fixture(
            &execution, &target, &messages, &request, &effective, &state,
            &config, &config_value, "other-session", &agent.0,
        );
        assert!(block_on(compact(&context)).is_err());

        let no_boundary = vec![
            assistant("a-orphan", "", vec![ToolCallRequest { id: "call-1".into(), name: "read".into(), arguments: serde_json::Map::new() }], 1),
            tool_result_message("t-orphan", &ToolCallResult { call_id: "call-1".into(), name: "read".into(), output: "ok".into(), is_error: false, truncated: false, images: Vec::new() }, 2),
        ];
        let effective = make_request(no_boundary.clone());
        let request = make_request(no_boundary.clone());
        let context = empty_fixture(
            &execution, &target, &no_boundary, &request, &effective, &state,
            &config, &config_value, &session.0, &agent.0,
        );
        assert_eq!(outcome_label(&block_on(compact(&context)).unwrap()), "Inapplicable");

        execution.scope.cancel();
        let context = empty_fixture(
            &execution, &target, &messages, &request, &effective, &state,
            &config, &config_value, &session.0, &agent.0,
        );
        assert!(matches!(block_on(compact(&context)), Err(CoreError::Cancelled)));
    }

    #[test]
    fn validate_stored_accepts_matching_binding_and_rejects_mismatch() {
        let messages = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let effective = make_request(messages.clone());
        let target = target();
        let config_value = serde_json::json!({});
        let state = ProjectionState::default();
        let binding = binding_for(&target, &config_value);
        let mut native = compaction_for(&effective, &target, serde_json::json!([{"type":"compacted"}]));
        native.source_prefix = prefix_digest(&effective, 2).unwrap();
        assert!(validate_stored(&native, &messages, &effective, &target, &state, &binding).unwrap());

        // Private runtime metadata on canonical messages is masked before comparison.
        let mut masked_canonical = messages.clone();
        masked_canonical[1].extra.insert(
            rcode_protocol::THINKING_DISPLAY_KEY.to_string(),
            serde_json::json!({"content":"private"}),
        );
        assert!(validate_stored(&native, &masked_canonical, &effective, &target, &state, &binding).unwrap());
        let mut continuation_canonical = messages.clone();
        continuation_canonical[1].extra.insert(
            rcode_protocol::PROVIDER_CONTINUATION_KEY.to_string(),
            serde_json::json!({"id":"resp_1"}),
        );
        assert!(validate_stored(&native, &continuation_canonical, &effective, &target, &state, &binding).unwrap());

        // Hook-edited effective content with surviving stable IDs is valid effective source.
        let mut edited_effective = effective.clone();
        edited_effective.messages[0].content = "hooked".into();
        let mut edited_native = native.clone();
        edited_native.source_prefix = prefix_digest(&edited_effective, 2).unwrap();
        assert!(validate_stored(&edited_native, &messages, &edited_effective, &target, &state, &binding).unwrap());

        // Validated derived replacements map through their ordered source IDs.
        let (replacement_state, replacement_messages) =
            replacement_fixture(&messages, 1, 2, &target, &config_value);
        let replacement_effective = make_request(replacement_messages);
        let mut replacement_native = native.clone();
        replacement_native.source_prefix = prefix_digest(&replacement_effective, 2).unwrap();
        assert!(validate_stored(&replacement_native, &messages, &replacement_effective, &target, &replacement_state, &binding).unwrap());
        let pending_replacement_native = NativeCompaction {
            source_prefix: prefix_digest(&replacement_effective, 3).unwrap(),
            ..replacement_native.clone()
        };
        assert!(!validate_stored(&pending_replacement_native, &messages, &replacement_effective, &target, &replacement_state, &binding).unwrap());

        // Stale native state covering pending unanswered input is withheld.
        let pending_native = NativeCompaction {
            source_prefix: prefix_digest(&effective, 3).unwrap(),
            ..native.clone()
        };
        assert!(!validate_stored(&pending_native, &messages, &effective, &target, &state, &binding).unwrap());

        // Unknown or forged effective identities cannot prove canonical lineage.
        let mut forged = effective.clone();
        forged.messages[0].id = Some(MessageId::new("forged-id"));
        let forged_native = NativeCompaction {
            source_prefix: prefix_digest(&forged, 2).unwrap(),
            ..native.clone()
        };
        assert!(!validate_stored(&forged_native, &messages, &forged, &target, &state, &binding).unwrap());

        // Legacy canonical messages without identities are withheld.
        let mut legacy = messages.clone();
        legacy[1].id = None;
        assert!(!validate_stored(&native, &legacy, &effective, &target, &state, &binding).unwrap());

        // History with only System/User context has no eligible advanced unit.
        let only_context = vec![
            user("u-one", "one", 1),
            user("u-current-only", "current", 2),
        ];
        let context_effective = make_request(only_context.clone());
        let mut context_native = compaction_for(&context_effective, &target, serde_json::json!([]));
        context_native.source_prefix = prefix_digest(&context_effective, 1).unwrap();
        assert!(!validate_stored(&context_native, &only_context, &context_effective, &target, &state, &binding).unwrap());

        let wrong_target = ModelSpec::parse("p/other:default").unwrap();
        assert!(!validate_stored(&native, &messages, &effective, &wrong_target, &state, &binding).unwrap());
        let wrong_provider = ModelSpec::parse("other/m:default").unwrap();
        assert!(!validate_stored(&native, &messages, &effective, &wrong_provider, &state, &binding).unwrap());

        let mut version = native.clone();
        version.version = 2;
        assert!(!validate_stored(&version, &messages, &effective, &target, &state, &binding).unwrap());
        let mut provider = native.clone();
        provider.provider = "other".into();
        assert!(!validate_stored(&provider, &messages, &effective, &target, &state, &binding).unwrap());
        let mut model = native.clone();
        model.model = "other".into();
        assert!(!validate_stored(&model, &messages, &effective, &target, &state, &binding).unwrap());
        let mut scope = native.clone();
        scope.scope = String::new();
        assert!(!validate_stored(&scope, &messages, &effective, &target, &state, &binding).unwrap());
        let mut prefix = native.clone();
        prefix.source_prefix = "0".repeat(64);
        assert!(!validate_stored(&prefix, &messages, &effective, &target, &state, &binding).unwrap());
        let mut malformed = native.clone();
        malformed.source_prefix = "not-hex".into();
        assert!(!validate_stored(&malformed, &messages, &effective, &target, &state, &binding).unwrap());

        let mut drifted = effective.clone();
        drifted.messages[0].content = "changed".into();
        assert!(!validate_stored(&native, &messages, &drifted, &target, &state, &binding).unwrap());

        let mut config_changed = effective.clone();
        config_changed.system_prompt = Some("different".into());
        assert!(!validate_stored(&native, &messages, &config_changed, &target, &state, &binding).unwrap());

        assert!(!validate_stored(&native, &[], &effective, &target, &state, &binding).unwrap());
        let invalid_canonical = vec![tool_result_message(
            "t-invalid",
            &ToolCallResult { call_id: "call-1".into(), name: "read".into(), output: "ok".into(), is_error: false, truncated: false, images: Vec::new() },
            1,
        )];
        assert!(!validate_stored(&native, &invalid_canonical, &effective, &target, &state, &binding).unwrap());
    }

    #[test]
    fn validate_stored_enforces_confirmed_boundary_and_stable_identity_provenance() {
        let call = ToolCallRequest { id: "call-1".into(), name: "read".into(), arguments: serde_json::Map::new() };
        let result = ToolCallResult { call_id: "call-1".into(), name: "read".into(), output: "ok".into(), is_error: false, truncated: false, images: Vec::new() };
        let messages = vec![
            user("u-task", "task", 1),
            proven(assistant("a-call", "", vec![call], 2), "u-task"),
            tool_result_message("t-result", &result, 3),
            proven(assistant("a-final", "done", Vec::new(), 4), "t-result"),
            user("u-current", "current", 5),
        ];
        let effective = make_request(messages.clone());
        let target = target();
        let config_value = serde_json::json!({});
        let state = ProjectionState::default();
        let binding = binding_for(&target, &config_value);
        let full_prefix = NativeCompaction {
            version: 1,
            provider: target.provider.clone(),
            model: target.model.clone(),
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "adapter-scope".into(),
            source_prefix: prefix_digest(&effective, 5).unwrap(),
            payload: serde_json::json!([]),
        };
        // Covering pending unanswered input is rejected.
        assert!(!validate_stored(&full_prefix, &messages, &effective, &target, &state, &binding).unwrap());

        let settled = NativeCompaction {
            source_prefix: prefix_digest(&effective, 4).unwrap(),
            ..full_prefix.clone()
        };
        assert!(validate_stored(&settled, &messages, &effective, &target, &state, &binding).unwrap());

        // An accepted ToolCalls reply without a later accepted reply cannot settle its batch.
        let active_messages = messages[..3].to_vec();
        let active_effective = make_request(active_messages.clone());
        let active_native = NativeCompaction {
            source_prefix: prefix_digest(&active_effective, 3).unwrap(),
            ..full_prefix.clone()
        };
        assert!(!validate_stored(&active_native, &active_messages, &active_effective, &target, &state, &binding).unwrap());

        // Required unresolved evidence inside the confirmed range stops eligibility before it.
        let mut unresolved_messages = messages.clone();
        unresolved_messages[2].extra.insert(rcode_protocol::TOOL_RESULT_IS_ERROR_KEY.to_string(), serde_json::json!(true));
        unresolved_messages[2].extra.insert(
            rcode_protocol::TOOL_RESULT_OUTCOME_KEY.to_string(),
            serde_json::json!(rcode_protocol::TOOL_RESULT_OUTCOME_UNKNOWN),
        );
        let unresolved_effective = make_request(unresolved_messages.clone());
        let unresolved_native = NativeCompaction {
            source_prefix: prefix_digest(&unresolved_effective, 4).unwrap(),
            ..full_prefix.clone()
        };
        assert!(!validate_stored(&unresolved_native, &unresolved_messages, &unresolved_effective, &target, &state, &binding).unwrap());

        // Hook-edited effective content with stable IDs is accepted bindable effective source.
        let mut edited = effective.clone();
        edited.messages[0].content = "hooked".into();
        let edited_native = NativeCompaction {
            source_prefix: prefix_digest(&edited, 4).unwrap(),
            ..full_prefix.clone()
        };
        assert!(validate_stored(&edited_native, &messages, &edited, &target, &state, &binding).unwrap());

        // Unknown/forged effective IDs are rejected even when prefix digests match.
        let mut forged = effective.clone();
        forged.messages[0].id = Some(MessageId::new("forged-id"));
        let forged_native = NativeCompaction {
            source_prefix: prefix_digest(&forged, 4).unwrap(),
            ..full_prefix.clone()
        };
        assert!(!validate_stored(&forged_native, &messages, &forged, &target, &state, &binding).unwrap());

        // Legacy canonical identity loss invalidates the confirmed source proof.
        let mut legacy = messages.clone();
        legacy[0].id = None;
        assert!(!validate_stored(&settled, &legacy, &effective, &target, &state, &binding).unwrap());

        // Canonical history with no accepted reply cannot validate an effective match.
        let canonical_only = vec![user("u-task", "task", 1)];
        assert!(!validate_stored(&settled, &canonical_only, &effective, &target, &state, &binding).unwrap());
    }

    #[test]
    fn validate_stored_accepts_confirmed_system_summary_and_preserves_suffix() {
        let canonical = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let target = target();
        let config_value = serde_json::json!({});
        let binding = binding_for(&target, &config_value);
        let (state, effective_messages) =
            summary_replacement_fixture(&canonical, 0, 2, &target, &config_value);
        assert_eq!(effective_messages[0].role, Role::System);
        let effective = make_request(effective_messages);
        let summary_native = NativeCompaction {
            version: 1,
            provider: target.provider.clone(),
            model: target.model.clone(),
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "adapter-scope".into(),
            source_prefix: prefix_digest(&effective, 1).unwrap(),
            payload: serde_json::json!([]),
        };
        assert!(validate_stored(&summary_native, &canonical, &effective, &target, &state, &binding).unwrap());

        // The unanswered suffix stays outside the confirmed summary prefix.
        let including_suffix = NativeCompaction {
            source_prefix: prefix_digest(&effective, 2).unwrap(),
            ..summary_native.clone()
        };
        assert!(!validate_stored(&including_suffix, &canonical, &effective, &target, &state, &binding).unwrap());

        // Provider and model compatibility checks still apply.
        let wrong_provider = ModelSpec::parse("other/m:default").unwrap();
        assert!(!validate_stored(&summary_native, &canonical, &effective, &wrong_provider, &state, &binding).unwrap());
        let wrong_model = ModelSpec::parse("p/other:default").unwrap();
        assert!(!validate_stored(&summary_native, &canonical, &effective, &wrong_model, &state, &binding).unwrap());
    }

    #[test]
    fn validate_stored_rejects_ordinary_system_only_prefixes() {
        let target = target();
        let config_value = serde_json::json!({});
        let binding = binding_for(&target, &config_value);
        let canonical = vec![
            system("s-one", "system instructions", 1),
            user("u-one", "one", 2),
            proven(assistant("a-reply", "reply", Vec::new(), 3), "u-one"),
            user("u-current", "current", 4),
        ];
        let effective = make_request(canonical.clone());
        let state = ProjectionState::default();
        let native = NativeCompaction {
            version: 1,
            provider: target.provider.clone(),
            model: target.model.clone(),
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "adapter-scope".into(),
            source_prefix: prefix_digest(&effective, 1).unwrap(),
            payload: serde_json::json!([]),
        };
        assert!(!validate_stored(&native, &canonical, &effective, &target, &state, &binding).unwrap());
        let without_assistant = NativeCompaction {
            source_prefix: prefix_digest(&effective, 2).unwrap(),
            ..native.clone()
        };
        assert!(!validate_stored(&without_assistant, &canonical, &effective, &target, &state, &binding).unwrap());
        let progressed = NativeCompaction {
            source_prefix: prefix_digest(&effective, 3).unwrap(),
            ..native.clone()
        };
        assert!(validate_stored(&progressed, &canonical, &effective, &target, &state, &binding).unwrap());

        // A validated system-role summary whose source has no confirmed assistant is not progress.
        let canonical = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let (state, effective_messages) =
            summary_replacement_fixture(&canonical, 0, 1, &target, &config_value);
        assert_eq!(effective_messages[0].role, Role::System);
        let effective = make_request(effective_messages);
        let summary_native = NativeCompaction {
            source_prefix: prefix_digest(&effective, 1).unwrap(),
            ..native
        };
        assert!(!validate_stored(&summary_native, &canonical, &effective, &target, &state, &binding).unwrap());
    }

    #[test]
    fn compact_accepts_confirmed_system_summary_prefix_and_keeps_suffix() {
        let session = SessionId::new(TEST_SESSION);
        let agent = AgentId::new(TEST_AGENT);
        let canonical = vec![
            user("u-one", "one", 1),
            proven(assistant("a-reply", "reply", Vec::new(), 2), "u-one"),
            user("u-current", "current", 3),
        ];
        let target = target();
        let config = ContextConfig::default();
        let config_value = serde_json::json!({});
        let (state, effective_messages) =
            summary_replacement_fixture(&canonical, 0, 2, &target, &config_value);
        assert_eq!(effective_messages[0].role, Role::System);
        let effective = make_request(effective_messages);
        let request = make_request(canonical.clone());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&seen);
        let execution = FakeExecution::new(
            agent_context(&session, &agent),
            session.clone(),
            agent.clone(),
            move |target, req| {
                captured.lock().unwrap().push(req.clone());
                Ok(Some(compaction_for(req, target, serde_json::json!([]))))
            },
        );
        let context = empty_fixture(
            &execution,
            &target,
            &canonical,
            &request,
            &effective,
            &state,
            &config,
            &config_value,
            &session.0,
            &agent.0,
        );
        let outcome = block_on(compact(&context)).unwrap();
        match outcome {
            StrategyOutcome::Applied(StrategyChange::Native(native)) => {
                assert_eq!(native.source_prefix, prefix_digest(&effective, 1).unwrap());
            }
            other => panic!("expected applied native change, got {}", outcome_label(&other)),
        }
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].messages.len(), 1);
        assert_eq!(seen[0].messages[0].role, Role::System);
        assert_eq!(seen[0].messages[0].content, "summary");
    }
}
