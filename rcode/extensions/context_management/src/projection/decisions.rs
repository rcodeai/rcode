//! Deterministic projection decision staging (`CTX-API-03`, `PROTO-API-14`).
//!
//! Decisions describe only validated projection units by scoped source references. They never
//! carry message text, tool arguments or native payloads and never assign aggregate usage to a
//! unit, so `token_delta` stays unknown. Native coverage is derived solely from the verified
//! source-prefix provenance, never from opaque provider bytes.

use super::{
    effective_prefix_origins, message_identity, next_unit_end, protected_unit_reason,
    EffectiveOrigin,
};
use crate::files;
use crate::planner::{native, BindingParams};
use crate::state::ProjectionState;
use rcode_protocol::{
    ContextDecision, ContextDecisionAction, ContextDecisionReason, ContextExecution,
    DialogMessage, LlmRequest, ModelSpec, NativeCompaction,
};
use std::collections::HashSet;

fn replacement_reason(strategy: &str) -> ContextDecisionReason {
    if strategy == crate::planner::SUMMARY_STRATEGY {
        ContextDecisionReason::Summary
    } else if strategy == crate::planner::summary::HANDOFF {
        ContextDecisionReason::Handoff
    } else if strategy == crate::planner::strategies::PRUNE {
        ContextDecisionReason::Pruned
    } else if strategy == crate::planner::NATIVE_STRATEGY {
        ContextDecisionReason::Native
    } else {
        ContextDecisionReason::Other
    }
}

fn unit_refs(canonical: &[DialogMessage], scope: u64, start: usize, end: usize) -> Vec<String> {
    let mut refs = Vec::with_capacity(end.saturating_sub(start));
    for index in start..end {
        match files::source_ref(canonical, scope, index) {
            Ok(reference) => refs.push(reference),
            Err(_) => return Vec::new(),
        }
    }
    refs
}

fn replacement_applies(
    replacement: &crate::state::Replacement,
    canonical: &[DialogMessage],
    logical_start: usize,
    binding: &BindingParams<'_>,
) -> bool {
    if replacement.session_id.as_str() != binding.session_id
        || replacement.agent_id.as_str() != binding.agent_id
        || &replacement.model != binding.target
        || !crate::config::binding_config_matches(&replacement.config, binding.config)
    {
        return false;
    }
    if replacement.start >= replacement.end
        || replacement.end > canonical.len()
        || replacement.end < logical_start
        || replacement.source.len() != replacement.end - replacement.start
    {
        return false;
    }
    let source = &canonical[replacement.start..replacement.end];
    replacement.source.as_slice() == source
}

fn included_flags(canonical: &[DialogMessage], effective: &[DialogMessage]) -> Vec<bool> {
    let effective_ids: HashSet<&str> = effective
        .iter()
        .filter_map(message_identity)
        .map(|id| id.as_str())
        .collect();
    canonical
        .iter()
        .map(|message| {
            message_identity(message)
                .is_some_and(|id| effective_ids.contains(id.as_str()))
        })
        .collect()
}

/// Verified canonical indices covered by the provider-native replay prefix.
///
/// Returns `None` when the layer does not bind the exact current provider, model, dialect, scope
/// and effective source-prefix provenance; payload bytes are never inspected.
fn native_covered_indices(
    layer: &NativeCompaction,
    canonical: &[DialogMessage],
    effective: &[DialogMessage],
    state: &ProjectionState,
    request: &LlmRequest,
    target: &ModelSpec,
    binding: &BindingParams<'_>,
) -> Option<Vec<usize>> {
    let mut effective_request = request.clone();
    effective_request.messages = effective.to_vec();
    let boundary = native::validated_boundary(
        layer,
        canonical,
        &effective_request,
        target,
        state,
        binding,
    )
    .ok()
    .flatten()?;
    if boundary == 0 || boundary > effective.len() {
        return None;
    }
    let origins = effective_prefix_origins(
        state,
        canonical,
        &effective[..boundary],
        binding,
    )
    .ok()?;
    if origins.len() != boundary {
        return None;
    }
    let mut indices = Vec::new();
    for origin in origins {
        if let EffectiveOrigin::Canonical { canonical_index, .. } = origin {
            if canonical_index < canonical.len() {
                indices.push(canonical_index);
            }
        }
    }
    Some(indices)
}

/// Computes ordered source-unit decisions for one final, already validated projection.
pub(crate) fn compute(
    canonical: &[DialogMessage],
    effective: &[DialogMessage],
    state: &ProjectionState,
    native: Option<&NativeCompaction>,
    request: &LlmRequest,
    target: &ModelSpec,
    binding: &BindingParams<'_>,
) -> Vec<ContextDecision> {
    let scope = files::scope_fingerprint(binding.session_id, binding.agent_id);
    let mut replacement_reasons: Vec<Option<ContextDecisionReason>> = vec![None; canonical.len()];
    for replacement in &state.replacements {
        if !replacement_applies(replacement, canonical, state.logical_start, binding) {
            continue;
        }
        let reason = replacement_reason(&replacement.strategy);
        for index in replacement.start..replacement.end.min(canonical.len()) {
            replacement_reasons[index] = Some(reason);
        }
    }
    let mut native_covered = vec![false; canonical.len()];
    if let Some(layer) = native {
        if let Some(indices) = native_covered_indices(
            layer, canonical, effective, state, request, target, binding,
        ) {
            for index in indices {
                if replacement_reasons
                    .get(index)
                    .is_some_and(|reason| reason.is_none())
                {
                    native_covered[index] = true;
                }
            }
        }
    }
    let included = included_flags(canonical, effective);
    let mut decisions = Vec::new();
    let mut start = 0usize;
    while start < canonical.len() {
        let end = next_unit_end(canonical, start).clamp(start + 1, canonical.len());
        let has_identity = (start..end)
            .all(|index| message_identity(&canonical[index]).is_some());
        if !has_identity {
            // Missing stable identities cannot prove attribution without content or positional
            // guessing; report the whole affected unit as unknown with no source references.
            decisions.push(ContextDecision {
                refs: Vec::new(),
                action: ContextDecisionAction::Unknown,
                reason: ContextDecisionReason::Other,
                token_delta: None,
            });
            start = end;
            continue;
        }
        let refs = unit_refs(canonical, scope, start, end);
        let protected = protected_unit_reason(canonical, start, end).is_some();
        let mut replacement: Option<ContextDecisionReason> = None;
        let mut all_replaced = true;
        for index in start..end {
            match replacement_reasons[index] {
                Some(reason) => match replacement {
                    None => replacement = Some(reason),
                    Some(existing) if existing == reason => {}
                    Some(_) => replacement = Some(ContextDecisionReason::Other),
                },
                None => {
                    all_replaced = false;
                    break;
                }
            }
        }
        let all_included = (start..end).all(|index| included[index]);
        let (action, reason) = if protected && all_included {
            (ContextDecisionAction::Included, ContextDecisionReason::Protected)
        } else if all_replaced {
            (
                ContextDecisionAction::Replaced,
                replacement.unwrap_or(ContextDecisionReason::Other),
            )
        } else if (start..end).all(|index| native_covered[index]) {
            (ContextDecisionAction::Replaced, ContextDecisionReason::Native)
        } else if all_included {
            (ContextDecisionAction::Included, ContextDecisionReason::Retained)
        } else {
            (ContextDecisionAction::Omitted, ContextDecisionReason::Omitted)
        };
        decisions.push(ContextDecision {
            refs,
            action,
            reason,
            token_delta: None,
        });
        start = end;
    }
    decisions
}

/// Stages decisions on the execution only for a final successful projection.
pub(crate) fn stage(
    execution: &dyn ContextExecution,
    canonical: &[DialogMessage],
    effective: &[DialogMessage],
    state: &ProjectionState,
    native: Option<&NativeCompaction>,
    request: &LlmRequest,
    target: &ModelSpec,
    binding: &BindingParams<'_>,
) {
    let decisions = compute(canonical, effective, state, native, request, target, binding);
    execution.stage_decisions(decisions);
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{apply, source_generation};
    use crate::state::Replacement;
    use rcode_protocol::{
        AcceptedReplyProof, AgentId, MessageId, NativeContinuationDialect, SessionId,
        ToolCallRequest, ToolCallResult, TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY,
        TOOL_RESULT_OUTCOME_UNKNOWN,
    };
    use serde_json::json;

    const SESSION: &str = "session-1";
    const AGENT: &str = "session-1.agent-0";

    fn target() -> ModelSpec {
        ModelSpec::parse("p/m:default").unwrap()
    }

    fn binding<'a>(target: &'a ModelSpec, config: &'a serde_json::Value) -> BindingParams<'a> {
        BindingParams {
            session_id: SESSION,
            agent_id: AGENT,
            target,
            config,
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

    fn system(id: &str, content: impl Into<String>) -> DialogMessage {
        let mut message = DialogMessage::system(content, 0);
        message.id = Some(MessageId::new(id));
        message
    }

    fn user(id: &str, content: impl Into<String>) -> DialogMessage {
        let mut message = DialogMessage::user(content, 1);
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

    fn tool_result(id: &str, call_id: &str, output: &str, timestamp_ms: u64) -> DialogMessage {
        let mut message = DialogMessage::tool_result(
            &ToolCallResult {
                call_id: call_id.into(),
                name: "read".into(),
                output: output.into(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            timestamp_ms,
        );
        message.id = Some(MessageId::new(id));
        message
    }

    fn call(id: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.into(),
            name: "read".into(),
            arguments: serde_json::Map::new(),
        }
    }

    fn proven(mut message: DialogMessage, input_id: &str) -> DialogMessage {
        let reply_id = message.id.clone().expect("assistant fixture requires an id");
        let proof = AcceptedReplyProof::new(
            SessionId::new(SESSION),
            AgentId::new(AGENT),
            reply_id,
            MessageId::new(input_id),
        );
        proof.write_to_message(&mut message).unwrap();
        message
    }

    fn tool_history() -> Vec<DialogMessage> {
        vec![
            system("sys", "system prompt"),
            user("u1", "SECRET_USER_TEXT"),
            assistant(
                "a1",
                "SECRET_ASSISTANT_TEXT",
                vec![call("call-1"), call("call-2")],
                2,
            ),
            tool_result("t1", "call-1", "first result", 3),
            tool_result("t2", "call-2", "SECRET_TOOL_RESULT", 4),
            assistant("a2", "SECRET_FINAL_TEXT", Vec::new(), 5),
        ]
    }

    fn replacement_for(
        canonical: &[DialogMessage],
        start: usize,
        end: usize,
        strategy: &str,
    ) -> Replacement {
        let source = canonical[start..end].to_vec();
        let scope = files::scope_fingerprint(SESSION, AGENT);
        let derived_id = files::derived_message_id(strategy, scope, &source).unwrap();
        let mut marker = DialogMessage::system("[replacement]", canonical[start].timestamp_ms);
        marker.id = Some(derived_id.clone());
        let reference = files::replacement_reference(scope, &derived_id, &source).unwrap();
        Replacement {
            reference,
            start,
            end,
            source,
            replacement: vec![marker],
            strategy: strategy.into(),
            model: target(),
            config: json!({}),
            session_id: SESSION.into(),
            agent_id: AGENT.into(),
            source_generation: source_generation(&canonical[..end]).unwrap(),
        }
    }

    #[test]
    fn identical_legacy_messages_are_unknown_when_only_one_is_retained() {
        let mut first = DialogMessage::user("identical legacy text", 1);
        first.id = None;
        let mut second = DialogMessage::user("identical legacy text", 1);
        second.id = None;
        let canonical = vec![first.clone(), second];
        let effective = vec![first];
        let request = make_request(effective.clone());
        let target = target();
        let config = json!({});
        let binding = binding(&target, &config);
        let state = ProjectionState::default();
        let decisions = compute(&canonical, &effective, &state, None, &request, &target, &binding);
        assert_eq!(decisions.len(), 2);
        assert!(decisions
            .iter()
            .all(|decision| decision.action == ContextDecisionAction::Unknown));
        assert!(decisions
            .iter()
            .all(|decision| decision.reason == ContextDecisionReason::Other));
        assert!(decisions.iter().all(|decision| decision.refs.is_empty()));
        assert!(decisions
            .iter()
            .all(|decision| decision.token_delta.is_none()));
    }

    #[test]
    fn inclusion_groups_complete_tool_batch_and_stays_deterministic_and_payload_free() {
        let canonical = tool_history();
        let effective = canonical.clone();
        let request = make_request(canonical.clone());
        let target = target();
        let config = json!({});
        let binding = binding(&target, &config);
        let state = ProjectionState::default();
        let before = serde_json::to_string(&canonical).unwrap();
        let decisions = compute(&canonical, &effective, &state, None, &request, &target, &binding);
        assert_eq!(serde_json::to_string(&canonical).unwrap(), before);
        assert_eq!(decisions, compute(&canonical, &effective, &state, None, &request, &target, &binding));
        assert_eq!(decisions.len(), 4, "tool batch must stay one unit");
        let scope = files::scope_fingerprint(SESSION, AGENT);
        let tool_refs = (2..5)
            .map(|index| files::source_ref(&canonical, scope, index).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(decisions[2].refs, tool_refs);
        assert_eq!(decisions[2].action, ContextDecisionAction::Included);
        assert_eq!(decisions[2].reason, ContextDecisionReason::Retained);
        assert!(decisions
            .iter()
            .all(|decision| decision.action == ContextDecisionAction::Included));
        assert!(decisions
            .iter()
            .all(|decision| decision.token_delta.is_none()));
        let wire = serde_json::to_string(&decisions).unwrap();
        assert!(!wire.contains("SECRET_"), "decisions must not disclose payloads");
    }

    #[test]
    fn protected_unit_is_marked_protected_with_its_complete_tool_group() {
        let mut canonical = tool_history();
        canonical[4]
            .extra
            .insert(TOOL_RESULT_OUTCOME_KEY.into(), json!(TOOL_RESULT_OUTCOME_UNKNOWN));
        canonical[4]
            .extra
            .insert(TOOL_RESULT_IS_ERROR_KEY.into(), json!(true));
        let effective = canonical.clone();
        let request = make_request(canonical.clone());
        let target = target();
        let config = json!({});
        let binding = binding(&target, &config);
        let state = ProjectionState::default();
        let decisions = compute(&canonical, &effective, &state, None, &request, &target, &binding);
        assert_eq!(decisions.len(), 4);
        assert_eq!(decisions[2].action, ContextDecisionAction::Included);
        assert_eq!(decisions[2].reason, ContextDecisionReason::Protected);
        assert_eq!(decisions[2].refs.len(), 3);

        // Even a stale layer claiming the protected batch cannot project it away.
        let claimed = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement_for(
                &canonical,
                2,
                5,
                crate::planner::SUMMARY_STRATEGY,
            )],
            native: None,
        };
        let decisions = compute(&canonical, &effective, &claimed, None, &request, &target, &binding);
        assert_eq!(decisions[2].action, ContextDecisionAction::Included);
        assert_eq!(decisions[2].reason, ContextDecisionReason::Protected);
    }

    #[test]
    fn omission_reports_each_omitted_whole_unit_once() {
        let canonical = tool_history();
        let effective = canonical[..2].to_vec();
        let request = make_request(canonical.clone());
        let target = target();
        let config = json!({});
        let binding = binding(&target, &config);
        let state = ProjectionState::default();
        let decisions = compute(&canonical, &effective, &state, None, &request, &target, &binding);
        assert_eq!(decisions.len(), 4);
        assert_eq!(decisions[0].action, ContextDecisionAction::Included);
        assert_eq!(decisions[1].action, ContextDecisionAction::Included);
        assert_eq!(decisions[2].action, ContextDecisionAction::Omitted);
        assert_eq!(decisions[2].reason, ContextDecisionReason::Omitted);
        assert_eq!(decisions[2].refs.len(), 3);
        assert_eq!(decisions[3].action, ContextDecisionAction::Omitted);
        assert_eq!(decisions[3].refs.len(), 1);
    }

    #[test]
    fn replacement_marks_the_complete_replaced_unit_with_strategy_reason() {
        let canonical = tool_history();
        let replacement = replacement_for(&canonical, 2, 5, crate::planner::SUMMARY_STRATEGY);
        let marker = replacement.replacement[0].clone();
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: None,
        };
        let target = target();
        let config = json!({});
        let disabled_config = json!({"triggers": []});
        let disabled_binding = binding(&target, &disabled_config);
        let binding = binding(&target, &config);
        let effective = apply(&state, &canonical.clone(), &binding).unwrap();
        assert_eq!(effective[2], marker);
        let request = make_request(canonical.clone());
        let decisions = compute(&canonical, &effective, &state, None, &request, &target, &binding);
        assert_eq!(decisions.len(), 4);
        assert_eq!(decisions[2].action, ContextDecisionAction::Replaced);
        assert_eq!(decisions[2].reason, ContextDecisionReason::Summary);
        assert_eq!(decisions[2].refs.len(), 3);
        assert!(decisions.iter().all(|decision| decision.token_delta.is_none()));

        assert_eq!(
            compute(
                &canonical,
                &effective,
                &state,
                None,
                &request,
                &target,
                &disabled_binding
            ),
            decisions
        );
    }

    #[test]
    fn native_coverage_requires_verified_provenance_and_never_reads_payload() {
        let canonical = vec![
            user("u1", "first"),
            proven(assistant("a1", "answer", Vec::new(), 2), "u1"),
            user("u2", "current"),
            assistant("a2", "later", Vec::new(), 4),
        ];
        let target = target();
        let config = json!({});
        let binding = binding(&target, &config);
        let request = make_request(canonical.clone());
        let source_prefix = native::prefix_digest(&request, 2).unwrap();
        let layer = NativeCompaction {
            version: 1,
            provider: "p".into(),
            model: "m".into(),
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "adapter-scope".into(),
            source_prefix,
            payload: json!([{"type": "compaction", "encrypted_content": "SECRET_NATIVE_PAYLOAD"}]),
        };
        let state = ProjectionState {
            logical_start: 0,
            replacements: Vec::new(),
            native: Some(layer.clone()),
        };
        let effective = canonical.clone();
        let decisions = compute(
            &canonical,
            &effective,
            &state,
            Some(&layer),
            &request,
            &target,
            &binding,
        );
        assert_eq!(decisions.len(), 4);
        for decision in decisions.iter().take(2) {
            assert_eq!(decision.action, ContextDecisionAction::Replaced);
            assert_eq!(decision.reason, ContextDecisionReason::Native);
        }
        for decision in decisions.iter().skip(2) {
            assert_eq!(decision.action, ContextDecisionAction::Included);
            assert_eq!(decision.reason, ContextDecisionReason::Retained);
        }
        let wire = serde_json::to_string(&decisions).unwrap();
        assert!(!wire.contains("SECRET_NATIVE_PAYLOAD"));

        // An unproven assistant reply gives no eligible source prefix, so native provenance is
        // withheld even though the opaque payload claims coverage.
        let mut unproven = canonical.clone();
        unproven[1].extra.remove(rcode_protocol::ACCEPTED_REPLY_KEY);
        let unproven_request = make_request(unproven.clone());
        let unverified = NativeCompaction {
            source_prefix: native::prefix_digest(&unproven_request, 2).unwrap(),
            ..layer
        };
        let unproven_state = ProjectionState {
            native: Some(unverified.clone()),
            ..state
        };
        let decisions = compute(
            &unproven,
            &unproven,
            &unproven_state,
            Some(&unverified),
            &unproven_request,
            &target,
            &binding,
        );
        assert!(decisions
            .iter()
            .all(|decision| decision.reason != ContextDecisionReason::Native));
    }
}
