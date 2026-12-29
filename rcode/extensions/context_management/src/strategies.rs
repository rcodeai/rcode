//! Mechanical reversible strategies and same-session rollover (`CTX-API-05`).
//!
//! These helpers never save state and never modify canonical history. Planner validates the
//! referenced source, calls exactly one strategy, validates candidates with `projection`, and
//! commits at most one CAS save.

use super::projection;
use super::BindingParams;
use crate::files;
use crate::state::{ProjectionState, Replacement};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    DialogMessage, Role, IMAGE_ATTACHMENTS_KEY, PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY,
    TOOL_RESULT_IS_ERROR_KEY, TOOL_RESULT_OUTCOME_KEY, TOOL_RESULT_OUTCOME_UNKNOWN,
};
use serde_json::Value;

pub(crate) const PRUNE: &str = "prune";
pub(crate) const RELEVANCE: &str = "relevance";
#[cfg(test)]
pub(crate) const HANDOFF: &str = "handoff";

const MARKER_PREFIX: &str = "[context_management:";

fn error(message: &str) -> CoreError {
    CoreError::External { extension: "context_management".into(), message: message.into() }
}

fn scope_of(binding: &BindingParams<'_>) -> u64 {
    files::scope_fingerprint(binding.session_id, binding.agent_id)
}

fn range_digest(messages: &[DialogMessage]) -> CoreResult<u64> {
    files::prefix_fingerprint(messages)
}

fn has_images(message: &DialogMessage) -> bool {
    message.extra.contains_key(IMAGE_ATTACHMENTS_KEY)
}

fn is_unknown_outcome(message: &DialogMessage) -> bool {
    message.extra.get(TOOL_RESULT_OUTCOME_KEY).and_then(Value::as_str) == Some(TOOL_RESULT_OUTCOME_UNKNOWN)
}

fn is_error_result(message: &DialogMessage) -> bool {
    message.extra.get(TOOL_RESULT_IS_ERROR_KEY).and_then(Value::as_bool).unwrap_or(false)
}

fn content_occurrences(canonical: &[DialogMessage], content: &str) -> usize {
    canonical.iter().filter(|message| message.role == Role::Tool && message.content == content).count()
}

/// Returns why a whole settled unit must remain intact, if any required part is present.
fn unit_retention(canonical: &[DialogMessage], start: usize, end: usize) -> Option<&'static str> {
    let unit = &canonical[start..end];
    if unit.iter().any(|message| message.role == Role::System || message.role == Role::User) {
        return Some("required context");
    }
    if unit.iter().any(|message| message.extra.contains_key(PROVIDER_CONTINUATION_KEY)) {
        return Some("required native continuation");
    }
    for message in unit {
        if message.role != Role::Tool {
            continue;
        }
        if is_unknown_outcome(message) {
            return Some("unknown tool outcome is required evidence");
        }
        if is_error_result(message) && content_occurrences(canonical, &message.content) < 2 {
            return Some("unique error evidence");
        }
    }
    if unit.len() == 1 && unit[0].role == Role::Assistant && unit[0].content.is_empty() && !has_images(&unit[0]) {
        return Some("empty content");
    }
    None
}

fn unit_refs(canonical: &[DialogMessage], scope: u64, start: usize, end: usize) -> CoreResult<Vec<String>> {
    (start..end).map(|index| files::source_reference(canonical, scope, index)).collect()
}

fn marker(strategy: &str, source_refs: &[String], note: Option<&str>) -> String {
    let label = if source_refs.len() == 1 { "source" } else { "sources" };
    let refs = source_refs.iter().map(|reference| format!("context://history/{reference}"))
        .collect::<Vec<_>>().join(",");
    match note {
        Some(note) => format!("{MARKER_PREFIX}{strategy} omitted; {label}={refs}; {note}]"),
        None => format!("{MARKER_PREFIX}{strategy} omitted; {label}={refs}]"),
    }
}

fn marker_message(
    strategy: &str,
    canonical: &[DialogMessage],
    start: usize,
    end: usize,
    source_refs: &[String],
    derived_id: &rcode_protocol::MessageId,
) -> DialogMessage {
    let note = if canonical[start..end].iter().any(has_images) { Some("attachments omitted") } else { None };
    let content = marker(strategy, source_refs, note);
    let first = &canonical[start];
    let tool_group = canonical[start..end].iter().any(|message| {
        message.role == Role::Tool || !message.tool_calls.is_empty()
    });
    if tool_group || first.role == Role::Assistant {
        let mut message = DialogMessage::assistant(content, Vec::new(), first.timestamp_ms);
        message.id = Some(derived_id.clone());
        message.extra.clear();
        message
    } else {
        let mut message = first.clone();
        message.id = Some(derived_id.clone());
        message.content = content;
        message.extra.remove(IMAGE_ATTACHMENTS_KEY);
        message.extra.remove(THINKING_DISPLAY_KEY);
        message.extra.remove(PROVIDER_CONTINUATION_KEY);
        message
    }
}

fn build_replacement(
    strategy: &str,
    canonical: &[DialogMessage],
    start: usize,
    end: usize,
    binding: &BindingParams<'_>,
) -> CoreResult<Replacement> {
    if start >= end || end > canonical.len() {
        return Err(error("selected settled unit is out of range"));
    }
    let scope = scope_of(binding);
    let source_refs = unit_refs(canonical, scope, start, end)?;
    let source = canonical[start..end].to_vec();
    let derived_id = files::derived_message_id(strategy, scope, &source)?;
    let message = marker_message(strategy, canonical, start, end, &source_refs, &derived_id);
    let reference = files::replacement_reference(scope, &derived_id, &source)?;
    let source_generation = projection::source_generation(&canonical[..end])?;
    Ok(Replacement {
        reference,
        start,
        end,
        source,
        replacement: vec![message],
        strategy: strategy.to_string(),
        model: binding.target.clone(),
        config: binding.config.clone(),
        session_id: binding.session_id.to_string(),
        agent_id: binding.agent_id.to_string(),
        source_generation,
    })
}

fn overlaps_existing(state: &ProjectionState, start: usize, end: usize, strategy: &str) -> bool {
    state.replacements.iter().any(|replacement| {
        replacement.start < end
            && start < replacement.end
            && !(strategy == RELEVANCE && replacement.strategy == RELEVANCE)
    })
}

fn check_generation(canonical: &[DialogMessage], generation: &str) -> CoreResult<()> {
    if projection::source_generation(canonical)? != generation {
        return Err(error("stale source generation"));
    }
    Ok(())
}

/// Resolves a source or replacement reference to one canonical message index.
fn reference_index(
    reference: &str,
    canonical: &[DialogMessage],
    state: &ProjectionState,
    scope: u64,
) -> CoreResult<usize> {
    if state.replacements.iter().any(|replacement| replacement.reference == reference) {
        return Err(error("selected derived replacement is already applied"));
    }
    let decoded = files::decode_ref(reference, scope)?;
    match decoded.kind {
        's' => files::resolve_source_reference(canonical, scope, reference),
        'r' => {
            let derived = decoded.id.as_ref().filter(|id| !id.as_str().is_empty())
                .ok_or_else(|| error("invalid replacement reference"))?;
            let replacement = state.replacements.iter().find(|replacement| {
                replacement.replacement.iter().any(|message| message.id.as_ref() == Some(derived))
            }).ok_or_else(|| error("unknown or stale replacement reference"))?;
            let (start, end) = (replacement.start, replacement.end);
            if start >= end || end > canonical.len()
                || replacement.source.len() != end - start
            {
                return Err(error("invalid replacement reference"));
            }
            let source_ids: Option<Vec<_>> = replacement.source.iter().map(|message| message.id.clone()).collect();
            let canonical_ids: Option<Vec<_>> = canonical[start..end].iter().map(|message| message.id.clone()).collect();
            if source_ids.is_none()
                || canonical_ids.is_none()
                || source_ids != canonical_ids
                || range_digest(&canonical[start..end])? != decoded.digest
            {
                return Err(error("stale replacement reference"));
            }
            Ok(start)
        }
        _ => Err(error("invalid context reference")),
    }
}

fn find_settled_unit(
    reference: &str,
    canonical: &[DialogMessage],
    state: &ProjectionState,
    scope: u64,
    binding: &BindingParams<'_>,
) -> CoreResult<(usize, usize, Vec<String>)> {
    let index = reference_index(reference, canonical, state, scope)?;
    let units = projection::settled_units(canonical, state.logical_start, binding.session_id)?;
    let unit = units.into_iter().find(|unit| unit.start <= index && index < unit.end)
        .ok_or_else(|| error("selected source is not an eligible settled unit"))?;
    if overlaps_existing(state, unit.start, unit.end, PRUNE) {
        return Err(error("selected unit already has a derived replacement"));
    }
    if let Some(reason) = unit_retention(canonical, unit.start, unit.end) {
        return Err(error(&format!("selected source cannot be pruned: {reason}")));
    }
    Ok((unit.start, unit.end, unit_refs(canonical, scope, unit.start, unit.end)?))
}

/// Reversibly prunes one settled unit selected by an opaque source or replacement reference.
pub(crate) fn prune(
    reference: &str,
    canonical: &[DialogMessage],
    state: &ProjectionState,
    binding: &BindingParams<'_>,
    generation: &str,
) -> CoreResult<(Replacement, String)> {
    check_generation(canonical, generation)?;
    let scope = scope_of(binding);
    let (start, end, refs) = find_settled_unit(reference, canonical, state, scope, binding)?;
    let replacement = build_replacement(PRUNE, canonical, start, end, binding)?;
    let mut report = String::new();
    report.push_str(&format!("prune applied: selected settled unit [{start},{end})\n"));
    report.push_str(&format!("selected refs: {}\n", refs.iter().map(|reference| format!("context://history/{reference}")).collect::<Vec<_>>().join(", ")));
    report.push_str(&format!("replacement ref: {}\n", replacement.reference));
    report.push_str("reason: settled unit replaced reversibly with resolvable source references");
    Ok((replacement, report))
}

fn query_terms(query: &str) -> Vec<String> {
    let mut terms = Vec::new();
    for term in query.split_whitespace() {
        let term = term.to_lowercase();
        if !term.is_empty() && !terms.contains(&term) {
            terms.push(term);
        }
    }
    terms
}

fn relevance_score(content: &str, terms: &[String]) -> usize {
    let content = content.to_lowercase();
    terms.iter().fold(0usize, |total, term| total.saturating_add(content.matches(term).count()))
}

fn unit_score(canonical: &[DialogMessage], start: usize, end: usize, terms: &[String]) -> usize {
    canonical[start..end].iter().fold(0usize, |total, message| {
        total.saturating_add(relevance_score(&message.content, terms))
    })
}

/// Ranks eligible settled units deterministically from scoped content and reversibly prunes
/// zero-relevance units while preserving required context and evidence.
pub(crate) fn relevance(
    query: &str,
    canonical: &[DialogMessage],
    state: &ProjectionState,
    binding: &BindingParams<'_>,
    generation: &str,
) -> CoreResult<(Vec<Replacement>, String)> {
    let terms = query_terms(query);
    if terms.is_empty() {
        return Err(error("relevance query must not be empty"));
    }
    check_generation(canonical, generation)?;
    let scope = scope_of(binding);
    let units = projection::settled_units(canonical, state.logical_start, binding.session_id)?;
    let mut retained = Vec::new();
    let mut ranked = Vec::new();
    for unit in units {
        if overlaps_existing(state, unit.start, unit.end, RELEVANCE) {
            retained.push(format!("retained [{},{}): already has a derived replacement", unit.start, unit.end));
            continue;
        }
        if let Some(reason) = unit_retention(canonical, unit.start, unit.end) {
            retained.push(format!("retained [{},{}): {reason}", unit.start, unit.end));
            continue;
        }
        let score = unit_score(canonical, unit.start, unit.end, &terms);
        ranked.push((score, unit.start, unit.end));
    }
    ranked.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
    let mut replacements = Vec::new();
    let mut selected_refs = Vec::new();
    let mut replacement_refs = Vec::new();
    let mut reasons = Vec::new();
    for (rank, (score, start, end)) in ranked.into_iter().enumerate() {
        let refs = unit_refs(canonical, scope, start, end)?;
        if score == 0 {
            let replacement = build_replacement(RELEVANCE, canonical, start, end, binding)?;
            selected_refs.extend(refs.iter().map(|reference| format!("context://history/{reference}")));
            replacement_refs.push(replacement.reference.clone());
            reasons.push(format!("selected [{start},{end}): relevance 0 rank {rank}"));
            replacements.push(replacement);
        } else {
            reasons.push(format!("retained [{start},{end}): relevance {score} rank {rank}"));
        }
    }
    let mut report = String::new();
    report.push_str(&format!("relevance applied: selected {} settled unit(s)\n", replacements.len()));
    if !selected_refs.is_empty() {
        report.push_str(&format!("selected refs: {}\n", selected_refs.join(", ")));
    }
    if !replacement_refs.is_empty() {
        report.push_str(&format!("replacement refs: {}\n", replacement_refs.join(", ")));
    }
    for line in retained.into_iter().chain(reasons) {
        report.push_str(&format!("{line}\n"));
    }
    Ok((replacements, report.trim_end().to_string()))
}

/// Advances the same-session logical window over the settled prefix using the already validated
/// handoff snapshot. Notes and canonical history stay independent and unchanged.
#[cfg(test)]
pub(crate) fn rollover(
    state: &mut ProjectionState,
    canonical: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<String> {
    let boundary = projection::eligible_prefix_boundary(canonical, binding.session_id)?;
    if boundary == 0 {
        return Err(error("rollover has no eligible settled history to advance past"));
    }
    if boundary < state.logical_start {
        return Err(error("logical window is already past the settled boundary"));
    }
    if boundary == state.logical_start {
        return Err(error("rollover does not advance the logical window"));
    }
    let generation = projection::source_generation(&canonical[..boundary])?;
    let handoff = state.replacements.iter().find(|replacement| {
        replacement.strategy == HANDOFF && replacement.start == 0 && replacement.end == boundary
    }).ok_or_else(|| error("rollover requires a current handoff snapshot covering the settled prefix"))?;
    if handoff.session_id != binding.session_id || handoff.agent_id != binding.agent_id {
        return Err(error("rollover handoff belongs to another scope"));
    }
    if handoff.source_generation != generation || handoff.source.as_slice() != &canonical[..boundary] {
        return Err(error("rollover handoff is stale for the current settled source"));
    }
    let scope = scope_of(binding);
    let refs = unit_refs(canonical, scope, 0, boundary)?;
    let previous = state.logical_start;
    state.logical_start = boundary;
    let mut report = String::new();
    report.push_str(&format!("logical window advanced {previous} -> {boundary}\n"));
    report.push_str(&format!("selected refs: {}\n", refs.iter().map(|reference| format!("context://history/{reference}")).collect::<Vec<_>>().join(", ")));
    report.push_str("notes remain independent and unchanged; canonical history is unchanged");
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::{projection, BindingParams};
    use crate::state::ProjectionState;
    use rcode_protocol::{ModelSpec, ToolCallRequest, ToolCallResult};

    fn model() -> ModelSpec {
        ModelSpec::parse("provider/model:default").unwrap()
    }

    fn tool_call(id: &str, name: &str) -> ToolCallRequest {
        ToolCallRequest { id: id.into(), name: name.into(), arguments: serde_json::Map::new() }
    }

    fn tool_result(id: &str, name: &str, output: &str, is_error: bool) -> DialogMessage {
        DialogMessage::tool_result(&ToolCallResult {
            call_id: id.into(),
            name: name.into(),
            output: output.into(),
            is_error,
            truncated: false,
            images: Vec::new(),
        }, 2)
    }

    fn identify(mut messages: Vec<DialogMessage>) -> Vec<DialogMessage> {
        for (index, message) in messages.iter_mut().enumerate() {
            if message.id.is_none() {
                message.id = Some(rcode_protocol::MessageId::new(format!("msg-{index}")));
            }
        }
        for index in 1..messages.len() {
            let accepted = messages[index].role == rcode_protocol::Role::Assistant
                && messages[index].tool_call_id.is_none()
                && !messages[index].content.is_empty()
                && matches!(messages[index - 1].role, rcode_protocol::Role::User | rcode_protocol::Role::Tool);
            if accepted {
                let Some(reply_id) = messages[index].id.clone() else { continue };
                let Some(input_id) = messages[index - 1].id.clone() else { continue };
                let proof = rcode_protocol::AcceptedReplyProof::new(
                    rcode_protocol::SessionId("session-1".into()),
                    rcode_protocol::AgentId("agent-1".into()),
                    reply_id,
                    input_id,
                );
                let _ = proof.write_to_message(&mut messages[index]);
            }
        }
        messages
    }

    fn history() -> Vec<DialogMessage> {
        identify(vec![
            DialogMessage::system("system prompt", 0),
            DialogMessage::user("first request", 1),
            DialogMessage::assistant("checking files", vec![tool_call("call-1", "read")], 2),
            tool_result("call-1", "read", "file contents", false),
            DialogMessage::user("current request", 5),
            DialogMessage::assistant("working", Vec::new(), 6),
        ])
    }

    fn binding<'a>(model: &'a ModelSpec, config: &'a Value) -> BindingParams<'a> {
        BindingParams { session_id: "session-1", agent_id: "agent-1", target: model, config }
    }

    fn generation(canonical: &[DialogMessage]) -> String {
        projection::source_generation(canonical).unwrap()
    }

    fn unit_for(canonical: &[DialogMessage], index: usize) -> (usize, usize) {
        let units = projection::settled_units(canonical, 0, "session-1").unwrap();
        let unit = units.into_iter().find(|unit| unit.start <= index && index < unit.end).unwrap();
        (unit.start, unit.end)
    }

    #[test]
    fn ctx_acc_04_prune_replaces_whole_settled_unit_with_resolvable_scoped_refs() {
        let canonical = history();
        let state = ProjectionState::default();
        let model = model();
        let config = serde_json::json!({"threshold": 0.9});
        let binding = binding(&model, &config);
        let scope = files::scope_fingerprint("session-1", "agent-1");
        let ref_result = files::source_reference(&canonical, scope, 3).unwrap();
        let gen = generation(&canonical);
        let (replacement, report) = prune(&ref_result, &canonical, &state, &binding, &gen).unwrap();
        let (unit_start, unit_end) = unit_for(&canonical, 3);
        assert_eq!(replacement.start, unit_start);
        assert_eq!(replacement.end, unit_end);
        assert_eq!(replacement.source, canonical[unit_start..unit_end].to_vec());
        assert_eq!(replacement.replacement.len(), 1);
        assert_eq!(replacement.strategy, PRUNE);
        assert_eq!(replacement.model, model);
        assert_eq!(replacement.config, config);
        assert_eq!(replacement.session_id, "session-1");
        assert_eq!(replacement.agent_id, "agent-1");
        assert_eq!(replacement.source_generation, projection::source_generation(&canonical[..unit_end]).unwrap());
        assert_eq!(replacement.replacement[0].role, Role::Assistant);
        assert!(replacement.replacement[0].tool_calls.is_empty());
        let content = &replacement.replacement[0].content;
        assert!(content.contains("context://history/"));
        for index in unit_start..unit_end {
            let reference = files::source_reference(&canonical, scope, index).unwrap();
            assert!(content.contains(&reference));
            assert_eq!(files::resolve_source_reference(&canonical, scope, &reference).unwrap(), index);
            assert_eq!(
                files::decode_source_reference(&reference, scope).unwrap().0,
                canonical[index].id.clone().unwrap()
            );
        }
        assert!(report.contains("selected refs:"));
        assert!(report.contains("prune applied"));
        assert!(report.contains(&replacement.reference));
        let decoded = files::decode_ref(&replacement.reference, scope).unwrap();
        assert_eq!(decoded.kind, 'r');
        assert_eq!(decoded.id, replacement.replacement[0].id);
        assert_eq!(decoded.offset, None);
        assert!(files::decode_ref(&replacement.reference, scope + 1).is_err());
        assert_eq!(canonical[3].content, "file contents");
        assert!(prune(&ref_result, &canonical, &state, &binding, "stale").is_err());
    }

    #[test]
    fn ctx_acc_04_prune_rejects_stale_other_scope_current_and_already_derived_refs() {
        let mut canonical = history();
        let state = ProjectionState::default();
        let model = model();
        let config = serde_json::json!({});
        let binding = binding(&model, &config);
        let scope = files::scope_fingerprint("session-1", "agent-1");
        let gen = generation(&canonical);
        let source_ref = files::source_reference(&canonical, scope, 3).unwrap();
        assert!(prune(&source_ref, &canonical, &state, &binding, &gen).is_ok());
        assert!(prune(&source_ref, &canonical, &state, &BindingParams { session_id: "session-1", agent_id: "other", target: &model, config: &config }, &gen).is_err());
        let current_user_ref = files::source_reference(&canonical, scope, 4).unwrap();
        assert!(prune(&current_user_ref, &canonical, &state, &binding, &gen).is_err());
        let system_ref = files::source_reference(&canonical, scope, 0).unwrap();
        assert!(prune(&system_ref, &canonical, &state, &binding, &gen).is_err());
        canonical[3].content = "changed".into();
        // Stale source reference and stale generation both fail closed.
        assert!(prune(&source_ref, &canonical, &state, &binding, &gen).is_err());
        let stale_gen = generation(&canonical);
        assert!(prune(&source_ref, &canonical, &state, &binding, &stale_gen).is_err());
        let ref_result = files::source_reference(&canonical, scope, 3).unwrap();
        let (replacement, _) = prune(&ref_result, &canonical, &state, &binding, &stale_gen).unwrap();
        let mut applied = ProjectionState::default();
        applied.replacements.push(replacement.clone());
        assert!(prune(&replacement.reference, &canonical, &applied, &binding, &stale_gen).is_err());
    }

    #[test]
    fn ctx_acc_04_prune_preserves_unknown_outcome_and_unique_error_evidence() {
        let mut canonical = vec![DialogMessage::user("first", 0)];
        canonical.push(DialogMessage::assistant("", vec![tool_call("call-u", "shell"), tool_call("call-e", "shell")], 1));
        let mut unknown = DialogMessage::tool_outcome_unknown("call-u".into(), 2);
        unknown.tool_call_id = Some("call-u".into());
        canonical.push(unknown);
        canonical.push(tool_result("call-e", "shell", "unique failure", true));
        canonical.push(DialogMessage::user("current", 4));
        canonical.push(DialogMessage::assistant("final", Vec::new(), 5));
        let canonical = identify(canonical);
        let state = ProjectionState::default();
        let model = model();
        let config = serde_json::json!({});
        let binding = binding(&model, &config);
        let scope = files::scope_fingerprint("session-1", "agent-1");
        let gen = generation(&canonical);
        let result_ref = files::source_reference(&canonical, scope, 2).unwrap();
        let error = prune(&result_ref, &canonical, &state, &binding, &gen).err().unwrap().to_string();
        assert!(error.contains("unknown tool outcome") || error.contains("unique error evidence"), "{error}");
        assert_eq!(canonical[2].extra.get(TOOL_RESULT_OUTCOME_KEY).and_then(Value::as_str), Some(TOOL_RESULT_OUTCOME_UNKNOWN));
        assert!(prune(&error_ref(&canonical, scope), &canonical, &state, &binding, &gen).is_err());
    }

    fn error_ref(canonical: &[DialogMessage], scope: u64) -> String {
        let index = canonical.iter().position(|message| message.role == Role::Tool && is_error_result(message)).unwrap();
        files::source_reference(canonical, scope, index).unwrap()
    }

    #[test]
    fn ctx_acc_04_relevance_ranks_deterministically_and_preserves_required_context() {
        let canonical = identify(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("database migration details", Vec::new(), 2),
            DialogMessage::user("second", 3),
            DialogMessage::assistant("unrelated chatter", Vec::new(), 4),
            DialogMessage::user("third", 5),
            DialogMessage::assistant("database database indexing", Vec::new(), 6),
            DialogMessage::user("current request", 7),
        ]);
        let state = ProjectionState::default();
        let model = model();
        let config = serde_json::json!({});
        let binding = binding(&model, &config);
        let gen = generation(&canonical);
        let (first, first_report) = relevance("Database", &canonical, &state, &binding, &gen).unwrap();
        let (second, second_report) = relevance("database", &canonical, &state, &binding, &gen).unwrap();
        let starts = |replacements: &[Replacement]| replacements.iter().map(|replacement| replacement.start).collect::<Vec<_>>();
        assert_eq!(starts(&first), vec![4]);
        assert_eq!(starts(&first), starts(&second));
        assert_eq!(first_report, second_report);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].strategy, RELEVANCE);
        assert_eq!(first[0].start, 4);
        assert_eq!(first[0].end, 5);
        assert!(first_report.contains("relevance 2 rank 0"));
        assert!(first_report.contains("relevance 1 rank 1"));
        assert!(first_report.contains("relevance 0 rank 2"));
        assert!(first_report.contains("replacement refs:"));
        assert!(first.iter().all(|replacement| replacement.start >= 2 && replacement.end <= 7));
        assert!(relevance("   ", &canonical, &state, &binding, &gen).is_err());
    }

    #[test]
    fn ctx_acc_04_rollover_advances_logical_window_only_with_current_handoff() {
        let canonical = history();
        let model = model();
        let config = serde_json::json!({});
        let binding = binding(&model, &config);
        let boundary = projection::settled_boundary(&canonical, "session-1").unwrap();
        assert!(boundary > 0);
        let mut state = ProjectionState::default();
        assert!(rollover(&mut state, &canonical, &binding).is_err());
        assert_eq!(state.logical_start, 0);
        let source = canonical[..boundary].to_vec();
        let handoff = Replacement {
            reference: "handoff-ref".into(),
            start: 0,
            end: boundary,
            source: source.clone(),
            replacement: vec![DialogMessage::system("handoff summary", 0)],
            strategy: HANDOFF.into(),
            model: model.clone(),
            config: config.clone(),
            session_id: "session-1".into(),
            agent_id: "agent-1".into(),
            source_generation: projection::source_generation(&canonical[..boundary]).unwrap(),
        };
        state.replacements.push(handoff.clone());
        let report = rollover(&mut state, &canonical, &binding).unwrap();
        assert_eq!(state.logical_start, boundary);
        assert!(report.contains("logical window advanced"));
        assert!(report.contains("context://history/"));
        assert!(report.contains("notes remain independent"));
        // Repeating does not regress or advance a second time.
        assert!(rollover(&mut state, &canonical, &binding).is_err());
        // A stale handoff generation fails without changing the window.
        let mut stale_state = ProjectionState::default();
        let mut stale = handoff;
        stale.source_generation = "stale".into();
        stale_state.replacements.push(stale);
        assert!(rollover(&mut stale_state, &canonical, &binding).is_err());
        assert_eq!(stale_state.logical_start, 0);
    }
}
