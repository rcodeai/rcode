//! Immutable request projection application, source validation and settled selection
//! (`CTX-API-03`, `CTX-API-04`, `CTX-API-05`, `PROTO-API-14`).
//!
//! Canonical history is never rewritten. Derived replacements are validated against the
//! lease-loaded canonical source and the final post-hook request before they are applied to a
//! single physical attempt. Stale, foreign or incompatible stored state is discarded while notes
//! and observations remain independent.

#[path = "projection/decisions.rs"]
pub(crate) mod decisions;

use crate::files;
use crate::planner::BindingParams;
use crate::state::{ProjectionState, Replacement};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    confirmed_prefix_end, validate_tool_history, DialogMessage, MessageId, ModelSpec,
    NativeCompaction, Role, SessionId, ACCEPTED_REPLY_KEY, BGTASK_PRIVATE_EXTRA_KEYS,
    IMAGE_ATTACHMENTS_KEY, NATIVE_COMPACTION_KEY, PROVIDER_CONTINUATION_KEY,
    THINKING_DISPLAY_KEY, TOOL_PRESENTATION_KEY, TOOL_RESULT_IS_ERROR_KEY,
    TOOL_RESULT_OUTCOME_KEY, TOOL_RESULT_OUTCOME_UNKNOWN, TURN_DISPLAY_ANCHOR_KEY,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

fn error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: "context_management".into(),
        message: message.into(),
    }
}

const FNV_OFFSET: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

fn feed(digest: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *digest = (*digest ^ u64::from(*byte)).wrapping_mul(FNV_PRIME);
    }
}

/// Deterministic stable digest of an ordered message slice.
///
/// Length delimiters keep concatenation and message-count boundaries unambiguous. Prefix
/// generation uses the exact prefix slice, so trailing appends keep earlier generations valid
/// while any content, metadata or order change in the prefix invalidates bound layers.
pub(crate) fn source_generation(messages: &[DialogMessage]) -> CoreResult<String> {
    let mut digest = FNV_OFFSET;
    feed(&mut digest, &(messages.len() as u64).to_le_bytes());
    for message in messages {
        let text = serde_json::to_string(message)
            .map_err(|_| error("cannot serialize canonical history"))?;
        feed(&mut digest, &(text.len() as u64).to_le_bytes());
        feed(&mut digest, text.as_bytes());
    }
    Ok(format!("{digest:016x}"))
}

fn message_identity(message: &DialogMessage) -> Option<&MessageId> {
    message.id.as_ref().filter(|id| !id.as_str().is_empty())
}

fn identities_unique(messages: &[DialogMessage]) -> bool {
    let mut seen = HashSet::with_capacity(messages.len());
    for message in messages {
        if let Some(id) = message_identity(message) {
            if !seen.insert(id.as_str()) {
                return false;
            }
        }
    }
    true
}

fn ordered_ids_equal(left: &[DialogMessage], right: &[DialogMessage]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter().zip(right).all(|(left, right)| {
        matches!(
            (message_identity(left), message_identity(right)),
            (Some(left), Some(right)) if left == right
        )
    })
}

fn replacement_reference_valid(replacement: &Replacement) -> CoreResult<bool> {
    let Some(derived_id) = replacement
        .replacement
        .first()
        .and_then(message_identity)
    else {
        return Ok(false);
    };
    let scope = files::scope_fingerprint(&replacement.session_id, &replacement.agent_id);
    let expected = files::replacement_reference(scope, derived_id, &replacement.source)?;
    Ok(replacement.reference == expected)
}

fn derived_identities_valid(
    replacement: &Replacement,
    canonical: &[DialogMessage],
) -> bool {
    let canonical_ids: HashSet<&str> = canonical
        .iter()
        .filter_map(message_identity)
        .map(MessageId::as_str)
        .collect();
    let mut source_ids = HashSet::with_capacity(replacement.source.len());
    for message in &replacement.source {
        let Some(id) = message_identity(message) else {
            return false;
        };
        if !source_ids.insert(id.as_str()) {
            return false;
        }
    }
    let scope = files::scope_fingerprint(&replacement.session_id, &replacement.agent_id);
    let Ok(expected_id) =
        files::derived_message_id(&replacement.strategy, scope, &replacement.source)
    else {
        return false;
    };
    let Some(first_id) = replacement
        .replacement
        .first()
        .and_then(message_identity)
    else {
        return false;
    };
    if first_id != &expected_id {
        return false;
    }
    let mut derived_ids = HashSet::with_capacity(replacement.replacement.len());
    for message in &replacement.replacement {
        let Some(id) = message_identity(message) else {
            return false;
        };
        if canonical_ids.contains(id.as_str())
            || source_ids.contains(id.as_str())
            || !derived_ids.insert(id.as_str())
        {
            return false;
        }
    }
    true
}

/// Validates role order, complete tool-call/result groups and stable message identity uniqueness.
pub(crate) fn validate_request(messages: &[DialogMessage]) -> CoreResult<()> {
    validate_tool_history(messages)
        .map_err(|reason| error(format!("invalid context history: {reason}")))?;
    let mut seen = HashSet::with_capacity(messages.len());
    for (index, message) in messages.iter().enumerate() {
        let Some(id) = message.id.as_ref() else {
            continue;
        };
        if id.as_str().is_empty() {
            return Err(error(format!(
                "history message {index} has an empty message identity"
            )));
        }
        if !seen.insert(id.as_str()) {
            return Err(error(format!(
                "history message {index} duplicates message identity '{}'",
                id.as_str()
            )));
        }
    }
    Ok(())
}

fn private_extra_key(key: &str) -> bool {
    key == THINKING_DISPLAY_KEY
        || key == PROVIDER_CONTINUATION_KEY
        || key == TURN_DISPLAY_ANCHOR_KEY
        || key == ACCEPTED_REPLY_KEY
        || key == TOOL_PRESENTATION_KEY
        || key == NATIVE_COMPACTION_KEY
        || BGTASK_PRIVATE_EXTRA_KEYS.contains(&key)
}

/// Returns a copy with the runtime's private request metadata removed.
///
/// Runtime masks these keys before and after hooks; canonical history keeps them. Comparisons
/// between canonical history and a post-hook request therefore normalize both sides with this
/// exact mask while persistence proofs stay over the exact raw canonical source.
#[cfg(test)]
pub(crate) fn normalized_message(message: &DialogMessage) -> DialogMessage {
    let mut normalized = message.clone();
    for key in [
        THINKING_DISPLAY_KEY,
        PROVIDER_CONTINUATION_KEY,
        TURN_DISPLAY_ANCHOR_KEY,
        ACCEPTED_REPLY_KEY,
        TOOL_PRESENTATION_KEY,
        NATIVE_COMPACTION_KEY,
    ] {
        normalized.extra.remove(key);
    }
    for key in BGTASK_PRIVATE_EXTRA_KEYS {
        normalized.extra.remove(*key);
    }
    normalized
}

fn normalized_message_eq(left: &DialogMessage, right: &DialogMessage) -> bool {
    if left.id != right.id
        || left.role != right.role
        || left.content != right.content
        || left.tool_calls != right.tool_calls
        || left.tool_call_id != right.tool_call_id
        || left.timestamp_ms != right.timestamp_ms
    {
        return false;
    }
    let left_len = left
        .extra
        .keys()
        .filter(|key| !private_extra_key(key.as_str()))
        .count();
    let right_len = right
        .extra
        .keys()
        .filter(|key| !private_extra_key(key.as_str()))
        .count();
    if left_len != right_len {
        return false;
    }
    left.extra
        .iter()
        .filter(|(key, _)| !private_extra_key(key.as_str()))
        .all(|(key, value)| right.extra.get(key) == Some(value))
}

/// Compares two message slices after applying the runtime private-metadata mask to both.
pub(crate) fn normalized_messages_equal(
    left: &[DialogMessage],
    right: &[DialogMessage],
) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| normalized_message_eq(left, right))
}

/// Whether the entire bound post-hook prefix `[0, end)` still matches canonical history.
pub(crate) fn canonical_prefix_matches_request(
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    end: usize,
) -> bool {
    end <= canonical.len()
        && end <= request_messages.len()
        && normalized_messages_equal(&canonical[..end], &request_messages[..end])
}

fn has_images(message: &DialogMessage) -> bool {
    message.extra.contains_key(IMAGE_ATTACHMENTS_KEY)
}

fn is_unknown_outcome(message: &DialogMessage) -> bool {
    message
        .extra
        .get(TOOL_RESULT_OUTCOME_KEY)
        .and_then(Value::as_str)
        == Some(TOOL_RESULT_OUTCOME_UNKNOWN)
}

fn is_error_result(message: &DialogMessage) -> bool {
    message
        .extra
        .get(TOOL_RESULT_IS_ERROR_KEY)
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn content_occurrences(messages: &[DialogMessage], content: &str) -> usize {
    messages
        .iter()
        .filter(|message| message.role == Role::Tool && message.content == content)
        .count()
}

/// Returns why one whole settled unit must remain verbatim for semantic compaction.
///
/// System and user context are semantic prefix context, not blockers. Provider native
/// continuations are routinely stored on settled assistant messages; semantic compaction may
/// cover them because runtime replay skips covered settled entries and binds active suffix
/// continuations separately. Protected evidence: an unresolved tool outcome, unique error
/// evidence and an otherwise empty assistant message.
pub(crate) fn protected_unit_reason(
    messages: &[DialogMessage],
    start: usize,
    end: usize,
) -> Option<&'static str> {
    let Some(unit) = messages.get(start..end) else {
        return Some("invalid unit range");
    };
    if start >= end {
        return Some("invalid unit range");
    }
    if unit.iter().any(|message| message_identity(message).is_none()) {
        return Some("message identity unavailable");
    }
    for message in unit {
        if message.role != Role::Tool {
            continue;
        }
        if is_unknown_outcome(message) {
            return Some("unknown tool outcome is required evidence");
        }
        if is_error_result(message) && content_occurrences(messages, &message.content) < 2 {
            return Some("unique error evidence");
        }
    }
    if unit.len() == 1
        && unit[0].role == Role::Assistant
        && unit[0].content.is_empty()
        && !has_images(&unit[0])
    {
        return Some("empty content");
    }
    None
}

/// Returns why one settled unit must remain intact for prune/relevance placement.
///
/// Prune/relevance markers replace the unit with a derived marker and therefore must not drop a
/// provider native continuation or required context; semantic strategies may cover those units.
pub(crate) fn unit_retention(
    messages: &[DialogMessage],
    start: usize,
    end: usize,
) -> Option<&'static str> {
    if let Some(unit) = messages.get(start..end) {
        if unit
            .iter()
            .any(|message| matches!(message.role, Role::System | Role::User))
        {
            return Some("required context");
        }
        if unit
            .iter()
            .any(|message| message.extra.contains_key(PROVIDER_CONTINUATION_KEY))
        {
            return Some("required native continuation");
        }
    }
    protected_unit_reason(messages, start, end)
}

/// End of the next indivisible message unit starting at `start`.
///
/// An assistant tool-call batch and every ordered result it owns form one unit. A trailing
/// incomplete batch still forms one unit so no caller can select a partial batch.
fn next_unit_end(messages: &[DialogMessage], start: usize) -> usize {
    let message = &messages[start];
    if message.role == Role::Assistant && !message.tool_calls.is_empty() {
        let mut end = start + 1;
        let mut remaining = message.tool_calls.len();
        while remaining > 0 && end < messages.len() {
            if messages[end].role != Role::Tool {
                break;
            }
            end += 1;
            remaining -= 1;
        }
        end
    } else {
        start + 1
    }
}

/// Whether `index` is a boundary between whole message units (never inside a tool batch).
fn is_group_boundary(messages: &[DialogMessage], index: usize) -> bool {
    if index > messages.len() {
        return false;
    }
    let mut current = 0;
    while current < index {
        let next = next_unit_end(messages, current);
        if next <= current {
            return false;
        }
        current = next.min(messages.len());
    }
    current == index
}

/// Exclusive end of the canonical prefix confirmed by a trusted accepted real reply for this
/// session.
///
/// Uses Protocol's stable-ID proof helper only: no proof, legacy/missing/duplicate identities and
/// foreign-session proofs yield zero. Proof `agent_id` remains immutable original author
/// provenance so a forked child inheriting canonical history still accepts inherited proofs.
/// Accepted tool-free replies confirm through themselves; accepted tool-call responses confirm
/// only their prior input prefix so the new tool batch and all its results stay protected until a
/// later accepted reply. Trailing unanswered inputs, tool results and injections are never
/// inferred from ordering or usage.
pub(crate) fn confirmed_prefix_boundary(
    messages: &[DialogMessage],
    session_id: &str,
) -> CoreResult<usize> {
    if session_id.is_empty() {
        return Ok(0);
    }
    Ok(confirmed_prefix_end(
        messages,
        &SessionId(session_id.to_string()),
    ))
}

/// Exclusive end of the settled confirmed prefix for this session.
///
/// Every strategy, manual action, loaded state and native binding uses this same ceiling.
/// Malformed confirmed history fails closed instead of being settled over.
pub(crate) fn settled_boundary(
    messages: &[DialogMessage],
    session_id: &str,
) -> CoreResult<usize> {
    let boundary = confirmed_prefix_boundary(messages, session_id)?;
    validate_tool_history(&messages[..boundary])
        .map_err(|reason| error(format!("invalid settled context history: {reason}")))?;
    Ok(boundary)
}

/// One selectable settled canonical range: half-open and always a whole tool group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SettledUnit {
    pub(crate) start: usize,
    pub(crate) end: usize,
}

/// Settled units at or after `logical_start`, excluding system and required user context.
pub(crate) fn settled_units(
    messages: &[DialogMessage],
    logical_start: usize,
    session_id: &str,
) -> CoreResult<Vec<SettledUnit>> {
    if logical_start > messages.len() {
        return Err(error("logical window exceeds canonical history"));
    }
    let end = settled_boundary(messages, session_id)?;
    if logical_start >= end {
        return Ok(Vec::new());
    }
    if !is_group_boundary(messages, logical_start) {
        return Err(error("logical window splits a tool group"));
    }
    let mut units = Vec::new();
    let mut index = logical_start;
    while index < end {
        let unit_end = next_unit_end(messages, index);
        if unit_end > end {
            return Err(error("tool group crosses the settled boundary"));
        }
        let first = &messages[index];
        if !matches!(first.role, Role::System | Role::User) {
            units.push(SettledUnit {
                start: index,
                end: unit_end,
            });
        }
        index = unit_end;
    }
    Ok(units)
}

/// Settled units that are eligible as replacement/compaction targets (no retained context or
/// protected evidence inside the unit).
pub(crate) fn eligible_settled_units(
    messages: &[DialogMessage],
    logical_start: usize,
    session_id: &str,
) -> CoreResult<Vec<SettledUnit>> {
    let units = settled_units(messages, logical_start, session_id)?;
    Ok(units
        .into_iter()
        .filter(|unit| unit_retention(messages, unit.start, unit.end).is_none())
        .collect())
}

/// Largest whole-unit contiguous prefix end within the settled history.
///
/// System/user units are pass-through semantic prefix context and do not block, but they do not
/// count as an eligible advance. The walk stops before the first protected evidence unit. Returns
/// `logical_start` when no non-system/user unit advances, so a first-turn prompt or protected
/// evidence at the head falls through.
pub(crate) fn eligible_prefix_end(
    messages: &[DialogMessage],
    logical_start: usize,
    session_id: &str,
) -> CoreResult<usize> {
    if logical_start > messages.len() {
        return Err(error("logical window exceeds canonical history"));
    }
    let end = settled_boundary(messages, session_id)?;
    if logical_start > end {
        return Err(error("logical window is past the settled boundary"));
    }
    if logical_start == messages.len() {
        return Ok(logical_start);
    }
    if !is_group_boundary(messages, logical_start) {
        return Err(error("logical window splits a tool group"));
    }
    let mut index = logical_start;
    let mut advanced = false;
    while index < end {
        let unit_end = next_unit_end(messages, index);
        if unit_end > end {
            return Err(error("tool group crosses the settled boundary"));
        }
        if protected_unit_reason(messages, index, unit_end).is_some() {
            break;
        }
        if !matches!(messages[index].role, Role::System | Role::User) {
            advanced = true;
        }
        index = unit_end;
    }
    Ok(if advanced { index } else { logical_start })
}

/// Shared contiguous settled prefix boundary for provider-compaction/handoff/rollover.
pub(crate) fn eligible_prefix_boundary(
    messages: &[DialogMessage],
    session_id: &str,
) -> CoreResult<usize> {
    eligible_prefix_end(messages, 0, session_id)
}

/// Result of forgiving stored-state validation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ValidationReport {
    pub(crate) rebound: bool,
    pub(crate) discarded: Vec<String>,
}

impl ValidationReport {
    pub(crate) fn changed(&self) -> bool {
        self.rebound || !self.discarded.is_empty()
    }
}

fn valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn native_valid(native: &NativeCompaction, target: &ModelSpec) -> bool {
    native.version == 1
        && native.provider == target.provider
        && native.model == target.model
        && !native.scope.is_empty()
        && valid_sha256_hex(&native.source_prefix)
}

fn logical_start_valid(
    logical_start: usize,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    session_id: &str,
) -> CoreResult<bool> {
    if logical_start > canonical.len() || logical_start > request_messages.len() {
        return Ok(false);
    }
    if logical_start > 0 {
        if !is_group_boundary(canonical, logical_start) {
            return Ok(false);
        }
        if logical_start > settled_boundary(canonical, session_id)? {
            return Ok(false);
        }
        let mut index = 0usize;
        while index < logical_start {
            let unit_end = next_unit_end(canonical, index);
            if unit_end > logical_start
                || protected_unit_reason(canonical, index, unit_end).is_some()
            {
                return Ok(false);
            }
            index = unit_end;
        }
    }
    if !canonical_prefix_matches_request(canonical, request_messages, logical_start) {
        return Ok(false);
    }
    Ok(true)
}

fn replacement_base_valid(
    replacement: &Replacement,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
    check_agent: bool,
) -> CoreResult<bool> {
    if replacement.session_id.as_str() != binding.session_id {
        return Ok(false);
    }
    if check_agent && replacement.agent_id.as_str() != binding.agent_id {
        return Ok(false);
    }
    if replacement.strategy.is_empty() {
        return Ok(false);
    }
    if &replacement.model != binding.target
        || !crate::config::binding_config_matches(&replacement.config, binding.config)
    {
        return Ok(false);
    }
    if replacement.start >= replacement.end || replacement.end > canonical.len() {
        return Ok(false);
    }
    let Some(canonical_range) = canonical.get(replacement.start..replacement.end) else {
        return Ok(false);
    };
    if replacement.source.len() != canonical_range.len() {
        return Ok(false);
    }
    // Stable message identities must match in exact order before any positional content
    // validation or slicing. Legacy messages without identities are not addressable.
    if !ordered_ids_equal(canonical_range, &replacement.source)
        || !identities_unique(&replacement.source)
    {
        return Ok(false);
    }
    if canonical_range != replacement.source.as_slice() {
        return Ok(false);
    }
    if source_generation(&canonical[..replacement.end])? != replacement.source_generation {
        return Ok(false);
    }
    if !is_group_boundary(canonical, replacement.start)
        || !is_group_boundary(canonical, replacement.end)
    {
        return Ok(false);
    }
    if replacement.end > settled_boundary(canonical, binding.session_id)? {
        return Ok(false);
    }
    if !derived_identities_valid(replacement, canonical)
        || !replacement_reference_valid(replacement)?
    {
        return Ok(false);
    }
    if protected_unit_reason(canonical, replacement.start, replacement.end).is_some() {
        return Ok(false);
    }
    if validate_tool_history(&replacement.replacement).is_err() {
        return Ok(false);
    }
    if replacement.start < request_messages.len() {
        if replacement.end > request_messages.len() {
            return Ok(false);
        }
        // The whole prefix bound by this replacement (including messages before its range)
        // must still match canonical after the runtime's private-metadata mask.
        if !canonical_prefix_matches_request(canonical, request_messages, replacement.end) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether one replacement is bound to the current canonical source and request prefix.
pub(crate) fn replacement_valid(
    replacement: &Replacement,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<bool> {
    replacement_base_valid(replacement, canonical, request_messages, binding, true)
}

/// Strategy name of the handoff snapshot that covers a rolled-over window (`CTX-API-05`).
const HANDOFF_STRATEGY: &str = "handoff";

/// Whether one replacement is the handoff snapshot covering the omitted prefix.
///
/// A rollover window and its covering handoff are indivisible: the snapshot must start at the
/// first canonical message and cover through at least `logical_start`.
fn covers_rollover_boundary(replacement: &Replacement, logical_start: usize) -> bool {
    replacement.strategy == HANDOFF_STRATEGY
        && replacement.start == 0
        && replacement.end >= logical_start
}

/// Whether `logical_start` is either zero or covered by a handoff snapshot.
fn rollover_boundary_covered(replacements: &[Replacement], logical_start: usize) -> bool {
    logical_start == 0
        || replacements
            .iter()
            .any(|replacement| covers_rollover_boundary(replacement, logical_start))
}

const HISTORY_REFERENCE_PREFIX: &str = "context://history/";

fn remap_reference_tokens(text: &str, old_scope: u64, new_scope: u64) -> CoreResult<String> {
    if old_scope == new_scope {
        return Ok(text.to_string());
    }
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0usize;
    while let Some(found) = text[cursor..].find(HISTORY_REFERENCE_PREFIX) {
        let start = cursor + found;
        let token_start = start + HISTORY_REFERENCE_PREFIX.len();
        let mut token_end = text.len();
        for (offset, character) in text[token_start..].char_indices() {
            if !(character.is_ascii_alphanumeric() || character == '_' || character == '-') {
                token_end = token_start + offset;
                break;
            }
        }
        output.push_str(&text[cursor..token_start]);
        let token = &text[token_start..token_end];
        match files::rebind_reference_scope(token, old_scope, new_scope) {
            Ok(rebound) => output.push_str(&rebound),
            Err(_) => output.push_str(token),
        }
        cursor = token_end;
    }
    output.push_str(&text[cursor..]);
    Ok(output)
}

fn remap_replacement_references(
    messages: &mut [DialogMessage],
    old_scope: u64,
    new_scope: u64,
) -> CoreResult<()> {
    if old_scope == new_scope {
        return Ok(());
    }
    for message in messages {
        let remapped = remap_reference_tokens(&message.content, old_scope, new_scope)?;
        if remapped != message.content {
            message.content = remapped;
        }
    }
    Ok(())
}

/// Stable identity provenance for one message in a projected effective request.
///
/// Canonical origins carry the trusted canonical ID and its traversal index. Derived origins
/// carry the scoped derived ID/reference and the ordered stable source IDs covered by that
/// replacement. Neither variant identifies anything by position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum EffectiveOrigin {
    Canonical {
        id: MessageId,
        canonical_index: usize,
    },
    Derived {
        derived_id: MessageId,
        replacement_reference: String,
        source_ids: Vec<MessageId>,
    },
}

/// Maps each effective message to a canonical or derived stable identity origin.
///
/// Every replacement in `state` is validated against canonical confirmed/eligible source first;
/// unvalidated, stale or overlapping replacements fail closed. Each effective message must have a
/// unique stable ID matching either a surviving canonical message or a validated replacement
/// derived ID; missing/unknown/forged IDs are errors. Canonical indices are traversal-only.
/// The helper does not claim an effective message is covered by the confirmed boundary; callers
/// check mapped source indices against the canonical eligible ceiling and only cover a contiguous
/// effective prefix.
pub(crate) fn effective_prefix_origins(
    state: &ProjectionState,
    canonical: &[DialogMessage],
    effective_prefix: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<Vec<EffectiveOrigin>> {
    validate_request(canonical)?;
    validate_request(effective_prefix)?;
    if !logical_start_valid(
        state.logical_start,
        canonical,
        canonical,
        binding.session_id,
    )? {
        return Err(error("invalid logical window"));
    }
    let mut previous_end = None;
    for replacement in &state.replacements {
        if let Some(end) = previous_end {
            if replacement.start < end {
                return Err(error("replacements overlap or are not sorted"));
            }
        }
        if replacement.end < state.logical_start {
            return Err(error("replacement is below the logical window"));
        }
        if !replacement_base_valid(replacement, canonical, canonical, binding, true)? {
            return Err(error("replacement is not validated against canonical confirmed source"));
        }
        previous_end = Some(replacement.end);
    }
    if !rollover_boundary_covered(&state.replacements, state.logical_start) {
        return Err(error("logical window is not covered by a handoff snapshot"));
    }
    let mut canonical_indexes: HashMap<&str, usize> =
        HashMap::with_capacity(canonical.len());
    for (index, message) in canonical.iter().enumerate() {
        if let Some(id) = message_identity(message) {
            canonical_indexes.insert(id.as_str(), index);
        }
    }
    let mut derived: HashMap<&str, (&Replacement, Vec<MessageId>)> =
        HashMap::with_capacity(state.replacements.len());
    for replacement in &state.replacements {
        let mut source_ids = Vec::with_capacity(replacement.source.len());
        for message in &replacement.source {
            let Some(id) = message_identity(message) else {
                return Err(error("replacement source identity unavailable"));
            };
            source_ids.push(id.clone());
        }
        for message in &replacement.replacement {
            let Some(id) = message_identity(message) else {
                return Err(error("replacement derived identity unavailable"));
            };
            if canonical_indexes.contains_key(id.as_str())
                || derived
                    .insert(id.as_str(), (replacement, source_ids.clone()))
                    .is_some()
            {
                return Err(error("duplicate or forged derived identity"));
            }
        }
    }
    let mut seen_effective = HashSet::with_capacity(effective_prefix.len());
    let mut origins = Vec::with_capacity(effective_prefix.len());
    for message in effective_prefix {
        let Some(id) = message_identity(message) else {
            return Err(error("effective message identity unavailable"));
        };
        if !seen_effective.insert(id.as_str()) {
            return Err(error("duplicate effective message identity"));
        }
        if let Some(&index) = canonical_indexes.get(id.as_str()) {
            if state
                .replacements
                .iter()
                .any(|replacement| replacement.start <= index && index < replacement.end)
            {
                return Err(error("effective canonical message is covered by a replacement"));
            }
            origins.push(EffectiveOrigin::Canonical {
                id: id.clone(),
                canonical_index: index,
            });
        } else if let Some((replacement, source_ids)) = derived.get(id.as_str()) {
            origins.push(EffectiveOrigin::Derived {
                derived_id: id.clone(),
                replacement_reference: replacement.reference.clone(),
                source_ids: source_ids.clone(),
            });
        } else {
            return Err(error("effective message identity is unknown"));
        }
    }
    Ok(origins)
}

/// Forgiving validation of stored projection state.
///
/// Valid entries are preserved, same-session fork bindings are rebound to the current agent,
/// stale or overlapping entries and invalid logical/native state are discarded. Canonical
/// history and independent notes/observations are never mutated here.
#[cfg(test)]
pub(crate) fn validate_state(
    state: &mut ProjectionState,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<ValidationReport> {
    validate_state_with_fork(state, canonical, request_messages, binding, false)
}

/// Forgiving validation with persisted owner provenance.
///
/// `forked` is true when the persisted owner binding says the blob was copied from the same
/// session by a different agent. It triggers native invalidation and rebinding even when the
/// projection contains no replacements (native-only or observation-only state).
pub(crate) fn validate_state_with_fork(
    state: &mut ProjectionState,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
    forked: bool,
) -> CoreResult<ValidationReport> {
    validate_request(canonical)?;
    validate_request(request_messages)?;

    let mut report = ValidationReport::default();
    let mut rebound = forked;
    let mut logical_start = state.logical_start;
    if !logical_start_valid(
        logical_start,
        canonical,
        request_messages,
        binding.session_id,
    )? {
        if logical_start != 0 {
            logical_start = 0;
            report.discarded.push("invalid logical_start".into());
        }
    }

    let mut fork_detected = forked;
    let mut kept = Vec::with_capacity(state.replacements.len());
    for mut replacement in state.replacements.clone() {
        if replacement.session_id.as_str() != binding.session_id {
            report.discarded.push(format!(
                "replacement {}..{} belongs to another session",
                replacement.start, replacement.end
            ));
            continue;
        }
        if forked || replacement.agent_id.as_str() != binding.agent_id {
            fork_detected = true;
            if !replacement_base_valid(
                &replacement,
                canonical,
                request_messages,
                binding,
                false,
            )? {
                report.discarded.push(format!(
                    "replacement {}..{} is stale after fork",
                    replacement.start, replacement.end
                ));
                continue;
            }
            let old_scope =
                files::scope_fingerprint(&replacement.session_id, &replacement.agent_id);
            let new_scope =
                files::scope_fingerprint(binding.session_id, binding.agent_id);
            remap_replacement_references(
                &mut replacement.replacement,
                old_scope,
                new_scope,
            )?;
            replacement.agent_id = binding.agent_id.to_string();
            let derived_id =
                files::derived_message_id(&replacement.strategy, new_scope, &replacement.source)?;
            for (index, message) in replacement.replacement.iter_mut().enumerate() {
                message.id = Some(if index == 0 {
                    derived_id.clone()
                } else {
                    MessageId::new(format!("{}-{index}", derived_id.as_str()))
                });
            }
            replacement.reference =
                files::replacement_reference(new_scope, &derived_id, &replacement.source)?;
            if !derived_identities_valid(&replacement, canonical)
                || !replacement_reference_valid(&replacement)?
            {
                report.discarded.push(format!(
                    "replacement {}..{} is stale after fork",
                    replacement.start, replacement.end
                ));
                continue;
            }
            rebound = true;
        } else if !replacement_valid(&replacement, canonical, request_messages, binding)? {
            report.discarded.push(format!(
                "replacement {}..{} is stale or incompatible",
                replacement.start, replacement.end
            ));
            continue;
        }
        if replacement.end < logical_start {
            report.discarded.push(format!(
                "replacement {}..{} is below the logical window",
                replacement.start, replacement.end
            ));
            continue;
        }
        kept.push(replacement);
    }

    kept.sort_by(|left, right| {
        left.start
            .cmp(&right.start)
            .then(left.end.cmp(&right.end))
    });
    let mut accepted = Vec::with_capacity(kept.len());
    for replacement in kept {
        if accepted
            .last()
            .is_some_and(|previous: &Replacement| replacement.start < previous.end)
        {
            report.discarded.push(format!(
                "replacement {}..{} overlaps another replacement",
                replacement.start, replacement.end
            ));
            continue;
        }
        accepted.push(replacement);
    }
    if !rollover_boundary_covered(&accepted, logical_start) {
        report.discarded.push(format!(
            "logical window {logical_start} is not covered by a handoff snapshot"
        ));
        logical_start = 0;
    }

    let mut native = state.native.clone();
    let native_reason = match native.as_ref() {
        Some(_) if fork_detected => Some("forked native state"),
        Some(stored) if !native_valid(stored, binding.target) => Some("invalid native state"),
        _ => None,
    };
    if let Some(reason) = native_reason {
        native = None;
        report.discarded.push(reason.into());
    }

    report.rebound = rebound;
    state.logical_start = logical_start;
    state.replacements = accepted;
    state.native = native;
    Ok(report)
}

/// Strict validation of a strategy candidate before publication.
pub(crate) fn validate_candidate(
    state: &ProjectionState,
    canonical: &[DialogMessage],
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<()> {
    validate_request(canonical)?;
    validate_request(request_messages)?;
    if !logical_start_valid(
        state.logical_start,
        canonical,
        request_messages,
        binding.session_id,
    )? {
        return Err(error("invalid logical window"));
    }
    let mut previous_end = None;
    for replacement in &state.replacements {
        if let Some(end) = previous_end {
            if replacement.start < end {
                return Err(error("replacements overlap or are not sorted"));
            }
        }
        if replacement.end < state.logical_start {
            return Err(error("replacement is below the logical window"));
        }
        if !replacement_valid(replacement, canonical, request_messages, binding)? {
            return Err(error(format!(
                "invalid replacement range {}..{}",
                replacement.start, replacement.end
            )));
        }
        previous_end = Some(replacement.end);
    }
    if !rollover_boundary_covered(&state.replacements, state.logical_start) {
        return Err(error("logical window is not covered by a handoff snapshot"));
    }
    if let Some(native) = state.native.as_ref() {
        if !native_valid(native, binding.target) {
            return Err(error("invalid native projection state"));
        }
    }
    apply(state, request_messages, binding)?;
    Ok(())
}

fn validate_apply_replacement(
    replacement: &Replacement,
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<()> {
    if replacement.session_id.as_str() != binding.session_id
        || replacement.agent_id.as_str() != binding.agent_id
        || replacement.strategy.is_empty()
        || &replacement.model != binding.target
        || !crate::config::binding_config_matches(&replacement.config, binding.config)
    {
        return Err(error("replacement binding does not match the current request"));
    }
    if replacement.start >= replacement.end || replacement.end > request_messages.len() {
        return Err(error("replacement range exceeds the request"));
    }
    let request_range = &request_messages[replacement.start..replacement.end];
    if replacement.source.len() != request_range.len() {
        return Err(error("replacement source length does not match its range"));
    }
    // Identity check precedes positional content comparison; legacy None identities fail.
    if !ordered_ids_equal(request_range, &replacement.source)
        || !identities_unique(&replacement.source)
    {
        return Err(error("replacement source identities no longer match the request"));
    }
    if !normalized_messages_equal(request_range, &replacement.source[..]) {
        return Err(error("replacement source no longer matches the request"));
    }
    let source_ids: HashSet<&str> = replacement
        .source
        .iter()
        .filter_map(message_identity)
        .map(MessageId::as_str)
        .collect();
    let mut derived_ids = HashSet::with_capacity(replacement.replacement.len());
    for message in &replacement.replacement {
        let Some(id) = message_identity(message) else {
            return Err(error("replacement derived messages lack stable identities"));
        };
        if source_ids.contains(id.as_str()) || !derived_ids.insert(id.as_str()) {
            return Err(error("replacement derived identities are duplicated or forged"));
        }
    }
    let scope = files::scope_fingerprint(&replacement.session_id, &replacement.agent_id);
    let expected_derived =
        files::derived_message_id(&replacement.strategy, scope, &replacement.source)?;
    let expected_reference =
        files::replacement_reference(scope, &expected_derived, &replacement.source)?;
    if replacement
        .replacement
        .first()
        .and_then(message_identity)
        != Some(&expected_derived)
        || replacement.reference != expected_reference
    {
        return Err(error("replacement derived identity or reference is invalid"));
    }
    if validate_tool_history(&replacement.replacement).is_err() {
        return Err(error("replacement messages are malformed"));
    }
    Ok(())
}

/// Applies a validated projection to the final post-hook messages.
///
/// Replacements substitute exact canonical ranges in order after stable message identities are
/// verified. A non-zero `logical_start` must be covered by a validated handoff snapshot starting
/// at the first message; an orphan boundary fails closed instead of omitting canonical history.
/// The result must still satisfy role order, complete tool-call/result groups and unique stable
/// identities. Canonical and derived message IDs are preserved verbatim.
pub(crate) fn apply(
    state: &ProjectionState,
    request_messages: &[DialogMessage],
    binding: &BindingParams<'_>,
) -> CoreResult<Vec<DialogMessage>> {
    validate_request(request_messages)?;
    if state.logical_start > request_messages.len() {
        return Err(error("logical window exceeds the request"));
    }
    if !rollover_boundary_covered(&state.replacements, state.logical_start) {
        return Err(error("logical window is not covered by a handoff snapshot"));
    }
    let mut output = Vec::new();
    let mut index = 0usize;
    let mut replacement_index = 0usize;
    while index < request_messages.len() {
        if let Some(replacement) = state.replacements.get(replacement_index) {
            if replacement.start < index {
                return Err(error("replacements overlap or are not sorted"));
            }
            if replacement.start == index {
                validate_apply_replacement(replacement, request_messages, binding)?;
                if replacement.end >= state.logical_start {
                    output.extend(replacement.replacement.iter().cloned());
                }
                index = replacement.end;
                replacement_index += 1;
                continue;
            }
        }
        if index >= state.logical_start {
            output.push(request_messages[index].clone());
        }
        index += 1;
    }
    for replacement in &state.replacements[replacement_index..] {
        if replacement.start < request_messages.len() {
            return Err(error("replacement range does not align with the request"));
        }
    }
    validate_request(&output)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        AcceptedReplyProof, AgentId, NativeContinuationDialect, ToolCallRequest, ToolCallResult,
        PROVIDER_CONTINUATION_KEY, THINKING_DISPLAY_KEY, TOOL_RESULT_IS_ERROR_KEY,
        TOOL_RESULT_OUTCOME_KEY, TOOL_RESULT_OUTCOME_UNKNOWN, TURN_DISPLAY_ANCHOR_KEY,
    };
    use serde_json::{json, Value};

    fn model() -> ModelSpec {
        ModelSpec::parse("provider/model:default").unwrap()
    }

    fn identified(mut message: DialogMessage, id: impl Into<String>) -> DialogMessage {
        message.id = Some(MessageId::new(id));
        message
    }

    fn with_ids(messages: Vec<DialogMessage>) -> Vec<DialogMessage> {
        messages
            .into_iter()
            .enumerate()
            .map(|(index, message)| {
                if message.id.is_some() {
                    message
                } else {
                    let id = format!("m-{index}-{}", message.timestamp_ms);
                    identified(message, id)
                }
            })
            .collect()
    }

    fn with_proof(
        mut message: DialogMessage,
        session_id: &str,
        agent_id: &str,
        input: &DialogMessage,
    ) -> DialogMessage {
        let reply_id = message.id.clone().expect("reply message identity");
        let input_id = input.id.clone().expect("input message identity");
        let proof = AcceptedReplyProof::new(
            SessionId(session_id.into()),
            AgentId(agent_id.into()),
            reply_id,
            input_id,
        );
        proof.write_to_message(&mut message).unwrap();
        message
    }

    fn tool_call(id: &str, name: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.into(),
            name: name.into(),
            arguments: serde_json::Map::new(),
        }
    }

    fn tool_result(id: &str, output: &str, timestamp_ms: u64) -> DialogMessage {
        let message = DialogMessage::tool_result(
            &ToolCallResult {
                call_id: id.into(),
                name: "read".into(),
                output: output.into(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            },
            timestamp_ms,
        );
        identified(message, format!("tool-{id}-{timestamp_ms}"))
    }

    fn history() -> Vec<DialogMessage> {
        let mut messages = with_ids(vec![
            DialogMessage::system("system prompt", 0),
            DialogMessage::user("first request", 1),
            DialogMessage::assistant("checking files", vec![tool_call("call-1", "read")], 2),
            tool_result("call-1", "file contents", 3),
            DialogMessage::assistant("first turn complete", Vec::new(), 4),
            DialogMessage::user("current request", 5),
        ]);
        let input = messages[3].clone();
        messages[4] = with_proof(messages[4].clone(), "session-1", "agent-1", &input);
        messages
    }

    fn replacement(
        canonical: &[DialogMessage],
        start: usize,
        end: usize,
        messages: Vec<DialogMessage>,
        binding: &BindingParams<'_>,
        strategy: &str,
    ) -> Replacement {
        let source = canonical[start..end].to_vec();
        let source_generation = source_generation(&canonical[..end]).unwrap();
        let scope = files::scope_fingerprint(binding.session_id, binding.agent_id);
        let derived_id = files::derived_message_id(strategy, scope, &source).unwrap();
        let replacement = messages
            .into_iter()
            .enumerate()
            .map(|(index, message)| {
                let id = if index == 0 {
                    derived_id.clone()
                } else {
                    MessageId::new(format!("{}-{index}", derived_id.as_str()))
                };
                identified(message, id.as_str())
            })
            .collect();
        let reference = files::replacement_reference(scope, &derived_id, &source).unwrap();
        Replacement {
            reference,
            start,
            end,
            source,
            replacement,
            strategy: strategy.to_string(),
            model: binding.target.clone(),
            config: binding.config.clone(),
            session_id: binding.session_id.to_string(),
            agent_id: binding.agent_id.to_string(),
            source_generation,
        }
    }

    fn native_valid_for(target: &ModelSpec) -> NativeCompaction {
        NativeCompaction {
            version: 1,
            provider: target.provider.clone(),
            model: target.model.clone(),
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "adapter-scope".into(),
            source_prefix: "a".repeat(64),
            payload: json!([{"type": "compaction"}]),
        }
    }

    #[test]
    fn ctx_acc_03_apply_replaces_whole_groups_without_mutating_canonical() {
        let canonical = history();
        let request = canonical.clone();
        let target = model();
        let config = json!({"threshold": 0.9});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: None,
        };
        assert!(validate_candidate(&state, &canonical, &request, &binding).is_ok());
        let output = apply(&state, &request, &binding).unwrap();
        assert_eq!(output.len(), 5);
        assert_eq!(output[2].content, "summary");
        assert_eq!(output[2].id, state.replacements[0].replacement[0].id);
        assert_eq!(output[3], canonical[4]);
        assert_eq!(output[3].id, canonical[4].id);
        assert_eq!(output[4], canonical[5]);
        assert_eq!(canonical[2].role, Role::Assistant);
        assert_eq!(canonical[3].content, "file contents");
    }

    #[test]
    fn ctx_acc_03_projection_never_splits_tool_groups() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let split = replacement(
            &canonical,
            2,
            3,
            vec![DialogMessage::system("split", 9)],
            &binding,
            "incremental_summary",
        );
        assert!(!replacement_valid(&split, &canonical, &canonical, &binding).unwrap());
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![split],
            native: None,
        };
        assert!(validate_candidate(&state, &canonical, &canonical, &binding).is_err());
        let mut forgiving = state.clone();
        let report =
            validate_state(&mut forgiving, &canonical, &canonical, &binding).unwrap();
        assert!(report.discarded.iter().any(|reason| reason.contains("replacement")));
        assert!(forgiving.replacements.is_empty());
    }

    #[test]
    fn ctx_acc_03_hook_modified_source_invalidates_bound_layer_but_keeps_tail() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        let mut state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement.clone()],
            native: None,
        };

        let mut changed = canonical.clone();
        changed[3].content = "hook changed tool output".into();
        assert!(!replacement_valid(&replacement, &canonical, &changed, &binding).unwrap());
        let report = validate_state(&mut state, &canonical, &changed, &binding).unwrap();
        assert!(report.changed());
        assert!(state.replacements.is_empty());
        let output = apply(&state, &changed, &binding).unwrap();
        assert_eq!(output, changed);

        let mut appended = canonical.clone();
        appended.push(identified(
            DialogMessage::user("hook appended input", 9),
            "hook-appended",
        ));
        let mut state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement.clone()],
            native: None,
        };
        assert!(replacement_valid(&replacement, &canonical, &appended, &binding).unwrap());
        let report = validate_state(&mut state, &canonical, &appended, &binding).unwrap();
        assert!(!report.changed());
        let output = apply(&state, &appended, &binding).unwrap();
        assert_eq!(output[2].content, "summary");
        assert_eq!(output[output.len() - 1].content, "hook appended input");
    }

    #[test]
    fn ctx_acc_03_validate_state_rebinds_fork_and_discards_stale_and_native() {
        let canonical = history();
        let target = model();
        let config = json!({"threshold": 0.9});
        let parent = BindingParams {
            session_id: "session-1",
            agent_id: "parent-agent",
            target: &target,
            config: &config,
        };
        let child = BindingParams {
            session_id: "session-1",
            agent_id: "child-agent",
            target: &target,
            config: &config,
        };
        let inherited = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &parent,
            "incremental_summary",
        );
        let mut foreign = inherited.clone();
        foreign.session_id = "other-session".into();
        let mut stale = inherited.clone();
        stale.agent_id = "child-agent".into();
        stale.model = ModelSpec::parse("provider/other:default").unwrap();
        let mut state = ProjectionState {
            logical_start: 0,
            replacements: vec![inherited.clone(), foreign, stale],
            native: Some(native_valid_for(&target)),
        };
        let report = validate_state(&mut state, &canonical, &canonical, &child).unwrap();
        assert!(report.rebound);
        assert!(report.changed());
        assert_eq!(state.replacements.len(), 1);
        assert_eq!(state.replacements[0].agent_id, "child-agent");
        assert_eq!(state.replacements[0].session_id, "session-1");
        let child_scope = files::scope_fingerprint("session-1", "child-agent");
        let expected_id = files::derived_message_id(
            "incremental_summary",
            child_scope,
            &inherited.source,
        )
        .unwrap();
        assert_eq!(
            state.replacements[0].replacement[0].id,
            Some(expected_id.clone())
        );
        assert_eq!(
            state.replacements[0].reference,
            files::replacement_reference(child_scope, &expected_id, &inherited.source).unwrap()
        );
        assert!(state.native.is_none());
        assert!(report
            .discarded
            .iter()
            .any(|reason| reason.contains("another session")));
        assert!(report
            .discarded
            .iter()
            .any(|reason| reason.contains("stale or incompatible")));
        assert!(report
            .discarded
            .iter()
            .any(|reason| reason.contains("forked native")));
    }

    #[test]
    fn ctx_acc_03_validate_state_forgives_bad_window_overlaps_and_invalid_native() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let valid = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        let mut bad_native = native_valid_for(&target);
        bad_native.source_prefix = "not-sha".into();
        let mut state = ProjectionState {
            logical_start: 3,
            replacements: vec![valid.clone(), valid.clone()],
            native: Some(bad_native),
        };
        let report = validate_state(&mut state, &canonical, &canonical, &binding).unwrap();
        assert_eq!(state.logical_start, 0);
        assert_eq!(state.replacements.len(), 1);
        assert!(state.native.is_none());
        assert!(report
            .discarded
            .iter()
            .any(|reason| reason.contains("logical_start")));
        assert!(report
            .discarded
            .iter()
            .any(|reason| reason.contains("overlaps")));
        assert!(report
            .discarded
            .iter()
            .any(|reason| reason.contains("invalid native")));
    }

    #[test]
    fn ctx_acc_03_validate_candidate_is_strict() {
        let canonical = history();
        let request = canonical.clone();
        let target = model();
        let other_target = ModelSpec::parse("provider/other:default").unwrap();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let other_binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &other_target,
            config: &config,
        };
        let valid = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );

        let mut overlap = ProjectionState {
            logical_start: 0,
            replacements: vec![valid.clone(), valid.clone()],
            native: None,
        };
        assert!(validate_candidate(&overlap, &canonical, &request, &binding).is_err());
        overlap.replacements.truncate(1);
        assert!(validate_candidate(&overlap, &canonical, &request, &binding).is_ok());
        assert!(validate_candidate(&overlap, &canonical, &request, &other_binding).is_err());

        let mut bad_window = overlap.clone();
        bad_window.logical_start = 3;
        assert!(validate_candidate(&bad_window, &canonical, &request, &binding).is_err());

        let mut stale_source = valid.clone();
        stale_source.source[0].content = "changed".into();
        let stale = ProjectionState {
            logical_start: 0,
            replacements: vec![stale_source],
            native: None,
        };
        assert!(validate_candidate(&stale, &canonical, &request, &binding).is_err());

        let malformed = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement(
                &canonical,
                2,
                4,
                vec![DialogMessage::assistant(
                    "",
                    vec![tool_call("orphan", "read")],
                    9,
                )],
                &binding,
                "incremental_summary",
            )],
            native: None,
        };
        assert!(validate_candidate(&malformed, &canonical, &request, &binding).is_err());

        let mut bad_native = overlap.clone();
        bad_native.native = Some(NativeCompaction {
            version: 2,
            ..native_valid_for(&target)
        });
        assert!(validate_candidate(&bad_native, &canonical, &request, &binding).is_err());

        let mut drifted_request = request.clone();
        drifted_request[3].content = "hook changed".into();
        assert!(apply(&overlap, &drifted_request, &binding).is_err());
    }

    #[test]
    fn ctx_acc_03_rollover_logical_window_emits_prefix_summary_and_keeps_current_turn() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let summary_id = files::derived_message_id(
            "handoff",
            files::scope_fingerprint("session-1", "agent-1"),
            &canonical[..4],
        )
        .unwrap();
        let summary = identified(DialogMessage::system("handoff snapshot", 9), summary_id.as_str());
        let state = ProjectionState {
            logical_start: 4,
            replacements: vec![replacement(
                &canonical,
                0,
                4,
                vec![summary.clone()],
                &binding,
                "handoff",
            )],
            native: None,
        };
        assert!(validate_candidate(&state, &canonical, &canonical, &binding).is_ok());
        let output = apply(&state, &canonical, &binding).unwrap();
        assert_eq!(output.len(), 3);
        assert_eq!(output[0], summary);
        assert_eq!(output[1], canonical[4]);
        assert_eq!(output[2], canonical[5]);

        let uncovered = ProjectionState {
            logical_start: 4,
            replacements: Vec::new(),
            native: None,
        };
        assert!(validate_candidate(&uncovered, &canonical, &canonical, &binding).is_err());
        assert!(apply(&uncovered, &canonical, &binding).is_err());

        let mut drifted = canonical.clone();
        drifted[0].content = "hook changed prefix".into();
        let mut forgiving = state.clone();
        let report = validate_state(&mut forgiving, &canonical, &drifted, &binding).unwrap();
        assert!(report.changed());
        assert_eq!(forgiving.logical_start, 0);
        assert!(forgiving.replacements.is_empty());
    }

    #[test]
    fn ctx_acc_03_rollover_handoff_and_boundary_are_atomic_across_drift_fork_and_malformed() {
        let canonical = history();
        let target = model();
        let config = json!({"threshold": 0.9});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let handoff = replacement(
            &canonical,
            0,
            4,
            vec![DialogMessage::system("handoff snapshot", 9)],
            &binding,
            "handoff",
        );
        let rollover = ProjectionState {
            logical_start: 4,
            replacements: vec![handoff.clone()],
            native: None,
        };
        assert!(validate_candidate(&rollover, &canonical, &canonical, &binding).is_ok());

        // A handoff covering beyond the boundary preserves both.
        let longer_handoff = replacement(
            &canonical,
            0,
            5,
            vec![DialogMessage::system("longer handoff snapshot", 9)],
            &binding,
            "handoff",
        );
        let later = ProjectionState {
            logical_start: 4,
            replacements: vec![longer_handoff],
            native: None,
        };
        assert!(validate_candidate(&later, &canonical, &canonical, &binding).is_ok());
        assert_eq!(apply(&later, &canonical, &binding).unwrap().len(), 2);

        // Model drift invalidates the snapshot and clears the omission boundary together.
        let other_target = ModelSpec::parse("provider/other:default").unwrap();
        let model_binding = BindingParams {
            target: &other_target,
            ..binding
        };
        assert!(validate_candidate(&rollover, &canonical, &canonical, &model_binding).is_err());
        let mut model_drift = rollover.clone();
        let report =
            validate_state(&mut model_drift, &canonical, &canonical, &model_binding).unwrap();
        assert!(report.changed());
        assert_eq!(model_drift.logical_start, 0);
        assert!(model_drift.replacements.is_empty());
        assert_eq!(apply(&model_drift, &canonical, &model_binding).unwrap(), canonical);

        // Config drift does the same.
        let other_config = json!({"threshold": 0.5});
        let config_binding = BindingParams {
            config: &other_config,
            ..binding
        };
        assert!(validate_candidate(&rollover, &canonical, &canonical, &config_binding).is_err());
        let mut config_drift = rollover.clone();
        let report =
            validate_state(&mut config_drift, &canonical, &canonical, &config_binding).unwrap();
        assert!(report.changed());
        assert_eq!(config_drift.logical_start, 0);
        assert!(config_drift.replacements.is_empty());

        // An orphan boundary is rejected strictly and cleared on reload without omitting.
        let orphan = ProjectionState {
            logical_start: 4,
            replacements: Vec::new(),
            native: None,
        };
        assert!(validate_candidate(&orphan, &canonical, &canonical, &binding).is_err());
        assert!(apply(&orphan, &canonical, &binding).is_err());
        let mut reloaded_orphan = orphan;
        let report =
            validate_state(&mut reloaded_orphan, &canonical, &canonical, &binding).unwrap();
        assert!(report.changed());
        assert_eq!(reloaded_orphan.logical_start, 0);
        assert_eq!(
            apply(&reloaded_orphan, &canonical, &binding).unwrap(),
            canonical
        );

        // A mismatched non-covering handoff and its boundary drop together.
        let short_handoff = replacement(
            &canonical,
            0,
            2,
            vec![DialogMessage::system("partial handoff", 9)],
            &binding,
            "handoff",
        );
        let mismatched = ProjectionState {
            logical_start: 4,
            replacements: vec![short_handoff],
            native: None,
        };
        assert!(validate_candidate(&mismatched, &canonical, &canonical, &binding).is_err());
        assert!(apply(&mismatched, &canonical, &binding).is_err());
        let mut mismatched_state = mismatched;
        let report =
            validate_state(&mut mismatched_state, &canonical, &canonical, &binding).unwrap();
        assert!(report.changed());
        assert_eq!(mismatched_state.logical_start, 0);
        assert!(mismatched_state.replacements.is_empty());

        // Malformed boundaries clear the boundary but preserve a valid snapshot.
        for broken_start in [3usize, 6usize] {
            let broken = ProjectionState {
                logical_start: broken_start,
                replacements: vec![handoff.clone()],
                native: None,
            };
            assert!(validate_candidate(&broken, &canonical, &canonical, &binding).is_err());
            let mut reloaded = broken;
            let report =
                validate_state(&mut reloaded, &canonical, &canonical, &binding).unwrap();
            assert!(report.changed());
            assert_eq!(reloaded.logical_start, 0);
            assert_eq!(reloaded.replacements.len(), 1);
            assert_eq!(reloaded.replacements[0].strategy, "handoff");
            let output = apply(&reloaded, &canonical, &binding).unwrap();
            assert_eq!(output[0], reloaded.replacements[0].replacement[0]);
            assert_eq!(&output[1..], &canonical[4..]);
        }

        // Same-session fork rebinds a valid snapshot and preserves the boundary.
        let child = BindingParams {
            agent_id: "child-agent",
            ..binding
        };
        let mut forked = rollover.clone();
        let report =
            validate_state_with_fork(&mut forked, &canonical, &canonical, &child, true).unwrap();
        assert!(report.rebound);
        assert_eq!(forked.logical_start, 4);
        assert_eq!(forked.replacements.len(), 1);
        assert_eq!(forked.replacements[0].strategy, "handoff");
        assert_eq!(forked.replacements[0].agent_id, "child-agent");
        assert!(validate_candidate(&forked, &canonical, &canonical, &child).is_ok());

        // A stale snapshot on fork drops snapshot and boundary together.
        let mut stale_handoff = handoff;
        stale_handoff.model = ModelSpec::parse("provider/other:default").unwrap();
        let mut stale_fork = ProjectionState {
            logical_start: 4,
            replacements: vec![stale_handoff],
            native: None,
        };
        let report =
            validate_state_with_fork(&mut stale_fork, &canonical, &canonical, &child, true)
                .unwrap();
        assert!(report.changed());
        assert_eq!(stale_fork.logical_start, 0);
        assert!(stale_fork.replacements.is_empty());
    }

    #[test]
    fn handoff_rejects_stale_source_generation_and_preserves_appended_history() {
        let canonical = history();
        let target = model();
        let config = json!({"threshold": 0.9});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let handoff = replacement(
            &canonical,
            0,
            4,
            vec![DialogMessage::system("handoff snapshot", 9)],
            &binding,
            "handoff",
        );
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![handoff],
            native: None,
        };
        assert!(validate_candidate(&state, &canonical, &canonical, &binding).is_ok());

        let mut appended = canonical.clone();
        appended.push(identified(DialogMessage::user("later", 10), "later-source"));
        assert!(validate_candidate(&state, &appended, &appended, &binding).is_ok());
        let output = apply(&state, &appended, &binding).unwrap();
        assert_eq!(&output[1..], &appended[4..]);

        let mut changed = canonical.clone();
        changed[1].content.push_str(" changed");
        assert!(validate_candidate(&state, &changed, &changed, &binding).is_err());
        let mut reloaded = state.clone();
        let report = validate_state(&mut reloaded, &changed, &changed, &binding).unwrap();
        assert!(report.changed());
        assert!(reloaded.replacements.is_empty());
        assert_eq!(apply(&reloaded, &changed, &binding).unwrap(), changed);

        let mut forged_generation = state;
        forged_generation.replacements[0].source_generation = source_generation(&[]).unwrap();
        assert!(validate_candidate(&forged_generation, &canonical, &canonical, &binding).is_err());
    }

    #[test]
    fn ctx_acc_03_settled_boundary_and_units_keep_active_turn_and_whole_groups() {
        let canonical = history();
        assert_eq!(
            settled_boundary(&canonical, "session-1").unwrap(),
            5
        );
        assert_eq!(
            settled_units(&canonical, 0, "session-1").unwrap(),
            vec![
                SettledUnit { start: 2, end: 4 },
                SettledUnit { start: 4, end: 5 },
            ]
        );
        assert_eq!(
            settled_units(&canonical, 2, "session-1").unwrap(),
            vec![
                SettledUnit { start: 2, end: 4 },
                SettledUnit { start: 4, end: 5 },
            ]
        );
        assert!(settled_units(&canonical, 5, "session-1")
            .unwrap()
            .is_empty());
        assert!(settled_units(&canonical, 3, "session-1").is_err());

        let mut trailing_incomplete = canonical[..5].to_vec();
        trailing_incomplete.push(identified(
            DialogMessage::assistant("", vec![tool_call("call-2", "read")], 6),
            "trailing-assistant",
        ));
        assert_eq!(
            settled_boundary(&trailing_incomplete, "session-1").unwrap(),
            5
        );
        assert_eq!(
            settled_units(&trailing_incomplete, 0, "session-1").unwrap(),
            vec![
                SettledUnit { start: 2, end: 4 },
                SettledUnit { start: 4, end: 5 },
            ]
        );
        assert!(validate_request(&trailing_incomplete).is_err());

        let mut multi = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("reply", Vec::new(), 2),
            DialogMessage::assistant("", vec![tool_call("call-1", "read")], 3),
            tool_result("call-1", "contents", 4),
            DialogMessage::assistant("final reply", Vec::new(), 5),
            DialogMessage::user("current", 6),
        ]);
        multi[2] = with_proof(multi[2].clone(), "session-1", "agent-1", &multi[1]);
        multi[5] = with_proof(multi[5].clone(), "session-1", "agent-1", &multi[4]);
        assert_eq!(
            settled_boundary(&multi, "session-1").unwrap(),
            6
        );
        assert_eq!(
            settled_units(&multi, 0, "session-1").unwrap(),
            vec![
                SettledUnit { start: 2, end: 3 },
                SettledUnit { start: 3, end: 5 },
                SettledUnit { start: 5, end: 6 },
            ]
        );
    }

    #[test]
    fn ctx_acc_03_source_generation_is_prefix_stable_and_content_sensitive() {
        let canonical = history();
        let prefix = source_generation(&canonical[..4]).unwrap();
        assert_eq!(prefix, source_generation(&canonical[..4]).unwrap());
        assert_ne!(prefix, source_generation(&canonical[..5]).unwrap());
        let mut changed = canonical[..4].to_vec();
        changed[3].content = "changed".into();
        assert_ne!(prefix, source_generation(&changed).unwrap());
        let mut extended = canonical.clone();
        extended.push(identified(DialogMessage::user("later", 9), "source-later"));
        assert_eq!(prefix, source_generation(&extended[..4]).unwrap());
        assert_ne!(
            source_generation(&[]).unwrap(),
            source_generation(&[DialogMessage::system("", 0)]).unwrap()
        );
    }

    #[test]
    fn ctx_acc_03_validate_request_rejects_malformed_role_and_tool_groups() {
        let canonical = history();
        assert!(validate_request(&canonical).is_ok());
        assert!(validate_request(&[]).is_ok());

        let mut missing_result = canonical.clone();
        missing_result.remove(3);
        assert!(validate_request(&missing_result).is_err());

        let orphan = vec![tool_result("call-orphan", "output", 0)];
        assert!(validate_request(&orphan).is_err());

        let mut non_assistant_call = vec![identified(DialogMessage::user("input", 0), "non-assistant")];
        non_assistant_call[0]
            .tool_calls
            .push(tool_call("call-1", "read"));
        assert!(validate_request(&non_assistant_call).is_err());

        let mut misplaced_marker = vec![identified(DialogMessage::user("input", 0), "misplaced")];
        misplaced_marker[0]
            .extra
            .insert(TOOL_RESULT_IS_ERROR_KEY.into(), Value::Bool(false));
        assert!(validate_request(&misplaced_marker).is_err());
    }

    #[test]
    fn ctx_acc_03_replacement_valid_binds_scope_model_config_and_request_range() {
        let canonical = history();
        let request = canonical.clone();
        let target = model();
        let config = json!({"threshold": 0.9});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        assert!(replacement_valid(&replacement, &canonical, &request, &binding).unwrap());

        let mut changed_request = request.clone();
        changed_request[3].content = "hook changed".into();
        assert!(!replacement_valid(&replacement, &canonical, &changed_request, &binding).unwrap());

        let other_model = ModelSpec::parse("provider/other:default").unwrap();
        let other_binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &other_model,
            config: &config,
        };
        assert!(!replacement_valid(&replacement, &canonical, &request, &other_binding).unwrap());

        let other_agent = BindingParams {
            session_id: "session-1",
            agent_id: "agent-2",
            target: &target,
            config: &config,
        };
        assert!(!replacement_valid(&replacement, &canonical, &request, &other_agent).unwrap());

        let mut appended = request.clone();
        appended.push(identified(DialogMessage::user("hook tail", 9), "hook-tail"));
        assert!(replacement_valid(&replacement, &canonical, &appended, &binding).unwrap());
    }

    #[test]
    fn ctx_acc_03_projection_binding_ignores_triggers_and_history_across_reload_and_rollover() {
        let canonical = history();
        let request = canonical.clone();
        let target = model();
        let mut enabled = serde_json::to_value(crate::config::ContextConfig::default()).unwrap();
        enabled.as_object_mut().unwrap().remove("enable_history");
        let disabled = serde_json::to_value(
            crate::config::parse_section(Some(&json!({"triggers": [], "enable_history": false}))).unwrap(),
        )
        .unwrap();
        let other = serde_json::to_value(
            crate::config::parse_section(Some(&json!({"triggers": [], "threshold": 0.8})))
                .unwrap(),
        )
        .unwrap();
        let enabled_binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &enabled,
        };
        let disabled_binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &disabled,
        };
        let other_binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &other,
        };

        // A legacy replacement created with both triggers survives reload with empty triggers
        // and re-enabling them.
        let legacy_replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &enabled_binding,
            "incremental_summary",
        );
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![legacy_replacement],
            native: None,
        };
        for binding in [&disabled_binding, &enabled_binding] {
            assert!(
                replacement_valid(&state.replacements[0], &canonical, &request, binding).unwrap()
            );
            assert!(validate_candidate(&state, &canonical, &request, binding).is_ok());
            let mut reloaded = state.clone();
            let report = validate_state(&mut reloaded, &canonical, &request, binding).unwrap();
            assert!(!report.changed());
            assert!(reloaded == state);
        }
        assert!(!replacement_valid(&state.replacements[0], &canonical, &request, &other_binding).unwrap());
        let mut drifted = state.clone();
        let report = validate_state(&mut drifted, &canonical, &request, &other_binding).unwrap();
        assert!(report.changed());
        assert!(drifted.replacements.is_empty());

        // A replacement created while triggers are disabled remains compatible when re-enabled.
        let new_replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &disabled_binding,
            "incremental_summary",
        );
        let new_state = ProjectionState {
            logical_start: 0,
            replacements: vec![new_replacement],
            native: None,
        };
        assert!(validate_candidate(&new_state, &canonical, &request, &enabled_binding).is_ok());

        // A rollover handoff and logical window survive the same reload/re-enable cycle.
        let handoff = replacement(
            &canonical,
            0,
            4,
            vec![DialogMessage::system("handoff", 9)],
            &enabled_binding,
            "handoff",
        );
        let rollover = ProjectionState {
            logical_start: 4,
            replacements: vec![handoff],
            native: None,
        };
        for binding in [&disabled_binding, &enabled_binding] {
            assert!(validate_candidate(&rollover, &canonical, &request, binding).is_ok());
            let mut reloaded = rollover.clone();
            let report = validate_state(&mut reloaded, &canonical, &request, binding).unwrap();
            assert!(!report.changed());
            assert!(reloaded == rollover);
            let output = apply(&reloaded, &canonical, binding).unwrap();
            assert_eq!(output[0].content, "handoff");
            assert_eq!(&output[1..], &canonical[4..]);
        }
        let mut rollover_drift = rollover.clone();
        let report = validate_state(&mut rollover_drift, &canonical, &request, &other_binding).unwrap();
        assert!(report.changed());
        assert_eq!(rollover_drift.logical_start, 0);
        assert!(rollover_drift.replacements.is_empty());
    }

    #[test]
    fn ctx_acc_03_normalized_prefix_accepts_runtime_mask_and_rejects_hook_edit_before_range() {
        let mut canonical = history();
        canonical[2]
            .extra
            .insert(TURN_DISPLAY_ANCHOR_KEY.into(), json!({"kind": "assistant"}));
        canonical[3]
            .extra
            .insert(THINKING_DISPLAY_KEY.into(), json!({"text": "tool thought"}));
        let request: Vec<DialogMessage> = canonical
            .iter()
            .map(normalized_message)
            .collect();
        assert!(normalized_message_eq(&normalized_message(&canonical[2]), &request[2]));
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        let mut state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement.clone()],
            native: None,
        };
        let report =
            validate_state(&mut state, &canonical, &request, &binding).unwrap();
        assert!(!report.changed());
        assert_eq!(state.replacements.len(), 1);
        assert!(validate_candidate(&state, &canonical, &request, &binding).is_ok());
        let output = apply(&state, &request, &binding).unwrap();
        assert_eq!(output[2].content, "summary");

        let mut hook_edit = request.clone();
        hook_edit[1].content = "hook changed before range".into();
        assert!(!replacement_valid(&replacement, &canonical, &hook_edit, &binding).unwrap());
        let mut state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: None,
        };
        let report =
            validate_state(&mut state, &canonical, &hook_edit, &binding).unwrap();
        assert!(report.changed());
        assert!(state.replacements.is_empty());
    }

    #[test]
    fn ctx_acc_03_shared_eligibility_stops_before_protected_evidence_and_current_turn() {
        let mut canonical = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", Vec::new(), 2),
            DialogMessage::assistant("", vec![tool_call("call-1", "read")], 3),
        ]);
        let mut unknown = tool_result("call-1", "tool output", 4);
        unknown.extra.insert(
            TOOL_RESULT_OUTCOME_KEY.into(),
            Value::String(TOOL_RESULT_OUTCOME_UNKNOWN.into()),
        );
        unknown
            .extra
            .insert(TOOL_RESULT_IS_ERROR_KEY.into(), Value::Bool(true));
        canonical.push(unknown);
        canonical.push(identified(
            DialogMessage::user("current request", 5),
            "eligibility-current",
        ));
        canonical[2] =
            with_proof(canonical[2].clone(), "session-1", "agent-1", &canonical[1]);

        assert_eq!(
            unit_retention(&canonical, 2, 3),
            None,
            "assistant answer is eligible"
        );
        assert_eq!(
            unit_retention(&canonical, 0, 1),
            Some("required context")
        );
        assert_eq!(
            protected_unit_reason(&canonical, 3, 5),
            Some("unknown tool outcome is required evidence")
        );
        assert_eq!(
            eligible_prefix_boundary(&canonical, "session-1").unwrap(),
            3,
            "stops before the protected tool group"
        );
        assert_eq!(
            eligible_settled_units(&canonical, 0, "session-1").unwrap(),
            vec![SettledUnit { start: 2, end: 3 }]
        );
        assert_eq!(
            eligible_prefix_end(&canonical, 2, "session-1").unwrap(),
            3,
            "semantic summary after protected units stops before the next protected unit"
        );

        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let protected_replacement = replacement(
            &canonical,
            3,
            5,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![protected_replacement],
            native: None,
        };
        assert!(validate_candidate(&state, &canonical, &canonical, &binding).is_err());
        let beyond_protected = ProjectionState {
            logical_start: 5,
            replacements: Vec::new(),
            native: None,
        };
        assert!(validate_candidate(&beyond_protected, &canonical, &canonical, &binding).is_err());

        let first_turn = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("only prompt", 1),
        ]);
        assert_eq!(
            eligible_prefix_boundary(&first_turn, "session-1").unwrap(),
            0
        );

        let mut duplicate_errors = with_ids(vec![
            DialogMessage::user("first", 0),
            DialogMessage::assistant("done", Vec::new(), 1),
            tool_result("call-a", "same error", 2),
            tool_result("call-b", "same error", 3),
            DialogMessage::user("current", 4),
        ]);
        duplicate_errors[2]
            .extra
            .insert(TOOL_RESULT_IS_ERROR_KEY.into(), Value::Bool(true));
        duplicate_errors[3]
            .extra
            .insert(TOOL_RESULT_IS_ERROR_KEY.into(), Value::Bool(true));
        assert_eq!(protected_unit_reason(&duplicate_errors, 2, 4), None);
        let mut unique_error = vec![tool_result("call-a", "unique error", 2)];
        unique_error[0]
            .extra
            .insert(TOOL_RESULT_IS_ERROR_KEY.into(), Value::Bool(true));
        assert_eq!(
            protected_unit_reason(&unique_error, 0, 1),
            Some("unique error evidence")
        );
        let mut marked = canonical.clone();
        marked[2]
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.into(), json!({"opaque": true}));
        assert_eq!(protected_unit_reason(&marked, 2, 3), None);
        assert_eq!(
            unit_retention(&marked, 2, 3),
            Some("required native continuation")
        );
        assert_eq!(
            eligible_prefix_boundary(&marked, "session-1").unwrap(),
            3,
            "settled provider continuations do not block semantic prefix selection"
        );
        let mut continuation_only = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("first", 1),
            DialogMessage::assistant("answer", Vec::new(), 2),
            DialogMessage::user("current", 3),
        ]);
        continuation_only[2] =
            with_proof(continuation_only[2].clone(), "session-1", "agent-1", &continuation_only[1]);
        continuation_only[2]
            .extra
            .insert(PROVIDER_CONTINUATION_KEY.into(), json!({"opaque": true}));
        assert_eq!(
            eligible_prefix_boundary(&continuation_only, "session-1").unwrap(),
            3,
            "settled continuation is eligible for semantic compaction and runtime skip"
        );
    }

    #[test]
    fn ctx_acc_03_fork_owner_rebinds_markers_and_clears_native_without_replacements() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let parent = BindingParams {
            session_id: "session-1",
            agent_id: "parent-agent",
            target: &target,
            config: &config,
        };
        let child = BindingParams {
            session_id: "session-1",
            agent_id: "child-agent",
            target: &target,
            config: &config,
        };
        let parent_scope = files::scope_fingerprint("session-1", "parent-agent");
        let child_scope = files::scope_fingerprint("session-1", "child-agent");
        let parent_ref = files::source_ref(&canonical, parent_scope, 3).unwrap();
        let marker = format!(
            "[context_management:prune omitted; source=context://history/{parent_ref}]"
        );
        let replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system(marker.clone(), 9)],
            &parent,
            "prune",
        );
        let parent_reference = replacement.reference.clone();
        let native = native_valid_for(&target);
        let mut state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: Some(native),
        };
        let report = validate_state_with_fork(
            &mut state,
            &canonical,
            &canonical,
            &child,
            true,
        )
        .unwrap();
        assert!(report.rebound);
        assert_eq!(state.replacements.len(), 1);
        assert_eq!(state.replacements[0].agent_id, "child-agent");
        assert_eq!(state.replacements[0].replacement[0].content, format!(
            "[context_management:prune omitted; source=context://history/{}]",
            files::source_ref(&canonical, child_scope, 3).unwrap()
        ));
        let remapped = state.replacements[0].replacement[0].content
            .trim_end_matches(']')
            .rsplit_once("context://history/")
            .unwrap()
            .1;
        assert_eq!(
            files::resolve_source_reference(&canonical, child_scope, remapped).unwrap(),
            3
        );
        assert!(files::decode_ref(remapped, parent_scope).is_err());
        let child_derived = files::derived_message_id(
            "prune",
            child_scope,
            &state.replacements[0].source,
        )
        .unwrap();
        assert_eq!(
            state.replacements[0].replacement[0].id,
            Some(child_derived.clone())
        );
        assert!(!state.replacements[0].reference.is_empty());
        assert_eq!(
            state.replacements[0].reference,
            files::replacement_reference(
                child_scope,
                &child_derived,
                &state.replacements[0].source
            )
            .unwrap()
        );
        assert!(state.native.is_none());
        assert!(report.discarded.iter().any(|reason| reason.contains("forked native")));
        assert!(!parent_reference.is_empty());

        let mut native_only = ProjectionState {
            logical_start: 0,
            replacements: Vec::new(),
            native: Some(native_valid_for(&target)),
        };
        let report = validate_state_with_fork(
            &mut native_only,
            &canonical,
            &canonical,
            &child,
            true,
        )
        .unwrap();
        assert!(report.rebound);
        assert!(report.changed());
        assert!(native_only.native.is_none());
    }

    #[test]
    fn ctx_acc_03_projection_requires_exact_message_and_derived_identities() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let valid = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        assert!(replacement_valid(&valid, &canonical, &canonical, &binding).unwrap());

        let mut wrong_source_id = valid.clone();
        wrong_source_id.source[0].id = Some(MessageId::new("forged-source"));
        assert!(!replacement_valid(&wrong_source_id, &canonical, &canonical, &binding).unwrap());

        let mut missing_source_id = valid.clone();
        missing_source_id.source[0].id = None;
        assert!(!replacement_valid(&missing_source_id, &canonical, &canonical, &binding).unwrap());

        let mut reordered_source_ids = valid.clone();
        reordered_source_ids.source.swap(0, 1);
        assert!(
            !replacement_valid(&reordered_source_ids, &canonical, &canonical, &binding).unwrap()
        );

        let mut missing_derived_id = valid.clone();
        missing_derived_id.replacement[0].id = None;
        assert!(!replacement_valid(&missing_derived_id, &canonical, &canonical, &binding).unwrap());

        let mut forged_derived_id = valid.clone();
        forged_derived_id.replacement[0].id = canonical[2].id.clone();
        assert!(!replacement_valid(&forged_derived_id, &canonical, &canonical, &binding).unwrap());

        let mut duplicate_derived_id = valid.clone();
        duplicate_derived_id
            .replacement
            .push(valid.replacement[0].clone());
        assert!(
            !replacement_valid(&duplicate_derived_id, &canonical, &canonical, &binding).unwrap()
        );

        let mut wrong_request_id = canonical.clone();
        wrong_request_id[3].id = Some(MessageId::new("hook-forged-id"));
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![valid],
            native: None,
        };
        assert!(apply(&state, &wrong_request_id, &binding).is_err());
        assert!(validate_candidate(&state, &canonical, &wrong_request_id, &binding).is_err());

        let mut duplicate_history = canonical.clone();
        duplicate_history[1].id = duplicate_history[0].id.clone();
        assert!(validate_request(&duplicate_history).is_err());

        let mut legacy = with_ids(vec![
            DialogMessage::user("first", 0),
            DialogMessage::assistant("answer", Vec::new(), 1),
            DialogMessage::user("current", 2),
        ]);
        legacy[1].id = None;
        assert_eq!(
            protected_unit_reason(&legacy, 1, 2),
            Some("message identity unavailable")
        );
        assert!(eligible_settled_units(&legacy, 0, "session-1")
            .unwrap()
            .is_empty());
        assert_eq!(eligible_prefix_boundary(&legacy, "session-1").unwrap(), 0);
    }

    #[test]
    fn ctx_acc_03_confirmed_bound_preserves_all_pending_requests_and_requires_proof() {
        let mut messages = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("A", 1),
            DialogMessage::assistant("reply A", Vec::new(), 2),
            DialogMessage::user("B pending", 3),
            DialogMessage::user("C pending", 4),
            DialogMessage::user("D pending", 5),
        ]);
        messages[2] = with_proof(messages[2].clone(), "session-1", "agent-1", &messages[1]);
        assert_eq!(
            confirmed_prefix_boundary(&messages, "session-1").unwrap(),
            3,
            "only A request plus its accepted reply are confirmed"
        );
        assert_eq!(settled_boundary(&messages, "session-1").unwrap(), 3);
        assert_eq!(
            confirmed_prefix_boundary(&messages, "other-session").unwrap(),
            0,
            "proofs from another session never confirm this scope"
        );
        assert_eq!(settled_boundary(&messages, "other-session").unwrap(), 0);

        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let confirmed_replacement = replacement(
            &messages,
            0,
            3,
            vec![DialogMessage::system("summary A", 9)],
            &binding,
            "incremental_summary",
        );
        assert!(
            replacement_valid(&confirmed_replacement, &messages, &messages, &binding).unwrap()
        );
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![confirmed_replacement.clone()],
            native: None,
        };
        assert!(validate_candidate(&state, &messages, &messages, &binding).is_ok());
        let pending_replacement = replacement(
            &messages,
            0,
            4,
            vec![DialogMessage::system("summary too far", 9)],
            &binding,
            "incremental_summary",
        );
        assert!(validate_candidate(
            &ProjectionState {
                logical_start: 0,
                replacements: vec![pending_replacement],
                native: None,
            },
            &messages,
            &messages,
            &binding,
        )
        .is_err());

        let mut later_success = messages.clone();
        later_success.push(identified(
            DialogMessage::assistant("reply D", Vec::new(), 6),
            "later-reply",
        ));
        later_success[6] =
            with_proof(later_success[6].clone(), "session-1", "agent-1", &later_success[5]);
        assert_eq!(
            confirmed_prefix_boundary(&later_success, "session-1").unwrap(),
            7,
            "a later accepted reply confirms the whole exact prefix"
        );

        let no_proof = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("only request", 1),
            DialogMessage::assistant("draft answer", Vec::new(), 2),
        ]);
        assert_eq!(confirmed_prefix_boundary(&no_proof, "session-1").unwrap(), 0);
        assert_eq!(settled_boundary(&no_proof, "session-1").unwrap(), 0);
        assert!(settled_units(&no_proof, 0, "session-1").unwrap().is_empty());
        assert_eq!(eligible_prefix_boundary(&no_proof, "session-1").unwrap(), 0);

        let mut legacy = messages.clone();
        legacy[1].id = None;
        assert_eq!(confirmed_prefix_boundary(&legacy, "session-1").unwrap(), 0);

        let mut hook_modified = messages.clone();
        hook_modified[1].content = "hook changed A".into();
        assert!(
            !replacement_valid(&confirmed_replacement, &messages, &hook_modified, &binding)
                .unwrap()
        );
        let mut hook_omitted = messages.clone();
        hook_omitted.remove(1);
        assert!(
            !replacement_valid(&confirmed_replacement, &messages, &hook_omitted, &binding)
                .unwrap()
        );
    }

    #[test]
    fn ctx_acc_03_toolcall_reply_confirms_completed_groups_and_protects_pending_group() {
        let mut messages = with_ids(vec![
            DialogMessage::system("system", 0),
            DialogMessage::user("A", 1),
            DialogMessage::assistant("", vec![tool_call("read", "read")], 2),
            tool_result("read", "read output", 3),
            DialogMessage::assistant("", vec![tool_call("file", "read")], 4),
            tool_result("file", "file output", 5),
            DialogMessage::assistant("", vec![tool_call("test", "read")], 6),
            tool_result("test", "test results", 7),
        ]);
        messages[2] = with_proof(messages[2].clone(), "session-1", "agent-1", &messages[1]);
        messages[4] = with_proof(messages[4].clone(), "session-1", "agent-1", &messages[3]);
        messages[6] = with_proof(messages[6].clone(), "session-1", "agent-1", &messages[5]);
        assert_eq!(
            confirmed_prefix_boundary(&messages, "session-1").unwrap(),
            6,
            "completed read+file groups are confirmed; the newest test call and results stay out"
        );
        assert_eq!(settled_boundary(&messages, "session-1").unwrap(), 6);
        assert_eq!(
            settled_units(&messages, 0, "session-1").unwrap(),
            vec![
                SettledUnit { start: 2, end: 4 },
                SettledUnit { start: 4, end: 6 },
            ]
        );
        assert_eq!(eligible_prefix_boundary(&messages, "session-1").unwrap(), 6);

        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let state = ProjectionState {
            logical_start: 6,
            replacements: vec![replacement(
                &messages,
                0,
                6,
                vec![DialogMessage::system("handoff completed work", 9)],
                &binding,
                "handoff",
            )],
            native: None,
        };
        assert!(validate_candidate(&state, &messages, &messages, &binding).is_ok());
        let output = apply(&state, &messages, &binding).unwrap();
        assert_eq!(output.len(), 3);
        assert_eq!(output[1], messages[6]);
        assert_eq!(output[2], messages[7]);
        let mut too_far = state.clone();
        too_far.logical_start = 7;
        assert!(validate_candidate(&too_far, &messages, &messages, &binding).is_err());
        let mut pending_covered = state.clone();
        pending_covered.logical_start = 0;
        pending_covered.replacements = vec![replacement(
            &messages,
            0,
            8,
            vec![DialogMessage::system("covers pending", 9)],
            &binding,
            "incremental_summary",
        )];
        assert!(validate_candidate(&pending_covered, &messages, &messages, &binding).is_err());

        let mut later = messages.clone();
        later.push(identified(
            DialogMessage::assistant("done", Vec::new(), 8),
            "done-reply",
        ));
        later[8] = with_proof(later[8].clone(), "session-1", "agent-1", &later[7]);
        assert_eq!(
            confirmed_prefix_boundary(&later, "session-1").unwrap(),
            9
        );
    }

    #[test]
    fn ctx_acc_03_effective_prefix_origins_map_by_stable_ids_only() {
        let canonical = history();
        let target = model();
        let config = json!({});
        let binding = BindingParams {
            session_id: "session-1",
            agent_id: "agent-1",
            target: &target,
            config: &config,
        };
        let replacement = replacement(
            &canonical,
            2,
            4,
            vec![DialogMessage::system("summary", 9)],
            &binding,
            "incremental_summary",
        );
        let derived_id = replacement.replacement[0].id.clone().unwrap();
        let state = ProjectionState {
            logical_start: 0,
            replacements: vec![replacement],
            native: None,
        };
        let projected = apply(&state, &canonical, &binding).unwrap();
        let origins =
            effective_prefix_origins(&state, &canonical, &projected, &binding).unwrap();
        assert_eq!(origins.len(), projected.len());
        assert_eq!(
            origins[0],
            EffectiveOrigin::Canonical {
                id: canonical[0].id.clone().unwrap(),
                canonical_index: 0,
            }
        );
        assert_eq!(
            origins[2],
            EffectiveOrigin::Derived {
                derived_id: derived_id.clone(),
                replacement_reference: state.replacements[0].reference.clone(),
                source_ids: vec![
                    canonical[2].id.clone().unwrap(),
                    canonical[3].id.clone().unwrap(),
                ],
            }
        );
        assert_eq!(
            origins[3],
            EffectiveOrigin::Canonical {
                id: canonical[4].id.clone().unwrap(),
                canonical_index: 4,
            }
        );

        let mut missing = projected.clone();
        missing[0].id = None;
        assert!(effective_prefix_origins(&state, &canonical, &missing, &binding).is_err());
        let mut covered = projected.clone();
        covered[2] = canonical[2].clone();
        assert!(effective_prefix_origins(&state, &canonical, &covered, &binding).is_err());
    }
}
