//! Backend-agnostic helpers shared by the memory and JSONL stores (`STR-API-03`).

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    agent_history_binding_bytes, session_metadata_keys, validate_agent_recovery_record, AgentId,
    AgentRecovery, ChildConversation, DialogMessage, ModelFieldPatch, ModelSpec, Role, SessionId,
    SessionMeta, SessionModelPatch,
};
use sha2::{Digest, Sha256};


/// Stable error for message operations on a session that was never created (or was deleted).
pub(crate) fn unknown_session(session_id: &SessionId) -> CoreError {
    CoreError::External {
        extension: "session_store".to_string(),
        message: format!("unknown session '{}'", session_id.0),
    }
}

/// Stable error for `create_session` when the session ID already exists (`PROTO-API-06`).
pub(crate) fn duplicate_session(session_id: &SessionId) -> CoreError {
    CoreError::External {
        extension: "session_store".to_string(),
        message: format!("session '{}' already exists", session_id.0),
    }
}

/// Stable error for malformed or unencodable persisted data.
pub(crate) fn data_error(message: impl Into<String>) -> CoreError {
    CoreError::External { extension: "session_store".to_string(), message: message.into() }
}

/// Validates one per-agent recovery record for the bound session and requested agent
/// (`PROTO-API-06`, `STR-API-03`). Validation is structural only; phases never grant authority.
pub(crate) fn validate_recovery_record(
    session_id: &SessionId,
    agent_id: &AgentId,
    recovery: &AgentRecovery,
) -> CoreResult<()> {
    validate_agent_recovery_record(recovery, session_id, agent_id)
        .map_err(|_| data_error("invalid agent recovery record"))
}

/// Restored process-local or weak-durability recovery preserves settings, inbox and artifact
/// references while clearing retry freshness (`STR-API-03`).
pub(crate) fn invalidate_restored_recovery(recovery: AgentRecovery) -> AgentRecovery {
    recovery.with_invalidated_retry_freshness()
}

/// Reports whether `record` exactly binds the supplied committed agent history
/// (`PROTO-API-06`).
pub(crate) fn recovery_binds_history(record: &AgentRecovery, messages: &[DialogMessage]) -> bool {
    let Ok(bytes) = agent_history_binding_bytes(messages) else {
        return false;
    };
    let digest = Sha256::digest(&bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest.iter().copied() {
        use std::fmt::Write;
        if write!(&mut hex, "{byte:02x}").is_err() {
            return false;
        }
    }
    record.history_binding.matches_history(messages, &hex)
}

/// Reports whether `current` is valid monotonic non-rollback progress from `captured` for the
/// same session and agent (`STR-API-06`).
pub(crate) fn recovery_is_monotonic_progress(
    captured: &AgentRecovery,
    current: &AgentRecovery,
) -> bool {
    captured.validate().is_ok()
        && current.validate().is_ok()
        && captured.session_id == current.session_id
        && captured.agent_id == current.agent_id
        && current.validate_progress_from(captured).is_ok()
}
/// Compares the immutable identity fields of a child registration.
///
/// Resume time is updated only through the lease's explicit resume operation.
pub(crate) fn child_registration_matches(
    existing: &ChildConversation,
    candidate: &ChildConversation,
) -> bool {
    existing.child_agent_id == candidate.child_agent_id
        && existing.parent_agent_id == candidate.parent_agent_id
        && existing.role == candidate.role
        && existing.title == candidate.title
        && existing.context_mode == candidate.context_mode
        && existing.created_at == candidate.created_at
}

/// Returns the comparison key for optional user-facing child names: nonblank titles after
/// trimming, compared case-sensitively within one session (`PROTO-API-06`).
pub(crate) fn child_name_key(conversation: &ChildConversation) -> Option<&str> {
    conversation
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty())
}

/// Reports whether `candidate` would reuse `existing`'s trimmed nonblank name for a different
/// child identity. Anonymous and legacy duplicate registrations remain readable.
pub(crate) fn child_name_conflicts(
    existing: &ChildConversation,
    candidate: &ChildConversation,
) -> bool {
    let Some(candidate_name) = child_name_key(candidate) else {
        return false;
    };
    existing.child_agent_id != candidate.child_agent_id
        && child_name_key(existing) == Some(candidate_name)
}

/// Checks reserved model-selection fields without changing metadata (`PROTO-API-01`, `STR-API-06`).
pub(crate) fn model_metadata_is_valid(meta: &SessionMeta) -> bool {
    rcode_protocol::SessionModelConfig::from_metadata(&meta.metadata).is_ok()
}


/// Stable error for an operation attempted through an already-released lease (`STR-API-05`).
pub(crate) fn released_lease(session_id: &SessionId) -> CoreError {
    CoreError::External {
        extension: "session_store".to_string(),
        message: format!("session lease for '{}' has been released", session_id.0),
    }
}

/// Combines a standalone operation result with its lease cleanup result: an operation error
/// wins, otherwise a cleanup error is surfaced (`STR-API-05`).
pub(crate) fn released<T>(result: CoreResult<T>, cleanup: CoreResult<()>) -> CoreResult<T> {
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), _) => Err(error),
    }
}

/// Applies only the requested model-selection fields to authoritative session metadata.
// Spec: PROTO-API-06, STR-API-05
pub(crate) fn patch_session_model_meta(
    meta: &mut SessionMeta,
    patch: &SessionModelPatch,
) -> CoreResult<bool> {
    let requires_validation = matches!(&patch.primary, ModelFieldPatch::SetIfAbsent(_))
        || matches!(&patch.fallbacks, ModelFieldPatch::SetIfAbsent(_));
    if requires_validation && !model_metadata_is_valid(meta) {
        return Err(data_error("stored session contains invalid model metadata"));
    }

    let mut changed = false;

    match &patch.primary {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= meta.metadata.remove(session_metadata_keys::MODEL).is_some();
        }
        ModelFieldPatch::Set(model) => {
            let matches = meta
                .metadata
                .get(session_metadata_keys::MODEL)
                .map_or(false, |raw| {
                    ModelSpec::parse(raw).map_or(false, |current| &current == model)
                });
            if !matches {
                let value = model.to_string();
                meta.metadata.insert(session_metadata_keys::MODEL.to_string(), value);
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(model) => {
            if !meta.metadata.contains_key(session_metadata_keys::MODEL) {
                let value = model.to_string();
                meta.metadata.insert(session_metadata_keys::MODEL.to_string(), value);
                changed = true;
            }
        }
    }

    match &patch.fallbacks {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= meta.metadata.remove(session_metadata_keys::MODEL_FALLBACKS).is_some();
        }
        ModelFieldPatch::Set(models) => {
            let matches = meta
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map_or(false, |raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| &current == models)
                });
            if !matches {
                let value = ModelSpec::format_list(models);
                meta.metadata
                    .insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value);
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(models) => {
            if !meta.metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
                let value = ModelSpec::format_list(models);
                meta.metadata
                    .insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value);
                changed = true;
            }
        }
    }

    Ok(changed)
}

/// Prunes the oldest non-system messages until at most `max` messages remain.
///
/// System messages are never pruned; a history made solely of system messages may exceed the
/// limit. Returns whether anything was pruned.
pub(crate) fn prune_messages(messages: &mut Vec<DialogMessage>, max: Option<usize>) -> bool {
    prune_messages_inner(messages, max, None)
}

/// Prunes exactly like [`prune_messages`], also recording each removed message's original
/// zero-based position in `removed_positions` in ascending order.
pub(crate) fn prune_messages_with_positions(
    messages: &mut Vec<DialogMessage>,
    max: Option<usize>,
    removed_positions: &mut Vec<usize>,
) -> bool {
    prune_messages_inner(messages, max, Some(removed_positions))
}

fn prune_messages_inner(
    messages: &mut Vec<DialogMessage>,
    max: Option<usize>,
    mut removed_positions: Option<&mut Vec<usize>>,
) -> bool {
    let Some(max) = max else { return false };
    let excess = messages.len().saturating_sub(max);
    if excess == 0 {
        return false;
    }
    let mut remaining = excess;
    let mut index = 0usize;
    let mut pruned = false;
    messages.retain(|message| {
        let position = index;
        index += 1;
        if remaining > 0 && message.role != Role::System {
            remaining -= 1;
            pruned = true;
            if let Some(positions) = removed_positions.as_deref_mut() {
                positions.push(position);
            }
            false
        } else {
            true
        }
    });
    pruned
}

/// Orders passive listings ascending by `SessionId` (`PROTO-API-06`).
pub(crate) fn sort_sessions(sessions: &mut [SessionMeta]) {
    sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
}
