//! Backend-agnostic helpers shared by the memory and JSONL stores (`STR-API-03`).

use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    session_metadata_keys, ChildConversation, DialogMessage, ModelFieldPatch, ModelSpec, Role,
    SessionId, SessionMeta, SessionModelPatch,
};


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
pub(crate) fn patch_session_model_meta(meta: &mut SessionMeta, patch: &SessionModelPatch) -> bool {
    let mut changed = false;

    match &patch.primary {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= meta.metadata.remove(session_metadata_keys::MODEL).is_some();
        }
        ModelFieldPatch::Set(model) => {
            let value = model.to_string();
            if meta.metadata.get(session_metadata_keys::MODEL) != Some(&value) {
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
        ModelFieldPatch::Set(models) if models.is_empty() => {
            changed |= meta.metadata.remove(session_metadata_keys::MODEL_FALLBACKS).is_some();
        }
        ModelFieldPatch::Set(models) => {
            let value = ModelSpec::format_list(models);
            if meta.metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&value) {
                meta.metadata
                    .insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value);
                changed = true;
            }
        }
    }

    changed
}

/// Prunes the oldest non-system messages until at most `max` messages remain.
///
/// System messages are never pruned; a history made solely of system messages may exceed the
/// limit. Returns whether anything was pruned.
pub(crate) fn prune_messages(messages: &mut Vec<DialogMessage>, max: Option<usize>) -> bool {
    let Some(max) = max else { return false };
    let mut pruned = false;
    while messages.len() > max {
        let Some(index) = messages.iter().position(|message| message.role != Role::System) else {
            break;
        };
        messages.remove(index);
        pruned = true;
    }
    pruned
}

/// Orders passive listings ascending by `SessionId` (`PROTO-API-06`).
pub(crate) fn sort_sessions(sessions: &mut [SessionMeta]) {
    sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
}
