//! Lease-bound private context state (CTX-API-02, CTX-API-03).
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{AgentBlob, ContextExecution, ContextObservation, DialogMessage, ModelSpec, NativeCompaction};
use serde::{Deserialize, Serialize};

const NAMESPACE: &str = "context_management";
const VERSION: u32 = 1;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Notes {
    pub(crate) version: u64,
    pub(crate) text: String,
}

/// Each replacement retains its exact source and the bindings required to validate it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Replacement {
    pub(crate) reference: String,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) source: Vec<DialogMessage>,
    pub(crate) replacement: Vec<DialogMessage>,
    pub(crate) strategy: String,
    pub(crate) model: ModelSpec,
    pub(crate) config: serde_json::Value,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) source_generation: String,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionState {
    pub(crate) logical_start: usize,
    pub(crate) replacements: Vec<Replacement>,
    pub(crate) native: Option<NativeCompaction>,
}

/// Persisted session/agent owner of this private blob, independent of derived layers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OwnerBinding {
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OwnerState {
    Current,
    Missing,
    Fork,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredState {
    #[serde(skip)]
    pub(crate) revision: Option<u64>,
    pub(crate) notes: Notes,
    pub(crate) observation: Option<ContextObservation>,
    pub(crate) projection: Option<ProjectionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owner: Option<OwnerBinding>,
}

fn invalid(message: &str) -> CoreError {
    CoreError::Config(format!("context state: {message}"))
}

fn current_owner(execution: &dyn ContextExecution) -> OwnerBinding {
    OwnerBinding {
        session_id: execution.lease().session_id().0.clone(),
        agent_id: execution.agent_id().0.clone(),
    }
}

/// Validates the persisted owner against the trusted execution identity.
///
/// A foreign session is rejected explicitly. Same-session different-agent state is a fork copy
/// and is reported so callers can invalidate observations/native state before serving it.
pub(crate) fn check_owner(
    execution: &dyn ContextExecution,
    state: &StoredState,
) -> CoreResult<OwnerState> {
    let Some(owner) = state.owner.as_ref() else {
        return Ok(OwnerState::Missing);
    };
    let session_id = execution.lease().session_id().0.as_str();
    if owner.session_id.as_str() != session_id {
        return Err(invalid("owner session does not match the execution session"));
    }
    if owner.agent_id.as_str() != execution.agent_id().0.as_str() {
        return Ok(OwnerState::Fork);
    }
    Ok(OwnerState::Current)
}

/// Clears fork-incompatible observations and native layers before any child serve or save.
///
/// Replacement rebinding is validated separately against the child's canonical history.
pub(crate) fn normalize_fork(
    execution: &dyn ContextExecution,
    state: &mut StoredState,
) -> CoreResult<bool> {
    if check_owner(execution, state)? != OwnerState::Fork {
        return Ok(false);
    }
    state.observation = None;
    let mut empty = false;
    if let Some(projection) = state.projection.as_mut() {
        projection.native = None;
        empty = projection.logical_start == 0 && projection.replacements.is_empty();
    }
    if empty {
        state.projection = None;
    }
    Ok(true)
}

pub(crate) async fn load(execution: &dyn ContextExecution) -> CoreResult<StoredState> {
    let Some(blob) = execution.lease().load_agent_blob(execution.agent_id(), NAMESPACE).await? else {
        return Ok(StoredState::default());
    };
    if blob.version != VERSION { return Err(invalid("unsupported version")); }
    let mut state: StoredState = serde_json::from_slice(&blob.payload)
        .map_err(|_| invalid("invalid payload"))?;
    check_owner(execution, &state)?;
    state.revision = Some(blob.revision);
    Ok(state)
}

pub(crate) async fn save(execution: &dyn ContextExecution, state: &mut StoredState) -> CoreResult<()> {
    let _ = check_owner(execution, state)?;
    let revision = match state.revision {
        Some(revision) => revision.checked_add(1).ok_or_else(|| invalid("revision exhausted"))?,
        None => 1,
    };
    state.owner = Some(current_owner(execution));
    let payload = serde_json::to_vec(state).map_err(|_| invalid("cannot encode payload"))?;
    let blob = AgentBlob { version: VERSION, revision, payload };
    if !execution.lease().save_agent_blob(execution.agent_id(), NAMESPACE, state.revision, &blob).await? {
        return Err(invalid("concurrent update or unsupported store"));
    }
    state.revision = Some(revision);
    Ok(())
}
