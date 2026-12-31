//! Lease-bound private context state (CTX-API-02, CTX-API-03).
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{AgentBlob, AgentId, ContextExecution, ContextObservation, DialogMessage, ModelSpec, NativeCompaction};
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

/// Lifecycle of one armed automatic recovery target evaluation (CTX-API-04).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TargetPhase {
    /// A successful automatic compaction awaits the next accepted root observation.
    Armed,
    /// The next accepted observation arrived and its single evaluation is pending.
    Observed,
    /// The evaluation was consumed; the current observation must not be reused.
    Consumed,
}

/// Private recovery-target feedback bound to one physical target and confident prefix.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TargetPolicy {
    pub(crate) target: ModelSpec,
    /// Confirmed eligible prefix boundary saved at the last automatic recovery.
    pub(crate) boundary: usize,
    /// Content generation of `[0, boundary)` used to detect source drift.
    pub(crate) generation: String,
    pub(crate) phase: TargetPhase,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MeasurementState {
    #[serde(default)]
    pub(crate) epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) consumed: Option<u64>,
}

impl MeasurementState {
    fn is_default(&self) -> bool {
        self.epoch == 0 && self.consumed.is_none()
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target_policy: Option<TargetPolicy>,
    #[serde(default, skip_serializing_if = "MeasurementState::is_default")]
    pub(crate) measurement: MeasurementState,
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
    check_owner_for(execution, execution.agent_id(), state)
}

/// Validates the persisted owner against the trusted session and selected agent identity.
///
/// Reads of a same-session target reuse the caller's lease and validate ownership against that
/// target. A foreign session is rejected; a same-session different-agent state is a fork copy.
pub(crate) fn check_owner_for(
    execution: &dyn ContextExecution,
    agent_id: &AgentId,
    state: &StoredState,
) -> CoreResult<OwnerState> {
    let Some(owner) = state.owner.as_ref() else {
        return Ok(OwnerState::Missing);
    };
    let session_id = execution.lease().session_id().0.as_str();
    if owner.session_id.as_str() != session_id {
        return Err(invalid("owner session does not match the execution session"));
    }
    if owner.agent_id.as_str() != agent_id.0.as_str() {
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
    state.target_policy = None;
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

/// Whether the current observation measurement was already consumed by automatic policy.
pub(crate) fn observation_consumed(state: &StoredState) -> bool {
    state.measurement.consumed == Some(state.measurement.epoch)
}

/// Marks the current observation measurement consumed independently of route feedback.
pub(crate) fn consume_observation(state: &mut StoredState) {
    state.measurement.consumed = Some(state.measurement.epoch);
}

/// Records a freshly accepted root observation and transitions armed target feedback.
///
/// The epoch distinguishes a new accepted measurement from any previously consumed value, even
/// when the numeric counts repeat.
pub(crate) fn record_observation(state: &mut StoredState) -> CoreResult<()> {
    state.measurement.epoch = state
        .measurement
        .epoch
        .checked_add(1)
        .ok_or_else(|| invalid("observation epoch exhausted"))?;
    accept_observation(state);
    Ok(())
}

/// Transitions armed target feedback on the next accepted root observation.
///
/// A different physical target drops feedback instead of carrying it across targets. A consumed
/// supplemental evaluation is cleared so the fresh observation can trigger normally.
pub(crate) fn accept_observation(state: &mut StoredState) {
    let Some(policy) = state.target_policy.take() else {
        return;
    };
    let Some(observation) = state.observation.as_ref() else {
        return;
    };
    match policy.phase {
        TargetPhase::Armed | TargetPhase::Observed => {
            if policy.target == observation.model {
                state.target_policy = Some(TargetPolicy {
                    phase: TargetPhase::Observed,
                    ..policy
                });
            }
        }
        TargetPhase::Consumed => {}
    }
}

pub(crate) async fn load(execution: &dyn ContextExecution) -> CoreResult<StoredState> {
    load_for(execution, execution.agent_id()).await
}

/// Loads one selected same-session agent's private state through the caller's lease.
///
/// Target validation is the caller's responsibility; this performs a single blob read and never
/// loads canonical history.
pub(crate) async fn load_for(
    execution: &dyn ContextExecution,
    agent_id: &AgentId,
) -> CoreResult<StoredState> {
    let Some(blob) = execution.lease().load_agent_blob(agent_id, NAMESPACE).await? else {
        return Ok(StoredState::default());
    };
    if blob.version != VERSION { return Err(invalid("unsupported version")); }
    let mut state: StoredState = serde_json::from_slice(&blob.payload)
        .map_err(|_| invalid("invalid payload"))?;
    check_owner_for(execution, agent_id, &state)?;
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
    if !execution.save_agent_blob(NAMESPACE, state.revision, blob).await? {
        return Err(invalid("concurrent update or unsupported store"));
    }
    state.revision = Some(revision);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{AgentId, LlmRequest, LlmResponse, SessionId, SessionLease};
    use std::future::Future;

    struct FakeLease {
        session: SessionId,
        saves: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SessionLease for FakeLease {
        fn session_id(&self) -> &SessionId {
            &self.session
        }

        async fn save_agent_blob(
            &self,
            _: &AgentId,
            _: &str,
            _: Option<u64>,
            _: &AgentBlob,
        ) -> CoreResult<bool> {
            self.saves.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(true)
        }

        async fn append_message(&self, _: &AgentId, _: DialogMessage) -> CoreResult<()> {
            Ok(())
        }

        async fn load_messages(&self, _: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(&self, _: &AgentId, _: &AgentId) -> CoreResult<()> {
            Ok(())
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    struct FakeExecution {
        scope: rcode_core::Scope,
        lease: FakeLease,
        agent: AgentId,
    }

    #[async_trait::async_trait]
    impl ContextExecution for FakeExecution {
        fn scope(&self) -> &rcode_core::Scope {
            &self.scope
        }

        fn lease(&self) -> &dyn SessionLease {
            &self.lease
        }

        fn agent_id(&self) -> &AgentId {
            &self.agent
        }

        fn resolve_models(&self, _: Option<&str>) -> CoreResult<Vec<ModelSpec>> {
            Ok(Vec::new())
        }

        async fn summarize(&self, _: &ModelSpec, _: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Config("summarize is unused in state tests".into()))
        }

        async fn compact_native(
            &self,
            _: &ModelSpec,
            _: &LlmRequest,
        ) -> CoreResult<Option<NativeCompaction>> {
            Ok(None)
        }

        async fn close(self: Box<Self>) -> CoreResult<()> {
            Ok(())
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, Waker};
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

    #[test]
    fn save_rejects_pre_cancelled_scope_before_delegating_to_lease() {
        let execution = FakeExecution {
            scope: rcode_core::Scope::new_root(Default::default()),
            lease: FakeLease {
                session: SessionId("session.one".into()),
                saves: std::sync::atomic::AtomicUsize::new(0),
            },
            agent: AgentId("session.one.agent-0".into()),
        };
        execution.scope.cancel();
        let mut state = StoredState::default();
        assert!(matches!(block_on(save(&execution, &mut state)), Err(CoreError::Cancelled)));
        assert_eq!(execution.lease.saves.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(state.revision.is_none());
    }

    fn model() -> ModelSpec {
        ModelSpec::parse("provider/model:default").unwrap()
    }

    fn observation(model: ModelSpec) -> ContextObservation {
        ContextObservation {
            model,
            input_tokens: Some(10),
            output_tokens: Some(5),
            context_window: Some(100),
        }
    }

    fn policy(model: ModelSpec, phase: TargetPhase) -> TargetPolicy {
        TargetPolicy {
            target: model,
            boundary: 3,
            generation: "generation".into(),
            phase,
        }
    }

    #[test]
    fn legacy_payload_without_target_policy_loads_clean() {
        let legacy = serde_json::json!({
            "notes": {"version": 1, "text": "notes"},
            "observation": null,
            "projection": null,
        });
        let state: StoredState = serde_json::from_value(legacy).unwrap();
        assert!(state.target_policy.is_none());
        assert_eq!(state.measurement, MeasurementState::default());
    }

    #[test]
    fn record_observation_separates_consumed_measurement_from_route_feedback() {
        let mut state = StoredState {
            observation: Some(observation(model())),
            ..Default::default()
        };
        consume_observation(&mut state);
        assert!(observation_consumed(&state));
        state.target_policy = None;
        assert!(observation_consumed(&state));
        record_observation(&mut state).unwrap();
        assert!(!observation_consumed(&state));
        assert_eq!(state.measurement.epoch, 1);
        consume_observation(&mut state);
        state.target_policy = Some(policy(model(), TargetPhase::Consumed));
        state.target_policy = None;
        assert!(observation_consumed(&state));
    }

    #[test]
    fn accepted_observation_transitions_armed_once_and_clears_consumed() {
        let mut state = StoredState {
            observation: Some(observation(model())),
            target_policy: Some(policy(model(), TargetPhase::Armed)),
            ..Default::default()
        };
        accept_observation(&mut state);
        assert_eq!(
            state.target_policy.as_ref().unwrap().phase,
            TargetPhase::Observed
        );
        state.target_policy.as_mut().unwrap().phase = TargetPhase::Consumed;
        accept_observation(&mut state);
        assert!(state.target_policy.is_none());

        let other = ModelSpec::parse("provider/other:default").unwrap();
        let mut state = StoredState {
            observation: Some(observation(other)),
            target_policy: Some(policy(model(), TargetPhase::Armed)),
            ..Default::default()
        };
        accept_observation(&mut state);
        assert!(state.target_policy.is_none());
    }
}
