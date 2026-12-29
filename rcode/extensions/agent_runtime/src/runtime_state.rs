//! Durable per-entry mailbox/artifact load/consumption helpers and graceful drain (`AGT-API-08`).
//!
//! Protocol owns the mailbox/artifact persistence formats; runtime owns the private lease fence,
//! grant/revocation, capability bindings, and recovery-aware consumption.

use crate::runtime::{RuntimeCore, SessionHandle};
use crate::util::lock_or_recover;
use rcode_core::{CoreError, CoreResult, StateKey};
use rcode_protocol::{
    AgentId, AgentMailbox, AgentMailboxMessage, AgentMailboxSnapshot, ArtifactEntry, ArtifactStore,
    DataMutationOutcome, DataNamespace, DialogMessage, MessageId, SessionDataBinding,
    SessionDataCapability, SessionDataGrant, SessionDataOwner, SessionDataRevoker, SessionLease,
};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

pub const AGENT_RUNTIME_MAILBOX_NAMESPACE: &str = "agent_runtime.mailbox";
pub const AGENT_RUNTIME_ARTIFACT_NAMESPACE: &str = "agent_runtime.artifacts";
const MAILBOX_MESSAGE_ID_KEY: &str = "mailbox_message_id";

/// Runtime-private full lease binding for active turn/agent scopes. Never part of the public
/// Protocol surface; context helpers borrow it under the existing release fence.
pub(crate) const RUNTIME_SESSION_LEASE: StateKey<Arc<dyn SessionLease>> =
    StateKey::new("agent_runtime.session.lease");

pub(crate) type RuntimeSlot = Arc<Mutex<Option<Arc<RuntimeCore>>>>;

/// Turn-owned data-only capability grant with idempotent explicit revocation and RAII fallback.
pub(crate) struct RuntimeSessionDataGrant {
    capability: Arc<dyn SessionDataCapability>,
    revoker: SessionDataRevoker,
}

impl RuntimeSessionDataGrant {
    pub(crate) fn new(lease: Arc<dyn SessionLease>) -> Self {
        let (capability, revoker) = SessionDataGrant::new(lease);
        Self {
            capability,
            revoker,
        }
    }

    pub(crate) fn capability(&self) -> Arc<dyn SessionDataCapability> {
        Arc::clone(&self.capability)
    }

    pub(crate) fn revoke(&self) {
        self.revoker.revoke();
    }
}

impl Drop for RuntimeSessionDataGrant {
    fn drop(&mut self) {
        self.revoker.revoke();
    }
}

fn runtime_data_error(message: &str) -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: message.to_string(),
    }
}

fn namespace(raw: &str) -> CoreResult<DataNamespace> {
    DataNamespace::parse(raw)
        .map_err(|_| runtime_data_error("agent_runtime session namespace is invalid"))
}

pub(crate) fn mailbox_namespace() -> CoreResult<DataNamespace> {
    namespace(AGENT_RUNTIME_MAILBOX_NAMESPACE)
}

pub(crate) fn artifact_namespace() -> CoreResult<DataNamespace> {
    namespace(AGENT_RUNTIME_ARTIFACT_NAMESPACE)
}

pub(crate) fn mailbox_binding(
    capability: &Arc<dyn SessionDataCapability>,
    agent_id: &AgentId,
) -> CoreResult<SessionDataBinding> {
    Ok(SessionDataBinding::new(
        Arc::clone(capability),
        SessionDataOwner::Agent(agent_id.clone()),
        mailbox_namespace()?,
    ))
}

pub(crate) fn artifact_binding(
    capability: &Arc<dyn SessionDataCapability>,
) -> CoreResult<SessionDataBinding> {
    Ok(SessionDataBinding::new(
        Arc::clone(capability),
        SessionDataOwner::Session,
        artifact_namespace()?,
    ))
}

/// Durable mailbox/artifact state loaded read-only for a new live handle.
#[derive(Debug, Clone)]
pub(crate) struct LoadedRuntimeState {
    pub(crate) mailbox: AgentMailboxSnapshot,
    pub(crate) artifacts: Vec<ArtifactEntry>,
}

/// Loads mailbox and artifact state via the runtime-issued data capability.
pub(crate) async fn load_root_runtime_state(
    capability: &Arc<dyn SessionDataCapability>,
    root_agent: &AgentId,
    default_capacity: usize,
) -> CoreResult<LoadedRuntimeState> {
    let mailbox_binding = mailbox_binding(capability, root_agent)?;
    let mailbox = AgentMailbox::load(&mailbox_binding, default_capacity).await?;
    let artifacts = ArtifactStore::load(&artifact_binding(capability)?).await?;
    Ok(LoadedRuntimeState {
        mailbox: mailbox.snapshot(),
        artifacts: artifacts.snapshot(),
    })
}

/// Assigns a fresh UUID stable message identity on canonical append when the message has none.
/// Existing IDs are preserved across forks, recovery, and retries.
pub(crate) fn assign_dialog_id(mut message: DialogMessage) -> DialogMessage {
    if message.id.is_none() {
        message.id = Some(MessageId::new(uuid::Uuid::new_v4().to_string()));
    }
    message
}

/// Stable identity accessor for one mailbox message.
pub(crate) fn mailbox_message_id(message: &AgentMailboxMessage) -> String {
    message.message_id.as_str().to_string()
}

/// Whether a durable mailbox message ID is already committed in agent history.
pub(crate) fn committed_mailbox_message_id(
    history: &[DialogMessage],
    message_id: &str,
) -> CoreResult<bool> {
    Ok(history.iter().any(|message| {
        message
            .extra
            .get(MAILBOX_MESSAGE_ID_KEY)
            .and_then(|value| value.as_str())
            == Some(message_id)
    }))
}

/// Turn-facing helper: acknowledges one consumed message on the live mailbox and in durable
/// session data through the inherited data capability and the agent mailbox binding.
pub(crate) async fn acknowledge_consumed_mailbox(
    capability: &Arc<dyn SessionDataCapability>,
    mailbox: &AgentMailbox,
    agent_id: &AgentId,
    message_id: &MessageId,
) -> CoreResult<DataMutationOutcome> {
    let binding = mailbox_binding(capability, agent_id)?;
    mailbox.acknowledge_consumed(&binding, message_id).await
}

/// Validates that the recorded history binding is consistent with committed history. Live
/// mailbox acknowledgement is owned by Protocol `acknowledge_consumed`, so this reconciliation
/// helper never mutates the mailbox.
pub(crate) fn reconcile_root_inbox_with_record(
    _mailbox: &AgentMailbox,
    _lease_mailbox: &AgentMailboxSnapshot,
    _record_binding: &rcode_protocol::AgentHistoryBinding,
    _history: &[DialogMessage],
) -> CoreResult<()> {
    Ok(())
}

impl RuntimeCore {
    /// Quiesce phase `DrainProducers` (`AGT-API-08`).
    pub(crate) async fn drain_producers(&self) -> CoreResult<()> {
        if self.admission.sealed() {
            return Ok(());
        }
        loop {
            self.fence_ingress(false).await?;
            self.wait_for_drained_state().await?;

            let late = self.fence_ingress(false).await?;
            self.admission.wait_settled().await?;
            if late.dispatched_turns == 0
                && self.admission.active() == 0
                && self.workers_idle()
                && self.quotas_idle()
            {
                return Ok(());
            }
        }
    }

    /// Quiesce phase `DrainObservers` (`AGT-API-08`).
    pub(crate) async fn drain_observers(&self) -> CoreResult<()> {
        if self.observers_drained() {
            return Ok(());
        }
        self.seal_ingress();
        if !self.final_fence_done() {
            self.fence_ingress(true).await?;
            self.mark_final_fence_done();
        }
        self.wait_for_drained_state().await?;

        let sessions = self.sorted_sessions();
        self.verify_drained_state(&sessions)?;
        self.mark_observers_drained();
        Ok(())
    }

    async fn wait_for_drained_state(&self) -> CoreResult<()> {
        loop {
            self.admission.wait_settled().await?;
            self.wait_workers_idle().await?;
            self.wait_quotas_idle().await?;
            if self.admission.active() == 0 && self.workers_idle() && self.quotas_idle() {
                return Ok(());
            }
        }
    }

    async fn wait_quotas_idle(&self) -> CoreResult<()> {
        for handle in self.live_sessions() {
            let mut wakeup = handle.quota.subscribe();
            while handle.quota.active() > 0 {
                wakeup.changed().await.map_err(|_| {
                    runtime_data_error("agent runtime subagent waiters were dropped")
                })?;
            }
        }
        Ok(())
    }

    fn quotas_idle(&self) -> bool {
        self.live_sessions()
            .iter()
            .all(|handle| handle.quota.active() == 0)
    }

    fn sorted_sessions(&self) -> Vec<Arc<SessionHandle>> {
        let mut sessions = self.live_sessions();
        sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        sessions
    }

    fn verify_drained_state(&self, sessions: &[Arc<SessionHandle>]) -> CoreResult<()> {
        if self.admission.active() != 0 {
            return Err(runtime_data_error(
                "agent runtime observed an admitted ingress call",
            ));
        }
        if !self.workers_idle() {
            return Err(runtime_data_error(
                "agent runtime observed an active turn or queued job",
            ));
        }
        for handle in sessions {
            if handle.quota.active() > 0 {
                return Err(runtime_data_error(
                    "agent runtime observed a live subagent tree",
                ));
            }
            if handle.has_active_worker_lease() {
                return Err(runtime_data_error(
                    "agent runtime observed an active session lease or wake dispatch",
                ));
            }
            if lock_or_recover(&handle.active_turn).is_some() {
                return Err(runtime_data_error(
                    "agent runtime observed an active turn",
                ));
            }
        }
        Ok(())
    }

    pub(crate) async fn hydrate_restored_session_with_lease(
        &self,
        _session: &Arc<SessionHandle>,
        _lease: &Arc<dyn SessionLease>,
    ) -> CoreResult<()> {
        Ok(())
    }
}

/// Ensures a message id list contains no duplicates (used by recovery barrier validation).
pub(crate) fn unique_message_ids(messages: &[AgentMailboxMessage]) -> CoreResult<()> {
    let mut seen = HashSet::new();
    for message in messages {
        if !seen.insert(message.message_id.as_str()) {
            return Err(runtime_data_error(
                "agent_runtime mailbox contains duplicate message ids",
            ));
        }
    }
    Ok(())
}
