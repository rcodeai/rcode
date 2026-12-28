//! Stateful checkpoint participant and graceful quiescence (`AGT-API-08`, `AGT-INV-01`).
//!
//! The participant owns process-local runtime state only: live handles (with an external-mode
//! `SessionMeta` handle snapshot), root mailboxes, artifacts, and the complete internal fallback
//! store. Capture requires a completed quiesce fence and never inspects the external store.
//! Restore is two-phase and in-memory only: `prepare_restore` validates the payload without
//! mutating live state or acquiring leases, and `apply_restore` installs the prepared state
//! directly without store I/O, leases, or events.

use crate::config::SelectedRole;
use crate::memory::FallbackSessionSnapshot;
use crate::runtime::{
    root_agent_id, CapturedMailbox, RuntimeCore, SessionHandle, SessionHydration,
    SessionInjections, SessionQuota, TurnJob, WorkerActivity,
};
use crate::util::lock_or_recover;
use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipant, CoreError, CoreResult, PreparedRestore, Scope,
};
use rcode_protocol::keys;
use rcode_protocol::{
    session_metadata_keys, AgentArtifactSnapshot, AgentContextState, AgentHistoryBinding, AgentId,
    AgentMailbox, AgentMailboxMessage, AgentMailboxSnapshot, AgentRecovery, ArtifactEntry,
    ArtifactStore, ChildConversation, ContextMode, DialogMessage, SessionId, SessionLease,
    SessionMeta, SessionModelConfig, SessionStore, TurnMetricsRecord,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Payload schema version emitted by this participant (`AGT-API-08`).
pub const AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION: u32 = 3;

/// Shared extension runtime slot, resolved after `init`; samples are structural.
pub(crate) type RuntimeSlot = Arc<Mutex<Option<Arc<RuntimeCore>>>>;

/// Opaque v1 checkpoint payload; private to this crate and never a protocol type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentRuntimeCheckpointV1 {
    store_mode: CapturedStoreMode,
    /// Sorted ascending by `SessionId` and unique.
    sessions: Vec<LiveSessionV1>,
    /// `Some` iff `store_mode == Fallback`; the sole owner of fallback metadata/history.
    fallback: Option<FallbackStoreV1>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CapturedStoreMode {
    External,
    Fallback,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveSessionV1 {
    session_id: SessionId,
    /// `Some` for `External` (handle snapshot, never written back); `None` for `Fallback`.
    meta: Option<SessionMeta>,
    root_agent_id: AgentId,
    mailbox: MailboxSnapshotV1,
    artifacts: Vec<ArtifactEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MailboxSnapshotV1 {
    capacity: usize,
    unread: Vec<AgentMailboxMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackStoreV1 {
    /// Sorted ascending by session ID and unique.
    sessions: Vec<FallbackSessionV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackSessionV1 {
    meta: SessionMeta,
    /// Sorted ascending by agent ID and unique.
    agents: Vec<AgentMessagesV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentMessagesV1 {
    agent_id: AgentId,
    messages: Vec<DialogMessage>,
}

/// Version 2 checkpoint payload; adds the ordered fallback turn journal and child conversations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentRuntimeCheckpointV2 {
    store_mode: CapturedStoreMode,
    /// Sorted ascending by `SessionId` and unique.
    sessions: Vec<LiveSessionV1>,
    /// `Some` iff `store_mode == Fallback`; the sole owner of fallback state.
    fallback: Option<FallbackStoreV2>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackStoreV2 {
    /// Sorted ascending by session ID and unique.
    sessions: Vec<FallbackSessionV2>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackSessionV2 {
    meta: SessionMeta,
    /// Sorted ascending by agent ID and unique.
    agents: Vec<AgentMessagesV1>,
    /// Ordered terminal execution journal.
    turn_metrics: Vec<TurnMetricsRecord>,
    /// Registered child conversations, in deterministic child-ID order.
    #[serde(default)]
    child_conversations: Vec<ChildConversation>,
}

/// Current checkpoint payload; v3 adds per-agent recovery records to each fallback session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentRuntimeCheckpointV3 {
    store_mode: CapturedStoreMode,
    /// Sorted ascending by `SessionId` and unique.
    sessions: Vec<LiveSessionV1>,
    /// `Some` iff `store_mode == Fallback`; the sole owner of fallback state.
    fallback: Option<FallbackStoreV3>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackStoreV3 {
    /// Sorted ascending by session ID and unique.
    sessions: Vec<FallbackSessionV3>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackSessionV3 {
    meta: SessionMeta,
    /// Sorted ascending by agent ID and unique.
    agents: Vec<AgentMessagesV1>,
    /// Ordered terminal execution journal.
    turn_metrics: Vec<TurnMetricsRecord>,
    /// Registered child conversations, in deterministic child-ID order.
    #[serde(default)]
    child_conversations: Vec<ChildConversation>,
    /// Per-agent recovery records in deterministic agent-ID order.
    recoveries: Vec<AgentRecovery>,
}

fn upgrade_v1_checkpoint(snapshot: AgentRuntimeCheckpointV1) -> AgentRuntimeCheckpointV3 {
    AgentRuntimeCheckpointV3 {
        store_mode: snapshot.store_mode,
        sessions: snapshot.sessions,
        fallback: snapshot.fallback.map(|fallback| FallbackStoreV3 {
            sessions: fallback
                .sessions
                .into_iter()
                .map(|session| FallbackSessionV3 {
                    meta: session.meta,
                    agents: session.agents,
                    turn_metrics: Vec::new(),
                    child_conversations: Vec::new(),
                    recoveries: Vec::new(),
                })
                .collect(),
        }),
    }
}

fn upgrade_v2_checkpoint(snapshot: AgentRuntimeCheckpointV2) -> AgentRuntimeCheckpointV3 {
    AgentRuntimeCheckpointV3 {
        store_mode: snapshot.store_mode,
        sessions: snapshot.sessions,
        fallback: snapshot.fallback.map(|fallback| FallbackStoreV3 {
            sessions: fallback
                .sessions
                .into_iter()
                .map(|session| FallbackSessionV3 {
                    meta: session.meta,
                    agents: session.agents,
                    turn_metrics: session.turn_metrics,
                    child_conversations: session.child_conversations,
                    recoveries: Vec::new(),
                })
                .collect(),
        }),
    }
}

/// Validated, side-effect-free restore state consumed by `apply_restore`.
pub(crate) struct PreparedRuntimeRestore {
    snapshot: AgentRuntimeCheckpointV3,
    fallback_sessions: Vec<FallbackSessionSnapshot>,
}

/// Stateful checkpoint participant backed by the extension's shared runtime handle.
pub(crate) struct AgentRuntimeParticipant {
    runtime: RuntimeSlot,
}

impl AgentRuntimeParticipant {
    pub(crate) fn new(runtime: RuntimeSlot) -> Self {
        Self { runtime }
    }

    fn runtime(&self) -> CoreResult<Arc<RuntimeCore>> {
        lock_or_recover(&self.runtime)
            .clone()
            .ok_or_else(|| checkpoint_error("agent_runtime is not initialized"))
    }
}

#[async_trait]
impl CheckpointParticipant for AgentRuntimeParticipant {
    fn schema_version(&self) -> u32 {
        AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION
    }

    async fn capture(&self, _scope: &Scope) -> CoreResult<Vec<u8>> {
        let runtime = self.runtime()?;
        runtime.capture_checkpoint().await
    }

    async fn prepare_restore(
        &self,
        _scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        if !matches!(schema_version, 1 | 2 | AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION) {
            return Err(checkpoint_error(
                "unsupported agent_runtime checkpoint schema version",
            ));
        }
        let runtime = self.runtime()?;
        let prepared = runtime.prepare_checkpoint_restore(payload, schema_version)?;
        Ok(Box::new(prepared))
    }

    async fn apply_restore(&self, _scope: &Scope, prepared: PreparedRestore) -> CoreResult<()> {
        let runtime = self.runtime()?;
        let prepared = prepared.downcast::<PreparedRuntimeRestore>().map_err(|_| {
            checkpoint_error("agent_runtime restore state has an unexpected type")
        })?;
        runtime.apply_checkpoint_restore(*prepared)
    }
}

impl RuntimeCore {
    /// Quiesce phase `DrainProducers` (`AGT-API-08`).
    ///
    /// Admission stays open: this phase fences queued trusted publications before concluding
    /// zero active turns, waits for every dispatched turn/subagent tree and admitted lifecycle
    /// call, then performs the final mailbox fence after the last turn finishes. It never seals,
    /// cancels, closes, or publishes.
    pub(crate) async fn drain_producers(&self) -> CoreResult<()> {
        if self.admission.sealed() {
            return Ok(());
        }
        self.begin_preparation();
        loop {
            // A trusted producer joins its publish before its own `DrainProducers` returns, so
            // the queued envelope may not have been consumed yet. Poll the reliable receivers to
            // empty before the worker-idle check can claim there is no turn.
            self.fence_ingress(false).await?;
            self.wait_for_drained_state().await?;

            // After the last turn/tree finished, route late mailbox messages those turns (or a
            // compliant late mailbox producer) published while settling.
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
    ///
    /// Installs the durable internal turn/controller/mailbox seal first, then drains every
    /// already-queued reliable event without discarding it, waits for those turns, their nested
    /// trees, and every admitted lifecycle call, and only then moves unread root mailboxes into
    /// the runtime-owned capture buffer.
    pub(crate) async fn drain_observers(&self) -> CoreResult<()> {
        if self.observers_drained() {
            return Ok(());
        }
        self.begin_preparation();
        self.seal_ingress();
        if !self.final_fence_done() {
            self.fence_ingress(true).await?;
            self.mark_final_fence_done();
        }
        self.wait_for_drained_state().await?;

        let sessions = self.sorted_sessions();
        self.verify_drained_state(&sessions)?;

        let buffer: Vec<(SessionId, CapturedMailbox)> = sessions
            .iter()
            .map(|handle| {
                (
                    handle.session_id.clone(),
                    CapturedMailbox {
                        capacity: handle.mailbox_capacity,
                        unread: handle.root_mailbox.drain_all(),
                    },
                )
            })
            .collect();
        *lock_or_recover(&self.captured_mailboxes) = Some(buffer);

        // Sealed admission makes the live set stable; re-check before claiming quiescence.
        self.verify_drained_state(&sessions)?;
        self.mark_observers_drained();
        Ok(())
    }

    /// Waits until no admitted call, queued job, active turn, or live subagent permit remains.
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

    /// Waits until every live session's nested subagent tree has released its quota permits.
    async fn wait_quotas_idle(&self) -> CoreResult<()> {
        for handle in self.live_sessions() {
            let mut wakeup = handle.quota.subscribe();
            while handle.quota.active() > 0 {
                wakeup.changed().await.map_err(|_| {
                    checkpoint_error("agent runtime subagent waiters were dropped")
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

    /// Fails unless no active turn, live subagent tree, active quota permit, or queued job exists.
    fn verify_drained_state(&self, sessions: &[Arc<SessionHandle>]) -> CoreResult<()> {
        if self.admission.active() != 0 {
            return Err(checkpoint_error(
                "agent runtime observed an admitted ingress call",
            ));
        }
        if !self.workers_idle() {
            return Err(checkpoint_error(
                "agent runtime observed an active turn or queued job",
            ));
        }
        for handle in sessions {
            if handle.quota.active() > 0 {
                return Err(checkpoint_error(
                    "agent runtime observed a live subagent tree",
                ));
            }
            if handle.has_active_worker_lease() {
                return Err(checkpoint_error(
                    "agent runtime observed an active session lease or wake dispatch",
                ));
            }
            if lock_or_recover(&handle.active_turn).is_some() {
                return Err(checkpoint_error(
                    "agent runtime observed an active turn",
                ));
            }
        }
        Ok(())
    }

    /// Captures this participant's opaque payload after re-validating quiescence.
    pub(crate) async fn capture_checkpoint(&self) -> CoreResult<Vec<u8>> {
        if !self.preparation_started() || !self.admission.sealed() {
            return Err(checkpoint_error(
                "agent_runtime capture requires a completed DrainObservers seal",
            ));
        }
        if !self.observers_drained() {
            return Err(checkpoint_error(
                "agent_runtime capture requires a completed DrainObservers drain",
            ));
        }
        if self.admission.active() != 0 {
            return Err(checkpoint_error(
                "agent_runtime capture observed an admitted ingress call",
            ));
        }
        if !self.workers_idle() {
            return Err(checkpoint_error(
                "agent_runtime capture observed an active turn or queued job",
            ));
        }

        let buffer = lock_or_recover(&self.captured_mailboxes)
            .clone()
            .ok_or_else(|| checkpoint_error("agent_runtime mailbox capture buffer is missing"))?;

        let sessions = self.sorted_sessions();
        if buffer.len() != sessions.len()
            || !buffer
                .iter()
                .zip(&sessions)
                .all(|((session_id, _), handle)| session_id == &handle.session_id)
        {
            return Err(checkpoint_error(
                "agent_runtime live set changed after the final drain",
            ));
        }
        for handle in &sessions {
            let meta = handle.meta();
            if meta.session_id != handle.session_id
                || handle.agent_id != root_agent_id(&handle.session_id)
            {
                return Err(checkpoint_error(
                    "agent_runtime live session identity is inconsistent",
                ));
            }
            require_live_session_model_metadata(
                &meta.metadata,
                "captured live session model metadata is incomplete or invalid",
            )?;
            if !handle.root_mailbox.is_empty() {
                return Err(checkpoint_error(
                    "agent_runtime root mailbox received messages after the drain",
                ));
            }
            if let Some((_, mailbox)) =
                buffer.iter().find(|(session_id, _)| session_id == &handle.session_id)
            {
                for message in &mailbox.unread {
                    if message.session_id != handle.session_id || message.to != handle.agent_id {
                        return Err(checkpoint_error(
                            "agent_runtime captured mailbox message targets another agent",
                        ));
                    }
                }
            }
            if handle.quota.active() > 0 {
                return Err(checkpoint_error(
                    "agent_runtime capture observed a live subagent tree",
                ));
            }
            if lock_or_recover(&handle.active_turn).is_some() {
                return Err(checkpoint_error(
                    "agent_runtime capture observed an active turn",
                ));
            }
        }

        let store_mode = self.current_store_mode();
        let mut live = Vec::with_capacity(sessions.len());
        for (handle, (_, mailbox)) in sessions.iter().zip(buffer) {
            live.push(LiveSessionV1 {
                session_id: handle.session_id.clone(),
                meta: match store_mode {
                    CapturedStoreMode::External => Some(handle.meta()),
                    CapturedStoreMode::Fallback => None,
                },
                root_agent_id: handle.agent_id.clone(),
                mailbox: MailboxSnapshotV1 {
                    capacity: mailbox.capacity,
                    unread: mailbox.unread,
                },
                artifacts: capture_artifacts(handle)?,
            });
        }

        let fallback = match store_mode {
            CapturedStoreMode::External => None,
            CapturedStoreMode::Fallback => Some(self.capture_fallback_store().await?),
        };

        // Re-validate that the drain fence still holds after the fallback snapshot round.
        if self.admission.active() != 0 || !self.workers_idle() || !self.quotas_idle() {
            return Err(checkpoint_error(
                "agent_runtime state changed during checkpoint capture",
            ));
        }
        let mut after: Vec<String> = self
            .live_sessions()
            .iter()
            .map(|handle| handle.session_id.0.clone())
            .collect();
        after.sort_unstable();
        if after.len() != sessions.len()
            || !after
                .iter()
                .zip(&sessions)
                .all(|(id, handle)| id == &handle.session_id.0)
        {
            return Err(checkpoint_error(
                "agent_runtime live set changed during checkpoint capture",
            ));
        }

        serde_json::to_vec(&AgentRuntimeCheckpointV3 {
            store_mode,
            sessions: live,
            fallback,
        })
        .map_err(|_| checkpoint_error("failed to encode agent_runtime checkpoint payload"))
    }

    fn current_store_mode(&self) -> CapturedStoreMode {
        if self.root.service::<dyn SessionStore>().is_some() {
            CapturedStoreMode::External
        } else {
            CapturedStoreMode::Fallback
        }
    }

    /// Captures the complete fallback store under its process-local leases (`AGT-API-08`).
    async fn capture_fallback_store(&self) -> CoreResult<FallbackStoreV3> {
        let store = &self.fallback_store;
        let mut session_ids: Vec<SessionId> = store
            .list_sessions()
            .await?
            .into_iter()
            .map(|meta| meta.session_id)
            .collect();
        session_ids.sort_by(|left, right| left.0.cmp(&right.0));
        let mut leases: Vec<Arc<dyn SessionLease>> = Vec::with_capacity(session_ids.len());
        let mut failure: Option<CoreError> = None;
        for session_id in &session_ids {
            match store.lease_session(session_id).await {
                Ok(lease) => leases.push(lease),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }

        let mut sessions = Vec::new();
        if failure.is_none() {
            'sessions: for (index, session_id) in session_ids.iter().enumerate() {
                // Read the fallback store's authoritative metadata copy while its lease is held.
                let meta = match store.session_meta(session_id) {
                    Ok(meta) => meta,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                };
                if &meta.session_id != session_id {
                    failure = Some(checkpoint_error(
                        "fallback session metadata identity is inconsistent",
                    ));
                    break;
                }
                let agents = match store.agent_ids(session_id) {
                    Ok(agents) => agents,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                };
                let mut captured = Vec::with_capacity(agents.len());
                for agent_id in agents {
                    match leases[index].load_messages(&agent_id).await {
                        Ok(messages) => captured.push(AgentMessagesV1 {
                            agent_id,
                            messages,
                        }),
                        Err(error) => {
                            failure = Some(error);
                            break 'sessions;
                        }
                    }
                }
                let turn_metrics = match store.turn_metric_records(session_id) {
                    Ok(records) => records,
                    Err(error) => {
                        failure = Some(error);
                        break 'sessions;
                    }
                };
                let child_conversations = match store.child_conversations(session_id) {
                    Ok(child_conversations) => child_conversations,
                    Err(error) => {
                        failure = Some(error);
                        break 'sessions;
                    }
                };
                let recovered = match store.recoveries(session_id) {
                    Ok(recoveries) => recoveries,
                    Err(error) => {
                        failure = Some(error);
                        break 'sessions;
                    }
                };
                let mut recoveries = Vec::with_capacity(recovered.len());
                let mut artifact_snapshots: HashMap<u64, &[ArtifactEntry]> =
                    HashMap::with_capacity(recovered.len());
                let mut invalid_recovery = false;
                for (agent_id, recovery) in &recovered {
                    let valid = crate::recovery::validate_agent_recovery(
                        recovery,
                        session_id,
                        agent_id,
                    )
                    .and_then(|()| recovery.shared_artifacts.validate())
                    .and_then(|()| recovery.mailbox.validate());
                    if valid.is_err() {
                        failure = Some(checkpoint_error(
                            "fallback recovery record is invalid for capture",
                        ));
                        invalid_recovery = true;
                        break;
                    }
                    let entries = recovery.shared_artifacts.entries.as_slice();
                    if let Some(previous) =
                        artifact_snapshots.insert(recovery.shared_artifacts.revision, entries)
                    {
                        if previous != entries {
                            failure = Some(checkpoint_error(
                                "fallback shared artifact snapshots conflict at the same revision",
                            ));
                            invalid_recovery = true;
                            break;
                        }
                    }
                    recoveries.push(recovery.clone());
                }
                if invalid_recovery {
                    break 'sessions;
                }
                sessions.push(FallbackSessionV3 {
                    meta,
                    agents: captured,
                    turn_metrics,
                    child_conversations,
                    recoveries,
                });
            }
            // Compare the live handle metadata against the fallback store's own authoritative
            // copy while every fallback lease is still retained (`AGT-ACC-13`).
            if failure.is_none() {
                for handle in self.live_sessions() {
                    match sessions
                        .iter()
                        .find(|session| session.meta.session_id == handle.session_id)
                    {
                        Some(session) if session.meta == handle.meta() => {}
                        Some(_) => {
                            failure = Some(checkpoint_error(
                                "live session metadata diverged from the fallback store",
                            ));
                            break;
                        }
                        None => {
                            failure = Some(checkpoint_error(
                                "live session is missing from the fallback store",
                            ));
                            break;
                        }
                    }
                }
            }
        }

        for lease in leases {
            if let Err(error) = lease.release().await {
                if failure.is_none() {
                    failure = Some(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(FallbackStoreV3 { sessions })
    }

    /// Decodes, validates, and prepares an accepted payload without touching live state or I/O.
    pub(crate) fn prepare_checkpoint_restore(
        &self,
        payload: &[u8],
        schema_version: u32,
    ) -> CoreResult<PreparedRuntimeRestore> {
        let snapshot = match schema_version {
            1 => {
                let legacy: AgentRuntimeCheckpointV1 = serde_json::from_slice(payload)
                    .map_err(|_| checkpoint_error("invalid agent_runtime checkpoint payload"))?;
                upgrade_v1_checkpoint(legacy)
            }
            2 => {
                let legacy: AgentRuntimeCheckpointV2 = serde_json::from_slice(payload)
                    .map_err(|_| checkpoint_error("invalid agent_runtime checkpoint payload"))?;
                upgrade_v2_checkpoint(legacy)
            }
            AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION => {
                serde_json::from_slice::<AgentRuntimeCheckpointV3>(payload)
                    .map_err(|_| checkpoint_error("invalid agent_runtime checkpoint payload"))?
            }
            _ => {
                return Err(checkpoint_error(
                    "unsupported agent_runtime checkpoint schema version",
                ));
            }
        };
        validate_snapshot(&snapshot, self.current_store_mode())?;

        let fallback_sessions = match &snapshot.fallback {
            Some(fallback) => fallback
                .sessions
                .iter()
                .map(|session| FallbackSessionSnapshot {
                    meta: session.meta.clone(),
                    agents: session
                        .agents
                        .iter()
                        .map(|agent| (agent.agent_id.clone(), agent.messages.clone()))
                        .collect(),
                    turn_metrics: session.turn_metrics.clone(),
                    child_conversations: session.child_conversations.clone(),
                    // Memory/fallback restore cannot prove retry freshness across restart:
                    // preserve the recoverable settings/inbox/artifact state but block retry.
                    recoveries: session
                        .recoveries
                        .iter()
                        .cloned()
                        .map(|mut recovery| {
                            let agent_id = recovery.agent_id.clone();
                            crate::recovery::invalidate_restored_agent_recovery(&mut recovery);
                            (agent_id, recovery)
                        })
                        .collect(),
                })
                .collect(),
            None => Vec::new(),
        };

        Ok(PreparedRuntimeRestore {
            snapshot,
            fallback_sessions,
        })
    }

    /// Installs prepared live handles, mailboxes, artifacts, and fallback state in memory only.
    pub(crate) fn apply_checkpoint_restore(
        &self,
        prepared: PreparedRuntimeRestore,
    ) -> CoreResult<()> {
        let PreparedRuntimeRestore {
            snapshot,
            fallback_sessions,
        } = prepared;
        let mode = snapshot.store_mode;
        if mode != self.current_store_mode() {
            return Err(checkpoint_error(
                "agent_runtime checkpoint store mode no longer matches the live runtime",
            ));
        }
        let config = self.read_config_snapshot(&self.root.config())?;

        // Resolve every stored metadata copy before any mutation so a failure leaves state intact.
        let fallback_metas: HashMap<String, SessionMeta> = fallback_sessions
            .iter()
            .map(|session| (session.meta.session_id.0.clone(), session.meta.clone()))
            .collect();
        let mut metas = Vec::with_capacity(snapshot.sessions.len());
        for live in &snapshot.sessions {
            let meta = match mode {
                CapturedStoreMode::External => live.meta.clone(),
                CapturedStoreMode::Fallback => {
                    fallback_metas.get(&live.session_id.0).cloned()
                }
            }
            .ok_or_else(|| checkpoint_error("restored session metadata is missing"))?;
            if meta.session_id != live.session_id {
                return Err(checkpoint_error(
                    "restored session metadata does not match its identifier",
                ));
            }
            let selected = crate::config_bindings::selected_role(&meta).map_err(|_| {
                checkpoint_error("restored session role selection is invalid")
            })?;
            metas.push((meta, selected));
        }

        let store: Arc<dyn SessionStore> = match mode {
            CapturedStoreMode::External => self
                .root
                .require_service::<dyn SessionStore>()
                .map_err(|_| checkpoint_error("external session store is not registered"))?,
            CapturedStoreMode::Fallback => {
                let fallback: Arc<dyn SessionStore> = self.fallback_store.clone();
                fallback
            }
        };

        let mut live = lock_or_recover(&self.sessions);
        if !live.is_empty() {
            return Err(checkpoint_error(
                "agent_runtime cannot restore over a non-empty live session set",
            ));
        }
        if mode == CapturedStoreMode::Fallback {
            self.fallback_store.replace_all(fallback_sessions);
        }

        let mut built = Vec::with_capacity(snapshot.sessions.len());
        for ((meta, selected), restored) in metas.into_iter().zip(&snapshot.sessions) {
            built.push(self.build_restored_handle(
                meta,
                restored,
                Arc::clone(&store),
                &config,
                selected.as_ref(),
            ));
        }

        // All handles and mailboxes become visible together, and only after every item exists.
        for (handle, _) in &built {
            live.insert(handle.session_id.clone(), Arc::clone(handle));
        }
        for (handle, _) in &built {
            self.register_agent_mailbox(&handle.session_id, &handle.agent_id, &handle.root_mailbox);
        }
        drop(live);

        for (handle, queue) in built {
            self.spawn_worker(&handle, queue);
        }
        Ok(())
    }

    /// Builds one restored live handle; no store, lease, event, or attach path is used.
    fn build_restored_handle(
        &self,
        meta: SessionMeta,
        restored: &LiveSessionV1,
        store: Arc<dyn SessionStore>,
        config: &crate::AgentRuntimeConfig,
        role: Option<&SelectedRole>,
    ) -> (Arc<SessionHandle>, mpsc::UnboundedReceiver<TurnJob>) {
        let session_id = meta.session_id.clone();
        let scope = self.root.fork();
        scope.set_local(&keys::SESSION_META, meta.clone());
        let artifacts = Arc::new(ArtifactStore::new());
        for entry in &restored.artifacts {
            artifacts.append(entry.clone());
        }
        scope.set_local(&keys::SHARED_ARTIFACTS, artifacts);

        let agent_scope = scope.fork();
        let agent_id = restored.root_agent_id.clone();
        agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: role.map(|selected| selected.name.clone()),
                allowed_tools: role.and_then(|selected| selected.config.allowed_tools.clone()),
            },
        );
        let mailbox = Arc::new(AgentMailbox::new(restored.mailbox.capacity));
        for message in &restored.mailbox.unread {
            mailbox.push(message.clone());
        }
        agent_scope.set_local(&keys::AGENT_MAILBOX, Arc::clone(&mailbox));

        let (queue, queue_rx) = mpsc::unbounded_channel();
        let handle = Arc::new(SessionHandle {
            meta: Mutex::new(meta),
            session_id,
            agent_id,
            scope,
            agent_scope,
            root_mailbox: mailbox,
            mailbox_capacity: restored.mailbox.capacity,
            store,
            quota: SessionQuota::new(config.max_concurrent_subagents),
            queue,
            worker: Mutex::new(None),
            activity: Mutex::new(WorkerActivity::new_accepting()),
            child_displays: crate::child_display::ChildDisplays::default(),
            tool_presentations: Arc::new(
                crate::tool_presentation::ToolPresentationLive::default(),
            ),
            background: Arc::new(crate::background::TaskBook::default()),
            active_children: Mutex::new(HashSet::new()),
            active_turn: Mutex::new(None),
            hydration: Mutex::new(SessionHydration {
                pending: true,
                routed: Vec::new(),
            }),
            settings_initialized: std::sync::atomic::AtomicBool::new(false),
            injections: SessionInjections::new(),
            routes: tokio::sync::Mutex::new(crate::route_state::RouteState::default()),
        });
        (handle, queue_rx)
    }

    /// Reconciles one restored handle's session-owned artifact store and root inbox from the
    /// current lease-validated recovery state, once, before routing or execution uses them.
    ///
    /// Artifact snapshots merge monotonically: a newer validated session snapshot appends only
    /// missing versions, an older or equal snapshot never rolls live state back, and conflicting
    /// snapshots fail closed. Inbox reconciliation keeps the authoritative lease unread entries,
    /// preserves messages routed while hydration was pending, drops checkpoint entries already
    /// committed as delivery notices in history, and retains the restored creation capacity.
    pub(crate) async fn hydrate_restored_session_with_lease(
        &self,
        session: &Arc<SessionHandle>,
        lease: &Arc<dyn SessionLease>,
    ) -> CoreResult<()> {
        if !lock_or_recover(&session.hydration).pending {
            return Ok(());
        }
        let root_agent = session.agent_id.clone();
        let mut records = Vec::new();
        if let Some(record) =
            crate::recovery::load_record(lease, &session.session_id, &root_agent).await?
        {
            records.push(record);
        }
        if let Some(children) = lease.list_child_conversations().await? {
            for child in children {
                if child.child_agent_id == root_agent {
                    continue;
                }
                if let Some(record) = crate::recovery::load_record(
                    lease,
                    &session.session_id,
                    &child.child_agent_id,
                )
                .await?
                {
                    records.push(record);
                }
            }
        }
        let snapshots: Vec<AgentArtifactSnapshot> = records
            .iter()
            .map(|record| record.shared_artifacts.clone())
            .collect();
        if let Some(authoritative) =
            crate::recovery::authoritative_shared_artifacts(snapshots.iter())?
        {
            let store = session
                .scope
                .get_local(&keys::SHARED_ARTIFACTS)?
                .ok_or_else(|| checkpoint_error("restored session artifact store is missing"))?;
            crate::recovery::reconcile_shared_artifacts(&store, &authoritative)?;
        }
        let root_record = records
            .into_iter()
            .find(|record| record.agent_id == root_agent);
        match root_record {
            Some(record) => {
                let history = lease.load_messages(&root_agent).await?;
                reconcile_restored_root_inbox(session, &record, &history)?;
            }
            None => {
                let mut hydration = lock_or_recover(&session.hydration);
                hydration.pending = false;
                hydration.routed.clear();
            }
        }
        Ok(())
    }
}

fn mailbox_signature(message: &AgentMailboxMessage) -> (String, String, String, String) {
    (
        message.from.0.clone(),
        message.to.0.clone(),
        message.kind.clone(),
        message.body.clone(),
    )
}

fn reconcile_restored_root_inbox(
    session: &Arc<SessionHandle>,
    record: &AgentRecovery,
    history: &[DialogMessage],
) -> CoreResult<()> {
    let mut hydration = lock_or_recover(&session.hydration);
    if !hydration.pending {
        return Ok(());
    }
    reconcile_root_inbox(
        &session.root_mailbox,
        session.mailbox_capacity,
        &record.mailbox,
        Some(&record.history_binding),
        history,
        &hydration.routed,
        true,
    )?;
    hydration.pending = false;
    hydration.routed.clear();
    Ok(())
}

/// Reconciles a live root inbox against a lease-validated recovery record before dispatch.
pub(crate) fn reconcile_root_inbox_with_record(
    mailbox: &AgentMailbox,
    lease_mailbox: &AgentMailboxSnapshot,
    record_binding: &AgentHistoryBinding,
    history: &[DialogMessage],
) -> CoreResult<()> {
    reconcile_root_inbox(
        mailbox,
        mailbox.capacity(),
        lease_mailbox,
        Some(record_binding),
        history,
        &[],
        false,
    )
}

fn committed_lease_prefix(
    lease_unread: &[AgentMailboxMessage],
    record_binding: Option<&AgentHistoryBinding>,
    history: &[DialogMessage],
) -> CoreResult<usize> {
    let Some(binding) = record_binding else {
        return Ok(0);
    };
    let base_count = usize::try_from(binding.message_count)
        .map_err(|_| checkpoint_error("mailbox delivery baseline is out of range"))?;
    if history.len() < base_count {
        return Ok(0);
    }
    let base = crate::recovery::history_binding(&history[..base_count])?;
    if &base != binding {
        return Ok(0);
    }
    let tail = &history[base_count..];
    if tail.len() > lease_unread.len()
        || !tail
            .iter()
            .zip(lease_unread)
            .all(|(message, entry)| crate::recovery::mailbox_notice_matches(message, entry))
    {
        return Ok(0);
    }
    Ok(tail.len())
}

fn reconcile_root_inbox(
    mailbox: &AgentMailbox,
    capacity: usize,
    lease_mailbox: &AgentMailboxSnapshot,
    record_binding: Option<&AgentHistoryBinding>,
    history: &[DialogMessage],
    routed: &[AgentMailboxMessage],
    drop_delivered_live: bool,
) -> CoreResult<()> {
    lease_mailbox.validate()?;
    let live = mailbox.snapshot();
    let committed = committed_lease_prefix(&lease_mailbox.unread, record_binding, history)?;
    let mut lease_unread = lease_mailbox.unread[committed..].to_vec();
    let mut lease_counts: HashMap<(String, String, String, String), usize> = HashMap::new();
    for message in &lease_unread {
        *lease_counts.entry(mailbox_signature(message)).or_default() += 1;
    }
    let mut protected: HashMap<(String, String, String, String), usize> = HashMap::new();
    for message in routed {
        *protected.entry(mailbox_signature(message)).or_default() += 1;
    }
    let mut unread = std::mem::take(&mut lease_unread);
    for message in &live.unread {
        let signature = mailbox_signature(message);
        if let Some(count) = protected.get_mut(&signature) {
            if *count > 0 {
                *count -= 1;
                unread.push(message.clone());
                continue;
            }
        }
        if let Some(count) = lease_counts.get_mut(&signature) {
            if *count > 0 {
                *count -= 1;
                continue;
            }
        }
        if drop_delivered_live
            && history
                .iter()
                .any(|committed| crate::recovery::mailbox_notice_matches(committed, message))
        {
            continue;
        }
        unread.push(message.clone());
    }
    if unread.len() > capacity {
        let drop_count = unread.len() - capacity;
        unread.drain(..drop_count);
    }
    let _ = mailbox.drain_all();
    for message in unread {
        let _ = mailbox.push(message);
    }
    Ok(())
}

fn capture_artifacts(handle: &SessionHandle) -> CoreResult<Vec<ArtifactEntry>> {
    let store = handle
        .scope
        .get_local(&keys::SHARED_ARTIFACTS)?
        .ok_or_else(|| checkpoint_error("live session artifact store is missing"))?;
    let mut entries = Vec::new();
    for key in store.keys() {
        entries.extend(store.history(&key));
    }
    Ok(entries)
}

fn checkpoint_error(message: &str) -> CoreError {
    CoreError::Checkpoint(message.to_string())
}

/// Live handles require both reserved model keys with valid values; a present empty fallback
/// list is valid (`AGT-API-08`).
fn require_live_session_model_metadata(
    metadata: &BTreeMap<String, String>,
    message: &'static str,
) -> CoreResult<()> {
    if !metadata.contains_key(session_metadata_keys::MODEL)
        || !metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS)
    {
        return Err(checkpoint_error(message));
    }
    SessionModelConfig::from_metadata(metadata).map_err(|_| checkpoint_error(message))?;
    Ok(())
}

// Spec: AGT-API-08, PROTO-API-01
fn validate_snapshot(
    snapshot: &AgentRuntimeCheckpointV3,
    current_mode: CapturedStoreMode,
) -> CoreResult<()> {
    if snapshot.store_mode != current_mode {
        return Err(checkpoint_error(
            "agent_runtime checkpoint store mode does not match the live runtime",
        ));
    }
    for pair in snapshot.sessions.windows(2) {
        if pair[0].session_id.0 >= pair[1].session_id.0 {
            return Err(checkpoint_error(
                "restored sessions must be sorted by unique session ID",
            ));
        }
    }

    match snapshot.store_mode {
        CapturedStoreMode::External => {
            if snapshot.fallback.is_some() {
                return Err(checkpoint_error(
                    "external mode must not contain fallback store state",
                ));
            }
        }
        CapturedStoreMode::Fallback => {
            let fallback = snapshot.fallback.as_ref().ok_or_else(|| {
                checkpoint_error("fallback mode checkpoint is missing fallback store state")
            })?;
            validate_fallback(fallback)?;
            for live in &snapshot.sessions {
                let Some(session) = fallback
                    .sessions
                    .iter()
                    .find(|session| session.meta.session_id == live.session_id)
                else {
                    return Err(checkpoint_error(
                        "a restored live session is missing from the fallback store",
                    ));
                };
                require_live_session_model_metadata(
                    &session.meta.metadata,
                    "restored live session model metadata is incomplete or invalid",
                )?;
            }
        }
    }

    for live in &snapshot.sessions {
        if live.root_agent_id != root_agent_id(&live.session_id) {
            return Err(checkpoint_error(
                "restored root agent ID does not match its session ID",
            ));
        }
        match (&snapshot.store_mode, &live.meta) {
            (CapturedStoreMode::External, Some(meta)) => {
                if meta.session_id != live.session_id {
                    return Err(checkpoint_error(
                        "restored session metadata does not match its identifier",
                    ));
                }
                require_live_session_model_metadata(
                    &meta.metadata,
                    "restored live session model metadata is incomplete or invalid",
                )?;
                crate::config_bindings::selected_role(meta).map_err(|_| {
                    checkpoint_error("restored session role selection is invalid")
                })?;
            }
            (CapturedStoreMode::External, None) => {
                return Err(checkpoint_error(
                    "external mode live session is missing its metadata snapshot",
                ));
            }
            (CapturedStoreMode::Fallback, Some(_)) => {
                return Err(checkpoint_error(
                    "fallback mode must not duplicate live session metadata",
                ));
            }
            (CapturedStoreMode::Fallback, None) => {}
        }

        if live.mailbox.capacity == 0 || live.mailbox.unread.len() > live.mailbox.capacity {
            return Err(checkpoint_error(
                "restored mailbox capacity and unread messages are inconsistent",
            ));
        }
        for message in &live.mailbox.unread {
            if message.session_id != live.session_id || message.to != live.root_agent_id {
                return Err(checkpoint_error(
                    "restored mailbox message does not target its owning root agent",
                ));
            }
        }

        for entry in &live.artifacts {
            if entry.key.is_empty() || entry.author.0.is_empty() {
                return Err(checkpoint_error("restored artifact entry is invalid"));
            }
        }
        for pair in live.artifacts.windows(2) {
            if pair[0].key.as_str() > pair[1].key.as_str() {
                return Err(checkpoint_error(
                    "restored artifacts are not grouped by ascending key",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{OperationContext, OperationIdIssuer, SessionController};
    use std::collections::BTreeMap;

    fn test_operation(root: &Scope) -> OperationContext {
        let issuer = root.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
        OperationContext::new(issuer.issue().expect("issue test operation ID"))
    }

    async fn runtime_with_session() -> (Arc<RuntimeCore>, SessionMeta) {
        let root = Scope::new_root(ConfigDocument::new());
        let bindings =
            crate::config_bindings::register(&root).expect("register checkpoint test bindings");
        let runtime = RuntimeCore::new_with_bindings(root.clone(), bindings);
        runtime
            .activate_config(&root.config())
            .expect("activate checkpoint test runtime");
        let meta = runtime
            .create_session(
                test_operation(&root),
                Some("original".to_string()),
                Vec::new(),
                BTreeMap::new(),
                None,
                None,
            )
            .await
            .expect("create fallback session")
            .outcome;
        (runtime, meta)
    }

    #[tokio::test]
    async fn legacy_checkpoint_upgrade_defaults_child_registry_to_empty() {
        let (runtime, meta) = runtime_with_session().await;
        let upgraded = upgrade_v1_checkpoint(AgentRuntimeCheckpointV1 {
            store_mode: CapturedStoreMode::Fallback,
            sessions: Vec::new(),
            fallback: Some(FallbackStoreV1 {
                sessions: vec![FallbackSessionV1 {
                    meta,
                    agents: Vec::new(),
                }],
            }),
        });
        let upgraded_fallback = upgraded.fallback.expect("fallback snapshot");
        assert!(upgraded_fallback.sessions[0].child_conversations.is_empty());
        assert!(upgraded_fallback.sessions[0].recoveries.is_empty());
        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn fallback_checkpoint_round_trips_child_conversations_without_history() {
        let (runtime, meta) = runtime_with_session().await;
        let parent_agent_id = root_agent_id(&meta.session_id);
        let child = ChildConversation {
            child_agent_id: AgentId::new(format!("{}.child-1", parent_agent_id.0)),
            parent_agent_id,
            role: Some("worker".to_string()),
            title: Some("persisted child title".to_string()),
            context_mode: ContextMode::Isolated,
            created_at: Some(11),
            resumed_at: Some(22),
        };
        runtime.fallback_store.replace_all(vec![FallbackSessionSnapshot {
            meta: meta.clone(),
            agents: Vec::new(),
            turn_metrics: Vec::new(),
            child_conversations: vec![child.clone()],
            recoveries: Vec::new(),
        }]);
        runtime.drain_producers().await.expect("drain producers");
        runtime.drain_observers().await.expect("drain observers");
        let payload = runtime
            .capture_checkpoint()
            .await
            .expect("capture child registry");

        let restore_root = Scope::new_root(ConfigDocument::new());
        let restore_bindings = crate::config_bindings::register(&restore_root)
            .expect("register checkpoint restore bindings");
        let restored = RuntimeCore::new_with_bindings(restore_root.clone(), restore_bindings);
        restored
            .activate_config(&restore_root.config())
            .expect("activate checkpoint restore runtime");
        let prepared = restored
            .prepare_checkpoint_restore(&payload, AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION)
            .expect("prepare child registry restore");
        restored
            .apply_checkpoint_restore(prepared)
            .expect("apply child registry restore");
        assert_eq!(
            restored
                .fallback_store
                .child_conversations(&meta.session_id)
                .expect("restored child registry"),
            vec![child.clone()],
        );
        let mut legacy_payload: serde_json::Value =
            serde_json::from_slice(&payload).expect("decode legacy checkpoint fixture");
        let legacy_child = legacy_payload["fallback"]["sessions"][0]["child_conversations"][0]
            .as_object_mut()
            .expect("child registration object");
        assert_eq!(
            legacy_child.remove("title"),
            Some(serde_json::Value::String(
                "persisted child title".to_string()
            ))
        );
        let legacy_payload =
            serde_json::to_vec(&legacy_payload).expect("encode legacy checkpoint fixture");

        let legacy_root = Scope::new_root(ConfigDocument::new());
        let legacy_bindings = crate::config_bindings::register(&legacy_root)
            .expect("register legacy checkpoint restore bindings");
        let legacy_restored =
            RuntimeCore::new_with_bindings(legacy_root.clone(), legacy_bindings);
        legacy_restored
            .activate_config(&legacy_root.config())
            .expect("activate legacy checkpoint restore runtime");
        let prepared = legacy_restored
            .prepare_checkpoint_restore(&legacy_payload, AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION)
            .expect("prepare legacy child registration restore");
        legacy_restored
            .apply_checkpoint_restore(prepared)
            .expect("apply legacy child registration restore");
        let mut legacy_child = child.clone();
        legacy_child.title = None;
        assert_eq!(
            legacy_restored
                .fallback_store
                .child_conversations(&meta.session_id)
                .expect("restored legacy child registry"),
            vec![legacy_child],
        );
        runtime.shutdown().await;
        restored.shutdown().await;
        legacy_restored.shutdown().await;
    }

    fn test_recovery(session_id: &str, agent_id: &str) -> AgentRecovery {
        serde_json::from_value(serde_json::json!({
            "version": 1,
            "session_id": session_id,
            "agent_id": agent_id,
            "launch_kind": "root",
            "depth": 0,
            "context_mode": "isolated",
            "settings": {
                "system_prompt": "recovery-prompt",
                "models": {
                    "candidates": [{"provider": "fake", "model": "m"}]
                },
                "request_timeout_ms": 120000,
                "max_retries": 2,
                "tool_batch_timeout_ms": 120000
            },
            "ceiling": {"max_iterations": 4},
            "mailbox": {
                "capacity": 2,
                "unread": [{
                    "session_id": session_id,
                    "from": "old-peer",
                    "to": agent_id,
                    "kind": "note",
                    "body": "old-inbox",
                }]
            },
            "shared_artifacts": {
                "revision": 1,
                "entries": [{
                    "key": "old-artifact",
                    "author": "old-author",
                    "content": "old-content",
                    "created_at_ms": 7,
                }]
            },
            "latest_request_anchor": {
                "session_id": session_id,
                "agent_id": agent_id,
                "turn_id": "turn-1",
                "record_id": "record-1",
                "root_record_id": "record-1",
                "kind": "execution_input",
            },
            "history_binding": {
                "message_count": 1,
                "digest": "0000000000000000000000000000000000000000000000000000000000000000",
            },
            "phase": "model_dispatching",
            "retry": {"remaining_budget": 2, "remaining_iterations": 4, "eligible": false}
        }))
        .expect("decode test recovery fixture")
    }

    /// `AGT-API-08`, `AGT-ACC-28`: v3 captures fallback recovery records, restore preserves their
    /// settings/inbox/artifacts but invalidates retry freshness, and the checkpoint's live
    /// mailbox/shared artifacts stay authoritative over recovery copies.
    #[tokio::test]
    async fn v3_fallback_checkpoint_invalidates_recovered_retry_without_overwriting_live_state() {
        let (runtime, meta) = runtime_with_session().await;
        let handle = runtime.live_sessions().into_iter().next().expect("live session");
        let live_artifact = ArtifactEntry {
            key: "live-artifact".to_string(),
            author: AgentId::new("live-author"),
            content: "live-content".to_string(),
            created_at_ms: 99,
        };
        handle
            .scope
            .get_local(&keys::SHARED_ARTIFACTS)
            .expect("artifact lookup")
            .expect("session artifact store")
            .append(live_artifact.clone());
        let live_message = AgentMailboxMessage {
            session_id: meta.session_id.clone(),
            from: AgentId::new("live-peer"),
            to: handle.agent_id.clone(),
            kind: "note".to_string(),
            body: "live-inbox".to_string(),
        };
        handle.root_mailbox.push(live_message.clone());

        let recovery = test_recovery(&meta.session_id.0, &handle.agent_id.0);
        assert_eq!(recovery.phase, rcode_protocol::AgentRecoveryPhase::ModelDispatching);
        runtime.fallback_store.replace_all(vec![FallbackSessionSnapshot {
            meta: meta.clone(),
            agents: Vec::new(),
            turn_metrics: Vec::new(),
            child_conversations: Vec::new(),
            recoveries: Vec::new(),
        }]);
        let lease = runtime
            .fallback_store
            .lease_session(&meta.session_id)
            .await
            .expect("lease fallback session for recovery store");
        assert!(lease
            .store_agent_recovery(&handle.agent_id, &recovery)
            .await
            .expect("store fallback recovery"));
        let wrong_agent = AgentId::new("s1.agent-0.child-x");
        assert!(
            lease
                .store_agent_recovery(&wrong_agent, &recovery)
                .await
                .is_err(),
            "a recovery record must match the bound agent identity"
        );
        assert_eq!(
            lease
                .load_agent_recovery(&handle.agent_id)
                .await
                .expect("load fallback recovery"),
            Some(recovery.clone())
        );
        assert_eq!(
            lease
                .load_agent_recovery(&wrong_agent)
                .await
                .expect("missing recovery is not an error"),
            None
        );
        lease
            .release()
            .await
            .expect("release fallback recovery lease");
        runtime.drain_producers().await.expect("drain producers");
        runtime.drain_observers().await.expect("drain observers");
        let payload = runtime.capture_checkpoint().await.expect("capture v3 checkpoint");
        let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload json");
        assert_eq!(
            value["fallback"]["sessions"][0]["recoveries"][0]["agent_id"],
            serde_json::json!(handle.agent_id.0)
        );

        let restore_root = Scope::new_root(ConfigDocument::new());
        let restore_bindings = crate::config_bindings::register(&restore_root)
            .expect("register checkpoint restore bindings");
        let restored = RuntimeCore::new_with_bindings(restore_root.clone(), restore_bindings);
        restored
            .activate_config(&restore_root.config())
            .expect("activate checkpoint restore runtime");
        let prepared = restored
            .prepare_checkpoint_restore(&payload, AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION)
            .expect("prepare v3 restore");
        restored
            .apply_checkpoint_restore(prepared)
            .expect("apply v3 restore");

        let restored_handle = restored
            .live_sessions()
            .into_iter()
            .next()
            .expect("restored live session");
        let restored_artifacts = restored_handle
            .scope
            .get_local(&keys::SHARED_ARTIFACTS)
            .expect("restored artifact lookup")
            .expect("restored session artifact store");
        assert_eq!(
            restored_artifacts.snapshot(),
            vec![live_artifact],
            "a recovery copy must not overwrite the checkpoint's live shared artifacts"
        );
        assert_eq!(
            restored_handle.root_mailbox.drain_all(),
            vec![live_message],
            "a recovery copy must not overwrite the checkpoint's live root mailbox"
        );

        let lease = restored
            .fallback_store
            .lease_session(&meta.session_id)
            .await
            .expect("lease restored fallback session");
        let loaded = lease
            .load_agent_recovery(&handle.agent_id)
            .await
            .expect("load restored recovery")
            .expect("restored recovery is present");
        assert!(!loaded.retry.eligible);
        assert_eq!(
            loaded.retry.block_reason,
            Some(rcode_protocol::AgentRetryBlockReason::UnverifiedFreshness)
        );
        assert_eq!(loaded.phase, rcode_protocol::AgentRecoveryPhase::Idle);
        assert_eq!(loaded.settings, recovery.settings);
        assert_eq!(loaded.ceiling, recovery.ceiling);
        assert_eq!(loaded.mailbox, recovery.mailbox);
        assert_eq!(loaded.shared_artifacts, recovery.shared_artifacts);
        assert_eq!(loaded.history_binding, recovery.history_binding);
        assert_eq!(loaded.latest_request_anchor, recovery.latest_request_anchor);
        lease.release().await.expect("release restored lease");
        runtime.shutdown().await;
        restored.shutdown().await;
    }

    /// `AGT-API-05`, `AGT-API-08`: routing to a restored session reconciles its root inbox and
    /// session artifact store from the current lease-validated recovery state before delivery.
    #[tokio::test]
    async fn restored_session_routing_reconciles_inbox_and_artifacts_from_lease() {
        let (runtime, meta) = runtime_with_session().await;
        let handle = runtime
            .live_sessions()
            .into_iter()
            .next()
            .expect("live session");
        let root_agent = handle.agent_id.clone();
        let old_artifact = ArtifactEntry {
            key: "old-artifact".to_string(),
            author: AgentId::new("old-author"),
            content: "old-content".to_string(),
            created_at_ms: 7,
        };
        handle
            .scope
            .get_local(&keys::SHARED_ARTIFACTS)
            .expect("artifact lookup")
            .expect("session artifact store")
            .append(old_artifact.clone());
        let old_message = AgentMailboxMessage {
            session_id: meta.session_id.clone(),
            from: AgentId::new("old-peer"),
            to: root_agent.clone(),
            kind: "note".to_string(),
            body: "old-inbox".to_string(),
        };
        handle.root_mailbox.push(old_message.clone());
        let lease = runtime
            .fallback_store
            .lease_session(&meta.session_id)
            .await
            .expect("lease history");
        let mut notice = DialogMessage::system(old_message.body.clone(), 3);
        notice
            .extra
            .insert("mailbox_from".to_string(), old_message.from.0.clone().into());
        notice
            .extra
            .insert("mailbox_kind".to_string(), old_message.kind.clone().into());
        notice
            .extra
            .insert("mailbox_to".to_string(), old_message.to.0.clone().into());
        lease
            .append_message(&root_agent, notice)
            .await
            .expect("commit old notice");
        lease.release().await.expect("release history lease");
        runtime.drain_producers().await.expect("drain producers");
        runtime.drain_observers().await.expect("drain observers");
        let payload = runtime
            .capture_checkpoint()
            .await
            .expect("capture checkpoint with old live state");

        let restore_root = Scope::new_root(ConfigDocument::new());
        let restore_bindings = crate::config_bindings::register(&restore_root)
            .expect("register restore bindings");
        let restored = RuntimeCore::new_with_bindings(restore_root.clone(), restore_bindings);
        restored
            .activate_config(&restore_root.config())
            .expect("activate restore runtime");
        let prepared = restored
            .prepare_checkpoint_restore(&payload, AGENT_RUNTIME_CHECKPOINT_SCHEMA_VERSION)
            .expect("prepare restore");
        restored
            .apply_checkpoint_restore(prepared)
            .expect("apply restore");
        let restored_handle = restored
            .live_sessions()
            .into_iter()
            .next()
            .expect("restored session");

        // Simulate lease-validated progress beyond the checkpoint: the old notice was committed
        // and a new inbox entry plus a newer artifact version were recorded.
        let new_message = AgentMailboxMessage {
            session_id: meta.session_id.clone(),
            from: AgentId::new("new-peer"),
            to: root_agent.clone(),
            kind: "note".to_string(),
            body: "new-inbox".to_string(),
        };
        let new_artifact = ArtifactEntry {
            key: "z-new-artifact".to_string(),
            author: AgentId::new("new-author"),
            content: "new-content".to_string(),
            created_at_ms: 9,
        };
        let mut recovery = test_recovery(&meta.session_id.0, &root_agent.0);
        recovery.mailbox = AgentMailboxSnapshot {
            capacity: 4,
            unread: vec![new_message.clone()],
        };
        recovery.shared_artifacts = AgentArtifactSnapshot {
            revision: 2,
            entries: vec![old_artifact.clone(), new_artifact.clone()],
        };
        let lease = restored
            .fallback_store
            .lease_session(&meta.session_id)
            .await
            .expect("lease progressed recovery store");
        assert!(lease
            .store_agent_recovery(&root_agent, &recovery)
            .await
            .expect("store progressed recovery"));
        lease.release().await.expect("release progressed recovery lease");

        let routed = AgentMailboxMessage {
            session_id: meta.session_id.clone(),
            from: AgentId::new("routed-peer"),
            to: root_agent.clone(),
            kind: "note".to_string(),
            body: "routed-after-restore".to_string(),
        };
        restored
            .route_mailbox(routed.clone())
            .await
            .expect("route mailbox after restore");
        assert_eq!(
            restored_handle.root_mailbox.snapshot().unread,
            vec![new_message, routed],
            "old committed notice is dropped and lease state precedes the newly routed message"
        );
        assert_eq!(
            restored_handle.root_mailbox.snapshot().capacity,
            restored_handle.mailbox_capacity,
            "reconciliation retains the restored creation capacity"
        );
        assert_eq!(
            restored_handle
                .scope
                .get_local(&keys::SHARED_ARTIFACTS)
                .expect("restored artifact lookup")
                .expect("restored artifact store")
                .snapshot(),
            vec![old_artifact, new_artifact],
            "session artifacts advance from the authoritative snapshot without rollback"
        );
        runtime.shutdown().await;
        restored.shutdown().await;
    }

    /// `AGT-API-05`, `PROTO-API-06`: retry inbox reconciliation drops notices already committed
    /// after the recorded baseline and keeps live arrivals routed since the barrier.
    #[test]
    fn retry_inbox_reconciliation_drops_committed_tail_and_keeps_live_arrivals() {
        let session_id = SessionId::new("s-retry-inbox");
        let agent_id = AgentId::new("s-retry-inbox.agent-0");
        let first = AgentMailboxMessage {
            session_id: session_id.clone(),
            from: AgentId::new("peer"),
            to: agent_id.clone(),
            kind: "note".to_string(),
            body: "one".to_string(),
        };
        let second = AgentMailboxMessage {
            body: "two".to_string(),
            ..first.clone()
        };
        let routed = AgentMailboxMessage {
            body: "routed".to_string(),
            ..first.clone()
        };
        let mut notice = DialogMessage::system(first.body.clone(), 4);
        notice
            .extra
            .insert("mailbox_from".to_string(), first.from.0.clone().into());
        notice
            .extra
            .insert("mailbox_kind".to_string(), first.kind.clone().into());
        notice
            .extra
            .insert("mailbox_to".to_string(), first.to.0.clone().into());
        let binding = crate::recovery::history_binding(&[]).expect("empty history binding");
        let history = vec![notice];
        let mailbox = AgentMailbox::new(4);
        mailbox.push(routed.clone());
        reconcile_root_inbox_with_record(
            &mailbox,
            &AgentMailboxSnapshot {
                capacity: 4,
                unread: vec![first, second.clone()],
            },
            &binding,
            &history,
        )
        .expect("reconcile retry inbox");
        assert_eq!(mailbox.snapshot().unread, vec![second, routed]);
    }

    /// `AGT-ACC-13`: the fallback store owns an authoritative metadata copy; a diverged live
    /// handle fails capture while fallback leases are retained.
    #[tokio::test]
    async fn capture_rejects_diverged_fallback_metadata() {
        let (runtime, meta) = runtime_with_session().await;
        let mut diverged = meta.clone();
        diverged.title = Some("diverged".to_string());
        runtime.fallback_store.replace_all(vec![FallbackSessionSnapshot {
            meta: diverged,
            agents: Vec::new(),
            turn_metrics: Vec::new(),
            child_conversations: Vec::new(),
            recoveries: Vec::new(),
        }]);
        runtime.drain_producers().await.expect("drain producers");
        runtime.drain_observers().await.expect("drain observers");
        let error = runtime
            .capture_checkpoint()
            .await
            .expect_err("diverged fallback metadata must fail capture");
        match error {
            CoreError::Checkpoint(message) => {
                assert!(message.contains("metadata"), "unexpected error: {message}")
            }
            other => panic!("unexpected error: {other:?}"),
        }
        runtime.shutdown().await;
    }

    /// `AGT-ACC-13`: a live handle missing from the fallback snapshot fails capture.
    #[tokio::test]
    async fn capture_rejects_a_live_session_missing_from_the_fallback_store() {
        let (runtime, _meta) = runtime_with_session().await;
        runtime.fallback_store.replace_all(Vec::new());

        runtime.drain_producers().await.expect("drain producers");
        runtime.drain_observers().await.expect("drain observers");
        let error = runtime
            .capture_checkpoint()
            .await
            .expect_err("a live session missing from the fallback store must fail capture");
        match error {
            CoreError::Checkpoint(message) => {
                assert!(message.contains("missing"), "unexpected error: {message}")
            }
            other => panic!("unexpected error: {other:?}"),
        }
        runtime.shutdown().await;
    }
}

fn validate_fallback(fallback: &FallbackStoreV3) -> CoreResult<()> {
    for pair in fallback.sessions.windows(2) {
        if pair[0].meta.session_id.0 >= pair[1].meta.session_id.0 {
            return Err(checkpoint_error(
                "restored fallback sessions must be sorted by unique session ID",
            ));
        }
    }
    for session in &fallback.sessions {
        SessionModelConfig::from_metadata(&session.meta.metadata).map_err(|_| {
            checkpoint_error("restored fallback session model metadata is invalid")
        })?;
        crate::config_bindings::selected_role(&session.meta).map_err(|_| {
            checkpoint_error("restored session role selection is invalid")
        })?;
        for pair in session.agents.windows(2) {
            if pair[0].agent_id.0 >= pair[1].agent_id.0 {
                return Err(checkpoint_error(
                    "restored fallback agent histories must be sorted by unique agent ID",
                ));
            }
        }
        for agent in &session.agents {
            if agent.agent_id.0.is_empty() {
                return Err(checkpoint_error(
                    "restored fallback agent history has an empty agent ID",
                ));
            }
        }
        for pair in session.child_conversations.windows(2) {
            if pair[0].child_agent_id.0 >= pair[1].child_agent_id.0 {
                return Err(checkpoint_error(
                    "restored fallback child conversations must be sorted by unique child agent ID",
                ));
            }
        }
        let root_agent = root_agent_id(&session.meta.session_id);
        let mut child_parents = HashMap::with_capacity(session.child_conversations.len());
        for child in &session.child_conversations {
            if child.child_agent_id.0.is_empty()
                || child.parent_agent_id.0.is_empty()
                || child.child_agent_id == child.parent_agent_id
                || child.child_agent_id == root_agent
                || matches!(child.role.as_deref(), Some(""))
            {
                return Err(checkpoint_error(
                    "restored fallback child conversation identity is invalid",
                ));
            }
            child_parents.insert(
                child.child_agent_id.0.as_str(),
                child.parent_agent_id.0.as_str(),
            );
        }
        for child in &session.child_conversations {
            let mut ancestor = child.parent_agent_id.0.as_str();
            let mut visited = HashSet::new();
            while ancestor != root_agent.0 {
                if !visited.insert(ancestor) {
                    return Err(checkpoint_error(
                        "restored fallback child conversations contain a parent cycle",
                    ));
                }
                ancestor = child_parents
                    .get(ancestor)
                    .copied()
                    .ok_or_else(|| {
                        checkpoint_error(
                            "restored fallback child conversation has an unknown parent",
                        )
                    })?;
            }
        }
        let mut record_ids = HashSet::with_capacity(session.turn_metrics.len());
        for record in &session.turn_metrics {
            record.validate_intervals().map_err(|_| {
                checkpoint_error("restored fallback turn metrics intervals are invalid")
            })?;
            if !record_ids.insert(record.record_id.as_str()) {
                return Err(checkpoint_error(
                    "restored fallback turn metrics contain duplicate record IDs",
                ));
            }
        }
        for pair in session.recoveries.windows(2) {
            if pair[0].agent_id.0 >= pair[1].agent_id.0 {
                return Err(checkpoint_error(
                    "restored fallback recovery records must be sorted by unique agent ID",
                ));
            }
        }
        let mut artifact_snapshots: HashMap<u64, &[ArtifactEntry]> =
            HashMap::with_capacity(session.recoveries.len());
        for recovery in &session.recoveries {
            if recovery.agent_id.0.is_empty() || recovery.session_id.0.is_empty() {
                return Err(checkpoint_error(
                    "restored fallback recovery identity is invalid",
                ));
            }
            crate::recovery::validate_agent_recovery(
                recovery,
                &session.meta.session_id,
                &recovery.agent_id,
            )
            .map_err(|_| {
                checkpoint_error("restored fallback recovery record is invalid")
            })?;
            recovery.shared_artifacts.validate().map_err(|_| {
                checkpoint_error("restored fallback shared artifact snapshot is invalid")
            })?;
            recovery.mailbox.validate().map_err(|_| {
                checkpoint_error("restored fallback mailbox snapshot is invalid")
            })?;
            let entries = recovery.shared_artifacts.entries.as_slice();
            if let Some(previous) =
                artifact_snapshots.insert(recovery.shared_artifacts.revision, entries)
            {
                if previous != entries {
                    return Err(checkpoint_error(
                        "restored fallback shared artifact snapshots conflict at the same revision",
                    ));
                }
            }
        }
    }
    Ok(())
}
