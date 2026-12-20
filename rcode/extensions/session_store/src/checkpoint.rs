//! Stateful checkpoint participation for session metadata, message histories, turn journals,
//! immutable child registrations, and per-agent recovery records.
//!
//! `Memory` capture owns the complete process-local store: every session, including stored-only
//! sessions, with full `SessionMeta`, every agent's ordered `DialogMessage` history, its ordered
//! terminal journal, child registrations, and recovery records. JSONL capture owns only the
//! process-local live-opened set, reading exact `meta.json`/`agents/*.jsonl` plus optional
//! `turns.jsonl`, `children.jsonl`, and `agents/*.recovery.json` bytes under each selected lease
//! and recording SHA-256 fingerprints. Both paths acquire leases in ascending `SessionId` order,
//! retain all handles through the active-handle metadata cross-check, and release each exactly
//! once. Restore accepts legacy v1/v2 and current v3 payloads; Memory installs complete state,
//! while JSONL verifies durable bytes read-only under lease, allowing only independently verified
//! v3 progress (unchanged metadata, byte-identical captured prefixes, validated complete
//! suffixes, monotonic recovery evidence covering every change) and never rewriting newer data.
//!
//! Spec: STR-API-06, STR-INV-01, STR-ACC-12..15, STR-DEC-07

use crate::jsonl::{
    CapturedJsonlAgent, CapturedJsonlFile, CapturedJsonlSession, JsonlSessionLease,
    JsonlSessionStore,
};
use crate::id;
use crate::locks::lock_or_recover;
use crate::memory::{
    MemoryAgentState, MemorySessionLease, MemorySessionState, MemorySessionStore,
};
use crate::runtime::StoreRuntime;
use crate::{
    BackendStore, ExtensionInner, StoreBackend, SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
};
use async_trait::async_trait;
use crate::common::{
    model_metadata_is_valid, recovery_binds_history, recovery_is_monotonic_progress,
    validate_recovery_record,
};
use rcode_core::{CheckpointParticipant, CoreError, CoreResult, PreparedRestore, Scope};
use rcode_protocol::{
    AgentArtifactSnapshot, AgentId, AgentLaunchKind, AgentRecovery, ChildConversation,
    DialogMessage, SessionController, SessionId, SessionLease, SessionMeta, TurnMetricsRecord,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Opaque legacy v1 participant payload; private to this crate and never a protocol type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionStoreCheckpointV1 {
    backend: CapturedBackend,
    /// Sorted ascending by `SessionMeta.session_id` and unique.
    sessions: Vec<SessionSnapshotV1>,
}

/// Legacy v2 participant payload; private to this crate and never a protocol type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionStoreCheckpointV2 {
    backend: CapturedBackend,
    /// Sorted ascending by `SessionMeta.session_id` and unique.
    sessions: Vec<SessionSnapshotV2>,
}

/// Current v3 participant payload; private to this crate and never a protocol type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionStoreCheckpointV3 {
    backend: CapturedBackend,
    /// Sorted ascending by `SessionMeta.session_id` and unique.
    sessions: Vec<SessionSnapshotV3>,
}

/// One per-agent recovery record captured in a v3 session snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRecoveryRecord {
    agent_id: AgentId,
    recovery: AgentRecovery,
}

/// Backend discriminator recorded in the payload and checked against the active backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CapturedBackend {
    Memory,
    Jsonl,
}

impl CapturedBackend {
    fn from_active(backend: &StoreBackend) -> Self {
        match backend {
            StoreBackend::Memory => Self::Memory,
            StoreBackend::Jsonl => Self::Jsonl,
        }
    }

    fn matches(self, active: &StoreBackend) -> bool {
        self == Self::from_active(active)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSnapshotV1 {
    meta: SessionMeta,
    /// Sorted ascending by `AgentId` and unique.
    agents: Vec<AgentHistoryV1>,
    /// JSONL-only v1 fingerprints; Memory payloads always carry an empty vector.
    files: Vec<FileFingerprintV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSnapshotV2 {
    meta: SessionMeta,
    /// Sorted ascending by `AgentId` and unique.
    agents: Vec<AgentHistoryV1>,
    /// Ordered terminal execution records in append order.
    turn_metrics: Vec<TurnMetricsRecord>,
    /// Sorted ascending by child `AgentId` and unique.
    #[serde(default)]
    child_conversations: Vec<ChildConversation>,
    /// JSONL-only fingerprints of the exact managed files.
    files: Vec<FileFingerprintV1>,
}

/// Current v3 session snapshot: v2 state plus per-agent recovery records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSnapshotV3 {
    meta: SessionMeta,
    /// Sorted ascending by `AgentId` and unique.
    agents: Vec<AgentHistoryV1>,
    /// Ordered terminal execution records in append order.
    turn_metrics: Vec<TurnMetricsRecord>,
    /// Sorted ascending by child `AgentId` and unique.
    child_conversations: Vec<ChildConversation>,
    /// Sorted ascending by `AgentId` and unique.
    recovery_records: Vec<SessionRecoveryRecord>,
    /// JSONL-only fingerprints of the exact managed files (including recovery sidecars).
    files: Vec<FileFingerprintV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentHistoryV1 {
    agent_id: AgentId,
    messages: Vec<DialogMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileFingerprintV1 {
    relative_path: String,
    byte_len: u64,
    sha256: [u8; 32],
}

trait SnapshotView {
    fn meta(&self) -> &SessionMeta;
    fn agents(&self) -> &[AgentHistoryV1];
    fn turn_metrics(&self) -> Option<&[TurnMetricsRecord]>;
    fn child_conversations(&self) -> Option<&[ChildConversation]>;
    fn recovery_records(&self) -> Option<&[SessionRecoveryRecord]>;
    fn files(&self) -> &[FileFingerprintV1];
}

impl SnapshotView for SessionSnapshotV1 {
    fn meta(&self) -> &SessionMeta {
        &self.meta
    }

    fn agents(&self) -> &[AgentHistoryV1] {
        &self.agents
    }

    fn turn_metrics(&self) -> Option<&[TurnMetricsRecord]> {
        None
    }

    fn child_conversations(&self) -> Option<&[ChildConversation]> {
        None
    }

    fn recovery_records(&self) -> Option<&[SessionRecoveryRecord]> {
        None
    }

    fn files(&self) -> &[FileFingerprintV1] {
        &self.files
    }
}

impl SnapshotView for SessionSnapshotV2 {
    fn meta(&self) -> &SessionMeta {
        &self.meta
    }

    fn agents(&self) -> &[AgentHistoryV1] {
        &self.agents
    }

    fn turn_metrics(&self) -> Option<&[TurnMetricsRecord]> {
        Some(&self.turn_metrics)
    }

    fn child_conversations(&self) -> Option<&[ChildConversation]> {
        Some(&self.child_conversations)
    }

    fn recovery_records(&self) -> Option<&[SessionRecoveryRecord]> {
        None
    }

    fn files(&self) -> &[FileFingerprintV1] {
        &self.files
    }
}

impl SnapshotView for SessionSnapshotV3 {
    fn meta(&self) -> &SessionMeta {
        &self.meta
    }

    fn agents(&self) -> &[AgentHistoryV1] {
        &self.agents
    }

    fn turn_metrics(&self) -> Option<&[TurnMetricsRecord]> {
        Some(&self.turn_metrics)
    }

    fn child_conversations(&self) -> Option<&[ChildConversation]> {
        Some(&self.child_conversations)
    }

    fn recovery_records(&self) -> Option<&[SessionRecoveryRecord]> {
        Some(&self.recovery_records)
    }

    fn files(&self) -> &[FileFingerprintV1] {
        &self.files
    }
}

/// Validated restore state produced by `prepare_restore`; apply performs no I/O.
///
/// JSONL installs no content: disk was verified only during the leased preflight and remains
/// the live authority, so apply carries no session state and holds no lease.
pub(crate) enum PreparedStoreRestore {
    Memory(Vec<MemorySessionState>),
    Jsonl,
}

/// Stateful participant backed by the extension's shared runtime/backend slots (`STR-API-06`).
// Spec: STR-API-06
pub(crate) struct SessionStoreCheckpointParticipant {
    inner: Arc<ExtensionInner>,
}

impl SessionStoreCheckpointParticipant {
    pub(crate) fn new(inner: Arc<ExtensionInner>) -> Self {
        Self { inner }
    }

    /// Resolves the post-init active backend; capture/restore fail closed before activation.
    fn resolve(&self) -> CoreResult<(Arc<StoreRuntime>, Arc<BackendStore>)> {
        let active = lock_or_recover(&self.inner.active)
            .clone()
            .ok_or_else(|| checkpoint_error("session_store is not initialized"))?;
        Ok((active.runtime, active.backend))
    }
}

#[async_trait]
impl CheckpointParticipant for SessionStoreCheckpointParticipant {
    fn schema_version(&self) -> u32 {
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION
    }

    /// Captures the complete backend-owned state after all quiesce phases (`STR-API-06`).
    ///
    /// The future is cancel-safe: every lease handle is owned by this future, so dropping it
    /// releases the process-local gate / kernel lock synchronously.
    async fn capture(&self, scope: &Scope) -> CoreResult<Vec<u8>> {
        let (_runtime, backend) = self.resolve()?;
        match &*backend {
            BackendStore::Memory(store) => capture_memory(Arc::clone(store), scope).await,
            BackendStore::Jsonl(store) => capture_jsonl(Arc::clone(store), scope).await,
        }
    }

    /// Explicitly accepts legacy v1/v2 payloads and current v3 payloads without mutating live
    /// state.
    ///
    /// JSONL additionally acquires every captured session lease in ascending order, verifies
    /// the managed files/metadata/history/journal against the payload (with independently
    /// verified progress only for v3), and releases every held lease before returning
    /// (`STR-API-06`).
    async fn prepare_restore(
        &self,
        _scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        if !matches!(schema_version, 1 | 2 | 3) {
            return Err(checkpoint_error("unsupported payload schema version"));
        }
        let (runtime, backend) = self.resolve()?;
        let prepared = match schema_version {
            1 => {
                let payload: SessionStoreCheckpointV1 = serde_json::from_slice(payload)
                    .map_err(|_| checkpoint_error("payload is malformed"))?;
                if !payload.backend.matches(runtime.backend()) {
                    return Err(checkpoint_error(
                        "captured backend does not match the active backend",
                    ));
                }
                validate_payload(payload.backend, &payload.sessions)?;
                prepare_snapshots(payload.backend, &backend, &payload.sessions, false).await?
            }
            2 => {
                let payload: SessionStoreCheckpointV2 = serde_json::from_slice(payload)
                    .map_err(|_| checkpoint_error("payload is malformed"))?;
                if !payload.backend.matches(runtime.backend()) {
                    return Err(checkpoint_error(
                        "captured backend does not match the active backend",
                    ));
                }
                validate_payload(payload.backend, &payload.sessions)?;
                prepare_snapshots(payload.backend, &backend, &payload.sessions, false).await?
            }
            3 => {
                let payload: SessionStoreCheckpointV3 = serde_json::from_slice(payload)
                    .map_err(|_| checkpoint_error("payload is malformed"))?;
                if !payload.backend.matches(runtime.backend()) {
                    return Err(checkpoint_error(
                        "captured backend does not match the active backend",
                    ));
                }
                validate_payload(payload.backend, &payload.sessions)?;
                prepare_snapshots(payload.backend, &backend, &payload.sessions, true).await?
            }
            _ => unreachable!("schema version was validated above"),
        };
        let prepared: PreparedRestore = Box::new(prepared);
        Ok(prepared)
    }

    /// Installs prepared in-memory state; performs no durable I/O and holds no lease.
    ///
    /// JSONL apply is intentionally a no-op: the prepare preflight verified durable bytes
    /// read-only, and later live multiwriter changes are accepted instead of revalidated or
    /// overwritten (`STR-API-06`).
    async fn apply_restore(
        &self,
        _scope: &Scope,
        prepared: PreparedRestore,
    ) -> CoreResult<()> {
        let (_runtime, backend) = self.resolve()?;
        let prepared = prepared.downcast::<PreparedStoreRestore>().map_err(|_| {
            checkpoint_error("prepared restore state is not a session_store snapshot")
        })?;
        match (*prepared, &*backend) {
            (PreparedStoreRestore::Memory(sessions), BackendStore::Memory(store)) => {
                store.replace_checkpoint_state(sessions);
                Ok(())
            }
            (PreparedStoreRestore::Jsonl, BackendStore::Jsonl(_)) => Ok(()),
            _ => Err(checkpoint_error(
                "prepared restore backend does not match the active backend",
            )),
        }
    }
}

// ---------------------------------------------------------------------------
// Memory capture / restore
// ---------------------------------------------------------------------------

async fn prepare_snapshots<S: SnapshotView + Sync>(
    backend: CapturedBackend,
    active: &BackendStore,
    snapshots: &[S],
    allow_progress: bool,
) -> CoreResult<PreparedStoreRestore> {
    match (backend, active) {
        (CapturedBackend::Memory, BackendStore::Memory(_)) => Ok(prepare_memory(snapshots)),
        (CapturedBackend::Jsonl, BackendStore::Jsonl(store)) => {
            prepare_jsonl(Arc::clone(store), snapshots, allow_progress).await?;
            Ok(PreparedStoreRestore::Jsonl)
        }
        _ => Err(checkpoint_error(
            "captured backend does not match the active backend",
        )),
    }
}

async fn capture_memory(
    store: Arc<MemorySessionStore>,
    scope: &Scope,
) -> CoreResult<Vec<u8>> {
    let controller = scope.service::<dyn SessionController>();
    let initial_active = match controller.as_deref() {
        Some(controller) => Some(read_active_sessions(controller).await?),
        None => None,
    };

    let mut session_ids = store
        .list_sessions()
        .into_iter()
        .map(|meta| meta.session_id)
        .collect::<Vec<_>>();
    session_ids.sort_by(|left, right| left.0.cmp(&right.0));
    for session_id in &session_ids {
        validate_session_id(session_id)?;
    }

    // Acquire every in-scope lease in ascending order and retain all handles (`STR-API-06`).
    let mut leases = Vec::with_capacity(session_ids.len());
    let mut acquisition_error = None;
    for session_id in &session_ids {
        match store.existing_lease(session_id).await {
            Ok(lease) => leases.push(lease),
            Err(error) => {
                acquisition_error = Some(error);
                break;
            }
        }
    }

    let operation = match acquisition_error {
        Some(error) => Err(error),
        None => {
            capture_memory_locked(
                &leases,
                controller.as_deref(),
                initial_active.as_deref(),
            )
            .await
        }
    };
    let cleanup = release_memory_leases(&mut leases).await;
    combine(operation, cleanup)
}

async fn capture_memory_locked(
    leases: &[MemorySessionLease],
    controller: Option<&dyn SessionController>,
    initial_active: Option<&[SessionMeta]>,
) -> CoreResult<Vec<u8>> {
    verify_active_unchanged(controller, initial_active).await?;

    let mut active_by_id = active_map(initial_active);
    let mut sessions = Vec::with_capacity(leases.len());
    for lease in leases {
        let state = lease.capture_state().await?;
        let session_id = state.meta.session_id.clone();
        if let Some(active) = active_by_id.remove(&session_id.0) {
            if active != state.meta {
                return Err(checkpoint_error(format!(
                    "active handle metadata does not match store metadata for session '{}'",
                    session_id.0
                )));
            }
        }
        let agents = state
            .agents
            .into_iter()
            .map(|agent| AgentHistoryV1 {
                agent_id: agent.agent_id,
                messages: agent.messages,
            })
            .collect();
        let recovery_records = state
            .recovery_records
            .into_iter()
            .map(|(agent_id, recovery)| SessionRecoveryRecord { agent_id, recovery })
            .collect();
        sessions.push(SessionSnapshotV3 {
            meta: state.meta,
            agents,
            turn_metrics: state.turn_metrics,
            child_conversations: state.child_conversations,
            recovery_records,
            files: Vec::new(),
        });
    }
    require_no_unmatched_active(&active_by_id)?;

    let payload = SessionStoreCheckpointV3 {
        backend: CapturedBackend::Memory,
        sessions,
    };
    validate_payload(payload.backend, &payload.sessions)?;
    serialize_payload(&payload)
}

fn prepare_memory<S: SnapshotView>(snapshots: &[S]) -> PreparedStoreRestore {
    let sessions = snapshots
        .iter()
        .map(|snapshot| MemorySessionState {
            meta: snapshot.meta().clone(),
            agents: snapshot
                .agents()
                .iter()
                .map(|agent| MemoryAgentState {
                    agent_id: agent.agent_id.clone(),
                    messages: agent.messages.clone(),
                })
                .collect(),
            turn_metrics: snapshot.turn_metrics().unwrap_or(&[]).to_vec(),
            child_conversations: snapshot.child_conversations().unwrap_or(&[]).to_vec(),
            recovery_records: snapshot
                .recovery_records()
                .unwrap_or(&[])
                .iter()
                .map(|record| (record.agent_id.clone(), record.recovery.clone()))
                .collect(),
        })
        .collect();
    PreparedStoreRestore::Memory(sessions)
}

// ---------------------------------------------------------------------------
// JSONL capture / restore preflight
// ---------------------------------------------------------------------------

async fn capture_jsonl(
    store: Arc<JsonlSessionStore>,
    scope: &Scope,
) -> CoreResult<Vec<u8>> {
    let controller = scope.service::<dyn SessionController>();
    let initial_active = match controller.as_deref() {
        Some(controller) => Some(read_active_sessions(controller).await?),
        None => None,
    };

    // The controller is the only liveness source. Without it the shared namespace is never
    // scanned and the structural snapshot is empty (`STR-API-06`).
    let mut session_ids = initial_active
        .as_ref()
        .map(|sessions| {
            sessions
                .iter()
                .map(|meta| meta.session_id.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    session_ids.sort_by(|left, right| left.0.cmp(&right.0));

    let mut leases = Vec::with_capacity(session_ids.len());
    let mut acquisition_error = None;
    for session_id in &session_ids {
        match store.existing_lease(session_id).await {
            Ok(lease) => leases.push(lease),
            Err(error) => {
                acquisition_error = Some(error);
                break;
            }
        }
    }

    let operation = match acquisition_error {
        Some(error) => Err(error),
        None => {
            capture_jsonl_locked(
                &leases,
                controller.as_deref(),
                initial_active.as_deref(),
            )
            .await
        }
    };
    let cleanup = release_jsonl_leases(&mut leases).await;
    combine(operation, cleanup)
}

async fn capture_jsonl_locked(
    leases: &[JsonlSessionLease],
    controller: Option<&dyn SessionController>,
    initial_active: Option<&[SessionMeta]>,
) -> CoreResult<Vec<u8>> {
    verify_active_unchanged(controller, initial_active).await?;

    let mut active_by_id = active_map(initial_active);
    let mut sessions = Vec::with_capacity(leases.len());
    for lease in leases {
        let captured = lease.capture_checkpoint().await?;
        let session_id = captured.meta.session_id.clone();
        if let Some(active) = active_by_id.remove(&session_id.0) {
            if active != captured.meta {
                return Err(checkpoint_error(format!(
                    "active handle metadata does not match store metadata for session '{}'",
                    session_id.0
                )));
            }
        }
        let agents = captured
            .agents
            .into_iter()
            .map(|agent| AgentHistoryV1 {
                agent_id: agent.agent_id,
                messages: agent.messages,
            })
            .collect();
        let turn_metrics = captured.turn_metrics;
        let child_conversations = captured.child_conversations;
        let recovery_records = captured
            .recovery_records
            .into_iter()
            .map(|(agent_id, recovery)| SessionRecoveryRecord { agent_id, recovery })
            .collect();
        let files = captured
            .files
            .into_iter()
            .map(|file| FileFingerprintV1 {
                relative_path: file.relative_path,
                byte_len: file.byte_len,
                sha256: file.sha256,
            })
            .collect();
        sessions.push(SessionSnapshotV3 {
            meta: captured.meta,
            agents,
            turn_metrics,
            child_conversations,
            recovery_records,
            files,
        });
    }
    require_no_unmatched_active(&active_by_id)?;

    let payload = SessionStoreCheckpointV3 {
        backend: CapturedBackend::Jsonl,
        sessions,
    };
    validate_payload(payload.backend, &payload.sessions)?;
    serialize_payload(&payload)
}

async fn prepare_jsonl<S: SnapshotView + Sync>(
    store: Arc<JsonlSessionStore>,
    snapshots: &[S],
    allow_progress: bool,
) -> CoreResult<()> {
    // Acquire every captured session lease in ascending order and retain all of them until
    // every captured session has been verified (`STR-API-06`).
    let mut leases = Vec::with_capacity(snapshots.len());
    let mut acquisition_error = None;
    for snapshot in snapshots {
        let session_id = &snapshot.meta().session_id;
        match store.existing_lease(session_id).await {
            Ok(lease) => leases.push(lease),
            Err(_) => {
                acquisition_error = Some(checkpoint_error(format!(
                    "captured session '{}' is unavailable during restore preflight",
                    session_id.0
                )));
                break;
            }
        }
    }

    let operation = match acquisition_error {
        Some(error) => Err(error),
        None => verify_jsonl_snapshots(&leases, snapshots, allow_progress).await,
    };
    let cleanup = release_jsonl_leases(&mut leases).await;
    combine(operation, cleanup)
}

async fn verify_jsonl_snapshots<S: SnapshotView + Sync>(
    leases: &[JsonlSessionLease],
    snapshots: &[S],
    allow_progress: bool,
) -> CoreResult<()> {
    debug_assert_eq!(leases.len(), snapshots.len());
    for (lease, snapshot) in leases.iter().zip(snapshots) {
        let current = lease.capture_checkpoint().await.map_err(|_| {
            checkpoint_error(format!(
                "captured session '{}' is missing, corrupt, or unreadable during restore preflight",
                snapshot.meta().session_id.0
            ))
        })?;
        if jsonl_snapshot_matches(&current, snapshot) {
            continue;
        }
        if !allow_progress {
            return Err(checkpoint_error(format!(
                "captured session '{}' changed since the checkpoint was taken",
                snapshot.meta().session_id.0
            )));
        }
        verify_jsonl_progress(&current, snapshot).map_err(|_| {
            checkpoint_error(format!(
                "captured session '{}' changed without verified recovery progress",
                snapshot.meta().session_id.0
            ))
        })?;
    }
    Ok(())
}

fn jsonl_snapshot_matches<S: SnapshotView>(
    current: &CapturedJsonlSession,
    expected: &S,
) -> bool {
    if &current.meta != expected.meta()
        || current.agents.len() != expected.agents().len()
        || current.child_conversations.as_slice()
            != expected.child_conversations().unwrap_or(&[])
        || current.files.len() != expected.files().len()
    {
        return false;
    }
    if let Some(turn_metrics) = expected.turn_metrics() {
        if current.turn_metrics.as_slice() != turn_metrics {
            return false;
        }
    } else if !current.turn_metrics.is_empty() {
        return false;
    }
    match expected.recovery_records() {
        Some(records) => {
            if current.recovery_records.len() != records.len()
                || !current.recovery_records.iter().zip(records).all(|((agent_id, record), expected)| {
                    agent_id == &expected.agent_id && record == &expected.recovery
                })
            {
                return false;
            }
        }
        None => {
            if !current.recovery_records.is_empty() {
                return false;
            }
        }
    }
    let agents_match = current.agents.iter().zip(expected.agents()).all(|(current, expected)| {
        current.agent_id == expected.agent_id && current.messages == expected.messages
    });
    let files_match = current.files.iter().zip(expected.files()).all(|(current, expected)| {
        current.relative_path == expected.relative_path
            && current.byte_len == expected.byte_len
            && current.sha256 == expected.sha256
    });
    agents_match && files_match
}

fn recovery_sidecar_agent_id(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("agents/")?;
    rest.strip_suffix(".recovery.json")
}

fn child_immutable_matches(left: &ChildConversation, right: &ChildConversation) -> bool {
    left.child_agent_id == right.child_agent_id
        && left.parent_agent_id == right.parent_agent_id
        && left.role == right.role
        && left.title == right.title
        && left.context_mode == right.context_mode
        && left.created_at == right.created_at
}

fn highest_artifact_snapshot<'a, I>(snapshots: I) -> CoreResult<AgentArtifactSnapshot>
where
    I: IntoIterator<Item = &'a AgentArtifactSnapshot>,
{
    let mut by_revision: BTreeMap<u64, &'a AgentArtifactSnapshot> = BTreeMap::new();
    for snapshot in snapshots {
        snapshot
            .validate()
            .map_err(|_| checkpoint_error("shared artifact snapshot is invalid"))?;
        match by_revision.get(&snapshot.revision) {
            Some(existing) if *existing != snapshot => {
                return Err(checkpoint_error(
                    "conflicting shared artifact snapshots at one revision",
                ))
            }
            _ => {
                by_revision.insert(snapshot.revision, snapshot);
            }
        }
    }
    let mut previous: Option<&AgentArtifactSnapshot> = None;
    for snapshot in by_revision.values() {
        let snapshot = *snapshot;
        if let Some(previous) = previous {
            snapshot
                .validate_progress_from(previous)
                .map_err(|_| checkpoint_error("shared artifact snapshot chain regressed"))?;
        }
        previous = Some(snapshot);
    }
    Ok(by_revision
        .values()
        .next_back()
        .map(|snapshot| (*snapshot).clone())
        .unwrap_or_default())
}

/// Independently verifies that the live JSONL session has only moved forward from the captured
/// v3 snapshot: unchanged metadata/incarnation, byte-identical captured file prefixes, complete
/// validated parsed extensions, monotonic non-rollback recovery records, and current recovery
/// evidence covering every changed agent, sidecar, journal, registry and shared artifact
/// snapshot. Any uncertainty, rollback, unexplained drift or missing evidence fails closed.
fn verify_jsonl_progress<S: SnapshotView>(
    current: &CapturedJsonlSession,
    expected: &S,
) -> CoreResult<()> {
    if &current.meta != expected.meta() {
        return Err(checkpoint_error("session metadata changed"));
    }
    let expected_records = expected
        .recovery_records()
        .ok_or_else(|| checkpoint_error("payload carries no recovery evidence"))?;

    if current.files.len() != current.file_bytes.len() {
        return Err(checkpoint_error("captured files and bytes disagree"));
    }
    let mut current_files: BTreeMap<&str, (&CapturedJsonlFile, &[u8])> = BTreeMap::new();
    let mut previous_path: Option<&str> = None;
    for (file, (path, bytes)) in current.files.iter().zip(&current.file_bytes) {
        if &file.relative_path != path || bytes.len() as u64 != file.byte_len {
            return Err(checkpoint_error("captured files and bytes disagree"));
        }
        if previous_path.is_some_and(|previous| previous >= path.as_str()) {
            return Err(checkpoint_error("captured files are not sorted"));
        }
        previous_path = Some(path.as_str());
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        if digest != file.sha256 {
            return Err(checkpoint_error(
                "captured bytes disagree with their fingerprint",
            ));
        }
        current_files.insert(path.as_str(), (file, bytes.as_slice()));
    }

    let expected_records_map: BTreeMap<&str, &AgentRecovery> = expected_records
        .iter()
        .map(|record| (record.agent_id.0.as_str(), &record.recovery))
        .collect();
    let current_records_map: BTreeMap<&str, &AgentRecovery> = current
        .recovery_records
        .iter()
        .map(|(agent_id, record)| (agent_id.0.as_str(), record))
        .collect();

    let mut files_changed = false;
    for captured_file in expected.files() {
        let Some(&(current_file, bytes)) =
            current_files.get(captured_file.relative_path.as_str())
        else {
            return Err(checkpoint_error(format!(
                "captured file '{}' is missing",
                captured_file.relative_path
            )));
        };
        if captured_file.relative_path == "meta.json" {
            if current_file.byte_len != captured_file.byte_len
                || current_file.sha256 != captured_file.sha256
            {
                return Err(checkpoint_error("session metadata bytes changed"));
            }
            continue;
        }
        if let Some(agent_name) = recovery_sidecar_agent_id(&captured_file.relative_path) {
            if current_file.byte_len != captured_file.byte_len
                || current_file.sha256 != captured_file.sha256
            {
                let captured_record = expected_records_map
                    .get(agent_name)
                    .copied()
                    .ok_or_else(|| checkpoint_error("captured recovery sidecar has no record"))?;
                let current_record = current_records_map
                    .get(agent_name)
                    .copied()
                    .ok_or_else(|| checkpoint_error("current recovery sidecar has no record"))?;
                if current_record == captured_record
                    || !recovery_is_monotonic_progress(captured_record, current_record)
                {
                    return Err(checkpoint_error(
                        "recovery sidecar changed without verified progress",
                    ));
                }
                files_changed = true;
            }
            continue;
        }
        let len = usize::try_from(captured_file.byte_len)
            .map_err(|_| checkpoint_error("captured file length is out of range"))?;
        if bytes.len() < len {
            return Err(checkpoint_error(format!(
                "captured file '{}' was truncated or rolled back",
                captured_file.relative_path
            )));
        }
        let digest: [u8; 32] = Sha256::digest(&bytes[..len]).into();
        if digest != captured_file.sha256 {
            return Err(checkpoint_error(format!(
                "captured file '{}' prefix bytes changed",
                captured_file.relative_path
            )));
        }
        if current_file.byte_len != captured_file.byte_len {
            files_changed = true;
        }
    }
    let captured_paths: BTreeSet<&str> = expected
        .files()
        .iter()
        .map(|file| file.relative_path.as_str())
        .collect();
    if current_files
        .keys()
        .any(|path| !captured_paths.contains(*path))
    {
        files_changed = true;
    }

    let mut previous_agent: Option<&str> = None;
    for agent in &current.agents {
        if previous_agent.is_some_and(|previous| previous >= agent.agent_id.0.as_str()) {
            return Err(checkpoint_error("current agent histories are not sorted"));
        }
        previous_agent = Some(agent.agent_id.0.as_str());
    }
    let expected_agents: BTreeMap<&str, &AgentHistoryV1> = expected
        .agents()
        .iter()
        .map(|agent| (agent.agent_id.0.as_str(), agent))
        .collect();
    let current_agents: BTreeMap<&str, &CapturedJsonlAgent> = current
        .agents
        .iter()
        .map(|agent| (agent.agent_id.0.as_str(), agent))
        .collect();
    let mut changed_agents = BTreeSet::new();
    for expected_agent in expected.agents() {
        let current_agent = current_agents
            .get(expected_agent.agent_id.0.as_str())
            .copied()
            .ok_or_else(|| checkpoint_error("captured agent history is missing"))?;
        if current_agent.messages.len() < expected_agent.messages.len()
            || current_agent.messages[..expected_agent.messages.len()]
                != expected_agent.messages[..]
        {
            return Err(checkpoint_error(
                "captured agent history prefix changed or rolled back",
            ));
        }
        if current_agent.messages.len() != expected_agent.messages.len() {
            changed_agents.insert(expected_agent.agent_id.0.clone());
        }
    }
    for agent_id in current_agents.keys() {
        if !expected_agents.contains_key(*agent_id) {
            changed_agents.insert((*agent_id).to_string());
        }
    }

    let expected_metrics = expected.turn_metrics().unwrap_or(&[]);
    if current.turn_metrics.len() < expected_metrics.len()
        || current.turn_metrics[..expected_metrics.len()] != *expected_metrics
    {
        return Err(checkpoint_error(
            "captured turn journal rolled back or drifted",
        ));
    }
    let journal_changed = current.turn_metrics.len() > expected_metrics.len();

    let mut previous_child: Option<&str> = None;
    for conversation in &current.child_conversations {
        if previous_child.is_some_and(|previous| {
            previous >= conversation.child_agent_id.0.as_str()
        }) {
            return Err(checkpoint_error("current child registrations are not sorted"));
        }
        previous_child = Some(conversation.child_agent_id.0.as_str());
    }
    let expected_children = expected.child_conversations().unwrap_or(&[]);
    let current_children: BTreeMap<&str, &ChildConversation> = current
        .child_conversations
        .iter()
        .map(|conversation| (conversation.child_agent_id.0.as_str(), conversation))
        .collect();
    let mut children_changed = current.child_conversations.len() != expected_children.len();
    let mut changed_children: BTreeSet<String> = BTreeSet::new();
    for expected_child in expected_children {
        let current_child = current_children
            .get(expected_child.child_agent_id.0.as_str())
            .copied()
            .ok_or_else(|| checkpoint_error("captured child registration is missing"))?;
        if !child_immutable_matches(expected_child, current_child) {
            return Err(checkpoint_error(
                "captured child registration identity changed",
            ));
        }
        match (expected_child.resumed_at, current_child.resumed_at) {
            (Some(previous), Some(current)) if current >= previous => {}
            (Some(_), _) => {
                return Err(checkpoint_error(
                    "captured child registration resume rolled back",
                ))
            }
            (None, _) => {}
        }
        if current_child != expected_child {
            children_changed = true;
            changed_children.insert(current_child.child_agent_id.0.clone());
        }
    }
    let expected_child_ids: BTreeSet<&str> = expected_children
        .iter()
        .map(|child| child.child_agent_id.0.as_str())
        .collect();
    for child_id in current_children.keys() {
        if !expected_child_ids.contains(*child_id) {
            changed_children.insert((*child_id).to_string());
        }
    }

    let mut previous_record: Option<&str> = None;
    for (agent_id, _) in &current.recovery_records {
        if previous_record.is_some_and(|previous| previous >= agent_id.0.as_str()) {
            return Err(checkpoint_error("current recovery records are not sorted"));
        }
        previous_record = Some(agent_id.0.as_str());
    }
    for (agent_id, record) in &current.recovery_records {
        validate_recovery_record(&current.meta.session_id, agent_id, record)
            .map_err(|_| checkpoint_error("current agent recovery record is invalid"))?;
        let messages: &[DialogMessage] = current_agents
            .get(agent_id.0.as_str())
            .map(|agent| agent.messages.as_slice())
            .unwrap_or(&[]);
        if !recovery_binds_history(record, messages) {
            return Err(checkpoint_error(
                "current agent recovery record does not bind current history",
            ));
        }
        if record.phase.is_in_flight() {
            return Err(checkpoint_error(
                "current agent recovery phase is unsettled",
            ));
        }
        if rcode_protocol::validate_tool_history(messages).is_err() {
            return Err(checkpoint_error(
                "current agent history has unresolved tool calls",
            ));
        }
    }
    let mut records_progressed = false;
    for captured_record in expected_records {
        let Some(current_record) = current_records_map
            .get(captured_record.agent_id.0.as_str())
            .copied()
        else {
            return Err(checkpoint_error(
                "captured agent recovery record disappeared",
            ));
        };
        if !recovery_is_monotonic_progress(&captured_record.recovery, current_record) {
            return Err(checkpoint_error(
                "agent recovery record regressed or conflicts",
            ));
        }
        if current_record != &captured_record.recovery {
            records_progressed = true;
        }
    }
    for (agent_id, _) in &current.recovery_records {
        if !expected_records_map.contains_key(agent_id.0.as_str()) {
            records_progressed = true;
        }
    }
    for path in current_files.keys() {
        if let Some(agent_name) = recovery_sidecar_agent_id(*path) {
            if !current_records_map.contains_key(agent_name) {
                return Err(checkpoint_error(
                    "recovery sidecar has no validated record",
                ));
            }
        }
    }
    for (agent_id, _) in &current.recovery_records {
        let sidecar = format!("agents/{}.recovery.json", agent_id.0);
        if !current_files.contains_key(sidecar.as_str()) {
            return Err(checkpoint_error(
                "recovery record has no persisted sidecar",
            ));
        }
    }

    let captured_artifact = highest_artifact_snapshot(
        expected_records
            .iter()
            .map(|record| &record.recovery.shared_artifacts),
    )?;
    let current_artifact = highest_artifact_snapshot(
        current
            .recovery_records
            .iter()
            .map(|(_, record)| &record.shared_artifacts),
    )?;
    current_artifact
        .validate_progress_from(&captured_artifact)
        .map_err(|_| checkpoint_error("shared artifact snapshot regressed or conflicts"))?;
    let artifacts_changed = current_artifact != captured_artifact;
    for (agent_id, record) in &current.recovery_records {
        match expected_records_map.get(agent_id.0.as_str()) {
            Some(previous) => {
                record
                    .shared_artifacts
                    .validate_progress_from(&previous.shared_artifacts)
                    .map_err(|_| {
                        checkpoint_error("agent artifact snapshot regressed or conflicts")
                    })?;
            }
            None => {
                record
                    .shared_artifacts
                    .validate_progress_from(&captured_artifact)
                    .map_err(|_| {
                        checkpoint_error("new agent artifact snapshot is stale")
                    })?;
            }
        }
    }

    for record in &current.turn_metrics[expected_metrics.len()..] {
        require_independent_recovery_evidence(
            record.agent_id.0.as_str(),
            &expected_records_map,
            &current_records_map,
            "journal entry",
        )?;
    }
    for child_agent_id in &changed_children {
        require_independent_recovery_evidence(
            child_agent_id,
            &expected_records_map,
            &current_records_map,
            "child registration",
        )?;
        let conversation = current_children
            .get(child_agent_id.as_str())
            .copied()
            .ok_or_else(|| checkpoint_error("current child registration is missing"))?;
        let recovery = current_records_map
            .get(child_agent_id.as_str())
            .copied()
            .ok_or_else(|| checkpoint_error("child registration lacks recovery evidence"))?;
        if recovery.launch_kind == AgentLaunchKind::Root
            || recovery.parent_agent_id.as_ref() != Some(&conversation.parent_agent_id)
            || recovery.context_mode != conversation.context_mode
            || recovery.role != conversation.role
        {
            return Err(checkpoint_error(
                "child registration recovery identity mismatch",
            ));
        }
    }
    for agent_id in &changed_agents {
        require_independent_recovery_evidence(
            agent_id.as_str(),
            &expected_records_map,
            &current_records_map,
            "agent history",
        )?;
    }

    let changed = files_changed
        || !changed_agents.is_empty()
        || journal_changed
        || children_changed
        || records_progressed
        || artifacts_changed
        || current.files.len() != expected.files().len()
        || current.agents.len() != expected.agents().len()
        || current.child_conversations.len() != expected_children.len()
        || current.recovery_records.len() != expected_records.len();
    if !changed {
        return Ok(());
    }
    if !records_progressed {
        return Err(checkpoint_error(
            "session progress lacks current recovery evidence",
        ));
    }
    Ok(())
}

/// Requires a current recovery record for the owning agent of one changed journal or
/// registration entry, and requires that record to be new or advanced from the captured payload.
fn require_independent_recovery_evidence(
    agent_id: &str,
    expected_records: &BTreeMap<&str, &AgentRecovery>,
    current_records: &BTreeMap<&str, &AgentRecovery>,
    change: &str,
) -> CoreResult<()> {
    let Some(current) = current_records.get(agent_id).copied() else {
        return Err(checkpoint_error(format!(
            "{change} lacks current recovery evidence"
        )));
    };
    if let Some(expected) = expected_records.get(agent_id).copied() {
        if expected == current {
            return Err(checkpoint_error(format!(
                "{change} recovery evidence did not progress"
            )));
        }
    }
    Ok(())
}

async fn release_jsonl_leases(leases: &mut Vec<JsonlSessionLease>) -> CoreResult<()> {
    let mut first_error = None;
    while let Some(lease) = leases.pop() {
        if let Err(error) = lease.release().await {
            first_error.get_or_insert(error);
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

async fn read_active_sessions(
    controller: &dyn SessionController,
) -> CoreResult<Vec<SessionMeta>> {
    let active = controller.list_active_sessions().await?;
    normalize_active_sessions(active)
}

/// Sorts ascending and rejects conflicting duplicate `SessionId` entries.
fn normalize_active_sessions(mut sessions: Vec<SessionMeta>) -> CoreResult<Vec<SessionMeta>> {
    for meta in &sessions {
        validate_session_id(&meta.session_id)?;
    }
    sessions.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
    let mut unique: Vec<SessionMeta> = Vec::with_capacity(sessions.len());
    for meta in sessions {
        if let Some(previous) = unique.last() {
            if previous.session_id == meta.session_id {
                if previous != &meta {
                    return Err(checkpoint_error(format!(
                        "controller returned conflicting metadata for session '{}'",
                        meta.session_id.0
                    )));
                }
                continue;
            }
        }
        unique.push(meta);
    }
    Ok(unique)
}

async fn verify_active_unchanged(
    controller: Option<&dyn SessionController>,
    initial: Option<&[SessionMeta]>,
) -> CoreResult<()> {
    if let (Some(controller), Some(initial)) = (controller, initial) {
        let current = read_active_sessions(controller).await?;
        if current.as_slice() != initial {
            return Err(checkpoint_error(
                "active session set changed during checkpoint capture",
            ));
        }
    }
    Ok(())
}

fn active_map(active: Option<&[SessionMeta]>) -> BTreeMap<String, SessionMeta> {
    active
        .unwrap_or_default()
        .iter()
        .map(|meta| (meta.session_id.0.clone(), meta.clone()))
        .collect()
}

fn require_no_unmatched_active(
    active_by_id: &BTreeMap<String, SessionMeta>,
) -> CoreResult<()> {
    if let Some(session_id) = active_by_id.keys().next() {
        return Err(checkpoint_error(format!(
            "active session '{}' has no authoritative store record",
            session_id
        )));
    }
    Ok(())
}

async fn release_memory_leases(leases: &mut Vec<MemorySessionLease>) -> CoreResult<()> {
    let mut first_error = None;
    while let Some(lease) = leases.pop() {
        if let Err(error) = lease.release().await {
            first_error.get_or_insert(error);
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn combine<T>(operation: CoreResult<T>, cleanup: CoreResult<()>) -> CoreResult<T> {
    match (operation, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), _) => Err(error),
    }
}

fn serialize_payload(payload: &SessionStoreCheckpointV3) -> CoreResult<Vec<u8>> {
    serde_json::to_vec(payload)
        .map_err(|_| checkpoint_error("payload could not be encoded"))
}

// ---------------------------------------------------------------------------
// Payload validation
// ---------------------------------------------------------------------------

fn validate_payload<S: SnapshotView>(
    backend: CapturedBackend,
    snapshots: &[S],
) -> CoreResult<()> {
    let mut record_ids = BTreeSet::new();
    let mut previous_session: Option<&str> = None;
    for snapshot in snapshots {
        let session_id = &snapshot.meta().session_id;
        validate_session_id(session_id)?;
        if previous_session.is_some_and(|previous| previous >= session_id.0.as_str()) {
            return Err(checkpoint_error(
                "payload sessions must be sorted by unique SessionId",
            ));
        }
        previous_session = Some(session_id.0.as_str());
        validate_agents(snapshot)?;
        validate_child_conversations(snapshot)?;
        validate_recovery_records(snapshot)?;

        if !model_metadata_is_valid(snapshot.meta()) {
            return Err(checkpoint_error("session model metadata is invalid"));
        }
        if let Some(turn_metrics) = snapshot.turn_metrics() {
            validate_turn_metrics(turn_metrics, &mut record_ids)?;
        }
        match backend {
            CapturedBackend::Memory => {
                if !snapshot.files().is_empty() {
                    return Err(checkpoint_error(
                        "Memory payload sessions must not contain file fingerprints",
                    ));
                }
            }
            CapturedBackend::Jsonl => validate_jsonl_files(snapshot)?,
        }
    }
    Ok(())
}

fn validate_turn_metrics(
    records: &[TurnMetricsRecord],
    record_ids: &mut BTreeSet<String>,
) -> CoreResult<()> {
    for record in records {
        validate_agent_id(&record.agent_id)?;
        if record.validate_intervals().is_err() {
            return Err(checkpoint_error(
                "payload turn metrics intervals must be ordered and bound to their record",
            ));
        }
        if !record_ids.insert(record.record_id.clone()) {
            return Err(checkpoint_error(
                "payload turn metrics must have unique execution record IDs",
            ));
        }
    }
    Ok(())
}

fn validate_child_conversations<S: SnapshotView>(snapshot: &S) -> CoreResult<()> {
    let Some(conversations) = snapshot.child_conversations() else {
        return Ok(());
    };
    let mut previous: Option<&str> = None;
    for conversation in conversations {
        validate_agent_id(&conversation.child_agent_id)?;
        validate_agent_id(&conversation.parent_agent_id)?;
        if previous.is_some_and(|previous| previous >= conversation.child_agent_id.0.as_str()) {
            return Err(checkpoint_error(
                "payload child conversations must be sorted by unique child AgentId",
            ));
        }
        previous = Some(conversation.child_agent_id.0.as_str());
    }
    Ok(())
}

fn validate_recovery_records<S: SnapshotView>(snapshot: &S) -> CoreResult<()> {
    let Some(records) = snapshot.recovery_records() else {
        return Ok(());
    };
    let session_id = &snapshot.meta().session_id;
    let mut previous: Option<&str> = None;
    for record in records {
        validate_agent_id(&record.agent_id)?;
        if previous.is_some_and(|previous| previous >= record.agent_id.0.as_str()) {
            return Err(checkpoint_error(
                "payload recovery records must be sorted by unique AgentId",
            ));
        }
        previous = Some(record.agent_id.0.as_str());
        validate_recovery_record(session_id, &record.agent_id, &record.recovery)
            .map_err(|_| checkpoint_error("payload recovery record is invalid"))?;
    }
    highest_artifact_snapshot(
        records
            .iter()
            .map(|record| &record.recovery.shared_artifacts),
    )?;
    Ok(())
}

/// Validates the JSONL fingerprint set: safe managed paths, ascending unique relative paths,
/// and exact correspondence with metadata, histories, journals, child registrations, and (in
/// v3) recovery sidecars.
fn validate_jsonl_files<S: SnapshotView>(snapshot: &S) -> CoreResult<()> {
    let mut expected = BTreeSet::new();
    expected.insert("meta.json".to_string());
    for agent in snapshot.agents() {
        expected.insert(format!("agents/{}.jsonl", agent.agent_id.0));
    }
    let supports_journal = snapshot.turn_metrics().is_some();
    let has_journal_fingerprint =
        snapshot.files().iter().any(|file| file.relative_path == "turns.jsonl");
    if snapshot.turn_metrics().is_some_and(|records| !records.is_empty())
        && !has_journal_fingerprint
    {
        return Err(checkpoint_error(
            "JSONL payload is missing the turn journal fingerprint",
        ));
    }
    let supports_children = snapshot.child_conversations().is_some();
    let has_child_fingerprint =
        snapshot.files().iter().any(|file| file.relative_path == "children.jsonl");
    if snapshot
        .child_conversations()
        .is_some_and(|conversations| !conversations.is_empty())
        && !has_child_fingerprint
    {
        return Err(checkpoint_error(
            "JSONL payload is missing the child registry fingerprint",
        ));
    }
    let supports_recovery = snapshot.recovery_records().is_some();
    if let Some(records) = snapshot.recovery_records() {
        for record in records {
            expected.insert(format!("agents/{}.recovery.json", record.agent_id.0));
        }
    }

    let mut previous: Option<&str> = None;
    for file in snapshot.files() {
        if previous.is_some_and(|previous| previous >= file.relative_path.as_str()) {
            return Err(checkpoint_error(
                "JSONL payload fingerprints must be sorted by unique relative path",
            ));
        }
        previous = Some(file.relative_path.as_str());
        validate_managed_relative_path(&file.relative_path, supports_recovery)?;
        if file.relative_path == "turns.jsonl" && supports_journal {
            continue;
        }
        if file.relative_path == "children.jsonl" && supports_children {
            continue;
        }
        if !expected.remove(&file.relative_path) {
            return Err(checkpoint_error(
                "JSONL payload contains a fingerprint without a captured file",
            ));
        }
    }
    if !expected.is_empty() {
        return Err(checkpoint_error(
            "JSONL payload is missing a captured file fingerprint",
        ));
    }
    Ok(())
}

/// Accepts only managed paths: metadata, journals, child registry, agent histories, or v3
/// recovery sidecars; never absolute or traversal paths.
fn validate_managed_relative_path(path: &str, allow_recovery: bool) -> CoreResult<()> {
    if matches!(path, "meta.json" | "turns.jsonl" | "children.jsonl") {
        return Ok(());
    }
    let Some(agent_path) = path.strip_prefix("agents/") else {
        return Err(checkpoint_error(
            "JSONL payload contains an unmanaged relative path",
        ));
    };
    let agent_name = if let Some(name) = agent_path.strip_suffix(".jsonl") {
        name
    } else if allow_recovery {
        match agent_path.strip_suffix(".recovery.json") {
            Some(name) => name,
            None => {
                return Err(checkpoint_error(
                    "JSONL payload contains an unmanaged relative path",
                ))
            }
        }
    } else {
        return Err(checkpoint_error(
            "JSONL payload contains an unmanaged relative path",
        ));
    };
    if agent_name.is_empty() || agent_name.contains('/') || agent_name.contains('\\') {
        return Err(checkpoint_error(
            "JSONL payload contains an unsafe agent fingerprint path",
        ));
    }
    validate_agent_id(&AgentId::new(agent_name))
}

fn validate_agents<S: SnapshotView>(snapshot: &S) -> CoreResult<()> {
    let mut previous_agent: Option<&str> = None;
    for agent in snapshot.agents() {
        validate_agent_id(&agent.agent_id)?;
        if previous_agent.is_some_and(|previous| previous >= agent.agent_id.0.as_str()) {
            return Err(checkpoint_error(
                "payload agents must be sorted by unique AgentId",
            ));
        }
        previous_agent = Some(agent.agent_id.0.as_str());
    }
    Ok(())
}

fn validate_session_id(session_id: &SessionId) -> CoreResult<()> {
    id::validate_session_id(session_id).map_err(|_| {
        checkpoint_error(format!("session id '{}' is not path-safe", session_id.0))
    })
}

fn validate_agent_id(agent_id: &AgentId) -> CoreResult<()> {
    id::validate_agent_id(agent_id).map_err(|_| {
        checkpoint_error(format!("agent id '{}' is not path-safe", agent_id.0))
    })
}

fn checkpoint_error(message: impl Into<String>) -> CoreError {
    CoreError::Checkpoint(format!(
        "session_store checkpoint: {}",
        message.into()
    ))
}
