//! Stateful checkpoint participation for session metadata, message histories, turn journals,
//! and immutable child registrations.
//!
//! `Memory` capture owns the complete process-local store: every session, including stored-only
//! sessions, with full `SessionMeta`, every agent's ordered `DialogMessage` history, its ordered
//! terminal journal, and child registrations. JSONL capture owns only the process-local
//! live-opened set, reading exact `meta.json`/`agents/*.jsonl` plus optional `turns.jsonl` and
//! `children.jsonl` bytes under each selected lease and recording SHA-256 fingerprints. Both
//! paths acquire leases in ascending `SessionId` order, retain all handles through the
//! active-handle metadata cross-check, and release each exactly once. Restore accepts legacy v1
//! and current v2 payloads; Memory installs complete state, while JSONL performs a read-only
//! leased preflight and never rewrites newer durable data.
//!
//! Spec: STR-API-06, STR-INV-01, STR-ACC-12..15, STR-DEC-07

use crate::jsonl::{CapturedJsonlSession, JsonlSessionLease, JsonlSessionStore};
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
use crate::common::model_metadata_is_valid;
use rcode_core::{CheckpointParticipant, CoreError, CoreResult, PreparedRestore, Scope};
use rcode_protocol::{
    AgentId, ChildConversation, DialogMessage, SessionController, SessionId, SessionLease,
    SessionMeta, TurnMetricsRecord,
};
use serde::{Deserialize, Serialize};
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

/// Current v2 participant payload; private to this crate and never a protocol type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionStoreCheckpointV2 {
    backend: CapturedBackend,
    /// Sorted ascending by `SessionMeta.session_id` and unique.
    sessions: Vec<SessionSnapshotV2>,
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

    /// Explicitly accepts legacy v1 payloads and current v2 payloads without mutating live state.
    ///
    /// JSONL additionally acquires every captured session lease in ascending order, verifies
    /// the exact managed files/metadata/history/journal against the payload, and releases every
    /// held lease before returning (`STR-API-06`).
    async fn prepare_restore(
        &self,
        _scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        if !matches!(schema_version, 1 | 2) {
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
                match (&payload.backend, &*backend) {
                    (CapturedBackend::Memory, BackendStore::Memory(_)) => {
                        prepare_memory(&payload.sessions)
                    }
                    (CapturedBackend::Jsonl, BackendStore::Jsonl(store)) => {
                        prepare_jsonl(Arc::clone(store), &payload.sessions).await?;
                        PreparedStoreRestore::Jsonl
                    }
                    _ => {
                        return Err(checkpoint_error(
                            "captured backend does not match the active backend",
                        ))
                    }
                }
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
                match (&payload.backend, &*backend) {
                    (CapturedBackend::Memory, BackendStore::Memory(_)) => {
                        prepare_memory(&payload.sessions)
                    }
                    (CapturedBackend::Jsonl, BackendStore::Jsonl(store)) => {
                        prepare_jsonl(Arc::clone(store), &payload.sessions).await?;
                        PreparedStoreRestore::Jsonl
                    }
                    _ => {
                        return Err(checkpoint_error(
                            "captured backend does not match the active backend",
                        ))
                    }
                }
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
        sessions.push(SessionSnapshotV2 {
            meta: state.meta,
            agents,
            turn_metrics: state.turn_metrics,
            child_conversations: state.child_conversations,
            files: Vec::new(),
        });
    }
    require_no_unmatched_active(&active_by_id)?;

    let payload = SessionStoreCheckpointV2 {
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
        let files = captured
            .files
            .into_iter()
            .map(|file| FileFingerprintV1 {
                relative_path: file.relative_path,
                byte_len: file.byte_len,
                sha256: file.sha256,
            })
            .collect();
        sessions.push(SessionSnapshotV2 {
            meta: captured.meta,
            agents,
            turn_metrics,
            child_conversations,
            files,
        });
    }
    require_no_unmatched_active(&active_by_id)?;

    let payload = SessionStoreCheckpointV2 {
        backend: CapturedBackend::Jsonl,
        sessions,
    };
    validate_payload(payload.backend, &payload.sessions)?;
    serialize_payload(&payload)
}

async fn prepare_jsonl<S: SnapshotView + Sync>(
    store: Arc<JsonlSessionStore>,
    snapshots: &[S],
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
        None => verify_jsonl_snapshots(&leases, snapshots).await,
    };
    let cleanup = release_jsonl_leases(&mut leases).await;
    combine(operation, cleanup)
}

async fn verify_jsonl_snapshots<S: SnapshotView + Sync>(
    leases: &[JsonlSessionLease],
    snapshots: &[S],
) -> CoreResult<()> {
    debug_assert_eq!(leases.len(), snapshots.len());
    for (lease, snapshot) in leases.iter().zip(snapshots) {
        let current = lease.capture_checkpoint().await.map_err(|_| {
            checkpoint_error(format!(
                "captured session '{}' is missing, corrupt, or unreadable during restore preflight",
                snapshot.meta().session_id.0
            ))
        })?;
        if !jsonl_snapshot_matches(&current, snapshot) {
            return Err(checkpoint_error(format!(
                "captured session '{}' changed since the checkpoint was taken",
                snapshot.meta().session_id.0
            )));
        }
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

fn serialize_payload(payload: &SessionStoreCheckpointV2) -> CoreResult<Vec<u8>> {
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

/// Validates the JSONL fingerprint set: safe managed paths, ascending unique relative paths,
/// and exact correspondence with metadata, histories, journals, and child registrations.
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

    let mut previous: Option<&str> = None;
    for file in snapshot.files() {
        if previous.is_some_and(|previous| previous >= file.relative_path.as_str()) {
            return Err(checkpoint_error(
                "JSONL payload fingerprints must be sorted by unique relative path",
            ));
        }
        previous = Some(file.relative_path.as_str());
        validate_managed_relative_path(&file.relative_path)?;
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

/// Accepts only managed paths: metadata, journals, child registry, or agent histories; never
/// absolute or traversal paths.
fn validate_managed_relative_path(path: &str) -> CoreResult<()> {
    if matches!(path, "meta.json" | "turns.jsonl" | "children.jsonl") {
        return Ok(());
    }
    let Some(agent_path) = path.strip_prefix("agents/") else {
        return Err(checkpoint_error(
            "JSONL payload contains an unmanaged relative path",
        ));
    };
    let Some(agent_name) = agent_path.strip_suffix(".jsonl") else {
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
