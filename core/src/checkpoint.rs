//! Domain-free checkpoint contract and the zero-I/O in-memory test backend.
//!
//! Spec: CORE-API-09, CORE-API-10, CORE-INV-09

use crate::error::{CoreError, CoreResult};
use crate::scope::Scope;
use crate::util::lock_or_recover;
use async_trait::async_trait;
use std::any::Any;
use std::fmt;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

/// Format version of [`CheckpointData`] exchanged with every backend.
pub const CHECKPOINT_FORMAT_VERSION: u32 = 1;

/// Reserved participant ID for the composition root; rejected as an `Extension::name()`.
pub const ROOT_PARTICIPANT_ID: &str = "__root__";

/// Opaque, already-redacted snapshot owned by one participant.
#[derive(Clone, PartialEq, Eq)]
pub struct ParticipantSnapshot {
    pub participant_id: String,
    pub schema_version: u32,
    pub payload: Vec<u8>,
}

impl fmt::Debug for ParticipantSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParticipantSnapshot")
            .field("participant_id", &self.participant_id)
            .field("schema_version", &self.schema_version)
            .field("payload.len()", &self.payload.len())
            .finish()
    }
}

/// One complete generation passed between core and a backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointData {
    pub format_version: u32,
    /// `0` while staging, `>= 1` when loaded from a committed generation.
    pub generation: u64,
    /// Sorted by `participant_id` and unique.
    pub participants: Vec<ParticipantSnapshot>,
}

/// Opaque type-erased restore state produced by `prepare_restore`, consumed by `apply_restore`.
pub type PreparedRestore = Box<dyn Any + Send>;

#[async_trait]
pub trait CheckpointParticipant: Send + Sync {
    fn schema_version(&self) -> u32;
    async fn capture(&self, scope: &Scope) -> CoreResult<Vec<u8>>;
    async fn prepare_restore(
        &self,
        scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore>;
    async fn apply_restore(&self, scope: &Scope, prepared: PreparedRestore) -> CoreResult<()>;
}

/// Declared once per extension and once for the root; fixed for the engine lifetime.
#[derive(Clone)]
pub enum CheckpointParticipation {
    Stateless,
    Participant(Arc<dyn CheckpointParticipant>),
}

/// Graceful-preparation fence phases, driven by `Engine` in this order: `StopIngress` seals
/// external ingress, `DrainProducers` drains admitted producers while trusted internal admission
/// stays open, and `DrainObservers` starts the final internal admission seal/queue fence and
/// drains remaining consumers/observers before capture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuiescePhase {
    StopIngress,
    DrainProducers,
    DrainObservers,
}

/// A complete, unpublished generation returned by [`CheckpointBackend::stage`].
#[async_trait]
pub trait CheckpointStaging: Send + Sync {
    /// One final deadline check, then the single atomic publication step.
    async fn commit(self: Box<Self>) -> CoreResult<u64>;
    async fn abort(self: Box<Self>) -> CoreResult<()>;
}

/// Durable generation storage owned by an explicitly registered composition service.
#[async_trait]
pub trait CheckpointBackend: Send + Sync {
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>>;
    async fn stage(
        &self,
        data: CheckpointData,
        expected_participants: &[String],
        deadline: Option<Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>>;
}

/// Path-safe participant IDs are `[A-Za-z0-9._-]+`, never `.` or `..`.
pub(crate) fn participant_id_is_valid(id: &str) -> bool {
    !id.is_empty()
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Validates format, generation domain, path-safe IDs, and sorted/unique layout.
pub(crate) fn validate_checkpoint_data(data: &CheckpointData, staging: bool) -> CoreResult<()> {
    if data.format_version != CHECKPOINT_FORMAT_VERSION {
        return Err(CoreError::Checkpoint(format!(
            "unsupported checkpoint format version: {}",
            data.format_version
        )));
    }
    if staging && data.generation != 0 {
        return Err(CoreError::Checkpoint("staged checkpoint generation must be zero".into()));
    }
    if !staging && data.generation == 0 {
        return Err(CoreError::Checkpoint(
            "loaded checkpoint generation must be at least one".into(),
        ));
    }
    for participant in &data.participants {
        if !participant_id_is_valid(&participant.participant_id) {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant ID is not path-safe: {}",
                participant.participant_id
            )));
        }
    }
    for pair in data.participants.windows(2) {
        if pair[0].participant_id >= pair[1].participant_id {
            return Err(CoreError::Checkpoint(
                "checkpoint participants must be sorted by unique ID".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn participant_set_matches(
    snapshots: &[ParticipantSnapshot],
    expected: &[String],
) -> bool {
    snapshots.len() == expected.len()
        && snapshots.iter().zip(expected).all(|(snapshot, id)| &snapshot.participant_id == id)
}

fn deadline_elapsed(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

fn deadline_error() -> CoreError {
    CoreError::Checkpoint("checkpoint preparation deadline elapsed".into())
}

#[derive(Default)]
struct InMemoryState {
    latest: Option<CheckpointData>,
    staging: bool,
}

/// Pure-RAM, zero-I/O backend for isolated tests; never auto-installed.
pub struct InMemoryCheckpointBackend {
    state: Arc<Mutex<InMemoryState>>,
}

impl InMemoryCheckpointBackend {
    pub fn new() -> Self {
        Self { state: Arc::new(Mutex::new(InMemoryState::default())) }
    }

    /// Latest committed generation, if any (test inspection only).
    pub fn latest_generation(&self) -> Option<u64> {
        lock_or_recover(&self.state).latest.as_ref().map(|data| data.generation)
    }
}

impl Default for InMemoryCheckpointBackend {
    fn default() -> Self {
        Self::new()
    }
}

struct InMemoryStaging {
    state: Arc<Mutex<InMemoryState>>,
    data: Option<CheckpointData>,
    deadline: Option<Instant>,
    held: bool,
}

impl InMemoryStaging {
    fn release(&mut self) {
        if self.held {
            lock_or_recover(&self.state).staging = false;
            self.held = false;
        }
    }
}

impl Drop for InMemoryStaging {
    fn drop(&mut self) {
        self.release();
    }
}

#[async_trait]
impl CheckpointStaging for InMemoryStaging {
    async fn commit(mut self: Box<Self>) -> CoreResult<u64> {
        if deadline_elapsed(self.deadline) {
            self.release();
            return Err(deadline_error());
        }
        let data = self
            .data
            .take()
            .expect("a staging handle is consumed by commit or abort exactly once");
        let mut state = lock_or_recover(&self.state);
        let generation = state.latest.as_ref().map_or(1, |latest| latest.generation + 1);
        state.latest = Some(CheckpointData { generation, ..data });
        state.staging = false;
        self.held = false;
        Ok(generation)
    }

    async fn abort(mut self: Box<Self>) -> CoreResult<()> {
        self.release();
        Ok(())
    }
}

#[async_trait]
impl CheckpointBackend for InMemoryCheckpointBackend {
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>> {
        Ok(lock_or_recover(&self.state).latest.clone())
    }

    async fn stage(
        &self,
        data: CheckpointData,
        expected_participants: &[String],
        deadline: Option<Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>> {
        if deadline_elapsed(deadline) {
            return Err(deadline_error());
        }
        validate_checkpoint_data(&data, true)?;
        let expected_valid = expected_participants
            .windows(2)
            .all(|pair| pair[0] < pair[1])
            && expected_participants.iter().all(|id| participant_id_is_valid(id));
        if !expected_valid {
            return Err(CoreError::Checkpoint(
                "expected checkpoint participants must be sorted, unique, and path-safe".into(),
            ));
        }
        if !participant_set_matches(&data.participants, expected_participants) {
            return Err(CoreError::Checkpoint(
                "checkpoint participant set does not match the expected set".into(),
            ));
        }
        {
            let mut state = lock_or_recover(&self.state);
            if state.staging {
                return Err(CoreError::Checkpoint("checkpoint staging slot is busy".into()));
            }
            state.staging = true;
        }
        if deadline_elapsed(deadline) {
            lock_or_recover(&self.state).staging = false;
            return Err(deadline_error());
        }
        Ok(Box::new(InMemoryStaging {
            state: Arc::clone(&self.state),
            data: Some(data),
            deadline,
            held: true,
        }))
    }
}
