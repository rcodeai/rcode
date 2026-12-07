//! Graceful checkpoint ingress, producer fencing, and file-history participation
//! (`CLI-API-05`, `CLI-ACC-12`).
//!
//! Ingress is latched durably by `StopIngress`; producers that started before the latch hold an
//! admission permit until their publication or reload call completes, and `DrainProducers` only
//! waits for those permits. Capture records only an active, successfully loaded file-backed
//! history sink and never writes; restore installs in-memory history only after proving that the
//! backing file is either the capture baseline or the CLI's exact canonical persisted form.

use crate::config::{read_section, CONFIG_NAMESPACE};
use crate::history::{for_each_encoded_part, History};
use crate::state::{lock, CliState};
use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipant, ConfigResolutionContext, CoreError, CoreResult, PreparedRestore, Scope,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Version of the opaque `frontend_cli` checkpoint payload (`CLI-API-05`).
pub(crate) const HISTORY_CHECKPOINT_SCHEMA_VERSION: u32 = 1;

const CAPTURE_FAILED: &str = "frontend_cli history capture failed";
const READ_FAILED: &str = "frontend_cli history read failed";
const MALFORMED_PAYLOAD: &str = "malformed frontend_cli checkpoint payload";
const UNSUPPORTED_SCHEMA: &str = "unsupported frontend_cli checkpoint schema version";
const DRIFTED_HISTORY: &str = "frontend_cli history differs from checkpoint capture";
const RESTORE_STATE_MISMATCH: &str = "frontend_cli checkpoint restore state mismatch";

/// File-backed history participant declared by every `frontend_cli` instance
/// (`CLI-API-05`).
pub(crate) struct HistoryCheckpointParticipant {
    state: Arc<Mutex<CliState>>,
    resolution: Arc<ConfigResolutionContext>,
}

impl HistoryCheckpointParticipant {
    pub(crate) fn new(
        state: Arc<Mutex<CliState>>,
        resolution: Arc<ConfigResolutionContext>,
    ) -> Self {
        Self { state, resolution }
    }

    fn capture_sync(&self) -> CoreResult<Vec<u8>> {
        let state = lock(&self.state);
        let Some(path) = state.history_path.as_deref() else {
            return encode_history_payload(None);
        };
        let capture = read_file_fingerprint(path)?;
        let canonical = canonical_fingerprint(state.history.entries());
        encode_history_payload(Some(CapturedHistoryRef {
            path,
            entries: state.history.entries(),
            capture,
            canonical,
        }))
    }

    fn apply_restore_sync(&self, prepared: PreparedRestore) -> CoreResult<()> {
        let prepared = prepared
            .downcast::<PreparedHistoryRestore>()
            .map_err(|_| checkpoint_error(RESTORE_STATE_MISMATCH))?;
        let PreparedHistoryRestore::Memory(captured) = *prepared else {
            return Ok(());
        };
        let mut state = lock(&self.state);
        state.history = History::from_entries(captured.entries);
        state.history_path = Some(captured.path.clone());
        state.history_initialized = true;
        state.history_last_configured = Some(captured.path);
        Ok(())
    }
}

#[async_trait]
impl CheckpointParticipant for HistoryCheckpointParticipant {
    fn schema_version(&self) -> u32 {
        HISTORY_CHECKPOINT_SCHEMA_VERSION
    }

    async fn capture(&self, _scope: &Scope) -> CoreResult<Vec<u8>> {
        // Synchronous read-only observation; no state guard crosses an await point.
        self.capture_sync()
    }

    async fn prepare_restore(
        &self,
        scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        let Some(captured) = decode_history(payload, schema_version)? else {
            return Ok(Box::new(PreparedHistoryRestore::FollowCurrent));
        };
        let current = configured_history_path(scope, &self.resolution)?;
        if current.as_ref() != Some(&captured.path) {
            // Current configuration is authoritative; never migrate captured entries into a
            // different or disabled sink (`CLI-EXC-05`).
            return Ok(Box::new(PreparedHistoryRestore::FollowCurrent));
        }
        let actual = read_file_fingerprint(&captured.path)?;
        let baseline_ok = actual.as_ref() == captured.capture.as_ref();
        // A "no write" canonical form never authorizes arbitrary absent/empty drift; only an
        // exact canonical persisted form whose bytes were actually written can match here.
        let canonical_ok = captured
            .canonical
            .as_ref()
            .is_some_and(|canonical| actual.as_ref() == Some(canonical));
        if !baseline_ok && !canonical_ok {
            return Err(checkpoint_error(DRIFTED_HISTORY));
        }
        Ok(Box::new(PreparedHistoryRestore::Memory(captured)))
    }

    async fn apply_restore(
        &self,
        _scope: &Scope,
        prepared: PreparedRestore,
    ) -> CoreResult<()> {
        self.apply_restore_sync(prepared)
    }
}

enum PreparedHistoryRestore {
    FollowCurrent,
    Memory(CapturedHistory),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct FileFingerprint {
    length: u64,
    sha256: String,
}

#[derive(Serialize)]
struct HistoryPayloadRef<'a> {
    version: u32,
    history: Option<CapturedHistoryRef<'a>>,
}

#[derive(Serialize)]
struct CapturedHistoryRef<'a> {
    path: &'a Path,
    entries: &'a [String],
    capture: Option<FileFingerprint>,
    canonical: Option<FileFingerprint>,
}

#[derive(Deserialize)]
struct CapturedHistory {
    path: PathBuf,
    entries: Vec<String>,
    capture: Option<FileFingerprint>,
    canonical: Option<FileFingerprint>,
}

fn encode_history_payload<'a>(history: Option<CapturedHistoryRef<'a>>) -> CoreResult<Vec<u8>> {
    serde_json::to_vec(&HistoryPayloadRef {
        version: HISTORY_CHECKPOINT_SCHEMA_VERSION,
        history,
    })
    .map_err(|_| checkpoint_error(CAPTURE_FAILED))
}

fn decode_history(payload: &[u8], schema_version: u32) -> CoreResult<Option<CapturedHistory>> {
    if schema_version != HISTORY_CHECKPOINT_SCHEMA_VERSION {
        return Err(checkpoint_error(UNSUPPORTED_SCHEMA));
    }
    let value: serde_json::Value =
        serde_json::from_slice(payload).map_err(|_| checkpoint_error(MALFORMED_PAYLOAD))?;
    let mut object = match value {
        serde_json::Value::Object(object) => object,
        _ => return Err(checkpoint_error(MALFORMED_PAYLOAD)),
    };
    let version = object
        .remove("version")
        .and_then(|value| value.as_u64())
        .ok_or_else(|| checkpoint_error(MALFORMED_PAYLOAD))?;
    if version != u64::from(HISTORY_CHECKPOINT_SCHEMA_VERSION) {
        return Err(checkpoint_error(UNSUPPORTED_SCHEMA));
    }
    let history = object
        .remove("history")
        .ok_or_else(|| checkpoint_error(MALFORMED_PAYLOAD))?;
    let fields = match history {
        serde_json::Value::Null => return Ok(None),
        serde_json::Value::Object(fields) => fields,
        _ => return Err(checkpoint_error(MALFORMED_PAYLOAD)),
    };
    for required in ["path", "entries", "capture", "canonical"] {
        if !fields.contains_key(required) {
            return Err(checkpoint_error(MALFORMED_PAYLOAD));
        }
    }
    let captured: CapturedHistory = serde_json::from_value(serde_json::Value::Object(fields))
        .map_err(|_| checkpoint_error(MALFORMED_PAYLOAD))?;
    if !fingerprint_is_well_formed(captured.capture.as_ref())
        || !fingerprint_is_well_formed(captured.canonical.as_ref())
        || (captured.entries.is_empty() && captured.canonical.is_some())
        || (!captured.entries.is_empty() && captured.canonical.is_none())
    {
        return Err(checkpoint_error(MALFORMED_PAYLOAD));
    }
    Ok(Some(captured))
}

fn configured_history_path(
    scope: &Scope,
    resolution: &ConfigResolutionContext,
) -> CoreResult<Option<PathBuf>> {
    match read_section(scope.config().raw_section(CONFIG_NAMESPACE), resolution) {
        Ok(Some(config)) => Ok(config.history_file),
        Ok(None) => Ok(None),
        Err(_) => Err(CoreError::Config(
            "invalid 'frontend_cli' checkpoint configuration".to_string(),
        )),
    }
}

fn read_file_fingerprint(path: &Path) -> CoreResult<Option<FileFingerprint>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(checkpoint_error(READ_FAILED)),
    };
    let mut hasher = Sha256::new();
    let mut length = 0u64;
    let mut buffer = [0u8; 8 * 1024];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                length = length.saturating_add(read as u64);
                hasher.update(&buffer[..read]);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(checkpoint_error(READ_FAILED)),
        }
    }
    Ok(Some(FileFingerprint {
        length,
        sha256: finish_hex(hasher),
    }))
}

/// Exact bytes written by `History::save`, using its shared escaped-entry helper
/// (`CLI-API-05`, `CLI-API-06`). Empty history writes nothing, so no canonical form exists.
fn canonical_fingerprint(entries: &[String]) -> Option<FileFingerprint> {
    if entries.is_empty() {
        return None;
    }
    let mut hasher = Sha256::new();
    let mut length = 0u64;
    for entry in entries {
        let encoded_length = for_each_encoded_part(entry, |part| hasher.update(part.as_bytes()));
        length = length
            .saturating_add(encoded_length as u64)
            .saturating_add(1);
        hasher.update([b'\n']);
    }
    Some(FileFingerprint {
        length,
        sha256: finish_hex(hasher),
    })
}

fn finish_hex(hasher: Sha256) -> String {
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest.iter() {
        let _ = write!(&mut hex, "{:02x}", *byte);
    }
    hex
}

fn fingerprint_is_well_formed(fingerprint: Option<&FileFingerprint>) -> bool {
    fingerprint.is_none_or(|fingerprint| {
        fingerprint.sha256.len() == 64
            && fingerprint
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn checkpoint_error(message: &'static str) -> CoreError {
    CoreError::Checkpoint(message.to_string())
}

/// Durable ingress latch and admitted-producer accounting for checkpoint preparation
/// (`CLI-API-05`).
///
/// `StopIngress` closes the latch once and it never reopens within one engine lifetime. Every
/// already-admitted history recording, `session.turn.submitted` publication, config-driven
/// history switch, or explicit `/reload` call holds an [`AdmittedProducer`] permit until its
/// future settles; `DrainProducers` waits for the count to reach zero. The latch excludes new
/// work so the count cannot grow after `DrainProducers` observes zero.
pub(crate) struct DrainControl {
    state: Mutex<DrainState>,
    latched: Notify,
    drained: Notify,
    #[cfg(test)]
    publish_gate: Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
}

#[derive(Default)]
struct DrainState {
    latched: bool,
    admitted: usize,
}

impl DrainControl {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(DrainState::default()),
            latched: Notify::new(),
            drained: Notify::new(),
            #[cfg(test)]
            publish_gate: Mutex::new(None),
        }
    }

    /// Test-only deterministic gate held immediately before an admitted
    /// `session.turn.submitted` publication.
    #[cfg(test)]
    pub(crate) fn install_publish_gate(&self, entered: Arc<Notify>, release: Arc<Notify>) {
        *lock(&self.publish_gate) = Some((entered, release));
    }

    #[cfg(test)]
    pub(crate) async fn wait_publish_gate(&self) {
        let gate = lock(&self.publish_gate).clone();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
    }

    /// Installs the durable ingress latch (`CLI-API-05`); idempotent.
    pub(crate) fn stop_ingress(&self) {
        let changed = {
            let mut state = lock(&self.state);
            let changed = !state.latched;
            state.latched = true;
            changed
        };
        if changed {
            self.latched.notify_waiters();
        }
    }

    pub(crate) fn is_latched(&self) -> bool {
        lock(&self.state).latched
    }

    /// Admits one producer that started before the latch, or reports that ingress is sealed.
    ///
    /// The latch check and count increment are linearized with [`Self::stop_ingress`], so no
    /// producer can begin after the latch returns.
    pub(crate) fn try_admit(self: &Arc<Self>) -> Option<AdmittedProducer> {
        let mut state = lock(&self.state);
        if state.latched {
            return None;
        }
        state.admitted += 1;
        Some(AdmittedProducer {
            control: Arc::clone(self),
        })
    }

    /// Resolves once the latch is installed without blocking on admitted work.
    pub(crate) async fn wait_latched(&self) {
        loop {
            let notified = self.latched.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_latched() {
                return;
            }
            notified.await;
        }
    }

    /// Waits for every producer admitted before the latch to settle (`CLI-API-05`).
    pub(crate) async fn drain_producers(&self) {
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if lock(&self.state).admitted == 0 {
                return;
            }
            notified.await;
        }
    }

    /// `DrainObservers` is a no-op for the CLI; captured history is not derived from events
    /// and this extension has no admission to seal in that phase (`CLI-API-05`).
    pub(crate) fn drain_observers(&self) {}
}

/// One admitted producer; dropping it (including through future cancellation) releases the
/// drain slot.
pub(crate) struct AdmittedProducer {
    control: Arc<DrainControl>,
}

impl Drop for AdmittedProducer {
    fn drop(&mut self) {
        let drained = {
            let mut state = lock(&self.control.state);
            state.admitted -= 1;
            state.admitted == 0
        };
        if drained {
            self.control.drained.notify_waiters();
        }
    }
}
