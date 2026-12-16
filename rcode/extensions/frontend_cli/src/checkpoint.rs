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
use crate::io::CliIo;
use crate::SurfacePlan;
use crate::state::{lock, CliState};
use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipant, ConfigResolutionContext, CoreError, CoreResult, PreparedRestore, Scope,
};
use rcode_protocol::CommandRegistry;
use rcode_config_command::ConfigCompletionPaths;
use serde::ser::SerializeSeq;
use serde::{Deserialize, Serialize, Serializer};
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
    io: Arc<Mutex<Option<CliIo>>>,
    surface_plan: Mutex<Option<SurfacePlan>>,
}

impl HistoryCheckpointParticipant {
    pub(crate) fn new(
        state: Arc<Mutex<CliState>>,
        resolution: Arc<ConfigResolutionContext>,
        io: Arc<Mutex<Option<CliIo>>>,
    ) -> Self {
        Self {
            state,
            resolution,
            io,
            surface_plan: Mutex::new(None),
        }
    }

    pub(crate) fn selected_surface_plan(&self) -> SurfacePlan {
        crate::cached_surface_plan(
            &self.surface_plan,
            lock(&self.io).is_some(),
            crate::stdio_terminal_available,
        )
    }

    fn capture_sync(&self) -> CoreResult<Vec<u8>> {
        let state = lock(&self.state);
        let Some(path) = state.history_path.as_deref() else {
            return encode_history_payload(None);
        };
        let capture = read_file_fingerprint(path)?;
        let entries = state.history.persistent_entries();
        let canonical = canonical_fingerprint(entries.iter().map(|entry| entry.as_ref()));
        encode_history_payload(Some(CapturedHistoryRef {
            path,
            entries: HistoryEntriesRef(entries),
            capture,
            canonical,
        }))
    }

    fn apply_restore_sync(&self, prepared: PreparedRestore) -> CoreResult<()> {
        let prepared = prepared
            .downcast::<PreparedHistoryRestore>()
            .map_err(|_| checkpoint_error(RESTORE_STATE_MISMATCH))?;
        let PreparedHistoryRestore::Memory { path, history } = *prepared else {
            return Ok(());
        };
        let mut state = lock(&self.state);
        state.history = history;
        state.history_path = Some(path.clone());
        state.history_initialized = true;
        state.history_last_configured = Some(path);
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
        let surface_plan = self.selected_surface_plan();
        let registry = scope.service::<CommandRegistry>();
        let history = restore_history(
            captured.entries,
            registry.as_deref(),
            surface_plan,
            scope,
        );
        Ok(Box::new(PreparedHistoryRestore::Memory {
            path: captured.path,
            history,
        }))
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
    Memory { path: PathBuf, history: History },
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
    entries: HistoryEntriesRef<'a>,
    capture: Option<FileFingerprint>,
    canonical: Option<FileFingerprint>,
}

struct HistoryEntriesRef<'a>(&'a [Arc<str>]);

impl Serialize for HistoryEntriesRef<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for entry in self.0 {
            sequence.serialize_element(entry.as_ref())?;
        }
        sequence.end()
    }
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
    let expected_canonical =
        canonical_fingerprint(captured.entries.iter().map(String::as_str));
    if expected_canonical.as_ref() != captured.canonical.as_ref() {
        return Err(checkpoint_error(MALFORMED_PAYLOAD));
    }
    Ok(Some(captured))
}

fn configured_history_path(
    scope: &Scope,
    resolution: &ConfigResolutionContext,
) -> CoreResult<Option<PathBuf>> {
    read_section(scope.config().raw_section(CONFIG_NAMESPACE), resolution)
        .map(|config| config.cli.history_file)
        .map_err(|_| CoreError::Config(
            "invalid 'frontend.cli' checkpoint configuration".to_string(),
        ))
}

fn restore_history(
    entries: Vec<String>,
    registry: Option<&CommandRegistry>,
    surface_plan: SurfacePlan,
    scope: &Scope,
) -> History {
    let mut commands =
        crate::commands::completion_specs(registry, surface_is_tui(surface_plan));
    if !commands
        .iter()
        .any(|spec| spec.name == "/config" || spec.aliases.iter().any(|alias| alias == "/config"))
    {
        commands.push(rcode_config_command::config_command_spec());
    }
    let config_paths = ConfigCompletionPaths::from_scope(scope);
    History::from_entries_with_paths(entries, &commands, &config_paths)
}

fn surface_is_tui(surface_plan: SurfacePlan) -> bool {
    #[cfg(feature = "tui")]
    {
        matches!(surface_plan, SurfacePlan::Tui)
    }
    #[cfg(not(feature = "tui"))]
    {
        let _ = surface_plan;
        false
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
fn canonical_fingerprint<'a>(
    entries: impl IntoIterator<Item = &'a str>,
) -> Option<FileFingerprint> {
    let mut hasher = Sha256::new();
    let mut length = 0u64;
    let mut has_entries = false;
    for entry in entries {
        has_entries = true;
        let encoded_length = for_each_encoded_part(entry, |part| hasher.update(part.as_bytes()));
        length = length
            .saturating_add(encoded_length as u64)
            .saturating_add(1);
        hasher.update([b'\n']);
    }
    if !has_entries {
        return None;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_canonical_fingerprint_inconsistent_with_original_entries() {
        let entries = vec!["alpha".to_string()];
        let capture = canonical_fingerprint(entries.iter().map(String::as_str))
            .expect("non-empty captured history has canonical bytes");
        let incorrect = canonical_fingerprint(std::iter::once("drift"))
            .expect("non-empty drift has canonical bytes");
        let payload = serde_json::to_vec(&serde_json::json!({
            "version": HISTORY_CHECKPOINT_SCHEMA_VERSION,
            "history": {
                "path": "/history",
                "entries": entries,
                "capture": capture,
                "canonical": incorrect,
            }
        }))
        .expect("checkpoint payload");

        assert!(decode_history(&payload, HISTORY_CHECKPOINT_SCHEMA_VERSION).is_err());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_local_thinking_uses_the_selected_surface_over_a_restrictive_shared_alias() {
        use rcode_protocol::{
            CommandAlternative, CommandArgCardinality, CommandArgKind, CommandArgSpec,
            CommandChoice, CommandContext, CommandGrammar, CommandHistory, CommandInputPolicy,
            CommandInvocation, CommandKind, CommandOutput, CommandSpec, SharedCommand,
        };

        struct RestrictedThinkingAlias {
            spec: CommandSpec,
        }

        #[async_trait::async_trait]
        impl SharedCommand for RestrictedThinkingAlias {
            fn spec(&self) -> &CommandSpec {
                &self.spec
            }

            fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
                CommandKind::Query
            }

            async fn execute(
                &self,
                _scope: &rcode_core::Scope,
                _operation: Option<rcode_protocol::OperationContext>,
                _context: &CommandContext,
                _invocation: &CommandInvocation,
            ) -> rcode_core::CoreResult<CommandOutput> {
                Ok(CommandOutput {
                    content: String::new(),
                    is_error: false,
                    extra: Default::default(),
                    presentation: None,
                })
            }
        }

        let registry = CommandRegistry::new();
        registry
            .register(std::sync::Arc::new(RestrictedThinkingAlias {
                spec: CommandSpec {
                    name: "/review".to_string(),
                    aliases: vec!["/thinking".to_string()],
                    usage: "/review <mode>".to_string(),
                    summary: "review".to_string(),
                    grammar: CommandGrammar {
                        alternatives: vec![CommandAlternative {
                            arguments: vec![CommandArgSpec {
                                name: "mode".to_string(),
                                kind: CommandArgKind::Choice {
                                    values: vec![CommandChoice {
                                        value: "off".to_string(),
                                        description: "hide provider thinking in the TUI".to_string(),
                                    }],
                                },
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: None,
                            }],
                            options: Vec::new(),
                            input_policy: None,
                        }],
                    },
                    input_policy: CommandInputPolicy {
                        history: CommandHistory::Process,
                        echo: false,
                    },
                },
            }))
            .expect("restricted shared command registers");
        let scope = Scope::new_root(rcode_core::ConfigDocument::new());

        let input = "/thinking off".to_string();
        let tui = restore_history(vec![input.clone()], Some(&registry), SurfacePlan::Tui, &scope);
        assert_eq!(
            tui.persistent_entries()
                .iter()
                .map(|entry| entry.as_ref())
                .collect::<Vec<_>>(),
            vec![input.as_str()]
        );

        let injected_plain =
            restore_history(vec![input], Some(&registry), SurfacePlan::InjectedPlain, &scope);
        assert!(injected_plain.persistent_entries().is_empty());
    }
}
