//! Layered TOML/environment configuration loading and debounced atomic hot reload.
//!
//! The loader is schema-agnostic (`CFG-EXC-01`): it discovers a TOML file through fixed
//! external selectors, merges preset defaults, preset overrides, and configured environment
//! overrides, installs the initial snapshot through `ConfigStore::replace_initial`, and
//! drives native filesystem, `SIGHUP`, and programmatic reloads through the core two-phase
//! transaction (`CFG-API-01..07`, `CFG-EXC-02..04`, `CTR-INV-04`, `CTR-INV-06`, `CTR-INV-07`).
//! Configuration is startup-derived and never checkpointed; `StopIngress` seals watcher,
//! SIGHUP, and debounce ingress while manual reload and editor operations stay admitted through
//! `DrainProducers`, and `DrainObservers` seals that gate and drains every previously admitted
//! loader transaction before a graceful generation is captured (`CFG-API-07`, `CFG-DEC-07`).

#![forbid(unsafe_code)]

mod editor;
mod editor_read;
mod provenance;
mod merge;
mod bindings;
mod persistence;
mod transaction;
mod watch;

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipation, ConfigDocument, ConfigPath, ConfigReloadFailedEvent,
    ConfigReloadOutcome, ConfigReloader, ConfigResolutionContext, ConfigValidationPayload,
    CoreError, CoreResult, Extension, ConfigReloadStatus,
    HookOutcome, PathExpansion, PathResolver, QuiescePhase, Scope, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOAD_FAILED,
};
use rcode_config_contract::{BindingRegistry, OwnerRegistration, CONFIG_CONTRACT_PRESENTATION};
use rcode_config_command::register_config_command;
use rcode_command_contract::reload_command_spec;
use rcode_protocol::{
    operation_message_kinds, topics, ActivityStatus, CommandContext, CommandFeedback,
    CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec, CommandTerminal,
    OperationContext, OperationIdIssuer, OperationMessage, OperationReloader, OperationResult,
    OperationSource, ReloadTerminalStatus, SafeReloadFailure, SessionId, SharedCommand,
    StatusBarItemProvider, StatusBarRegistry,
};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::{mpsc, watch as ingress_watch, Mutex as AsyncMutex, Notify};
use tokio::time::Instant;

/// Configuration namespace owned by this extension.
const NAMESPACE: &str = "config_loader";
/// Explicit fixed configuration-file selector (`CFG-API-02`).
const CONFIG_PATH_ENV: &str = "RCODE_CONFIG";
/// Fixed bootstrap configuration-file selector (`CFG-API-02`).
const BOOTSTRAP_PATH_ENV: &str = "RCODE__CONFIG_LOADER__PATH";
/// Default configuration directory and file (`CFG-API-02`, `CFG-ACC-10`).
const DEFAULT_CONFIG_DIR: &str = ".rcode";
const DEFAULT_CONFIG_SUBDIR: &str = "shared";
const DEFAULT_CONFIG_FILE: &str = "config.toml";
#[cfg(windows)]
const HOME_ENV: &str = "USERPROFILE";
#[cfg(not(windows))]
const HOME_ENV: &str = "HOME";
/// Schema-agnostic TOML template; comments leave preset defaults untouched (`CFG-EXC-01`).
const DEFAULT_CONFIG_TEMPLATE: &str = r#"# rcode configuration
#
# Environment overrides use RCODE__<SECTION>__<KEY> (for example RCODE__OBSERVABILITY__LOG_FILTER=debug).
# Hot-reloadable edits saved to this file are applied automatically while rcode is running.
#
# Example provider setup:
# [llm_providers.providers.openai]
# kind = "openai"
# api_key_env = "OPENAI_API_KEY"
"#;
/// Default structured environment-override prefix (`CFG-API-02`).
const DEFAULT_ENV_PREFIX: &str = "RCODE__";
/// Default filesystem-event debounce (`CFG-API-04`).
const DEFAULT_DEBOUNCE_MS: u64 = 200;
/// Minimum accepted debounce enforced by `HOOK_CONFIG_VALIDATE` (`CFG-API-02`).
const MIN_DEBOUNCE_MS: u64 = 20;
/// Event source name attached to loader-originated failure events.
const EVENT_SOURCE: &str = NAMESPACE;
/// Stable comparator ID for `config_loader.path` restart equivalence (`CFG-API-05`).
const PATH_COMPARATOR_ID: &str = "config_loader.path";
/// Static selector-path conversion shared by startup, reload, and validation (`CFG-API-02`).
const CONFIG_PATH_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

/// Raw selector spelling plus its statically resolved reader/watcher path.
///
/// The raw value remains the only one written into snapshots and compared for restart
/// equivalence; `resolved` never replaces raw documents (`CFG-API-05`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SelectedPath {
    pub(crate) raw: PathBuf,
    pub(crate) resolved: PathBuf,
}

struct PathSelection {
    selected: Option<SelectedPath>,
    source: provenance::SourceLayer,
}

/// `"config_loader"` namespace settings (`CFG-API-02`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ConfigLoaderConfig {
    /// Active TOML path. Restart-required; the active file is fixed for the process lifetime.
    pub path: Option<PathBuf>,
    /// Whether native filesystem watching runs in `Extension::run`.
    pub watch_enabled: bool,
    /// Filesystem event coalescing window; validated at `>= 20ms`.
    pub debounce_ms: u64,
    /// Env variable prefix for normal structured overrides. Defaults to `"RCODE__"`.
    pub env_prefix: String,
}

impl Default for ConfigLoaderConfig {
    fn default() -> Self {
        Self {
            path: None,
            watch_enabled: true,
            debounce_ms: DEFAULT_DEBOUNCE_MS,
            env_prefix: DEFAULT_ENV_PREFIX.to_string(),
        }
    }
}

/// Read-only startup defaults supplied by a preset before `Engine::init` (`CFG-API-06`).
///
/// Deliberately exposes neither `Debug` nor `Display`: the contained document is
/// schema-agnostic and may include sensitive values (`CTR-INV-06`).
pub struct PresetDefaults {
    document: ConfigDocument,
}

impl PresetDefaults {
    pub fn new(document: ConfigDocument) -> Self {
        Self { document }
    }

    pub fn document(&self) -> &ConfigDocument {
        &self.document
    }
}

/// Injectable environment lookup seam; production reads the process environment and tests
/// inject a map without mutating process-global state (`CFG-ACC-01`, `CTR-INV-07`).
trait Environment: Send + Sync {
    fn get(&self, key: &str) -> Option<String>;
    /// Returns variables whose names start with `prefix`; unrelated plaintext values never
    /// enter the loader (`CFG-EXC-04`).
    fn prefixed(&self, prefix: &str) -> Vec<(String, String)>;
}

struct ProcessEnvironment;

impl Environment for ProcessEnvironment {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }

    fn prefixed(&self, prefix: &str) -> Vec<(String, String)> {
        std::env::vars_os()
            .filter_map(|(name, value)| {
                let name = name.into_string().ok()?;
                if !name.starts_with(prefix) {
                    return None;
                }
                Some((name, value.into_string().ok()?))
            })
            .collect()
    }
}

/// Injectable shell execution seam for `!command` configuration values (`CFG-API-02`).
#[async_trait]
trait CommandRunner: Send + Sync {
    async fn run(&self, command: &str) -> CoreResult<String>;
}

struct ShellCommandRunner;

#[async_trait]
impl CommandRunner for ShellCommandRunner {
    async fn run(&self, command: &str) -> CoreResult<String> {
        if command.trim().is_empty() {
            return Err(CoreError::Config(
                "shell command must not be empty".to_string(),
            ));
        }

        #[cfg(windows)]
        let mut process = Command::new("cmd");
        #[cfg(not(windows))]
        let mut process = Command::new("sh");

        #[cfg(windows)]
        process.arg("/C").arg(command);
        #[cfg(not(windows))]
        process.arg("-c").arg(command);

        let child = process
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| CoreError::Config("failed to start shell command".to_string()))?;
        let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
            .await
            .map_err(|_| CoreError::Config("shell command timed out".to_string()))?
            .map_err(|_| CoreError::Config("failed to collect shell command output".to_string()))?;

        if !output.status.success() {
            return Err(CoreError::Config("shell command failed".to_string()));
        }

        let mut output = String::from_utf8(output.stdout)
            .map_err(|_| CoreError::Config("shell command output is not valid UTF-8".to_string()))?;
        let output_length = output.trim_end_matches(&['\r', '\n'][..]).len();
        output.truncate(output_length);
        Ok(output)
    }
}

struct OwnPublishedSource {
    bytes: Vec<u8>,
    accepted_source_generation: u64,
}

struct LoaderState {
    /// Root scope captured during `init` so the registered `ConfigReloader` service can
    /// run the same two-phase transaction as watcher/SIGHUP reloads (`CFG-API-03`).
    scope: Option<Scope>,
    /// Immutable home facts sampled once during `init` and shared with validation/reloads.
    resolution_context: Option<Arc<ConfigResolutionContext>>,
    /// Resolved active file; fixed for the process lifetime of the extension.
    path: Option<PathBuf>,
    /// Raw and resolved selector identity for the active file, independent of pending selectors.
    active_selected_path: Option<SelectedPath>,
    /// Preset initial document captured before the first merge; reapplied on every reload.
    preset_overrides: ConfigDocument,
    /// PresetDefaults document captured once; reapplied on every reload.
    preset_defaults: ConfigDocument,
    /// Effective loader settings after startup or a committed reload.
    settings: ConfigLoaderConfig,
    /// Native watcher handle, dropped by `run` completion or `shutdown`.
    watcher: Option<notify::RecommendedWatcher>,
    /// Durable external-ingress latch installed by `quiesce(StopIngress)`. Once set, no
    /// watcher may be started and no watcher/SIGHUP/debounce reload may be admitted
    /// (`CFG-API-07`).
    external_ingress_closed: bool,
    /// Durable programmatic transaction latch installed at the start of `quiesce(DrainObservers)`.
    /// Once set, reload and editor operations are refused with `CoreError::Cancelled`.
    reload_gate_closed: bool,
    /// Loader transactions admitted through either ingress path that have not settled yet.
    in_flight_reloads: usize,
    /// Process-lifetime raw editor overlay, kept separate from resolved snapshots.
    overlay: BTreeMap<Vec<String>, toml::Value>,
    /// Advances only when an accepted overlay edit changes raw entries.
    overlay_generation: u64,
    /// Advances when the accepted raw source bundle (file, environment, or selected path) changes.
    accepted_source_generation: u64,
    /// Last safely observed regular file accepted with the active source bundle.
    accepted_source_observation: Option<persistence::FileObservation>,
    /// Structured environment inputs captured with the accepted source bundle.
    accepted_environment: merge::EnvironmentSample,
    /// Selected raw/resolved path captured with the accepted source bundle.
    accepted_desired_path: Option<SelectedPath>,
    /// Source layer that selected the active path; retained with accepted source bookkeeping.
    accepted_path_source: provenance::SourceLayer,
    /// Exact active identity and value-free source/taint evidence from Loader transactions.
    proof: Option<provenance::SnapshotProof>,
    /// Accepted source participation associated with one exact active snapshot identity.
    participation: Option<provenance::SnapshotParticipation>,
    /// Successful save receipts are independent of a pending confirmation plan.
    save_receipts: transaction::PublishedSaveReceipts,
    /// Published bytes retained until an accepted source generation changes.
    own_published_source: Option<OwnPublishedSource>,
    /// A private, single-use save plan awaiting optional masked-write confirmation.
    pending_save: Option<transaction::PendingSave>,
    /// Pending debounce deadline; `StopIngress` clears it under the same latch (`CFG-API-07`).
    debounce_deadline: Option<Instant>,
}

#[cfg(test)]
struct BlockingPublishGate {
    entered: Notify,
    released: (Mutex<bool>, std::sync::Condvar),
}

#[cfg(test)]
impl BlockingPublishGate {
    fn new() -> Self {
        Self {
            entered: Notify::new(),
            released: (Mutex::new(false), std::sync::Condvar::new()),
        }
    }

    fn wait(&self) {
        self.entered.notify_one();
        let (released, condition) = &self.released;
        let mut released = lock(released);
        while !*released {
            released = condition
                .wait(released)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    fn release(&self) {
        *lock(&self.released.0) = true;
        self.released.1.notify_one();
    }
}

/// Admission permit for one loader transaction (`CFG-API-07`).
///
/// Dropping it marks the transaction finished so `DrainObservers` can await quiescence; the
/// permit never cancels or interrupts the transaction itself.
struct ReloadPermit {
    state: Arc<Mutex<LoaderState>>,
    reload_idle: Arc<Notify>,
}

impl Drop for ReloadPermit {
    fn drop(&mut self) {
        let idle = {
            let mut state = lock(&self.state);
            debug_assert!(state.in_flight_reloads > 0);
            state.in_flight_reloads = state.in_flight_reloads.saturating_sub(1);
            state.in_flight_reloads == 0
        };
        if idle {
            self.reload_idle.notify_waiters();
        }
    }
}
async fn observe_document_owned(
    path: PathBuf,
    permit: ReloadPermit,
    transaction: tokio::sync::OwnedMutexGuard<()>,
) -> Result<
    (
        Result<persistence::FileObservation, persistence::PersistenceError>,
        ReloadPermit,
        tokio::sync::OwnedMutexGuard<()>,
    ),
    tokio::task::JoinError,
> {
    tokio::task::spawn_blocking(move || {
        (
            persistence::observe_document(&path),
            permit,
            transaction,
        )
    })
    .await
}

async fn observe_document_blocking(
    path: PathBuf,
) -> Result<persistence::FileObservation, persistence::PersistenceError> {
    tokio::task::spawn_blocking(move || persistence::observe_document(&path))
        .await
        .map_err(|_| persistence::PersistenceError::Io)?
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReloadTrigger {
    Manual,
    Signal,
    Watcher,
}

fn set_terminal_failure(
    terminal_failure: &mut Option<&mut SafeReloadFailure>,
    failure: SafeReloadFailure,
) {
    if let Some(terminal_failure) = terminal_failure.as_mut() {
        **terminal_failure = failure;
    }
}

fn safe_reload_failure(error: &CoreError) -> SafeReloadFailure {
    match error {
        CoreError::ConfigObserverPanicked { .. } => SafeReloadFailure::ObserverPanicked,
        CoreError::Cancelled => SafeReloadFailure::Cancelled,
        CoreError::ConfigStoreNotReady => SafeReloadFailure::Unavailable,
        CoreError::ConfigReloadRejected { .. } => SafeReloadFailure::Validation,
        _ => SafeReloadFailure::Other,
    }
}

async fn publish_operation_message(scope: &Scope, message: OperationMessage) {
    if let Err(error) = message.publish(scope).await {
        tracing::warn!(%error, "failed to publish operation.message");
    }
}

fn reload_outcome_feedback(outcome: &ConfigReloadOutcome) -> (ActivityStatus, String) {
    let (status, result) = match outcome.status {
        ConfigReloadStatus::Applied => (ActivityStatus::Succeeded, "applied"),
        ConfigReloadStatus::Partial => (ActivityStatus::Partial, "partially applied"),
        ConfigReloadStatus::Unchanged => (ActivityStatus::NoOp, "unchanged"),
    };
    (
        status,
        format!(
            "Configuration reload {result}; version {}; {} restart-required paths pending",
            outcome.version,
            outcome.pending_paths.len()
        ),
    )
}

fn reload_error_feedback(error: &CoreError) -> (ActivityStatus, String) {
    match error {
        CoreError::Cancelled => (
            ActivityStatus::Cancelled,
            "Configuration reload cancelled".to_string(),
        ),
        CoreError::ConfigObserverPanicked { .. } => (
            ActivityStatus::Failed,
            "Configuration reload failed; commit status unknown".to_string(),
        ),
        _ => (
            ActivityStatus::Failed,
            "Configuration reload failed".to_string(),
        ),
    }
}

async fn publish_reload_feedback(
    scope: &Scope,
    source: OperationSource,
    outcome: Option<&ConfigReloadOutcome>,
    error: Option<&CoreError>,
) {
    let (status, content) = if let Some(outcome) = outcome {
        reload_outcome_feedback(outcome)
    } else if let Some(error) = error {
        reload_error_feedback(error)
    } else {
        return;
    };
    publish_operation_message(
        scope,
        // CFG-API-03, PROTO-API-12: all reload sources publish the explicit stable kind.
        OperationMessage::background(
            source,
            status,
            operation_message_kinds::CONFIG_RELOAD,
            content,
        ),
    )
    .await;
}

fn reload_result_feedback(
    result: &CoreResult<ConfigReloadOutcome>,
) -> (ActivityStatus, String) {
    match result {
        Ok(outcome) => reload_outcome_feedback(outcome),
        Err(error) => reload_error_feedback(error),
    }
}

impl ReloadTrigger {
    fn source(self) -> OperationSource {
        match self {
            Self::Manual => OperationSource::Internal,
            Self::Signal => OperationSource::Signal,
            Self::Watcher => OperationSource::Watcher,
        }
    }
}


/// Shared loader core: owned by the extension for lifecycle and registered as
/// `Arc<dyn ConfigReloader>` for frontends and user extensions (`CFG-API-03`, `CTR-API-02`).
struct LoaderCore {
    environment: Arc<dyn Environment>,
    command_runner: Arc<dyn CommandRunner>,
    state: Arc<Mutex<LoaderState>>,
    /// Distinguishes this Loader's task-local proposal receipts from every other store/lane.
    provenance_receipt: Arc<()>,
    /// Wakes `DrainObservers` when the last admitted loader transaction finishes (`CFG-API-07`).
    reload_idle: Arc<Notify>,
    /// Broadcasts the durable external-ingress latch to the run loop so it promptly drops the
    /// watcher, the signal receiver, and any pending debounce deadline (`CFG-API-07`).
    ingress: ingress_watch::Sender<bool>,
    #[cfg(test)]
    blocking_publish_gate: Mutex<Option<Arc<BlockingPublishGate>>>,
    #[cfg(test)]
    test_signals: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
    #[cfg(test)]
    run_ready: tokio::sync::Notify,
    #[cfg(test)]
    debounce_scheduled: AtomicBool,
    #[cfg(test)]
    default_config_file: Option<PathBuf>,
    /// Serializes loader source capture, candidate submission, saves, and source bookkeeping.
    transaction: Arc<AsyncMutex<()>>,
}

impl LoaderCore {
    fn new() -> Self {
        let (ingress, _receiver) = ingress_watch::channel(false);
        Self {
            environment: Arc::new(ProcessEnvironment),
            command_runner: Arc::new(ShellCommandRunner),
            state: Arc::new(Mutex::new(LoaderState {
                scope: None,
                resolution_context: None,
                path: None,
                active_selected_path: None,
                preset_overrides: ConfigDocument::new(),
                preset_defaults: ConfigDocument::new(),
                settings: ConfigLoaderConfig::default(),
                watcher: None,
                external_ingress_closed: false,
                reload_gate_closed: false,
                in_flight_reloads: 0,
                overlay: BTreeMap::new(),
                overlay_generation: 0,
                accepted_source_generation: 0,
                accepted_source_observation: None,
                accepted_environment: merge::EnvironmentSample::default(),
                accepted_desired_path: None,
                accepted_path_source: provenance::SourceLayer::BuiltInDefault,
                proof: None,
                participation: None,
                save_receipts: transaction::PublishedSaveReceipts::default(),
                own_published_source: None,
                pending_save: None,
                debounce_deadline: None,
            })),
            reload_idle: Arc::new(Notify::new()),
            ingress,
            #[cfg(test)]
            test_signals: Mutex::new(None),
            #[cfg(test)]
            run_ready: tokio::sync::Notify::new(),
            #[cfg(test)]
            blocking_publish_gate: Mutex::new(None),
            #[cfg(test)]
            debounce_scheduled: AtomicBool::new(false),
            #[cfg(test)]
            default_config_file: None,
            transaction: Arc::new(AsyncMutex::new(())),
            provenance_receipt: Arc::new(()),
        }
    }

    #[cfg(test)]
    fn for_test(
        environment: Arc<dyn Environment>,
        signals: Option<mpsc::UnboundedReceiver<()>>,
    ) -> Self {
        Self::for_test_with_runner(environment, signals, Arc::new(ShellCommandRunner))
    }

    #[cfg(test)]
    fn for_test_with_runner(
        environment: Arc<dyn Environment>,
        signals: Option<mpsc::UnboundedReceiver<()>>,
        command_runner: Arc<dyn CommandRunner>,
    ) -> Self {
        let mut core = Self::new();
        core.environment = environment;
        core.command_runner = command_runner;
        core.test_signals = Mutex::new(signals);
        core
    }

    /// Returns the immutable home facts sampled during `initialize`.
    fn resolution_context(&self) -> CoreResult<Arc<ConfigResolutionContext>> {
        lock(&self.state).resolution_context.clone().ok_or_else(|| {
            CoreError::Config(format!("'{NAMESPACE}' has not been initialized"))
        })
    }

    /// Admits one watcher/SIGHUP/debounce reload transaction unless `StopIngress` has sealed
    /// the durable external-ingress latch (`CFG-API-07`).
    ///
    /// The check and the in-flight count update happen under the same lock as
    /// [`Self::stop_external_ingress`]'s latch, so a reload that passed the check is counted
    /// before the latch can be installed and `DrainObservers` can await it.
    fn admit_external_reload(&self) -> Option<ReloadPermit> {
        let mut state = lock(&self.state);
        if state.external_ingress_closed {
            return None;
        }
        state.in_flight_reloads += 1;
        Some(ReloadPermit {
            state: Arc::clone(&self.state),
            reload_idle: Arc::clone(&self.reload_idle),
        })
    }

    /// Admits one programmatic reload or editor operation unless `DrainObservers` has sealed
    /// the shared transaction gate (`CFG-API-07`).
    ///
    /// The check and the in-flight count update are linearized with
    /// [`Self::drain_observers`]'s seal, so a concurrent operation is either admitted before
    /// the seal and drained there, or refused afterwards with `CoreError::Cancelled`.
    fn admit_programmatic_reload(&self) -> Option<ReloadPermit> {
        let mut state = lock(&self.state);
        if state.reload_gate_closed {
            return None;
        }
        state.in_flight_reloads += 1;
        Some(ReloadPermit {
            state: Arc::clone(&self.state),
            reload_idle: Arc::clone(&self.reload_idle),
        })
    }

    /// Runs one external reload only while external ingress is open; `None` means the durable
    /// `StopIngress` latch refused it (`CFG-API-07`).
    async fn reload_if_admitted(
        &self,
        scope: &Scope,
        trigger: ReloadTrigger,
    ) -> Option<CoreResult<Option<ConfigReloadOutcome>>> {
        let permit = self.admit_external_reload()?;
        let result = self.reload_and_report(scope, trigger, permit, None).await;
        match &result {
            Ok(Some(outcome)) => {
                publish_reload_feedback(scope, trigger.source(), Some(outcome), None).await;
            }
            Err(error) => {
                publish_reload_feedback(scope, trigger.source(), None, Some(error)).await;
            }
            Ok(None) => {}
        }
        Some(result)
    }
    /// Installs the durable external-ingress latch, drops watcher/signal ingress, and clears
    /// any pending debounce deadline without waiting on admitted reloads (`CFG-API-07`).
    ///
    /// Programmatic `ConfigReloader::reload_now()` admission stays open until
    /// [`Self::drain_observers`] seals it.
    fn stop_external_ingress(&self) {
        {
            let mut state = lock(&self.state);
            state.external_ingress_closed = true;
            state.debounce_deadline = None;
            let watcher = state.watcher.take();
            drop(state);
            drop(watcher);
        }
        self.mark_debounce_scheduled(false);
        // Wake the run loop so it drops the signal receiver promptly even when it is otherwise
        // idle; the latch (not this notification) is what refuses external reloads.
        self.ingress.send_replace(true);
    }

    /// Installs the durable programmatic transaction seal and awaits every loader operation
    /// admitted before it, without cancelling any (`CFG-API-07`).
    ///
    /// The seal is linearized with [`Self::admit_programmatic_reload`] under the state lock,
    /// and the external latch already prevents new watcher/SIGHUP/debounce admissions.
    async fn drain_observers(&self) {
        lock(&self.state).reload_gate_closed = true;
        loop {
            let idle = self.reload_idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if lock(&self.state).in_flight_reloads == 0 {
                return;
            }
            idle.await;
        }
    }

    fn external_ingress_closed(&self) -> bool {
        lock(&self.state).external_ingress_closed
    }

    /// Captures startup layers, selects the external file, installs the initial snapshot,
    /// registers validation/restart metadata, and preserves the selected path consistently
    /// across the snapshot, reader, and watcher (`CFG-API-01`, `CFG-API-02`, `CFG-API-06`).
    async fn initialize(&self, scope: &Scope) -> CoreResult<()> {
        let preset_overrides = scope.config().document().clone();
        let preset_defaults = scope
            .service::<PresetDefaults>()
            .map(|service| service.document().clone())
            .unwrap_or_default();
        let context = Arc::new(ConfigResolutionContext::new(environment_home(
            self.environment.as_ref(),
        )));
        let path_selection = resolve_path_selectors(
            self.environment.as_ref(),
            &context,
            &preset_overrides,
            &preset_defaults,
            self.default_file(),
            true,
        )
        .await?;
        let selected_path = path_selection.selected;
        let selected_path_source = path_selection.source;

        {
            let mut state = lock(&self.state);
            state.scope = Some(scope.clone());
            state.resolution_context = Some(Arc::clone(&context));
            state.path = selected_path.as_ref().map(|selected| selected.resolved.clone());
            state.active_selected_path = selected_path.clone();
            state.preset_overrides = preset_overrides;
            state.preset_defaults = preset_defaults;
            state.settings = ConfigLoaderConfig::default();
        }

        let active_path = selected_path.as_ref().map(|selected| selected.resolved.as_path());
        let desired_raw = selected_path.as_ref().map(|selected| selected.raw.as_path());
        let source_observation = match active_path {
            Some(path) => Some(
                observe_document_blocking(path.to_path_buf())
                    .await
                    .map_err(|_| {
                        CoreError::Config(
                            "failed to read the active configuration file".to_string(),
                        )
                    })?,
            ),
            None => None,
        };
        let source_contents = source_observation
            .as_ref()
            .map(|observation| {
                observation.contents().ok_or_else(|| {
                    CoreError::Config(
                        "failed to read the active configuration file".to_string(),
                    )
                })
            })
            .transpose()?;
        let sources = self
            .build_sources(
                active_path,
                desired_raw,
                &BTreeMap::new(),
                source_contents,
                None,
                selected_path_source,
            )
            .await?;
        let accepted_environment = sources.environment;
        let candidate_provenance = sources.provenance;
        let mut merged = sources.document;
        resolve_command_values(&mut merged, self.command_runner.as_ref()).await?;
        let effective_settings = merge::loader_config_from(&merged, &context)?;
        {
            lock(&self.state).settings = effective_settings;
        }

        scope.config_store().replace_initial(merged)?;
        let snapshot = scope.config_store().current();
        {
            let mut state = lock(&self.state);
            state.accepted_source_observation = source_observation;
            state.accepted_environment = accepted_environment;
            state.accepted_desired_path = selected_path;
            state.accepted_path_source = selected_path_source;
            state.accepted_source_generation = 1;
            state.participation = Some(provenance::SnapshotParticipation::from_provenance(
                Arc::clone(&snapshot),
                &candidate_provenance,
            ));
            state.proof = Some(provenance::SnapshotProof::new(snapshot, candidate_provenance));
        }
        self.register_receipt_observer(scope)?;
        let binding_registry =
            scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let binding_owner = bindings::register(&binding_registry, &context)?;
        let validation_registry = Arc::clone(&binding_registry);
        let validation_owner = binding_owner.clone();
        let presentation_owner = binding_owner.clone();
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
                let registry = Arc::clone(&validation_registry);
                let owner = validation_owner.clone();
                Box::pin(async move {
                    Ok::<HookOutcome, CoreError>(validate_loader_config(
                        &registry, &owner, payload,
                    ))
                })
            })?;
        scope.hooks().register(
            &CONFIG_CONTRACT_PRESENTATION,
            0,
            move |_scope, payload| {
                let owner = presentation_owner.clone();
                Box::pin(async move {
                    bindings::present(&owner, payload)?;
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            },
        )?;
        let restart_path = ConfigPath::new([NAMESPACE, "path"])?;
        scope
            .config_store()
            .declare_restart_required_with_comparator(
                restart_path,
                PATH_COMPARATOR_ID,
                compare_path_setting,
            )?;
        Ok(())
    }

    /// Builds unresolved source and candidate documents, keeping raw command expressions intact.
    async fn build_sources(
        &self,
        active_path: Option<&Path>,
        desired_path: Option<&Path>,
        overlay: &BTreeMap<Vec<String>, toml::Value>,
        source_contents: Option<&str>,
        environment_sample: Option<&merge::EnvironmentSample>,
        selected_path_source: provenance::SourceLayer,
    ) -> CoreResult<transaction::CandidateSources> {
        let (preset_overrides, preset_defaults) = {
            let state = lock(&self.state);
            (
                state.preset_overrides.clone(),
                state.preset_defaults.clone(),
            )
        };

        let source_bytes = match active_path {
            Some(_) => Some(
                source_contents
                    .ok_or_else(|| {
                        CoreError::Config(
                            "failed to read the active configuration file".to_string(),
                        )
                    })?
                    .to_owned(),
            ),
            None => None,
        };

        let mut source = ConfigDocument::new();
        let mut provenance = provenance::CandidateProvenance::default();
        provenance.merge_layer(&preset_defaults, provenance::SourceLayer::PresetDefault);
        merge::merge_document(&mut source, preset_defaults);

        if let Some(contents) = source_bytes.as_deref() {
            let from_file = merge::parse_toml_document(contents).map_err(|_| {
                CoreError::Config("invalid TOML in the active configuration file".to_string())
            })?;
            if merge::toml_defines_path(&from_file) {
                return Err(CoreError::Config(format!(
                    "the selected TOML file must not define '{NAMESPACE}.path'"
                )));
            }
            provenance.merge_layer(&from_file, provenance::SourceLayer::File);
            merge::merge_document(&mut source, from_file);
        }

        provenance.merge_layer(
            &preset_overrides,
            provenance::SourceLayer::PresetOverride,
        );
        merge::merge_document(&mut source, preset_overrides.clone());

        // Derive the prefix from file/preset layers before merging env. Environment variables
        // cannot choose which environment variables are read (`CFG-API-02`).
        let env_prefix = merge::env_prefix_from(&source)?;
        let preset_for_mask = preset_overrides.clone();
        let mut higher_sources = preset_overrides;
        let environment = if env_prefix.is_empty() {
            tracing::warn!(
                "'{}.env_prefix' is empty; environment overrides are disabled",
                NAMESPACE
            );
            merge::EnvironmentSample::default()
        } else {
            let mut sample = environment_sample.cloned().unwrap_or_else(|| {
                let mut normal: Vec<(String, String)> = self
                    .environment
                    .prefixed(&env_prefix)
                    .into_iter()
                    .filter(|(name, _)| name != BOOTSTRAP_PATH_ENV)
                    .collect();
                normal.sort_by(|left, right| left.0.cmp(&right.0));
                merge::EnvironmentSample::new(normal, Vec::new())
            });
            if merge::env_attempts_env_prefix_override(sample.variables(), &env_prefix) {
                return Err(CoreError::Config(format!(
                    "environment overrides may not modify '{}.env_prefix'",
                    NAMESPACE
                )));
            }
            if merge::env_attempts_path_override(sample.variables(), &env_prefix) {
                return Err(CoreError::Config(format!(
                    "environment overrides may not modify '{}.path'",
                    NAMESPACE
                )));
            }
            if environment_sample.is_some() {
                merge::apply_env_overrides(&mut source, sample.variables(), &env_prefix);
            } else {
                let assignments = merge::apply_env_overrides_with_assignments(
                    &mut source,
                    sample.variables(),
                    &env_prefix,
                );
                sample = merge::EnvironmentSample::new(
                    sample.variables().to_vec(),
                    assignments,
                );
            }
            merge::apply_env_overrides(
                &mut higher_sources,
                sample.variables(),
                &env_prefix,
            );
            sample
        };
        provenance.apply_environment(environment.variables(), &env_prefix, &source);

        write_selected_path(&mut source, desired_path);
        write_selected_path(&mut higher_sources, desired_path);
        provenance.set_selected_path_source(&source, selected_path_source);
        let mut document = source;
        if !overlay.is_empty() {
            let overlay_document = transaction::overlay_document(overlay)?;
            provenance.merge_layer(
                &overlay_document,
                provenance::SourceLayer::TemporaryOverlay,
            );
            merge::merge_document(&mut document, overlay_document);
        }
        provenance.mark_commands(&document);
        provenance.matches_document(&document);

        Ok(transaction::CandidateSources {
            document,
            higher_sources,
            preset_overrides: preset_for_mask,
            environment,
            provenance,
        })
    }


    async fn desired_path(
        &self,
        context: &ConfigResolutionContext,
    ) -> CoreResult<PathSelection> {
        let (preset_overrides, preset_defaults) = {
            let state = lock(&self.state);
            (
                state.preset_overrides.clone(),
                state.preset_defaults.clone(),
            )
        };
        resolve_path_selectors(
            self.environment.as_ref(),
            context,
            &preset_overrides,
            &preset_defaults,
            self.default_file(),
            false,
        )
        .await
    }

    fn record_accepted_source(
        &self,
        scope: &Scope,
        context: &ConfigResolutionContext,
        source_observation: Option<persistence::FileObservation>,
        environment: merge::EnvironmentSample,
        desired_path: Option<SelectedPath>,
        path_source: provenance::SourceLayer,
    ) {
        let settings = merge::loader_config_from(scope.config().document(), context).ok();
        let mut state = lock(&self.state);
        let changed = state.accepted_source_observation != source_observation
            || state.accepted_environment != environment
            || state.accepted_desired_path != desired_path
            || state.accepted_path_source != path_source;
        if changed {
            state.accepted_source_generation =
                state.accepted_source_generation.wrapping_add(1);
            state.own_published_source = None;
            state.pending_save = None;
        }
        state.save_receipts.reconcile_source(source_observation.as_ref());
        state.accepted_source_observation = source_observation;
        state.accepted_environment = environment;
        state.accepted_desired_path = desired_path;
        state.accepted_path_source = path_source;
        if let Some(settings) = settings {
            state.settings = settings;
        }
    }

    /// Resolves sources and commits them through Core while retaining their raw provenance.
    async fn reload_and_report(
        &self,
        scope: &Scope,
        trigger: ReloadTrigger,
        permit: ReloadPermit,
        mut terminal_failure: Option<&mut SafeReloadFailure>,
    ) -> CoreResult<Option<ConfigReloadOutcome>> {
        let transaction = Arc::clone(&self.transaction).lock_owned().await;
        let context = match self.resolution_context() {
            Ok(context) => context,
            Err(error) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Unavailable);
                return Err(error);
            }
        };
        let (active_path, overlay) = {
            let state = lock(&self.state);
            (state.path.clone(), state.overlay.clone())
        };

        let path_selection = match self.desired_path(&context).await {
            Ok(path) => path,
            Err(error) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                let reason = error.to_string();
                tracing::warn!(reason = %reason, "configuration selector resolution failed");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let desired_path = path_selection.selected;
        let desired_path_source = path_selection.source;

        let (source_observation, _permit, _transaction) = match active_path.as_deref() {
            Some(path) => match observe_document_owned(
                path.to_path_buf(),
                permit,
                transaction,
            )
            .await
            {
                Ok((Ok(observation), permit, transaction)) => {
                    (Some(observation), permit, transaction)
                }
                Ok((Err(_), permit, transaction)) => {
                    set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                    let _permit = permit;
                    let _transaction = transaction;
                    let reason = "failed to read the active configuration file".to_string();
                    tracing::warn!(reason = %reason, "configuration reload failed");
                    self.publish_failure(scope, &reason).await;
                    return Err(CoreError::ConfigReloadRejected { reason });
                }
                Err(_) => {
                    set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                    let reason = "failed to read the active configuration file".to_string();
                    tracing::warn!(reason = %reason, "configuration reload failed");
                    self.publish_failure(scope, &reason).await;
                    return Err(CoreError::ConfigReloadRejected { reason });
                }
            },
            None => (None, permit, transaction),
        };
        let source_contents = match source_observation.as_ref() {
            Some(observation) => match observation.contents() {
                Some(contents) => Some(contents),
                None => {
                    let reason = "failed to read the active configuration file".to_string();
                    set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                    tracing::warn!(reason = %reason, "configuration reload failed");
                    self.publish_failure(scope, &reason).await;
                    return Err(CoreError::ConfigReloadRejected { reason });
                }
            },
            None => None,
        };

        if trigger == ReloadTrigger::Watcher {
            let mut state = lock(&self.state);
            let published_matches = state.own_published_source.as_ref().is_some_and(|owned| {
                owned.accepted_source_generation == state.accepted_source_generation
                    && source_observation
                        .as_ref()
                        .and_then(persistence::FileObservation::regular_bytes)
                        == Some(owned.bytes.as_slice())
            });
            if published_matches {
                return Ok(None);
            }
            if state.own_published_source.is_some() {
                state.own_published_source = None;
            }
        }

        let sources = match self
            .build_sources(
                active_path.as_deref(),
                desired_path.as_ref().map(|selected| selected.raw.as_path()),
                &overlay,
                source_contents,
                None,
                desired_path_source,
            )
            .await
        {
            Ok(sources) => sources,
            Err(error) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                let reason = error.to_string();
                tracing::warn!(reason = %reason, "configuration reload failed");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let environment = sources.environment;
        let candidate_provenance = sources.provenance;
        let mut candidate = sources.document;
        if let Err(error) = resolve_command_values(&mut candidate, self.command_runner.as_ref()).await
        {
            set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
            let reason = error.to_string();
            tracing::warn!(reason = %reason, "configuration reload failed");
            self.publish_failure(scope, &reason).await;
            return Err(CoreError::ConfigReloadRejected { reason });
        }
        match self.propose_attested(scope, candidate, candidate_provenance).await {
            Ok(outcome) => {
                self.record_accepted_source(
                    scope,
                    &context,
                    source_observation,
                    environment,
                    desired_path,
                    desired_path_source,
                );
                tracing::debug!(
                    version = outcome.version,
                    pending = outcome.pending_paths.len(),
                    "configuration snapshot reloaded"
                );
                Ok(Some(outcome))
            }
            Err(error) => {
                set_terminal_failure(&mut terminal_failure, safe_reload_failure(&error));
                tracing::warn!(%error, "configuration reload rejected by validation");
                Err(error)
            }
        }
    }

    async fn reload_now_with_failure(
        &self,
        terminal_failure: &mut SafeReloadFailure,
    ) -> CoreResult<ConfigReloadOutcome> {
        let permit = self.admit_programmatic_reload().ok_or_else(|| {
            *terminal_failure = SafeReloadFailure::Cancelled;
            CoreError::Cancelled
        })?;
        let scope = match lock(&self.state).scope.clone() {
            Some(scope) => scope,
            None => {
                *terminal_failure = SafeReloadFailure::Unavailable;
                return Err(CoreError::Config(format!(
                    "'{NAMESPACE}' has not been initialized"
                )));
            }
        };
        match self
            .reload_and_report(
                &scope,
                ReloadTrigger::Manual,
                permit,
                Some(terminal_failure),
            )
            .await?
        {
            Some(outcome) => Ok(outcome),
            None => {
                *terminal_failure = SafeReloadFailure::Other;
                Err(CoreError::Config(
                    "manual configuration reload was skipped".to_string(),
                ))
            }
        }
    }

    fn default_file(&self) -> Option<&Path> {
        #[cfg(test)]
        if let Some(path) = self.default_config_file.as_deref() {
            return Some(path);
        }
        None
    }

    async fn publish_failure(&self, scope: &Scope, reason: &str) {
        let event = ConfigReloadFailedEvent {
            active_version: scope.config().version(),
            reason: reason.to_string(),
        };
        if let Err(error) = scope
            .event_bus()
            .publish(&TOPIC_CONFIG_RELOAD_FAILED, scope, EVENT_SOURCE, None, event)
            .await
        {
            tracing::warn!(%error, "failed to publish config.reload.failed");
        }
    }

    fn start_watcher(
        &self,
        target: Option<&Path>,
    ) -> Option<mpsc::UnboundedReceiver<notify::Result<notify::Event>>> {
        let target = target?;
        // Installation and the external-ingress latch share one critical section, so
        // `StopIngress` never returns while a fresh native watcher is being installed
        // (`CFG-API-07`).
        let mut state = lock(&self.state);
        if state.external_ingress_closed {
            return None;
        }
        let watch::StartedWatcher { watcher, events } = match watch::start(target) {
            Some(started) => started,
            None => {
                tracing::warn!(
                    path = %target.display(),
                    "failed to start the configuration watcher; manual reloads remain available"
                );
                return None;
            }
        };
        state.watcher = Some(watcher);
        drop(state);
        Some(events)
    }

    fn stop_watcher(&self) {
        let watcher = lock(&self.state).watcher.take();
        drop(watcher);
    }

    /// Releases the watcher and retained root scope on shutdown, breaking the service/scope
    /// reference cycle once reloads are no longer meaningful.
    fn shutdown_cleanup(&self) {
        let (watcher, scope) = {
            let mut state = lock(&self.state);
            (state.watcher.take(), state.scope.take())
        };
        drop(watcher);
        drop(scope);
    }

    #[cfg(test)]
    fn take_test_signals(&self) -> Option<mpsc::UnboundedReceiver<()>> {
        lock(&self.test_signals).take()
    }

    #[cfg(not(test))]
    fn take_test_signals(&self) -> Option<mpsc::UnboundedReceiver<()>> {
        None
    }

    #[cfg(test)]
    fn mark_debounce_scheduled(&self, scheduled: bool) {
        self.debounce_scheduled.store(scheduled, Ordering::SeqCst);
    }

    #[cfg(not(test))]
    fn mark_debounce_scheduled(&self, _scheduled: bool) {}

    /// Runs the debounced native watcher, manual/SIGHUP trigger, configuration-change observer,
    /// and cancellation loop (`CFG-API-04`, `CFG-API-05`). Reload errors never terminate the
    /// watcher (`CFG-EXC-03`).
    async fn run_loop(&self, scope: Scope) -> CoreResult<()> {
        let context = self.resolution_context()?;
        let (target, mut settings) = {
            let state = lock(&self.state);
            (state.path.clone(), state.settings.clone())
        };
        if let Ok(current) = merge::loader_config_from(scope.config().document(), &context) {
            settings = current;
        }

        let mut config_changes = scope.config_store().subscribe();
        let mut ingress = self.ingress.subscribe();
        let sealed = *ingress.borrow();
        let mut watch_enabled = settings.watch_enabled && !sealed;
        let mut debounce = Duration::from_millis(settings.debounce_ms.max(MIN_DEBOUNCE_MS));
        let mut watcher_receiver = if watch_enabled {
            self.start_watcher(target.as_deref())
        } else {
            None
        };

        let mut signal_receiver = if sealed { None } else { self.take_test_signals() };
        if signal_receiver.is_none() && !sealed {
            signal_receiver = watch::spawn_hangup_listener(&scope);
        }

        #[cfg(test)]
        self.run_ready.notify_one();

        loop {
            if scope.cancellation().is_cancelled() {
                break;
            }
            tokio::select! {
                _ = scope.cancellation().cancelled() => break,
                changed = ingress.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let _ = ingress.borrow_and_update();
                    // The durable latch may have been installed while this branch was queued:
                    // drop every ingress source and pending debounce without reloading.
                    lock(&self.state).debounce_deadline = None;
                    self.mark_debounce_scheduled(false);
                    watch_enabled = false;
                    watcher_receiver = None;
                    signal_receiver = None;
                    self.stop_watcher();
                }
                changed = config_changes.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    if let Ok(settings) =
                        merge::loader_config_from(scope.config().document(), &context)
                    {
                        debounce = Duration::from_millis(
                            settings.debounce_ms.max(MIN_DEBOUNCE_MS)
                        );
                        watch_enabled = settings.watch_enabled && !self.external_ingress_closed();
                        if !watch_enabled {
                            self.stop_watcher();
                            watcher_receiver = None;
                            lock(&self.state).debounce_deadline = None;
                            self.mark_debounce_scheduled(false);
                        } else if watcher_receiver.is_none() {
                            // `start_watcher` refuses once the latch is installed, so a late
                            // hot `watch_enabled = true` cannot revive filesystem ingress.
                            watcher_receiver = self.start_watcher(target.as_deref());
                        }
                        lock(&self.state).settings = settings;
                    }
                }
                received = watch::next_signal(&mut signal_receiver) => {
                    if received {
                        lock(&self.state).debounce_deadline = None;
                        self.mark_debounce_scheduled(false);
                        let _ = self
                            .reload_if_admitted(&scope, ReloadTrigger::Signal)
                            .await;
                    }
                }
                event = watch::next_watch_event(&mut watcher_receiver) => {
                    match event {
                        None => {}
                        Some(Ok(event)) => {
                            if watch_enabled && watch::event_targets_file(&event, target.as_deref()) {
                                match Instant::now().checked_add(debounce) {
                                    Some(next) => {
                                        // Scheduling and the external-ingress latch share one
                                        // critical section so no deadline is created after
                                        // sealing.
                                        let mut state = lock(&self.state);
                                        if !state.external_ingress_closed {
                                            state.debounce_deadline = Some(next);
                                            self.mark_debounce_scheduled(true);
                                        }
                                    }
                                    None => tracing::warn!(
                                        "configured debounce window is too large to schedule"
                                    ),
                                }
                            }
                        }
                        Some(Err(error)) => {
                            tracing::warn!(%error, "configuration file watcher error");
                        }
                    }
                }
                _ = watch::wait_deadline(lock(&self.state).debounce_deadline) => {
                    if lock(&self.state).debounce_deadline.take().is_some() {
                        self.mark_debounce_scheduled(false);
                        let _ = self
                            .reload_if_admitted(&scope, ReloadTrigger::Watcher)
                            .await;
                    }
                }
            }
        }

        self.stop_watcher();
        lock(&self.state).debounce_deadline = None;
        self.mark_debounce_scheduled(false);
        Ok(())
    }
}

#[async_trait]
impl ConfigReloader for LoaderCore {
    /// Triggers an immediate disk + environment reload through the registered root service
    /// (`CFG-API-03`, `CFG-ACC-04`). It stays admitted after `StopIngress` (the
    /// trusted-producer drain window) and fails with `CoreError::Cancelled` only once
    /// `DrainObservers` has sealed the programmatic gate, before touching files, environment,
    /// or configuration state (`CFG-API-07`).
    async fn reload_now(&self) -> CoreResult<ConfigReloadOutcome> {
        let permit = self
            .admit_programmatic_reload()
            .ok_or(CoreError::Cancelled)?;
        let scope = lock(&self.state)
            .scope
            .clone()
            .ok_or_else(|| {
                CoreError::Config(format!("'{NAMESPACE}' has not been initialized"))
            })?;
        let result = match self
            .reload_and_report(&scope, ReloadTrigger::Manual, permit, None)
            .await
        {
            Ok(Some(outcome)) => Ok(outcome),
            Ok(None) => Err(CoreError::Config(
                "manual configuration reload was skipped".to_string(),
            )),
            Err(error) => Err(error),
        };
        match &result {
            Ok(outcome) => {
                publish_reload_feedback(
                    &scope,
                    OperationSource::Internal,
                    Some(outcome),
                    None,
                )
                .await;
            }
            Err(error) => {
                publish_reload_feedback(
                    &scope,
                    OperationSource::Internal,
                    None,
                    Some(error),
                )
                .await;
            }
        }
        result
    }
}

struct OperationReloadService {
    core: Arc<LoaderCore>,
    scope: Scope,
}

#[async_trait]
impl OperationReloader for OperationReloadService {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> CoreResult<OperationResult<ConfigReloadOutcome>> {
        let core = Arc::clone(&self.core);
        let scope = self.scope.clone();

        tokio::spawn(async move {
            let operation_id = operation.operation_id().clone();
            let reload = tokio::spawn(async move {
                let mut terminal_failure = SafeReloadFailure::Other;
                let result = core.reload_now_with_failure(&mut terminal_failure).await;
                (result, terminal_failure)
            });
            let (result, terminal_failure) = match reload.await {
                Ok(result) => result,
                Err(_) => (
                    Err(CoreError::External {
                        extension: NAMESPACE.to_string(),
                        message: "configuration reload task failed".to_string(),
                    }),
                    SafeReloadFailure::Other,
                ),
            };

            let (terminal_status, version) = match &result {
                Ok(outcome) => match outcome.status {
                    ConfigReloadStatus::Applied => {
                        (ReloadTerminalStatus::Applied, Some(outcome.version))
                    }
                    ConfigReloadStatus::Partial => {
                        (ReloadTerminalStatus::Partial, Some(outcome.version))
                    }
                    ConfigReloadStatus::Unchanged => {
                        (ReloadTerminalStatus::Unchanged, Some(outcome.version))
                    }
                },
                Err(CoreError::ConfigObserverPanicked { version, .. }) => (
                    ReloadTerminalStatus::Failed(SafeReloadFailure::ObserverPanicked),
                    Some(*version),
                ),
                Err(CoreError::Cancelled) => (
                    ReloadTerminalStatus::Failed(SafeReloadFailure::Cancelled),
                    None,
                ),
                Err(CoreError::ConfigStoreNotReady) => (
                    ReloadTerminalStatus::Failed(SafeReloadFailure::Unavailable),
                    None,
                ),
                Err(_) => (ReloadTerminalStatus::Failed(terminal_failure), None),
            };
            let (activity_status, content) = reload_result_feedback(&result);
            let _ = operation.notify_reload_terminal(terminal_status, version);
            if let Some(completion) = operation.take_completion() {
                // CFG-API-03, PROTO-API-12: keep the operation-message kind explicit.
                let (message, event) = completion.into_message_and_event(
                    "config.reload".to_string(),
                    activity_status,
                    None,
                    operation_message_kinds::CONFIG_RELOAD,
                    content,
                );
                publish_operation_message(&scope, message).await;
                if let Err(error) = scope
                    .event_bus()
                    .publish(&topics::ACTIVITY_COMPLETED, &scope, EVENT_SOURCE, None, event)
                    .await
                {
                    tracing::warn!(%error, "failed to publish configuration reload activity completion");
                }
            }

            result.map(|outcome| OperationResult {
                operation_id,
                outcome,
            })
        })
        .await
        .map_err(|_| CoreError::External {
            extension: NAMESPACE.to_string(),
            message: "configuration reload task failed".to_string(),
        })?
    }
}

struct ReloadCommand {
    spec: CommandSpec,
}

impl ReloadCommand {
    fn new() -> Self {
        Self {
            spec: reload_command_spec(),
        }
    }
}

#[async_trait]
impl SharedCommand for ReloadCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Action
    }

    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::OperationMessage
    }

    fn terminal(&self, _: &CommandInvocation) -> CommandTerminal {
        CommandTerminal::Reload
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _ctx: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = operation.ok_or_else(|| {
            CoreError::Config("reload command requires an operation context".to_string())
        })?;
        let reloader = scope.service::<dyn OperationReloader>().ok_or(
            CoreError::ServiceMissing(std::any::type_name::<dyn OperationReloader>()),
        )?;
        let result = reloader.reload_operation(operation).await?;
        Ok(CommandOutput {
            content: format_reload_outcome(&result.outcome),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}

fn format_reload_outcome(outcome: &ConfigReloadOutcome) -> String {
    let status = match outcome.status {
        ConfigReloadStatus::Applied => "Applied",
        ConfigReloadStatus::Partial => "Partial",
        ConfigReloadStatus::Unchanged => "Unchanged",
    };
    let mut text = format!("config reloaded: {status} (version {})", outcome.version);
    if !outcome.pending_paths.is_empty() {
        text.push_str("; pending restart-required paths: ");
        for (path_index, path) in outcome.pending_paths.iter().enumerate() {
            if path_index > 0 {
                text.push_str(", ");
            }
            for (segment_index, segment) in path.segments().iter().enumerate() {
                if segment_index > 0 {
                    text.push('.');
                }
                text.push_str(segment);
            }
        }
    }
    text
}

struct ConfigVersionProvider;

impl StatusBarItemProvider for ConfigVersionProvider {
    fn key(&self) -> &'static str {
        "config_version"
    }

    fn value(&self, scope: &Scope, _session_id: Option<&SessionId>) -> Option<String> {
        Some(scope.config().version().to_string())
    }
}

struct ConfigLoaderExtension {
    core: Arc<LoaderCore>,
}

#[async_trait]
impl Extension for ConfigLoaderExtension {
    // Spec: CFG-API-01
    fn name(&self) -> &str {
        NAMESPACE
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &[]
    }

    // Spec: CFG-API-07, CFG-DEC-07
    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    /// `StopIngress` seals watcher/SIGHUP/debounce ingress without waiting on admitted
    /// reloads, `DrainProducers` has no loader producer to drain, and `DrainObservers` seals
    /// reload/editor admission and awaits every previously admitted loader transaction.
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress => self.core.stop_external_ingress(),
            QuiescePhase::DrainProducers => {}
            QuiescePhase::DrainObservers => self.core.drain_observers().await,
        }
        Ok(())
    }

    // Spec: CFG-API-01, CFG-API-02, CFG-API-05, CFG-API-06
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if let Err(error) = self.core.initialize(scope).await {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
        if let Err(error) = editor::register_editor(scope, Arc::clone(&self.core)) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        let core: Arc<LoaderCore> = Arc::clone(&self.core);
        let service: Arc<dyn ConfigReloader> = core;
        if let Err(error) = scope.register_service::<dyn ConfigReloader>(service) {
            self.core.shutdown_cleanup();
            return Err(error);
        }

        let operation_service: Arc<dyn OperationReloader> =
            Arc::new(OperationReloadService {
                core: Arc::clone(&self.core),
                scope: scope.clone(),
            });
        if let Err(error) = scope.register_service::<dyn OperationReloader>(operation_service) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        let registry = scope.get_or_init_service(|| {
            Arc::new(CommandRegistry::default())
        });
        if let Err(error) = register_config_command(&registry) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        if let Err(error) = registry.register(Arc::new(ReloadCommand::new())) {
            self.core.shutdown_cleanup();
            return Err(error);
        }

        let status_registry = scope.get_or_init_service(|| Arc::new(StatusBarRegistry::default()));
        if let Err(error) = status_registry.register(Arc::new(ConfigVersionProvider)) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        Ok(())
    }

    // Spec: CFG-API-01, CFG-API-04, CFG-API-05
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        self.core.run_loop(scope).await
    }

    // Spec: CFG-API-01
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        self.core.shutdown_cleanup();
        Ok(())
    }
}

/// Static factory consumed by `rcode-build` discovery (`BLD-API-01`, `CFG-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(ConfigLoaderExtension {
        core: Arc::new(LoaderCore::new()),
    }))
}

/// Selects the active configuration file from fixed external selectors, then resolves the
/// startup or reload default (`CFG-API-02`).
async fn resolve_path_selectors(
    environment: &dyn Environment,
    context: &ConfigResolutionContext,
    preset_overrides: &ConfigDocument,
    preset_defaults: &ConfigDocument,
    default_file: Option<&Path>,
    create_default_if_missing: bool,
) -> CoreResult<PathSelection> {
    if let Some(path) = selected_environment_path(environment, context, CONFIG_PATH_ENV)? {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::Environment,
        });
    }
    if let Some(path) = selected_environment_path(environment, context, BOOTSTRAP_PATH_ENV)? {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::Environment,
        });
    }
    if let Some(path) = non_empty_path(merge::configured_path_from(preset_overrides, context)?) {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::PresetOverride,
        });
    }
    if let Some(path) = non_empty_path(merge::configured_path_from(preset_defaults, context)?) {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::PresetDefault,
        });
    }

    let default_path = default_file
        .map(Path::to_path_buf)
        .or_else(|| context.home_dir().map(default_config_path));
    let Some(default_path) = default_path else {
        if create_default_if_missing {
            tracing::warn!("default configuration file unavailable: HOME (Unix) or USERPROFILE (Windows) is not set; continuing without a configuration file");
        }
        return Ok(PathSelection {
            selected: None,
            source: provenance::SourceLayer::BuiltInDefault,
        });
    };

    let selected = if create_default_if_missing {
        ensure_default_config_file(&default_path).await.map(selected_default_path)
    } else {
        match tokio::fs::try_exists(&default_path).await {
            Ok(true) => Some(selected_default_path(default_path)),
            Ok(false) => None,
            Err(error) => {
                tracing::debug!(
                    %error,
                    path = %default_path.display(),
                    "unable to probe the default configuration path"
                );
                None
            }
        }
    };
    Ok(PathSelection {
        selected,
        source: provenance::SourceLayer::BuiltInDefault,
    })
}

fn default_config_path(home: &Path) -> PathBuf {
    home.join(DEFAULT_CONFIG_DIR)
        .join(DEFAULT_CONFIG_SUBDIR)
        .join(DEFAULT_CONFIG_FILE)
}

/// The built-in default is already home-joined, so its raw and resolved spellings coincide.
fn selected_default_path(path: PathBuf) -> SelectedPath {
    SelectedPath { resolved: path.clone(), raw: path }
}

/// Samples the injectable home lookup once for the immutable resolution context.
fn environment_home(environment: &dyn Environment) -> Option<PathBuf> {
    environment
        .get(HOME_ENV)
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
}

/// Creates a missing startup default without racing or overwriting another process (`CFG-ACC-10`).
async fn ensure_default_config_file(path: &Path) -> Option<PathBuf> {
    let logged_path = path.to_path_buf();
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || ensure_default_config_file_sync(&path))
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(
                %error,
                path = %logged_path.display(),
                "failed to auto-create default configuration file; continuing without a configuration file"
            );
            None
        })
}

fn ensure_default_config_file_sync(path: &Path) -> Option<PathBuf> {
    match path.try_exists() {
        Ok(true) => return Some(path.to_path_buf()),
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(
                %error,
                path = %path.display(),
                "unable to probe default configuration path; continuing without a configuration file"
            );
            return None;
        }
    }

    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        if let Err(error) = std::fs::create_dir_all(parent) {
            tracing::warn!(
                %error,
                path = %path.display(),
                "failed to auto-create default configuration file; continuing without a configuration file"
            );
            return None;
        }
    }

    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => {
            let write_result = match file.write_all(DEFAULT_CONFIG_TEMPLATE.as_bytes()) {
                Ok(()) => file.flush(),
                Err(error) => Err(error),
            };
            if let Err(error) = write_result {
                tracing::warn!(
                    %error,
                    path = %path.display(),
                    "failed to auto-create default configuration file; continuing without a configuration file"
                );
                drop(file);
                if let Err(cleanup_error) = std::fs::remove_file(path) {
                    tracing::warn!(
                        %cleanup_error,
                        path = %path.display(),
                        "failed to remove incomplete default configuration file"
                    );
                }
                return None;
            }
            Some(path.to_path_buf())
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Some(path.to_path_buf())
        }
        Err(error) => {
            tracing::warn!(
                %error,
                path = %path.display(),
                "failed to auto-create default configuration file; continuing without a configuration file"
            );
            None
        }
    }
}

fn selected_environment_path(
    environment: &dyn Environment,
    context: &ConfigResolutionContext,
    key: &str,
) -> CoreResult<Option<SelectedPath>> {
    let Some(raw) = environment.get(key).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let value = serde_json::Value::String(raw.clone());
    let resolved = merge::resolve_path_value(&value, context)?;
    Ok(Some(SelectedPath { raw: PathBuf::from(raw), resolved }))
}

fn non_empty_path(path: Option<SelectedPath>) -> Option<SelectedPath> {
    path.filter(|path| !path.raw.as_os_str().is_empty())
}

async fn resolve_command_values(
    document: &mut ConfigDocument,
    runner: &dyn CommandRunner,
) -> CoreResult<()> {
    let mut commands = Vec::new();
    let mut path = String::new();
    for (key, value) in document.iter_mut() {
        path.clear();
        path.push_str(key);
        collect_command_values(value, &mut path, &mut commands);
    }

    for (value, path) in commands {
        if let Some(command) = value.strip_prefix('!') {
            if command.trim().is_empty() {
                return Err(CoreError::Config(format!(
                    "empty shell command at configuration path '{path}'"
                )));
            }
            *value = runner.run(command).await.map_err(|_| {
                CoreError::Config(format!(
                    "shell command failed at configuration path '{path}'"
                ))
            })?;
        }
    }

    Ok(())
}

fn collect_command_values<'a>(
    value: &'a mut serde_json::Value,
    path: &mut String,
    commands: &mut Vec<(&'a mut String, String)>,
) {
    if matches!(path.as_str(), "config_loader.path" | "config_loader.env_prefix") {
        return;
    }

    match value {
        serde_json::Value::Object(object) => {
            for (key, value) in object {
                let path_length = path.len();
                path.push('.');
                path.push_str(key);
                collect_command_values(value, path, commands);
                path.truncate(path_length);
            }
        }
        serde_json::Value::Array(array) => {
            for (index, value) in array.iter_mut().enumerate() {
                let path_length = path.len();
                std::fmt::Write::write_fmt(path, format_args!("[{index}]"))
                    .expect("writing an array index to a string cannot fail");
                collect_command_values(value, path, commands);
                path.truncate(path_length);
            }
        }
        serde_json::Value::String(value) => {
            if value.starts_with("\\!") {
                value.remove(0);
            } else if value.starts_with('!') {
                commands.push((value, path.clone()));
            }
        }
        _ => {}
    }
}

/// Writes the selected desired path into the document; lower layers never win (`CFG-API-02`).
fn write_selected_path(document: &mut ConfigDocument, path: Option<&Path>) {
    let section = match document.get_mut(NAMESPACE) {
        Some(serde_json::Value::Object(section)) => section,
        Some(_) => return,
        None => {
            let Some(path) = path else {
                return;
            };
            let mut section = ConfigDocument::new();
            section.insert(
                "path".to_string(),
                serde_json::Value::String(path_string(path)),
            );
            document.insert(NAMESPACE.to_string(), serde_json::Value::Object(section));
            return;
        }
    };

    match path {
        Some(path) => {
            section.insert(
                "path".to_string(),
                serde_json::Value::String(path_string(path)),
            );
        }
        None => {
            section.remove("path");
        }
    }
}

fn path_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Restart-equivalence for `["config_loader", "path"]` under the `ConfigLoaderConfig` schema.
///
/// An omitted value and an explicit `null` both normalize to no path, while a present string
/// compares as a lexical `Path` (component-wise, including redundant separators). Values are
/// borrowed from the documents and never resolved against the filesystem (`CFG-API-05`,
/// `CFG-DEC-06`).
fn compare_path_setting(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(normalized_path(active, path.segments())? == normalized_path(desired, path.segments())?)
}

/// Normalizes one document's value at `segments` to an optional lexical path.
///
/// A malformed value is rejected value-free; normal reload validation rejects the candidate
/// before any comparator runs (`CFG-API-02`, `CORE-INV-07`).
fn normalized_path<'a>(
    document: &'a ConfigDocument,
    segments: &[String],
) -> CoreResult<Option<&'a Path>> {
    let Some((first, rest)) = segments.split_first() else {
        return Err(CoreError::Config(
            "restart-required path must not be empty".to_string(),
        ));
    };
    let Some(section) = document.get(first) else {
        return Ok(None);
    };
    if !section.is_object() {
        return Err(CoreError::Config(format!(
            "invalid '{NAMESPACE}.path' configuration"
        )));
    }
    let mut value = Some(section);
    for segment in rest {
        value = value.and_then(|value| value.get(segment.as_str()));
    }
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(path)) => {
            merge::validate_path_shape(path)?;
            Ok(Some(Path::new(path)))
        }
        Some(_) => Err(CoreError::Config(format!(
            "invalid '{}.path' configuration: expected a string",
            NAMESPACE
        ))),
    }
}


/// Startup and reload validator for the owning namespace (`CFG-API-02`, `CFG-API-05`).
///
/// Side-effect-free and value-free: it neither reads files nor mutates loader state, and its
/// rejection reasons never echo configuration values.
fn validate_loader_config(
    registry: &BindingRegistry,
    owner: &OwnerRegistration,
    payload: &mut ConfigValidationPayload,
) -> HookOutcome {
    let graph = match registry.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.to_string());
            return HookOutcome::ShortCircuit;
        }
    };
    let evaluation = match owner.evaluation(&graph, Arc::clone(&payload.candidate)) {
        Ok(evaluation) => evaluation,
        Err(_) => {
            payload.rejection_reason =
                Some("config_loader binding evaluation failed".to_string());
            return HookOutcome::ShortCircuit;
        }
    };

    if evaluation.get(&bindings::PATH_VALUE).is_err()
        || evaluation.get(&bindings::WATCH_ENABLED_VALUE).is_err()
        || evaluation.get(&bindings::ENV_PREFIX_VALUE).is_err()
    {
        payload.rejection_reason =
            Some("invalid 'config_loader' configuration".to_string());
        return HookOutcome::ShortCircuit;
    }
    let debounce_ms = match evaluation.get(&bindings::DEBOUNCE_MS_VALUE) {
        Ok(value) => *value,
        Err(_) => {
            payload.rejection_reason =
                Some("invalid 'config_loader' configuration".to_string());
            return HookOutcome::ShortCircuit;
        }
    };
    if debounce_ms < MIN_DEBOUNCE_MS {
        payload.rejection_reason = Some(format!(
            "'{NAMESPACE}.debounce_ms' must be at least {MIN_DEBOUNCE_MS}ms"
        ));
        return HookOutcome::ShortCircuit;
    }
    HookOutcome::Continue
}

/// Recovers from poisoned locks: no loader invariant can be left half-updated by a panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
