//! Layered TOML/environment configuration loading and debounced atomic hot reload.
//!
//! The loader is schema-agnostic (`CFG-EXC-01`): it discovers a TOML file through fixed
//! external selectors, merges preset defaults, preset overrides, and configured environment
//! overrides, installs the initial snapshot through `ConfigSourceAuthority::replace_initial`, and
//! drives native filesystem, `SIGHUP`, and programmatic reloads through the core two-phase
//! transaction (`CFG-API-01..07`, `CFG-EXC-02..04`, `CTR-INV-04`, `CTR-INV-06`, `CTR-INV-07`).
//! Configuration is startup-derived and never persisted; `StopIngress` seals watcher,
//! SIGHUP, and debounce ingress while manual reload and editor operations stay admitted through
//! `DrainProducers`, and `DrainObservers` seals that gate and drains every previously admitted
//! loader transaction before graceful drain completes (`CFG-API-07`, `CFG-DEC-07`).

#![forbid(unsafe_code)]

mod config_skill;
mod editor;
mod editor_read;
mod provenance;
mod merge;
mod bindings;
mod persistence;
mod transaction;
mod watch;
mod command_cache;
mod override_warning;
mod overrides;
mod runtime;
mod lower;
mod virtual_files;
pub(crate) mod workspace;

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath,
    ConfigReloadFailedEvent, ConfigReloadOutcome, ConfigReloader, ConfigResolutionContext,
    ConfigSourceAuthority, ConfigValidationPayload, CoreError, CoreResult, Extension,
    ConfigReloadStatus, HookOutcome, PathExpansion, PathResolver, QuiescePhase, Scope,
    HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOAD_FAILED,
};
use rcode_core::{PreparedSources, SourceInputs, SourcePass};
use rcode_config_contract::{
    install_override_sink, ConfigOverrideSink, LowerConfig, OverrideOp,
};
use overrides::Overrides;
use rcode_config_contract::{BindingRegistry, OwnerRegistration, CONFIG_CONTRACT_PRESENTATION};
use rcode_protocol::{
    operation_message_kinds, topics, ActivityStatus, DataRoot, OperationContext,
    OperationIdIssuer, OperationMessage, OperationReloader, OperationResult, OperationSource,
    ReloadTerminalStatus, SafeReloadFailure, StatusBarItemProvider, StatusBarRegistry,
    StatusDisplayInput, StatusValueDemand, StatusValueKind, StatusVariableDeclaration,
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
/// Default configuration subtree and file beneath the active `DataRoot` (`CFG-API-02`, `CFG-ACC-10`).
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

/// Builds one value-free owner diagnostic with static labels and guidance (`CTR-API-05`).
fn loader_diagnostic(
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, code, guidance)
}

/// Strips exactly one leading backslash from an escaped `!` literal (`CFG-API-02`).
///
/// Every decoded string starting with one or more backslashes immediately followed by `!`
/// is an escaped literal; one leading backslash is removed and every other string is left
/// byte-identical. Returns whether a literal escape was stripped.
fn strip_escaped_command_literal(value: &mut String) -> bool {
    let bytes = value.as_bytes();
    let backslashes = bytes.iter().take_while(|byte| **byte == b'\\').count();
    if backslashes == 0 || bytes.get(backslashes) != Some(&b'!') {
        return false;
    }
    value.remove(0);
    true
}

/// Raw selector spelling plus its statically resolved reader/watcher path.
///
/// The raw value remains the only one written into snapshots and compared for restart
/// equivalence; `resolved` never replaces raw documents (`CFG-API-05`).
#[derive(Debug, Clone)]
pub(crate) struct SelectedPath {
    pub(crate) raw: PathBuf,
    pub(crate) resolved: PathBuf,
}

impl PartialEq for SelectedPath {
    fn eq(&self, other: &Self) -> bool {
        self.raw.as_os_str() == other.raw.as_os_str() && self.resolved == other.resolved
    }
}

impl Eq for SelectedPath {}
struct PathSelection {
    selected: Option<SelectedPath>,
    source: provenance::SourceLayer,
    source_label: &'static str,
}

/// Typed, value-free selector failure retaining its static selector label.
struct SelectorFailure {
    diagnostic: ConfigDiagnostic,
    source_label: &'static str,
}

/// Startup source failure paired with the static report labels used by source inputs.
struct StartupFailure {
    core: CoreError,
    field: Option<&'static str>,
    reason: &'static str,
}

struct LowerSources {
    preset_defaults: Option<Arc<ConfigDocument>>,
    toml: Option<Arc<ConfigDocument>>,
    preset_initial: Arc<ConfigDocument>,
    environment: merge::EnvironmentSample,
    environment_layer: lower::EnvironmentLayer,
    env_prefix: String,
    lower_config: Arc<LowerConfig>,
}

struct StartupSourceCapture {
    context: Arc<ConfigResolutionContext>,
    path_selection: PathSelection,
    source_observation: Option<persistence::FileObservation>,
    lower_sources: Arc<LowerSources>,
    data_root: Option<Arc<DataRoot>>,
}

struct StartupSourceInputs {
    captured: Mutex<Option<StartupSourceCapture>>,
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

    /// Runs `command` only if `cutoff` still permits the child-process handoff (`CFG-API-13`).
    /// Real process spawners override this to evaluate `cutoff` immediately before `.spawn()`.
    async fn run_with_cutoff(
        &self,
        command: &str,
        cutoff: &(dyn Fn() -> bool + Send + Sync),
    ) -> CoreResult<String> {
        if !cutoff() {
            return Err(command_cache::command_cutoff_error());
        }
        self.run(command).await
    }
}

struct ShellCommandRunner;

#[async_trait]
impl CommandRunner for ShellCommandRunner {
    async fn run(&self, command: &str) -> CoreResult<String> {
        self.run_with_cutoff(command, &|| true).await
    }

    async fn run_with_cutoff(
        &self,
        command: &str,
        cutoff: &(dyn Fn() -> bool + Send + Sync),
    ) -> CoreResult<String> {
        if command.trim().is_empty() {
            return Err(CoreError::Config(
                "shell command must not be empty; provide a non-empty shell command"
                    .to_string(),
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

        process
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        if !cutoff() {
            return Err(command_cache::command_cutoff_error());
        }

        let child = process
            .spawn()
            .map_err(|_| {
                CoreError::Config(
                    "failed to start shell command; ensure the platform shell is available"
                        .to_string(),
                )
            })?;
        let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
            .await
            .map_err(|_| {
                CoreError::Config(
                    "shell command timed out after 10s; make the command finish promptly"
                        .to_string(),
                )
            })?
            .map_err(|_| {
                CoreError::Config(
                    "failed to collect shell command output; check that the shell process can run"
                        .to_string(),
                )
            })?;

        if !output.status.success() {
            return Err(CoreError::Config(
                "shell command exited with a non-zero status; fix the command or replace it with a literal value"
                    .to_string(),
            ));
        }

        let mut output = String::from_utf8(output.stdout)
            .map_err(|_| {
                CoreError::Config(
                    "shell command output is not valid UTF-8; make the command emit UTF-8 text"
                        .to_string(),
                )
            })?;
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
    /// Private source/editor submission authority bound once before initialization
    /// (`CORE-API-07`, `CFG-API-10`).
    source_authority: Option<ConfigSourceAuthority>,
    /// Immutable home facts sampled once during `init` and shared with validation/reloads.
    resolution_context: Option<Arc<ConfigResolutionContext>>,
    /// Immutable `DataRoot` captured once during `prepare_source_inputs` for every reload
    /// (`PROTO-API-15`, `CFG-API-02`).
    data_root: Option<Arc<DataRoot>>,
    /// Resolved active file; fixed for the process lifetime of the extension.
    path: Option<PathBuf>,
    /// Raw and resolved selector identity for the active file, independent of pending selectors.
    active_selected_path: Option<SelectedPath>,
    preset_overrides: Arc<ConfigDocument>,
    /// PresetDefaults document captured once; reapplied on every reload.
    preset_defaults: Option<Arc<ConfigDocument>>,
    /// Latest accepted parsed lower source bundle shared with runtime readers.
    accepted_lower_sources: Option<Arc<LowerSources>>,
    /// Accepted owner-bound extension override contributions.
    extension_overrides: Overrides,
    /// Accepted extension contribution generation used to invalidate editor save plans.
    accepted_extension_generation: u64,
    /// Private command results reusable only for accepted runtime override candidates.
    command_resolution_cache: Arc<command_cache::CommandResolutionCache>,
    /// Startup conflict warning is deferred until `run`, after frontend subscriptions exist.
    startup_override_conflicts: Vec<String>,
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
    /// Stable per-accepted-epoch opaque tokens for the `config://` provider (`CFG-API-11`).
    virtual_files: virtual_files::VirtualFileTokenCache,
    /// Retained built-in configuration skill source token (`CFG-API-12`).
    config_skill: Option<config_skill::RegisteredSkillSource>,
    /// Isolated per-workspace projections, leases, watchers, and project `Temp` buckets
    /// (`CFG-API-13`, `CQC-API-05`).
    workspace: workspace::WorkspaceManager,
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
fn startup_selector_error(failure: &SelectorFailure) -> CoreError {
    CoreError::Config(format!(
        "startup selector '{}' for field '{NAMESPACE}.path' is invalid: {}",
        failure.source_label,
        failure.diagnostic.guidance()
    ))
}

const STARTUP_FILE_READ_GUIDANCE: &str =
    "the selected configuration file could not be read; check that it exists and is readable";

fn startup_file_error(source: &'static str) -> CoreError {
    CoreError::Config(format!(
        "startup source selected by {source} for field '{NAMESPACE}.path': {STARTUP_FILE_READ_GUIDANCE}"
    ))
}

fn startup_report_field(field: &'static str) -> Option<&'static str> {
    match field {
        "path" => Some("config_loader.path"),
        "watch_enabled" => Some("config_loader.watch_enabled"),
        "debounce_ms" => Some("config_loader.debounce_ms"),
        "env_prefix" => Some("config_loader.env_prefix"),
        _ => None,
    }
}

fn extension_override_failure(
    phase: &'static str,
    source: &str,
    error: &CoreError,
) -> String {
    let reason = match error {
        CoreError::Config(reason) if reason.contains("cannot modify config_loader.path") => {
            "extension overrides cannot modify field config_loader.path; use RCODE_CONFIG or preset selectors instead"
        }
        CoreError::Config(reason) if reason.contains("cannot modify config_loader.env_prefix") => {
            "extension overrides cannot modify field config_loader.env_prefix; configure it in TOML or preset configuration"
        }
        CoreError::Config(reason) if reason.contains("cannot replace config_loader") => {
            "extension overrides cannot replace the config_loader section; set ordinary child fields instead"
        }
        CoreError::Config(reason) if reason.contains("invalid extension override path") => {
            "an extension override field path is invalid; use non-empty public key segments without control characters"
        }
        CoreError::Config(reason) if reason.contains("restart-required") => {
            "extension overrides cannot modify restart-required configuration fields after startup; omit those paths from the runtime batch"
        }
        CoreError::Config(reason) if reason.contains("invalid extension override") => {
            "an extension override is invalid; use plain data values without executable commands"
        }
        CoreError::LimitExceeded { resource, .. } if resource == "extension override paths" => {
            "the extension override path limit was exceeded; reduce the number or total length of override paths"
        }
        _ => "extension owner override preparation failed; check the contributing extension's override batch",
    };
    format!("{phase} extension owner '{source}' override source failed: {reason}")
}

fn startup_source_failure(source: &'static str, diagnostic: &ConfigDiagnostic) -> CoreError {
    CoreError::Config(format!(
        "startup source selected by {source}: {diagnostic}"
    ))
}

fn startup_field_error(diagnostic: ConfigDiagnostic) -> CoreError {
    CoreError::Config(format!("startup configuration field: {diagnostic}"))
}

fn active_file_read_diagnostic() -> ConfigDiagnostic {
    loader_diagnostic(
        "path",
        "read",
        "ensure the active configuration file exists and is readable, then retry the reload",
    )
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
struct PreparedOverrideOutcome {
    changed: bool,
    restart_rejected: bool,
}

struct OverrideFailure {
    owner: String,
    error: CoreError,
}

fn override_failure_diagnostic(failure: &OverrideFailure) -> ConfigDiagnostic {
    match &failure.error {
        CoreError::LimitExceeded { resource, .. } if resource == "extension override paths" => {
            loader_diagnostic(
                "overrides",
                "limit",
                "reduce the number or total length of extension override paths",
            )
        }
        _ => loader_diagnostic(
            "overrides",
            "invalid",
            "fix the contributing extension override batch; use plain data and leave config_loader selector fields and restart-required fields unchanged",
        ),
    }
}

fn apply_prepared_overrides(
    overrides: &mut Overrides,
    prepared: &PreparedSources,
    restart_paths: Option<&[ConfigPath]>,
) -> Result<PreparedOverrideOutcome, OverrideFailure> {
    let original = overrides.clone();
    let mut restart_rejected = false;
    let staged = prepared.take::<Vec<OverrideOp>>();
    match restart_paths {
        None => {
            for (owner, ops) in staged {
                overrides
                    .apply(&owner, ops)
                    .map_err(|error| OverrideFailure { owner, error })?;
            }
        }
        Some(restart_paths) => {
            // Compare each owner's final raw restart subtrees only after all of its staged
            // batches for this pass are applied, in their original order (`CFG-API-10`).
            let mut grouped: Vec<(String, Vec<Vec<OverrideOp>>)> = Vec::new();
            for (owner, ops) in staged {
                if let Some((_, batches)) = grouped
                    .iter_mut()
                    .find(|(staged_owner, _)| *staged_owner == owner)
                {
                    batches.push(ops);
                } else {
                    grouped.push((owner, vec![ops]));
                }
            }
            for (owner, batches) in grouped {
                let accepted = overrides
                    .apply_repeat_batches(&owner, &batches, restart_paths)
                    .map_err(|error| OverrideFailure {
                        owner: owner.clone(),
                        error,
                    })?;
                if !accepted {
                    restart_rejected = true;
                }
            }
        }
    }
    Ok(PreparedOverrideOutcome {
        changed: *overrides != original,
        restart_rejected,
    })
}

async fn collect_extension_overrides(
    scope: &Scope,
    inputs: SourceInputs,
    mut overrides: Overrides,
    restart_paths: &[ConfigPath],
) -> Result<(Overrides, bool), ConfigDiagnostic> {
    let Some(source_pass) = scope.service::<SourcePass>() else {
        return Ok((overrides, false));
    };
    let prepared = source_pass.collect(scope, inputs).await.map_err(|error| {
        match &error {
            CoreError::LimitExceeded { resource, .. }
                if resource == "extension override paths" =>
            {
                loader_diagnostic(
                    "overrides",
                    "limit",
                    "reduce the number or total length of extension override paths",
                )
            }
            _ => loader_diagnostic(
                "overrides",
                "preparation",
                "configuration source preparation failed; check the contributing extension's override preparation",
            ),
        }
    })?;
    let outcome = apply_prepared_overrides(&mut overrides, &prepared, Some(restart_paths))
        .map_err(|failure| override_failure_diagnostic(&failure))?;
    Ok((overrides, outcome.restart_rejected))
}

async fn publish_operation_message(scope: &Scope, message: OperationMessage) {
    if let Err(_error) = message.publish(scope).await {
        tracing::warn!("failed to publish operation.message");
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
            "Configuration reload cancelled; no configuration changes were applied".to_string(),
        ),
        CoreError::ConfigObserverPanicked { .. } => (
            ActivityStatus::Failed,
            "Configuration reload failed; commit status unknown; restart the application before loading configuration again"
                .to_string(),
        ),
        CoreError::ConfigReloadRejected { reason } => (
            ActivityStatus::Failed,
            format!("Configuration reload failed: {reason}"),
        ),
        CoreError::ConfigStoreNotReady => (
            ActivityStatus::Failed,
            "Configuration reload failed: the configuration store is not ready; wait for startup to complete and retry"
                .to_string(),
        ),
        CoreError::Config(_) => (
            ActivityStatus::Failed,
            "Configuration reload failed: the configuration loader is not ready; initialize rcode before reloading"
                .to_string(),
        ),
        CoreError::External { .. } => (
            ActivityStatus::Failed,
            "Configuration reload failed: the reload task did not complete; retry the reload".to_string(),
        ),
        _ => (
            ActivityStatus::Failed,
            "Configuration reload failed: check the configuration source and retry".to_string(),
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


/// Distinguishes command resolution failures from candidate proposal rejections.
enum CandidateProposalError {
    CommandResolution(command_cache::CommandResolutionFailure),
    Proposal(CoreError),
}
/// Shared loader core: owned by the extension for lifecycle and registered as
/// `Arc<dyn ConfigReloader>` for frontends and user extensions (`CFG-API-03`, `CTR-API-02`).
struct LoaderCore {
    environment: Arc<dyn Environment>,
    command_runner: Arc<dyn CommandRunner>,
    state: Arc<Mutex<LoaderState>>,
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
                source_authority: None,
                resolution_context: None,
                data_root: None,
                path: None,
                active_selected_path: None,
                preset_overrides: Arc::new(ConfigDocument::new()),
                preset_defaults: None,
                accepted_lower_sources: None,
                extension_overrides: Overrides::default(),
                accepted_extension_generation: 0,
                command_resolution_cache: Arc::new(Default::default()),
                startup_override_conflicts: Vec::new(),
                settings: ConfigLoaderConfig::default(),
                watcher: None,
                external_ingress_closed: false,
                reload_gate_closed: false,
                in_flight_reloads: 0,
                overlay: BTreeMap::new(),
                overlay_generation: 0,
                accepted_source_generation: 0,
                accepted_source_observation: None,
                accepted_desired_path: None,
                accepted_path_source: provenance::SourceLayer::BuiltInDefault,
                proof: None,
                participation: None,
                save_receipts: transaction::PublishedSaveReceipts::default(),
                own_published_source: None,
                pending_save: None,
                debounce_deadline: None,
                virtual_files: virtual_files::VirtualFileTokenCache::default(),
                config_skill: None,
                workspace: workspace::WorkspaceManager::default(),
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
            CoreError::Config(format!(
                "'{NAMESPACE}' has not been initialized; initialize rcode before reloading"
            ))
        })
    }
    /// Stores the composition-private source authority exactly once before initialization.
    fn bind_source_authority(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        let mut state = lock(&self.state);
        if state.source_authority.is_some() {
            return Err(CoreError::Config(
                "configuration source authority is already bound; bind it only once during startup"
                    .to_string(),
            ));
        }
        state.source_authority = Some(authority);
        Ok(())
    }
    /// Returns the bound source authority for source and trusted editor proposals.
    fn source_authority(&self) -> CoreResult<ConfigSourceAuthority> {
        lock(&self.state).source_authority.clone().ok_or_else(|| {
            CoreError::Config(
                "configuration source authority is unavailable; bind it during composition before initialization"
                    .to_string(),
            )
        })
    }
    fn accepted_lower_sources(&self) -> Option<Arc<LowerSources>> {
        lock(&self.state).accepted_lower_sources.clone()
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
        let workspace = {
            let mut state = lock(&self.state);
            state.external_ingress_closed = true;
            state.debounce_deadline = None;
            let watcher = state.watcher.take();
            let workspace = state.workspace.clone();
            drop(state);
            drop(watcher);
            workspace
        };
        self.mark_debounce_scheduled(false);
        let handles = workspace.retire_all_and_seal();
        workspace.push_retired_handles(handles);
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
        let workspace = {
            let mut state = lock(&self.state);
            state.reload_gate_closed = true;
            state.workspace.clone()
        };
        let handles = workspace.retire_all_and_seal();
        workspace.push_retired_handles(handles);
        workspace.drain_retired_tasks().await;
        // Wait for any in-flight workspace source transaction to settle before draining
        // read-only observers; sealed rebuilds publish no partial state.
        let transaction = Arc::clone(&self.transaction).lock_owned().await;
        drop(transaction);
        workspace.drain_retired_tasks().await;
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

    /// Selects and reads startup source inputs before any extension source writer runs.
    /// The captured documents and file evidence are consumed later by `initialize`.
    async fn capture_startup_source_inputs(
        &self,
        scope: &Scope,
    ) -> Result<StartupSourceCapture, StartupFailure> {
        let preset_initial = Arc::new(scope.config().document().clone());
        let preset_defaults = scope
            .service::<PresetDefaults>()
            .map(|service| Arc::new(service.document().clone()));
        let empty_defaults = ConfigDocument::new();
        let context = Arc::new(ConfigResolutionContext::new(environment_home(
            self.environment.as_ref(),
        )));
        let data_root = capture_data_root(scope, &context);
        let path_selection = resolve_path_selectors(
            self.environment.as_ref(),
            &context,
            &preset_initial,
            preset_defaults
                .as_deref()
                .unwrap_or(&empty_defaults),
            data_root.as_deref(),
            self.default_file(),
            true,
        )
        .await
        .map_err(|failure| StartupFailure {
            core: startup_selector_error(&failure),
            field: Some("config_loader.path"),
            reason: failure.diagnostic.guidance(),
        })?;
        let source_label = path_selection.source_label;
        let file_failure = || StartupFailure {
            core: startup_file_error(source_label),
            field: Some("config_loader.path"),
            reason: STARTUP_FILE_READ_GUIDANCE,
        };
        let source_observation = match path_selection
            .selected
            .as_ref()
            .map(|selected| selected.resolved.as_path())
        {
            Some(path) => Some(
                observe_document_blocking(path.to_path_buf())
                    .await
                    .map_err(|_| file_failure())?,
            ),
            None => None,
        };
        let source_contents = source_observation
            .as_ref()
            .map(|observation| observation.contents().ok_or_else(|| file_failure()))
            .transpose()?;
        let lower_sources = self
            .capture_lower_sources(
                source_contents,
                Arc::clone(&preset_initial),
                preset_defaults,
                None,
                path_selection.selected.as_ref(),
            )
            .map_err(|diagnostic| StartupFailure {
                core: startup_source_failure(source_label, &diagnostic),
                field: startup_report_field(diagnostic.field()),
                reason: diagnostic.guidance(),
            })?;
        Ok(StartupSourceCapture {
            context,
            path_selection,
            source_observation,
            lower_sources,
            data_root,
        })
    }

    /// Installs the exact source bundle captured before extension writers ran, then registers
    /// validation/restart metadata (`CFG-API-01`, `CFG-API-02`, `CFG-API-06`).
    async fn initialize(&self, scope: &Scope) -> CoreResult<()> {
        let prepared = scope.service::<PreparedSources>().ok_or_else(|| {
            CoreError::Config("'config_loader' startup source inputs are unavailable".to_string())
        })?;
        let startup_inputs = prepared
            .inputs()
            .get::<StartupSourceInputs>()
            .ok_or_else(|| {
                CoreError::Config("'config_loader' startup source inputs are unavailable".to_string())
            })?;
        let captured = lock(&startup_inputs.captured).take().ok_or_else(|| {
            CoreError::Config("'config_loader' startup source inputs were already consumed".to_string())
        })?;
        let mut extension_overrides = Overrides::default();
        let startup_overrides =
            apply_prepared_overrides(&mut extension_overrides, &prepared, None).map_err(
                |failure| {
                    CoreError::Config(extension_override_failure(
                        "startup",
                        &failure.owner,
                        &failure.error,
                    ))
                },
            )?;
        let extension_writes = startup_overrides.changed;
        let StartupSourceCapture {
            context,
            path_selection,
            source_observation,
            lower_sources,
            data_root,
        } = captured;
        let source_label = path_selection.source_label;
        let selected_path = path_selection.selected;
        let selected_path_source = path_selection.source;

        {
            let mut state = lock(&self.state);
            state.scope = Some(scope.clone());
            state.resolution_context = Some(Arc::clone(&context));
            state.data_root = data_root;
            state.path = selected_path.as_ref().map(|selected| selected.resolved.clone());
            state.active_selected_path = selected_path.clone();
            state.preset_overrides = Arc::clone(&lower_sources.preset_initial);
            state.preset_defaults = lower_sources.preset_defaults.clone();
            state.settings = ConfigLoaderConfig::default();
        }

        let sources = self
            .build_candidate_from_lower_sources(
                &lower_sources,
                selected_path.as_ref(),
                selected_path_source,
                &BTreeMap::new(),
                &extension_overrides,
            )
            .map_err(|diagnostic| {
                startup_source_failure(source_label, &diagnostic)
            })?;
        let candidate_provenance = sources.provenance;
        let extension_conflicts = sources.extension_conflicts;
        let mut merged = sources.document;
        let command_resolution_cache = command_cache::resolve_command_values(
            &mut merged,
            self.command_runner.as_ref(),
            None,
        )
        .await
        .map_err(command_cache::CommandResolutionFailure::into_core_error)?;
        let effective_settings = merge::loader_config_diagnostic(&merged, &context)
            .map_err(startup_field_error)?;
        lock(&self.state).settings = effective_settings;

        self.source_authority()?.replace_initial(scope, merged)?;
        let snapshot = scope.config_store().current();
        {
            let mut state = lock(&self.state);
            state.extension_overrides = extension_overrides;
            if extension_writes {
                state.accepted_extension_generation = 1;
            }
            state.command_resolution_cache = Arc::new(command_resolution_cache);
            state.startup_override_conflicts = extension_conflicts;
            state.accepted_source_observation = source_observation;
            state.accepted_desired_path = selected_path;
            state.accepted_path_source = selected_path_source;
            state.accepted_lower_sources = Some(Arc::clone(&lower_sources));
            state.accepted_source_generation = 1;
            state.participation = Some(provenance::SnapshotParticipation::from_provenance(
                Arc::clone(&snapshot),
                &candidate_provenance,
            ));
            state.proof = Some(provenance::SnapshotProof::new(snapshot, candidate_provenance));
        }
        let binding_registry =
            scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let binding_owner = bindings::register(&binding_registry, &context)?;
        let validation_registry = Arc::clone(&binding_registry);
        let validation_owner = binding_owner.clone();
        let validation_context = Arc::clone(&context);
        let presentation_owner = binding_owner.clone();
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
                let registry = Arc::clone(&validation_registry);
                let owner = validation_owner.clone();
                let context = Arc::clone(&validation_context);
                Box::pin(async move {
                    Ok::<HookOutcome, CoreError>(validate_loader_config(
                        &registry, &owner, &context, payload,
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

    async fn build_sources(
        &self,
        active_path: Option<&Path>,
        desired_path: Option<&SelectedPath>,
        overlay: &BTreeMap<Vec<String>, toml::Value>,
        source_contents: Option<&str>,
        environment_sample: Option<&merge::EnvironmentSample>,
        selected_path_source: provenance::SourceLayer,
    ) -> CoreResult<transaction::CandidateSources> {
        let extension_overrides = lock(&self.state).extension_overrides.clone();
        self.build_sources_with_overrides(
            active_path,
            desired_path,
            overlay,
            source_contents,
            environment_sample,
            selected_path_source,
            &extension_overrides,
        )
        .await
    }

    async fn build_sources_with_overrides(
        &self,
        active_path: Option<&Path>,
        desired_path: Option<&SelectedPath>,
        overlay: &BTreeMap<Vec<String>, toml::Value>,
        source_contents: Option<&str>,
        environment_sample: Option<&merge::EnvironmentSample>,
        selected_path_source: provenance::SourceLayer,
        extension_overrides: &Overrides,
    ) -> CoreResult<transaction::CandidateSources> {
        if active_path.is_some() && source_contents.is_none() {
            return Err(CoreError::Config(
                "failed to read the active configuration file".to_string(),
            ));
        }
        let (preset_initial, preset_defaults) = {
            let state = lock(&self.state);
            (
                Arc::clone(&state.preset_overrides),
                state.preset_defaults.clone(),
            )
        };
        let lower_sources = self
            .capture_lower_sources(
                source_contents,
                preset_initial,
                preset_defaults,
                environment_sample,
                desired_path,
            )
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))?;
        self.build_candidate_from_lower_sources(
            &lower_sources,
            desired_path,
            selected_path_source,
            overlay,
            extension_overrides,
        )
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
    }

    fn capture_lower_sources(
        &self,
        source_contents: Option<&str>,
        preset_initial: Arc<ConfigDocument>,
        preset_defaults: Option<Arc<ConfigDocument>>,
        environment_sample: Option<&merge::EnvironmentSample>,
        selected_path: Option<&SelectedPath>,
    ) -> Result<Arc<LowerSources>, ConfigDiagnostic> {
        let toml = source_contents
            .map(|contents| {
                merge::parse_toml_document(contents)
                    .map(Arc::new)
                    .map_err(|error| match error {
                        merge::TomlParseError::Syntax => loader_diagnostic(
                            "toml",
                            "syntax",
                            "fix the TOML syntax in the active configuration file",
                        ),
                        merge::TomlParseError::RootNotTable => loader_diagnostic(
                            "toml",
                            "root_table",
                            "make the configuration file root a TOML table",
                        ),
                        merge::TomlParseError::InvalidNumber => loader_diagnostic(
                            "toml",
                            "number",
                            "replace non-finite floating-point values with finite numbers or strings",
                        ),
                    })
            })
            .transpose()?;
        if toml
            .as_deref()
            .is_some_and(merge::toml_defines_path)
        {
            return Err(loader_diagnostic(
                "path",
                "source_forbidden",
                "remove config_loader.path from the configuration file; select the file only through RCODE_CONFIG, RCODE__CONFIG_LOADER__PATH, or preset selectors",
            ));
        }

        let mut pre_environment = ConfigDocument::new();
        if let Some(defaults) = preset_defaults.as_deref() {
            merge::merge_document(&mut pre_environment, (*defaults).clone());
        }
        if let Some(toml) = toml.as_deref() {
            merge::merge_document(&mut pre_environment, (*toml).clone());
        }
        merge::merge_document(&mut pre_environment, (*preset_initial).clone());
        let env_prefix = merge::env_prefix_from(&pre_environment)?;
        let environment = if env_prefix.is_empty() {
            tracing::warn!(
                "'{}.env_prefix' is empty; environment overrides are disabled",
                NAMESPACE
            );
            merge::EnvironmentSample::default()
        } else {
            let sample = environment_sample.cloned().unwrap_or_else(|| {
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
                return Err(loader_diagnostic(
                    "env_prefix",
                    "source_forbidden",
                    "set config_loader.env_prefix in TOML or presets; environment overrides cannot change it",
                ));
            }
            if merge::env_attempts_path_override(sample.variables(), &env_prefix) {
                return Err(loader_diagnostic(
                    "path",
                    "source_forbidden",
                    "select the configuration file only through RCODE_CONFIG, RCODE__CONFIG_LOADER__PATH, or presets; environment overrides cannot change it",
                ));
            }
            sample
        };
        let environment_layer = lower::EnvironmentLayer::from_sample(&environment, &env_prefix);
        let environment = merge::EnvironmentSample::new(
            environment.variables().to_vec(),
            environment_layer.assignments().to_vec(),
        );
        let lower_config = lower::project(
            preset_defaults.clone(),
            toml.clone(),
            Some(Arc::clone(&preset_initial)),
            Some(&environment_layer),
            selected_path,
        );
        Ok(Arc::new(LowerSources {
            preset_defaults,
            toml,
            preset_initial,
            environment,
            environment_layer,
            env_prefix,
            lower_config,
        }))
    }

    fn build_candidate_from_lower_sources(
        &self,
        lower_sources: &Arc<LowerSources>,
        selected_path: Option<&SelectedPath>,
        selected_path_source: provenance::SourceLayer,
        overlay: &BTreeMap<Vec<String>, toml::Value>,
        extension_overrides: &Overrides,
    ) -> Result<transaction::CandidateSources, ConfigDiagnostic> {
        let mut source = ConfigDocument::new();
        let mut provenance = provenance::CandidateProvenance::default();
        if let Some(defaults) = lower_sources.preset_defaults.as_deref() {
            provenance.merge_layer(defaults, provenance::SourceLayer::PresetDefault);
            merge::merge_document(&mut source, (*defaults).clone());
        }
        if let Some(toml) = lower_sources.toml.as_deref() {
            provenance.merge_layer(toml, provenance::SourceLayer::File);
            merge::merge_document(&mut source, (*toml).clone());
        }
        provenance.merge_layer(
            &lower_sources.preset_initial,
            provenance::SourceLayer::PresetOverride,
        );
        merge::merge_document(&mut source, (*lower_sources.preset_initial).clone());

        let preset_for_mask = (*lower_sources.preset_initial).clone();
        let mut higher_sources = preset_for_mask.clone();
        lower_sources.environment_layer.apply_to(&mut source);
        lower_sources
            .environment_layer
            .apply_to(&mut higher_sources);
        provenance.apply_environment(
            lower_sources.environment.variables(),
            &lower_sources.env_prefix,
            &source,
        );
        let (extension_document, extension_conflicts) =
            extension_overrides.merge().map_err(|error| match error {
                CoreError::LimitExceeded { resource, .. }
                    if resource == "extension override paths" =>
                {
                    loader_diagnostic(
                        "overrides",
                        "limit",
                        "reduce the number or total length of extension override paths",
                    )
                }
                _ => loader_diagnostic(
                    "overrides",
                    "invalid",
                    "fix extension overrides; they must be plain data and cannot change config_loader.path or config_loader.env_prefix",
                ),
            })?;
        provenance.record_extension_conflicts(&extension_conflicts);
        if !extension_document.is_empty() || !extension_conflicts.is_empty() {
            provenance.mark_extension_override_present();
        }
        provenance.merge_layer(
            &extension_document,
            provenance::SourceLayer::ExtensionOverride,
        );
        merge::merge_document(&mut source, extension_document.clone());
        merge::merge_document(&mut higher_sources, extension_document);

        let desired_raw = selected_path.map(|selected| selected.raw.as_path());
        write_selected_path(&mut source, desired_raw);
        write_selected_path(&mut higher_sources, desired_raw);
        provenance.set_selected_path_source(&source, selected_path_source);
        let mut document = source;
        if !overlay.is_empty() {
            let overlay_document = transaction::overlay_document(overlay).map_err(|_| {
                loader_diagnostic(
                    "overlay",
                    "invalid",
                    "remove invalid temporary overlay values and retry the configuration edit",
                )
            })?;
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
            environment: lower_sources.environment.clone(),
            provenance,
            extension_conflicts,
            lower_sources: Arc::clone(lower_sources),
        })
    }



    async fn desired_path(
        &self,
        context: &ConfigResolutionContext,
    ) -> Result<PathSelection, SelectorFailure> {
        let (preset_overrides, preset_defaults, data_root) = {
            let state = lock(&self.state);
            (
                Arc::clone(&state.preset_overrides),
                state.preset_defaults.clone(),
                state.data_root.clone(),
            )
        };
        let empty_defaults = ConfigDocument::new();
        resolve_path_selectors(
            self.environment.as_ref(),
            context,
            &preset_overrides,
            preset_defaults.as_deref().unwrap_or(&empty_defaults),
            data_root.as_deref(),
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
        lower_sources: Arc<LowerSources>,
        desired_path: Option<SelectedPath>,
        path_source: provenance::SourceLayer,
        extension_overrides: Overrides,
        command_resolution_cache: command_cache::CommandResolutionCache,
    ) {
        let settings = merge::loader_config_from(scope.config().document(), context).ok();
        let mut state = lock(&self.state);
        let changed = state.accepted_source_observation != source_observation
            || state
                .accepted_lower_sources
                .as_ref()
                .map_or(true, |accepted| accepted.environment != lower_sources.environment)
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
        state.accepted_desired_path = desired_path;
        state.accepted_path_source = path_source;
        state.accepted_lower_sources = Some(lower_sources);
        let extension_changed = state.extension_overrides != extension_overrides;
        state.extension_overrides = extension_overrides;
        if extension_changed {
            state.accepted_extension_generation =
                state.accepted_extension_generation.wrapping_add(1);
            state.pending_save = None;
        }
        state.command_resolution_cache = Arc::new(command_resolution_cache);
        if let Some(settings) = settings {
            state.settings = settings;
        }
        state.workspace.mark_root_dirty();
    }
    async fn propose_resolved_candidate(
        &self,
        scope: &Scope,
        candidate: ConfigDocument,
        provenance: provenance::CandidateProvenance,
        reusable: Option<&command_cache::CommandResolutionCache>,
    ) -> Result<
        (
            ConfigReloadOutcome,
            Vec<ConfigPath>,
            command_cache::CommandResolutionCache,
        ),
        CandidateProposalError,
    > {
        self.propose_candidate(scope, candidate, provenance, reusable)
            .await
    }

    async fn propose_candidate(
        &self,
        scope: &Scope,
        mut candidate: ConfigDocument,
        provenance: provenance::CandidateProvenance,
        reusable: Option<&command_cache::CommandResolutionCache>,
    ) -> Result<
        (
            ConfigReloadOutcome,
            Vec<ConfigPath>,
            command_cache::CommandResolutionCache,
        ),
        CandidateProposalError,
    > {
        let raw_candidate = candidate.clone();
        let command_resolution_cache = command_cache::resolve_command_values(
            &mut candidate,
            self.command_runner.as_ref(),
            reusable,
        )
        .await
        .map_err(CandidateProposalError::CommandResolution)?;
        let (outcome, reverted_paths) = self
            .propose_attested_with_raw_and_resolved(
                scope,
                raw_candidate,
                candidate,
                provenance,
            )
            .await
            .map_err(CandidateProposalError::Proposal)?;
        Ok((outcome, reverted_paths, command_resolution_cache))
    }

    /// Resolves sources and commits them through Core while retaining their raw provenance.
    async fn reload_and_report(
        &self,
        scope: &Scope,
        trigger: ReloadTrigger,
        permit: ReloadPermit,
        mut terminal_failure: Option<&mut SafeReloadFailure>,
    ) -> CoreResult<Option<ConfigReloadOutcome>> {
        if let Err(error) = runtime::preflight(scope) {
            set_terminal_failure(&mut terminal_failure, safe_reload_failure(&error));
            return Err(error);
        }
        let transaction = Arc::clone(&self.transaction).lock_owned().await;
        if let Err(error) = runtime::preflight(scope) {
            set_terminal_failure(&mut terminal_failure, safe_reload_failure(&error));
            drop(transaction);
            return Err(error);
        }
        let context = match self.resolution_context() {
            Ok(context) => context,
            Err(error) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Unavailable);
                return Err(error);
            }
        };
        let (active_path, overlay, accepted_overrides, active_command_cache) = {
            let state = lock(&self.state);
            (
                state.path.clone(),
                state.overlay.clone(),
                state.extension_overrides.clone(),
                Arc::clone(&state.command_resolution_cache),
            )
        };

        let path_selection = match self.desired_path(&context).await {
            Ok(path) => path,
            Err(failure) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                let reason = failure.diagnostic;
                drop(transaction);
                tracing::warn!("configuration selector resolution failed");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let desired_path = path_selection.selected;
        let desired_path_source = path_selection.source;

        let (source_observation, _permit, transaction) = match active_path.as_deref() {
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
                    drop(transaction);
                    let reason = active_file_read_diagnostic();
                    tracing::warn!("configuration reload failed while reading active source");
                    self.publish_failure(scope, &reason).await;
                    return Err(CoreError::ConfigReloadRejected { reason });
                }
                Err(_) => {
                    set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                    let reason = active_file_read_diagnostic();
                    tracing::warn!("configuration reload failed while reading active source");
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
                    let reason = active_file_read_diagnostic();
                    set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                    drop(transaction);
                    tracing::warn!("configuration reload failed while reading active source");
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

        let (preset_initial, preset_defaults) = {
            let state = lock(&self.state);
            (
                Arc::clone(&state.preset_overrides),
                state.preset_defaults.clone(),
            )
        };
        let lower_sources = match self.capture_lower_sources(
            source_contents,
            preset_initial,
            preset_defaults,
            None,
            desired_path.as_ref(),
        ) {
            Ok(sources) => sources,
            Err(reason) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                drop(transaction);
                tracing::warn!("configuration reload failed while preparing lower source inputs");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let mut inputs = SourceInputs::default();
        if inputs
            .insert(Arc::clone(&lower_sources.lower_config))
            .is_err()
        {
            let reason = loader_diagnostic(
                "",
                "source_inputs",
                "configuration source inputs could not be prepared; retry the reload",
            );
            set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
            drop(transaction);
            tracing::warn!("configuration reload failed while preparing source inputs");
            self.publish_failure(scope, &reason).await;
            return Err(CoreError::ConfigReloadRejected { reason });
        }
        let restart_paths = scope.config_store().restart_required_paths();
        let (next_overrides, restart_rejected) = match collect_extension_overrides(
            scope,
            inputs,
            accepted_overrides,
            &restart_paths,
        )
        .await
        {
            Ok(result) => result,
            Err(reason) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                drop(transaction);
                tracing::warn!("configuration reload failed during extension source preparation");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let sources = match self.build_candidate_from_lower_sources(
            &lower_sources,
            desired_path.as_ref(),
            desired_path_source,
            &overlay,
            &next_overrides,
        ) {
            Ok(sources) => sources,
            Err(reason) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                drop(transaction);
                tracing::warn!("configuration reload failed while preparing source layers");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let extension_conflicts = sources.extension_conflicts;
        let candidate_provenance = sources.provenance;
        let (outcome, reverted_paths, command_resolution_cache) = match self
            .propose_candidate(scope, sources.document, candidate_provenance, None)
            .await
        {
            Ok(proposal) => proposal,
            Err(CandidateProposalError::CommandResolution(failure)) => {
                set_terminal_failure(&mut terminal_failure, SafeReloadFailure::Source);
                let reason = failure.diagnostic();
                drop(transaction);
                if !extension_conflicts.is_empty() {
                    override_warning::publish(scope, extension_conflicts).await;
                }
                tracing::warn!("configuration reload failed during command resolution");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
            Err(CandidateProposalError::Proposal(error)) => {
                set_terminal_failure(&mut terminal_failure, safe_reload_failure(&error));
                drop(transaction);
                if !extension_conflicts.is_empty() {
                    override_warning::publish(scope, extension_conflicts).await;
                }
                tracing::warn!("configuration reload rejected by validation");
                return Err(error);
            }
        };
        let command_resolution_cache =
            command_cache::CommandResolutionCache::preserve_reverted(
                active_command_cache.as_ref(),
                command_resolution_cache,
                &reverted_paths,
            );
        self.record_accepted_source(
            scope,
            &context,
            source_observation,
            lower_sources,
            desired_path,
            desired_path_source,
            next_overrides,
            command_resolution_cache,
        );
        drop(transaction);
        if !extension_conflicts.is_empty() {
            override_warning::publish(scope, extension_conflicts).await;
        }
        if restart_rejected {
            override_warning::publish_restart_rejected(scope).await;
        }
        tracing::debug!(
            version = outcome.version,
            pending = outcome.pending_paths.len(),
            "configuration snapshot reloaded"
        );
        Ok(Some(outcome))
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
                    "'{NAMESPACE}' has not been initialized; initialize rcode before reloading"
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

    async fn publish_failure(&self, scope: &Scope, reason: &ConfigDiagnostic) {
        let event = ConfigReloadFailedEvent {
            active_version: scope.config().version(),
            reason: reason.to_string(),
        };
        if let Err(_error) = scope
            .event_bus()
            .publish(&TOPIC_CONFIG_RELOAD_FAILED, scope, EVENT_SOURCE, None, event)
            .await
        {
            tracing::warn!("failed to publish config.reload.failed");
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

    /// Registers and retains the built-in configuration skill source (`CFG-API-12`).
    fn install_config_skill(&self, scope: &Scope) -> CoreResult<()> {
        let registered = config_skill::register(scope)?;
        let previous = lock(&self.state).config_skill.replace(registered);
        if let Some(previous) = previous {
            previous.unregister();
        }
        Ok(())
    }

    /// Releases the watcher, retained root scope, and built-in skill source on shutdown or
    /// failed initialization, breaking service/scope reference cycles once reloads are no
    /// longer meaningful.
    fn shutdown_cleanup(&self) {
        let (watcher, scope, config_skill, workspace) = {
            let mut state = lock(&self.state);
            (
                state.watcher.take(),
                state.scope.take(),
                state.config_skill.take(),
                state.workspace.clone(),
            )
        };
        if let Some(config_skill) = config_skill {
            config_skill.unregister();
        }
        let handles = workspace.retire_all_and_seal();
        workspace.push_retired_handles(handles);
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
        let startup_conflicts = {
            let mut state = lock(&self.state);
            std::mem::take(&mut state.startup_override_conflicts)
        };
        if !startup_conflicts.is_empty() {
            override_warning::publish(&scope, startup_conflicts).await;
        }
        let mut config_changes = scope.config_store().subscribe();
        let context = self.resolution_context()?;
        let (target, mut settings) = {
            let state = lock(&self.state);
            (state.path.clone(), state.settings.clone())
        };
        if let Ok(current) = merge::loader_config_from(scope.config().document(), &context) {
            settings = current;
        }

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
                        Some(Err(_error)) => {
                            tracing::warn!("configuration file watcher error");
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
                CoreError::Config(format!(
                    "'{NAMESPACE}' has not been initialized; initialize rcode before reloading"
                ))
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
}

#[async_trait]
impl OperationReloader for OperationReloadService {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> CoreResult<OperationResult<ConfigReloadOutcome>> {
        let core = Arc::clone(&self.core);
        let scope = lock(&core.state).scope.clone();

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
                if let Some(scope) = scope {
                    // CFG-API-03, PROTO-API-12: keep the operation-message kind explicit.
                    let (message, event) = completion.into_message_and_event(
                        "config.reload".to_string(),
                        activity_status,
                        None,
                        operation_message_kinds::CONFIG_RELOAD,
                        content,
                    );
                    publish_operation_message(&scope, message).await;
                    if let Err(_error) = scope
                        .event_bus()
                        .publish(&topics::ACTIVITY_COMPLETED, &scope, EVENT_SOURCE, None, event)
                        .await
                    {
                        tracing::warn!("failed to publish configuration reload activity completion");
                    }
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

struct ConfigVersionProvider;

impl StatusBarItemProvider for ConfigVersionProvider {
    fn declaration(&self) -> StatusVariableDeclaration {
        StatusVariableDeclaration {
            key: "config_version",
            description: "Effective configuration snapshot version.",
            kind: StatusValueKind::Count,
            demand: StatusValueDemand {
                config_version: true,
                ..StatusValueDemand::default()
            },
        }
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        input.config_version.map(|version| version.to_string())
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

    // Spec: CORE-API-02, CFG-API-10
    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        self.core.bind_source_authority(authority)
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
    async fn prepare_source_inputs(
        &self,
        scope: &Scope,
        inputs: &mut SourceInputs,
    ) -> CoreResult<()> {
        let captured = match self.core.capture_startup_source_inputs(scope).await {
            Ok(captured) => captured,
            Err(failure) => {
                inputs.report_failure(failure.field, failure.reason);
                return Err(failure.core);
            }
        };
        let lower_config = Arc::clone(&captured.lower_sources.lower_config);
        inputs.insert(lower_config)?;
        inputs.insert(Arc::new(StartupSourceInputs {
            captured: Mutex::new(Some(captured)),
        }))?;
        Ok(())
    }


    // Spec: CFG-API-01, CFG-API-02, CFG-API-05, CFG-API-06
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if let Err(error) = self.core.initialize(scope).await {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        let sink: Arc<dyn ConfigOverrideSink> = self.core.clone();
        if let Err(error) = install_override_sink(scope, Arc::downgrade(&sink)) {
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
            });
        if let Err(error) = scope.register_service::<dyn OperationReloader>(operation_service) {
            self.core.shutdown_cleanup();
            return Err(error);
        }

        // CQC-API-05, CFG-API-13: start the per-workspace manager runtime and register the
        // single root `SourcedConfigReader` service (absent without Loader).
        workspace::start_workspace_runtime(&self.core, scope);
        let sourced_reader: Arc<dyn rcode_config_contract::SourcedConfigReader> =
            Arc::new(workspace::WorkspaceReaderService::new(&self.core));
        if let Err(error) =
            scope.register_service::<dyn rcode_config_contract::SourcedConfigReader>(sourced_reader)
        {
            self.core.shutdown_cleanup();
            return Err(error);
        }

        let status_registry = scope.get_or_init_service(|| Arc::new(StatusBarRegistry::default()));
        if let Err(error) = status_registry.register(Arc::new(ConfigVersionProvider)) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        // CFG-API-12: publish the built-in configuration skill on the canonical root registry
        // before the final fallible `config://` provider registration step.
        if let Err(error) = self.core.install_config_skill(scope) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        // CFG-API-11: final fallible init step registers the `config://` provider on the
        // canonical root registry, independent of tool_runtime init order.
        if let Err(error) = virtual_files::register_provider(scope, &self.core) {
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
    data_root: Option<&DataRoot>,
    default_file: Option<&Path>,
    create_default_if_missing: bool,
) -> Result<PathSelection, SelectorFailure> {
    if let Some(path) = selected_environment_path(environment, context, CONFIG_PATH_ENV)
        .map_err(|diagnostic| SelectorFailure {
            diagnostic,
            source_label: CONFIG_PATH_ENV,
        })?
    {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::Environment,
            source_label: "environment selector RCODE_CONFIG",
        });
    }
    if let Some(path) = selected_environment_path(environment, context, BOOTSTRAP_PATH_ENV)
        .map_err(|diagnostic| SelectorFailure {
            diagnostic,
            source_label: BOOTSTRAP_PATH_ENV,
        })?
    {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::Environment,
            source_label: "bootstrap environment selector RCODE__CONFIG_LOADER__PATH",
        });
    }
    if let Some(path) = non_empty_path(
        merge::configured_path_from(preset_overrides, context).map_err(|diagnostic| {
            SelectorFailure {
                diagnostic,
                source_label: "preset initial config",
            }
        })?,
    ) {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::PresetOverride,
            source_label: "preset initial config",
        });
    }
    if let Some(path) = non_empty_path(
        merge::configured_path_from(preset_defaults, context).map_err(|diagnostic| {
            SelectorFailure {
                diagnostic,
                source_label: "PresetDefaults",
            }
        })?,
    ) {
        return Ok(PathSelection {
            selected: Some(path),
            source: provenance::SourceLayer::PresetDefault,
            source_label: "PresetDefaults",
        });
    }

    let default_path = data_root
        .map(|root| default_config_path(root.path()))
        .or_else(|| default_file.map(Path::to_path_buf));
    let Some(default_path) = default_path else {
        if create_default_if_missing {
            tracing::warn!(
                "default configuration file for field 'config_loader.path' unavailable: no data root or home directory; continuing without one"
            );
        }
        return Ok(PathSelection {
            selected: None,
            source: provenance::SourceLayer::BuiltInDefault,
            source_label: "default configuration file",
        });
    };

    let selected = if create_default_if_missing {
        ensure_default_config_file(&default_path).await.map(selected_default_path)
    } else {
        match tokio::fs::try_exists(&default_path).await {
            Ok(true) => Some(selected_default_path(default_path)),
            Ok(false) => None,
            Err(_) => {
                tracing::debug!("default configuration file for field 'config_loader.path' could not be inspected; continuing without one");
                None
            }
        }
    };
    Ok(PathSelection {
        selected,
        source: provenance::SourceLayer::BuiltInDefault,
        source_label: "default configuration file",
    })
}

/// Builds the default config path beneath the captured absolute `DataRoot`.
fn default_config_path(data_root: &Path) -> PathBuf {
    data_root
        .join(DEFAULT_CONFIG_SUBDIR)
        .join(DEFAULT_CONFIG_FILE)
}

/// Captures the registered root `DataRoot` once, falling back to the Protocol default selector
/// with the loader's immutable injected home (`PROTO-API-15`, `CFG-API-02`).
fn capture_data_root(scope: &Scope, context: &ConfigResolutionContext) -> Option<Arc<DataRoot>> {
    if let Some(root) = scope.service::<DataRoot>() {
        return Some(root);
    }
    DataRoot::resolve(None, None, None, context.home_dir())
        .ok()
        .flatten()
        .map(Arc::new)
}

/// The built-in default is already absolute under the captured root, so raw and resolved
/// spellings coincide.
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
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || ensure_default_config_file_sync(&path))
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(
                "default configuration file creation for field 'config_loader.path' did not complete; continuing without one"
            );
            None
        })
}

fn ensure_default_config_file_sync(path: &Path) -> Option<PathBuf> {
    match path.try_exists() {
        Ok(true) => return Some(path.to_path_buf()),
        Ok(false) => {}
        Err(_) => {
            tracing::warn!(
                "default configuration file for field 'config_loader.path' could not be inspected; continuing without one"
            );
            return None;
        }
    }

    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        if let Err(_error) = std::fs::create_dir_all(parent) {
            tracing::warn!(
                "default configuration directory for field 'config_loader.path' could not be created; continuing without one"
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
            if let Err(_error) = write_result {
                tracing::warn!(
                    "default configuration file for field 'config_loader.path' could not be written; continuing without one"
                );
                drop(file);
                if let Err(_cleanup_error) = std::fs::remove_file(path) {
                    tracing::warn!("incomplete default configuration file for field 'config_loader.path' could not be removed");
                }
                return None;
            }
            Some(path.to_path_buf())
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Some(path.to_path_buf())
        }
        Err(_) => {
            tracing::warn!(
                "default configuration file for field 'config_loader.path' could not be created; continuing without one"
            );
            None
        }
    }
}

fn selected_environment_path(
    environment: &dyn Environment,
    context: &ConfigResolutionContext,
    key: &str,
) -> Result<Option<SelectedPath>, ConfigDiagnostic> {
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
        return Err(CoreError::Config(
            loader_diagnostic(
                "",
                "section_type",
                "make config_loader a table of loader settings",
            )
            .to_string(),
        ));
    }
    let mut value = Some(section);
    for segment in rest {
        value = value.and_then(|value| value.get(segment.as_str()));
    }
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(path)) => {
            merge::validate_path_shape(path)
                .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))?;
            Ok(Some(Path::new(path)))
        }
        Some(_) => Err(CoreError::Config(
            loader_diagnostic(
                "path",
                "type",
                "set config_loader.path to a string naming a single configuration file",
            )
            .to_string(),
        )),
    }
}


/// Startup and reload validator for the owning namespace (`CFG-API-02`, `CFG-API-05`).
///
/// Side-effect-free and value-free: it neither reads files nor mutates loader state, and its
/// rejection reasons never echo configuration values.
fn validate_loader_config(
    registry: &BindingRegistry,
    owner: &OwnerRegistration,
    context: &ConfigResolutionContext,
    payload: &mut ConfigValidationPayload,
) -> HookOutcome {
    let graph = match registry.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(NAMESPACE));
            return HookOutcome::ShortCircuit;
        }
    };
    let evaluation = match owner.evaluation(&graph, Arc::clone(&payload.candidate)) {
        Ok(evaluation) => evaluation,
        Err(_) => {
            payload.rejection_reason = Some(loader_diagnostic(
                "",
                "binding",
                "verify the config_loader typed binding registration and try again",
            ));
            return HookOutcome::ShortCircuit;
        }
    };

    let debounce = match (
        evaluation.get(&bindings::PATH_VALUE),
        evaluation.get(&bindings::WATCH_ENABLED_VALUE),
        evaluation.get(&bindings::DEBOUNCE_MS_VALUE),
        evaluation.get(&bindings::ENV_PREFIX_VALUE),
    ) {
        (Ok(_), Ok(_), Ok(debounce), Ok(_)) => *debounce,
        _ => {
            payload.rejection_reason = Some(
                match merge::loader_config_diagnostic(
                    payload.candidate.document(),
                    context,
                ) {
                    Err(diagnostic) => diagnostic,
                    Ok(_) => loader_diagnostic(
                        "",
                        "binding",
                        "the config_loader typed evaluation failed; verify its binding registration and try again",
                    ),
                },
            );
            return HookOutcome::ShortCircuit;
        }
    };
    if debounce < MIN_DEBOUNCE_MS {
        payload.rejection_reason = Some(loader_diagnostic(
            "debounce_ms",
            "range",
            "set debounce_ms to at least 20ms (for example 20ms, 1s, or 2m)",
        ));
        return HookOutcome::ShortCircuit;
    }
    HookOutcome::Continue
}

/// Recovers from poisoned locks: no loader invariant can be left half-updated by a panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
