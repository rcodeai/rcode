//! Layered TOML/environment configuration loading and debounced atomic hot reload.
//!
//! The loader is schema-agnostic (`CFG-EXC-01`): it discovers a TOML file through fixed
//! external selectors, merges preset defaults, preset overrides, and configured environment
//! overrides, installs the initial snapshot through `ConfigStore::replace_initial`, and
//! drives native filesystem, `SIGHUP`, and programmatic reloads through the core two-phase
//! transaction (`CFG-API-01..07`, `CFG-EXC-02..04`, `CTR-INV-04`, `CTR-INV-06`, `CTR-INV-07`).
//! Configuration is startup-derived and never checkpointed; `StopIngress` seals watcher,
//! `SIGHUP`, and debounce ingress while programmatic reloads stay admitted through
//! `DrainProducers`, and `DrainObservers` seals that gate and drains every previously admitted
//! transaction before a graceful generation is captured (`CFG-API-07`, `CFG-DEC-07`).

#![forbid(unsafe_code)]

mod merge;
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
use rcode_protocol::{
    CommandArgKind, CommandContext, CommandOutput, CommandRegistry, CommandSpec, SessionId,
    SharedCommand, StatusBarItemProvider, StatusBarRegistry,
};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::{mpsc, watch as ingress_watch, Notify};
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

struct LoaderState {
    /// Root scope captured during `init` so the registered `ConfigReloader` service can
    /// run the same two-phase transaction as watcher/SIGHUP reloads (`CFG-API-03`).
    scope: Option<Scope>,
    /// Immutable home facts sampled once during `init` and shared with validation/reloads.
    resolution_context: Option<Arc<ConfigResolutionContext>>,
    /// Resolved active file; fixed for the process lifetime of the extension.
    path: Option<PathBuf>,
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
    /// Durable programmatic-reload latch installed at the start of `quiesce(DrainObservers)`.
    /// Once set, every `reload_now()` is refused with `CoreError::Cancelled` (`CFG-API-07`).
    reload_gate_closed: bool,
    /// Reload transactions admitted through either ingress path that have not committed or
    /// rejected yet (`CFG-API-07`).
    in_flight_reloads: usize,
    /// Pending debounce deadline; `StopIngress` clears it under the same latch (`CFG-API-07`).
    debounce_deadline: Option<Instant>,
}

/// Admission permit for one reload transaction (`CFG-API-07`).
///
/// Dropping it marks the transaction finished so `DrainObservers` can await quiescence; the
/// permit never cancels or interrupts the transaction itself.
struct ReloadPermit<'a> {
    core: &'a LoaderCore,
}

impl Drop for ReloadPermit<'_> {
    fn drop(&mut self) {
        let idle = {
            let mut state = lock(&self.core.state);
            debug_assert!(state.in_flight_reloads > 0);
            state.in_flight_reloads = state.in_flight_reloads.saturating_sub(1);
            state.in_flight_reloads == 0
        };
        if idle {
            self.core.reload_idle.notify_waiters();
        }
    }
}

/// Shared loader core: owned by the extension for lifecycle and registered as
/// `Arc<dyn ConfigReloader>` for frontends and user extensions (`CFG-API-03`, `CTR-API-02`).
struct LoaderCore {
    environment: Arc<dyn Environment>,
    command_runner: Arc<dyn CommandRunner>,
    state: Mutex<LoaderState>,
    /// Wakes `DrainObservers` when the last admitted reload transaction finishes (`CFG-API-07`).
    reload_idle: Notify,
    /// Broadcasts the durable external-ingress latch to the run loop so it promptly drops the
    /// watcher, the signal receiver, and any pending debounce deadline (`CFG-API-07`).
    ingress: ingress_watch::Sender<bool>,
    #[cfg(test)]
    test_signals: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
    #[cfg(test)]
    run_ready: tokio::sync::Notify,
    #[cfg(test)]
    debounce_scheduled: AtomicBool,
    #[cfg(test)]
    default_config_file: Option<PathBuf>,
}

impl LoaderCore {
    fn new() -> Self {
        let (ingress, _receiver) = ingress_watch::channel(false);
        Self {
            environment: Arc::new(ProcessEnvironment),
            command_runner: Arc::new(ShellCommandRunner),
            state: Mutex::new(LoaderState {
                scope: None,
                resolution_context: None,
                path: None,
                preset_overrides: ConfigDocument::new(),
                preset_defaults: ConfigDocument::new(),
                settings: ConfigLoaderConfig::default(),
                watcher: None,
                external_ingress_closed: false,
                reload_gate_closed: false,
                in_flight_reloads: 0,
                debounce_deadline: None,
            }),
            reload_idle: Notify::new(),
            ingress,
            #[cfg(test)]
            test_signals: Mutex::new(None),
            #[cfg(test)]
            run_ready: tokio::sync::Notify::new(),
            #[cfg(test)]
            debounce_scheduled: AtomicBool::new(false),
            #[cfg(test)]
            default_config_file: None,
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
    fn admit_external_reload(&self) -> Option<ReloadPermit<'_>> {
        let mut state = lock(&self.state);
        if state.external_ingress_closed {
            return None;
        }
        state.in_flight_reloads += 1;
        Some(ReloadPermit { core: self })
    }

    /// Admits one programmatic `reload_now()` transaction unless `DrainObservers` has sealed
    /// the programmatic reload gate (`CFG-API-07`).
    ///
    /// The check and the in-flight count update are linearized with
    /// [`Self::drain_observers`]'s seal, so a concurrent `reload_now()` is either admitted
    /// before the seal and drained there, or refused afterwards with `CoreError::Cancelled`.
    fn admit_programmatic_reload(&self) -> Option<ReloadPermit<'_>> {
        let mut state = lock(&self.state);
        if state.reload_gate_closed {
            return None;
        }
        state.in_flight_reloads += 1;
        Some(ReloadPermit { core: self })
    }

    /// Runs one external reload only while external ingress is open; `None` means the durable
    /// `StopIngress` latch refused it (`CFG-API-07`).
    async fn reload_if_admitted(
        &self,
        scope: &Scope,
    ) -> Option<CoreResult<ConfigReloadOutcome>> {
        let _permit = self.admit_external_reload()?;
        Some(self.reload_and_report(scope).await)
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

    /// Installs the durable programmatic-reload seal and awaits every reload transaction
    /// admitted before it, without cancelling any (`CFG-API-07`).
    ///
    /// The seal is linearized with [`Self::admit_programmatic_reload`] under the state lock,
    /// and the external latch installed by [`Self::stop_external_ingress`] already prevents
    /// new watcher/SIGHUP/debounce admissions, so the in-flight count only decreases here.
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
        let selected_path = resolve_path_selectors(
            self.environment.as_ref(),
            &context,
            &preset_overrides,
            &preset_defaults,
            self.default_file(),
            true,
        )
        .await?;

        {
            let mut state = lock(&self.state);
            state.scope = Some(scope.clone());
            state.resolution_context = Some(Arc::clone(&context));
            state.path = selected_path.as_ref().map(|selected| selected.resolved.clone());
            state.preset_overrides = preset_overrides;
            state.preset_defaults = preset_defaults;
            state.settings = ConfigLoaderConfig::default();
        }

        let active_path = selected_path.as_ref().map(|selected| selected.resolved.as_path());
        let desired_raw = selected_path.as_ref().map(|selected| selected.raw.as_path());
        let merged = self.build_candidate(active_path, desired_raw).await?;
        let effective_settings = merge::loader_config_from(&merged, &context)?;
        {
            lock(&self.state).settings = effective_settings;
        }

        scope.config_store().replace_initial(merged)?;
        let hook_context = Arc::clone(&context);
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
                let context = Arc::clone(&hook_context);
                Box::pin(async move {
                    Ok::<HookOutcome, CoreError>(validate_loader_config(&context, payload))
                })
            })?;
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

    /// Rebuilds the full layered candidate from the active file + preset layers + environment,
    /// then writes the selected/desired path into the candidate without changing the reader.
    async fn build_candidate(
        &self,
        active_path: Option<&Path>,
        desired_path: Option<&Path>,
    ) -> CoreResult<ConfigDocument> {
        let (preset_overrides, preset_defaults) = {
            let state = lock(&self.state);
            (
                state.preset_overrides.clone(),
                state.preset_defaults.clone(),
            )
        };

        let mut document = ConfigDocument::new();
        merge::merge_document(&mut document, preset_defaults);

        if let Some(path) = active_path {
            let contents = tokio::fs::read_to_string(path).await.map_err(|_| {
                CoreError::Config("failed to read the active configuration file".to_string())
            })?;
            let from_file = merge::parse_toml_document(&contents).map_err(|_| {
                CoreError::Config("invalid TOML in the active configuration file".to_string())
            })?;
            if merge::toml_defines_path(&from_file) {
                return Err(CoreError::Config(format!(
                    "the selected TOML file must not define '{NAMESPACE}.path'"
                )));
            }
            merge::merge_document(&mut document, from_file);
        }

        merge::merge_document(&mut document, preset_overrides);

        // Derive the prefix from file/preset layers before merging env. Environment variables
        // cannot choose which environment variables are read (`CFG-API-02`). An empty prefix
        // disables normal overrides while fixed selectors stay active (`CFG-EXC-04`).
        let env_prefix = merge::env_prefix_from(&document)?;
        if env_prefix.is_empty() {
            tracing::warn!(
                "'{}.env_prefix' is empty; environment overrides are disabled",
                NAMESPACE
            );
        } else {
            let variables = self.environment.prefixed(&env_prefix);
            let normal: Vec<(String, String)> = variables
                .into_iter()
                .filter(|(name, _)| name != BOOTSTRAP_PATH_ENV)
                .collect();
            if merge::env_attempts_env_prefix_override(&normal, &env_prefix) {
                return Err(CoreError::Config(format!(
                    "environment overrides may not modify '{}.env_prefix'",
                    NAMESPACE
                )));
            }
            if merge::env_attempts_path_override(&normal, &env_prefix) {
                return Err(CoreError::Config(format!(
                    "environment overrides may not modify '{}.path'",
                    NAMESPACE
                )));
            }
            merge::apply_env_overrides(&mut document, &normal, &env_prefix);
        }
        resolve_command_values(&mut document, self.command_runner.as_ref()).await?;

        write_selected_path(&mut document, desired_path);
        Ok(document)
    }

    /// Resolves desired selectors, reads only the active file, and commits through the core
    /// two-phase transaction (`CFG-API-03`, `CFG-API-05`).
    async fn reload_and_report(&self, scope: &Scope) -> CoreResult<ConfigReloadOutcome> {
        let context = self.resolution_context()?;
        let (active_path, preset_overrides, preset_defaults) = {
            let state = lock(&self.state);
            (
                state.path.clone(),
                state.preset_overrides.clone(),
                state.preset_defaults.clone(),
            )
        };

        let desired_path = match resolve_path_selectors(
            self.environment.as_ref(),
            &context,
            &preset_overrides,
            &preset_defaults,
            self.default_file(),
            false,
        )
        .await
        {
            Ok(path) => path,
            Err(error) => {
                let reason = error.to_string();
                tracing::warn!(reason = %reason, "configuration selector resolution failed");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };

        let desired_raw = desired_path.as_ref().map(|selected| selected.raw.as_path());
        let candidate = match self
            .build_candidate(active_path.as_deref(), desired_raw)
            .await
        {
            Ok(candidate) => candidate,
            Err(error) => {
                let reason = error.to_string();
                tracing::warn!(reason = %reason, "configuration reload failed");
                self.publish_failure(scope, &reason).await;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };

        match scope.config_store().propose_reload(scope, candidate).await {
            Ok(outcome) => {
                if let Ok(settings) =
                    merge::loader_config_from(scope.config().document(), &context)
                {
                    lock(&self.state).settings = settings;
                }
                tracing::debug!(
                    version = outcome.version,
                    pending = outcome.pending_paths.len(),
                    "configuration snapshot reloaded"
                );
                Ok(outcome)
            }
            Err(error) => {
                tracing::warn!(%error, "configuration reload rejected by validation");
                Err(error)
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
                        let _ = self.reload_if_admitted(&scope).await;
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
                        let _ = self.reload_if_admitted(&scope).await;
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
        let outcome = self.reload_and_report(&scope).await;
        drop(permit);
        outcome
    }
}

struct ReloadCommand {
    spec: CommandSpec,
}

impl ReloadCommand {
    fn new() -> Self {
        Self {
            spec: CommandSpec {
                name: "/reload".to_string(),
                aliases: Vec::new(),
                usage: "/reload".to_string(),
                summary: "reload configuration from disk/environment".to_string(),
                takes_argument: false,
                arg_kind: CommandArgKind::None,
            },
        }
    }
}

#[async_trait]
impl SharedCommand for ReloadCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        scope: &Scope,
        _ctx: &CommandContext,
        _args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let reloader = scope
            .service::<dyn ConfigReloader>()
            .ok_or(CoreError::ServiceMissing(std::any::type_name::<dyn ConfigReloader>()))?;
        let outcome = reloader.reload_now().await?;
        Ok(CommandOutput {
            content: format_reload_outcome(&outcome),
            is_error: false,
            extra: serde_json::Map::new(),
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
    /// programmatic admission and awaits every previously admitted transaction
    /// (`CFG-API-07`).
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
        let core: Arc<LoaderCore> = Arc::clone(&self.core);
        let service: Arc<dyn ConfigReloader> = core;
        if let Err(error) = scope.register_service::<dyn ConfigReloader>(service) {
            self.core.shutdown_cleanup();
            return Err(error);
        }
        let registry = scope.get_or_init_service(|| {
            Arc::new(CommandRegistry::default())
        });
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
) -> CoreResult<Option<SelectedPath>> {
    if let Some(path) = selected_environment_path(environment, context, CONFIG_PATH_ENV)? {
        return Ok(Some(path));
    }
    if let Some(path) = selected_environment_path(environment, context, BOOTSTRAP_PATH_ENV)? {
        return Ok(Some(path));
    }
    if let Some(path) = non_empty_path(merge::configured_path_from(preset_overrides, context)?) {
        return Ok(Some(path));
    }
    if let Some(path) = non_empty_path(merge::configured_path_from(preset_defaults, context)?) {
        return Ok(Some(path));
    }

    let default_path = default_file
        .map(Path::to_path_buf)
        .or_else(|| context.home_dir().map(default_config_path));
    let Some(default_path) = default_path else {
        if create_default_if_missing {
            tracing::warn!("default configuration file unavailable: HOME (Unix) or USERPROFILE (Windows) is not set; continuing without a configuration file");
        }
        return Ok(None);
    };

    if create_default_if_missing {
        Ok(ensure_default_config_file(&default_path)
            .await
            .map(selected_default_path))
    } else {
        match tokio::fs::try_exists(&default_path).await {
            Ok(true) => Ok(Some(selected_default_path(default_path))),
            Ok(false) => Ok(None),
            Err(error) => {
                tracing::debug!(
                    %error,
                    path = %default_path.display(),
                    "unable to probe the default configuration path"
                );
                Ok(None)
            }
        }
    }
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
    match tokio::fs::try_exists(path).await {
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
        if let Err(error) = tokio::fs::create_dir_all(parent).await {
            tracing::warn!(
                %error,
                path = %path.display(),
                "failed to auto-create default configuration file; continuing without a configuration file"
            );
            return None;
        }
    }

    match tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await
    {
        Ok(file) => {
            let mut file = file.into_std().await;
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
                if let Err(cleanup_error) = tokio::fs::remove_file(path).await {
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
    let resolved = CONFIG_PATH_RESOLVER.resolve(&value, "config_loader.path", context)?;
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
    let mut value = document.get(first.as_str());
    for segment in rest {
        value = value.and_then(|value| value.get(segment.as_str()));
    }
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(path)) => Ok(Some(Path::new(path))),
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
    context: &ConfigResolutionContext,
    payload: &mut ConfigValidationPayload,
) -> HookOutcome {
    let outcome = match merge::loader_config_from(payload.candidate.document(), context) {
        Err(error) => Err(format!(
            "invalid '{NAMESPACE}' configuration: {error}"
        )),
        Ok(config) if config.debounce_ms < MIN_DEBOUNCE_MS => Err(format!(
            "'{NAMESPACE}.debounce_ms' must be at least {MIN_DEBOUNCE_MS}ms"
        )),
        Ok(_) => Ok(HookOutcome::Continue),
    };

    match outcome {
        Ok(outcome) => outcome,
        Err(reason) => {
            payload.rejection_reason = Some(reason);
            HookOutcome::ShortCircuit
        }
    }
}

/// Recovers from poisoned locks: no loader invariant can be left half-updated by a panic.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
