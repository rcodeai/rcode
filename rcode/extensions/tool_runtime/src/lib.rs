//! `rcode-tool-runtime`: tool registration, structured JSON validation, workspace policy
//! enforcement, bounded concurrent batch execution, and built-in tools.
//!
//! The runtime registers `ToolRegistry` and `dyn ToolExecutor` in root `Services`; callers invoke
//! `ToolExecutor::execute_batch` directly under their own `&Scope` so narrowed
//! `WorkspacePolicy`, `AgentContextState`, turn cancellation, and subagent ancestry are honored
//! (`TOOL-EXC-04`, `CTR-DEC-07`).
//!
//! Spec: TOOL-API-01..05

mod config;
mod deferred;
mod bindings;
mod events;
mod executor;
mod executor_bgtask;
mod output;
mod policy;
mod private_capture;
mod prompt;
mod shell_bindings;
mod shell_config;
mod shell_worker;
mod status;
mod tools;
mod virtual_access;
mod virtual_output;

#[cfg(test)]
mod w09_tests;

/// Returns at most `limit` Unicode scalar values without allocating.
///
/// Spec: TOOL-API-03
pub(crate) fn char_prefix(text: &str, limit: usize) -> &str {
    match text.char_indices().nth(limit) {
        Some((boundary, _)) => &text[..boundary],
        None => text,
    }
}

pub use config::{EditMode, EditRule, ToolRuntimeConfig};
pub use shell_config::ShellConfig;
pub use shell_worker::dispatch_shell_worker;

use crate::config::system_home;
use async_trait::async_trait;
use futures_util::future::{self, Either};
use futures_util::pin_mut;
use rcode_core::{
    ConfigResolutionContext, CoreError, CoreResult, Extension, QuiescePhase, Scope, ScopeFilter,
    TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{
    keys, ApprovalBroker, StatusBarRegistry, SubagentSpawner, Tool, ToolExecutor, ToolRegistry,
    ToolReservation, ToolVisibility, VirtualFileRegistry,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

/// Owner-static configuration bindings for the separate `"tool_runtime"` and `"shell"` owners.
#[derive(Clone)]
struct ConfigurationOwners {
    tool_runtime: bindings::OwnerBindings,
    shell: shell_bindings::ShellOwnerBindings,
}

/// Registry-lifetime ownership handles and bindings for the built-in tool names.
///
/// Spec: TOOL-API-01, TOOL-API-04, TOOL-DEC-04
struct BuiltinBindings {
    registry: Arc<ToolRegistry>,
    read_file: ToolReservation,
    write_file: ToolReservation,
    edit: ToolReservation,
    shell: ToolReservation,
    /// Concrete executor retained so `post_init` can attach the shared edit state after hooks.
    executor: Arc<executor::ToolRuntimeExecutor>,
    shell_tool: Arc<dyn Tool>,
    spawn_subagent: ToolReservation,
    spawn_custom_subagent: ToolReservation,
    resume_subagent: ToolReservation,
    dynamic_tool: ToolReservation,
    dynamic_tool_tool: Arc<dyn Tool>,
    bgtask_list: ToolReservation,
    bgtask_get: ToolReservation,
    bgtask_stop: ToolReservation,
    bgtask_wait: ToolReservation,
    subagent_tools: Arc<executor::SubagentToolBindings>,
    subagent_limits: Arc<std::sync::RwLock<tools::SubagentLimits>>,
    /// Set once `post_init` found the spawner service and registered both spawn bridges.
    spawner_bound: bool,
    /// Set after the validated effective policy and callable registrations are installed.
    post_initialized: bool,
}

impl BuiltinBindings {
    /// Complete desired visibility of every bound built-in, in one batch ready for commit.
    ///
    /// Both spawn bridges and the resume bridge participate only when a spawner was actually
    /// bound at `post_init`; reservation-only names must never enter a visibility transaction.
    /// Resume is exposed iff either spawn switch is enabled.
    ///
    /// Spec: TOOL-API-01, TOOL-API-04, TOOL-ACC-06
    fn visibility_updates(
        &self,
        configuration: &ToolRuntimeConfig,
        shell: &ShellConfig,
    ) -> Vec<(&ToolReservation, ToolVisibility)> {
        let mut updates = Vec::with_capacity(8);
        updates.push((&self.read_file, visibility(configuration.enable_builtin_fs)));
        updates.push((&self.write_file, visibility(configuration.enable_builtin_fs)));
        updates.push((&self.edit, visibility(configuration.enable_builtin_fs)));
        updates.push((&self.shell, visibility(shell.enabled)));
        updates.push((
            &self.dynamic_tool,
            visibility(configuration.enable_dynamic_tool),
        ));
        if self.spawner_bound {
            updates.push((
                &self.spawn_subagent,
                visibility(configuration.enable_builtin_subagent_tool),
            ));
            updates.push((
                &self.spawn_custom_subagent,
                visibility(configuration.enable_custom_subagent),
            ));
            updates.push((
                &self.resume_subagent,
                visibility(
                    configuration.enable_builtin_subagent_tool
                        || configuration.enable_custom_subagent,
                ),
            ));
        }
        updates
    }
}

fn visibility(enabled: bool) -> ToolVisibility {
    if enabled { ToolVisibility::Visible } else { ToolVisibility::Hidden }
}

/// Background-task timing values pinned for one tool invocation.
///
/// Spec: TOOL-API-02
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BgtaskTiming {
    pub(crate) auto_after_ms: u64,
    pub(crate) wake_delay_ms: u64,
}

impl Default for BgtaskTiming {
    fn default() -> Self {
        let configuration = ToolRuntimeConfig::default();
        Self {
            auto_after_ms: configuration.bgtask_auto_after_ms,
            wake_delay_ms: configuration.bgtask_wake_delay_ms,
        }
    }
}

/// Hot-reloadable background-task timing state sampled once per invocation.
///
/// Spec: TOOL-API-02
#[derive(Debug, Default)]
pub(crate) struct BgtaskTimingSampler {
    current: RwLock<BgtaskTiming>,
}

impl BgtaskTimingSampler {
    /// Samples both timing values as one consistent pair for an invocation.
    pub(crate) fn sample(&self) -> BgtaskTiming {
        *self.current.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Applies a committed effective configuration.
    pub(crate) fn apply(&self, configuration: &ToolRuntimeConfig) {
        let timing = BgtaskTiming {
            auto_after_ms: configuration.bgtask_auto_after_ms,
            wake_delay_ms: configuration.bgtask_wake_delay_ms,
        };
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = timing;
    }
}

/// Hot-reloadable owner-default edit grammar sampled once per invocation.
///
/// Session-bound invocations resolve their captured session settings first; direct invocations
/// without a session binding use this current owner default pinned for the invocation.
///
/// Spec: TOOL-API-02, TOOL-API-04
#[derive(Debug)]
pub(crate) struct EditModeSampler {
    current: RwLock<EditMode>,
}

impl Default for EditModeSampler {
    fn default() -> Self {
        Self {
            current: RwLock::new(ToolRuntimeConfig::default().edit_mode),
        }
    }
}

impl EditModeSampler {
    /// Samples the current owner default as one pinned value for an invocation.
    pub(crate) fn sample(&self) -> EditMode {
        *self.current.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Applies a committed effective configuration.
    pub(crate) fn apply(&self, configuration: &ToolRuntimeConfig) {
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = configuration.edit_mode;
    }
}

/// Optional tool capability switches sampled by consumers for one invocation.
///
/// Each switch is independent and defaults to true; a committed reload changes future samples
/// while work already admitted keeps the semantics it captured.
///
/// Spec: TOOL-API-02, DIR-INV-09
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ToolFlags {
    pub(crate) enable_bgtask: bool,
    pub(crate) enable_dynamic_tool: bool,
    pub(crate) disable_dynamic_tool_when_native_available: bool,
    pub(crate) enable_result_capture: bool,
    pub(crate) enable_result_read: bool,
    pub(crate) default_read_chars: usize,
}

impl Default for ToolFlags {
    fn default() -> Self {
        let configuration = ToolRuntimeConfig::default();
        Self {
            enable_bgtask: configuration.enable_bgtask,
            enable_dynamic_tool: configuration.enable_dynamic_tool,
            disable_dynamic_tool_when_native_available: configuration
                .disable_dynamic_tool_when_native_available,
            enable_result_capture: configuration.enable_result_capture,
            enable_result_read: configuration.enable_result_read,
            default_read_chars: configuration.default_read_chars,
        }
    }
}

/// Hot-reloadable optional capability switch state sampled once per invocation.
///
/// Spec: TOOL-API-02, DIR-INV-09
#[derive(Debug, Default)]
pub(crate) struct ToolFlagSampler {
    current: RwLock<ToolFlags>,
}

impl ToolFlagSampler {
    /// Samples every switch as one consistent snapshot for an invocation.
    pub(crate) fn sample(&self) -> ToolFlags {
        *self.current.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Samples the current default read character budget without other flags.
    pub(crate) fn current_default_read_chars(&self) -> usize {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .default_read_chars
    }

    /// Applies a committed effective configuration.
    pub(crate) fn apply(&self, configuration: &ToolRuntimeConfig) {
        let flags = ToolFlags {
            enable_bgtask: configuration.enable_bgtask,
            enable_dynamic_tool: configuration.enable_dynamic_tool,
            disable_dynamic_tool_when_native_available: configuration
                .disable_dynamic_tool_when_native_available,
            enable_result_capture: configuration.enable_result_capture,
            enable_result_read: configuration.enable_result_read,
            default_read_chars: configuration.default_read_chars,
        };
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = flags;
    }
}

tokio::task_local! {
    /// Executor-pinned default read character budget for one admitted invocation.
    pub(crate) static DEFAULT_READ_CHARS: usize;
}

/// Returns the executor-pinned default read character budget for this invocation, if any.
///
/// Outside an executor-pinned invocation (for example a direct `Tool::execute` call), returns
/// `None` so the caller can sample the live shared `ToolFlagSampler` once itself.
pub(crate) fn captured_read_chars() -> Option<usize> {
    DEFAULT_READ_CHARS.try_with(|value| *value).ok()
}

/// Official tool-runtime extension.
///
/// Spec: TOOL-API-01
pub struct ToolRuntimeExtension {
    max_parallel_calls: Arc<AtomicUsize>,
    bgtask_timing: Arc<BgtaskTimingSampler>,
    edit_mode_default: Arc<EditModeSampler>,
    tool_flags: Arc<ToolFlagSampler>,
    builtins: Mutex<Option<BuiltinBindings>>,
    config_bindings: Mutex<Option<ConfigurationOwners>>,
    resolution: Arc<ConfigResolutionContext>,
    /// Captured process cwd (injected by deterministic tests; otherwise sampled once in `init`).
    status_cwd: Mutex<Option<std::path::PathBuf>>,
}

/// Static factory used by `rcode-build` discovery.
///
/// Spec: TOOL-API-01, BLD-API-01
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(ToolRuntimeExtension::new(system_home(), None)))
}

impl ToolRuntimeExtension {
    fn new(
        home: Option<std::path::PathBuf>,
        status_cwd: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            max_parallel_calls: Arc::new(AtomicUsize::new(1)),
            bgtask_timing: Arc::new(BgtaskTimingSampler::default()),
            edit_mode_default: Arc::new(EditModeSampler::default()),
            tool_flags: Arc::new(ToolFlagSampler::default()),
            builtins: Mutex::new(None),
            config_bindings: Mutex::new(None),
            resolution: Arc::new(ConfigResolutionContext::new(home)),
            status_cwd: Mutex::new(status_cwd),
        }
    }

    /// Test-only constructor with an explicitly sampled home instead of the process
    /// environment (`CTR-INV-07`).
    #[cfg(test)]
    fn with_home(home: Option<std::path::PathBuf>) -> Self {
        Self::new(home, None)
    }

    /// Test-only constructor with explicitly sampled home and process cwd (`TOOL-ACC-18`).
    #[cfg(test)]
    fn with_home_and_cwd(
        home: Option<std::path::PathBuf>,
        cwd: std::path::PathBuf,
    ) -> Self {
        Self::new(home, Some(cwd))
    }
    fn config_owners(&self) -> CoreResult<ConfigurationOwners> {
        self.config_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .cloned()
            .ok_or_else(|| CoreError::External {
                extension: "rcode-tool-runtime".to_string(),
                message: "configuration owner bindings were not registered".to_string(),
            })
    }
}

#[async_trait]
impl Extension for ToolRuntimeExtension {
    fn name(&self) -> &str {
        "tool_runtime"
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    /// Owns no external ingress, independent producer loop, or read-only observer.
    ///
    /// Every phase returns promptly without touching an in-flight batch/call, an already-spawned
    /// command process, the root policy, visibility, limits, or the registry; a no-op is the
    /// complete contract.
    ///
    /// Spec: TOOL-API-05, CORE-API-09
    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let _ = (scope, phase);
        Ok(())
    }

    /// Registers validation and stable services without applying candidate-derived settings.
    ///
    /// Spec: TOOL-API-01, TOOL-API-02, CTR-API-02, CTR-API-03
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let owner = bindings::register(scope, self.resolution.as_ref())?;
        config::register_validation(scope, owner.clone())?;
        let shell_owner = shell_bindings::register(scope, self.resolution.as_ref())?;
        shell_bindings::register_validation(scope, shell_owner.clone())?;
        *self
            .config_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(ConfigurationOwners {
                tool_runtime: owner,
                shell: shell_owner,
            });

        let registry = scope
            .get_or_init_service::<ToolRegistry, _>(|| Arc::new(ToolRegistry::new()));
        let virtual_registry = scope.get_or_init_service::<VirtualFileRegistry, _>(|| Arc::new(VirtualFileRegistry::new()));
        tools::fs::artifact::register(
            scope,
            &virtual_registry,
            Arc::clone(&self.tool_flags),
        )?;
        scope.register_service::<virtual_access::CanonicalRegistry>(Arc::new(virtual_access::CanonicalRegistry(virtual_registry)))?;
        scope.register_service::<ApprovalBroker>(Arc::new(ApprovalBroker::default()))?;
        let prompt_registry = scope.get_or_init_service::<rcode_system_prompt_contract::SystemPromptRegistry, _>(
            || Arc::new(rcode_system_prompt_contract::SystemPromptRegistry::default()),
        );
        let workspace_context: Arc<dyn rcode_system_prompt_contract::SystemPromptProvider> =
            Arc::new(prompt::WorkspaceContextProvider::new(Arc::clone(
                &self.edit_mode_default,
            )));
        prompt_registry.register(workspace_context)?;

        let status_registry = scope.get_or_init_service::<StatusBarRegistry, _>(|| {
            Arc::new(StatusBarRegistry::default())
        });
        let captured_cwd = self
            .status_cwd
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .or_else(|| std::env::current_dir().ok());
        status::register_providers(
            &status_registry,
            self.resolution
                .home_dir()
                .map(std::path::Path::to_path_buf),
            captured_cwd,
        )?;

        // Reserve every built-in name unconditionally for the registry lifetime, even when the
        // tool is disabled or the spawner turns out to be unavailable at `post_init`.
        let read_file = registry.reserve("read")?;
        let write_file = registry.reserve("write")?;
        let edit = registry.reserve("edit")?;
        let shell = registry.reserve("shell")?;
        let spawn_subagent = registry.reserve("spawn_subagent")?;
        let spawn_custom_subagent = registry.reserve("spawn_custom_subagent")?;
        let resume_subagent = registry.reserve("resume_subagent")?;
        let dynamic_tool = registry.reserve(rcode_protocol::DYNAMIC_TOOL_BRIDGE_NAME)?;
        let bgtask_list = registry.reserve(tools::BGTASK_LIST_TOOL_NAME)?;
        let bgtask_get = registry.reserve(tools::BGTASK_GET_TOOL_NAME)?;
        let bgtask_stop = registry.reserve(tools::BGTASK_STOP_TOOL_NAME)?;
        let bgtask_wait = registry.reserve(tools::BGTASK_WAIT_TOOL_NAME)?;

        // Keep exact bound built-in handles in the executor before they are callable-bound.
        let shell_tool: Arc<dyn Tool> = Arc::new(tools::ShellTool);
        let dynamic_tool_tool: Arc<dyn Tool> = Arc::new(tools::DynamicToolBridge);
        let subagent_tools = Arc::new(executor::SubagentToolBindings::default());
        let subagent_limits = Arc::new(std::sync::RwLock::new(tools::SubagentLimits::default()));
        let owner_for_executor = self.config_owners()?.tool_runtime;
        let executor = Arc::new(executor::ToolRuntimeExecutor::new(
            Arc::clone(&registry),
            Arc::clone(&shell_tool),
            Arc::clone(&subagent_tools),
            Arc::clone(&self.max_parallel_calls),
            Arc::clone(&self.bgtask_timing),
            Arc::clone(&self.edit_mode_default),
            Arc::clone(&subagent_limits),
            Arc::clone(&self.tool_flags),
            owner_for_executor,
        ));

        *self.builtins.lock().unwrap_or_else(PoisonError::into_inner) = Some(BuiltinBindings {
            registry: Arc::clone(&registry),
            read_file,
            write_file,
            edit,
            shell,
            executor: Arc::clone(&executor),
            shell_tool: Arc::clone(&shell_tool),
            spawn_subagent,
            spawn_custom_subagent,
            resume_subagent,
            dynamic_tool,
            dynamic_tool_tool,
            bgtask_list,
            bgtask_get,
            bgtask_stop,
            bgtask_wait,
            subagent_tools,
            subagent_limits,
            spawner_bound: false,
            post_initialized: false,
        });

        let executor: Arc<dyn ToolExecutor> = executor;
        scope.register_service::<dyn ToolExecutor>(executor)?;
        Ok(())
    }

    /// Installs the validated effective policy and callable tools after startup validation.
    ///
    /// The spawner service is registered during the complete `init` pass, so its owner-static
    /// role projection is available here before `agent_runtime::post_init` activates settings.
    ///
    /// Spec: TOOL-API-01, TOOL-API-04, TOOL-DEC-03, TOOL-DEC-04
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let owners = self.config_owners()?;
        let mut guard = self.builtins.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(bindings) = guard.as_mut() else {
            return Err(CoreError::External {
                extension: "rcode-tool-runtime".to_string(),
                message: "post_init ran before the built-in names were reserved".to_string(),
            });
        };
        if bindings.post_initialized {
            return Ok(());
        }

        // Startup validation has already evaluated this effective snapshot. Read it once for all
        // initial runtime settings and bindings; no configuration is applied during validation.
        let snapshot = scope.config();
        let configuration = config::load(&owners.tool_runtime, Arc::clone(&snapshot))?;
        configuration.validate().map_err(|diagnostic| {
            CoreError::Config(format!("{diagnostic} ({})", diagnostic.code()))
        })?;
        let shell_configuration = shell_bindings::load(&owners.shell, snapshot)?;
        shell_configuration.validate().map_err(|diagnostic| {
            CoreError::Config(format!("{diagnostic} ({})", diagnostic.code()))
        })?;
        self.edit_mode_default.apply(&configuration);
        self.tool_flags.apply(&configuration);
        // Session defaults and rules are captured per session; the shared per-agent edit state
        // remains attached once here and keeps its snapshots across contextual mode changes.
        let edit_state = Arc::new(tools::EditState::new(
            Arc::clone(&self.edit_mode_default),
            Arc::clone(&self.tool_flags),
        ));
        edit_state.set_workspace_owner(owners.tool_runtime.clone());
        bindings
            .executor
            .set_edit_state(Arc::clone(&edit_state));
        let write_tool: Arc<dyn Tool> = Arc::new(tools::WriteFileTool);
        let read_impl = Arc::new(tools::ReadFileTool::new(Arc::clone(&edit_state)));
        let edit_impl = Arc::new(tools::EditTool::new(Arc::clone(&edit_state)));
        let read_tool: Arc<dyn Tool> = read_impl.clone();
        let edit_tool: Arc<dyn Tool> = edit_impl.clone();
        bindings.executor.set_bound_fs_tools(
            Arc::clone(&read_tool),
            Arc::clone(&write_tool),
            Arc::clone(&edit_tool),
            read_impl,
            edit_impl,
        );
        bindings.registry.register_reserved(
            &bindings.read_file,
            read_tool,
            visibility(configuration.enable_builtin_fs),
        )?;
        bindings.registry.register_reserved(
            &bindings.write_file,
            write_tool,
            visibility(configuration.enable_builtin_fs),
        )?;
        bindings.registry.register_reserved(
            &bindings.edit,
            edit_tool,
            visibility(configuration.enable_builtin_fs),
        )?;
        bindings.registry.register_reserved(
            &bindings.shell,
            Arc::clone(&bindings.shell_tool),
            visibility(shell_configuration.enabled),
        )?;
        bindings
            .executor
            .set_bound_dynamic_tool(Arc::clone(&bindings.dynamic_tool_tool));
        bindings.registry.register_reserved(
            &bindings.dynamic_tool,
            Arc::clone(&bindings.dynamic_tool_tool),
            visibility(configuration.enable_dynamic_tool),
        )?;
        // Management tools are ordinary visible built-ins bound unconditionally: the per-batch
        // `BgTaskOwner` is resolved from the caller scope at execution because composition does
        // not register an owner at the root scope.
        bindings.registry.register_reserved(
            &bindings.bgtask_list,
            Arc::new(tools::BgtaskListTool),
            ToolVisibility::Visible,
        )?;
        bindings.registry.register_reserved(
            &bindings.bgtask_get,
            Arc::new(tools::BgtaskGetTool),
            ToolVisibility::Visible,
        )?;
        bindings.registry.register_reserved(
            &bindings.bgtask_stop,
            Arc::new(tools::BgtaskStopTool),
            ToolVisibility::Visible,
        )?;
        bindings.registry.register_reserved(
            &bindings.bgtask_wait,
            Arc::new(tools::BgtaskWaitTool),
            ToolVisibility::Visible,
        )?;

        if let Some(spawner) = scope.service::<dyn SubagentSpawner>() {
            *bindings
                .subagent_limits
                .write()
                .unwrap_or_else(PoisonError::into_inner) = tools::SubagentLimits {
                allow_builtin: configuration.enable_builtin_subagent_tool,
                allow_custom: configuration.enable_custom_subagent,
            };
            let spawn_subagent_implementation =
                Arc::new(tools::SpawnSubagentTool::new(Arc::clone(&spawner)));
            let spawn_subagent_tool: Arc<dyn Tool> = spawn_subagent_implementation.clone();
            bindings.registry.register_reserved(
                &bindings.spawn_subagent,
                Arc::clone(&spawn_subagent_tool),
                visibility(configuration.enable_builtin_subagent_tool),
            )?;
            bindings.subagent_tools.bind_spawn_subagent(
                spawn_subagent_tool,
                spawn_subagent_implementation,
            );

            let spawn_custom_implementation = Arc::new(tools::SpawnCustomSubagentTool);
            let spawn_custom_tool: Arc<dyn Tool> = spawn_custom_implementation.clone();
            bindings.registry.register_reserved(
                &bindings.spawn_custom_subagent,
                Arc::clone(&spawn_custom_tool),
                visibility(configuration.enable_custom_subagent),
            )?;
            bindings.subagent_tools.bind_spawn_custom_subagent(
                spawn_custom_tool,
                spawn_custom_implementation,
            );

            let resume_implementation = Arc::new(tools::ResumeSubagentTool::new(
                Arc::clone(&spawner),
                Arc::clone(&bindings.subagent_limits),
            ));
            let resume_tool: Arc<dyn Tool> = resume_implementation.clone();
            bindings.registry.register_reserved(
                &bindings.resume_subagent,
                Arc::clone(&resume_tool),
                visibility(
                    configuration.enable_builtin_subagent_tool
                        || configuration.enable_custom_subagent,
                ),
            )?;
            bindings
                .subagent_tools
                .bind_resume_subagent(resume_tool, resume_implementation);
            bindings.spawner_bound = true;
        }

        scope.set_local(
            &keys::WORKSPACE_POLICY,
            configuration.to_policy(&shell_configuration),
        );
        self.max_parallel_calls
            .store(configuration.max_parallel_calls, Ordering::Relaxed);
        self.bgtask_timing.apply(&configuration);
        bindings.post_initialized = true;
        Ok(())
    }
    /// Applies committed `"tool_runtime"` snapshots to the root policy until cancellation,
    /// always using the root scope as the sanctioned `workspace.policy` writer.
    ///
    /// Spec: TOOL-API-01, TOOL-API-02, CTR-INV-04
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let mut reloaded = scope
            .event_bus()
            .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        // Reconcile any reload that committed between `init` and this subscription.
        self.apply_reload(&scope);

        loop {
            let cancelled = scope.cancellation().cancelled();
            pin_mut!(cancelled);
            let received = reloaded.recv();
            pin_mut!(received);
            match future::select(cancelled, received).await {
                Either::Left(_) => return Ok(()),
                Either::Right((Some(_), _)) => self.apply_reload(&scope),
                Either::Right((None, _)) => return Ok(()),
            }
        }
    }
}

impl ToolRuntimeExtension {
    fn apply_reload(&self, scope: &Scope) {
        let owners = match self.config_owners() {
            Ok(owners) => owners,
            Err(error) => {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "ignoring tool_runtime reload without owner bindings"
                );
                return;
            }
        };
        let snapshot = scope.config();
        let configuration = match config::load(&owners.tool_runtime, Arc::clone(&snapshot)) {
            Ok(configuration) => configuration,
            Err(error) => {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "ignoring unreadable tool_runtime configuration"
                );
                return;
            }
        };
        let shell_configuration = match shell_bindings::load(&owners.shell, snapshot) {
            Ok(configuration) => configuration,
            Err(error) => {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "ignoring unreadable shell configuration"
                );
                return;
            }
        };
        if let Err(reason) = configuration.validate() {
            tracing::warn!(%reason, "ignoring invalid tool_runtime configuration");
            return;
        }
        if let Err(reason) = shell_configuration.validate() {
            tracing::warn!(%reason, "ignoring invalid shell configuration");
            return;
        }
        let mut guard = self.builtins.lock().unwrap_or_else(PoisonError::into_inner);
        {
            let Some(bindings) = guard.as_mut() else {
                tracing::warn!("ignoring tool_runtime reload before built-in names were reserved");
                return;
            };
            if !bindings.post_initialized {
                tracing::warn!("ignoring tool_runtime reload before built-in tools were bound");
                return;
            }
            let updates = bindings.visibility_updates(&configuration, &shell_configuration);
            // Install the new root policy before making any newly enabled built-in visible, so
            // a call that resolves the shell under the new visibility cannot capture the old
            // policy. The visibility transaction is still the commit point: if it fails, the
            // previous policy is restored and limits/timing remain unchanged.
            let commit = install_root_policy_before_visibility(
                scope,
                configuration.to_policy(&shell_configuration),
                || bindings.registry.set_visibility_batch(&updates),
            );
            drop(updates);
            if let Err(error) = commit {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "failed to commit tool_runtime built-in visibility batch"
                );
                return;
            }
            if bindings.spawner_bound {
                *bindings
                    .subagent_limits
                    .write()
                    .unwrap_or_else(PoisonError::into_inner) = tools::SubagentLimits {
                    allow_builtin: configuration.enable_builtin_subagent_tool,
                    allow_custom: configuration.enable_custom_subagent,
                };
            }
        }
        drop(guard);

        self.max_parallel_calls
            .store(configuration.max_parallel_calls, Ordering::Relaxed);
        self.bgtask_timing.apply(&configuration);
        self.edit_mode_default.apply(&configuration);
        self.tool_flags.apply(&configuration);
    }
}

/// Installs `policy` in the root scope, then runs the visibility commit closure.
///
/// The policy is installed first so a concurrent call that observes newly visible tools also
/// observes the matching policy. If `commit_visibility` fails, the previously installed root
/// policy is restored and its error is returned, leaving reload state unchanged.
///
/// Spec: TOOL-API-02, TOOL-API-04
fn install_root_policy_before_visibility<F>(
    scope: &Scope,
    policy: rcode_protocol::WorkspacePolicy,
    commit_visibility: F,
) -> CoreResult<()>
where
    F: FnOnce() -> CoreResult<()>,
{
    let previous =
        scope.get_local::<rcode_protocol::WorkspacePolicy>(&keys::WORKSPACE_POLICY)?;
    scope.set_local(&keys::WORKSPACE_POLICY, policy);
    match commit_visibility() {
        Ok(()) => Ok(()),
        Err(error) => {
            match previous {
                Some(previous) => scope.set_local(&keys::WORKSPACE_POLICY, previous),
                None => {
                    if let Err(restore_error) = scope
                        .remove_local::<rcode_protocol::WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                    {
                        tracing::warn!(
                            restore_error = %restore_error.diagnostic(),
                            "failed to restore absent workspace policy after reload failure"
                        );
                    }
                }
            }
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{
        keys, ShellAction, ShellMatch, ShellOperationKind, ShellPolicy, ShellRule, WorkspacePolicy,
    };
    use serde_json::json;

    fn document(workspace_root: serde_json::Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert(
            config::NAMESPACE.to_string(),
            json!({
                "workspace_root": workspace_root,
                "default_timeout_ms": 5_000,
                "bgtask_auto_after_ms": 120_000,
                "bgtask_wake_delay_ms": 5_000,
                "max_output_chars": 4_096,
                "max_parallel_calls": 4,
                "enable_builtin_fs": true,
                "edit_mode": "sloppy",
                "file_policy": [],
                "enable_builtin_subagent_tool": true,
            }),
        );
        document
    }

    #[tokio::test]
    async fn invalid_initial_configuration_does_not_activate_tools_or_policy() {
        let scope = Scope::new_root(document(json!("~/project")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");

        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");
        assert!(registry.is_reserved("read"));
        assert!(registry.is_reserved("shell"));
        assert!(!registry.is_registered("read"));
        assert!(!registry.is_registered("shell"));
        assert!(scope.service::<dyn ToolExecutor>().is_some());
        assert!(scope.service::<ApprovalBroker>().is_some());
        assert!(scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .is_none());

        let error = extension
            .post_init(&scope)
            .await
            .expect_err("missing home rejects activation");
        assert!(error.to_string().contains("missing_home"));
        assert!(!registry.is_registered("read"));
        assert!(scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .is_none());
    }

    #[tokio::test]
    async fn post_init_resolves_a_home_reference_into_the_trusted_policy() {
        let scope = Scope::new_root(document(json!("~/project")));
        let extension =
            ToolRuntimeExtension::with_home(Some(std::path::PathBuf::from("/home/user")));
        extension.init(&scope).await.expect("init installs stable services");

        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");
        assert!(registry.is_reserved("read"));
        assert!(!registry.is_registered("read"));
        assert!(scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .is_none());

        extension
            .post_init(&scope)
            .await
            .expect("home reference resolves during activation");
        assert_eq!(
            scope
                .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                .expect("policy state")
                .expect("policy installed")
                .workspace_root,
            std::path::PathBuf::from("/home/user/project")
        );
        assert!(registry.is_registered("read"));
        assert!(registry.is_registered("shell"));
        assert_eq!(
            scope
                .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                .expect("policy state")
                .expect("policy installed")
                .shell,
            ShellPolicy::default()
        );
    }

    #[tokio::test]
    async fn shell_section_controls_visibility_and_the_root_shell_policy() {
        let mut document = document(json!("."));
        document.insert(
            "shell".to_string(),
            json!({
                "enabled": false,
                "load_profile": false,
                "default_action": "deny",
                "execute_policy": [
                    {
                        "kind": "external",
                        "target": "/bin/echo",
                        "args": ["hi"],
                        "action": "allow"
                    }
                ]
            }),
        );
        let scope = Scope::new_root(document);
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");
        assert!(registry.is_reserved("shell"));
        assert!(!registry.is_registered("shell"));

        extension
            .post_init(&scope)
            .await
            .expect("shell configuration activates");
        assert!(registry.is_registered("shell"));
        assert!(registry.get("shell").is_none());
        let policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert_eq!(
            policy.shell,
            ShellPolicy {
                load_profile: false,
                load_bashrc: true,
                default_action: ShellAction::Deny,
                execute_policy: vec![ShellRule {
                    kind: ShellOperationKind::External,
                    target: "/bin/echo".to_string(),
                    args: Some(vec!["hi".to_string()]),
                    match_mode: ShellMatch::Exact,
                    action: ShellAction::Allow,
                }],
            }
        );
    }

    #[tokio::test]
    async fn committed_shell_reload_updates_policy_and_visibility_atomically() {
        let (scope, authority) = Scope::new_root_with_config_source(document(json!(".")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");

        let mut reloaded = document(json!("."));
        reloaded.insert(
            "shell".to_string(),
            json!({ "enabled": false, "default_action": "allow" }),
        );
        let outcome = authority
            .propose_reload(&scope, reloaded)
            .await
            .expect("valid shell reload commits");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        extension.apply_reload(&scope);
        assert!(registry.get("shell").is_none());
        let policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert_eq!(policy.shell.default_action, ShellAction::Allow);

        let mut invalid = document(json!("."));
        invalid.insert(
            "shell".to_string(),
            json!({ "enabled": true, "backend": "native" }),
        );
        assert!(authority.propose_reload(&scope, invalid).await.is_err());
        extension.apply_reload(&scope);
        assert!(registry.get("shell").is_none());
        let unchanged = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert_eq!(unchanged.shell, policy.shell);

        let mut enabled = document(json!("."));
        enabled.insert(
            "shell".to_string(),
            json!({ "enabled": true, "default_action": "deny" }),
        );
        let outcome = authority
            .propose_reload(&scope, enabled)
            .await
            .expect("valid shell enablement commits");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        extension.apply_reload(&scope);
        assert!(registry.get("shell").is_some());
        let enabled_policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert_eq!(enabled_policy.shell.default_action, ShellAction::Deny);
    }

    #[test]
    fn reload_commits_policy_before_visibility_and_keeps_captured_policies_unchanged() {
        let scope = Scope::new_root(document(json!(".")));
        let mut old_policy = ToolRuntimeConfig::default().to_policy(&ShellConfig::default());
        old_policy.shell.default_action = ShellAction::Allow;
        let captured = old_policy.clone();
        scope.set_local(&keys::WORKSPACE_POLICY, old_policy);
        let mut new_policy = ToolRuntimeConfig::default().to_policy(&ShellConfig::default());
        new_policy.shell.default_action = ShellAction::Deny;

        let observed_at_commit = Mutex::new(None);
        install_root_policy_before_visibility(&scope, new_policy, || {
            *observed_at_commit.lock().unwrap() = Some(
                scope
                    .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                    .expect("policy state")
                    .expect("policy installed")
                    .shell
                    .default_action,
            );
            Ok(())
        })
        .expect("visibility commit succeeds");

        assert_eq!(
            *observed_at_commit.lock().unwrap(),
            Some(ShellAction::Deny),
            "visibility must become visible only after the matching policy is installed"
        );
        assert_eq!(
            scope
                .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                .expect("policy state")
                .expect("policy installed")
                .shell
                .default_action,
            ShellAction::Deny
        );
        assert_eq!(
            captured.shell.default_action,
            ShellAction::Allow,
            "an already captured policy must remain unchanged"
        );
    }

    #[test]
    fn failed_visibility_commit_restores_previous_policy_atomically() {
        let scope = Scope::new_root(document(json!(".")));
        let mut old_policy = ToolRuntimeConfig::default().to_policy(&ShellConfig::default());
        old_policy.shell.default_action = ShellAction::Allow;
        scope.set_local(&keys::WORKSPACE_POLICY, old_policy.clone());
        let mut new_policy = ToolRuntimeConfig::default().to_policy(&ShellConfig::default());
        new_policy.shell.default_action = ShellAction::Deny;

        let error = install_root_policy_before_visibility(&scope, new_policy, || {
            Err(CoreError::External {
                extension: "test".to_string(),
                message: "visibility commit failed".to_string(),
            })
        })
        .expect_err("failed commit propagates its error");
        assert!(error.to_string().contains("visibility commit failed"));
        assert_eq!(
            scope
                .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
                .expect("policy state")
                .expect("policy installed"),
            old_policy
        );

        let fresh = Scope::new_root(document(json!(".")));
        let mut candidate = ToolRuntimeConfig::default().to_policy(&ShellConfig::default());
        candidate.shell.default_action = ShellAction::Deny;
        assert!(install_root_policy_before_visibility(&fresh, candidate, || {
            Err(CoreError::External {
                extension: "test".to_string(),
                message: "visibility commit failed".to_string(),
            })
        })
        .is_err());
        assert!(fresh
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .is_none());
    }

    #[tokio::test]
    async fn committed_reload_samples_bgtask_durations_and_rejects_invalid_ones() {
        let (scope, authority) =
            Scope::new_root_with_config_source(document(json!(".")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        assert_eq!(
            extension.bgtask_timing.sample(),
            BgtaskTiming { auto_after_ms: 120_000, wake_delay_ms: 5_000 }
        );

        let mut reloaded = document(json!("."));
        let section = reloaded
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("bgtask_auto_after_ms".to_string(), json!("2s"));
        section.insert("bgtask_wake_delay_ms".to_string(), json!("250ms"));
        let outcome = authority
            .propose_reload(&scope, reloaded)
            .await
            .expect("valid bgtask durations commit");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        extension.apply_reload(&scope);
        assert_eq!(
            extension.bgtask_timing.sample(),
            BgtaskTiming { auto_after_ms: 2_000, wake_delay_ms: 250 }
        );

        let mut invalid = document(json!("."));
        let section = invalid
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("bgtask_auto_after_ms".to_string(), json!("1.5s"));
        assert!(authority.propose_reload(&scope, invalid).await.is_err());
        extension.apply_reload(&scope);
        assert_eq!(
            extension.bgtask_timing.sample(),
            BgtaskTiming { auto_after_ms: 2_000, wake_delay_ms: 250 }
        );
    }

    #[tokio::test]
    async fn committed_default_read_chars_reload_updates_sampler_and_pins_task_local() {
        let (scope, authority) = Scope::new_root_with_config_source(document(json!(".")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        assert_eq!(extension.tool_flags.current_default_read_chars(), 8_000);
        assert_eq!(captured_read_chars(), None);
        let policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        let policy_json = serde_json::to_value(&policy).expect("policy serializes");
        assert!(policy_json.get("default_read_chars").is_none());

        let mut reloaded = document(json!("."));
        reloaded
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section")
            .insert("default_read_chars".to_string(), json!("1.5k"));
        let outcome = authority
            .propose_reload(&scope, reloaded)
            .await
            .expect("valid count string reload commits");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        assert_eq!(extension.tool_flags.current_default_read_chars(), 8_000);
        extension.apply_reload(&scope);
        assert_eq!(extension.tool_flags.current_default_read_chars(), 1_500);

        DEFAULT_READ_CHARS
            .scope(1_500, async {
                assert_eq!(captured_read_chars(), Some(1_500));
                tokio::task::yield_now().await;
                assert_eq!(captured_read_chars(), Some(1_500));
            })
            .await;
        assert_eq!(captured_read_chars(), None);

        let mut zero = document(json!("."));
        zero
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section")
            .insert("default_read_chars".to_string(), json!(0));
        assert_eq!(
            authority
                .propose_reload(&scope, zero)
                .await
                .expect("zero commits")
                .status,
            rcode_core::ConfigReloadStatus::Applied
        );
        extension.apply_reload(&scope);
        assert_eq!(extension.tool_flags.current_default_read_chars(), 0);

        let mut invalid = document(json!("."));
        invalid
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section")
            .insert("default_read_chars".to_string(), json!("8KiB"));
        assert!(authority.propose_reload(&scope, invalid).await.is_err());
        extension.apply_reload(&scope);
        assert_eq!(extension.tool_flags.current_default_read_chars(), 0);
    }

    #[tokio::test]
    async fn initial_disabled_dynamic_flag_hides_the_reserved_bridge() {
        let mut document = document(json!("."));
        document.insert(
            config::NAMESPACE.to_string(),
            json!({
                "workspace_root": ".",
                "enable_builtin_fs": true,
                "enable_dynamic_tool": false,
                "enable_builtin_subagent_tool": true,
            }),
        );
        let scope = Scope::new_root(document);
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");
        assert!(registry.is_reserved("dynamic_tool"));
        assert!(registry.is_registered("dynamic_tool"));
        assert!(registry.get("dynamic_tool").is_none());
        assert!(!extension.tool_flags.sample().enable_dynamic_tool);
        assert!(extension.tool_flags.sample().enable_bgtask);
        assert!(extension.tool_flags.sample().enable_result_capture);
        assert!(extension.tool_flags.sample().enable_result_read);
    }

    #[tokio::test]
    async fn committed_flag_reload_switches_capabilities_and_dynamic_bridge_hot() {
        let (scope, authority) = Scope::new_root_with_config_source(document(json!(".")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        let sampler = Arc::clone(&extension.tool_flags);
        assert_eq!(
            sampler.sample(),
            ToolFlags {
                enable_bgtask: true,
                enable_dynamic_tool: true,
                disable_dynamic_tool_when_native_available: true,
                enable_result_capture: true,
                enable_result_read: true,
                default_read_chars: 8_000,
            }
        );
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");
        assert!(registry.is_reserved("dynamic_tool"));
        assert!(registry.is_registered("dynamic_tool"));
        assert!(registry.get("dynamic_tool").is_some());

        let mut disabled = document(json!("."));
        let section = disabled
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("enable_bgtask".to_string(), json!(false));
        section.insert("enable_dynamic_tool".to_string(), json!(false));
        section.insert(
            "disable_dynamic_tool_when_native_available".to_string(),
            json!(false),
        );
        section.insert("enable_result_capture".to_string(), json!(false));
        section.insert("enable_result_read".to_string(), json!(false));
        let outcome = authority
            .propose_reload(&scope, disabled)
            .await
            .expect("flag reload commits");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        extension.apply_reload(&scope);
        assert_eq!(
            sampler.sample(),
            ToolFlags {
                enable_bgtask: false,
                enable_dynamic_tool: false,
                disable_dynamic_tool_when_native_available: false,
                enable_result_capture: false,
                enable_result_read: false,
                default_read_chars: 8_000,
            }
        );
        assert!(registry.is_reserved("dynamic_tool"));
        assert!(registry.is_registered("dynamic_tool"));
        assert!(registry.get("dynamic_tool").is_none());

        let mut invalid = document(json!("."));
        let section = invalid
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("enable_dynamic_tool".to_string(), json!("true"));
        assert!(authority.propose_reload(&scope, invalid).await.is_err());
        extension.apply_reload(&scope);
        assert!(!sampler.sample().enable_dynamic_tool);
        assert!(registry.get("dynamic_tool").is_none());

        let mut reenabled = document(json!("."));
        let section = reenabled
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("enable_bgtask".to_string(), json!(false));
        section.insert("enable_result_capture".to_string(), json!(false));
        section.insert("enable_result_read".to_string(), json!(false));
        let outcome = authority
            .propose_reload(&scope, reenabled)
            .await
            .expect("selective re-enable commits");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        extension.apply_reload(&scope);
        assert_eq!(
            sampler.sample(),
            ToolFlags {
                enable_bgtask: false,
                enable_dynamic_tool: true,
                disable_dynamic_tool_when_native_available: true,
                enable_result_capture: false,
                enable_result_read: false,
                default_read_chars: 8_000,
            }
        );
        assert!(registry.get("dynamic_tool").is_some());
    }

    #[tokio::test]
    async fn committed_file_policy_reload_updates_the_root_policy_snapshot_hot() {
        use rcode_protocol::{FileAction, FileOperation, FileRule};

        let (scope, authority) = Scope::new_root_with_config_source(document(json!(".")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        let registry = scope
            .require_service::<ToolRegistry>()
            .expect("registry service");
        let initial_policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert!(initial_policy.files.rules.is_empty());
        assert!(registry.get("edit").is_some());
        let captured = initial_policy.clone();

        let mut reloaded = document(json!("."));
        let section = reloaded
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert(
            "file_policy".to_string(),
            json!([
                { "path": "src", "operation": "edit", "recursive": true, "action": "allow" },
                { "path": "secrets", "action": "deny" }
            ]),
        );
        let outcome = authority
            .propose_reload(&scope, reloaded)
            .await
            .expect("valid file policy reload commits");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        assert!(outcome.pending_paths.is_empty());
        extension.apply_reload(&scope);

        let policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert_eq!(
            policy.files.rules,
            vec![
                FileRule {
                    path: std::path::PathBuf::from("src"),
                    operation: Some(FileOperation::Edit),
                    recursive: true,
                    action: FileAction::Allow,
                },
                FileRule {
                    path: std::path::PathBuf::from("secrets"),
                    operation: None,
                    recursive: false,
                    action: FileAction::Deny,
                },
            ]
        );
        assert_eq!(
            captured.files,
            rcode_protocol::FilePolicy::default(),
            "an already captured policy keeps its file rules"
        );
        assert!(registry.get("edit").is_some());
    }

    #[tokio::test]
    async fn committed_edit_mode_reload_updates_owner_default_while_file_policy_applies_hot() {
        use rcode_protocol::{FileAction, FileRule};

        let (scope, authority) = Scope::new_root_with_config_source(document(json!(".")));
        let extension = ToolRuntimeExtension::with_home(None);
        extension.init(&scope).await.expect("init installs stable services");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup configuration");
        extension
            .post_init(&scope)
            .await
            .expect("startup configuration applies");
        assert_eq!(extension.edit_mode_default.sample(), EditMode::Sloppy);

        let mut changed = document(json!("."));
        let section = changed
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("edit_mode".to_string(), json!("hashline"));
        section.insert(
            "file_policy".to_string(),
            json!([{ "path": "deny.txt", "action": "deny" }]),
        );
        let outcome = authority
            .propose_reload(&scope, changed)
            .await
            .expect("candidate with NewSession edit_mode commits as applied");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        assert!(outcome.pending_paths.is_empty());
        extension.apply_reload(&scope);

        let snapshot = scope.config();
        assert_eq!(
            snapshot.raw_section(config::NAMESPACE).and_then(|section| section.get("edit_mode")),
            Some(&json!("hashline"))
        );
        assert_eq!(extension.edit_mode_default.sample(), EditMode::Hashline);
        let policy = scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .expect("policy installed");
        assert_eq!(
            policy.files.rules,
            vec![FileRule {
                path: std::path::PathBuf::from("deny.txt"),
                operation: None,
                recursive: false,
                action: FileAction::Deny,
            }]
        );

        let mut same_mode = document(json!("."));
        let section = same_mode
            .get_mut(config::NAMESPACE)
            .and_then(|value| value.as_object_mut())
            .expect("tool_runtime section");
        section.insert("max_parallel_calls".to_string(), json!(3));
        let outcome = authority
            .propose_reload(&scope, same_mode)
            .await
            .expect("candidate keeping edit_mode unchanged hot-reloads");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Applied);
        assert!(outcome.pending_paths.is_empty());
    }

    #[tokio::test]
    async fn workspace_status_providers_use_live_paths_over_root_configuration() {
        use rcode_protocol::{
            SessionId, StatusDisplayInput, StatusPaths, StatusValueDemand, StatusValueKind,
        };

        fn absolute(parts: &[&str]) -> std::path::PathBuf {
            #[cfg(windows)]
            let mut path = std::path::PathBuf::from("C:\\");
            #[cfg(not(windows))]
            let mut path = std::path::PathBuf::from("/");
            for part in parts {
                path.push(part);
            }
            path
        }

        let home = absolute(&["home", "user"]);
        let cwd = absolute(&["captured", "cwd"]);
        let scope = Scope::new_root(document(json!(absolute(&["configured", "root"]))));
        let extension =
            ToolRuntimeExtension::with_home_and_cwd(Some(home.clone()), cwd.clone());
        extension
            .init(&scope)
            .await
            .expect("init registers workspace status providers");
        let registry = scope
            .require_service::<StatusBarRegistry>()
            .expect("status registry service");
        let declarations = registry.declarations();
        assert_eq!(
            declarations
                .iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["tool_workspace_dir", "tool_workspace_dir_name"]
        );
        let only_paths = StatusValueDemand {
            paths: true,
            ..StatusValueDemand::default()
        };
        assert!(declarations.iter().all(|declaration| {
            declaration.kind == StatusValueKind::Text
                && declaration.demand == only_paths
                && !declaration.description.is_empty()
        }));
        let selection =
            registry.select(["{tool_workspace_dir}", "{tool_workspace_dir_name|raw}"]);
        assert_eq!(selection.demand(), only_paths);
        assert_eq!(
            selection
                .declarations()
                .iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["tool_workspace_dir", "tool_workspace_dir_name"]
        );

        let session = SessionId::new("session-1");
        let project = |paths: Option<&StatusPaths>, session_id: Option<&SessionId>| {
            let input = StatusDisplayInput {
                session_id,
                paths,
                ..StatusDisplayInput::default()
            };
            selection.values(&input)
        };

        let live = StatusPaths {
            scope_id: scope.id(),
            directory: Some(absolute(&["session", "dir"])),
            workspace_root: Some(std::path::PathBuf::from("inherited")),
            base_directory: Some(absolute(&["policy", "base"])),
        };
        let values = project(Some(&live), Some(&session));
        let expected = absolute(&["policy", "base", "inherited"])
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            values.get("tool_workspace_dir").map(String::as_str),
            Some(expected.as_str())
        );
        assert_eq!(
            values.get("tool_workspace_dir_name").map(String::as_str),
            Some("inherited")
        );

        let narrowed = StatusPaths {
            scope_id: scope.id(),
            directory: Some(absolute(&["session", "dir"])),
            workspace_root: Some(std::path::PathBuf::from("narrow").join("ws")),
            base_directory: None,
        };
        let values = project(Some(&narrowed), Some(&session));
        let expected = absolute(&["session", "dir", "narrow", "ws"])
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            values.get("tool_workspace_dir").map(String::as_str),
            Some(expected.as_str())
        );
        assert_eq!(
            values.get("tool_workspace_dir_name").map(String::as_str),
            Some("ws")
        );

        let cwd_only = StatusPaths {
            scope_id: scope.id(),
            directory: None,
            workspace_root: Some(std::path::PathBuf::from("from-cwd")),
            base_directory: None,
        };
        let values = project(Some(&cwd_only), Some(&session));
        let expected = cwd.join("from-cwd").to_string_lossy().into_owned();
        assert_eq!(
            values.get("tool_workspace_dir").map(String::as_str),
            Some(expected.as_str())
        );

        let under_home = StatusPaths {
            scope_id: scope.id(),
            directory: None,
            workspace_root: Some(home.join("project")),
            base_directory: None,
        };
        let values = project(Some(&under_home), Some(&session));
        let expected = std::path::PathBuf::from("~")
            .join("project")
            .to_string_lossy()
            .into_owned();
        assert_eq!(
            values.get("tool_workspace_dir").map(String::as_str),
            Some(expected.as_str())
        );
        assert_eq!(
            values.get("tool_workspace_dir_name").map(String::as_str),
            Some("project")
        );

        assert!(project(Some(&live), None).is_empty());
        assert!(project(None, Some(&session)).is_empty());
    }
}
