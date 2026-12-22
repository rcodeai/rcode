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
mod bindings;
mod events;
mod executor;
mod executor_bgtask;
mod output;
mod policy;
mod tools;

pub use config::ToolRuntimeConfig;

use crate::config::system_home;
use async_trait::async_trait;
use futures_util::future::{self, Either};
use futures_util::pin_mut;
use rcode_core::{
    CheckpointParticipation, ConfigResolutionContext, CoreError, CoreResult, Extension,
    QuiescePhase, Scope, ScopeFilter, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{
    keys, SubagentSpawner, Tool, ToolExecutor, ToolRegistry, ToolReservation, ToolVisibility,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

/// Registry-lifetime ownership handles and bindings for the built-in tool names.
///
/// Spec: TOOL-API-01, TOOL-API-04, TOOL-DEC-04
struct BuiltinBindings {
    registry: Arc<ToolRegistry>,
    read_file: ToolReservation,
    write_file: ToolReservation,
    execute_command: ToolReservation,
    execute_command_tool: Arc<dyn Tool>,
    spawn_subagent: ToolReservation,
    spawn_custom_subagent: ToolReservation,
    resume_subagent: ToolReservation,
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
    ) -> Vec<(&ToolReservation, ToolVisibility)> {
        let mut updates = Vec::with_capacity(6);
        updates.push((&self.read_file, visibility(configuration.enable_builtin_fs)));
        updates.push((&self.write_file, visibility(configuration.enable_builtin_fs)));
        updates.push((
            &self.execute_command,
            visibility(configuration.enable_builtin_command),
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

/// Official tool-runtime extension.
///
/// Spec: TOOL-API-01
pub struct ToolRuntimeExtension {
    max_parallel_calls: Arc<AtomicUsize>,
    bgtask_timing: Arc<BgtaskTimingSampler>,
    builtins: Mutex<Option<BuiltinBindings>>,
    config_bindings: Mutex<Option<bindings::OwnerBindings>>,
    resolution: Arc<ConfigResolutionContext>,
}

/// Static factory used by `rcode-build` discovery.
///
/// Spec: TOOL-API-01, BLD-API-01
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(ToolRuntimeExtension {
        max_parallel_calls: Arc::new(AtomicUsize::new(1)),
        bgtask_timing: Arc::new(BgtaskTimingSampler::default()),
        builtins: Mutex::new(None),
        config_bindings: Mutex::new(None),
        resolution: Arc::new(ConfigResolutionContext::new(system_home())),
    }))
}

impl ToolRuntimeExtension {
    /// Test-only constructor with an explicitly sampled home instead of the process
    /// environment (`CTR-INV-07`).
    #[cfg(test)]
    fn with_home(home: Option<std::path::PathBuf>) -> Self {
        Self {
            max_parallel_calls: Arc::new(AtomicUsize::new(1)),
            bgtask_timing: Arc::new(BgtaskTimingSampler::default()),
            builtins: Mutex::new(None),
            config_bindings: Mutex::new(None),
            resolution: Arc::new(ConfigResolutionContext::new(home)),
        }
    }
    fn config_owner(&self) -> CoreResult<bindings::OwnerBindings> {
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

    /// The trusted root policy, built-in visibility, live limits, retained reservations, and
    /// registry/executor wiring are all rebuilt from the current configuration and composition
    /// during startup; no tool state enters a checkpoint generation.
    ///
    /// Spec: TOOL-API-05, TOOL-DEC-05, CORE-API-09
    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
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
        *self
            .config_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(owner);

        let registry = scope
            .get_or_init_service::<ToolRegistry, _>(|| Arc::new(ToolRegistry::new()));

        // Reserve every built-in name unconditionally for the registry lifetime, even when the
        // tool is disabled or the spawner turns out to be unavailable at `post_init`.
        let read_file = registry.reserve("read_file")?;
        let write_file = registry.reserve("write_file")?;
        let execute_command = registry.reserve(tools::EXECUTE_COMMAND_TOOL_NAME)?;
        let spawn_subagent = registry.reserve("spawn_subagent")?;
        let spawn_custom_subagent = registry.reserve("spawn_custom_subagent")?;
        let resume_subagent = registry.reserve("resume_subagent")?;
        let bgtask_list = registry.reserve(tools::BGTASK_LIST_TOOL_NAME)?;
        let bgtask_get = registry.reserve(tools::BGTASK_GET_TOOL_NAME)?;
        let bgtask_stop = registry.reserve(tools::BGTASK_STOP_TOOL_NAME)?;
        let bgtask_wait = registry.reserve(tools::BGTASK_WAIT_TOOL_NAME)?;

        // Keep the exact command implementation in the executor before it is callable-bound.
        let execute_command_tool: Arc<dyn Tool> = Arc::new(tools::ExecuteCommandTool);
        let subagent_tools = Arc::new(executor::SubagentToolBindings::default());
        let subagent_limits = Arc::new(std::sync::RwLock::new(tools::SubagentLimits::default()));

        *self.builtins.lock().unwrap_or_else(PoisonError::into_inner) = Some(BuiltinBindings {
            registry: Arc::clone(&registry),
            read_file,
            write_file,
            execute_command,
            execute_command_tool: Arc::clone(&execute_command_tool),
            spawn_subagent,
            spawn_custom_subagent,
            resume_subagent,
            bgtask_list,
            bgtask_get,
            bgtask_stop,
            bgtask_wait,
            subagent_tools: Arc::clone(&subagent_tools),
            subagent_limits: Arc::clone(&subagent_limits),
            spawner_bound: false,
            post_initialized: false,
        });

        let executor: Arc<dyn ToolExecutor> = Arc::new(executor::ToolRuntimeExecutor::new(
            Arc::clone(&registry),
            execute_command_tool,
            subagent_tools,
            Arc::clone(&self.max_parallel_calls),
            Arc::clone(&self.bgtask_timing),
            subagent_limits,
        ));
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
        let owner = self.config_owner()?;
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
        let configuration = config::load(&owner, scope.config())?;
        bindings.registry.register_reserved(
            &bindings.read_file,
            Arc::new(tools::ReadFileTool),
            visibility(configuration.enable_builtin_fs),
        )?;
        bindings.registry.register_reserved(
            &bindings.write_file,
            Arc::new(tools::WriteFileTool),
            visibility(configuration.enable_builtin_fs),
        )?;
        bindings.registry.register_reserved(
            &bindings.execute_command,
            Arc::clone(&bindings.execute_command_tool),
            visibility(configuration.enable_builtin_command),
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

        scope.set_local(&keys::WORKSPACE_POLICY, configuration.to_policy());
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
        let owner = match self.config_owner() {
            Ok(owner) => owner,
            Err(error) => {
                tracing::warn!(%error, "ignoring tool_runtime reload without owner bindings");
                return;
            }
        };
        let configuration = match config::load(&owner, scope.config()) {
            Ok(configuration) => configuration,
            Err(error) => {
                tracing::warn!(%error, "ignoring unreadable tool_runtime configuration");
                return;
            }
        };
        if let Err(reason) = configuration.validate() {
            tracing::warn!(%reason, "ignoring invalid tool_runtime configuration");
            return;
        }
        // Commit the complete bound visibility group first; a failed transaction (or any
        // reservation-only entry) leaves both policy and every built-in visibility unchanged.
        let mut guard = self.builtins.lock().unwrap_or_else(PoisonError::into_inner);
        {
            let Some(bindings) = guard.as_mut() else {
                tracing::warn!("ignoring tool_runtime reload before built-in names were reserved");
                return;
            };
            let updates = bindings.visibility_updates(&configuration);
            let mut limits = bindings
                .subagent_limits
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if let Err(error) = bindings.registry.set_visibility_batch(&updates) {
                tracing::warn!(%error, "failed to commit tool_runtime built-in visibility batch");
                return;
            }
            if bindings.spawner_bound {
                *limits = tools::SubagentLimits {
                    allow_builtin: configuration.enable_builtin_subagent_tool,
                    allow_custom: configuration.enable_custom_subagent,
                };
            }
            drop(limits);
        }
        drop(guard);

        scope.set_local(&keys::WORKSPACE_POLICY, configuration.to_policy());
        self.max_parallel_calls
            .store(configuration.max_parallel_calls, Ordering::Relaxed);
        self.bgtask_timing.apply(&configuration);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{keys, WorkspacePolicy};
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
                "max_output_bytes": 4_096,
                "allowed_commands": [],
                "max_parallel_calls": 4,
                "enable_builtin_fs": true,
                "enable_builtin_command": true,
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
        assert!(registry.is_reserved("read_file"));
        assert!(!registry.is_registered("read_file"));
        assert!(scope.service::<dyn ToolExecutor>().is_some());
        assert!(scope
            .get_local::<WorkspacePolicy>(&keys::WORKSPACE_POLICY)
            .expect("policy state")
            .is_none());

        let error = extension
            .post_init(&scope)
            .await
            .expect_err("missing home rejects activation");
        assert!(error.to_string().contains("missing_home"));
        assert!(!registry.is_registered("read_file"));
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
        assert!(registry.is_reserved("read_file"));
        assert!(!registry.is_registered("read_file"));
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
        assert!(registry.is_registered("read_file"));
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
}
