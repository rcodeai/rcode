//! `rcode-mcp` extension root: lifecycle, missing-only root `DeferredToolSet`, service/VFS/command/
//! prompt/CQC registration, supervision wiring, and graceful drain fences.
//!
//! Spec: MCP-API-01..06, MCP-INV-01..09, MCP-EXC-01..07, EXT-INV-01, EXT-INV-07
#![forbid(unsafe_code)]

pub mod bindings;
pub mod command;
pub mod config;
pub mod discovery;
pub mod error;
pub(crate) mod lifecycle;
pub mod prompt;
pub mod server;
pub mod state;
pub mod tool;
pub mod transport;
pub mod vfs;

use crate::config::{clone_context, parse_mcp_config};
use crate::discovery::Discovery;
use crate::server::McpSupervisor;
use crate::state::{McpPresentationPolicy, McpShared};
use rcode_core::{
    ConfigResolutionContext, CoreError, CoreResult, Extension, QuiescePhase, Scope,
};
use rcode_protocol::{
    keys, CommandRegistry, DeferredToolPresentationPolicy, DeferredToolSelectionAuthority,
    DeferredToolSet, ToolRegistry, VirtualFileRegistration, VirtualFileRegistry, VirtualFileProvider,
};
use rcode_system_prompt_contract::SystemPromptRegistry;
use rcode_vault_contract::Vault;
use rcode_workspace_trust_contract::WorkspaceTrustGate;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

const EXTENSION_NAME: &str = "mcp";

pub struct McpExtension {
    home: Option<PathBuf>,
    inner: Mutex<Option<Arc<ExtensionShared>>>,
}

struct ExtensionShared {
    shared: Arc<McpShared>,
    supervisor: Arc<McpSupervisor>,
    context: Arc<ConfigResolutionContext>,
    data_root: Option<Arc<rcode_protocol::DataRoot>>,
    virtual_registry: Arc<VirtualFileRegistry>,
    vfs_registration: Mutex<Option<VirtualFileRegistration>>,
    workspaces: Arc<lifecycle::WorkspaceRuntime>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl McpExtension {
    pub fn new() -> Self {
        Self::with_home(system_home())
    }

    /// Builds with an explicit home fact for `~` expansion (`CTR-INV-07` isolated tests).
    pub fn with_home(home: Option<PathBuf>) -> Self {
        Self { home, inner: Mutex::new(None) }
    }

    fn state(&self) -> CoreResult<Arc<ExtensionShared>> {
        lock(&self.inner)
            .clone()
            .ok_or_else(|| CoreError::InvalidLifecycleState {
                expected: "initialized mcp extension",
                actual: "uninitialized mcp extension",
            })
    }
}

impl Default for McpExtension {
    fn default() -> Self {
        Self::new()
    }
}

fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Factory declared in `[package.metadata.rcode]` (`EXT-INV-02`, `BLD-API-01`, `MCP-API-02`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    let extension: Arc<dyn Extension> = Arc::new(McpExtension::new());
    Ok(extension)
}

// Spec: MCP-API-02, MCP-EXC-07 (init performs zero I/O; observer is pure resolve + atomic swap)
#[async_trait::async_trait]
impl Extension for McpExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "tool_runtime", "data_store"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let data_root = scope.service::<rcode_protocol::DataRoot>();
        let context = Arc::new(ConfigResolutionContext::new(self.home.clone()));
        let initial = parse_mcp_config(
            scope.config_store().current().document(),
            &context,
            data_root.as_deref(),
        )
        .unwrap_or_default();

        let shared = Arc::new(McpShared::new(initial, 1));
        shared.set_data_root(data_root.clone());
        shared.set_vault(scope.service::<dyn Vault>());
        shared.set_workspace_services(scope.service::<dyn WorkspaceTrustGate>());

        // Missing-only root DeferredToolSet at keys::TOOL_DEFERRED (`MCP-ACC-01`, `PROTO-API-04`).
        let deferred = match scope.get_local(&keys::TOOL_DEFERRED)? {
            Some(existing) => existing,
            None => {
                let fresh = DeferredToolSet::new();
                scope.set_local(&keys::TOOL_DEFERRED, fresh.clone());
                fresh
            }
        };

        config::register_config(scope, &context, data_root.clone())?;

        let tool_registry = scope.get_or_init_service(|| Arc::new(ToolRegistry::new()));
        let discovery = Discovery::new(
            Arc::clone(&shared),
            deferred,
            tool_registry,
            scope.clone(),
        );
        let supervisor = McpSupervisor::new(Arc::clone(&shared), Arc::clone(&discovery));

        let policy: Arc<dyn DeferredToolPresentationPolicy> =
            Arc::new(McpPresentationPolicy::new(Arc::clone(&shared), Arc::clone(&discovery)));
        scope.register_service::<dyn DeferredToolPresentationPolicy>(policy)?;
        scope.register_service::<dyn DeferredToolSelectionAuthority>(discovery.selection_authority())?;

        let virtual_registry: Arc<VirtualFileRegistry> =
            scope.get_or_init_service(|| Arc::new(VirtualFileRegistry::new()));
        let vfs_provider: Arc<dyn VirtualFileProvider> = discovery.virtual_file_provider();
        let vfs_registration = virtual_registry.register("mcp", vfs_provider)?;

        let prompt_registry =
            scope.get_or_init_service(|| Arc::new(SystemPromptRegistry::default()));
        prompt_registry.register(discovery.prompt_provider())?;

        let command_registry = scope.get_or_init_service(|| Arc::new(CommandRegistry::new()));
        command_registry.register(Arc::new(command::McpCommand::new(
            Arc::clone(&shared),
            Arc::clone(&supervisor),
        )))?;

        // Pure synchronous observer: resolve, atomic swap, config_generation++, memory fence.
        let observer_shared = Arc::clone(&shared);
        let observer_context = clone_context(&context);
        scope.config_store().register_observer("mcp.config", move |_previous, effective| {
            if observer_shared.observers_sealed() {
                return;
            }
            if let Ok(parsed) = parse_mcp_config(
                effective.document(),
                &observer_context,
                observer_shared.data_root().as_deref(),
            ) {
                observer_shared.apply_config(parsed);
            }
        })?;

        *lock(&self.inner) = Some(Arc::new(ExtensionShared {
            shared,
            supervisor,
            context,
            data_root,
            virtual_registry,
            vfs_registration: Mutex::new(Some(vfs_registration)),
            workspaces: Arc::new(lifecycle::WorkspaceRuntime::new()),
        }));
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let inner = self.state()?;
        // Pure ConfigStore::admit; DataStore reads/writes happen later in run supervisors.
        scope.config_store().admit(|snapshot| {
            if let Ok(parsed) = parse_mcp_config(
                snapshot.document(),
                &inner.context,
                inner.data_root.as_deref(),
            ) {
                inner.shared.apply_config(parsed);
            }
        })?;
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let inner = self.state()?;
        inner.shared.set_vault(scope.service::<dyn Vault>());
        inner.shared.set_workspace_services(scope.service::<dyn WorkspaceTrustGate>());
        tokio::try_join!(
            inner.supervisor.run(scope.clone()),
            lifecycle::run_supervised(
                Arc::clone(&inner.shared),
                clone_context(&inner.context),
                scope,
                Arc::clone(&inner.workspaces),
            ),
        )?;
        Ok(())
    }

    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let Ok(inner) = self.state() else {
            return Ok(());
        };
        match phase {
            QuiescePhase::StopIngress => {
                inner.workspaces.release_all(&inner.shared);
                inner.shared.release_all_workspace_servers();
                inner.supervisor.quiesce_stop_ingress().await;
            }
            QuiescePhase::DrainProducers => {
                inner.workspaces.release_all(&inner.shared);
                inner.supervisor.drain_producers().await;
            }
            QuiescePhase::DrainObservers => {
                inner.workspaces.release_all(&inner.shared);
                inner.shared.release_all_workspace_servers();
                inner.supervisor.seal_observers();
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let taken = lock(&self.inner).take();
        if let Some(inner) = taken {
            inner.workspaces.release_all(&inner.shared);
            inner.shared.release_all_workspace_servers();
            inner.supervisor.shutdown().await;
            if let Some(registration) = lock(&inner.vfs_registration).take() {
                let _ = inner.virtual_registry.unregister(&registration);
            }
            inner.shared.seal_observers();
        }
        Ok(())
    }
}
