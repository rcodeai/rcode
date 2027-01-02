//! `rcode-workspace-trust` extension root (`WTR-API-01`).
//!
//! Registers the canonical read-only root `Arc<dyn WorkspaceTrustGate>`, the ordinary
//! `SharedCommand` `/trust`, and global `workspace_trust.*` settings plus lazy project rules. Owns no model
//! mutation tool, VFS path, RPC surface, or creation observer/notice (`WTR-EXC-02/04`).
#![forbid(unsafe_code)]

mod command;
mod config;
mod instructions;
mod store;

#[cfg(test)]
mod command_tests;
#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod test_support;

use command::TrustFence;
use rcode_core::{CoreError, CoreResult, Extension, QuiescePhase, Scope, ScopeFilter};
use rcode_protocol::{CommandRegistry, DataStore};
use rcode_system_prompt_contract::SystemPromptRegistry;
use rcode_workspace_trust_contract::WorkspaceTrustGate;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use store::TrustStore;

const EXTENSION_NAME: &str = "workspace_trust";

pub struct WorkspaceTrustExtension {
    captured_cwd: Option<PathBuf>,
    inner: Mutex<Option<Arc<ExtensionShared>>>,
}

struct ExtensionShared {
    store: Arc<TrustStore>,
    fence: Arc<TrustFence>,
    instructions: Arc<instructions::InstructionsController>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl WorkspaceTrustExtension {
    pub fn new() -> Self {
        Self {
            captured_cwd: std::env::current_dir().ok(),
            inner: Mutex::new(None),
        }
    }

    /// Builds with an explicit captured base-cwd seam (`CTR-INV-07` isolated tests and hosts).
    pub fn with_base_dir(captured_cwd: Option<PathBuf>) -> Self {
        Self { captured_cwd, inner: Mutex::new(None) }
    }
}

impl Default for WorkspaceTrustExtension {
    fn default() -> Self {
        Self::new()
    }
}

/// Factory declared in `[package.metadata.rcode]` (`EXT-INV-02`, `WTR-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(WorkspaceTrustExtension::new()))
}

#[async_trait::async_trait]
impl Extension for WorkspaceTrustExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "data_store"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if lock(&self.inner).is_some() {
            return Err(CoreError::InvalidLifecycleState {
                expected: "uninitialized workspace_trust extension",
                actual: "workspace_trust already initialized",
            });
        }
        let root = scope.clone();
        let master_enabled: Arc<dyn Fn() -> bool + Send + Sync> = {
            let root = root.clone();
            Arc::new(move || config::master_enabled(&root))
        };
        // Storage stays disabled until `post_init` confirms `data_root()`.
        let store = TrustStore::new(scope.service::<dyn DataStore>(), scope.clone(), master_enabled.clone());
        let weak_store = Arc::downgrade(&store);
        scope.config_store().register_observer(
            "workspace_trust.master_switch",
            move |_previous, effective| {
                if let Some(store) = weak_store.upgrade() {
                    store.observe_master_snapshot(effective);
                }
            },
        )?;
        scope.register_service::<dyn WorkspaceTrustGate>(store.gate())?;

        config::register_enabled_config(scope)?;

        let fence = Arc::new(TrustFence::default());
        let command_registry = scope.get_or_init_service(|| Arc::new(CommandRegistry::new()));
        command_registry.register(Arc::new(command::TrustCommand::new(
            Arc::clone(&store),
            root,
            master_enabled,
            self.captured_cwd.clone(),
            Arc::clone(&fence),
        )))?;

        // WTR-API-02: single ProjectRules provider, SESSION_BEFORE_TURN hook, and
        // Session-scoped `tool.file_visited` observation (never tool pre/post hooks).
        let instructions = instructions::InstructionsController::new(
            scope.clone(),
            store.gate(),
            Arc::clone(&fence),
        );
        let prompt_registry: Arc<SystemPromptRegistry> =
            scope.get_or_init_service(|| Arc::new(SystemPromptRegistry::new()));
        prompt_registry.register(instructions.provider())?;
        instructions.register_turn_hook(scope)?;
        let visited_rx = scope.event_bus().subscribe_observer(
            &rcode_protocol::topics::TOOL_FILE_VISITED,
            ScopeFilter::All,
        )?;
        let closed_rx = scope.event_bus().subscribe_observer(
            &rcode_protocol::topics::SESSION_CLOSED,
            ScopeFilter::All,
        )?;
        instructions.spawn_observer(visited_rx, closed_rx);

        *lock(&self.inner) = Some(Arc::new(ExtensionShared { store, fence, instructions }));
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let inner = lock(&self.inner).clone().ok_or_else(|| {
            CoreError::InvalidLifecycleState {
                expected: "initialized workspace_trust extension",
                actual: "uninitialized workspace_trust extension",
            }
        })?;
        if let Some(data_store) = scope.service::<dyn DataStore>() {
            inner.store.set_store(data_store);
        }
        // Enables DataStore iff data_root() is available; otherwise trust stays fail-closed.
        inner.store.refresh_storage_availability();
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        scope.cancellation().cancelled().await;
        Ok(())
    }

    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let Some(inner) = lock(&self.inner).clone() else {
            return Ok(());
        };
        match phase {
            QuiescePhase::StopIngress => {
                inner.fence.ingress_stopped.store(true, Ordering::Release);
                inner.instructions.seal_ingress();
                inner.store.seal();
            }
            QuiescePhase::DrainProducers => {
                inner.instructions.drain_producers().await;
            }
            QuiescePhase::DrainObservers => {
                inner.fence.ingress_stopped.store(true, Ordering::Release);
                inner.fence.drained.store(true, Ordering::Release);
                inner.instructions.seal_ingress();
                inner.instructions.stop_observer().await;
                inner.instructions.drain_producers().await;
                inner.instructions.clear_transient();
                inner.store.seal();
                inner.store.clear_memory();
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let taken = lock(&self.inner).take();
        if let Some(inner) = taken {
            inner.fence.ingress_stopped.store(true, Ordering::Release);
            inner.fence.drained.store(true, Ordering::Release);
            inner.instructions.seal_ingress();
            inner.instructions.stop_observer().await;
            inner.instructions.clear_transient();
            inner.store.seal();
            inner.store.clear_memory();
        }
        Ok(())
    }
}
