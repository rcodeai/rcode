//! Discoverable durable checkpoint storage and its extension lifecycle.
//!
//! `rcode-core` owns the domain-free checkpoint contract but performs no filesystem I/O
//! (`CORE-EXC-02`); this crate owns the file-backed backend and its `Extension` wrapper
//! (`CSP-API-01`, `CSP-DEC-01`, `CSP-DEC-02`).
//!
//! Spec: CSP-API-01..08, CSP-INV-01..09

#![forbid(unsafe_code)]

mod backend;
mod config;

mod bindings;
pub use backend::{
    CheckpointClock, CheckpointFile, CheckpointFs, CheckpointNamespace, FileCheckpointBackend,
    FsEntryKind, FsMetadata, HomeDir, ProcessHomeDir, StdCheckpointFs, SystemCheckpointClock,
};
pub use config::{default_retention, CheckpointConfig};

use async_trait::async_trait;
use rcode_config_contract::{
    BindingRegistry, ConfigPresentationPayload, OwnerRegistration, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigPath, ConfigResolutionContext, CoreError,
    CoreResult, Extension, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Registered extension name (`CSP-API-01`).
const EXTENSION_NAME: &str = "checkpoint_support";

/// Explicit lifetime wrapper around one file-backed namespace backend.
///
/// The extension is stateless for checkpoint participation (`CSP-API-01`): its stored
/// owner registration and backend handles do not contain application checkpoint state.
pub struct CheckpointSupport {
    namespace: Mutex<Option<CheckpointNamespace>>,
    owner_registration: Mutex<Option<OwnerRegistration>>,
    /// The opened backend, created and registered by `post_init` and released by `shutdown`.
    backend: Mutex<Option<Arc<FileCheckpointBackend>>>,
}

impl CheckpointSupport {
    /// Creates the wrapper for one validated namespace segment (`CSP-API-01`, `CSP-API-03`).
    ///
    /// The namespace is supplied here and never read from configuration, so two compositions
    /// cannot silently share a namespace by configuration accident (`CSP-API-02`).
    pub fn new(namespace: CheckpointNamespace) -> CoreResult<Self> {
        Ok(Self::with_namespace(Some(namespace)))
    }

    fn with_namespace(namespace: Option<CheckpointNamespace>) -> Self {
        Self {
            namespace: Mutex::new(namespace),
            owner_registration: Mutex::new(None),
            backend: Mutex::new(None),
        }
    }

    async fn resolve_namespace(&self, scope: &Scope) -> CoreResult<CheckpointNamespace> {
        let mut configured = self.namespace.lock().await;
        if let Some(namespace) = configured.as_ref() {
            return Ok(namespace.clone());
        }
        let namespace = scope.require_service::<CheckpointNamespace>()?.as_ref().clone();
        *configured = Some(namespace.clone());
        Ok(namespace)
    }
}

#[async_trait]
impl Extension for CheckpointSupport {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    /// Soft ordering edge: honored when `config_loader` is registered, ignored otherwise.
    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    /// Spec: CSP-API-01, CSP-API-02, CSP-API-03.
    ///
    /// Registers the side-effect-free validator and normalized restart comparator before the
    /// core startup freeze. Backend activation is deferred to `post_init`, after validation.
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        // Resolve discovery's composition-supplied namespace before any checkpoint I/O.
        self.resolve_namespace(scope).await?;
        let context = ConfigResolutionContext::new(ProcessHomeDir.home());
        let registry =
            scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let owner = bindings::register(&registry, &context)?;
        *self.owner_registration.lock().await = Some(owner.clone());

        let validation_registry = Arc::clone(&registry);
        let validation_owner = owner.clone();
        let validation_context = Arc::new(ConfigResolutionContext::new(
            context.home_dir().map(std::path::Path::to_path_buf),
        ));
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
                let registry = Arc::clone(&validation_registry);
                let owner = validation_owner.clone();
                let context = Arc::clone(&validation_context);
                Box::pin(async move {
                    Ok::<HookOutcome, CoreError>(bindings::validate_candidate(
                        &registry,
                        &owner,
                        context.as_ref(),
                        payload,
                    ))
                })
            })?;
        let presentation_owner = owner.clone();
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, batch| {
                let owner = presentation_owner.clone();
                Box::pin(async move {
                    batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                        bindings::present(&owner, payload)
                    })?;
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            })?;
        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new([config::CONFIG_NAMESPACE, config::DIRECTORY_FIELD])?,
            config::DIRECTORY_COMPARATOR_ID,
            config::compare_directory,
        )?;
        Ok(())
    }


    /// Opens the validated effective backend after startup validation and restart freeze.
    ///
    /// The backend retains a cloned `ConfigStore` for hot retention sampling; the extension
    /// never clones a `Scope`, which would create a `Scope -> Services -> backend -> Scope`
    /// cycle.
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let owner = self
            .owner_registration
            .lock()
            .await
            .clone()
            .ok_or_else(|| {
                CoreError::Config("checkpoint configuration owner is unavailable".to_string())
            })?;
        let registry = scope.require_service::<BindingRegistry>()?;
        let graph = bindings::verify(&registry)?;
        let store = scope.config_store().clone();
        let config = bindings::runtime_config(&owner, &graph, store.current())?;
        let retention_owner = owner.clone();
        let retention_graph = graph.clone();
        let retention_store = store.clone();
        let retention: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(move || {
            bindings::retention_value(
                &retention_owner,
                &retention_graph,
                retention_store.current(),
            )
        });
        let namespace = self
            .namespace
            .lock()
            .await
            .clone()
            .ok_or_else(|| {
                CoreError::Config(
                    "checkpoint namespace was not resolved during initialization".to_string(),
                )
            })?;
        let backend = Arc::new(
            FileCheckpointBackend::open(
                namespace,
                config,
                retention,
                Arc::new(ProcessHomeDir),
                Arc::new(StdCheckpointFs),
                Arc::new(SystemCheckpointClock),
            )
            .await?,
        );
        // Record the opened backend before the (synchronous) service registration so a
        // startup rollback always has a handle to release its namespace lock.
        *self.backend.lock().await = Some(Arc::clone(&backend));
        // A second backend for the same root service is a composition error. The namespace
        // lock must not leak on that failure, so release it before propagating the error.
        if let Err(error) = scope.register_service::<dyn CheckpointBackend>(backend.clone()) {
            let release_result = backend.release_lock().await;
            *self.backend.lock().await = None;
            if let Err(release_error) = release_result {
                tracing::warn!(
                    release_error = %release_error.diagnostic(),
                    "failed to release the checkpoint namespace lock after service registration failed"
                );
            }
            return Err(error);
        }
        Ok(())
    }


    /// Spec: CSP-API-01. Waits for root work cancellation; it owns no ingress or producers.
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        scope.cancellation().cancelled().await;
        Ok(())
    }

    /// Spec: CSP-API-01, CSP-INV-03. Awaits the backend's tracked, cancellation-resumable
    /// release; committed generations are never deleted.
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let backend = self.backend.lock().await.clone();
        match backend {
            Some(backend) => backend.release_lock().await,
            None => Ok(()),
        }
    }
}


/// Static factory consumed by `rcode-build` discovery (`BLD-API-01`, `CSP-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(CheckpointSupport::with_namespace(None)))
}
