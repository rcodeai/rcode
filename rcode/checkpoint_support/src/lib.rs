//! Shared durable checkpoint storage and its explicitly registered lifecycle.
//!
//! `rcode-core` owns the domain-free checkpoint contract but performs no filesystem I/O
//! (`CORE-EXC-02`); this crate owns the file-backed backend plus the small `Extension`
//! wrapper a composition registers exactly once (`CSP-API-01`, `CSP-DEC-01`, `CSP-DEC-02`).
//!
//! Spec: CSP-API-01..08, CSP-INV-01..09

#![forbid(unsafe_code)]

mod backend;
mod config;

pub use backend::{
    CheckpointClock, CheckpointFile, CheckpointFs, CheckpointNamespace, FileCheckpointBackend,
    FsEntryKind, FsMetadata, HomeDir, ProcessHomeDir, StdCheckpointFs, SystemCheckpointClock,
};
pub use config::{default_retention, CheckpointConfig};

use async_trait::async_trait;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigPath, ConfigResolutionContext,
    ConfigValidationPayload, CoreError, CoreResult, Extension, HookOutcome, Scope,
    HOOK_CONFIG_VALIDATE,
};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Registered extension name (`CSP-API-01`).
const EXTENSION_NAME: &str = "checkpoint_support";

/// Explicit lifetime wrapper around one file-backed namespace backend.
///
/// The extension itself is stateless for checkpoint purposes (`CSP-API-01`): the durable
/// generation store is the checkpoint mechanism and the wrapper captures no self-state.
pub struct CheckpointSupport {
    namespace: CheckpointNamespace,
    /// The opened backend, created and registered by `init` and released by `shutdown`.
    backend: Mutex<Option<Arc<FileCheckpointBackend>>>,
}

impl CheckpointSupport {
    /// Creates the wrapper for one validated namespace segment (`CSP-API-01`, `CSP-API-03`).
    ///
    /// The namespace is supplied here and never read from configuration, so two compositions
    /// cannot silently share a namespace by configuration accident (`CSP-API-02`).
    pub fn new(namespace: CheckpointNamespace) -> CoreResult<Self> {
        Ok(Self { namespace, backend: Mutex::new(None) })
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
    /// Registers the side-effect-free validator and the normalized restart comparator before
    /// the core startup freeze, opens the backend and acquires the namespace lock, and only
    /// then registers the singular root `dyn CheckpointBackend` service. The backend retains
    /// a cloned `ConfigStore` for hot retention sampling; the extension never clones a
    /// `Scope`, which would create a `Scope -> Services -> backend -> Scope` cycle.
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let context = Arc::new(ConfigResolutionContext::new(ProcessHomeDir.home()));
        let hook_context = Arc::clone(&context);
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
                let context = Arc::clone(&hook_context);
                Box::pin(async move {
                    Ok::<HookOutcome, CoreError>(validate_checkpoint_config(&context, payload))
                })
            })?;
        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new([config::CONFIG_NAMESPACE, config::DIRECTORY_FIELD])?,
            config::DIRECTORY_COMPARATOR_ID,
            config::compare_directory,
        )?;
        // Fail before any filesystem work on a malformed section; the startup validation
        // pass repeats this side-effect-free check for every candidate (`CSP-API-02`).
        let config: CheckpointConfig =
            match scope.config().section(config::CONFIG_NAMESPACE) {
                Ok(Some(config)) => config,
                Ok(None) => CheckpointConfig::default(),
                Err(_) => {
                    return Err(CoreError::Config(
                        "invalid 'checkpoint' configuration".to_string(),
                    ))
                }
            };
        config::validate(&config, &context)?;

        let backend = Arc::new(
            FileCheckpointBackend::open_default(
                self.namespace.clone(),
                scope.config_store().clone(),
            )
            .await?,
        );
        // Record the opened backend before the (synchronous) service registration so a
        // dropped init future can never leave a registered service with no `shutdown`
        // handle to release its namespace lock.
        *self.backend.lock().await = Some(Arc::clone(&backend));
        // A second backend for the same root service is a composition error. The namespace
        // lock must not leak on that failure, so release it before propagating the error.
        if let Err(error) = scope.register_service::<dyn CheckpointBackend>(backend.clone()) {
            let release_result = backend.release_lock().await;
            *self.backend.lock().await = None;
            if let Err(release_error) = release_result {
                tracing::warn!(
                    %release_error,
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
    /// release; committed generations are never deleted here.
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        let backend = self.backend.lock().await.clone();
        match backend {
            Some(backend) => backend.release_lock().await,
            None => Ok(()),
        }
    }
}

/// Startup and reload validator for the optional `"checkpoint"` section (`CSP-API-02`).
///
/// Side-effect-free and idempotent: it resolves only through the immutable injected context,
/// never reads home again, creates directories, opens locks, or touches checkpoint files.
/// Rejection reasons are value-free resolver or field diagnostics.
fn validate_checkpoint_config(
    context: &ConfigResolutionContext,
    payload: &mut ConfigValidationPayload,
) -> HookOutcome {
    let validated = match payload.candidate.section::<CheckpointConfig>(config::CONFIG_NAMESPACE) {
        Ok(Some(config)) => config::validate(&config, context),
        Ok(None) => config::validate(&CheckpointConfig::default(), context),
        Err(_) => Err(CoreError::Config(
            "invalid 'checkpoint' configuration".to_string(),
        )),
    };
    match validated {
        Ok(()) => HookOutcome::Continue,
        Err(error) => {
            payload.rejection_reason = Some(error.to_string());
            HookOutcome::ShortCircuit
        }
    }
}
