//! Shared/local data roots, helper extension directories, and cross-process atomic durable
//! global namespace small data (`rcode-data-store`).
//!
//! The canonical root `Arc<dyn rcode_protocol::DataStore>` is registered in `init` and
//! activated in `post_init` after startup validation and restart-registry freeze. Session
//! namespace data is never stored under DataStore roots; session access delegates exclusively
//! to the revocable data-only capability or a fail-fast standalone `SessionStore` lease
//! (`DST-API-01..04`, `PROTO-API-15`, `PROTO-INV-06`).

#![forbid(unsafe_code)]

mod config_bindings;
mod home;
mod session;
mod storage;
#[cfg(test)]
mod tests;

use crate::config_bindings::OwnerBindings;
use crate::home::HomeReader;
use crate::storage::{ActiveDataStore, CommitHooks};
use async_trait::async_trait;
use rcode_config_contract::CONFIG_CONTRACT_PRESENTATION;
use rcode_core::{
    ConfigDiagnostic, ConfigPath, ConfigResolutionContext, ConfigValidationPayload, CoreError,
    CoreResult, Extension, HookOutcome, QuiescePhase, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{
    DataExpectation, DataMutationOutcome, DataNamespace, DataRoots, DataScope, DataStore,
    SessionDataAccess, SessionDataCapability, SessionId, SessionStore,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

pub(crate) const EXTENSION_NAME: &str = "data_store";
pub(crate) const CONFIG_NAMESPACE: &str = "data_store";

/// Optional `data_store` configuration section (`DST-API-02`).
///
/// Omitted or `null` fields use `~/.rcode/shared` and `~/.rcode/local`. Both fields are
/// restart-required and resolved with the core `Path` `ExpandHome` policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DataStoreConfig {
    /// Omitted/null uses `~/.rcode/shared`.
    pub shared_dir: Option<PathBuf>,
    /// Omitted/null uses `~/.rcode/local`.
    pub local_dir: Option<PathBuf>,
}

impl Default for DataStoreConfig {
    fn default() -> Self {
        Self {
            shared_dir: None,
            local_dir: None,
        }
    }
}

/// Official `rcode-data-store` extension (`DST-API-01`).
pub struct DataStoreExtension {
    inner: Arc<ExtensionInner>,
}

struct ExtensionInner {
    home: HomeReader,
    resolution_context: Mutex<Option<Arc<ConfigResolutionContext>>>,
    owner_bindings: Mutex<Option<OwnerBindings>>,
    sealed: AtomicBool,
    active: Mutex<Option<Arc<ActiveDataStore>>>,
    #[cfg(test)]
    test_hooks: Mutex<Option<CommitHooks>>,
}

impl DataStoreExtension {
    pub fn new() -> Self {
        Self::with_home(home::system_home())
    }

    /// Builds an extension with an explicit home seam (`CTR-INV-07`, `CTR-INV-09`).
    pub fn with_home(home: Option<PathBuf>) -> Self {
        let home: HomeReader = Arc::new(move || home.clone());
        Self {
            inner: Arc::new(ExtensionInner {
                home,
                resolution_context: Mutex::new(None),
                owner_bindings: Mutex::new(None),
                sealed: AtomicBool::new(false),
                active: Mutex::new(None),
                #[cfg(test)]
                test_hooks: Mutex::new(None),
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_hooks(&self, hooks: CommitHooks) {
        *lock_or_recover(&self.inner.test_hooks) = Some(hooks);
    }

    #[cfg(test)]
    pub(crate) fn clear_test_hooks(&self) {
        *lock_or_recover(&self.inner.test_hooks) = None;
    }
}

impl Default for DataStoreExtension {
    fn default() -> Self {
        Self::new()
    }
}

impl ExtensionInner {
    fn commit_hooks(&self) -> CommitHooks {
        #[cfg(test)]
        {
            lock_or_recover(&self.test_hooks).clone().unwrap_or_default()
        }
        #[cfg(not(test))]
        {
            CommitHooks {}
        }
    }
}

/// Factory declared in `[package.metadata.rcode]` (`BLD-API-01`, `DST-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    let extension: Arc<dyn Extension> = Arc::new(DataStoreExtension::new());
    Ok(extension)
}

#[async_trait]
impl Extension for DataStoreExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    /// Registers the owner validator, restart declarations, presentation callback, and the
    /// canonical root service facade before startup validation (`DST-API-01`, `DST-API-02`).
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let context = home::capture_context(&self.inner.home);
        let bindings = OwnerBindings::register(scope, &context)?;
        let validation_bindings = bindings.clone();
        let hook_context = Arc::clone(&context);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let bindings = validation_bindings.clone();
            let context = Arc::clone(&hook_context);
            Box::pin(async move {
                Ok::<HookOutcome, CoreError>(validate_candidate(payload, &bindings, &context))
            })
        })?;
        let presentation_bindings = bindings.clone();
        scope.hooks().register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_scope, payload| {
            let bindings = presentation_bindings.clone();
            Box::pin(async move { bindings.project(payload) })
        })?;

        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new([CONFIG_NAMESPACE, "shared_dir"])?,
            config_bindings::SHARED_COMPARATOR_ID,
            config_bindings::shared_dir_comparator,
        )?;
        scope.config_store().declare_restart_required_with_comparator(
            ConfigPath::new([CONFIG_NAMESPACE, "local_dir"])?,
            config_bindings::LOCAL_COMPARATOR_ID,
            config_bindings::local_dir_comparator,
        )?;

        let service: Arc<dyn DataStore> = Arc::new(DataStoreFacade {
            inner: Arc::clone(&self.inner),
        });
        scope.register_service::<dyn DataStore>(service)?;
        *lock_or_recover(&self.inner.resolution_context) = Some(context);
        *lock_or_recover(&self.inner.owner_bindings) = Some(bindings);
        Ok(())
    }

    /// Resolves and activates both canonical roots after startup validation and restart freeze
    /// (`DST-API-01`, `DST-API-02`). Activation never creates namespace files or lock files.
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(inactive_store_error());
        }
        if lock_or_recover(&self.inner.active).is_some() {
            return Err(CoreError::InvalidLifecycleState {
                expected: "unactivated data_store",
                actual: "activated data_store",
            });
        }
        let context = lock_or_recover(&self.inner.resolution_context)
            .clone()
            .ok_or_else(|| CoreError::InvalidLifecycleState {
                expected: "initialized data_store extension",
                actual: "uninitialized data_store extension",
            })?;
        let bindings = lock_or_recover(&self.inner.owner_bindings)
            .clone()
            .ok_or_else(|| CoreError::InvalidLifecycleState {
                expected: "initialized data_store extension",
                actual: "uninitialized data_store extension",
            })?;
        let snapshot = scope.config();
        if let Err(diagnostic) = config_bindings::validate_section_document(snapshot.document()) {
            return Err(CoreError::Config(diagnostic.to_string()));
        }
        let paths = bindings.config_for_snapshot(snapshot)?;
        let resolved = config_bindings::resolve_paths(&paths, &context)
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))?;
        let active = tokio::task::spawn_blocking(move || {
            storage::activate_sync(resolved.shared, resolved.local)
        })
        .await
        .map_err(|_| CoreError::External {
            extension: EXTENSION_NAME.to_string(),
            message: "data_store activation task failed".to_string(),
        })??;
        let active = Arc::new(active);
        let mut slot = lock_or_recover(&self.inner.active);
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(inactive_store_error());
        }
        if slot.is_some() {
            return Err(CoreError::InvalidLifecycleState {
                expected: "unactivated data_store",
                actual: "activated data_store",
            });
        }
        *slot = Some(active);
        Ok(())
    }

    /// Awaits root cancellation; DataStore owns no ingress, background producer or observers.
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        scope.cancellation().cancelled().await;
        Ok(())
    }

    /// DataStore keeps no external admission, background producer, observer or graceful
    /// persistence state, so every phase is a no-op (`DST-API-01`).
    async fn quiesce(&self, _scope: &Scope, _phase: QuiescePhase) -> CoreResult<()> {
        Ok(())
    }

    /// Idempotently releases active storage state; safe before successful activation.
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        self.inner.sealed.store(true, Ordering::Release);
        let _ = lock_or_recover(&self.inner.active).take();
        Ok(())
    }
}

fn validate_candidate(
    payload: &mut ConfigValidationPayload,
    bindings: &OwnerBindings,
    context: &ConfigResolutionContext,
) -> HookOutcome {
    let graph = match bindings.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(EXTENSION_NAME));
            return HookOutcome::ShortCircuit;
        }
    };
    if let Err(diagnostic) =
        config_bindings::validate_section_document(payload.candidate.document())
    {
        payload.rejection_reason = Some(diagnostic);
        return HookOutcome::ShortCircuit;
    }
    let paths = match bindings.evaluate_paths(&graph, Arc::clone(&payload.candidate)) {
        Ok(paths) => paths,
        Err(_) => {
            payload.rejection_reason = Some(ConfigDiagnostic::new(
                EXTENSION_NAME,
                "bindings",
                "evaluation",
                "check the data_store binding registration for invalid field declarations",
            ));
            return HookOutcome::ShortCircuit;
        }
    };
    if let Err(diagnostic) = config_bindings::resolve_paths(&paths, context) {
        payload.rejection_reason = Some(diagnostic);
        return HookOutcome::ShortCircuit;
    }
    HookOutcome::Continue
}

fn inactive_store_error() -> CoreError {
    CoreError::External {
        extension: EXTENSION_NAME.to_string(),
        message: "data_store is not activated".to_string(),
    }
}

fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Stable root service facade; exposes only identity until `post_init` installs active roots.
struct DataStoreFacade {
    inner: Arc<ExtensionInner>,
}

impl DataStoreFacade {
    fn active(&self) -> CoreResult<Arc<ActiveDataStore>> {
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(inactive_store_error());
        }
        let active = lock_or_recover(&self.inner.active).clone();
        if self.inner.sealed.load(Ordering::Acquire) {
            return Err(inactive_store_error());
        }
        active.ok_or_else(inactive_store_error)
    }
}

// Spec: PROTO-API-15, DST-API-02..04
#[async_trait]
impl DataStore for DataStoreFacade {
    fn roots(&self) -> CoreResult<DataRoots> {
        Ok(self.active()?.roots())
    }

    async fn extension_dir(&self, scope: DataScope, extension: &str) -> CoreResult<PathBuf> {
        let active = self.active()?;
        let extension = extension.to_string();
        tokio::task::spawn_blocking(move || active.extension_dir(scope, &extension))
            .await
            .map_err(|_| CoreError::External {
                extension: EXTENSION_NAME.to_string(),
                message: "extension directory task failed".to_string(),
            })?
    }

    async fn get(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        self.active()?.get(scope, namespace, key).await
    }

    async fn contains(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.active()?.contains(scope, namespace, key).await
    }

    async fn keys(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.active()?.keys(scope, namespace).await
    }

    async fn set(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.active()?
            .set(
                scope,
                namespace,
                key,
                expectation,
                value,
                self.inner.commit_hooks(),
            )
            .await
    }

    async fn remove(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.active()?
            .remove(
                scope,
                namespace,
                key,
                expectation,
                self.inner.commit_hooks(),
            )
            .await
    }

    async fn clear(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome> {
        self.active()?
            .clear(scope, namespace, self.inner.commit_hooks())
            .await
    }

    fn current_session_data(&self, scope: &Scope) -> CoreResult<Arc<dyn SessionDataCapability>> {
        session::current_session_data(scope)
    }

    async fn open_session_data(
        &self,
        scope: &Scope,
        session_id: &SessionId,
    ) -> CoreResult<Box<dyn SessionDataAccess>> {
        session::open_session_data(scope, session_id).await
    }
}

/// Resolves the root `SessionStore` service with the exact missing-service contract name
/// required by `PROTO-API-15`; used by `session::open_session_data`.
fn session_store_service(scope: &Scope) -> CoreResult<Arc<dyn SessionStore>> {
    scope
        .service::<dyn SessionStore>()
        .ok_or(CoreError::ServiceMissing("SessionStore"))
}
