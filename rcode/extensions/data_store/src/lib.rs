//! Shared/local data subtrees beneath the bootstrap-selected `DataRoot`, helper extension
//! directories, and cross-process atomic durable global namespace small data
//! (`rcode-data-store`).
//!
//! The canonical root `Arc<dyn rcode_protocol::DataStore>` is registered in `init` and
//! activated in `post_init` after startup validation and restart-registry freeze. Session
//! namespace data is never stored under DataStore roots; session access delegates exclusively
//! to the revocable data-only capability or a fail-fast standalone `SessionStore` lease
//! (`DST-API-01..04`, `PROTO-API-15`, `PROTO-INV-06`).

#![forbid(unsafe_code)]

mod home;
mod ownership;
mod session;
mod storage;
mod workspace;
pub(crate) mod workspace_namespaces;
#[cfg(test)]
mod tests;

pub use ownership::{bootstrap_data_root, DataRootOwnership};

use crate::home::HomeReader;
use crate::storage::{ActiveDataStore, CommitHooks};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Extension, QuiescePhase, Scope};
use rcode_protocol::{
    DataExpectation, DataMutationOutcome, DataNamespace, DataScope, DataStore, SessionDataAccess,
    SessionDataCapability, SessionId, SessionStore, WorkspaceStorage,
};
pub use rcode_protocol::DataRoot;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

pub(crate) const EXTENSION_NAME: &str = "data_store";

/// Official `rcode-data-store` extension (`DST-API-01`).
pub struct DataStoreExtension {
    inner: Arc<ExtensionInner>,
}

struct ExtensionInner {
    home: HomeReader,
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

    /// Registers the canonical root `DataStore` and `WorkspaceStorage` services over one shared
    /// facade before startup validation. This extension owns no configuration section,
    /// validator, typed-fact metadata, or restart-required declarations and never registers or
    /// replaces a `DataRoot` service (`DST-API-01`, `DST-API-02`, `DST-API-06`).
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        if scope.service::<dyn DataStore>().is_some() {
            return Err(CoreError::DuplicateService(std::any::type_name::<dyn DataStore>()));
        }
        if scope.service::<dyn WorkspaceStorage>().is_some() {
            return Err(CoreError::DuplicateService(std::any::type_name::<dyn WorkspaceStorage>()));
        }
        // Both root services share this one canonical facade and activation state.
        let facade = Arc::new(DataStoreFacade {
            inner: Arc::clone(&self.inner),
        });
        let data_service: Arc<dyn DataStore> = facade.clone();
        let workspace_service: Arc<dyn WorkspaceStorage> = facade;
        scope.register_service::<dyn DataStore>(data_service)?;
        scope.register_service::<dyn WorkspaceStorage>(workspace_service)?;
        Ok(())
    }

    /// Resolves the single immutable `DataRoot`, creates and validates its fixed `shared`/
    /// `local` subtrees and store-owned layout, and atomically installs the active state after
    /// startup validation and restart freeze (`DST-API-01`, `DST-API-02`). Activation never
    /// creates namespace files or lock files.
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
        let root_path = match scope.service::<DataRoot>() {
            Some(registered) => registered.path().to_path_buf(),
            None => {
                let home = (self.inner.home)();
                DataRoot::resolve(None, None, None, home.as_deref())?
                    .map(|root| root.path().to_path_buf())
                    .ok_or_else(missing_data_root_error)?
            }
        };
        let active = tokio::task::spawn_blocking(move || storage::activate_sync(root_path))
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

fn inactive_store_error() -> CoreError {
    CoreError::External {
        extension: EXTENSION_NAME.to_string(),
        message: "data_store is not activated".to_string(),
    }
}

fn missing_data_root_error() -> CoreError {
    CoreError::External {
        extension: EXTENSION_NAME.to_string(),
        message: "data root is unavailable".to_string(),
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
    fn data_root(&self) -> CoreResult<DataRoot> {
        self.active()?.data_root()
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
