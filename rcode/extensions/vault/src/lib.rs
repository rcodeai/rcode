//! Discoverable encrypted local key-value vault (`VEX-API-01..04`).
//!
//! The extension registers a lazy `Vault` capability during `init`; database and
//! custody access are admitted only by consumer operations and run on owned blocking
//! workers. The extension is stateless for checkpointing because its durable state
//! belongs to the vault store, not to checkpoint payloads.

#![deny(unsafe_code)]

mod custody;
// The Windows file adapter isolates generated security calls without a suitable safe wrapper.
#[cfg(windows)]
#[allow(unsafe_code)]
mod files;
#[cfg(not(windows))]
mod files;
mod store;
// macOS and Windows credential adapters isolate generated calls without suitable safe wrappers.
#[cfg(any(target_os = "macos", target_os = "windows"))]
#[allow(unsafe_code)]
mod system;
#[cfg(not(any(target_os = "macos", target_os = "windows")))]
mod system;
mod warning;
mod worker;

use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipation, ConfigStore, CoreError, CoreResult, Extension, QuiescePhase, Scope,
};
use rcode_vault_contract::{Vault, VaultError, VaultFuture, VaultKey, VaultValue};
use std::path::PathBuf;
use std::sync::Arc;

const EXTENSION_NAME: &str = "vault";

pub struct VaultExtension {
    inner: Arc<Inner>,
    #[cfg(target_os = "macos")]
    home: Option<PathBuf>,
}

struct Inner {
    workers: worker::Pool,
    warning: Arc<warning::State>,
}

impl VaultExtension {
    /// Creates a vault using the supplied immutable home directory.
    ///
    /// `None` leaves the home unresolved; the first vault operation then fails explicitly
    /// without consulting the process environment or current directory (`VEX-API-01`).
    pub fn new(home: Option<PathBuf>) -> Self {
        Self::with_system(home, Arc::new(system::Platform))
    }

    fn with_system(home: Option<PathBuf>, system: Arc<dyn system::SystemStore>) -> Self {
        let warning = Arc::new(warning::State::new());
        let worker_home = {
            #[cfg(target_os = "macos")]
            {
                home.clone()
            }
            #[cfg(not(target_os = "macos"))]
            {
                home
            }
        };
        Self {
            inner: Arc::new(Inner {
                workers: worker::Pool::new(worker_home, system, Arc::clone(&warning)),
                warning,
            }),
            #[cfg(target_os = "macos")]
            home,
        }
    }

    /// Allows macOS keychain authorization prompts for an explicitly interactive CLI (`VEX-API-03`).
    #[cfg(target_os = "macos")]
    pub fn with_interactive_keychain(self) -> Self {
        Self::with_system(self.home, Arc::new(system::InteractivePlatform))
    }
}

/// Static-discovery factory (`EXT-INV-02`, `VEX-API-01`).
///
/// The factory intentionally has no ambient home-directory lookup; presets replace this
/// instance with `VaultExtension::new(Some(home))` before engine initialization.
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(VaultExtension::new(None)))
}

#[async_trait]
impl Extension for VaultExtension {
    fn name(&self) -> &str {
        EXTENSION_NAME
    }

    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &[]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let vault: Arc<dyn Vault> = Arc::new(VaultFacade {
            inner: Arc::clone(&self.inner),
            config_store: scope.config_store().clone(),
        });
        scope.register_service(vault)
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        if phase == QuiescePhase::DrainObservers {
            self.inner.workers.seal_and_drain().await?;
            warning::publish_pending(scope, &self.inner.warning).await;
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        warning::run(&scope, &self.inner.warning).await;
        Ok(())
    }

    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> {
        self.inner.workers.seal_and_drain().await?;
        warning::publish_pending(scope, &self.inner.warning).await;
        Ok(())
    }
}

struct VaultFacade {
    inner: Arc<Inner>,
    config_store: ConfigStore,
}

impl VaultFacade {
    async fn execute(
        &self,
        key: &VaultKey,
        operation: store::Operation,
    ) -> Result<store::Output, VaultError> {
        if !self.config_store.is_startup_frozen() {
            return Err(VaultError::Unavailable);
        }
        self.inner.workers.execute(key.clone(), operation).await
    }
}

impl Vault for VaultFacade {
    fn get<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, Option<VaultValue>> {
        Box::pin(async move {
            match self.execute(key, store::Operation::Get).await? {
                store::Output::Value(value) => Ok(value),
                _ => unreachable!("store output does not match get"),
            }
        })
    }

    fn put<'a>(&'a self, key: &'a VaultKey, value: VaultValue) -> VaultFuture<'a, ()> {
        Box::pin(async move {
            match self
                .execute(key, store::Operation::Put(value))
                .await?
            {
                store::Output::Written => Ok(()),
                _ => unreachable!("store output does not match put"),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, bool> {
        Box::pin(async move {
            match self.execute(key, store::Operation::Delete).await? {
                store::Output::Deleted(deleted) => Ok(deleted),
                _ => unreachable!("store output does not match delete"),
            }
        })
    }

    fn get_or_create<'a>(
        &'a self,
        key: &'a VaultKey,
        candidate: VaultValue,
    ) -> VaultFuture<'a, VaultValue> {
        Box::pin(async move {
            match self
                .execute(key, store::Operation::GetOrCreate(candidate))
                .await?
            {
                store::Output::Value(Some(value)) => Ok(value),
                _ => unreachable!("store output does not match get_or_create"),
            }
        })
    }
}

fn worker_error(error: &'static str) -> CoreError {
    CoreError::External {
        extension: EXTENSION_NAME.to_string(),
        message: error.to_string(),
    }
}

#[cfg(test)]
#[path = "../tests/unit/mod.rs"]
mod tests;
