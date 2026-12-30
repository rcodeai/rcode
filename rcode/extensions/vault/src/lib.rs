//! Discoverable encrypted local key-value vault (`VEX-API-01..05`).
//!
//! The extension registers a lazy `Vault` capability during `init`; database and
//! custody access are admitted only by consumer operations after validation and run
//! on owned blocking workers. The extension owns no global snapshot or payload; durable
//! state belongs to the vault store.

#![deny(unsafe_code)]

pub(crate) mod config;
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
use rcode_config_contract::{
    BindingRegistry, ConfigPresentationPayload, OwnerRegistration, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigPath, ConfigResolutionContext, ConfigStore, CoreError, CoreResult, Extension,
    HookOutcome, QuiescePhase, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::DataRoot;
use rcode_vault_contract::{Vault, VaultError, VaultFuture, VaultKey, VaultValue};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const EXTENSION_NAME: &str = "vault";

pub struct VaultExtension {
    inner: Arc<Inner>,
    home: Option<PathBuf>,
}

struct Inner {
    workers: worker::Pool,
    warning: Arc<warning::State>,
    config: Mutex<Option<ConfigState>>,
    settings: Mutex<Option<Arc<config::VaultSettings>>>,
}

#[derive(Clone)]
struct ConfigState {
    registry: BindingRegistry,
    owner: OwnerRegistration,
}

impl Inner {
    /// Resolves and caches the validated frozen startup settings on first use
    /// (`VEX-API-01`). A later configuration reload cannot change the active vault.
    fn settings(&self, config_store: &ConfigStore) -> Result<Arc<config::VaultSettings>, VaultError> {
        let mut cached = self
            .settings
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(settings) = cached.as_ref() {
            return Ok(Arc::clone(settings));
        }
        let state = self
            .config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .ok_or(VaultError::Unavailable)?;
        let graph = state.registry.verify().map_err(|_| VaultError::Unavailable)?;
        let settings = Arc::new(config::bindings::runtime_settings(
            &state.owner,
            &graph,
            config_store.current(),
        )?);
        *cached = Some(Arc::clone(&settings));
        Ok(settings)
    }
}

impl VaultExtension {
    /// Creates a vault using the supplied immutable home directory.
    ///
    /// `None` leaves the home unresolved; the first vault operation then fails explicitly
    /// without consulting the process environment or current directory (`VEX-API-01`),
    /// unless `[vault]` explicitly selects absolute paths for both files.
    pub fn new(home: Option<PathBuf>) -> Self {
        Self::with_system(home, Arc::new(system::Platform))
    }

    fn with_system(home: Option<PathBuf>, system: Arc<dyn system::SystemStore>) -> Self {
        let warning = Arc::new(warning::State::new());
        Self {
            inner: Arc::new(Inner {
                workers: worker::Pool::new(system, Arc::clone(&warning)),
                warning,
                config: Mutex::new(None),
                settings: Mutex::new(None),
            }),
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
        &["config_loader"]
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let vault: Arc<dyn Vault> = Arc::new(VaultFacade {
            inner: Arc::clone(&self.inner),
            config_store: scope.config_store().clone(),
        });
        scope.register_service(vault)?;

        let context = ConfigResolutionContext::new(self.home.clone());
        let default_root = match scope.service::<DataRoot>() {
            Some(root) => Some(root.path().to_path_buf()),
            None => DataRoot::resolve(None, None, None, self.home.as_deref())
                .ok()
                .flatten()
                .map(|root| root.path().to_path_buf()),
        };
        let default_context = ConfigResolutionContext::new(default_root.clone());
        let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let owner = config::bindings::register(&registry, &context, &default_context)?;
        *self
            .inner
            .config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some(ConfigState {
                registry: (*registry).clone(),
                owner: owner.clone(),
            });

        let validation_registry = Arc::clone(&registry);
        let validation_owner = owner.clone();
        let validation_context = Arc::new(ConfigResolutionContext::new(self.home.clone()));
        let validation_default_context = Arc::new(ConfigResolutionContext::new(default_root));
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
                let registry = Arc::clone(&validation_registry);
                let owner = validation_owner.clone();
                let context = Arc::clone(&validation_context);
                let default_context = Arc::clone(&validation_default_context);
                Box::pin(async move {
                    Ok::<HookOutcome, CoreError>(config::bindings::validate_candidate(
                        &registry,
                        &owner,
                        context.as_ref(),
                        default_context.as_ref(),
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
                        config::bindings::present(&owner, payload)
                    })?;
                    Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                })
            })?;

        let config_store = scope.config_store();
        config_store.declare_restart_required_with_comparator(
            ConfigPath::new([config::CONFIG_NAMESPACE, config::SYSTEM_STORAGE_FIELD])?,
            config::SYSTEM_STORAGE_COMPARATOR_ID,
            config::compare_system_storage,
        )?;
        config_store.declare_restart_required_with_comparator(
            ConfigPath::new([config::CONFIG_NAMESPACE, config::STORE_PATH_FIELD])?,
            config::STORE_PATH_COMPARATOR_ID,
            config::compare_store_path,
        )?;
        config_store.declare_restart_required_with_comparator(
            ConfigPath::new([config::CONFIG_NAMESPACE, config::KEY_PATH_FIELD])?,
            config::KEY_PATH_COMPARATOR_ID,
            config::compare_key_path,
        )?;
        Ok(())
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
        let settings = self.inner.settings(&self.config_store)?;
        self.inner.workers.execute(settings, key.clone(), operation).await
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
