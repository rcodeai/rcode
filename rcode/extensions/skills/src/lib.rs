//! Config-driven inline skill catalog, explicit activation service, read-only `skill://`
//! virtual files, and fixed index-first `SkillUsage` system prompt hint.
//!
//! Spec: SKL-API-01..06, SKL-INV-01..08, SKC-API-01..05, SPM-API-02, PROTO-API-04, PROTO-API-15
#![forbid(unsafe_code)]

mod activation;
mod bindings;
mod config;
mod errors;
mod prompt;
mod render;
mod state;
mod vfs;

use crate::activation::SkillsActivationService;
use crate::prompt::SkillUsageProvider;
use crate::state::SkillsShared;
use crate::vfs::SkillVirtualFiles;

use rcode_core::{
    ConfigResolutionContext, CoreError, CoreResult, Extension, QuiescePhase, Scope, ScopeFilter,
    TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::{DataRoot, VirtualFileProvider, VirtualFileRegistry};
use rcode_skills_contract::{
    topics, SkillActivationService, SkillRegistry, SkillSourceId, SkillsCatalogUpdatedEvent,
};
use rcode_system_prompt_contract::SystemPromptRegistry;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use tokio::sync::watch;

const EXTENSION_NAME: &str = "skills";

pub struct SkillsExtension {
    inner: Arc<ExtensionInner>,
}

struct ExtensionInner {
    home: Option<PathBuf>,
    shared: Mutex<Option<Arc<SkillsShared>>>,
}

impl SkillsExtension {
    pub fn new() -> Self {
        Self::with_home(system_home())
    }

    /// Builds the extension with an explicit immutable home fact (`CTR-API-05`, `CTR-INV-07`).
    pub fn with_home(home: Option<PathBuf>) -> Self {
        Self {
            inner: Arc::new(ExtensionInner {
                home,
                shared: Mutex::new(None),
            }),
        }
    }

    fn shared(&self) -> CoreResult<Arc<SkillsShared>> {
        lock_recover(&self.inner.shared)
            .clone()
            .ok_or_else(|| CoreError::InvalidLifecycleState {
                expected: "initialized skills extension",
                actual: "uninitialized skills extension",
            })
    }
}

impl Default for SkillsExtension {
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

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Factory declared in `[package.metadata.rcode]` (`SKL-API-01`, `BLD-API-01`).
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    let extension: Arc<dyn Extension> = Arc::new(SkillsExtension::new());
    Ok(extension)
}

#[async_trait::async_trait]
impl Extension for SkillsExtension {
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
        let context = Arc::new(ConfigResolutionContext::new(self.inner.home.clone()));
        let data_root = scope.service::<DataRoot>();
        let skill_registry = scope.get_or_init_service(|| Arc::new(SkillRegistry::new()));
        let virtual_registry =
            scope.get_or_init_service(|| Arc::new(VirtualFileRegistry::new()));
        let prompt_registry =
            scope.get_or_init_service(|| Arc::new(SystemPromptRegistry::default()));
        let source_id = SkillSourceId::new(config::CONFIG_SOURCE_ID).map_err(|_| {
            CoreError::Config("invalid skills config source identifier".to_string())
        })?;
        let (sealed, _) = watch::channel(false);
        let shared = Arc::new(SkillsShared {
            registry: Arc::clone(&skill_registry),
            registration: Mutex::new(None),
            vfs_registration: Mutex::new(None),
            context: Arc::clone(&context),
            data_root: data_root.clone(),
            source_id,
            current: RwLock::new(None),
            publish_lock: Mutex::new(()),
            sealed,
            activation_lock: tokio::sync::Mutex::new(()),
            last_announced_generation: AtomicU64::new(0),
        });

        bindings::register(scope, &context, data_root)?;

        let registration = skill_registry.register_source(shared.source_id.clone())?;
        *lock_recover(&shared.registration) = Some(registration);

        let virtual_provider: Arc<dyn VirtualFileProvider> =
            Arc::new(SkillVirtualFiles::new(Arc::clone(&shared)));
        let virtual_registration = virtual_registry.register("skill", virtual_provider)?;
        *lock_recover(&shared.vfs_registration) = Some(virtual_registration);

        prompt_registry.register(Arc::new(SkillUsageProvider::new(Arc::clone(&shared))))?;

        let activation_service: Arc<dyn SkillActivationService> =
            Arc::new(SkillsActivationService::new(Arc::clone(&shared)));
        scope.register_service::<dyn SkillActivationService>(activation_service)?;

        let observer_shared = Arc::clone(&shared);
        let observer_scope = scope.clone();
        scope
            .config_store()
            .register_observer("skills.catalog", move |_previous, _effective| {
                let active = observer_scope.config_store().current();
                if let Err(error) = observer_shared.reconcile(&observer_scope, active) {
                    tracing::warn!(
                        error = %error.diagnostic(),
                        "skills catalog reconciliation failed"
                    );
                }
            })?;

        *lock_recover(&self.inner.shared) = Some(shared);
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let shared = self.shared()?;
        scope
            .config_store()
            .admit(|_| {
                let active = scope.config_store().current();
                shared.reconcile(scope, active)
            })??;
        Ok(())
    }

    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        if phase == QuiescePhase::DrainObservers {
            if let Ok(shared) = self.shared() {
                let _publish = lock_recover(&shared.publish_lock);
                shared.sealed.send_replace(true);
            }
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let shared = self.shared()?;
        let mut receiver =
            scope
                .event_bus()
                .subscribe(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?;
        let mut sealed = shared.sealed.subscribe();
        loop {
            if *sealed.borrow_and_update() {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => return Ok(()),
                changed = sealed.changed() => {
                    if changed.is_err() || *sealed.borrow_and_update() {
                        return Ok(());
                    }
                }
                event = receiver.recv() => {
                    if event.is_none() || *sealed.borrow() {
                        return Ok(());
                    }
                    match reconcile_hint(&shared, &scope).await {
                        Ok(()) => {}
                        Err(CoreError::Cancelled) => return Ok(()),
                        Err(error) => {
                            tracing::warn!(
                                error = %error.diagnostic(),
                                "skills catalog reload hint failed"
                            );
                        }
                    }
                }
            }
        }
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        if let Ok(shared) = self.shared() {
            let _publish = lock_recover(&shared.publish_lock);
            let registration = lock_recover(&shared.registration).take();
            if let Some(registration) = registration {
                if let Err(error) = shared.registry.unregister_source(&registration) {
                    tracing::warn!(
                        error = %error.diagnostic(),
                        "skills catalog source unregistration failed"
                    );
                }
            }
            let mut current = shared
                .current
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *current = None;
        }
        *lock_recover(&self.inner.shared) = None;
        Ok(())
    }
}

async fn reconcile_hint(shared: &Arc<SkillsShared>, scope: &Scope) -> CoreResult<()> {
    scope
        .config_store()
        .admit(|_| {
            let active = scope.config_store().current();
            shared.reconcile_hint(scope, active)
        })??;
    if *shared.sealed.borrow() {
        return Ok(());
    }
    announce_generation(shared, scope).await;
    Ok(())
}

async fn announce_generation(shared: &Arc<SkillsShared>, scope: &Scope) {
    let Ok(catalog) = shared.registry.catalog(scope, None) else {
        return;
    };
    let generation = catalog.generation;
    let previous = shared
        .last_announced_generation
        .swap(generation, Ordering::AcqRel);
    if previous == generation {
        return;
    }
    let count = shared
        .current()
        .map_or(catalog.entries.len(), |state| state.entries.len());
    let event = SkillsCatalogUpdatedEvent {
        source_id: shared.source_id.clone(),
        generation,
        count,
    };
    if let Err(error) = scope
        .event_bus()
        .publish(&topics::SKILLS_CATALOG_UPDATED, scope, "skills", None, event)
        .await
    {
        tracing::warn!(
            error = %error.diagnostic(),
            "failed to publish skills.catalog.updated event"
        );
    }
}
