//! Shared immutable config-matched catalog state and generation-matched lazy content provider
//! (`SKL-API-03`, `SKC-API-02`, `SKC-API-03`, `SKC-API-04`).

mod workspace;

use crate::config::{parse_snapshot, ParsedSkillsConfig};
use workspace::WorkspaceSources;
use crate::errors::{limit_error, unavailable_error};
use crate::render::render_metadata;
use rcode_core::{ConfigResolutionContext, ConfigSnapshot, CoreError, CoreResult, Scope};
use rcode_protocol::{keys as protocol_keys, DataRoot};
use rcode_skills_contract::{
    keys as skill_keys, SkillContent, SkillContentProvider, SkillFuture, SkillId, SkillMetadata,
    SkillRegistration, SkillRegistry, SkillResourceKind, SkillScopePolicy, SkillSourceId,
    SkillTrustGate, SkillTrustState, SkillVisibility,
};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard, RwLock, Weak};
use tokio::sync::watch;

pub(crate) struct ConfigCatalogState {
    pub(crate) snapshot: Arc<ConfigSnapshot>,
    pub(crate) source_revision: u64,
    pub(crate) entries: Vec<SkillMetadata>,
    pub(crate) config: ParsedSkillsConfig,
}

pub(crate) struct SkillsShared {
    pub(crate) registry: Arc<SkillRegistry>,
    pub(crate) registration: Mutex<Option<SkillRegistration>>,
    pub(crate) vfs_registration: Mutex<Option<rcode_protocol::VirtualFileRegistration>>,
    pub(crate) context: Arc<ConfigResolutionContext>,
    pub(crate) data_root: Option<Arc<DataRoot>>,
    pub(crate) source_id: SkillSourceId,
    pub(crate) current: RwLock<Option<Arc<ConfigCatalogState>>>,
    pub(crate) publish_lock: Mutex<()>,
    pub(crate) sealed: watch::Sender<bool>,
    pub(crate) activation_lock: tokio::sync::Mutex<()>,
    pub(crate) last_announced_generation: AtomicU64,
    workspaces: WorkspaceSources,
    self_ref: std::sync::OnceLock<Weak<SkillsShared>>,
}

impl SkillsShared {
    pub(crate) fn new(
        registry: Arc<SkillRegistry>,
        context: Arc<ConfigResolutionContext>,
        data_root: Option<Arc<DataRoot>>,
        source_id: SkillSourceId,
        sealed: watch::Sender<bool>,
    ) -> CoreResult<Arc<Self>> {
        let shared = Arc::new(Self {
            registry,
            registration: Mutex::new(None),
            vfs_registration: Mutex::new(None),
            context,
            data_root,
            source_id,
            current: RwLock::new(None),
            publish_lock: Mutex::new(()),
            sealed,
            activation_lock: tokio::sync::Mutex::new(()),
            last_announced_generation: AtomicU64::new(0),
            workspaces: WorkspaceSources::default(),
            self_ref: std::sync::OnceLock::new(),
        });
        let _ = shared.self_ref.set(Arc::downgrade(&shared));
        Ok(shared)
    }

    pub(crate) fn self_weak(&self) -> Weak<SkillsShared> {
        self.self_ref
            .get()
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn current(&self) -> Option<Arc<ConfigCatalogState>> {
        lock_read(&self.current).clone()
    }

    pub(crate) fn lock_publish(&self) -> MutexGuard<'_, ()> {
        lock_recover(&self.publish_lock)
    }

    pub(crate) fn reconcile(
        self: &Arc<Self>,
        _scope: &Scope,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<bool> {
        self.reconcile_inner(_scope, snapshot, false)
    }

    pub(crate) fn reconcile_hint(
        self: &Arc<Self>,
        _scope: &Scope,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<bool> {
        self.reconcile_inner(_scope, snapshot, true)
    }

    fn reconcile_inner(
        self: &Arc<Self>,
        _scope: &Scope,
        snapshot: Arc<ConfigSnapshot>,
        from_hint: bool,
    ) -> CoreResult<bool> {
        let _publish = lock_recover(&self.publish_lock);
        if from_hint && *self.sealed.borrow() {
            return Ok(false);
        }
        let previous = self.current();
        if previous
            .as_ref()
            .is_some_and(|state| Arc::ptr_eq(&state.snapshot, &snapshot))
        {
            return Ok(false);
        }
        let parsed = parse_snapshot(snapshot.document(), &self.context, self.data_root.as_deref())?;
        let revision = previous
            .as_ref()
            .map_or(1u64, |state| state.source_revision.saturating_add(1));
        if revision == 0 {
            return Err(CoreError::Config(
                "skills catalog source revision is exhausted".to_string(),
            ));
        }
        let published_entries = parsed.entries();
        let entries = if parsed.enabled {
            published_entries.clone()
        } else {
            Vec::new()
        };
        let enabled = parsed.enabled;
        let configured_char_budget = parsed.max_description_chars;
        let provider: Arc<dyn SkillContentProvider> = Arc::new(GenerationProvider {
            shared: Arc::downgrade(self),
            snapshot: Arc::clone(&snapshot),
            source_revision: revision,
        });
        let state = Arc::new(ConfigCatalogState {
            snapshot,
            source_revision: revision,
            entries,
            config: parsed,
        });
        let registration = lock_recover(&self.registration)
            .clone()
            .ok_or_else(unavailable_error)?;
        *lock_write(&self.current) = Some(Arc::clone(&state));
        match self.registry.replace_config_source(
            &registration,
            revision,
            enabled,
            published_entries,
            configured_char_budget,
            provider,
        ) {
            Ok(()) => {
                if let Err(error) = self.reconcile_tracked_workspaces_locked(_scope) {
                    tracing::warn!(
                        error = %error.diagnostic(),
                        "workspace skills collision reconciliation failed"
                    );
                }
                Ok(true)
            },
            Err(error) => {
                let mut current = lock_write(&self.current);
                if current
                    .as_ref()
                    .is_some_and(|published| Arc::ptr_eq(published, &state))
                {
                    *current = previous;
                }
                Err(error)
            }
        }
    }
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_write<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn scope_policy(scope: &Scope) -> Option<SkillScopePolicy> {
    match scope.get_inherited(&skill_keys::SKILLS_SCOPE_POLICY) {
        Ok(Some(policy)) => Some(policy),
        Ok(None) => Some(SkillScopePolicy::default()),
        Err(_) => None,
    }
}

pub(crate) fn authorize_metadata(shared: &SkillsShared, scope: &Scope, metadata: &SkillMetadata) -> bool {
    if !metadata.enabled || !metadata.source.trusted_origin {
        return false;
    }
    if metadata.source.workspace.is_some()
        && !shared.workspaces.authorize_metadata(scope, metadata)
    {
        return false;
    }
    let Some(policy) = scope_policy(scope) else {
        return false;
    };
    let hidden = matches!(&metadata.visibility, SkillVisibility::Hidden);
    if !policy.permits(&metadata.id, hidden) {
        return false;
    }
    match scope.service::<dyn SkillTrustGate>() {
        Some(gate) => matches!(gate.check(scope, &metadata.source), Ok(SkillTrustState::Trusted)),
        None => true,
    }
}

/// Direct generation-bound admission for one id without consulting the rendered listing budget.
pub(crate) fn admit_direct(
    shared: &SkillsShared,
    scope: &Scope,
    id: &SkillId,
) -> CoreResult<(u64, SkillMetadata)> {
    let (generation, metadata) = shared
        .registry
        .get_metadata(scope, id)
        .map_err(|error| match error {
            CoreError::Cancelled => CoreError::Cancelled,
            _ => unavailable_error(),
        })?
        .ok_or_else(unavailable_error)?;
    if !metadata.enabled || !authorize_metadata(shared, scope, &metadata) {
        return Err(unavailable_error());
    }
    Ok((generation, metadata))
}

/// Live admission recheck for an already-resolved metadata record (workspace pin + trust/scope).
/// Never acquires `publish_lock`; safe to call while `publish_lock` is held.
pub(crate) fn recheck_metadata_admission(
    shared: &SkillsShared,
    scope: &Scope,
    metadata: &SkillMetadata,
) -> CoreResult<()> {
    let (_, current) = admit_direct(shared, scope, &metadata.id)?;
    if current != *metadata {
        return Err(unavailable_error());
    }
    Ok(())
}

/// Resolved `resources_dir` of the currently published pinned entry matching `metadata`.
/// Never acquires `publish_lock`; safe to call while `publish_lock` is held.
pub(crate) fn item_resources_dir(
    shared: &SkillsShared,
    metadata: &SkillMetadata,
) -> Option<std::path::PathBuf> {
    shared.item_resources_dir(metadata)
}

pub(crate) fn caller_identity(scope: &Scope) -> Option<(rcode_protocol::AgentContextState, rcode_protocol::TurnState)> {
    let agent = scope.get_inherited(&protocol_keys::AGENT_CONTEXT).ok()??;
    let turn = scope.get_inherited(&protocol_keys::TURN_STATE).ok()??;
    Some((agent, turn))
}

struct GenerationProvider {
    shared: Weak<SkillsShared>,
    snapshot: Arc<ConfigSnapshot>,
    source_revision: u64,
}

impl GenerationProvider {
    fn load_inner(
        &self,
        scope: &Scope,
        entry: &SkillMetadata,
        resource: &SkillResourceKind,
    ) -> CoreResult<Option<SkillContent>> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let Some(shared) = self.shared.upgrade() else {
            return Err(unavailable_error());
        };
        let state = shared.current().ok_or_else(unavailable_error)?;
        if !Arc::ptr_eq(&state.snapshot, &self.snapshot)
            || state.source_revision != self.source_revision
        {
            return Err(unavailable_error());
        }
        let Some(item) = state.config.item(&entry.id) else {
            return Err(unavailable_error());
        };
        if item.metadata != *entry || item.metadata.source.source_id != entry.source.source_id {
            return Err(unavailable_error());
        }
        if !authorize_metadata(&shared, scope, entry) {
            return Err(unavailable_error());
        }
        let (text, media_type) = match resource {
            SkillResourceKind::Meta => (render_metadata(entry), "application/json"),
            SkillResourceKind::Body => {
                if item.body.chars().count() > state.config.max_body_chars {
                    return Err(limit_error());
                }
                (item.body.clone(), "text/markdown")
            }
        };
        let Some(current_after) = shared.current() else {
            return Err(unavailable_error());
        };
        if !Arc::ptr_eq(&current_after, &state) || !authorize_metadata(&shared, scope, entry) {
            return Err(unavailable_error());
        }
        Ok(Some(SkillContent {
            text,
            version: entry.version.clone(),
            media_type,
        }))
    }
}

impl SkillContentProvider for GenerationProvider {
    fn load<'a>(
        &'a self,
        scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        Box::pin(async move { self.load_inner(scope, entry, resource) })
    }
}
