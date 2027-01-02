//! Per-canonical-cwd, per-project-layer workspace `ws-` skill sources, mandatory live pin gates,
//! and generation-pinned lazy content providers (`SKL-API-03`, `SKC-API-01..03`, `WTC-API-01`).

use super::{authorize_metadata, SkillsShared};
use crate::config::{parse_project_items, ParsedSkillItem, ParsedSkillsConfig};
use crate::errors::{limit_error, unavailable_error};
use crate::render::render_metadata;
use rcode_config_contract::{
    ConfigSourceLayer, SourcedConfigRead, SourcedConfigReader, WorkspaceProjectionSubscription,
};
use rcode_core::{ConfigSnapshot, CoreError, CoreResult, Scope};
use rcode_protocol::keys as protocol_keys;
use rcode_skills_contract::{
    SkillContent, SkillContentProvider, SkillFuture, SkillId, SkillLiveGate, SkillMetadata,
    SkillRegistration, SkillResourceKind, SkillSourceId, SkillSourceRef,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustGate, PERMISSION_CONFIG_LOCAL_SKILLS, PERMISSION_CONFIG_SHARED_SKILLS,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum WorkspaceLayerKind {
    Shared,
    Local,
}

impl WorkspaceLayerKind {
    const ALL: [Self; 2] = [Self::Shared, Self::Local];

    fn config_layer(self) -> ConfigSourceLayer {
        match self {
            Self::Shared => ConfigSourceLayer::ProjectShared,
            Self::Local => ConfigSourceLayer::ProjectLocal,
        }
    }

    fn permission(self) -> &'static str {
        match self {
            Self::Shared => PERMISSION_CONFIG_SHARED_SKILLS,
            Self::Local => PERMISSION_CONFIG_LOCAL_SKILLS,
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Shared => "s",
            Self::Local => "l",
        }
    }
}

pub(crate) struct WorkspaceLayerState {
    pub(crate) canonical_cwd: PathBuf,
    pub(crate) layer: WorkspaceLayerKind,
    pub(crate) source_id: SkillSourceId,
    pub(crate) source_revision: u64,
    pub(crate) pinned_projection_revision: u64,
    pub(crate) pinned_layer_snapshot: Arc<ConfigSnapshot>,
    pub(crate) pinned_trust_generation: u64,
    pub(crate) max_body_chars: usize,
    pub(crate) items: BTreeMap<SkillId, ParsedSkillItem>,
    pub(crate) cursor: Arc<Mutex<WorkspaceProjectionSubscription>>,
}

impl WorkspaceLayerState {
    /// Zero-I/O in-memory pin + live `.skills` grant recheck shared by `SkillLiveGate`,
    /// provider `load`, and `authorize_metadata`.
    pub(crate) fn check_pin(&self, scope: &Scope) -> bool {
        let Some(session) = scope
            .get_inherited(&protocol_keys::SESSION_META)
            .ok()
            .flatten()
        else {
            return false;
        };
        if session.directory.as_deref() != Some(self.canonical_cwd.as_path()) {
            return false;
        }
        let (revision, read_opt) = lock(&self.cursor).snapshot_read();
        let Some(read) = read_opt else {
            return false;
        };
        if read.is_global_fallback() || revision != self.pinned_projection_revision {
            return false;
        }
        let Some(gate) = scope.service::<dyn WorkspaceTrustGate>() else {
            return false;
        };
        let trust = gate.snapshot(&self.canonical_cwd);
        if trust.generation != self.pinned_trust_generation
            || read.trust_generation() != Some(trust.generation)
            || !trust.is_granted(self.layer.permission())
        {
            return false;
        }
        let Some(layer_snapshot) = read.layer_snapshot(self.layer.config_layer()) else {
            return false;
        };
        Arc::ptr_eq(&layer_snapshot, &self.pinned_layer_snapshot)
    }
}

struct LayerSlot {
    source_id: SkillSourceId,
    registration: Option<SkillRegistration>,
    next_revision: u64,
    empty_published: bool,
    current: Option<Arc<WorkspaceLayerState>>,
}

#[derive(Default)]
struct WorkspaceSourcesInner {
    cursors: BTreeMap<PathBuf, Arc<Mutex<WorkspaceProjectionSubscription>>>,
    slots: BTreeMap<(PathBuf, WorkspaceLayerKind), LayerSlot>,
    published: BTreeMap<SkillSourceId, Arc<WorkspaceLayerState>>,
}

#[derive(Default)]
pub(crate) struct WorkspaceSources {
    inner: Mutex<WorkspaceSourcesInner>,
}

impl WorkspaceSources {
    pub(crate) fn published(&self, source_id: &SkillSourceId) -> Option<Arc<WorkspaceLayerState>> {
        lock(&self.inner).published.get(source_id).cloned()
    }

    pub(crate) fn authorize_metadata(&self, scope: &Scope, metadata: &SkillMetadata) -> bool {
        let Some(cwd) = metadata.source.workspace.as_deref() else {
            return true;
        };
        let Some(state) = self.published(&metadata.source.source_id) else {
            return false;
        };
        if cwd != state.canonical_cwd.as_path()
            || metadata.source.source_id != state.source_id
            || metadata.source.workspace.as_ref() != Some(&state.canonical_cwd)
        {
            return false;
        }
        let Some(item) = state.items.get(&metadata.id) else {
            return false;
        };
        item.metadata == *metadata && state.check_pin(scope)
    }

    fn cursor_for(&self, cwd: &Path) -> Option<Arc<Mutex<WorkspaceProjectionSubscription>>> {
        lock(&self.inner).cursors.get(cwd).cloned()
    }

    fn insert_cursor(
        &self,
        cwd: &Path,
        subscription: WorkspaceProjectionSubscription,
    ) -> Arc<Mutex<WorkspaceProjectionSubscription>> {
        let cursor = Arc::new(Mutex::new(subscription));
        lock(&self.inner)
            .cursors
            .insert(cwd.to_path_buf(), Arc::clone(&cursor));
        cursor
    }

    fn remove_cursor(&self, cwd: &Path) {
        lock(&self.inner).cursors.remove(cwd);
    }

    fn cursors_snapshot(&self) -> Vec<(PathBuf, Arc<Mutex<WorkspaceProjectionSubscription>>)> {
        lock(&self.inner)
            .cursors
            .iter()
            .map(|(cwd, cursor)| (cwd.clone(), Arc::clone(cursor)))
            .collect()
    }

    fn slot_keys_and_cursor_keys(&self) -> BTreeSet<PathBuf> {
        let inner = lock(&self.inner);
        let mut cwds: BTreeSet<PathBuf> = inner.cursors.keys().cloned().collect();
        for (cwd, _) in inner.slots.keys() {
            cwds.insert(cwd.clone());
        }
        cwds
    }

    fn ensure_slot(&self, cwd: &Path, layer: WorkspaceLayerKind, source_id: SkillSourceId) {
        lock(&self.inner)
            .slots
            .entry((cwd.to_path_buf(), layer))
            .or_insert_with(|| LayerSlot {
                source_id,
                registration: None,
                next_revision: 0,
                empty_published: true,
                current: None,
            });
    }

    fn slot_registration(&self, cwd: &Path, layer: WorkspaceLayerKind) -> Option<SkillRegistration> {
        lock(&self.inner)
            .slots
            .get(&(cwd.to_path_buf(), layer))
            .and_then(|slot| slot.registration.clone())
    }

    fn set_slot_registration(
        &self,
        cwd: &Path,
        layer: WorkspaceLayerKind,
        registration: SkillRegistration,
    ) {
        if let Some(slot) = lock(&self.inner)
            .slots
            .get_mut(&(cwd.to_path_buf(), layer))
        {
            slot.registration = Some(registration);
        }
    }

    fn slot_current(&self, cwd: &Path, layer: WorkspaceLayerKind) -> Option<Arc<WorkspaceLayerState>> {
        lock(&self.inner)
            .slots
            .get(&(cwd.to_path_buf(), layer))
            .and_then(|slot| slot.current.clone())
    }

    fn is_empty_published(&self, cwd: &Path, layer: WorkspaceLayerKind) -> bool {
        lock(&self.inner)
            .slots
            .get(&(cwd.to_path_buf(), layer))
            .map_or(true, |slot| slot.empty_published)
    }

    fn next_revision(&self, cwd: &Path, layer: WorkspaceLayerKind) -> CoreResult<u64> {
        let mut inner = lock(&self.inner);
        let slot = inner
            .slots
            .get_mut(&(cwd.to_path_buf(), layer))
            .ok_or_else(unavailable_error)?;
        let next = slot.next_revision.saturating_add(1);
        if next == 0 {
            return Err(CoreError::Config(
                "workspace skills source revision is exhausted".to_string(),
            ));
        }
        slot.next_revision = next;
        Ok(next)
    }

    fn set_slot_current(
        &self,
        cwd: &Path,
        layer: WorkspaceLayerKind,
        state: Option<Arc<WorkspaceLayerState>>,
    ) {
        let mut inner = lock(&self.inner);
        let WorkspaceSourcesInner { slots, published, .. } = &mut *inner;
        if let Some(slot) = slots.get_mut(&(cwd.to_path_buf(), layer)) {
            match &state {
                Some(state) => {
                    published.insert(slot.source_id.clone(), Arc::clone(state));
                }
                None => {
                    published.remove(&slot.source_id);
                }
            }
            if state.is_some() {
                slot.empty_published = false;
            }
            slot.current = state;
        }
    }

    fn mark_empty_published(&self, cwd: &Path, layer: WorkspaceLayerKind) {
        if let Some(slot) = lock(&self.inner)
            .slots
            .get_mut(&(cwd.to_path_buf(), layer))
        {
            slot.empty_published = true;
            slot.current = None;
        }
    }

    fn remove_slots_for_cwd(
        &self,
        cwd: &Path,
    ) -> Vec<(SkillSourceId, Option<SkillRegistration>)> {
        let mut inner = lock(&self.inner);
        let mut removed = Vec::new();
        for layer in WorkspaceLayerKind::ALL {
            if let Some(slot) = inner.slots.remove(&(cwd.to_path_buf(), layer)) {
                inner.published.remove(&slot.source_id);
                removed.push((slot.source_id, slot.registration));
            }
        }
        removed
    }
}

fn workspace_source_id(cwd: &Path, layer: WorkspaceLayerKind) -> SkillSourceId {
    let mut hasher = Sha256::new();
    hasher.update(cwd.to_string_lossy().as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(16);
    use std::fmt::Write as _;
    for byte in &digest[..8] {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    let raw = format!("ws-{}-{hex}", layer.tag());
    SkillSourceId::new(raw).expect("derived workspace source id is a valid token")
}

fn items_equal(
    left: &BTreeMap<SkillId, ParsedSkillItem>,
    right: &BTreeMap<SkillId, ParsedSkillItem>,
) -> bool {
    left.len() == right.len()
        && left.iter().all(|(id, a)| {
            right.get(id).is_some_and(|b| {
                a.metadata == b.metadata
                    && a.body == b.body
                    && a.resources_dir == b.resources_dir
            })
        })
}

struct WorkspaceLiveGate {
    shared: Weak<SkillsShared>,
    source_id: SkillSourceId,
}

impl SkillLiveGate for WorkspaceLiveGate {
    fn is_live(&self, scope: &Scope, source: &SkillSourceRef) -> bool {
        if source.source_id != self.source_id || source.workspace.is_none() {
            return false;
        }
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        let Some(state) = shared.workspaces.published(&self.source_id) else {
            return false;
        };
        source.workspace.as_deref() == Some(state.canonical_cwd.as_path())
            && state.check_pin(scope)
    }
}

struct WorkspaceGenerationProvider {
    shared: Weak<SkillsShared>,
    source_id: SkillSourceId,
    source_revision: u64,
}

impl WorkspaceGenerationProvider {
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
        let state = shared
            .workspaces
            .published(&self.source_id)
            .filter(|state| state.source_revision == self.source_revision)
            .ok_or_else(unavailable_error)?;
        if entry.source.source_id != state.source_id
            || entry.source.workspace.as_deref() != Some(state.canonical_cwd.as_path())
        {
            return Err(unavailable_error());
        }
        let item = state
            .items
            .get(&entry.id)
            .filter(|item| item.metadata == *entry)
            .ok_or_else(unavailable_error)?;
        if !authorize_metadata(&shared, scope, &item.metadata) {
            return Err(unavailable_error());
        }
        let (text, media_type) = match resource {
            SkillResourceKind::Meta => (render_metadata(entry), "application/json"),
            SkillResourceKind::Body => {
                if item.body.chars().count() > state.max_body_chars {
                    return Err(limit_error());
                }
                (item.body.clone(), "text/markdown")
            }
        };
        let still_current = shared
            .workspaces
            .published(&self.source_id)
            .is_some_and(|after| after.source_revision == self.source_revision);
        if !still_current || !authorize_metadata(&shared, scope, entry) {
            return Err(unavailable_error());
        }
        Ok(Some(SkillContent {
            text,
            version: entry.version.clone(),
            media_type,
        }))
    }
}

impl SkillContentProvider for WorkspaceGenerationProvider {
    fn load<'a>(
        &'a self,
        scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        Box::pin(async move { self.load_inner(scope, entry, resource) })
    }
}

impl SkillsShared {
    pub(crate) fn reconcile_workspace(
        &self,
        scope: &Scope,
        canonical_cwd: &Path,
        subscription: &WorkspaceProjectionSubscription,
    ) -> CoreResult<bool> {
        let _publish = self.lock_publish();
        if *self.sealed.borrow() {
            return Ok(false);
        }
        self.reconcile_workspace_locked(scope, canonical_cwd, subscription)
    }

    fn reconcile_workspace_locked(
        &self,
        scope: &Scope,
        canonical_cwd: &Path,
        subscription: &WorkspaceProjectionSubscription,
    ) -> CoreResult<bool> {
        let (revision, read_opt) = subscription.snapshot_read();
        let cursor = match self.workspaces.cursor_for(canonical_cwd) {
            Some(cursor) => Some(cursor),
            None => scope
                .service::<dyn SourcedConfigReader>()
                .and_then(|reader| reader.subscribe_workspace(canonical_cwd))
                .map(|owned| self.workspaces.insert_cursor(canonical_cwd, owned)),
        };
        self.apply_workspace_snapshot_locked(
            scope,
            canonical_cwd,
            cursor,
            revision,
            read_opt,
        )
    }

    /// Test/owned-cursor variant: retains the exact provided subscription cursor for live-gate
    /// and provider rechecks without requiring a `SourcedConfigReader` service lookup.
    #[cfg(test)]
    pub(crate) fn reconcile_workspace_with_cursor(
        &self,
        scope: &Scope,
        canonical_cwd: &Path,
        subscription: WorkspaceProjectionSubscription,
    ) -> CoreResult<bool> {
        let _publish = self.lock_publish();
        if *self.sealed.borrow() {
            return Ok(false);
        }
        let (revision, read_opt) = subscription.snapshot_read();
        let cursor = self.workspaces.insert_cursor(canonical_cwd, subscription);
        self.apply_workspace_snapshot_locked(
            scope,
            canonical_cwd,
            Some(cursor),
            revision,
            read_opt,
        )
    }

    fn apply_workspace_snapshot_locked(
        &self,
        scope: &Scope,
        canonical_cwd: &Path,
        cursor: Option<Arc<Mutex<WorkspaceProjectionSubscription>>>,
        revision: u64,
        read_opt: Option<Arc<SourcedConfigRead>>,
    ) -> CoreResult<bool> {
        let unusable = match &read_opt {
            None => true,
            Some(read) => read.is_global_fallback(),
        };
        if unusable || cursor.is_none() {
            let mut changed = false;
            for layer in WorkspaceLayerKind::ALL {
                if self.unpublish_workspace_layer(canonical_cwd, layer)? {
                    changed = true;
                }
            }
            if read_opt.is_none() {
                self.workspaces.remove_cursor(canonical_cwd);
            }
            return Ok(changed);
        }
        let Some(read) = read_opt else {
            return Ok(false);
        };
        let Some(cursor) = cursor else {
            return Ok(false);
        };
        let mut changed = false;
        for layer in WorkspaceLayerKind::ALL {
            if self.reconcile_workspace_layer_locked(
                scope,
                canonical_cwd,
                layer,
                revision,
                &read,
                Arc::clone(&cursor),
            )? {
                changed = true;
            }
        }
        Ok(changed)
    }

    fn global_config_for_workspace(&self) -> ParsedSkillsConfig {
        self.current()
            .map(|state| state.config.clone())
            .unwrap_or_else(ParsedSkillsConfig::defaults)
    }

    fn reconcile_workspace_layer_locked(
        &self,
        scope: &Scope,
        canonical_cwd: &Path,
        layer: WorkspaceLayerKind,
        revision: u64,
        read: &SourcedConfigRead,
        cursor: Arc<Mutex<WorkspaceProjectionSubscription>>,
    ) -> CoreResult<bool> {
        let source_id = workspace_source_id(canonical_cwd, layer);
        self.workspaces
            .ensure_slot(canonical_cwd, layer, source_id.clone());

        let grant_and_pin = (|| {
            let gate = scope.service::<dyn WorkspaceTrustGate>()?;
            let layer_snapshot = read.layer_snapshot(layer.config_layer())?;
            let trust = gate.snapshot(canonical_cwd);
            if read.trust_generation() != Some(trust.generation)
                || !trust.is_granted(layer.permission())
            {
                return None;
            }
            Some((layer_snapshot, trust.generation))
        })();

        let Some((layer_snapshot, trust_generation)) = grant_and_pin else {
            return self.unpublish_workspace_layer(canonical_cwd, layer);
        };

        let global_config = self.global_config_for_workspace();
        let global_ids: BTreeSet<SkillId> = global_config.items.keys().cloned().collect();
        let desired_items: BTreeMap<SkillId, ParsedSkillItem> = match parse_project_items(
            layer_snapshot.document(),
            &self.context,
            &global_config,
            canonical_cwd,
            &source_id,
        ) {
            Ok(parsed) => {
                let mut items = BTreeMap::new();
                for mut item in parsed {
                    let id = item.metadata.id.clone();
                    if global_ids.contains(&id) {
                        continue;
                    }
                    item.metadata.source.source_id = source_id.clone();
                    item.metadata.source.workspace = Some(canonical_cwd.to_path_buf());
                    item.metadata.source.trusted_origin = true;
                    items.insert(id, item);
                }
                items
            }
            Err(_) => BTreeMap::new(),
        };

        if desired_items.is_empty() {
            return self.unpublish_workspace_layer(canonical_cwd, layer);
        }

        if let Some(existing) = self.workspaces.slot_current(canonical_cwd, layer) {
            if existing.pinned_projection_revision == revision
                && Arc::ptr_eq(&existing.pinned_layer_snapshot, &layer_snapshot)
                && existing.pinned_trust_generation == trust_generation
                && items_equal(&existing.items, &desired_items)
            {
                return Ok(false);
            }
        }

        let max_body_chars = global_config.max_body_chars;
        let budget = global_config.max_description_chars;
        let entries: Vec<SkillMetadata> = desired_items
            .values()
            .map(|item| item.metadata.clone())
            .collect();
        let next_revision = self.workspaces.next_revision(canonical_cwd, layer)?;

        let registration = match self.workspaces.slot_registration(canonical_cwd, layer) {
            Some(registration) => registration,
            None => {
                let gate: Arc<dyn SkillLiveGate> = Arc::new(WorkspaceLiveGate {
                    shared: self.self_weak(),
                    source_id: source_id.clone(),
                });
                let registration = self
                    .registry
                    .register_source_with_live_gate(source_id.clone(), Some(gate))?;
                self.workspaces.set_slot_registration(
                    canonical_cwd,
                    layer,
                    registration.clone(),
                );
                registration
            }
        };

        let candidate = Arc::new(WorkspaceLayerState {
            canonical_cwd: canonical_cwd.to_path_buf(),
            layer,
            source_id: source_id.clone(),
            source_revision: next_revision,
            pinned_projection_revision: revision,
            pinned_layer_snapshot: layer_snapshot,
            pinned_trust_generation: trust_generation,
            max_body_chars,
            items: desired_items,
            cursor,
        });
        let provider: Arc<dyn SkillContentProvider> =
            Arc::new(WorkspaceGenerationProvider {
                shared: self.self_weak(),
                source_id: source_id.clone(),
                source_revision: next_revision,
            });

        self.registry.replace_source(
            &registration,
            next_revision,
            entries,
            budget,
            provider,
        )?;
        self.workspaces
            .set_slot_current(canonical_cwd, layer, Some(candidate));
        Ok(true)
    }

    fn unpublish_workspace_layer(
        &self,
        canonical_cwd: &Path,
        layer: WorkspaceLayerKind,
    ) -> CoreResult<bool> {
        let had_current = self
            .workspaces
            .slot_current(canonical_cwd, layer)
            .is_some();
        if had_current {
            self.workspaces
                .set_slot_current(canonical_cwd, layer, None);
        }
        if self.workspaces.is_empty_published(canonical_cwd, layer) {
            return Ok(had_current);
        }
        if let Some(registration) =
            self.workspaces.slot_registration(canonical_cwd, layer)
        {
            let next_revision = self.workspaces.next_revision(canonical_cwd, layer)?;
            let provider: Arc<dyn SkillContentProvider> =
                Arc::new(WorkspaceGenerationProvider {
                    shared: self.self_weak(),
                    source_id: workspace_source_id(canonical_cwd, layer),
                    source_revision: next_revision,
                });
            let budget = self.global_config_for_workspace().max_description_chars;
            self.registry.replace_source(
                &registration,
                next_revision,
                Vec::new(),
                budget,
                provider,
            )?;
            self.workspaces
                .mark_empty_published(canonical_cwd, layer);
        }
        Ok(true)
    }

    pub(crate) fn release_workspace(&self, canonical_cwd: &Path) {
        let _publish = self.lock_publish();
        self.release_workspace_locked(canonical_cwd);
    }

    fn release_workspace_locked(&self, canonical_cwd: &Path) {
        self.workspaces.remove_cursor(canonical_cwd);
        for (_source_id, registration) in
            self.workspaces.remove_slots_for_cwd(canonical_cwd)
        {
            if let Some(registration) = registration {
                let _ = self.registry.unregister_source(&registration);
            }
        }
    }

    pub(crate) fn drain_workspaces(&self) {
        let _publish = self.lock_publish();
        let cwds = self.workspaces.slot_keys_and_cursor_keys();
        for cwd in cwds {
            self.release_workspace_locked(&cwd);
        }
    }

    pub(crate) fn release_all_workspaces(&self) {
        self.drain_workspaces();
    }

    pub(crate) fn reconcile_tracked_workspaces_locked(&self, scope: &Scope) -> CoreResult<()> {
        if *self.sealed.borrow() {
            return Ok(());
        }
        for (cwd, cursor) in self.workspaces.cursors_snapshot() {
            let (revision, read_opt) = {
                let guard = lock(&cursor);
                guard.snapshot_read()
            };
            self.apply_workspace_snapshot_locked(
                scope,
                &cwd,
                Some(cursor),
                revision,
                read_opt,
            )?;
        }
        Ok(())
    }

    pub(crate) fn item_resources_dir(&self, metadata: &SkillMetadata) -> Option<PathBuf> {
        if metadata.source.workspace.is_some() {
            let state = self.workspaces.published(&metadata.source.source_id)?;
            if metadata.source.workspace.as_deref() != Some(state.canonical_cwd.as_path()) {
                return None;
            }
            let item = state.items.get(&metadata.id)?;
            return if item.metadata == *metadata {
                item.resources_dir.clone()
            } else {
                None
            };
        }
        if metadata.source.source_id != self.source_id {
            return None;
        }
        let state = self.current()?;
        let item = state.config.item(&metadata.id)?;
        if item.metadata == *metadata {
            item.resources_dir.clone()
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{admit_direct, item_resources_dir, recheck_metadata_admission};
    use rcode_config_contract::{
        Disclosure, SourcedConfigReadInput, WorkspaceProjectionSource, WorkspaceRevisionFuture,
    };
    use rcode_core::ConfigResolutionContext;
    use rcode_protocol::{keys as protocol_keys, SessionId};
    use rcode_skills_contract::{SkillTrustGate, SkillTrustState};
    use rcode_workspace_trust_contract::{
        WorkspaceTrustFuture, WorkspaceTrustSnapshot, PERMISSION_CONFIG_LOCAL_SKILLS,
        PERMISSION_CONFIG_SHARED_SKILLS,
    };
    use std::collections::BTreeMap;

    struct StubSource {
        pair: Mutex<(u64, Option<Arc<SourcedConfigRead>>)>,
    }

    impl StubSource {
        fn set(&self, revision: u64, read: Option<Arc<SourcedConfigRead>>) {
            *lock(&self.pair) = (revision, read);
        }
    }

    impl WorkspaceProjectionSource for StubSource {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            lock(&self.pair).1.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            let guard = lock(&self.pair);
            (guard.0, guard.1.clone())
        }

        fn current_revision(&self) -> u64 {
            lock(&self.pair).0
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            Box::pin(async { 0 })
        }

        fn release_lease(&self) {}
    }

    struct StubTrustGate {
        snapshot: Mutex<WorkspaceTrustSnapshot>,
    }

    impl StubTrustGate {
        fn set(&self, generation: u64, permissions: &[&str]) {
            let mut snap = lock(&self.snapshot);
            snap.generation = generation;
            snap.permissions = permissions.iter().map(|p| (*p).to_string()).collect();
        }
    }

    impl WorkspaceTrustGate for StubTrustGate {
        fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
            lock(&self.snapshot).clone()
        }

        fn load<'a>(&'a self, _w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            let snap = lock(&self.snapshot).clone();
            Box::pin(async move { Ok(snap) })
        }
    }

    struct AlwaysTrusted;

    impl SkillTrustGate for AlwaysTrusted {
        fn check(&self, _scope: &Scope, _source: &SkillSourceRef) -> CoreResult<SkillTrustState> {
            Ok(SkillTrustState::Trusted)
        }
    }

    struct Fixture {
        scope: Scope,
        cwd: PathBuf,
        other_cwd: PathBuf,
        shared: Arc<SkillsShared>,
        source: Arc<StubSource>,
        gate: Arc<StubTrustGate>,
    }

    fn document(value: serde_json::Value) -> rcode_core::ConfigDocument {
        value.as_object().expect("object document").clone()
    }

    fn item_json(body: &str, resources_dir: Option<&str>) -> serde_json::Value {
        let mut value = serde_json::json!({
            "body": body,
            "name": "Test skill",
            "description": "workspace test skill",
        });
        if let Some(dir) = resources_dir {
            value["resources_dir"] = serde_json::Value::String(dir.to_string());
        }
        value
    }

    fn session_meta(id: &str, directory: Option<PathBuf>) -> rcode_protocol::SessionMeta {
        rcode_protocol::SessionMeta {
            session_id: SessionId::new(id),
            title: None,
            directory,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    fn make_read(
        cwd: &Path,
        shared_layer: Option<Arc<ConfigSnapshot>>,
        local_layer: Option<Arc<ConfigSnapshot>>,
        trust_generation: u64,
        global_fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        let collapsed = shared_layer
            .clone()
            .or_else(|| local_layer.clone())
            .unwrap_or_else(|| ConfigSnapshot::detached(document(serde_json::json!({})), 1, 0));
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: rcode_config_contract::ConfigScope::Workspace {
                canonical_cwd: cwd.to_path_buf(),
            },
            snapshot: collapsed,
            global_layer: None,
            project_shared: shared_layer,
            project_local: local_layer,
            aggregate_source: Disclosure::Withheld,
            field_sources: Vec::new(),
            trust_generation: Some(trust_generation),
            global_fallback,
        }))
    }

    fn fixture(shared_doc: serde_json::Value, local_doc: serde_json::Value) -> Fixture {
        let global_doc = document(serde_json::json!({
            "skills": {
                "trusted_roots": ["/trusted"],
                "items": {
                    "global-one": item_json("global body", None),
                    "ws-k": item_json("literal global ws-k", None)
                }
            }
        }));
        let scope = Scope::new_root(global_doc.clone());
        let gate = Arc::new(StubTrustGate {
            snapshot: Mutex::new(WorkspaceTrustSnapshot {
                generation: 7,
                permission_version: 1,
                permissions: [PERMISSION_CONFIG_SHARED_SKILLS.to_string()]
                    .into_iter()
                    .collect(),
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }),
        });
        let gate_dyn: Arc<dyn WorkspaceTrustGate> = gate.clone();
        scope
            .register_service::<dyn WorkspaceTrustGate>(gate_dyn)
            .expect("register trust gate");

        let cwd = PathBuf::from("/tmp/w07-workspace-a");
        let other_cwd = PathBuf::from("/tmp/w07-workspace-b");
        scope.set_local(&protocol_keys::SESSION_META, session_meta("s1", Some(cwd.clone())));

        let (sealed, _) = tokio::sync::watch::channel(false);
        let shared = SkillsShared::new(
            Arc::new(rcode_skills_contract::SkillRegistry::new()),
            Arc::new(ConfigResolutionContext::new(None)),
            None,
            SkillSourceId::new("config").expect("source id"),
            sealed,
        )
        .expect("skills shared");
        let registration = shared
            .registry
            .register_source(shared.source_id.clone())
            .expect("global registration");
        *lock(&shared.registration) = Some(registration);
        let global_snapshot = ConfigSnapshot::detached(global_doc, 1, 0);
        shared
            .reconcile(&scope, global_snapshot)
            .expect("global reconcile");

        let shared_layer = ConfigSnapshot::detached(document(shared_doc), 1, 0);
        let local_layer = ConfigSnapshot::detached(document(local_doc), 1, 0);
        let read = make_read(&cwd, Some(shared_layer), Some(local_layer), 7, false);
        let source = Arc::new(StubSource {
            pair: Mutex::new((3, Some(read))),
        });
        let cursor = WorkspaceProjectionSubscription::from_source(
            source.clone() as Arc<dyn WorkspaceProjectionSource>
        );
        shared
            .reconcile_workspace_with_cursor(&scope, &cwd, cursor)
            .expect("workspace reconcile");

        Fixture {
            scope,
            cwd,
            other_cwd,
            shared,
            source,
            gate,
        }
    }

    fn sid(raw: &str) -> SkillId {
        SkillId::new(raw.to_string()).expect("valid skill id")
    }

    #[tokio::test]
    async fn w07_layer_grant_namespace_relative_resources_and_caller_isolation() {
        let f = fixture(
            serde_json::json!({
                "skills": {"items": {"alpha": item_json("shared alpha body", Some("res")), "k": item_json("shared k", None)}}
            }),
            serde_json::json!({
                "skills": {"enabled": false, "items": {"beta": item_json("local beta body", None)}}
            }),
        );
        // Shared grant only: ws-alpha is published, local ws-beta is not.
        let alpha = sid("ws-alpha");
        let (_, alpha_meta) = admit_direct(&f.shared, &f.scope, &alpha).expect("alpha admitted");
        assert_eq!(alpha_meta.source.workspace.as_deref(), Some(f.cwd.as_path()));
        assert_eq!(alpha_meta.id.as_str(), "ws-alpha");
        assert!(admit_direct(&f.shared, &f.scope, &sid("ws-beta")).is_err());
        // Global unprefixed alpha is not shadowed; global ws-k omits colliding project ws-k.
        assert!(admit_direct(&f.shared, &f.scope, &sid("global-one")).is_ok());
        let loaded = f
            .shared
            .registry
            .load_resource(&f.scope, &alpha, &SkillResourceKind::Body)
            .await
            .expect("load ok")
            .expect("content present");
        assert_eq!(loaded.text, "shared alpha body");
        let expected_dir = f.cwd.join("res");
        assert_eq!(
            item_resources_dir(&f.shared, &alpha_meta),
            Some(expected_dir)
        );

        // Caller in another cwd or with directory=None never sees project metadata/body.
        let other = f.scope.fork();
        other.set_local(
            &protocol_keys::SESSION_META,
            session_meta("s2", Some(f.other_cwd.clone())),
        );
        assert!(admit_direct(&f.shared, &other, &alpha).is_err());
        let no_cwd = f.scope.fork();
        no_cwd.set_local(&protocol_keys::SESSION_META, session_meta("s3", None));
        assert!(admit_direct(&f.shared, &no_cwd, &alpha).is_err());
        // Global skills remain available to every caller.
        assert!(admit_direct(&f.shared, &other, &sid("global-one")).is_ok());
    }

    #[tokio::test]
    async fn w07_pin_recheck_denies_dropped_hint_fallback_revoke_and_release() {
        let f = fixture(
            serde_json::json!({
                "skills": {"items": {"alpha": item_json("pinned body", None)}}
            }),
            serde_json::json!({}),
        );
        let alpha = sid("ws-alpha");
        assert!(admit_direct(&f.shared, &f.scope, &alpha).is_ok());

        // Simulate loader rebuild fallback WITHOUT any reconcile/hint: live pin + admit deny.
        let shared_layer = ConfigSnapshot::detached(
            document(serde_json::json!({
                "skills": {"items": {"alpha": item_json("fallback body", None)}}
            })),
            2,
            0,
        );
        let fallback_read = make_read(&f.cwd, Some(shared_layer), None, 7, true);
        f.source.set(4, Some(fallback_read));
        assert!(admit_direct(&f.shared, &f.scope, &alpha).is_err());
        assert!(f
            .shared
            .registry
            .load_resource(&f.scope, &alpha, &SkillResourceKind::Body)
            .await
            .is_err());
        assert!(admit_direct(&f.shared, &f.scope, &sid("global-one")).is_ok());

        // Advance to a fresh non-fallback revision: old pinned generation still refuses until reconcile.
        let fresh_layer = ConfigSnapshot::detached(
            document(serde_json::json!({
                "skills": {"items": {"alpha": item_json("fresh body", None)}}
            })),
            3,
            0,
        );
        let fresh_read = make_read(&f.cwd, Some(fresh_layer), None, 7, false);
        f.source.set(5, Some(fresh_read));
        assert!(admit_direct(&f.shared, &f.scope, &alpha).is_err());
        let cursor = WorkspaceProjectionSubscription::from_source(
            f.source.clone() as Arc<dyn WorkspaceProjectionSource>
        );
        f.shared
            .reconcile_workspace_with_cursor(&f.scope, &f.cwd, cursor)
            .expect("reconcile fresh");
        let loaded = f
            .shared
            .registry
            .load_resource(&f.scope, &alpha, &SkillResourceKind::Body)
            .await
            .expect("load fresh ok")
            .expect("fresh present");
        assert_eq!(loaded.text, "fresh body");

        // Terminal release pair `(rev, None)` unpublishes project entries while global survives.
        f.source.set(6, None);
        let cursor2 = WorkspaceProjectionSubscription::from_source(
            f.source.clone() as Arc<dyn WorkspaceProjectionSource>
        );
        f.shared
            .reconcile_workspace_with_cursor(&f.scope, &f.cwd, cursor2)
            .expect("reconcile release");
        assert!(admit_direct(&f.shared, &f.scope, &alpha).is_err());
        assert!(admit_direct(&f.shared, &f.scope, &sid("global-one")).is_ok());

        // Reconcile release with None does not spin or resurrect on subsequent calls.
        let cursor3 = WorkspaceProjectionSubscription::from_source(
            f.source.clone() as Arc<dyn WorkspaceProjectionSource>
        );
        f.shared
            .reconcile_workspace(&f.scope, &f.cwd, &cursor3)
            .expect("repeat release reconcile");
        assert!(admit_direct(&f.shared, &f.scope, &alpha).is_err());
    }

    #[test]
    fn w07_mandatory_live_gate_and_cwd_gate_hold_with_always_trusted_external_gate() {
        let f = fixture(
            serde_json::json!({
                "skills": {"items": {"alpha": item_json("body", None)}}
            }),
            serde_json::json!({}),
        );
        let scope_trusted = Scope::new_root(document(serde_json::json!({})));
        scope_trusted
            .register_service::<dyn SkillTrustGate>(Arc::new(AlwaysTrusted))
            .expect("register external gate");
        let gate_dyn: Arc<dyn WorkspaceTrustGate> = f.gate.clone();
        scope_trusted
            .register_service::<dyn WorkspaceTrustGate>(gate_dyn)
            .expect("register wtc gate");
        scope_trusted.set_local(
            &protocol_keys::SESSION_META,
            session_meta("s9", Some(f.other_cwd.clone())),
        );
        // Reconcile against this external-gate scope: always-Trusted SkillTrustGate never bypasses cwd/pin.
        assert!(f
            .shared
            .registry
            .get_metadata(&scope_trusted, &sid("ws-alpha"))
            .expect("get_metadata call")
            .is_none());
    }

    #[test]
    fn w07_cross_layer_duplicate_ambiguous_and_literal_global_readmission() {
        // Cross-layer same non-global ws-key is AmbiguousId; sibling stays visible.
        let f = fixture(
            serde_json::json!({
                "skills": {"items": {"dup": item_json("s", None), "sibling": item_json("sib", None)}}
            }),
            serde_json::json!({
                "skills": {"items": {"dup": item_json("l", None)}}
            }),
        );
        lock(&f.gate.snapshot).permissions.insert(
            PERMISSION_CONFIG_LOCAL_SKILLS.to_string(),
        );
        let cursor = WorkspaceProjectionSubscription::from_source(
            f.source.clone() as Arc<dyn WorkspaceProjectionSource>
        );
        f.shared
            .reconcile_workspace(&f.scope, &f.cwd, &cursor)
            .expect("reconcile local grant");
        assert!(admit_direct(&f.shared, &f.scope, &sid("ws-dup")).is_err());
        assert!(admit_direct(&f.shared, &f.scope, &sid("ws-sibling")).is_ok());

        // Literal global `ws-k` was already in fixture global config -> project ws-k omitted on both orders.
        let f2 = fixture(
            serde_json::json!({
                "skills": {"items": {"k": item_json("project k", None)}}
            }),
            serde_json::json!({}),
        );
        let ws_k = sid("ws-k");
        let (_, meta) = admit_direct(&f2.shared, &f2.scope, &ws_k).expect("ws-k resolves");
        assert_eq!(meta.source.source_id.as_str(), "config");
        assert!(meta.source.workspace.is_none());

        // Removing the global literal ws-k re-admits the project ws-k on global generation advance.
        let next_global = ConfigSnapshot::detached(
            document(serde_json::json!({
                "skills": {"items": {"global-one": item_json("global body", None)}}
            })),
            2,
            0,
        );
        f2.shared
            .reconcile(&f2.scope, next_global)
            .expect("reconcile global without ws-k");
        let (_, meta_after) = admit_direct(&f2.shared, &f2.scope, &ws_k).expect("project ws-k returns");
        assert_eq!(meta_after.source.workspace.as_deref(), Some(f2.cwd.as_path()));

        // Revoking trust grant or release_workspace drops metadata and recheck immediately.
        f2.gate.set(8, &[]);
        assert!(admit_direct(&f2.shared, &f2.scope, &ws_k).is_err());
        assert!(recheck_metadata_admission(&f2.shared, &f2.scope, &meta_after).is_err());
        f2.shared.release_workspace(&f2.cwd);
        assert!(admit_direct(&f2.shared, &f2.scope, &ws_k).is_err());
        assert!(admit_direct(&f2.shared, &f2.scope, &sid("global-one")).is_ok());
    }
}

