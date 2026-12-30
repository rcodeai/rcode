//! Owner-bound provider registry (`PROTO-API-05`, `CTR-INV-04`).
use crate::{LlmProvider, ModelCatalogProducer, ModelCatalogSnapshot, ModelCatalogStatus, ProviderModelCatalog, ProviderRouter, ProviderUsageService, RouteRequest, RouteSelection, ThinkingLevel};
use rcode_core::{ConfigDiagnostic, ConfigSnapshot, ConfigStore, CoreError, CoreResult, HookOutcome, Scope, HOOK_CONFIG_VALIDATE};
use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock, Weak};

type DeclarationFn = dyn Fn(&ConfigSnapshot) -> CoreResult<Vec<(String, String)>> + Send + Sync;
/// Complete declared graph: ID to (owner, virtual).
pub type ProviderDeclarationGraph = HashMap<String, (String, bool)>;
type ValidatorFn = dyn Fn(&ConfigSnapshot, &ProviderDeclarationGraph) -> CoreResult<()> + Send + Sync;
type Wake = dyn Fn() + Send + Sync;

/// Pure, complete candidate declaration for one owner.
#[derive(Clone)]
pub struct ProviderDeclaration { callback: Arc<DeclarationFn>, virtual_ids: bool, validator: Option<Arc<ValidatorFn>> }
impl ProviderDeclaration {
    pub fn physical<F>(callback: F) -> Self where F: Fn(&ConfigSnapshot) -> CoreResult<Vec<(String, String)>> + Send + Sync + 'static {
        Self { callback: Arc::new(callback), virtual_ids: false, validator: None }
    }
    pub fn virtual_groups<F, V>(callback: F, validator: V) -> Self where F: Fn(&ConfigSnapshot) -> CoreResult<Vec<(String, String)>> + Send + Sync + 'static, V: Fn(&ConfigSnapshot, &ProviderDeclarationGraph) -> CoreResult<()> + Send + Sync + 'static {
        Self { callback: Arc::new(callback), virtual_ids: true, validator: Some(Arc::new(validator)) }
    }
    /// Convenience declaration for providers independent of configuration.
    pub fn fixed(ids: Vec<String>) -> Self {
        Self::physical(move |_| Ok(ids.iter().map(|id| (id.clone(), id.clone())).collect()))
    }
}
#[derive(Clone)]
struct Declared { owner: String, identity: String, virtual_id: bool, epoch: u64, revision: u64, dynamic: bool }
#[derive(Default)]
struct State {
    owners: HashMap<String, ProviderDeclaration>, declarations: HashMap<String, Declared>,
    dynamic_revisions: HashMap<String, u64>, declaration_version: u64,
    providers: HashMap<String, Arc<dyn LlmProvider>>, activations: HashMap<String, u64>,
    generation: u64, next_epoch: u64, next_revision: u64, next_activation: u64,
    routers: HashMap<String, Arc<dyn ProviderRouter>>, catalog: Option<Weak<dyn ModelCatalogProducer>>,
    usage: Option<Arc<dyn ProviderUsageService>>, watchers: Vec<Weak<Wake>>,
    retired: Vec<Arc<dyn LlmProvider>>,
    retired_wakes: Vec<Arc<Wake>>,
}
struct Inner { store: ConfigStore, state: RwLock<State> }
/// Root-bound, process-wide provider registry.
pub struct ProviderRegistry { inner: Arc<Inner> }
/// Non-cloneable authority for one declared provider owner.
pub struct ProviderOwner { inner: Weak<Inner>, owner: String }
/// Non-cloneable authority for one runtime provider owner.
pub struct DynamicProviderOwner { inner: Weak<Inner>, owner: String }
/// Captured logical and physical ownership for one candidate dispatch.
pub struct ProviderAdmission {
    registry: Weak<Inner>,
    logical_id: String, logical_epoch: u64, logical_revision: u64,
    physical_id: String, physical_epoch: u64, physical_revision: u64, activation: u64,
    provider: Arc<dyn LlmProvider>,
}
impl ProviderAdmission {
    pub fn physical_id(&self) -> &str { &self.physical_id }
}
/// Ownership snapshot captured before invoking a routing service.
pub struct ProviderRouteCandidates {
    registry: Weak<Inner>,
    logical_id: String,
    logical_epoch: u64,
    logical_revision: u64,
    router: Option<Arc<dyn ProviderRouter>>,
    physical: HashMap<String, (u64, u64, u64, Arc<dyn LlmProvider>)>,
}
/// Resolved target and owner-fenced admission; Runtime retains control of retries and feedback.
pub struct ResolvedProviderRoute {
    pub physical_provider: String,
    pub physical_model: String,
    pub thinking_level: Option<ThinkingLevel>,
    pub admission: ProviderAdmission,
    pub routed: Option<(Arc<dyn ProviderRouter>, RouteSelection)>,
}
struct CatalogView {
    generation: u64,
    physical: HashMap<String, (u64, Arc<dyn LlmProvider>)>,
    groups: HashMap<String, (u64, Arc<dyn ProviderRouter>)>,
    producer: Option<Weak<dyn ModelCatalogProducer>>,
}
fn error(message: &'static str) -> CoreError { CoreError::Config(message.to_string()) }
fn validation_inputs(inner: &Inner) -> (Vec<(String, ProviderDeclaration)>, HashMap<String, Vec<String>>) {
    let state = inner.state.read().unwrap_or_else(PoisonError::into_inner);
    let owners = state.owners.iter().map(|(id, d)| (id.clone(), d.clone())).collect();
    let mut dynamic: HashMap<String, Vec<String>> = HashMap::new();
    for (id, declaration) in &state.declarations {
        if declaration.dynamic { dynamic.entry(declaration.owner.clone()).or_default().push(id.clone()); }
    }
    (owners, dynamic)
}
fn evaluate_with_dynamic(snapshot: &ConfigSnapshot, owners: &[(String, ProviderDeclaration)], dynamic: &HashMap<String, Vec<String>>) -> CoreResult<HashMap<String, Declared>> {
    let mut result = HashMap::new();
    let mut graph = HashMap::new();
    for (owner, declaration) in owners {
        for (id, identity) in (declaration.callback)(snapshot)? {
            if id.is_empty() || graph.contains_key(&id) { return Err(error("provider declarations contain empty or duplicate IDs")); }
            graph.insert(id.clone(), (owner.clone(), declaration.virtual_ids));
            result.insert(id, Declared { owner: owner.clone(), identity, virtual_id: declaration.virtual_ids, epoch: 0, revision: 0, dynamic: false });
        }
    }
    let mut dynamic_owners: Vec<_> = dynamic.iter().collect();
    dynamic_owners.sort_by(|a, b| a.0.cmp(b.0));
    for (owner, ids) in dynamic_owners {
        for id in ids {
            if id.is_empty() || graph.contains_key(id) { return Err(error("provider declarations contain empty or duplicate IDs")); }
            graph.insert(id.clone(), (owner.clone(), false));
        }
    }
    for (_, declaration) in owners { if let Some(validate) = &declaration.validator { validate(snapshot, &graph)?; } }
    Ok(result)
}
fn evaluate(inner: &Inner, snapshot: &ConfigSnapshot) -> CoreResult<HashMap<String, Declared>> {
    let (owners, dynamic) = validation_inputs(inner);
    evaluate_with_dynamic(snapshot, &owners, &dynamic)
}
fn publish(inner: &Inner, snapshot: &ConfigSnapshot, mut declarations: HashMap<String, Declared>) -> CoreResult<()> {
    let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner);
    if state.generation == snapshot.version() { return Ok(()); }
    if declarations.keys().any(|id| state.declarations.get(id).is_some_and(|declaration| declaration.dynamic)) {
        return Err(error("provider declaration conflicts with a dynamic owner"));
    }
    let previous: HashMap<String, Declared> = state.declarations.iter()
        .filter(|(_, declaration)| !declaration.dynamic)
        .map(|(id, declaration)| (id.clone(), declaration.clone()))
        .collect();
    for (id, declaration) in &mut declarations {
        declaration.dynamic = false;
        declaration.epoch = match previous.get(id) {
            Some(old) if old.owner == declaration.owner && old.virtual_id == declaration.virtual_id => old.epoch,
            _ => { state.next_epoch = state.next_epoch.checked_add(1).expect("provider ownership epoch exhausted"); state.next_epoch }
        };
        declaration.revision = match previous.get(id) {
            Some(old) if old.epoch == declaration.epoch && old.identity == declaration.identity => old.revision,
            _ => { state.next_revision = state.next_revision.checked_add(1).expect("provider declaration revision exhausted"); state.next_revision }
        };
    }
    let retired_ids: Vec<String> = state.providers.keys().filter(|id| {
        if state.declarations.get(*id).is_some_and(|declaration| declaration.dynamic) { return false; }
        match (previous.get(*id), declarations.get(*id)) {
            (Some(old), Some(new)) => old.owner != new.owner || old.identity != new.identity || new.virtual_id,
            _ => true,
        }
    }).cloned().collect();
    for id in retired_ids {
        state.activations.remove(&id);
        if let Some(provider) = state.providers.remove(&id) { state.retired.push(provider); }
    }
    let mut merged: HashMap<String, Declared> = state.declarations.iter()
        .filter(|(_, declaration)| declaration.dynamic)
        .map(|(id, declaration)| (id.clone(), declaration.clone()))
        .collect();
    merged.extend(declarations);
    state.declarations = merged;
    state.declaration_version = state.declaration_version.checked_add(1).expect("provider declaration version exhausted");
    state.generation = snapshot.version();
    drop(state);
    // Commit-time callbacks are signal-only and must never reread the registry inline.
    notify_committing(inner);
    Ok(())
}
fn notify(inner: &Inner) {
    drain_retired(inner);
    let callbacks = {
        let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner);
        let mut callbacks = Vec::new();
        state.watchers.retain(|w| if let Some(w) = w.upgrade() { callbacks.push(w); true } else { false });
        callbacks
    };
    for callback in callbacks { callback(); }
}
fn notify_committing(inner: &Inner) {
    let callbacks = {
        let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner);
        let mut callbacks = Vec::new();
        state.watchers.retain(|w| if let Some(w) = w.upgrade() { callbacks.push(w); true } else { false });
        state.retired_wakes.extend(callbacks.iter().cloned());
        callbacks
    };
    for callback in callbacks { callback(); }
}
fn drain_retired(inner: &Inner) {
    let (retired, wakes) = {
        let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner);
        (std::mem::take(&mut state.retired), std::mem::take(&mut state.retired_wakes))
    };
    drop(retired);
    drop(wakes);
}
impl ProviderRegistry {
    pub fn new(root: &Scope) -> Self {
        let inner = Arc::new(Inner { store: root.config_store().clone(), state: RwLock::new(State::default()) });
        let weak = Arc::downgrade(&inner);
        root.hooks().register(&HOOK_CONFIG_VALIDATE, i32::MAX, move |_, payload| {
            let weak = weak.clone();
            Box::pin(async move {
                if let Some(inner) = weak.upgrade() {
                    drain_retired(&inner);
                    if evaluate(&inner, &payload.candidate).is_err() {
                        payload.rejection_reason = Some(ConfigDiagnostic::new("rcode-protocol", "providers", "invalid_declarations", "check provider ownership and group declarations"));
                        return Ok(HookOutcome::ShortCircuit);
                    }
                }
                Ok(HookOutcome::Continue)
            })
        }).expect("provider registry validation registration must occur during startup");
        let weak = Arc::downgrade(&inner);
        inner.store.register_observer("rcode-protocol.providers", move |_, current| {
            if let Some(inner) = weak.upgrade() {
                let declarations = evaluate(&inner, current).expect("validated provider declaration changed during commit");
                publish(&inner, current, declarations).expect("provider declaration publication failed");
            }
        }).expect("provider registry observer registration must occur during startup");
        Self { inner }
    }
    pub fn claim_owner(&self, owner: &str, declaration: ProviderDeclaration) -> CoreResult<ProviderOwner> {
        let mut state = self.inner.state.write().unwrap_or_else(PoisonError::into_inner);
        if self.inner.store.is_startup_frozen() { return Err(CoreError::ConfigStoreStartupClosed { operation: "claim_owner" }); }
        if owner.is_empty() || state.owners.contains_key(owner) || state.dynamic_revisions.contains_key(owner) { return Err(error("provider owner must be unique and nonempty")); }
        state.owners.insert(owner.to_string(), declaration);
        Ok(ProviderOwner { inner: Arc::downgrade(&self.inner), owner: owner.to_string() })
    }
    pub fn claim_dynamic_owner(&self, owner: &str) -> CoreResult<DynamicProviderOwner> {
        let mut state = self.inner.state.write().unwrap_or_else(PoisonError::into_inner);
        if self.inner.store.is_startup_frozen() { return Err(CoreError::ConfigStoreStartupClosed { operation: "claim_dynamic_owner" }); }
        if owner.is_empty() || state.owners.contains_key(owner) || state.dynamic_revisions.contains_key(owner) { return Err(error("provider owner must be unique and nonempty")); }
        state.dynamic_revisions.insert(owner.to_string(), 0);
        Ok(DynamicProviderOwner { inner: Arc::downgrade(&self.inner), owner: owner.to_string() })
    }
    pub fn publish_initial(&self) -> CoreResult<()> {
        let snapshot = self.inner.store.current();
        let declarations = evaluate(&self.inner, &snapshot)?;
        self.inner.store.admit(|current| {
            if !std::ptr::eq(snapshot.as_ref(), current) { return Err(error("provider startup snapshot changed")); }
            publish(&self.inner, current, declarations)
        })?
    }
    pub fn generation(&self) -> u64 { self.inner.store.admit(|_| self.inner.state.read().unwrap_or_else(PoisonError::into_inner).generation).unwrap_or_default() }
    /// Run a short, non-reentrant state transition while excluding configuration commits.
    /// The callback must not await, perform I/O, call this registry, or publish events.
    /// Provider activation can still change concurrently within the same generation.
    pub fn with_generation<R>(&self, expected: u64, f: impl FnOnce() -> R) -> Option<R> {
        self.inner.store.admit(|_| {
            let generation = self.inner.state.read().unwrap_or_else(PoisonError::into_inner).generation;
            if generation != expected || generation == 0 { return None; }
            Some(f())
        }).ok().flatten()
    }
    /// Run a short state transition while the generation and exact provider remain current.
    /// The callback must not await, perform I/O, call this registry, or publish events.
    pub fn with_generation_provider<R>(
        &self,
        expected: u64,
        id: &str,
        provider: &Arc<dyn LlmProvider>,
        f: impl FnOnce() -> R,
    ) -> Option<R> {
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            if expected == 0 || state.generation != expected { return None; }
            let current = state.providers.get(id)?;
            if !Arc::ptr_eq(current, provider) { return None; }
            Some(f())
        }).ok().flatten()
    }
    pub fn get(&self, id: &str) -> Option<Arc<dyn LlmProvider>> { self.inner.store.admit(|_| self.inner.state.read().unwrap_or_else(PoisonError::into_inner).providers.get(id).cloned()).ok().flatten() }
    pub fn enabled_providers(&self) -> Vec<(String, Arc<dyn LlmProvider>)> {
        self.inner.store.admit(|_| { let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner); let mut result: Vec<_> = state.providers.iter().map(|(id, p)| (id.clone(), p.clone())).collect(); result.sort_by(|a,b| a.0.cmp(&b.0)); result }).unwrap_or_default()
    }
    pub fn list(&self) -> Vec<String> {
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            let mut ids: Vec<_> = state.providers.keys().cloned().collect();
            ids.extend(state.declarations.iter().filter(|(_, d)| d.virtual_id && state.routers.contains_key(&d.owner)).map(|(id, _)| id.clone()));
            ids.sort();
            ids
        }).unwrap_or_default()
    }
    pub fn virtual_ids(&self) -> Vec<String> { self.inner.store.admit(|_| { let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner); let mut ids: Vec<_> = state.declarations.iter().filter(|(_, d)| d.virtual_id && state.routers.contains_key(&d.owner)).map(|(id, _)| id.clone()).collect(); ids.sort(); ids }).unwrap_or_default() }
    pub fn router(&self, id: &str) -> Option<Arc<dyn ProviderRouter>> { self.inner.store.admit(|_| { let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner); let d = state.declarations.get(id)?; if !d.virtual_id { return None; } state.routers.get(&d.owner).cloned() }).ok().flatten() }
    /// Captures the logical and all enabled physical ownership identities atomically.
    pub fn capture_routes(&self, logical_id: &str) -> Option<ProviderRouteCandidates> {
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            let logical = state.declarations.get(logical_id)?;
            let router = if logical.virtual_id {
                Some(state.routers.get(&logical.owner)?.clone())
            } else {
                if !state.providers.contains_key(logical_id) { return None; }
                None
            };
            let physical = state.providers.iter().filter_map(|(id, provider)| {
                let declaration = state.declarations.get(id)?;
                let activation = *state.activations.get(id)?;
                Some((id.clone(), (declaration.epoch, declaration.revision, activation, provider.clone())))
            }).collect();
            Some(ProviderRouteCandidates { registry: Arc::downgrade(&self.inner), logical_id: logical_id.to_owned(), logical_epoch: logical.epoch, logical_revision: logical.revision, router, physical })
        }).ok().flatten()
    }
    /// Resolve one logical target and capture the owners that must still be valid at invocation.
    /// Runtime must call `admit` immediately before every provider invocation.
    pub async fn resolve_route(&self, scope: &Scope, request: &RouteRequest) -> CoreResult<ResolvedProviderRoute> {
        let logical = &request.logical;
        let candidates = self.capture_routes(&logical.provider).ok_or_else(|| error("logical provider is not enabled"))?;
        if let Some(router) = candidates.router.clone() {
            let mut eligible = request.clone();
            eligible.physical_candidates.retain(|id| candidates.physical.contains_key(id) && !request.excluded_members.contains(id));
            let selection = router.resolve(scope, &eligible).await?;
            if !eligible.physical_candidates.contains(&selection.physical_provider)
                || selection.thinking_level != logical.thinking_level
            {
                router.settle(&selection, None);
                return Err(error("router selected an ineligible provider or changed thinking level"));
            }
            let Some(admission) = self.capture_route(&candidates, &selection.physical_provider) else {
                router.settle(&selection, None);
                return Err(error("provider ownership changed during route resolution"));
            };
            Ok(ResolvedProviderRoute {
                physical_provider: selection.physical_provider.clone(),
                physical_model: selection.physical_model.clone(),
                thinking_level: selection.thinking_level.clone(),
                admission,
                routed: Some((router, selection)),
            })
        } else {
            if request.excluded_members.contains(&logical.provider) {
                return Err(error("physical provider is excluded"));
            }
            let admission = self.capture_route(&candidates, &logical.provider)
                .ok_or_else(|| error("provider ownership changed during route resolution"))?;
            Ok(ResolvedProviderRoute {
                physical_provider: logical.provider.clone(),
                physical_model: logical.model.clone(),
                thinking_level: logical.thinking_level.clone(),
                admission,
                routed: None,
            })
        }
    }
    /// Selects only an ownership identity captured before route resolution.
    pub fn capture_route(&self, candidates: &ProviderRouteCandidates, physical_id: &str) -> Option<ProviderAdmission> {
        if !Weak::ptr_eq(&candidates.registry, &Arc::downgrade(&self.inner)) { return None; }
        let (physical_epoch, physical_revision, activation, provider) = candidates.physical.get(physical_id)?;
        let candidate = ProviderAdmission {
            registry: candidates.registry.clone(),
            logical_id: candidates.logical_id.clone(), logical_epoch: candidates.logical_epoch,
            logical_revision: candidates.logical_revision,
            physical_id: physical_id.to_owned(), physical_epoch: *physical_epoch,
            physical_revision: *physical_revision, activation: *activation, provider: provider.clone(),
        };
        self.admit(&candidate)?;
        Some(candidate)
    }
    pub fn capture_owners(&self, logical_id: &str, physical_id: &str) -> Option<ProviderAdmission> {
        self.capture_route(&self.capture_routes(logical_id)?, physical_id)
    }
    /// Fresh resolution admits only the exact captured activation.
    pub fn admit(&self, candidate: &ProviderAdmission) -> Option<Arc<dyn LlmProvider>> {
        self.admit_captured(candidate, true)
    }
    /// A pinned continuation retains the captured handle after same-owner replacement.
    pub fn admit_pinned(&self, candidate: &ProviderAdmission) -> Option<Arc<dyn LlmProvider>> {
        self.admit_captured(candidate, false)
    }
    fn admit_captured(&self, candidate: &ProviderAdmission, fresh: bool) -> Option<Arc<dyn LlmProvider>> {
        if !Weak::ptr_eq(&candidate.registry, &Arc::downgrade(&self.inner)) { return None; }
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            let logical = state.declarations.get(&candidate.logical_id)?;
            let physical = state.declarations.get(&candidate.physical_id)?;
            if logical.epoch != candidate.logical_epoch || physical.epoch != candidate.physical_epoch
                || physical.virtual_id
                || (logical.virtual_id && !state.routers.contains_key(&logical.owner))
                || (!logical.virtual_id && !state.providers.contains_key(&candidate.logical_id))
            { return None; }
            let current = state.providers.get(&candidate.physical_id)?;
            if (fresh || logical.dynamic || physical.dynamic) && (logical.revision != candidate.logical_revision || physical.revision != candidate.physical_revision || state.activations.get(&candidate.physical_id) != Some(&candidate.activation) || !Arc::ptr_eq(current, &candidate.provider)) { return None; }
            Some(candidate.provider.clone())
        }).ok().flatten()
    }
    /// Run a synchronous non-reentrant operation only for this exact fresh route.
    pub fn with_current_admission<R>(&self, candidate: &ProviderAdmission, f: impl FnOnce() -> R) -> Option<R> {
        self.with_admission_generation(None, candidate, f)
    }
    /// Run a synchronous non-reentrant operation only for this generation and fresh route.
    pub fn with_generation_admission<R>(&self, expected: u64, candidate: &ProviderAdmission, f: impl FnOnce() -> R) -> Option<R> {
        if expected == 0 { return None; }
        self.with_admission_generation(Some(expected), candidate, f)
    }
    fn with_admission_generation<R>(&self, expected: Option<u64>, candidate: &ProviderAdmission, f: impl FnOnce() -> R) -> Option<R> {
        if !Weak::ptr_eq(&candidate.registry, &Arc::downgrade(&self.inner)) { return None; }
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            if expected.is_some_and(|generation| state.generation != generation) { return None; }
            let logical = state.declarations.get(&candidate.logical_id)?;
            let physical = state.declarations.get(&candidate.physical_id)?;
            let current = state.providers.get(&candidate.physical_id)?;
            if logical.epoch != candidate.logical_epoch || logical.revision != candidate.logical_revision
                || physical.epoch != candidate.physical_epoch || physical.revision != candidate.physical_revision
                || physical.virtual_id || (logical.virtual_id && !state.routers.contains_key(&logical.owner))
                || (!logical.virtual_id && !state.providers.contains_key(&candidate.logical_id))
                || state.activations.get(&candidate.physical_id) != Some(&candidate.activation)
                || !Arc::ptr_eq(current, &candidate.provider) { return None; }
            Some(f())
        }).ok().flatten()
    }
    pub fn with_current_provider<R>(&self, id: &str, expected: &Arc<dyn LlmProvider>, f: impl FnOnce() -> R) -> Option<R> { self.inner.store.admit(|_| { let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner); let current = state.providers.get(id)?; if !Arc::ptr_eq(current, expected) { return None; } Some(f()) }).ok().flatten() }
    pub fn install_usage(&self, service: Arc<dyn ProviderUsageService>) -> CoreResult<()> { let mut state = self.inner.state.write().unwrap_or_else(PoisonError::into_inner); if state.usage.is_some() { return Err(error("provider usage service already installed")); } state.usage = Some(service); Ok(()) }
    pub fn usage(&self) -> Option<Arc<dyn ProviderUsageService>> { self.inner.state.read().unwrap_or_else(PoisonError::into_inner).usage.clone() }
    /// Release retired provider handles outside the registry lock and commit gate.
    pub fn collect_retired(&self) { drain_retired(&self.inner); }
    /// The callback must only signal a reread; it can run inside the commit gate.
    pub fn watch_model_catalog(&self, wake: &Arc<dyn Fn() + Send + Sync>) { let mut state = self.inner.state.write().unwrap_or_else(PoisonError::into_inner); state.watchers.retain(|w| w.strong_count() > 0); if !state.watchers.iter().any(|w| w.upgrade().is_some_and(|v| Arc::ptr_eq(&v, wake))) { state.watchers.push(Arc::downgrade(wake)); } }
    pub fn notify_model_catalog_changed(&self) { notify(&self.inner); }
    fn catalog_producer(&self) -> Option<Arc<dyn ModelCatalogProducer>> { self.inner.state.read().unwrap_or_else(PoisonError::into_inner).catalog.as_ref().and_then(Weak::upgrade) }
    fn catalog_view(&self) -> Option<CatalogView> {
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            let physical = state.providers.iter().filter_map(|(id, provider)| {
                Some((id.clone(), (*state.activations.get(id)?, provider.clone())))
            }).collect();
            let groups = state.declarations.iter().filter_map(|(id, declaration)| {
                if !declaration.virtual_id { return None; }
                Some((id.clone(), (declaration.revision, state.routers.get(&declaration.owner)?.clone())))
            }).collect();
            CatalogView { generation: state.generation, physical, groups, producer: state.catalog.clone() }
        }).ok()
    }
    fn catalog_view_current(&self, view: &CatalogView) -> bool {
        self.inner.store.admit(|_| {
            let state = self.inner.state.read().unwrap_or_else(PoisonError::into_inner);
            let same_producer = match (&state.catalog, &view.producer) {
                (None, None) => true,
                (Some(a), Some(b)) => Weak::ptr_eq(a, b),
                _ => false,
            };
            same_producer && state.generation == view.generation
                && state.providers.len() == view.physical.len()
                && view.physical.iter().all(|(id, (activation, provider))| {
                    state.activations.get(id) == Some(activation)
                        && state.providers.get(id).is_some_and(|current| Arc::ptr_eq(current, provider))
                })
                && state.declarations.iter().filter(|(_, d)| d.virtual_id && state.routers.contains_key(&d.owner)).count() == view.groups.len()
                && view.groups.iter().all(|(id, (revision, router))| {
                    state.declarations.get(id).is_some_and(|d| d.virtual_id && d.revision == *revision
                        && state.routers.get(&d.owner).is_some_and(|current| Arc::ptr_eq(current, router)))
                })
        }).unwrap_or(false)
    }
    fn project_catalog_view(&self, view: &CatalogView) -> Option<ModelCatalogSnapshot> {
        let producer = view.producer.as_ref().and_then(Weak::upgrade);
        let mut snapshot = producer.map(|p| p.snapshot()).unwrap_or_else(|| ModelCatalogSnapshot {
            providers: view.physical.keys().map(|id| ProviderModelCatalog {
                provider_id: id.clone(), status: ModelCatalogStatus::Unsupported, generation: None,
                models: Vec::new(), refreshed_at_ms: None,
            }).collect(),
        });
        snapshot.providers.retain(|row| view.physical.contains_key(&row.provider_id));
        let virtual_rows: Vec<_> = view.groups.iter().filter_map(|(id, (_, router))| {
            router.project_catalog(id, &snapshot).filter(|row| row.provider_id == *id)
        }).collect();
        snapshot.providers.extend(virtual_rows);
        snapshot.providers.sort_by(|a, b| a.provider_id.cmp(&b.provider_id));
        self.catalog_view_current(view).then_some(snapshot)
    }
    pub fn model_catalog_snapshot(&self) -> ModelCatalogSnapshot {
        drain_retired(&self.inner);
        self.catalog_view().and_then(|view| self.project_catalog_view(&view)).unwrap_or_default()
    }
    pub async fn refresh_model_catalog(&self, scope: &Scope, provider_id: Option<&str>) -> CoreResult<ModelCatalogSnapshot> {
        if let Some(producer) = self.catalog_producer() { producer.prepare_refresh(scope, provider_id).await?; }
        let Some(view) = self.catalog_view() else { return Ok(ModelCatalogSnapshot::default()); };
        let producer = view.producer.as_ref().and_then(Weak::upgrade);
        if let Some(id) = provider_id {
            if let Some((_, router)) = view.groups.get(id) {
                let Some(candidates) = self.capture_routes(id) else { return Ok(ModelCatalogSnapshot::default()); };
                if !self.catalog_view_current(&view) { return Ok(ModelCatalogSnapshot::default()); }
                let mut members = router.catalog_members(id);
                members.sort();
                members.dedup();
                for member in members {
                    if !view.physical.contains_key(&member) { continue; }
                    if !self.catalog_view_current(&view) { return Ok(ModelCatalogSnapshot::default()); }
                    let Some(admission) = self.capture_route(&candidates, &member) else { return Ok(ModelCatalogSnapshot::default()); };
                    if let Some(producer) = &producer {
                        let result = producer.refresh_current(scope, &member, &admission).await;
                        if matches!(&result, Err(CoreError::Cancelled)) { return Err(CoreError::Cancelled); }
                        if !self.catalog_view_current(&view) { return Ok(ModelCatalogSnapshot::default()); }
                        result?;
                    }
                }
                let mut result = self.project_catalog_view(&view).unwrap_or_default();
                result.providers.retain(|row| row.provider_id == id);
                return Ok(result);
            }
            if !view.physical.contains_key(id) { return Err(error("provider is not enabled")); }
        }
        if let Some(producer) = producer { producer.refresh(scope, provider_id).await?; }
        let mut result = self.project_catalog_view(&view).unwrap_or_default();
        if let Some(id) = provider_id { result.providers.retain(|row| row.provider_id == id); }
        Ok(result)
    }
}
impl ProviderOwner {
    pub fn replace_all(&self, generation: u64, providers: Vec<Arc<dyn LlmProvider>>) -> CoreResult<()> {
        let inner = self.inner.upgrade().ok_or_else(|| error("provider registry no longer exists"))?;
        drain_retired(&inner);
        let mut replacements = HashMap::new();
        for provider in providers { let id = provider.id().to_owned(); if id.is_empty() || replacements.insert(id, provider).is_some() { return Err(error("provider IDs must be nonempty and unique")); } }
        let mut retired = Vec::new();
        let changed = inner.store.admit(|_| {
            let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner);
            if generation == 0 || state.generation != generation { return Err(error("stale provider declaration generation")); }
            for id in replacements.keys() {
                match state.declarations.get(id) { Some(d) if d.owner == self.owner && !d.virtual_id && !d.dynamic => (), _ => return Err(error("provider is not declared by this owner")) }
            }
            let owned: Vec<_> = state.declarations.iter().filter(|(_, d)| d.owner == self.owner && !d.virtual_id && !d.dynamic).map(|(id, _)| id.clone()).collect();
            let changed = owned.iter().any(|id| match (state.providers.get(id), replacements.get(id)) {
                (Some(a), Some(b)) => !Arc::ptr_eq(a, b),
                (None, None) => false,
                _ => true,
            });
            let new_activations: Vec<_> = replacements.iter().filter_map(|(id, provider)| {
                match state.providers.get(id) {
                    Some(current) if Arc::ptr_eq(current, provider) => None,
                    _ => Some(id.clone()),
                }
            }).collect();
            for id in &owned {
                if !replacements.contains_key(id) { state.activations.remove(id); }
            }
            for id in new_activations {
                state.next_activation = state.next_activation.checked_add(1).expect("provider activation epoch exhausted");
                let activation = state.next_activation;
                state.activations.insert(id, activation);
            }
            for id in owned {
                if let Some(previous) = state.providers.remove(&id) { retired.push(previous); }
            }
            state.providers.extend(replacements.drain());
            Ok(changed)
        })??;
        drop(retired);
        if changed { notify(&inner); }
        Ok(())
    }
    pub fn install_router(&self, router: Arc<dyn ProviderRouter>) -> CoreResult<()> { let inner = self.inner.upgrade().ok_or_else(|| error("provider registry no longer exists"))?; let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner); if !state.owners.get(&self.owner).is_some_and(|d| d.virtual_ids) || state.routers.contains_key(&self.owner) { return Err(error("router owner is invalid or already installed")); } state.routers.insert(self.owner.clone(), router); drop(state); notify(&inner); Ok(()) }
    pub fn install_catalog(&self, producer: Weak<dyn ModelCatalogProducer>) -> CoreResult<()> { let inner = self.inner.upgrade().ok_or_else(|| error("provider registry no longer exists"))?; if producer.upgrade().is_none() { return Err(error("model catalog producer is unavailable")); } let mut state = inner.state.write().unwrap_or_else(PoisonError::into_inner); if inner.store.is_startup_frozen() { return Err(CoreError::ConfigStoreStartupClosed { operation: "install_catalog" }); } if state.catalog.is_some() { return Err(error("model catalog producer already installed")); } state.catalog = Some(producer); drop(state); notify(&inner); Ok(()) }
}
impl DynamicProviderOwner {
    pub fn revision(&self) -> u64 {
        self.inner.upgrade().map(|inner| inner.state.read().unwrap_or_else(PoisonError::into_inner).dynamic_revisions.get(&self.owner).copied().unwrap_or(0)).unwrap_or(0)
    }
    pub async fn replace_all(&self, expected_revision: u64, providers: Vec<Arc<dyn LlmProvider>>) -> CoreResult<u64> {
        let inner = self.inner.upgrade().ok_or_else(|| error("provider registry no longer exists"))?;
        drain_retired(&inner);
        let mut replacements = HashMap::new();
        for provider in providers {
            let id = provider.id().to_owned();
            if id.is_empty() || replacements.insert(id, provider).is_some() { return Err(error("provider IDs must be nonempty and unique")); }
        }
        let owner = self.owner.clone();
        let closure_inner = inner.clone();
        let (new_revision, changed, retired) = inner.store.with_reload_guard(move |snapshot| loop {
            let (revision, owners, mut dynamic, declaration_version) = {
                let state = closure_inner.state.read().unwrap_or_else(PoisonError::into_inner);
                let Some(&revision) = state.dynamic_revisions.get(&owner) else { return Err(error("provider dynamic owner is invalid")); };
                if revision != expected_revision { return Err(error("stale provider dynamic revision")); }
                let owners: Vec<(String, ProviderDeclaration)> = state.owners.iter().map(|(id, declaration)| (id.clone(), declaration.clone())).collect();
                let mut dynamic: HashMap<String, Vec<String>> = HashMap::new();
                for (id, declaration) in &state.declarations {
                    if declaration.dynamic { dynamic.entry(declaration.owner.clone()).or_default().push(id.clone()); }
                }
                (revision, owners, dynamic, state.declaration_version)
            };
            dynamic.insert(owner.clone(), replacements.keys().cloned().collect());
            evaluate_with_dynamic(snapshot, &owners, &dynamic)?;
            let mut state = closure_inner.state.write().unwrap_or_else(PoisonError::into_inner);
            if state.declaration_version != declaration_version || state.dynamic_revisions.get(&owner) != Some(&revision) {
                drop(state);
                continue;
            }
            for id in replacements.keys() {
                if let Some(existing) = state.declarations.get(id) {
                    if !existing.dynamic || existing.owner != owner { return Err(error("provider declaration conflicts with a dynamic owner")); }
                }
            }
            let new_revision = revision.checked_add(1).ok_or_else(|| error("provider dynamic revision exhausted"))?;
            let old_ids: Vec<String> = state.declarations.iter()
                .filter(|(_, declaration)| declaration.dynamic && declaration.owner == owner)
                .map(|(id, _)| id.clone())
                .collect();
            let old_declarations: HashMap<String, Declared> = old_ids.iter()
                .filter_map(|id| state.declarations.get(id).cloned().map(|declaration| (id.clone(), declaration)))
                .collect();
            let mut changed = false;
            let mut retired = Vec::new();
            for id in &old_ids {
                if replacements.contains_key(id) { continue; }
                changed = true;
                state.declarations.remove(id);
                state.activations.remove(id);
                if let Some(previous) = state.providers.remove(id) { retired.push(previous); }
            }
            for (id, provider) in &replacements {
                let old_declaration = old_declarations.get(id);
                let unchanged = old_declaration.is_some_and(|declaration| declaration.dynamic && declaration.owner == owner && !declaration.virtual_id)
                    && state.providers.get(id).is_some_and(|current| Arc::ptr_eq(current, provider));
                if unchanged { continue; }
                changed = true;
                let epoch = match old_declaration {
                    Some(declaration) if declaration.dynamic && declaration.owner == owner && !declaration.virtual_id => declaration.epoch,
                    _ => { state.next_epoch = state.next_epoch.checked_add(1).expect("provider ownership epoch exhausted"); state.next_epoch }
                };
                state.next_revision = state.next_revision.checked_add(1).expect("provider declaration revision exhausted");
                let revision = state.next_revision;
                state.next_activation = state.next_activation.checked_add(1).expect("provider activation epoch exhausted");
                let activation = state.next_activation;
                if let Some(previous) = state.providers.insert(id.clone(), provider.clone()) { retired.push(previous); }
                state.activations.insert(id.clone(), activation);
                state.declarations.insert(id.clone(), Declared {
                    owner: owner.clone(), identity: activation.to_string(), virtual_id: false,
                    epoch, revision, dynamic: true,
                });
            }
            if changed {
                state.declaration_version = state.declaration_version.checked_add(1).expect("provider declaration version exhausted");
            }
            state.dynamic_revisions.insert(owner.clone(), new_revision);
            drop(state);
            return Ok((new_revision, changed, retired));
        }).await?;
        if changed { notify(&inner); }
        drop(retired);
        Ok(new_revision)
    }
}
