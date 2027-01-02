//! Hierarchical `Scope` tree: typed services, local/inherited state, and cancellation.
//!
//! Spec: CORE-API-03, CORE-INV-03, CORE-INV-04, CTR-INV-01, CTR-INV-03
use crate::config::{ConfigDocument, ConfigSnapshot, ConfigSourceAuthority, ConfigStore};
use crate::error::{CoreError, CoreResult};
use crate::events::EventBus;
use crate::hooks::HookRegistry;
use crate::keys::StateKey;
use crate::util::lock_or_recover;
use std::any::{type_name, Any, TypeId};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);
/// Stable identifier of one node in a `Scope` tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct ScopeId(u64);
impl ScopeId {
    pub fn raw(self) -> u64 { self.0 }
}
fn next_scope_id() -> ScopeId { ScopeId(NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed)) }
fn state_type_mismatch<T>(name: &'static str) -> CoreError {
    CoreError::StateTypeMismatch { key: name.to_string(), expected: type_name::<T>() }
}
/// One immutable tree node; children keep their ancestors alive for inherited lookups.
struct ScopeNode {
    id: ScopeId,
    parent: Option<Arc<ScopeNode>>,
    lineage: Arc<[ScopeId]>,
    services: Mutex<HashMap<TypeId, Box<dyn Any + Send + Sync>>>,
    state: Mutex<HashMap<&'static str, Box<dyn Any + Send + Sync>>>,
    event_bus: EventBus,
    hooks: HookRegistry,
    config_store: ConfigStore,
    pinned_config: Option<Arc<ConfigSnapshot>>,
    token: CancellationToken,
    shutdown: CancellationToken,
}
/// Cheap-to-clone execution handle into a hierarchical microkernel scope (`CORE-API-03`).
#[derive(Clone)]
pub struct Scope { node: Arc<ScopeNode> }
impl Scope {
    /// Standalone root scope with fresh primitives, usable without an `Engine` (`CTR-INV-07`).
    /// Its `ConfigStore` starts startup-open; standalone users must call
    /// `config_store().freeze_startup()` after startup setup. Use
    /// `new_root_with_config_source` to obtain the paired authority for configuration writes.
    pub fn new_root(initial_config: ConfigDocument) -> Self {
        Self::root_with_store(ConfigStore::new(initial_config))
    }
    /// Standalone root plus the private source authority bound to its fresh store (`CORE-API-03`, `CORE-API-07`).
    /// The root also owns the graceful drain and forced teardown tokens.
    pub fn new_root_with_config_source(initial_config: ConfigDocument) -> (Self, ConfigSourceAuthority) {
        let (store, authority) = ConfigStore::new_with_source_authority(initial_config);
        (Self::root_with_store(store), authority)
    }
    fn root_with_store(config_store: ConfigStore) -> Self {
        let id = next_scope_id();
        Self { node: Arc::new(ScopeNode {
            id, parent: None, lineage: Arc::from([id]),
            services: Mutex::new(HashMap::new()), state: Mutex::new(HashMap::new()),
            event_bus: EventBus::new(), hooks: HookRegistry::new(), config_store,
            pinned_config: None, token: CancellationToken::new(), shutdown: CancellationToken::new(),
        }) }
    }
    fn fork_with(&self, token: &CancellationToken, pinned_config: Option<Arc<ConfigSnapshot>>) -> Self {
        let parent = Arc::clone(&self.node);
        let id = next_scope_id();
        let mut lineage = Vec::with_capacity(parent.lineage.len() + 1);
        lineage.extend_from_slice(&parent.lineage);
        lineage.push(id);
        let node = ScopeNode {
            id, parent: Some(Arc::clone(&self.node)), lineage: Arc::from(lineage),
            services: Mutex::new(HashMap::new()), state: Mutex::new(HashMap::new()),
            event_bus: parent.event_bus.clone(), hooks: parent.hooks.clone(),
            config_store: parent.config_store.clone(), pinned_config,
            token: token.child_token(), shutdown: parent.shutdown.clone(),
        };
        Self { node: Arc::new(node) }
    }
    /// Forks a child with an independent local state map and a derived child token.
    pub fn fork(&self) -> Scope { self.fork_with(&self.node.token, None) }
    /// Forks a child pinning the exact supplied `ConfigSnapshot` without writing its `ConfigStore`.
    /// Descendants inherit the pin via nearest-ancestor `config()` lookup (`CORE-API-03`).
    pub fn fork_with_pinned_config(&self, snapshot: Arc<ConfigSnapshot>) -> Scope {
        self.fork_with(&self.node.token, Some(snapshot))
    }
    /// Forks a child that pins the current configuration snapshot (`CTR-INV-04`).
    pub fn fork_pinned(&self) -> Scope { self.fork_with(&self.node.token, Some(self.config())) }
    /// Forks a supervised child that keeps the caller as lookup/identity parent and pins the
    /// caller's effective configuration snapshot, but derives work cancellation from the supplied
    /// live ancestor in the same scope tree (`CORE-API-03`).
    pub fn fork_supervised(&self, lifetime: &Scope) -> CoreResult<Scope> {
        if !self.ancestors().any(|node| std::ptr::eq(node, &*lifetime.node)) {
            return Err(CoreError::Config(
                "supervised fork lifetime scope must be an ancestor in the same scope tree".to_string(),
            ));
        }
        Ok(self.fork_with(&lifetime.node.token, Some(self.config())))
    }
    pub fn id(&self) -> ScopeId { self.node.id }
    pub fn parent_id(&self) -> Option<ScopeId> { self.node.parent.as_ref().map(|parent| parent.id) }
    /// Root-to-self identifier chain, used by `ScopeFilter::Subtree` routing.
    pub fn lineage(&self) -> Arc<[ScopeId]> { Arc::clone(&self.node.lineage) }
    pub fn event_bus(&self) -> &EventBus { &self.node.event_bus }
    pub fn hooks(&self) -> &HookRegistry { &self.node.hooks }
    pub fn config_store(&self) -> &ConfigStore { &self.node.config_store }
    /// Pinned snapshot if this scope or an ancestor pinned one, else the latest active snapshot.
    pub fn config(&self) -> Arc<ConfigSnapshot> {
        self.ancestors().find_map(|node| node.pinned_config.as_ref().map(Arc::clone))
            .unwrap_or_else(|| self.node.config_store.current())
    }
    /// Hierarchical cancellation token (`CTR-INV-01`).
    pub fn cancellation(&self) -> &CancellationToken { &self.node.token }
    /// Cancels only this scope and its descendants (`CORE-INV-04`).
    pub fn cancel(&self) { self.node.token.cancel(); }
    /// Root-owned graceful shutdown-intent token (`CTR-INV-01`); shared unchanged by descendants.
    pub fn shutdown_signal(&self) -> &CancellationToken { &self.node.shutdown }
    /// Requests graceful shutdown of the entire root scope: cancels only the shutdown-intent
    /// token and never aborts in-flight work (`CORE-API-03`).
    pub fn request_shutdown(&self) { self.root_node().shutdown.cancel(); }
    /// Forces non-graceful termination: cancels the root work token immediately and skips
    /// graceful drain (`CORE-API-03`).
    pub fn request_forced_shutdown(&self) { self.root_node().token.cancel(); }
    fn ancestors(&self) -> impl Iterator<Item = &ScopeNode> {
        std::iter::successors(Some(&*self.node), |node| node.parent.as_deref())
    }
    fn root_node(&self) -> &ScopeNode {
        self.ancestors().last().expect("scope tree always has a root")
    }
    /// Registers a typed read-only capability; `T` may be `?Sized`, so `dyn Trait` works too.
    ///
    /// Slots are keyed by `TypeId::of::<Arc<T>>()`; children shadow ancestors (`CTR-API-01`).
    pub fn register_service<T: ?Sized + Send + Sync + 'static>(&self, service: Arc<T>) -> CoreResult<()> {
        let mut services = lock_or_recover(&self.node.services);
        let key = TypeId::of::<Arc<T>>();
        if services.contains_key(&key) {
            return Err(CoreError::DuplicateService(type_name::<T>()));
        }
        services.insert(key, Box::new(service));
        Ok(())
    }
    fn find_service<T: ?Sized + Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let key = TypeId::of::<Arc<T>>();
        self.ancestors().find_map(|node| {
            let services = lock_or_recover(&node.services);
            services.get(&key).and_then(|service| service.downcast_ref::<Arc<T>>()).cloned()
        })
    }
    /// Returns an inherited service or lazily initializes and registers it on this scope.
    pub fn get_or_init_service<T, F>(&self, init: F) -> Arc<T>
    where
        T: ?Sized + Send + Sync + 'static,
        F: FnOnce() -> Arc<T>,
    {
        if let Some(service) = self.find_service::<T>() { return service; }
        let created = init();
        let mut services = lock_or_recover(&self.node.services);
        match services.entry(TypeId::of::<Arc<T>>()) {
            Entry::Occupied(occupied) => {
                occupied.get().downcast_ref::<Arc<T>>().map_or(created, Arc::clone)
            }
            Entry::Vacant(vacant) => {
                vacant.insert(Box::new(Arc::clone(&created)));
                created
            }
        }
    }
    pub fn service<T: ?Sized + Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.find_service::<T>()
    }
    pub fn require_service<T: ?Sized + Send + Sync + 'static>(&self) -> CoreResult<Arc<T>> {
        self.find_service::<T>().ok_or_else(|| CoreError::ServiceMissing(type_name::<T>()))
    }
    pub fn set_local<T: Send + Sync + 'static>(&self, key: &StateKey<T>, value: T) {
        lock_or_recover(&self.node.state).insert(key.name(), Box::new(value));
    }
    pub fn get_local<T: Clone + Send + Sync + 'static>(
        &self, key: &StateKey<T>,
    ) -> CoreResult<Option<T>> {
        read_state::<T>(&self.node, key.name())
    }
    pub fn get_inherited<T: Clone + Send + Sync + 'static>(
        &self, key: &StateKey<T>,
    ) -> CoreResult<Option<T>> {
        for node in self.ancestors() {
            if let Some(value) = read_state::<T>(node, key.name())? { return Ok(Some(value)); }
        }
        Ok(None)
    }
    /// Ordered root-to-self local values for `key` along this scope's lineage, omitting
    /// scopes without a local value; any type mismatch in the chain is an error (`CORE-API-03`).
    pub fn get_ordered_local_values<T: Clone + Send + Sync + 'static>(
        &self, key: &StateKey<T>,
    ) -> CoreResult<Vec<T>> {
        let mut values = Vec::new();
        for node in self.ancestors() {
            if let Some(value) = read_state::<T>(node, key.name())? {
                values.push(value);
            }
        }
        values.reverse();
        Ok(values)
    }
    /// Atomically updates a local state slot in place, avoiding read-clone-write races.
    pub fn update_local<T, F, R>(&self, key: &StateKey<T>, update: F) -> CoreResult<Option<R>>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&mut T) -> R,
    {
        let mut state = lock_or_recover(&self.node.state);
        let Some(value) = state.get_mut(key.name()) else { return Ok(None); };
        value.downcast_mut::<T>().map(|value| Some(update(value)))
            .ok_or_else(|| state_type_mismatch::<T>(key.name()))
    }
    pub fn remove_local<T: Send + Sync + 'static>(
        &self, key: &StateKey<T>,
    ) -> CoreResult<Option<T>> {
        let mut state = lock_or_recover(&self.node.state);
        match state.entry(key.name()) {
            Entry::Vacant(_) => Ok(None),
            Entry::Occupied(entry) if entry.get().downcast_ref::<T>().is_none() => {
                Err(state_type_mismatch::<T>(key.name()))
            }
            Entry::Occupied(entry) => {
                Ok(entry.remove().downcast::<T>().ok().map(|value| *value))
            }
        }
    }
}
fn read_state<T: Clone + Send + Sync + 'static>(
    node: &ScopeNode, name: &'static str,
) -> CoreResult<Option<T>> {
    let state = lock_or_recover(&node.state);
    let Some(value) = state.get(name) else { return Ok(None); };
    value.downcast_ref::<T>().cloned().map(Some)
        .ok_or_else(|| state_type_mismatch::<T>(name))
}
