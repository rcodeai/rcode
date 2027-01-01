//! Runtime-only provider model catalog production and lifecycle (`LLM-API-05`).

use crate::CONFIG_NAMESPACE;
use crate::config::ProviderEntryConfig;
use crate::provider_kind_descriptor;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    operation_message_kinds, topics, ActivityStatus, LlmProvider, ModelCatalogProducer,
    ModelCatalogSnapshot, ModelCatalogStatus, ModelCatalogUpdatedEvent, ModelDiscoveryCapability,
    OperationMessage, OperationSource, ProviderAdmission, ProviderModelCatalog, ProviderModelInfo,
    ProviderRegistry,
};
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use secrecy::ExposeSecret;
#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
pub(crate) type BuiltinDiscoveryHandle = Arc<dyn crate::transport::BuiltinModelDiscovery>;
#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
pub(crate) type BuiltinDiscoveryHandle = ();

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
type DiscoveryCredential = crate::transport::DiscoveryCredential;
#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
type DiscoveryCredential = ();
const CACHE_TTL: Duration = Duration::from_secs(30 * 60);
// Spec: LLM-API-05 — fixed coalescing intervals, never configurable.
const AUTOMATIC_QUIET: Duration = Duration::from_millis(500);
const AUTOMATIC_MAX_INTAKE: Duration = Duration::from_secs(5);

thread_local! {
    static NOTIFYING_CATALOG: Cell<usize> = const { Cell::new(0) };
}

struct SelfNotifyGuard;

impl SelfNotifyGuard {
    fn enter() -> Self {
        NOTIFYING_CATALOG.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}

impl Drop for SelfNotifyGuard {
    fn drop(&mut self) {
        NOTIFYING_CATALOG.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

fn is_self_notifying() -> bool {
    NOTIFYING_CATALOG.with(|depth| depth.get() > 0)
}

fn notify_registry_catalog_changed(registry: &ProviderRegistry) {
    let _guard = SelfNotifyGuard::enter();
    registry.notify_model_catalog_changed();
}

/// Keeps the catalog producer's registry watcher subscribed until dropped.
pub(crate) struct RegistryWatchGuard {
    _wake: Arc<dyn Fn() + Send + Sync>,
}


pub(crate) struct CatalogProducer {
    root: Scope,
    registry: Arc<ProviderRegistry>,
    inner: Arc<CatalogInner>,
}

pub(crate) struct CatalogProviderBinding {
    pub(crate) provider: Arc<dyn LlmProvider>,
    pub(crate) discovery: Option<BuiltinDiscoveryHandle>,
    manual_models: Vec<ProviderModelInfo>,
    auto_discover: bool,
}

impl CatalogProviderBinding {
    pub(crate) fn new(
        provider: Arc<dyn LlmProvider>,
        discovery: Option<BuiltinDiscoveryHandle>,
        entry: &ProviderEntryConfig,
    ) -> Self {
        Self {
            provider,
            discovery,
            manual_models: entry.catalog_models(),
            auto_discover: automatic_discovery_eligible(entry),
        }
    }
}
struct CatalogInner {
    state: Mutex<CatalogState>,
    tracker: Mutex<WorkTracker>,
    current_window: Mutex<Option<Arc<AutomaticBatch>>>,
    windows: Mutex<Vec<std::sync::Weak<AutomaticBatch>>>,
    idle: Notify,
    schedule_changed: Notify,
}

struct CatalogState {
    providers: BTreeMap<String, ProviderState>,
    flights: HashMap<FlightKey, Arc<Flight>>,
    next_identity_generation: u128,
    next_catalog_generation: HashMap<String, u64>,
}

struct ProviderState {
    provider: Arc<dyn LlmProvider>,
    configured: bool,
    discovery: Option<BuiltinDiscoveryHandle>,
    identity_generation: u128,
    credential_identity: Option<CredentialIdentity>,
    manual_models: Vec<ProviderModelInfo>,
    remote_models: Option<Vec<ProviderModelInfo>>,
    auto_discover: bool,
    status: ModelCatalogStatus,
    generation: Option<u64>,
    refreshed_at_ms: Option<u64>,
    refreshed_at: Option<Instant>,
    last_attempt_at: Option<Instant>,
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
#[derive(PartialEq, Eq)]
struct CredentialIdentity([u8; 32]);
#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
type CredentialIdentity = ();

#[derive(Clone, Hash, PartialEq, Eq)]
struct FlightKey {
    provider_id: String,
    identity_generation: u128,
}

struct Flight {
    completed: watch::Sender<Option<FlightCompletion>>,
    batch: Mutex<Option<Arc<AutomaticBatch>>>,
}

struct AutomaticBatch {
    progress: Mutex<AutomaticBatchProgress>,
    wake: Notify,
}

struct AutomaticBatchProgress {
    intake_open: bool,
    deadline: Instant,
    quiet_since: Option<Instant>,
    pending: usize,
    succeeded: u64,
    failed: u64,
    unsupported: u64,
    models: u64,
}

#[derive(Clone, Copy)]
struct AutomaticBatchSummary {
    succeeded: u64,
    failed: u64,
    models: u64,
}

impl AutomaticBatch {
    fn new(now: Instant) -> Self {
        Self {
            progress: Mutex::new(AutomaticBatchProgress {
                intake_open: true,
                deadline: now + AUTOMATIC_MAX_INTAKE,
                quiet_since: None,
                pending: 0,
                succeeded: 0,
                failed: 0,
                unsupported: 0,
                models: 0,
            }),
            wake: Notify::new(),
        }
    }

    fn add_member(&self) -> bool {
        let mut progress = CatalogProducer::lock(&self.progress);
        if !progress.intake_open {
            return false;
        }
        let now = Instant::now();
        let quiet_expired = progress
            .quiet_since
            .is_some_and(|since| now >= since + AUTOMATIC_QUIET);
        if quiet_expired || now >= progress.deadline {
            progress.intake_open = false;
            drop(progress);
            self.wake.notify_one();
            return false;
        }
        progress.pending = progress.pending.saturating_add(1);
        progress.quiet_since = None;
        drop(progress);
        self.wake.notify_one();
        true
    }

    fn is_intake_open(&self) -> bool {
        CatalogProducer::lock(&self.progress).intake_open
    }

    fn seal_intake(&self) {
        let mut progress = CatalogProducer::lock(&self.progress);
        progress.intake_open = false;
        drop(progress);
        self.wake.notify_one();
    }

    fn record(&self, outcome: RefreshOutcome) {
        let mut progress = CatalogProducer::lock(&self.progress);
        if progress.pending == 0 {
            return;
        }
        progress.pending -= 1;
        match outcome {
            RefreshOutcome::Updated { count, .. } => {
                progress.succeeded = progress.succeeded.saturating_add(1);
                progress.models = progress.models.saturating_add(count);
            }
            RefreshOutcome::Failed => {
                progress.failed = progress.failed.saturating_add(1);
            }
            RefreshOutcome::Unsupported => {
                progress.unsupported = progress.unsupported.saturating_add(1);
            }
            RefreshOutcome::Cancelled | RefreshOutcome::Superseded | RefreshOutcome::Skipped => {}
        }
        if progress.pending == 0 && progress.intake_open && progress.quiet_since.is_none() {
            progress.quiet_since = Some(Instant::now());
        }
        drop(progress);
        self.wake.notify_one();
    }

    fn summary_of(progress: &AutomaticBatchProgress) -> Option<AutomaticBatchSummary> {
        if progress.succeeded == 0 && progress.failed == 0 && progress.unsupported == 0 {
            None
        } else {
            Some(AutomaticBatchSummary {
                succeeded: progress.succeeded,
                failed: progress.failed,
                models: progress.models,
            })
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RefreshOutcome {
    Updated { generation: u64, count: u64 },
    Unsupported,
    Failed,
    Cancelled,
    Superseded,
    Skipped,
}
#[derive(Clone)]
struct FlightProjection {
    identity_generation: u128,
    catalog: ProviderModelCatalog,
}

#[derive(Clone)]
struct FlightCompletion {
    outcome: RefreshOutcome,
    projection: Option<FlightProjection>,
}

impl FlightCompletion {
    fn new(outcome: RefreshOutcome) -> Self {
        Self {
            outcome,
            projection: None,
        }
    }
}

struct PreparedFlight {
    key: FlightKey,
    flight: Arc<Flight>,
    leader: bool,
    previous_status: ModelCatalogStatus,
    discovery: Option<BuiltinDiscoveryHandle>,
    credential: Option<DiscoveryCredential>,
    credential_error: bool,
}

enum StartFlight {
    Current(PreparedFlight),
    Superseded,
    Skipped,
}

struct WorkTracker {
    auto_open: bool,
    explicit_open: bool,
    active: usize,
}

struct WorkPermit {
    inner: Arc<CatalogInner>,
}

struct FlightGuard {
    inner: Arc<CatalogInner>,
    registry: Arc<ProviderRegistry>,
    provider: Arc<dyn LlmProvider>,
    key: FlightKey,
    flight: Arc<Flight>,
    previous_status: ModelCatalogStatus,
    complete: bool,
}

impl CatalogProducer {
    pub(crate) fn new(root: Scope, registry: Arc<ProviderRegistry>) -> Self {
        Self {
            root,
            registry,
            inner: Arc::new(CatalogInner {
                state: Mutex::new(CatalogState {
                    providers: BTreeMap::new(),
                    flights: HashMap::new(),
                    next_identity_generation: 0,
                    next_catalog_generation: HashMap::new(),
                }),
                tracker: Mutex::new(WorkTracker {
                    auto_open: true,
                    explicit_open: true,
                    active: 0,
                }),
                current_window: Mutex::new(None),
                windows: Mutex::new(Vec::new()),
                idle: Notify::new(),
                schedule_changed: Notify::new(),
            }),
        }
    }
    pub(crate) fn discovery_for(
        &self,
        id: &str,
        provider: &Arc<dyn LlmProvider>,
    ) -> Option<BuiltinDiscoveryHandle> {
        let state = Self::lock(&self.inner.state);
        state.providers.get(id)
            .filter(|current| Arc::ptr_eq(&current.provider, provider))
            .and_then(|current| current.discovery.clone())
    }


    pub(crate) fn watch_registry(&self) -> RegistryWatchGuard {
        let inner = Arc::clone(&self.inner);
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if !is_self_notifying() {
                inner.schedule_changed.notify_one();
            }
        });
        self.registry.watch_model_catalog(&wake);
        RegistryWatchGuard { _wake: wake }
    }

    fn notify_catalog_changed(&self) {
        notify_registry_catalog_changed(&self.registry);
    }

    fn sync_registry_providers(&self) -> bool {
        let enabled = self.registry.enabled_providers();
        let enabled_map: HashMap<&str, &Arc<dyn LlmProvider>> = enabled
            .iter()
            .map(|(id, provider)| (id.as_str(), provider))
            .collect();
        let mut changed = false;

        for (provider_id, provider) in &enabled {
            let inserted = self.registry.with_current_provider(provider_id, provider, || {
                let mut state = Self::lock(&self.inner.state);
                if state
                    .providers
                    .get(provider_id)
                    .is_some_and(|current| Arc::ptr_eq(&current.provider, provider))
                {
                    return false;
                }
                let identity_generation = Self::next_identity_generation(&mut state);
                state.providers.insert(
                    provider_id.clone(),
                    external_provider_state(Arc::clone(provider), identity_generation),
                );
                true
            });
            changed |= inserted.unwrap_or(false);
        }

        let stale: Vec<(String, Arc<dyn LlmProvider>)> = {
            let state = Self::lock(&self.inner.state);
            state
                .providers
                .iter()
                .filter(|(id, current)| {
                    !enabled_map
                        .get(id.as_str())
                        .is_some_and(|active| Arc::ptr_eq(&current.provider, active))
                })
                .map(|(id, current)| (id.clone(), Arc::clone(&current.provider)))
                .collect()
        };
        for (provider_id, provider) in stale {
            if self
                .registry
                .with_current_provider(&provider_id, &provider, || ())
                .is_some()
            {
                continue;
            }
            let mut state = Self::lock(&self.inner.state);
            if state
                .providers
                .get(&provider_id)
                .is_some_and(|current| Arc::ptr_eq(&current.provider, &provider))
            {
                state.providers.remove(&provider_id);
                changed = true;
            }
        }
        changed
    }

    /// Binds policy and manual rows only to the exact instances installed in the registry.
    pub(crate) fn bind(&self, bindings: Vec<CatalogProviderBinding>) {
        let mut changed = false;

        for binding in bindings {
            let provider_id = binding.provider.id().to_string();
            let provider = Arc::clone(&binding.provider);
            let state_provider = Arc::clone(&provider);
            let state_id = provider_id.clone();
            let status = initial_status(&binding.manual_models, binding.auto_discover);
            let discovery = binding.discovery;
            let manual_models = binding.manual_models;
            let auto_discover = binding.auto_discover;
            let bound = self.registry.with_current_provider(
                &provider_id,
                &provider,
                move || {
                    let mut state = Self::lock(&self.inner.state);
                    if state.providers.get(&state_id).is_some_and(|current| {
                        current.configured
                            && Arc::ptr_eq(&current.provider, &state_provider)
                            && current.manual_models == manual_models
                            && current.auto_discover == auto_discover
                    }) {
                        return false;
                    }
                    let identity_generation = Self::next_identity_generation(&mut state);
                    state.providers.insert(
                        state_id,
                        ProviderState {
                            provider: state_provider,
                            configured: true,
                            discovery,
                            identity_generation,
                            credential_identity: None,
                            manual_models,
                            remote_models: None,
                            auto_discover,
                            status,
                            generation: None,
                            refreshed_at_ms: None,
                            refreshed_at: None,
                            last_attempt_at: None,
                        },
                    );
                    true
                },
            );
            changed |= bound.unwrap_or(false);
        }
        if changed {
            self.notify_catalog_changed();
        }
        self.inner.schedule_changed.notify_one();
    }

    /// Starts due automatic work without waiting for provider I/O.
    pub(crate) fn schedule_automatic(self: &Arc<Self>, root: &Scope) {
        if !Self::lock(&self.inner.tracker).auto_open {
            return;
        }
        if self.sync_registry_providers() {
            self.notify_catalog_changed();
        }
        let candidates = {
            let state = Self::lock(&self.inner.state);
            let now = Instant::now();
            state
                .providers
                .iter()
                .filter(|(_, provider)| {
                    provider.auto_discover
                        && provider.status != ModelCatalogStatus::Unsupported
                        && provider.status != ModelCatalogStatus::Loading
                        && provider
                            .last_attempt_at
                            .or(provider.refreshed_at)
                            .is_none_or(|last| now.duration_since(last) >= CACHE_TTL)
                })
                .map(|(id, provider)| (id.clone(), Arc::clone(&provider.provider)))
                .collect::<Vec<_>>()
        };

        for (provider_id, provider) in candidates {
            let Some(permit) = self.admit_work(true) else {
                break;
            };
            let started = self.start_flight(
                &provider_id,
                Arc::clone(&provider),
                true,
                None,
            );
            let StartFlight::Current(prepared) = started else {
                drop(permit);
                continue;
            };
            let producer = Arc::clone(self);
            let scope = root.fork();
            tokio::spawn(async move {
                let _permit = permit;
                producer.run_flight(&scope, &provider_id, provider, prepared).await;
            });
        }
    }

    pub(crate) fn stop_automatic(&self) {
        {
            Self::lock(&self.inner.tracker).auto_open = false;
        }
        self.seal_open_automatic_windows();
        self.inner.schedule_changed.notify_one();
    }

    pub(crate) async fn seal_and_drain(&self) {
        {
            let mut tracker = Self::lock(&self.inner.tracker);
            tracker.auto_open = false;
            tracker.explicit_open = false;
        }
        self.seal_open_automatic_windows();
        self.inner.schedule_changed.notify_one();
        self.wait_until_idle().await;
    }

    fn open_automatic_window(&self) -> Option<Arc<AutomaticBatch>> {
        if !Self::lock(&self.inner.tracker).auto_open {
            return None;
        }
        let permit = Self::track_continuation_work(&self.inner)?;
        let batch = Arc::new(AutomaticBatch::new(Instant::now()));
        {
            let mut windows = Self::lock(&self.inner.windows);
            windows.retain(|weak| weak.strong_count() > 0);
            windows.push(Arc::downgrade(&batch));
        }
        if !Self::lock(&self.inner.tracker).auto_open {
            batch.seal_intake();
        }
        let task_batch = Arc::clone(&batch);
        let root = self.root.clone();
        tokio::spawn(async move {
            let _permit = permit;
            Self::run_automatic_window(&root, task_batch).await;
        });
        Some(batch)
    }

    fn seal_open_automatic_windows(&self) {
        Self::lock(&self.inner.current_window).take();
        let live: Vec<Arc<AutomaticBatch>> = {
            let mut windows = Self::lock(&self.inner.windows);
            let live: Vec<Arc<AutomaticBatch>> =
                windows.iter().filter_map(std::sync::Weak::upgrade).collect();
            windows.retain(|weak| weak.strong_count() > 0);
            live
        };
        for batch in live {
            batch.seal_intake();
        }
    }

    fn attach_automatic_flight(&self, flight: &Arc<Flight>) -> bool {
        let mut attached = Self::lock(&flight.batch);
        if attached.is_some() {
            return false;
        }
        loop {
            let batch = {
                let mut current = Self::lock(&self.inner.current_window);
                match current.as_ref().filter(|batch| batch.is_intake_open()) {
                    Some(batch) => Arc::clone(batch),
                    None => {
                        if !Self::lock(&self.inner.tracker).auto_open {
                            return false;
                        }
                        match self.open_automatic_window() {
                            Some(batch) => {
                                *current = Some(Arc::clone(&batch));
                                batch
                            }
                            None => return false,
                        }
                    }
                }
            };
            if batch.add_member() {
                *attached = Some(batch);
                return true;
            }
        }
    }

    async fn run_automatic_window(root: &Scope, batch: Arc<AutomaticBatch>) {
        enum Step {
            Wait(Instant),
            WaitMembers,
            Publish(Option<AutomaticBatchSummary>),
        }
        loop {
            let step = {
                let mut progress = Self::lock(&batch.progress);
                if !progress.intake_open {
                    if progress.pending == 0 {
                        Step::Publish(AutomaticBatch::summary_of(&progress))
                    } else {
                        Step::WaitMembers
                    }
                } else {
                    if progress.pending == 0 && progress.quiet_since.is_none() {
                        progress.quiet_since = Some(Instant::now());
                    }
                    let timer = match progress.quiet_since {
                        Some(since) => (since + AUTOMATIC_QUIET).min(progress.deadline),
                        None => progress.deadline,
                    };
                    Step::Wait(timer)
                }
            };
            match step {
                Step::Publish(summary) => {
                    if let Some(summary) = summary {
                        publish_automatic_batch_notice(root, summary).await;
                    }
                    return;
                }
                Step::WaitMembers => {
                    batch.wake.notified().await;
                }
                Step::Wait(timer) => {
                    tokio::select! {
                        _ = tokio::time::sleep_until(timer) => {
                            let mut progress = Self::lock(&batch.progress);
                            if progress.intake_open {
                                let now = Instant::now();
                                let quiet_due = progress.pending == 0
                                    && progress.quiet_since
                                        .is_some_and(|since| now >= since + AUTOMATIC_QUIET);
                                if quiet_due || now >= progress.deadline {
                                    progress.intake_open = false;
                                }
                            }
                        }
                        _ = batch.wake.notified() => {}
                        _ = root.cancellation().cancelled() => {
                            batch.seal_intake();
                        }
                    }
                }
            }
        }
    }

    pub(crate) async fn wait_until_idle(&self) {
        loop {
            let notified = self.inner.idle.notified();
            if Self::lock(&self.inner.tracker).active == 0 {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn next_automatic_deadline(&self) -> Option<Instant> {
        if !Self::lock(&self.inner.tracker).auto_open {
            return None;
        }
        let now = Instant::now();
        Self::lock(&self.inner.state)
            .providers
            .values()
            .filter(|provider| {
                provider.auto_discover
                    && provider.status != ModelCatalogStatus::Unsupported
                    && provider.status != ModelCatalogStatus::Loading
            })
            .map(|provider| {
                provider
                    .last_attempt_at
                    .or(provider.refreshed_at)
                    .map(|last| last + CACHE_TTL)
                    .unwrap_or(now)
            })
            .min()
    }

    pub(crate) async fn wait_schedule_changed(&self) {
        self.inner.schedule_changed.notified().await;
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn next_identity_generation(state: &mut CatalogState) -> u128 {
        state.next_identity_generation = state.next_identity_generation.saturating_add(1);
        state.next_identity_generation
    }

    fn admit_work(&self, automatic: bool) -> Option<WorkPermit> {
        let mut tracker = Self::lock(&self.inner.tracker);
        let accepting = if automatic {
            tracker.auto_open
        } else {
            tracker.explicit_open
        };
        if !accepting {
            return None;
        }
        tracker.active = tracker.active.checked_add(1)?;
        Some(WorkPermit {
            inner: Arc::clone(&self.inner),
        })
    }

    fn track_continuation_work(inner: &Arc<CatalogInner>) -> Option<WorkPermit> {
        let mut tracker = Self::lock(&inner.tracker);
        tracker.active = tracker.active.checked_add(1)?;
        Some(WorkPermit {
            inner: Arc::clone(inner),
        })
    }

    fn start_flight(
        &self,
        provider_id: &str,
        provider: Arc<dyn LlmProvider>,
        automatic: bool,
        admission: Option<&ProviderAdmission>,
    ) -> StartFlight {
        let mut visible_changed = false;
        let action = || {
            {
                let mut state = Self::lock(&self.inner.state);
                let is_current = state
                    .providers
                    .get(provider_id)
                    .is_some_and(|current| Arc::ptr_eq(&current.provider, &provider));
                if !is_current {
                    visible_changed = true;
                    let identity_generation = Self::next_identity_generation(&mut state);
                    state.providers.insert(
                        provider_id.to_string(),
                        external_provider_state(Arc::clone(&provider), identity_generation),
                    );
                }
            }

            let discovery = Self::lock(&self.inner.state)
                .providers
                .get(provider_id)
                .and_then(|current| current.discovery.clone());
            let (credential, credential_error) =
                match resolve_discovery_credential(discovery.as_ref()) {
                    Ok(credential) => (credential, false),
                    Err(_) => (None, true),
                };
            let identity = if credential_error {
                None
            } else {
                credential_identity(credential.as_ref())
            };
            let mut state = Self::lock(&self.inner.state);
            let identity_changed = state
                .providers
                .get(provider_id)
                .is_some_and(|current| current.credential_identity != identity);
            if identity_changed {
                visible_changed = true;
                let identity_generation = Self::next_identity_generation(&mut state);
                let current = state.providers.get_mut(provider_id).expect("provider state exists");
                current.identity_generation = identity_generation;
                current.credential_identity = identity;
                current.remote_models = None;
                current.status = initial_status(&current.manual_models, current.auto_discover);
                current.generation = None;
                current.refreshed_at_ms = None;
                current.refreshed_at = None;
                current.last_attempt_at = None;
            }
            let Some(current) = state.providers.get_mut(provider_id) else {
                return StartFlight::Superseded;
            };
            if !Arc::ptr_eq(&current.provider, &provider) {
                return StartFlight::Superseded;
            }
            if credential_error {
                if current.status != ModelCatalogStatus::Failed
                    || current.remote_models.is_some()
                    || current.generation.is_some()
                    || current.refreshed_at_ms.is_some()
                {
                    visible_changed = true;
                }
                current.credential_identity = None;
                current.remote_models = None;
                current.status = ModelCatalogStatus::Failed;
                current.generation = None;
                current.refreshed_at_ms = None;
                current.refreshed_at = None;
                current.last_attempt_at = Some(Instant::now());
            }
            let (key, previous_status) = {
                let Some(current) = state.providers.get(provider_id) else {
                    return StartFlight::Superseded;
                };
                if automatic
                    && current.status != ModelCatalogStatus::Loading
                    && (current.status == ModelCatalogStatus::Unsupported
                        || (!credential_error
                            && current
                                .last_attempt_at
                                .or(current.refreshed_at)
                                .is_some_and(|last| last.elapsed() < CACHE_TTL)))
                {
                    return StartFlight::Skipped;
                }
                (
                    FlightKey {
                        provider_id: provider_id.to_string(),
                        identity_generation: current.identity_generation,
                    },
                    current.status,
                )
            };
            if let Some(flight) = state.flights.get(&key) {
                if automatic {
                    self.attach_automatic_flight(flight);
                }
                return StartFlight::Current(PreparedFlight {
                    key,
                    flight: Arc::clone(flight),
                    leader: false,
                    previous_status,
                    discovery,
                    credential,
                    credential_error,
                });
            }

            let Some(current) = state.providers.get_mut(provider_id) else {
                return StartFlight::Superseded;
            };
            if current.status != ModelCatalogStatus::Loading {
                visible_changed = true;
            }
            let (completed, _) = watch::channel(None);
            let flight = Arc::new(Flight {
                completed,
                batch: Mutex::new(None),
            });
            if automatic {
                self.attach_automatic_flight(&flight);
            }
            current.status = ModelCatalogStatus::Loading;
            current.last_attempt_at = Some(Instant::now());
            state.flights.insert(key.clone(), Arc::clone(&flight));
            StartFlight::Current(PreparedFlight {
                key,
                flight,
                leader: true,
                previous_status,
                discovery,
                credential,
                credential_error,
            })
        };
        let started = if let Some(admission) = admission {
            self.registry.with_current_admission(admission, action)
        } else {
            self.registry.with_current_provider(provider_id, &provider, action)
        };
        if visible_changed {
            self.notify_catalog_changed();
        }
        started.unwrap_or(StartFlight::Superseded)
    }

    async fn run_flight(
        &self,
        scope: &Scope,
        provider_id: &str,
        provider: Arc<dyn LlmProvider>,
        prepared: PreparedFlight,
    ) -> FlightCompletion {
        if !prepared.leader {
            return Self::wait_for_flight(scope, Arc::clone(&prepared.flight)).await;
        }
        let mut guard = FlightGuard {
            inner: Arc::clone(&self.inner),
            registry: Arc::clone(&self.registry),
            provider: Arc::clone(&provider),
            key: prepared.key.clone(),
            flight: Arc::clone(&prepared.flight),
            previous_status: prepared.previous_status,
            complete: false,
        };

        let result = if prepared.credential_error {
            Err(CoreError::Config("model discovery credential is unavailable".to_string()))
        } else {
            let discovery = discover_models(
                &provider,
                prepared.discovery.as_ref(),
                scope,
                prepared.credential.as_ref(),
            );
            match scope.cancellation().run_until_cancelled(discovery).await {
                Some(result) => result,
                None => Err(CoreError::Cancelled),
            }
        };

        let completion = match result {
            Ok(Some(models)) => {
                let completion = self.commit_success(&prepared.key, &provider, models);
                if let RefreshOutcome::Updated { generation, count } = completion.outcome {
                    let event = ModelCatalogUpdatedEvent {
                        provider_id: provider_id.to_string(),
                        generation,
                        count,
                    };
                    let _ = self
                        .root
                        .event_bus()
                        .publish(
                            &topics::MODELS_UPDATED,
                            &self.root,
                            CONFIG_NAMESPACE,
                            None,
                            event,
                        )
                        .await;
                }
                completion
            }
            Ok(None) => self.mark_unsupported(&prepared.key, &provider),
            Err(error) if matches!(error, CoreError::Cancelled) => {
                FlightCompletion::new(RefreshOutcome::Cancelled)
            }
            Err(_) => self.mark_failure(&prepared.key, &provider),
        };
        if completion.outcome == RefreshOutcome::Cancelled {
            guard.cancel();
        } else {
            guard.finish(completion.clone());
        }
        self.inner.schedule_changed.notify_one();
        completion
    }

    async fn wait_for_flight(scope: &Scope, flight: Arc<Flight>) -> FlightCompletion {
        let mut receiver = flight.completed.subscribe();
        loop {
            if let Some(completion) = receiver.borrow().clone() {
                return completion;
            }
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => {
                    return FlightCompletion::new(RefreshOutcome::Cancelled);
                }
                changed = receiver.changed() => {
                    if changed.is_err() {
                        return FlightCompletion::new(RefreshOutcome::Superseded);
                    }
                }
            }
        }
    }

    fn with_current_identity<R>(
        &self,
        key: &FlightKey,
        provider: &Arc<dyn LlmProvider>,
        action: impl FnOnce(&mut CatalogState) -> R,
    ) -> Result<R, FlightCompletion> {
        let mut action = Some(action);
        let result = self.registry.with_current_provider(&key.provider_id, provider, || {
            let discovery = {
                let state = Self::lock(&self.inner.state);
                let Some(current) = state.providers.get(&key.provider_id) else {
                    return Err(FlightCompletion::new(RefreshOutcome::Superseded));
                };
                if current.identity_generation != key.identity_generation
                    || !Arc::ptr_eq(&current.provider, provider)
                {
                    return Err(FlightCompletion::new(RefreshOutcome::Superseded));
                }
                current.discovery.clone()
            };
            let (identity, credential_error) =
                match resolve_discovery_credential(discovery.as_ref()) {
                    Ok(credential) => (credential_identity(credential.as_ref()), false),
                    Err(_) => (None, true),
                };
            let mut state = Self::lock(&self.inner.state);
            let Some(current) = state.providers.get(&key.provider_id) else {
                return Err(FlightCompletion::new(RefreshOutcome::Superseded));
            };
            if current.identity_generation != key.identity_generation
                || !Arc::ptr_eq(&current.provider, provider)
            {
                return Err(FlightCompletion::new(RefreshOutcome::Superseded));
            }
            let identity_changed = current.credential_identity != identity;
            if credential_error || identity_changed {
                let identity_generation = Self::next_identity_generation(&mut state);
                let current = state
                    .providers
                    .get_mut(&key.provider_id)
                    .expect("provider state was checked");
                current.identity_generation = identity_generation;
                current.credential_identity = if credential_error { None } else { identity };
                current.remote_models = None;
                current.generation = None;
                current.refreshed_at_ms = None;
                current.refreshed_at = None;
                current.last_attempt_at = if credential_error {
                    Some(Instant::now())
                } else {
                    None
                };
                current.status = if credential_error {
                    ModelCatalogStatus::Failed
                } else {
                    initial_status(&current.manual_models, current.auto_discover)
                };
                let projection = FlightProjection {
                    identity_generation: current.identity_generation,
                    catalog: provider_snapshot(&key.provider_id, current),
                };
                return Err(FlightCompletion {
                    outcome: if credential_error {
                        RefreshOutcome::Failed
                    } else {
                        RefreshOutcome::Superseded
                    },
                    projection: Some(projection),
                });
            }
            Ok(action.take().expect("identity action is called once")(&mut state))
        });
        let invalidated = result
            .as_ref()
            .and_then(|result| result.as_ref().err())
            .is_some_and(|completion| completion.projection.is_some());
        if invalidated {
            self.notify_catalog_changed();
        }
        result.unwrap_or_else(|| Err(FlightCompletion::new(RefreshOutcome::Superseded)))
    }

    fn commit_success(
        &self,
        key: &FlightKey,
        provider: &Arc<dyn LlmProvider>,
        models: Vec<ProviderModelInfo>,
    ) -> FlightCompletion {
        let completion = match self.with_current_identity(key, provider, |state| {
            let next = state
                .next_catalog_generation
                .entry(key.provider_id.clone())
                .or_insert(0);
            *next = next.saturating_add(1);
            let generation = *next;
            let current = state.providers.get_mut(&key.provider_id)?;
            current.remote_models = Some(models);
            current.status = ModelCatalogStatus::Available;
            current.generation = Some(generation);
            current.refreshed_at_ms = Some(crate::now_ms());
            current.refreshed_at = Some(Instant::now());
            current.last_attempt_at = None;
            let catalog = provider_snapshot(&key.provider_id, current);
            let count = u64::try_from(catalog.models.len()).unwrap_or(u64::MAX);
            Some((
                generation,
                count,
                FlightProjection {
                    identity_generation: current.identity_generation,
                    catalog,
                },
            ))
        }) {
            Ok(Some((generation, count, projection))) => FlightCompletion {
                outcome: RefreshOutcome::Updated { generation, count },
                projection: Some(projection),
            },
            Ok(None) => FlightCompletion::new(RefreshOutcome::Superseded),
            Err(completion) => completion,
        };
        if matches!(completion.outcome, RefreshOutcome::Updated { .. }) {
            self.notify_catalog_changed();
        }
        completion
    }

    fn mark_unsupported(
        &self,
        key: &FlightKey,
        provider: &Arc<dyn LlmProvider>,
    ) -> FlightCompletion {
        match self.with_current_identity(key, provider, |state| {
            let current = state.providers.get_mut(&key.provider_id)?;
            current.remote_models = None;
            current.status = ModelCatalogStatus::Unsupported;
            current.generation = None;
            current.refreshed_at_ms = None;
            current.refreshed_at = None;
            Some(FlightProjection {
                identity_generation: current.identity_generation,
                catalog: provider_snapshot(&key.provider_id, current),
            })
        }) {
            Ok(Some(projection)) => {
                self.notify_catalog_changed();
                FlightCompletion {
                    outcome: RefreshOutcome::Unsupported,
                    projection: Some(projection),
                }
            },
            Ok(None) => FlightCompletion::new(RefreshOutcome::Superseded),
            Err(completion) => completion,
        }
    }

    fn mark_failure(
        &self,
        key: &FlightKey,
        provider: &Arc<dyn LlmProvider>,
    ) -> FlightCompletion {
        match self.with_current_identity(key, provider, |state| {
            let current = state.providers.get_mut(&key.provider_id)?;
            current.status = if current.remote_models.is_some() {
                ModelCatalogStatus::Stale
            } else {
                ModelCatalogStatus::Failed
            };
            current.last_attempt_at = Some(Instant::now());
            Some(FlightProjection {
                identity_generation: current.identity_generation,
                catalog: provider_snapshot(&key.provider_id, current),
            })
        }) {
            Ok(Some(projection)) => {
                self.notify_catalog_changed();
                FlightCompletion {
                    outcome: RefreshOutcome::Failed,
                    projection: Some(projection),
                }
            },
            Ok(None) => FlightCompletion::new(RefreshOutcome::Superseded),
            Err(completion) => completion,
        }
    }

    fn snapshot_for_enabled(
        &self,
        mut enabled: Vec<(String, Arc<dyn LlmProvider>)>,
    ) -> ModelCatalogSnapshot {
        enabled.sort_by(|left, right| left.0.cmp(&right.0));
        let mut providers = Vec::with_capacity(enabled.len());
        let mut changed = false;
        for (provider_id, provider) in enabled {
            if let Some((Some(snapshot), provider_changed, _)) =
                self.snapshot_provider(&provider_id, &provider, None)
            {
                changed |= provider_changed;
                providers.push(snapshot);
            }
        }
        if changed {
            self.notify_catalog_changed();
            self.inner.schedule_changed.notify_one();
        }
        ModelCatalogSnapshot { providers }
    }

    fn snapshot_provider(
        &self,
        provider_id: &str,
        provider: &Arc<dyn LlmProvider>,
        projection_generation: Option<u128>,
    ) -> Option<(Option<ProviderModelCatalog>, bool, u128)> {
        self.registry
            .with_current_provider(provider_id, provider, || {
                let inserted = {
                    let mut state = Self::lock(&self.inner.state);
                    let is_current = state
                        .providers
                        .get(provider_id)
                        .is_some_and(|current| Arc::ptr_eq(&current.provider, provider));
                    if is_current {
                        false
                    } else {
                        let identity_generation = Self::next_identity_generation(&mut state);
                        state.providers.insert(
                            provider_id.to_string(),
                            external_provider_state(Arc::clone(provider), identity_generation),
                        );
                        true
                    }
                };
                let (discovery, identity_generation) = {
                    let state = Self::lock(&self.inner.state);
                    let Some(current) = state.providers.get(provider_id) else {
                        return None;
                    };
                    if !Arc::ptr_eq(&current.provider, provider) {
                        return None;
                    }
                    (current.discovery.clone(), current.identity_generation)
                };
                let (identity, credential_error) =
                    match resolve_discovery_credential(discovery.as_ref()) {
                        Ok(credential) => (credential_identity(credential.as_ref()), false),
                        Err(_) => (None, true),
                    };

                let mut state = Self::lock(&self.inner.state);
                let Some(current) = state.providers.get(provider_id) else {
                    return None;
                };
                if !Arc::ptr_eq(&current.provider, provider) {
                    return None;
                }
                if current.identity_generation != identity_generation {
                    return None;
                }
                let identity_changed = current.credential_identity != identity;
                let credential_error_changed = credential_error
                    && (current.credential_identity.is_some()
                        || current.remote_models.is_some()
                        || current.status != ModelCatalogStatus::Failed);
                let changed = inserted || identity_changed || credential_error_changed;
                if changed {
                    let identity_generation = Self::next_identity_generation(&mut state);
                    let current = state.providers.get_mut(provider_id)?;
                    current.identity_generation = identity_generation;
                    current.credential_identity = if credential_error { None } else { identity };
                    current.remote_models = None;
                    current.generation = None;
                    current.refreshed_at_ms = None;
                    current.refreshed_at = None;
                    current.last_attempt_at = None;
                    current.status = if credential_error {
                        ModelCatalogStatus::Failed
                    } else {
                        initial_status(&current.manual_models, current.auto_discover)
                    };
                }
                let current = state.providers.get(provider_id)?;
                let identity_generation = current.identity_generation;
                let snapshot = (projection_generation != Some(identity_generation))
                    .then(|| provider_snapshot(provider_id, current));
                Some((snapshot, changed, identity_generation))
            })
            .flatten()
    }
}

#[async_trait::async_trait]
impl ModelCatalogProducer for CatalogProducer {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        self.snapshot_for_enabled(self.registry.enabled_providers())
    }

    async fn prepare_refresh(
        &self,
        _scope: &Scope,
        provider_id: Option<&str>,
    ) -> rcode_core::CoreResult<()> {
        if provider_id.is_none() {
            let _permit = self.admit_work(false).ok_or(CoreError::Cancelled)?;
            crate::retry_pending_activation(&self.root).await?;
        }
        Ok(())
    }

    async fn refresh(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        let _permit = self.admit_work(false).ok_or(CoreError::Cancelled)?;
        let enabled = self.registry.enabled_providers();
        let selected = match provider_id {
            Some(provider_id) => enabled
                .into_iter()
                .find(|(id, _)| id == provider_id)
                .into_iter()
                .collect::<Vec<_>>(),
            None => enabled,
        };
        if provider_id.is_some() && selected.is_empty() {
            return Err(CoreError::Config(
                "llm_providers: model catalog provider is not enabled".to_string(),
            ));
        }

        let completions = futures_util::future::join_all(selected.iter().map(|(id, provider)| async {
            match self.start_flight(id, Arc::clone(provider), false, None) {
                StartFlight::Current(prepared) => {
                    self.run_flight(scope, id, Arc::clone(provider), prepared).await
                }
                StartFlight::Superseded => {
                    FlightCompletion::new(RefreshOutcome::Superseded)
                }
                StartFlight::Skipped => FlightCompletion::new(RefreshOutcome::Skipped),
            }
        }))
        .await;
        if completions
            .iter()
            .any(|completion| completion.outcome == RefreshOutcome::Cancelled)
        {
            return Err(CoreError::Cancelled);
        }

        let mut providers = Vec::with_capacity(selected.len());
        let mut catalog_changed = false;
        for ((provider_id, provider), completion) in selected.into_iter().zip(completions) {
            let projection_generation = completion
                .projection
                .as_ref()
                .map(|projection| projection.identity_generation);
            let Some((snapshot, changed, identity_generation)) =
                self.snapshot_provider(&provider_id, &provider, projection_generation)
            else {
                continue;
            };
            catalog_changed |= changed;
            let catalog = match completion.projection {
                Some(projection) if projection.identity_generation == identity_generation => {
                    projection.catalog
                }
                _ => snapshot.expect("current snapshot is needed for a new identity"),
            };
            providers.push(catalog);
        }
        if catalog_changed {
            self.notify_catalog_changed();
            self.inner.schedule_changed.notify_one();
        }
        providers.sort_by(|left, right| left.provider_id.cmp(&right.provider_id));
        Ok(ModelCatalogSnapshot { providers })
    }

    async fn refresh_current(
        &self,
        scope: &Scope,
        provider_id: &str,
        admission: &ProviderAdmission,
    ) -> CoreResult<ModelCatalogSnapshot> {
        let _permit = self.admit_work(false).ok_or(CoreError::Cancelled)?;
        if admission.physical_id() != provider_id {
            return Err(CoreError::Config("catalog refresh admission does not match provider".into()));
        }
        let Some(provider) = self.registry.admit(admission) else {
            return Ok(ModelCatalogSnapshot::default());
        };
        let completion = match self.start_flight(provider_id, Arc::clone(&provider), false, Some(admission)) {
            StartFlight::Current(prepared) => self.run_flight(scope, provider_id, Arc::clone(&provider), prepared).await,
            StartFlight::Superseded => FlightCompletion::new(RefreshOutcome::Superseded),
            StartFlight::Skipped => FlightCompletion::new(RefreshOutcome::Skipped),
        };
        if completion.outcome == RefreshOutcome::Cancelled { return Err(CoreError::Cancelled); }
        if self.registry.admit(admission).is_none() { return Ok(ModelCatalogSnapshot::default()); }
        let projection_generation = completion.projection.as_ref().map(|p| p.identity_generation);
        let Some((snapshot, changed, identity_generation)) =
            self.snapshot_provider(provider_id, &provider, projection_generation)
        else { return Ok(ModelCatalogSnapshot::default()); };
        if changed {
            self.notify_catalog_changed();
            self.inner.schedule_changed.notify_one();
        }
        let catalog = match completion.projection {
            Some(projection) if projection.identity_generation == identity_generation => projection.catalog,
            _ => snapshot.expect("current snapshot is needed for a new identity"),
        };
        if self.registry.admit(admission).is_none() { return Ok(ModelCatalogSnapshot::default()); }
        Ok(ModelCatalogSnapshot { providers: vec![catalog] })
    }
}


impl WorkPermit {
    fn drop_active(&mut self) {
        let mut tracker = CatalogProducer::lock(&self.inner.tracker);
        tracker.active = tracker.active.saturating_sub(1);
        drop(tracker);
        self.inner.idle.notify_one();
    }
}

impl Drop for WorkPermit {
    fn drop(&mut self) {
        self.drop_active();
    }
}

impl FlightGuard {
    fn finish(&mut self, completion: FlightCompletion) {
        if self.complete {
            return;
        }
        let mut state = CatalogProducer::lock(&self.inner.state);
        let matches_flight = state
            .flights
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight));
        let batch = CatalogProducer::lock(&self.flight.batch).take();
        if matches_flight {
            state.flights.remove(&self.key);
        }
        drop(state);
        if let Some(batch) = batch {
            batch.record(completion.outcome);
        }
        self.flight.completed.send_replace(Some(completion));
        self.complete = true;
    }

    fn cancel(&mut self) {
        let (projection, changed) = self
            .registry
            .with_current_provider(&self.key.provider_id, &self.provider, || {
                let mut state = CatalogProducer::lock(&self.inner.state);
                let mut changed = false;
                if let Some(current) = state.providers.get_mut(&self.key.provider_id) {
                    if current.identity_generation == self.key.identity_generation
                        && Arc::ptr_eq(&current.provider, &self.provider)
                        && current.status == ModelCatalogStatus::Loading
                    {
                        changed = current.status != self.previous_status;
                        current.status = self.previous_status;
                        current.last_attempt_at = Some(Instant::now());
                    }
                }
                let projection = state
                    .providers
                    .get(&self.key.provider_id)
                    .filter(|current| {
                        current.identity_generation == self.key.identity_generation
                            && Arc::ptr_eq(&current.provider, &self.provider)
                    })
                    .map(|current| FlightProjection {
                        identity_generation: current.identity_generation,
                        catalog: provider_snapshot(&self.key.provider_id, current),
                    });
                (projection, changed)
            })
            .unwrap_or((None, false));
        if changed {
            notify_registry_catalog_changed(&self.registry);
        }
        self.finish(FlightCompletion {
            outcome: RefreshOutcome::Cancelled,
            projection,
        });
        self.inner.schedule_changed.notify_one();
    }

}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if !self.complete {
            self.cancel();
        }
    }
}

async fn publish_automatic_batch_notice(root: &Scope, summary: AutomaticBatchSummary) {
    let status = if summary.succeeded > 0 && summary.failed > 0 {
        ActivityStatus::Partial
    } else if summary.failed > 0 {
        ActivityStatus::Failed
    } else if summary.succeeded > 0 {
        ActivityStatus::Succeeded
    } else {
        ActivityStatus::NoOp
    };
    let content = format!(
        "Model catalog refresh: {} succeeded, {} failed, {} models updated.",
        summary.succeeded, summary.failed, summary.models
    );
    let message = OperationMessage::background(
        OperationSource::Internal,
        status,
        operation_message_kinds::MODEL_CATALOG_REFRESH,
        content,
    );
    let _ = message.publish(root).await;
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
fn credential_identity(credential: Option<&DiscoveryCredential>) -> Option<CredentialIdentity> {
    let secret = credential?.0.as_ref()?;
    let mut digest = Sha256::new();
    digest.update([1]);
    hash_field(&mut digest, secret.expose_secret().as_bytes());
    Some(CredentialIdentity(digest.finalize().into()))
}

#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
fn credential_identity(_credential: Option<&DiscoveryCredential>) -> Option<CredentialIdentity> {
    None
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
fn resolve_discovery_credential(
    discovery: Option<&BuiltinDiscoveryHandle>,
) -> CoreResult<Option<DiscoveryCredential>> {
    discovery
        .map(|discovery| discovery.resolve_credential())
        .transpose()
}

#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
fn resolve_discovery_credential(
    _discovery: Option<&BuiltinDiscoveryHandle>,
) -> CoreResult<Option<DiscoveryCredential>> {
    Ok(None)
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
async fn discover_models(
    provider: &Arc<dyn LlmProvider>,
    discovery: Option<&BuiltinDiscoveryHandle>,
    scope: &Scope,
    credential: Option<&DiscoveryCredential>,
) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
    if let Some(discovery) = discovery {
        let credential = credential.ok_or_else(|| {
            CoreError::Config("model discovery credential is unavailable".to_string())
        })?;
        discovery
            .list_models_with_credential(scope, credential)
            .await
    } else {
        provider.list_models(scope).await
    }
}

#[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
async fn discover_models(
    provider: &Arc<dyn LlmProvider>,
    _discovery: Option<&BuiltinDiscoveryHandle>,
    scope: &Scope,
    _credential: Option<&DiscoveryCredential>,
) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
    provider.list_models(scope).await
}

fn initial_status(
    manual_models: &[ProviderModelInfo],
    auto_discover: bool,
) -> ModelCatalogStatus {
    if manual_models.is_empty() && !auto_discover {
        ModelCatalogStatus::Unsupported
    } else {
        ModelCatalogStatus::ManualOnly
    }
}

// Spec: LLM-API-05, PROTO-API-05
fn external_provider_state(
    provider: Arc<dyn LlmProvider>,
    identity_generation: u128,
) -> ProviderState {
    let auto_discover = matches!(
        provider.model_discovery(),
        ModelDiscoveryCapability::AutoDiscover
    );
    let status = initial_status(&[], auto_discover);
    ProviderState {
        provider,
        configured: false,
        discovery: None,
        identity_generation,
        credential_identity: None,
        manual_models: Vec::new(),
        remote_models: None,
        auto_discover,
        status,
        generation: None,
        refreshed_at_ms: None,
        refreshed_at: None,
        last_attempt_at: None,
    }
}

#[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
fn hash_field(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u64).to_be_bytes());
    digest.update(value);
}

fn automatic_discovery_eligible(entry: &crate::config::ProviderEntryConfig) -> bool {
    match entry.auto_discover {
        Some(true) => true,
        Some(false) => false,
        None => {
            entry.base_url.is_none()
                && provider_kind_descriptor(&entry.kind)
                    .is_some_and(|descriptor| descriptor.default_base_url().is_some())
        }
    }
}

fn provider_snapshot(provider_id: &str, provider: &ProviderState) -> ProviderModelCatalog {
    ProviderModelCatalog {
        provider_id: provider_id.to_string(),
        status: provider.status,
        generation: provider.generation,
        models: merged_models(provider),
        refreshed_at_ms: provider.refreshed_at_ms,
    }
}

fn merged_models(provider: &ProviderState) -> Vec<ProviderModelInfo> {
    let mut models = BTreeMap::<String, ProviderModelInfo>::new();
    if let Some(remote_models) = &provider.remote_models {
        for model in remote_models {
            models.entry(model.id.clone()).or_insert_with(|| model.clone());
        }
    }
    for manual in &provider.manual_models {
        if let Some(remote) = models.get_mut(&manual.id) {
            merge_manual_fields(remote, manual);
        } else {
            models.insert(manual.id.clone(), manual.clone());
        }
    }
    models.into_values().collect()
}

fn merge_manual_fields(remote: &mut ProviderModelInfo, manual: &ProviderModelInfo) {
    if manual.display_name.is_some() {
        remote.display_name.clone_from(&manual.display_name);
    }
    if manual.context_window.is_some() {
        remote.context_window = manual.context_window;
    }
    if manual.max_output_tokens.is_some() {
        remote.max_output_tokens = manual.max_output_tokens;
    }
    if manual.thinking_levels.is_some() {
        remote.thinking_levels.clone_from(&manual.thinking_levels);
    }
    if manual.vision.is_some() {
        remote.vision = manual.vision;
    }
    if manual.tool_calling.is_some() {
        remote.tool_calling = manual.tool_calling;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ProviderEntryConfig;
    use rcode_core::{ConfigDocument, ScopeFilter};
    use rcode_protocol::{
        LlmEventStream, LlmRequest, LlmResponse, OperationSource, ProviderModelInfo, ThinkingLevel,
    };
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    enum FakeReply {
        Models(Vec<ProviderModelInfo>),
        Unsupported,
        Failure,
        Cancelled,
        Blocked {
            entered: Arc<Notify>,
            release: Arc<Notify>,
            models: Vec<ProviderModelInfo>,
        },
    }

    struct FakeProvider {
        id: String,
        discovery_capability: ModelDiscoveryCapability,
        replies: Mutex<VecDeque<FakeReply>>,
        calls: AtomicUsize,
        #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
        credential: Mutex<Option<String>>,
    }

    impl FakeProvider {
        fn new(id: &str, replies: impl IntoIterator<Item = FakeReply>) -> Arc<Self> {
            Self::with_capability(id, ModelDiscoveryCapability::Unsupported, replies)
        }

        fn with_capability(
            id: &str,
            discovery_capability: ModelDiscoveryCapability,
            replies: impl IntoIterator<Item = FakeReply>,
        ) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                discovery_capability,
                replies: Mutex::new(replies.into_iter().collect()),
                calls: AtomicUsize::new(0),
                #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
                credential: Mutex::new(None),
            })
        }

        #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
        fn set_credential(&self, value: Option<&str>) {
            *CatalogProducer::lock(&self.credential) = value.map(str::to_string);
        }

        async fn respond(&self) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let reply = CatalogProducer::lock(&self.replies).pop_front().unwrap_or_else(|| {
                FakeReply::Models(vec![model("remote", Some("Remote"), None)])
            });
            match reply {
                FakeReply::Models(models) => Ok(Some(models)),
                FakeReply::Unsupported => Ok(None),
                FakeReply::Failure => Err(CoreError::Config("untrusted fake failure".to_string())),
                FakeReply::Cancelled => Err(CoreError::Cancelled),
                FakeReply::Blocked {
                    entered,
                    release,
                    models,
                } => {
                    entered.notify_one();
                    release.notified().await;
                    Ok(Some(models))
                }
            }
        }
    }

    #[async_trait::async_trait]
    impl rcode_protocol::LlmProvider for FakeProvider {
        fn id(&self) -> &str {
            &self.id
        }

        fn model_discovery(&self) -> ModelDiscoveryCapability {
            self.discovery_capability
        }

        async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Cancelled)
        }

        async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
            Err(CoreError::Cancelled)
        }

        async fn list_models(
            &self,
            _scope: &Scope,
        ) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
            self.respond().await
        }
    }

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    #[async_trait::async_trait]
    impl crate::transport::BuiltinModelDiscovery for FakeProvider {
        fn resolve_credential(&self) -> CoreResult<DiscoveryCredential> {
            let secret = CatalogProducer::lock(&self.credential)
                .clone()
                .map(secrecy::SecretString::from);
            Ok(crate::transport::DiscoveryCredential(secret))
        }

        async fn list_models_with_credential(
            &self,
            _scope: &Scope,
            _credential: &DiscoveryCredential,
        ) -> CoreResult<Option<Vec<ProviderModelInfo>>> {
            self.respond().await
        }
    }

    fn discovery_handle(provider: &Arc<FakeProvider>) -> Option<BuiltinDiscoveryHandle> {
        #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
        {
            let discovery: BuiltinDiscoveryHandle = provider.clone();
            Some(discovery)
        }
        #[cfg(not(any(feature = "openai", feature = "anthropic", feature = "openai-compat")))]
        {
            let _ = provider;
            None
        }
    }
    struct Fixture {
        root: Scope,
        registry: Arc<ProviderRegistry>,
        configured_owner: rcode_protocol::ProviderOwner,
        catalog: Arc<CatalogProducer>,
    }

    fn model(id: &str, display_name: Option<&str>, context_window: Option<u64>) -> ProviderModelInfo {
        ProviderModelInfo {
            id: id.to_string(),
            display_name: display_name.map(str::to_string),
            context_window,
            max_output_tokens: None,
            thinking_levels: None,
            vision: None,
            tool_calling: None,
        }
    }

    fn entry(auto_discover: Option<bool>) -> ProviderEntryConfig {
        ProviderEntryConfig {
            kind: "openai".to_string(),
            chat_protocol: None,
            thinking_source: None,
            native_context_scope: None,
            prompt_cache: None,
            auto_discover,
            models: Vec::new(),
            base_url: None,
            api_key_env: None,
            api_key: None,
            default_timeout_ms: None,
            default_max_retries: None,
            extra_headers: Default::default(),
            native_tool_append: false,
        }
    }

    fn fixture(provider: Arc<FakeProvider>, entry: ProviderEntryConfig) -> Fixture {
        let root = Scope::new_root(ConfigDocument::new());
        let registry = Arc::new(ProviderRegistry::new(&root));
        let mut ids = vec![
            provider.id.clone(),
            "catalog-other".to_string(),
            "catalog-race-b".to_string(),
            "a-provider".to_string(),
        ];
        ids.sort();
        ids.dedup();
        let configured_owner = registry
            .claim_owner("catalog-test", rcode_protocol::ProviderDeclaration::fixed(ids))
            .expect("owner claimed");
        registry.publish_initial().expect("declarations published");
        let discovery = discovery_handle(&provider);
        let provider: Arc<dyn LlmProvider> = provider;
        configured_owner
            .replace_all(registry.generation(), vec![Arc::clone(&provider)])
            .expect("provider installed");

        let catalog = Arc::new(CatalogProducer::new(root.clone(), Arc::clone(&registry)));
        let producer: Arc<dyn ModelCatalogProducer> = catalog.clone();
        configured_owner
            .install_catalog(Arc::downgrade(&producer))
            .expect("catalog installed");
        catalog.bind(vec![CatalogProviderBinding::new(
            provider,
            discovery,
            &entry,
        )]);

        Fixture {
            root,
            registry,
            configured_owner,
            catalog,
        }
    }

    fn plain_fixture(provider: Arc<FakeProvider>, entry: ProviderEntryConfig) -> Fixture {
        fixture(provider, entry)
    }

    fn multi_fixture(providers: Vec<(Arc<FakeProvider>, ProviderEntryConfig)>) -> Fixture {
        let root = Scope::new_root(ConfigDocument::new());
        let registry = Arc::new(ProviderRegistry::new(&root));
        let mut ids = providers
            .iter()
            .map(|(provider, _)| provider.id.clone())
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        let configured_owner = registry
            .claim_owner(
                "catalog-batch-test",
                rcode_protocol::ProviderDeclaration::fixed(ids),
            )
            .expect("owner claimed");
        registry.publish_initial().expect("declarations published");
        let mut instances = Vec::with_capacity(providers.len());
        let mut bindings = Vec::with_capacity(providers.len());
        for (provider, config) in &providers {
            let instance: Arc<dyn LlmProvider> = provider.clone();
            instances.push(Arc::clone(&instance));
            bindings.push(CatalogProviderBinding::new(
                instance,
                discovery_handle(provider),
                config,
            ));
        }
        configured_owner
            .replace_all(registry.generation(), instances)
            .expect("providers installed");
        let catalog = Arc::new(CatalogProducer::new(root.clone(), Arc::clone(&registry)));
        let producer: Arc<dyn ModelCatalogProducer> = catalog.clone();
        configured_owner
            .install_catalog(Arc::downgrade(&producer))
            .expect("catalog installed");
        catalog.bind(bindings);

        Fixture {
            root,
            registry,
            configured_owner,
            catalog,
        }
    }

    async fn expect_no_notice(
        notices: &mut rcode_core::EventReceiver<OperationMessage>,
    ) {
        assert!(
            tokio::time::timeout(Duration::from_millis(20), notices.recv())
                .await
                .is_err(),
            "unexpected automatic catalog notice"
        );
    }

    async fn wait_for_window_pending(catalog: &CatalogProducer, expected: usize) {
        for _ in 0..200 {
            let pending = {
                let current = CatalogProducer::lock(&catalog.inner.current_window);
                current
                    .as_ref()
                    .map(|batch| CatalogProducer::lock(&batch.progress).pending)
            };
            if pending == Some(expected) {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("automatic window pending did not reach {expected}");
    }

    fn assert_catalog_refresh_notice(
        notice: &OperationMessage,
        status: ActivityStatus,
        content: &str,
    ) {
        assert_eq!(notice.kind, operation_message_kinds::MODEL_CATALOG_REFRESH);
        assert_eq!(notice.source, OperationSource::Internal);
        assert_eq!(notice.operation_id, None);
        assert_eq!(notice.status, status);
        assert_eq!(notice.content, content);
    }

    #[tokio::test]
    async fn guarded_refresh_rejects_a_replaced_activation() {
        let original = FakeProvider::new("guarded-catalog", []);
        let fixture = plain_fixture(original.clone(), entry(Some(true)));
        let admission = fixture.registry.capture_owners("guarded-catalog", "guarded-catalog").unwrap();
        let replacement = FakeProvider::new("guarded-catalog", []);
        let provider: Arc<dyn LlmProvider> = replacement.clone();
        fixture.configured_owner.replace_all(fixture.registry.generation(), vec![provider]).unwrap();
        let snapshot = fixture.catalog.refresh_current(&fixture.root, "guarded-catalog", &admission).await.unwrap();
        assert!(snapshot.providers.is_empty());
        assert_eq!(original.calls.load(Ordering::SeqCst), 0);
        assert_eq!(replacement.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn snapshot_before_binding_does_not_hide_configured_models_or_discovery() {
        let original = FakeProvider::new("catalog-bind-race", []);
        let fixture = plain_fixture(original, entry(Some(false)));
        let replacement = FakeProvider::new(
            "catalog-bind-race",
            [FakeReply::Models(vec![model("remote", None, None)])],
        );
        let provider: Arc<dyn LlmProvider> = replacement.clone();
        fixture.configured_owner
            .replace_all(fixture.registry.generation(), vec![Arc::clone(&provider)])
            .expect("replacement installed");

        let placeholder = fixture.registry.model_catalog_snapshot();
        assert_eq!(placeholder.providers[0].status, ModelCatalogStatus::Unsupported);
        assert!(placeholder.providers[0].models.is_empty());

        let mut config = entry(Some(true));
        config.models.push(model("manual", Some("Configured"), None));
        fixture.catalog.bind(vec![CatalogProviderBinding::new(
            provider,
            discovery_handle(&replacement),
            &config,
        )]);

        let bound = fixture.registry.model_catalog_snapshot();
        assert_eq!(bound.providers[0].status, ModelCatalogStatus::ManualOnly);
        assert_eq!(bound.providers[0].models[0].id, "manual");
        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;
        let refreshed = fixture.registry.model_catalog_snapshot();
        assert_eq!(replacement.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            refreshed.providers[0].models.iter().map(|model| model.id.as_str()).collect::<Vec<_>>(),
            vec!["manual", "remote"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn automatic_cache_expires_after_thirty_minutes() {
        let provider = FakeProvider::new("catalog-cache", []);
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

        tokio::time::advance(CACHE_TTL - Duration::from_secs(1)).await;
        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

        tokio::time::advance(Duration::from_secs(1)).await;
        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn replacement_invalidates_catalog_rows() {
        let provider = FakeProvider::new(
            "catalog-reload",
            [FakeReply::Models(vec![model("old", None, None)])],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(false)));
        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-reload"))
            .await
            .expect("initial refresh");
        assert_eq!(fixture.registry.model_catalog_snapshot().providers[0].models[0].id, "old");

        let replacement = FakeProvider::new("catalog-reload", []);
        let replacement: Arc<dyn rcode_protocol::LlmProvider> = replacement;
        fixture
            .configured_owner
            .replace_all(fixture.registry.generation(), vec![replacement])
            .expect("provider replaced");
        let snapshot = fixture.registry.model_catalog_snapshot();
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::Unsupported);
        assert!(snapshot.providers[0].models.is_empty());
    }
    #[tokio::test]
    async fn configuration_reload_rebinds_manual_rows() {
        let provider = FakeProvider::new(
            "catalog-reload-policy",
            [FakeReply::Models(vec![model("remote-old", None, None)])],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(false)));
        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-reload-policy"))
            .await
            .expect("initial refresh");

        let mut updated_entry = entry(Some(false));
        updated_entry.models = vec![model("manual-new", Some("Configured"), None)];
        let provider_for_binding: Arc<dyn LlmProvider> = provider.clone();
        fixture.catalog.bind(vec![CatalogProviderBinding::new(
            provider_for_binding,
            discovery_handle(&provider),
            &updated_entry,
        )]);

        let snapshot = fixture.registry.model_catalog_snapshot();
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::ManualOnly);
        assert_eq!(snapshot.providers[0].models.len(), 1);
        assert_eq!(snapshot.providers[0].models[0].id, "manual-new");
    }

    #[tokio::test]
    async fn explicit_refresh_respects_provider_selection() {
        let selected = FakeProvider::new(
            "catalog-selected",
            [
                FakeReply::Models(vec![model("selected-one", None, None)]),
                FakeReply::Models(vec![model("selected-two", None, None)]),
            ],
        );
        let fixture = plain_fixture(Arc::clone(&selected), entry(Some(false)));
        let other = FakeProvider::new("catalog-other", []);
        let selected_provider: Arc<dyn LlmProvider> = selected.clone();
        let other_provider: Arc<dyn LlmProvider> = other.clone();
        fixture
            .configured_owner
            .replace_all(fixture.registry.generation(), vec![selected_provider, other_provider])
            .expect("providers installed");

        let selected_snapshot = fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-selected"))
            .await
            .expect("selected refresh");
        assert_eq!(selected_snapshot.providers.len(), 1);
        assert_eq!(selected_snapshot.providers[0].provider_id, "catalog-selected");
        assert_eq!(other.calls.load(Ordering::SeqCst), 0);

        let all_snapshot = fixture
            .registry
            .refresh_model_catalog(&fixture.root, None)
            .await
            .expect("all providers refresh");
        assert_eq!(
            all_snapshot
                .providers
                .iter()
                .map(|provider| provider.provider_id.as_str())
                .collect::<Vec<_>>(),
            vec!["catalog-other", "catalog-selected"]
        );
        assert_eq!(selected.calls.load(Ordering::SeqCst), 2);
        assert_eq!(other.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unsupported_refresh_reports_status_without_update_event() {
        let provider = FakeProvider::new("catalog-unsupported", [FakeReply::Unsupported]);
        let fixture = plain_fixture(provider, entry(Some(false)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");

        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-unsupported"))
            .await
            .expect("unsupported refresh is represented in status");

        assert!(updates
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        let catalog = &fixture.registry.model_catalog_snapshot().providers[0];
        assert_eq!(catalog.status, ModelCatalogStatus::Unsupported);
        assert!(catalog.models.is_empty());
    }

    #[tokio::test]
    async fn successful_commit_precedes_the_automatic_notice() {
        let provider = FakeProvider::new(
            "catalog-events",
            [FakeReply::Models(vec![model("remote", Some("Remote"), None)])],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        let update = updates.recv().await.expect("catalog update");
        assert_eq!(update.payload.provider_id, "catalog-events");
        assert_eq!(
            fixture.registry.model_catalog_snapshot().providers[0].models[0].id,
            "remote"
        );
        let notice = notices.recv().await.expect("automatic notice");
        assert!(update.id < notice.id);
        assert_eq!(notice.payload.kind, operation_message_kinds::MODEL_CATALOG_REFRESH);
        assert_eq!(notice.payload.source, OperationSource::Internal);
        assert!(!notice.payload.content.contains("catalog-events"));
    }

    #[tokio::test]
    async fn automatic_batch_reports_mixed_success_and_failure_counts() {
        let ok = FakeProvider::new(
            "batch-ok",
            [FakeReply::Models(vec![
                model("ok-one", None, None),
                model("ok-two", None, None),
            ])],
        );
        let bad = FakeProvider::new("batch-bad", [FakeReply::Failure]);
        let fixture = multi_fixture(vec![
            (Arc::clone(&ok), entry(Some(true))),
            (Arc::clone(&bad), entry(Some(true))),
        ]);
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;

        let updates = updates.drain_observer_snapshot().expect("observer stream");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].payload.provider_id, "batch-ok");
        assert_eq!(updates[0].payload.count, 2);
        let notices = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(notices.len(), 1);
        assert!(updates[0].id < notices[0].id);
        assert_catalog_refresh_notice(
            &notices[0].payload,
            ActivityStatus::Partial,
            "Model catalog refresh: 1 succeeded, 1 failed, 2 models updated.",
        );
        assert_eq!(ok.calls.load(Ordering::SeqCst), 1);
        assert_eq!(bad.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn automatic_batch_waits_for_delayed_members_and_orders_updates_before_summary() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let early = FakeProvider::new(
            "batch-early",
            [FakeReply::Models(vec![
                model("early-one", None, None),
                model("early-two", None, None),
            ])],
        );
        let late = FakeProvider::new(
            "batch-late",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("late-one", None, None)],
            }],
        );
        let fixture = multi_fixture(vec![
            (Arc::clone(&early), entry(Some(true))),
            (Arc::clone(&late), entry(Some(true))),
        ]);
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        let early_update = updates.recv().await.expect("early update");
        assert_eq!(early_update.payload.provider_id, "batch-early");
        entered.notified().await;
        expect_no_notice(&mut notices).await;

        release.notify_one();
        let late_update = updates.recv().await.expect("late update");
        let notice = notices.recv().await.expect("batch notice");
        assert_eq!(late_update.payload.provider_id, "batch-late");
        assert!(early_update.id < notice.id);
        assert!(late_update.id < notice.id);
        assert_catalog_refresh_notice(
            &notice.payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 2 succeeded, 0 failed, 3 models updated.",
        );
        fixture.catalog.wait_until_idle().await;
        assert!(notices
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        assert_eq!(early.calls.load(Ordering::SeqCst), 1);
        assert_eq!(late.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn automatic_batch_skips_cancelled_members_in_summary() {
        let ok = FakeProvider::new(
            "batch-cancel-ok",
            [FakeReply::Models(vec![model("ok-one", None, None)])],
        );
        let cancelled = FakeProvider::new("batch-cancelled", [FakeReply::Cancelled]);
        let bad = FakeProvider::new("batch-cancel-bad", [FakeReply::Failure]);
        let fixture = multi_fixture(vec![
            (Arc::clone(&ok), entry(Some(true))),
            (Arc::clone(&cancelled), entry(Some(true))),
            (Arc::clone(&bad), entry(Some(true))),
        ]);
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;

        let updates = updates.drain_observer_snapshot().expect("observer stream");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].payload.provider_id, "batch-cancel-ok");
        let notices = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(notices.len(), 1);
        assert_catalog_refresh_notice(
            &notices[0].payload,
            ActivityStatus::Partial,
            "Model catalog refresh: 1 succeeded, 1 failed, 1 models updated.",
        );
        assert_eq!(ok.calls.load(Ordering::SeqCst), 1);
        assert_eq!(cancelled.calls.load(Ordering::SeqCst), 1);
        assert_eq!(bad.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn automatic_batch_is_silent_when_empty() {
        let provider = FakeProvider::new("batch-empty", []);
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(false)));
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;

        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert!(notices
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
    }

    #[tokio::test]
    async fn automatic_batch_is_silent_when_all_members_cancel() {
        let provider = FakeProvider::new("batch-all-cancelled", [FakeReply::Cancelled]);
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;

        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert!(updates
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        assert!(notices
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        let snapshot = fixture.registry.model_catalog_snapshot();
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::ManualOnly);
    }

    #[tokio::test]
    async fn automatic_batch_is_silent_when_blocked_members_are_cancelled() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = FakeProvider::new(
            "batch-blocked-cancelled",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("never", None, None)],
            }],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        entered.notified().await;
        fixture.root.cancel();
        fixture.catalog.wait_until_idle().await;

        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert!(updates
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        assert!(notices
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        let snapshot = fixture.registry.model_catalog_snapshot();
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::ManualOnly);
    }

    #[tokio::test]
    async fn automatic_batch_reports_unsupported_only_batch_as_noop() {
        let provider = FakeProvider::new("batch-unsupported", [FakeReply::Unsupported]);
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;

        assert!(updates
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        let notices = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(notices.len(), 1);
        assert_catalog_refresh_notice(
            &notices[0].payload,
            ActivityStatus::NoOp,
            "Model catalog refresh: 0 succeeded, 0 failed, 0 models updated.",
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn superseded_member_is_not_counted_in_automatic_batch() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ok = FakeProvider::new(
            "batch-super-ok",
            [FakeReply::Models(vec![
                model("ok-one", None, None),
                model("ok-two", None, None),
            ])],
        );
        let blocked = FakeProvider::new(
            "batch-super-replaced",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![
                    model("old-one", None, None),
                    model("old-two", None, None),
                    model("old-three", None, None),
                ],
            }],
        );
        let fixture = multi_fixture(vec![
            (Arc::clone(&ok), entry(Some(true))),
            (Arc::clone(&blocked), entry(Some(true))),
        ]);
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        let ok_update = updates.recv().await.expect("ok update");
        assert_eq!(ok_update.payload.provider_id, "batch-super-ok");
        entered.notified().await;
        expect_no_notice(&mut notices).await;

        let replacement = FakeProvider::new(
            "batch-super-replaced",
            [FakeReply::Models(vec![model("new", None, None)])],
        );
        let ok_instance: Arc<dyn LlmProvider> = ok.clone();
        let replacement_instance: Arc<dyn LlmProvider> = replacement.clone();
        fixture
            .configured_owner
            .replace_all(
                fixture.registry.generation(),
                vec![ok_instance, replacement_instance],
            )
            .expect("provider replaced");
        release.notify_one();
        fixture.catalog.wait_until_idle().await;

        let notices = notices.recv().await.expect("batch notice");
        assert!(ok_update.id < notices.id);
        assert_catalog_refresh_notice(
            &notices.payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 2 models updated.",
        );
        assert!(updates
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        assert_eq!(blocked.calls.load(Ordering::SeqCst), 1);
        assert_eq!(replacement.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn explicit_refresh_sharing_automatic_flight_preserves_batch_notice() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = FakeProvider::new(
            "catalog-share",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("shared-one", None, None), model("shared-two", None, None)],
            }],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        entered.notified().await;
        let flight = {
            let state = CatalogProducer::lock(&fixture.catalog.inner.state);
            Arc::clone(
                state
                    .flights
                    .values()
                    .next()
                    .expect("automatic flight exists"),
            )
        };
        let registry = Arc::clone(&fixture.registry);
        let scope = fixture.root.clone();
        let explicit = tokio::spawn(async move {
            registry
                .refresh_model_catalog(&scope, Some("catalog-share"))
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while flight.completed.receiver_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("explicit refresh joins the automatic flight");

        release.notify_one();
        let snapshot = explicit
            .await
            .expect("explicit refresh join")
            .expect("explicit refresh");
        assert_eq!(snapshot.providers[0].models.len(), 2);
        fixture.catalog.wait_until_idle().await;

        let updates = updates.drain_observer_snapshot().expect("observer stream");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].payload.provider_id, "catalog-share");
        let notices = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(notices.len(), 1);
        assert!(updates[0].id < notices[0].id);
        assert_catalog_refresh_notice(
            &notices[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 2 models updated.",
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn automatic_windows_coalesce_overlapping_passes_and_open_new_window_after_seal() {
        let (root, registry, external_owner, catalog, _guard) = external_fixture(vec![
            "ext-round-a".to_string(),
            "ext-round-b".to_string(),
            "ext-round-c".to_string(),
        ]);
        let a_entered = Arc::new(Notify::new());
        let a_release = Arc::new(Notify::new());
        let a = FakeProvider::with_capability(
            "ext-round-a",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Blocked {
                entered: Arc::clone(&a_entered),
                release: Arc::clone(&a_release),
                models: vec![model("round-a-one", None, None), model("round-a-two", None, None)],
            }],
        );
        let a_instance: Arc<dyn LlmProvider> = a.clone();
        external_owner
            .replace_all(registry.generation(), vec![Arc::clone(&a_instance)])
            .expect("round a provider installed");

        let mut updates = root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        a_entered.notified().await;

        let b = FakeProvider::with_capability(
            "ext-round-b",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![
                model("round-b-one", None, None),
                model("round-b-two", None, None),
                model("round-b-three", None, None),
            ])],
        );
        let b_instance: Arc<dyn LlmProvider> = b.clone();
        external_owner
            .replace_all(
                registry.generation(),
                vec![Arc::clone(&a_instance), Arc::clone(&b_instance)],
            )
            .expect("round b provider installed");

        // Overlapping pass before seal joins the open window rather than opening its own batch.
        catalog.schedule_automatic(&root);
        let b_update = updates.recv().await.expect("round b update");
        assert_eq!(b_update.payload.provider_id, "ext-round-b");
        tokio::time::advance(Duration::from_secs(2)).await;
        expect_no_notice(&mut notices).await;

        a_release.notify_one();
        let a_update = updates.recv().await.expect("round a update");
        assert_eq!(a_update.payload.provider_id, "ext-round-a");
        wait_for_window_pending(&catalog, 0).await;
        tokio::time::advance(Duration::from_millis(499)).await;
        assert!(notices
            .drain_observer_snapshot()
            .expect("observer stream")
            .is_empty());
        catalog.wait_until_idle().await;

        let coalesced = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(coalesced.len(), 1);
        assert!(a_update.id < coalesced[0].id);
        assert!(b_update.id < coalesced[0].id);
        assert_catalog_refresh_notice(
            &coalesced[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 2 succeeded, 0 failed, 5 models updated.",
        );

        // Once sealed, a later automatic admission belongs to a new window.
        let c = FakeProvider::with_capability(
            "ext-round-c",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![model("round-c-one", None, None)])],
        );
        let c_instance: Arc<dyn LlmProvider> = c.clone();
        external_owner
            .replace_all(
                registry.generation(),
                vec![a_instance, b_instance, c_instance],
            )
            .expect("round c provider installed");
        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;

        let second = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(second.len(), 1);
        assert_catalog_refresh_notice(
            &second[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 1 models updated.",
        );
        assert_eq!(a.calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.calls.load(Ordering::SeqCst), 1);
        assert_eq!(c.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn automatic_window_quiet_timer_resets_on_nearby_admission() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["qreset-a".to_string(), "qreset-b".to_string()]);
        let a = FakeProvider::with_capability(
            "qreset-a",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![model("ra", None, None)])],
        );
        let a_instance: Arc<dyn LlmProvider> = a.clone();
        external_owner
            .replace_all(registry.generation(), vec![Arc::clone(&a_instance)])
            .expect("qreset-a installed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        // A finishes and enters the 500 ms quiet period with pending == 0.
        wait_for_window_pending(&catalog, 0).await;
        assert!(CatalogProducer::lock(&catalog.inner.current_window)
            .as_ref()
            .is_some_and(|batch| batch.is_intake_open()));

        tokio::time::advance(Duration::from_millis(400)).await;
        let b = FakeProvider::with_capability(
            "qreset-b",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![model("rb", None, None)])],
        );
        let b_instance: Arc<dyn LlmProvider> = b.clone();
        external_owner
            .replace_all(registry.generation(), vec![a_instance, b_instance])
            .expect("qreset-b installed");
        catalog.schedule_automatic(&root);
        wait_for_window_pending(&catalog, 0).await;

        // Past the original 500 ms quiet expiry, the reset quiet timer has not fired.
        tokio::time::advance(Duration::from_millis(200)).await;
        assert!(notices.drain_observer_snapshot().expect("observer stream").is_empty());
        catalog.wait_until_idle().await;
        let reset_notices = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(reset_notices.len(), 1);
        assert_catalog_refresh_notice(
            &reset_notices[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 2 succeeded, 0 failed, 2 models updated.",
        );
        assert_eq!(a.calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn automatic_window_five_second_cap_seals_intake_and_waits_without_extra_quiet() {
        let (root, registry, external_owner, catalog, _guard) = external_fixture(vec![
            "cap-a".to_string(),
            "cap-b".to_string(),
            "cap-c".to_string(),
        ]);
        let a_entered = Arc::new(Notify::new());
        let a_release = Arc::new(Notify::new());
        let a = FakeProvider::with_capability(
            "cap-a",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Blocked {
                entered: Arc::clone(&a_entered),
                release: Arc::clone(&a_release),
                models: vec![model("a-one", None, None)],
            }],
        );
        let a_instance: Arc<dyn LlmProvider> = a.clone();
        external_owner
            .replace_all(registry.generation(), vec![Arc::clone(&a_instance)])
            .expect("cap-a installed");
        let mut updates = root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        a_entered.notified().await;
        let first_batch = {
            let current = CatalogProducer::lock(&catalog.inner.current_window);
            current.as_ref().expect("open window").clone()
        };
        let deadline = CatalogProducer::lock(&first_batch.progress).deadline;

        // Near pass 4 s after first admission joins the open window and finishes.
        tokio::time::advance(Duration::from_secs(4)).await;
        let b = FakeProvider::with_capability(
            "cap-b",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![
                model("b-one", None, None),
                model("b-two", None, None),
            ])],
        );
        let b_instance: Arc<dyn LlmProvider> = b.clone();
        external_owner
            .replace_all(registry.generation(), vec![a_instance.clone(), b_instance.clone()])
            .expect("cap-b installed");
        catalog.schedule_automatic(&root);
        wait_for_window_pending(&catalog, 1).await;

        tokio::time::sleep_until(deadline - Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        assert!(first_batch.is_intake_open());
        assert!(notices.drain_observer_snapshot().expect("observer stream").is_empty());

        // At the 5 s intake deadline intake seals, but the summary waits for A with no extra quiet.
        tokio::time::sleep_until(deadline + Duration::from_millis(1)).await;
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert!(!first_batch.is_intake_open());
        assert!(notices.drain_observer_snapshot().expect("observer stream").is_empty());
        let _ = updates.drain_observer_snapshot().expect("observer stream");

        // A post-seal admission belongs to a new window and publishes independently of A.
        let c = FakeProvider::with_capability(
            "cap-c",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![
                model("c-one", None, None),
                model("c-two", None, None),
                model("c-three", None, None),
                model("c-four", None, None),
            ])],
        );
        let c_instance: Arc<dyn LlmProvider> = c.clone();
        external_owner
            .replace_all(
                registry.generation(),
                vec![a_instance, b_instance, c_instance],
            )
            .expect("cap-c installed");
        catalog.schedule_automatic(&root);
        let c_notice = tokio::time::timeout(Duration::from_secs(1), notices.recv())
            .await
            .expect("new window summary before old members settle")
            .expect("new window notice");
        assert_catalog_refresh_notice(
            &c_notice.payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 4 models updated.",
        );

        let _ = updates.drain_observer_snapshot().expect("observer stream");
        a_release.notify_one();
        let a_update = updates.recv().await.expect("late cap-a update");
        let mut late = Vec::new();
        for _ in 0..100 {
            tokio::task::yield_now().await;
            late.extend(notices.drain_observer_snapshot().expect("observer stream"));
            if !late.is_empty() {
                break;
            }
        }
        assert_eq!(late.len(), 1, "no extra 500 ms quiet after 5 s seal");
        assert!(a_update.id < late[0].id);
        assert_catalog_refresh_notice(
            &late[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 2 succeeded, 0 failed, 3 models updated.",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn automatic_window_quiet_deadline_is_bounded_by_five_second_cap() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["qcap-only".to_string()]);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = FakeProvider::with_capability(
            "qcap-only",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("qc-one", None, None)],
            }],
        );
        let instance: Arc<dyn LlmProvider> = provider.clone();
        external_owner
            .replace_all(registry.generation(), vec![instance])
            .expect("qcap provider installed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        entered.notified().await;
        let deadline = {
            let current = CatalogProducer::lock(&catalog.inner.current_window);
            let batch = current.as_ref().expect("open window").clone();
            let deadline = CatalogProducer::lock(&batch.progress).deadline;
            deadline
        };

        tokio::time::advance(Duration::from_millis(4750)).await;
        release.notify_one();
        wait_for_window_pending(&catalog, 0).await;
        tokio::time::sleep_until(deadline - Duration::from_millis(1)).await;
        assert!(notices.drain_observer_snapshot().expect("observer stream").is_empty());
        catalog.wait_until_idle().await;
        assert!(Instant::now() < deadline + Duration::from_millis(100));
        let seen = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(seen.len(), 1);
        assert_catalog_refresh_notice(
            &seen[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 1 models updated.",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn drain_seals_and_flushes_reportable_window_once_members_settle() {
        let a = FakeProvider::new(
            "drain-ok",
            [FakeReply::Models(vec![
                model("d-one", None, None),
                model("d-two", None, None),
            ])],
        );
        let b_entered = Arc::new(Notify::new());
        let b_release = Arc::new(Notify::new());
        let b = FakeProvider::new(
            "drain-blocked",
            [FakeReply::Blocked {
                entered: Arc::clone(&b_entered),
                release: Arc::clone(&b_release),
                models: vec![model("d-three", None, None)],
            }],
        );
        let fixture = multi_fixture(vec![
            (Arc::clone(&a), entry(Some(true))),
            (Arc::clone(&b), entry(Some(true))),
        ]);
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        b_entered.notified().await;
        wait_for_window_pending(&fixture.catalog, 1).await;

        let producer = Arc::clone(&fixture.catalog);
        let drain = tokio::spawn(async move { producer.seal_and_drain().await });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!drain.is_finished());
        // Drain seals timers immediately but still waits for accepted members to settle.
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(!drain.is_finished());
        assert!(notices.drain_observer_snapshot().expect("observer stream").is_empty());

        b_release.notify_one();
        tokio::time::timeout(Duration::from_millis(100), drain)
            .await
            .expect("drain flushes without waiting quiet or intake timers")
            .expect("drain join");

        let update_rows = updates.drain_observer_snapshot().expect("observer stream");
        assert_eq!(update_rows.len(), 2);
        let seen = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(seen.len(), 1);
        assert!(update_rows[0].id < seen[0].id && update_rows[1].id < seen[0].id);
        assert_catalog_refresh_notice(
            &seen[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 2 succeeded, 0 failed, 3 models updated.",
        );

        // Nothing is published after producer drain joins.
        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.seal_and_drain().await;
        assert!(notices.drain_observer_snapshot().expect("observer stream").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn producer_cancellation_seals_and_flushes_reportable_window_without_quiet_wait() {
        let ok = FakeProvider::new(
            "cancel-ok",
            [FakeReply::Models(vec![model("c-ok", None, None)])],
        );
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let blocked = FakeProvider::new(
            "cancel-blocked",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("c-blocked", None, None)],
            }],
        );
        let fixture = multi_fixture(vec![
            (Arc::clone(&ok), entry(Some(true))),
            (Arc::clone(&blocked), entry(Some(true))),
        ]);
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        fixture.catalog.schedule_automatic(&fixture.root);
        entered.notified().await;
        wait_for_window_pending(&fixture.catalog, 1).await;
        let before = Instant::now();
        fixture.root.cancel();
        fixture.catalog.wait_until_idle().await;
        assert!(Instant::now().duration_since(before) < AUTOMATIC_QUIET);

        let seen = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(seen.len(), 1);
        assert_catalog_refresh_notice(
            &seen[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 1 models updated.",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn admission_after_elapsed_quiet_seals_under_lock_before_timer_and_flushes_once() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["lq-a".to_string(), "lq-b".to_string()]);
        let a = FakeProvider::with_capability(
            "lq-a",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![model("lqa", None, None)])],
        );
        let a_instance: Arc<dyn LlmProvider> = a.clone();
        external_owner
            .replace_all(registry.generation(), vec![Arc::clone(&a_instance)])
            .expect("lq-a installed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        wait_for_window_pending(&catalog, 0).await;

        // Quiet deadline has already elapsed by clock, without advancing tokio time so the
        // window timer callback has not run and sealed intake yet.
        let window = {
            let current = CatalogProducer::lock(&catalog.inner.current_window);
            current.as_ref().expect("open window").clone()
        };
        {
            let mut progress = CatalogProducer::lock(&window.progress);
            progress.quiet_since = Some(Instant::now() - AUTOMATIC_QUIET);
        }
        assert!(window.is_intake_open());

        let b = FakeProvider::with_capability(
            "lq-b",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![
                model("lqb-one", None, None),
                model("lqb-two", None, None),
            ])],
        );
        let b_instance: Arc<dyn LlmProvider> = b.clone();
        external_owner
            .replace_all(registry.generation(), vec![a_instance, b_instance])
            .expect("lq-b installed");
        catalog.schedule_automatic(&root);
        assert!(!window.is_intake_open());
        catalog.wait_until_idle().await;

        let seen = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(seen.len(), 2, "old window flushed once and new window flushed once");
        assert!(seen.iter().any(|notice| {
            notice.payload.content == "Model catalog refresh: 1 succeeded, 0 failed, 1 models updated."
        }));
        assert!(seen.iter().any(|notice| {
            notice.payload.content == "Model catalog refresh: 1 succeeded, 0 failed, 2 models updated."
        }));
        assert_eq!(a.calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn admission_at_elapsed_five_second_cap_seals_under_lock_before_timer_without_lost_flush() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["cap2-a".to_string(), "cap2-b".to_string()]);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let a = FakeProvider::with_capability(
            "cap2-a",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("ca-one", None, None), model("ca-two", None, None)],
            }],
        );
        let a_instance: Arc<dyn LlmProvider> = a.clone();
        external_owner
            .replace_all(registry.generation(), vec![Arc::clone(&a_instance)])
            .expect("cap2-a installed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        entered.notified().await;
        let window = {
            let current = CatalogProducer::lock(&catalog.inner.current_window);
            current.as_ref().expect("open window").clone()
        };
        // 5 s intake deadline already elapsed, timer callback has not run; member A still pending.
        CatalogProducer::lock(&window.progress).deadline = Instant::now();
        assert!(window.is_intake_open());

        let b = FakeProvider::with_capability(
            "cap2-b",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![
                model("cb-one", None, None),
                model("cb-two", None, None),
                model("cb-three", None, None),
            ])],
        );
        let b_instance: Arc<dyn LlmProvider> = b.clone();
        external_owner
            .replace_all(registry.generation(), vec![a_instance, b_instance])
            .expect("cap2-b installed");
        catalog.schedule_automatic(&root);
        assert!(!window.is_intake_open());

        // B's new window publishes after its quiet period while old member A is still pending.
        let b_notice = tokio::time::timeout(Duration::from_secs(1), notices.recv())
            .await
            .expect("new window summary")
            .expect("new window notice");
        assert_catalog_refresh_notice(
            &b_notice.payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 3 models updated.",
        );
        assert!(!window.is_intake_open());

        release.notify_one();
        catalog.wait_until_idle().await;
        let remaining = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(remaining.len(), 1, "sealed old window flushes its accepted member once");
        assert_catalog_refresh_notice(
            &remaining[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 2 models updated.",
        );
    }

    #[tokio::test(start_paused = true)]
    async fn flight_discovered_twice_while_open_is_counted_in_only_one_window_once() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = FakeProvider::new(
            "double-discover",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("dd-one", None, None), model("dd-two", None, None)],
            }],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(true)));
        let mut notices = fixture
            .root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");
        let provider_dyn: Arc<dyn LlmProvider> = provider.clone();

        let first = fixture.catalog.start_flight(
            "double-discover",
            Arc::clone(&provider_dyn),
            true,
            None,
        );
        let StartFlight::Current(first) = first else {
            panic!("first flight is current");
        };
        assert!(first.leader);
        let second = fixture.catalog.start_flight(
            "double-discover",
            Arc::clone(&provider_dyn),
            true,
            None,
        );
        let StartFlight::Current(second) = second else {
            panic!("second flight joins current flight");
        };
        assert!(!second.leader);

        // Both overlapping passes discover the same physical flight: pending stays one.
        let window_pending = {
            let current = CatalogProducer::lock(&fixture.catalog.inner.current_window);
            let batch = current.as_ref().expect("open window").clone();
            drop(current);
            let pending = CatalogProducer::lock(&batch.progress).pending;
            drop(batch);
            pending
        };
        assert_eq!(window_pending, 1);

        let producer = Arc::clone(&fixture.catalog);
        let scope = fixture.root.clone();
        let leader = tokio::spawn(async move {
            producer
                .run_flight(&scope, "double-discover", provider_dyn, first)
                .await
        });
        entered.notified().await;
        release.notify_one();
        let completion = leader.await.expect("leader joins");
        assert!(matches!(completion.outcome, RefreshOutcome::Updated { count: 2, .. }));
        fixture.catalog.wait_until_idle().await;

        let seen = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(seen.len(), 1);
        assert_catalog_refresh_notice(
            &seen[0].payload,
            ActivityStatus::Succeeded,
            "Model catalog refresh: 1 succeeded, 0 failed, 2 models updated.",
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn automatic_batch_includes_eligible_external_providers() {
        let (root, registry, external_owner, catalog, _guard) = external_fixture(vec![
            "ext-batch-bad".to_string(),
            "ext-batch-explicit".to_string(),
            "ext-batch-ok".to_string(),
        ]);
        let ok = FakeProvider::with_capability(
            "ext-batch-ok",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![
                model("external-one", None, None),
                model("external-two", None, None),
            ])],
        );
        let bad = FakeProvider::with_capability(
            "ext-batch-bad",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Failure],
        );
        let explicit = FakeProvider::with_capability(
            "ext-batch-explicit",
            ModelDiscoveryCapability::ExplicitOnly,
            [FakeReply::Models(vec![model("explicit", None, None)])],
        );
        let ok_instance: Arc<dyn LlmProvider> = ok.clone();
        let bad_instance: Arc<dyn LlmProvider> = bad.clone();
        let explicit_instance: Arc<dyn LlmProvider> = explicit.clone();
        external_owner
            .replace_all(
                registry.generation(),
                vec![ok_instance, bad_instance, explicit_instance],
            )
            .expect("external providers installed");
        catalog.wait_schedule_changed().await;

        let mut updates = root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");
        let mut notices = root
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("notices subscribed");

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;

        assert_eq!(ok.calls.load(Ordering::SeqCst), 1);
        assert_eq!(bad.calls.load(Ordering::SeqCst), 1);
        assert_eq!(explicit.calls.load(Ordering::SeqCst), 0);
        let updates = updates.drain_observer_snapshot().expect("observer stream");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].payload.provider_id, "ext-batch-ok");
        assert_eq!(updates[0].payload.count, 2);
        let notices = notices.drain_observer_snapshot().expect("observer stream");
        assert_eq!(notices.len(), 1);
        assert_catalog_refresh_notice(
            &notices[0].payload,
            ActivityStatus::Partial,
            "Model catalog refresh: 1 succeeded, 1 failed, 2 models updated.",
        );
    }

    #[tokio::test]
    async fn failure_retains_same_identity_rows_without_update_event() {
        let provider = FakeProvider::new(
            "catalog-stale",
            [
                FakeReply::Models(vec![model("cached", None, Some(100))]),
                FakeReply::Failure,
            ],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(false)));
        let mut updates = fixture
            .root
            .event_bus()
            .subscribe(&topics::MODELS_UPDATED, ScopeFilter::All)
            .expect("updates subscribed");

        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-stale"))
            .await
            .expect("initial refresh");
        let first_update = updates.drain_observer_snapshot().expect("observer stream");
        assert_eq!(first_update.len(), 1);
        let previous_generation = first_update[0].payload.generation;

        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-stale"))
            .await
            .expect("failed refresh is represented in status");
        assert!(updates.drain_observer_snapshot().expect("observer stream").is_empty());
        let catalog = &fixture.registry.model_catalog_snapshot().providers[0];
        assert_eq!(catalog.status, ModelCatalogStatus::Stale);
        assert_eq!(catalog.generation, Some(previous_generation));
        assert_eq!(catalog.models[0].id, "cached");
    }

    #[tokio::test]
    async fn concurrent_refreshes_share_one_flight() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = FakeProvider::new(
            "catalog-flight",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("one", None, None)],
            }],
        );
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(false)));
        let registry = Arc::clone(&fixture.registry);
        let scope = fixture.root.clone();
        let first = tokio::spawn(async move {
            registry
                .refresh_model_catalog(&scope, Some("catalog-flight"))
                .await
        });
        entered.notified().await;

        let registry = Arc::clone(&fixture.registry);
        let scope = fixture.root.clone();
        let second = tokio::spawn(async move {
            registry
                .refresh_model_catalog(&scope, Some("catalog-flight"))
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        release.notify_one();
        first.await.expect("first join").expect("first refresh");
        second.await.expect("second join").expect("second refresh");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn explicit_refresh_keeps_terminal_rows_during_overlapping_provider_refresh() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let selected = FakeProvider::new(
            "catalog-race-a",
            [
                FakeReply::Models(vec![model("cached", None, None)]),
                FakeReply::Failure,
                FakeReply::Models(vec![model("fresh", None, None)]),
            ],
        );
        let waiting = FakeProvider::new(
            "catalog-race-b",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("waiting", None, None)],
            }],
        );
        let fixture = plain_fixture(Arc::clone(&selected), entry(Some(false)));
        let selected_instance: Arc<dyn LlmProvider> = selected.clone();
        let waiting_instance: Arc<dyn LlmProvider> = waiting.clone();
        fixture
            .configured_owner
            .replace_all(fixture.registry.generation(), vec![
                Arc::clone(&selected_instance),
                Arc::clone(&waiting_instance),
            ])
            .expect("providers installed");
        let config = entry(Some(false));
        fixture.catalog.bind(vec![
            CatalogProviderBinding::new(
                selected_instance,
                discovery_handle(&selected),
                &config,
            ),
            CatalogProviderBinding::new(
                waiting_instance,
                discovery_handle(&waiting),
                &config,
            ),
        ]);
        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-race-a"))
            .await
            .expect("initial cache refresh");

        let producer = Arc::clone(&fixture.catalog);
        let scope = fixture.root.clone();
        let aggregate = tokio::spawn(async move {
            producer.refresh(&scope, None).await
        });
        entered.notified().await;

        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-race-a"))
            .await
            .expect("overlapping provider refresh");
        release.notify_one();

        let aggregate = aggregate
            .await
            .expect("aggregate refresh join")
            .expect("aggregate refresh");
        let aggregate_a = aggregate
            .providers
            .iter()
            .find(|provider| provider.provider_id == "catalog-race-a")
            .expect("selected provider result");
        assert_eq!(aggregate_a.status, ModelCatalogStatus::Stale);
        assert_eq!(aggregate_a.models[0].id, "cached");

        let current_a = fixture
            .registry
            .model_catalog_snapshot()
            .providers
            .into_iter()
            .find(|provider| provider.provider_id == "catalog-race-a")
            .expect("current provider snapshot");
        assert_eq!(current_a.status, ModelCatalogStatus::Available);
        assert_eq!(current_a.models[0].id, "fresh");
    }

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    #[tokio::test]
    async fn credential_rotation_discards_an_in_flight_result() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = FakeProvider::new(
            "catalog-credential",
            [FakeReply::Blocked {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                models: vec![model("old-credential", None, None)],
            }],
        );
        provider.set_credential(Some("first-secret"));
        let fixture = fixture(Arc::clone(&provider), entry(Some(false)));
        let registry = Arc::clone(&fixture.registry);
        let scope = fixture.root.clone();
        let refresh = tokio::spawn(async move {
            registry
                .refresh_model_catalog(&scope, Some("catalog-credential"))
                .await
        });
        entered.notified().await;
        provider.set_credential(Some("second-secret"));
        release.notify_one();
        refresh.await.expect("refresh join").expect("refresh completes");
        let snapshot = fixture.registry.model_catalog_snapshot();
        assert!(snapshot.providers[0].models.is_empty());
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::Unsupported);
    }

    #[cfg(any(feature = "openai", feature = "anthropic", feature = "openai-compat"))]
    #[tokio::test]
    async fn credential_rotation_invalidates_published_rows_on_snapshot() {
        let provider = FakeProvider::new(
            "catalog-credential-snapshot",
            [FakeReply::Models(vec![model("old-credential", None, None)])],
        );
        provider.set_credential(Some("first-secret"));
        let fixture = fixture(Arc::clone(&provider), entry(Some(false)));
        fixture
            .registry
            .refresh_model_catalog(&fixture.root, Some("catalog-credential-snapshot"))
            .await
            .expect("initial refresh");
        assert_eq!(
            fixture.registry.model_catalog_snapshot().providers[0].models[0].id,
            "old-credential"
        );

        provider.set_credential(Some("second-secret"));
        let snapshot = fixture.registry.model_catalog_snapshot();
        assert!(snapshot.providers[0].models.is_empty());
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::Unsupported);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }


    #[tokio::test]
    async fn manual_fields_override_remote_values_and_both_lists_are_sorted() {
        let mut manual_entry = entry(Some(true));
        manual_entry.models = vec![ProviderModelInfo {
            id: "z-model".to_string(),
            display_name: Some("Configured".to_string()),
            context_window: Some(20),
            max_output_tokens: None,
            thinking_levels: Some(vec![ThinkingLevel::High]),
            vision: Some(false),
            tool_calling: None,
        }];
        let mut empty_manual = model("empty-model", Some("Configured empty"), None);
        empty_manual.thinking_levels = Some(Vec::new());
        manual_entry.models.push(empty_manual);
        let mut remote_z = model("z-model", Some("Remote"), Some(10));
        remote_z.thinking_levels = Some(vec![ThinkingLevel::Low]);
        let mut remote_empty = model("empty-model", Some("Remote empty"), None);
        remote_empty.thinking_levels = Some(vec![ThinkingLevel::Medium]);
        let provider = FakeProvider::new(
            "manual",
            [FakeReply::Models(vec![
                remote_z,
                remote_empty,
                model("a-model", None, None),
            ])],
        );
        let fixture = plain_fixture(Arc::clone(&provider), manual_entry);
        let manual_provider: Arc<dyn rcode_protocol::LlmProvider> = provider;
        let extra_provider: Arc<dyn rcode_protocol::LlmProvider> =
            FakeProvider::new("a-provider", []);
        fixture
            .configured_owner
            .replace_all(fixture.registry.generation(), vec![manual_provider, extra_provider])
            .expect("providers replaced");
        fixture.catalog.schedule_automatic(&fixture.root);
        fixture.catalog.wait_until_idle().await;

        let snapshot = fixture.registry.model_catalog_snapshot();
        assert_eq!(snapshot.providers[0].provider_id, "a-provider");
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::Unsupported);
        assert_eq!(snapshot.providers[1].provider_id, "manual");
        let models = &snapshot.providers[1].models;
        assert_eq!(models[0].id, "a-model");
        assert_eq!(models[1].id, "empty-model");
        assert_eq!(models[1].display_name.as_deref(), Some("Configured empty"));
        assert_eq!(models[1].thinking_levels, Some(vec![]));
        assert_eq!(models[2].id, "z-model");
        assert_eq!(models[2].display_name.as_deref(), Some("Configured"));
        assert_eq!(models[2].context_window, Some(20));
        assert_eq!(models[2].thinking_levels, Some(vec![ThinkingLevel::High]));
        assert_eq!(models[2].vision, Some(false));
    }
    #[tokio::test]
    async fn manual_only_binding_notifies_watchers_but_noop_snapshot_does_not() {
        let provider = FakeProvider::new("catalog-watch", []);
        let fixture = plain_fixture(Arc::clone(&provider), entry(Some(false)));
        let notifications = Arc::new(AtomicUsize::new(0));
        let callback_count = Arc::clone(&notifications);
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            callback_count.fetch_add(1, Ordering::SeqCst);
        });
        fixture.registry.watch_model_catalog(&wake);
        let before_bind = notifications.load(Ordering::SeqCst);

        let mut manual_entry = entry(Some(false));
        manual_entry.models = vec![model("manual", Some("Configured"), None)];
        let provider_instance: Arc<dyn LlmProvider> = provider.clone();
        fixture.catalog.bind(vec![CatalogProviderBinding::new(
            provider_instance,
            discovery_handle(&provider),
            &manual_entry,
        )]);
        assert_eq!(notifications.load(Ordering::SeqCst), before_bind + 1);

        let snapshot = fixture.registry.model_catalog_snapshot();
        assert_eq!(snapshot.providers[0].status, ModelCatalogStatus::ManualOnly);
        assert_eq!(snapshot.providers[0].models[0].id, "manual");
        assert_eq!(notifications.load(Ordering::SeqCst), before_bind + 1);
    }

    fn external_fixture(
        ids: Vec<String>,
    ) -> (
        Scope,
        Arc<ProviderRegistry>,
        rcode_protocol::ProviderOwner,
        Arc<CatalogProducer>,
        RegistryWatchGuard,
    ) {
        let root = Scope::new_root(ConfigDocument::new());
        let registry = Arc::new(ProviderRegistry::new(&root));
        let configured_owner = registry
            .claim_owner("configured", rcode_protocol::ProviderDeclaration::fixed(vec![]))
            .expect("configured owner");
        let external_owner = registry
            .claim_owner("external", rcode_protocol::ProviderDeclaration::fixed(ids))
            .expect("external owner");
        registry.publish_initial().expect("declarations published");
        let catalog = Arc::new(CatalogProducer::new(root.clone(), Arc::clone(&registry)));
        let producer: Arc<dyn ModelCatalogProducer> = catalog.clone();
        configured_owner
            .install_catalog(Arc::downgrade(&producer))
            .expect("catalog installed");
        let guard = catalog.watch_registry();
        (root, registry, external_owner, catalog, guard)
    }

    #[tokio::test(start_paused = true)]
    async fn external_auto_discover_provider_refreshes_on_startup_activation_replacement_and_prunes_on_removal() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["ext-auto".to_string()]);
        assert!(catalog.next_automatic_deadline().is_none());

        let first = FakeProvider::with_capability(
            "ext-auto",
            ModelDiscoveryCapability::AutoDiscover,
            [
                FakeReply::Models(vec![model("v1", Some("V1"), None)]),
                FakeReply::Models(vec![model("v1-periodic", Some("V1P"), None)]),
            ],
        );
        let first_dyn: Arc<dyn LlmProvider> = first.clone();
        external_owner
            .replace_all(registry.generation(), vec![first_dyn])
            .expect("activate external auto provider");
        catalog.wait_schedule_changed().await;

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert_eq!(first.calls.load(Ordering::SeqCst), 1);
        let snap = registry.model_catalog_snapshot();
        assert_eq!(snap.providers.len(), 1);
        assert_eq!(snap.providers[0].status, ModelCatalogStatus::Available);
        assert_eq!(snap.providers[0].models[0].id, "v1");
        assert!(catalog.next_automatic_deadline().is_some());

        tokio::time::advance(CACHE_TTL).await;
        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert_eq!(first.calls.load(Ordering::SeqCst), 2);
        let snap = registry.model_catalog_snapshot();
        assert_eq!(snap.providers[0].models[0].id, "v1-periodic");

        let second = FakeProvider::with_capability(
            "ext-auto",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Models(vec![model("v2", Some("V2"), None)])],
        );
        let second_dyn: Arc<dyn LlmProvider> = second.clone();
        external_owner
            .replace_all(registry.generation(), vec![second_dyn])
            .expect("replace external auto provider");
        catalog.wait_schedule_changed().await;

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert_eq!(second.calls.load(Ordering::SeqCst), 1);
        let snap = registry.model_catalog_snapshot();
        assert_eq!(snap.providers[0].status, ModelCatalogStatus::Available);
        assert_eq!(snap.providers[0].models[0].id, "v2");

        external_owner
            .replace_all(registry.generation(), vec![])
            .expect("remove external auto provider");
        catalog.wait_schedule_changed().await;

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert!(registry.model_catalog_snapshot().providers.is_empty());
        assert!(catalog.next_automatic_deadline().is_none());
        assert!(CatalogProducer::lock(&catalog.inner.state).providers.is_empty());
    }

    #[tokio::test]
    async fn external_explicit_only_and_unsupported_providers_skip_automatic_but_allow_explicit_refresh() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["ext-explicit".to_string(), "ext-legacy".to_string()]);
        let explicit = FakeProvider::with_capability(
            "ext-explicit",
            ModelDiscoveryCapability::ExplicitOnly,
            [FakeReply::Models(vec![model("m-explicit", None, None)])],
        );
        let legacy = FakeProvider::with_capability(
            "ext-legacy",
            ModelDiscoveryCapability::Unsupported,
            [FakeReply::Models(vec![model("m-legacy", None, None)])],
        );
        let explicit_dyn: Arc<dyn LlmProvider> = explicit.clone();
        let legacy_dyn: Arc<dyn LlmProvider> = legacy.clone();
        external_owner
            .replace_all(registry.generation(), vec![explicit_dyn, legacy_dyn])
            .expect("activate external providers");
        catalog.wait_schedule_changed().await;

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert_eq!(explicit.calls.load(Ordering::SeqCst), 0);
        assert_eq!(legacy.calls.load(Ordering::SeqCst), 0);
        assert!(catalog.next_automatic_deadline().is_none());

        let refreshed = registry
            .refresh_model_catalog(&root, None)
            .await
            .expect("explicit refresh");
        assert_eq!(explicit.calls.load(Ordering::SeqCst), 1);
        assert_eq!(legacy.calls.load(Ordering::SeqCst), 1);
        assert_eq!(refreshed.providers.len(), 2);
        assert!(refreshed
            .providers
            .iter()
            .all(|row| row.status == ModelCatalogStatus::Available));
    }

    #[tokio::test]
    async fn external_auto_discover_returning_none_stops_retrying() {
        let (root, registry, external_owner, catalog, _guard) =
            external_fixture(vec!["ext-none".to_string()]);
        let provider = FakeProvider::with_capability(
            "ext-none",
            ModelDiscoveryCapability::AutoDiscover,
            [FakeReply::Unsupported],
        );
        let provider_dyn: Arc<dyn LlmProvider> = provider.clone();
        external_owner
            .replace_all(registry.generation(), vec![provider_dyn])
            .expect("activate external provider");
        catalog.wait_schedule_changed().await;

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            registry.model_catalog_snapshot().providers[0].status,
            ModelCatalogStatus::Unsupported
        );
        assert!(catalog.next_automatic_deadline().is_none());

        catalog.schedule_automatic(&root);
        catalog.wait_until_idle().await;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn self_notification_does_not_retrigger_registry_watch_loop() {
        let (_root, registry, _external_owner, catalog, _guard) =
            external_fixture(vec![]);
        let external_notifications = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&external_notifications);
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        });
        registry.watch_model_catalog(&wake);

        catalog.notify_catalog_changed();
        assert_eq!(external_notifications.load(Ordering::SeqCst), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), catalog.wait_schedule_changed())
                .await
                .is_err(),
            "self-notification must not wake catalog schedule_changed"
        );
    }
}
