//! Versioned configuration store, restart registry, observers, atomic reload, hooks/events.
//! Spec: CORE-API-07, CORE-API-08, CTR-EVT-02, CTR-HOOK-02, CORE-INV-05..08, CORE-INV-10
use crate::error::{CoreError, CoreResult};
use crate::keys::{DeliveryMode, EventTopic, HookErrorPolicy, HookKey, HookOutcome};
use crate::scope::Scope;
use crate::util::{lock_or_recover, now_ms};
use serde::de::DeserializeOwned;
use std::collections::{btree_map::Entry, BTreeMap};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use tokio::sync::{watch, Mutex};
pub type ConfigValue = serde_json::Value;
pub type ConfigDocument = serde_json::Map<String, serde_json::Value>;
/// Non-empty object-key segment path (`CORE-API-07`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
#[serde(transparent)]
pub struct ConfigPath(Vec<String>);
impl ConfigPath {
    pub fn new<I, S>(segments: I) -> CoreResult<Self>
    where I: IntoIterator<Item = S>, S: AsRef<str> {
        let segments: Vec<String> = segments.into_iter().map(|s| s.as_ref().to_string()).collect();
        if segments.is_empty() {
            return Err(CoreError::Config("config path must not be empty".to_string()));
        }
        if segments.iter().any(|segment| segment.is_empty()) {
            return Err(CoreError::Config("config path segments must not be empty".to_string()));
        }
        Ok(Self(segments))
    }
    pub fn segments(&self) -> &[String] { &self.0 }
}
/// Pure path-local comparator: `(active, desired, path) -> equivalent?` (`CORE-API-07`, `CORE-INV-07`).
pub type ConfigComparator = fn(&ConfigDocument, &ConfigDocument, &ConfigPath) -> CoreResult<bool>;
const CONFIG_SOURCE: &str = "rcode-core";
#[derive(Clone)]
pub struct ConfigSnapshot {
    pub version: u64, pub updated_at_ms: u64, document: ConfigDocument,
}
impl fmt::Debug for ConfigSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigSnapshot").field("version", &self.version)
            .field("updated_at_ms", &self.updated_at_ms).finish()
    }
}
impl ConfigSnapshot {
    fn new(version: u64, document: ConfigDocument) -> Self {
        Self { version, updated_at_ms: now_ms(), document }
    }
    pub fn version(&self) -> u64 { self.version }
    /// Constructs a detached immutable snapshot from an already-merged raw document
    /// without creating, registering or mutating any `ConfigStore` (`CORE-API-07`).
    pub fn detached(document: ConfigDocument, version: u64, updated_at_ms: u64) -> Arc<ConfigSnapshot> {
        Arc::new(Self { version, updated_at_ms, document })
    }
    pub fn document(&self) -> &ConfigDocument { &self.document }
    pub fn section<T: DeserializeOwned>(&self, namespace: &str) -> CoreResult<Option<T>> {
        self.document.get(namespace).map(|value| {
            serde_json::from_value(value.clone()).map_err(|error| {
                CoreError::Config(format!("invalid configuration section '{namespace}': {error}"))
            })
        }).transpose()
    }
    pub fn section_or_default<T: DeserializeOwned + Default>(&self, namespace: &str) -> CoreResult<T> {
        Ok(self.section(namespace)?.unwrap_or_default())
    }
    pub fn raw_section(&self, namespace: &str) -> Option<&serde_json::Value> {
        self.document.get(namespace)
    }
}
/// Structured, value-free configuration validation diagnostic (`CORE-API-07`, `CTR-API-05`).
/// Public text derives only from these static labels and never from raw values or errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigDiagnostic {
    owner: &'static str,
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
    stable_ids: Vec<String>,
}
impl ConfigDiagnostic {
    /// `field` is the narrowest public static field or rule label; empty means an owner-level rule.
    pub const fn new(owner: &'static str, field: &'static str, code: &'static str, guidance: &'static str) -> Self {
        Self { owner, field, code, guidance, stable_ids: Vec::new() }
    }
    /// Attaches optional trusted static graph/comparator identifiers, stored sorted and deduplicated.
    pub fn with_stable_ids<I: IntoIterator<Item = String>>(mut self, ids: I) -> Self {
        self.stable_ids = ids.into_iter().collect();
        self.stable_ids.sort();
        self.stable_ids.dedup();
        self
    }
    pub const fn owner(&self) -> &'static str { self.owner }
    pub const fn field(&self) -> &'static str { self.field }
    pub const fn code(&self) -> &'static str { self.code }
    pub const fn guidance(&self) -> &'static str { self.guidance }
    pub fn stable_ids(&self) -> &[String] { &self.stable_ids }
}
impl fmt::Display for ConfigDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.field.is_empty() {
            write!(f, "{}: {}", self.owner, self.guidance)?;
        } else {
            write!(f, "{}.{}: {}", self.owner, self.field, self.guidance)?;
        }
        if !self.stable_ids.is_empty() {
            write!(f, " (ids: {})", self.stable_ids.join(", "))?;
        }
        Ok(())
    }
}
#[derive(Clone)]
pub struct ConfigValidationPayload {
    pub current: Arc<ConfigSnapshot>, pub candidate: Arc<ConfigSnapshot>,
    pub changed_sections: Vec<String>, pub rejection_reason: Option<ConfigDiagnostic>,
}
impl fmt::Debug for ConfigValidationPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigValidationPayload").field("current", &self.current)
            .field("candidate", &self.candidate).field("changed_sections", &self.changed_sections)
            .field("rejection_reason", &self.rejection_reason.is_some()).finish()
    }
}
#[derive(Debug, Clone)]
pub struct ConfigReloadedEvent {
    pub previous_version: u64, pub new_version: u64, pub changed_sections: Vec<String>,
}
#[derive(Debug, Clone)]
pub struct ConfigReloadFailedEvent { pub active_version: u64, pub reason: String }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRestartRequiredEvent { pub version: u64, pub pending_paths: Vec<ConfigPath> }
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConfigReloadStatus { Applied, Partial, Unchanged }
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ConfigReloadOutcome {
    pub status: ConfigReloadStatus, pub version: u64, pub pending_paths: Vec<ConfigPath>,
}
#[derive(Debug, Clone)]
pub struct InterruptSignalPayload { pub count: u64, pub handled_by: Option<String> }
pub const HOOK_CONFIG_VALIDATE: HookKey<ConfigValidationPayload> =
    HookKey::new("config.validate", HookErrorPolicy::FailFast);
pub const TOPIC_CONFIG_RELOADED: EventTopic<ConfigReloadedEvent> =
    EventTopic::new("config.reloaded", DeliveryMode::Broadcast);
pub const TOPIC_CONFIG_RELOAD_FAILED: EventTopic<ConfigReloadFailedEvent> =
    EventTopic::new("config.reload.failed", DeliveryMode::Broadcast);
pub const TOPIC_CONFIG_RESTART_REQUIRED: EventTopic<ConfigRestartRequiredEvent> =
    EventTopic::new("config.restart_required", DeliveryMode::Broadcast);
pub const HOOK_SIGNAL_INTERRUPT: HookKey<InterruptSignalPayload> =
    HookKey::new("signal.interrupt", HookErrorPolicy::FailFast);
#[async_trait::async_trait]
pub trait ConfigReloader: Send + Sync {
    async fn reload_now(&self) -> CoreResult<ConfigReloadOutcome>;
}
const EXACT_COMPARATOR_ID: &str = "core.exact";
#[derive(Clone, Copy)]
struct RegisteredComparator { id: &'static str, compare: ConfigComparator }
#[derive(Clone)]
struct RegisteredObserver {
    id: &'static str, callback: Arc<dyn Fn(&ConfigSnapshot, &ConfigSnapshot) + Send + Sync>,
}
#[derive(Default)]
struct StartupRegistry {
    frozen: bool, paths: BTreeMap<ConfigPath, RegisteredComparator>, observers: Vec<RegisteredObserver>,
}
fn exact_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(value_at(active, path.segments()) == value_at(desired, path.segments()))
}
struct ConfigStoreInner {
    active: watch::Sender<Arc<ConfigSnapshot>>, reload: Mutex<()>, registry: StdMutex<StartupRegistry>,
    pending: StdMutex<Vec<ConfigPath>>, gate: StdRwLock<()>, terminal: StdMutex<Option<(&'static str, u64)>>,
}
/// Shared startup/reload validation dispatch: the only path from `HOOK_CONFIG_VALIDATE` to a
/// rejection, discarding raw hook errors and mapping missing diagnostics to a contract failure.
pub(crate) async fn validate_config_candidate(
    scope: &Scope,
    current: &Arc<ConfigSnapshot>,
    candidate: &Arc<ConfigSnapshot>,
) -> Result<Vec<String>, ConfigDiagnostic> {
    let changed_sections = changed_sections(current.document(), candidate.document());
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(current), candidate: Arc::clone(candidate),
        changed_sections: changed_sections.clone(), rejection_reason: None,
    };
    match scope.hooks().trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload).await {
        Ok(HookOutcome::Continue) => Ok(changed_sections),
        Ok(HookOutcome::ShortCircuit) => Err(payload.rejection_reason
            .unwrap_or_else(missing_diagnostic_failure)),
        Err(_) => Err(validator_hook_failure()),
    }
}
fn missing_diagnostic_failure() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        "rcode-core",
        "config.validate",
        "missing_diagnostic",
        "validator rejected without setting rejection_reason; fix the validator implementation",
    )
}
fn validator_hook_failure() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        "rcode-core",
        "config.validate",
        "validator_error",
        "validator returned an error instead of rejecting in the payload; fix the validator implementation",
    )
}
fn comparator_failure(comparator_id: &'static str, path: &ConfigPath) -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        "rcode-core",
        "restart_required",
        "comparator_failed",
        "restart-required comparator failed; check that its implementation is pure and value-free",
    )
    .with_stable_ids([comparator_id.to_string(), path.segments().join(".")])
}
#[derive(Clone)]
pub struct ConfigStore {
    inner: Arc<ConfigStoreInner>,
}
/// Opaque authority bound to one fresh `ConfigStore`; not obtainable from an existing store (`CORE-API-07`).
#[derive(Clone)]
pub struct ConfigSourceAuthority {
    store: Arc<ConfigStoreInner>,
}
impl ConfigSourceAuthority {
    fn ensure_bound_to(&self, scope: &Scope) -> CoreResult<()> {
        if Arc::ptr_eq(&self.store, &scope.config_store().inner) {
            Ok(())
        } else {
            Err(CoreError::Config(
                "configuration source authority is bound to a different config store".to_string(),
            ))
        }
    }

    /// Startup-only replacement of the initial document; silent, version-preserving, and
    /// rejected with `ConfigStoreStartupClosed` after freeze.
    pub fn replace_initial(&self, scope: &Scope, merged: ConfigDocument) -> CoreResult<()> {
        self.ensure_bound_to(scope)?;
        let store = scope.config_store();
        let registry = lock_or_recover(&store.inner.registry);
        if registry.frozen {
            return Err(CoreError::ConfigStoreStartupClosed { operation: "replace_initial" });
        }
        let version = store.current().version;
        store.inner.active.send_replace(Arc::new(ConfigSnapshot::new(version, merged)));
        drop(registry);
        Ok(())
    }

    /// Atomically reloads configuration under the reload mutex, deriving the effective
    /// candidate and pending paths from registered restart-required comparators.
    pub async fn propose_reload(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<ConfigReloadOutcome> {
        self.propose_reload_with_snapshot(scope, desired)
            .await
            .map(|(outcome, _, _)| outcome)
    }

    /// Same transaction; returns the exact active snapshot selected inside it plus the exact
    /// sorted pre-reversion comparator differences (including overlapping markers).
    pub async fn propose_reload_with_snapshot(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<(ConfigReloadOutcome, Arc<ConfigSnapshot>, Vec<ConfigPath>)> {
        self.ensure_bound_to(scope)?;
        scope.config_store().submit(scope, desired).await
    }
}
impl ConfigStore {
    /// Creates a startup-open store at version `1` (`CORE-API-07`).
    pub fn new(initial: ConfigDocument) -> Self {
        let (active, _) = watch::channel(Arc::new(ConfigSnapshot::new(1, initial)));
        Self { inner: Arc::new(ConfigStoreInner {
            active, reload: Mutex::new(()), registry: StdMutex::new(StartupRegistry::default()),
            pending: StdMutex::new(Vec::new()), gate: StdRwLock::new(()), terminal: StdMutex::new(None),
        }) }
    }
    pub(crate) fn new_with_source_authority(initial: ConfigDocument) -> (Self, ConfigSourceAuthority) {
        let store = Self::new(initial);
        let authority = ConfigSourceAuthority { store: Arc::clone(&store.inner) };
        (store, authority)
    }
    pub fn current(&self) -> Arc<ConfigSnapshot> {
        Arc::clone(&self.inner.active.borrow())
    }
    pub fn subscribe(&self) -> watch::Receiver<Arc<ConfigSnapshot>> {
        self.inner.active.subscribe()
    }
    /// Declares a restart-required value path with the built-in `core.exact` raw-JSON comparator
    /// while startup is open; exact duplicates are idempotent (`CORE-API-07`).
    pub fn declare_restart_required(&self, path: ConfigPath) -> CoreResult<()> {
        self.declare(path, EXACT_COMPARATOR_ID, exact_comparator, "declare_restart_required")
    }
    /// Declares a restart-required value path with a pure semantic comparator and its stable,
    /// non-empty ID. Duplicate `(path, ID)` pairs retain the first comparator; a different ID for
    /// the same path, or an empty ID, is rejected without changing the registry (`CORE-INV-07`).
    pub fn declare_restart_required_with_comparator(
        &self,
        path: ConfigPath,
        comparator_id: &'static str,
        comparator: ConfigComparator,
    ) -> CoreResult<()> {
        self.declare(
            path,
            comparator_id,
            comparator,
            "declare_restart_required_with_comparator",
        )
    }
    fn declare(
        &self,
        path: ConfigPath,
        comparator_id: &'static str,
        comparator: ConfigComparator,
        operation: &'static str,
    ) -> CoreResult<()> {
        let mut registry = lock_or_recover(&self.inner.registry);
        if registry.frozen {
            return Err(CoreError::ConfigStoreStartupClosed { operation });
        }
        if comparator_id.is_empty() {
            return Err(CoreError::Config(
                "restart-required comparator ID must not be empty".to_string(),
            ));
        }
        match registry.paths.entry(path) {
            Entry::Occupied(entry) if entry.get().id == comparator_id => Ok(()),
            Entry::Occupied(entry) => Err(CoreError::Config(format!(
                "restart-required path '{}' already uses comparator '{}'",
                entry.key().segments().join("."),
                entry.get().id
            ))),
            Entry::Vacant(entry) => {
                entry.insert(RegisteredComparator { id: comparator_id, compare: comparator });
                Ok(())
            }
        }
    }
    /// Freezes the restart registry and marks the store reload-ready. Idempotent and irreversible.
    pub fn freeze_startup(&self) -> CoreResult<()> {
        lock_or_recover(&self.inner.registry).frozen = true;
        Ok(())
    }
    /// Whether startup has been frozen and reload is available.
    pub fn is_startup_frozen(&self) -> bool {
        lock_or_recover(&self.inner.registry).frozen
    }
    /// Complete registered restart-required path set, sorted and deduplicated.
    pub fn restart_required_paths(&self) -> Vec<ConfigPath> {
        lock_or_recover(&self.inner.registry).paths.keys().cloned().collect()
    }
    /// Complete pending restart-required path set, sorted; empty before freeze and after reverts.
    pub fn pending_restart_paths(&self) -> Vec<ConfigPath> {
        lock_or_recover(&self.inner.pending).clone()
    }
    /// Registers a synchronous post-commit observer while startup is open (`CORE-INV-08`).
    pub fn register_observer<F>(&self, observer_id: &'static str, observer: F) -> CoreResult<()>
    where
        F: Fn(&ConfigSnapshot, &ConfigSnapshot) + Send + Sync + 'static,
    {
        let mut registry = lock_or_recover(&self.inner.registry);
        if registry.frozen {
            return Err(CoreError::ConfigStoreStartupClosed { operation: "register_observer" });
        }
        if observer_id.trim().is_empty() {
            return Err(CoreError::Config("config observer ID must not be empty".to_string()));
        }
        if registry.observers.iter().any(|registered| registered.id == observer_id) {
            return Err(CoreError::Config(format!("duplicate config observer ID: {observer_id}")));
        }
        registry
            .observers
            .push(RegisteredObserver { id: observer_id, callback: Arc::new(observer) });
        Ok(())
    }
    /// Runs a short synchronous closure while excluding an effective commit (`CORE-INV-08`).
    pub fn admit<T>(&self, admission: impl FnOnce(&ConfigSnapshot) -> T) -> CoreResult<T> {
        let _gate = self.inner.gate.read().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(error) = self.terminal_error() {
            return Err(error);
        }
        let snapshot = self.current();
        Ok(admission(&snapshot))
    }
    /// Runs a short synchronous fallible closure while excluding an entire reload transaction,
    /// including asynchronous validation (`CORE-INV-10`). Rejects a terminal store with its
    /// latched error before invoking `guard`; ordinary snapshot reads stay lock-independent.
    pub async fn with_reload_guard<T>(
        &self,
        guard: impl FnOnce(&ConfigSnapshot) -> CoreResult<T> + Send,
    ) -> CoreResult<T> {
        let _serialized = self.inner.reload.lock().await;
        if let Some(error) = self.terminal_error() {
            return Err(error);
        }
        let snapshot = self.current();
        guard(&snapshot)
    }
    /// Terminal latch set by a panicking commit observer (`CORE-INV-08`).
    pub fn terminal_error(&self) -> Option<CoreError> {
        let latch = *lock_or_recover(&self.inner.terminal);
        latch
            .map(|(observer_id, version)| CoreError::ConfigObserverPanicked { observer_id, version })
    }
    async fn submit(&self, scope: &Scope, desired: ConfigDocument)
        -> CoreResult<(ConfigReloadOutcome, Arc<ConfigSnapshot>, Vec<ConfigPath>)> {
        let _serialized = self.inner.reload.lock().await;
        if let Some(error) = self.terminal_error() { return Err(error); }
        let registered = {
            let registry = lock_or_recover(&self.inner.registry);
            if !registry.frozen { return Err(CoreError::ConfigStoreNotReady); }
            registry.paths.clone()
        };
        let current = self.current();
        let previous_pending = self.pending_restart_paths();
        let desired = Arc::new(ConfigSnapshot::new(current.version + 1, desired));
        let desired_sections = match validate_config_candidate(scope, &current, &desired).await {
            Ok(sections) => sections,
            Err(reason) => return self.reject(scope, current.version, reason).await,
        };
        let comparator_differences = match evaluate_comparators(current.document(), desired.document(), &registered) {
            Ok(paths) => paths,
            Err(reason) => return self.reject(scope, current.version, reason).await,
        };
        let (effective, changed_sections) = if comparator_differences.is_empty() {
            (Arc::clone(&desired), desired_sections)
        } else {
            let document = revert_pending(desired.document(), current.document(), &comparator_differences);
            if &document == desired.document() {
                (Arc::clone(&desired), desired_sections)
            } else {
                let candidate = Arc::new(ConfigSnapshot::new(desired.version, document));
                match validate_config_candidate(scope, &current, &candidate).await {
                    Ok(sections) => (candidate, sections),
                    Err(reason) => return self.reject(scope, current.version, reason).await,
                }
            }
        };
        let pending = match evaluate_comparators(effective.document(), desired.document(), &registered) {
            Ok(paths) => paths,
            Err(reason) => return self.reject(scope, current.version, reason).await,
        };
        let pending_changed = previous_pending != pending;
        let effective_changed = effective.document() != current.document();
        let version = if effective_changed { desired.version } else { current.version };
        let snapshot = if effective_changed { Arc::clone(&effective) } else { Arc::clone(&current) };
        let mut panicked = None;
        if effective_changed {
            let observers = lock_or_recover(&self.inner.registry).observers.clone();
            let gate = self.inner.gate.write().unwrap_or_else(|poisoned| poisoned.into_inner());
            self.inner.active.send_replace(Arc::clone(&effective));
            *lock_or_recover(&self.inner.pending) = pending.clone();
            for observer in &observers {
                let call = AssertUnwindSafe(|| (observer.callback.as_ref())(&current, &effective));
                if std::panic::catch_unwind(call).is_err() {
                    // Drop the panic payload; terminal latch records only ID/version.
                    *lock_or_recover(&self.inner.terminal) = Some((observer.id, version));
                    scope.request_forced_shutdown();
                    panicked = Some((observer.id, version));
                    break;
                }
            }
            drop(gate);
            self.publish(scope, &TOPIC_CONFIG_RELOADED, ConfigReloadedEvent {
                previous_version: current.version, new_version: version, changed_sections,
            }).await;
        } else {
            *lock_or_recover(&self.inner.pending) = pending.clone();
        }
        if pending_changed {
            self.publish(scope, &TOPIC_CONFIG_RESTART_REQUIRED,
                ConfigRestartRequiredEvent { version, pending_paths: pending.clone() }).await;
        }
        if let Some((observer_id, version)) = panicked {
            return Err(CoreError::ConfigObserverPanicked { observer_id, version });
        }
        let status = match (effective_changed, pending.is_empty()) {
            (_, false) => ConfigReloadStatus::Partial,
            (true, true) => ConfigReloadStatus::Applied,
            (false, true) => ConfigReloadStatus::Unchanged,
        };
        Ok((ConfigReloadOutcome { status, version, pending_paths: pending }, snapshot, comparator_differences))
    }
    async fn reject<T>(
        &self,
        scope: &Scope,
        active_version: u64,
        reason: ConfigDiagnostic,
    ) -> CoreResult<T> {
        self.publish(
            scope,
            &TOPIC_CONFIG_RELOAD_FAILED,
            ConfigReloadFailedEvent { active_version, reason: reason.to_string() },
        )
        .await;
        Err(CoreError::ConfigReloadRejected { reason })
    }
    async fn publish<T: Send + Sync + 'static>(
        &self,
        scope: &Scope,
        topic: &EventTopic<T>,
        payload: T,
    ) {
        if let Err(error) = scope.event_bus().publish(topic, scope, CONFIG_SOURCE, None, payload).await
        {
            tracing::warn!(
                topic = topic.name(),
                error = %error.diagnostic(),
                "failed to publish configuration event"
            );
        }
    }
}
/// Returns the sorted registered paths whose values are comparator-non-equivalent, or a
/// value-free invocation error naming only the path and comparator ID (`CORE-INV-05`,
/// `CORE-INV-07`).
fn evaluate_comparators(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    registered: &BTreeMap<ConfigPath, RegisteredComparator>,
) -> Result<Vec<ConfigPath>, ConfigDiagnostic> {
    let mut pending = Vec::new();
    for (path, entry) in registered {
        match (entry.compare)(active, desired, path) {
            Ok(true) => {}
            Ok(false) => pending.push(path.clone()),
            Err(_) => return Err(comparator_failure(entry.id, path)),
        }
    }
    Ok(pending)
}
fn value_at<'a>(
    document: &'a ConfigDocument,
    segments: &[String],
) -> Option<&'a serde_json::Value> {
    let mut value = document.get(segments.first()?.as_str())?;
    for segment in &segments[1..] {
        value = value.as_object()?.get(segment.as_str())?;
    }
    Some(value)
}
fn revert_pending(
    desired: &ConfigDocument,
    active: &ConfigDocument,
    pending: &[ConfigPath],
) -> ConfigDocument {
    let mut effective = desired.clone();
    for path in pending {
        match value_at(active, path.segments()) {
            Some(value) => set_value(&mut effective, path.segments(), value.clone()),
            None => { remove_in_map(&mut effective, path.segments(), 0, active); }
        }
    }
    effective
}
fn set_value(document: &mut ConfigDocument, segments: &[String], value: serde_json::Value) {
    let (segment, rest) = segments.split_first().expect("ConfigPath is never empty");
    if rest.is_empty() {
        document.insert(segment.clone(), value);
        return;
    }
    if !document.get(segment.as_str()).is_some_and(serde_json::Value::is_object) {
        document.insert(segment.clone(), serde_json::Value::Object(ConfigDocument::new()));
    }
    let child = document
        .get_mut(segment.as_str())
        .and_then(serde_json::Value::as_object_mut)
        .expect("intermediate config path segment is an object");
    set_value(child, rest, value);
}
/// Removes the value at `segments[..]` and prunes emptied ancestors that are absent in `active`.
/// Returns whether `map` itself became empty.
fn remove_in_map(
    map: &mut ConfigDocument,
    segments: &[String],
    index: usize,
    active: &ConfigDocument,
) -> bool {
    let segment = &segments[index];
    if index + 1 == segments.len() {
        map.remove(segment.as_str());
        return map.is_empty();
    }
    let child_empty = map
        .get_mut(segment.as_str())
        .and_then(serde_json::Value::as_object_mut)
        .is_some_and(|child| remove_in_map(child, segments, index + 1, active));
    if child_empty && value_at(active, &segments[..=index]).is_none() {
        map.remove(segment.as_str());
    }
    map.is_empty()
}
fn changed_sections(current: &ConfigDocument, candidate: &ConfigDocument) -> Vec<String> {
    let mut changed: Vec<String> = current.iter()
        .filter(|(key, value)| candidate.get(key.as_str()) != Some(*value))
        .map(|(key, _)| key.clone())
        .chain(candidate.keys().filter(|key| !current.contains_key(key.as_str())).cloned())
        .collect();
    changed.sort();
    changed.dedup();
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sourced_detached_snapshot_uses_caller_values_and_hides_document() {
        let mut document = ConfigDocument::new();
        document.insert("secret_token".to_string(), serde_json::json!("raw-secret-value"));
        document.insert("port".to_string(), serde_json::json!(8080));

        let snapshot = ConfigSnapshot::detached(document.clone(), 42, 123_456);
        assert_eq!(snapshot.version(), 42);
        assert_eq!(snapshot.version, 42);
        assert_eq!(snapshot.updated_at_ms, 123_456);
        assert_eq!(snapshot.document(), &document);
        assert_eq!(snapshot.raw_section("port"), Some(&serde_json::json!(8080)));
        assert_eq!(snapshot.section::<u16>("port").unwrap(), Some(8080));
        assert!(Arc::ptr_eq(&snapshot, &snapshot.clone()));

        let debug = format!("{snapshot:?}");
        assert!(debug.contains("42") && debug.contains("123456"));
        assert!(!debug.contains("raw-secret-value") && !debug.contains("secret_token"));
    }
}
