//! `rcode-observability`: read-only tracing and telemetry extension.
//!
//! Installs a reloadable `tracing-subscriber` registry, observes the `EventBus` through
//! non-blocking observer subscriptions, aggregates per-session/global `AgentMetrics`, and
//! registers the resulting `dyn MetricsReader` service in root `Services`.
//!
//! Observability never blocks or alters business execution (`DIR-INV-02`, `OBS-EXC-01`), never
//! writes to stdout (`OBS-EXC-02`), never logs secrets (`OBS-EXC-03`), and has zero sibling
//! extension dependencies (`OBS-EXC-04`). On graceful drain it drains its read-only observer
//! receivers and then retains the complete metrics state through the optional Protocol
//! `DataStore` service; startup installs that state wholesale without replaying events
//! (`OBS-API-05`, `OBS-EXC-05`).
//!
//! Spec: OBS-API-01..05, OBS-EXC-01..05, OBS-ACC-01..12

#![forbid(unsafe_code)]

mod bindings;
mod config;
mod logging;
mod metrics;

pub use config::{LogFormat, ObservabilityConfig};

use crate::config::{
    diagnose_invalid_section, format_comparator, log_file_comparator, system_home,
    FORMAT_COMPARATOR_ID, LOG_FILE_COMPARATOR_ID, NAMESPACE,
};
use crate::logging::{install_subscriber, open_writer, LiveConfig, SharedWriter};
use crate::metrics::{
    prepare_collector_state, CollectorState, MetricsCollector, TrackingConfig,
    STATS_SCHEMA_VERSION,
};
use rcode_config_contract::{BindingGraph, BindingRegistry, OwnerRegistration};
use rcode_core::{
    ConfigDiagnostic, ConfigPath, ConfigResolutionContext, ConfigSnapshot, ConfigValidationPayload,
    CoreError, CoreResult, EventEnvelope, EventReceiver, Extension, HookOutcome, QuiescePhase,
    Scope, ScopeFilter, HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::topics;
use rcode_protocol::{
    DataExpectation, DataMutationOutcome, DataNamespace, DataScope, DataStore, MetricsReader,
};
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll, Waker};
use tracing_subscriber::filter::EnvFilter;
/// One boxed event-drain task. Draining is polled by [`ObservabilityExtension::run`] without
/// spawning or blocking, so a slow observer can only lose its own broadcast ring entries.
type EventDrain = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MetricKind {
    Token,
    ToolLatency,
    SubagentTree,
}

/// Evaluates owner-bound tracking facts against one effective snapshot (`OBS-API-04`).
///
/// Called exactly once at the start of processing each metric-bearing event (`OBS-ACC-07`).
fn sample_tracking(scope: &Scope, owner: &OwnerBindings) -> TrackingConfig {
    match owner.tracking(scope.config()) {
        Ok(tracking) => tracking,
        Err(error) => {
            tracing::warn!(
                error = %error.diagnostic(),
                "failed to sample observability tracking configuration"
            );
            TrackingConfig::default()
        }
    }
}
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SamplePhase {
    Before,
    After,
}

/// Test-only observer-entry barrier; production carries no probe (`CTR-INV-07`).
#[cfg(test)]
trait ObserverEntryProbe: Send + Sync {
    fn at_sample(&self, kind: MetricKind, phase: SamplePhase);
    fn at_apply(&self, kind: MetricKind);
}

#[derive(Clone)]
struct EventProbe {
    owner: OwnerBindings,
    #[cfg(test)]
    probe: Option<Arc<dyn ObserverEntryProbe>>,
}

impl EventProbe {
    fn sample(&self, scope: &Scope, kind: MetricKind) -> TrackingConfig {
        #[cfg(not(test))]
        let _ = kind;
        #[cfg(test)]
        if let Some(probe) = &self.probe {
            probe.at_sample(kind, SamplePhase::Before);
        }
        let tracking = sample_tracking(scope, &self.owner);
        #[cfg(test)]
        if let Some(probe) = &self.probe {
            probe.at_sample(kind, SamplePhase::After);
        }
        tracking
    }

    fn applied(&self, kind: MetricKind) {
        #[cfg(test)]
        if let Some(probe) = &self.probe {
            probe.at_apply(kind);
        }
        #[cfg(not(test))]
        let _ = kind;
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
#[derive(Clone)]
struct OwnerBindings {
    registration: OwnerRegistration,
    registry: Arc<BindingRegistry>,
    graph: Arc<OnceLock<Arc<BindingGraph>>>,
}

impl OwnerBindings {
    fn new(registration: OwnerRegistration, registry: Arc<BindingRegistry>) -> Self {
        Self { registration, registry, graph: Arc::new(OnceLock::new()) }
    }

    fn initialize_runtime_graph(&self) -> CoreResult<()> {
        let graph = self.registry.verify().map_err(|error| {
            CoreError::Config(format!(
                "observability configuration binding graph verification failed: {error}"
            ))
        })?;
        self.graph.set(Arc::new(graph)).map_err(|_| {
            CoreError::Config("observability runtime bindings were already initialized".to_string())
        })
    }

    fn graph(&self) -> CoreResult<Arc<BindingGraph>> {
        self.graph
            .get()
            .cloned()
            .ok_or_else(|| CoreError::Config("observability bindings were not initialized".to_string()))
    }

    fn evaluate(&self, snapshot: Arc<ConfigSnapshot>) -> CoreResult<ObservabilityConfig> {
        let graph = self.graph()?;
        bindings::evaluate_config(&self.registration, &graph, snapshot)
    }

    fn tracking(&self, snapshot: Arc<ConfigSnapshot>) -> CoreResult<TrackingConfig> {
        let graph = self.graph()?;
        let evaluation = self.registration.evaluation(&graph, snapshot)?;
        bindings::tracking_from_evaluation(&evaluation)
    }
}

fn observer_drain<T, F>(mut receiver: EventReceiver<T>, mut handler: F) -> EventDrain
where
    T: Send + Sync + 'static,
    F: FnMut(&EventEnvelope<T>) + Send + 'static,
{
    Box::pin(async move {
        while let Some(envelope) = receiver.recv().await {
            handler(&envelope);
        }
    })
}

/// Shared observer-receiver set polled by `run` and by graceful observer drain.
///
/// Observer receivers are shared between the running drain loop and `DrainObservers` quiescence.
/// Both poll the same futures only while holding the state lock, so no event handler can run
/// twice and `drain_to_empty` sees exactly the events queued before its boundary.
pub(crate) struct ObserverDrains {
    state: Mutex<ObserverDrainState>,
}

struct ObserverDrainState {
    drains: Option<Vec<EventDrain>>,
    run_waker: Option<Waker>,
    draining: bool,
    fenced: bool,
}

impl ObserverDrains {
    fn new() -> Self {
        Self {
            state: Mutex::new(ObserverDrainState {
                drains: None,
                run_waker: None,
                draining: false,
                fenced: false,
            }),
        }
    }

    fn install(&self, drains: Vec<EventDrain>) {
        let mut state = lock(&self.state);
        state.drains = Some(drains);
        state.run_waker = None;
        state.draining = false;
        state.fenced = false;
    }

    fn close(&self) {
        let mut state = lock(&self.state);
        state.drains = None;
        state.run_waker = None;
        state.draining = false;
    }

    /// Polls every observer receiver until root cancellation.
    ///
    /// No `select!`/spawn is used: this keeps the extension on the approved tokio feature set and
    /// guarantees observability cannot outlive its root scope.
    async fn run<F>(&self, cancelled: F)
    where
        F: Future<Output = ()> + Send,
    {
        let mut cancelled = Box::pin(cancelled);
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(());
            }
            let mut state = lock(&self.state);
            state.run_waker = Some(context.waker().clone());
            if state.draining || state.fenced {
                return Poll::Pending;
            }
            let Some(drains) = state.drains.as_mut() else {
                return Poll::Pending;
            };
            let mut index = 0;
            while index < drains.len() {
                if drains[index].as_mut().poll(context).is_ready() {
                    // The drain ended (its sender is gone); drop the completed future.
                    drop(drains.swap_remove(index));
                } else {
                    index += 1;
                }
            }
            Poll::Pending
        })
        .await;
    }

    /// Runs every queued observer event exactly once, then fences further observation.
    ///
    /// Polling a drain future consumes its whole buffered ring in one pass and returns `Pending`
    /// once the ring is empty, so this never blocks on a live receiver. A fence is installed
    /// before returning: events published after this boundary cannot mutate captured metrics,
    /// whether or not `run` is still polling.
    fn drain_to_empty(&self) {
        let mut state = lock(&self.state);
        if state.draining || state.fenced {
            return;
        }
        state.draining = true;
        if state.drains.is_none() {
            state.draining = false;
            state.fenced = true;
            return;
        }
        let run_waker = state.run_waker.clone();
        {
            let waker = run_waker.as_ref().unwrap_or(Waker::noop());
            let mut context = Context::from_waker(waker);
            if let Some(drains) = state.drains.as_mut() {
                let mut index = 0;
                while index < drains.len() {
                    if drains[index].as_mut().poll(&mut context).is_ready() {
                        drop(drains.swap_remove(index));
                    } else {
                        index += 1;
                    }
                }
            }
        }
        state.draining = false;
        state.fenced = true;
        let run_waker = state.run_waker.take();
        drop(state);
        if let Some(waker) = run_waker {
            waker.wake();
        }
    }
}

/// Verifies the whole composition before validating one exact candidate (`CQC-API-01`).
fn validation_outcome(
    payload: &mut ConfigValidationPayload,
    registry: &BindingRegistry,
    owner: &OwnerBindings,
    resolution: &ConfigResolutionContext,
) -> CoreResult<HookOutcome> {
    let graph = match registry.verify() {
        Ok(graph) => graph,
        Err(error) => {
            payload.rejection_reason = Some(error.diagnostic(NAMESPACE));
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    let config = match bindings::evaluate_config(
        &owner.registration,
        &graph,
        Arc::clone(&payload.candidate),
    ) {
        Ok(config) => config,
        Err(_) => {
            let diagnostic = diagnose_invalid_section(payload.candidate.document(), resolution)
                .unwrap_or_else(|| {
                    ConfigDiagnostic::new(
                        NAMESPACE,
                        "",
                        "evaluation_failed",
                        "check the observability configuration binding declaration",
                    )
                });
            payload.rejection_reason = Some(diagnostic);
            return Ok(HookOutcome::ShortCircuit);
        }
    };
    if EnvFilter::try_new(&config.log_filter).is_err() {
        payload.rejection_reason = Some(ConfigDiagnostic::new(
            NAMESPACE,
            "log_filter",
            "invalid_filter",
            "use a valid tracing EnvFilter directive (for example \"info\")",
        ));
        return Ok(HookOutcome::ShortCircuit);
    }
    Ok(HookOutcome::Continue)
}

/// Local stats namespace and key (`OBS-API-05`, `PROTO-API-15`).
const STATS_NAMESPACE: &str = "observability.stats";
const STATS_KEY: &str = "state";

/// Value-free observability local-stats error; never carries payload contents.
fn retention_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "observability".to_string(),
        message: message.to_string(),
    }
}

fn stats_namespace() -> CoreResult<DataNamespace> {
    DataNamespace::parse(STATS_NAMESPACE)
        .map_err(|_| retention_error("observability stats namespace is invalid"))
}

/// The canonical root `DataStore` service when present and activated (`OBS-API-05`).
fn active_data_store(scope: &Scope) -> Option<Arc<dyn DataStore>> {
    let store = scope.service::<dyn DataStore>()?;
    store.data_root().ok()?;
    Some(store)
}

/// Installs a retained local stats payload wholesale before observer processing.
///
/// A missing service, inactive service, or missing key leaves metrics empty. Read, decode,
/// version, and consistency failures fail closed with a value-free error and no partial seed
/// (`OBS-API-05`, `OBS-EXC-05`).
async fn load_retained_stats(scope: &Scope, metrics: &MetricsCollector) -> CoreResult<()> {
    let Some(store) = active_data_store(scope) else {
        return Ok(());
    };
    let namespace = stats_namespace()?;
    let Some(entry) = store
        .get(DataScope::Local, &namespace, STATS_KEY)
        .await?
    else {
        return Ok(());
    };
    let state: CollectorState = serde_json::from_value(entry.value)
        .map_err(|_| retention_error("retained observability stats payload is malformed"))?;
    if state.schema_version != STATS_SCHEMA_VERSION {
        return Err(retention_error(
            "retained observability stats schema version is unsupported",
        ));
    }
    let restored = prepare_collector_state(state).map_err(retention_error)?;
    metrics.apply_restored(restored);
    Ok(())
}

/// Commits the complete metrics state to the local DataStore namespace after observer drain.
///
/// Only `DataMutationOutcome::Applied` succeeds; every failure or non-applied outcome aborts
/// graceful drain without rollback or retry (`OBS-API-05`, `OBS-ACC-09`).
async fn store_retained_stats(scope: &Scope, metrics: &MetricsCollector) -> CoreResult<()> {
    let Some(store) = active_data_store(scope) else {
        return Ok(());
    };
    let namespace = stats_namespace()?;
    let value = serde_json::to_value(metrics.capture_state())
        .map_err(|_| retention_error("observability stats payload could not be encoded"))?;
    let outcome = store
        .set(
            DataScope::Local,
            &namespace,
            STATS_KEY,
            DataExpectation::Any,
            value,
        )
        .await?;
    match outcome {
        DataMutationOutcome::Applied(_) => Ok(()),
        DataMutationOutcome::CommittedDurabilityFailure { source, .. } => Err(source),
        DataMutationOutcome::Conflict { .. } => Err(retention_error(
            "observability local stats write conflicted",
        )),
        DataMutationOutcome::Unchanged => Err(retention_error(
            "observability local stats write was not applied",
        )),
    }
}

/// Declares the output settings that only take effect at init/restart (`OBS-API-04`).
///
/// Must run during startup, before core freezes the registry. `format`/`log_file` are not applied
/// by [`LiveConfig`](crate::logging::LiveConfig); core reverts pending values in every effective
/// snapshot and reports the complete pending path set. Both paths use pure schema/default-
/// normalized comparators, so raw-representation-only changes apply without becoming pending
/// (`OBS-API-04`, `OBS-DEC-05`).
fn declare_restart_required_paths(scope: &Scope) -> CoreResult<()> {
    let store = scope.config_store();
    store.declare_restart_required_with_comparator(
        ConfigPath::new([NAMESPACE, "format"])?,
        FORMAT_COMPARATOR_ID,
        format_comparator,
    )?;
    store.declare_restart_required_with_comparator(
        ConfigPath::new([NAMESPACE, "log_file"])?,
        LOG_FILE_COMPARATOR_ID,
        log_file_comparator,
    )?;
    Ok(())
}

/// Read-only observability extension (`OBS-API-01`).
///
/// Spec: OBS-API-01, OBS-EXC-01..04
pub struct ObservabilityExtension {
    metrics: Arc<MetricsCollector>,
    drains: Arc<ObserverDrains>,
    pending_drains: Mutex<Option<Vec<EventDrain>>>,
    writer: Mutex<Option<SharedWriter>>,
    live: Arc<Mutex<Option<LiveConfig>>>,
    resolution: Arc<ConfigResolutionContext>,
    owner_bindings: Mutex<Option<OwnerBindings>>,
    install_global: bool,
    #[cfg(test)]
    observer_probe: Option<Arc<dyn ObserverEntryProbe>>,
}

impl ObservabilityExtension {
    fn new() -> Self {
        let metrics = Arc::new(MetricsCollector::new());
        let drains = Arc::new(ObserverDrains::new());
        Self {
            metrics,
            drains,
            pending_drains: Mutex::new(None),
            writer: Mutex::new(None),
            live: Arc::new(Mutex::new(None)),
            resolution: Arc::new(ConfigResolutionContext::new(system_home())),
            owner_bindings: Mutex::new(None),
            install_global: true,
            #[cfg(test)]
            observer_probe: None,
        }
    }

    /// Test constructor that exercises the same lifecycle without touching process-global
    /// tracing state (`CTR-INV-07`).
    #[cfg(test)]
    fn isolated() -> Self {
        Self { install_global: false, ..Self::new() }
    }

    /// Test constructor with an explicitly sampled home instead of the process environment.
    #[cfg(test)]
    fn isolated_with_home(home: Option<std::path::PathBuf>) -> Self {
        let mut extension = Self::isolated();
        extension.resolution = Arc::new(ConfigResolutionContext::new(home));
        extension
    }

    fn register_validation_hook(
        &self,
        scope: &Scope,
        registry: Arc<BindingRegistry>,
        owner: OwnerBindings,
    ) -> CoreResult<()> {
        let resolution = Arc::clone(&self.resolution);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let registry = Arc::clone(&registry);
            let owner = owner.clone();
            let resolution = Arc::clone(&resolution);
            Box::pin(async move { validation_outcome(payload, &registry, &owner, &resolution) })
        })
    }

    fn subscribe_observers(
        &self,
        scope: &Scope,
        owner_bindings: OwnerBindings,
    ) -> CoreResult<Vec<EventDrain>> {
        let bus = scope.event_bus();
        let metrics = &self.metrics;
        let live = Arc::clone(&self.live);
        let event_probe = EventProbe {
            owner: owner_bindings.clone(),
            #[cfg(test)]
            probe: self.observer_probe.clone(),
        };
        let mut drains = Vec::with_capacity(13);

        // Apply committed log-filter changes before metric/log topics. Tracking flags are not
        // carried by this event: each metric samples the active snapshot at its own processing
        // entry (`OBS-API-04`, `OBS-ACC-07`).
        drains.push(observer_drain(
            bus.subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let live = Arc::clone(&live);
                let scope = (*scope).clone();
                let owner_bindings = owner_bindings.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    tracing::info!(
                        previous_version = event.previous_version,
                        new_version = event.new_version,
                        changed_sections = ?event.changed_sections,
                        "configuration reloaded"
                    );
                    let live = lock(&live);
                    if let Some(live) = live.as_ref() {
                        match owner_bindings.evaluate(scope.config()) {
                            Ok(config) => live.apply(&config),
                            Err(error) => tracing::warn!(
                                error = %error.diagnostic(),
                                "failed to read the reloaded observability configuration"
                            ),
                        }
                    }
                    // Recorded after the live filter is applied so consumers can use this counter
                    // as a "reload fully observed" barrier.
                    metrics.record_config_reload_succeeded();
                }
            },
        ));

        // Lifecycle: sessions create/close plus turn boundaries.
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::SESSION_CREATED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                move |envelope| {
                    let event = &envelope.payload;
                    let session_id = event.meta.session_id.0.as_str();
                    metrics.record_session_created(&event.meta.session_id);
                    tracing::info!(session_id = %session_id, "session created");
                }
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::SESSION_CLOSED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                move |envelope| {
                    let event = &envelope.payload;
                    let session_id = event.session_id.0.as_str();
                    metrics.record_session_closed(&event.session_id);
                    tracing::info!(session_id = %session_id, reason = %event.reason, "session closed");
                }
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::SESSION_TURN_STARTED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let scope = scope.clone();
                let event_probe = event_probe.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    let tracking = event_probe.sample(&scope, MetricKind::SubagentTree);
                    metrics.record_turn_started(tracking, &event.session_id, &event.agent_id);
                    event_probe.applied(MetricKind::SubagentTree);
                    tracing::debug!(
                        session_id = event.session_id.0.as_str(),
                        agent_id = event.agent_id.0.as_str(),
                        turn_id = event.turn_id.0.as_str(),
                        config_version = event.config_version,
                        "turn started"
                    );
                }
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let scope = scope.clone();
                let event_probe = event_probe.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    let tracking = event_probe.sample(&scope, MetricKind::Token);
                    metrics.record_turn_completed(
                        tracking,
                        &event.session_id,
                        &event.agent_id,
                        &event.turn_id,
                        event.status,
                        event.total_usage,
                    );
                    event_probe.applied(MetricKind::Token);
                    tracing::debug!(
                        session_id = event.session_id.0.as_str(),
                        agent_id = event.agent_id.0.as_str(),
                        turn_id = event.turn_id.0.as_str(),
                        status = ?event.status,
                        input_tokens = event.total_usage.input_tokens,
                        output_tokens = event.total_usage.output_tokens,
                        "turn completed"
                    );
                }
            },
        ));

        // Subagent execution tree.
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::AGENT_SUBAGENT_SPAWNED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let scope = scope.clone();
                let event_probe = event_probe.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    let tracking = event_probe.sample(&scope, MetricKind::SubagentTree);
                    metrics.record_subagent_spawned(
                        tracking,
                        &event.session_id,
                        &event.parent_agent_id,
                        &event.child_agent_id,
                        event.depth,
                    );
                    event_probe.applied(MetricKind::SubagentTree);
                    tracing::debug!(
                        session_id = event.session_id.0.as_str(),
                        parent_agent_id = event.parent_agent_id.0.as_str(),
                        child_agent_id = event.child_agent_id.0.as_str(),
                        depth = event.depth,
                        context_mode = ?event.context_mode,
                        "subagent spawned"
                    );
                }
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::AGENT_SUBAGENT_COMPLETED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let scope = scope.clone();
                let event_probe = event_probe.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    let tracking = event_probe.sample(&scope, MetricKind::SubagentTree);
                    metrics.record_subagent_completed(
                        tracking,
                        &event.session_id,
                        &event.child_agent_id,
                        event.status,
                        event.total_usage,
                    );
                    event_probe.applied(MetricKind::SubagentTree);
                    tracing::debug!(
                        session_id = event.session_id.0.as_str(),
                        parent_agent_id = event.parent_agent_id.0.as_str(),
                        child_agent_id = event.child_agent_id.0.as_str(),
                        status = ?event.status,
                        "subagent completed"
                    );
                }
            },
        ));

        // LLM usage and failures. Error messages are deliberately not logged raw (`OBS-EXC-03`).
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::LLM_REQUEST_SENT, ScopeFilter::All)?,
            move |envelope| {
                let event = &envelope.payload;
                tracing::debug!(
                    session_id = event.session_id.0.as_str(),
                    agent_id = event.agent_id.0.as_str(),
                    turn_id = event.turn_id.0.as_str(),
                    provider = %event.provider,
                    model = %event.model,
                    message_count = event.message_count,
                    tool_count = event.tool_count,
                    "llm request sent"
                );
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let scope = scope.clone();
                let event_probe = event_probe.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    let tracking = event_probe.sample(&scope, MetricKind::Token);
                    metrics.record_llm_usage(
                        tracking,
                        &event.session_id,
                        &event.agent_id,
                        &event.turn_id,
                        event.usage,
                    );
                    event_probe.applied(MetricKind::Token);
                    tracing::debug!(
                        session_id = event.session_id.0.as_str(),
                        agent_id = event.agent_id.0.as_str(),
                        turn_id = event.turn_id.0.as_str(),
                        finish_reason = ?event.finish_reason,
                        input_tokens = event.usage.input_tokens,
                        output_tokens = event.usage.output_tokens,
                        "llm response completed"
                    );
                }
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::LLM_ERROR, ScopeFilter::All)?,
            move |envelope| {
                let event = &envelope.payload;
                tracing::warn!(
                    session_id = event.session_id.0.as_str(),
                    agent_id = event.agent_id.0.as_str(),
                    turn_id = event.turn_id.0.as_str(),
                    provider = %event.provider,
                    retryable = event.retryable,
                    "llm error"
                );
            },
        ));

        // Tool execution observations.
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)?,
            move |envelope| {
                let event = &envelope.payload;
                tracing::debug!(
                    session_id = event.session_id.0.as_str(),
                    agent_id = event.agent_id.0.as_str(),
                    turn_id = event.turn_id.0.as_str(),
                    tool = %event.call.name,
                    call_id = %event.call.id,
                    "tool call started"
                );
            },
        ));
        drains.push(observer_drain(
            bus.subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                let scope = scope.clone();
                let event_probe = event_probe.clone();
                move |envelope| {
                    let event = &envelope.payload;
                    let tracking = event_probe.sample(&scope, MetricKind::ToolLatency);
                    metrics.record_tool_completed(
                        tracking,
                        &event.session_id,
                        event.result.is_error,
                        event.duration_ms,
                    );
                    event_probe.applied(MetricKind::ToolLatency);
                    tracing::debug!(
                        session_id = event.session_id.0.as_str(),
                        agent_id = event.agent_id.0.as_str(),
                        turn_id = event.turn_id.0.as_str(),
                        tool = %event.result.name,
                        call_id = %event.result.call_id,
                        is_error = event.result.is_error,
                        duration_ms = event.duration_ms,
                        "tool call completed"
                    );
                }
            },
        ));

        drains.push(observer_drain(
            bus.subscribe_observer(&TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)?,
            {
                let metrics = Arc::clone(metrics);
                move |envelope| {
                    let event = &envelope.payload;
                    metrics.record_config_reload_failed();
                    tracing::warn!(
                        active_version = event.active_version,
                        reason = %event.reason,
                        "configuration reload failed"
                    );
                }
            },
        ));

        Ok(drains)
    }
}

#[async_trait::async_trait]
impl Extension for ObservabilityExtension {
    /// Spec: OBS-API-01
    fn name(&self) -> &str {
        "observability"
    }

    /// Observability has no hard prerequisites; it only wants deterministic ordering after the
    /// configuration loader and the optional data store (`OBS-API-01`).
    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader", "data_store"]
    }

    /// Spec: OBS-API-01, OBS-API-02, OBS-ACC-03
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let registration = bindings::register_owner(&registry, &self.resolution)?;
        let owner_bindings = OwnerBindings::new(registration.clone(), Arc::clone(&registry));
        declare_restart_required_paths(scope)?;
        self.register_validation_hook(scope, Arc::clone(&registry), owner_bindings.clone())?;
        bindings::register_presentation_hook(scope, registration)?;
        let drains = self.subscribe_observers(scope, owner_bindings.clone())?;

        // Service identity and event receivers are needed before validation; resources stay
        // inactive until post_init (`OBS-API-01`).
        let metrics = Arc::clone(&self.metrics);
        let service: Arc<dyn MetricsReader> = metrics;
        scope.register_service::<dyn MetricsReader>(service)?;
        *lock(&self.pending_drains) = Some(drains);
        *lock(&self.owner_bindings) = Some(owner_bindings);
        Ok(())
    }

    /// Activates the validated effective output configuration and installs retained local stats
    /// before observer processing (`OBS-API-01`, `OBS-API-05`).
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let owner_bindings = lock(&self.owner_bindings)
            .clone()
            .ok_or_else(|| CoreError::Config("observability was not initialized".to_string()))?;
        owner_bindings.initialize_runtime_graph()?;
        let config = owner_bindings.evaluate(scope.config())?;
        let filter = EnvFilter::try_new(&config.log_filter)
            .map_err(|_| CoreError::Config("observability.log_filter is invalid".to_string()))?;
        let drains = lock(&self.pending_drains)
            .take()
            .ok_or_else(|| CoreError::Config("observability was not initialized".to_string()))?;
        let (writer, open_error) = open_writer(&config);
        let installed = if self.install_global {
            install_subscriber(&config.format, filter, writer.clone())
        } else {
            None
        };
        let has_subscriber = installed.is_some();

        *lock(&self.writer) = has_subscriber.then_some(writer);
        *lock(&self.live) = Some(LiveConfig::new(installed, &config));
        self.drains.install(drains);

        if let Some(error) = open_error {
            tracing::warn!(
                %error,
                "failed to open the observability log file; falling back to stderr"
            );
        }
        if self.install_global && !has_subscriber {
            tracing::warn!(
                "a global tracing subscriber is already installed; \
                 live observability log filtering is disabled"
            );
        }

        load_retained_stats(scope, &self.metrics).await?;

        tracing::info!(
            global_subscriber = has_subscriber,
            "observability extension initialization complete"
        );
        Ok(())
    }


    /// Aggregates observed events and applies live `EnvFilter` reloads until root cancellation.
    ///
    /// Spec: OBS-API-01, OBS-ACC-01, OBS-ACC-02
    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let cancellation = scope.cancellation().clone();
        self.drains
            .run(async move {
                cancellation.cancelled().await;
            })
            .await;
        Ok(())
    }

    /// Observability owns no ingress or producers; only the observer drain is meaningful.
    ///
    /// `DrainObservers` runs every queued event exactly once, fences the collector, and then
    /// commits the complete metrics state to the optional local DataStore namespace
    /// (`OBS-API-05`).
    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress | QuiescePhase::DrainProducers => Ok(()),
            QuiescePhase::DrainObservers => {
                self.drains.drain_to_empty();
                store_retained_stats(scope, &self.metrics).await
            }
        }
    }

    /// Flushes log writers and emits a final session/token summary.
    ///
    /// Spec: OBS-API-01
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        drop(lock(&self.pending_drains).take());
        self.drains.close();
        // A process-global subscriber installed in post_init cannot be uninstalled on rollback.

        let metrics = self.metrics.global_snapshot();
        let sessions = self.metrics.session_count();
        let latency = self.metrics.global_tool_latency();
        tracing::info!(
            sessions,
            turns = metrics.total_turns,
            input_tokens = metrics.total_input_tokens,
            output_tokens = metrics.total_output_tokens,
            tool_calls = metrics.total_tool_calls,
            failed_tool_calls = metrics.failed_tool_calls,
            subagents = metrics.total_subagents_spawned,
            config_reloads_succeeded = metrics.config_reloads_succeeded,
            config_reloads_failed = metrics.config_reloads_failed,
            tool_latency_count = latency.count,
            tool_latency_avg_ms = latency.average_ms(),
            tool_latency_max_ms = latency.max_ms,
            "observability shutdown summary"
        );

        let writer = lock(&self.writer).take();
        if let Some(writer) = writer {
            if let Err(error) = writer.flush() {
                tracing::warn!(%error, "failed to flush the observability log writer");
            }
        }
        Ok(())
    }
}

/// Factory consumed by `rcode-build` static discovery (`OBS-API-01`, `BLD-API-01`).
///
/// Spec: OBS-API-01
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(ObservabilityExtension::new()))
}

#[cfg(test)]
mod tests;
