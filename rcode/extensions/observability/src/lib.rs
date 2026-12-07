//! `rcode-observability`: read-only tracing and telemetry extension.
//!
//! Installs a reloadable `tracing-subscriber` registry, observes the `EventBus` through
//! non-blocking observer subscriptions, aggregates per-session/global `AgentMetrics`, and
//! registers the resulting `dyn MetricsReader` service in root `Services`.
//!
//! Observability never blocks or alters business execution (`DIR-INV-02`, `OBS-EXC-01`), never
//! writes to stdout (`OBS-EXC-02`), never logs secrets (`OBS-EXC-03`), and has zero sibling
//! extension dependencies (`OBS-EXC-04`). It participates in graceful checkpoints by draining
//! its read-only observer receivers before capture and restoring metrics wholesale without
//! replaying events (`OBS-API-05`, `OBS-EXC-05`).
//!
//! Spec: OBS-API-01..05, OBS-EXC-01..05, OBS-ACC-01..09

#![forbid(unsafe_code)]

mod checkpoint;
mod config;
mod logging;
mod metrics;

pub use config::{LogFormat, ObservabilityConfig};

use crate::checkpoint::MetricsParticipant;
use crate::config::{
    format_comparator, load_config, log_file_comparator, read_config, system_home,
    validate_candidate, FORMAT_COMPARATOR_ID, LOG_FILE_COMPARATOR_ID, NAMESPACE,
};
use crate::logging::{install_subscriber, open_writer, LiveConfig, SharedWriter};
use crate::metrics::{MetricsCollector, TrackingConfig};
use rcode_core::{
    CheckpointParticipant, CheckpointParticipation, ConfigPath,
    ConfigResolutionContext, ConfigValidationPayload, CoreResult, EventEnvelope, EventReceiver,
    Extension, HookOutcome, QuiescePhase, Scope, ScopeFilter, HOOK_CONFIG_VALIDATE,
    TOPIC_CONFIG_RELOAD_FAILED, TOPIC_CONFIG_RELOADED,
};
use rcode_protocol::topics;
use rcode_protocol::MetricsReader;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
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

/// Samples the three tracking flags from one current effective snapshot (`OBS-API-04`).
///
/// Called exactly once at the start of processing each metric-bearing event; a later commit
/// cannot affect this event (`OBS-ACC-07`).
fn sample_tracking(scope: &Scope) -> TrackingConfig {
    match scope.config().section::<ObservabilityConfig>(NAMESPACE) {
        Ok(Some(config)) => TrackingConfig::from_config(&config),
        Ok(None) => TrackingConfig::default(),
        Err(error) => {
            tracing::warn!(%error, "failed to sample observability tracking configuration");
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

#[derive(Clone, Default)]
struct EventProbe {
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
        let tracking = sample_tracking(scope);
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

/// Shared observer-receiver set polled by `run` and by checkpoint quiescence.
///
/// Observer receivers are shared between the running drain loop and checkpoint quiescence.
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

    /// True once [`Self::drain_to_empty`] completed the capture boundary.
    pub(crate) fn is_fenced(&self) -> bool {
        lock(&self.state).fenced
    }
}

/// Applies the extension's validation rules to one candidate.
///
/// Invalid filter syntax, a malformed section, or an unresolvable present `log_file` short-
/// circuits the candidate before the active snapshot can change (`OBS-API-02`, `OBS-ACC-02`).
fn validation_outcome(
    payload: &mut ConfigValidationPayload,
    resolution: &ConfigResolutionContext,
) -> CoreResult<HookOutcome> {
    match validate_candidate(&payload.candidate, resolution) {
        Ok(()) => Ok(HookOutcome::Continue),
        Err(reason) => {
            payload.rejection_reason = Some(reason);
            Ok(HookOutcome::ShortCircuit)
        }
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
    checkpoint: Arc<dyn CheckpointParticipant>,
    writer: Mutex<Option<SharedWriter>>,
    resolution: Arc<ConfigResolutionContext>,
    install_global: bool,
    #[cfg(test)]
    observer_probe: Option<Arc<dyn ObserverEntryProbe>>,
}

impl ObservabilityExtension {
    fn new() -> Self {
        let metrics = Arc::new(MetricsCollector::new());
        let drains = Arc::new(ObserverDrains::new());
        let checkpoint: Arc<dyn CheckpointParticipant> = Arc::new(MetricsParticipant::new(
            Arc::clone(&metrics),
            Arc::clone(&drains),
        ));
        Self {
            metrics,
            drains,
            checkpoint,
            writer: Mutex::new(None),
            resolution: Arc::new(ConfigResolutionContext::new(system_home())),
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

    fn register_validation_hook(&self, scope: &Scope) -> CoreResult<()> {
        let resolution = Arc::clone(&self.resolution);
        scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
            let resolution = Arc::clone(&resolution);
            Box::pin(async move { validation_outcome(payload, &resolution) })
        })
    }

    fn subscribe_observers(
        &self,
        scope: &Scope,
        live: Arc<LiveConfig>,
    ) -> CoreResult<Vec<EventDrain>> {
        let bus = scope.event_bus();
        let metrics = &self.metrics;
        let resolution = Arc::clone(&self.resolution);
        let event_probe = EventProbe {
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
                let scope = scope.clone();
                let resolution = Arc::clone(&resolution);
                move |envelope| {
                    let event = &envelope.payload;
                    tracing::info!(
                        previous_version = event.previous_version,
                        new_version = event.new_version,
                        changed_sections = ?event.changed_sections,
                        "configuration reloaded"
                    );
                    let snapshot = scope.config();
                    match read_config(snapshot.as_ref(), &resolution) {
                        Ok(Some(config)) => live.apply(&config),
                        Ok(None) => live.apply(&ObservabilityConfig::default()),
                        Err(error) => tracing::warn!(
                            %error,
                            "failed to read the reloaded observability configuration"
                        ),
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
    /// configuration loader (`OBS-API-01`).
    fn depends_on(&self) -> &[&str] {
        &[]
    }

    fn after(&self) -> &[&str] {
        &["config_loader"]
    }

    /// Sample the declared participation once; the returned Arc is fixed for the engine lifetime.
    ///
    /// Spec: OBS-API-01, OBS-API-05
    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Participant(Arc::clone(&self.checkpoint))
    }

    /// Spec: OBS-API-01, OBS-API-02, OBS-ACC-03
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let loaded = load_config(scope, &self.resolution)?;
        declare_restart_required_paths(scope)?;
        self.register_validation_hook(scope)?;

        let (writer, open_error) = open_writer(&loaded.config);
        let (installed, filter_error) = if self.install_global {
            match EnvFilter::try_new(&loaded.config.log_filter) {
                Ok(filter) => (
                    install_subscriber(&loaded.config.format, filter, writer.clone()),
                    None,
                ),
                Err(error) => (
                    install_subscriber(
                        &loaded.config.format,
                        EnvFilter::new(crate::config::DEFAULT_LOG_FILTER),
                        writer.clone(),
                    ),
                    Some(error.to_string()),
                ),
            }
        } else {
            (None, None)
        };

        *lock(&self.writer) = Some(writer);

        if let Some(error) = loaded.error {
            tracing::warn!(%error, "invalid observability configuration; using defaults");
        }
        if let Some(error) = open_error {
            let path = loaded
                .config
                .log_file
                .as_ref()
                .map(|path| path.display().to_string())
                .unwrap_or_default();
            tracing::warn!(
                path = %path,
                %error,
                "failed to open the observability log file; falling back to stderr"
            );
        }
        if let Some(error) = filter_error {
            tracing::warn!(%error, "invalid observability log filter; using the default filter");
        }
        if self.install_global && installed.is_none() {
            tracing::warn!(
                "a global tracing subscriber is already installed; \
                 live observability log filtering is disabled"
            );
        }

        let has_subscriber = installed.is_some();
        let live = Arc::new(LiveConfig::new(installed, &loaded.config));
        let drains = self.subscribe_observers(scope, live)?;
        self.drains.install(drains);

        // Register only after all fallible setup so a failed init leaves no half service behind.
        let metrics = Arc::clone(&self.metrics);
        let service: Arc<dyn MetricsReader> = metrics;
        scope.register_service::<dyn MetricsReader>(service)?;

        tracing::info!(
            log_filter = %loaded.config.log_filter,
            format = ?loaded.config.format,
            log_file = ?loaded.config.log_file,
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
    /// `DrainObservers` runs every queued event exactly once and then fences the collector, so
    /// capture observes a complete state and nothing can mutate it afterwards (`OBS-API-05`).
    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress | QuiescePhase::DrainProducers => Ok(()),
            QuiescePhase::DrainObservers => {
                self.drains.drain_to_empty();
                Ok(())
            }
        }
    }

    /// Flushes log writers and emits a final session/token summary.
    ///
    /// Spec: OBS-API-01
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        self.drains.close();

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

        let writer = lock(&self.writer);
        if let Some(writer) = writer.as_ref() {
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
