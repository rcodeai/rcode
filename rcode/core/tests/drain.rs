//! `CORE-ACC-11` / `CORE-ACC-12`: deterministic graceful-drain lifecycle tests.
//!
//! Test-local extensions own all state, logs, and synchronization primitives. Ordering is
//! observed through gates and notifications; no test sleeps, touches the filesystem, or installs
//! process-global state (CTR-INV-07).

use async_trait::async_trait;
use rcode_core::{
    ConfigDocument, ConfigSourceAuthority, CoreError, CoreResult, DeliveryMode, EngineBuilder,
    EventReceiver, EventTopic, Extension, QuiescePhase, Scope, ScopeFilter,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify};

type Log = Arc<Mutex<Vec<String>>>;

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn record(log: &Log, entry: impl Into<String>) {
    log.lock().expect("test log poisoned").push(entry.into());
}

fn entries(log: &Log) -> Vec<String> {
    log.lock().expect("test log poisoned").clone()
}

fn prefixed(entries: &[String], prefix: &str) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| entry.starts_with(prefix))
        .cloned()
        .collect()
}

fn index_of(entries: &[String], needle: &str) -> usize {
    entries
        .iter()
        .position(|entry| entry == needle)
        .unwrap_or_else(|| panic!("missing log entry {needle:?}: {entries:?}"))
}

const DRAIN_TOPIC: EventTopic<u32> = EventTopic::new("test.drain", DeliveryMode::Reliable);
const ZERO_SUBSCRIBER_TOPIC: EventTopic<u32> =
    EventTopic::new("test.drain.unsubscribed", DeliveryMode::Reliable);

struct PhaseExtension {
    name: &'static str,
    required: &'static [&'static str],
    log: Log,
    wait_for_cancel: bool,
    started: Option<Arc<Notify>>,
}

impl PhaseExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            required: &[],
            log: Arc::clone(log),
            wait_for_cancel: true,
            started: None,
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }

    fn exit_ok(mut self) -> Self {
        self.wait_for_cancel = false;
        self
    }

    fn notifying(mut self, notify: &Arc<Notify>) -> Self {
        self.started = Some(Arc::clone(notify));
        self
    }
}

#[async_trait]
impl Extension for PhaseExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        record(
            &self.log,
            format!(
                "quiesce:{}:{phase:?}:work_cancelled={}",
                self.name,
                scope.cancellation().is_cancelled()
            ),
        );
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        if let Some(started) = &self.started {
            started.notify_one();
        }
        if self.wait_for_cancel {
            scope.cancellation().cancelled().await;
            record(&self.log, format!("run:{}:cancelled", self.name));
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct DropFlag(Option<Arc<AtomicUsize>>);

impl DropFlag {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        Self(Some(counter))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for DropFlag {
    fn drop(&mut self) {
        if let Some(counter) = self.0.take() {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct GatedQuiesceExtension {
    name: &'static str,
    gate_phase: QuiescePhase,
    log: Log,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    dropped: Arc<AtomicUsize>,
    completed: Arc<AtomicBool>,
}

impl GatedQuiesceExtension {
    fn new(
        name: &'static str,
        gate_phase: QuiescePhase,
        log: &Log,
        entered: &Arc<Notify>,
        release: &Arc<Notify>,
        dropped: &Arc<AtomicUsize>,
        completed: &Arc<AtomicBool>,
    ) -> Self {
        Self {
            name,
            gate_phase,
            log: Arc::clone(log),
            entered: Arc::clone(entered),
            release: Arc::clone(release),
            dropped: Arc::clone(dropped),
            completed: Arc::clone(completed),
        }
    }
}

#[async_trait]
impl Extension for GatedQuiesceExtension {
    fn name(&self) -> &str {
        self.name
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        record(
            &self.log,
            format!(
                "quiesce:{}:{phase:?}:work_cancelled={}",
                self.name,
                scope.cancellation().is_cancelled()
            ),
        );
        if phase == self.gate_phase {
            record(
                &self.log,
                format!("quiesce-gate:{}:{phase:?}:entered", self.name),
            );
            self.entered.notify_one();
            let mut guard = DropFlag::new(Arc::clone(&self.dropped));
            self.release.notified().await;
            guard.disarm();
            self.completed.store(true, Ordering::SeqCst);
            record(
                &self.log,
                format!("quiesce-gate:{}:{phase:?}:released", self.name),
            );
            record(
                &self.log,
                format!("quiesce-gate:{}:{phase:?}:finalized", self.name),
            );
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct FailingQuiesceExtension {
    name: &'static str,
    required: &'static [&'static str],
    fail_phase: QuiescePhase,
    log: Log,
}

impl FailingQuiesceExtension {
    fn new(name: &'static str, fail_phase: QuiescePhase, log: &Log) -> Self {
        Self {
            name,
            required: &[],
            fail_phase,
            log: Arc::clone(log),
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }
}

#[async_trait]
impl Extension for FailingQuiesceExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        record(
            &self.log,
            format!(
                "quiesce:{}:{phase:?}:work_cancelled={}",
                self.name,
                scope.cancellation().is_cancelled()
            ),
        );
        if phase == self.fail_phase {
            return Err(CoreError::External {
                extension: self.name.to_string(),
                message: "quiesce failed".to_string(),
            });
        }
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FailureMode {
    Error,
    Panic,
}

struct LateRunExtension {
    name: &'static str,
    log: Log,
    started: Arc<Notify>,
    release: Arc<Notify>,
    mode: FailureMode,
}

impl LateRunExtension {
    fn new(
        name: &'static str,
        log: &Log,
        started: &Arc<Notify>,
        release: &Arc<Notify>,
        mode: FailureMode,
    ) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            started: Arc::clone(started),
            release: Arc::clone(release),
            mode,
        }
    }
}

#[async_trait]
impl Extension for LateRunExtension {
    fn name(&self) -> &str {
        self.name
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        self.started.notify_one();
        self.release.notified().await;
        match self.mode {
            FailureMode::Error => Err(CoreError::External {
                extension: self.name.to_string(),
                message: "run failed".to_string(),
            }),
            FailureMode::Panic => panic!("late run panic sentinel"),
        }
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct FailingRunExtension {
    name: &'static str,
    log: Log,
    mode: FailureMode,
}

impl FailingRunExtension {
    fn new(name: &'static str, log: &Log, mode: FailureMode) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            mode,
        }
    }
}

#[async_trait]
impl Extension for FailingRunExtension {
    fn name(&self) -> &str {
        self.name
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        match self.mode {
            FailureMode::Error => Err(CoreError::External {
                extension: self.name.to_string(),
                message: "run failed".to_string(),
            }),
            FailureMode::Panic => panic!("run panic sentinel"),
        }
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct ObserverPanicExtension {
    name: &'static str,
    log: Log,
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl ObserverPanicExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            authority: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Extension for ObserverPanicExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        *self.authority.lock().expect("authority slot poisoned") = Some(authority);
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope
            .config_store()
            .register_observer("test.panicking_observer", |_previous, _effective| {
                panic!("observer sentinel")
            })?;
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        let mut desired = ConfigDocument::new();
        desired.insert("boom".to_string(), serde_json::json!(true));
        let authority = self
            .authority
            .lock()
            .expect("authority slot poisoned")
            .clone()
            .expect("source authority bound before run");
        let result = authority.propose_reload(&scope, desired).await;
        let outcome = match result {
            Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
                format!("panicked:{observer_id}:{version}")
            }
            Err(error) => format!("error:{error}"),
            Ok(_) => "reloaded".to_string(),
        };
        record(&self.log, format!("run:{}:reload:{outcome}", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct InternalGate {
    open: AtomicBool,
}

impl InternalGate {
    fn new() -> Self {
        Self {
            open: AtomicBool::new(true),
        }
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
    }

    fn try_admit(&self) -> bool {
        self.is_open()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SealAction {
    NoSeal,
    PublishSelf,
    AwaitRootPublish,
}

struct DrainConsumerExtension {
    name: &'static str,
    log: Log,
    derived: Arc<AtomicUsize>,
    last_payload: Arc<AtomicUsize>,
    gate: Arc<InternalGate>,
    receiver: AsyncMutex<Option<EventReceiver<u32>>>,
    started: Arc<Notify>,
    expected_events: usize,
    seal_action: SealAction,
    post_seal_release: Arc<Notify>,
    post_seal_done: Arc<Notify>,
}

impl DrainConsumerExtension {
    fn new(
        name: &'static str,
        log: &Log,
        expected_events: usize,
        seal_action: SealAction,
    ) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            derived: Arc::new(AtomicUsize::new(0)),
            last_payload: Arc::new(AtomicUsize::new(0)),
            gate: Arc::new(InternalGate::new()),
            receiver: AsyncMutex::new(None),
            started: Arc::new(Notify::new()),
            expected_events,
            seal_action,
            post_seal_release: Arc::new(Notify::new()),
            post_seal_done: Arc::new(Notify::new()),
        }
    }

    fn derived(&self) -> usize {
        self.derived.load(Ordering::SeqCst)
    }

    fn last_payload(&self) -> usize {
        self.last_payload.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Extension for DrainConsumerExtension {
    fn name(&self) -> &str {
        self.name
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let receiver = scope
            .event_bus()
            .subscribe(&DRAIN_TOPIC, ScopeFilter::All)?;
        *self.receiver.lock().await = Some(receiver);
        record(&self.log, format!("run:{}:subscribed", self.name));
        self.started.notify_one();
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress => {
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:StopIngress:work_cancelled={}",
                        self.name,
                        scope.cancellation().is_cancelled()
                    ),
                );
            }
            QuiescePhase::DrainProducers => {
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainProducers:gate-open={}",
                        self.name,
                        self.gate.is_open()
                    ),
                );
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainProducers:internal-admitted={}",
                        self.name,
                        self.gate.try_admit()
                    ),
                );
                for index in 0..self.expected_events {
                    let envelope = {
                        let mut receiver = self.receiver.lock().await;
                        receiver
                            .as_mut()
                            .expect("consumer receiver must be installed by run")
                            .recv()
                            .await
                            .expect("consumer receiver closed before expected drain event")
                    };
                    let payload = *envelope.payload;
                    self.derived.fetch_add(1, Ordering::SeqCst);
                    self.last_payload.store(payload as usize, Ordering::SeqCst);
                    record(
                        &self.log,
                        format!(
                            "quiesce:{}:DrainProducers:received:{index}:{payload}",
                            self.name
                        ),
                    );
                }
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainProducers:drained:derived={}:last={}",
                        self.name,
                        self.derived(),
                        self.last_payload()
                    ),
                );
            }
            QuiescePhase::DrainObservers => {
                self.gate.close();
                record(
                    &self.log,
                    format!("quiesce:{}:DrainObservers:sealed", self.name),
                );
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainObservers:internal-admitted={}",
                        self.name,
                        self.gate.try_admit()
                    ),
                );
                match self.seal_action {
                    SealAction::NoSeal => {
                        let _ = self.receiver.lock().await.take();
                        record(
                            &self.log,
                            format!("quiesce:{}:DrainObservers:fence-complete", self.name),
                        );
                    }
                    SealAction::PublishSelf => {
                        let _ = self.receiver.lock().await.take();
                        record(
                            &self.log,
                            format!("quiesce:{}:DrainObservers:fence-complete", self.name),
                        );
                        let published = scope
                            .event_bus()
                            .publish(&DRAIN_TOPIC, scope, "consumer-post-fence", None, 99)
                            .await;
                        record(
                            &self.log,
                            format!(
                                "quiesce:{}:DrainObservers:post-fence-publish:{published:?}",
                                self.name
                            ),
                        );
                        let published = scope
                            .event_bus()
                            .publish(
                                &ZERO_SUBSCRIBER_TOPIC,
                                scope,
                                "consumer-zero-subscribers",
                                None,
                                100,
                            )
                            .await;
                        record(
                            &self.log,
                            format!(
                                "quiesce:{}:DrainObservers:post-fence-zero-subscriber-publish:{published:?}",
                                self.name
                            ),
                        );
                    }
                    SealAction::AwaitRootPublish => {
                        let _ = self.receiver.lock().await.take();
                        record(
                            &self.log,
                            format!("quiesce:{}:DrainObservers:fence-complete", self.name),
                        );
                        self.post_seal_release.notify_one();
                        self.post_seal_done.notified().await;
                        record(
                            &self.log,
                            format!(
                                "quiesce:{}:DrainObservers:post-seal-root-publish-ack",
                                self.name
                            ),
                        );
                    }
                }
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainObservers:persist:derived={}:last={}",
                        self.name,
                        self.derived(),
                        self.last_payload()
                    ),
                );
                record(
                    &self.log,
                    format!("quiesce:{}:DrainObservers:complete", self.name),
                );
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct DelayedProducerExtension {
    name: &'static str,
    log: Log,
    release: Arc<Notify>,
    run_ready: Arc<Notify>,
    publish_ready: Arc<Notify>,
    task: AsyncMutex<Option<tokio::task::JoinHandle<CoreResult<()>>>>,
}

impl DelayedProducerExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            release: Arc::new(Notify::new()),
            run_ready: Arc::new(Notify::new()),
            publish_ready: Arc::new(Notify::new()),
            task: AsyncMutex::new(None),
        }
    }
}

#[async_trait]
impl Extension for DelayedProducerExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn after(&self) -> &[&str] {
        &["consumer"]
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let scope_for_publish = scope.clone();
        let log = Arc::clone(&self.log);
        let release = Arc::clone(&self.release);
        let publish_ready = Arc::clone(&self.publish_ready);
        let task: tokio::task::JoinHandle<CoreResult<()>> = tokio::spawn(async move {
            let topic = DRAIN_TOPIC;
            let bus = scope_for_publish.event_bus().clone();
            let publish = bus.publish(&topic, &scope_for_publish, "producer", None, 7);
            tokio::pin!(publish);
            record(&log, "producer:publish-future-created");
            publish_ready.notify_one();
            release.notified().await;
            match publish.await {
                Ok(id) => {
                    record(&log, format!("producer:publish-ok:{id}"));
                    Ok(())
                }
                Err(error) => Err(error),
            }
        });
        *self.task.lock().await = Some(task);
        self.run_ready.notify_one();
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress => {
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:StopIngress:work_cancelled={}",
                        self.name,
                        scope.cancellation().is_cancelled()
                    ),
                );
            }
            QuiescePhase::DrainProducers => {
                record(
                    &self.log,
                    format!("quiesce:{}:DrainProducers:release", self.name),
                );
                self.release.notify_one();
                let task = self
                    .task
                    .lock()
                    .await
                    .take()
                    .expect("producer task must be installed by run");
                task.await.expect("producer publication task panicked")?;
                record(
                    &self.log,
                    format!("quiesce:{}:DrainProducers:joined", self.name),
                );
            }
            QuiescePhase::DrainObservers => {
                record(
                    &self.log,
                    format!("quiesce:{}:DrainObservers", self.name),
                );
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[tokio::test]
async fn init_reaches_initialized_without_backend_or_lifecycle_participants() {
    let log = log();
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("solo", &log))
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();
    engine.init().await.unwrap();
    assert!(!root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    engine.shutdown().await.unwrap();
    assert_eq!(prefixed(&entries(&log), "quiesce:"), Vec::<String>::new());
    assert_eq!(prefixed(&entries(&log), "shutdown:"), vec!["shutdown:solo"]);
}

#[tokio::test]
async fn graceful_request_runs_quiesce_phases_once_in_order_with_live_work_token() {
    let log = log();
    let started = Arc::new(Notify::new());
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("c", &log).requires(&["b"]))
        .unwrap()
        .register(PhaseExtension::new("a", &log).notifying(&started))
        .unwrap()
        .register(PhaseExtension::new("b", &log).requires(&["a"]))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    started.notified().await;
    root.request_shutdown();
    assert!(root.shutdown_signal().is_cancelled());
    assert!(
        !root.cancellation().is_cancelled(),
        "a graceful request must not cancel in-flight work"
    );
    run.await.unwrap().unwrap();
    assert!(root.cancellation().is_cancelled());

    let recorded = entries(&log);
    let lifecycle: Vec<String> = recorded
        .iter()
        .filter(|entry| entry.starts_with("quiesce:") || entry.starts_with("shutdown:"))
        .cloned()
        .collect();
    assert_eq!(
        lifecycle,
        vec![
            "quiesce:c:StopIngress:work_cancelled=false",
            "quiesce:b:StopIngress:work_cancelled=false",
            "quiesce:a:StopIngress:work_cancelled=false",
            "quiesce:c:DrainProducers:work_cancelled=false",
            "quiesce:b:DrainProducers:work_cancelled=false",
            "quiesce:a:DrainProducers:work_cancelled=false",
            "quiesce:a:DrainObservers:work_cancelled=false",
            "quiesce:b:DrainObservers:work_cancelled=false",
            "quiesce:c:DrainObservers:work_cancelled=false",
            "shutdown:c",
            "shutdown:b",
            "shutdown:a",
        ]
    );
    for name in ["a", "b", "c"] {
        assert!(recorded.contains(&format!("run:{name}")));
        assert!(recorded.contains(&format!("run:{name}:cancelled")));
    }
}

#[tokio::test]
async fn natural_all_ok_exit_runs_same_drain_once_and_shuts_down_in_reverse() {
    let log = log();
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("c", &log).requires(&["b"]).exit_ok())
        .unwrap()
        .register(PhaseExtension::new("a", &log).exit_ok())
        .unwrap()
        .register(PhaseExtension::new("b", &log).requires(&["a"]).exit_ok())
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    engine.run().await.unwrap();
    assert!(engine.root_scope().cancellation().is_cancelled());

    let recorded = entries(&log);
    let lifecycle: Vec<String> = recorded
        .iter()
        .filter(|entry| entry.starts_with("quiesce:") || entry.starts_with("shutdown:"))
        .cloned()
        .collect();
    assert_eq!(
        lifecycle,
        vec![
            "quiesce:c:StopIngress:work_cancelled=false",
            "quiesce:b:StopIngress:work_cancelled=false",
            "quiesce:a:StopIngress:work_cancelled=false",
            "quiesce:c:DrainProducers:work_cancelled=false",
            "quiesce:b:DrainProducers:work_cancelled=false",
            "quiesce:a:DrainProducers:work_cancelled=false",
            "quiesce:a:DrainObservers:work_cancelled=false",
            "quiesce:b:DrainObservers:work_cancelled=false",
            "quiesce:c:DrainObservers:work_cancelled=false",
            "shutdown:c",
            "shutdown:b",
            "shutdown:a",
        ]
    );
    assert!(prefixed(&recorded, "run:").iter().all(|entry| !entry.ends_with(":cancelled")));
}

#[tokio::test]
async fn already_cancelled_shutdown_intent_starts_drain_at_run_start() {
    let log = log();
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("solo", &log))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    root.request_shutdown();
    engine.run().await.unwrap();
    let recorded = entries(&log);
    assert_eq!(
        prefixed(&recorded, "quiesce:"),
        vec![
            "quiesce:solo:StopIngress:work_cancelled=false",
            "quiesce:solo:DrainProducers:work_cancelled=false",
            "quiesce:solo:DrainObservers:work_cancelled=false",
        ]
    );
    assert!(recorded.contains(&"run:solo:cancelled".to_string()));
}

#[tokio::test]
async fn exited_run_task_still_receives_every_phase_promptly() {
    let log = log();
    let exited_done = Arc::new(Notify::new());
    let waiting_started = Arc::new(Notify::new());
    let exited = PhaseExtension::new("exited", &log)
        .exit_ok()
        .notifying(&exited_done);
    let waiting = PhaseExtension::new("waiting", &log).notifying(&waiting_started);
    let engine = EngineBuilder::new()
        .register(exited)
        .unwrap()
        .register(waiting)
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    waiting_started.notified().await;
    exited_done.notified().await;
    tokio::task::yield_now().await;
    root.request_shutdown();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("drain must not block on an exited run task")
        .unwrap()
        .unwrap();

    let recorded = entries(&log);
    for phase in ["StopIngress", "DrainProducers", "DrainObservers"] {
        assert_eq!(
            prefixed(&recorded, &format!("quiesce:exited:{phase}:")),
            vec![format!("quiesce:exited:{phase}:work_cancelled=false")]
        );
    }
    assert!(recorded.contains(&"run:exited".to_string()));
    assert!(!recorded.contains(&"run:exited:cancelled".to_string()));
}

#[tokio::test(start_paused = true)]
async fn drain_timeout_expires_in_each_phase_and_drops_quiesce_future() {
    for gate_phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        let log = log();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        let started = Arc::new(Notify::new());
        let engine = EngineBuilder::new()
            .with_drain_timeout(Duration::from_millis(50))
            .with_shutdown_timeout(Duration::from_secs(5))
            .register(PhaseExtension::new("worker", &log).notifying(&started))
            .unwrap()
            .register(GatedQuiesceExtension::new(
                "gate",
                gate_phase,
                &log,
                &entered,
                &release,
                &dropped,
                &completed,
            ))
            .unwrap()
            .build()
            .unwrap();
        engine.init().await.unwrap();
        let root = engine.root_scope();
        let run = tokio::spawn(async move { engine.run().await });
        started.notified().await;
        root.request_shutdown();
        entered.notified().await;
        assert!(
            !root.cancellation().is_cancelled(),
            "work must stay live while quiesce is bounded by the drain deadline"
        );
        tokio::time::advance(Duration::from_millis(51)).await;

        match run.await.unwrap() {
            Err(CoreError::Timeout { operation, timeout_ms }) => {
                assert_eq!(operation, "graceful drain");
                assert_eq!(timeout_ms, 50);
            }
            other => panic!("expected graceful drain timeout, got {other:?}"),
        }
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            1,
            "the in-progress quiesce future must be dropped on deadline expiry"
        );
        assert!(!completed.load(Ordering::SeqCst));
        assert!(root.cancellation().is_cancelled());

        let recorded = entries(&log);
        let gate_entries = prefixed(&recorded, "quiesce:gate:");
        let expected_phases: Vec<String> = match gate_phase {
            QuiescePhase::StopIngress => vec!["StopIngress".to_string()],
            QuiescePhase::DrainProducers => {
                vec!["StopIngress".to_string(), "DrainProducers".to_string()]
            }
            QuiescePhase::DrainObservers => vec![
                "StopIngress".to_string(),
                "DrainProducers".to_string(),
                "DrainObservers".to_string(),
            ],
        };
        let expected_entries: Vec<String> = expected_phases
            .iter()
            .map(|phase| format!("quiesce:gate:{phase}:work_cancelled=false"))
            .collect();
        assert_eq!(gate_entries, expected_entries, "{recorded:?}");
        assert!(
            !recorded
                .iter()
                .any(|entry| entry.starts_with("quiesce-gate:gate:")
                    && (entry.ends_with(":released") || entry.ends_with(":finalized"))),
            "an expired quiesce must not complete or finalize: {recorded:?}"
        );
        assert!(recorded.contains(&"run:worker:cancelled".to_string()));
        assert!(recorded.contains(&"run:gate:cancelled".to_string()));
    }
}

#[tokio::test(start_paused = true)]
async fn drain_timeout_independent_of_shutdown_timeout_and_absent_is_unbounded() {
    for drain_timeout in [None, Some(Duration::from_secs(10))] {
        let log = log();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        let started = Arc::new(Notify::new());
        let mut builder = EngineBuilder::new().with_shutdown_timeout(Duration::from_millis(5));
        if let Some(timeout) = drain_timeout {
            builder = builder.with_drain_timeout(timeout);
        }
        let engine = builder
            .register(PhaseExtension::new("worker", &log).notifying(&started))
            .unwrap()
            .register(GatedQuiesceExtension::new(
                "gate",
                QuiescePhase::DrainObservers,
                &log,
                &entered,
                &release,
                &dropped,
                &completed,
            ))
            .unwrap()
            .build()
            .unwrap();
        engine.init().await.unwrap();
        let root = engine.root_scope();
        let run = tokio::spawn(async move { engine.run().await });
        started.notified().await;
        root.request_shutdown();
        entered.notified().await;

        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(
            !run.is_finished(),
            "shutdown_timeout must not bound graceful drain"
        );
        assert!(!root.cancellation().is_cancelled());
        release.notify_one();

        run.await.unwrap().unwrap();
        assert!(completed.load(Ordering::SeqCst));
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        let recorded = entries(&log);
        assert!(recorded.contains(
            &"quiesce-gate:gate:DrainObservers:released".to_string()
        ));
        assert!(recorded.contains(
            &"quiesce-gate:gate:DrainObservers:finalized".to_string()
        ));
        assert!(recorded.contains(&"run:gate:cancelled".to_string()));
    }
}

#[tokio::test]
async fn quiesce_error_aborts_remaining_phases_and_is_run_phase_error() {
    let log = log();
    let started = Arc::new(Notify::new());
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("c", &log).requires(&["b"]))
        .unwrap()
        .register(PhaseExtension::new("a", &log).notifying(&started))
        .unwrap()
        .register(
            FailingQuiesceExtension::new("b", QuiescePhase::DrainProducers, &log)
                .requires(&["a"]),
        )
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    started.notified().await;
    root.request_shutdown();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "b");
            assert_eq!(message, "quiesce failed");
        }
        other => panic!("expected quiesce error, got {other:?}"),
    }
    assert!(root.cancellation().is_cancelled());
    let recorded = entries(&log);
    for name in ["a", "b", "c"] {
        assert!(
            recorded.contains(&format!("quiesce:{name}:StopIngress:work_cancelled=false")),
            "{recorded:?}"
        );
    }
    assert!(recorded.contains(&"quiesce:c:DrainProducers:work_cancelled=false".to_string()));
    assert!(recorded.contains(&"quiesce:b:DrainProducers:work_cancelled=false".to_string()));
    assert!(
        !recorded.contains(&"quiesce:a:DrainProducers:work_cancelled=false".to_string()),
        "remaining DrainProducers callbacks must be skipped: {recorded:?}"
    );
    assert!(
        prefixed(&recorded, "quiesce:a:DrainObservers:").is_empty()
            && prefixed(&recorded, "quiesce:b:DrainObservers:").is_empty()
            && prefixed(&recorded, "quiesce:c:DrainObservers:").is_empty(),
        "DrainObservers must be skipped after a DrainProducers error: {recorded:?}"
    );
    assert_eq!(
        prefixed(&recorded, "shutdown:"),
        vec!["shutdown:c", "shutdown:b", "shutdown:a"]
    );
    for name in ["a", "b", "c"] {
        assert!(recorded.contains(&format!("run:{name}:cancelled")));
    }
}

#[tokio::test]
async fn fatal_run_error_or_panic_during_drain_aborts_remaining_phases() {
    for mode in [FailureMode::Error, FailureMode::Panic] {
        let log = log();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        let started = Arc::new(Notify::new());
        let failure_release = Arc::new(Notify::new());
        let engine = EngineBuilder::new()
            .with_shutdown_timeout(Duration::from_secs(5))
            .register(LateRunExtension::new(
                "late",
                &log,
                &started,
                &failure_release,
                mode,
            ))
            .unwrap()
            .register(GatedQuiesceExtension::new(
                "gate",
                QuiescePhase::StopIngress,
                &log,
                &entered,
                &release,
                &dropped,
                &completed,
            ))
            .unwrap()
            .build()
            .unwrap();
        engine.init().await.unwrap();
        let root = engine.root_scope();
        let run = tokio::spawn(async move { engine.run().await });
        started.notified().await;
        root.request_shutdown();
        entered.notified().await;
        failure_release.notify_one();

        match (mode, run.await.unwrap()) {
            (FailureMode::Error, Err(CoreError::External { extension, message })) => {
                assert_eq!(extension, "late");
                assert_eq!(message, "run failed");
            }
            (FailureMode::Panic, Err(CoreError::External { extension, message })) => {
                assert_eq!(extension, "<unknown>");
                assert!(message.contains("panic"), "unexpected message: {message}");
            }
            (_, other) => panic!("expected fatal run failure, got {other:?}"),
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(!completed.load(Ordering::SeqCst));
        assert!(root.cancellation().is_cancelled());
        let recorded = entries(&log);
        assert!(recorded.contains(
            &"quiesce-gate:gate:StopIngress:entered".to_string()
        ));
        assert!(
            !recorded
                .iter()
                .any(|entry| entry.starts_with("quiesce:gate:DrainProducers:")
                    || entry.starts_with("quiesce:gate:DrainObservers:")
                    || entry.ends_with(":released")
                    || entry.ends_with(":finalized")),
            "fatal run failure must abort remaining drain: {recorded:?}"
        );
        assert!(recorded.contains(&"shutdown:late".to_string()));
        assert!(recorded.contains(&"shutdown:gate".to_string()));
    }
}

#[tokio::test]
async fn fatal_run_failure_before_drain_skips_quiesce() {
    for mode in [FailureMode::Error, FailureMode::Panic] {
        let log = log();
        let engine = EngineBuilder::new()
            .with_shutdown_timeout(Duration::from_secs(5))
            .register(FailingRunExtension::new("boom", &log, mode))
            .unwrap()
            .register(PhaseExtension::new("worker", &log))
            .unwrap()
            .build()
            .unwrap();
        engine.init().await.unwrap();
        match (mode, engine.run().await) {
            (FailureMode::Error, Err(CoreError::External { extension, message })) => {
                assert_eq!(extension, "boom");
                assert_eq!(message, "run failed");
            }
            (FailureMode::Panic, Err(CoreError::External { extension, message })) => {
                assert_eq!(extension, "<unknown>");
                assert!(message.contains("panic"), "unexpected message: {message}");
            }
            (_, other) => panic!("expected fatal run failure, got {other:?}"),
        }
        let recorded = entries(&log);
        assert_eq!(prefixed(&recorded, "quiesce:"), Vec::<String>::new());
        assert!(recorded.contains(&"shutdown:boom".to_string()));
        assert!(recorded.contains(&"shutdown:worker".to_string()));
    }
}

#[tokio::test]
async fn forced_shutdown_during_drain_aborts_remaining_phases() {
    let log = log();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicBool::new(false));
    let started = Arc::new(Notify::new());
    let engine = EngineBuilder::new()
        .with_shutdown_timeout(Duration::from_secs(5))
        .register(PhaseExtension::new("worker", &log).notifying(&started))
        .unwrap()
        .register(GatedQuiesceExtension::new(
            "gate",
            QuiescePhase::StopIngress,
            &log,
            &entered,
            &release,
            &dropped,
            &completed,
        ))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    started.notified().await;
    root.request_shutdown();
    entered.notified().await;
    root.request_forced_shutdown();
    assert!(root.cancellation().is_cancelled());

    run.await.unwrap().unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(!completed.load(Ordering::SeqCst));
    assert!(root.shutdown_signal().is_cancelled());
    let recorded = entries(&log);
    assert!(
        !recorded.iter().any(|entry| entry.starts_with("quiesce:gate:DrainProducers:")
            || entry.starts_with("quiesce:gate:DrainObservers:")
            || entry.ends_with(":released")
            || entry.ends_with(":finalized")),
        "forced cancellation must abort remaining drain: {recorded:?}"
    );
    assert!(recorded.contains(&"run:worker:cancelled".to_string()));
    assert!(recorded.contains(&"run:gate:cancelled".to_string()));
}

#[tokio::test]
async fn forced_root_cancellation_skips_quiesce_and_returns_ok() {
    let log = log();
    let started = Arc::new(Notify::new());
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("solo", &log).notifying(&started))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    started.notified().await;
    root.request_forced_shutdown();
    run.await.unwrap().unwrap();

    assert!(root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    let recorded = entries(&log);
    assert_eq!(prefixed(&recorded, "quiesce:"), Vec::<String>::new());
    assert!(recorded.contains(&"run:solo:cancelled".to_string()));
    assert!(recorded.contains(&"shutdown:solo".to_string()));
}

#[tokio::test]
async fn forced_cancellation_with_failed_run_task_propagates_the_error() {
    let log = log();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let engine = EngineBuilder::new()
        .with_shutdown_timeout(Duration::from_secs(5))
        .register(LateRunExtension::new(
            "late",
            &log,
            &started,
            &release,
            FailureMode::Error,
        ))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    started.notified().await;
    root.request_forced_shutdown();
    assert!(root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    release.notify_one();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "late");
            assert_eq!(message, "run failed");
        }
        other => panic!("expected the failed run task to win over Ok, got {other:?}"),
    }
    let recorded = entries(&log);
    assert_eq!(prefixed(&recorded, "quiesce:"), Vec::<String>::new());
    assert!(recorded.contains(&"shutdown:late".to_string()));
}

#[tokio::test]
async fn child_scope_cancel_does_not_fire_root_signals_or_skip_graceful_drain() {
    let log = log();
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("solo", &log).exit_ok())
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let child = root.fork();
    child.cancel();
    assert!(child.cancellation().is_cancelled());
    assert!(!root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());

    engine.run().await.unwrap();
    assert!(root.cancellation().is_cancelled());
    let recorded = entries(&log);
    assert_eq!(
        prefixed(&recorded, "quiesce:"),
        vec![
            "quiesce:solo:StopIngress:work_cancelled=false",
            "quiesce:solo:DrainProducers:work_cancelled=false",
            "quiesce:solo:DrainObservers:work_cancelled=false",
        ]
    );
}

#[tokio::test]
async fn shutdown_without_run_never_invokes_quiesce() {
    let log = log();
    let engine = EngineBuilder::new()
        .register(PhaseExtension::new("solo", &log))
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    engine.shutdown().await.unwrap();
    let recorded = entries(&log);
    assert_eq!(prefixed(&recorded, "quiesce:"), Vec::<String>::new());
    assert!(recorded.contains(&"shutdown:solo".to_string()));
    assert!(engine.root_scope().cancellation().is_cancelled());
}

#[tokio::test]
async fn panicking_config_observer_force_cancels_work_and_skips_graceful_drain() {
    let log = log();
    let engine = EngineBuilder::new()
        .register(ObserverPanicExtension::new("observer", &log))
        .unwrap()
        .register(PhaseExtension::new("fence", &log))
        .unwrap()
        .with_config_source_coordinator("observer")
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();

    match engine.run().await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "test.panicking_observer");
            assert_eq!(version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    assert!(root.cancellation().is_cancelled());
    assert!(
        !root.shutdown_signal().is_cancelled(),
        "an observer panic uses forced cancellation, never the shutdown-intent token"
    );
    let recorded = entries(&log);
    assert!(
        recorded.contains(&"run:observer:reload:panicked:test.panicking_observer:2".to_string()),
        "{recorded:?}"
    );
    assert_eq!(prefixed(&recorded, "quiesce:"), Vec::<String>::new());
    assert_eq!(
        prefixed(&recorded, "shutdown:"),
        vec!["shutdown:fence", "shutdown:observer"]
    );
}

#[tokio::test]
async fn drain_delivers_delayed_pre_admitted_publication_exactly_once() {
    let log = log();
    let consumer = Arc::new(DrainConsumerExtension::new(
        "consumer",
        &log,
        1,
        SealAction::NoSeal,
    ));
    let consumer_started = Arc::clone(&consumer.started);
    let producer = Arc::new(DelayedProducerExtension::new("producer", &log));
    let producer_run_ready = Arc::clone(&producer.run_ready);
    let producer_publish_ready = Arc::clone(&producer.publish_ready);
    let consumer_extension: Arc<dyn Extension> = consumer.clone();
    let producer_extension: Arc<dyn Extension> = producer.clone();
    let engine = EngineBuilder::new()
        .register_arc(consumer_extension)
        .unwrap()
        .register_arc(producer_extension)
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    consumer_started.notified().await;
    producer_run_ready.notified().await;
    producer_publish_ready.notified().await;
    root.request_shutdown();
    run.await.unwrap().unwrap();

    let recorded = entries(&log);
    assert_eq!(
        prefixed(&recorded, "quiesce:consumer:DrainProducers:received"),
        vec!["quiesce:consumer:DrainProducers:received:0:7"]
    );
    assert_eq!(consumer.derived(), 1);
    assert_eq!(consumer.last_payload(), 7);
    assert_eq!(
        prefixed(&recorded, "quiesce:consumer:DrainObservers:persist:"),
        vec!["quiesce:consumer:DrainObservers:persist:derived=1:last=7"]
    );
    let publish_ok = prefixed(&recorded, "producer:publish-ok:");
    assert_eq!(publish_ok.len(), 1, "{recorded:?}");

    assert!(
        index_of(&recorded, "producer:publish-future-created")
            < index_of(&recorded, "quiesce:producer:StopIngress:work_cancelled=false")
    );
    assert!(
        index_of(&recorded, "quiesce:producer:StopIngress:work_cancelled=false")
            < index_of(&recorded, "quiesce:consumer:StopIngress:work_cancelled=false")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:StopIngress:work_cancelled=false")
            < index_of(&recorded, "quiesce:producer:DrainProducers:release")
    );
    assert!(
        index_of(&recorded, "quiesce:producer:DrainProducers:release")
            < index_of(&recorded, &publish_ok[0])
    );
    assert!(
        index_of(&recorded, &publish_ok[0])
            < index_of(&recorded, "quiesce:producer:DrainProducers:joined")
    );
    assert!(
        index_of(&recorded, "quiesce:producer:DrainProducers:joined")
            < index_of(&recorded, "quiesce:consumer:DrainProducers:received:0:7")
    );
    assert!(recorded.contains(&"quiesce:consumer:DrainProducers:gate-open=true".to_string()));
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:internal-admitted=true"
        ) < index_of(&recorded, "quiesce:consumer:DrainProducers:received:0:7")
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:drained:derived=1:last=7"
        ) < index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:persist:derived=1:last=7")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:persist:derived=1:last=7")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
            < index_of(&recorded, "shutdown:consumer")
    );
}

#[tokio::test]
async fn drain_observers_seal_refuses_late_internal_calls_and_publications() {
    let log = log();
    let consumer = Arc::new(DrainConsumerExtension::new(
        "consumer",
        &log,
        0,
        SealAction::PublishSelf,
    ));
    let consumer_started = Arc::clone(&consumer.started);
    let consumer_extension: Arc<dyn Extension> = consumer.clone();
    let engine = EngineBuilder::new()
        .register_arc(consumer_extension)
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    consumer_started.notified().await;
    root.request_shutdown();
    run.await.unwrap().unwrap();

    assert_eq!(consumer.derived(), 0);
    assert_eq!(consumer.last_payload(), 0);
    let recorded = entries(&log);
    assert!(prefixed(&recorded, "quiesce:consumer:DrainProducers:received").is_empty());
    assert_eq!(
        prefixed(&recorded, "quiesce:consumer:DrainObservers:persist:"),
        vec!["quiesce:consumer:DrainObservers:persist:derived=0:last=0"]
    );
    assert!(recorded.contains(&"quiesce:consumer:DrainProducers:gate-open=true".to_string()));
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:internal-admitted=true"
        ) < index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:drained:derived=0:last=0"
        )
    );

    let post_fence = prefixed(
        &recorded,
        "quiesce:consumer:DrainObservers:post-fence-publish:",
    );
    assert_eq!(post_fence.len(), 1, "{recorded:?}");
    assert!(post_fence[0].contains("Ok("), "{post_fence:?}");
    let post_fence_zero = prefixed(
        &recorded,
        "quiesce:consumer:DrainObservers:post-fence-zero-subscriber-publish:",
    );
    assert_eq!(post_fence_zero.len(), 1, "{recorded:?}");
    assert!(post_fence_zero[0].contains("Ok("), "{post_fence_zero:?}");
    assert!(
        !recorded
            .iter()
            .any(|entry| entry.contains("post-seal-publish")),
        "the seal-to-fence race must not be pinned: {recorded:?}"
    );

    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
            < index_of(
                &recorded,
                "quiesce:consumer:DrainObservers:internal-admitted=false"
            )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainObservers:internal-admitted=false"
        ) < index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
            < index_of(&recorded, &post_fence[0])
    );
    assert!(
        index_of(&recorded, &post_fence[0]) < index_of(&recorded, &post_fence_zero[0])
    );
    assert!(
        index_of(&recorded, &post_fence_zero[0])
            < index_of(&recorded, "quiesce:consumer:DrainObservers:persist:derived=0:last=0")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:persist:derived=0:last=0")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
    );
}

#[tokio::test]
async fn root_producer_pre_stop_publication_is_drained_and_post_fence_publish_is_ignored() {
    let log = log();
    let consumer = Arc::new(DrainConsumerExtension::new(
        "consumer",
        &log,
        1,
        SealAction::AwaitRootPublish,
    ));
    let consumer_started = Arc::clone(&consumer.started);
    let post_seal_release = Arc::clone(&consumer.post_seal_release);
    let post_seal_done = Arc::clone(&consumer.post_seal_done);
    let consumer_extension: Arc<dyn Extension> = consumer.clone();
    let engine = EngineBuilder::new()
        .register_arc(consumer_extension)
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });
    consumer_started.notified().await;

    let post_scope = root.clone();
    let post_bus = root.event_bus().clone();
    let post_log = Arc::clone(&log);
    let post_handle: tokio::task::JoinHandle<CoreResult<u64>> = tokio::spawn(async move {
        post_seal_release.notified().await;
        let topic = DRAIN_TOPIC;
        let published = post_bus
            .publish(&topic, &post_scope, "root-post-seal", None, 22)
            .await;
        record(
            &post_log,
            format!("root-post-seal-publish:{published:?}"),
        );
        post_seal_done.notify_one();
        published
    });

    let pre_scope = root.clone();
    let pre_bus = root.event_bus().clone();
    let pre_handle: tokio::task::JoinHandle<CoreResult<u64>> = tokio::spawn(async move {
        let topic = DRAIN_TOPIC;
        pre_bus
            .publish(&topic, &pre_scope, "root-pre-stop", None, 11)
            .await
    });
    let pre_id = pre_handle.await.unwrap().unwrap();
    record(&log, format!("root-pre-stop-publish:{pre_id}"));
    root.request_shutdown();
    run.await.unwrap().unwrap();
    let post_id = post_handle.await.unwrap().unwrap();

    assert!(post_id > pre_id);
    assert_eq!(consumer.derived(), 1);
    assert_eq!(consumer.last_payload(), 11);
    let recorded = entries(&log);
    assert_eq!(
        prefixed(&recorded, "quiesce:consumer:DrainProducers:received"),
        vec!["quiesce:consumer:DrainProducers:received:0:11"]
    );
    let post_publish = prefixed(&recorded, "root-post-seal-publish:");
    assert_eq!(post_publish.len(), 1, "{recorded:?}");
    assert!(post_publish[0].contains("Ok("), "{post_publish:?}");
    let pre_publish = prefixed(&recorded, "root-pre-stop-publish:");
    assert_eq!(pre_publish.len(), 1, "{recorded:?}");
    assert_eq!(
        prefixed(&recorded, "quiesce:consumer:DrainObservers:persist:"),
        vec!["quiesce:consumer:DrainObservers:persist:derived=1:last=11"]
    );

    assert!(
        index_of(&recorded, &pre_publish[0])
            < index_of(&recorded, "quiesce:consumer:StopIngress:work_cancelled=false")
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:drained:derived=1:last=11"
        ) < index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
            < index_of(&recorded, &post_publish[0])
    );
    assert!(
        index_of(&recorded, &post_publish[0])
            < index_of(
                &recorded,
                "quiesce:consumer:DrainObservers:post-seal-root-publish-ack"
            )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainObservers:post-seal-root-publish-ack"
        ) < index_of(
            &recorded,
            "quiesce:consumer:DrainObservers:persist:derived=1:last=11"
        )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainObservers:persist:derived=1:last=11"
        ) < index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
            < index_of(&recorded, "shutdown:consumer")
    );
    assert!(
        prefixed(&recorded, "quiesce:")
            .iter()
            .all(|entry| entry.starts_with("quiesce:consumer")),
        "the root has no quiesce invocation: {recorded:?}"
    );
}
