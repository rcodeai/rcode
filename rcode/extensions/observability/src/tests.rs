//! Focused unit tests for `rcode-observability`.
//!
//! CTR-INV-07: every test uses a standalone `Scope`, isolated extensions (no global subscriber),
//! deterministic event/channel synchronization, and no environment/CWD mutation.

use super::*;
use crate::config::{LogFormat, ObservabilityConfig, NAMESPACE};
use crate::metrics::{
    CollectorState, StoredAgent, StoredLatency, StoredSession, StoredTurnUsage,
};
use rcode_core::{
    CheckpointBackend, CheckpointParticipant, CheckpointParticipation, ConfigDiagnostic,
    ConfigDocument, ConfigPath, ConfigReloadStatus, ConfigSourceAuthority, ConfigStore,
    ConfigValidationPayload, CoreError, EngineBuilder, EventEnvelope, EventReceiver, Extension,
    HookOutcome, InMemoryCheckpointBackend, QuiescePhase, Scope, ScopeFilter,
    HOOK_CONFIG_VALIDATE, TOPIC_CONFIG_RELOADED, TOPIC_CONFIG_RESTART_REQUIRED,
};

use rcode_protocol::{
    AgentId, AgentMetrics, ContextMode, DialogMessage, FinishReason, LlmErrorEvent,
    LlmRequestSentEvent, LlmResponseCompletedEvent, SessionClosedEvent, SessionCreatedEvent,
    SessionId, SessionMeta, SubagentCompletedEvent, SubagentSpawnedEvent, TokenUsage,
    ToolCallCompletedEvent, ToolCallResult, TurnCompletedEvent, TurnCompletionStatus, TurnId,
    ToolFeedback,
    TurnStartedEvent,
};
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Disclosure, EvidenceSet, FieldSourceEvidence, InputSyntax,
    OwnerDeclaration, PartialSection, PendingObservation, PresentationBatch,
    PresentationEvidence, PresentationInput, PresentationRequest, PresentationView,
    SectionAbsent, SectionNull, SourceFlags, UnknownFields,
};
use serde_json::json;
use std::sync::mpsc;
use std::sync::{Arc, Mutex as StdMutex};
use std::thread::JoinHandle;
use std::time::Duration;

fn document(section: serde_json::Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(NAMESPACE.to_string(), section);
    document
}

fn valid_section() -> serde_json::Value {
    json!({
        "log_filter": "info",
        "format": "compact",
        "log_file": null,
        "track_token_usage": true,
        "track_tool_latency": true,
        "track_subagent_tree": true,
    })
}

async fn validate_startup(root: &Scope) -> (HookOutcome, Option<ConfigDiagnostic>) {
    let current = root.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&current),
        candidate: current,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    let outcome = root
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, root, &mut payload)
        .await
        .expect("startup validation hook");
    (outcome, payload.rejection_reason)
}

fn assert_diagnostic(reason: &ConfigDiagnostic, field: &str, code: &str) {
    assert_eq!(reason.owner(), "observability", "unexpected owner: {reason}");
    assert_eq!(reason.field(), field, "unexpected field: {reason}");
    assert_eq!(reason.code(), code, "unexpected code: {reason}");
    assert!(!reason.guidance().is_empty(), "guidance must be actionable");
}

async fn init_and_activate(extension: &ObservabilityExtension, root: &Scope) {
    extension.init(root).await.expect("init");
    let (outcome, rejection) = validate_startup(root).await;
    assert!(
        matches!(outcome, HookOutcome::Continue),
        "startup validation rejected the candidate: {rejection:?}"
    );
    root.config_store()
        .freeze_startup()
        .expect("freeze startup registry");
    extension.post_init(root).await.expect("post-init");
}

#[tokio::test]
async fn validation_verifies_the_composition_graph_before_owner_facts() {
    let root = Scope::new_root(document(json!({ "log_filter": "credential-marker=wat" })));
    let extension = ObservabilityExtension::isolated();
    extension.init(&root).await.expect("init");
    let registry = root
        .require_service::<BindingRegistry>()
        .expect("shared binding registry");
    registry.register_owner(OwnerDeclaration::new(
        "observability.conflicting_owner",
        NAMESPACE,
        "observability.conflicting_owner.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        Vec::new(),
    ));

    let (outcome, rejection) = validate_startup(&root).await;
    assert!(matches!(outcome, HookOutcome::ShortCircuit));
    let rejection = rejection.expect("invalid graph rejects validation");
    assert_eq!(rejection.owner(), "observability");
    assert_eq!(rejection.field(), "binding_graph");
    assert_eq!(rejection.code(), "duplicate_owner");
    assert_eq!(
        rejection.guidance(),
        "register each owner name and namespace exactly once"
    );
    assert!(!rejection.to_string().contains("credential-marker"));
}


fn session(id: &str) -> SessionId {
    SessionId(id.to_string())
}

fn agent(id: &str) -> AgentId {
    AgentId(id.to_string())
}

fn turn(id: &str) -> TurnId {
    TurnId(id.to_string())
}

fn config_path(segments: &[&str]) -> ConfigPath {
    ConfigPath::new(segments.iter().copied()).expect("valid config path")
}

/// Mutates only the hot filter field in place. Output settings are normalized by their
/// comparators, so a replacement section that omits default-valued `format`/`log_file` is also
/// restart-equivalent (`OBS-DEC-05`); this helper simply keeps the hot-field update minimal.
fn set_log_filter(document: &mut ConfigDocument, filter: &str) {
    document
        .get_mut(NAMESPACE)
        .and_then(serde_json::Value::as_object_mut)
        .expect("observability section")
        .insert("log_filter".to_string(), json!(filter));
}

fn tool_result(call_id: &str, is_error: bool) -> ToolCallResult {
    ToolCallResult {
        call_id: call_id.to_string(),
        name: "shell".to_string(),
        output: "output".to_string(),
        is_error,
        truncated: false,
    }
}

/// Polls an observer receiver exactly once: a queued event wins over the immediately-ready
/// fallback, so absent events are detected without sleeps or timeouts.
async fn try_recv<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> Option<EventEnvelope<T>> {
    tokio::select! {
        biased;
        event = receiver.recv() => event,
        _ = std::future::ready(()) => None,
    }
}

/// Bounded cooperative yield loop: no sleeps, no arbitrary delays (`CTR-INV-07`).
async fn wait_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition was not observed within the bounded yield budget");
}

struct GateArm {
    expected: Option<(MetricKind, SamplePhase)>,
    entered: Option<mpsc::Sender<()>>,
    release: Option<mpsc::Receiver<()>>,
}

/// Test-only observer-entry gate. The dedicated run thread blocks here while the test runtime
/// commits a reload; no sleeps, environment, or CWD mutation (`CTR-INV-07`).
struct ObserverGate {
    arm: StdMutex<GateArm>,
    applied: StdMutex<mpsc::Sender<MetricKind>>,
}

impl ObserverGate {
    fn new(applied: mpsc::Sender<MetricKind>) -> Self {
        Self {
            arm: StdMutex::new(GateArm { expected: None, entered: None, release: None }),
            applied: StdMutex::new(applied),
        }
    }

    fn arm(
        &self,
        kind: MetricKind,
        phase: SamplePhase,
    ) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut arm = self.arm.lock().expect("observer gate arm lock");
        *arm = GateArm {
            expected: Some((kind, phase)),
            entered: Some(entered_tx),
            release: Some(release_rx),
        };
        (entered_rx, release_tx)
    }
}

impl ObserverEntryProbe for ObserverGate {
    fn at_sample(&self, kind: MetricKind, phase: SamplePhase) {
        let (entered, release) = {
            let mut arm = self.arm.lock().expect("observer gate arm lock");
            if arm.expected != Some((kind, phase)) {
                return;
            }
            arm.expected = None;
            (arm.entered.take(), arm.release.take())
        };
        if let Some(entered) = entered {
            let _ = entered.send(());
        }
        if let Some(release) = release {
            let _ = release.recv_timeout(Duration::from_secs(5));
        }
    }

    fn at_apply(&self, kind: MetricKind) {
        let applied = self.applied.lock().expect("observer gate applied lock");
        let _ = applied.send(kind);
    }
}

async fn gated_setup() -> (
    Scope,
    ConfigSourceAuthority,
    Arc<ObservabilityExtension>,
    Arc<ObserverGate>,
    mpsc::Receiver<MetricKind>,
) {
    let (root, authority) = Scope::new_root_with_config_source(document(valid_section()));
    let (applied_tx, applied_rx) = mpsc::channel();
    let gate = Arc::new(ObserverGate::new(applied_tx));
    let mut extension = ObservabilityExtension::isolated();
    extension.observer_probe = Some(gate.clone());
    let extension = Arc::new(extension);
    init_and_activate(&extension, &root).await;
    (root, authority, extension, gate, applied_rx)
}

fn spawn_gated_run(
    extension: Arc<ObservabilityExtension>,
    root: &Scope,
) -> JoinHandle<()> {
    let scope = root.clone();
    std::thread::Builder::new()
        .name("observability-gated-run".to_string())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("dedicated observability test runtime");
            runtime.block_on(async move {
                let _ = extension.run(scope).await;
            });
        })
        .expect("spawn dedicated observability run thread")
}

fn wait_entered(entered: mpsc::Receiver<()>) {
    entered
        .recv_timeout(Duration::from_secs(5))
        .expect("observer entry barrier");
}

fn wait_applied(applied: &mpsc::Receiver<MetricKind>, expected: MetricKind) {
    let actual = applied
        .recv_timeout(Duration::from_secs(5))
        .expect("observer apply signal");
    assert_eq!(actual, expected);
}

async fn reload_tracking(
    authority: &ConfigSourceAuthority,
    root: &Scope,
    token: bool,
    tool: bool,
    tree: bool,
) {
    let mut candidate = root.config().document().clone();
    {
        let section = candidate
            .get_mut(NAMESPACE)
            .and_then(serde_json::Value::as_object_mut)
            .expect("observability section");
        section.insert("track_token_usage".to_string(), json!(token));
        section.insert("track_tool_latency".to_string(), json!(tool));
        section.insert("track_subagent_tree".to_string(), json!(tree));
    }
    let outcome = authority
        .propose_reload(root, candidate)
        .await
        .expect("tracking reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(outcome.pending_paths.is_empty());
}

async fn publish_tool_completed(
    root: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    duration_ms: u64,
) {
    root.event_bus()
        .publish(
            &topics::TOOL_CALL_COMPLETED,
            root,
            "test",
            None,
            ToolCallCompletedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                result: tool_result("gate-tool", false),
                duration_ms,
                feedback: ToolFeedback::Standard,
            },
        )
        .await
        .expect("tool.call.completed");
}

async fn publish_turn_completed(
    root: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    input_tokens: u64,
    output_tokens: u64,
) {
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            root,
            "test",
            None,
            TurnCompletedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                final_content: Some("gate".to_string()),
                error: None,
                total_usage: TokenUsage { input_tokens, output_tokens, ..TokenUsage::default() },
                turn_metrics: None,
                operation_id: None,
            },
        )
        .await
        .expect("session.turn.completed");
}

async fn publish_subagent_spawned(
    root: &Scope,
    session_id: &SessionId,
    parent_agent_id: &AgentId,
    child_agent_id: &AgentId,
) {
    root.event_bus()
        .publish(
            &topics::AGENT_SUBAGENT_SPAWNED,
            root,
            "test",
            None,
            SubagentSpawnedEvent {
                session_id: session_id.clone(),
                parent_agent_id: parent_agent_id.clone(),
                child_agent_id: child_agent_id.clone(),
                depth: 1,
                context_mode: ContextMode::Isolated,
                task_summary: "gate".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("agent.subagent.spawned");
}

async fn finish_gated(
    root: Scope,
    extension: Arc<ObservabilityExtension>,
    run: JoinHandle<()>,
) {
    root.request_forced_shutdown();
    run.join().expect("dedicated observability run thread");
    extension.shutdown(&root).await.expect("shutdown");
}

#[tokio::test]
async fn tool_latency_samples_tracking_at_observer_processing_entry() {
    let (root, authority, extension, gate, applied) = gated_setup().await;
    let run = spawn_gated_run(Arc::clone(&extension), &root);
    let session_id = session("session-gate-tool");
    let agent_id = agent("agent-gate-tool");
    let turn_id = turn("turn-gate-tool");

    // Race 1: published before the disabling commit, but held before the entry sample.
    let (entered, release) = gate.arm(MetricKind::ToolLatency, SamplePhase::Before);
    publish_tool_completed(&root, &session_id, &agent_id, &turn_id, 25).await;
    wait_entered(entered);
    reload_tracking(&authority, &root, true, false, true).await;
    release.send(()).expect("release pre-sample tool event");
    wait_applied(&applied, MetricKind::ToolLatency);
    assert_eq!(extension.metrics.global_snapshot().total_tool_calls, 1);
    assert_eq!(extension.metrics.global_tool_latency().count, 0);
    assert_eq!(
        extension
            .metrics
            .session_tool_latency(&session_id)
            .expect("session latency")
            .count,
        0
    );

    // Race 2: sample enabled, hold before aggregation, disable in between; this event keeps the
    // sampled enabled tracking and the next event uses the disabling commit.
    reload_tracking(&authority, &root, true, true, true).await;
    let (entered, release) = gate.arm(MetricKind::ToolLatency, SamplePhase::After);
    publish_tool_completed(&root, &session_id, &agent_id, &turn_id, 40).await;
    wait_entered(entered);
    reload_tracking(&authority, &root, true, false, true).await;
    release.send(()).expect("release sampled tool event");
    wait_applied(&applied, MetricKind::ToolLatency);
    assert_eq!(extension.metrics.global_snapshot().total_tool_calls, 2);
    let latency = extension.metrics.global_tool_latency();
    assert_eq!(latency.count, 1);
    assert_eq!(latency.total_ms, 40);
    assert_eq!(latency.max_ms, 40);

    publish_tool_completed(&root, &session_id, &agent_id, &turn_id, 60).await;
    wait_applied(&applied, MetricKind::ToolLatency);
    assert_eq!(extension.metrics.global_snapshot().total_tool_calls, 3);
    assert_eq!(extension.metrics.global_tool_latency().count, 1);
    assert_eq!(
        extension
            .metrics
            .session_tool_latency(&session_id)
            .expect("session latency")
            .count,
        1
    );

    finish_gated(root, extension, run).await;
}

#[tokio::test]
async fn token_tracking_samples_tracking_at_observer_processing_entry() {
    let (root, authority, extension, gate, applied) = gated_setup().await;
    let run = spawn_gated_run(Arc::clone(&extension), &root);
    let session_id = session("session-gate-token");
    let agent_id = agent("agent-gate-token");

    // Race 1: queued before commit, then samples the disabled snapshot.
    let (entered, release) = gate.arm(MetricKind::Token, SamplePhase::Before);
    publish_turn_completed(
        &root,
        &session_id,
        &agent_id,
        &turn("turn-gate-token-1"),
        10,
        4,
    )
    .await;
    wait_entered(entered);
    reload_tracking(&authority, &root, false, true, true).await;
    release.send(()).expect("release pre-sample turn event");
    wait_applied(&applied, MetricKind::Token);
    assert_eq!(extension.metrics.global_snapshot().total_turns, 1);
    assert_eq!(extension.metrics.global_snapshot().total_input_tokens, 0);
    assert_eq!(extension.metrics.global_snapshot().total_output_tokens, 0);

    // Race 2: sample enabled, disable after sampling; the second event keeps its sample and the
    // third event observes the disabling commit.
    reload_tracking(&authority, &root, true, true, true).await;
    let (entered, release) = gate.arm(MetricKind::Token, SamplePhase::After);
    publish_turn_completed(
        &root,
        &session_id,
        &agent_id,
        &turn("turn-gate-token-2"),
        10,
        4,
    )
    .await;
    wait_entered(entered);
    reload_tracking(&authority, &root, false, true, true).await;
    release.send(()).expect("release sampled turn event");
    wait_applied(&applied, MetricKind::Token);
    assert_eq!(extension.metrics.global_snapshot().total_turns, 2);
    assert_eq!(extension.metrics.global_snapshot().total_input_tokens, 10);
    assert_eq!(extension.metrics.global_snapshot().total_output_tokens, 4);

    publish_turn_completed(
        &root,
        &session_id,
        &agent_id,
        &turn("turn-gate-token-3"),
        7,
        3,
    )
    .await;
    wait_applied(&applied, MetricKind::Token);
    assert_eq!(extension.metrics.global_snapshot().total_turns, 3);
    assert_eq!(extension.metrics.global_snapshot().total_input_tokens, 10);
    assert_eq!(extension.metrics.global_snapshot().total_output_tokens, 4);

    let snapshot = extension
        .metrics
        .session_snapshot(&session_id)
        .expect("session metrics");
    assert_eq!(snapshot.total_turns, 3);
    assert_eq!(snapshot.total_input_tokens, 10);
    assert_eq!(snapshot.total_output_tokens, 4);

    finish_gated(root, extension, run).await;
}

#[tokio::test]
async fn subagent_tree_samples_tracking_at_observer_processing_entry() {
    let (root, authority, extension, gate, applied) = gated_setup().await;
    let run = spawn_gated_run(Arc::clone(&extension), &root);
    let session_id = session("session-gate-tree");
    let parent_id = agent("agent-gate-tree-parent");
    let first_child = agent("agent-gate-tree-first");
    let second_child = agent("agent-gate-tree-second");
    let third_child = agent("agent-gate-tree-third");

    // Race 1: queued before commit, tree insertion sees the disabled sample.
    let (entered, release) = gate.arm(MetricKind::SubagentTree, SamplePhase::Before);
    publish_subagent_spawned(&root, &session_id, &parent_id, &first_child).await;
    wait_entered(entered);
    reload_tracking(&authority, &root, true, true, false).await;
    release.send(()).expect("release pre-sample spawn event");
    wait_applied(&applied, MetricKind::SubagentTree);
    assert_eq!(
        extension
            .metrics
            .global_snapshot()
            .total_subagents_spawned,
        1
    );
    assert!(extension
        .metrics
        .session_agents(&session_id)
        .expect("agent tree")
        .is_empty());

    // Race 2: tree enabled at sample, disabled before aggregation; this event inserts, while the
    // next event observes the disabling commit.
    reload_tracking(&authority, &root, true, true, true).await;
    let (entered, release) = gate.arm(MetricKind::SubagentTree, SamplePhase::After);
    publish_subagent_spawned(&root, &session_id, &parent_id, &second_child).await;
    wait_entered(entered);
    reload_tracking(&authority, &root, true, true, false).await;
    release.send(()).expect("release sampled spawn event");
    wait_applied(&applied, MetricKind::SubagentTree);
    assert_eq!(
        extension
            .metrics
            .global_snapshot()
            .total_subagents_spawned,
        2
    );
    let agents = extension
        .metrics
        .session_agents(&session_id)
        .expect("agent tree");
    assert!(agents.contains_key(&second_child));
    assert!(!agents.contains_key(&first_child));

    publish_subagent_spawned(&root, &session_id, &parent_id, &third_child).await;
    wait_applied(&applied, MetricKind::SubagentTree);
    assert_eq!(
        extension
            .metrics
            .global_snapshot()
            .total_subagents_spawned,
        3
    );
    let agents = extension
        .metrics
        .session_agents(&session_id)
        .expect("agent tree");
    assert_eq!(agents.len(), 1);
    assert!(agents.contains_key(&second_child));
    assert!(!agents.contains_key(&third_child));

    finish_gated(root, extension, run).await;
}

#[tokio::test]
async fn observed_events_are_queryable_through_the_metrics_reader_service() {
    let (root, authority) = Scope::new_root_with_config_source(document(valid_section()));
    let extension = Arc::new(ObservabilityExtension::isolated());
    init_and_activate(&extension, &root).await;
    let reader = root
        .require_service::<dyn MetricsReader>()
        .expect("MetricsReader service registered in root scope");
    assert_eq!(reader.global_snapshot(), AgentMetrics::default());

    let run = {
        let extension = Arc::clone(&extension);
        let scope = root.clone();
        tokio::spawn(async move { extension.run(scope).await })
    };

    let session_id = session("session-1");
    let agent_id = agent("agent-1");
    let turn_id = turn("turn-1");
    let bus = root.event_bus();

    bus.publish(
        &topics::SESSION_CREATED,
        &root,
        "test",
        None,
        SessionCreatedEvent {
            meta: SessionMeta {
                session_id: session_id.clone(),
                title: Some("test".to_string()),
                created_at_ms: 1,
                directory: None,
                tags: Vec::new(),
                metadata: std::collections::BTreeMap::new(),
                extra: serde_json::Map::new(),
            },
            scope_id: root.id(),
            operation_id: None,
        },
    )
    .await
    .expect("session.created");

    bus.publish(
        &topics::SESSION_TURN_STARTED,
        &root,
        "test",
        None,
        TurnStartedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            config_version: root.config().version(),
            operation_id: None,
        },
    )
    .await
    .expect("session.turn.started");

    bus.publish(
        &topics::LLM_REQUEST_SENT,
        &root,
        "test",
        None,
        LlmRequestSentEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            provider: "test-provider".to_string(),
            model: "test-model".to_string(),
            message_count: 1,
            tool_count: 0,
        },
    )
    .await
    .expect("llm.request.sent");

    bus.publish(
        &topics::LLM_RESPONSE_COMPLETED,
        &root,
        "test",
        None,
        LlmResponseCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            llm_call_id: None,
            message: DialogMessage::assistant("ok", Vec::new(), 2),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() },
        },
    )
    .await
    .expect("llm.response.completed");

    // Error payloads are observed but never logged raw (`OBS-EXC-03`).
    bus.publish(
        &topics::LLM_ERROR,
        &root,
        "test",
        None,
        LlmErrorEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            provider: "test-provider".to_string(),
            message: "provider failure".to_string(),
            retryable: false,
        },
    )
    .await
    .expect("llm.error");

    bus.publish(
        &topics::TOOL_CALL_STARTED,
        &root,
        "test",
        None,
        rcode_protocol::ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            call: rcode_protocol::ToolCallRequest {
                id: "call-1".to_string(),
                name: "shell".to_string(),
                arguments: serde_json::Map::new(),
            },
        },
    )
    .await
    .expect("tool.call.started");

    bus.publish(
        &topics::TOOL_CALL_COMPLETED,
        &root,
        "test",
        None,
        ToolCallCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            result: tool_result("call-1", false),
            duration_ms: 12,
            feedback: ToolFeedback::Standard,
        },
    )
    .await
    .expect("tool.call.completed");

    bus.publish(
        &topics::TOOL_CALL_COMPLETED,
        &root,
        "test",
        None,
        ToolCallCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            result: tool_result("call-2", true),
            duration_ms: 1_200,
            feedback: ToolFeedback::Standard,
        },
    )
    .await
    .expect("tool.call.completed");

    bus.publish(
        &topics::AGENT_SUBAGENT_SPAWNED,
        &root,
        "test",
        None,
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: agent_id.clone(),
            child_agent_id: agent("agent-1-1"),
            depth: 1,
            context_mode: ContextMode::Isolated,
            task_summary: "summarize".to_string(),
            operation_id: None,
        },
    )
    .await
    .expect("agent.subagent.spawned");

    bus.publish(
        &topics::AGENT_SUBAGENT_COMPLETED,
        &root,
        "test",
        None,
        SubagentCompletedEvent {
            session_id: session_id.clone(),
            parent_agent_id: agent_id.clone(),
            child_agent_id: agent("agent-1-1"),
            status: TurnCompletionStatus::Completed,
            output: "done".to_string(),
            total_usage: TokenUsage { input_tokens: 3, output_tokens: 2, ..TokenUsage::default() },
            turn_metrics: None,
            operation_id: None,
        },
    )
    .await
    .expect("agent.subagent.completed");

    bus.publish(
        &topics::SESSION_TURN_COMPLETED,
        &root,
        "test",
        None,
        TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            final_content: Some("done".to_string()),
            error: None,
            total_usage: TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() },
            turn_metrics: None,
            operation_id: None,
        },
    )
    .await
    .expect("session.turn.completed");

    let mut candidate = root.config().document().clone();
    set_log_filter(&mut candidate, "debug");
    let outcome = authority
        .propose_reload(&root, candidate)
        .await
        .expect("valid observability reload commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());

    wait_until(|| {
        let global = reader.global_snapshot();
        global.total_turns == 1
            && global.total_input_tokens == 10
            && global.total_output_tokens == 5
            && global.total_tool_calls == 2
            && global.failed_tool_calls == 1
            && global.total_subagents_spawned == 1
            && global.config_reloads_succeeded == 1
    })
    .await;

    let per_session = reader.session_snapshot(&session_id).expect("session snapshot");
    assert_eq!(per_session.total_turns, 1);
    assert_eq!(per_session.total_input_tokens, 10);
    assert_eq!(per_session.total_output_tokens, 5);
    assert_eq!(per_session.total_tool_calls, 2);
    assert_eq!(per_session.failed_tool_calls, 1);
    assert_eq!(per_session.total_subagents_spawned, 1);
    // Config reloads are process-wide; per-session counters stay clean.
    assert_eq!(per_session.config_reloads_succeeded, 0);
    assert_eq!(per_session.config_reloads_failed, 0);

    // The live reload changed tracking toggles (all still enabled in the partial candidate) and
    // committed the new filter without tearing down the metrics service.
    assert_eq!(
        root.config()
            .section::<ObservabilityConfig>(NAMESPACE)
            .expect("section")
            .expect("present")
            .log_filter,
        "debug"
    );

    // A rejected candidate still reaches the running observer as `config.reload.failed` and
    // leaves the committed snapshot untouched.
    let mut invalid = root.config().document().clone();
    invalid.insert(NAMESPACE.to_string(), json!({ "log_filter": "foo=wat" }));
    assert!(authority
        .propose_reload(&root, invalid)
        .await
        .is_err());
    wait_until(|| reader.global_snapshot().config_reloads_failed == 1).await;
    assert_eq!(root.config().version(), 2);
    assert_eq!(
        root.config()
            .section::<ObservabilityConfig>(NAMESPACE)
            .expect("section")
            .expect("present")
            .log_filter,
        "debug"
    );

    assert_eq!(extension.metrics.session_count(), 1);
    let latency = extension
        .metrics
        .session_tool_latency(&session_id)
        .expect("latency summary");
    assert_eq!(latency.count, 2);
    assert_eq!(latency.max_ms, 1_200);
    let agents = extension
        .metrics
        .session_agents(&session_id)
        .expect("agent tree");
    let child = agents.get(&agent("agent-1-1")).expect("subagent node");
    assert_eq!(child.parent.as_ref(), Some(&agent_id));
    assert_eq!(child.depth, 1);
    assert_eq!(child.input_tokens, 3);
    assert_eq!(child.output_tokens, 2);

    root.request_forced_shutdown();
    run.await.expect("run task").expect("run result");
    extension.shutdown(&root).await.expect("shutdown");
}

#[tokio::test]
async fn observer_subscriptions_never_backpressure_reliable_producers() {
    let root = Scope::new_root(ConfigDocument::new());
    let extension = ObservabilityExtension::isolated();
    extension.init(&root).await.expect("init");

    let session_id = session("session-burst");
    let agent_id = agent("agent-burst");
    let turn_id = turn("turn-burst");

    // The Reliable mpsc channel used by `subscribe` holds 256 envelopes. Publishing 300 before
    // draining would deadlock if observability had used a blocking subscription; the observer
    // ring is lossy instead (`DIR-INV-02`, `CTR-EVT-01`).
    let publish = async {
        for index in 0..300u64 {
            let event = TurnCompletedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: TokenUsage { input_tokens: index, output_tokens: index, ..TokenUsage::default() },
                turn_metrics: None,
                operation_id: None,
            };
            root.event_bus()
                .publish(&topics::SESSION_TURN_COMPLETED, &root, "test", None, event)
                .await
                .expect("observer publish must succeed");
        }
    };

    tokio::time::timeout(Duration::from_secs(5), publish)
        .await
        .expect("observer subscriptions must never backpressure Reliable producers");

    assert!(root.service::<dyn MetricsReader>().is_some());
}

#[tokio::test]
async fn invalid_candidates_are_rejected_without_altering_the_active_snapshot() {
    let (root, authority) = Scope::new_root_with_config_source(document(valid_section()));
    let extension = ObservabilityExtension::isolated();
    init_and_activate(&extension, &root).await;
    let original_version = root.config().version();

    let mut candidate = root.config().document().clone();
    candidate.insert(NAMESPACE.to_string(), json!({ "log_filter": "foo=wat" }));
    let error = authority
        .propose_reload(&root, candidate)
        .await
        .expect_err("invalid EnvFilter must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_diagnostic(&reason, "log_filter", "invalid_filter");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(root.config().version(), original_version);
    assert_eq!(
        root.config()
            .section::<ObservabilityConfig>(NAMESPACE)
            .expect("section")
            .expect("present")
            .log_filter,
        "info"
    );

    let mut candidate = root.config().document().clone();
    candidate.insert(NAMESPACE.to_string(), json!({ "format": "yaml" }));
    let error = authority
        .propose_reload(&root, candidate)
        .await
        .expect_err("malformed section must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_diagnostic(&reason, "format", "invalid_value");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(root.config().version(), original_version);

    let mut candidate = root.config().document().clone();
    candidate.insert(NAMESPACE.to_string(), json!({ "log_file": 17 }));
    let error = authority
        .propose_reload(&root, candidate)
        .await
        .expect_err("non-string log_file must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_diagnostic(&reason, "log_file", "invalid_type");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(root.config().version(), original_version);

    let mut candidate = root.config().document().clone();
    candidate.insert(NAMESPACE.to_string(), json!({ "track_tool_latency": "yes" }));
    let error = authority
        .propose_reload(&root, candidate)
        .await
        .expect_err("non-boolean tracking toggle must be rejected");
    match error {
        CoreError::ConfigReloadRejected { reason } => {
            assert_diagnostic(&reason, "track_tool_latency", "invalid_type");
        }
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
    assert_eq!(root.config().version(), original_version);

    let mut candidate = root.config().document().clone();
    set_log_filter(&mut candidate, "debug");
    let outcome = authority
        .propose_reload(&root, candidate)
        .await
        .expect("valid directive commits");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, original_version + 1);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(
        root.config()
            .section::<ObservabilityConfig>(NAMESPACE)
            .expect("section")
            .expect("present")
            .log_filter,
        "debug"
    );
}

#[tokio::test]
async fn partial_reload_keeps_output_settings_pending_and_applies_live_fields() {
    let (root, authority) = Scope::new_root_with_config_source(document(valid_section()));
    let extension = Arc::new(ObservabilityExtension::isolated());
    init_and_activate(&extension, &root).await;

    let expected_pending = || {
        vec![
            config_path(&[NAMESPACE, "format"]),
            config_path(&[NAMESPACE, "log_file"]),
        ]
    };
    assert_eq!(
        root.config_store().restart_required_paths(),
        expected_pending()
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let pending_log = dir.path().join("pending.log");
    let pending_log_value = pending_log.to_string_lossy().to_string();

    // Pending-only: only the restart-required output settings differ.
    let mut pending = root.config().document().clone();
    pending.insert(
        NAMESPACE.to_string(),
        json!({
            "log_filter": "info",
            "format": "json",
            "log_file": pending_log_value,
            "track_token_usage": true,
            "track_tool_latency": true,
            "track_subagent_tree": true,
        }),
    );
    let outcome = authority
        .propose_reload(&root, pending)
        .await
        .expect("pending-only partial reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 1);
    assert_eq!(outcome.pending_paths, expected_pending());
    assert_eq!(root.config().version(), 1);
    let active = root
        .config()
        .section::<ObservabilityConfig>(NAMESPACE)
        .expect("section")
        .expect("present");
    assert_eq!(active.format, LogFormat::Compact);
    assert_eq!(active.log_file, None);
    assert!(!pending_log.exists(), "pending log file must not be created");

    let run = {
        let extension = Arc::clone(&extension);
        let scope = root.clone();
        tokio::spawn(async move { extension.run(scope).await })
    };

    // Mixed reload: pending output settings plus hot filter/tracking fields. Core applies only the
    // unmarked effective fields; config.reloaded applies the hot filter, while tracking flags are
    // sampled from the active snapshot at each metric event's processing entry (`OBS-ACC-07`).
    let mut mixed = root.config().document().clone();
    mixed.insert(
        NAMESPACE.to_string(),
        json!({
            "log_filter": "error",
            "format": "json",
            "log_file": pending_log_value,
            "track_token_usage": false,
            "track_tool_latency": false,
            "track_subagent_tree": false,
        }),
    );
    let outcome = authority
        .propose_reload(&root, mixed)
        .await
        .expect("mixed partial reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(outcome.pending_paths, expected_pending());
    assert_eq!(root.config().version(), 2);
    let active = root
        .config()
        .section::<ObservabilityConfig>(NAMESPACE)
        .expect("section")
        .expect("present");
    assert_eq!(active.log_filter, "error");
    assert_eq!(active.format, LogFormat::Compact);
    assert_eq!(active.log_file, None);
    assert!(!pending_log.exists(), "pending log file must not be created");

    let reader = root
        .require_service::<dyn MetricsReader>()
        .expect("metrics service");

    // These events are published after the mixed reload was committed but possibly before the run
    // task drains config.reloaded. Each metric samples the active snapshot at processing entry, so
    // the new toggles gate these observations instead of the previous startup values.
    let probe_session = session("session-partial-live");
    let probe_agent = agent("agent-partial-live");
    let probe_turn = turn("turn-partial-live");
    let bus = root.event_bus();
    bus.publish(
        &topics::LLM_RESPONSE_COMPLETED,
        &root,
        "test",
        None,
        LlmResponseCompletedEvent {
            session_id: probe_session.clone(),
            agent_id: probe_agent.clone(),
            turn_id: probe_turn.clone(),
            llm_call_id: None,
            message: DialogMessage::assistant("partial-live", Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage { input_tokens: 7, output_tokens: 3, ..TokenUsage::default() },
        },
    )
    .await
    .expect("llm.response.completed");
    bus.publish(
        &topics::SESSION_TURN_COMPLETED,
        &root,
        "test",
        None,
        TurnCompletedEvent {
            session_id: probe_session.clone(),
            agent_id: probe_agent,
            turn_id: probe_turn,
            status: TurnCompletionStatus::Completed,
            final_content: Some("partial-live".to_string()),
            error: None,
            total_usage: TokenUsage { input_tokens: 7, output_tokens: 3, ..TokenUsage::default() },
            turn_metrics: None,
            operation_id: None,
        },
    )
    .await
    .expect("session.turn.completed");

    wait_until(|| {
        reader.global_snapshot().config_reloads_succeeded == 1
            && reader
                .session_snapshot(&probe_session)
                .is_some_and(|metrics| metrics.total_turns == 1)
    })
    .await;
    let probe_metrics = reader
        .session_snapshot(&probe_session)
        .expect("post-reload probe metrics");
    assert_eq!(probe_metrics.total_input_tokens, 0);
    assert_eq!(probe_metrics.total_output_tokens, 0);
    assert_eq!(reader.global_snapshot().total_input_tokens, 0);
    assert_eq!(reader.global_snapshot().total_output_tokens, 0);

    // Reverting the output settings to the active values clears all pending paths without a new
    // effective version or config.reloaded notification.
    let mut reverted = root.config().document().clone();
    reverted.insert(
        NAMESPACE.to_string(),
        json!({
            "log_filter": "error",
            "format": "compact",
            "log_file": null,
            "track_token_usage": false,
            "track_tool_latency": false,
            "track_subagent_tree": false,
        }),
    );
    let outcome = authority
        .propose_reload(&root, reverted)
        .await
        .expect("revert clears pending paths");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(root.config_store().pending_restart_paths().is_empty());

    root.request_forced_shutdown();
    run.await.expect("run task").expect("run result");
    extension.shutdown(&root).await.expect("shutdown");
}

#[tokio::test]
async fn cqc_keeps_hot_fields_live_while_format_and_log_file_stay_restart_required() {
    let (root, authority) = Scope::new_root_with_config_source(document(valid_section()));
    let extension = ObservabilityExtension::isolated();
    init_and_activate(&extension, &root).await;

    let directory = tempfile::tempdir().expect("tempdir");
    let pending_log = directory.path().join("pending.log");
    let pending_log_value = pending_log.to_string_lossy().to_string();
    let mut desired = root.config().document().clone();
    desired.insert(
        NAMESPACE.to_string(),
        json!({
            "log_filter": "debug",
            "format": "json",
            "log_file": pending_log_value,
            "track_token_usage": true,
            "track_tool_latency": false,
            "track_subagent_tree": true,
        }),
    );
    let outcome = authority
        .propose_reload(&root, desired)
        .await
        .expect("mixed hot and restart-required reload");

    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(
        outcome.pending_paths,
        vec![
            config_path(&[NAMESPACE, "format"]),
            config_path(&[NAMESPACE, "log_file"]),
        ]
    );
    let owner_bindings = lock(&extension.owner_bindings)
        .clone()
        .expect("initialized CQC owner");
    let effective = owner_bindings
        .evaluate(root.config())
        .expect("effective owner config");
    let tracking = owner_bindings
        .tracking(root.config())
        .expect("effective tracking facts");
    assert_eq!(effective.log_filter, "debug");
    assert_eq!(effective.format, LogFormat::Compact);
    assert_eq!(effective.log_file, None);
    assert!(!effective.track_tool_latency);
    assert!(!tracking.tool_latency);
    assert!(!pending_log.exists());

    extension.shutdown(&root).await.expect("shutdown");
}

#[tokio::test]
async fn output_setting_restart_equivalence_is_schema_default_normalized() {
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let extension = ObservabilityExtension::isolated();
    init_and_activate(&extension, &root).await;
    assert_eq!(
        root.config_store().restart_required_paths(),
        vec![
            config_path(&[NAMESPACE, "format"]),
            config_path(&[NAMESPACE, "log_file"]),
        ]
    );

    let mut restart = root
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("observe config.restart_required");
    let mut reloaded = root
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("observe config.reloaded");

    // Adding a present section that only spells out the default output settings is raw-only.
    let mut added = ConfigDocument::new();
    added.insert(
        NAMESPACE.to_string(),
        json!({ "log_filter": "info", "format": "compact" }),
    );
    let outcome = authority
        .propose_reload(&root, added.clone())
        .await
        .expect("explicit defaults are not restart-pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(root.config_store().pending_restart_paths().is_empty());
    assert!(
        try_recv(&mut restart).await.is_none(),
        "raw-only changes never emit config.restart_required"
    );
    assert!(
        try_recv(&mut reloaded).await.is_some(),
        "the raw representation is applied to the effective snapshot"
    );
    assert_eq!(root.config().document(), &added);

    // Removing the section again restores the same normalized defaults.
    let outcome = authority
        .propose_reload(&root, ConfigDocument::new())
        .await
        .expect("removing the section is not restart-pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 3);
    assert!(outcome.pending_paths.is_empty());
    assert!(try_recv(&mut restart).await.is_none());
    assert!(try_recv(&mut reloaded).await.is_some());

    // An omitted log_file and an explicit null both normalize to the stderr sink.
    let mut null_log = ConfigDocument::new();
    null_log.insert(
        NAMESPACE.to_string(),
        json!({ "log_file": null }),
    );
    let outcome = authority
        .propose_reload(&root, null_log.clone())
        .await
        .expect("omitted and null log_file are equivalent");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 4);
    assert!(outcome.pending_paths.is_empty());
    assert!(try_recv(&mut restart).await.is_none());
    assert!(try_recv(&mut reloaded).await.is_some());

    // Unknown keys are ignored exactly as serde ignores them.
    let mut unknown_key = ConfigDocument::new();
    unknown_key.insert(
        NAMESPACE.to_string(),
        json!({ "log_file": null, "unheard_of": { "nested": true } }),
    );
    let outcome = authority
        .propose_reload(&root, unknown_key.clone())
        .await
        .expect("unknown keys do not affect restart equivalence");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 5);
    assert!(outcome.pending_paths.is_empty());
    assert!(try_recv(&mut restart).await.is_none());
    assert!(try_recv(&mut reloaded).await.is_some());
    assert_eq!(root.config().document(), &unknown_key);

    extension.shutdown(&root).await.expect("shutdown");
}

#[tokio::test]
async fn presentation_requires_exact_complete_source_and_pending_evidence() {
    let root = Scope::new_root(document(json!({ "format": "json" })));
    let extension = ObservabilityExtension::isolated();
    extension.init(&root).await.expect("init");
    let (outcome, rejection) = validate_startup(&root).await;
    assert!(
        matches!(outcome, HookOutcome::Continue),
        "startup validation rejected the candidate: {rejection:?}"
    );

    let registry = root
        .require_service::<BindingRegistry>()
        .expect("shared binding registry");
    let graph = registry.verify().expect("verified graph");
    let owner_bindings = lock(&extension.owner_bindings)
        .clone()
        .expect("initialized CQC owner");
    assert!(
        owner_bindings.graph.get().is_none(),
        "validation must not install runtime graph state"
    );
    let metadata = graph
        .presentation_metadata_iter()
        .find(|metadata| metadata.key().name() == "observability.format")
        .expect("format presentation metadata")
        .clone();
    assert_eq!(
        metadata.syntax(),
        Some(InputSyntax::Enum(&["compact", "pretty", "json"]))
    );
    let snapshot = root.config();
    let source = SourceFlags {
        file: true,
        environment_override: true,
        extension_override: true,
        ..SourceFlags::default()
    };
    let source_evidence = || {
        metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence { path: *field.path(), source })
            .collect::<Vec<_>>()
    };
    let format_path = config_path(&[NAMESPACE, "format"]);
    let evidence = PresentationEvidence::from_exact_view(
        Arc::clone(&snapshot),
        EvidenceSet::new(
            source_evidence(),
            Some(PendingObservation::from_core_admission(
                Arc::clone(&snapshot),
                vec![format_path.clone()],
            )),
        ),
    );
    let request = PresentationRequest {
        view: PresentationView::Effective,
        metadata: metadata.clone(),
    };
    let input = PresentationInput::from_selected_view(
        PresentationView::Effective,
        Arc::clone(&snapshot),
        evidence,
    );
    let batch = PresentationBatch::new(vec![(request, input)], graph.clone())
        .expect("presentation batch");
    let rows = batch
        .dispatch(&root)
        .await
        .expect("presentation dispatch");
    let row = rows.first().expect("safe format row");
    assert!(matches!(
        &row.default,
        Disclosure::Known(Some(value)) if value.as_str() == "\"compact\""
    ));
    assert!(matches!(
        &row.effective,
        Disclosure::Known(value) if value.as_str() == "\"json\""
    ));
    assert!(matches!(&row.apply, Disclosure::Known(ApplyTiming::Restart)));
    assert!(matches!(&row.pending, Disclosure::Withheld));
    assert!(matches!(
        &row.origin,
        Disclosure::Withheld
    ));
    assert!(matches!(
        &row.source,
        Disclosure::Known(flags) if *flags == source
    ));

    let unrelated_snapshot = ConfigStore::new(ConfigDocument::new()).current();
    let mismatched = PresentationEvidence::from_exact_view(
        Arc::clone(&unrelated_snapshot),
        EvidenceSet::new(
            source_evidence(),
            Some(PendingObservation::from_exact_pin(
                Arc::clone(&unrelated_snapshot),
                vec![format_path],
            )),
        ),
    );
    let request = PresentationRequest {
        view: PresentationView::Pinned,
        metadata,
    };
    let input = PresentationInput::from_selected_view(
        PresentationView::Pinned,
        snapshot,
        mismatched,
    );
    let batch =
        PresentationBatch::new(vec![(request, input)], graph).expect("pinned presentation batch");
    let rows = batch
        .dispatch(&root)
        .await
        .expect("pinned presentation dispatch");
    assert_eq!(
        rows.len(),
        1,
        "incomplete mismatch evidence yields only the source-independent default row"
    );
    let row = rows.first().expect("default-only row");
    assert!(matches!(
        &row.default,
        Disclosure::Known(Some(value)) if value.as_str() == "\"compact\""
    ));
    assert!(
        matches!(&row.effective, Disclosure::Withheld),
        "mismatched snapshot evidence must not disclose config-derived effective values"
    );
    assert!(matches!(&row.apply, Disclosure::Withheld));
    assert!(matches!(&row.pending, Disclosure::Withheld));
    assert!(matches!(&row.origin, Disclosure::Withheld));
    assert!(matches!(&row.source, Disclosure::Withheld));
}

#[tokio::test]
async fn log_file_restart_equivalence_is_lexical_and_never_opens_pending_sinks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let active_log = dir.path().join("observability.log");
    let active_value = active_log.to_string_lossy().to_string();
    let (root, authority) = Scope::new_root_with_config_source(document(json!({
        "log_filter": "info",
        "format": "compact",
        "log_file": active_value,
    })));
    let extension = ObservabilityExtension::isolated();
    init_and_activate(&extension, &root).await;
    assert!(active_log.exists(), "the active sink is opened in post_init");
    std::fs::write(&active_log, b"active-sink-sentinel").expect("seed active log");

    let mut restart = root
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RESTART_REQUIRED, ScopeFilter::All)
        .expect("observe config.restart_required");
    let mut reloaded = root
        .event_bus()
        .subscribe_observer(&TOPIC_CONFIG_RELOADED, ScopeFilter::All)
        .expect("observe config.reloaded");

    // A lexically equal file-shaped spelling with redundant separators and a nonterminal `.`
    // component is raw-only (`OBS-API-04`, `OBS-ACC-08`).
    let parent = active_log.parent().expect("active log parent").display();
    let file_name = active_log
        .file_name()
        .expect("active log file name")
        .to_string_lossy();
    let equivalent = format!("{parent}//./{file_name}");
    assert_ne!(equivalent, active_value);
    let mut equivalent_document = root.config().document().clone();
    equivalent_document
        .get_mut(NAMESPACE)
        .and_then(serde_json::Value::as_object_mut)
        .expect("observability section")
        .insert("log_file".to_string(), json!(equivalent));
    let outcome = authority
        .propose_reload(&root, equivalent_document)
        .await
        .expect("lexically equal spelling is not restart-pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    assert!(try_recv(&mut restart).await.is_none());
    assert!(try_recv(&mut reloaded).await.is_some());
    assert_eq!(
        std::fs::read(&active_log).expect("read active log"),
        b"active-sink-sentinel".as_slice(),
        "equivalent spellings never truncate the active sink"
    );

    // A normalized difference is pending, keeps the active value, and opens no new sink or
    // parent directories (`OBS-API-04`).
    let pending_dir = dir.path().join("pending-directory");
    let pending_log = pending_dir.join("pending.log");
    let mut pending_document = root.config().document().clone();
    pending_document
        .get_mut(NAMESPACE)
        .and_then(serde_json::Value::as_object_mut)
        .expect("observability section")
        .insert("log_file".to_string(), json!(pending_log.to_string_lossy()));
    let outcome = authority
        .propose_reload(&root, pending_document)
        .await
        .expect("a differing log path is restart-pending");
    assert_eq!(outcome.status, ConfigReloadStatus::Partial);
    assert_eq!(outcome.version, 2);
    assert_eq!(
        outcome.pending_paths,
        vec![config_path(&[NAMESPACE, "log_file"])]
    );
    assert!(!pending_log.exists(), "a pending log file is never created");
    assert!(
        !pending_dir.exists(),
        "a pending log file never creates its parent directories"
    );
    let event = try_recv(&mut restart)
        .await
        .expect("config.restart_required event");
    assert_eq!(event.payload.version, 2);
    assert_eq!(
        event.payload.pending_paths,
        vec![config_path(&[NAMESPACE, "log_file"])]
    );
    assert!(
        try_recv(&mut reloaded).await.is_none(),
        "a pending-only reload publishes no config.reloaded"
    );

    // Re-proposing the active document clears the pending path without a new version.
    let outcome = authority
        .propose_reload(&root, root.config().document().clone())
        .await
        .expect("reverting clears pending paths");
    assert_eq!(outcome.status, ConfigReloadStatus::Unchanged);
    assert_eq!(outcome.version, 2);
    assert!(outcome.pending_paths.is_empty());
    let event = try_recv(&mut restart)
        .await
        .expect("empty config.restart_required event");
    assert!(event.payload.pending_paths.is_empty());
    assert!(try_recv(&mut reloaded).await.is_none());
    assert_eq!(
        std::fs::read(&active_log).expect("read active log"),
        b"active-sink-sentinel".as_slice()
    );

    // Comparing nonexistent paths must not canonicalize, stat, or open them.
    let missing_dir = dir.path().join("missing-directory");
    let missing_log = missing_dir.join("observability.log");
    let missing_equivalent = format!("{}//./observability.log", missing_dir.display());
    let active_document = document(json!({ "log_file": missing_log.to_string_lossy() }));
    let desired_document = document(json!({ "log_file": missing_equivalent }));
    assert!(
        crate::config::log_file_comparator(
            &active_document,
            &desired_document,
            &config_path(&[NAMESPACE, "log_file"]),
        )
        .expect("nonexistent paths compare without filesystem access"),
        "lexically equal missing paths are restart-equivalent"
    );
    assert!(!missing_dir.exists());

    // A symlink alias is a lexical mismatch: no canonicalization or resolution occurs.
    #[cfg(unix)]
    {
        let before_alias = root.config().document().clone();
        let alias = dir.path().join("observability-alias.log");
        std::os::unix::fs::symlink(&active_log, &alias).expect("create symlink alias");
        let mut alias_document = root.config().document().clone();
        alias_document
            .get_mut(NAMESPACE)
            .and_then(serde_json::Value::as_object_mut)
            .expect("observability section")
            .insert("log_file".to_string(), json!(alias.to_string_lossy()));
        let outcome = authority
            .propose_reload(&root, alias_document)
            .await
            .expect("a symlink alias is restart-pending");
        assert_eq!(outcome.status, ConfigReloadStatus::Partial);
        assert_eq!(outcome.version, 2);
        assert_eq!(
            outcome.pending_paths,
            vec![config_path(&[NAMESPACE, "log_file"])]
        );
        assert_eq!(root.config().document(), &before_alias);
        assert!(try_recv(&mut restart).await.is_some());
        assert!(try_recv(&mut reloaded).await.is_none());
        assert_eq!(
            std::fs::read(&active_log).expect("read active log"),
            b"active-sink-sentinel".as_slice()
        );
    }

    extension.shutdown(&root).await.expect("shutdown");
}

#[tokio::test]
async fn session_close_keeps_metrics_queryable_and_clears_the_agent_tree() {
    let root = Scope::new_root(ConfigDocument::new());
    let extension = Arc::new(ObservabilityExtension::isolated());
    init_and_activate(&extension, &root).await;
    let reader = root
        .require_service::<dyn MetricsReader>()
        .expect("metrics service");

    let run = {
        let extension = Arc::clone(&extension);
        let scope = root.clone();
        tokio::spawn(async move { extension.run(scope).await })
    };

    let session_id = session("session-close");
    let agent_id = agent("agent-close");
    let turn_id = turn("turn-close");
    root.event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &root,
            "test",
            None,
            SessionCreatedEvent {
                meta: SessionMeta {
                    session_id: session_id.clone(),
                    title: None,
                    created_at_ms: 1,
                    directory: None,
                    tags: Vec::new(),
                    metadata: std::collections::BTreeMap::new(),
                    extra: serde_json::Map::new(),
                },
                scope_id: root.id(),
                operation_id: None,
            },
        )
        .await
        .expect("session.created");
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &root,
            "test",
            None,
            TurnStartedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                config_version: 1,
                operation_id: None,
            },
        )
        .await
        .expect("session.turn.started");
    root.event_bus()
        .publish(
            &topics::AGENT_SUBAGENT_SPAWNED,
            &root,
            "test",
            None,
            SubagentSpawnedEvent {
                session_id: session_id.clone(),
                parent_agent_id: agent_id,
                child_agent_id: agent("agent-close-child"),
                depth: 1,
                context_mode: ContextMode::Isolated,
                task_summary: "task".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("agent.subagent.spawned");

    wait_until(|| {
        extension
            .metrics
            .session_agents(&session_id)
            .map(|agents| agents.len() == 2)
            .unwrap_or(false)
    })
    .await;

    root.event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &root,
            "test",
            None,
            SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "client requested".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("session.closed");

    wait_until(|| {
        extension
            .metrics
            .session_agents(&session_id)
            .map(|agents| agents.is_empty())
            .unwrap_or(false)
    })
    .await;

    assert!(reader.session_snapshot(&session_id).is_some());
    assert_eq!(extension.metrics.session_count(), 1);

    root.request_forced_shutdown();
    run.await.expect("run task").expect("run result");
    extension.shutdown(&root).await.expect("shutdown");
}

#[test]
fn config_serde_roundtrips_and_defaults() {
    let partial: ObservabilityConfig =
        serde_json::from_value(json!({ "log_filter": "warn" })).expect("partial config");
    assert_eq!(partial.log_filter, "warn");
    assert_eq!(partial.format, LogFormat::Compact);
    assert!(partial.log_file.is_none());
    assert!(partial.track_token_usage);
    assert!(partial.track_tool_latency);
    assert!(partial.track_subagent_tree);

    let empty: ObservabilityConfig =
        serde_json::from_value(json!({})).expect("empty config uses defaults");
    assert_eq!(empty.log_filter, "info");
    assert_eq!(empty.format, LogFormat::Compact);

    let formats: [(&str, LogFormat); 3] = [
        ("compact", LogFormat::Compact),
        ("pretty", LogFormat::Pretty),
        ("json", LogFormat::Json),
    ];
    for (serialized, expected) in formats {
        let parsed: LogFormat =
            serde_json::from_value(json!(serialized)).expect("known format");
        assert_eq!(parsed, expected);
    }
}

// ---------------------------------------------------------------------------------------
// Checkpoint participation (`OBS-API-05`, `OBS-ACC-09`)
// ---------------------------------------------------------------------------------------

fn checkpoint_document() -> ConfigDocument {
    document(json!({
        "log_filter": "info,observability_checkpoint_secret=trace",
        "format": "compact",
        "log_file": null,
        "track_token_usage": true,
        "track_tool_latency": true,
        "track_subagent_tree": true,
    }))
}

fn checkpoint_participant(extension: &ObservabilityExtension) -> Arc<dyn CheckpointParticipant> {
    match extension.checkpoint_participation() {
        CheckpointParticipation::Participant(participant) => participant,
        CheckpointParticipation::Stateless => {
            panic!("observability must declare a checkpoint participant")
        }
    }
}

async fn quiesce_observers(extension: &ObservabilityExtension, root: &Scope) {
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        extension.quiesce(root, phase).await.expect("quiesce phase");
    }
}

async fn publish_turn_started(
    root: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
) {
    root.event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            root,
            "test",
            None,
            TurnStartedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                config_version: root.config().version(),
                operation_id: None,
            },
        )
        .await
        .expect("session.turn.started");
}

async fn publish_llm_usage(
    root: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    input_tokens: u64,
    output_tokens: u64,
) {
    root.event_bus()
        .publish(
            &topics::LLM_RESPONSE_COMPLETED,
            root,
            "test",
            None,
            LlmResponseCompletedEvent {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                llm_call_id: None,
                message: DialogMessage::assistant("ok", Vec::new(), 2),
                finish_reason: FinishReason::Stop,
                usage: TokenUsage { input_tokens, output_tokens, ..TokenUsage::default() },
            },
        )
        .await
        .expect("llm.response.completed");
}

async fn publish_session_created(root: &Scope, session_id: &SessionId) {
    root.event_bus()
        .publish(
            &topics::SESSION_CREATED,
            root,
            "test",
            None,
            SessionCreatedEvent {
                meta: SessionMeta {
                    session_id: session_id.clone(),
                    title: Some("checkpoint".to_string()),
                    created_at_ms: 1,
                    directory: None,
                    tags: Vec::new(),
                    metadata: std::collections::BTreeMap::new(),
                    extra: serde_json::Map::new(),
                },
                scope_id: root.id(),
                operation_id: None,
            },
        )
        .await
        .expect("session.created");
}

async fn publish_session_closed(root: &Scope, session_id: &SessionId) {
    root.event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            root,
            "test",
            None,
            SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "checkpoint".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("session.closed");
}

#[tokio::test]
async fn checkpoint_drains_queued_observers_and_restores_the_complete_metrics_state() {
    let root = Scope::new_root(checkpoint_document());
    let extension = Arc::new(ObservabilityExtension::isolated());
    init_and_activate(&extension, &root).await;

    let live = session("session-live");
    let live_agent = agent("agent-live");
    let straddling_turn = turn("turn-straddling");
    let child = agent("agent-child");

    publish_session_created(&root, &live).await;
    publish_turn_started(&root, &live, &live_agent, &straddling_turn).await;
    publish_llm_usage(&root, &live, &live_agent, &straddling_turn, 10, 5).await;
    publish_tool_completed(&root, &live, &live_agent, &straddling_turn, 12).await;
    publish_subagent_spawned(&root, &live, &live_agent, &child).await;
    root.event_bus()
        .publish(
            &topics::AGENT_SUBAGENT_COMPLETED,
            &root,
            "test",
            None,
            SubagentCompletedEvent {
                session_id: live.clone(),
                parent_agent_id: live_agent.clone(),
                child_agent_id: child.clone(),
                status: TurnCompletionStatus::Completed,
                output: "done".to_string(),
                total_usage: TokenUsage { input_tokens: 3, output_tokens: 2, ..TokenUsage::default() },
                turn_metrics: None,
                operation_id: None,
            },
        )
        .await
        .expect("agent.subagent.completed");

    // A closed session fixture: rows cleared from the tree/turns but counters retained. Seeded
    // directly so the per-topic drain order cannot re-add rows after the close event.
    let closed = session("session-closed");
    let closed_agent = agent("agent-closed");
    let enabled = TrackingConfig::default();
    extension.metrics.record_session_created(&closed);
    extension.metrics.record_turn_started(enabled, &closed, &closed_agent);
    extension.metrics.record_tool_completed(enabled, &closed, true, 1_200);
    extension.metrics.record_turn_completed(
        enabled,
        &closed,
        &closed_agent,
        &turn("turn-closed"),
        TurnCompletionStatus::Completed,
        TokenUsage { input_tokens: 4, output_tokens: 1, ..TokenUsage::default() },
    );
    publish_session_closed(&root, &closed).await;

    // No `run` loop: every queued event must be applied by the DrainObservers phase itself.
    quiesce_observers(&extension, &root).await;
    assert_eq!(extension.metrics.global_snapshot().total_tool_calls, 2);
    assert_eq!(extension.metrics.global_snapshot().total_input_tokens, 14);
    assert_eq!(extension.metrics.session_count(), 2);

    let participant = checkpoint_participant(&extension);
    assert_eq!(participant.schema_version(), 1);
    let payload = participant.capture(&root).await.expect("capture");
    let text = std::str::from_utf8(&payload).expect("payload is utf8 json");
    assert!(!text.contains("observability_checkpoint_secret"));
    assert!(!text.contains("log_filter"));
    assert!(!text.contains("log_file"));
    assert!(!text.contains("track_token_usage"));

    let captured: CollectorState = serde_json::from_slice(&payload).expect("decode payload");
    assert_eq!(captured.sessions.len(), 2);
    assert_eq!(captured.global.total_turns, 1);
    assert_eq!(captured.global.total_input_tokens, 14);
    assert_eq!(captured.global.total_output_tokens, 6);
    assert_eq!(captured.global.total_tool_calls, 2);
    assert_eq!(captured.global.failed_tool_calls, 1);
    assert_eq!(captured.global.total_subagents_spawned, 1);
    assert_eq!(captured.global_tool_latency.count, 2);
    assert_eq!(captured.global_tool_latency.total_ms, 1_212);
    assert_eq!(captured.global_tool_latency.max_ms, 1_200);
    assert_eq!(captured.global_tool_latency.buckets.len(), 8);
    assert_eq!(captured.global_tool_latency.buckets[1], 1);
    assert_eq!(captured.global_tool_latency.buckets[5], 1);

    let live_row = captured
        .sessions
        .iter()
        .find(|row| row.session_id == live)
        .expect("live session row");
    assert_eq!(live_row.metrics.total_turns, 0);
    assert_eq!(live_row.metrics.total_input_tokens, 10);
    assert_eq!(live_row.metrics.total_output_tokens, 5);
    assert_eq!(live_row.metrics.total_tool_calls, 1);
    assert_eq!(live_row.metrics.total_subagents_spawned, 1);
    assert_eq!(live_row.agents.len(), 2);
    let live_node = live_row
        .agents
        .iter()
        .find(|row| row.agent_id == live_agent)
        .expect("live agent node");
    assert_eq!(live_node.input_tokens, 10);
    assert_eq!(live_node.output_tokens, 5);
    assert_eq!(live_node.status, None);
    let child_node = live_row
        .agents
        .iter()
        .find(|row| row.agent_id == child)
        .expect("subagent node");
    assert_eq!(child_node.parent, Some(live_agent.clone()));
    assert_eq!(child_node.depth, 1);
    assert_eq!(child_node.input_tokens, 3);
    assert_eq!(child_node.output_tokens, 2);
    assert_eq!(child_node.status, Some(TurnCompletionStatus::Completed));
    assert_eq!(live_row.turns.len(), 1);
    assert_eq!(live_row.turns[0].agent_id, live_agent);
    assert_eq!(live_row.turns[0].turn_id, straddling_turn);
    assert_eq!(live_row.turns[0].observed, TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() });
    assert_eq!(live_row.turns[0].total, None);
    assert_eq!(live_row.turns[0].added, TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() });

    let closed_row = captured
        .sessions
        .iter()
        .find(|row| row.session_id == closed)
        .expect("closed session row");
    assert_eq!(closed_row.metrics.total_turns, 1);
    assert_eq!(closed_row.metrics.total_input_tokens, 4);
    assert_eq!(closed_row.metrics.total_tool_calls, 1);
    assert_eq!(closed_row.metrics.failed_tool_calls, 1);
    assert!(closed_row.agents.is_empty());
    assert!(closed_row.turns.is_empty());
    assert_eq!(closed_row.tool_latency.count, 1);
    assert_eq!(closed_row.tool_latency.max_ms, 1_200);

    // Deterministic bytes: an unchanged collector serializes identically.
    let repeated = participant.capture(&root).await.expect("second capture");
    assert_eq!(payload, repeated);

    // Two-phase restore into a fresh extension: prepare performs no live mutation.
    let (restored_root, restored_authority) =
        Scope::new_root_with_config_source(checkpoint_document());
    let restored = Arc::new(ObservabilityExtension::isolated());
    init_and_activate(&restored, &restored_root).await;
    let restored_participant = checkpoint_participant(&restored);
    let prepared = restored_participant
        .prepare_restore(&restored_root, 1, &payload)
        .await
        .expect("prepare restore");
    assert_eq!(
        restored.metrics.global_snapshot(),
        AgentMetrics::default(),
        "prepare must not mutate live metrics"
    );
    restored_participant
        .apply_restore(&restored_root, prepared)
        .await
        .expect("apply restore");

    assert_eq!(restored.metrics.global_snapshot(), extension.metrics.global_snapshot());
    assert_eq!(restored.metrics.global_tool_latency(), extension.metrics.global_tool_latency());
    assert_eq!(restored.metrics.session_snapshot(&live), extension.metrics.session_snapshot(&live));
    assert_eq!(
        restored.metrics.session_snapshot(&closed),
        extension.metrics.session_snapshot(&closed)
    );
    assert_eq!(
        restored.metrics.session_tool_latency(&live),
        extension.metrics.session_tool_latency(&live)
    );
    assert_eq!(
        restored.metrics.session_tool_latency(&closed),
        extension.metrics.session_tool_latency(&closed)
    );
    let original_agents = extension.metrics.session_agents(&live).expect("original agents");
    let restored_agents = restored.metrics.session_agents(&live).expect("restored agents");
    assert_eq!(restored_agents.len(), original_agents.len());
    for (id, original) in original_agents {
        let restored_node = restored_agents.get(&id).expect("restored agent node");
        assert_eq!(restored_node.parent, original.parent);
        assert_eq!(restored_node.depth, original.depth);
        assert_eq!(restored_node.input_tokens, original.input_tokens);
        assert_eq!(restored_node.output_tokens, original.output_tokens);
        assert_eq!(restored_node.status, original.status);
    }
    assert!(restored
        .metrics
        .session_agents(&closed)
        .expect("closed agents")
        .is_empty());

    // The restored `TurnUsage` reconciles a straddling turn completion without double counting.
    restored.metrics.record_turn_completed(
        enabled,
        &live,
        &live_agent,
        &straddling_turn,
        TurnCompletionStatus::Completed,
        TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() },
    );
    let live_after = restored.metrics.session_snapshot(&live).expect("live snapshot");
    assert_eq!(live_after.total_turns, 1);
    assert_eq!(live_after.total_input_tokens, 10);
    assert_eq!(live_after.total_output_tokens, 5);
    let global_after = restored.metrics.global_snapshot();
    assert_eq!(global_after.total_turns, 2);
    assert_eq!(global_after.total_input_tokens, 14);
    assert_eq!(global_after.total_output_tokens, 6);
    assert_eq!(
        restored
            .metrics
            .session_agents(&live)
            .expect("agents after reconcile")
            .get(&live_agent)
            .expect("live node")
            .status,
        Some(TurnCompletionStatus::Completed)
    );

    // A regular hot reload still works after restore: the filter applies live, the restore-time
    // metrics are not recomputed, and no checkpoint path swaps the subscriber or sink.
    let restored_run = {
        let extension = Arc::clone(&restored);
        let scope = restored_root.clone();
        tokio::spawn(async move { extension.run(scope).await })
    };
    let mut candidate = restored_root.config().document().clone();
    set_log_filter(&mut candidate, "debug");
    let outcome = restored_authority
        .propose_reload(&restored_root, candidate)
        .await
        .expect("post-restore reload");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(outcome.version, 2);
    wait_until(|| restored.metrics.global_snapshot().config_reloads_succeeded == 1).await;
    assert_eq!(restored.metrics.global_snapshot().total_input_tokens, 14);
    assert_eq!(
        restored.metrics.session_tool_latency(&live),
        extension.metrics.session_tool_latency(&live)
    );

    restored_root.request_forced_shutdown();
    restored_run.await.expect("restored run task").expect("restored run result");

    extension.shutdown(&root).await.expect("shutdown source");
    restored.shutdown(&restored_root).await.expect("shutdown restored");
}

fn valid_checkpoint_state() -> CollectorState {
    let latency = || StoredLatency {
        count: 1,
        total_ms: 5,
        max_ms: 5,
        buckets: vec![1, 0, 0, 0, 0, 0, 0, 0],
    };
    CollectorState {
        global: AgentMetrics { total_tool_calls: 1, ..AgentMetrics::default() },
        global_tool_latency: latency(),
        sessions: vec![StoredSession {
            session_id: session("session-restore"),
            metrics: AgentMetrics { total_tool_calls: 1, ..AgentMetrics::default() },
            tool_latency: latency(),
            agents: vec![StoredAgent {
                agent_id: agent("agent-restore"),
                parent: None,
                depth: 0,
                input_tokens: 10,
                output_tokens: 5,
                status: None,
            }],
            turns: vec![StoredTurnUsage {
                agent_id: agent("agent-restore"),
                turn_id: turn("turn-restore"),
                observed: TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() },
                total: None,
                added: TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() },
            }],
        }],
    }
}

async fn reject_payload(
    participant: &Arc<dyn CheckpointParticipant>,
    root: &Scope,
    schema_version: u32,
    payload: &[u8],
) {
    let error = match participant.prepare_restore(root, schema_version, payload).await {
        Ok(_) => panic!("payload must be rejected"),
        Err(error) => error,
    };
    assert!(matches!(&error, CoreError::Checkpoint(_)));
    let rendered = format!("{error:?}");
    assert!(!rendered.contains("session-restore"));
    assert!(!rendered.contains("agent-restore"));
}

#[tokio::test]
async fn checkpoint_restore_fails_closed_on_unknown_malformed_or_inconsistent_payloads() {
    let extension = ObservabilityExtension::isolated();
    let participant = checkpoint_participant(&extension);
    let root = Scope::new_root(ConfigDocument::new());

    let valid = serde_json::to_vec(&valid_checkpoint_state()).expect("encode valid state");
    assert!(
        participant.prepare_restore(&root, 1, &valid).await.is_ok(),
        "the canonical version-1 payload must prepare"
    );

    reject_payload(&participant, &root, 2, &valid).await;
    reject_payload(&participant, &root, 1, b"not-json").await;

    let decoded: serde_json::Value = serde_json::from_slice(&valid).expect("valid json");

    let mut duplicate_session = decoded.clone();
    {
        let rows = duplicate_session["sessions"].as_array_mut().expect("session rows");
        let row = rows[0].clone();
        rows.push(row);
    }
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&duplicate_session).expect("duplicate session payload"),
    )
    .await;

    let mut duplicate_agent = decoded.clone();
    {
        let agents = duplicate_agent["sessions"][0]["agents"]
            .as_array_mut()
            .expect("agent rows");
        let row = agents[0].clone();
        agents.push(row);
    }
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&duplicate_agent).expect("duplicate agent payload"),
    )
    .await;

    let mut duplicate_turn = decoded.clone();
    {
        let turns = duplicate_turn["sessions"][0]["turns"]
            .as_array_mut()
            .expect("turn rows");
        let row = turns[0].clone();
        turns.push(row);
    }
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&duplicate_turn).expect("duplicate turn payload"),
    )
    .await;

    let mut wrong_bucket_count = decoded.clone();
    wrong_bucket_count["global_tool_latency"]["buckets"] = json!([0, 1, 0, 0, 0, 0, 0]);
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&wrong_bucket_count).expect("bucket layout payload"),
    )
    .await;

    let mut inconsistent_count = decoded.clone();
    inconsistent_count["global_tool_latency"]["count"] = json!(2);
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&inconsistent_count).expect("histogram count payload"),
    )
    .await;

    let mut inconsistent_max = decoded.clone();
    inconsistent_max["sessions"][0]["tool_latency"]["max_ms"] = json!(6);
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&inconsistent_max).expect("histogram max payload"),
    )
    .await;

    // Bucket totals sum correctly and the max lies in its bucket, but the sample in bucket 6
    // alone implies a larger total than the summary claims.
    let mut impossible_mix = decoded.clone();
    impossible_mix["sessions"][0]["tool_latency"] = json!({
        "count": 2,
        "total_ms": 40_001,
        "max_ms": 40_000,
        "buckets": [0, 0, 0, 0, 0, 0, 1, 1],
    });
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&impossible_mix).expect("impossible histogram payload"),
    )
    .await;

    let mut inconsistent_turn = decoded.clone();
    inconsistent_turn["sessions"][0]["turns"][0]["added"]["input_tokens"] = json!(11);
    reject_payload(
        &participant,
        &root,
        1,
        &serde_json::to_vec(&inconsistent_turn).expect("turn reconciliation payload"),
    )
    .await;
}

#[tokio::test]
async fn engine_checkpoint_drains_observers_before_capture_and_restores_before_run() {
    let backend_inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend: Arc<dyn CheckpointBackend> = backend_inner.clone();

    let source = Arc::new(ObservabilityExtension::isolated());
    let source_extension: Arc<dyn Extension> =
        Arc::clone(&source) as Arc<dyn Extension>;
    let engine = EngineBuilder::new()
        .with_initial_config(document(valid_section()))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .register_arc(source_extension)
        .expect("register observability")
        .build()
        .expect("build source engine");
    let source_root = engine.root_scope();
    source_root
        .register_service::<dyn CheckpointBackend>(Arc::clone(&backend))
        .expect("register in-memory backend");
    engine.init().await.expect("source init");

    let session_id = session("session-engine");
    let agent_id = agent("agent-engine");
    let turn_id = turn("turn-engine");
    publish_session_created(&source_root, &session_id).await;
    publish_turn_started(&source_root, &session_id, &agent_id, &turn_id).await;
    publish_llm_usage(&source_root, &session_id, &agent_id, &turn_id, 10, 5).await;
    publish_tool_completed(&source_root, &session_id, &agent_id, &turn_id, 25).await;
    publish_turn_completed(&source_root, &session_id, &agent_id, &turn_id, 10, 5).await;

    // Graceful shutdown drives quiesce -> capture -> stage -> commit while the observer run
    // task is live; queued events must be applied exactly once before capture.
    source_root.request_shutdown();
    engine.run().await.expect("graceful checkpoint run");

    assert_eq!(backend_inner.latest_generation(), Some(1));
    let data = backend
        .load_latest()
        .await
        .expect("load latest")
        .expect("committed generation");
    assert_eq!(data.generation, 1);
    assert_eq!(data.participants.len(), 1);
    assert_eq!(data.participants[0].participant_id, "observability");
    assert_eq!(data.participants[0].schema_version, 1);
    let captured: CollectorState =
        serde_json::from_slice(&data.participants[0].payload).expect("decode committed payload");
    assert_eq!(captured.global.total_turns, 1);
    assert_eq!(captured.global.total_input_tokens, 10);
    assert_eq!(captured.global.total_tool_calls, 1);
    assert_eq!(captured.global_tool_latency.count, 1);
    assert_eq!(captured.sessions.len(), 1);
    assert_eq!(captured.sessions[0].session_id, session_id);
    assert_eq!(captured.sessions[0].turns.len(), 1);

    // Restore into a new engine before any observer run; current tracking toggles are disabled
    // and must neither block the restore nor retroactively change restored metrics.
    let restored = Arc::new(ObservabilityExtension::isolated());
    let restored_extension: Arc<dyn Extension> =
        Arc::clone(&restored) as Arc<dyn Extension>;
    let restored_engine = EngineBuilder::new()
        .with_initial_config(document(json!({
            "log_filter": "warn",
            "format": "compact",
            "log_file": null,
            "track_token_usage": false,
            "track_tool_latency": false,
            "track_subagent_tree": false,
        })))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .register_arc(restored_extension)
        .expect("register restored observability")
        .build()
        .expect("build restored engine");
    restored_engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend)
        .expect("register shared in-memory backend");
    restored_engine.init().await.expect("restore before run");

    let reader = restored_engine
        .root_scope()
        .require_service::<dyn MetricsReader>()
        .expect("restored metrics service");
    assert_eq!(reader.global_snapshot(), source.metrics.global_snapshot());
    assert_eq!(
        reader.session_snapshot(&session_id),
        source.metrics.session_snapshot(&session_id)
    );
    assert_eq!(reader.global_snapshot().total_turns, 1);
    assert_eq!(reader.global_snapshot().total_input_tokens, 10);
    assert_eq!(reader.global_snapshot().total_tool_calls, 1);
    assert_eq!(
        restored.metrics.session_tool_latency(&session_id).expect("restored latency").count,
        1,
        "restored histograms are independent of current tracking toggles"
    );

    restored_engine.shutdown().await.expect("restored shutdown");
}

#[tokio::test]
async fn init_defers_missing_home_rejection_until_validation() {
    let root = Scope::new_root(document(json!({ "log_file": "~/observability.log" })));
    let extension = ObservabilityExtension::isolated_with_home(None);
    extension.init(&root).await.expect("init does not resolve the sink");
    assert!(lock(&extension.writer).is_none());

    let (outcome, rejection) = validate_startup(&root).await;
    assert!(matches!(outcome, HookOutcome::ShortCircuit));
    let rejection = rejection.expect("missing home rejects validation");
    assert_diagnostic(&rejection, "log_file", "missing_home");
    assert!(!rejection.to_string().contains("/observability.log"));
    assert!(lock(&extension.writer).is_none());
}

#[tokio::test]
async fn invalid_directory_shaped_output_never_creates_a_file_or_parent() {
    let directory = tempfile::tempdir().expect("tempdir");
    let output = directory.path().join("missing-parent").join("observability.log");
    let directory_path = format!("{}/", output.display());
    let root = Scope::new_root(document(json!({ "log_file": directory_path })));
    let extension = ObservabilityExtension::isolated();
    extension.init(&root).await.expect("init");

    let (outcome, rejection) = validate_startup(&root).await;
    assert!(matches!(outcome, HookOutcome::ShortCircuit));
    let rejection = rejection.expect("directory-shaped output rejects validation");
    assert_diagnostic(&rejection, "log_file", "directory_shaped");
    assert!(!rejection.to_string().contains(&output.display().to_string()));
    assert!(!output.parent().expect("output parent").exists());
    assert!(lock(&extension.writer).is_none());
}

