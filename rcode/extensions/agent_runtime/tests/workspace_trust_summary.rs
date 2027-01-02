//! Direct-only workspace trust creation summary tests (`AGT-ACC-48`, `AGT-API-03`, `PROTO-API-06`).

mod common;

use common::{as_provider, as_store, within, FakeProvider, Gate, Harness, MemoryStore, Respond};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{CoreError, CoreResult, EventReceiver};
use rcode_protocol::{
    topics, CommandContext, CommandRegistry, Presentation, SessionId, TurnCompletionStatus, TurnId,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct RecordingTrustGate {
    permissions: BTreeSet<String>,
    loads: AtomicUsize,
    load_paths: Mutex<Vec<PathBuf>>,
    fail_load: AtomicBool,
}

impl RecordingTrustGate {
    fn new(permissions: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            permissions: permissions.iter().map(|id| (*id).to_string()).collect(),
            loads: AtomicUsize::new(0),
            load_paths: Mutex::new(Vec::new()),
            fail_load: AtomicBool::new(false),
        })
    }

    fn snapshot_value(&self) -> WorkspaceTrustSnapshot {
        WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: self.permissions.clone(),
            revocation_generations: Default::default(),
            revocations_known: true,
        }
    }

    fn expected_summary(&self) -> String {
        self.snapshot_value().summary()
    }

    fn load_count(&self) -> usize {
        self.loads.load(Ordering::SeqCst)
    }

    fn load_paths(&self) -> Vec<PathBuf> {
        self.load_paths.lock().unwrap().clone()
    }
}

impl WorkspaceTrustGate for RecordingTrustGate {
    fn snapshot(&self, _workspace: &Path) -> WorkspaceTrustSnapshot {
        self.snapshot_value()
    }

    fn load<'a>(&'a self, workspace: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
        Box::pin(async move {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.load_paths
                .lock()
                .unwrap()
                .push(workspace.to_path_buf());
            if self.fail_load.load(Ordering::SeqCst) {
                return Err(CoreError::External {
                    extension: "test-workspace-trust".to_string(),
                    message: "unverified trust state".to_string(),
                });
            }
            Ok(self.snapshot_value())
        })
    }
}

fn as_trust_gate(gate: Arc<RecordingTrustGate>) -> Arc<dyn WorkspaceTrustGate> {
    gate
}

fn assert_no_summary_serialized<T: serde::Serialize>(value: &T) {
    let json = serde_json::to_value(value).expect("serialize value");
    assert!(
        !serde_json::to_string(&json)
            .expect("json text")
            .contains("workspace_trust_summary"),
        "workspace_trust_summary leaked into serialized value: {json}"
    );
}

async fn assert_silent<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) {
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    tokio::select! {
        biased;
        received = receiver.recv() => panic!(
            "expected no event, received one (open={})",
            received.is_some()
        ),
        _ = tokio::task::yield_now() => {}
    }
}

fn gated_config() -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        default_model: "model:default".to_string(),
        auto_create_session: true,
        max_retries: 0,
        ..AgentRuntimeConfig::default()
    }
}

// Spec: AGT-ACC-48, AGT-API-03
#[tokio::test]
async fn explicit_create_returns_fresh_summary_once_inline_only() {
    within(async {
        let gate = RecordingTrustGate::new(&["instructions", "instructions.reference"]);
        let store = as_store(MemoryStore::new());
        let setup_gate = as_trust_gate(Arc::clone(&gate));
        let setup_store = Arc::clone(&store);
        let harness = Harness::start(&gated_config(), move |root, _providers, _tools| {
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register trust gate");
            root.register_service::<dyn rcode_protocol::SessionStore>(setup_store)
                .expect("register session store");
        })
        .await;

        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut presentations = harness.subscribe(&topics::FRONTEND_PRESENTATION);
        let mut presentation_selectors = harness.observe(&topics::FRONTEND_PRESENTATION);
        let mut displays = harness.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);

        let directory = std::env::temp_dir().join(format!(
            "rcode-trust-summary-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&directory).expect("create workspace directory");
        let canonical_dir = std::fs::canonicalize(&directory).expect("canonical workspace");

        let summary = gate.expected_summary();
        assert_ne!(summary, "none");
        let (operation, operation_id) = common::operation_context_with_id();
        let result = harness
            .controller
            .create_session(
                operation,
                Some("trusted session".to_string()),
                Vec::new(),
                BTreeMap::from([("purpose".to_string(), "trust-test".to_string())]),
                Some(directory.clone()),
                None,
            )
            .await
            .expect("create session");

        assert_eq!(result.operation_id, operation_id);
        assert_eq!(result.outcome.workspace_trust_summary, summary);
        assert_eq!(gate.load_count(), 1, "summary computed with exactly one load");
        assert_eq!(gate.load_paths(), vec![canonical_dir.clone()]);

        let created_event = created.recv().await.expect("session.created event");
        assert_eq!(created_event.payload.meta, result.outcome.meta);
        assert_eq!(created_event.payload.operation_id, Some(operation_id.clone()));
        assert_eq!(result.outcome.meta.directory.as_ref(), Some(&canonical_dir));
        assert!(!result.outcome.meta.metadata.contains_key("workspace_trust_summary"));
        assert!(!result.outcome.meta.extra.contains_key("workspace_trust_summary"));
        assert_no_summary_serialized(&result.outcome.meta);
        assert_no_summary_serialized(&created_event.payload);

        let persisted = store
            .load_session(&result.outcome.meta.session_id)
            .await
            .expect("reload persisted meta");
        assert_eq!(persisted, result.outcome.meta);
        assert_no_summary_serialized(&persisted);

        let message = messages.recv().await.expect("outer session.create message");
        assert_eq!(message.payload.kind, "session.create");
        assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
        assert!(!message.payload.content.contains(&summary));
        let completion = activity.recv().await.expect("session.create activity");
        assert_eq!(completion.payload.kind, "session.create");
        assert_eq!(completion.payload.operation_id, operation_id);

        assert_silent(&mut presentations).await;
        assert_silent(&mut presentation_selectors).await;
        assert_silent(&mut displays).await;
        assert_silent(&mut messages).await;
        assert_silent(&mut activity).await;
        assert_silent(&mut created).await;
        assert_eq!(gate.load_count(), 1, "no background or event-driven reloads");

        harness.stop().await;
        std::fs::remove_dir_all(&directory).expect("remove workspace directory");
    })
    .await;
}

// Spec: AGT-ACC-48 (`"none"` fallback paths)
#[tokio::test]
async fn summary_is_none_when_gate_absent_empty_or_load_fails() {
    within(async {
        let no_gate = Harness::start(&gated_config(), |_root, _providers, _tools| {}).await;
        let created = no_gate
            .controller
            .create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect("create without gate");
        assert_eq!(created.outcome.workspace_trust_summary, "none");
        no_gate.stop().await;

        let empty_gate = RecordingTrustGate::new(&[]);
        let setup_empty = as_trust_gate(Arc::clone(&empty_gate));
        let with_empty = Harness::start(&gated_config(), move |root, _providers, _tools| {
            root.register_service::<dyn WorkspaceTrustGate>(setup_empty)
                .unwrap();
        })
        .await;
        let created_empty = with_empty
            .controller
            .create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect("create with empty gate");
        assert_eq!(created_empty.outcome.workspace_trust_summary, "none");
        assert_eq!(empty_gate.load_count(), 1);
        with_empty.stop().await;

        let failing_gate = RecordingTrustGate::new(&["instructions"]);
        failing_gate.fail_load.store(true, Ordering::SeqCst);
        let setup_failing = as_trust_gate(Arc::clone(&failing_gate));
        let with_failing = Harness::start(&gated_config(), move |root, _providers, _tools| {
            root.register_service::<dyn WorkspaceTrustGate>(setup_failing)
                .unwrap();
        })
        .await;
        let created_failing = with_failing
            .controller
            .create_session(common::operation_context(), None, Vec::new(), BTreeMap::new(), None, None)
            .await
            .expect("load failure never fails creation");
        assert_eq!(created_failing.outcome.workspace_trust_summary, "none");
        assert_eq!(failing_gate.load_count(), 1, "load error is never retried");
        with_failing.stop().await;
    })
    .await;
}

// Spec: AGT-ACC-48, AGT-ACC-37 (implicit auto-create vs existing/attach/retry paths)
#[tokio::test]
async fn implicit_auto_create_returns_summary_once_and_existing_attach_retry_do_not() {
    within(async {
        let gate = RecordingTrustGate::new(&["instructions", "config.shared"]);
        let store = as_store(MemoryStore::new());
        let setup_gate = as_trust_gate(Arc::clone(&gate));
        let setup_store = Arc::clone(&store);
        let cancel_entered = Gate::new();
        let cancel_for_responder = cancel_entered.clone();
        let responder: Respond = Arc::new(move |_scope, _request, index| {
            if index == 2 {
                let entered = cancel_for_responder.clone();
                Box::pin(async move {
                    entered.open();
                    std::future::pending::<CoreResult<rcode_protocol::LlmResponse>>().await
                })
            } else {
                common::respond_ok(common::text_response("trust test reply"))
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let config = AgentRuntimeConfig {
            max_retries: 2,
            ..gated_config()
        };
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider));
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register trust gate");
            root.register_service::<dyn rcode_protocol::SessionStore>(setup_store)
                .expect("register session store");
        })
        .await;

        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut presentations = harness.subscribe(&topics::FRONTEND_PRESENTATION);
        let mut displays = harness.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY);

        let session_id = SessionId::new("implicit-trust-auto-create");
        let expected_summary = gate.expected_summary();
        let first = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session_id,
                TurnId::new("implicit-create-turn"),
                "hello".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("implicit auto-create turn");
        assert_eq!(first.outcome.turn.session_id, session_id);
        assert_eq!(first.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(
            first.outcome.workspace_trust_summary,
            Some(expected_summary.clone())
        );
        assert_eq!(gate.load_count(), 1, "auto-create loads summary exactly once");
        let canonical_cwd = std::fs::canonicalize(std::env::current_dir().unwrap()).unwrap();
        assert_eq!(gate.load_paths(), vec![canonical_cwd]);

        let created_event = created.recv().await.expect("auto-create session.created");
        assert_eq!(created_event.payload.meta.session_id, session_id);
        assert_no_summary_serialized(&created_event.payload);
        let mut turn_event = None;
        for _ in 0..4 {
            let envelope = completed.recv().await.expect("turn.completed event");
            if envelope.payload.turn_id == first.outcome.turn.turn_id {
                turn_event = Some(envelope);
                break;
            }
        }
        let turn_event = turn_event.expect("matching turn.completed event");
        assert_eq!(
            serde_json::to_value(&*turn_event.payload).unwrap(),
            serde_json::to_value(&first.outcome.turn).unwrap(),
            "outcome.turn must be identical to published session.turn.completed payload"
        );
        assert_no_summary_serialized(&turn_event.payload);

        let persisted = store.load_session(&session_id).await.expect("load auto-created meta");
        assert_eq!(persisted, created_event.payload.meta);
        assert_no_summary_serialized(&persisted);

        assert_silent(&mut presentations).await;
        assert_silent(&mut displays).await;

        // Pre-existing live session: direct submit returns None and performs zero notice loads.
        let second = harness
            .controller
            .submit_turn_and_wait(
                common::operation_context(),
                &session_id,
                TurnId::new("existing-session-turn"),
                "again".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
            .expect("turn on existing session");
        assert_eq!(second.outcome.turn.status, TurnCompletionStatus::Completed);
        assert_eq!(second.outcome.workspace_trust_summary, None);
        assert!(
            serde_json::to_value(&second.outcome)
                .unwrap()
                .get("workspace_trust_summary")
                .is_none(),
            "None summary is omitted from serialization"
        );
        assert_eq!(gate.load_count(), 1, "pre-existing turn never loads trust for notice");

        // A cancelled in-flight turn grants retry eligibility; retry_turn returns
        // OperationResult<TurnCompletedEvent> and leaves creation receipts/storage untouched.
        let cancel_controller = Arc::clone(&harness.controller);
        let cancel_session = session_id.clone();
        let cancel_turn_id = TurnId::new("cancel-before-retry");
        let cancel_task_turn_id = cancel_turn_id.clone();
        let cancel_task = tokio::spawn(async move {
            cancel_controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &cancel_session,
                    cancel_task_turn_id,
                    "cancel me".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
        });
        cancel_entered.wait().await;
        let cancelled = harness
            .controller
            .cancel_turn(
                common::operation_context(),
                &session_id,
                Some(&cancel_turn_id),
            )
            .await
            .expect("cancel in-flight turn");
        assert!(cancelled.outcome.accepted);
        let cancelled_turn = cancel_task
            .await
            .expect("cancelled turn task")
            .expect("cancelled turn result");
        assert_eq!(cancelled_turn.outcome.turn.status, TurnCompletionStatus::Cancelled);
        assert_eq!(cancelled_turn.outcome.workspace_trust_summary, None);
        assert_eq!(gate.load_count(), 1);

        let retried = harness
            .controller
            .retry_turn(
                common::operation_context(),
                &session_id,
                TurnId::new("retry-no-summary"),
                "test".to_string(),
            )
            .await
            .expect("retry after cancelled turn");
        assert_eq!(retried.outcome.status, TurnCompletionStatus::Completed);
        assert_no_summary_serialized(&retried.outcome);
        assert_eq!(gate.load_count(), 1, "retry never reloads creation trust summary");
        assert_eq!(
            first.outcome.workspace_trust_summary,
            Some(expected_summary.clone())
        );
        let persisted_after_retry = store
            .load_session(&session_id)
            .await
            .expect("reload meta after retry");
        assert_eq!(persisted_after_retry, persisted);
        assert_no_summary_serialized(&persisted_after_retry);

        // Close -> cold attach -> already-live attach no-op -> close -> cold re-attach:
        // none call gate.load for a notice, return a summary, or publish session.created.
        harness
            .controller
            .close_session(common::operation_context(), &session_id, "first close".to_string())
            .await
            .expect("close live session");
        let attached = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("cold attach");
        assert_eq!(attached.outcome.session_id, session_id);
        assert_no_summary_serialized(&attached.outcome);
        let live_again = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("already-live attach no-op");
        assert_eq!(live_again.outcome.session_id, session_id);
        harness
            .controller
            .close_session(common::operation_context(), &session_id, "second close".to_string())
            .await
            .expect("close before cold re-attach");
        let reattached = harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("cold re-attach");
        assert_eq!(reattached.outcome.session_id, session_id);
        assert_eq!(gate.load_count(), 1, "attach paths never load trust notices");
        assert_silent(&mut created).await;
        assert_silent(&mut presentations).await;
        assert_silent(&mut displays).await;

        // Event-driven SESSION_TURN_SUBMITTED auto-create discards the inline summary slot and
        // emits no trust Broadcast notice, and TurnCompletedEvent carries no summary field.
        let bus_session = SessionId::new("bus-auto-create-trust");
        harness.submit(&bus_session, "bus-auto-turn", "hello bus").await;
        let bus_created = created.recv().await.expect("bus auto-create session.created");
        assert_eq!(bus_created.payload.meta.session_id, bus_session);
        assert_no_summary_serialized(&bus_created.payload);
        let mut bus_turn = None;
        for _ in 0..8 {
            let envelope = completed.recv().await.expect("bus turn.completed");
            if envelope.payload.session_id == bus_session {
                bus_turn = Some(envelope);
                break;
            }
        }
        let bus_turn = bus_turn.expect("bus auto-created turn completed");
        assert_eq!(bus_turn.payload.status, TurnCompletionStatus::Completed);
        assert_no_summary_serialized(&bus_turn.payload);
        assert_eq!(gate.load_count(), 2, "bus auto-create runs one fresh inline load");
        assert_silent(&mut presentations).await;
        assert_silent(&mut displays).await;

        harness.stop().await;
    })
    .await;
}

// Spec: AGT-ACC-48 (`/new` direct CommandOutput presentation only)
#[tokio::test]
async fn new_command_presents_trust_summary_inline_without_bus_broadcast() {
    within(async {
        let gate = RecordingTrustGate::new(&["instructions"]);
        let setup_gate = as_trust_gate(Arc::clone(&gate));
        let harness = Harness::start(&gated_config(), move |root, _providers, _tools| {
            root.register_service::<dyn WorkspaceTrustGate>(setup_gate)
                .expect("register trust gate");
        })
        .await;

        let mut presentations = harness.subscribe(&topics::FRONTEND_PRESENTATION);
        let mut displays = harness.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY);
        let mut created = harness.subscribe(&topics::SESSION_CREATED);

        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("command registry service");
        let output = common::execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new trust summary command",
        )
        .await
        .expect("execute /new");

        assert!(!output.is_error, "/new failed: {}", output.content);
        let created_id = output
            .extra
            .get("created_session_id")
            .and_then(|value| value.as_str())
            .expect("created_session_id extra");
        let expected_presentation = Presentation::message(format!(
            "[workspace] Trust: {} · Manage with /trust",
            gate.expected_summary()
        ));
        assert_eq!(output.presentation, Some(expected_presentation.clone()));
        assert_eq!(output.content, expected_presentation.plain_text());
        assert_eq!(gate.load_count(), 1, "/new computes summary once");

        let created_event = created.recv().await.expect("/new session.created");
        assert_eq!(created_event.payload.meta.session_id.0, created_id);
        assert_no_summary_serialized(&created_event.payload);
        assert_silent(&mut presentations).await;
        assert_silent(&mut displays).await;

        harness.stop().await;
    })
    .await;
}
