//! `AGT-API-04`, `AGT-API-05`, and `AGT-API-07`: cancellation settlement, append ownership,
//! and same-lease child resume.

mod common;

use async_trait::async_trait;
use common::{
    as_cache_provider, as_executor, as_provider, as_store, subagent_spec, within, FakeExecutor, FakeProvider,
    Gate, Harness, MemoryStore, PromptCacheOutcome, PromptCacheProvider, PromptCacheRespond, Respond,
};
use futures_util::FutureExt;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, EventReceiver, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, topics, ActivityStatus, AgentId, ChildConversation, ContextMode, DialogMessage,
    LlmRequest, LlmResponse, OperationSource, PromptCacheBinding, PromptCacheCandidate,
    PromptCacheStrategy, Role, SessionId, SessionLease, SessionMeta, SessionStore, SubagentResult,
    SubagentResultHookPayload, SubagentSpawner, TokenMeasurements, ToolCallRequest, ToolCallResult,
    TurnCompletionStatus, TurnId, TurnMetricsRecord, TurnMetricsSummary, TurnSubmittedEvent,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn last_user(request: &LlmRequest) -> &str {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.as_str())
        .unwrap_or_default()
}

fn tool_result_ids(messages: &[DialogMessage]) -> Vec<String> {
    messages
        .iter()
        .filter(|message| message.role == Role::Tool)
        .map(|message| {
            message
                .tool_call_id
                .clone()
                .expect("tool result must identify its call")
        })
        .collect()
}

fn unknown_result_ids(messages: &[DialogMessage]) -> Vec<String> {
    messages
        .iter()
        .filter(|message| {
            message
                .extra
                .get("tool_result_outcome")
                .and_then(serde_json::Value::as_str)
                == Some("outcome_unknown")
        })
        .map(|message| {
            assert_eq!(message.role, Role::Tool);
            assert_eq!(
                message.extra.get("tool_result_is_error"),
                Some(&serde_json::Value::Bool(true))
            );
            message
                .tool_call_id
                .clone()
                .expect("unknown outcome must identify its call")
        })
        .collect()
}

fn assert_no_ready_event<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) {
    assert!(
        receiver.recv().now_or_never().is_none(),
        "unknown outcomes must not synthesize observational events"
    );
}

fn assert_no_tool_observations(
    calls: &mut EventReceiver<rcode_protocol::ToolCallCompletedEvent>,
    batches: &mut EventReceiver<rcode_protocol::ToolBatchCompletedEvent>,
) {
    assert_no_ready_event(calls);
    assert_no_ready_event(batches);
}

fn request_context(scope: &Scope) -> (AgentId, u32, TurnId) {
    let context = scope
        .get_inherited(&keys::AGENT_CONTEXT)
        .expect("agent context lookup")
        .expect("agent context");
    let turn = scope
        .get_inherited(&keys::TURN_STATE)
        .expect("turn state lookup")
        .expect("turn state");
    (context.agent_id, context.depth, turn.turn_id)
}

fn two_child_calls(first: &str, second: &str) -> Vec<ToolCallRequest> {
    vec![
        common::tool_call(first, "first-tool", &[]),
        common::tool_call(second, "second-tool", &[]),
    ]
}

struct DropSignal(Gate);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[tokio::test]
async fn ancestor_cancellation_settles_ordered_unknown_results_for_child_resume() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_batch_started = Gate::new();
        let child_executor_dropped = Gate::new();
        let hold_child_batch = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let requests = Arc::new(Mutex::new(Vec::<(AgentId, TurnId, LlmRequest)>::new()));
        let responder: Respond = Arc::new({
            let requests = Arc::clone(&requests);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, turn_id) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                requests
                    .lock()
                    .unwrap()
                    .push((agent_id, turn_id, request));
                Box::pin(async move {
                    Ok(match (depth, user.as_str(), last_is_tool_result) {
                        (0, "parent task", false) => common::tool_response(
                            "delegate",
                            vec![
                                common::tool_call("parent-initial", "delegate", &[]),
                                common::tool_call("parent-initial-sibling", "other", &[]),
                            ],
                        ),
                        (0, "parent resume", false) => common::tool_response(
                            "resume child",
                            vec![
                                common::tool_call("parent-resume", "delegate", &[]),
                                common::tool_call("parent-resume-sibling", "other", &[]),
                            ],
                        ),
                        (0, "parent resume", true) => common::text_response("parent done"),
                        (1, "initial child task", _) => {
                            common::tool_response("two calls", two_child_calls("child-1", "child-2"))
                        }
                        (1, "resume child task", _) => {
                            common::text_response("resumed child done")
                        }
                        _ => panic!("unexpected provider request: depth={depth}, user={user:?}"),
                    })
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_batch_started = child_batch_started.clone();
            let child_executor_dropped = child_executor_dropped.clone();
            let hold_child_batch = hold_child_batch.clone();
            let child_id = Arc::clone(&child_id);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let (agent_id, depth, _) = request_context(&scope);
                let child_batch_started = child_batch_started.clone();
                let child_executor_dropped = child_executor_dropped.clone();
                let hold_child_batch = hold_child_batch.clone();
                let child_id = Arc::clone(&child_id);
                Box::pin(async move {
                    if depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let is_resume = calls[0].id == "parent-resume";
                        let mut spec = subagent_spec(
                            if is_resume {
                                "resume child task"
                            } else {
                                "initial child task"
                            },
                            ContextMode::Isolated,
                        );
                        if is_resume {
                            spec.resume_agent_id = Some(
                                child_id
                                    .lock()
                                    .unwrap()
                                    .clone()
                                    .expect("child id captured before cancellation"),
                            );
                        }
                        let result = spawner.run_subagent(&scope, None, spec).await?;
                        if is_resume {
                            assert_eq!(result.status, TurnCompletionStatus::Completed);
                            assert_eq!(result.child_agent_id, child_id.lock().unwrap().clone().unwrap());
                        }
                    } else {
                        assert_eq!(calls.iter().map(|call| call.id.as_str()).collect::<Vec<_>>(), ["child-1", "child-2"]);
                        *child_id.lock().unwrap() = Some(agent_id);
                        child_batch_started.open();
                        let _drop_signal = DropSignal(child_executor_dropped);
                        hold_child_batch.wait().await;
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(store).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let source = OperationSource::cli(true);
        let operation_id = common::operation_id();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut tool_calls = harness.observe(&topics::TOOL_CALL_COMPLETED);
        let mut tool_batches = harness.observe(&topics::TOOL_BATCH_COMPLETED);
        let releases_before = store.lease_releases();
        let leases_before = store.lease_session_calls();

        harness
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                TurnSubmittedEvent {
                    session_id: session.session_id.clone(),
                    turn_id: TurnId::new("parent-cancel"),
                    input: "parent task".to_string(),
                    source_frontend: "test".to_string(),
                    source,
                    operation_id: Some(operation_id.clone()),
                },
            )
            .await;
        child_batch_started.wait().await;
        let child_agent = child_id.lock().unwrap().clone().expect("child started");
        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &session.session_id, Some(&TurnId::new("parent-cancel")))
            .await
            .expect("cancel root turn").outcome.accepted);
        let cancelled = Harness::next_completion(&mut completed, &TurnId::new("parent-cancel")).await;
        assert_eq!(cancelled.status, TurnCompletionStatus::Cancelled);
        child_executor_dropped.wait().await;
        let cancellation = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            messages.recv(),
        )
        .await
        .expect("started-child cancellation diagnostic arrives")
        .expect("operation message receiver remains open");
        assert_eq!(cancellation.payload.operation_id, Some(operation_id));
        assert_eq!(cancellation.payload.source, source);
        assert_eq!(cancellation.payload.status, ActivityStatus::Cancelled);
        let summary = cancellation.payload.content.to_ascii_lowercase();
        assert!(!summary.contains(&child_agent.0.to_ascii_lowercase()));
        assert!(summary.contains("child"));
        assert!(summary.contains("cancel"));
        assert!(!summary.contains("initial child task"));
        assert!(!summary.contains("two calls"));
        assert!(!summary.contains("child-1"));
        assert!(!summary.contains("child-2"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("child cancellation emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }

        assert_no_tool_observations(&mut tool_calls, &mut tool_batches);

        let parent_history = store.messages(&session.session_id, &root_agent);
        let child_history = store.messages(&session.session_id, &child_agent);
        assert_eq!(
            unknown_result_ids(&parent_history),
            ["parent-initial", "parent-initial-sibling"]
        );
        assert_eq!(
            tool_result_ids(&parent_history),
            ["parent-initial", "parent-initial-sibling"]
        );
        assert_eq!(unknown_result_ids(&child_history), ["child-1", "child-2"]);
        assert_eq!(tool_result_ids(&child_history), ["child-1", "child-2"]);
        assert!(store
            .turn_metrics(&session.session_id)
            .iter()
            .all(|record| record.totals.tool_successes == 0 && record.totals.tool_failures == 0));
        assert_eq!(store.lease_session_calls(), leases_before + 1);
        assert_eq!(store.lease_releases(), releases_before + 1);

        harness.submit(&session.session_id, "parent-resume", "parent resume").await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("parent-resume")).await.status,
            TurnCompletionStatus::Completed
        );
        let child_history = store.messages(&session.session_id, &child_agent);
        assert_eq!(unknown_result_ids(&child_history), ["child-1", "child-2"]);
        assert_eq!(tool_result_ids(&child_history), ["child-1", "child-2"]);
        let resumed_request = requests
            .lock()
            .unwrap()
            .iter()
            .find(|(agent, _, request)| {
                agent == &child_agent && last_user(request) == "resume child task"
            })
            .cloned()
            .expect("resumed request uses the registered child");
        let initial_child_turn = requests
            .lock()
            .unwrap()
            .iter()
            .find(|(agent, _, request)| {
                agent == &child_agent && last_user(request) == "initial child task"
            })
            .map(|(_, turn, _)| turn.clone())
            .expect("initial child turn was captured");
        assert_ne!(initial_child_turn, resumed_request.1);
        assert_eq!(unknown_result_ids(&resumed_request.2.messages), ["child-1", "child-2"]);
        let captured_batches = executor.batches();
        let batch_calls: Vec<_> = captured_batches
            .iter()
            .flat_map(|batch| batch.calls.iter().map(|call| call.id.as_str()))
            .collect();
        assert_eq!(batch_calls.iter().filter(|id| **id == "child-1").count(), 1);
        assert_eq!(batch_calls.iter().filter(|id| **id == "child-2").count(), 1);
        assert_eq!(batch_calls.iter().filter(|id| **id == "parent-initial").count(), 1);
        assert_eq!(batch_calls.iter().filter(|id| **id == "parent-resume").count(), 1);
        assert_eq!(
            batch_calls
                .iter()
                .filter(|id| **id == "parent-initial-sibling")
                .count(),
            1
        );
        assert_eq!(
            batch_calls
                .iter()
                .filter(|id| **id == "parent-resume-sibling")
                .count(),
            1
        );
        assert_eq!(store.lease_session_calls(), leases_before + 2);
        assert_eq!(store.lease_releases(), releases_before + 2);
        harness.stop().await;
    })
    .await;
}

#[derive(Clone)]
struct GatedAppend {
    role: Role,
    content: String,
    commit_before_wait: bool,
    failure: Option<String>,
}

struct GatedStore {
    inner: Arc<MemoryStore>,
    target_agent: Arc<Mutex<Option<AgentId>>>,
    target_append: Option<GatedAppend>,
    entered: Gate,
    release_append: Gate,
    started: Arc<AtomicUsize>,
    finished: Arc<AtomicUsize>,
}

#[async_trait]
impl SessionStore for GatedStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.inner.create_session(meta).await
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        self.inner.list_sessions().await
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.inner.load_session(session_id).await
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        self.inner
            .update_session_metadata(session_id, metadata)
            .await
    }
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: rcode_protocol::SessionModelPatch,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        self.inner.patch_session_model(session_id, patch).await
    }


    async fn delete_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::StoreDeleteOutcome> {
        self.inner.delete_session(session_id).await
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        let inner = self.inner.lease_session(session_id).await?;
        Ok(Arc::new(GatedLease {
            inner,
            target_agent: Arc::clone(&self.target_agent),
            target_append: self.target_append.clone(),
            entered: self.entered.clone(),
            release_append: self.release_append.clone(),
            started: Arc::clone(&self.started),
            finished: Arc::clone(&self.finished),
        }))
    }
}


struct GatedLease {
    inner: Arc<dyn SessionLease>,
    target_agent: Arc<Mutex<Option<AgentId>>>,
    target_append: Option<GatedAppend>,
    entered: Gate,
    release_append: Gate,
    started: Arc<AtomicUsize>,
    finished: Arc<AtomicUsize>,
}

#[async_trait]
impl SessionLease for GatedLease {
    fn session_id(&self) -> &SessionId {
        self.inner.session_id()
    }

    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        if let Some(target) = self.target_append.as_ref().filter(|target| {
            message.role == target.role && message.content == target.content
        }) {
            self.started.fetch_add(1, Ordering::SeqCst);
            *self.target_agent.lock().unwrap() = Some(agent_id.clone());
            self.entered.open();
            if target.commit_before_wait {
                let result = self.inner.append_message(agent_id, message).await;
                if result.is_err() {
                    self.finished.fetch_add(1, Ordering::SeqCst);
                    return result;
                }
                self.release_append.wait().await;
                self.finished.fetch_add(1, Ordering::SeqCst);
                return result;
            }
            self.release_append.wait().await;
            let result = match &target.failure {
                Some(message) => Err(CoreError::External {
                    extension: "gated_store".to_string(),
                    message: message.clone(),
                }),
                None => self.inner.append_message(agent_id, message).await,
            };
            self.finished.fetch_add(1, Ordering::SeqCst);
            return result;
        }

        let is_target = message.role == Role::Tool
            && message.tool_call_id.as_deref() == Some("real-1")
            && self.target_agent.lock().unwrap().as_ref() == Some(agent_id);
        if is_target {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.entered.open();
            self.release_append.wait().await;
        }
        let result = self.inner.append_message(agent_id, message).await;
        if is_target && result.is_ok() {
            self.finished.fetch_add(1, Ordering::SeqCst);
        }
        result
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        self.inner.load_messages(agent_id).await
    }

    async fn fork_messages(&self, source: &AgentId, target: &AgentId) -> CoreResult<()> {
        self.inner.fork_messages(source, target).await
    }

    async fn fork_child_messages(
        &self,
        source: &AgentId,
        target: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        self.inner
            .fork_child_messages(source, target, active_call_ids)
            .await
    }

    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
        self.inner.record_turn_metrics(record).await
    }

    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        self.inner.summarize_turn_metrics().await
    }

    async fn register_child_conversation(&self, child: &ChildConversation) -> CoreResult<bool> {
        self.inner.register_child_conversation(child).await
    }

    async fn load_child_conversation(
        &self,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        self.inner.load_child_conversation(child_agent_id).await
    }

    async fn release(&self) -> CoreResult<()> {
        self.inner.release().await
    }
}

#[tokio::test]
async fn validated_child_append_completes_once_before_cancel_and_resume() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let append_entered = Gate::new();
        let release_append = Gate::new();
        let parent_executor_dropped = Gate::new();
        let target_agent = Arc::new(Mutex::new(None::<AgentId>));
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::<(AgentId, TurnId, LlmRequest)>::new()));
        let responder: Respond = Arc::new({
            let requests = Arc::clone(&requests);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, turn_id) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                requests
                    .lock()
                    .unwrap()
                    .push((agent_id, turn_id, request));
                Box::pin(async move {
                    Ok(match (depth, user.as_str(), last_is_tool_result) {
                        (0, "parent task", false) => common::tool_response(
                            "delegate",
                            vec![
                                common::tool_call("parent-initial", "delegate", &[]),
                                common::tool_call("parent-initial-sibling", "other", &[]),
                            ],
                        ),
                        (0, "parent resume", false) => common::tool_response(
                            "resume child",
                            vec![
                                common::tool_call("parent-resume", "delegate", &[]),
                                common::tool_call("parent-resume-sibling", "other", &[]),
                            ],
                        ),
                        (0, "parent resume", true) => common::text_response("parent done"),
                        (1, "real child task", _) => common::tool_response(
                            "two real results",
                            two_child_calls("real-1", "real-2"),
                        ),
                        (1, "resume child task", _) => {
                            common::text_response("resumed child done")
                        }
                        _ => panic!("unexpected provider request: depth={depth}, user={user:?}"),
                    })
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let target_agent = Arc::clone(&target_agent);
            let parent_executor_dropped = parent_executor_dropped.clone();
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let (agent_id, depth, _) = request_context(&scope);
                let target_agent = Arc::clone(&target_agent);
                let parent_executor_dropped = parent_executor_dropped.clone();
                Box::pin(async move {
                    if depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let is_resume = calls[0].id == "parent-resume";
                        let mut spec = subagent_spec(
                            if is_resume {
                                "resume child task"
                            } else {
                                "real child task"
                            },
                            ContextMode::Isolated,
                        );
                        if is_resume {
                            spec.resume_agent_id = Some(
                                target_agent
                                    .lock()
                                    .unwrap()
                                    .clone()
                                    .expect("child id captured before append"),
                            );
                            let result = spawner.run_subagent(&scope, None, spec).await?;
                            assert_eq!(result.status, TurnCompletionStatus::Completed);
                        } else {
                            let _drop_signal = DropSignal(parent_executor_dropped);
                            let result = spawner.run_subagent(&scope, None, spec).await?;
                            assert_eq!(result.status, TurnCompletionStatus::Completed);
                        }
                    } else {
                        *target_agent.lock().unwrap() = Some(agent_id);
                    }
                    let mut results = common::ok_results(&calls);
                    if depth > 0 {
                        results[0].output = "first-real-result".to_string();
                        results[1].output = "second-real-result".to_string();
                    }
                    Ok(results)
                })
            }
        }));
        let memory_store = MemoryStore::new();
        let gated_store = Arc::new(GatedStore {
            inner: Arc::clone(&memory_store),
            target_agent: Arc::clone(&target_agent),
            target_append: None,
            entered: append_entered.clone(),
            release_append: release_append.clone(),
            started: Arc::clone(&started),
            finished: Arc::clone(&finished),
        });
        let store_service: Arc<dyn SessionStore> = gated_store;
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store_service = Arc::clone(&store_service);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(store_service).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut tool_calls = harness.observe(&topics::TOOL_CALL_COMPLETED);
        let mut tool_batches = harness.observe(&topics::TOOL_BATCH_COMPLETED);
        let releases_before = memory_store.lease_releases();

        harness.submit(&session.session_id, "append-cancel", "parent task").await;
        append_entered.wait().await;
        let child_agent = target_agent.lock().unwrap().clone().expect("target child append");
        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &session.session_id, Some(&TurnId::new("append-cancel")))
            .await
            .expect("cancel root turn").outcome.accepted);
        parent_executor_dropped.wait().await;
        assert_eq!(memory_store.active_lease_count(), 1);
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(finished.load(Ordering::SeqCst), 0);
        assert!(
            completed.recv().now_or_never().is_none(),
            "root completion must wait for the suspended append"
        );
        release_append.open();
        let cancelled = Harness::next_completion(&mut completed, &TurnId::new("append-cancel")).await;
        assert_eq!(cancelled.status, TurnCompletionStatus::Cancelled);
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        assert_eq!(memory_store.lease_releases(), releases_before + 1);
        assert_no_tool_observations(&mut tool_calls, &mut tool_batches);

        let first_lease_id = memory_store
            .lease_handles()
            .first()
            .copied()
            .expect("root turn acquired its lease");
        assert!(memory_store
            .lease_ops()
            .iter()
            .filter(|operation| operation.agent_id == child_agent)
            .all(|operation| operation.lease_id == first_lease_id));
        let child_history = memory_store.messages(&session.session_id, &child_agent);
        assert!(unknown_result_ids(&child_history).is_empty());
        assert_eq!(tool_result_ids(&child_history), ["real-1", "real-2"]);
        let results: Vec<_> = child_history
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(results[0].content, "first-real-result");
        assert_eq!(results[1].content, "second-real-result");
        let parent_history = memory_store.messages(&session.session_id, &root_agent);
        assert_eq!(
            unknown_result_ids(&parent_history),
            ["parent-initial", "parent-initial-sibling"]
        );
        assert_eq!(
            tool_result_ids(&parent_history),
            ["parent-initial", "parent-initial-sibling"]
        );

        harness.submit(&session.session_id, "append-resume", "parent resume").await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("append-resume")).await.status,
            TurnCompletionStatus::Completed
        );
        let child_history = memory_store.messages(&session.session_id, &child_agent);
        assert!(unknown_result_ids(&child_history).is_empty());
        assert_eq!(tool_result_ids(&child_history), ["real-1", "real-2"]);
        let resumed_request = requests
            .lock()
            .unwrap()
            .iter()
            .find(|(agent, _, request)| {
                agent == &child_agent && last_user(request) == "resume child task"
            })
            .cloned()
            .expect("same child resumed with existing results");
        assert!(unknown_result_ids(&resumed_request.2.messages).is_empty());
        assert_eq!(tool_result_ids(&resumed_request.2.messages), ["real-1", "real-2"]);
        let child_call_count = executor
            .batches()
            .iter()
            .flat_map(|batch| batch.calls.iter())
            .filter(|call| call.id == "real-1" || call.id == "real-2")
            .count();
        assert_eq!(child_call_count, 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn child_deadline_can_resume_same_id_immediately_under_root_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_batch_started = Gate::new();
        let child_batch_dropped = Gate::new();
        let hold_child_batch = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let child_results = Arc::new(Mutex::new(Vec::<SubagentResult>::new()));
        let requests = Arc::new(Mutex::new(Vec::<(AgentId, TurnId, LlmRequest)>::new()));
        let responder: Respond = Arc::new({
            let requests = Arc::clone(&requests);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, turn_id) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                requests
                    .lock()
                    .unwrap()
                    .push((agent_id, turn_id, request));
                Box::pin(async move {
                    Ok(match (depth, user.as_str(), last_is_tool_result) {
                        (0, "deadline parent", false) => common::tool_response(
                            "run timed child",
                            vec![common::tool_call("deadline-parent-call", "delegate", &[])],
                        ),
                        (0, "deadline parent", true) => common::text_response("parent done"),
                        (1, "deadline child", _) => common::tool_response(
                            "blocked child batch",
                            two_child_calls("deadline-1", "deadline-2"),
                        ),
                        (1, "resume after deadline", _) => {
                            common::text_response("child resumed after deadline")
                        }
                        _ => panic!("unexpected provider request: depth={depth}, user={user:?}"),
                    })
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_batch_started = child_batch_started.clone();
            let child_batch_dropped = child_batch_dropped.clone();
            let hold_child_batch = hold_child_batch.clone();
            let child_id = Arc::clone(&child_id);
            let child_results = Arc::clone(&child_results);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let (agent_id, depth, _) = request_context(&scope);
                let child_batch_started = child_batch_started.clone();
                let child_batch_dropped = child_batch_dropped.clone();
                let hold_child_batch = hold_child_batch.clone();
                let child_id = Arc::clone(&child_id);
                let child_results = Arc::clone(&child_results);
                Box::pin(async move {
                    if depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let mut first_spec =
                            subagent_spec("deadline child", ContextMode::Isolated);
                        first_spec.timeout_ms = Some(100);
                        let first = spawner.run_subagent(&scope, None, first_spec).await?;
                        assert_eq!(first.status, TurnCompletionStatus::Failed);
                        let mut resume_spec =
                            subagent_spec("resume after deadline", ContextMode::Isolated);
                        resume_spec.resume_agent_id = Some(first.child_agent_id.clone());
                        let resumed = spawner.run_subagent(&scope, None, resume_spec).await?;
                        assert_eq!(resumed.child_agent_id, first.child_agent_id);
                        assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                        child_results.lock().unwrap().extend([first, resumed]);
                    } else {
                        *child_id.lock().unwrap() = Some(agent_id);
                        child_batch_started.open();
                        let _drop_signal = DropSignal(child_batch_dropped);
                        hold_child_batch.wait().await;
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(store).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let leases_before = store.lease_session_calls();
        let releases_before = store.lease_releases();

        harness.submit(&session.session_id, "deadline-parent-turn", "deadline parent").await;
        child_batch_started.wait().await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("deadline-parent-turn")).await.status,
            TurnCompletionStatus::Completed
        );
        child_batch_dropped.wait().await;
        let resumed_agent = child_id.lock().unwrap().clone().expect("child deadline reached");
        let results = child_results.lock().unwrap().clone();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].status, TurnCompletionStatus::Failed);
        assert_eq!(results[0].child_agent_id, resumed_agent);
        assert_eq!(results[1].status, TurnCompletionStatus::Completed);
        assert_eq!(results[1].child_agent_id, resumed_agent);
        let child_turn_ids: Vec<_> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(agent, _, _)| agent == &resumed_agent)
            .map(|(_, turn, _)| turn.clone())
            .collect();
        assert_eq!(child_turn_ids.len(), 2);
        assert_ne!(child_turn_ids[0], child_turn_ids[1]);

        let child_history = store.messages(&session.session_id, &resumed_agent);
        assert_eq!(unknown_result_ids(&child_history), ["deadline-1", "deadline-2"]);
        assert_eq!(tool_result_ids(&child_history), ["deadline-1", "deadline-2"]);
        let resumed_request = requests
            .lock()
            .unwrap()
            .iter()
            .find(|(agent, _, request)| {
                agent == &resumed_agent && last_user(request) == "resume after deadline"
            })
            .cloned()
            .expect("resume request follows deadline settlement");
        assert_eq!(unknown_result_ids(&resumed_request.2.messages), ["deadline-1", "deadline-2"]);
        assert_eq!(
            executor
                .batches()
                .iter()
                .flat_map(|batch| batch.calls.iter())
                .filter(|call| call.id == "deadline-1" || call.id == "deadline-2")
                .count(),
            2
        );
        assert_eq!(store.lease_session_calls(), leases_before + 1);
        assert_eq!(store.lease_releases(), releases_before + 1);
        let lease_ids: Vec<_> = store.lease_ops().iter().map(|operation| operation.lease_id).collect();
        assert!(!lease_ids.is_empty());
        assert!(lease_ids.iter().all(|lease_id| *lease_id == lease_ids[0]));
        harness.stop().await;
    })
    .await;
}
#[tokio::test]
async fn child_deadline_cancels_blocked_prompt_cache_load_and_reuses_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-child".to_string(),
            stream_responses: false,
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let hold_cache_load = Gate::new();
        let load_gate_armed = Gate::new();
        let load_signals = Arc::new(Mutex::new(None::<(Gate, Gate)>));
        let candidate = PromptCacheCandidate {
            version: 1,
            binding: PromptCacheBinding {
                version: 1,
                digest: "a".repeat(64),
            },
            strategy: PromptCacheStrategy::Implicit,
        };
        let measured = TokenMeasurements {
            input_tokens: Some(13),
            output_tokens: Some(3),
            cache_write_input_tokens: Some(1),
            ..TokenMeasurements::default()
        };
        let responder: PromptCacheRespond = Arc::new({
            let store = Arc::clone(&store);
            let hold_cache_load = hold_cache_load.clone();
            let load_gate_armed = load_gate_armed.clone();
            let load_signals = Arc::clone(&load_signals);
            let candidate = candidate.clone();
            move |scope, invocation, _index| {
                let (_, depth, _) = request_context(&scope);
                let last_is_tool_result = invocation
                    .request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                let user = last_user(&invocation.request).to_string();
                let store = Arc::clone(&store);
                let hold_cache_load = hold_cache_load.clone();
                let load_gate_armed = load_gate_armed.clone();
                let load_signals = Arc::clone(&load_signals);
                let candidate = candidate.clone();
                Box::pin(async move {
                    match (depth, user.as_str(), last_is_tool_result) {
                        (0, _, false) => {
                            let signals =
                                store.hold_next_prompt_cache_load_until(hold_cache_load);
                            *load_signals.lock().unwrap() = Some(signals);
                            load_gate_armed.open();
                            Ok(PromptCacheOutcome::Complete {
                                response: common::tool_response(
                                    "run child with a blocked cache read",
                                    vec![common::tool_call("cache-child", "delegate", &[])],
                                ),
                                candidate: None,
                            })
                        }
                        (0, _, true) => Ok(PromptCacheOutcome::Complete {
                            response: common::text_response("parent completed"),
                            candidate: None,
                        }),
                        (1, "resume after cache deadline", _) => {
                            let mut response = common::text_response("child resumed");
                            response.usage.measured = measured;
                            Ok(PromptCacheOutcome::Complete {
                                response,
                                candidate: Some(candidate),
                            })
                        }
                        (1, "deadline child", _) => {
                            panic!("child provider dispatch occurred before its cache load")
                        }
                        _ => panic!("unexpected cache child request: depth={depth}, user={user:?}"),
                    }
                })
            }
        });
        let provider = PromptCacheProvider::new("cache-child", responder);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let (_, depth, _) = request_context(&scope);
                    assert_eq!(depth, 0);
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let mut first_spec =
                        subagent_spec("deadline child", ContextMode::Isolated);
                    first_spec.timeout_ms = Some(100);
                    let first = spawner.run_subagent(&scope, None, first_spec).await?;
                    assert_eq!(first.status, TurnCompletionStatus::Failed);

                    let mut resume_spec =
                        subagent_spec("resume after cache deadline", ContextMode::Isolated);
                    resume_spec.resume_agent_id = Some(first.child_agent_id.clone());
                    let resumed = spawner.run_subagent(&scope, None, resume_spec).await?;
                    assert_eq!(resumed.child_agent_id, first.child_agent_id);
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let provider_setup = Arc::clone(&provider);
        let executor_setup = Arc::clone(&executor);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(provider_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .unwrap();
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let leases_before = store.lease_session_calls();
        let releases_before = store.lease_releases();

        harness
            .submit(&session.session_id, "cache-child-deadline", "start parent")
            .await;
        load_gate_armed.wait().await;
        let (load_entered, load_dropped) = load_signals
            .lock()
            .unwrap()
            .take()
            .expect("child cache load signals were installed");
        load_entered.wait().await;
        load_dropped.wait().await;
        assert!(!hold_cache_load.is_open(), "cache load remains blocked after cancellation");

        let parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("cache-child-deadline"),
        )
        .await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        assert_eq!(store.lease_session_calls(), leases_before + 1);
        assert_eq!(store.lease_releases(), releases_before + 1);

        let agent = store
            .session_messages(&session.session_id)
            .into_iter()
            .map(|(agent, _)| agent)
            .find(|agent| agent != &AgentId::new(format!("{}.agent-0", session.session_id.0)))
            .expect("resumed child history");
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].binding, candidate.binding);
        assert_eq!(stored[0].usage, Some(measured));
        let cache_ops: Vec<_> = store
            .lease_ops()
            .into_iter()
            .filter(|op| {
                op.agent_id == agent
                    && (op.operation == "load-prompt-cache"
                        || op.operation == "store-prompt-cache")
            })
            .collect();
        assert_eq!(
            cache_ops
                .iter()
                .filter(|op| op.operation == "load-prompt-cache")
                .count(),
            2
        );
        assert_eq!(
            cache_ops
                .iter()
                .filter(|op| op.operation == "store-prompt-cache")
                .count(),
            1
        );
        assert!(cache_ops.iter().all(|op| op.lease_id == cache_ops[0].lease_id));
        assert!(store
            .lease_ops()
            .iter()
            .all(|op| op.lease_id == cache_ops[0].lease_id));
        harness.stop().await;
    })
    .await;
}
#[tokio::test]
async fn child_deadline_surfaces_task_append_failure_and_blocks_same_turn_resume() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let append_entered = Gate::new();
        let release_append = Gate::new();
        let target_agent = Arc::new(Mutex::new(None::<AgentId>));
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let (_, depth, _) = request_context(&scope);
                    let last_is_tool_result = request
                        .messages
                        .last()
                        .is_some_and(|message| message.role == Role::Tool);
                    Box::pin(async move {
                        Ok(if depth == 0 && last_is_tool_result {
                            common::text_response("parent done")
                        } else if depth == 0 {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("deadline-task", "delegate", &[])],
                            )
                        } else {
                            panic!("the child provider must not run before its task append")
                        })
                    })
                },
            ),
        );
        let child_result = Arc::new(Mutex::new(None::<SubagentResult>));
        let executor = FakeExecutor::new(Arc::new({
            let child_result = Arc::clone(&child_result);
            let provider = Arc::clone(&provider);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_result = Arc::clone(&child_result);
                let provider = Arc::clone(&provider);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let mut child =
                        subagent_spec("suspended child task", ContextMode::Isolated);
                    child.timeout_ms = Some(100);
                    let result = spawner.run_subagent(&scope, None, child).await?;
                    *child_result.lock().unwrap() = Some(result.clone());

                    let provider_calls_before_retry = provider.call_count();
                    let mut retry = subagent_spec("same-id retry", ContextMode::Isolated);
                    retry.resume_agent_id = Some(result.child_agent_id.clone());
                    let error = spawner
                        .run_subagent(&scope, None, retry)
                        .await
                        .expect_err("the failed append blocks same-turn resume");
                    assert!(error
                        .to_string()
                        .contains("suspended child task append failed"));
                    assert_eq!(provider.call_count(), provider_calls_before_retry);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let memory_store = MemoryStore::new();
        let gated_store: Arc<dyn SessionStore> = Arc::new(GatedStore {
            inner: Arc::clone(&memory_store),
            target_agent: Arc::clone(&target_agent),
            target_append: Some(GatedAppend {
                role: Role::User,
                content: "suspended child task".to_string(),
                commit_before_wait: false,
                failure: Some("suspended child task append failed".to_string()),
            }),
            entered: append_entered.clone(),
            release_append: release_append.clone(),
            started: Arc::clone(&started),
            finished: Arc::clone(&finished),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(Arc::clone(&gated_store))
                    .unwrap();
            }
        })
        .await;
        let hook_result = Arc::new(Mutex::new(None::<SubagentResult>));
        let append_counts_at_hook = Arc::new(Mutex::new(None::<(usize, usize)>));
        let retry_error = Arc::new(Mutex::new(None::<String>));
        let provider_calls_at_hook = Arc::new(Mutex::new(None::<usize>));
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                0,
                {
                    let hook_result = Arc::clone(&hook_result);
                    let append_counts_at_hook = Arc::clone(&append_counts_at_hook);
                    let retry_error = Arc::clone(&retry_error);
                    let provider_calls_at_hook = Arc::clone(&provider_calls_at_hook);
                    let provider = Arc::clone(&provider);
                    let started = Arc::clone(&started);
                    let finished = Arc::clone(&finished);
                    move |scope: &Scope, payload: &mut SubagentResultHookPayload| {
                        let scope = scope.clone();
                        let result = payload.result.clone();
                        let hook_result = Arc::clone(&hook_result);
                        let append_counts_at_hook = Arc::clone(&append_counts_at_hook);
                        let retry_error = Arc::clone(&retry_error);
                        let provider_calls_at_hook = Arc::clone(&provider_calls_at_hook);
                        let provider = Arc::clone(&provider);
                        let started = Arc::clone(&started);
                        let finished = Arc::clone(&finished);
                        Box::pin(async move {
                            *hook_result.lock().unwrap() = Some(result.clone());
                            *append_counts_at_hook.lock().unwrap() = Some((
                                started.load(Ordering::SeqCst),
                                finished.load(Ordering::SeqCst),
                            ));
                            *provider_calls_at_hook.lock().unwrap() = Some(provider.call_count());
                            let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                            let mut retry =
                                subagent_spec("same-id retry", ContextMode::Isolated);
                            retry.resume_agent_id = Some(result.child_agent_id.clone());
                            let error = spawner
                                .run_subagent(&scope, None, retry)
                                .await
                                .expect_err("the child remains claimed through its completion hook");
                            *retry_error.lock().unwrap() = Some(error.to_string());
                            Ok(HookOutcome::Continue)
                        })
                    }
                },
            )
            .unwrap();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        let session = harness.create_session().await;
        harness.submit(&session.session_id, "task-append-deadline", "parent task").await;
        append_entered.wait().await;
        let completion_while_suspended =
            tokio::time::timeout(std::time::Duration::from_millis(300), completed.recv()).await;
        release_append.open();
        assert!(
            completion_while_suspended.is_err(),
            "the parent must wait for the suspended child append to settle"
        );

        let parent_done =
            Harness::next_completion(&mut completed, &TurnId::new("task-append-deadline")).await;
        assert_eq!(parent_done.status, TurnCompletionStatus::Failed);
        assert!(parent_done
            .error
            .as_deref()
            .is_some_and(|message| message.contains("suspended child task append failed")));
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        let result = child_result
            .lock()
            .unwrap()
            .clone()
            .expect("child result after its task append settled");
        assert_eq!(result.status, TurnCompletionStatus::Failed);
        assert!(result.output.contains("suspended child task append failed"));
        let hook_result = hook_result.lock().unwrap().clone().expect("completion hook result");
        assert_eq!(hook_result.status, result.status);
        assert_eq!(hook_result.child_agent_id, result.child_agent_id);
        assert_eq!(hook_result.output, result.output);
        assert_eq!(*append_counts_at_hook.lock().unwrap(), Some((1, 1)));
        assert_eq!(*provider_calls_at_hook.lock().unwrap(), Some(1));
        assert!(retry_error
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|message| message.contains("already executing")));
        assert!(memory_store
            .messages(&session.session_id, &result.child_agent_id)
            .is_empty());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn ancestor_drop_surfaces_suspended_final_assistant_failure_at_root_settlement() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let append_entered = Gate::new();
        let release_append = Gate::new();
        let parent_executor_dropped = Gate::new();
        let target_agent = Arc::new(Mutex::new(None::<AgentId>));
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope,
                 _request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let (_, depth, _) = request_context(&scope);
                    Box::pin(async move {
                        Ok(if depth == 0 {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call(
                                    "assistant-append-parent",
                                    "delegate",
                                    &[],
                                )],
                            )
                        } else {
                            common::text_response("suspended final assistant")
                        })
                    })
                },
            ),
        );
        let executor = FakeExecutor::new(Arc::new({
            let parent_executor_dropped = parent_executor_dropped.clone();
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let parent_executor_dropped = parent_executor_dropped.clone();
                Box::pin(async move {
                    let _drop_signal = DropSignal(parent_executor_dropped);
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let child = subagent_spec("child final task", ContextMode::Isolated);
                    let _ = spawner.run_subagent(&scope, None, child).await?;
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let memory_store = MemoryStore::new();
        let gated_store: Arc<dyn SessionStore> = Arc::new(GatedStore {
            inner: Arc::clone(&memory_store),
            target_agent: Arc::clone(&target_agent),
            target_append: Some(GatedAppend {
                role: Role::Assistant,
                content: "suspended final assistant".to_string(),
                commit_before_wait: false,
                failure: Some("suspended final assistant append failed".to_string()),
            }),
            entered: append_entered.clone(),
            release_append: release_append.clone(),
            started: Arc::clone(&started),
            finished: Arc::clone(&finished),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(Arc::clone(&gated_store))
                    .unwrap();
            }
        })
        .await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        let session = harness.create_session().await;
        let releases_before = memory_store.lease_releases();
        harness
            .submit(&session.session_id, "assistant-append-cancel", "parent task")
            .await;
        append_entered.wait().await;
        let child_agent = target_agent
            .lock()
            .unwrap()
            .clone()
            .expect("suspended child assistant append");
        assert!(harness
            .controller
            .cancel_turn(
                common::operation_context(),
                &session.session_id,
                Some(&TurnId::new("assistant-append-cancel")),
            )
            .await
            .expect("cancel ancestor turn").outcome.accepted);
        parent_executor_dropped.wait().await;
        assert_eq!(memory_store.lease_releases(), releases_before);
        let completion_while_suspended = completed.recv().now_or_never();
        release_append.open();
        assert!(
            completion_while_suspended.is_none(),
            "ancestor completion must wait for the suspended child append"
        );

        let parent_done =
            Harness::next_completion(&mut completed, &TurnId::new("assistant-append-cancel"))
                .await;
        assert_eq!(parent_done.status, TurnCompletionStatus::Cancelled);
        assert!(parent_done
            .error
            .as_deref()
            .is_some_and(|message| message.contains("suspended final assistant append failed")));
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        assert!(memory_store
            .messages(&session.session_id, &child_agent)
            .iter()
            .all(|message| message.content != "suspended final assistant"));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn cancellation_during_tool_call_append_never_dispatches_and_records_known_error() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let append_entered = Gate::new();
        let release_append = Gate::new();
        let target_agent = Arc::new(Mutex::new(None::<AgentId>));
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let executor_calls = Arc::new(AtomicUsize::new(0));
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |_scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let last_is_tool_result = request
                        .messages
                        .last()
                        .is_some_and(|message| message.role == Role::Tool);
                    Box::pin(async move {
                        Ok(if last_is_tool_result {
                            common::text_response("parent done")
                        } else {
                            common::tool_response(
                                "pending tool call",
                                vec![common::tool_call("never-dispatched", "observe", &[])],
                            )
                        })
                    })
                },
            ),
        );
        let executor = FakeExecutor::new(Arc::new({
            let executor_calls = Arc::clone(&executor_calls);
            move |_scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let executor_calls = Arc::clone(&executor_calls);
                Box::pin(async move {
                    executor_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let memory_store = MemoryStore::new();
        let gated_store: Arc<dyn SessionStore> = Arc::new(GatedStore {
            inner: Arc::clone(&memory_store),
            target_agent: Arc::clone(&target_agent),
            target_append: Some(GatedAppend {
                role: Role::Assistant,
                content: "pending tool call".to_string(),
                commit_before_wait: true,
                failure: None,
            }),
            entered: append_entered.clone(),
            release_append: release_append.clone(),
            started: Arc::clone(&started),
            finished: Arc::clone(&finished),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(Arc::clone(&gated_store))
                    .unwrap();
            }
        })
        .await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut tool_calls = harness.observe(&topics::TOOL_CALL_COMPLETED);
        let mut tool_batches = harness.observe(&topics::TOOL_BATCH_COMPLETED);

        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        harness
            .submit(&session.session_id, "pending-tool-cancel", "parent task")
            .await;
        append_entered.wait().await;
        let persisted_assistant = memory_store.messages(&session.session_id, &root_agent);
        assert_eq!(
            persisted_assistant
                .iter()
                .filter(|message| message.content == "pending tool call")
                .count(),
            1
        );
        assert!(executor.batches().is_empty());
        assert!(harness
            .controller
            .cancel_turn(
                common::operation_context(),
                &session.session_id,
                Some(&TurnId::new("pending-tool-cancel")),
            )
            .await
            .expect("cancel turn during assistant append").outcome.accepted);
        let completion_while_suspended = completed.recv().now_or_never();
        release_append.open();
        assert!(
            completion_while_suspended.is_none(),
            "the turn must wait for the committed assistant append"
        );

        let done =
            Harness::next_completion(&mut completed, &TurnId::new("pending-tool-cancel")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        assert_eq!(provider.call_count(), 1);
        assert_eq!(executor_calls.load(Ordering::SeqCst), 0);
        assert!(executor.batches().is_empty());
        let history = memory_store.messages(&session.session_id, &root_agent);
        assert!(unknown_result_ids(&history).is_empty());
        assert_eq!(tool_result_ids(&history), ["never-dispatched"]);
        let not_dispatched = history
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("never-dispatched")
            })
            .expect("known result for the unpolled executor");
        assert_eq!(
            not_dispatched.extra.get("tool_result_is_error"),
            Some(&serde_json::Value::Bool(true))
        );
        assert!(!not_dispatched.extra.contains_key("tool_result_outcome"));
        assert!(not_dispatched
            .content
            .to_ascii_lowercase()
            .contains("not dispatched"));
        assert_no_tool_observations(&mut tool_calls, &mut tool_batches);
        assert!(memory_store
            .turn_metrics(&session.session_id)
            .iter()
            .all(|record| record.totals.tool_successes == 0 && record.totals.tool_failures == 0));
        harness.stop().await;
    })
    .await;
}
