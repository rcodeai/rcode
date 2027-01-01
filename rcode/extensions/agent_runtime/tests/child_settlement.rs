//! `AGT-API-04`, `AGT-API-05`, and `AGT-API-07`: cancellation settlement, append ownership,
//! and same-lease child resume.

mod common;

use async_trait::async_trait;
use common::{
    as_cache_provider, as_executor, as_provider, as_store, subagent_spec, wait_until, within, FakeExecutor, FakeProvider,
    Gate, Harness, MemoryStore, PromptCacheOutcome, PromptCacheProvider, PromptCacheRespond, Respond,
};
use futures_util::FutureExt;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, EventReceiver, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, topics, ActivityStatus, AgentId, AgentMailbox, AgentMailboxMessage,
    ChildConversation, ContextMode, DialogMessage, LlmRequest, LlmResponse, OperationSource,
    PromptCacheBinding, PromptCacheCandidate, PromptCacheStrategy, Role, SessionId, SessionLease,
    SessionMeta, SessionStore, SubagentResult, SubagentResultHookPayload, SubagentSpawnedEvent,
    SubagentSpawner, TokenMeasurements, ToolCallRequest, ToolCallResult, ToolExecutor,
    ToolPresentationHandle, TurnCompletionStatus, TurnId, TurnMetricsRecord, TurnMetricsSummary,
    TurnSubmittedEvent,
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
                        if is_resume {
                            let resume = common::direct_resume(
                                child_id
                                    .lock()
                                    .unwrap()
                                    .clone()
                                    .expect("child id captured before cancellation"),
                                Some("resume child task"),
                            );
                            let result = spawner.resume_subagent(&scope, None, resume).await?;
                            assert_eq!(result.status, TurnCompletionStatus::Completed);
                            assert_eq!(result.child_agent_id, child_id.lock().unwrap().clone().unwrap());
                        } else {
                            let spec = subagent_spec("Initial Settlement Child", "initial child task", ContextMode::Isolated);
                            let _ = spawner.run_subagent(&scope, None, spec).await?;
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
                TurnSubmittedEvent { session_id: session.session_id.clone(),
                turn_id: TurnId::new("parent-cancel"),
                input: "parent task".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source,
                operation_id: Some(operation_id.clone()), },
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
        metadata: BTreeMap<String, Option<String>>,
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

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn rcode_protocol::SessionSettingsInitializer,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        self.inner
            .initialize_session_settings(session_id, initializer)
            .await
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

    async fn register_named_child_conversation(
        &self,
        child: &ChildConversation,
        fork: Option<(&AgentId, Option<Arc<[String]>>)>,
    ) -> CoreResult<bool> {
        self.inner
            .register_named_child_conversation(child, fork)
            .await
    }

    async fn record_child_resume(
        &self,
        child_agent_id: &AgentId,
        resumed_at: u64,
    ) -> CoreResult<bool> {
        self.inner
            .record_child_resume(child_agent_id, resumed_at)
            .await
    }

    async fn load_child_conversation(
        &self,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        self.inner.load_child_conversation(child_agent_id).await
    }

    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        self.inner.list_child_conversations().await
    }

    async fn load_agent_recovery(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Option<rcode_protocol::AgentRecovery>> {
        self.inner.load_agent_recovery(agent_id).await
    }

    async fn store_agent_recovery(
        &self,
        agent_id: &AgentId,
        recovery: &rcode_protocol::AgentRecovery,
    ) -> CoreResult<bool> {
        self.inner.store_agent_recovery(agent_id, recovery).await
    }

    async fn data_get(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
    ) -> CoreResult<Option<rcode_protocol::DataEntry>> {
        self.inner.data_get(owner, namespace, key).await
    }

    async fn data_contains(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.inner.data_contains(owner, namespace, key).await
    }

    async fn data_keys(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.inner.data_keys(owner, namespace).await
    }

    async fn data_set(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
        expectation: rcode_protocol::DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner
            .data_set(owner, namespace, key, expectation, value)
            .await
    }

    async fn data_remove(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
        key: &str,
        expectation: rcode_protocol::DataExpectation,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner.data_remove(owner, namespace, key, expectation).await
    }

    async fn data_clear(
        &self,
        owner: &rcode_protocol::SessionDataOwner,
        namespace: &rcode_protocol::DataNamespace,
    ) -> CoreResult<rcode_protocol::DataMutationOutcome> {
        self.inner.data_clear(owner, namespace).await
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
                        if is_resume {
                            let resume = common::direct_resume(
                                target_agent
                                    .lock()
                                    .unwrap()
                                    .clone()
                                    .expect("child id captured before append"),
                                Some("resume child task"),
                            );
                            let result = spawner.resume_subagent(&scope, None, resume).await?;
                            assert_eq!(result.status, TurnCompletionStatus::Completed);
                        } else {
                            let _drop_signal = DropSignal(parent_executor_dropped);
                            let spec = subagent_spec("Settlement Real Child", "real child task", ContextMode::Isolated);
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
                            subagent_spec("Deadline Child", "deadline child", ContextMode::Isolated);
                        first_spec.timeout_ms = Some(100);
                        let first = spawner.run_subagent(&scope, None, first_spec).await?;
                        assert_eq!(first.status, TurnCompletionStatus::Failed);
                        let resumed = spawner
                            .resume_subagent(
                                &scope,
                                None,
                                common::direct_resume(
                                    first.child_agent_id.clone(),
                                    Some("resume after deadline"),
                                ),
                            )
                            .await?;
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
                        subagent_spec("Deadline Child", "deadline child", ContextMode::Isolated);
                    first_spec.timeout_ms = Some(100);
                    let first = spawner.run_subagent(&scope, None, first_spec).await?;
                    assert_eq!(first.status, TurnCompletionStatus::Failed);

                    let resumed = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                first.child_agent_id.clone(),
                                Some("resume after cache deadline"),
                            ),
                        )
                        .await?;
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
                        subagent_spec("Suspended Child", "suspended child task", ContextMode::Isolated);
                    child.timeout_ms = Some(100);
                    let result = spawner.run_subagent(&scope, None, child).await?;
                    *child_result.lock().unwrap() = Some(result.clone());

                    let provider_calls_before_retry = provider.call_count();
                    let retry = common::direct_resume(
                        result.child_agent_id.clone(),
                        Some("same-id retry"),
                    );
                    let error = spawner
                        .resume_subagent(&scope, None, retry)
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
                            let retry = common::direct_resume(
                                result.child_agent_id.clone(),
                                Some("same-id retry"),
                            );
                            let error = spawner
                                .resume_subagent(&scope, None, retry)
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
                    let child = subagent_spec("Final Child", "child final task", ContextMode::Isolated);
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

#[tokio::test]
async fn outer_batch_timeout_abandoned_child_model_wait_resumes_omitted_task_without_duplicate_input() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            tool_batch_timeout_ms: 100,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let child_dropped = Gate::new();
        let hold_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let child_attempts = Arc::new(AtomicUsize::new(0));
        let responder: Respond = Arc::new({
            let child_entered = child_entered.clone();
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let child_id = Arc::clone(&child_id);
            let child_attempts = Arc::clone(&child_attempts);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                if depth == 0 {
                    return Box::pin(async move {
                        Ok(match (user.as_str(), last_is_tool_result) {
                            ("parent task", false) => common::tool_response(
                                "delegate",
                                vec![common::tool_call("batch-parent-call", "delegate", &[])],
                            ),
                            ("parent resume", false) => common::tool_response(
                                "resume",
                                vec![common::tool_call("batch-parent-resume", "delegate", &[])],
                            ),
                            (_, true) => common::text_response("parent done"),
                            _ => panic!("unexpected parent request: {user:?}"),
                        })
                    });
                }
                let child_entered = child_entered.clone();
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let child_id = Arc::clone(&child_id);
                let child_attempts = Arc::clone(&child_attempts);
                Box::pin(async move {
                    assert_eq!(user, "batch timeout child");
                    *child_id.lock().unwrap() = Some(agent_id);
                    if child_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        child_entered.open();
                        let _drop_signal = DropSignal(child_dropped);
                        hold_child.wait().await;
                        Ok(common::text_response("late unreachable answer"))
                    } else {
                        Ok(common::text_response("batch-retried answer"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_id = Arc::clone(&child_id);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = Arc::clone(&child_id);
                Box::pin(async move {
                    let (_, depth, _) = request_context(&scope);
                    assert_eq!(depth, 0);
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    match calls[0].id.as_str() {
                        "batch-parent-call" => {
                            let spec = subagent_spec("Batch Timeout Child", "batch timeout child", ContextMode::Isolated);
                            let _ = spawner.run_subagent(&scope, None, spec).await?;
                        }
                        "batch-parent-resume" => {
                            let id = child_id.lock().unwrap().clone().expect("child id captured");
                            let resumed = spawner
                                .resume_subagent(
                                    &scope,
                                    None,
                                    common::direct_resume(id, None),
                                )
                                .await?;
                            assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                            assert_eq!(resumed.output, "batch-retried answer");
                        }
                        other => panic!("unexpected parent call {other}"),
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
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&session.session_id, "batch-timeout-parent", "parent task")
            .await;
        child_entered.wait().await;
        let parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("batch-timeout-parent"),
        )
        .await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        child_dropped.wait().await;
        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let recovery = store
            .agent_recovery(&session.session_id, &child_agent)
            .expect("abandoned child recovery record");
        assert_eq!(recovery.phase, rcode_protocol::AgentRecoveryPhase::Terminal);
        assert!(recovery.retry.eligible);
        assert!(recovery
            .terminal_outcome
            .is_some_and(|outcome| outcome.retryable_interruption));

        harness
            .submit(&session.session_id, "batch-timeout-resume", "parent resume")
            .await;
        let resumed_parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("batch-timeout-resume"),
        )
        .await;
        assert_eq!(resumed_parent.status, TurnCompletionStatus::Completed);

        let child_messages = store.messages(&session.session_id, &child_agent);
        let user_contents: Vec<_> = child_messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.clone())
            .collect();
        assert_eq!(user_contents, ["batch timeout child"]);
        assert!(unknown_result_ids(&child_messages).is_empty());
        let child_requests = provider
            .requests()
            .into_iter()
            .filter(|request| last_user(request) == "batch timeout child")
            .collect::<Vec<_>>();
        assert_eq!(child_requests.len(), 2);
        for request in child_requests {
            let users = request
                .messages
                .iter()
                .filter(|message| message.role == Role::User)
                .count();
            assert_eq!(users, 1, "omitted-task resume duplicated child input");
        }
        assert_eq!(store.lease_session_calls(), 2);
        assert_eq!(store.lease_releases(), 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn outer_call_timeout_abandoned_child_resumes_omitted_task_under_same_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let child_dropped = Gate::new();
        let hold_child = Gate::new();
        let resume_started = Gate::new();
        let release_resume = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let child_attempts = Arc::new(AtomicUsize::new(0));
        let settle_entered = Gate::new();
        let settle_release = Gate::new();
        let store = MemoryStore::new();
        let responder: Respond = Arc::new({
            let child_entered = child_entered.clone();
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let resume_started = resume_started.clone();
            let release_resume = release_resume.clone();
            let child_id = Arc::clone(&child_id);
            let child_attempts = Arc::clone(&child_attempts);
            let settle_entered = settle_entered.clone();
            let settle_release = settle_release.clone();
            let store = Arc::clone(&store);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                if depth == 0 {
                    return Box::pin(async move {
                        Ok(if last_is_tool_result {
                            common::text_response("parent done")
                        } else {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("outer-call-parent", "delegate", &[])],
                            )
                        })
                    });
                }
                let child_entered = child_entered.clone();
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let resume_started = resume_started.clone();
                let release_resume = release_resume.clone();
                let child_id = Arc::clone(&child_id);
                let child_attempts = Arc::clone(&child_attempts);
                let settle_entered = settle_entered.clone();
                let settle_release = settle_release.clone();
                let store = Arc::clone(&store);
                Box::pin(async move {
                    assert_eq!(user, "outer timeout child");
                    *child_id.lock().unwrap() = Some(agent_id.clone());
                    if child_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        store.gate_recovery_store(
                            &agent_id,
                            settle_entered,
                            settle_release,
                        );
                        child_entered.open();
                        let _drop_signal = DropSignal(child_dropped);
                        hold_child.wait().await;
                        Ok(common::text_response("late unreachable answer"))
                    } else {
                        resume_started.open();
                        release_resume.wait().await;
                        Ok(common::text_response("outer-retried answer"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_id = Arc::clone(&child_id);
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let settle_entered = settle_entered.clone();
            let settle_release = settle_release.clone();
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = Arc::clone(&child_id);
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let settle_entered = settle_entered.clone();
                let settle_release = settle_release.clone();
                Box::pin(async move {
                    let _keep_hold = hold_child;
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let spec = subagent_spec("Prompt Keeper", "outer timeout child", ContextMode::Isolated);
                    let timed = tokio::time::timeout(
                        std::time::Duration::from_millis(100),
                        spawner.run_subagent(&scope, None, spec),
                    )
                    .await;
                    assert!(timed.is_err(), "outer call timeout must drop the child future");
                    child_dropped.wait().await;
                    settle_entered.wait().await;
                    let id = child_id.lock().unwrap().clone().expect("child id captured");
                    let premature = spawner
                        .resume_subagent(&scope, None, common::direct_resume(id.clone(), None))
                        .await
                        .expect_err("same-ID resume must reject while settlement is gated");
                    assert!(
                        premature.to_string().contains("already executing"),
                        "unexpected premature resume error: {premature}"
                    );
                    settle_release.open();
                    let mut resumed = None;
                    for _ in 0..10_000 {
                        match spawner
                            .resume_subagent(&scope, None, common::direct_resume(id.clone(), None))
                            .await
                        {
                            Ok(result) => {
                                resumed = Some(result);
                                break;
                            }
                            Err(error) if error.to_string().contains("already executing") => {
                                tokio::task::yield_now().await;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    let resumed = resumed.expect("claim released after gated settlement");
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                    assert_eq!(resumed.output, "outer-retried answer");
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut operation_messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let submitted_operation_id = common::operation_id();
        harness
            .submit_with_operation_id(
                &session.session_id,
                "outer-call-timeout",
                "outer timeout parent",
                Some(submitted_operation_id.clone()),
            )
            .await;
        resume_started.wait().await;
        let notice = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            operation_messages.recv(),
        )
        .await
        .expect("abandoned child notice publishes before same-child resume")
        .expect("operation message receiver remains open");
        assert_eq!(notice.payload.kind, "subagent.cancelled");
        assert_eq!(notice.payload.status, ActivityStatus::Cancelled);
        assert_eq!(notice.payload.source, OperationSource::Internal);
        assert_eq!(notice.payload.operation_id, Some(submitted_operation_id));
        let summary = notice.payload.content.to_ascii_lowercase();
        assert!(
            summary.contains("prompt keeper"),
            "notice includes original registered name: {summary}"
        );
        assert!(summary.contains("child"));
        assert!(summary.contains("cancel"));
        assert!(!summary.contains("outer timeout child"));
        assert!(!summary.contains("outer-retried answer"));
        assert!(!summary.contains("late unreachable answer"));
        release_resume.open();
        let parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("outer-call-timeout"),
        )
        .await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        assert!(
            operation_messages.recv().now_or_never().is_none(),
            "resumed child finalization must not repeat the abandoned diagnosis"
        );

        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let child_messages = store.messages(&session.session_id, &child_agent);
        let user_contents: Vec<_> = child_messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.clone())
            .collect();
        assert_eq!(user_contents, ["outer timeout child"]);
        assert!(unknown_result_ids(&child_messages).is_empty());
        let child_requests = provider
            .requests()
            .into_iter()
            .filter(|request| last_user(request) == "outer timeout child")
            .collect::<Vec<_>>();
        assert_eq!(child_requests.len(), 2);
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.lease_releases(), 1);
        let lease_ids: Vec<_> = store
            .lease_ops()
            .iter()
            .filter(|operation| operation.agent_id == child_agent)
            .map(|operation| operation.lease_id)
            .collect();
        assert!(!lease_ids.is_empty());
        assert!(lease_ids.iter().all(|lease_id| *lease_id == lease_ids[0]));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn named_child_spawns_require_unique_trimmed_case_sensitive_titles() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (_, depth, _) = request_context(&scope);
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                Box::pin(async move {
                    if depth == 0 {
                        Ok(if last_is_tool_result {
                            common::text_response("parent done")
                        } else {
                            common::tool_response(
                                "delegate",
                                vec![
                                    common::tool_call("named-first", "delegate", &[]),
                                    common::tool_call("named-duplicate", "delegate", &[]),
                                    common::tool_call("named-variant", "delegate", &[]),
                                ],
                            )
                        })
                    } else {
                        Ok(common::text_response("child done"))
                    }
                })
            },
        );
        let first_id = Arc::new(Mutex::new(None::<AgentId>));
        let variant_id = Arc::new(Mutex::new(None::<AgentId>));
        let duplicate_rejections = Arc::new(AtomicUsize::new(0));
        let executor = FakeExecutor::new(Arc::new({
            let first_id = Arc::clone(&first_id);
            let variant_id = Arc::clone(&variant_id);
            let duplicate_rejections = Arc::clone(&duplicate_rejections);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let first_id = Arc::clone(&first_id);
                let variant_id = Arc::clone(&variant_id);
                let duplicate_rejections = Arc::clone(&duplicate_rejections);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    for call in &calls {
                        let (task, name) = match call.id.as_str() {
                            "named-first" => ("first named task", "Unique Child"),
                            "named-duplicate" => ("duplicate named task", "  Unique Child  "),
                            "named-variant" => ("variant named task", "unique child"),
                            other => panic!("unexpected tool call {other}"),
                        };
                        let spec = subagent_spec(name, task, ContextMode::Isolated);
                        let result = spawner.run_subagent(&scope, None, spec).await;
                        match call.id.as_str() {
                            "named-duplicate" => {
                                let error = result.expect_err("trimmed duplicate title must reject");
                                match error {
                                    CoreError::External { message, .. } => {
                                        assert!(message.contains("conflict"), "{message}");
                                    }
                                    other => panic!("unexpected duplicate error: {other}"),
                                }
                                duplicate_rejections.fetch_add(1, Ordering::SeqCst);
                            }
                            "named-first" => {
                                let result = result?;
                                assert_eq!(result.status, TurnCompletionStatus::Completed);
                                *first_id.lock().unwrap() = Some(result.child_agent_id);
                            }
                            "named-variant" => {
                                let result = result?;
                                assert_eq!(result.status, TurnCompletionStatus::Completed);
                                *variant_id.lock().unwrap() = Some(result.child_agent_id);
                            }
                            _ => unreachable!(),
                        }
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(
                &session.session_id,
                "named-unique",
                "named child uniqueness parent",
            )
            .await;
        let parent =
            Harness::next_completion(&mut completed, &TurnId::new("named-unique")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        assert_eq!(duplicate_rejections.load(Ordering::SeqCst), 1);

        let first_id = first_id.lock().unwrap().clone().expect("first child id");
        let variant_id = variant_id
            .lock()
            .unwrap()
            .clone()
            .expect("case-variant child id");
        let children = store.child_conversations(&session.session_id);
        assert_eq!(children.len(), 2, "rejected duplicate registers no child");
        assert_eq!(
            store
                .child_conversation(&session.session_id, &first_id)
                .and_then(|child| child.title),
            Some("Unique Child".to_string())
        );
        assert_eq!(
            store
                .child_conversation(&session.session_id, &variant_id)
                .and_then(|child| child.title),
            Some("unique child".to_string())
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn named_admission_rejects_malformed_fork_without_registration_or_history() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let store = Arc::clone(&store);
            move |root, _providers, _tools| {
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let lease = store
            .lease_session(&session.session_id)
            .await
            .expect("lease session");
        let parent = AgentId::new("fork-parent");
        lease
            .append_message(&parent, DialogMessage::user("parent input", 1))
            .await
            .expect("append parent input");
        lease
            .append_message(
                &parent,
                DialogMessage::assistant(
                    "calling",
                    vec![common::tool_call("active-call", "delegate", &[])],
                    2,
                ),
            )
            .await
            .expect("append active batch");
        let child = ChildConversation {
            child_agent_id: AgentId::new("atomic-fork-child"),
            parent_agent_id: parent.clone(),
            role: None,
            title: Some("Atomic Fork Child".to_string()),
            context_mode: ContextMode::ForkedSnapshot,
            created_at: Some(10),
            resumed_at: None,
        };
        let wrong_ids: Arc<[String]> = vec!["wrong-call".to_string()].into();
        let error = lease
            .register_named_child_conversation(&child, Some((&parent, Some(wrong_ids))))
            .await
            .expect_err("mismatched active call IDs must reject the fork");
        assert!(matches!(error, CoreError::External { .. }));
        assert!(lease
            .load_child_conversation(&child.child_agent_id)
            .await
            .expect("load rejected child")
            .is_none());
        assert!(lease
            .load_messages(&child.child_agent_id)
            .await
            .expect("rejected child history")
            .is_empty());
        assert!(store.forks().is_empty(), "rejected fork records no fork history");

        let active_ids: Arc<[String]> = vec!["active-call".to_string()].into();
        assert!(lease
            .register_named_child_conversation(&child, Some((&parent, Some(active_ids))))
            .await
            .expect("matching active call IDs commit atomically"));
        assert_eq!(store.forks().len(), 1, "committed named fork records one fork");
        assert_eq!(
            lease
                .load_messages(&child.child_agent_id)
                .await
                .expect("load forked history"),
            vec![DialogMessage::user("parent input", 1)]
        );
        assert_eq!(
            lease
                .load_child_conversation(&child.child_agent_id)
                .await
                .expect("load registered child")
                .and_then(|child| child.title),
            Some("Atomic Fork Child".to_string())
        );
        lease.release().await.expect("release lease");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn unsupported_named_registration_rejects_fresh_child_without_state() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (_, depth, _) = request_context(&scope);
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                Box::pin(async move {
                    if depth == 0 {
                        Ok(if last_is_tool_result {
                            common::text_response("parent done")
                        } else {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("named-unsupported", "delegate", &[])],
                            )
                        })
                    } else {
                        Ok(common::text_response("child done"))
                    }
                })
            },
        );
        let named_rejected = Arc::new(AtomicUsize::new(0));
        let executor = FakeExecutor::new(Arc::new({
            let named_rejected = Arc::clone(&named_rejected);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let named_rejected = Arc::clone(&named_rejected);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let spec =
                        subagent_spec("Unsupported Child", "named task", ContextMode::Isolated);
                    let error = spawner
                        .run_subagent(&scope, None, spec)
                        .await
                        .expect_err("fresh spawn must reject unsupported named admission");
                    match error {
                        CoreError::Config(message) => {
                            assert!(message.contains("unsupported"), "{message}");
                        }
                        other => panic!("unexpected unsupported error: {other}"),
                    }
                    named_rejected.fetch_add(1, Ordering::SeqCst);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        store.set_named_child_registration_unsupported(true);
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(
                &session.session_id,
                "named-unsupported-parent",
                "unsupported named parent",
            )
            .await;
        let parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("named-unsupported-parent"),
        )
        .await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        assert_eq!(named_rejected.load(Ordering::SeqCst), 1);
        assert!(
            store.child_conversations(&session.session_id).is_empty(),
            "unsupported named admission must not register a child"
        );
        assert!(
            store.forks().is_empty(),
            "unsupported named admission must not write fork history"
        );
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let message_agents: Vec<AgentId> = store
            .session_messages(&session.session_id)
            .into_iter()
            .filter(|(_, messages)| !messages.is_empty())
            .map(|(agent_id, _)| agent_id)
            .collect();
        assert_eq!(
            message_agents,
            vec![root_agent],
            "unsupported named admission must not create child history"
        );
        assert_eq!(
            provider.call_count(),
            2,
            "a rejected child must not invoke the provider"
        );
        assert!(
            spawned.recv().now_or_never().is_none(),
            "a rejected child must not emit a spawn event"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn provider_request_timeout_retries_child_omitted_task_without_duplicate_input() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: true,
            request_timeout_ms: 100,
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let provider_dropped = Gate::new();
        let hold_provider = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let child_attempts = Arc::new(AtomicUsize::new(0));
        let responder: Respond = Arc::new({
            let provider_dropped = provider_dropped.clone();
            let hold_provider = hold_provider.clone();
            let child_id = Arc::clone(&child_id);
            let child_attempts = Arc::clone(&child_attempts);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                if depth == 0 {
                    return Box::pin(async move {
                        Ok(if last_is_tool_result {
                            common::text_response("parent done")
                        } else {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("provider-timeout-parent", "delegate", &[])],
                            )
                        })
                    });
                }
                let provider_dropped = provider_dropped.clone();
                let hold_provider = hold_provider.clone();
                let child_id = Arc::clone(&child_id);
                let child_attempts = Arc::clone(&child_attempts);
                Box::pin(async move {
                    assert_eq!(user, "provider timeout child");
                    *child_id.lock().unwrap() = Some(agent_id);
                    if child_attempts.fetch_add(1, Ordering::SeqCst) < 2 {
                        let _drop_signal = DropSignal(provider_dropped);
                        hold_provider.wait().await;
                        Ok(common::text_response("late unreachable answer"))
                    } else {
                        Ok(common::text_response("timeout-retried answer"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let provider_dropped = provider_dropped.clone();
            let hold_provider = hold_provider.clone();
            let provider_for_executor = Arc::clone(&provider);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let provider_dropped = provider_dropped.clone();
                let hold_provider = hold_provider.clone();
                let provider = Arc::clone(&provider_for_executor);
                Box::pin(async move {
                    let _keep_hold = hold_provider;
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let spec = subagent_spec("Provider Timeout Child", "provider timeout child", ContextMode::Isolated);
                    let first = spawner.run_subagent(&scope, None, spec).await?;
                    assert_eq!(first.status, TurnCompletionStatus::Failed);
                    assert!(first.output.contains("timed out"), "unexpected failure: {}", first.output);
                    provider_dropped.wait().await;
                    let calls_before_resume = provider.call_count();
                    let resumed = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(first.child_agent_id.clone(), None),
                        )
                        .await?;
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                    assert_eq!(resumed.output, "timeout-retried answer");
                    assert!(provider.call_count() > calls_before_resume);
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
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "provider-timeout", "provider timeout parent")
            .await;
        let parent =
            Harness::next_completion(&mut completed, &TurnId::new("provider-timeout")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);

        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let child_messages = store.messages(&session.session_id, &child_agent);
        let user_contents: Vec<_> = child_messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.clone())
            .collect();
        assert_eq!(user_contents, ["provider timeout child"]);
        let child_requests = provider
            .requests()
            .into_iter()
            .filter(|request| last_user(request) == "provider timeout child")
            .collect::<Vec<_>>();
        assert_eq!(child_requests.len(), 3);
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.lease_releases(), 1);
        let recovery = store
            .agent_recovery(&session.session_id, &child_agent)
            .expect("child recovery record");
        assert_eq!(recovery.phase, rcode_protocol::AgentRecoveryPhase::Terminal);
        assert_eq!(
            recovery.retry.block_reason,
            Some(rcode_protocol::AgentRetryBlockReason::Completed)
        );
        assert!(!recovery.retry.eligible);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn child_deadline_in_tool_dispatch_rejects_omitted_task_resume_as_unknown_outcome() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_tool_dropped = Gate::new();
        let hold_child_tool = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let responder: Respond = Arc::new({
            let child_id = Arc::clone(&child_id);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let child_id = Arc::clone(&child_id);
                let (agent_id, depth, _) = request_context(&scope);
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                Box::pin(async move {
                    Ok(match (depth, last_is_tool_result) {
                        (0, true) => common::text_response("parent done"),
                        (0, false) => common::tool_response(
                            "delegate",
                            vec![common::tool_call("deadline-parent", "delegate", &[])],
                        ),
                        (1, _) => {
                            *child_id.lock().unwrap() = Some(agent_id);
                            common::tool_response(
                                "blocked child tool",
                                vec![common::tool_call(
                                    "timed-child-tool",
                                    "blocked",
                                    &[],
                                )],
                            )
                        }
                        _ => unreachable!(),
                    })
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let provider_for_executor = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new({
            let child_tool_dropped = child_tool_dropped.clone();
            let hold_child_tool = hold_child_tool.clone();
            let provider = Arc::clone(&provider_for_executor);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_tool_dropped = child_tool_dropped.clone();
                let hold_child_tool = hold_child_tool.clone();
                let provider = Arc::clone(&provider);
                Box::pin(async move {
                    let (_, depth, _) = request_context(&scope);
                    if depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let mut spec =
                            subagent_spec("Tool Timeout Child", "tool timeout child", ContextMode::Isolated);
                        spec.timeout_ms = Some(100);
                        let first = spawner.run_subagent(&scope, None, spec).await?;
                        assert_eq!(first.status, TurnCompletionStatus::Failed);
                        child_tool_dropped.wait().await;
                        let calls_before = provider.call_count();
                        let error = spawner
                            .resume_subagent(
                                &scope,
                                None,
                                common::direct_resume(first.child_agent_id.clone(), None),
                            )
                            .await
                            .expect_err("unknown tool outcome must reject omitted-task resume");
                        let message = error.to_string();
                        assert!(
                            message.contains("unknown outcome"),
                            "unexpected rejection: {error}"
                        );
                        assert!(
                            message.contains("no automatic replay"),
                            "unexpected rejection: {error}"
                        );
                        assert!(
                            message.contains("new nonempty 'task'"),
                            "unexpected rejection: {error}"
                        );
                        assert_eq!(provider.call_count(), calls_before);
                    } else {
                        let _drop_signal = DropSignal(child_tool_dropped);
                        hold_child_tool.wait().await;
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
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "tool-timeout-child", "parent task")
            .await;
        let parent =
            Harness::next_completion(&mut completed, &TurnId::new("tool-timeout-child")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let child_messages = store.messages(&session.session_id, &child_agent);
        assert_eq!(unknown_result_ids(&child_messages), ["timed-child-tool"]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn crashed_child_model_phase_without_settlement_rejects_omitted_task_resume() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (_, depth, _) = request_context(&scope);
                assert_eq!(depth, 0, "a crashed child must never dispatch");
                let last_is_tool_result = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                Box::pin(async move {
                    Ok(if last_is_tool_result {
                        common::text_response("parent done")
                    } else {
                        common::tool_response(
                            "delegate",
                            vec![common::tool_call("crash-parent", "delegate", &[])],
                        )
                    })
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let error = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(AgentId::new("crashed-child"), None),
                        )
                        .await
                        .expect_err("unsettled crash phase must fail closed");
                    let message = error.to_string();
                    assert!(
                        message.contains("unsafe phase"),
                        "unexpected rejection: {error}"
                    );
                    assert!(
                        message.contains("no automatic replay"),
                        "unexpected rejection: {error}"
                    );
                    assert!(
                        message.contains("new nonempty 'task'"),
                        "unexpected rejection: {error}"
                    );
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let child_id = AgentId::new("crashed-child");
        store.seed_messages(
            &session.session_id,
            &child_id,
            vec![DialogMessage::user("crashed child task", 1)],
        );
        store.seed_child_conversation(
            &session.session_id,
            ChildConversation {
                child_agent_id: child_id.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                context_mode: ContextMode::Isolated,
                title: None,
                created_at: Some(1),
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &child_id,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        let mut recovery = store
            .agent_recovery(&session.session_id, &child_id)
            .expect("seeded child recovery");
        recovery.latest_request_anchor = Some(rcode_protocol::TurnDisplayAnchor {
            session_id: session.session_id.clone(),
            agent_id: child_id.clone(),
            turn_id: TurnId::new("crashed-child-turn"),
            record_id: "crashed-child-record".to_string(),
            root_record_id: "crashed-root-record".to_string(),
            parent_record_id: Some("crashed-root-record".to_string()),
            parent_agent_id: Some(root_agent.clone()),
            kind: rcode_protocol::TurnDisplayAnchorKind::ExecutionInput,
            root_reply_ordinal: None,
            interval_index: None,
        });
        recovery.phase = rcode_protocol::AgentRecoveryPhase::ModelDispatching;
        recovery.retry.remaining_budget = 2;
        store.seed_agent_recovery(&session.session_id, &child_id, recovery);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "crashed-child-parent", "parent task")
            .await;
        let parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("crashed-child-parent"),
        )
        .await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn second_drop_during_settlement_resumes_shared_finalization_for_same_id_resume() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_dropped = Gate::new();
        let hold_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let child_attempts = Arc::new(AtomicUsize::new(0));
        let responder: Respond = Arc::new({
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let child_id = Arc::clone(&child_id);
            let child_attempts = Arc::clone(&child_attempts);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_role = request.messages.last().map(|message| message.role);
                if depth == 0 {
                    return Box::pin(async move {
                        Ok(if last_role == Some(Role::User) {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("second-drop-parent", "delegate", &[])],
                            )
                        } else {
                            common::text_response("parent done")
                        })
                    });
                }
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let child_id = Arc::clone(&child_id);
                let child_attempts = Arc::clone(&child_attempts);
                Box::pin(async move {
                    assert_eq!(user, "second drop child");
                    *child_id.lock().unwrap() = Some(agent_id);
                    if child_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        let _drop_signal = DropSignal(child_dropped);
                        hold_child.wait().await;
                        Ok(common::text_response("late unreachable answer"))
                    } else {
                        Ok(common::text_response("second drop complete"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let recovery_store_entered = Gate::new();
        let recovery_store_release = Gate::new();
        let executor = FakeExecutor::new(Arc::new({
            let child_id = Arc::clone(&child_id);
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let recovery_store_entered = recovery_store_entered.clone();
            let recovery_store_release = recovery_store_release.clone();
            let store = Arc::clone(&store);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = Arc::clone(&child_id);
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let recovery_store_entered = recovery_store_entered.clone();
                let recovery_store_release = recovery_store_release.clone();
                let store = Arc::clone(&store);
                Box::pin(async move {
                    let _keep_hold = hold_child;
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let spec = subagent_spec("Second Drop Child", "second drop child", ContextMode::Isolated);
                    let timed = tokio::time::timeout(
                        std::time::Duration::from_millis(100),
                        spawner.run_subagent(&scope, None, spec),
                    )
                    .await;
                    assert!(timed.is_err(), "first drop must time out the child");
                    child_dropped.wait().await;
                    let id = child_id.lock().unwrap().clone().expect("child id captured");
                    store.gate_recovery_store(
                        &id,
                        recovery_store_entered.clone(),
                        recovery_store_release.clone(),
                    );
                    let mut resume =
                        Box::pin(spawner.resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(id.clone(), None),
                        ));
                    tokio::select! {
                        biased;
                        _ = recovery_store_entered.wait() => {}
                        result = resume.as_mut() => {
                            let result = result?;
                            panic!(
                                "first same-ID resume completed before the recovery write gate: {:?}",
                                result.status
                            );
                        }
                    }
                    drop(resume);
                    recovery_store_release.open();
                    let resumed = spawner
                        .resume_subagent(&scope, None, common::direct_resume(id.clone(), None))
                        .await?;
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                    assert_eq!(resumed.output, "second drop complete");
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "second-drop-parent", "second drop parent")
            .await;
        let parent = Harness::next_completion(
            &mut completed,
            &TurnId::new("second-drop-parent"),
        )
        .await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let child_messages = store.messages(&session.session_id, &child_agent);
        let user_contents: Vec<_> = child_messages
            .iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content.clone())
            .collect();
        assert_eq!(user_contents, ["second drop child"]);
        let recovery = store
            .agent_recovery(&session.session_id, &child_agent)
            .expect("child recovery");
        assert_eq!(recovery.phase, rcode_protocol::AgentRecoveryPhase::Terminal);
        assert_eq!(
            recovery.retry.block_reason,
            Some(rcode_protocol::AgentRetryBlockReason::Completed)
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn child_recovery_write_failure_sticks_for_same_id_and_lease_owner() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_dropped = Gate::new();
        let hold_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let first_resume_error = Arc::new(Mutex::new(None::<String>));
        let second_resume_error = Arc::new(Mutex::new(None::<String>));
        let settle_entered = Gate::new();
        let settle_release = Gate::new();
        let store = MemoryStore::new();
        let responder: Respond = Arc::new({
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let child_id = Arc::clone(&child_id);
            let settle_entered = settle_entered.clone();
            let settle_release = settle_release.clone();
            let store = Arc::clone(&store);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_role = request.messages.last().map(|message| message.role);
                if depth == 0 {
                    return Box::pin(async move {
                        Ok(if last_role == Some(Role::User) {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("sticky-parent", "delegate", &[])],
                            )
                        } else {
                            common::text_response("parent done")
                        })
                    });
                }
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let child_id = Arc::clone(&child_id);
                let settle_entered = settle_entered.clone();
                let settle_release = settle_release.clone();
                let store = Arc::clone(&store);
                Box::pin(async move {
                    assert_eq!(user, "sticky child");
                    *child_id.lock().unwrap() = Some(agent_id.clone());
                    store.gate_recovery_store(&agent_id, settle_entered, settle_release);
                    let _drop_signal = DropSignal(child_dropped);
                    hold_child.wait().await;
                    Ok(common::text_response("late unreachable answer"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_id = Arc::clone(&child_id);
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let first_resume_error = Arc::clone(&first_resume_error);
            let second_resume_error = Arc::clone(&second_resume_error);
            let settle_entered = settle_entered.clone();
            let settle_release = settle_release.clone();
            let store = Arc::clone(&store);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = Arc::clone(&child_id);
                let child_dropped = child_dropped.clone();
                let hold_child = hold_child.clone();
                let first_resume_error = Arc::clone(&first_resume_error);
                let second_resume_error = Arc::clone(&second_resume_error);
                let settle_entered = settle_entered.clone();
                let settle_release = settle_release.clone();
                let store = Arc::clone(&store);
                Box::pin(async move {
                    let _keep_hold = hold_child;
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let spec = subagent_spec("Sticky Recovery Child", "sticky child", ContextMode::Isolated);
                    let timed = tokio::time::timeout(
                        std::time::Duration::from_millis(100),
                        spawner.run_subagent(&scope, None, spec),
                    )
                    .await;
                    assert!(timed.is_err(), "child must be dropped mid model wait");
                    child_dropped.wait().await;
                    settle_entered.wait().await;
                    let id = child_id.lock().unwrap().clone().expect("child id captured");
                    store.set_recovery_store_error(
                        &id,
                        Some("injected recovery write failure".to_string()),
                    );
                    settle_release.open();
                    let mut first_failure = None;
                    for _ in 0..10_000 {
                        match spawner
                            .resume_subagent(
                                &scope,
                                None,
                                common::direct_resume(id.clone(), None),
                            )
                            .await
                        {
                            Ok(result) => {
                                return Err(CoreError::Config(format!(
                                    "same-ID resume unexpectedly succeeded: {:?}",
                                    result.status
                                )));
                            }
                            Err(error) if error.to_string().contains("already executing") => {
                                tokio::task::yield_now().await;
                            }
                            Err(error) => {
                                first_failure = Some(error);
                                break;
                            }
                        }
                    }
                    let error = first_failure
                        .expect("failed recovery write must reject same-ID resume");
                    *first_resume_error.lock().unwrap() = Some(error.to_string());
                    store.set_recovery_store_error(&id, None);
                    let error = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(id.clone(), None),
                        )
                        .await
                        .expect_err("retained recovery failure must remain sticky");
                    *second_resume_error.lock().unwrap() = Some(error.to_string());
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "sticky-parent", "sticky parent")
            .await;
        let parent =
            Harness::next_completion(&mut completed, &TurnId::new("sticky-parent")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Failed);
        assert!(parent
            .error
            .as_deref()
            .is_some_and(|message| message.contains("injected recovery write failure")));
        let first_error = first_resume_error.lock().unwrap().clone().expect("first resume error");
        assert!(first_error.contains("injected recovery write failure"));
        let second_error =
            second_resume_error.lock().unwrap().clone().expect("second resume error");
        assert!(second_error.contains("injected recovery write failure"));
        assert!(!second_error.contains("unsafe phase"));
        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let recovery = store
            .agent_recovery(&session.session_id, &child_agent)
            .expect("child recovery remains unpersisted");
        assert_eq!(recovery.phase, rcode_protocol::AgentRecoveryPhase::ModelDispatching);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn abandoned_tool_dispatch_propagates_ancestor_uncertainty_even_with_budget_exhausted_block() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let child_tool_entered = Gate::new();
        let hold_child_tool = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let responder: Respond = Arc::new({
            let child_id = Arc::clone(&child_id);
            {
                let child_id = Arc::clone(&child_id);
                move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    let child_id = Arc::clone(&child_id);
                    let (agent_id, depth, _) = request_context(&scope);
                    let last_role = request.messages.last().map(|message| message.role);
                    Box::pin(async move {
                        Ok(match depth {
                            0 if last_role == Some(Role::User) => common::tool_response(
                                "delegate",
                                vec![common::tool_call("budget-parent", "delegate", &[])],
                            ),
                            0 => common::text_response("parent done"),
                            1 => {
                                *child_id.lock().unwrap() = Some(agent_id);
                                common::tool_response(
                                    "blocked tool",
                                    vec![common::tool_call(
                                        "budget-child-tool",
                                        "blocked",
                                        &[],
                                    )],
                                )
                            }
                            _ => unreachable!(),
                        })
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_tool_entered = child_tool_entered.clone();
            let hold_child_tool = hold_child_tool.clone();
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_tool_entered = child_tool_entered.clone();
                let hold_child_tool = hold_child_tool.clone();
                Box::pin(async move {
                    let (_, depth, _) = request_context(&scope);
                    if depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let mut child_run = Box::pin(spawner.run_subagent(
                            &scope,
                            None,
                            subagent_spec("Budget Child", "budget child", ContextMode::Isolated),
                        ));
                        tokio::select! {
                            biased;
                            _ = child_tool_entered.wait() => {}
                            result = child_run.as_mut() => {
                                let result = result?;
                                panic!(
                                    "child completed before its blocked tool was dropped: {:?}",
                                    result.status
                                );
                            }
                        }
                        drop(child_run);
                    } else {
                        child_tool_entered.open();
                        hold_child_tool.wait().await;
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
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "budget-parent", "budget parent")
            .await;
        let parent =
            Harness::next_completion(&mut completed, &TurnId::new("budget-parent")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        let child_agent = child_id.lock().unwrap().clone().expect("child id captured");
        let child_recovery = store
            .agent_recovery(&session.session_id, &child_agent)
            .expect("child recovery");
        assert_eq!(
            child_recovery.phase,
            rcode_protocol::AgentRecoveryPhase::Terminal
        );
        assert_eq!(
            child_recovery.retry.block_reason,
            Some(rcode_protocol::AgentRetryBlockReason::BudgetExhausted)
        );
        assert_eq!(
            child_recovery
                .terminal_outcome
                .expect("child terminal outcome")
                .status,
            TurnCompletionStatus::Cancelled
        );
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let root_recovery = store
            .agent_recovery(&session.session_id, &root_agent)
            .expect("root recovery");
        assert_eq!(
            root_recovery.retry.block_reason,
            Some(rcode_protocol::AgentRetryBlockReason::DescendantUncertainty)
        );
        assert!(!root_recovery.retry.eligible);
        harness.stop().await;
    })
    .await;
}

struct MailboxOwnerExecutor {
    child_id: AgentId,
    drop_resume: Gate,
    presentation: Arc<Mutex<Option<ToolPresentationHandle>>>,
}

#[async_trait]
impl ToolExecutor for MailboxOwnerExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "mailbox owner executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
        match calls.first().map(|call| call.id.as_str()) {
            Some("mailbox-parent-call") => {
                let presentation = presentations
                    .first()
                    .cloned()
                    .ok_or_else(|| CoreError::Config("expected presentation handle".to_string()))?;
                *self.presentation.lock().unwrap() = Some(presentation.clone());
                let mut resume = Box::pin(spawner.resume_subagent_presented(
                    scope,
                    None,
                    common::direct_resume(self.child_id.clone(), Some("resume mailbox child")),
                    presentation,
                ));
                tokio::select! {
                    biased;
                    _ = self.drop_resume.wait() => {}
                    result = resume.as_mut() => {
                        let result = result?;
                        panic!(
                            "resume completed before mailbox timeout drop: {:?}",
                            result.status
                        );
                    }
                }
                drop(resume);
                Ok(common::ok_results(&calls))
            }
            Some("mailbox-followup-call") => {
                let resumed = spawner
                    .resume_subagent(
                        scope,
                        None,
                        common::direct_resume(
                            self.child_id.clone(),
                            Some("after mailbox timeout"),
                        ),
                    )
                    .await?;
                assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                Ok(common::ok_results(&calls))
            }
            other => panic!("unexpected presented call: {other:?}"),
        }
    }
}

#[tokio::test]
async fn mailbox_routed_during_backpressured_spawn_event_survives_child_timeout() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let root_mailbox = Arc::new(Mutex::new(None::<Arc<AgentMailbox>>));
        let child_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        let responder: Respond = Arc::new({
            let root_mailbox = Arc::clone(&root_mailbox);
            let child_requests = Arc::clone(&child_requests);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (_, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_role = request.messages.last().map(|message| message.role);
                if depth == 0 {
                    if let Ok(Some(mailbox)) = scope.get_inherited(&keys::AGENT_MAILBOX) {
                        *root_mailbox.lock().unwrap() = Some(mailbox);
                    }
                    return Box::pin(async move {
                        Ok(if last_role == Some(Role::User) {
                            let call_id = if user == "mailbox parent" {
                                "mailbox-parent-call"
                            } else {
                                "mailbox-followup-call"
                            };
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call(call_id, "delegate", &[])],
                            )
                        } else {
                            common::text_response("parent done")
                        })
                    });
                }
                let child_requests = Arc::clone(&child_requests);
                Box::pin(async move {
                    assert_eq!(user, "after mailbox timeout");
                    child_requests.lock().unwrap().push(request);
                    Ok(common::text_response("mailbox child done"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let child_id = AgentId::new("mailbox-owner-child");
        let drop_resume = Gate::new();
        let presentation = Arc::new(Mutex::new(None::<ToolPresentationHandle>));
        let executor = Arc::new(MailboxOwnerExecutor {
            child_id: child_id.clone(),
            drop_resume: drop_resume.clone(),
            presentation: Arc::clone(&presentation),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_messages(
            &session.session_id,
            &child_id,
            vec![DialogMessage::user("seed child input", 1)],
        );
        store.seed_child_conversation(
            &session.session_id,
            ChildConversation {
                child_agent_id: child_id.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                context_mode: ContextMode::Isolated,
                title: None,
                created_at: Some(1),
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &child_id,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        let filler = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        for index in 0..256usize {
            harness
                .publish(
                    &topics::AGENT_SUBAGENT_SPAWNED,
                    SubagentSpawnedEvent {
                        session_id: session.session_id.clone(),
                        parent_agent_id: root_agent.clone(),
                        child_agent_id: AgentId::new(format!("filler-{index}")),
                        depth: 0,
                        context_mode: ContextMode::Isolated,
                        task_summary: String::new(),
                        operation_id: None,
                    },
                )
                .await;
        }
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "mailbox-parent", "mailbox parent")
            .await;
        common::wait_until(|| {
            presentation
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|handle| !handle.snapshot().references.is_empty())
        })
        .await;
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: child_id.clone(),
                    kind: "note".to_string(),
                    body: "keep me".to_string(),
                    message_id: rcode_protocol::MessageId::new("keep-me"),
                },
            )
            .await;
        common::wait_until(|| root_mailbox.lock().unwrap().is_some()).await;
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: session.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: root_agent.clone(),
                    kind: "note".to_string(),
                    body: "route sentinel".to_string(),
                    message_id: rcode_protocol::MessageId::new("route-sentinel"),
                },
            )
            .await;
        common::wait_until(|| {
            root_mailbox
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|mailbox| mailbox.len() >= 1)
        })
        .await;
        drop_resume.open();
        let parent =
            Harness::next_completion(&mut completed, &TurnId::new("mailbox-parent")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        let recovery = store
            .agent_recovery(&session.session_id, &child_id)
            .expect("child recovery after spawn-event timeout");
        assert_eq!(recovery.phase, rcode_protocol::AgentRecoveryPhase::Terminal);
        assert_eq!(recovery.mailbox.unread.len(), 1);
        assert_eq!(recovery.mailbox.unread[0].body, "keep me");
        drop(filler);
        harness
            .submit(&session.session_id, "mailbox-followup", "mailbox followup")
            .await;
        let followup = Harness::next_completion(
            &mut completed,
            &TurnId::new("mailbox-followup"),
        )
        .await;
        assert_eq!(followup.status, TurnCompletionStatus::Completed);
        let requests = child_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0]
            .messages
            .iter()
            .any(|message| message.content == "keep me"));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn dropped_child_waiter_settles_abandonment_before_claim_release() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_started = Gate::new();
        let child_dropped = Gate::new();
        let hold_child = Gate::new();
        let cleanup_store_entered = Gate::new();
        let cleanup_store_release = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let completion_hooks = Arc::new(AtomicUsize::new(0));
        let store = MemoryStore::new();

        let responder: Respond = Arc::new({
            let child_id = Arc::clone(&child_id);
            let child_started = child_started.clone();
            let child_dropped = child_dropped.clone();
            let hold_child = hold_child.clone();
            let cleanup_store_entered = cleanup_store_entered.clone();
            let cleanup_store_release = cleanup_store_release.clone();
            let store = Arc::clone(&store);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (agent_id, depth, _) = request_context(&scope);
                let user = last_user(&request).to_string();
                let last_role = request.messages.last().map(|message| message.role);
                if depth > 0 {
                    if user == "child task" {
                        store.gate_recovery_store(
                            &agent_id,
                            cleanup_store_entered.clone(),
                            cleanup_store_release.clone(),
                        );
                        let child_id = Arc::clone(&child_id);
                        let child_started = child_started.clone();
                        let child_dropped = child_dropped.clone();
                        let hold_child = hold_child.clone();
                        return Box::pin(async move {
                            *child_id.lock().unwrap() = Some(agent_id);
                            child_started.open();
                            let _drop_signal = DropSignal(child_dropped);
                            hold_child.wait().await;
                            Ok(common::text_response("late unreachable answer"))
                        });
                    }
                    return Box::pin(async move {
                        Ok(common::text_response("resumed answer"))
                    });
                }
                Box::pin(async move {
                    Ok(if last_role == Some(Role::User) {
                        common::tool_response(
                            "delegate",
                            vec![common::tool_call("settle-parent-call", "delegate", &[])],
                        )
                    } else {
                        common::text_response("parent done")
                    })
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let child_started = child_started.clone();
            let child_dropped = child_dropped.clone();
            let cleanup_store_entered = cleanup_store_entered.clone();
            let cleanup_store_release = cleanup_store_release.clone();
            let child_id = Arc::clone(&child_id);
            let completion_hooks = Arc::clone(&completion_hooks);
            let store = Arc::clone(&store);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_started = child_started.clone();
                let child_dropped = child_dropped.clone();
                let cleanup_store_entered = cleanup_store_entered.clone();
                let cleanup_store_release = cleanup_store_release.clone();
                let child_id = Arc::clone(&child_id);
                let completion_hooks = Arc::clone(&completion_hooks);
                let store = Arc::clone(&store);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let mut child_run = Box::pin(spawner.run_subagent(
                        &scope,
                        None,
                        subagent_spec("Settled Child", "child task", ContextMode::Isolated),
                    ));
                    tokio::select! {
                        biased;
                        _ = child_started.wait() => {}
                        result = child_run.as_mut() => {
                            let result = result?;
                            panic!(
                                "child completed before waiter drop: {:?}",
                                result.status
                            );
                        }
                    }
                    // Dropping the public waiter future cancels the supervised child while its
                    // model call is still running; abandonment settlement stays gated below.
                    drop(child_run);
                    cleanup_store_entered.wait().await;
                    child_dropped.wait().await;

                    let child_agent = child_id
                        .lock()
                        .unwrap()
                        .clone()
                        .expect("child id captured before model call");
                    let premature = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(child_agent.clone(), Some("premature")),
                        )
                        .await
                        .expect_err("claim stays held until child settlement finishes");
                    assert!(
                        premature.to_string().contains("already executing"),
                        "unexpected premature resume error: {premature}"
                    );
                    assert_eq!(
                        completion_hooks.load(Ordering::SeqCst),
                        0,
                        "abandoned child must not synthesize a completion hook"
                    );

                    cleanup_store_release.open();
                    let session_id = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context")
                        .session_id;
                    wait_until(|| {
                        store
                            .agent_recovery(&session_id, &child_agent)
                            .and_then(|record| record.terminal_outcome)
                            .map(|outcome| outcome.status == TurnCompletionStatus::Cancelled)
                            .unwrap_or(false)
                    })
                    .await;

                    let mut resumed = None;
                    for _ in 0..10_000 {
                        match spawner
                            .resume_subagent(
                                &scope,
                                None,
                                common::direct_resume(
                                    child_agent.clone(),
                                    Some("resume after settlement"),
                                ),
                            )
                            .await
                        {
                            Ok(result) => {
                                resumed = Some(result);
                                break;
                            }
                            Err(error) if error.to_string().contains("already executing") => {
                                tokio::task::yield_now().await;
                            }
                            Err(error) => {
                                return Err(CoreError::Config(format!(
                                    "same-ID resume failed after child settlement: {error}"
                                )));
                            }
                        }
                    }
                    let resumed = resumed.expect("claim eventually released for resume");
                    assert_eq!(resumed.child_agent_id, child_agent);
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                    assert_eq!(resumed.output, "resumed answer");
                    assert_eq!(completion_hooks.load(Ordering::SeqCst), 1);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn ToolExecutor>(as_executor(executor))
                    .unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                0,
                {
                    let completion_hooks = Arc::clone(&completion_hooks);
                    move |_scope: &Scope, _payload: &mut SubagentResultHookPayload| {
                        completion_hooks.fetch_add(1, Ordering::SeqCst);
                        Box::pin(async { Ok(HookOutcome::Continue) })
                    }
                },
            )
            .unwrap();
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "settle-parent", "parent task")
            .await;
        let parent = Harness::next_completion(&mut completed, &TurnId::new("settle-parent")).await;
        assert_eq!(parent.status, TurnCompletionStatus::Completed);
        assert_eq!(parent.final_content.as_deref(), Some("parent done"));
        harness.stop().await;
    })
    .await;
}
