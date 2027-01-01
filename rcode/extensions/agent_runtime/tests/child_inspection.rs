//! `AGT-API-03`, `AGT-API-05`, and `PROTO-API-06`: live and settled child inspection through the real session controller.

mod common;

use common::{
    as_executor, as_provider, as_store, subagent_spec, within, FakeExecutor,
    FakeProvider, Gate, Harness, MemoryStore, Respond,
};
use async_trait::async_trait;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, AgentId, ChildDisplayEvent, ChildDisplaySink, ContextMode, DialogMessage,
    LlmEventStream, LlmProvider, LlmRequest, LlmResponse, LlmStreamEvent, Role, SessionStore,
    SubagentActivity, SubagentSpawner, ToolCallCompletedEvent, ToolCallRequest, ToolCallResult,
    ToolCallStartedEvent, ToolExecutor, ToolFeedback, ToolPresentationHandle,
    ToolPresentationHints, ToolPresentationMode, ToolPresentationStatus, ToolPreview,
    ToolPreviewKind, ToolReference, TurnCompletionStatus, TurnId,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn last_user_content(request: &LlmRequest) -> &str {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.as_str())
        .unwrap_or_default()
}

fn last_is_tool_result(request: &LlmRequest) -> bool {
    request
        .messages
        .last()
        .map(|message| message.role == Role::Tool)
        .unwrap_or(false)
}

fn display_contents(messages: &[rcode_protocol::SubagentMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|message| message.content.clone())
        .collect()
}

fn live_message_contents(live: &[SubagentActivity]) -> Vec<String> {
    live.iter()
        .filter_map(|activity| match activity {
            SubagentActivity::Message(message) => Some(message.content.clone()),
            _ => None,
        })
        .collect()
}

/// Spec: AGT-API-03, AGT-API-05, PROTO-API-06.
#[tokio::test]
async fn controller_inspects_active_child_under_parent_lease_and_isolates_sessions() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let release_child = Gate::new();
        let active_child_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let child_entered = child_entered.clone();
                let release_child = release_child.clone();
                let active_child_id = Arc::clone(&active_child_id);
                move |scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let child_entered = child_entered.clone();
                    let release_child = release_child.clone();
                    let active_child_id = Arc::clone(&active_child_id);
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        if context.depth == 0 && last_is_tool_result(&request) {
                            Ok(common::text_response("parent done"))
                        } else if context.depth == 0 && last_user_content(&request) == "parent task" {
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("delegate", "delegate", &[])],
                            ))
                        } else if context.depth == 1
                            && last_user_content(&request) == "child task"
                        {
                            *active_child_id.lock().unwrap() = Some(context.agent_id.clone());
                            child_entered.open();
                            release_child.wait().await;
                            Ok(common::text_response("child answer"))
                        } else {
                            Err(CoreError::Config(format!(
                                "unexpected provider request for {}",
                                context.agent_id.0
                            )))
                        }
                    })
                }
            }),
        );
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let child_spec = subagent_spec(
                        "Active child title",
                        "child task",
                        ContextMode::ForkedSnapshot,
                    );
                    spawner
                        .run_subagent(&scope, None, child_spec)
                        .await?;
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
                root.register_service::<dyn rcode_protocol::SessionStore>(as_store(store))
                    .unwrap();
            }
        })
        .await;

        let session = harness.create_session().await;
        let other_session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_messages(
            &session.session_id,
            &root_agent,
            vec![
                DialogMessage::user("earlier parent prompt", 1),
                DialogMessage::assistant("earlier parent answer", Vec::new(), 2),
            ],
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "inspect-active", "parent task").await;

        child_entered.wait().await;
        let child_id = active_child_id
            .lock()
            .unwrap()
            .clone()
            .expect("child provider entered");
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.active_lease_count(), 1, "the parent turn still owns its lease");

        // A second lease for this session would wait behind the parent turn. Bound both queries
        // while the child provider is deliberately held, then release it even on timeout.
        let active_queries = tokio::time::timeout(Duration::from_secs(3), async {
            let listed = harness
                .controller
                .list_subagents(&session.session_id)
                .await?;
            let inspected = harness
                .controller
                .inspect_subagent(&session.session_id, &child_id)
                .await?;
            Ok::<_, CoreError>((listed, inspected))
        })
        .await;
        release_child.open();
        let completion = Harness::next_completion(&mut completed, &TurnId::new("inspect-active"))
            .await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let (listed, inspected) = active_queries
            .expect("active child queries complete while the parent lease is held")
            .expect("active child queries succeed");
        let listed = listed.expect("child listing is supported");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].child_agent_id, child_id);
        assert_eq!(listed[0].parent_agent_id, root_agent);
        assert_eq!(listed[0].context_mode, ContextMode::ForkedSnapshot);
        assert!(listed[0].running);
        assert_eq!(listed[0].task_summary.as_deref(), Some("child task"));
        assert_eq!(listed[0].title.as_deref(), Some("Active child title"));

        let active_view = inspected.expect("active child inspection is supported");
        assert!(active_view.summary.running);
        assert_eq!(active_view.summary.child_agent_id, child_id);
        assert_eq!(
            active_view.summary.title.as_deref(),
            Some("Active child title")
        );
        let active_contents = display_contents(&active_view.messages);
        assert!(active_contents.iter().any(|content| content == "earlier parent prompt"));
        assert!(active_contents.iter().any(|content| content == "earlier parent answer"));
        assert!(active_contents.iter().any(|content| content == "parent task"));
        assert!(active_view.live.iter().any(|activity| matches!(
            activity,
            SubagentActivity::Message(message) if message.content == "child task"
        )));
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.lease_releases(), 1);
        assert_eq!(store.active_lease_count(), 0);

        let settled = harness
            .controller
            .inspect_subagent(&session.session_id, &child_id)
            .await
            .expect("settled child inspection")
            .expect("settled child exists");
        assert!(!settled.summary.running);
        assert_eq!(
            settled.summary.title.as_deref(),
            Some("Active child title")
        );
        assert!(settled.live.is_empty(), "settled views use committed history");
        let settled_contents = display_contents(&settled.messages);
        for expected in [
            "earlier parent prompt",
            "earlier parent answer",
            "parent task",
            "child task",
            "child answer",
        ] {
            assert!(
                settled_contents.iter().any(|content| content == expected),
                "settled child display omitted {expected:?}"
            );
        }

        let other_children = harness
            .controller
            .list_subagents(&other_session.session_id)
            .await
            .expect("other session child listing")
            .expect("child listing is supported");
        assert!(other_children.is_empty());
        assert!(harness
            .controller
            .inspect_subagent(&other_session.session_id, &child_id)
            .await
            .is_err(), "a child from another session is not inspectable");

        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-03, AGT-API-05, PROTO-API-06.
#[tokio::test]
async fn controller_lists_nested_children_and_inspects_resumed_fork_history() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope,
                 request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        if last_is_tool_result(&request) {
                            return match context.depth {
                                0 => Ok(common::text_response("parent done")),
                                1 => Ok(common::text_response("child after nested")),
                                _ => Err(CoreError::Config(
                                    "unexpected nested tool result".to_string(),
                                )),
                            };
                        }
                        match (context.depth, last_user_content(&request)) {
                            (0, "parent task") => Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("parent-delegate", "delegate", &[])],
                            )),
                            (1, "child first task") => Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("child-delegate", "delegate", &[])],
                            )),
                            (1, "resumed child task") => {
                                Ok(common::text_response("resumed child answer"))
                            }
                            (2, "nested task") => Ok(common::text_response("nested answer")),
                            _ => Err(CoreError::Config(format!(
                                "unexpected request at depth {}",
                                context.depth
                            ))),
                        }
                    })
                },
            ),
        );
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    match context.depth {
                        0 => {
                            let first_spec = subagent_spec(
                                "Original child title",
                                "child first task",
                                ContextMode::ForkedSnapshot,
                            );
                            let first = spawner
                                .run_subagent(&scope, None, first_spec)
                                .await?;
                            let resumed = spawner
                                .resume_subagent(
                                    &scope,
                                    None,
                                    common::direct_resume(
                                        first.child_agent_id.clone(),
                                        Some("resumed child task"),
                                    ),
                                )
                                .await?;
                            assert_eq!(resumed.child_agent_id, first.child_agent_id);
                        }
                        1 => {
                            let nested_spec = subagent_spec(
                                "Nested child title",
                                "nested task",
                                ContextMode::ForkedSnapshot,
                            );
                            spawner
                                .run_subagent(&scope, None, nested_spec)
                                .await?;
                        }
                        depth => {
                            return Err(CoreError::Config(format!(
                                "unexpected tool execution at depth {depth}"
                            )));
                        }
                    }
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
                root.register_service::<dyn rcode_protocol::SessionStore>(as_store(store))
                    .unwrap();
            }
        })
        .await;

        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_messages(
            &session.session_id,
            &root_agent,
            vec![
                DialogMessage::user("older parent prompt", 1),
                DialogMessage::assistant("older parent answer", Vec::new(), 2),
            ],
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "inspect-tree", "parent task").await;
        let completion = Harness::next_completion(&mut completed, &TurnId::new("inspect-tree")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.lease_releases(), 1);
        assert_eq!(store.active_lease_count(), 0);
        assert_eq!(store.forks().len(), 2, "resume does not fork the child again");

        let listed = harness
            .controller
            .list_subagents(&session.session_id)
            .await
            .expect("subagent listing")
            .expect("child listing is supported");
        assert_eq!(listed.len(), 2);
        let child = listed
            .iter()
            .find(|summary| summary.parent_agent_id == root_agent)
            .expect("direct child registration");
        let nested = listed
            .iter()
            .find(|summary| summary.parent_agent_id == child.child_agent_id)
            .expect("nested child registration");
        assert!(!child.running);
        assert!(!nested.running);
        assert_eq!(child.context_mode, ContextMode::ForkedSnapshot);
        assert_eq!(nested.context_mode, ContextMode::ForkedSnapshot);
        assert_eq!(child.title.as_deref(), Some("Original child title"));
        assert!(child.created_at.is_some());
        assert!(child.resumed_at.is_some());
        assert!(nested.created_at.is_some());
        assert_eq!(nested.resumed_at, None);
        assert_eq!(
            nested.title.as_deref(),
            Some("Nested child title"),
            "nested child keeps its registered title"
        );

        let child_view = harness
            .controller
            .inspect_subagent(&session.session_id, &child.child_agent_id)
            .await
            .expect("direct child inspection")
            .expect("direct child exists");
        assert_eq!(
            child_view.summary.title.as_deref(),
            Some("Original child title")
        );
        assert_eq!(child_view.summary.created_at, child.created_at);
        assert_eq!(child_view.summary.resumed_at, child.resumed_at);
        let child_contents = display_contents(&child_view.messages);
        for expected in [
            "older parent prompt",
            "older parent answer",
            "parent task",
            "child first task",
            "child after nested",
            "resumed child task",
            "resumed child answer",
        ] {
            assert!(
                child_contents.iter().any(|content| content == expected),
                "resumed child display omitted {expected:?}"
            );
        }

        let nested_view = harness
            .controller
            .inspect_subagent(&session.session_id, &nested.child_agent_id)
            .await
            .expect("nested child inspection")
            .expect("nested child exists");
        assert_eq!(nested_view.summary.parent_agent_id, child.child_agent_id);
        assert_eq!(
            nested_view.summary.title.as_deref(),
            Some("Nested child title")
        );
        let nested_contents = display_contents(&nested_view.messages);
        for expected in [
            "older parent prompt",
            "older parent answer",
            "parent task",
            "child first task",
            "nested task",
            "nested answer",
        ] {
            assert!(
                nested_contents.iter().any(|content| content == expected),
                "nested child display omitted inherited or local content {expected:?}"
            );
        }

        harness.stop().await;
    })
    .await;
}

struct NestedReferenceExecutor {
    launch_presentation: Arc<Mutex<Option<ToolPresentationHandle>>>,
    launch_started_revision: Arc<Mutex<Option<u64>>>,
}

#[async_trait]
impl ToolExecutor for NestedReferenceExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "nested reference executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let context = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .expect("agent context");
        let turn = scope
            .get_inherited(&keys::TURN_STATE)?
            .expect("turn state");
        let call = calls
            .first()
            .cloned()
            .ok_or_else(|| CoreError::Config("expected a tool call".to_string()))?;
        let presentation = presentations
            .first()
            .cloned()
            .ok_or_else(|| CoreError::Config("expected a presentation handle".to_string()))?;
        presentation.configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Launch child".to_string()),
            target: Some("a-launch target".to_string()),
            summary: Some("child subagent execution".to_string()),
        });
        let started_snapshot = presentation.snapshot();
        if call.id == "a-launch" {
            *self.launch_presentation.lock().unwrap() = Some(presentation.clone());
            *self.launch_started_revision.lock().unwrap() = Some(started_snapshot.revision);
        }
        let started_event = ToolCallStartedEvent {
            session_id: turn.session_id.clone(),
            agent_id: context.agent_id.clone(),
            turn_id: turn.turn_id.clone(),
            call: call.clone(),
        };
        if let Ok(Some(sink)) =
            scope.get_inherited::<Arc<dyn ChildDisplaySink>>(&keys::CHILD_DISPLAY_SINK)
        {
            sink.record(ChildDisplayEvent::ToolStarted {
                event: &started_event,
                presentation: Some(&started_snapshot),
            });
        }
        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
        let result = match context.depth {
            0 => {
                spawner
                    .run_subagent_presented(
                        scope,
                        None,
                        subagent_spec("Reference Child A", "child A task", ContextMode::Isolated),
                        presentation.clone(),
                    )
                    .await?
            }
            1 => {
                spawner
                    .run_subagent_presented(
                        scope,
                        None,
                        subagent_spec("Reference Child B", "child B task", ContextMode::Isolated),
                        presentation.clone(),
                    )
                    .await?
            }
            depth => {
                return Err(CoreError::Config(format!(
                    "unexpected nested reference depth {depth}"
                )))
            }
        };
        let bridge_body = format!(
            "child agent id: {}\nsubagent status: completed\n{}",
            result.child_agent_id.0, result.output
        );
        let completed_result = ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: bridge_body,
        is_error: false, truncated: false, images: Vec::new(),  };
        let completed_event = ToolCallCompletedEvent {
            session_id: turn.session_id.clone(),
            agent_id: context.agent_id.clone(),
            turn_id: turn.turn_id.clone(),
            result: completed_result.clone(),
            duration_ms: 5,
            feedback: ToolFeedback::Standard,
        };
        let completed_snapshot = presentation.snapshot();
        if let Ok(Some(sink)) =
            scope.get_inherited::<Arc<dyn ChildDisplaySink>>(&keys::CHILD_DISPLAY_SINK)
        {
            sink.record(ChildDisplayEvent::ToolCompleted {
                event: &completed_event,
                presentation: Some(&completed_snapshot),
            });
        }
        Ok(calls
            .into_iter()
            .map(|current| {
                if current.id == completed_result.call_id {
                    completed_result.clone()
                } else {
                    ToolCallResult { call_id: current.id,
                    name: current.name.clone(),
                    output: format!("executed:{}", current.name),
                    is_error: false, truncated: false, images: Vec::new(),  }
                }
            })
            .collect())
    }
}

struct NestedPreviewProvider {
    id: String,
    responder: Respond,
    b_activity_observed: Gate,
    release_b_stream: Gate,
}

impl NestedPreviewProvider {
    fn new(
        id: &str,
        responder: Respond,
        b_activity_observed: Gate,
        release_b_stream: Gate,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            responder,
            b_activity_observed,
            release_b_stream,
        })
    }
}

#[async_trait]
impl LlmProvider for NestedPreviewProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmResponse> {
        (self.responder)(scope.clone(), request.clone(), 0).await
    }

    async fn stream(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmEventStream> {
        let response = (self.responder)(scope.clone(), request.clone(), 0).await?;
        let context = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .ok_or_else(|| CoreError::Config("missing agent context".to_string()))?;
        if context.depth == 2 && last_user_content(request) == "child B task" {
            let observed = self.b_activity_observed.clone();
            let release = self.release_b_stream.clone();
            let events = futures_util::stream::unfold(0u8, move |state| {
                let observed = observed.clone();
                let release = release.clone();
                let response = response.clone();
                async move {
                    match state {
                        0 => Some((
                            Ok(LlmStreamEvent::TextDelta(
                                "B secret partial".to_string(),
                            )),
                            1,
                        )),
                        1 => {
                            // This poll follows the runtime recording and publishing the
                            // preceding visible delta, with child B still running.
                            observed.open();
                            release.wait().await;
                            Some((Ok(LlmStreamEvent::Completed(response)), 2))
                        }
                        _ => None,
                    }
                }
            });
            return Ok(Box::pin(events));
        }
        let content = response.message.content.clone();
        let mut items: Vec<CoreResult<LlmStreamEvent>> = Vec::with_capacity(2);
        if !content.is_empty() {
            items.push(Ok(LlmStreamEvent::TextDelta(content)));
        }
        items.push(Ok(LlmStreamEvent::Completed(response)));
        Ok(Box::pin(futures_util::stream::iter(items)))
    }
}

/// Spec: AGT-API-05, PROTO-API-02, PROTO-API-06, PROTO-API-13.
#[tokio::test]
async fn nested_reference_inspection_never_leaks_child_body_live_or_settled() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let a_holding = Gate::new();
        let release_a_final = Gate::new();
        let b_activity_observed = Gate::new();
        let release_b_stream = Gate::new();
        let a_id = Arc::new(Mutex::new(None::<AgentId>));
        let b_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = NestedPreviewProvider::new(
            "fake",
            Arc::new({
                let a_holding = a_holding.clone();
                let release_a_final = release_a_final.clone();
                let a_id = Arc::clone(&a_id);
                let b_id = Arc::clone(&b_id);
                move |scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let a_holding = a_holding.clone();
                    let release_a_final = release_a_final.clone();
                    let a_id = Arc::clone(&a_id);
                    let b_id = Arc::clone(&b_id);
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        match context.depth {
                            0 => {
                                if last_is_tool_result(&request) {
                                    Ok(common::text_response("root done"))
                                } else {
                                    Ok(common::tool_response(
                                        "root work",
                                        vec![common::tool_call("root-launch", "launch", &[])],
                                    ))
                                }
                            }
                            1 => {
                                if last_is_tool_result(&request) {
                                    a_holding.open();
                                    release_a_final.wait().await;
                                    Ok(common::text_response("A final answer"))
                                } else {
                                    *a_id.lock().unwrap() = Some(context.agent_id.clone());
                                    Ok(common::tool_response(
                                        "A work",
                                        vec![common::tool_call("a-launch", "launch", &[])],
                                    ))
                                }
                            }
                            2 => {
                                *b_id.lock().unwrap() = Some(context.agent_id.clone());
                                Ok(common::text_response("B secret answer"))
                            }
                            depth => Err(CoreError::Config(format!(
                                "unexpected nested reference provider depth {depth}"
                            ))),
                        }
                    })
                }
            }),
            b_activity_observed.clone(),
            release_b_stream.clone(),
        );
        let store = MemoryStore::new();
        let launch_presentation = Arc::new(Mutex::new(None::<ToolPresentationHandle>));
        let launch_started_revision = Arc::new(Mutex::new(None::<u64>));
        let executor = Arc::new(NestedReferenceExecutor {
            launch_presentation: Arc::clone(&launch_presentation),
            launch_started_revision: Arc::clone(&launch_started_revision),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                let provider: Arc<dyn LlmProvider> = provider;
                providers.declare_provider(provider);
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "nested-reference", "parent root task")
            .await;
        b_activity_observed.wait().await;
        let child_a = a_id
            .lock()
            .unwrap()
            .clone()
            .expect("child A context captured");
        let child_b = b_id
            .lock()
            .unwrap()
            .clone()
            .expect("child B context captured");

        let running_a = harness
            .controller
            .inspect_subagent(&session.session_id, &child_a)
            .await
            .expect("running nested child inspection")
            .expect("child A exists");
        assert!(running_a.summary.running);
        let running_launch = running_a
            .live
            .iter()
            .find_map(|activity| match activity {
                SubagentActivity::ToolStarted {
                    call_id,
                    presentation,
                    ..
                } if call_id == "a-launch" => presentation.as_ref(),
                _ => None,
            })
            .expect("post-launch running presentation in live child view");
        assert_eq!(running_launch.mode, ToolPresentationMode::Reference);
        assert_eq!(running_launch.status, ToolPresentationStatus::Running);
        assert_eq!(running_launch.target.as_deref(), Some("a-launch target"));
        assert_eq!(running_launch.content, None);
        assert_eq!(
            running_launch.references,
            vec![ToolReference::Subagent {
                child_agent_id: child_b.clone()
            }]
        );
        let launch_handle = launch_presentation
            .lock()
            .unwrap()
            .clone()
            .expect("a-launch presentation handle captured");
        let started_revision = launch_started_revision
            .lock()
            .unwrap()
            .expect("a-launch started revision captured");
        let authoritative_running = launch_handle.snapshot();
        assert_eq!(
            authoritative_running.status,
            ToolPresentationStatus::Running
        );
        assert_eq!(
            authoritative_running.target.as_deref(),
            Some("a-launch target")
        );
        assert!(
            authoritative_running.revision > started_revision,
            "nested child activity must refresh the authoritative launch invocation before settlement"
        );
        let running_preview: &ToolPreview = running_launch
            .preview
            .as_ref()
            .expect("running nested launch exposes generic preview before settlement");
        assert_eq!(running_preview.kind, ToolPreviewKind::Answer);
        assert!(
            running_preview.message.contains("B secret partial"),
            "preview must carry nested child latest activity: {running_preview:?}"
        );
        assert!(!running_preview.title.is_empty());
        assert!((1..=32).contains(&running_preview.max_lines));
        assert_eq!(
            authoritative_running.preview.as_ref(),
            Some(running_preview),
            "view presentation must refresh from the exact authoritative invocation"
        );
        assert!(
            running_launch.revision >= authoritative_running.revision,
            "refreshed view presentation must not regress the authoritative revision"
        );
        assert!(
            running_launch.result_segments.is_empty(),
            "no callback result or implicit raw rendering before settlement"
        );
        let running_json =
            serde_json::to_string(&running_a).expect("serialize running A child view");
        assert!(
            !running_json.contains("B secret answer"),
            "running parent child view leaked nested child body: {running_json}"
        );
        assert!(
            !format!("{:?}", running_a).contains("B secret answer"),
            "running debug view leaked nested child body"
        );

        release_b_stream.open();
        a_holding.wait().await;

        let live_a = harness
            .controller
            .inspect_subagent(&session.session_id, &child_a)
            .await
            .expect("live nested child inspection")
            .expect("child A exists");
        assert!(live_a.summary.running);
        let authoritative_settled = launch_handle.snapshot();
        assert_eq!(
            authoritative_settled.status,
            ToolPresentationStatus::Succeeded
        );
        assert!(
            authoritative_settled.preview.is_none(),
            "child settlement must clear the authoritative preview: {:?}",
            authoritative_settled.preview
        );
        assert!(
            authoritative_settled.revision > authoritative_running.revision,
            "settlement must advance the authoritative revision"
        );
        assert!(authoritative_settled.result_segments.is_empty());
        let live_started = live_a
            .live
            .iter()
            .find_map(|activity| match activity {
                SubagentActivity::ToolStarted {
                    call_id,
                    presentation,
                    ..
                } if call_id == "a-launch" => presentation.as_ref(),
                _ => None,
            })
            .expect("nested launch start in live child view");
        assert_eq!(live_started.status, ToolPresentationStatus::Succeeded);
        assert_eq!(live_started.target.as_deref(), Some("a-launch target"));
        assert!(
            live_started.preview.is_none(),
            "settled grandchild preview must not remain stale: {:?}",
            live_started.preview
        );
        assert!(live_started.result_segments.is_empty());
        let live_json =
            serde_json::to_string(&live_a).expect("serialize live A child view");
        assert!(
            !live_json.contains("B secret answer"),
            "live parent child view leaked nested child body: {live_json}"
        );
        assert!(
            !live_json.contains("B secret partial"),
            "live parent child view retained a stale nested preview: {live_json}"
        );
        assert!(
            !live_json.contains("\"preview\"") && !live_json.contains("\"result_segments\""),
            "cleared display fields must be omitted from live child view: {live_json}"
        );
        assert!(
            !format!("{:?}", live_a).contains("B secret answer"),
            "live debug view leaked nested child body"
        );
        let live_completion = live_a
            .live
            .iter()
            .find_map(|activity| match activity {
                SubagentActivity::ToolCompleted {
                    call_id,
                    content,
                    presentation,
                    ..
                } if call_id == "a-launch" => Some((content, presentation)),
                _ => None,
            })
            .expect("nested launch completion in live child view");
        assert!(
            live_completion.0.is_empty(),
            "reference completion content leaked the bridge body"
        );
        let live_presentation = live_completion
            .1
            .as_ref()
            .expect("live completion retains typed presentation");
        assert_eq!(live_presentation.mode, ToolPresentationMode::Reference);
        assert_eq!(
            live_presentation.status,
            ToolPresentationStatus::Succeeded
        );
        assert_eq!(live_presentation.content, None);
        assert_eq!(live_presentation.preview, None);
        assert!(live_presentation.result_segments.is_empty());
        assert_eq!(
            live_presentation.references,
            vec![ToolReference::Subagent {
                child_agent_id: child_b.clone()
            }]
        );

        release_a_final.open();
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("nested-reference")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);

        let settled_a = harness
            .controller
            .inspect_subagent(&session.session_id, &child_a)
            .await
            .expect("settled nested child inspection")
            .expect("child A exists");
        assert!(!settled_a.summary.running);
        assert!(settled_a.live.is_empty());
        let settled_json =
            serde_json::to_string(&settled_a).expect("serialize settled A child view");
        assert!(
            !settled_json.contains("B secret answer"),
            "settled parent child view leaked nested child body: {settled_json}"
        );
        assert!(
            !settled_json.contains("B secret partial"),
            "settled parent child view retained a stale nested preview: {settled_json}"
        );
        assert!(
            !settled_json.contains("\"preview\"") && !settled_json.contains("\"result_segments\""),
            "settled child view must omit cleared display fields: {settled_json}"
        );
        assert!(
            !format!("{:?}", settled_a).contains("B secret answer"),
            "settled debug view leaked nested child body"
        );
        assert!(
            !format!("{:?}", settled_a).contains("B secret partial"),
            "settled debug view retained a stale nested preview"
        );
        let settled_tool = settled_a
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message
                        .presentation
                        .as_ref()
                        .is_some_and(|presentation| presentation.call_id == "a-launch")
            })
            .expect("settled nested launch tool message");
        assert!(settled_tool.content.is_empty());
        let settled_presentation = settled_tool
            .presentation
            .as_ref()
            .expect("settled tool retains typed presentation");
        assert_eq!(
            settled_presentation.mode,
            ToolPresentationMode::Reference
        );
        assert_eq!(
            settled_presentation.status,
            ToolPresentationStatus::Succeeded
        );
        assert_eq!(
            settled_presentation.execution_id,
            running_launch.execution_id
        );
        assert_eq!(settled_presentation.content, None);
        assert_eq!(settled_presentation.preview, None);
        assert!(settled_presentation.result_segments.is_empty());
        assert_eq!(
            settled_presentation.references,
            vec![ToolReference::Subagent {
                child_agent_id: child_b.clone()
            }]
        );

        let raw_a = store.messages(&session.session_id, &child_a);
        let raw_launch = raw_a
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("a-launch"))
            .expect("persisted child A tool message");
        assert!(
            raw_launch.content.contains("B secret answer"),
            "test setup must retain the canonical bridge body before projection"
        );

        let child_b_view = harness
            .controller
            .inspect_subagent(&session.session_id, &child_b)
            .await
            .expect("nested child B inspection")
            .expect("child B exists");
        let child_b_json =
            serde_json::to_string(&child_b_view).expect("serialize child B view");
        assert!(
            child_b_json.contains("B secret answer"),
            "explicitly opening child B exposes its own content"
        );

        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-03, AGT-API-05, AGT-ACC-28, PROTO-API-06.
#[tokio::test]
async fn resumed_child_live_inspection_retains_prior_history_before_quota_wait_and_late_seed() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let holder_entered = Gate::new();
        let release_holder = Gate::new();
        let resumed_entered = Gate::new();
        let release_resumed = Gate::new();
        let first_child_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let holder_entered = holder_entered.clone();
                let release_holder = release_holder.clone();
                let resumed_entered = resumed_entered.clone();
                let release_resumed = release_resumed.clone();
                move |scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let holder_entered = holder_entered.clone();
                    let release_holder = release_holder.clone();
                    let resumed_entered = resumed_entered.clone();
                    let release_resumed = release_resumed.clone();
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        if context.depth == 0 {
                            if last_is_tool_result(&request) {
                                Ok(common::text_response("parent done"))
                            } else if last_user_content(&request) == "parent task" {
                                Ok(common::tool_response(
                                    "delegate",
                                    vec![common::tool_call(
                                        "delegate-resume",
                                        "delegate",
                                        &[],
                                    )],
                                ))
                            } else {
                                Err(CoreError::Config(format!(
                                    "unexpected root provider request for {}",
                                    context.agent_id.0
                                )))
                            }
                        } else if context.depth == 1 {
                            match last_user_content(&request) {
                                "child first task" => {
                                    Ok(common::text_response("child first answer"))
                                }
                                "holder task" => {
                                    holder_entered.open();
                                    release_holder.wait().await;
                                    Ok(common::text_response("holder answer"))
                                }
                                "resumed child task" => {
                                    resumed_entered.open();
                                    release_resumed.wait().await;
                                    Ok(common::text_response("resumed child answer"))
                                }
                                other => Err(CoreError::Config(format!(
                                    "unexpected child provider request {other:?} for {}",
                                    context.agent_id.0
                                ))),
                            }
                        } else {
                            Err(CoreError::Config(format!(
                                "unexpected provider depth {}",
                                context.depth
                            )))
                        }
                    })
                }
            }),
        );
        let executor = FakeExecutor::new(Arc::new({
            let holder_entered = holder_entered.clone();
            let first_child_id = Arc::clone(&first_child_id);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let holder_entered = holder_entered.clone();
                let first_child_id = Arc::clone(&first_child_id);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let first = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Quota Resume First Child", "child first task", ContextMode::ForkedSnapshot),
                        )
                        .await?;
                    assert_eq!(first.status, TurnCompletionStatus::Completed);
                    let child_id = first.child_agent_id.clone();
                    *first_child_id.lock().unwrap() = Some(child_id.clone());

                    let holder = spawner.run_subagent(
                        &scope,
                        None,
                        subagent_spec("Quota Resume Holder Child", "holder task", ContextMode::Isolated),
                    );
                    let resume = async {
                        holder_entered.wait().await;
                        spawner
                            .resume_subagent(
                                &scope,
                                None,
                                common::direct_resume(
                                    child_id.clone(),
                                    Some("resumed child task"),
                                ),
                            )
                            .await
                    };
                    let (holder_result, resumed_result) = tokio::join!(holder, resume);
                    assert_eq!(
                        holder_result?.status,
                        TurnCompletionStatus::Completed,
                        "quota holder child completes"
                    );
                    let resumed = resumed_result?;
                    assert_eq!(resumed.child_agent_id, child_id);
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);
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
                root.register_service::<dyn rcode_protocol::SessionStore>(as_store(store))
                    .unwrap();
            }
        })
        .await;

        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_messages(
            &session.session_id,
            &root_agent,
            vec![
                DialogMessage::user("earlier parent prompt", 1),
                DialogMessage::assistant("earlier parent answer", Vec::new(), 2),
            ],
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "resume-before-seed", "parent task")
            .await;

        holder_entered.wait().await;
        let child_id = first_child_id
            .lock()
            .unwrap()
            .clone()
            .expect("first child completed before quota contention");

        // Wait for the resumed execution's live display to be published while the only quota
        // permit is held by the blocking sibling, before any resumed model iteration can run.
        let waiting_view = {
            let mut found = None;
            for _ in 0..100_000 {
                let listed = harness
                    .controller
                    .list_subagents(&session.session_id)
                    .await
                    .expect("live child listing while quota is occupied")
                    .expect("child listing is supported");
                if listed.iter().any(|summary| {
                    summary.child_agent_id == child_id
                        && summary.running
                        && summary.task_summary.as_deref() == Some("resumed child task")
                }) {
                    found = Some(
                        harness
                            .controller
                            .inspect_subagent(&session.session_id, &child_id)
                            .await
                            .expect("live resumed child inspection while quota is occupied")
                            .expect("resumed child exists"),
                    );
                    break;
                }
                tokio::task::yield_now().await;
            }
            found.expect("resumed child publishes its running display before quota admission")
        };
        assert!(waiting_view.summary.running);
        assert_eq!(
            waiting_view.summary.task_summary.as_deref(),
            Some("resumed child task")
        );
        assert!(
            !resumed_entered.is_open(),
            "resumed model iteration must wait behind the occupied quota"
        );
        assert!(
            provider
                .requests()
                .iter()
                .all(|request| last_user_content(request) != "resumed child task"),
            "resumed provider must not run before quota admission"
        );
        let waiting_messages = display_contents(&waiting_view.messages);
        assert_eq!(
            waiting_messages,
            vec![
                "earlier parent prompt".to_string(),
                "earlier parent answer".to_string(),
                "parent task".to_string(),
                "child first task".to_string(),
                "child first answer".to_string(),
            ],
            "live resumed child must retain the exact ordered prior history before quota admission"
        );
        assert!(
            waiting_view.live.is_empty(),
            "resumed child has no live activity while its quota wait is held: {:?}",
            waiting_view.live
        );

        release_holder.open();
        resumed_entered.wait().await;
        let running_view = harness
            .controller
            .inspect_subagent(&session.session_id, &child_id)
            .await
            .expect("live resumed child inspection after quota release")
            .expect("resumed child exists");
        assert!(running_view.summary.running);
        let running_messages = display_contents(&running_view.messages);
        let running_live = live_message_contents(&running_view.live);
        assert_eq!(
            running_messages, waiting_messages,
            "late seed must not change the already-seeded prior baseline"
        );
        assert_eq!(
            running_live
                .iter()
                .filter(|content| content.as_str() == "resumed child task")
                .count(),
            1,
            "resumed child task must appear exactly once in live activity: {running_live:?}"
        );
        assert!(
            !running_messages
                .iter()
                .any(|content| content == "resumed child task"),
            "resumed child task must not be duplicated into the seeded baseline: {running_messages:?}"
        );

        release_resumed.open();
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("resume-before-seed")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 5);
        assert_eq!(store.forks().len(), 1, "resume does not fork the child again");
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.lease_releases(), 1);
        assert_eq!(store.active_lease_count(), 0);

        let settled = harness
            .controller
            .inspect_subagent(&session.session_id, &child_id)
            .await
            .expect("settled resumed child inspection")
            .expect("resumed child exists");
        assert!(!settled.summary.running);
        assert!(settled.live.is_empty());
        let settled_contents = display_contents(&settled.messages);
        for expected in [
            "earlier parent prompt",
            "earlier parent answer",
            "parent task",
            "child first task",
            "child first answer",
            "resumed child task",
            "resumed child answer",
        ] {
            assert_eq!(
                settled_contents
                    .iter()
                    .filter(|content| content.as_str() == expected)
                    .count(),
                1,
                "settled resumed child display omitted or duplicated {expected:?}: {settled_contents:?}"
            );
        }

        harness.stop().await;
    })
    .await;
}
