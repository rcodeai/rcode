//! `AGT-API-03`, `AGT-API-05`, and `PROTO-API-06`: live and settled child inspection through the real session controller.

mod common;

use common::{
    as_executor, as_provider, as_store, subagent_spec, within, FakeExecutor,
    FakeProvider, Gate, Harness, MemoryStore,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, AgentId, ContextMode, DialogMessage, LlmRequest, LlmResponse, Role,
    SubagentActivity, SubagentSpawner, ToolCallRequest, ToolCallResult, TurnCompletionStatus,
    TurnId,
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
                    let mut child_spec =
                        subagent_spec("child task", ContextMode::ForkedSnapshot);
                    child_spec.name = Some("Active child title".to_string());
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
                            let mut first_spec = subagent_spec(
                                "child first task",
                                ContextMode::ForkedSnapshot,
                            );
                            first_spec.name = Some("Original child title".to_string());
                            let first = spawner
                                .run_subagent(&scope, None, first_spec)
                                .await?;
                            let mut resume = subagent_spec(
                                "resumed child task",
                                ContextMode::ForkedSnapshot,
                            );
                            resume.name = Some("Replacement child title".to_string());
                            resume.resume_agent_id = Some(first.child_agent_id.clone());
                            let resumed = spawner.run_subagent(&scope, None, resume).await?;
                            assert_eq!(resumed.child_agent_id, first.child_agent_id);
                        }
                        1 => {
                            let mut nested_spec =
                                subagent_spec("nested task", ContextMode::ForkedSnapshot);
                            nested_spec.name = Some(" \t ".to_string());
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
        assert_eq!(nested.title, None, "blank names do not infer titles from tasks");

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
        assert_eq!(nested_view.summary.title, None);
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
