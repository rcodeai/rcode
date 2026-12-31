//! End-to-end session-scoped private tool result grants for root turns and child admissions
//! (`PROTO-API-16`, `AGT-API-05`, `AGT-API-07`).

mod common;

use common::{
    as_executor, as_provider, subagent_spec, text_response, tool_call, tool_response, within,
    FakeExecutor, FakeProvider, Harness, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, ContextMode, LlmRequest, LlmResponse, PrivateResultAccess, Role, SubagentSpawner,
    ToolCallRequest, ToolCallResult, TurnCompletionStatus, TurnId,
};
use std::sync::{Arc, Mutex};

fn last_is_tool_result(request: &LlmRequest) -> bool {
    request
        .messages
        .last()
        .map(|message| message.role == Role::Tool)
        .unwrap_or(false)
}

#[derive(Default)]
struct Observed {
    root_access: Option<Arc<dyn PrivateResultAccess>>,
    root_scope: Option<Scope>,
    root_id: Option<String>,
    root_agent_id: Option<rcode_protocol::AgentId>,
    child_access: Option<Arc<dyn PrivateResultAccess>>,
    child_scope: Option<Scope>,
    child_id: Option<String>,
    child_agent_id: Option<rcode_protocol::AgentId>,
}

fn result_for(call: &ToolCallRequest, output: &str) -> ToolCallResult {
    ToolCallResult {
        call_id: call.id.clone(),
        name: call.name.clone(),
        output: output.to_string(),
        is_error: false,
        truncated: false,
        images: Vec::new(),
    }
}

#[tokio::test]
async fn root_and_child_grants_share_session_results_and_revoke_with_their_executions() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    if last_is_tool_result(&request) {
                        let text = if request
                            .messages
                            .iter()
                            .any(|message| message.role == Role::User && message.content == "child task")
                        {
                            "child done"
                        } else {
                            "root done"
                        };
                        Ok(text_response(text))
                    } else {
                        Ok(tool_response(
                            "capturing",
                            vec![tool_call("capture-call", "capture", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let observed = Arc::new(Mutex::new(Observed::default()));
        let executor_observed = Arc::clone(&observed);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let observed = Arc::clone(&executor_observed);
                Box::pin(async move {
                let call = calls
                    .first()
                    .cloned()
                    .ok_or_else(|| CoreError::Config("missing capture call".to_string()))?;
                let context: rcode_protocol::AgentContextState = scope
                    .get_inherited(&keys::AGENT_CONTEXT)?
                    .ok_or_else(|| CoreError::Config("missing agent context".to_string()))?;
                let access: Arc<dyn PrivateResultAccess> = scope
                    .get_inherited(&keys::PRIVATE_RESULTS)?
                    .ok_or_else(|| CoreError::Config("missing private result grant".to_string()))?;
                if context.depth == 0 {
                    let root_id = access
                        .capture(&scope, "capture", "root payload".to_string(), true)
                        .await?;
                    let recalled = access.recall(&scope, &root_id).await?;
                    assert_eq!(recalled.text, "root payload");
                    assert_eq!(recalled.agent_id, context.agent_id);
                    {
                        let mut observed = observed.lock().unwrap();
                        observed.root_access = Some(Arc::clone(&access));
                        observed.root_scope = Some(scope.clone());
                        observed.root_id = Some(root_id.clone());
                        observed.root_agent_id = Some(context.agent_id.clone());
                    }
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let child_result = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Private Child", "child task", ContextMode::Isolated),
                        )
                        .await?;
                    assert_eq!(child_result.status, TurnCompletionStatus::Completed);
                    let (child_id, child_agent_id) = {
                        let observed = observed.lock().unwrap();
                        (
                            observed.child_id.clone().expect("child captured its result"),
                            observed
                                .child_agent_id
                                .clone()
                                .expect("child identity observed"),
                        )
                    };
                    assert_ne!(child_agent_id, context.agent_id);
                    let child_recalled = access.recall(&scope, &child_id).await?;
                    assert_eq!(child_recalled.text, "child payload");
                    assert_eq!(child_recalled.agent_id, child_agent_id);
                    assert_eq!(child_recalled.execution_id, None);
                    Ok(vec![result_for(&call, "root tool ok")])
                } else {
                    let child_id = access
                        .capture(&scope, "capture", "child payload".to_string(), true)
                        .await?;
                    let recalled = access.recall(&scope, &child_id).await?;
                    assert_eq!(recalled.text, "child payload");
                    assert_eq!(recalled.agent_id, context.agent_id);
                    let (root_id, root_agent_id) = {
                        let observed = observed.lock().unwrap();
                        (observed.root_id.clone(), observed.root_agent_id.clone())
                    };
                    let root_id = root_id.expect("root captured its result");
                    let root_agent_id = root_agent_id.expect("root identity observed");
                    let parent_recalled = access.recall(&scope, &root_id).await?;
                    assert_eq!(parent_recalled.text, "root payload");
                    assert_eq!(parent_recalled.agent_id, root_agent_id);
                    assert_eq!(parent_recalled.execution_id, None);
                    {
                        let mut observed = observed.lock().unwrap();
                        observed.child_access = Some(Arc::clone(&access));
                        observed.child_scope = Some(scope.clone());
                        observed.child_id = Some(child_id);
                        observed.child_agent_id = Some(context.agent_id.clone());
                    }
                    Ok(vec![result_for(&call, "child tool ok")])
                }
            })
        }));
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&rcode_protocol::topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "private-results", "please capture")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("private-results")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("root done"));

        let (root_access, root_scope, root_id) = {
            let mut observed = observed.lock().unwrap();
            (
                observed.root_access.take().expect("root grant observed"),
                observed.root_scope.take().expect("root scope observed"),
                observed.root_id.take().expect("root result captured"),
            )
        };
        assert!(!root_id.is_empty());
        let (child_access, child_scope, child_id) = {
            let mut observed = observed.lock().unwrap();
            (
                observed.child_access.take().expect("child grant observed"),
                observed.child_scope.take().expect("child scope observed"),
                observed.child_id.take().expect("child result captured"),
            )
        };
        assert_ne!(root_id, child_id);
        let mut root_revoked = false;
        for _ in 0..1_000 {
            if matches!(
                root_access.recall(&root_scope, &root_id).await,
                Err(CoreError::Cancelled)
            ) {
                root_revoked = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(root_revoked, "root turn grant revokes after turn completion");
        assert!(matches!(
            root_access
                .capture(&root_scope, "capture", "after".to_string(), true)
                .await,
            Err(CoreError::Cancelled)
        ));
        assert!(matches!(
            child_access.recall(&child_scope, &child_id).await,
            Err(CoreError::Cancelled)
        ));
        assert!(matches!(
            child_access
                .capture(&child_scope, "capture", "after".to_string(), true)
                .await,
            Err(CoreError::Cancelled)
        ));
        harness.stop().await;
    })
    .await;
}

#[derive(Default)]
struct CrossSessionObserved {
    first: Option<(rcode_protocol::SessionId, String)>,
    denied: bool,
}

#[tokio::test]
async fn unrelated_session_cannot_recall_private_results() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    if last_is_tool_result(&request) {
                        Ok(text_response("done"))
                    } else {
                        Ok(tool_response(
                            "capturing",
                            vec![tool_call("capture-call", "capture", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let observed = Arc::new(Mutex::new(CrossSessionObserved::default()));
        let executor_observed = Arc::clone(&observed);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let observed = Arc::clone(&executor_observed);
                Box::pin(async move {
                    let call = calls
                        .first()
                        .cloned()
                        .ok_or_else(|| CoreError::Config("missing capture call".to_string()))?;
                    let context: rcode_protocol::AgentContextState = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .ok_or_else(|| CoreError::Config("missing agent context".to_string()))?;
                    let access: Arc<dyn PrivateResultAccess> = scope
                        .get_inherited(&keys::PRIVATE_RESULTS)?
                        .ok_or_else(|| {
                            CoreError::Config("missing private result grant".to_string())
                        })?;
                    let first = observed.lock().unwrap().first.clone();
                    match first {
                        None => {
                            let id = access
                                .capture(&scope, "capture", "first session payload".to_string(), true)
                                .await?;
                            observed.lock().unwrap().first = Some((context.session_id, id));
                            Ok(vec![result_for(&call, "captured")])
                        }
                        Some((first_session, first_id)) => {
                            assert_ne!(context.session_id, first_session);
                            assert!(
                                access.recall(&scope, &first_id).await.is_err(),
                                "an unrelated session cannot recall this private result"
                            );
                            let own_id = access
                                .capture(&scope, "capture", "second session payload".to_string(), true)
                                .await?;
                            assert_eq!(
                                access.recall(&scope, &own_id).await?.text,
                                "second session payload"
                            );
                            observed.lock().unwrap().denied = true;
                            Ok(vec![result_for(&call, "denied")])
                        }
                    }
                })
            },
        ));
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let first_session = harness.create_session().await;
        let second_session = harness.create_session().await;
        let mut completed = harness.subscribe(&rcode_protocol::topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&first_session.session_id, "first-session", "first")
            .await;
        let first_done =
            Harness::next_completion(&mut completed, &TurnId::new("first-session")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        harness
            .submit(&second_session.session_id, "second-session", "second")
            .await;
        let second_done =
            Harness::next_completion(&mut completed, &TurnId::new("second-session")).await;
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        let observed = observed.lock().unwrap();
        assert!(observed.first.is_some());
        assert!(observed.denied);
        drop(observed);
        harness.stop().await;
    })
    .await;
}
