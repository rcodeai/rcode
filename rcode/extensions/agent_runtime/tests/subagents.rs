//! `AGT-API-05`, `AGT-ACC-03`, `AGT-EXC-05`: hierarchical subagents, context modes, quotas,
//! monotonic tool narrowing, workspace-policy derivation, and hook gates.

mod common;

use common::{
    as_executor, as_provider, as_store, config_document, subagent_spec, within, FakeExecutor,
    FakeProvider, Gate, Harness, MemoryStore, Respond,
};
use rcode_agent_runtime::{AgentRoleConfig, AgentRuntimeConfig, RoleScope};
use rcode_core::{
    BoxFuture, ConfigReloadStatus, CoreError, CoreResult, HookOutcome, Scope,
};
use rcode_protocol::{
    hooks, keys, topics, ActivityStatus, AgentId, ArtifactEntry, BgTaskDelays, BgTaskInvocation,
    BgTaskMode, BgTaskOptions, BgTaskOwner, BgTaskPolicy, ChildConversation, ContextMode,
    DialogMessage, LlmRequest, LlmRequestHookPayload, LlmResponse, MessageAppendReceipt,
    ModelFieldPatch, ModelSpec, Role, SessionId, SessionLease, SessionMeta,
    SessionModelPatch, SessionPromptCache, SessionStore, StoreDeleteOutcome,
    StoreModelPatchOutcome, SubagentResult, SubagentResultHookPayload, SubagentResume,
    SubagentSpawnHookPayload, SubagentSpawner, ThinkingLevel, TokenMeasurements,
    Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolExecutor, ToolPresentation,
    ToolPresentationHandle, ToolPresentationStatus, TurnCompletionStatus, TurnMetricsRecord,
    TurnMetricsSummary, OperationSource, TurnSubmittedEvent,
    TurnDisplayAnchorKind, TurnId, WorkspacePolicy, FileAction, FileOperation, FilePolicy,
    FileRule, ShellAction, ShellMatch,
    ShellOperationKind, ShellPolicy, ShellRule, TURN_DISPLAY_ANCHOR_KEY,
    run_bgtask_factory,
};
use async_trait::async_trait;
use futures_util::FutureExt;
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn rewrite_subagent_result_id<'a>(
    _scope: &'a Scope,
    payload: &'a mut SubagentResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.child_agent_id = AgentId::new("hook-rewritten-child");
        Ok(HookOutcome::Continue)
    })
}

fn short_circuit_child_llm<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        let context = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .expect("agent context");
        if context.depth > 0 {
            let mut response = common::text_response("short-circuited child reply");
            response.usage.measured = TokenMeasurements {
                input_tokens: Some(89),
                output_tokens: Some(34),
                cache_read_input_tokens: None,
                cache_write_input_tokens: None,
            };
            payload.short_circuit_response = Some(response);
            Ok(HookOutcome::ShortCircuit)
        } else {
            Ok(HookOutcome::Continue)
        }
    })
}


fn last_user_content(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}
fn turn_display_anchor(message: &DialogMessage) -> rcode_protocol::TurnDisplayAnchor {
    serde_json::from_value(
        message
            .extra
            .get(TURN_DISPLAY_ANCHOR_KEY)
            .expect("runtime display anchor persisted")
            .clone(),
    )
    .expect("valid runtime display anchor")
}

fn has_tool_result(request: &LlmRequest) -> bool {
    request
        .messages
        .iter()
        .any(|message| message.role == Role::Tool)
}

/// Distinguishes the current iteration's tool continuation from historical tool results.
fn last_is_tool_result(request: &LlmRequest) -> bool {
    request
        .messages
        .last()
        .map(|message| message.role == Role::Tool)
        .unwrap_or(false)
}

fn has_user_content(request: &LlmRequest, expected: &str) -> bool {
    request
        .messages
        .iter()
        .any(|message| message.role == Role::User && message.content == expected)
}
fn older_completed_batch_history() -> Vec<DialogMessage> {
    let calls = vec![
        common::tool_call("older-call-a", "older-tool-a", &[]),
        common::tool_call("older-call-b", "older-tool-b", &[]),
    ];
    let mut assistant = DialogMessage::assistant("older batch", calls.clone(), 2);
    assistant.extra.insert(
        "opaque_provider_metadata".to_string(),
        serde_json::json!({"vendor": {"sequence": [1, {"kind": "untouched"}]}}),
    );
    let mut messages = vec![DialogMessage::user("older parent task", 1), assistant];
    messages.extend(
        common::ok_results(&calls)
            .iter()
            .map(|result| DialogMessage::tool_result(result, 3)),
    );
    messages.push(DialogMessage::assistant("older batch settled", Vec::new(), 4));
    messages
}

struct OpenGateOnDrop(Gate);

impl Drop for OpenGateOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// Builds a shell policy that allows one external command under an otherwise denying policy.
fn shell_policy(allowed_command: &str) -> ShellPolicy {
    ShellPolicy {
        load_profile: false,
        load_bashrc: false,
        default_action: ShellAction::Deny,
        execute_policy: vec![ShellRule {
            kind: ShellOperationKind::External,
            target: allowed_command.to_string(),
            args: None,
            match_mode: ShellMatch::Exact,
            action: ShellAction::Allow,
        }],
    }
}

/// Builds a deterministic workspace policy rooted under a strict ancestor boundary.
fn policy(ancestor: &str, root: &str, shell: ShellPolicy) -> WorkspacePolicy {
    WorkspacePolicy {
        ancestor_roots: Arc::from(vec![PathBuf::from(ancestor)]),
        base_directory: None,
        workspace_root: PathBuf::from(root),
        default_timeout_ms: 5_000,
        max_output_chars: 4_096,
        shell,
        files: FilePolicy::default(),
        virtual_files: Default::default(),
    }
}

type SpawnOutcomes = Arc<Mutex<Vec<CoreResult<SubagentResult>>>>;

fn delegate_executor(
    outcomes: SpawnOutcomes,
    name: &'static str,
    task: &'static str,
    mode: ContextMode,
    allowed_tools: Option<Vec<String>>,
) -> Arc<FakeExecutor> {
    FakeExecutor::new(Arc::new(
        move |scope: Scope,
              _batch_id: String,
              calls: Vec<ToolCallRequest>|
              -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
            let outcomes = Arc::clone(&outcomes);
            let allowed_tools = allowed_tools.clone();
            Box::pin(async move {
                let spawner = scope
                    .require_service::<dyn SubagentSpawner>()
                    .expect("subagent spawner service");
                let mut spec = subagent_spec(name, task, mode);
                spec.allowed_tools = allowed_tools;
                let outcome = spawner.run_subagent(&scope, None, spec).await;
                outcomes.lock().unwrap().push(outcome);
                Ok(common::ok_results(&calls))
            })
        },
    ))
}

fn role_delegate_executor(
    outcomes: SpawnOutcomes,
    name: &'static str,
    task: &'static str,
    role: &'static str,
    mode: ContextMode,
    allowed_tools: Option<Vec<String>>,
) -> Arc<FakeExecutor> {
    FakeExecutor::new(Arc::new(
        move |scope: Scope,
              _batch_id: String,
              calls: Vec<ToolCallRequest>|
              -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
            let outcomes = Arc::clone(&outcomes);
            let allowed_tools = allowed_tools.clone();
            Box::pin(async move {
                if calls.iter().any(|call| call.name == "delegate") {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("subagent spawner service");
                    let mut spec = subagent_spec(name, task, mode);
                    spec.role = Some(role.to_string());
                    spec.allowed_tools = allowed_tools;
                    let outcome = spawner.run_subagent(&scope, None, spec).await;
                    outcomes.lock().unwrap().push(outcome);
                }
                Ok(common::ok_results(&calls))
            })
        },
    ))
}

#[tokio::test]
async fn trusted_session_skill_policy_is_inherited_by_nested_and_resumed_children() {
    within(async {
        use rcode_skills_contract::{keys as skill_keys, SkillId, SkillScopePolicy};

        let allowed = SkillId::new("allowed").unwrap();
        let denied = SkillId::new("denied").unwrap();
        let outside = SkillId::new("outside").unwrap();
        let policy = SkillScopePolicy {
            allowed_ids: Some([allowed.clone(), denied.clone()].into_iter().collect()),
            denied_ids: [denied.clone()].into_iter().collect(),
            allow_hidden_activation: true,
        };

        for expected in [Some(policy.clone()), None] {
            let config = AgentRuntimeConfig {
                default_provider: "fake".to_string(),
                stream_responses: false,
                ..AgentRuntimeConfig::default()
            };
            let provider = FakeProvider::new("fake", Arc::new(|scope, request, _| {
                Box::pin(async move {
                    let context = scope.get_inherited(&keys::AGENT_CONTEXT)?.unwrap();
                    let task = last_user_content(&request);
                    if last_is_tool_result(&request) {
                        Ok(common::text_response("done"))
                    } else if context.depth == 0 || task == "child" {
                        Ok(common::tool_response(
                            "delegate",
                            vec![common::tool_call("delegate", "delegate", &[])],
                        ))
                    } else {
                        Ok(common::text_response("done"))
                    }
                })
            }));
            let executor = FakeExecutor::new(Arc::new(|scope, _, calls| {
                Box::pin(async move {
                    let context = scope.get_inherited(&keys::AGENT_CONTEXT)?.unwrap();
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    if context.depth == 0 {
                        let first = spawner.run_subagent(
                            &scope, None, subagent_spec("Child", "child", ContextMode::Isolated),
                        ).await?;
                        assert_eq!(first.status, TurnCompletionStatus::Completed);
                        let resumed = spawner.resume_subagent(
                            &scope, None, common::direct_resume(first.child_agent_id.clone(), Some("resumed")),
                        ).await?;
                        assert_eq!(resumed.status, TurnCompletionStatus::Completed);
                        assert_eq!(resumed.child_agent_id, first.child_agent_id);
                    } else {
                        let nested = spawner.run_subagent(
                            &scope, None, subagent_spec("Grandchild", "grandchild", ContextMode::Isolated),
                        ).await?;
                        assert_eq!(nested.status, TurnCompletionStatus::Completed);
                    }
                    Ok(common::ok_results(&calls))
                })
            }));
            let setup_policy = expected.clone();
            let harness = Harness::start(&config, {
                let provider = Arc::clone(&provider);
                let executor = Arc::clone(&executor);
                move |root, providers, _| {
                    if let Some(policy) = setup_policy {
                        root.set_local(&skill_keys::SKILLS_SCOPE_POLICY, policy);
                    }
                    providers.declare_provider(as_provider(provider));
                    root.register_service::<dyn ToolExecutor>(as_executor(executor)).unwrap();
                }
            }).await;
            let session = harness.create_session().await;
            let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
            harness.submit(&session.session_id, "skill-inheritance", "root").await;
            let done = Harness::next_completion(&mut completed, &TurnId::new("skill-inheritance")).await;
            assert_eq!(done.status, TurnCompletionStatus::Completed);

            let mut seen = Vec::new();
            let mut root_tools = None;
            for (scope, request) in provider.scopes().into_iter().zip(provider.requests()) {
                let context = scope.get_inherited(&keys::AGENT_CONTEXT).unwrap().unwrap();
                let inherited = scope.get_inherited(&skill_keys::SKILLS_SCOPE_POLICY).unwrap();
                assert_eq!(inherited, expected);
                if let Some(policy) = inherited {
                    assert!(policy.permits(&allowed, true));
                    assert!(!policy.permits(&denied, false));
                    assert!(!policy.permits(&outside, false));
                }
                if context.depth == 0 {
                    root_tools = Some(context.allowed_tools.clone());
                } else {
                    assert_eq!(Some(context.allowed_tools.clone()), root_tools);
                    seen.push((context.depth, last_user_content(&request)));
                }
            }
            assert!(seen.contains(&(1, "child".to_string())));
            assert!(seen.contains(&(2, "grandchild".to_string())));
            assert!(seen.contains(&(1, "resumed".to_string())));
            harness.stop().await;
        }
    }).await;
}

#[tokio::test]
async fn child_context_blob_isolation_and_reattached_resume() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let children = Arc::new(Mutex::new(Vec::<AgentId>::new()));
        let seen_children = Arc::clone(&children);
        let responder: Respond = Arc::new(move |scope, request, _index| {
            let children = Arc::clone(&seen_children);
            Box::pin(async move {
                let agent = scope.get_inherited(&keys::AGENT_CONTEXT)?.unwrap();
                if agent.depth > 0 {
                    let runtime = scope.require_service::<dyn rcode_protocol::ContextRuntime>()?;
                    let parent = agent.parent_agent_id.as_ref().unwrap();
                    assert!(runtime.open(&scope, &agent.session_id, parent).await.is_err());
                    let execution = runtime.open(&scope, &agent.session_id, &agent.agent_id).await?;
                    let parent_blob = execution.lease().load_agent_blob(parent, "phase2").await?.unwrap();
                    assert_eq!(parent_blob.payload, b"parent");
                    let task = last_user_content(&request);
                    let known_children = children.lock().unwrap().clone();
                    if task == "resume child" {
                        assert_eq!(agent.agent_id, known_children[0]);
                        let original = execution.lease().load_agent_blob(&agent.agent_id, "phase2").await?.unwrap();
                        assert_eq!(original.payload, b"first child");
                        let sibling = execution.lease().load_agent_blob(&known_children[1], "phase2").await?.unwrap();
                        assert_eq!(sibling.payload, b"second child");
                        let blob = rcode_protocol::AgentBlob { version: 1, revision: 2, payload: b"resumed child".to_vec() };
                        assert!(execution.save_agent_blob("phase2", Some(1), blob).await?);
                    } else {
                        if let Some(sibling) = known_children.first() {
                            let sibling_blob = execution.lease().load_agent_blob(sibling, "phase2").await?.unwrap();
                            assert_eq!(sibling_blob.payload, b"first child");
                        }
                        let blob = rcode_protocol::AgentBlob { version: 1, revision: 1, payload: task.into_bytes() };
                        assert!(execution.save_agent_blob("phase2", None, blob).await?);
                        children.lock().unwrap().push(agent.agent_id.clone());
                    }
                    execution.close().await?;
                    Ok(common::text_response("child done"))
                } else if last_is_tool_result(&request) {
                    Ok(common::text_response("parent done"))
                } else {
                    let tool = if last_user_content(&request) == "resume parent" { "resume" } else { "delegate" };
                    Ok(common::tool_response("delegate", vec![common::tool_call("c1", tool, &[])]))
                }
            })
        });
        let provider = FakeProvider::new("fake", responder);
        let resume_children = Arc::clone(&children);
        let executor = FakeExecutor::new(Arc::new(move |scope, _, calls| {
            let children = Arc::clone(&resume_children);
            Box::pin(async move {
                let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                if calls.iter().any(|call| call.name == "resume") {
                    let child = children.lock().unwrap()[0].clone();
                    let result = spawner.resume_subagent(&scope, None, common::direct_resume(child.clone(), Some("resume child"))).await?;
                    assert_eq!(result.child_agent_id, child);
                    assert_eq!(result.status, TurnCompletionStatus::Completed);
                } else {
                    for task in ["first child", "second child"] {
                        let result = spawner.run_subagent(&scope, None, subagent_spec(task, task, ContextMode::Isolated)).await?;
                        assert_eq!(result.status, TurnCompletionStatus::Completed);
                    }
                }
                Ok(common::ok_results(&calls))
            })
        }));
        let harness = Harness::start(&config, |root, providers, _| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor))).unwrap();
        }).await;
        let session = harness.create_session().await;
        let parent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let runtime = harness.root.require_service::<dyn rcode_protocol::ContextRuntime>().unwrap();
        let execution = runtime.open(&harness.root, &session.session_id, &parent).await.unwrap();
        let parent_blob = rcode_protocol::AgentBlob { version: 1, revision: 1, payload: b"parent".to_vec() };
        assert!(execution.save_agent_blob("phase2", None, parent_blob.clone()).await.unwrap());
        execution.close().await.unwrap();

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "phase2-child", "parent task").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("phase2-child")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        let children = children.lock().unwrap().clone();
        assert_eq!(children.len(), 2);
        let execution = runtime.open(&harness.root, &session.session_id, &parent).await.unwrap();
        assert_eq!(execution.lease().load_agent_blob(&parent, "phase2").await.unwrap(), Some(parent_blob.clone()));
        for (child, expected) in children.iter().zip([b"first child".as_slice(), b"second child".as_slice()]) {
            assert_eq!(execution.lease().load_agent_blob(child, "phase2").await.unwrap().unwrap().payload, expected);
        }
        execution.close().await.unwrap();
        harness.controller.close_session(common::operation_context(), &session.session_id, "reattach child context".to_string()).await.unwrap();
        harness.controller.attach_session(common::operation_context(), &session.session_id).await.unwrap();
        let execution = runtime.open(&harness.root, &session.session_id, &parent).await.unwrap();
        assert_eq!(execution.lease().load_agent_blob(&parent, "phase2").await.unwrap(), Some(parent_blob.clone()));
        for (child, expected) in children.iter().zip([b"first child".as_slice(), b"second child".as_slice()]) {
            assert!(execution.lease().load_child_conversation(child).await.unwrap().is_some());
            assert_eq!(execution.lease().load_agent_blob(child, "phase2").await.unwrap().unwrap().payload, expected);
        }
        execution.close().await.unwrap();
        harness.submit(&session.session_id, "resume-child", "resume parent").await;
        let resumed = Harness::next_completion(&mut completed, &TurnId::new("resume-child")).await;
        assert_eq!(resumed.status, TurnCompletionStatus::Completed);
        let execution = runtime.open(&harness.root, &session.session_id, &parent).await.unwrap();
        assert_eq!(execution.lease().load_agent_blob(&parent, "phase2").await.unwrap(), Some(parent_blob));
        let child_blob = execution.lease().load_agent_blob(&children[0], "phase2").await.unwrap().unwrap();
        assert_eq!(child_blob.revision, 2);
        assert_eq!(child_blob.payload, b"resumed child");
        let sibling_blob = execution.lease().load_agent_blob(&children[1], "phase2").await.unwrap().unwrap();
        assert_eq!(sibling_blob.revision, 1);
        assert_eq!(sibling_blob.payload, b"second child");
        execution.close().await.unwrap();
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn isolated_subagent_gets_fresh_history_and_emits_tree_events() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let (mut response, measured) = if has_user_content(&request, "sub task") {
                    (
                        common::text_response("sub answer"),
                        rcode_protocol::TokenMeasurements {
                            input_tokens: Some(7),
                            output_tokens: Some(3),
                            cache_read_input_tokens: None,
                            cache_write_input_tokens: None,
                        },
                    )
                } else if has_tool_result(&request) {
                    (
                        common::text_response("parent done"),
                        rcode_protocol::TokenMeasurements {
                            input_tokens: Some(11),
                            output_tokens: Some(5),
                            cache_read_input_tokens: None,
                            cache_write_input_tokens: None,
                        },
                    )
                } else {
                    (
                        common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ),
                        rcode_protocol::TokenMeasurements {
                            input_tokens: Some(2),
                            output_tokens: Some(1),
                            cache_read_input_tokens: None,
                            cache_write_input_tokens: None,
                        },
                    )
                };
                response.usage.measured = measured;
                Box::pin(async move { Ok(response) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        store.fail_metric_records("metrics journal unavailable");
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Isolated Child",
            "sub task",
            ContextMode::Isolated,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.hooks()
                .register(
                    &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                    0,
                    rewrite_subagent_result_id,
                )
                .unwrap();
        })
        .await;
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut subagent_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);
        let mut submitted = harness.subscribe(&topics::SESSION_TURN_SUBMITTED);
        let mut started = harness.subscribe(&topics::SESSION_TURN_STARTED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let meta = harness.create_session().await;
        let create_activity = activity.recv().await.expect("session creation completion");
        assert_eq!(create_activity.payload.kind, "session.create");
        assert_eq!(create_activity.payload.status, ActivityStatus::Succeeded);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let operation_id = common::operation_id();
        harness
            .submit_with_operation_id(
                &meta.session_id,
                "tree",
                "parent ask",
                Some(operation_id.clone()),
            )
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("tree")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.operation_id, Some(operation_id.clone()));
        let submitted_event = submitted.recv().await.expect("submitted event");
        assert_eq!(
            submitted_event.payload.operation_id,
            Some(operation_id.clone())
        );
        let started_event = started.recv().await.expect("started event");
        assert_eq!(
            started_event.payload.operation_id,
            Some(operation_id.clone())
        );
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        let root_metrics = done.turn_metrics.as_ref().expect("root live metrics");
        assert_eq!(root_metrics.record.totals.completed_responses, 2);
        assert_eq!(root_metrics.record.totals.input_tokens.known_sum, 13);
        assert_eq!(root_metrics.record.totals.output_tokens.known_sum, 6);
        assert_eq!(root_metrics.total_tokens, Some(19));

        let spawned_event = spawned.recv().await.expect("spawned event");
        assert_eq!(spawned_event.payload.session_id, meta.session_id);
        assert_eq!(spawned_event.payload.depth, 1);
        assert_eq!(spawned_event.payload.context_mode, ContextMode::Isolated);
        assert_eq!(spawned_event.payload.task_summary, "sub task");
        assert_eq!(
            spawned_event.payload.operation_id,
            Some(operation_id.clone())
        );
        let child_id = spawned_event.payload.child_agent_id.clone();

        let completed_event = subagent_completed.recv().await.expect("completed event");
        assert_eq!(completed_event.payload.child_agent_id, child_id);
        assert_eq!(completed_event.payload.status, TurnCompletionStatus::Completed);
        assert_eq!(completed_event.payload.output, "sub answer");
        assert_eq!(
            completed_event.payload.operation_id,
            Some(operation_id.clone())
        );
        let activity_event = activity.recv().await.expect("root activity completion");
        assert_eq!(activity_event.payload.kind, "turn.submit");
        assert_eq!(activity_event.payload.status, ActivityStatus::Succeeded);
        assert_eq!(activity_event.payload.operation_id, operation_id);
        tokio::select! {
            biased;
            _ = activity.recv() => panic!("nested subagent emitted a second activity completion"),
            _ = tokio::task::yield_now() => {}
        }
        let child_metrics = completed_event
            .payload
            .turn_metrics
            .as_ref()
            .expect("child live metrics");
        assert_eq!(child_metrics.record.agent_id, child_id);
        assert_eq!(
            child_metrics.record.parent_record_id.as_deref(),
            Some(root_metrics.record.record_id.as_str())
        );
        assert_eq!(child_metrics.record.totals.completed_responses, 1);
        assert_eq!(child_metrics.record.totals.input_tokens.known_sum, 7);
        assert_eq!(child_metrics.record.totals.output_tokens.known_sum, 3);
        assert_eq!(child_metrics.total_tokens, Some(10));
        assert!(
            store.turn_metrics(&meta.session_id).is_empty(),
            "the child live view must survive the failed journal append"
        );

        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        let result = outcomes[0]
            .as_ref()
            .expect("delegated subagent must succeed");
        assert_eq!(result.child_agent_id, child_id);
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(result.output, "sub answer");

        let parent_scope = provider.scope(0);
        let child_scope = provider.scope(1);
        let parent_context = parent_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        let child_context = child_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        assert_eq!(child_context.depth, 1);
        assert_eq!(child_context.agent_id, child_id);
        assert_eq!(
            child_context.parent_agent_id.as_ref(),
            Some(&parent_context.agent_id)
        );
        assert_eq!(child_context.context_mode, ContextMode::Isolated);
        assert_eq!(child_context.allowed_tools, None);

        let child_request = provider.request(1);
        let child_contents: Vec<&str> = child_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(child_contents, vec!["sub task"]);

        let entries = store.session_messages(&meta.session_id);
        let child_entry = entries
            .iter()
            .find(|(agent, _)| agent == &child_id)
            .expect("child history");
        assert_eq!(child_entry.1[0].content, "sub task");
        assert_eq!(child_entry.1[1].content, "sub answer");
        let parent_entry = entries
            .iter()
            .find(|(agent, _)| agent == &parent_context.agent_id)
            .expect("parent history");
        assert!(!parent_entry
            .1
            .iter()
            .any(|message| message.content == "sub answer"));
        let parent_input = parent_entry
            .1
            .iter()
            .find(|message| message.role == Role::User && message.content == "parent ask")
            .expect("root input history");
        let parent_input_anchor = turn_display_anchor(parent_input);
        assert_eq!(parent_input_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(
            parent_input_anchor.record_id,
            root_metrics.record.record_id
        );
        assert_eq!(
            parent_input_anchor.root_record_id,
            root_metrics.record.record_id
        );
        assert_eq!(parent_input_anchor.parent_record_id, None);
        let parent_reply = parent_entry
            .1
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "parent done")
            .expect("root accepted final reply");
        let parent_reply_anchor = turn_display_anchor(parent_reply);
        assert_eq!(parent_reply_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(parent_reply_anchor.record_id, root_metrics.record.record_id);
        assert_eq!(parent_reply_anchor.root_reply_ordinal, None);
        let child_input = child_entry
            .1
            .iter()
            .find(|message| message.role == Role::User && message.content == "sub task")
            .expect("child input history");
        let child_input_anchor = turn_display_anchor(child_input);
        assert_eq!(child_input_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(child_input_anchor.record_id, child_metrics.record.record_id);
        assert_eq!(child_input_anchor.root_record_id, root_metrics.record.record_id);
        assert_eq!(
            child_input_anchor.parent_record_id.as_deref(),
            Some(root_metrics.record.record_id.as_str())
        );
        assert_eq!(
            child_input_anchor.parent_agent_id.as_ref(),
            Some(&parent_context.agent_id)
        );
        let child_reply = child_entry
            .1
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "sub answer")
            .expect("child accepted final reply");
        let child_reply_anchor = turn_display_anchor(child_reply);
        assert_eq!(child_reply_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(child_reply_anchor.record_id, child_metrics.record.record_id);
        assert_eq!(child_reply_anchor.root_record_id, root_metrics.record.record_id);
        assert_eq!(
            child_reply_anchor.parent_record_id.as_deref(),
            Some(root_metrics.record.record_id.as_str())
        );
        assert_eq!(child_reply_anchor.root_reply_ordinal, Some(1));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn child_llm_short_circuit_reply_is_unanchored_without_provider_measurements() {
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
                    let response = if last_is_tool_result(&request) {
                        common::text_response("root answer")
                    } else {
                        common::tool_response(
                            "delegating",
                            vec![common::tool_call("short-call", "delegate", &[])],
                        )
                    };
                    Ok(response)
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Short Circuit Child",
            "short child task",
            ContextMode::Isolated,
            None,
        );
        let provider_setup = Arc::clone(&provider);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, short_circuit_child_llm)
            .unwrap();

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut subagent_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);
        harness
            .submit(&session.session_id, "short-child", "root task")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("short-child")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("root answer"));
        let root_record = &done
            .turn_metrics
            .as_ref()
            .expect("root live metrics")
            .record;

        let child_id = spawned
            .recv()
            .await
            .expect("child spawn")
            .payload
            .child_agent_id
            .clone();
        let child_done = subagent_completed
            .recv()
            .await
            .expect("child completion");
        assert_eq!(child_done.payload.child_agent_id, child_id);
        assert_eq!(child_done.payload.output, "short-circuited child reply");
        let child_metrics = child_done
            .payload
            .turn_metrics
            .as_ref()
            .expect("child live metrics");
        assert_eq!(child_metrics.record.totals.completed_responses, 0);
        assert_eq!(child_metrics.record.totals.input_tokens.known_sum, 0);
        assert_eq!(child_metrics.record.totals.output_tokens.known_sum, 0);

        let outcomes = outcomes.lock().unwrap();
        let child_result = outcomes[0]
            .as_ref()
            .expect("child short-circuit succeeds");
        assert_eq!(child_result.output, "short-circuited child reply");
        assert_eq!(provider.call_count(), 2);

        let child_history = store.messages(&session.session_id, &child_id);
        let child_reply = child_history
            .iter()
            .find(|message| {
                message.role == Role::Assistant
                    && message.content == "short-circuited child reply"
            })
            .expect("short-circuit reply persisted for replay");
        assert_eq!(
            child_metrics.record.parent_record_id.as_deref(),
            Some(root_record.record_id.as_str()),
            "child metrics retain the exact root execution lineage"
        );
        assert!(
            !child_reply.extra.contains_key(TURN_DISPLAY_ANCHOR_KEY),
            "synthetic short-circuit reply must not carry a provider response interval anchor"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn nested_child_reply_anchors_share_the_actual_root_execution() {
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
                        let response = match (context.depth, last_is_tool_result(&request)) {
                            (0, true) => common::text_response("root answer"),
                            (0, false) => common::tool_response(
                                "delegating",
                                vec![common::tool_call("spawn-child", "spawn-child", &[])],
                            ),
                            (1, true) => common::text_response("child answer"),
                            (1, false) => common::tool_response(
                                "delegating",
                                vec![common::tool_call(
                                    "spawn-grandchild",
                                    "spawn-grandchild",
                                    &[],
                                )],
                            ),
                            (2, false) => common::text_response("grandchild answer"),
                            _ => {
                                return Err(CoreError::Config(
                                    "unexpected nested subagent request".to_string(),
                                ))
                            }
                        };
                        Ok(response)
                    })
                },
            ),
        );
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    let (name, task) = match context.depth {
                        0 => ("Nested Child", "child task"),
                        1 => ("Nested Grandchild", "grandchild task"),
                        _ => {
                            return Err(CoreError::Config(
                                "unexpected nested tool execution".to_string(),
                            ))
                        }
                    };
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let result = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec(name, task, ContextMode::Isolated),
                        )
                        .await?;
                    let expected = if context.depth == 0 {
                        "child answer"
                    } else {
                        "grandchild answer"
                    };
                    assert_eq!(result.status, TurnCompletionStatus::Completed);
                    assert_eq!(result.output, expected);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let store = MemoryStore::new();
        let provider_setup = Arc::clone(&provider);
        let executor_setup = Arc::clone(&executor);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .unwrap();
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        harness.submit(&session.session_id, "nested-root", "root task").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("nested-root")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("root answer"));
        let root_record = &done
            .turn_metrics
            .as_ref()
            .expect("root live metrics")
            .record;
        let child_id = spawned.recv().await.expect("child spawn").payload.child_agent_id.clone();
        let grandchild_id = spawned
            .recv()
            .await
            .expect("grandchild spawn")
            .payload
            .child_agent_id
            .clone();
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let root_history = store.messages(&session.session_id, &root_agent);
        let child_history = store.messages(&session.session_id, &child_id);
        let grandchild_history = store.messages(&session.session_id, &grandchild_id);

        let root_input = turn_display_anchor(
            root_history
                .iter()
                .find(|message| message.content == "root task")
                .expect("root input history"),
        );
        let root_reply = turn_display_anchor(
            root_history
                .iter()
                .find(|message| message.content == "root answer")
                .expect("root final history"),
        );
        let child_input = turn_display_anchor(
            child_history
                .iter()
                .find(|message| message.content == "child task")
                .expect("child input history"),
        );
        let child_reply = turn_display_anchor(
            child_history
                .iter()
                .find(|message| message.content == "child answer")
                .expect("child final history"),
        );
        let grandchild_input = turn_display_anchor(
            grandchild_history
                .iter()
                .find(|message| message.content == "grandchild task")
                .expect("grandchild input history"),
        );
        let grandchild_reply = turn_display_anchor(
            grandchild_history
                .iter()
                .find(|message| message.content == "grandchild answer")
                .expect("grandchild final history"),
        );

        assert_eq!(root_input.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(root_input.record_id, root_record.record_id);
        assert_eq!(root_input.root_record_id, root_record.record_id);
        assert_eq!(root_input.parent_record_id, None);
        assert_eq!(root_reply.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(root_reply.root_reply_ordinal, None);

        assert_eq!(child_input.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(child_input.root_record_id, root_record.record_id);
        assert_eq!(
            child_input.parent_record_id.as_deref(),
            Some(root_record.record_id.as_str())
        );
        assert_eq!(child_input.parent_agent_id.as_ref(), Some(&root_agent));
        assert_eq!(child_reply.root_record_id, root_record.record_id);

        assert_eq!(grandchild_input.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(grandchild_input.root_record_id, root_record.record_id);
        assert_eq!(
            grandchild_input.parent_record_id.as_deref(),
            Some(child_input.record_id.as_str())
        );
        assert_eq!(grandchild_input.parent_agent_id.as_ref(), Some(&child_id));
        assert_eq!(grandchild_reply.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(grandchild_reply.root_record_id, root_record.record_id);
        assert_eq!(
            grandchild_reply.parent_record_id.as_deref(),
            Some(child_input.record_id.as_str())
        );
        assert_eq!(grandchild_reply.root_reply_ordinal, Some(1));
        assert_eq!(child_reply.root_reply_ordinal, Some(2));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn forked_snapshot_subagent_inherits_parent_history_but_diverges() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let older_history = older_completed_batch_history();
        let responder: Respond = Arc::new(
            |scope: Scope,
             request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    let task = last_user_content(&request);
                    if context.depth > 0 && task == "fork task" {
                        Ok(common::text_response("fork answer"))
                    } else if context.depth == 0 && last_is_tool_result(&request) {
                        Ok(common::text_response("parent done"))
                    } else if context.depth == 0 && task == "delegate now" {
                        Ok(common::tool_response(
                            "current parent batch",
                            vec![
                                common::tool_call("s1", "delegate", &[]),
                                common::tool_call("s2", "companion", &[]),
                            ],
                        ))
                    } else {
                        Err(CoreError::Config(format!(
                            "unexpected request for {}",
                            context.agent_id.0
                        )))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Fork Snapshot Child",
            "fork task",
            ContextMode::ForkedSnapshot,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let meta = harness.create_session().await;
        let parent_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        store.seed_messages(&meta.session_id, &parent_agent, older_history.clone());
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&meta.session_id, "fork", "delegate now")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("fork")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let spawned_event = spawned.recv().await.expect("spawned event");
        assert_eq!(
            spawned_event.payload.context_mode,
            ContextMode::ForkedSnapshot
        );
        let child_id = spawned_event.payload.child_agent_id.clone();
        assert_eq!(store.forks().len(), 1);
        let (fork_session, source_agent, target_agent) = store.forks()[0].clone();
        assert_eq!(fork_session, meta.session_id);
        assert_eq!(source_agent, parent_agent);
        assert_eq!(target_agent, child_id);

        let requests = provider.requests();
        let scopes = provider.scopes();
        let child_request = scopes
            .into_iter()
            .zip(requests)
            .find_map(|(scope, request)| {
                let context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .unwrap()
                    .unwrap();
                (context.agent_id == child_id && last_user_content(&request) == "fork task")
                    .then_some(request)
            })
            .expect("fork task request for spawned child");
        let child_history = store.messages(&meta.session_id, &child_id);
        assert_eq!(
            &child_history[..older_history.len()],
            older_history.as_slice(),
            "the retained historical batch and its opaque metadata must be exact"
        );
        assert_eq!(
            child_history[older_history.len()..]
                .iter()
                .map(|message| message.content.as_str())
                .collect::<Vec<_>>(),
            vec!["delegate now", "fork task", "fork answer"]
        );
        assert!(
            !child_history
                .iter()
                .any(|message| message.content == "current parent batch")
        );
        assert!(child_history.iter().all(|message| message
            .tool_calls
            .iter()
            .all(|call| call.id != "s1" && call.id != "s2")));
        assert!(
            !child_request
                .messages
                .iter()
                .any(|message| message.content == "current parent batch")
        );
        assert_eq!(last_user_content(&child_request), "fork task");

        let parent_history = store.messages(&meta.session_id, &parent_agent);
        assert_eq!(
            &parent_history[..older_history.len()],
            older_history.as_slice()
        );
        let active_batch = parent_history
            .iter()
            .find(|message| message.content == "current parent batch")
            .expect("parent keeps the complete active batch");
        assert_eq!(
            active_batch
                .tool_calls
                .iter()
                .map(|call| call.id.as_str())
                .collect::<Vec<_>>(),
            vec!["s1", "s2"]
        );
        let active_results: Vec<_> = parent_history
            .iter()
            .filter(|message| {
                message
                    .tool_call_id
                    .as_deref()
                    .map_or(false, |id| ["s1", "s2"].contains(&id))
            })
            .map(|message| {
                (
                    message.tool_call_id.as_deref().unwrap(),
                    message.content.as_str(),
                )
            })
            .collect();
        assert_eq!(
            active_results,
            vec![("s1", "executed:delegate"), ("s2", "executed:companion")]
        );

        let outcomes = outcomes.lock().unwrap();
        let result = outcomes[0].as_ref().expect("forked subagent result");
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(result.output, "fork answer");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn shared_workspace_subagent_shares_artifacts_and_narrows_policy() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "shared task") {
                    Box::pin(async move {
                        let session_data = scope
                            .get_inherited(&keys::SESSION_DATA)
                            .expect("session data lookup")
                            .expect("active child session data capability");
                        let artifacts = scope
                            .get_inherited(&keys::SHARED_ARTIFACTS)
                            .expect("shared artifacts lookup")
                            .expect("shared artifact store");
                        let child_context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)
                            .expect("child context lookup")
                            .expect("child agent context");
                        let binding = rcode_protocol::SessionDataBinding::new(
                            session_data,
                            rcode_protocol::SessionDataOwner::Session,
                            rcode_protocol::DataNamespace::parse("agent_runtime.artifacts")
                                .expect("artifact namespace"),
                        );
                        artifacts
                            .append(
                                &binding,
                                ArtifactEntry {
                                    key: "notes".to_string(),
                                    author: child_context.agent_id,
                                    content: "shared artifact".to_string(),
                                    created_at_ms: 1,
                                },
                            )
                            .await
                            .expect("append shared artifact during active turn");
                        Ok(common::text_response("shared answer"))
                    })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Shared Workspace Child",
            "shared task",
            ContextMode::SharedWorkspace,
            None,
        );
        let files_policy = FilePolicy {
            rules: vec![FileRule {
                path: PathBuf::from("secrets"),
                operation: Some(FileOperation::Read),
                recursive: true,
                action: FileAction::Deny,
            }],
        };
        let base_policy = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("outer-boundary")]),
            base_directory: Some(std::env::temp_dir().join("session-base")),
            workspace_root: PathBuf::from("outer-boundary/project"),
            default_timeout_ms: 5_000,
            max_output_chars: 4_096,
            shell: shell_policy("ls"),
            files: files_policy.clone(),
            virtual_files: Default::default(),
        };
        let policy_for_setup = base_policy.clone();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, policy_for_setup);
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "shared", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("shared")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let parent_scope = provider.scope(0);
        let child_scope = provider.scope(1);
        let child_context = child_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        assert_eq!(child_context.context_mode, ContextMode::SharedWorkspace);

        let parent_artifacts = parent_scope
            .get_inherited(&keys::SHARED_ARTIFACTS)
            .unwrap()
            .expect("session artifact store");
        let child_artifacts = child_scope
            .get_inherited(&keys::SHARED_ARTIFACTS)
            .unwrap()
            .expect("inherited artifact store");
        assert!(Arc::ptr_eq(&parent_artifacts, &child_artifacts));
        assert_eq!(
            child_artifacts.latest("notes").expect("artifact").content,
            "shared artifact"
        );

        let parent_policy = parent_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("parent workspace policy");
        assert_eq!(parent_policy, base_policy);
        let child_policy = child_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("narrowed child policy");
        assert_eq!(child_policy.workspace_root, parent_policy.workspace_root);
        assert_eq!(child_policy.base_directory, parent_policy.base_directory);
        assert_eq!(
            child_policy.ancestor_roots, parent_policy.ancestor_roots,
            "equal-root narrowing keeps the inherited ancestor chain unchanged"
        );
        assert_eq!(
            child_policy.default_timeout_ms,
            parent_policy.default_timeout_ms
        );
        assert_eq!(child_policy.max_output_chars, parent_policy.max_output_chars);
        assert_eq!(child_policy.shell, parent_policy.shell);
        assert_eq!(child_policy.files, files_policy);
        assert_eq!(child_policy.files, parent_policy.files);
        assert_eq!(
            harness
                .root
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .unwrap(),
            base_policy
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn captured_policy_snapshot_overrides_a_different_live_inherited_policy() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "snapshot child") {
                    Box::pin(async move { Ok(common::text_response("child done")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let live_policy = policy("live-outer", "live-outer/project", shell_policy("ls"));
        let mut captured_policy = policy(
            "snapshot-outer",
            "snapshot-outer/project",
            shell_policy("cat"),
        );
        captured_policy.files = FilePolicy {
            rules: vec![FileRule {
                path: PathBuf::from("snapshot-notes"),
                operation: Some(FileOperation::Write),
                recursive: true,
                action: FileAction::Allow,
            }],
        };
        let live_for_setup = live_policy.clone();
        let captured_for_executor = captured_policy.clone();
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let captured = captured_for_executor.clone();
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    spawner
                        .run_subagent(
                            &scope,
                            Some(&captured),
                            subagent_spec("Snapshot Policy Child", "snapshot child", ContextMode::Isolated),
                        )
                        .await
                        .expect("snapshot subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, live_for_setup);
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "snapshot", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("snapshot")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        // The live inherited policy is untouched, yet the child narrowed the frozen snapshot.
        let parent_scope = provider.scope(0);
        assert_eq!(
            parent_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("live inherited policy"),
            live_policy
        );
        let child_scope = provider.scope(1);
        let child_policy = child_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("snapshot-derived child policy");
        assert_eq!(child_policy.workspace_root, captured_policy.workspace_root);
        assert_eq!(
            child_policy.workspace_root,
            PathBuf::from("snapshot-outer/project")
        );
        assert_ne!(child_policy.workspace_root, live_policy.workspace_root);
        assert_eq!(
            child_policy.ancestor_roots, captured_policy.ancestor_roots,
            "equal-root narrowing keeps the captured ancestor chain unchanged"
        );
        assert_eq!(child_policy.shell, captured_policy.shell);
        assert_ne!(child_policy.shell, live_policy.shell);
        assert_eq!(child_policy.files, captured_policy.files);
        assert_ne!(child_policy.files, live_policy.files);
        assert_eq!(child_policy.default_timeout_ms, captured_policy.default_timeout_ms);
        assert_eq!(child_policy.max_output_chars, captured_policy.max_output_chars);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn none_captured_policy_falls_back_to_the_inherited_scope_policy() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "fallback child") {
                    Box::pin(async move { Ok(common::text_response("child done")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let inherited_policy = policy(
            "fallback-outer",
            "fallback-outer/project",
            shell_policy("ls"),
        );
        let inherited_for_setup = inherited_policy.clone();
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Fallback Policy Child", "fallback child", ContextMode::Isolated),
                        )
                        .await
                        .expect("fallback subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, inherited_for_setup);
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "fallback", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("fallback")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let child_scope = provider.scope(1);
        let child_policy = child_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("fallback-derived child policy");
        assert_eq!(child_policy.workspace_root, inherited_policy.workspace_root);
        assert_eq!(
            child_policy.ancestor_roots, inherited_policy.ancestor_roots,
            "equal-root narrowing keeps the inherited ancestor chain unchanged"
        );
        assert_eq!(child_policy.shell, inherited_policy.shell);
        assert_eq!(child_policy.files, inherited_policy.files);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn captured_dot_root_snapshot_overrides_a_different_live_inherited_policy() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "dot child") {
                    Box::pin(async move { Ok(common::text_response("child done")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let live_policy = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("live-outer")]),
            base_directory: None,
            workspace_root: PathBuf::from("live-outer/project"),
            default_timeout_ms: 7_000,
            max_output_chars: 8_192,
            shell: shell_policy("cat"),
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        };
        // A current-directory snapshot is an equal lexical root: it must be narrowed in place
        // (normalizing the root) and installed explicitly, overriding the different live policy.
        let captured_dot = WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
            base_directory: Some(std::env::temp_dir().join("captured-session-base")),
            workspace_root: PathBuf::from("."),
            default_timeout_ms: 3_000,
            max_output_chars: 2_048,
            shell: shell_policy("ls"),
            files: FilePolicy {
                rules: vec![FileRule {
                    path: PathBuf::from("captured-secret"),
                    operation: None,
                    recursive: false,
                    action: FileAction::Deny,
                }],
            },
            virtual_files: Default::default(),
        };
        let live_for_setup = live_policy.clone();
        let captured_for_executor = captured_dot.clone();
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let captured = captured_for_executor.clone();
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    spawner
                        .run_subagent(
                            &scope,
                            Some(&captured),
                            subagent_spec("Dot Snapshot Child", "dot child", ContextMode::Isolated),
                        )
                        .await
                        .expect("dot snapshot subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, live_for_setup);
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "dot-snapshot", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("dot-snapshot")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let parent_scope = provider.scope(0);
        assert_eq!(
            parent_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("live inherited policy"),
            live_policy,
            "the captured snapshot must not mutate the parent's live policy"
        );
        let child_scope = provider.scope(1);
        let child_policy = child_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("dot snapshot must be installed explicitly on the child scope");
        let mut expected_child = captured_dot.clone();
        expected_child.workspace_root = PathBuf::new();
        assert_eq!(
            child_policy, expected_child,
            "equal dot narrowing normalizes the root while retaining every policy field"
        );
        assert!(child_policy.workspace_root.as_os_str().is_empty());
        assert_ne!(child_policy.workspace_root, live_policy.workspace_root);
        assert_eq!(child_policy.shell, captured_dot.shell);
        assert_ne!(child_policy.shell, live_policy.shell);
        assert_eq!(child_policy.files, captured_dot.files);
        assert_ne!(child_policy.files, live_policy.files);
        assert_eq!(child_policy.default_timeout_ms, 3_000);
        assert_eq!(child_policy.max_output_chars, 2_048);
        assert_eq!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("child effective policy"),
            expected_child,
            "the explicit child policy must shadow the different live inherited policy"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn none_captured_dot_root_policy_preserves_inherited_policy_explicitly() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "inherited dot child") {
                    Box::pin(async move { Ok(common::text_response("child done")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let inherited_dot = WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
            base_directory: Some(std::env::temp_dir().join("inherited-session-base")),
            workspace_root: PathBuf::from("./"),
            default_timeout_ms: 4_500,
            max_output_chars: 3_072,
            shell: shell_policy("pwd"),
            files: FilePolicy {
                rules: vec![FileRule {
                    path: PathBuf::from("inherited-secret"),
                    operation: Some(FileOperation::Edit),
                    recursive: false,
                    action: FileAction::Ask,
                }],
            },
            virtual_files: Default::default(),
        };
        let inherited_for_setup = inherited_dot.clone();
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Inherited Dot Child", "inherited dot child", ContextMode::Isolated),
                        )
                        .await
                        .expect("inherited dot subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, inherited_for_setup);
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "dot-inherited", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("dot-inherited")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        assert_eq!(
            harness
                .root
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("root dot policy"),
            inherited_dot
        );
        let child_scope = provider.scope(1);
        let mut expected_inherited = inherited_dot.clone();
        expected_inherited.workspace_root = PathBuf::new();
        assert_eq!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("child effective policy"),
            expected_inherited,
            "the inherited dot policy is narrowed explicitly with its fields retained"
        );
        // Replacing the root slot proves the child carries an explicit frozen copy rather than
        // resolving the live inherited slot lazily.
        let replacement = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("replacement-outer")]),
            base_directory: Some(std::env::temp_dir().join("replacement-session-base")),
            workspace_root: PathBuf::from("replacement-outer/project"),
            default_timeout_ms: 9_000,
            max_output_chars: 16_384,
            shell: shell_policy("rm"),
            files: FilePolicy::default(),
            virtual_files: Default::default(),
        };
        harness
            .root
            .set_local(&keys::WORKSPACE_POLICY, replacement.clone());
        assert_eq!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("child explicit policy"),
            expected_inherited,
            "a `None` capture must preserve the inherited dot policy explicitly, never widen it"
        );
        assert_eq!(
            harness
                .root
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("replaced root policy"),
            replacement
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn none_captured_policy_without_an_inherited_policy_leaves_the_child_policyless() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "bare child") {
                    Box::pin(async move { Ok(common::text_response("child done")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    spawner
                        .run_subagent(&scope, None, subagent_spec("Bare Policy Child", "bare child", ContextMode::Isolated))
                        .await
                        .expect("bare subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "bare", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("bare")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let parent_scope = provider.scope(0);
        assert!(parent_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .is_none());
        let child_scope = provider.scope(1);
        assert!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .is_none(),
            "no captured snapshot and no inherited policy must not invent a child policy"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn resumed_child_uses_current_parent_shell_and_never_reactivates_stored_policy() {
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
                let context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .ok()
                    .flatten()
                    .expect("agent context");
                let task = last_user_content(&request);
                Box::pin(async move {
                    if context.depth == 0 {
                        if last_is_tool_result(&request) {
                            Ok(common::text_response("parent done"))
                        } else {
                            Ok(common::tool_response(
                                "delegating",
                                vec![common::tool_call("s1", "delegate", &[])],
                            ))
                        }
                    } else {
                        match task.as_str() {
                            "initial task" => Ok(common::text_response("initial child answer")),
                            "resumed task" => Ok(common::text_response("resumed child answer")),
                            "bare initial" => Ok(common::text_response("bare initial answer")),
                            "bare resumed" => Ok(common::text_response("bare resumed answer")),
                            other => Err(CoreError::Config(format!(
                                "unexpected child task: {other}"
                            ))),
                        }
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let original_policy = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("/workspace")]),
            base_directory: Some(PathBuf::from("/workspace")),
            workspace_root: PathBuf::from("/workspace/project/narrow"),
            default_timeout_ms: 7_000,
            max_output_chars: 3_000,
            shell: shell_policy("ls"),
            files: FilePolicy {
                rules: vec![FileRule {
                    path: PathBuf::from("original-secret"),
                    operation: Some(FileOperation::Read),
                    recursive: true,
                    action: FileAction::Deny,
                }],
            },
            virtual_files: Default::default(),
        };
        let current_policy = WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
            base_directory: Some(PathBuf::from("/workspace")),
            workspace_root: PathBuf::from("."),
            default_timeout_ms: 9_000,
            max_output_chars: 2_000,
            shell: shell_policy("cat"),
            files: FilePolicy {
                rules: vec![FileRule {
                    path: PathBuf::from("current-secret"),
                    operation: Some(FileOperation::Write),
                    recursive: false,
                    action: FileAction::Ask,
                }],
            },
            virtual_files: Default::default(),
        };
        assert_ne!(current_policy.shell, original_policy.shell);
        assert_ne!(current_policy.files, original_policy.files);
        let original_for_executor = original_policy.clone();
        let current_for_executor = current_policy.clone();
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let original = original_for_executor.clone();
                let current = current_for_executor.clone();
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let first = spawner
                        .run_subagent(
                            &scope,
                            Some(&original),
                            subagent_spec("Resumed Policy Child", "initial task", ContextMode::Isolated),
                        )
                        .await?;
                    let current_scope = scope.fork();
                    current_scope.set_local(&keys::WORKSPACE_POLICY, current);
                    let resumed = spawner
                        .resume_subagent(
                            &current_scope,
                            None,
                            common::direct_resume(
                                first.child_agent_id.clone(),
                                Some("resumed task"),
                            ),
                        )
                        .await?;
                    assert_eq!(resumed.child_agent_id, first.child_agent_id);
                    assert_eq!(resumed.status, TurnCompletionStatus::Completed);

                    let bare = spawner
                        .run_subagent(
                            &scope,
                            Some(&original),
                            subagent_spec("Policyless Resumed Child", "bare initial", ContextMode::Isolated),
                        )
                        .await?;
                    let bare_resumed = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                bare.child_agent_id.clone(),
                                Some("bare resumed"),
                            ),
                        )
                        .await?;
                    assert_eq!(bare_resumed.child_agent_id, bare.child_agent_id);
                    assert_eq!(bare_resumed.status, TurnCompletionStatus::Completed);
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
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
            }
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "resume-policy", "parent ask").await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("resume-policy")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let mut resumed_scope = None;
        let mut bare_resumed_scope = None;
        let mut bare_initial_id = None;
        for (scope, request) in provider.scopes().into_iter().zip(provider.requests()) {
            let context = scope
                .get_inherited(&keys::AGENT_CONTEXT)
                .unwrap()
                .expect("agent context");
            if context.depth == 0 {
                continue;
            }
            match last_user_content(&request).as_str() {
                "resumed task" => resumed_scope = Some(scope),
                "bare initial" => bare_initial_id = Some(context.agent_id),
                "bare resumed" => bare_resumed_scope = Some(scope),
                _ => {}
            }
        }

        let resumed_scope = resumed_scope.expect("resumed child scope");
        let resumed_policy = resumed_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("resumed child policy");
        assert_eq!(
            resumed_policy.workspace_root,
            PathBuf::from("/workspace/project/narrow"),
            "the stored original narrower root remains a restriction"
        );
        assert_eq!(
            resumed_policy.base_directory,
            Some(PathBuf::from("/workspace"))
        );
        assert_eq!(
            resumed_policy.ancestor_roots.as_ref(),
            &[PathBuf::from(".")],
            "the current parent and stored ceiling boundaries never repeat the workspace root"
        );
        assert!(!resumed_policy.ancestor_roots.contains(&resumed_policy.workspace_root));
        assert_eq!(resumed_policy.default_timeout_ms, 7_000);
        assert_eq!(resumed_policy.max_output_chars, 2_000);
        assert_eq!(resumed_policy.shell, current_policy.shell);
        assert_ne!(resumed_policy.shell, original_policy.shell);
        assert_eq!(
            resumed_policy.files, current_policy.files,
            "the current trusted parent supplies file authorization"
        );
        assert_ne!(resumed_policy.files, original_policy.files);

        let bare_initial_id = bare_initial_id.expect("bare initial child scope");
        let stored_bare = store
            .agent_recovery(&meta.session_id, &bare_initial_id)
            .expect("bare child recovery record");
        assert!(
            stored_bare.ceiling.workspace_policy.is_some(),
            "the bare child recovery stores an original workspace ceiling"
        );
        let bare_resumed_scope = bare_resumed_scope.expect("bare resumed child scope");
        assert!(
            bare_resumed_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .is_none(),
            "missing current parent authority must not reactivate the stored ceiling"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn depth_limit_rejects_spawning_before_any_child_runs() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_subagent_depth: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(Arc::clone(&outcomes), "Isolated Child", "child", ContextMode::Isolated, None);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "depth", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("depth")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        assert_eq!(provider.call_count(), 2);

        let outcomes = outcomes.lock().unwrap();
        match outcomes[0].as_ref().expect_err("depth limit must reject") {
            CoreError::LimitExceeded { resource, limit } => {
                assert_eq!(resource, "subagent_depth");
                assert_eq!(*limit, 0);
            }
            other => panic!("unexpected error: {other:?}"),
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn subagent_cannot_widen_parent_tool_allowlist() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let widen_error: Arc<Mutex<Option<CoreError>>> = Arc::new(Mutex::new(None));
        let widen_error_for_responder = Arc::clone(&widen_error);
        let responder: Respond = Arc::new(
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "child task") {
                    let widen_error = Arc::clone(&widen_error_for_responder);
                    Box::pin(async move {
                        let spawner = scope
                            .require_service::<dyn SubagentSpawner>()
                            .expect("spawner service");
                        let mut spec = subagent_spec("Widening Grandchild", "grandchild", ContextMode::Isolated);
                        spec.allowed_tools =
                            Some(vec!["read".to_string(), "write".to_string()]);
                        let error = spawner
                            .run_subagent(&scope, None, spec)
                            .await
                            .expect_err("widening must be rejected");
                        let message = error.to_string();
                        *widen_error.lock().unwrap() = Some(error);
                        Ok(common::text_response(&format!("widen:{message}")))
                    })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Widened Allowlist Child",
            "child task",
            ContextMode::Isolated,
            Some(vec!["read".to_string()]),
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "narrow", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("narrow")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        // Parent call + child call + parent continuation; no grandchild provider call.
        assert_eq!(provider.call_count(), 3);

        let child_scope = provider.scope(1);
        let child_context = child_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        assert_eq!(
            child_context.allowed_tools,
            Some(vec!["read".to_string()]),
            "child allowlist must be the narrowed intersection"
        );
        let child_response = provider.request(1);
        assert!(
            !child_response
                .messages
                .iter()
                .any(|message| message.content == "grandchild"),
            "rejected grandchild must not start"
        );
        let error = widen_error
            .lock()
            .unwrap()
            .take()
            .expect("widening attempt result");
        match error {
            CoreError::Config(message) => {
                assert!(message.contains("not permitted"), "unexpected: {message}")
            }
            other => panic!("unexpected error: {other:?}"),
        }
        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0].as_ref().expect("child result").status,
            TurnCompletionStatus::Completed
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn max_concurrent_subagents_quota_serializes_parallel_runs_in_input_order() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let started = Gate::new();
        let release = Gate::new();
        let parallel_results: Arc<Mutex<Vec<CoreResult<Vec<SubagentResult>>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let responder: Respond = Arc::new({
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let started = started.clone();
            let release = release.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let last_user = last_user_content(&request);
                if last_user == "sub-a" || last_user == "sub-b" {
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    let started = started.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        if now == 1 {
                            started.open();
                        }
                        release.wait().await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(common::text_response(&format!("answer:{last_user}")))
                    })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "parallel",
                            vec![common::tool_call("p1", "parallel", &[])],
                        ))
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let outcomes_for_executor = Arc::clone(&parallel_results);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes_for_executor);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    let result = spawner
                        .run_subagents_parallel(
                            &scope,
                            None,
                            vec![
                                subagent_spec("Parallel Child A", "sub-a", ContextMode::Isolated),
                                subagent_spec("Parallel Child B", "sub-b", ContextMode::Isolated),
                            ],
                        )
                        .await;
                    outcomes.lock().unwrap().push(result);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "quota", "parallel").await;

        started.wait().await;
        assert_eq!(active.load(Ordering::SeqCst), 1);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            1,
            "two subagents started while the quota is one"
        );
        release.open();

        let done = Harness::next_completion(&mut completed, &TurnId::new("quota")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 1);

        let outcomes = parallel_results.lock().unwrap();
        let results = outcomes[0].as_ref().expect("parallel results");
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].status, TurnCompletionStatus::Completed);
        assert_eq!(results[1].status, TurnCompletionStatus::Completed);
        assert_eq!(results[0].output, "answer:sub-a");
        assert_eq!(results[1].output, "answer:sub-b");
        assert_eq!(provider.call_count(), 4);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn nested_quota_exhaustion_fails_fast_while_a_main_spawn_waits() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let nested_checked = Gate::new();
        let holder_release = Gate::new();
        let waiter_started = Gate::new();
        let nested_error: Arc<Mutex<Option<CoreError>>> = Arc::new(Mutex::new(None));
        let parallel_results: Arc<Mutex<Vec<CoreResult<Vec<SubagentResult>>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let responder: Respond = Arc::new({
            let nested_checked = nested_checked.clone();
            let holder_release = holder_release.clone();
            let waiter_started = waiter_started.clone();
            let nested_error = Arc::clone(&nested_error);
            move |scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if has_user_content(&request, "holder") {
                    let nested_checked = nested_checked.clone();
                    let holder_release = holder_release.clone();
                    let nested_error = Arc::clone(&nested_error);
                    Box::pin(async move {
                        let spawner = scope
                            .require_service::<dyn SubagentSpawner>()
                            .expect("spawner service");
                        let nested = spawner
                            .run_subagent(
                                &scope,
                                None,
                                subagent_spec("Nested Quota Child", "nested", ContextMode::Isolated),
                            )
                            .await;
                        *nested_error.lock().unwrap() = Some(
                            nested.expect_err("a saturated nested spawn must fail fast"),
                        );
                        nested_checked.open();
                        holder_release.wait().await;
                        Ok(common::text_response("holder done"))
                    })
                } else if has_user_content(&request, "waiter") {
                    let waiter_started = waiter_started.clone();
                    Box::pin(async move {
                        waiter_started.open();
                        Ok(common::text_response("waiter done"))
                    })
                } else if has_user_content(&request, "nested") {
                    Box::pin(async move { Ok(common::text_response("nested ran")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "parallel",
                            vec![common::tool_call("q1", "parallel", &[])],
                        ))
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let parallel_results = Arc::clone(&parallel_results);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let parallel_results = Arc::clone(&parallel_results);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    let result = spawner
                        .run_subagents_parallel(
                            &scope,
                            None,
                            vec![
                                subagent_spec("Nested Quota Holder", "holder", ContextMode::Isolated),
                                subagent_spec("Nested Quota Waiter", "waiter", ContextMode::Isolated),
                            ],
                        )
                        .await;
                    parallel_results.lock().unwrap().push(result);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "quota-fail-fast", "parallel")
            .await;

        nested_checked.wait().await;
        assert!(
            !waiter_started.is_open(),
            "the main-agent spawn must wait while the only session slot is held"
        );
        let error = nested_error
            .lock()
            .unwrap()
            .take()
            .expect("nested spawn error");
        match error {
            CoreError::LimitExceeded { resource, limit } => {
                assert_eq!(resource, "concurrent_subagents");
                assert_eq!(limit, 1);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        holder_release.open();
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("quota-fail-fast")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        assert!(waiter_started.is_open());
        assert_eq!(provider.call_count(), 4);

        {
            let outcomes = parallel_results.lock().unwrap();
            let results = outcomes[0].as_ref().expect("parallel results");
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].status, TurnCompletionStatus::Completed);
            assert_eq!(results[0].output, "holder done");
            assert_eq!(results[1].status, TurnCompletionStatus::Completed);
            assert_eq!(results[1].output, "waiter done");
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn session_quota_pools_are_independent() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let a_started = Gate::new();
        let a_release = Gate::new();
        let b_started = Gate::new();
        let responder: Respond = Arc::new({
            let a_started = a_started.clone();
            let a_release = a_release.clone();
            let b_started = b_started.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if has_user_content(&request, "a-holder") {
                    let a_started = a_started.clone();
                    let a_release = a_release.clone();
                    Box::pin(async move {
                        a_started.open();
                        a_release.wait().await;
                        Ok(common::text_response("a done"))
                    })
                } else if has_user_content(&request, "b-task") {
                    let b_started = b_started.clone();
                    Box::pin(async move {
                        b_started.open();
                        Ok(common::text_response("b done"))
                    })
                } else if has_tool_result(&request) {
                    let content = if last_user_content(&request) == "session b" {
                        "b parent done"
                    } else {
                        "a parent done"
                    };
                    Box::pin(async move { Ok(common::text_response(content)) })
                } else if last_user_content(&request) == "session b" {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegate b",
                            vec![common::tool_call("b1", "delegate-b", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegate a",
                            vec![common::tool_call("a1", "delegate-a", &[])],
                        ))
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    let tool = calls
                        .first()
                        .map(|call| call.name.clone())
                        .unwrap_or_default();
                    match tool.as_str() {
                        "delegate-a" => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec("Session A Child", "a-holder", ContextMode::Isolated),
                                )
                                .await
                                .expect("session A holder");
                        }
                        "delegate-b" => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec("Session B Child", "b-task", ContextMode::Isolated),
                                )
                                .await
                                .expect("session B task");
                        }
                        other => panic!("unexpected tool: {other}"),
                    }
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        let session_a = harness.create_session().await;
        let session_b = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&session_a.session_id, "session-a", "session a")
            .await;
        a_started.wait().await;
        harness
            .submit(&session_b.session_id, "session-b", "session b")
            .await;

        let b_done = Harness::next_completion(&mut completed, &TurnId::new("session-b")).await;
        assert_eq!(b_done.status, TurnCompletionStatus::Completed);
        assert_eq!(b_done.final_content.as_deref(), Some("b parent done"));
        assert!(b_started.is_open());
        assert!(
            !a_release.is_open(),
            "session B must not wait for session A's held permit"
        );

        a_release.open();
        let a_done = Harness::next_completion(&mut completed, &TurnId::new("session-a")).await;
        assert_eq!(a_done.status, TurnCompletionStatus::Completed);
        assert_eq!(a_done.final_content.as_deref(), Some("a parent done"));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn quota_reload_keeps_running_permits_pinned_and_updates_the_next_turn() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let mut reloaded_config = config.clone();
        reloaded_config.max_concurrent_subagents = 2;
        let reloaded_for_responder = reloaded_config.clone();
        let config_source = common::TestConfigSource::default();
        let nested_error: Arc<Mutex<Option<CoreError>>> = Arc::new(Mutex::new(None));
        let nested_checked = Gate::new();
        let holder_hook_entered = Gate::new();
        let holder_release = Gate::new();
        let holder_handle: Arc<
            Mutex<Option<tokio::task::JoinHandle<CoreResult<SubagentResult>>>>,
        > = Arc::new(Mutex::new(None));
        let next_started = Arc::new(AtomicUsize::new(0));
        let next_two = Gate::new();
        let next_release = Gate::new();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let parallel_results: Arc<Mutex<Vec<CoreResult<Vec<SubagentResult>>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let responder: Respond = Arc::new({
            let nested_error = Arc::clone(&nested_error);
            let nested_checked = nested_checked.clone();
            let next_started = Arc::clone(&next_started);
            let next_two = next_two.clone();
            let next_release = next_release.clone();
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let config_source = config_source.clone();
            move |scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if has_user_content(&request, "holder") {
                    let nested_error = Arc::clone(&nested_error);
                    let nested_checked = nested_checked.clone();
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    let reloaded = reloaded_for_responder.clone();
                    let config_source = config_source.clone();
                    Box::pin(async move {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        let spawner = scope
                            .require_service::<dyn SubagentSpawner>()
                            .expect("spawner service");
                        let outcome = config_source
                            .propose_reload(&scope, config_document(&reloaded))
                            .await
                            .expect("valid quota reload must commit");
                        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
                        assert_eq!(outcome.version, 2);
                        assert!(outcome.pending_paths.is_empty());
                        let nested = spawner
                            .run_subagent(
                                &scope,
                                None,
                                subagent_spec("Nested Quota Child", "nested", ContextMode::Isolated),
                            )
                            .await;
                        *nested_error.lock().unwrap() = Some(
                            nested.expect_err(
                                "the in-flight turn must keep its pinned quota limit",
                            ),
                        );
                        nested_checked.open();
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(common::text_response("holder done"))
                    })
                } else if has_user_content(&request, "next-a")
                    || has_user_content(&request, "next-b")
                {
                    let next_started = Arc::clone(&next_started);
                    let next_two = next_two.clone();
                    let next_release = next_release.clone();
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    Box::pin(async move {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        let count = next_started.fetch_add(1, Ordering::SeqCst) + 1;
                        if count == 2 {
                            next_two.open();
                        }
                        next_release.wait().await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(common::text_response("next done"))
                    })
                } else if has_user_content(&request, "nested") {
                    Box::pin(async move { Ok(common::text_response("nested ran")) })
                } else if last_is_tool_result(&request) {
                    let content = if last_user_content(&request) == "next ask" {
                        "next done"
                    } else {
                        "parent done"
                    };
                    Box::pin(async move { Ok(common::text_response(content)) })
                } else if has_user_content(&request, "next ask") {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegate next",
                            vec![common::tool_call("n1", "next-delegate", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegate quota",
                            vec![common::tool_call("q1", "quota-delegate", &[])],
                        ))
                    })
                }
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new({
            let nested_checked = nested_checked.clone();
            let holder_handle = Arc::clone(&holder_handle);
            let parallel_results = Arc::clone(&parallel_results);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let nested_checked = nested_checked.clone();
                let holder_handle = Arc::clone(&holder_handle);
                let parallel_results = Arc::clone(&parallel_results);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    let tool = calls
                        .first()
                        .map(|call| call.name.clone())
                        .unwrap_or_default();
                    match tool.as_str() {
                        "quota-delegate" => {
                            let holder_scope = scope.clone();
                            let holder_spawner = Arc::clone(&spawner);
                            let holder = tokio::spawn(async move {
                                holder_spawner
                                    .run_subagent(
                                        &holder_scope,
                                        None,
                                        subagent_spec("Quota Holder Child", "holder", ContextMode::Isolated),
                                    )
                                    .await
                            });
                            nested_checked.wait().await;
                            *holder_handle.lock().unwrap() = Some(holder);
                        }
                        "next-delegate" => {
                            let result = spawner
                                .run_subagents_parallel(
                                    &scope,
                                    None,
                                    vec![
                                        subagent_spec("Quota Next A", "next-a", ContextMode::Isolated),
                                        subagent_spec("Quota Next B", "next-b", ContextMode::Isolated),
                                    ],
                                )
                                .await;
                            parallel_results.lock().unwrap().push(result);
                        }
                        other => panic!("unexpected tool: {other}"),
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness =
            Harness::start_with_config_source(&config, config_source, |root, providers, _tools| {
                providers.declare_provider(as_provider(Arc::clone(&provider)));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                    Arc::clone(&executor),
                ))
                .unwrap();
            })
            .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                0,
                {
                    let holder_hook_entered = holder_hook_entered.clone();
                    let holder_release = holder_release.clone();
                    move |_scope: &Scope, payload: &mut SubagentResultHookPayload| {
                        let is_holder = payload.result.output == "holder done";
                        let holder_hook_entered = holder_hook_entered.clone();
                        let holder_release = holder_release.clone();
                        Box::pin(async move {
                            if is_holder {
                                holder_hook_entered.open();
                                holder_release.wait().await;
                            }
                            Ok(HookOutcome::Continue)
                        })
                    }
                },
            )
            .unwrap();
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&meta.session_id, "reload-pinned", "parent ask")
            .await;
        nested_checked.wait().await;
        assert_eq!(harness.root.config().version(), 2);
        let error = nested_error
            .lock()
            .unwrap()
            .take()
            .expect("nested spawn error");
        match error {
            CoreError::LimitExceeded { resource, limit } => {
                assert_eq!(resource, "concurrent_subagents");
                assert_eq!(limit, 1);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let first = Harness::next_completion(&mut completed, &TurnId::new("reload-pinned")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        assert_eq!(first.final_content.as_deref(), Some("parent done"));
        holder_hook_entered.wait().await;
        assert!(!holder_release.is_open());
        assert_eq!(active.load(Ordering::SeqCst), 0);

        harness
            .submit(&meta.session_id, "after-reload", "next ask")
            .await;
        next_two.wait().await;
        assert_eq!(next_started.load(Ordering::SeqCst), 2);
        assert_eq!(
            active.load(Ordering::SeqCst),
            2,
            "the reloaded limit admits two executions while the prior completion hook is parked"
        );
        assert_eq!(
            peak.load(Ordering::SeqCst),
            2,
            "the reloaded limit admits both next children without replacing the quota pool"
        );

        holder_release.open();
        next_release.open();

        let second =
            Harness::next_completion(&mut completed, &TurnId::new("after-reload")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        assert_eq!(second.final_content.as_deref(), Some("next done"));

        let holder = holder_handle
            .lock()
            .unwrap()
            .take()
            .expect("detached holder handle");
        let holder_result = holder
            .await
            .expect("holder task joins")
            .expect("holder subagent completes");
        assert_eq!(holder_result.status, TurnCompletionStatus::Completed);
        assert_eq!(holder_result.output, "holder done");
        assert_eq!(active.load(Ordering::SeqCst), 0);

        {
            let outcomes = parallel_results.lock().unwrap();
            let results = outcomes[0].as_ref().expect("next parallel results");
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].status, TurnCompletionStatus::Completed);
            assert_eq!(results[0].output, "next done");
            assert_eq!(results[1].status, TurnCompletionStatus::Completed);
            assert_eq!(results[1].output, "next done");
        }
        harness.stop().await;
    })
    .await;
}

fn deny_spawn<'a>(
    _scope: &'a Scope,
    payload: &'a mut SubagentSpawnHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.deny_reason = Some("policy disabled".to_string());
        Ok(HookOutcome::ShortCircuit)
    })
}

fn mutate_resumed_request<'a>(
    _scope: &'a Scope,
    payload: &'a mut SubagentSpawnHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.request.task == "resumed settings task" {
            payload.request.name = Some("Hijacked name".to_string());
            payload.request.system_prompt_override = Some("hijacked prompt".to_string());
            payload.request.provider_override = Some("hijacked-provider".to_string());
            payload.request.model_override = Some("hijacked-model".to_string());
            payload.request.thinking_level = Some(ThinkingLevel::Low);
            payload.request.allowed_tools = Some(vec!["hijacked-tool".to_string()]);
            payload.request.max_iterations = Some(99);
            payload.request.timeout_ms = Some(1);
            payload.request.role = Some("task".to_string());
            payload.request.context_mode = ContextMode::ForkedSnapshot;
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn before_subagent_spawn_hook_can_deny_the_run() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(Arc::clone(&outcomes), "Isolated Child", "child", ContextMode::Isolated, None);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::AGENT_BEFORE_SUBAGENT_SPAWN, 0, deny_spawn)
            .unwrap();
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "deny", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("deny")).await;
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        assert_eq!(provider.call_count(), 2);

        let outcomes = outcomes.lock().unwrap();
        match outcomes[0].as_ref().expect_err("hook denial must propagate") {
            CoreError::Config(message) => assert!(message.contains("policy disabled")),
            other => panic!("unexpected error: {other:?}"),
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn fresh_subagent_rejects_blank_name_before_hook_and_claim() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("blank-child", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    for (name, task) in [("", "empty name child"), (" \t ", "blank name child")] {
                        let outcome = spawner
                            .run_subagent(
                                &scope,
                                None,
                                subagent_spec(name, task, ContextMode::Isolated),
                            )
                            .await;
                        outcomes.lock().unwrap().push(outcome);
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
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_count = Arc::clone(&hook_calls);
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                0,
                move |_scope: &Scope, _payload: &mut SubagentSpawnHookPayload| {
                    let hook_count = Arc::clone(&hook_count);
                    Box::pin(async move {
                        hook_count.fetch_add(1, Ordering::SeqCst);
                        Ok(HookOutcome::Continue)
                    })
                },
            )
            .unwrap();
        let session = harness.create_session().await;
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "blank-name", "parent ask")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("blank-name")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(
            hook_calls.load(Ordering::SeqCst),
            0,
            "blank direct names must reject before the spawn hook"
        );
        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 2);
        for outcome in outcomes.iter() {
            match outcome
                .as_ref()
                .expect_err("blank fresh name must be rejected")
            {
                CoreError::Config(message) => {
                    assert!(message.contains("nonblank"), "{message}");
                }
                other => panic!("unexpected blank-name error: {other:?}"),
            }
        }
        drop(outcomes);
        assert!(store.child_conversations(&session.session_id).is_empty());
        assert!(store.forks().is_empty());
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let message_agents: Vec<AgentId> = store
            .session_messages(&session.session_id)
            .into_iter()
            .filter(|(_, messages)| !messages.is_empty())
            .map(|(agent_id, _)| agent_id)
            .collect();
        assert_eq!(
            message_agents,
            vec![root_agent.clone()],
            "blank direct names must not create child history"
        );
        assert!(
            store.lease_ops().iter().all(|op| op.agent_id == root_agent),
            "blank direct names must reject before child claims or reservation"
        );
        assert!(
            spawned.recv().now_or_never().is_none(),
            "rejected blank names must not emit a spawn event"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn spawn_hook_cannot_clear_or_blank_a_fresh_child_name() {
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
                let context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .ok()
                    .flatten()
                    .expect("agent context");
                Box::pin(async move {
                    if context.depth > 0 {
                        Ok(common::text_response("child done"))
                    } else if has_tool_result(&request) {
                        Ok(common::text_response("parent done"))
                    } else {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("hook-name-child", "delegate", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    for (name, task) in [
                        ("Cleared Fresh Child", "hook clears name"),
                        ("Blanked Fresh Child", "hook blanks name"),
                        ("Kept Fresh Child", "hook keeps name"),
                    ] {
                        let outcome = spawner
                            .run_subagent(
                                &scope,
                                None,
                                subagent_spec(name, task, ContextMode::Isolated),
                            )
                            .await;
                        outcomes.lock().unwrap().push(outcome);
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
        let seen: Arc<Mutex<Vec<(String, Option<String>)>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_for_hook = Arc::clone(&seen);
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                0,
                move |_scope: &Scope, payload: &mut SubagentSpawnHookPayload| {
                    let seen = Arc::clone(&seen_for_hook);
                    Box::pin(async move {
                        let task = payload.request.task.clone();
                        seen.lock()
                            .unwrap()
                            .push((task.clone(), payload.request.name.clone()));
                        match task.as_str() {
                            "hook clears name" => payload.request.name = None,
                            "hook blanks name" => {
                                payload.request.name = Some(" \t ".to_string())
                            }
                            _ => {}
                        }
                        Ok(HookOutcome::Continue)
                    })
                },
            )
            .unwrap();
        let session = harness.create_session().await;
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "hook-fresh-name", "parent ask")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("hook-fresh-name")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 3);
        for outcome in &outcomes[..2] {
            match outcome
                .as_ref()
                .expect_err("post-hook blank name must be rejected")
            {
                CoreError::Config(message) => {
                    assert!(message.contains("nonblank"), "{message}");
                }
                other => panic!("unexpected post-hook blank-name error: {other:?}"),
            }
        }
        let kept = outcomes[2]
            .as_ref()
            .expect("post-hook valid name must still spawn");
        let kept_id = kept.child_agent_id.clone();
        assert_eq!(kept.status, TurnCompletionStatus::Completed);
        drop(outcomes);
        let seen = seen.lock().unwrap();
        assert_eq!(
            *seen,
            vec![
                ("hook clears name".to_string(), Some("Cleared Fresh Child".to_string())),
                ("hook blanks name".to_string(), Some("Blanked Fresh Child".to_string())),
                ("hook keeps name".to_string(), Some("Kept Fresh Child".to_string())),
            ]
        );
        drop(seen);
        let children = store.child_conversations(&session.session_id);
        assert_eq!(children.len(), 1, "rejected hook names register no child");
        assert_eq!(children[0].child_agent_id, kept_id);
        assert_eq!(children[0].title.as_deref(), Some("Kept Fresh Child"));
        assert!(store.forks().is_empty());
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let message_agents: Vec<AgentId> = store
            .session_messages(&session.session_id)
            .into_iter()
            .filter(|(_, messages)| !messages.is_empty())
            .map(|(agent_id, _)| agent_id)
            .collect();
        assert_eq!(message_agents.len(), 2);
        assert!(message_agents.contains(&root_agent));
        assert!(message_agents.contains(&kept_id));
        let event = spawned.recv().await.expect("kept child spawn event");
        assert_eq!(event.payload.child_agent_id, kept_id);
        assert!(
            spawned.recv().now_or_never().is_none(),
            "rejected hook names must not emit spawn events"
        );
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-ACC-16
#[tokio::test]
async fn default_task_role_inherits_session_models_and_fallbacks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "config-primary".to_string(),
            default_model: "default-model".to_string(),
            fallback_models: vec!["config-fallback/config-model:default".to_string()],
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let primary_responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if last_user_content(&request) == "sub task" {
                    Box::pin(async move {
                        Err(CoreError::External {
                            extension: "subagent-role-tests".to_string(),
                            message: "session primary failed before streaming".to_string(),
                        })
                    })
                } else if last_is_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("delegate-1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let fallback_responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > { Box::pin(async move { Ok(common::text_response("subagent done")) }) },
        );
        let primary = FakeProvider::new("session-primary", primary_responder);
        let fallback = FakeProvider::new("session-fallback", fallback_responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = role_delegate_executor(
            Arc::clone(&outcomes),
            "Task Role Child",
            "sub task",
            "task",
            ContextMode::Isolated,
            None,
        );
        let primary_for_setup = Arc::clone(&primary);
        let fallback_for_setup = Arc::clone(&fallback);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(primary_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("tool executor service");
        })
        .await;

        let roles = harness.spawner.available_roles();
        assert_eq!(roles.len(), 1);
        assert_eq!(roles[0].name, "task");
        assert_eq!(
            roles[0].description,
            "General-purpose subagent matching the main agent's model and settings"
        );

        let mut metadata = BTreeMap::new();
        metadata.insert("model".to_string(), "session-primary/session-model:high".to_string());
        metadata.insert(
            "model_fallbacks".to_string(),
            "session-fallback/session-backup:low".to_string(),
        );
        let session = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                metadata,
                None,
                None,
            )
            .await
            .expect("create session with model metadata")
            .outcome.meta;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "task-role", "parent task")
            .await;
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("task-role")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let primary_request = primary.request(1);
        assert_eq!(primary_request.provider, "session-primary");
        assert_eq!(primary_request.model, "session-model");
        assert_eq!(primary_request.thinking_level, Some(ThinkingLevel::High));
        let fallback_request = fallback.request(0);
        assert_eq!(fallback_request.provider, "session-fallback");
        assert_eq!(fallback_request.model, "session-backup");
        assert_eq!(fallback_request.thinking_level, Some(ThinkingLevel::Low));
        assert_eq!(last_user_content(&fallback_request), "sub task");

        let child_context = fallback
            .scope(0)
            .get_inherited(&keys::AGENT_CONTEXT)
            .expect("child context lookup")
            .expect("child agent context");
        assert_eq!(child_context.role.as_deref(), Some("task"));
        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0]
                .as_ref()
                .expect("default task role spawn")
                .status,
            TurnCompletionStatus::Completed
        );
        drop(outcomes);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-ACC-16
#[tokio::test]
async fn unknown_role_is_rejected_when_default_roles_are_enabled() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "parent".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if last_is_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("delegate-1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("parent", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = role_delegate_executor(
            Arc::clone(&outcomes),
            "Unknown Role Child",
            "sub task",
            "unknown",
            ContextMode::Isolated,
            None,
        );
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("tool executor service");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "unknown-role", "parent task")
            .await;
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("unknown-role")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 2, "unknown role must not start a child turn");

        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        match outcomes[0].as_ref().expect_err("unknown role must be rejected") {
            CoreError::Config(message) => assert!(message.contains("unknown")),
            other => panic!("unexpected error: {other:?}"),
        }
        drop(outcomes);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-ACC-16
#[tokio::test]
async fn configured_roles_exclude_and_reject_the_implicit_task_role() {
    within(async {
        let mut roles = BTreeMap::new();
        roles.insert(
            "reviewer".to_string(),
            AgentRoleConfig {
                description: "Reviews code changes".to_string(),
                ..AgentRoleConfig::default()
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "parent".to_string(),
            roles,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if last_is_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("delegate-1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let provider = FakeProvider::new("parent", responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = role_delegate_executor(
            Arc::clone(&outcomes),
            "Task Role Child",
            "sub task",
            "task",
            ContextMode::Isolated,
            None,
        );
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("tool executor service");
        })
        .await;
        let available = harness.spawner.available_roles();
        assert_eq!(available.len(), 1);
        assert_eq!(available[0].name, "reviewer");
        assert_eq!(available[0].description, "Reviews code changes");

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "task-role", "parent task")
            .await;
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("task-role")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 2, "undefined task role must not start a child turn");

        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        match outcomes[0].as_ref().expect_err("undefined task role must be rejected") {
            CoreError::Config(message) => assert!(message.contains("task")),
            other => panic!("unexpected error: {other:?}"),
        }
        drop(outcomes);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-02, AGT-ACC-16, PROTO-API-01, PROTO-API-12
#[tokio::test]
async fn configured_role_applies_routing_limits_prompt_and_tool_narrowing() {
    within(async {
        let mut roles = BTreeMap::new();
        roles.insert(
            "reviewer".to_string(),
            AgentRoleConfig {
                scope: RoleScope::All,
                description: "Reviews code changes".to_string(),
                model: Some("role-primary/role-model:default".to_string()),
                fallback_models: vec!["role-fallback/role-backup:low".to_string()],
                system_prompt: Some("Review changes carefully".to_string()),
                allowed_tools: Some(vec!["read".to_string(), "write".to_string()]),
                max_iterations: Some(1),
                temperature: Some(0.75),
                max_tokens: Some(321),
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "parent".to_string(),
            default_model: "parent-model".to_string(),
            fallback_models: vec!["config-fallback/config-backup:default".to_string()],
            temperature: Some(0.25),
            max_tokens: Some(999),
            max_tool_iterations: 4,
            max_retries: 0,
            roles,
            ..AgentRuntimeConfig::default()
        };
        let parent_responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if last_is_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("delegate-1", "delegate", &[])],
                        ))
                    })
                }
            },
        );
        let primary_responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Err(CoreError::External {
                        extension: "subagent-role-tests".to_string(),
                        message: "role primary failed before streaming".to_string(),
                    })
                })
            },
        );
        let fallback_responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Ok(common::tool_response(
                        "calling the narrowed tool",
                        vec![common::tool_call("write-1", "write", &[])],
                    ))
                })
            },
        );
        let parent = FakeProvider::new("parent", parent_responder);
        let primary = FakeProvider::new("role-primary", primary_responder);
        let fallback = FakeProvider::new("role-fallback", fallback_responder);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = role_delegate_executor(
            Arc::clone(&outcomes),
            "Configured Role Child",
            "role task",
            "reviewer",
            ContextMode::Isolated,
            Some(vec!["write".to_string()]),
        );
        let parent_for_setup = Arc::clone(&parent);
        let primary_for_setup = Arc::clone(&primary);
        let fallback_for_setup = Arc::clone(&fallback);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(parent_for_setup));
            providers.declare_provider(as_provider(primary_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("tool executor service");
        })
        .await;
        let available = harness.spawner.available_roles();
        assert_eq!(available.len(), 1);
        assert_eq!(available[0].name, "reviewer");

        let session = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::from([(
                    "model".to_string(),
                    "parent/parent-model:high".to_string(),
                )]),
                None,
                None,
            )
            .await
            .expect("create session with inherited thinking level")
            .outcome.meta;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let source = OperationSource::cli(true);
        let operation_id = common::operation_id();
        harness
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                TurnSubmittedEvent { session_id: session.session_id.clone(),
                turn_id: TurnId::new("configured-role"),
                input: "parent task".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source,
                operation_id: Some(operation_id.clone()), },
            )
            .await;
        let completion = Harness::next_completion(
            &mut completed,
            &TurnId::new("configured-role"),
        )
        .await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);
        let max_iterations = messages
            .recv()
            .await
            .expect("max-iteration child operation message");
        assert_eq!(max_iterations.payload.kind, "subagent.max_iterations");
        assert_eq!(
            max_iterations.payload.operation_id,
            Some(operation_id)
        );
        assert_eq!(max_iterations.payload.source, source);
        assert_eq!(max_iterations.payload.status, ActivityStatus::Failed);

        assert_eq!(parent.request(0).thinking_level, Some(ThinkingLevel::High));
        assert_eq!(
            parent.request(0).streaming_timeout_ms,
            Some(config.streaming_timeout_ms)
        );
        let primary_request = primary.request(0);
        assert_eq!(primary_request.provider, "role-primary");
        assert_eq!(primary_request.model, "role-model");
        assert_eq!(primary_request.thinking_level, None);
        common::assert_legacy_prompt_composed(
            primary_request.system_prompt.as_deref(),
            "Review changes carefully",
            "role-primary/role-model:default",
        );
        assert_eq!(primary_request.temperature, Some(0.75));
        assert_eq!(primary_request.max_tokens, Some(321));

        assert_eq!(fallback.call_count(), 1, "role fallback must be tried before streaming");
        let fallback_request = fallback.request(0);
        assert_eq!(fallback_request.provider, "role-fallback");
        assert_eq!(fallback_request.model, "role-backup");
        assert_eq!(fallback_request.thinking_level, Some(ThinkingLevel::Low));
        common::assert_legacy_prompt_composed(
            fallback_request.system_prompt.as_deref(),
            "Review changes carefully",
            "role-fallback/role-backup:low",
        );
        assert_eq!(fallback_request.temperature, Some(0.75));
        assert_eq!(fallback_request.max_tokens, Some(321));
        assert_eq!(
            fallback_request.streaming_timeout_ms,
            Some(config.streaming_timeout_ms)
        );

        let child_context = fallback
            .scope(0)
            .get_inherited(&keys::AGENT_CONTEXT)
            .expect("child context lookup")
            .expect("child agent context");
        assert_eq!(child_context.role.as_deref(), Some("reviewer"));
        assert_eq!(child_context.allowed_tools, Some(vec!["write".to_string()]));
        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0]
                .as_ref()
                .expect("configured role spawn")
                .status,
            TurnCompletionStatus::MaxIterationsReached
        );
        drop(outcomes);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-ACC-16, AGT-API-05
#[tokio::test]
async fn configured_roles_and_child_overrides_follow_session_selection_precedence() {
    within(async {
        let mut roles = BTreeMap::new();
        roles.insert(
            "worker".to_string(),
            AgentRoleConfig {
                description: "Inherits the session model selection".to_string(),
                ..AgentRoleConfig::default()
            },
        );
        roles.insert(
            "reviewer".to_string(),
            AgentRoleConfig {
                description: "Uses its role model and fallback".to_string(),
                model: Some("role/role-model:high".to_string()),
                fallback_models: vec!["role-fallback/role-backup:low".to_string()],
                ..AgentRoleConfig::default()
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "config-primary".to_string(),
            default_model: "config-model".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["config-fallback/config-backup:default".to_string()],
            roles,
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let session_provider = FakeProvider::new(
            "session",
            Arc::new(
                |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    if last_user_content(&request) == "role default task" {
                        Box::pin(async move {
                            Err(CoreError::External {
                                extension: "subagent-role-tests".to_string(),
                                message: "session primary failed before streaming".to_string(),
                            })
                        })
                    } else if last_is_tool_result(&request) {
                        Box::pin(async move { Ok(common::text_response("parent done")) })
                    } else {
                        Box::pin(async move {
                            Ok(common::tool_response(
                                "delegating",
                                vec![common::tool_call("delegate-1", "delegate", &[])],
                            ))
                        })
                    }
                },
            ),
        );
        let session_fallback = FakeProvider::new(
            "session-fallback",
            Arc::new(
                |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move { Ok(common::text_response("session fallback done")) })
                },
            ),
        );
        let explicit = FakeProvider::new(
            "explicit",
            Arc::new(
                |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move {
                        Err(CoreError::External {
                            extension: "subagent-role-tests".to_string(),
                            message: "explicit primary failed before streaming".to_string(),
                        })
                    })
                },
            ),
        );
        let role_provider = FakeProvider::new(
            "role",
            Arc::new(
                |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move { Ok(common::text_response("role primary done")) })
                },
            ),
        );
        let role_fallback = FakeProvider::new(
            "role-fallback",
            Arc::new(
                |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move { Ok(common::text_response("role fallback done")) })
                },
            ),
        );
        let config_fallback = FakeProvider::new(
            "config-fallback",
            Arc::new(
                |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move { Ok(common::text_response("config fallback done")) })
                },
            ),
        );
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let step = Arc::new(AtomicUsize::new(0));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            let step = Arc::clone(&step);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                let step = Arc::clone(&step);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    match step.fetch_add(1, Ordering::SeqCst) {
                        0 => {
                            let mut spec =
                                subagent_spec("Worker Role Child", "role default task", ContextMode::Isolated);
                            spec.role = Some("worker".to_string());
                            let outcome = spawner.run_subagent(&scope, None, spec).await;
                            outcomes.lock().unwrap().push(outcome);
                        }
                        _ => {
                            let mut spec =
                                subagent_spec("Reviewer Override Child", "override task", ContextMode::Isolated);
                            spec.role = Some("reviewer".to_string());
                            spec.provider_override = Some("explicit".to_string());
                            spec.model_override = Some("explicit-model".to_string());
                            spec.thinking_level = Some(ThinkingLevel::Medium);
                            let outcome = spawner.run_subagent(&scope, None, spec).await;
                            outcomes.lock().unwrap().push(outcome);
                        }
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let session_for_setup = Arc::clone(&session_provider);
        let session_fallback_for_setup = Arc::clone(&session_fallback);
        let explicit_for_setup = Arc::clone(&explicit);
        let role_for_setup = Arc::clone(&role_provider);
        let role_fallback_for_setup = Arc::clone(&role_fallback);
        let config_fallback_for_setup = Arc::clone(&config_fallback);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(session_for_setup));
            providers.declare_provider(as_provider(session_fallback_for_setup));
            providers.declare_provider(as_provider(explicit_for_setup));
            providers.declare_provider(as_provider(role_for_setup));
            providers.declare_provider(as_provider(role_fallback_for_setup));
            providers.declare_provider(as_provider(config_fallback_for_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("tool executor service");
        })
        .await;

        let mut metadata = BTreeMap::new();
        metadata.insert(
            "model".to_string(),
            "session/session-model:max".to_string(),
        );
        metadata.insert(
            "model_fallbacks".to_string(),
            "session-fallback/session-backup:minimal".to_string(),
        );
        let session = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                metadata,
                None,
                None,
            )
            .await
            .expect("create session with selection")
            .outcome.meta;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "precedence-one", "parent task one")
            .await;
        let first =
            Harness::next_completion(&mut completed, &TurnId::new("precedence-one")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        harness
            .submit(&session.session_id, "precedence-two", "parent task two")
            .await;
        let second =
            Harness::next_completion(&mut completed, &TurnId::new("precedence-two")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);

        let outcomes = outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 2);
        let session_child = outcomes[0]
            .as_ref()
            .expect("worker role child")
            .clone();
        assert_eq!(session_child.status, TurnCompletionStatus::Completed);
        assert_eq!(session_child.output, "session fallback done");
        let override_child = outcomes[1]
            .as_ref()
            .expect("explicit override child")
            .clone();
        assert_eq!(override_child.status, TurnCompletionStatus::Completed);
        assert_eq!(override_child.output, "role fallback done");
        drop(outcomes);

        let worker_primary = session_provider
            .requests()
            .into_iter()
            .find(|request| last_user_content(request) == "role default task")
            .expect("worker child request uses the session primary");
        assert_eq!(worker_primary.provider, "session");
        assert_eq!(worker_primary.model, "session-model");
        assert_eq!(worker_primary.thinking_level, Some(ThinkingLevel::Max));
        let session_fallback_requests = session_fallback.requests();
        assert_eq!(session_fallback_requests.len(), 1);
        assert_eq!(session_fallback_requests[0].provider, "session-fallback");
        assert_eq!(session_fallback_requests[0].model, "session-backup");
        assert_eq!(
            session_fallback_requests[0].thinking_level,
            Some(ThinkingLevel::Minimal)
        );
        assert_eq!(
            last_user_content(&session_fallback_requests[0]),
            "role default task"
        );

        let explicit_requests = explicit.requests();
        assert_eq!(explicit_requests.len(), 1);
        assert_eq!(explicit_requests[0].provider, "explicit");
        assert_eq!(explicit_requests[0].model, "explicit-model");
        assert_eq!(
            explicit_requests[0].thinking_level,
            Some(ThinkingLevel::Medium)
        );
        assert_eq!(last_user_content(&explicit_requests[0]), "override task");
        let role_fallback_requests = role_fallback.requests();
        assert_eq!(role_fallback_requests.len(), 1);
        assert_eq!(role_fallback_requests[0].provider, "role-fallback");
        assert_eq!(role_fallback_requests[0].model, "role-backup");
        assert_eq!(
            role_fallback_requests[0].thinking_level,
            Some(ThinkingLevel::Low)
        );
        assert_eq!(
            last_user_content(&role_fallback_requests[0]),
            "override task"
        );
        assert_eq!(role_provider.call_count(), 0);
        assert_eq!(config_fallback.call_count(), 0);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn timed_out_subagent_keeps_completed_provider_observations() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Ok(match index {
                        0 => common::tool_response(
                            "delegating",
                            vec![common::tool_call("delegate", "delegate", &[])],
                        ),
                        1 => {
                            let mut response = common::tool_response(
                                "child has work",
                                vec![common::tool_call("blocked", "blocked", &[])],
                            );
                            response.usage.measured.input_tokens = Some(13);
                            response
                        }
                        _ => common::text_response("parent done"),
                    })
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let child_tool_started = Gate::new();
        let hold_child_tool = Gate::new();
        let child_statuses = Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let child_tool_started = child_tool_started.clone();
            let hold_child_tool = hold_child_tool.clone();
            let child_statuses = Arc::clone(&child_statuses);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_tool_started = child_tool_started.clone();
                let hold_child_tool = hold_child_tool.clone();
                let child_statuses = Arc::clone(&child_statuses);
                Box::pin(async move {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    if context.depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let mut spec = subagent_spec("Timed Out Child", "slow child", ContextMode::Isolated);
                        spec.timeout_ms = Some(100);
                        let result = spawner.run_subagent(&scope, None, spec).await?;
                        child_statuses.lock().unwrap().push(result.status);
                    } else {
                        child_tool_started.open();
                        hold_child_tool.wait().await;
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let store = MemoryStore::new();
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider_for_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("register executor");
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("register store");
        })
        .await;

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let source = OperationSource::cli(true);
        let operation_id = common::operation_id();
        harness
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                TurnSubmittedEvent { session_id: session.session_id.clone(),
                turn_id: TurnId::new("child-timeout"),
                input: "parent task".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source,
                operation_id: Some(operation_id.clone()), },
            )
            .await;
        child_tool_started.wait().await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("child-timeout")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(*child_statuses.lock().unwrap(), vec![TurnCompletionStatus::Failed]);
        let failure = messages
            .recv()
            .await
            .expect("child failure operation message");
        assert_eq!(failure.payload.kind, "subagent.failed");
        assert_eq!(failure.payload.operation_id, Some(operation_id));
        assert_eq!(failure.payload.source, source);
        assert_eq!(failure.payload.status, ActivityStatus::Failed);
        let failure_summary = failure.payload.content.to_ascii_lowercase();
        assert!(failure_summary.contains("child"));
        assert!(failure_summary.contains("fail"));
        assert!(!failure_summary.contains("parent task"));
        assert!(!failure_summary.contains("child has work"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("child failure emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }

        let records = store.turn_metrics(&session.session_id);
        let child = records
            .iter()
            .find(|record| record.parent_record_id.is_some())
            .expect("timed-out child record");
        assert_eq!(child.status, TurnCompletionStatus::Failed);
        assert!(!failure_summary.contains(&child.agent_id.0.to_ascii_lowercase()));
        assert_eq!(child.totals.completed_responses, 1);
        assert_eq!(child.totals.input_tokens.known_sum, 13);
        assert_eq!(child.totals.input_tokens.reported_responses, 1);
        assert_eq!(child.totals.output_tokens.reported_responses, 0);
        assert_eq!(child.totals.tool_successes, 0);
        assert_eq!(child.totals.tool_failures, 0);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn child_failure_feedback_uses_post_completion_hook_status() {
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
                    let depth = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .expect("agent context lookup")
                        .expect("agent context")
                        .depth;
                    let last_is_tool_result = last_is_tool_result(&request);
                    Box::pin(async move {
                        Ok(if depth == 0 && !last_is_tool_result {
                            common::tool_response(
                                "delegating",
                                vec![common::tool_call("hook-failure", "delegate", &[])],
                            )
                        } else if depth == 0 {
                            common::text_response("parent done")
                        } else {
                            common::text_response("private child answer")
                        })
                    })
                },
            ),
        );
        let child_result = Arc::new(Mutex::new(None::<SubagentResult>));
        let executor = FakeExecutor::new(Arc::new({
            let child_result = Arc::clone(&child_result);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_result = Arc::clone(&child_result);
                Box::pin(async move {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    if context.depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        let result = spawner
                            .run_subagent(
                                &scope,
                                None,
                                subagent_spec("Post-Hook Failure Child", "private hook task", ContextMode::Isolated),
                            )
                            .await?;
                        *child_result.lock().unwrap() = Some(result);
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
            }
        })
        .await;
        let pre_hook_status = Arc::new(Mutex::new(None::<TurnCompletionStatus>));
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                0,
                {
                    let pre_hook_status = Arc::clone(&pre_hook_status);
                    move |_scope: &Scope, payload: &mut SubagentResultHookPayload| {
                        *pre_hook_status.lock().unwrap() = Some(payload.result.status);
                        payload.result.status = TurnCompletionStatus::Failed;
                        Box::pin(async { Ok(HookOutcome::Continue) })
                    }
                },
            )
            .unwrap();

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let source = OperationSource::cli(true);
        let operation_id = common::operation_id();
        harness
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                TurnSubmittedEvent { session_id: session.session_id.clone(),
                turn_id: TurnId::new("hook-failure"),
                input: "parent task".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source,
                operation_id: Some(operation_id.clone()), },
            )
            .await;

        let parent_done =
            Harness::next_completion(&mut completed, &TurnId::new("hook-failure")).await;
        assert_eq!(parent_done.status, TurnCompletionStatus::Completed);
        assert_eq!(
            *pre_hook_status.lock().unwrap(),
            Some(TurnCompletionStatus::Completed)
        );
        let child_result = child_result
            .lock()
            .unwrap()
            .clone()
            .expect("completed child result");
        assert_eq!(child_result.status, TurnCompletionStatus::Failed);
        assert_eq!(child_result.output, "private child answer");

        let failure = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            messages.recv(),
        )
        .await
        .expect("post-hook child failure diagnostic arrives")
        .expect("operation message receiver remains open");
        assert_eq!(failure.payload.kind, "subagent.failed");
        assert_eq!(failure.payload.operation_id, Some(operation_id));
        assert_eq!(failure.payload.source, source);
        assert_eq!(failure.payload.status, ActivityStatus::Failed);
        let summary = failure.payload.content.to_ascii_lowercase();
        assert!(!summary.contains(&child_result.child_agent_id.0.to_ascii_lowercase()));
        assert!(summary.contains("child"));
        assert!(summary.contains("fail"));
        assert!(!summary.contains("private hook task"));
        assert!(!summary.contains("private child answer"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("child failure emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}


#[tokio::test]
async fn dropping_started_child_during_completion_hook_settles_cancellation_feedback() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let hook_started = Gate::new();
        let hook_dropped = Gate::new();
        let hold_hook = Gate::new();
        let pre_hook_status = Arc::new(Mutex::new(None::<TurnCompletionStatus>));
        let hook_child_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope,
                 _request: LlmRequest,
                 _index: usize|
                 -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let depth = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .expect("agent context lookup")
                        .expect("agent context")
                        .depth;
                    Box::pin(async move {
                        Ok(if depth == 0 {
                            common::tool_response(
                                "delegating",
                                vec![common::tool_call("hook-cancel", "delegate", &[])],
                            )
                        } else {
                            common::text_response("private child answer")
                        })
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
                    if context.depth == 0 {
                        let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                        spawner
                            .run_subagent(
                                &scope,
                                None,
                                subagent_spec(
                                    "Cancellation Hook Child",
                                    "private cancellation hook task",
                                    ContextMode::Isolated,
                                ),
                            )
                            .await?;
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
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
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
                    let hook_started = hook_started.clone();
                    let hook_dropped = hook_dropped.clone();
                    let hold_hook = hold_hook.clone();
                    let pre_hook_status = Arc::clone(&pre_hook_status);
                    let hook_child_id = Arc::clone(&hook_child_id);
                    move |_scope: &Scope, payload: &mut SubagentResultHookPayload| {
                        let hook_started = hook_started.clone();
                        let hook_dropped = hook_dropped.clone();
                        let hold_hook = hold_hook.clone();
                        let pre_hook_status = Arc::clone(&pre_hook_status);
                        let hook_child_id = Arc::clone(&hook_child_id);
                        let child_id = payload.result.child_agent_id.clone();
                        let status = payload.result.status.clone();
                        Box::pin(async move {
                            *pre_hook_status.lock().unwrap() = Some(status);
                            *hook_child_id.lock().unwrap() = Some(child_id);
                            let _drop_signal = OpenGateOnDrop(hook_dropped);
                            hook_started.open();
                            hold_hook.wait().await;
                            Ok(HookOutcome::Continue)
                        })
                    }
                },
            )
            .unwrap();

        let session = harness.create_session().await;
        let mut turns_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut subagents_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);
        let mut llm_responses = harness.subscribe(&topics::LLM_RESPONSE_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut tool_calls = harness.observe(&topics::TOOL_CALL_COMPLETED);
        let mut tool_batches = harness.observe(&topics::TOOL_BATCH_COMPLETED);
        let source = OperationSource::cli(true);
        let operation_id = common::operation_id();
        let releases_before = store.lease_releases();
        harness
            .publish(
                &topics::SESSION_TURN_SUBMITTED,
                TurnSubmittedEvent { session_id: session.session_id.clone(),
                turn_id: TurnId::new("hook-cancel-turn"),
                input: "parent task".to_string(), images: Vec::new(), source_frontend: "test".to_string(), source,
                operation_id: Some(operation_id.clone()), },
            )
            .await;

        hook_started.wait().await;
        assert_eq!(
            *pre_hook_status.lock().unwrap(),
            Some(TurnCompletionStatus::Completed)
        );
        assert_eq!(store.lease_releases(), releases_before);
        assert_eq!(
            llm_responses.recv().await.expect("parent model response").payload.message.content,
            "delegating"
        );
        assert_eq!(
            llm_responses.recv().await.expect("child model response").payload.message.content,
            "private child answer"
        );

        assert!(harness
            .controller
            .cancel_turn(
                common::operation_context(),
                &session.session_id,
                Some(&TurnId::new("hook-cancel-turn")),
            )
            .await
            .expect("cancel parent turn")
            .outcome
            .accepted);
        hook_dropped.wait().await;
        let cancelled =
            Harness::next_completion(&mut turns_completed, &TurnId::new("hook-cancel-turn"))
                .await;
        assert_eq!(cancelled.status, TurnCompletionStatus::Cancelled);
        assert_eq!(cancelled.operation_id, Some(operation_id.clone()));
        assert_eq!(store.lease_releases(), releases_before + 1);

        let diagnostic = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            messages.recv(),
        )
        .await
        .expect("lease-held cancellation diagnostic arrives")
        .expect("operation message receiver remains open");
        assert_eq!(diagnostic.payload.kind, "subagent.cancelled");
        assert_eq!(diagnostic.payload.operation_id, Some(operation_id));
        assert_eq!(diagnostic.payload.source, source);
        assert_eq!(diagnostic.payload.status, ActivityStatus::Cancelled);
        let summary = diagnostic.payload.content.to_ascii_lowercase();
        assert!(summary.contains("child"));
        assert!(summary.contains("cancel"));
        assert!(!summary.contains("private cancellation hook task"));
        assert!(!summary.contains("private child answer"));
        let child_id = hook_child_id
            .lock()
            .unwrap()
            .clone()
            .expect("started child's structured ID");
        assert!(!summary.contains(&child_id.0.to_ascii_lowercase()));

        tokio::select! {
            biased;
            _ = subagents_completed.recv() => panic!("abandoned child emitted a completion event"),
            _ = llm_responses.recv() => panic!("cancellation invented another model terminal"),
            _ = tool_calls.recv() => panic!("cancellation invented a tool-call terminal"),
            _ = tool_batches.recv() => panic!("cancellation invented a tool-batch terminal"),
            _ = messages.recv() => panic!("abandoned child emitted multiple diagnostics"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn resume_uses_existing_child_history_and_parent_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let older_history = older_completed_batch_history();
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
                        let task = last_user_content(&request);
                        let response = if context.depth == 0 && last_is_tool_result(&request) {
                            common::text_response("parent done")
                        } else if context.depth == 0 && task == "parent task" {
                            common::tool_response(
                                "parent current batch",
                                vec![
                                    common::tool_call("parent-call-1", "delegate", &[]),
                                    common::tool_call("parent-call-2", "companion", &[]),
                                ],
                            )
                        } else if context.depth > 0 && task == "initial child task" {
                            common::text_response("answer-initial")
                        } else if context.depth > 0 && task == "resumed child task" {
                            common::text_response("answer-resumed")
                        } else {
                            return Err(CoreError::Config(format!(
                                "unexpected request for {} with task {task}",
                                context.agent_id.0
                            )));
                        };
                        Ok(response)
                    })
                },
            ),
        );
        let store = MemoryStore::new();
        let store_for_executor = Arc::clone(&store);
        let provider_for_executor = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let provider = Arc::clone(&provider_for_executor);
                let store = Arc::clone(&store_for_executor);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let parent_context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    let parent_agent = parent_context.agent_id.clone();
                    let session_id = parent_context.session_id.clone();
                    let provider_calls_before_self_resume = provider.call_count();
                    let self_resume = common::direct_resume(
                        parent_agent,
                        Some("impossible root child"),
                    );
                    assert!(spawner
                        .resume_subagent(&scope, None, self_resume)
                        .await
                        .is_err());
                    assert_eq!(provider.call_count(), provider_calls_before_self_resume);
                    let mut first =
                        subagent_spec("Original child name", "initial child task", ContextMode::ForkedSnapshot);
                    first.allowed_tools =
                        Some(vec!["delegate".to_string(), "companion".to_string()]);
                    let first_result =
                        spawner.run_subagent(&scope, None, first).await?;
                    let initial_registration = store
                        .child_conversation(&session_id, &first_result.child_agent_id)
                        .expect("initial child registration");
                    assert!(initial_registration.created_at.is_some());
                    assert_eq!(initial_registration.resumed_at, None);
                    let resume = common::direct_resume(
                        first_result.child_agent_id.clone(),
                        Some("resumed child task"),
                    );
                    let calls_before_rejections = provider.call_count();
                    let mismatch = common::direct_resume(
                        rcode_protocol::AgentId::new("mismatch-child"),
                        Some("resumed child task"),
                    );
                    assert!(spawner.resume_subagent(&scope, None, mismatch).await.is_err());
                    let role_mismatch = common::direct_resume(
                        rcode_protocol::AgentId::new("role-mismatch-child"),
                        Some("resumed child task"),
                    );
                    assert!(spawner
                        .resume_subagent(&scope, None, role_mismatch)
                        .await
                        .is_err());
                    let unavailable_role = common::direct_resume(
                        rcode_protocol::AgentId::new("retired-child"),
                        Some("resumed child task"),
                    );
                    assert!(spawner
                        .resume_subagent(&scope, None, unavailable_role)
                        .await
                        .is_err());
                    let unowned = common::direct_resume(
                        rcode_protocol::AgentId::new("unowned-child"),
                        Some("resumed child task"),
                    );
                    assert!(spawner.resume_subagent(&scope, None, unowned).await.is_err());
                    let unknown = common::direct_resume(
                        rcode_protocol::AgentId::new("unknown-child"),
                        Some("resumed child task"),
                    );
                    assert!(spawner.resume_subagent(&scope, None, unknown).await.is_err());
                    assert_eq!(provider.call_count(), calls_before_rejections);
                    let still_unresumed = store
                        .child_conversation(&session_id, &first_result.child_agent_id)
                        .expect("invalid resumes do not unregister the child");
                    assert_eq!(still_unresumed.created_at, initial_registration.created_at);
                    assert_eq!(still_unresumed.resumed_at, None);
                    let resumed = spawner.resume_subagent(&scope, None, resume).await?;
                    assert_eq!(resumed.child_agent_id, first_result.child_agent_id);
                    let resumed_registration = store
                        .child_conversation(&session_id, &first_result.child_agent_id)
                        .expect("resumed child registration");
                    assert_eq!(resumed_registration.created_at, initial_registration.created_at);
                    assert!(resumed_registration.resumed_at.is_some());
                    assert_eq!(
                        resumed_registration.title.as_deref(),
                        Some("Original child name")
                    );
                    Ok(common::ok_results(&calls))
                })
            },
        ));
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
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: root_agent.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::ForkedSnapshot,
                created_at: None,
                resumed_at: None,
            },
        );
        store.seed_messages(&session.session_id, &root_agent, older_history.clone());
        let mismatch_child = AgentId::new("mismatch-child");
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: mismatch_child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::ForkedSnapshot,
                created_at: None,
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &mismatch_child,
            &root_agent,
            None,
            ContextMode::SharedWorkspace,
        );
        let role_mismatch_child = AgentId::new("role-mismatch-child");
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: role_mismatch_child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::ForkedSnapshot,
                created_at: None,
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &role_mismatch_child,
            &root_agent,
            Some("task".to_string()),
            ContextMode::ForkedSnapshot,
        );
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: AgentId::new("unowned-child"),
                parent_agent_id: AgentId::new("other-parent"),
                role: None,
                title: None,
                context_mode: ContextMode::ForkedSnapshot,
                created_at: None,
                resumed_at: None,
            },
        );
        let retired_child = AgentId::new("retired-child");
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: retired_child.clone(),
                parent_agent_id: root_agent.clone(),
                role: Some("retired".to_string()),
                title: None,
                context_mode: ContextMode::ForkedSnapshot,
                created_at: None,
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &retired_child,
            &root_agent,
            Some("retired".to_string()),
            ContextMode::ForkedSnapshot,
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "resume", "parent task").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("resume")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        // Every operation of the completed turn, including child spawn and resume, must use the
        // one propagated parent turn lease. Post-turn child inspection below may legitimately
        // acquire its own standalone lease after the turn lease is released, so snapshot the
        // turn's operations before invoking it.
        let turn_lease_ops = store.lease_ops();
        let lease_ids: Vec<_> = turn_lease_ops.iter().map(|op| op.lease_id).collect();
        assert!(!lease_ids.is_empty());
        assert!(lease_ids.iter().all(|id| *id == lease_ids[0]));
        assert!(turn_lease_ops.iter().any(|op| op.agent_id == root_agent));

        let child_runs: Vec<_> = provider
            .scopes()
            .into_iter()
            .zip(provider.requests())
            .filter_map(|(scope, request)| {
                let context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .unwrap()
                    .unwrap();
                (context.depth > 0).then_some((context.agent_id.clone(), scope, request))
            })
            .collect();
        let (child_id, first_scope, first_request) = child_runs
            .iter()
            .find(|(_, _, request)| last_user_content(request) == "initial child task")
            .expect("initial child task request");
        let (resumed_id, resumed_scope, resumed_request) = child_runs
            .iter()
            .find(|(agent_id, _, request)| {
                agent_id == child_id && last_user_content(request) == "resumed child task"
            })
            .expect("resumed child task request for same child");
        assert_eq!(resumed_id, child_id);
        let first_context = first_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        let resumed_context = resumed_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        assert_eq!(first_context.allowed_tools, resumed_context.allowed_tools);
        assert_eq!(
            resumed_context.allowed_tools,
            Some(vec!["delegate".to_string(), "companion".to_string()])
        );
        assert_eq!(first_context.agent_id, resumed_context.agent_id);
        assert_eq!(last_user_content(first_request), "initial child task");
        assert_eq!(last_user_content(resumed_request), "resumed child task");
        let first_turn = first_scope
            .get_inherited(&keys::TURN_STATE)
            .unwrap()
            .unwrap()
            .turn_id;
        let resumed_turn = resumed_scope
            .get_inherited(&keys::TURN_STATE)
            .unwrap()
            .unwrap()
            .turn_id;
        assert_ne!(first_turn, resumed_turn);

        let history = store.messages(&session.session_id, child_id);
        assert_eq!(
            &history[..older_history.len()],
            older_history.as_slice(),
            "resume and fork retain the old completed batch and opaque metadata"
        );
        let contents: Vec<_> = history.iter().map(|message| message.content.as_str()).collect();
        let mut expected_contents: Vec<_> = older_history
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        expected_contents.extend([
            "parent task",
            "initial child task",
            "answer-initial",
            "resumed child task",
            "answer-resumed",
        ]);
        assert_eq!(contents, expected_contents);
        assert!(history
            .iter()
            .all(|message| message.content != "parent current batch"));
        assert!(history.iter().all(|message| message
            .tool_calls
            .iter()
            .all(|call| call.id != "parent-call-1" && call.id != "parent-call-2")));
        let root_record = &done
            .turn_metrics
            .as_ref()
            .expect("root live metrics")
            .record;
        let initial_task = history
            .iter()
            .find(|message| message.role == Role::User && message.content == "initial child task")
            .expect("initial child execution input");
        let initial_task_anchor = turn_display_anchor(initial_task);
        assert_eq!(initial_task_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(&initial_task_anchor.agent_id, child_id);
        assert_eq!(initial_task_anchor.turn_id, first_turn);
        assert_eq!(initial_task_anchor.root_record_id, root_record.record_id);
        assert_eq!(
            initial_task_anchor.parent_record_id.as_deref(),
            Some(root_record.record_id.as_str())
        );
        assert_eq!(
            initial_task_anchor.parent_agent_id.as_ref(),
            Some(&root_agent)
        );
        assert_eq!(initial_task_anchor.root_reply_ordinal, None);
        let resumed_task = history
            .iter()
            .find(|message| message.role == Role::User && message.content == "resumed child task")
            .expect("resumed child execution input");
        let resumed_task_anchor = turn_display_anchor(resumed_task);
        assert_eq!(resumed_task_anchor.kind, TurnDisplayAnchorKind::ExecutionInput);
        assert_eq!(&resumed_task_anchor.agent_id, child_id);
        assert_eq!(resumed_task_anchor.turn_id, resumed_turn);
        assert_eq!(resumed_task_anchor.root_record_id, root_record.record_id);
        assert_eq!(
            resumed_task_anchor.parent_record_id.as_deref(),
            Some(root_record.record_id.as_str())
        );
        assert_eq!(
            resumed_task_anchor.parent_agent_id.as_ref(),
            Some(&root_agent)
        );
        assert_ne!(initial_task_anchor.record_id, resumed_task_anchor.record_id);
        let initial_reply = history
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "answer-initial")
            .expect("initial accepted child reply");
        let initial_reply_anchor = turn_display_anchor(initial_reply);
        assert_eq!(initial_reply_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(initial_reply_anchor.record_id, initial_task_anchor.record_id);
        assert_eq!(initial_reply_anchor.root_record_id, root_record.record_id);
        assert_eq!(initial_reply_anchor.root_reply_ordinal, Some(1));
        let resumed_reply = history
            .iter()
            .find(|message| message.role == Role::Assistant && message.content == "answer-resumed")
            .expect("resumed accepted child reply");
        let resumed_reply_anchor = turn_display_anchor(resumed_reply);
        assert_eq!(resumed_reply_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(resumed_reply_anchor.record_id, resumed_task_anchor.record_id);
        assert_eq!(resumed_reply_anchor.root_record_id, root_record.record_id);
        assert_eq!(resumed_reply_anchor.root_reply_ordinal, Some(2));
        assert_eq!(
            initial_reply_anchor.parent_record_id.as_deref(),
            Some(root_record.record_id.as_str())
        );
        assert_eq!(
            resumed_reply_anchor.parent_record_id.as_deref(),
            Some(root_record.record_id.as_str())
        );
        assert_eq!(store.forks().len(), 1, "resuming must not fork again");
        assert_eq!(store.forks()[0].2, child_id.clone());
        let listed = harness
            .controller
            .list_subagents(&session.session_id)
            .await
            .expect("list resumed child")
            .expect("child listing is supported");
        let child_summary = listed
            .iter()
            .find(|summary| &summary.child_agent_id == child_id)
            .expect("resumed child registration");
        assert_eq!(
            child_summary.title.as_deref(),
            Some("Original child name"),
            "resuming with a different name preserves the registered title"
        );

        let parent_history = store.messages(&session.session_id, &root_agent);
        assert_eq!(
            &parent_history[..older_history.len()],
            older_history.as_slice()
        );
        let active_batch = parent_history
            .iter()
            .find(|message| message.content == "parent current batch")
            .expect("parent keeps its complete active batch");
        assert_eq!(
            active_batch
                .tool_calls
                .iter()
                .map(|call| call.id.as_str())
                .collect::<Vec<_>>(),
            vec!["parent-call-1", "parent-call-2"]
        );
        let parent_results: Vec<_> = parent_history
            .iter()
            .filter(|message| {
                message.tool_call_id.as_deref().map_or(false, |id| {
                    ["parent-call-1", "parent-call-2"].contains(&id)
                })
            })
            .map(|message| {
                (
                    message.tool_call_id.as_deref().unwrap(),
                    message.content.as_str(),
                )
            })
            .collect();
        assert_eq!(
            parent_results,
            vec![
                ("parent-call-1", "executed:delegate"),
                ("parent-call-2", "executed:companion")
            ]
        );

        let fork_record = store.forks()[0].clone();
        assert_eq!(fork_record.1, root_agent);
        assert_eq!(fork_record.2, child_id.clone());
        let all_lease_ops = store.lease_ops();
        assert!(
            all_lease_ops.starts_with(&turn_lease_ops),
            "turn lease operations must remain the observed prefix"
        );
        let inspection_ops = &all_lease_ops[turn_lease_ops.len()..];
        if !inspection_ops.is_empty() {
            let inspection_ids: Vec<_> = inspection_ops.iter().map(|op| op.lease_id).collect();
            assert!(inspection_ids.iter().all(|id| *id == inspection_ids[0]));
            assert!(
                inspection_ops.iter().all(|op| op.operation == "load_recovery"),
                "post-turn lease operations must be child-inspection recovery reads"
            );
        }
        harness.stop().await;
    })
    .await;
}
/// Spec: AGT-API-05, TOOL-API-04: exact-ID lookup misses, completed no-task rejection, and
/// successful completed continuation stay actionable within the minimum output cap.
#[tokio::test]
async fn resume_lookup_miss_completed_task_and_continuation_are_actionable() {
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
                        let task = last_user_content(&request);
                        let response = if context.depth == 0 && last_is_tool_result(&request) {
                            common::text_response("parent done")
                        } else if context.depth == 0 {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call(
                                    "delegate",
                                    "delegate",
                                    &[],
                                )],
                            )
                        } else if task == "initial child task" {
                            common::text_response("initial answer")
                        } else if task == "continued child task" {
                            common::text_response("continued answer")
                        } else {
                            return Err(CoreError::Config(format!(
                                "unexpected request for {} with task {task}",
                                context.agent_id.0
                            )));
                        };
                        Ok(response)
                    })
                },
            ),
        );
        let provider_for_executor = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let provider = Arc::clone(&provider_for_executor);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let parent_context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    let session_id = parent_context.session_id.clone();
                    let first = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Lookup Miss Child", "initial child task", ContextMode::Isolated),
                        )
                        .await?;
                    assert_eq!(first.status, TurnCompletionStatus::Completed);
                    assert_eq!(first.output, "initial answer");
                    let child_id = first.child_agent_id.clone();
                    assert!(child_id.0.starts_with("agent-"));

                    let mut wrong = child_id.0.clone();
                    let last = wrong.pop().expect("child ID last character");
                    wrong.push(if last == 'a' { 'b' } else { 'a' });
                    let wrong_id = AgentId::new(wrong);
                    assert_eq!(wrong_id.0.len(), child_id.0.len());
                    assert_eq!(
                        wrong_id
                            .0
                            .chars()
                            .zip(child_id.0.chars())
                            .filter(|(left, right)| left != right)
                            .count(),
                        1
                    );

                    let calls_before_rejections = provider.call_count();
                    let lookup = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                wrong_id.clone(),
                                Some("continued child task"),
                            ),
                        )
                        .await
                        .expect_err("one-character wrong child ID must miss lookup");
                    let lookup_message = lookup.to_string();
                    assert!(
                        lookup_message.contains(&format!("'{}'", wrong_id.0)),
                        "{lookup_message}"
                    );
                    assert!(
                        lookup_message.contains(&format!("'{}'", session_id.0)),
                        "{lookup_message}"
                    );
                    assert!(
                        lookup_message.contains("current session"),
                        "{lookup_message}"
                    );
                    assert!(
                        lookup_message.contains(
                            "Copy the exact full ID from spawn_subagent output and retry with task"
                        ),
                        "{lookup_message}"
                    );
                    assert!(lookup_message.contains("do not guess"), "{lookup_message}");
                    assert!(
                        !lookup_message.contains(&child_id.0),
                        "lookup miss must not suggest another ID: {lookup_message}"
                    );
                    assert!(
                        lookup_message.len() <= 256,
                        "lookup diagnostic must fit the minimum output cap: {lookup_message}"
                    );

                    let no_task = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(child_id.clone(), None),
                        )
                        .await
                        .expect_err("completed child must reject an input-free retry");
                    let no_task_message = no_task.to_string();
                    assert!(
                        no_task_message.contains(&format!("'{}'", child_id.0)),
                        "{no_task_message}"
                    );
                    assert!(no_task_message.contains("completed"), "{no_task_message}");
                    assert!(
                        no_task_message.contains("new nonempty 'task'"),
                        "{no_task_message}"
                    );
                    assert!(no_task_message.contains("continue"), "{no_task_message}");
                    assert!(
                        no_task_message.len() <= 256,
                        "completed diagnostic must fit the minimum output cap: {no_task_message}"
                    );
                    assert_eq!(
                        provider.call_count(),
                        calls_before_rejections,
                        "rejected resumes must not dispatch a model request"
                    );

                    let continued = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                child_id.clone(),
                                Some("continued child task"),
                            ),
                        )
                        .await?;
                    assert_eq!(continued.child_agent_id, child_id);
                    assert_eq!(continued.status, TurnCompletionStatus::Completed);
                    assert_eq!(continued.output, "continued answer");
                    assert_eq!(provider.call_count(), calls_before_rejections + 1);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "resume-diagnostics", "parent task")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("resume-diagnostics"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn completion_hook_reenters_at_quota_one_without_releasing_child_claim() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_concurrent_subagents: 1,
            ..AgentRuntimeConfig::default()
        };
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let hook_reentered = Arc::new(AtomicBool::new(false));
        let actual_child_id: Arc<Mutex<Option<AgentId>>> = Arc::new(Mutex::new(None));
        let rewritten_child_id: Arc<Mutex<Option<AgentId>>> = Arc::new(Mutex::new(None));
        let returned_child_id: Arc<Mutex<Option<AgentId>>> = Arc::new(Mutex::new(None));
        let same_id_error: Arc<Mutex<Option<CoreError>>> = Arc::new(Mutex::new(None));
        let different_child: Arc<Mutex<Option<SubagentResult>>> = Arc::new(Mutex::new(None));
        let different_child_completed = Arc::new(AtomicBool::new(false));
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let active = Arc::clone(&active);
                let peak = Arc::clone(&peak);
                move |scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        let task = last_user_content(&request);
                        let response = if context.depth == 0 && last_is_tool_result(&request) {
                            common::text_response("parent done")
                        } else if context.depth == 0 && task == "parent hook task" {
                            common::tool_response(
                                "delegate",
                                vec![common::tool_call("hook-delegate", "delegate", &[])],
                            )
                        } else if context.depth > 0
                            && (task == "hook child a" || task == "hook child b")
                        {
                            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            active.fetch_sub(1, Ordering::SeqCst);
                            common::text_response(if task == "hook child a" {
                                "child a done"
                            } else {
                                "child b done"
                            })
                        } else {
                            return Err(CoreError::Config(format!(
                                "unexpected request for {} with task {task}",
                                context.agent_id.0
                            )));
                        };
                        Ok(response)
                    })
                }
            }),
        );
        let executor = FakeExecutor::new(Arc::new({
            let returned_child_id = Arc::clone(&returned_child_id);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let returned_child_id = Arc::clone(&returned_child_id);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let result = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Hook Reentry Child A", "hook child a", ContextMode::Isolated),
                        )
                        .await?;
                    *returned_child_id.lock().unwrap() = Some(result.child_agent_id);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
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
                    let hook_reentered = Arc::clone(&hook_reentered);
                    let actual_child_id = Arc::clone(&actual_child_id);
                    let same_id_error = Arc::clone(&same_id_error);
                    let different_child = Arc::clone(&different_child);
                    let different_child_completed = Arc::clone(&different_child_completed);
                    let rewritten_child_id = Arc::clone(&rewritten_child_id);
                    move |scope: &Scope, payload: &mut SubagentResultHookPayload| {
                        let is_first = !hook_reentered.swap(true, Ordering::SeqCst);
                        let scope = scope.clone();
                        let actual_child_id = Arc::clone(&actual_child_id);
                        let same_id_error = Arc::clone(&same_id_error);
                        let different_child = Arc::clone(&different_child);
                        let different_child_completed =
                            Arc::clone(&different_child_completed);
                        let rewritten_child_id = Arc::clone(&rewritten_child_id);
                        Box::pin(async move {
                            if !is_first {
                                return Ok(HookOutcome::Continue);
                            }
                            let child_id = payload.result.child_agent_id.clone();
                            *actual_child_id.lock().unwrap() = Some(child_id.clone());
                            let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                            let same_child =
                                common::direct_resume(child_id, Some("hook child a"));
                            let error = spawner
                                .resume_subagent(&scope, None, same_child)
                                .await
                                .expect_err("the completed child remains claimed during its hook");
                            *same_id_error.lock().unwrap() = Some(error);

                            let other = spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec("Hook Reentry Child B", "hook child b", ContextMode::Isolated),
                                )
                                .await?;
                            *different_child.lock().unwrap() = Some(other);
                            different_child_completed.store(true, Ordering::SeqCst);
                            let replacement_id = AgentId::new("rewritten-child-id");
                            payload.result.child_agent_id = replacement_id.clone();
                            *rewritten_child_id.lock().unwrap() = Some(replacement_id);
                            Ok(HookOutcome::Continue)
                        })
                    }
                },
            )
            .unwrap();
        let mut child_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);
        let mut turns_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let session = harness.create_session().await;
        harness
            .submit(&session.session_id, "hook-reentry", "parent hook task")
            .await;
        let done =
            Harness::next_completion(&mut turns_completed, &TurnId::new("hook-reentry")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert!(different_child_completed.load(Ordering::SeqCst));

        let actual_id = actual_child_id
            .lock()
            .unwrap()
            .clone()
            .expect("original child id captured by hook");
        let rewritten_id = rewritten_child_id
            .lock()
            .unwrap()
            .clone()
            .expect("result hook rewrote child id");
        assert_ne!(actual_id, rewritten_id);
        assert_eq!(
            returned_child_id.lock().unwrap().as_ref(),
            Some(&actual_id),
            "the result hook cannot replace the id returned to the caller"
        );
        let error = same_id_error
            .lock()
            .unwrap()
            .take()
            .expect("same-id resume rejection");
        match error {
            CoreError::Config(message) => {
                assert!(
                    message.contains(&format!("'{}'", actual_id.0)),
                    "{message}"
                );
                assert!(message.contains("already executing"), "{message}");
                assert!(message.contains("wait"), "{message}");
                assert!(
                    message.len() <= 256,
                    "busy diagnostic must fit the minimum output cap: {message}"
                );
            }
            other => panic!("unexpected same-id error: {other:?}"),
        }
        let other = different_child
            .lock()
            .unwrap()
            .take()
            .expect("different child result");
        assert_eq!(other.status, TurnCompletionStatus::Completed);
        assert_eq!(other.output, "child b done");
        assert_ne!(other.child_agent_id, actual_id);

        let mut completed_ids = Vec::new();
        for _ in 0..2 {
            let event = child_completed
                .recv()
                .await
                .expect("subagent completion event");
            assert_eq!(event.payload.status, TurnCompletionStatus::Completed);
            completed_ids.push(event.payload.child_agent_id.clone());
        }
        assert!(completed_ids.contains(&actual_id));
        assert!(completed_ids.contains(&other.child_agent_id));
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn concurrent_resume_claim_rejects_overlap_and_releases_after_cancellation() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let resume_entered = Gate::new();
        let release_resume = Gate::new();
        let provider_dropped = Gate::new();
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let resume_entered = resume_entered.clone();
                let release_resume = release_resume.clone();
                let provider_dropped = provider_dropped.clone();
                move |scope: Scope,
                      request: LlmRequest,
                      _index: usize|
                      -> BoxFuture<'static, CoreResult<LlmResponse>> {
                    let resume_entered = resume_entered.clone();
                    let release_resume = release_resume.clone();
                    let provider_dropped = provider_dropped.clone();
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        let task = last_user_content(&request);
                        if context.depth == 0 && last_is_tool_result(&request) {
                            Ok(common::text_response("parent done"))
                        } else if context.depth == 0 && task == "parent task" {
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("delegate", "delegate", &[])],
                            ))
                        } else if context.depth > 0 && task == "resume attempt" {
                            let _drop_signal = OpenGateOnDrop(provider_dropped);
                            resume_entered.open();
                            release_resume.wait().await;
                            Ok(common::text_response("cancelled attempt"))
                        } else if context.depth > 0
                            && (task == "initial task" || task == "resume retry")
                        {
                            Ok(common::text_response("child answer"))
                        } else {
                            Err(CoreError::Config(format!(
                                "unexpected request for {} with task {task}",
                                context.agent_id.0
                            )))
                        }
                    })
                }
            }),
        );
        let provider_for_executor = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let provider = Arc::clone(&provider_for_executor);
                let resume_entered = resume_entered.clone();
                let release_resume = release_resume.clone();
                let provider_dropped = provider_dropped.clone();
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let first = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Overlapping Resume Child", "initial task", ContextMode::Isolated),
                        )
                        .await?;
                    let resume =
                        common::direct_resume(first.child_agent_id.clone(), Some("resume attempt"));

                    let scope_a = scope.fork();
                    let scope_a_task = scope_a.clone();
                    let spawner_a = scope.require_service::<dyn SubagentSpawner>()?;
                    let resume_a = resume.clone();
                    let attempt_a = tokio::spawn(async move {
                        spawner_a.resume_subagent(&scope_a_task, None, resume_a).await
                    });
                    resume_entered.wait().await;

                    let scope_b = scope.fork();
                    let spawner_b = scope.require_service::<dyn SubagentSpawner>()?;
                    let provider_calls_before_rejection = provider.call_count();
                    let busy = spawner_b
                        .resume_subagent(&scope_b, None, resume.clone())
                        .await
                        .expect_err("overlapping resume must be rejected as busy");
                    let busy_message = busy.to_string();
                    assert!(
                        busy_message.contains(&format!("'{}'", first.child_agent_id.0)),
                        "{busy_message}"
                    );
                    assert!(busy_message.contains("already executing"), "{busy_message}");
                    assert!(busy_message.contains("wait"), "{busy_message}");
                    assert!(
                        busy_message.len() <= 256,
                        "busy diagnostic must fit the minimum output cap: {busy_message}"
                    );
                    assert_eq!(provider.call_count(), provider_calls_before_rejection);

                    scope_a.cancel();
                    provider_dropped.wait().await;
                    assert!(
                        !release_resume.is_open(),
                        "the provider gate remains closed when cancellation drops its future"
                    );
                    let _cancelled_attempt = attempt_a.await.expect("resume task");
                    let mut retry = resume;
                    retry.task = Some("resume retry".to_string());
                    let retry = spawner_b.resume_subagent(&scope_b, None, retry).await?;
                    assert_eq!(retry.child_agent_id, first.child_agent_id);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "claim", "parent task").await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("claim"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn registered_empty_history_resumes_but_unknown_child_is_rejected() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move {
                        if index == 0 {
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("delegate", "delegate", &[])],
                            ))
                        } else {
                            Ok(common::text_response("answer"))
                        }
                    })
                },
            ),
        );
        let store = MemoryStore::new();
        let malformed_child_id = AgentId::new("malformed-child");
        let malformed_history = vec![DialogMessage::assistant(
            "retained orphaned tool call",
            vec![common::tool_call("retained-orphan", "tool", &[])],
            1,
        )];
        let malformed_child_for_executor = malformed_child_id.clone();
        let provider_for_executor = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let malformed_child_id = malformed_child_for_executor.clone();
                let provider = Arc::clone(&provider_for_executor);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let unknown = common::direct_resume(
                        rcode_protocol::AgentId::new("missing"),
                        Some("unknown"),
                    );
                    assert!(spawner.resume_subagent(&scope, None, unknown).await.is_err());
                    assert_eq!(provider.call_count(), 1);
                    let calls_before_malformed_resume = provider.call_count();
                    let malformed = common::direct_resume(
                        malformed_child_id,
                        Some("must not append to malformed history"),
                    );
                    let malformed_error = spawner
                        .resume_subagent(&scope, None, malformed)
                        .await
                        .expect_err("malformed retained history must be rejected");
                    match malformed_error {
                        CoreError::External { extension, .. } => {
                            assert_eq!(extension, "rcode-agent-runtime");
                        }
                        other => panic!("unexpected malformed-history error: {other:?}"),
                    }
                    assert_eq!(provider.call_count(), calls_before_malformed_resume);
                    let registered = common::direct_resume(
                        rcode_protocol::AgentId::new("empty-child"),
                        Some("first message"),
                    );
                    let result = spawner.resume_subagent(&scope, None, registered).await?;
                    assert_eq!(result.child_agent_id.0, "empty-child");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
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
        let root_agent = rcode_protocol::AgentId::new(format!(
            "{}.agent-0",
            session.session_id.0
        ));
        let empty_child = rcode_protocol::AgentId::new("empty-child");
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: empty_child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &empty_child,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        store.seed_child_conversation(
            &session.session_id,
            rcode_protocol::ChildConversation {
                child_agent_id: malformed_child_id.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            },
        );
        store.seed_messages(&session.session_id, &malformed_child_id, malformed_history.clone());
        store.seed_direct_child_recovery(
            &session.session_id,
            &malformed_child_id,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "empty-history", "parent task").await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("empty-history"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        let history = store.messages(
            &session.session_id,
            &rcode_protocol::AgentId::new("empty-child"),
        );
        assert_eq!(
            history.iter().map(|message| message.content.as_str()).collect::<Vec<_>>(),
            vec!["first message", "answer"]
        );
        assert_eq!(
            store.messages(&session.session_id, &malformed_child_id),
            malformed_history,
            "malformed retained history must not be pruned or appended to before validation"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn legacy_unnamed_resume_hook_sees_no_name_and_preserves_absent_title() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .ok()
                        .flatten()
                        .expect("agent context");
                    Box::pin(async move {
                        if context.depth > 0 {
                            Ok(common::text_response("legacy resumed answer"))
                        } else if has_tool_result(&request) {
                            Ok(common::text_response("parent done"))
                        } else {
                            Ok(common::tool_response(
                                "delegating",
                                vec![common::tool_call("resume-legacy", "delegate", &[])],
                            ))
                        }
                    })
                },
            ),
        );
        let child_id = AgentId::new("legacy-unnamed-child");
        let outcome_slot: Arc<Mutex<Option<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(None));
        let executor = FakeExecutor::new(Arc::new({
            let child_id = child_id.clone();
            let outcome_slot = Arc::clone(&outcome_slot);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = child_id.clone();
                let outcome_slot = Arc::clone(&outcome_slot);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let outcome = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(child_id, Some("legacy resumed task")),
                        )
                        .await;
                    *outcome_slot.lock().unwrap() = Some(outcome);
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
        let observations: Arc<Mutex<Vec<(String, Option<String>)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let observations_for_hook = Arc::clone(&observations);
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                0,
                move |_scope: &Scope, payload: &mut SubagentSpawnHookPayload| {
                    let observations = Arc::clone(&observations_for_hook);
                    Box::pin(async move {
                        observations.lock().unwrap().push((
                            payload.request.task.clone(),
                            payload.request.name.clone(),
                        ));
                        payload.request.name = Some("Fabricated title".to_string());
                        Ok(HookOutcome::Continue)
                    })
                },
            )
            .unwrap();
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_child_conversation(
            &session.session_id,
            ChildConversation {
                child_agent_id: child_id.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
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
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "legacy-resume", "parent ask")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("legacy-resume"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        let outcome = outcome_slot
            .lock()
            .unwrap()
            .take()
            .expect("legacy resume outcome");
        let resumed = outcome.expect("legacy unnamed child resumes by ID");
        assert_eq!(resumed.child_agent_id, child_id);
        assert_eq!(resumed.status, TurnCompletionStatus::Completed);
        assert_eq!(resumed.output, "legacy resumed answer");
        let observations = observations.lock().unwrap();
        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0].0, "legacy resumed task");
        assert_eq!(
            observations[0].1, None,
            "legacy unnamed resume hook must observe no name"
        );
        drop(observations);
        let registration = store
            .child_conversation(&session.session_id, &child_id)
            .expect("legacy child registration");
        assert_eq!(
            registration.title, None,
            "resume must not invent or accept a title"
        );
        assert_eq!(registration.created_at, Some(1));
        assert!(registration.resumed_at.is_some());
        let listed = harness
            .controller
            .list_subagents(&session.session_id)
            .await
            .expect("list legacy child")
            .expect("child listing is supported");
        let summary = listed
            .iter()
            .find(|summary| summary.child_agent_id == child_id)
            .expect("legacy child summary");
        assert_eq!(summary.title, None);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn resume_launch_kind_requires_original_bridge_limit_and_direct_admission() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        if context.depth == 0 {
                            if last_is_tool_result(&request) {
                                Ok(common::text_response("parent done"))
                            } else {
                                Ok(common::tool_response(
                                    "delegate",
                                    vec![common::tool_call("delegate", "delegate", &[])],
                                ))
                            }
                        } else {
                            Ok(common::text_response(&format!(
                                "answer:{}",
                                last_user_content(&request)
                            )))
                        }
                    })
                },
            ),
        );
        let executor = FakeExecutor::new(Arc::new(
            |scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let builtin = spawner
                        .run_builtin_subagent(
                            &scope,
                            None,
                            subagent_spec("Builtin Launch Child", "builtin child", ContextMode::Isolated),
                        )
                        .await?;
                    assert_eq!(builtin.status, TurnCompletionStatus::Completed);
                    assert!(spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                builtin.child_agent_id.clone(),
                                Some("builtin direct"),
                            ),
                        )
                        .await
                        .is_err());
                    let resumed_builtin = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            SubagentResume {
                                agent_id: builtin.child_agent_id.clone(),
                                task: Some("builtin allowed".to_string()),
                                allow_builtin: true,
                                allow_custom: false,
                            },
                        )
                        .await?;
                    assert_eq!(resumed_builtin.child_agent_id, builtin.child_agent_id);
                    assert_eq!(resumed_builtin.status, TurnCompletionStatus::Completed);

                    let custom = spawner
                        .run_custom_subagent(
                            &scope,
                            None,
                            subagent_spec("Custom Launch Child", "custom child", ContextMode::Isolated),
                        )
                        .await?;
                    assert_eq!(custom.status, TurnCompletionStatus::Completed);
                    assert!(spawner
                        .resume_subagent(
                            &scope,
                            None,
                            SubagentResume {
                                agent_id: custom.child_agent_id.clone(),
                                task: Some("custom wrong limit".to_string()),
                                allow_builtin: true,
                                allow_custom: false,
                            },
                        )
                        .await
                        .is_err());
                    assert!(spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                custom.child_agent_id.clone(),
                                Some("custom direct"),
                            ),
                        )
                        .await
                        .is_err());
                    let resumed_custom = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            SubagentResume {
                                agent_id: custom.child_agent_id.clone(),
                                task: Some("custom allowed".to_string()),
                                allow_builtin: false,
                                allow_custom: true,
                            },
                        )
                        .await?;
                    assert_eq!(resumed_custom.child_agent_id, custom.child_agent_id);

                    let direct = spawner
                        .run_subagent(
                            &scope,
                            None,
                            subagent_spec("Direct Launch Child", "direct child", ContextMode::Isolated),
                        )
                        .await?;
                    assert_eq!(direct.status, TurnCompletionStatus::Completed);
                    assert!(spawner
                        .resume_subagent(
                            &scope,
                            None,
                            SubagentResume {
                                agent_id: direct.child_agent_id.clone(),
                                task: Some("direct from bridge".to_string()),
                                allow_builtin: true,
                                allow_custom: false,
                            },
                        )
                        .await
                        .is_err());
                    let resumed_direct = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                direct.child_agent_id.clone(),
                                Some("direct allowed"),
                            ),
                        )
                        .await?;
                    assert_eq!(resumed_direct.child_agent_id, direct.child_agent_id);

                    let parent_context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)?
                        .expect("agent context");
                    assert!(spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                parent_context.agent_id.clone(),
                                Some("root resume"),
                            ),
                        )
                        .await
                        .is_err());
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                    .unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "kinds", "parent task").await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("kinds"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn omitted_resume_task_retries_only_interrupted_request_without_duplicate_input() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let attempts = Arc::new(AtomicUsize::new(0));
        let release = Gate::new();
        let provider = FakeProvider::new(
            "fake",
            Arc::new({
                let attempts = Arc::clone(&attempts);
                let release = release.clone();
                move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    let attempts = Arc::clone(&attempts);
                    let release = release.clone();
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        if context.depth == 0 {
                            if last_is_tool_result(&request) {
                                return Ok(common::text_response("parent done"));
                            }
                            return Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("delegate", "delegate", &[])],
                            ));
                        }
                        match last_user_content(&request).as_str() {
                            "interrupted child task" => {
                                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                                    release.wait().await;
                                    Ok(common::text_response("late answer"))
                                } else {
                                    Ok(common::text_response("retried answer"))
                                }
                            }
                            "continued child task" => {
                                Ok(common::text_response("continued answer"))
                            }
                            other => Err(CoreError::Config(format!(
                                "unexpected child task {other}"
                            ))),
                        }
                    })
                }
            }),
        );
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let executor = FakeExecutor::new(Arc::new({
            let child_id = Arc::clone(&child_id);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = Arc::clone(&child_id);
                Box::pin(async move {
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    let mut first = subagent_spec("Interrupted Retry Child", "interrupted child task", ContextMode::Isolated);
                    first.timeout_ms = Some(100);
                    let first = spawner.run_subagent(&scope, None, first).await?;
                    assert_eq!(first.status, TurnCompletionStatus::Failed);
                    *child_id.lock().unwrap() = Some(first.child_agent_id.clone());

                    let retried = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(first.child_agent_id.clone(), None),
                        )
                        .await?;
                    assert_eq!(retried.child_agent_id, first.child_agent_id);
                    assert_eq!(retried.status, TurnCompletionStatus::Completed);
                    assert_eq!(retried.output, "retried answer");

                    assert!(spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(first.child_agent_id.clone(), None),
                        )
                        .await
                        .is_err());

                    let continued = spawner
                        .resume_subagent(
                            &scope,
                            None,
                            common::direct_resume(
                                first.child_agent_id.clone(),
                                Some("continued child task"),
                            ),
                        )
                        .await?;
                    assert_eq!(continued.child_agent_id, first.child_agent_id);
                    assert_eq!(continued.status, TurnCompletionStatus::Completed);
                    assert_eq!(continued.output, "continued answer");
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
        harness.submit(&session.session_id, "retry", "parent task").await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("retry"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        let child_id = child_id.lock().unwrap().clone().expect("child id");
        let contents: Vec<String> = store
            .messages(&session.session_id, &child_id)
            .into_iter()
            .filter(|message| message.role == Role::User)
            .map(|message| message.content)
            .collect();
        assert_eq!(
            contents,
            vec![
                "interrupted child task".to_string(),
                "continued child task".to_string()
            ]
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn resume_restores_recorded_settings_and_ignores_hook_mutation() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            temperature: Some(0.75),
            max_tokens: Some(321),
            max_tool_iterations: 4,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(
                |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                    'static,
                    CoreResult<LlmResponse>,
                > {
                    Box::pin(async move {
                        let context = scope
                            .get_inherited(&keys::AGENT_CONTEXT)?
                            .expect("agent context");
                        if context.depth == 0 {
                            if last_is_tool_result(&request) {
                                Ok(common::text_response("parent done"))
                            } else {
                                Ok(common::tool_response(
                                    "delegate",
                                    vec![common::tool_call("delegate", "delegate", &[])],
                                ))
                            }
                        } else if last_user_content(&request) == "resumed settings task"
                            && !last_is_tool_result(&request)
                        {
                            Ok(common::tool_response(
                                "resume-call",
                                vec![common::tool_call(
                                    "resume-call-id",
                                    "allowed-one",
                                    &[],
                                )],
                            ))
                        } else {
                            Ok(common::text_response("child done"))
                        }
                    })
                },
            ),
        );
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let step = Arc::new(AtomicUsize::new(0));
        let executor = FakeExecutor::new(Arc::new({
            let child_id = Arc::clone(&child_id);
            let step = Arc::clone(&step);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let child_id = Arc::clone(&child_id);
                let step = Arc::clone(&step);
                Box::pin(async move {
                    if calls
                        .iter()
                        .any(|call| call.id == "resume-call-id")
                    {
                        return Ok(common::ok_results(&calls));
                    }
                    let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                    match step.fetch_add(1, Ordering::SeqCst) {
                        0 => {
                            let mut spec =
                                subagent_spec("Settings Child", "initial settings task", ContextMode::Isolated);
                            spec.system_prompt_override = Some("original prompt".to_string());
                            spec.provider_override = Some("fake".to_string());
                            spec.model_override = Some("original-model".to_string());
                            spec.thinking_level = Some(ThinkingLevel::High);
                            spec.allowed_tools = Some(vec!["allowed-one".to_string()]);
                            spec.max_iterations = Some(1);
                            let first = spawner.run_subagent(&scope, None, spec).await?;
                            assert_eq!(first.status, TurnCompletionStatus::Completed);
                            *child_id.lock().unwrap() = Some(first.child_agent_id);
                        }
                        _ => {
                            let child_id = child_id
                                .lock()
                                .unwrap()
                                .clone()
                                .expect("child id captured from first turn");
                            let resumed = spawner
                                .resume_subagent(
                                    &scope,
                                    None,
                                    common::direct_resume(
                                        child_id.clone(),
                                        Some("resumed settings task"),
                                    ),
                                )
                                .await?;
                            assert_eq!(resumed.child_agent_id, child_id);
                            assert_eq!(
                                resumed.status,
                                TurnCompletionStatus::MaxIterationsReached
                            );
                        }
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
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                0,
                mutate_resumed_request,
            )
            .unwrap();
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "settings-first", "parent first")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("settings-first"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );

        let mut reloaded = config.clone();
        reloaded.default_model = "reloaded-model".to_string();
        reloaded.default_thinking_level = "low".to_string();
        reloaded.system_prompt = Some("reloaded prompt".to_string());
        reloaded.temperature = Some(0.25);
        reloaded.max_tokens = Some(999);
        reloaded.max_tool_iterations = 8;
        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid settings reload must commit");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        let changed_session = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(
                        ModelSpec::parse("fake/changed-model:max").expect("changed primary"),
                    ),
                    fallbacks: ModelFieldPatch::Set(vec![
                        ModelSpec::parse("fake/changed-fallback:low")
                            .expect("changed fallback"),
                    ]),
                },
            )
            .await
            .expect("change session selection before resume")
            .outcome;
        assert!(changed_session.changed);

        harness
            .submit(&session.session_id, "settings-second", "parent second")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("settings-second"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );

        let child_id = child_id.lock().unwrap().clone().expect("child id");
        let registration = store
            .child_conversation(&session.session_id, &child_id)
            .expect("child registration");
        assert_eq!(registration.title.as_deref(), Some("Settings Child"));
        assert!(registration.resumed_at.is_some());

        let scopes = provider.scopes();
        let requests = provider.requests();
        let mut found_resumed = false;
        for (scope, request) in scopes.iter().zip(requests.iter()) {
            let context = scope
                .get_inherited(&keys::AGENT_CONTEXT)
                .unwrap()
                .expect("agent context");
            if context.depth > 0 && last_user_content(request) == "resumed settings task" {
                found_resumed = true;
                assert_eq!(context.agent_id, child_id);
                assert_eq!(context.role, None);
                assert_eq!(context.context_mode, ContextMode::Isolated);
                assert_eq!(
                    context.allowed_tools,
                    Some(vec!["allowed-one".to_string()])
                );
                assert_eq!(request.provider, "fake");
                assert_eq!(request.model, "original-model");
                common::assert_legacy_prompt_composed(
                    request.system_prompt.as_deref(),
                    "original prompt",
                    "fake/original-model:high",
                );
                assert_eq!(request.thinking_level, Some(ThinkingLevel::High));
                assert_eq!(request.temperature, Some(0.75));
                assert_eq!(request.max_tokens, Some(321));
                break;
            }
        }
        assert!(found_resumed, "resumed child request must be observed");
        harness.stop().await;
    })
    .await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CollisionKind {
    Registration,
    Recovery,
    History,
}

struct CollisionPlan {
    probes: Mutex<Vec<AgentId>>,
    scheduled: Mutex<VecDeque<CollisionKind>>,
    active: Mutex<Option<(AgentId, CollisionKind)>>,
    always_registration: AtomicBool,
    fail_storage: AtomicBool,
}

impl CollisionPlan {
    fn new(kinds: impl IntoIterator<Item = CollisionKind>) -> Arc<Self> {
        Arc::new(Self {
            probes: Mutex::new(Vec::new()),
            scheduled: Mutex::new(kinds.into_iter().collect()),
            active: Mutex::new(None),
            always_registration: AtomicBool::new(false),
            fail_storage: AtomicBool::new(false),
        })
    }

    fn probes(&self) -> Vec<AgentId> {
        self.probes.lock().unwrap().clone()
    }

    fn schedule_on_probe(&self, candidate: &AgentId) -> CoreResult<Option<CollisionKind>> {
        self.probes.lock().unwrap().push(candidate.clone());
        if self.fail_storage.load(Ordering::SeqCst) {
            *self.active.lock().unwrap() = None;
            return Err(CoreError::External {
                extension: "collision_store".to_string(),
                message: "storage read failed".to_string(),
            });
        }
        let kind = if self.always_registration.load(Ordering::SeqCst) {
            Some(CollisionKind::Registration)
        } else {
            self.scheduled.lock().unwrap().pop_front()
        };
        *self.active.lock().unwrap() = kind.map(|kind| (candidate.clone(), kind));
        Ok(kind)
    }

    fn matches(&self, agent_id: &AgentId, kind: CollisionKind) -> bool {
        self.active
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|(active_id, active_kind)| {
                active_id == agent_id && *active_kind == kind
            })
    }
}

struct CollisionStore {
    inner: Arc<MemoryStore>,
    plan: Arc<CollisionPlan>,
}

#[async_trait]
impl SessionStore for CollisionStore {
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
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.inner.patch_session_model(session_id, patch).await
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn rcode_protocol::SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        self.inner
            .initialize_session_settings(session_id, initializer)
            .await
    }

    async fn delete_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        self.inner.delete_session(session_id).await
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        let inner = self.inner.lease_session(session_id).await?;
        Ok(Arc::new(CollisionLease {
            inner,
            plan: Arc::clone(&self.plan),
        }))
    }
}

struct CollisionLease {
    inner: Arc<dyn SessionLease>,
    plan: Arc<CollisionPlan>,
}

#[async_trait]
impl SessionLease for CollisionLease {
    fn session_id(&self) -> &SessionId {
        self.inner.session_id()
    }

    async fn append_message(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<()> {
        self.inner.append_message(agent_id, message).await
    }

    async fn append_message_with_receipt(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<MessageAppendReceipt> {
        self.inner
            .append_message_with_receipt(agent_id, message)
            .await
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        if self.plan.matches(agent_id, CollisionKind::History) {
            return Ok(vec![DialogMessage::user("collision history", 1)]);
        }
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

    async fn load_turn_metrics_page(
        &self,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<rcode_protocol::TurnMetricsPage>> {
        self.inner
            .load_turn_metrics_page(after_record_id, limit)
            .await
    }

    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        self.inner.list_child_conversations().await
    }

    async fn load_turn_metrics_by_record_ids(
        &self,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<rcode_protocol::TurnMetricsView>>> {
        self.inner
            .load_turn_metrics_by_record_ids(record_ids)
            .await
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
        if !child_agent_id.0.starts_with("agent-") {
            return self.inner.load_child_conversation(child_agent_id).await;
        }
        match self.plan.schedule_on_probe(child_agent_id)? {
            Some(CollisionKind::Registration) => Ok(Some(ChildConversation {
                child_agent_id: child_agent_id.clone(),
                parent_agent_id: AgentId::new("collision-parent"),
                role: None,
                title: None,
                context_mode: ContextMode::Isolated,
                created_at: None,
                resumed_at: None,
            })),
            Some(CollisionKind::Recovery)
            | Some(CollisionKind::History)
            | None => self.inner.load_child_conversation(child_agent_id).await,
        }
    }

    async fn load_prompt_cache(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Vec<SessionPromptCache>> {
        self.inner.load_prompt_cache(agent_id).await
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[SessionPromptCache],
    ) -> CoreResult<bool> {
        self.inner.store_prompt_cache(agent_id, records).await
    }

    async fn load_agent_recovery(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Option<rcode_protocol::AgentRecovery>> {
        if self.plan.matches(agent_id, CollisionKind::Recovery) {
            let record = common::direct_child_recovery(
                self.inner.session_id(),
                agent_id,
                &AgentId::new("collision-parent"),
                None,
                ContextMode::Isolated,
                &[],
            );
            return Ok(Some(record));
        }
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

fn collision_provider() -> Arc<FakeProvider> {
    let responder: Respond = Arc::new(
        |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten();
            Box::pin(async move {
                let context = context.expect("agent context");
                if context.depth == 0 {
                    if has_tool_result(&request) {
                        Ok(common::text_response("parent done"))
                    } else {
                        Ok(common::tool_response(
                            "delegate",
                            vec![common::tool_call("delegate-1", "delegate", &[])],
                        ))
                    }
                } else {
                    Ok(common::text_response("child done"))
                }
            })
        },
    );
    FakeProvider::new("fake", responder)
}

#[tokio::test]
async fn spawned_child_retries_registration_recovery_and_history_collisions_under_one_lease() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = collision_provider();
        let store = MemoryStore::new();
        let plan = CollisionPlan::new([
            CollisionKind::Registration,
            CollisionKind::Recovery,
            CollisionKind::History,
        ]);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Collision Retry Child",
            "collision child",
            ContextMode::Isolated,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            let store_service: Arc<dyn SessionStore> = Arc::new(CollisionStore {
                inner: Arc::clone(&store),
                plan: Arc::clone(&plan),
            });
            root.register_service::<dyn SessionStore>(store_service).unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "collision-retry", "parent ask")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("collision-retry"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );

        let result = {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 1);
            outcomes[0]
                .as_ref()
                .expect("colliding candidates must be retried")
                .clone()
        };
        let probes = plan.probes();
        assert_eq!(
            probes.len(),
            4,
            "three collisions must consume three candidates before success"
        );
        assert_eq!(result.child_agent_id, probes[3]);
        for probe in &probes[..3] {
            if probe == &result.child_agent_id {
                continue;
            }
            assert!(
                store.child_conversation(&meta.session_id, probe).is_none(),
                "colliding candidate '{probe:?}' must not be registered"
            );
            assert!(
                store.agent_recovery(&meta.session_id, probe).is_none(),
                "colliding candidate '{probe:?}' must not write recovery"
            );
            assert!(
                store.messages(&meta.session_id, probe).is_empty(),
                "colliding candidate '{probe:?}' must not write history"
            );
        }
        assert!(store
            .child_conversation(&meta.session_id, &result.child_agent_id)
            .is_some());
        assert!(store
            .agent_recovery(&meta.session_id, &result.child_agent_id)
            .is_some());
        assert_eq!(
            store.lease_session_calls(),
            1,
            "candidate retries must reuse the spawning turn's lease"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn spawned_child_collision_retries_are_bounded_and_leave_no_state() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = collision_provider();
        let store = MemoryStore::new();
        let plan = CollisionPlan::new(Vec::<CollisionKind>::new());
        plan.always_registration.store(true, Ordering::SeqCst);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Collision Exhausted Child",
            "exhausted child",
            ContextMode::Isolated,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            let store_service: Arc<dyn SessionStore> = Arc::new(CollisionStore {
                inner: Arc::clone(&store),
                plan: Arc::clone(&plan),
            });
            root.register_service::<dyn SessionStore>(store_service).unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "collision-exhaustion", "parent ask")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("collision-exhaustion"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );

        {
            let outcomes = outcomes.lock().unwrap();
            match outcomes[0].as_ref().expect_err("exhausted collisions must fail") {
                CoreError::External { extension, message } => {
                    assert_eq!(extension, "agent_runtime");
                    assert!(
                        message.contains("after 64 attempts"),
                        "unexpected exhaustion diagnostic: {message}"
                    );
                }
                other => panic!("unexpected error: {other:?}"),
            }
        }
        let probes = plan.probes();
        assert_eq!(probes.len(), 64);
        assert!(store.child_conversations(&meta.session_id).is_empty());
        for probe in probes {
            assert!(store.agent_recovery(&meta.session_id, &probe).is_none());
            assert!(store.messages(&meta.session_id, &probe).is_empty());
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn spawned_child_storage_error_is_propagated_without_collision_retry() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = collision_provider();
        let store = MemoryStore::new();
        let plan = CollisionPlan::new(Vec::<CollisionKind>::new());
        plan.fail_storage.store(true, Ordering::SeqCst);
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "Collision Storage Child",
            "failed child",
            ContextMode::Isolated,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            let store_service: Arc<dyn SessionStore> = Arc::new(CollisionStore {
                inner: Arc::clone(&store),
                plan: Arc::clone(&plan),
            });
            root.register_service::<dyn SessionStore>(store_service).unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "collision-storage-error", "parent ask")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("collision-storage-error"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );

        {
            let outcomes = outcomes.lock().unwrap();
            match outcomes[0].as_ref().expect_err("storage errors must propagate") {
                CoreError::External { extension, message } => {
                    assert_eq!(extension, "collision_store");
                    assert_eq!(message, "storage read failed");
                }
                other => panic!("unexpected error: {other:?}"),
            }
        }
        let probes = plan.probes();
        assert_eq!(
            probes.len(),
            1,
            "a storage failure must not be retried as a candidate collision"
        );
        assert!(store
            .child_conversation(&meta.session_id, &probes[0])
            .is_none());
        assert!(store
            .agent_recovery(&meta.session_id, &probes[0])
            .is_none());
        harness.stop().await;
    })
    .await;
}

struct StubBackgroundTool {
    name: String,
}

#[async_trait]
impl Tool for StubBackgroundTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.clone(),
            description: "transferred delegate".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: serde_json::Map<String, serde_json::Value>,
    ) -> CoreResult<String> {
        Ok("unused".to_string())
    }
}

struct TransferredSpawnExecutor {
    outcome: Arc<
        Mutex<
            Option<(
                CoreResult<SubagentResult>,
                ToolPresentation,
                ToolPresentation,
            )>,
        >,
    >,
}

#[async_trait]
impl rcode_protocol::ToolExecutor for TransferredSpawnExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "transferred spawn executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let owner = scope.require_service::<dyn BgTaskOwner>()?;
        let call = calls
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::Config("expected a delegate call".to_string()))?;
        let presentation = presentations
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::Config("expected a presentation handle".to_string()))?;
        let provider: Arc<dyn Tool> = Arc::new(StubBackgroundTool {
            name: call.name.clone(),
        });
        let invocation = BgTaskInvocation::new(
            call.clone(),
            BgTaskOptions {
                mode: BgTaskMode::Background,
                policy: BgTaskPolicy::Always,
                id: Some("transferred-subagent".to_string()),
                description: "transferred subagent".to_string(),
            },
            BgTaskDelays::default(),
            presentation.clone(),
            provider,
        );
        let outcome = Arc::clone(&self.outcome);
        let call_id = call.id.clone();
        let tool_name = call.name.clone();
        let ack = run_bgtask_factory(&owner, scope, invocation, move |work_scope| {
            let outcome = Arc::clone(&outcome);
            let presentation = presentation.clone();
            let call_id = call_id.clone();
            let tool_name = tool_name.clone();
            async move {
                for _ in 0..100_000 {
                    if presentation.snapshot().status == ToolPresentationStatus::Backgrounded {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let sealed_before = presentation.snapshot();
                let result = match work_scope.require_service::<dyn SubagentSpawner>() {
                    Ok(spawner) => {
                        spawner
                            .run_subagent_presented(
                                &work_scope,
                                None,
                                subagent_spec("Transferred Child", "transferred child", ContextMode::Isolated),
                                presentation.clone(),
                            )
                            .await
                    }
                    Err(error) => Err(error),
                };
                let sealed_after = presentation.snapshot();
                *outcome.lock().unwrap() = Some((result, sealed_before, sealed_after));
                ToolCallResult { call_id,
                name: tool_name,
                output: "transferred child done".to_string(),
                is_error: false, truncated: false, images: Vec::new(),  }
            }
        })
        .await?;
        Ok(vec![ack])
    }
}

#[tokio::test]
async fn transferred_presented_launch_succeeds_from_sealed_handoff_without_writes() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = collision_provider();
        let store = MemoryStore::new();
        let outcome_slot: Arc<
            Mutex<Option<(CoreResult<SubagentResult>, ToolPresentation, ToolPresentation)>>,
        > = Arc::new(Mutex::new(None));
        let executor: Arc<dyn rcode_protocol::ToolExecutor> = Arc::new(
            TransferredSpawnExecutor {
                outcome: Arc::clone(&outcome_slot),
            },
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(Arc::clone(&executor))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "transferred-launch", "parent ask")
            .await;
        assert_eq!(
            Harness::next_completion(&mut completed, &TurnId::new("transferred-launch"))
                .await
                .status,
            TurnCompletionStatus::Completed
        );
        for _ in 0..100_000 {
            let ready = {
                let slot = outcome_slot.lock().unwrap();
                slot.is_some()
            };
            if ready {
                break;
            }
            tokio::task::yield_now().await;
        }
        let (outcome, sealed_before, sealed_after) = outcome_slot
            .lock()
            .unwrap()
            .take()
            .expect("transferred spawn completed");
        assert_eq!(sealed_before.status, ToolPresentationStatus::Backgrounded);
        assert_eq!(
            sealed_after, sealed_before,
            "transferred launch must not write references or previews to the sealed original"
        );
        let result = outcome.expect("transferred presented launch must succeed");
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(result.output, "child done");
        let words: Vec<&str> = result
            .child_agent_id
            .0
            .strip_prefix("agent-")
            .expect("word child ID prefix")
            .split('-')
            .collect();
        assert_eq!(words.len(), 3);
        assert!(store
            .child_conversation(&meta.session_id, &result.child_agent_id)
            .is_some());
        assert!(store
            .agent_recovery(&meta.session_id, &result.child_agent_id)
            .is_some());
        harness.stop().await;
    })
    .await;
}

fn auto_presented_provider() -> Arc<FakeProvider> {
    let responder: Respond = Arc::new(
        |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten();
            Box::pin(async move {
                let context = context.expect("agent context");
                if context.depth > 0 {
                    return Ok(common::text_response("child done"));
                }
                let tool_results = request
                    .messages
                    .iter()
                    .filter(|message| message.role == Role::Tool)
                    .count();
                Ok(match tool_results {
                    0 => common::tool_response(
                        "auto spawn",
                        vec![common::tool_call("auto-spawn", "delegate", &[])],
                    ),
                    1 => common::tool_response(
                        "auto resume",
                        vec![common::tool_call("auto-resume", "resume", &[])],
                    ),
                    _ => common::text_response("parent done"),
                })
            })
        },
    );
    FakeProvider::new("fake", responder)
}

struct AutoPresentedExecutor {
    child_id: Arc<Mutex<Option<AgentId>>>,
    outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>>,
}

#[async_trait]
impl rcode_protocol::ToolExecutor for AutoPresentedExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "auto presented executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let owner = scope.require_service::<dyn BgTaskOwner>()?;
        let call = calls
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::Config("expected one presented call".to_string()))?;
        let presentation = presentations
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::Config("expected a presentation handle".to_string()))?;
        let provider: Arc<dyn Tool> = Arc::new(StubBackgroundTool {
            name: call.name.clone(),
        });
        let invocation = BgTaskInvocation::new(
            call.clone(),
            BgTaskOptions {
                mode: BgTaskMode::Auto,
                policy: BgTaskPolicy::Always,
                id: None,
                description: format!("auto {}", call.name),
            },
            BgTaskDelays {
                auto_after_ms: 60_000,
                wake_delay_ms: 60_000,
            },
            presentation.clone(),
            provider,
        );
        let child_id = Arc::clone(&self.child_id);
        let outcomes = Arc::clone(&self.outcomes);
        let call_id = call.id.clone();
        let tool_name = call.name.clone();
        let is_spawn = tool_name == "delegate";
        let result = run_bgtask_factory(&owner, scope, invocation, move |work_scope| {
            let child_id = Arc::clone(&child_id);
            let outcomes = Arc::clone(&outcomes);
            let presentation = presentation.clone();
            let call_id = call_id.clone();
            let tool_name = tool_name.clone();
            async move {
                let outcome = match work_scope.require_service::<dyn SubagentSpawner>() {
                    Ok(spawner) => {
                        if is_spawn {
                            spawner
                                .run_subagent_presented(
                                    &work_scope,
                                    None,
                                    subagent_spec("Auto Presented Child", "auto child task", ContextMode::Isolated),
                                    presentation.clone(),
                                )
                                .await
                        } else {
                            let target = child_id.lock().unwrap().clone();
                            match target {
                                Some(agent_id) => {
                                    spawner
                                        .resume_subagent_presented(
                                            &work_scope,
                                            None,
                                            common::direct_resume(
                                                agent_id,
                                                Some("auto resumed task"),
                                            ),
                                            presentation.clone(),
                                        )
                                        .await
                                }
                                None => Err(CoreError::Config(
                                    "auto resume is missing the spawned child".to_string(),
                                )),
                            }
                        }
                    }
                    Err(error) => Err(error),
                };
                let (output, is_error) = match &outcome {
                    Ok(result) => {
                        if is_spawn {
                            *child_id.lock().unwrap() = Some(result.child_agent_id.clone());
                        }
                        (format!("auto child:{}", result.child_agent_id.0), false)
                    }
                    Err(error) => (error.to_string(), true),
                };
                outcomes.lock().unwrap().push(outcome);
                ToolCallResult { call_id,
                name: tool_name,
                output,
                is_error, truncated: false, images: Vec::new(),  }
            }
        })
        .await?;
        Ok(vec![result])
    }
}

#[tokio::test]
async fn default_auto_presented_spawn_and_resume_succeed_before_transfer() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = auto_presented_provider();
        let store = MemoryStore::new();
        let child_id: Arc<Mutex<Option<AgentId>>> = Arc::new(Mutex::new(None));
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let executor: Arc<dyn rcode_protocol::ToolExecutor> =
            Arc::new(AutoPresentedExecutor {
                child_id: Arc::clone(&child_id),
                outcomes: Arc::clone(&outcomes),
            });
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(Arc::clone(&executor))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "auto-presented", "parent ask")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("auto-presented")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let (spawned, resumed) = {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 2, "spawn and resume must both execute");
            (
                outcomes[0]
                    .as_ref()
                    .expect("auto presented spawn must complete before transfer")
                    .clone(),
                outcomes[1]
                    .as_ref()
                    .expect("auto presented resume must complete before transfer")
                    .clone(),
            )
        };
        assert_eq!(spawned.status, TurnCompletionStatus::Completed);
        assert_eq!(resumed.status, TurnCompletionStatus::Completed);
        assert_eq!(spawned.child_agent_id, resumed.child_agent_id);
        assert_eq!(spawned.child_agent_id, *child_id.lock().unwrap().as_ref().unwrap());
        let registration = store
            .child_conversation(&meta.session_id, &spawned.child_agent_id)
            .expect("auto spawned child registration");
        assert!(
            registration.resumed_at.is_some(),
            "auto presented resume must record recency"
        );
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let tool_outputs: Vec<String> = store
            .messages(&meta.session_id, &root_agent)
            .into_iter()
            .filter(|message| message.role == Role::Tool)
            .map(|message| message.content)
            .collect();
        assert_eq!(tool_outputs.len(), 2);
        assert!(
            tool_outputs
                .iter()
                .all(|output| output.starts_with("auto child:")),
            "auto presented launches must return real results, not acknowledgements: {tool_outputs:?}"
        );
        harness.stop().await;
    })
    .await;
}

fn pending_sibling_provider() -> Arc<FakeProvider> {
    let responder: Respond = Arc::new(
        |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten();
            Box::pin(async move {
                let context = context.expect("agent context");
                if context.depth > 0 {
                    return Ok(common::text_response("fork child done"));
                }
                if has_tool_result(&request) {
                    Ok(common::text_response("parent done"))
                } else {
                    Ok(common::tool_response(
                        "delegate and sibling",
                        vec![
                            common::tool_call("delegate-pending", "delegate", &[]),
                            common::tool_call("sibling-pending", "sibling", &[]),
                        ],
                    ))
                }
            })
        },
    );
    FakeProvider::new("fake", responder)
}

struct PendingSiblingForkExecutor {
    outcome: Arc<Mutex<Option<CoreResult<SubagentResult>>>>,
    sibling_entered: Gate,
    sibling_release: Gate,
    sibling_pending_at_fork: Arc<AtomicBool>,
}

#[async_trait]
impl rcode_protocol::ToolExecutor for PendingSiblingForkExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "pending sibling executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let owner = scope.require_service::<dyn BgTaskOwner>()?;
        let delegate_index = calls
            .iter()
            .position(|call| call.name == "delegate")
            .ok_or_else(|| CoreError::Config("missing delegate call".to_string()))?;
        let sibling_index = calls
            .iter()
            .position(|call| call.name == "sibling")
            .ok_or_else(|| CoreError::Config("missing sibling call".to_string()))?;
        let call = calls[delegate_index].clone();
        let presentation = presentations
            .get(delegate_index)
            .cloned()
            .ok_or_else(|| CoreError::Config("missing delegate presentation".to_string()))?;
        let provider: Arc<dyn Tool> = Arc::new(StubBackgroundTool {
            name: call.name.clone(),
        });
        let invocation = BgTaskInvocation::new(
            call.clone(),
            BgTaskOptions {
                mode: BgTaskMode::Background,
                policy: BgTaskPolicy::Always,
                id: Some("delayed-fork".to_string()),
                description: "delayed forked snapshot".to_string(),
            },
            BgTaskDelays::default(),
            presentation.clone(),
            provider,
        );
        let outcome = Arc::clone(&self.outcome);
        let sibling_entered = self.sibling_entered.clone();
        let sibling_release = self.sibling_release.clone();
        let sibling_pending = Arc::clone(&self.sibling_pending_at_fork);
        let call_id = call.id.clone();
        let tool_name = call.name.clone();
        let ack = run_bgtask_factory(&owner, scope, invocation, move |work_scope| {
            let outcome = Arc::clone(&outcome);
            let presentation = presentation.clone();
            let sibling_entered = sibling_entered.clone();
            let sibling_release = sibling_release.clone();
            let sibling_pending = Arc::clone(&sibling_pending);
            let call_id = call_id.clone();
            let tool_name = tool_name.clone();
            async move {
                sibling_entered.wait().await;
                let result = match work_scope.require_service::<dyn SubagentSpawner>() {
                    Ok(spawner) => {
                        spawner
                            .run_subagent_presented(
                                &work_scope,
                                None,
                                subagent_spec("Delayed Fork Child", "fork child task", ContextMode::ForkedSnapshot),
                                presentation.clone(),
                            )
                            .await
                    }
                    Err(error) => Err(error),
                };
                if !sibling_release.is_open() {
                    sibling_pending.store(true, Ordering::SeqCst);
                }
                *outcome.lock().unwrap() = Some(result);
                sibling_release.open();
                ToolCallResult { call_id,
                name: tool_name,
                output: "delayed fork child".to_string(),
                is_error: false, truncated: false, images: Vec::new(),  }
            }
        })
        .await?;
        let mut results = vec![None; calls.len()];
        results[delegate_index] = Some(ack);
        let sibling_call = calls[sibling_index].clone();
        self.sibling_entered.open();
        self.sibling_release.wait().await;
        results[sibling_index] = Some(ToolCallResult { call_id: sibling_call.id,
        name: sibling_call.name,
        output: "sibling done".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  });
        Ok(results
            .into_iter()
            .map(|result| result.expect("one result per call"))
            .collect())
    }
}

#[tokio::test]
async fn explicit_background_forked_snapshot_uses_parent_batch_while_sibling_pending() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = pending_sibling_provider();
        let store = MemoryStore::new();
        let outcome: Arc<Mutex<Option<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(None));
        let sibling_pending_at_fork = Arc::new(AtomicBool::new(false));
        let executor: Arc<dyn rcode_protocol::ToolExecutor> =
            Arc::new(PendingSiblingForkExecutor {
                outcome: Arc::clone(&outcome),
                sibling_entered: Gate::new(),
                sibling_release: Gate::new(),
                sibling_pending_at_fork: Arc::clone(&sibling_pending_at_fork),
            });
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(Arc::clone(&executor))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "delayed-fork", "parent ask")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("delayed-fork")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        for _ in 0..100_000 {
            let ready = {
                let slot = outcome.lock().unwrap();
                slot.is_some()
            };
            if ready {
                break;
            }
            tokio::task::yield_now().await;
        }
        let result = outcome
            .lock()
            .unwrap()
            .take()
            .expect("background forked snapshot completed")
            .expect("forked_snapshot must receive the parent batch boundary");
        assert!(
            sibling_pending_at_fork.load(Ordering::SeqCst),
            "the sibling must remain pending while the child forks"
        );
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(result.output, "fork child done");
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let forks = store.forks();
        assert_eq!(forks.len(), 1);
        assert_eq!(
            forks[0],
            (
                meta.session_id.clone(),
                root_agent.clone(),
                result.child_agent_id.clone()
            )
        );
        let child_history = store.messages(&meta.session_id, &result.child_agent_id);
        assert!(
            !child_history.iter().any(|message| message
                .tool_calls
                .iter()
                .any(|call| call.id == "delegate-pending" || call.id == "sibling-pending")),
            "the pending parent batch must be excluded from the forked child"
        );
        assert!(child_history
            .iter()
            .any(|message| message.role == Role::User && message.content == "fork child task"));
        assert!(child_history
            .iter()
            .any(|message| message.role == Role::Assistant && message.content == "fork child done"));

        let parent_history = store.messages(&meta.session_id, &root_agent);
        let active_batch = parent_history
            .iter()
            .find(|message| {
                message
                    .tool_calls
                    .iter()
                    .any(|call| call.id == "delegate-pending")
            })
            .expect("parent keeps the complete pending batch");
        assert_eq!(
            active_batch
                .tool_calls
                .iter()
                .map(|call| call.id.as_str())
                .collect::<Vec<_>>(),
            vec!["delegate-pending", "sibling-pending"]
        );
        let result_ids: Vec<&str> = parent_history
            .iter()
            .filter(|message| message.role == Role::Tool)
            .filter_map(|message| message.tool_call_id.as_deref())
            .collect();
        assert_eq!(result_ids, vec!["delegate-pending", "sibling-pending"]);
        harness.stop().await;
    })
    .await;
}

fn control_responder() -> Respond {
    control_responder_with_child_gate(None)
}

fn control_responder_with_child_gate(
    child_gate: Option<(Gate, Gate, Arc<Mutex<Option<AgentId>>>)>,
) -> Respond {
    Arc::new(
        move |scope: Scope,
              request: LlmRequest,
              _index: usize|
              -> BoxFuture<'static, CoreResult<LlmResponse>> {
            let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten();
            let depth = context.as_ref().map(|context| context.depth).unwrap_or(0);
            let child_agent_id = context.map(|context| context.agent_id);
            let child_gate = child_gate.clone();
            let tool = if depth == 0 {
                match last_user_content(&request).as_str() {
                    input if input.starts_with("spawn") => Some(last_user_content(&request)),
                    input if input.starts_with("resume") => Some(last_user_content(&request)),
                    _ => None,
                }
            } else {
                None
            };
            let after_tool = request
                .messages
                .last()
                .is_some_and(|message| message.role == Role::Tool);
            Box::pin(async move {
                if depth > 0 {
                    if let Some((started, release, observed_id)) = child_gate {
                        if let Some(id) = child_agent_id {
                            *observed_id.lock().unwrap() = Some(id);
                        }
                        started.open();
                        release.wait().await;
                    }
                    return Ok(common::text_response("child done"));
                }
                if after_tool {
                    return Ok(common::text_response("parent done"));
                }
                match tool {
                    Some(tool) => Ok(common::tool_response(
                        "delegate",
                        vec![common::tool_call("control-call", &tool, &[])],
                    )),
                    None => Ok(common::text_response("no tool")),
                }
            })
        },
    )
}

fn control_executor(
    outcomes: Arc<Mutex<Vec<(String, CoreResult<SubagentResult>)>>>,
    child_ids: Arc<Mutex<BTreeMap<String, AgentId>>>,
) -> Arc<FakeExecutor> {
    FakeExecutor::new(Arc::new(
        move |scope: Scope,
              _batch_id: String,
              calls: Vec<ToolCallRequest>|
              -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
            let outcomes = Arc::clone(&outcomes);
            let child_ids = Arc::clone(&child_ids);
            Box::pin(async move {
                let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                let mut results = Vec::with_capacity(calls.len());
                for call in calls {
                    let ordinal = outcomes.lock().unwrap().len();
                    let child_name = format!("Control Child {ordinal}");
                    let spec_key = match call.name.as_str() {
                        "spawn-isolated" | "spawn" | "resume" => "isolated",
                        "spawn-shared" | "resume-shared" => "shared",
                        other => {
                            return Err(CoreError::Config(format!("unexpected tool '{other}'")))
                        }
                    };
                    let result = match call.name.as_str() {
                        "spawn-isolated" => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec(
                                        &child_name,
                                        "child task",
                                        ContextMode::Isolated,
                                    ),
                                )
                                .await
                        }
                        "spawn-shared" => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec(
                                        &child_name,
                                        "child task",
                                        ContextMode::SharedWorkspace,
                                    ),
                                )
                                .await
                        }
                        "spawn" => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec(
                                        &child_name,
                                        "child task",
                                        ContextMode::Isolated,
                                    ),
                                )
                                .await
                        }
                        "resume" | "resume-shared" => {
                            let source = if call.name == "resume" {
                                "spawn"
                            } else {
                                "spawn-shared"
                            };
                            let id = {
                                let ids = child_ids.lock().unwrap();
                                ids.get(source).cloned().expect("child id captured")
                            };
                            spawner
                                .resume_subagent(
                                    &scope,
                                    None,
                                    common::direct_resume(id, Some("resume task")),
                                )
                                .await
                        }
                        other => Err(CoreError::Config(format!("unexpected tool '{other}'"))),
                    };
                    let (output, is_error) = match &result {
                        Ok(result) => {
                            if call.name.starts_with("spawn") {
                                child_ids
                                    .lock()
                                    .unwrap()
                                    .insert(call.name.clone(), result.child_agent_id.clone());
                            }
                            (result.output.clone(), false)
                        }
                        Err(error) => (error.to_string(), true),
                    };
                    outcomes
                        .lock()
                        .unwrap()
                        .push((spec_key.to_string(), result));
                    results.push(ToolCallResult {
                        call_id: call.id,
                        name: call.name,
                        output,
                        is_error,
                        truncated: false,
                        images: Vec::new(),
                    });
                }
                Ok(results)
            })
        },
    ))
}

#[tokio::test]
async fn disabled_subagents_reject_spawn_and_resume_but_keep_inspection_and_reenable() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let child_started = Gate::new();
        let child_release = Gate::new();
        let active_child_id: Arc<Mutex<Option<AgentId>>> = Arc::new(Mutex::new(None));
        let provider = FakeProvider::new(
            "fake",
            control_responder_with_child_gate(Some((
                child_started.clone(),
                child_release.clone(),
                Arc::clone(&active_child_id),
            ))),
        );
        let outcomes: Arc<Mutex<Vec<(String, CoreResult<SubagentResult>)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let child_ids: Arc<Mutex<BTreeMap<String, AgentId>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let executor = control_executor(Arc::clone(&outcomes), Arc::clone(&child_ids));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&meta.session_id, "spawn-enabled", "spawn").await;
        within(child_started.wait()).await;
        let child_id = active_child_id
            .lock()
            .unwrap()
            .clone()
            .expect("active child id captured");

        let mut disabled = config.clone();
        disabled.enable_subagents = false;
        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&disabled))
            .await
            .expect("valid subagents toggle reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        let active_view = harness
            .controller
            .inspect_subagent(&meta.session_id, &child_id)
            .await
            .expect("active child inspection while disabled")
            .expect("active child exists");
        assert!(active_view.summary.running);
        assert_eq!(active_view.summary.child_agent_id, child_id);

        child_release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("spawn-enabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(
            outcomes.lock().unwrap()[0]
                .1
                .as_ref()
                .expect("enabled spawn succeeds")
                .child_agent_id,
            child_id,
            "active child admitted before disable must complete normally"
        );

        harness
            .submit(&meta.session_id, "spawn-disabled", "spawn")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("spawn-disabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness
            .submit(&meta.session_id, "resume-disabled", "resume")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("resume-disabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 3);
            assert!(matches!(&outcomes[1].1, Err(CoreError::Config(_))));
            assert!(matches!(&outcomes[2].1, Err(CoreError::Config(_))));
        }
        let children = harness
            .controller
            .list_subagents(&meta.session_id)
            .await
            .expect("child listing")
            .expect("supported child listing");
        assert_eq!(children.len(), 1, "disabled admission must not create children");
        assert_eq!(children[0].child_agent_id, child_id);
        assert!(harness
            .controller
            .inspect_subagent(&meta.session_id, &child_id)
            .await
            .expect("inspection while disabled")
            .is_some());

        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&config))
            .await
            .expect("valid subagents re-enable reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        harness
            .submit(&meta.session_id, "resume-enabled", "resume")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("resume-enabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness.submit(&meta.session_id, "spawn-enabled-2", "spawn").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("spawn-enabled-2")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 5);
            assert_eq!(
                outcomes[3].1.as_ref().expect("enabled resume succeeds").output,
                "child done"
            );
            assert_eq!(
                outcomes[4].1.as_ref().expect("enabled spawn succeeds").output,
                "child done"
            );
        }
        assert_eq!(
            harness
                .controller
                .list_subagents(&meta.session_id)
                .await
                .expect("child listing after re-enable")
                .expect("supported child listing")
                .len(),
            2
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabled_shared_workspace_refuses_shared_admissions_but_keeps_isolated_and_reenables() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", control_responder());
        let outcomes: Arc<Mutex<Vec<(String, CoreResult<SubagentResult>)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let child_ids: Arc<Mutex<BTreeMap<String, AgentId>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let executor = control_executor(Arc::clone(&outcomes), Arc::clone(&child_ids));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&meta.session_id, "shared-initial", "spawn-shared")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("shared-initial")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        let shared_id = outcomes.lock().unwrap()[0]
            .1
            .as_ref()
            .expect("initial shared spawn succeeds")
            .child_agent_id
            .clone();

        let mut disabled = config.clone();
        disabled.enable_shared_workspace = false;
        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&disabled))
            .await
            .expect("valid shared workspace toggle reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);

        harness
            .submit(&meta.session_id, "shared-disabled", "spawn-shared")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("shared-disabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness
            .submit(&meta.session_id, "isolated-allowed", "spawn-isolated")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("isolated-allowed")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness
            .submit(&meta.session_id, "shared-resume-disabled", "resume-shared")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("shared-resume-disabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 4);
            assert!(matches!(&outcomes[1].1, Err(CoreError::Config(_))));
            assert!(outcomes[2].1.is_ok(), "isolated admissions remain enabled");
            assert!(matches!(&outcomes[3].1, Err(CoreError::Config(_))));
        }
        let children = harness
            .controller
            .list_subagents(&meta.session_id)
            .await
            .expect("child listing")
            .expect("supported child listing");
        assert_eq!(children.len(), 2, "rejected shared admission creates no child");
        assert!(children.iter().any(|child| child.child_agent_id == shared_id));
        assert!(harness
            .controller
            .inspect_subagent(&meta.session_id, &shared_id)
            .await
            .expect("inspection while shared workspace disabled")
            .is_some());

        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&config))
            .await
            .expect("valid shared workspace re-enable reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        harness
            .submit(&meta.session_id, "shared-reenabled", "spawn-shared")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("shared-reenabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness
            .submit(&meta.session_id, "shared-resume-enabled", "resume-shared")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("shared-resume-enabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 6);
            assert_eq!(
                outcomes[4].1.as_ref().expect("re-enabled shared spawn succeeds").output,
                "child done"
            );
            assert_eq!(
                outcomes[5].1.as_ref().expect("re-enabled shared resume succeeds").output,
                "child done"
            );
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn disabled_shared_workspace_rejects_post_hook_mode_change() {
    within(async {
        let disabled_config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            enable_shared_workspace: false,
            ..AgentRuntimeConfig::default()
        };
        let enabled_config = AgentRuntimeConfig {
            enable_shared_workspace: true,
            ..disabled_config.clone()
        };
        let provider = FakeProvider::new("fake", control_responder());
        let outcomes: Arc<Mutex<Vec<(String, CoreResult<SubagentResult>)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let child_ids: Arc<Mutex<BTreeMap<String, AgentId>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let executor = control_executor(Arc::clone(&outcomes), Arc::clone(&child_ids));
        let store = MemoryStore::new();
        let harness = Harness::start(&disabled_config, {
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
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_calls_for_hook = Arc::clone(&hook_calls);
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                0,
                move |_scope: &Scope, payload: &mut SubagentSpawnHookPayload| {
                    let hook_calls = Arc::clone(&hook_calls_for_hook);
                    Box::pin(async move {
                        if payload.request.task == "child task" {
                            hook_calls.fetch_add(1, Ordering::SeqCst);
                            payload.request.context_mode = ContextMode::SharedWorkspace;
                        }
                        Ok(HookOutcome::Continue)
                    })
                },
            )
            .unwrap();
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness
            .submit(&meta.session_id, "hook-shared-disabled", "spawn")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("hook-shared-disabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 1);
            assert!(matches!(&outcomes[0].1, Err(CoreError::Config(_))));
        }
        assert_eq!(hook_calls.load(Ordering::SeqCst), 1);
        assert!(
            store.child_conversations(&meta.session_id).is_empty(),
            "post-hook SharedWorkspace admission must not register a child while disabled"
        );

        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&enabled_config))
            .await
            .expect("valid shared workspace enable reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        harness
            .submit(&meta.session_id, "hook-shared-enabled", "spawn")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("hook-shared-enabled")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 2);
            assert_eq!(
                outcomes[1].1.as_ref().expect("post-hook SharedWorkspace spawn succeeds").output,
                "child done"
            );
        }
        assert_eq!(hook_calls.load(Ordering::SeqCst), 2);
        let children = store.child_conversations(&meta.session_id);
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].context_mode, ContextMode::SharedWorkspace);
        harness.stop().await;
    })
    .await;
}
