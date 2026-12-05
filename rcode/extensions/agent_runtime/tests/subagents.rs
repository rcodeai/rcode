//! `AGT-API-05`, `AGT-ACC-03`, `AGT-EXC-05`: hierarchical subagents, context modes, quotas,
//! monotonic tool narrowing, workspace-policy derivation, and hook gates.

mod common;

use common::{
    as_executor, as_provider, as_store, config_document, subagent_spec, within, FakeExecutor,
    FakeProvider, Gate, Harness, MemoryStore, Respond,
};
use rcode_agent_runtime::{AgentRuntimeConfig, SubagentRoleConfig};
use rcode_core::{
    BoxFuture, ConfigReloadStatus, CoreError, CoreResult, HookOutcome, Scope,
};
use rcode_protocol::{
    hooks, keys, topics, ArtifactEntry, ContextMode, LlmRequest, LlmResponse, Role,
    SessionStore, SubagentResult, SubagentResultHookPayload,
    SubagentSpawnHookPayload, SubagentSpawner, ThinkingLevel, ToolCallRequest, ToolCallResult,
    TurnCompletionStatus, TurnId, WorkspacePolicy,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn last_user_content(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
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

/// Builds a deterministic workspace policy rooted under a strict ancestor boundary.
fn policy(ancestor: &str, root: &str, commands: &[&str]) -> WorkspacePolicy {
    WorkspacePolicy {
        ancestor_roots: Arc::from(vec![PathBuf::from(ancestor)]),
        workspace_root: PathBuf::from(root),
        default_timeout_ms: 5_000,
        max_output_bytes: 4_096,
        allowed_commands: commands.iter().map(|command| command.to_string()).collect(),
    }
}

type SpawnOutcomes = Arc<Mutex<Vec<CoreResult<SubagentResult>>>>;

fn delegate_executor(
    outcomes: SpawnOutcomes,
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
                let mut spec = subagent_spec(task, mode);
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
                    let mut spec = subagent_spec(task, mode);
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
                if has_user_content(&request, "sub task") {
                    Box::pin(async move { Ok(common::text_response("sub answer")) })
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
            "sub task",
            ContextMode::Isolated,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut subagent_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "tree", "parent ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("tree")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let spawned_event = spawned.recv().await.expect("spawned event");
        assert_eq!(spawned_event.payload.session_id, meta.session_id);
        assert_eq!(spawned_event.payload.depth, 1);
        assert_eq!(spawned_event.payload.context_mode, ContextMode::Isolated);
        assert_eq!(spawned_event.payload.task_summary, "sub task");
        let child_id = spawned_event.payload.child_agent_id.clone();

        let completed_event = subagent_completed.recv().await.expect("completed event");
        assert_eq!(completed_event.payload.child_agent_id, child_id);
        assert_eq!(completed_event.payload.status, TurnCompletionStatus::Completed);
        assert_eq!(completed_event.payload.output, "sub answer");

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
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "fork task") {
                    Box::pin(async move { Ok(common::text_response("fork answer")) })
                } else if has_tool_result(&request) {
                    Box::pin(async move { Ok(common::text_response("parent done")) })
                } else if has_user_content(&request, "delegate now") {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("s1", "delegate", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move { Ok(common::text_response("seed reply")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let outcomes: SpawnOutcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = delegate_executor(
            Arc::clone(&outcomes),
            "fork task",
            ContextMode::ForkedSnapshot,
            None,
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&meta.session_id, "seed", "seed question").await;
        let seed = Harness::next_completion(&mut completed, &TurnId::new("seed")).await;
        assert_eq!(seed.final_content.as_deref(), Some("seed reply"));

        harness.submit(&meta.session_id, "fork", "delegate now").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("fork")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));

        let spawned_event = spawned.recv().await.expect("spawned event");
        assert_eq!(
            spawned_event.payload.context_mode,
            ContextMode::ForkedSnapshot
        );
        let child_id = spawned_event.payload.child_agent_id.clone();
        let parent_context = provider
            .scope(0)
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        assert_eq!(store.forks().len(), 1);
        let (fork_session, source_agent, target_agent) = store.forks()[0].clone();
        assert_eq!(fork_session, meta.session_id);
        assert_eq!(source_agent, parent_context.agent_id);
        assert_eq!(target_agent, child_id);

        let child_request = provider.request(2);
        let child_contents: Vec<&str> = child_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert!(
            child_contents.starts_with(&["seed question", "seed reply", "delegate now"]),
            "unexpected forked history: {child_contents:?}"
        );
        assert_eq!(child_contents.last().copied(), Some("fork task"));
        assert!(!child_contents.contains(&"parent done"));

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
            |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if has_user_content(&request, "shared task") {
                    Box::pin(async move { Ok(common::text_response("shared answer")) })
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
            "shared task",
            ContextMode::SharedWorkspace,
            None,
        );
        let base_policy = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("outer-boundary")]),
            workspace_root: PathBuf::from("outer-boundary/project"),
            default_timeout_ms: 5_000,
            max_output_bytes: 4_096,
            allowed_commands: vec!["ls".to_string(), "cat".to_string()],
        };
        let policy_for_setup = base_policy.clone();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
        parent_artifacts.append(ArtifactEntry {
            key: "notes".to_string(),
            author: child_context.agent_id.clone(),
            content: "shared artifact".to_string(),
            created_at_ms: 1,
        });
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
        assert_eq!(
            child_policy.ancestor_roots.len(),
            parent_policy.ancestor_roots.len() + 1
        );
        assert_eq!(
            child_policy.ancestor_roots.last(),
            Some(&parent_policy.workspace_root)
        );
        let parent_chain: &[PathBuf] = parent_policy.ancestor_roots.as_ref();
        let child_chain: &[PathBuf] = child_policy.ancestor_roots.as_ref();
        assert_eq!(&child_chain[..parent_chain.len()], parent_chain);
        assert_eq!(
            child_policy.default_timeout_ms,
            parent_policy.default_timeout_ms
        );
        assert_eq!(child_policy.max_output_bytes, parent_policy.max_output_bytes);
        assert_eq!(child_policy.allowed_commands, parent_policy.allowed_commands);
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
        let live_policy = policy("live-outer", "live-outer/project", &["ls"]);
        let captured_policy = policy(
            "snapshot-outer",
            "snapshot-outer/project",
            &["ls", "cat"],
        );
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
                            subagent_spec("snapshot child", ContextMode::Isolated),
                        )
                        .await
                        .expect("snapshot subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
            child_policy.ancestor_roots.last(),
            Some(&captured_policy.workspace_root)
        );
        assert_eq!(child_policy.allowed_commands, captured_policy.allowed_commands);
        assert_eq!(child_policy.default_timeout_ms, captured_policy.default_timeout_ms);
        assert_eq!(child_policy.max_output_bytes, captured_policy.max_output_bytes);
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
        let inherited_policy = policy("fallback-outer", "fallback-outer/project", &["ls"]);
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
                            subagent_spec("fallback child", ContextMode::Isolated),
                        )
                        .await
                        .expect("fallback subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
            child_policy.ancestor_roots.last(),
            Some(&inherited_policy.workspace_root)
        );
        assert_eq!(
            child_policy.allowed_commands,
            inherited_policy.allowed_commands
        );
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
            workspace_root: PathBuf::from("live-outer/project"),
            default_timeout_ms: 7_000,
            max_output_bytes: 8_192,
            allowed_commands: vec!["ls".to_string(), "cat".to_string()],
        };
        // A current-directory snapshot cannot be narrowed in place; it must be preserved verbatim
        // and installed explicitly, thereby overriding the different live inherited policy.
        let captured_dot = WorkspacePolicy {
            ancestor_roots: Arc::from(Vec::<PathBuf>::new()),
            workspace_root: PathBuf::from("."),
            default_timeout_ms: 3_000,
            max_output_bytes: 2_048,
            allowed_commands: vec!["ls".to_string()],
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
                            subagent_spec("dot child", ContextMode::Isolated),
                        )
                        .await
                        .expect("dot snapshot subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
        assert_eq!(child_policy, captured_dot);
        assert_eq!(child_policy.workspace_root, PathBuf::from("."));
        assert_ne!(child_policy.workspace_root, live_policy.workspace_root);
        assert_eq!(child_policy.allowed_commands, vec!["ls".to_string()]);
        assert_eq!(child_policy.default_timeout_ms, 3_000);
        assert_eq!(child_policy.max_output_bytes, 2_048);
        assert_eq!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("child effective policy"),
            captured_dot,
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
            workspace_root: PathBuf::from("./"),
            default_timeout_ms: 4_500,
            max_output_bytes: 3_072,
            allowed_commands: vec!["pwd".to_string()],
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
                            subagent_spec("inherited dot child", ContextMode::Isolated),
                        )
                        .await
                        .expect("inherited dot subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
        assert_eq!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("child effective policy"),
            inherited_dot
        );
        // Replacing the root slot proves the child carries an explicit frozen copy rather than
        // resolving the live inherited slot lazily.
        let replacement = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("replacement-outer")]),
            workspace_root: PathBuf::from("replacement-outer/project"),
            default_timeout_ms: 9_000,
            max_output_bytes: 16_384,
            allowed_commands: vec!["rm".to_string()],
        };
        harness
            .root
            .set_local(&keys::WORKSPACE_POLICY, replacement.clone());
        assert_eq!(
            child_scope
                .get_inherited(&keys::WORKSPACE_POLICY)
                .unwrap()
                .expect("child explicit policy"),
            inherited_dot,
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
                        .run_subagent(&scope, None, subagent_spec("bare child", ContextMode::Isolated))
                        .await
                        .expect("bare subagent run");
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
        let executor = delegate_executor(Arc::clone(&outcomes), "child", ContextMode::Isolated, None);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
                        let mut spec = subagent_spec("grandchild", ContextMode::Isolated);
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
            "child task",
            ContextMode::Isolated,
            Some(vec!["read".to_string()]),
        );
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
                                subagent_spec("sub-a", ContextMode::Isolated),
                                subagent_spec("sub-b", ContextMode::Isolated),
                            ],
                        )
                        .await;
                    outcomes.lock().unwrap().push(result);
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
                                subagent_spec("nested", ContextMode::Isolated),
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
                                subagent_spec("holder", ContextMode::Isolated),
                                subagent_spec("waiter", ContextMode::Isolated),
                            ],
                        )
                        .await;
                    parallel_results.lock().unwrap().push(result);
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
                                    subagent_spec("a-holder", ContextMode::Isolated),
                                )
                                .await
                                .expect("session A holder");
                        }
                        "delegate-b" => {
                            spawner
                                .run_subagent(
                                    &scope,
                                    None,
                                    subagent_spec("b-task", ContextMode::Isolated),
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
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
        let nested_error: Arc<Mutex<Option<CoreError>>> = Arc::new(Mutex::new(None));
        let nested_checked = Gate::new();
        let holder_release = Gate::new();
        let holder_handle: Arc<
            Mutex<Option<tokio::task::JoinHandle<CoreResult<SubagentResult>>>>,
        > = Arc::new(Mutex::new(None));
        let next_started = Arc::new(AtomicUsize::new(0));
        let next_b_attempted = Gate::new();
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
                    Box::pin(async move {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        let spawner = scope
                            .require_service::<dyn SubagentSpawner>()
                            .expect("spawner service");
                        let outcome = scope
                            .config_store()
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
                                subagent_spec("nested", ContextMode::Isolated),
                            )
                            .await;
                        *nested_error.lock().unwrap() = Some(
                            nested.expect_err(
                                "the in-flight turn must keep its pinned quota limit",
                            ),
                        );
                        nested_checked.open();
                        // The permit stays held until the after-complete hook releases; no
                        // store access happens after the spawning turn releases its lease.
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
                                        subagent_spec("holder", ContextMode::Isolated),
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
                                        subagent_spec("next-a", ContextMode::Isolated),
                                        subagent_spec("next-b", ContextMode::Isolated),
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
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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
                &hooks::AGENT_BEFORE_SUBAGENT_SPAWN,
                0,
                {
                    let next_b_attempted = next_b_attempted.clone();
                    move |_scope: &Scope, payload: &mut SubagentSpawnHookPayload| {
                        if payload.request.task == "next-b" {
                            next_b_attempted.open();
                        }
                        Box::pin(async move {
                            let _ = payload;
                            Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                        })
                    }
                },
            )
            .unwrap();
        harness
            .root
            .hooks()
            .register(
                &hooks::AGENT_AFTER_SUBAGENT_COMPLETE,
                0,
                {
                    let holder_release = holder_release.clone();
                    let active = Arc::clone(&active);
                    move |_scope: &Scope, payload: &mut SubagentResultHookPayload| {
                        let is_holder = payload.result.output == "holder done";
                        let holder_release = holder_release.clone();
                        let active = Arc::clone(&active);
                        Box::pin(async move {
                            if is_holder {
                                // Hold the quota permit after the subagent's last store access so
                                // the next turn observes it while the parent lease is released.
                                holder_release.wait().await;
                                active.fetch_sub(1, Ordering::SeqCst);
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
        assert_eq!(active.load(Ordering::SeqCst), 1);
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

        // The in-flight turn completes while its detached holder still owns a permit.
        let first = Harness::next_completion(&mut completed, &TurnId::new("reload-pinned")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        assert_eq!(first.final_content.as_deref(), Some("parent done"));
        assert_eq!(active.load(Ordering::SeqCst), 1);

        harness
            .submit(&meta.session_id, "after-reload", "next ask")
            .await;
        // The second next spawn has reached the pre-quota hook while the holder still owns its
        // permit; a replaced/independent pool would already have admitted it.
        next_b_attempted.wait().await;
        common::wait_until(|| next_started.load(Ordering::SeqCst) >= 1).await;
        assert_eq!(
            next_started.load(Ordering::SeqCst),
            1,
            "only one of the two next spawns may start while the holder retains a permit"
        );
        assert!(
            !next_two.is_open(),
            "the second next started before the holder released its permit"
        );
        assert_eq!(
            active.load(Ordering::SeqCst),
            2,
            "the new limit must apply while accounting for the holder's retained permit"
        );

        holder_release.open();
        next_two.wait().await;
        assert_eq!(next_started.load(Ordering::SeqCst), 2);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            2,
            "a replaced pool would let holder plus both next tasks run at once"
        );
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
        let executor = delegate_executor(Arc::clone(&outcomes), "child", ContextMode::Isolated, None);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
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

/// Spec: AGT-ACC-16
#[tokio::test]
async fn default_task_role_inherits_session_models_and_fallbacks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "config-primary".to_string(),
            default_model: "default-model".to_string(),
            fallback_models: vec!["config-fallback/config-model".to_string()],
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
            "sub task",
            "task",
            ContextMode::Isolated,
            None,
        );
        let primary_for_setup = Arc::clone(&primary);
        let fallback_for_setup = Arc::clone(&fallback);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers
                .register(as_provider(primary_for_setup))
                .expect("register session primary provider");
            providers
                .register(as_provider(fallback_for_setup))
                .expect("register session fallback provider");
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
            .create_session(None, Vec::new(), metadata)
            .await
            .expect("create session with model metadata");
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
            "sub task",
            "unknown",
            ContextMode::Isolated,
            None,
        );
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers
                .register(as_provider(provider_for_setup))
                .expect("register parent provider");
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
            SubagentRoleConfig {
                description: "Reviews code changes".to_string(),
                ..SubagentRoleConfig::default()
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "parent".to_string(),
            subagent_roles: roles,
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
            "sub task",
            "task",
            ContextMode::Isolated,
            None,
        );
        let provider_for_setup = Arc::clone(&provider);
        let executor_for_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers
                .register(as_provider(provider_for_setup))
                .expect("register parent provider");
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

/// Spec: AGT-ACC-16
#[tokio::test]
async fn configured_role_applies_routing_limits_prompt_and_tool_narrowing() {
    within(async {
        let mut roles = BTreeMap::new();
        roles.insert(
            "reviewer".to_string(),
            SubagentRoleConfig {
                description: "Reviews code changes".to_string(),
                model: Some("role-primary/role-model:medium".to_string()),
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
            fallback_models: vec!["config-fallback/config-backup".to_string()],
            temperature: Some(0.25),
            max_tokens: Some(999),
            max_tool_iterations: 4,
            max_retries: 0,
            subagent_roles: roles,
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
            providers
                .register(as_provider(parent_for_setup))
                .expect("register parent provider");
            providers
                .register(as_provider(primary_for_setup))
                .expect("register role primary provider");
            providers
                .register(as_provider(fallback_for_setup))
                .expect("register role fallback provider");
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                executor_for_setup,
            ))
            .expect("tool executor service");
        })
        .await;
        let available = harness.spawner.available_roles();
        assert_eq!(available.len(), 1);
        assert_eq!(available[0].name, "reviewer");

        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "configured-role", "parent task")
            .await;
        let completion = Harness::next_completion(
            &mut completed,
            &TurnId::new("configured-role"),
        )
        .await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let primary_request = primary.request(0);
        assert_eq!(primary_request.provider, "role-primary");
        assert_eq!(primary_request.model, "role-model");
        assert_eq!(primary_request.thinking_level, Some(ThinkingLevel::Medium));
        assert_eq!(primary_request.system_prompt.as_deref(), Some("Review changes carefully"));
        assert_eq!(primary_request.temperature, Some(0.75));
        assert_eq!(primary_request.max_tokens, Some(321));

        assert_eq!(fallback.call_count(), 1, "role fallback must be tried before streaming");
        let fallback_request = fallback.request(0);
        assert_eq!(fallback_request.provider, "role-fallback");
        assert_eq!(fallback_request.model, "role-backup");
        assert_eq!(fallback_request.thinking_level, Some(ThinkingLevel::Low));
        assert_eq!(fallback_request.system_prompt.as_deref(), Some("Review changes carefully"));
        assert_eq!(fallback_request.temperature, Some(0.75));
        assert_eq!(fallback_request.max_tokens, Some(321));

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
