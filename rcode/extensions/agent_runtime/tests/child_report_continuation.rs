//! Focused `AGT-API-05` coverage: an idle completed child autonomously continues from a durable
//! background report with current permission narrowing, original ceilings/candidates, a fresh
//! execution identity, and report-only input.

mod common;

use async_trait::async_trait;
use common::{
    as_provider, as_store, config_document, subagent_spec, FakeProvider, Gate, Harness,
    MemoryStore, Respond,
};
use rcode_agent_runtime::{AgentRoleConfig, AgentRuntimeConfig};
use rcode_core::{BoxFuture, ConfigReloadStatus, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, AgentId, AgentRecoveryPhase, BgTaskDelays, BgTaskInvocation, BgTaskMode,
    BgTaskOptions, BgTaskOwner, BgTaskPolicy, ContextMode, LlmRequest, LlmResponse, Role,
    SessionStore, SubagentSpawner, Tool, ToolCallRequest, ToolCallResult, ToolDefinition,
    ToolExecutor, ToolPresentationHandle, TurnCompletionStatus, TurnDisplayAnchorKind, TurnId,
    WorkspacePolicy, BGTASK_REPORT_KEY,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

struct ScenarioDeadline {
    at: tokio::time::Instant,
}

impl ScenarioDeadline {
    fn new() -> Self {
        Self {
            at: tokio::time::Instant::now() + Duration::from_secs(10),
        }
    }

    async fn gate<F: Future>(&self, label: &'static str, future: F) -> F::Output {
        match tokio::time::timeout_at(self.at, future).await {
            Ok(output) => output,
            Err(_) => panic!("{label} timed out within the 10s scenario budget"),
        }
    }
}

struct StubBackgroundTool {
    name: String,
}

#[async_trait]
impl Tool for StubBackgroundTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.clone(),
            description: "child background tool".to_string(),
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

struct ReportContinuationExecutor {
    gate: Gate,
    context_mode: ContextMode,
}

#[async_trait]
impl ToolExecutor for ReportContinuationExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "report continuation executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let call = calls
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::Config("expected one tool call".to_string()))?;
        let presentation = presentations
            .into_iter()
            .next()
            .ok_or_else(|| CoreError::Config("expected one presentation handle".to_string()))?;
        match call.name.as_str() {
            "delegate" => {
                let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                let mut spec = subagent_spec(
                    "report child",
                    "child initial task",
                    self.context_mode,
                );
                spec.role = Some("worker".to_string());
                spec.allowed_tools = Some(vec!["launch_bg".to_string()]);
                let result = spawner.run_subagent(scope, None, spec).await?;
                Ok(vec![ToolCallResult {
                    call_id: call.id,
                    name: call.name,
                    output: result.output,
                    is_error: false,
                    truncated: false,
                    images: Vec::new(),
                }])
            }
            "launch_bg" => {
                let owner = scope.require_service::<dyn BgTaskOwner>()?;
                let provider: Arc<dyn Tool> = Arc::new(StubBackgroundTool {
                    name: call.name.clone(),
                });
                let invocation = BgTaskInvocation::new(
                    call.clone(),
                    BgTaskOptions {
                        mode: BgTaskMode::Background,
                        policy: BgTaskPolicy::Always,
                        id: Some("child-bg-task".to_string()),
                        description: "child background task".to_string(),
                    },
                    BgTaskDelays {
                        auto_after_ms: 60_000,
                        wake_delay_ms: 1,
                    },
                    presentation,
                    provider,
                );
                let gate = self.gate.clone();
                let call_id = call.id.clone();
                let tool_name = call.name.clone();
                let ack = rcode_protocol::run_bgtask_factory(
                    &owner,
                    scope,
                    invocation,
                    move |_work_scope| async move {
                        gate.wait().await;
                        ToolCallResult { call_id,
                        name: tool_name,
                        output: "background child output".to_string(),
                        is_error: false, truncated: false, images: Vec::new(),  }
                    },
                )
                .await?;
                Ok(vec![ack])
            }
            other => Err(CoreError::Config(format!(
                "unexpected tool call '{other}'"
            ))),
        }
    }
}

#[tokio::test]
async fn idle_completed_child_continues_from_durable_report_with_current_ceiling() {
    let deadline = ScenarioDeadline::new();
    {
        let mut roles = BTreeMap::new();
        roles.insert(
            "worker".to_string(),
            AgentRoleConfig {
                description: "worker role".to_string(),
                allowed_tools: Some(vec!["launch_bg".to_string(), "echo".to_string()]),
                ..AgentRoleConfig::default()
            },
        );
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            roles,
            ..AgentRuntimeConfig::default()
        };
        let gate = Gate::new();
        let responder: Respond = Arc::new(
            |scope: Scope,
             request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten();
                Box::pin(async move {
                    let context = context.expect("agent context");
                    if context.depth == 0 {
                        let last_is_tool = request
                            .messages
                            .last()
                            .is_some_and(|message| message.role == Role::Tool);
                        return Ok(if last_is_tool {
                            common::text_response("root done")
                        } else {
                            common::tool_response(
                                "delegate to child",
                                vec![common::tool_call("delegate-call", "delegate", &[])],
                            )
                        });
                    }
                    let has_report = request
                        .messages
                        .iter()
                        .any(|message| message.content.contains("Background task report"));
                    if has_report {
                        return Ok(common::text_response("continued child done"));
                    }
                    let last_is_tool = request
                        .messages
                        .last()
                        .is_some_and(|message| message.role == Role::Tool);
                    Ok(if last_is_tool {
                        common::text_response("initial child done")
                    } else {
                        common::tool_response(
                            "launch background work",
                            vec![common::tool_call("bg-call-1", "launch_bg", &[])],
                        )
                    })
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let executor: Arc<dyn ToolExecutor> = Arc::new(ReportContinuationExecutor {
            gate: gate.clone(),
            context_mode: ContextMode::Isolated,
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
                root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
            }
        })
        .await;
        let meta = harness.create_session().await;
        let mut turn_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut subagent_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);

        deadline
            .gate(
                "submitting root turn",
                harness.submit(&meta.session_id, "root-turn", "root task"),
            )
            .await;
        let root_done = deadline
            .gate(
                "waiting for root turn completion",
                Harness::next_completion(&mut turn_completed, &TurnId::new("root-turn")),
            )
            .await;
        assert_eq!(root_done.status, TurnCompletionStatus::Completed);

        let registrations = store.child_conversations(&meta.session_id);
        assert_eq!(registrations.len(), 1);
        let child_id = registrations[0].child_agent_id.clone();
        let registration_before = registrations[0].clone();
        assert_eq!(registration_before.title.as_deref(), Some("report child"));
        assert_eq!(registration_before.resumed_at, None);

        deadline
            .gate("waiting for initial child completion event", async {
                loop {
                    let event = subagent_completed
                        .recv()
                        .await
                        .expect("subagent completed receiver");
                    if event.payload.child_agent_id != child_id {
                        continue;
                    }
                    if event.payload.status == TurnCompletionStatus::Completed
                        && event.payload.output == "initial child done"
                    {
                        break;
                    }
                    panic!(
                        "initial child completed unexpectedly: status={:?} output={:?}",
                        event.payload.status, event.payload.output
                    );
                }
            })
            .await;

        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let root_history_before = store.messages(&meta.session_id, &root_agent);
        let child_history_before = store.messages(&meta.session_id, &child_id);
        let input_anchor = child_history_before
            .iter()
            .find_map(|message| {
                message.turn_display_anchor().filter(|anchor| {
                    anchor.kind == TurnDisplayAnchorKind::ExecutionInput
                })
            })
            .expect("child execution input anchor");
        let initial_final_anchor = child_history_before
            .iter()
            .find(|message| {
                message.role == Role::Assistant && message.content == "initial child done"
            })
            .and_then(|message| message.turn_display_anchor())
            .expect("initial child final anchor");
        let recovery_before = store
            .agent_recovery(&meta.session_id, &child_id)
            .expect("child recovery record");
        let provider_calls_before = provider.call_count();

        // Narrow the currently configured role before the report wakes the child: the
        // continuation must use current permissions narrowed against the original ceilings.
        let mut reloaded = config.clone();
        reloaded
            .roles
            .get_mut("worker")
            .expect("worker role")
            .allowed_tools = Some(vec!["echo".to_string()]);
        let reload = deadline
            .gate(
                "reloading role permissions",
                harness
                    .config_source
                    .propose_reload(&harness.root, config_document(&reloaded)),
            )
            .await
            .expect("reload role permissions");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);

        gate.open();

        let continuation_event = deadline
            .gate("waiting for child report continuation completion", async {
                loop {
                    let event = subagent_completed
                        .recv()
                        .await
                        .expect("subagent completed receiver");
                    if event.payload.child_agent_id != child_id {
                        continue;
                    }
                    if event.payload.status == TurnCompletionStatus::Completed
                        && event.payload.output == "continued child done"
                    {
                        break event.payload.clone();
                    }
                    panic!(
                        "child report continuation ended unexpectedly: status={:?} output={:?}",
                        event.payload.status, event.payload.output
                    );
                }
            })
            .await;
        assert_eq!(continuation_event.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), provider_calls_before + 1);

        let continuation_request = provider.request(provider_calls_before);
        let continuation_scope = provider.scope(provider_calls_before);
        let continuation_context = continuation_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .expect("context lookup")
            .expect("continuation agent context");
        assert_eq!(continuation_context.agent_id, child_id);
        assert_eq!(continuation_context.parent_agent_id, Some(root_agent.clone()));
        assert_eq!(continuation_context.depth, 1);
        assert_eq!(continuation_context.role.as_deref(), Some("worker"));
        assert_eq!(
            continuation_context.allowed_tools,
            Some(Vec::<String>::new()),
            "current role permission must narrow the original child ceiling"
        );
        let initial_child_request = (0..provider_calls_before)
            .map(|index| (provider.scope(index), provider.request(index)))
            .find(|(scope, request)| {
                scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .ok()
                    .flatten()
                    .is_some_and(|context| context.depth == 1)
                    && !request.messages.iter().any(|message| {
                        message.role == Role::System
                            && message.content.contains("Background task report")
                    })
            })
            .map(|(_, request)| request)
            .expect("initial child provider request");
        assert_eq!(
            continuation_request.provider, initial_child_request.provider,
            "continuation must preserve the original narrowed provider candidate"
        );
        assert_eq!(
            continuation_request.model, initial_child_request.model,
            "continuation must preserve the original narrowed model candidate"
        );

        let continuation_user_messages: Vec<&rcode_protocol::DialogMessage> = continuation_request
            .messages
            .iter()
            .filter(|message| message.role == Role::User)
            .collect();
        assert_eq!(
            continuation_user_messages.len(),
            2,
            "only the original child task plus the projected report notice may be user-role"
        );
        assert_eq!(continuation_user_messages[0].content, "child initial task");
        let report_notice = continuation_user_messages[1];
        assert!(
            report_notice
                .content
                .starts_with("[Turn injection child-bg-task from background_task]\nBackground task report"),
            "non-positional providers receive the exact labelled notice projection"
        );
        assert!(report_notice.content.contains("background child output"));
        assert!(!report_notice.extra.contains_key(BGTASK_REPORT_KEY));
        assert!(!continuation_request.messages.iter().any(|message| {
            message.role == Role::System && message.content.contains("Background task report")
        }));
        assert!(continuation_request
            .messages
            .iter()
            .all(|message| !message.extra.contains_key(BGTASK_REPORT_KEY)));

        // The child continuation must not redirect to or mutate the parent conversation.
        assert_eq!(
            store.messages(&meta.session_id, &root_agent),
            root_history_before
        );

        let child_history_after = store.messages(&meta.session_id, &child_id);
        assert_eq!(
            child_history_after
                .iter()
                .filter(|message| message.role == Role::User)
                .count(),
            1
        );
        let stored_report = child_history_after
            .iter()
            .find(|message| message.content.contains("Background task report"))
            .expect("durable report row remains in child history");
        assert_eq!(stored_report.role, Role::System);
        assert!(stored_report.extra.contains_key(BGTASK_REPORT_KEY));
        assert!(stored_report.content.contains("background child output"));
        let final_message = child_history_after
            .iter()
            .rev()
            .find(|message| {
                message.role == Role::Assistant && message.content == "continued child done"
            })
            .expect("continued child final reply");
        let final_anchor = final_message
            .turn_display_anchor()
            .expect("continuation final anchor");
        let continuation_turn_state = continuation_scope
            .get_inherited(&keys::TURN_STATE)
            .expect("continuation turn state lookup")
            .expect("continuation turn state");
        assert_eq!(
            continuation_turn_state.turn_id, final_anchor.turn_id,
            "continuation live execution must reuse the recovery attempt TurnId"
        );
        assert_eq!(final_anchor.kind, TurnDisplayAnchorKind::FinalReply);
        assert_eq!(final_anchor.root_record_id, input_anchor.root_record_id);
        assert_eq!(final_anchor.parent_record_id, input_anchor.parent_record_id);
        assert_eq!(final_anchor.parent_agent_id, input_anchor.parent_agent_id);
        assert_ne!(final_anchor.record_id, initial_final_anchor.record_id);
        assert_ne!(final_anchor.turn_id, initial_final_anchor.turn_id);
        assert!(
            final_anchor.root_reply_ordinal.expect("child reply ordinal")
                > initial_final_anchor
                    .root_reply_ordinal
                    .expect("initial child reply ordinal")
        );

        let registration_after = store
            .child_conversation(&meta.session_id, &child_id)
            .expect("child registration after continuation");
        assert_eq!(registration_after, registration_before);

        let recovery_after = store
            .agent_recovery(&meta.session_id, &child_id)
            .expect("recovery after continuation");
        assert_eq!(recovery_after.launch_kind, recovery_before.launch_kind);
        assert_eq!(recovery_after.settings, recovery_before.settings);
        assert_eq!(recovery_after.ceiling, recovery_before.ceiling);
        assert_eq!(
            recovery_after.retry_links.len(),
            recovery_before.retry_links.len() + 1
        );
        let link = recovery_after
            .retry_links
            .last()
            .expect("continuation provenance link");
        assert_eq!(link.attempt_record_id, final_anchor.record_id);
        assert_eq!(link.attempt_turn_id, final_anchor.turn_id);
        assert_eq!(link.original_input_anchor, input_anchor);
        assert_eq!(recovery_after.phase, AgentRecoveryPhase::Terminal);
        assert_eq!(
            recovery_after
                .terminal_outcome
                .expect("terminal outcome")
                .status,
            TurnCompletionStatus::Completed
        );
        assert_eq!(
            recovery_after.retry.remaining_iterations,
            recovery_before.retry.remaining_iterations
        );
        assert_eq!(
            recovery_after.retry.remaining_budget,
            recovery_before.retry.remaining_budget
        );
        assert!(!recovery_after.retry.eligible);
        assert_eq!(
            recovery_after.history_binding,
            common::history_binding_for(&child_history_after)
        );

        deadline.gate("stopping harness", harness.stop()).await;
    }
}

async fn deferred_child_wake_until_reenabled(
    context_mode: ContextMode,
    disable_subagents: bool,
) {
    let deadline = ScenarioDeadline::new();
    let mut roles = BTreeMap::new();
    roles.insert(
        "worker".to_string(),
        AgentRoleConfig {
            description: "worker role".to_string(),
            allowed_tools: Some(vec!["launch_bg".to_string()]),
            ..AgentRoleConfig::default()
        },
    );
    let config = AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        stream_responses: false,
        roles,
        ..AgentRuntimeConfig::default()
    };
    let gate = Gate::new();
    let responder: Respond = Arc::new(
        |scope: Scope,
         request: LlmRequest,
         _index: usize|
         -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move {
                let context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .expect("context lookup")
                    .expect("agent context");
                if context.depth == 0 {
                    let last_is_tool = request
                        .messages
                        .last()
                        .is_some_and(|message| message.role == Role::Tool);
                    return Ok(if last_is_tool {
                        common::text_response("root done")
                    } else {
                        common::tool_response(
                            "delegate to child",
                            vec![common::tool_call("delegate-call", "delegate", &[])],
                        )
                    });
                }
                if request.messages.iter().any(|message| {
                    message.content.contains("Background task report")
                }) {
                    return Ok(common::text_response("continued child done"));
                }
                let last_is_tool = request
                    .messages
                    .last()
                    .is_some_and(|message| message.role == Role::Tool);
                Ok(if last_is_tool {
                    common::text_response("initial child done")
                } else {
                    common::tool_response(
                        "launch background work",
                        vec![common::tool_call("bg-call-1", "launch_bg", &[])],
                    )
                })
            })
        },
    );
    let provider = FakeProvider::new("fake", responder);
    let store = MemoryStore::new();
    let executor: Arc<dyn ToolExecutor> = Arc::new(ReportContinuationExecutor {
        gate: gate.clone(),
        context_mode,
    });
    let harness = Harness::start(&config, {
        let provider = Arc::clone(&provider);
        let store = Arc::clone(&store);
        let executor = Arc::clone(&executor);
        move |root, providers, _tools| {
            providers.declare_provider(as_provider(provider));
            root.register_service::<dyn ToolExecutor>(executor).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store)).unwrap();
        }
    })
    .await;
    let meta = harness.create_session().await;
    let mut turn_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    let mut subagent_completed = harness.subscribe(&topics::AGENT_SUBAGENT_COMPLETED);

    deadline
        .gate(
            "submitting root turn",
            harness.submit(&meta.session_id, "root-turn", "root task"),
        )
        .await;
    let root_done = deadline
        .gate(
            "waiting for root turn completion",
            Harness::next_completion(&mut turn_completed, &TurnId::new("root-turn")),
        )
        .await;
    assert_eq!(root_done.status, TurnCompletionStatus::Completed);
    let registrations = store.child_conversations(&meta.session_id);
    assert_eq!(registrations.len(), 1);
    let child_id = registrations[0].child_agent_id.clone();
    deadline
        .gate("waiting for initial child completion event", async {
            loop {
                let event = subagent_completed
                    .recv()
                    .await
                    .expect("subagent completed receiver");
                if event.payload.child_agent_id != child_id {
                    continue;
                }
                if event.payload.status == TurnCompletionStatus::Completed
                    && event.payload.output == "initial child done"
                {
                    break;
                }
                panic!(
                    "initial child completed unexpectedly: status={:?} output={:?}",
                    event.payload.status, event.payload.output
                );
            }
        })
        .await;
    let calls_before = provider.call_count();

    let mut disabled = config.clone();
    if disable_subagents {
        disabled.enable_subagents = false;
    } else {
        disabled.enable_shared_workspace = false;
    }
    let reload = deadline
        .gate(
            "reloading disabled capability",
            harness
                .config_source
                .propose_reload(&harness.root, config_document(&disabled)),
        )
        .await
        .expect("reload disabled capability");
    assert_eq!(reload.status, ConfigReloadStatus::Applied);
    gate.open();

    deadline
        .gate("waiting for durable report while disabled", async {
            loop {
                if store
                    .messages(&meta.session_id, &child_id)
                    .iter()
                    .any(|message| message.content.contains("Background task report"))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        provider.call_count(),
        calls_before,
        "disabled child wake must defer without dispatching or spinning"
    );
    let child_history = store.messages(&meta.session_id, &child_id);
    assert!(
        child_history
            .iter()
            .any(|message| message.content.contains("Background task report")),
        "durable mandatory report must remain preserved while wake is deferred"
    );
    assert!(
        child_history
            .iter()
            .all(|message| message.content != "continued child done"),
        "disabled wake must not execute the continuation"
    );

    let reload = deadline
        .gate(
            "reloading enabled capability",
            harness
                .config_source
                .propose_reload(&harness.root, config_document(&config)),
        )
        .await
        .expect("reload enabled capability");
    assert_eq!(reload.status, ConfigReloadStatus::Applied);
    let continuation_event = deadline
        .gate("waiting for deferred child wake after re-enable", async {
            loop {
                let event = subagent_completed
                    .recv()
                    .await
                    .expect("subagent completed receiver");
                if event.payload.child_agent_id != child_id {
                    continue;
                }
                if event.payload.status == TurnCompletionStatus::Completed
                    && event.payload.output == "continued child done"
                {
                    break event.payload.clone();
                }
                panic!(
                    "deferred child continuation ended unexpectedly: status={:?} output={:?}",
                    event.payload.status, event.payload.output
                );
            }
        })
        .await;
    assert_eq!(continuation_event.output, "continued child done");
    assert_eq!(
        provider.call_count(),
        calls_before + 1,
        "re-enable runs exactly one preserved continuation without timer retries"
    );
    assert!(provider
        .request(calls_before)
        .messages
        .iter()
        .any(|message| message.content.contains("Background task report")));
    deadline.gate("stopping harness", harness.stop()).await;
}

#[tokio::test]
async fn disabled_subagents_defer_child_wake_until_reenable() {
    deferred_child_wake_until_reenabled(ContextMode::Isolated, true).await;
}

#[tokio::test]
async fn disabled_shared_workspace_defers_child_wake_until_reenable() {
    deferred_child_wake_until_reenabled(ContextMode::SharedWorkspace, false).await;
}
