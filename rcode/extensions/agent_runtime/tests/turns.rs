//! `AGT-ACC-01`, `AGT-ACC-02`, `AGT-API-04`: concurrent session isolation, the multi-iteration
//! tool loop, mailbox delivery, ordered hooks/events, streaming, and LLM error handling.

mod common;

use common::{
    as_executor, as_provider, as_store, within, FakeExecutor, FakeProvider, Gate, Harness,
    MemoryStore, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    BoxFuture, CoreError, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, keys, topics, AgentId, AgentMailboxMessage, LlmErrorHookPayload, LlmRequest,
    LlmRequestHookPayload, LlmResponse, LlmResponseHookPayload, Role, SessionStore, ToolCallRequest,
    ToolCallResult, TurnCompleteHookPayload, TurnCompletionStatus, TurnId, TurnInputHookPayload,
    WorkspacePolicy,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const HOOK_LOG: StateKey<Arc<Mutex<Vec<String>>>> =
    StateKey::new("test.agent_runtime.hook_log");

fn push_hook_log(scope: &Scope, entry: &str) -> CoreResult<()> {
    if let Some(log) = scope.get_inherited(&HOOK_LOG)? {
        log.lock().unwrap().push(entry.to_string());
    }
    Ok(())
}

fn log_before_turn<'a>(
    scope: &'a Scope,
    _payload: &'a mut TurnInputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "before_turn")?;
        Ok(HookOutcome::Continue)
    })
}

fn log_llm_before<'a>(
    scope: &'a Scope,
    _payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "llm_before")?;
        Ok(HookOutcome::Continue)
    })
}

fn log_llm_after<'a>(
    scope: &'a Scope,
    _payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "llm_after")?;
        Ok(HookOutcome::Continue)
    })
}

fn log_after_turn<'a>(
    scope: &'a Scope,
    _payload: &'a mut TurnCompleteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "after_turn")?;
        Ok(HookOutcome::Continue)
    })
}

fn short_circuit_turn<'a>(
    _scope: &'a Scope,
    payload: &'a mut TurnInputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.short_circuit_reply = Some("cached-turn".to_string());
        Ok(HookOutcome::ShortCircuit)
    })
}

fn short_circuit_llm<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.short_circuit_response = Some(common::text_response("cached-llm"));
        Ok(HookOutcome::ShortCircuit)
    })
}

fn log_llm_error<'a>(
    scope: &'a Scope,
    _payload: &'a mut LlmErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        push_hook_log(scope, "on_error")?;
        Ok(HookOutcome::Continue)
    })
}

fn text_responder(input_prefix: &'static str) -> Respond {
    Arc::new(
        move |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let input = request
                .messages
                .iter()
                .rev()
                .find(|message| message.role == Role::User)
                .map(|message| message.content.clone())
                .unwrap_or_default();
            Box::pin(async move { Ok(common::text_response(&format!("{input_prefix}{input}"))) })
        },
    )
}

#[tokio::test]
async fn two_sessions_execute_turns_concurrently_without_cross_leaks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let responder: Respond = Arc::new({
            let barrier = Arc::clone(&barrier);
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let barrier = Arc::clone(&barrier);
                let input = request
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.role == Role::User)
                    .map(|message| message.content.clone())
                    .unwrap_or_default();
                Box::pin(async move {
                    // Both sessions must reach the LLM concurrently or this never resolves.
                    barrier.wait().await;
                    Ok(common::text_response(&format!("reply:{input}")))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers
                .register(as_provider(Arc::clone(&provider)))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;

        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let first = harness.create_session().await;
        let first_created = created.recv().await.expect("first session created");
        let second = harness.create_session().await;
        let second_created = created.recv().await.expect("second session created");
        assert_eq!(first_created.payload.meta.session_id, first.session_id);
        assert_eq!(second_created.payload.meta.session_id, second.session_id);

        let mut first_completions = harness
            .root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                ScopeFilter::Subtree(first_created.payload.scope_id),
            )
            .unwrap();
        let mut second_completions = harness
            .root
            .event_bus()
            .subscribe(
                &topics::SESSION_TURN_COMPLETED,
                ScopeFilter::Subtree(second_created.payload.scope_id),
            )
            .unwrap();
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);

        harness.submit(&first.session_id, "turn-a", "alpha").await;
        harness.submit(&second.session_id, "turn-b", "beta").await;

        let first_done = Harness::next_completion(&mut first_completions, &TurnId::new("turn-a")).await;
        let second_done =
            Harness::next_completion(&mut second_completions, &TurnId::new("turn-b")).await;
        assert_eq!(first_done.status, TurnCompletionStatus::Completed);
        assert_eq!(second_done.status, TurnCompletionStatus::Completed);
        assert_eq!(first_done.final_content.as_deref(), Some("reply:alpha"));
        assert_eq!(second_done.final_content.as_deref(), Some("reply:beta"));
        assert_eq!(provider.call_count(), 2);

        let first_agent_messages = store.session_messages(&first.session_id);
        assert_eq!(first_agent_messages.len(), 1);
        let (_, messages) = &first_agent_messages[0];
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, Role::User);
        assert_eq!(messages[0].content, "alpha");
        assert_eq!(messages[1].role, Role::Assistant);
        assert_eq!(messages[1].content, "reply:alpha");
        assert!(!messages.iter().any(|message| message.content.contains("beta")));

        let second_agent_messages = store.session_messages(&second.session_id);
        assert_eq!(second_agent_messages.len(), 1);
        let (_, messages) = &second_agent_messages[0];
        assert_eq!(messages[0].content, "beta");
        assert_eq!(messages[1].content, "reply:beta");

        // Emitted LLM events carry the matching session scope in their lineage.
        for _ in 0..2 {
            let envelope = responses.recv().await.expect("response completed event");
            let expected_scope = if envelope.payload.session_id == first.session_id {
                first_created.payload.scope_id
            } else {
                second_created.payload.scope_id
            };
            assert!(
                envelope.scope_lineage.iter().any(|id| *id == expected_scope),
                "event escaped its session subtree"
            );
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn multi_iteration_tool_loop_preserves_batch_and_history_order() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            max_tool_iterations: 4,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                match index {
                    0 => Box::pin(async move {
                        Ok(common::tool_response(
                            "working",
                            vec![
                                common::tool_call("c1", "read_file", &[]),
                                common::tool_call("c2", "write_file", &[]),
                            ],
                        ))
                    }),
                    _ => Box::pin(async move { Ok(common::text_response("done")) }),
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                Box::pin(async move {
                    Ok(calls
                        .iter()
                        .map(|call| ToolCallResult {
                            call_id: call.id.clone(),
                            name: call.name.clone(),
                            output: format!("out:{}", call.name),
                            is_error: false,
                            truncated: false,
                        })
                        .collect())
                })
            },
        ));
        let store = MemoryStore::new();
        let policy = WorkspacePolicy {
            ancestor_roots: Arc::from(vec![PathBuf::from("sandbox-outer")]),
            workspace_root: PathBuf::from("sandbox-outer/project"),
            default_timeout_ms: 5_000,
            max_output_bytes: 4_096,
            allowed_commands: vec!["ls".to_string(), "cat".to_string()],
        };
        let policy_for_setup = policy.clone();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers
                .register(as_provider(Arc::clone(&provider)))
                .unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .unwrap();
            root.set_local(&keys::WORKSPACE_POLICY, policy_for_setup);
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "loop", "do it").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("loop")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(done.total_usage.input_tokens, 5);
        assert_eq!(done.total_usage.output_tokens, 9);

        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].batch_id, "loop:batch-1");
        assert_eq!(batches[0].iteration, Some(1));
        let call_ids: Vec<&str> = batches[0]
            .calls
            .iter()
            .map(|call| call.id.as_str())
            .collect();
        assert_eq!(call_ids, vec!["c1", "c2"]);

        let tool_scope = executor.scopes()[0].clone();
        assert_eq!(tool_scope.config().version(), 1);
        let context = tool_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .expect("narrowed agent context");
        assert_eq!(context.session_id, meta.session_id);
        assert_eq!(context.depth, 0);
        let effective_policy = tool_scope
            .get_inherited(&keys::WORKSPACE_POLICY)
            .unwrap()
            .expect("workspace policy");
        assert_eq!(effective_policy, policy);
        let entries = store.session_messages(&meta.session_id);
        assert_eq!(entries.len(), 1);
        let messages = &entries[0].1;
        let roles: Vec<Role> = messages.iter().map(|message| message.role).collect();
        assert_eq!(
            roles,
            vec![
                Role::User,
                Role::Assistant,
                Role::Tool,
                Role::Tool,
                Role::Assistant
            ]
        );
        assert_eq!(messages[1].tool_calls.len(), 2);
        assert_eq!(messages[2].tool_call_id.as_deref(), Some("c1"));
        assert_eq!(messages[2].content, "out:read_file");
        assert_eq!(messages[3].tool_call_id.as_deref(), Some("c2"));
        assert_eq!(messages[3].content, "out:write_file");

        let requests = provider.requests();
        assert_eq!(requests.len(), 2);
        let second_request = &requests[1];
        let tools: Vec<Option<&str>> = second_request
            .messages
            .iter()
            .filter(|message| message.role == Role::Tool)
            .map(|message| message.tool_call_id.as_deref())
            .collect();
        assert_eq!(tools, vec![Some("c1"), Some("c2")]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn max_tool_iterations_is_enforced_after_exactly_n_batches() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_tool_iterations: 2,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Ok(common::tool_response(
                        &format!("again-{index}"),
                        vec![common::tool_call(&format!("call-{index}"), "noop", &[])],
                    ))
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope,
             _batch_id: String,
             calls: Vec<ToolCallRequest>|
             -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                common::respond_ok_results(calls)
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
        harness.submit(&meta.session_id, "cap", "go").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("cap")).await;
        assert_eq!(done.status, TurnCompletionStatus::MaxIterationsReached);
        assert_eq!(done.final_content.as_deref(), Some("again-1"));
        assert_eq!(provider.call_count(), 2);
        assert_eq!(executor.batches().len(), 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn missing_tool_executor_records_error_results_and_continues() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if index == 0 {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "calling",
                            vec![common::tool_call("missing", "shell", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move { Ok(common::text_response("done")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "no-exec", "go").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("no-exec")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        let requests = provider.requests();
        let tool_message = requests[1]
            .messages
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("synthesized error tool result");
        assert_eq!(tool_message.tool_call_id.as_deref(), Some("missing"));
        assert!(
            tool_message.content.contains("required service not registered"),
            "unexpected tool error: {}",
            tool_message.content
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn mailbox_messages_are_delivered_and_injected_as_system_notices() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let executor_started = Gate::new();
        let executor_started_for_responder = executor_started.clone();
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let started = executor_started_for_responder.clone();
                Box::pin(async move {
                    let mailbox = scope
                        .get_inherited(&keys::AGENT_MAILBOX)
                        .expect("mailbox lookup")
                        .expect("mailbox state");
                    started.open();
                    for _ in 0..100_000 {
                        if !mailbox.is_empty() {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                    Ok(common::ok_results(&calls))
                })
            },
        ));
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if index == 0 {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "waiting",
                            vec![common::tool_call("wait", "wait_for_mail", &[])],
                        ))
                    })
                } else {
                    let seen = request.messages.iter().any(|message| {
                        message.role == Role::System
                            && message.content == "peer says hi"
                            && message.extra.get("mailbox_from")
                                == Some(&serde_json::Value::String("peer".to_string()))
                    });
                    Box::pin(async move {
                        Ok(common::text_response(if seen {
                            "mailbox-ok"
                        } else {
                            "mailbox-missing"
                        }))
                    })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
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
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "mail", "work").await;

        executor_started.wait().await;
        let turn_scope = provider.scope(0);
        let agent = turn_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .unwrap();
        let mailbox = turn_scope
            .get_inherited(&keys::AGENT_MAILBOX)
            .unwrap()
            .unwrap();
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: meta.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: agent.agent_id.clone(),
                    kind: "note".to_string(),
                    body: "peer says hi".to_string(),
                },
            )
            .await;
        common::wait_until(|| mailbox.len() == 1).await;

        let done = Harness::next_completion(&mut completed, &TurnId::new("mail")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("mailbox-ok"));
        assert!(mailbox.is_empty(), "mailbox must be drained into the turn");

        let entries = store.session_messages(&meta.session_id);
        let messages = &entries[0].1;
        let notice = messages
            .iter()
            .find(|message| message.role == Role::System)
            .expect("mailbox notice persisted");
        assert_eq!(notice.content, "peer says hi");
        assert_eq!(
            notice.extra.get("mailbox_from"),
            Some(&serde_json::Value::String("peer".to_string()))
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn hook_order_and_turn_short_circuit_are_observable() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
        })
        .await;
        let log = Arc::new(Mutex::new(Vec::new()));
        harness.root.set_local(&HOOK_LOG, Arc::clone(&log));
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_BEFORE_TURN, 0, log_before_turn)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, log_llm_before)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, log_llm_after)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_AFTER_TURN, 0, log_after_turn)
            .unwrap();

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "hooked", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("hooked")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 1);
        let recorded = log.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec!["before_turn", "llm_before", "llm_after", "after_turn"]
        );

        // A `session.before_turn` short-circuit skips the provider entirely.
        harness
            .root
            .hooks()
            .register(&hooks::SESSION_BEFORE_TURN, -10, short_circuit_turn)
            .unwrap();
        harness.submit(&meta.session_id, "short", "ignored").await;
        let short = Harness::next_completion(&mut completed, &TurnId::new("short")).await;
        assert_eq!(short.status, TurnCompletionStatus::ShortCircuited);
        assert_eq!(short.final_content.as_deref(), Some("cached-turn"));
        assert_eq!(provider.call_count(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn llm_before_request_short_circuit_persists_the_cached_response() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
            root.register_service::<dyn SessionStore>(as_store(Arc::clone(&store)))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, short_circuit_llm)
            .unwrap();
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "cached", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("cached")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("cached-llm"));
        assert_eq!(provider.call_count(), 0);
        let event = responses.recv().await.expect("cached response event");
        assert_eq!(event.payload.message.content, "cached-llm");
        let entries = store.session_messages(&meta.session_id);
        let assistant = entries[0]
            .1
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant history");
        assert_eq!(assistant.content, "cached-llm");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn llm_errors_retry_then_succeed_and_fail_with_events_and_hooks() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                if index == 0 {
                    Box::pin(async move {
                        Err(CoreError::External {
                            extension: "test".to_string(),
                            message: "provider exploded".to_string(),
                        })
                    })
                } else {
                    Box::pin(async move { Ok(common::text_response("recovered")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "retry", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("retry")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("recovered"));
        assert_eq!(provider.call_count(), 2);
        let request = provider.request(0);
        assert_eq!(request.timeout_ms, Some(config.request_timeout_ms));
        assert_eq!(request.max_retries, Some(1));
        harness.stop().await;
    })
    .await;

    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move {
                    Err(CoreError::External {
                        extension: "test".to_string(),
                        message: "provider exploded".to_string(),
                    })
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
        })
        .await;
        let log = Arc::new(Mutex::new(Vec::new()));
        harness.root.set_local(&HOOK_LOG, Arc::clone(&log));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_ON_ERROR, 0, log_llm_error)
            .unwrap();
        let mut errors = harness.observe(&topics::LLM_ERROR);
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "fail", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("fail")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert!(
            done.error
                .as_deref()
                .unwrap_or_default()
                .contains("provider exploded"),
            "unexpected error: {:?}",
            done.error
        );
        assert_eq!(provider.call_count(), 1);
        let request = provider.request(0);
        assert_eq!(request.timeout_ms, Some(config.request_timeout_ms));
        assert_eq!(
            request.max_retries,
            Some(0),
            "an explicit zero must survive as Some(0), not None"
        );
        let event = errors.recv().await.expect("llm error event");
        assert!(event.payload.message.contains("provider exploded"));
        assert_eq!(event.payload.provider, "fake");
        assert_eq!(log.lock().unwrap().clone(), vec!["on_error"]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn streamed_deltas_and_turn_events_are_ordered_and_scoped() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "stream-model".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                Box::pin(async move { Ok(common::text_response("hello")) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
        })
        .await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut started = harness.observe(&topics::SESSION_TURN_STARTED);
        let mut request_sent = harness.observe(&topics::LLM_REQUEST_SENT);
        let mut chunks = harness.observe(&topics::LLM_RESPONSE_CHUNK);
        let mut responses = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed_events = harness.observe(&topics::SESSION_TURN_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        let meta = harness.create_session().await;
        let created_event = created.recv().await.expect("session created");
        harness.submit(&meta.session_id, "streamed", "hi").await;
        Harness::next_completion(&mut completed, &TurnId::new("streamed")).await;

        let started_event = started.recv().await.expect("started event");
        let request_event = request_sent.recv().await.expect("request sent event");
        let chunk_event = chunks.recv().await.expect("chunk event");
        let response_event = responses.recv().await.expect("response event");
        let completed_event = completed_events.recv().await.expect("completed event");

        assert!(started_event.id < request_event.id);
        assert!(request_event.id < response_event.id);
        assert!(chunk_event.id < response_event.id);
        assert!(response_event.id < completed_event.id);
        assert_eq!(started_event.payload.config_version, 1);
        assert_eq!(request_event.payload.provider, "fake");
        assert_eq!(request_event.payload.model, "stream-model");
        assert_eq!(request_event.payload.message_count, 1);
        assert_eq!(chunk_event.payload.delta, "hello");
        assert_eq!(response_event.payload.message.content, "hello");
        assert_eq!(completed_event.payload.status, TurnCompletionStatus::Completed);

        for lineage in [
            &*started_event.scope_lineage,
            &*request_event.scope_lineage,
            &*chunk_event.scope_lineage,
            &*response_event.scope_lineage,
            &*completed_event.scope_lineage,
        ] {
            assert!(
                lineage
                    .iter()
                    .any(|id| *id == created_event.payload.scope_id),
                "turn event escaped the session scope"
            );
        }
        harness.stop().await;
    })
    .await;
}
