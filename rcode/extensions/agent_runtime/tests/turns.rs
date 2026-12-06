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
    hooks, keys, topics, AgentId, AgentMailboxMessage, DialogMessage, LlmErrorHookPayload,
    LlmEventStream, LlmProvider, LlmRequest, LlmRequestHookPayload, LlmResponse,
    LlmResponseHookPayload, LlmStreamEvent, Role, SessionStore, ThinkingDisplay,
    ToolCallRequest, ToolCallResult, TurnCompleteHookPayload, TurnCompletionStatus, TurnId,
    TurnInputHookPayload, WorkspacePolicy, THINKING_DISPLAY_KEY,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const HOOK_LOG: StateKey<Arc<Mutex<Vec<String>>>> =
    StateKey::new("test.agent_runtime.hook_log");
const HOOK_REQUESTS: StateKey<Arc<Mutex<Vec<LlmRequest>>>> =
    StateKey::new("test.agent_runtime.hook_requests");

fn push_hook_log(scope: &Scope, entry: &str) -> CoreResult<()> {
    if let Some(log) = scope.get_inherited(&HOOK_LOG)? {
        log.lock().unwrap().push(entry.to_string());
    }
    Ok(())
}

fn record_llm_request<'a>(
    scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(requests) = scope.get_inherited(&HOOK_REQUESTS)? {
            requests.lock().unwrap().push(payload.request.clone());
        }
        Ok(HookOutcome::Continue)
    })
}

fn display_of(message: &DialogMessage) -> Option<ThinkingDisplay> {
    message
        .extra
        .get(THINKING_DISPLAY_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

fn expected_display(turn: &str, text: &str) -> ThinkingDisplay {
    ThinkingDisplay {
        turn_id: TurnId::new(turn),
        text: text.to_string(),
    }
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

fn response_with_thinking(content: &str, thinking: &str) -> LlmResponse {
    let mut response = common::text_response(content);
    response.extra.insert(
        "thinking".to_string(),
        serde_json::Value::String(thinking.to_string()),
    );
    response
}

type StreamScript =
    Arc<dyn Fn(usize) -> Vec<CoreResult<LlmStreamEvent>> + Send + Sync>;

/// Provider that yields a per-call scripted stream so tests can place thinking deltas and
/// failures exactly where the retry/fallback gates inspect them.
struct ScriptedStreamProvider {
    id: String,
    script: StreamScript,
    requests: Mutex<Vec<LlmRequest>>,
    scopes: Mutex<Vec<Scope>>,
}

impl ScriptedStreamProvider {
    fn new(id: &str, script: StreamScript) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            script,
            requests: Mutex::new(Vec::new()),
            scopes: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request(&self, index: usize) -> LlmRequest {
        self.requests.lock().unwrap()[index].clone()
    }

    fn scope(&self, index: usize) -> Scope {
        self.scopes.lock().unwrap()[index].clone()
    }
}

#[async_trait::async_trait]
impl LlmProvider for ScriptedStreamProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "thinking-tests".to_string(),
            message: "scripted provider only streams".to_string(),
        })
    }

    async fn stream(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmEventStream> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        self.scopes.lock().unwrap().push(scope.clone());
        let events = (self.script)(index);
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

fn short_circuit_llm_with_thinking<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.short_circuit_response = Some(response_with_thinking("cached-llm", "cached-thought"));
        Ok(HookOutcome::ShortCircuit)
    })
}

fn add_completed_thinking<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.response.extra.insert(
            "thinking".to_string(),
            serde_json::Value::String("hook-added-thought".to_string()),
        );
        Ok(HookOutcome::Continue)
    })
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
                        let mut response = common::tool_response(
                            "working",
                            vec![
                                common::tool_call("c1", "read_file", &[]),
                                common::tool_call("c2", "write_file", &[]),
                            ],
                        );
                        response.extra.insert(
                            "thinking".to_string(),
                            serde_json::Value::String("planning-thought".to_string()),
                        );
                        response.message.extra.insert(
                            "provider_trace".to_string(),
                            serde_json::Value::String("keep".to_string()),
                        );
                        Ok(response)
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
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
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
        let first_display = expected_display("loop", "planning-thought");
        assert_eq!(
            display_of(&messages[1]),
            Some(first_display.clone()),
            "completed thinking must persist across tool iterations"
        );
        assert_eq!(
            messages[1].extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string()))
        );
        assert_eq!(display_of(&messages[4]), None);
        assert!(
            messages
                .iter()
                .all(|message| message.extra.get("thinking").is_none())
        );
        assert_eq!(messages[2].tool_call_id.as_deref(), Some("c1"));
        assert_eq!(messages[2].content, "out:read_file");
        assert_eq!(messages[3].tool_call_id.as_deref(), Some("c2"));
        assert_eq!(messages[3].content, "out:write_file");

        let first_response = response_events
            .recv()
            .await
            .expect("first completed response event");
        assert_eq!(
            display_of(&first_response.payload.message),
            Some(first_display)
        );
        let second_response = response_events
            .recv()
            .await
            .expect("second completed response event");
        assert_eq!(display_of(&second_response.payload.message), None);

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
        let carried_assistant = second_request
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant tool call in the next request");
        assert_eq!(carried_assistant.tool_calls.len(), 2);
        assert_eq!(display_of(carried_assistant), None);
        assert_eq!(
            carried_assistant.extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string()))
        );
        assert!(second_request
            .messages
            .iter()
            .all(|message| message.extra.get(THINKING_DISPLAY_KEY).is_none()));

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        assert!(recorded.iter().all(|request| request
            .messages
            .iter()
            .all(|message| message.extra.get(THINKING_DISPLAY_KEY).is_none())));
        let hooked_assistant = recorded[1]
            .messages
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("hook-visible assistant tool call");
        assert_eq!(hooked_assistant.tool_calls.len(), 2);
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

#[tokio::test]
async fn thinking_only_stream_progress_blocks_retry_and_candidate_fallback() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "thinking-primary".to_string(),
            default_model: "primary-model".to_string(),
            fallback_models: vec!["fallback/fallback-model".to_string()],
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let primary = ScriptedStreamProvider::new(
            "thinking-primary",
            Arc::new(|_index: usize| {
                vec![
                    Ok(LlmStreamEvent::ThinkingDelta("pondering".to_string())),
                    Err(CoreError::External {
                        extension: "thinking-tests".to_string(),
                        message: "failed after thinking".to_string(),
                    }),
                ]
            }),
        );
        let fallback = FakeProvider::new("fallback", text_responder("fallback:"));
        let primary_for_setup: Arc<dyn LlmProvider> = primary.clone();
        let fallback_for_setup = Arc::clone(&fallback);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers
                .register(primary_for_setup)
                .expect("register thinking primary");
            providers
                .register(as_provider(fallback_for_setup))
                .expect("register fallback provider");
        })
        .await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let meta = harness.create_session().await;
        let created_event = created.recv().await.expect("session created");
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "thinking-gate", "think")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("thinking-gate")).await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert!(
            done.error
                .as_deref()
                .unwrap_or_default()
                .contains("failed after thinking"),
            "unexpected error: {:?}",
            done.error
        );
        assert_eq!(
            primary.call_count(),
            1,
            "streamed thinking must close the retry gate"
        );
        assert_eq!(
            fallback.call_count(),
            0,
            "streamed thinking must close the candidate fallback gate"
        );

        let event = thinking_events.recv().await.expect("thinking chunk event");
        assert_eq!(event.payload.delta, "pondering");
        assert_eq!(event.payload.session_id, meta.session_id);
        assert_eq!(event.payload.turn_id, TurnId::new("thinking-gate"));
        let turn_scope = primary.scope(0);
        let agent = turn_scope
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .expect("agent context");
        assert_eq!(event.payload.agent_id, agent.agent_id);
        assert!(
            event
                .scope_lineage
                .iter()
                .any(|id| *id == created_event.payload.scope_id),
            "thinking event escaped the session scope"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn completed_thinking_is_deduplicated_and_isolated_from_answers_and_next_requests() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = ScriptedStreamProvider::new(
            "fake",
            Arc::new(|index: usize| match index {
                0 => {
                    let mut response = response_with_thinking("answer", "answer-thought");
                    response.message.extra.insert(
                        "provider_trace".to_string(),
                        serde_json::Value::String("keep".to_string()),
                    );
                    vec![
                        Ok(LlmStreamEvent::ThinkingDelta("answer-thought".to_string())),
                        Ok(LlmStreamEvent::TextDelta("answer".to_string())),
                        Ok(LlmStreamEvent::Completed(response)),
                    ]
                }
                _ => vec![
                    Ok(LlmStreamEvent::ThinkingDelta("second-thought".to_string())),
                    Ok(LlmStreamEvent::TextDelta("follow".to_string())),
                    Ok(LlmStreamEvent::Completed(common::text_response("follow"))),
                ],
            }),
        );
        let store = MemoryStore::new();
        let provider_for_setup: Arc<dyn LlmProvider> = provider.clone();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers
                .register(provider_for_setup)
                .expect("register scripted provider");
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .expect("session store service");
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let mut response_chunks = harness.observe(&topics::LLM_RESPONSE_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;

        harness.submit(&meta.session_id, "first", "hello").await;
        let first = Harness::next_completion(&mut completed, &TurnId::new("first")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        assert_eq!(first.final_content.as_deref(), Some("answer"));
        let first_thinking = thinking_events.recv().await.expect("first thinking chunk");
        assert_eq!(first_thinking.payload.delta, "answer-thought");
        assert_eq!(first_thinking.payload.turn_id, TurnId::new("first"));
        let first_response = response_events
            .recv()
            .await
            .expect("first completed response event");
        let first_display = expected_display("first", "answer-thought");
        assert_eq!(
            display_of(&first_response.payload.message),
            Some(first_display.clone()),
            "the completed event must carry the appended display metadata"
        );

        harness.submit(&meta.session_id, "second", "again").await;
        let second = Harness::next_completion(&mut completed, &TurnId::new("second")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        assert_eq!(second.final_content.as_deref(), Some("follow"));
        let second_thinking = thinking_events.recv().await.expect("second thinking chunk");
        assert_eq!(
            second_thinking.payload.delta, "second-thought",
            "completed extra thinking must not be republished after streamed thinking"
        );
        assert_eq!(second_thinking.payload.turn_id, TurnId::new("second"));
        let second_response = response_events
            .recv()
            .await
            .expect("second completed response event");
        assert_eq!(
            display_of(&second_response.payload.message),
            None,
            "streamed-only thinking must not persist display metadata"
        );

        let first_chunk = response_chunks.recv().await.expect("first answer chunk");
        let second_chunk = response_chunks.recv().await.expect("second answer chunk");
        assert_eq!(first_chunk.payload.delta, "answer");
        assert_eq!(second_chunk.payload.delta, "follow");

        let entries = store.session_messages(&meta.session_id);
        let messages = &entries[0].1;
        let contents: Vec<&str> = messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(contents, vec!["hello", "answer", "again", "follow"]);
        assert_eq!(
            display_of(&messages[1]),
            Some(first_display),
            "completed extra thinking must persist with the generating turn"
        );
        assert_eq!(
            messages[1].extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string()))
        );
        assert_eq!(
            display_of(&messages[3]),
            None,
            "a response without completed extra thinking must not gain a display key"
        );
        assert!(
            messages
                .iter()
                .all(|message| message.extra.get("thinking").is_none()),
            "raw thinking must never be persisted into dialog history"
        );

        let second_request = provider.request(1);
        let request_contents: Vec<&str> = second_request
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(request_contents, vec!["hello", "answer", "again"]);
        let carried_assistant = second_request
            .messages
            .iter()
            .find(|message| message.content == "answer")
            .expect("persisted assistant answer in the next request");
        assert_eq!(
            carried_assistant.extra.get("provider_trace"),
            Some(&serde_json::Value::String("keep".to_string())),
            "unrelated metadata must survive request preparation"
        );
        assert!(
            second_request.messages.iter().all(|message| {
                !message.content.contains("thought")
                    && message.extra.get("thinking").is_none()
                    && message.extra.get(THINKING_DISPLAY_KEY).is_none()
            }),
            "thinking must never enter a subsequent LLM request"
        );

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        for request in &recorded {
            assert!(
                request
                    .messages
                    .iter()
                    .all(|message| message.extra.get(THINKING_DISPLAY_KEY).is_none()),
                "the before-request hook must never observe display metadata"
            );
        }
        let hook_contents: Vec<&str> = recorded[1]
            .messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(hook_contents, vec!["hello", "answer", "again"]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn completed_thinking_is_forwarded_for_non_stream_and_short_circuited_responses() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > { common::respond_ok(common::text_response("done")) },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, add_completed_thinking)
            .unwrap();
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        harness
            .submit(&meta.session_id, "non-stream", "hi")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("non-stream")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("done"));
        assert_eq!(provider.call_count(), 1);
        let event = thinking_events
            .recv()
            .await
            .expect("completed thinking event");
        assert_eq!(event.payload.delta, "hook-added-thought");
        assert_eq!(event.payload.turn_id, TurnId::new("non-stream"));
        let display = expected_display("non-stream", "hook-added-thought");
        let response_event = response_events
            .recv()
            .await
            .expect("non-stream response event");
        assert_eq!(
            display_of(&response_event.payload.message),
            Some(display.clone())
        );
        let entries = store.session_messages(&meta.session_id);
        let assistant = entries[0]
            .1
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant history");
        assert_eq!(display_of(assistant), Some(display));
        assert!(assistant.extra.get("thinking").is_none());
        harness.stop().await;
    })
    .await;

    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                short_circuit_llm_with_thinking,
            )
            .unwrap();
        let mut thinking_events = harness.observe(&topics::LLM_THINKING_CHUNK);
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        harness
            .submit(&meta.session_id, "short-circuit", "hi")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("short-circuit")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("cached-llm"));
        assert_eq!(provider.call_count(), 0);
        let event = thinking_events
            .recv()
            .await
            .expect("short-circuit thinking event");
        assert_eq!(event.payload.delta, "cached-thought");
        assert_eq!(event.payload.turn_id, TurnId::new("short-circuit"));
        let display = expected_display("short-circuit", "cached-thought");
        let response_event = response_events
            .recv()
            .await
            .expect("short-circuit response event");
        assert_eq!(
            display_of(&response_event.payload.message),
            Some(display.clone())
        );
        let entries = store.session_messages(&meta.session_id);
        let assistant = entries[0]
            .1
            .iter()
            .find(|message| message.role == Role::Assistant)
            .expect("assistant history");
        assert_eq!(display_of(assistant), Some(display));
        assert!(assistant.extra.get("thinking").is_none());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn only_valid_completed_thinking_persists_display_metadata() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let mut response = common::text_response(match index {
                    0 => "empty",
                    1 => "malformed",
                    _ => "valid",
                });
                response.message.extra.insert(
                    THINKING_DISPLAY_KEY.to_string(),
                    serde_json::json!({ "turn_id": "stale", "text": "stale-thought" }),
                );
                match index {
                    0 => {
                        response.extra.insert(
                            "thinking".to_string(),
                            serde_json::Value::String(String::new()),
                        );
                    }
                    1 => {
                        response.extra.insert("thinking".to_string(), serde_json::json!(7));
                    }
                    _ => {
                        response.extra.insert(
                            "thinking".to_string(),
                            serde_json::Value::String("kept-thought".to_string()),
                        );
                    }
                }
                Box::pin(async move { Ok(response) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let mut response_events = harness.observe(&topics::LLM_RESPONSE_COMPLETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        for (turn, input) in [("empty", "first"), ("malformed", "second"), ("valid", "third")] {
            harness.submit(&meta.session_id, turn, input).await;
            let done = Harness::next_completion(&mut completed, &TurnId::new(turn)).await;
            assert_eq!(done.status, TurnCompletionStatus::Completed);
        }

        let empty_event = response_events
            .recv()
            .await
            .expect("empty-thinking response event");
        assert_eq!(
            display_of(&empty_event.payload.message),
            None,
            "empty completed thinking must not persist display metadata"
        );
        let malformed_event = response_events
            .recv()
            .await
            .expect("malformed-thinking response event");
        assert_eq!(
            display_of(&malformed_event.payload.message),
            None,
            "non-string completed thinking must not persist display metadata"
        );
        let valid_event = response_events
            .recv()
            .await
            .expect("valid-thinking response event");
        let valid_display = expected_display("valid", "kept-thought");
        assert_eq!(
            display_of(&valid_event.payload.message),
            Some(valid_display.clone()),
            "valid completed thinking must replace any stale reserved key"
        );

        let entries = store.session_messages(&meta.session_id);
        let messages = &entries[0].1;
        let contents: Vec<&str> = messages
            .iter()
            .map(|message| message.content.as_str())
            .collect();
        assert_eq!(
            contents,
            vec!["first", "empty", "second", "malformed", "third", "valid"]
        );
        assert_eq!(display_of(&messages[1]), None);
        assert_eq!(display_of(&messages[3]), None);
        assert_eq!(display_of(&messages[5]), Some(valid_display));
        assert!(messages.iter().all(|message| message.extra.get("thinking").is_none()));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn stored_display_metadata_is_filtered_from_request_copies_without_mutating_history() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder("reply:"));
        let store = MemoryStore::new();
        let store_for_setup = Arc::clone(&store);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.register(as_provider(Arc::clone(&provider))).unwrap();
            root.register_service::<dyn SessionStore>(as_store(store_for_setup))
                .unwrap();
        })
        .await;
        let hook_requests = Arc::new(Mutex::new(Vec::<LlmRequest>::new()));
        harness
            .root
            .set_local(&HOOK_REQUESTS, Arc::clone(&hook_requests));
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, record_llm_request)
            .unwrap();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let meta = harness.create_session().await;
        let agent_id = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let display = serde_json::json!({ "broken": true });
        let mut seeded = DialogMessage::assistant("seeded", Vec::new(), 1);
        seeded
            .extra
            .insert(THINKING_DISPLAY_KEY.to_string(), display.clone());
        seeded.extra.insert(
            "keep_meta".to_string(),
            serde_json::Value::String("kept".to_string()),
        );
        let lease = store
            .lease_session(&meta.session_id)
            .await
            .expect("seed lease");
        lease
            .append_message(&agent_id, seeded)
            .await
            .expect("seed message");
        lease.release().await.expect("release seed lease");

        harness.submit(&meta.session_id, "clean", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("clean")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("reply:hi"));

        let request = provider.request(0);
        let seen = request
            .messages
            .iter()
            .find(|message| message.content == "seeded")
            .expect("seeded message visible to the provider");
        assert!(seen.extra.get(THINKING_DISPLAY_KEY).is_none());
        assert_eq!(
            seen.extra.get("keep_meta"),
            Some(&serde_json::Value::String("kept".to_string()))
        );

        let recorded = hook_requests.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        let hooked = recorded[0]
            .messages
            .iter()
            .find(|message| message.content == "seeded")
            .expect("seeded message visible to the hook");
        assert!(hooked.extra.get(THINKING_DISPLAY_KEY).is_none());
        assert_eq!(
            hooked.extra.get("keep_meta"),
            Some(&serde_json::Value::String("kept".to_string()))
        );

        let stored = store.messages(&meta.session_id, &agent_id);
        let stored_seeded = stored
            .iter()
            .find(|message| message.content == "seeded")
            .expect("persisted seed message");
        assert_eq!(
            stored_seeded.extra.get(THINKING_DISPLAY_KEY),
            Some(&display),
            "stored history must keep its display metadata untouched"
        );
        assert_eq!(
            stored_seeded.extra.get("keep_meta"),
            Some(&serde_json::Value::String("kept".to_string()))
        );
        harness.stop().await;
    })
    .await;
}
