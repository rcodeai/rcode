//! `AGT-ACC-43`: per-agent/per-target `ToolCacheEpoch` pinning, successful-candidate binding,
//! mid-epoch overlay hide/add notices, effective admission, and schema-notice budgeting.

mod common;

use async_trait::async_trait;
use common::{
    as_executor, as_provider, ok_results, text_response, tool_call, tool_response, within,
    FakeExecutor, FakeProvider, Harness, NamedTool, Respond,
};
use rcode_agent_runtime::{AgentRoleConfig, AgentRuntimeConfig};
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{
    hooks, keys, topics, ContextExecution, ContextManager, ContextMode, ContextProjection,
    ContextStatus, DialogMessage, ImageAttachment, ImageInput, LlmEventStream, LlmProvider,
    LlmRequest, LlmResponse, ModelFieldPatch, ModelSpec, NativeCompaction,
    NativeContinuationCapability, NativeContinuationDialect, ParamType, ParameterSpec,
    ProviderContinuation, Role, SessionId, SessionMeta, SessionModelPatch, SubagentResult,
    SubagentSpawner, Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolOverlay,
    ToolRegistration, ToolReservation, TurnCompletionStatus, TurnId, WorkspacePolicy,
    DYNAMIC_TOOL_BRIDGE_NAME, NATIVE_COMPACTION_KEY, PROVIDER_CONTINUATION_KEY,
    VOLATILE_TAIL_KEY,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

fn config() -> AgentRuntimeConfig {
    AgentRuntimeConfig {
        default_provider: "fake".to_string(),
        default_model: "model-a".to_string(),
        ..AgentRuntimeConfig::default()
    }
}

fn is_volatile(message: &DialogMessage) -> bool {
    message.extra.get(VOLATILE_TAIL_KEY).and_then(Value::as_bool) == Some(true)
}

fn tail_messages(request: &LlmRequest) -> Vec<&DialogMessage> {
    request.messages.iter().filter(|m| is_volatile(m)).collect()
}

fn canonical_messages(request: &LlmRequest) -> Vec<&DialogMessage> {
    request.messages.iter().filter(|m| !is_volatile(m)).collect()
}

fn last_canonical_user(request: &LlmRequest) -> String {
    canonical_messages(request)
        .into_iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

fn has_canonical_tool_result(request: &LlmRequest) -> bool {
    canonical_messages(request)
        .into_iter()
        .any(|message| message.role == Role::Tool)
}

fn tool_names(request: &LlmRequest) -> Vec<String> {
    request
        .tools
        .iter()
        .map(|definition| definition.name.clone())
        .collect()
}

fn inherited_epoch(scope: &Scope) -> Option<rcode_protocol::ToolCacheEpoch> {
    scope
        .get_inherited(&keys::TOOL_CACHE_EPOCH)
        .expect("tool cache epoch lookup")
}

fn tail_contains(request: &LlmRequest, needle: &str) -> bool {
    tail_messages(request)
        .iter()
        .any(|message| message.content.contains(needle))
}

fn schema_card_json(message: &DialogMessage) -> Option<Value> {
    let (_, schema) = message.content.split_once("with schema:\n")?;
    serde_json::from_str::<Value>(schema).ok()
}

async fn create_session_for(harness: &Harness, role: Option<&str>) -> SessionMeta {
    harness
        .controller
        .create_session(
            common::operation_context(),
            Some("epoch-test".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            role.map(str::to_string),
        )
        .await
        .expect("create session")
        .outcome.meta
}

async fn run_turn(harness: &Harness, session: &SessionId, turn: &str, input: &str) {
    let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
    harness.submit(session, turn, input).await;
    let _ = Harness::next_completion(&mut completed, &TurnId::new(turn)).await;
}

#[tokio::test]
async fn wire_tools_are_ascending_sorted_frozen_and_refreshed_at_cold_boundaries() {
    within(async {
        let executor_slot: Arc<Mutex<Option<Arc<FakeExecutor>>>> = Arc::new(Mutex::new(None));
        let provider_slot: Arc<Mutex<Option<Arc<FakeProvider>>>> = Arc::new(Mutex::new(None));
        let executor_slot_setup = Arc::clone(&executor_slot);
        let provider_slot_setup = Arc::clone(&provider_slot);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("zeta")).expect("register zeta");
            tools.register(NamedTool::new("read")).expect("register read");
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            let responder: Respond = Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
                let input = last_canonical_user(&request);
                Box::pin(async move {
                    if input == "one" && !has_canonical_tool_result(&request) {
                        Ok(tool_response("work", vec![tool_call("call-1", "alpha", &[])]))
                    } else {
                        Ok(text_response(&format!("{input} done")))
                    }
                })
            });
            let provider = FakeProvider::new("fake", responder);
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            *provider_slot_setup.lock().unwrap() = Some(provider);
            let root_for_executor = root.clone();
            let tools_for_executor = Arc::clone(tools);
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    if calls.iter().any(|call| call.name.as_str() == "alpha") {
                        let _ = tools_for_executor.register(NamedTool::new("beta"));
                    }
                    let _ = &root_for_executor;
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .expect("register tool executor");
            *executor_slot_setup.lock().unwrap() = Some(executor);
        })
        .await;
        let provider = provider_slot.lock().unwrap().clone().expect("provider");
        let executor = executor_slot.lock().unwrap().clone().expect("executor");

        let session = create_session_for(&harness, None).await;
        run_turn(&harness, &session.session_id, "one", "one").await;
        assert_eq!(provider.call_count(), 2, "one tool iteration then final answer");
        let first = provider.request(0);
        let second = provider.request(1);
        assert_eq!(tool_names(&first), vec!["alpha", "read", "zeta"]);
        assert_eq!(
            second.tools, first.tools,
            "mid-epoch base-registry addition must not change wire tools"
        );
        assert!(
            !tail_contains(&second, "beta"),
            "mid-epoch base-registry addition is never advertised"
        );

        let batches = executor.batches();
        assert_eq!(batches.len(), 1);
        let execution_scope = executor.scopes()[0].clone();
        let epoch = inherited_epoch(&execution_scope).expect("successful candidate binds epoch");
        let epoch_names: Vec<String> = epoch
            .definitions()
            .iter()
            .map(|definition| definition.name.clone())
            .collect();
        assert_eq!(epoch_names, vec!["alpha", "read", "zeta"]);
        assert!(epoch.contains_name("alpha"));
        assert!(!epoch.contains_name("beta"));

        // Same session, same target: the retained epoch still pins the original wire tools.
        run_turn(&harness, &session.session_id, "two", "two").await;
        let third = provider.request(2);
        assert_eq!(third.tools, first.tools);

        // A new session is a cold-cache boundary and captures the current base registry.
        let other = create_session_for(&harness, None).await;
        run_turn(&harness, &other.session_id, "new", "new").await;
        let new_session_request = provider.request(3);
        assert_eq!(
            tool_names(&new_session_request),
            vec!["alpha", "beta", "read", "zeta"]
        );

        // Switching the final resolved model is also a cold-cache boundary.
        harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(
                        ModelSpec::parse("fake/model-b:default").expect("model-b"),
                    ),
                    fallbacks: ModelFieldPatch::Set(Vec::new()),
                },
            )
            .await
            .expect("patch session model")
            .outcome;
        run_turn(&harness, &session.session_id, "switched", "switched").await;
        let switched_request = provider.request(4);
        assert_eq!(
            tool_names(&switched_request),
            vec!["alpha", "beta", "read", "zeta"]
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn failed_missing_and_short_circuited_candidates_bind_no_epoch() {
    within(async {
        // Failed provider candidate leaves no epoch on the turn scope.
        {
            let provider = FakeProvider::new(
                "fake",
                Arc::new(|_scope: Scope, _request: LlmRequest, _index: usize| {
                    Box::pin(async {
                        Err(CoreError::External {
                            extension: "epoch-tests".to_string(),
                            message: "provider exploded".to_string(),
                        })
                    })
                }),
            );
            let provider_setup = Arc::clone(&provider);
            let harness = Harness::start(&config(), move |_root, providers, _tools| {
                providers.declare_provider(as_provider(provider_setup));
            })
            .await;
            let scope_slot = Arc::new(Mutex::new(None));
            let slot = Arc::clone(&scope_slot);
            harness
                .root
                .hooks()
                .register(
                    &hooks::LLM_BEFORE_REQUEST,
                    0,
                    move |scope, _payload| {
                        *slot.lock().unwrap() = Some(scope.clone());
                        Box::pin(async { Ok(HookOutcome::Continue) })
                    },
                )
                .expect("register capture hook");
            let session = create_session_for(&harness, None).await;
            let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
            harness
                .submit(&session.session_id, "failed", "hello")
                .await;
            let done = Harness::next_completion(&mut completed, &TurnId::new("failed")).await;
            assert_eq!(done.status, TurnCompletionStatus::Failed);
            assert!(done
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("provider exploded"));
            let captured = scope_slot.lock().unwrap().clone().expect("hook scope");
            assert!(inherited_epoch(&captured).is_none());
            assert!(inherited_epoch(&provider.scope(0)).is_none());
            harness.stop().await;
        }

        // Rejected provider target (missing declaration) never reaches dispatch or binding.
        {
            let missing_config = AgentRuntimeConfig {
                default_provider: "missing".to_string(),
                default_model: "model-a".to_string(),
                ..AgentRuntimeConfig::default()
            };
            let harness =
                Harness::start(&missing_config, |_root, _providers, _tools| {}).await;
            let scope_slot = Arc::new(Mutex::new(None));
            let slot = Arc::clone(&scope_slot);
            harness
                .root
                .hooks()
                .register(
                    &hooks::LLM_BEFORE_REQUEST,
                    0,
                    move |scope, _payload| {
                        *slot.lock().unwrap() = Some(scope.clone());
                        Box::pin(async { Ok(HookOutcome::Continue) })
                    },
                )
                .expect("register capture hook");
            let session = create_session_for(&harness, None).await;
            let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
            harness
                .submit(&session.session_id, "missing", "hello")
                .await;
            let done = Harness::next_completion(&mut completed, &TurnId::new("missing")).await;
            assert_eq!(done.status, TurnCompletionStatus::Failed);
            let captured = scope_slot.lock().unwrap().clone().expect("hook scope");
            assert!(inherited_epoch(&captured).is_none());
            harness.stop().await;
        }

        // Short-circuited synthetic candidate binds nothing.
        {
            let provider = FakeProvider::new(
                "fake",
                Arc::new(|_scope: Scope, _request: LlmRequest, _index: usize| {
                    Box::pin(async {
                        Err(CoreError::External {
                            extension: "epoch-tests".to_string(),
                            message: "provider must not be called for a short circuit".to_string(),
                        })
                    })
                }),
            );
            let provider_setup = Arc::clone(&provider);
            let harness = Harness::start(&config(), move |_root, providers, _tools| {
                providers.declare_provider(as_provider(provider_setup));
            })
            .await;
            let scope_slot = Arc::new(Mutex::new(None));
            let slot = Arc::clone(&scope_slot);
            harness
                .root
                .hooks()
                .register(
                    &hooks::LLM_BEFORE_REQUEST,
                    0,
                    move |scope, payload| {
                        *slot.lock().unwrap() = Some(scope.clone());
                        payload.short_circuit_response = Some(text_response("cached"));
                        Box::pin(async { Ok(HookOutcome::ShortCircuit) })
                    },
                )
                .expect("register short-circuit hook");
            let session = create_session_for(&harness, None).await;
            let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
            harness
                .submit(&session.session_id, "short", "hello")
                .await;
            let done = Harness::next_completion(&mut completed, &TurnId::new("short")).await;
            assert_eq!(done.status, TurnCompletionStatus::Completed);
            assert_eq!(provider.call_count(), 0);
            let captured = scope_slot.lock().unwrap().clone().expect("hook scope");
            assert!(inherited_epoch(&captured).is_none());
            harness.stop().await;
        }
    })
    .await;
}

#[tokio::test]
async fn synthetic_short_circuit_keeps_the_prior_successful_binding_unchanged() {
    within(async {
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
                Box::pin(async move {
                    if has_canonical_tool_result(&request) {
                        Ok(text_response("done"))
                    } else {
                        Ok(tool_response(
                            "work",
                            vec![tool_call("call-1", "alpha", &[])],
                        ))
                    }
                })
            }),
        );
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            providers.declare_provider(as_provider(provider_setup));
            let executor = FakeExecutor::new(Arc::new(
                |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                .expect("register executor");
        })
        .await;
        let scope_slot = Arc::new(Mutex::new(None));
        let scope_slot_hook = Arc::clone(&scope_slot);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, payload| {
                    *scope_slot_hook.lock().unwrap() = Some(scope.clone());
                    let outcome = if has_canonical_tool_result(&payload.request) {
                        payload.short_circuit_response = Some(text_response("synthetic done"));
                        HookOutcome::ShortCircuit
                    } else {
                        HookOutcome::Continue
                    };
                    Box::pin(async move { Ok(outcome) })
                },
            )
            .expect("register hook");
        let session = create_session_for(&harness, None).await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "synthetic", "hello")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("synthetic")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.call_count(), 1);
        let captured = scope_slot.lock().unwrap().clone().expect("hook scope");
        let epoch = inherited_epoch(&captured).expect("prior successful epoch remains bound");
        let first = provider.request(0);
        assert_eq!(tool_names(&first), vec!["alpha"]);
        assert!(epoch.contains_name("alpha"));
        assert_eq!(epoch.definitions().len(), 1);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn mid_epoch_hide_and_unregister_emit_removal_notices_with_unchanged_wire_tools() {
    within(async {
        let token_slot: Arc<Mutex<Option<ToolRegistration>>> = Arc::new(Mutex::new(None));
        let token_slot_setup = Arc::clone(&token_slot);
        let executor_slot: Arc<Mutex<Option<Arc<FakeExecutor>>>> = Arc::new(Mutex::new(None));
        let executor_slot_setup = Arc::clone(&executor_slot);
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
                Box::pin(async move {
                    if has_canonical_tool_result(&request) {
                        Ok(text_response("done"))
                    } else {
                        Ok(tool_response(
                            "work",
                            vec![tool_call("call-1", "alpha", &[])],
                        ))
                    }
                })
            }),
        );
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&config(), move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            let registration = tools
                .register_dynamic(NamedTool::new("beta"))
                .expect("register beta");
            *token_slot_setup.lock().unwrap() = Some(registration);
            providers.declare_provider(as_provider(provider_setup));
            let root_for_executor = root.clone();
            let tools_for_executor = Arc::clone(tools);
            let token_for_executor = Arc::clone(&token_slot_setup);
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    let mut overlay = ToolOverlay::new();
                    overlay.hide("alpha");
                    root_for_executor.set_local(&keys::TOOL_OVERLAY, overlay);
                    if let Some(registration) = token_for_executor.lock().unwrap().as_ref() {
                        let _ = tools_for_executor.unregister(registration);
                    }
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
                Arc::clone(&executor),
            ))
            .expect("register executor");
            *executor_slot_setup.lock().unwrap() = Some(executor);
        })
        .await;
        let session = create_session_for(&harness, None).await;
        run_turn(&harness, &session.session_id, "removals", "hello").await;
        assert_eq!(provider.call_count(), 2);
        let first = provider.request(0);
        let second = provider.request(1);
        assert_eq!(tool_names(&first), vec!["alpha", "beta"]);
        assert_eq!(
            second.tools, first.tools,
            "mid-epoch removals never mutate the pinned wire tools"
        );
        assert!(
            tail_contains(&second, "Tool 'alpha' is no longer available for execution."),
            "expected alpha removal notice in {:?}",
            tail_messages(&second)
        );
        assert!(
            tail_contains(&second, "Tool 'beta' is no longer available for execution."),
            "expected beta removal notice in {:?}",
            tail_messages(&second)
        );
        let merged = ToolOverlay::merge_inherited(&provider.scope(1)).expect("merged overlay");
        assert!(merged.is_hidden("alpha"));
        harness.stop().await;
    })
    .await;
}

async fn run_overlay_admission_case(
    label: &str,
    allowed_tools: Option<Vec<&'static str>>,
    register_bridge: bool,
    reserve_extra: bool,
    hide_extra: bool,
    expect_card: bool,
) {
    let mut roles = BTreeMap::new();
    if let Some(allowed) = &allowed_tools {
        roles.insert(
            "worker".to_string(),
            AgentRoleConfig {
                description: "Overlay admission worker".to_string(),
                allowed_tools: Some(allowed.iter().map(|name| (*name).to_string()).collect()),
                ..AgentRoleConfig::default()
            },
        );
    }
    let runtime_config = AgentRuntimeConfig {
        roles,
        ..config()
    };
    let executor_slot: Arc<Mutex<Option<Arc<FakeExecutor>>>> = Arc::new(Mutex::new(None));
    let executor_slot_setup = Arc::clone(&executor_slot);
    let reservation_slot: Arc<Mutex<Option<ToolReservation>>> = Arc::new(Mutex::new(None));
    let reservation_slot_setup = Arc::clone(&reservation_slot);
    let provider = FakeProvider::new(
        "fake",
        Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
            Box::pin(async move {
                if has_canonical_tool_result(&request) {
                    Ok(text_response("done"))
                } else {
                    Ok(tool_response(
                        "work",
                        vec![tool_call("call-1", "alpha", &[])],
                    ))
                }
            })
        }),
    );
    let provider_setup = Arc::clone(&provider);
    let harness = Harness::start(&runtime_config, move |root, providers, tools| {
        tools.register(NamedTool::new("alpha")).expect("register alpha");
        if register_bridge {
            tools
                .register(NamedTool::new(DYNAMIC_TOOL_BRIDGE_NAME))
                .expect("register dynamic_tool bridge");
        }
        if reserve_extra {
            *reservation_slot_setup.lock().unwrap() =
                Some(tools.reserve("extra").expect("reserve extra"));
        }
        providers.declare_provider(as_provider(provider_setup));
        let root_for_executor = root.clone();
        let executor = FakeExecutor::new(Arc::new(
            move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                let mut overlay = ToolOverlay::new();
                overlay
                    .insert("epoch-tests", NamedTool::new("extra"))
                    .expect("insert overlay addition");
                if hide_extra {
                    overlay.hide("extra");
                }
                root_for_executor.set_local(&keys::TOOL_OVERLAY, overlay);
                Box::pin(async move { Ok(ok_results(&calls)) })
            },
        ));
        root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(
            Arc::clone(&executor),
        ))
        .expect("register executor");
        *executor_slot_setup.lock().unwrap() = Some(executor);
    })
    .await;
    let session = create_session_for(&harness, allowed_tools.as_ref().map(|_| "worker")).await;
    run_turn(&harness, &session.session_id, label, "hello").await;
    assert_eq!(provider.call_count(), 2, "{label}: tool iteration then final answer");
    let first = provider.request(0);
    let second = provider.request(1);
    assert_eq!(
        second.tools, first.tools,
        "{label}: mid-epoch overlay additions keep wire tools byte-identical"
    );
    assert!(
        !tool_names(&second).contains(&"extra".to_string()),
        "{label}: overlay addition is not inserted into wire tools"
    );
    if expect_card {
        let card = tail_messages(&second)
            .into_iter()
            .find(|message| {
                message
                    .content
                    .contains("Tool 'extra' is available through dynamic_tool with schema:")
            })
            .unwrap_or_else(|| {
                panic!("{label}: expected dynamic tool schema card, tail: {:?}", tail_messages(&second))
            });
        let schema = schema_card_json(card)
            .unwrap_or_else(|| panic!("{label}: schema card JSON must parse: {}", card.content));
        assert!(
            schema.get("properties").and_then(Value::as_object).is_some(),
            "{label}: schema card must carry the projected JSON schema"
        );
    } else {
        assert!(
            !tail_messages(&second).iter().any(|message| {
                message.content.contains("available through dynamic_tool")
                    || message.content.contains("Tool 'extra'")
            }),
            "{label}: non-callable overlay addition must not be advertised: {:?}",
            tail_messages(&second)
        );
    }
    harness.stop().await;
}

#[tokio::test]
async fn overlay_addition_schema_notice_honors_effective_admission() {
    within(async {
        let cases = [
            (
                "admit",
                Some(vec!["alpha", "dynamic_tool", "extra"]),
                true,
                false,
                false,
                true,
            ),
            (
                "target-not-allowed",
                Some(vec!["alpha", "dynamic_tool"]),
                true,
                false,
                false,
                false,
            ),
            (
                "bridge-not-allowed",
                Some(vec!["alpha", "extra"]),
                true,
                false,
                false,
                false,
            ),
            (
                "bridge-unregistered",
                Some(vec!["alpha", "dynamic_tool", "extra"]),
                false,
                false,
                false,
                false,
            ),
            (
                "hidden-addition",
                Some(vec!["alpha", "dynamic_tool", "extra"]),
                true,
                false,
                true,
                false,
            ),
            (
                "reserved-shadowed",
                Some(vec!["alpha", "dynamic_tool", "extra"]),
                true,
                true,
                false,
                false,
            ),
            ("unroled-unrestricted", None, true, false, false, true),
        ];
        for (label, allowed, register_bridge, reserve_extra, hide_extra, expect_card) in cases {
            run_overlay_admission_case(
                label,
                allowed,
                register_bridge,
                reserve_extra,
                hide_extra,
                expect_card,
            )
            .await;
        }
    })
    .await;
}

struct SchemaTool {
    name: &'static str,
    parameters: Vec<ParameterSpec>,
}

#[async_trait]
impl Tool for SchemaTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: format!("{} schema tool", self.name),
            parameters: self.parameters.clone(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: serde_json::Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(format!("executed:{}", self.name))
    }
}

fn large_schema_tool(name: &'static str) -> Arc<dyn Tool> {
    let description = "x".repeat(180);
    let parameters = (0..30)
        .map(|index| ParameterSpec {
            name: format!("parameter_{index:02}"),
            description: description.clone(),
            param_type: ParamType::String,
            required: false,
            default: None,
        })
        .collect();
    Arc::new(SchemaTool { name, parameters })
}

#[tokio::test]
async fn schema_notice_cards_are_capped_at_16kib_and_omitted_whole() {
    within(async {
        let card_names = ["big-a", "big-b", "big-c", "big-d", "big-e"];
        let mut allowed: Vec<String> = vec![
            "alpha".to_string(),
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
        ];
        allowed.extend(card_names.iter().map(|name| (*name).to_string()));
        let mut roles = BTreeMap::new();
        roles.insert(
            "worker".to_string(),
            AgentRoleConfig {
                description: "Schema budget worker".to_string(),
                allowed_tools: Some(allowed),
                ..AgentRoleConfig::default()
            },
        );
        let runtime_config = AgentRuntimeConfig {
            roles,
            ..config()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
                Box::pin(async move {
                    if has_canonical_tool_result(&request) {
                        Ok(text_response("done"))
                    } else {
                        Ok(tool_response(
                            "work",
                            vec![tool_call("call-1", "alpha", &[])],
                        ))
                    }
                })
            }),
        );
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&runtime_config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            tools
                .register(NamedTool::new(DYNAMIC_TOOL_BRIDGE_NAME))
                .expect("register bridge");
            providers.declare_provider(as_provider(provider_setup));
            let root_for_executor = root.clone();
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    let mut overlay = ToolOverlay::new();
                    for name in card_names.iter().copied() {
                        overlay
                            .insert("epoch-tests", large_schema_tool(name))
                            .expect("insert large schema tool");
                    }
                    root_for_executor.set_local(&keys::TOOL_OVERLAY, overlay);
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                .expect("register executor");
        })
        .await;
        let session = create_session_for(&harness, Some("worker")).await;
        run_turn(&harness, &session.session_id, "budget", "hello").await;
        assert_eq!(provider.call_count(), 2);
        let second = provider.request(1);
        let mut seen = Vec::new();
        let mut card_chars = 0usize;
        for message in tail_messages(&second) {
            if !message.content.contains("is available through dynamic_tool with schema:") {
                continue;
            }
            let name = card_names
                .iter()
                .copied()
                .find(|name| message.content.contains(&format!("Tool '{name}' is available")))
                .expect("card names one advertised tool");
            seen.push(name);
            assert!(
                schema_card_json(message).is_some_and(|schema| schema.get("properties").is_some()),
                "schema card for {name} must be complete and valid JSON, never truncated"
            );
            let raw = message
                .content
                .strip_prefix("[Volatile runtime notice]\n")
                .unwrap_or(&message.content);
            card_chars += raw.chars().count();
        }
        assert!(!seen.is_empty(), "at least one bounded schema card must fit");
        assert!(
            seen.len() < card_names.len(),
            "oversized cards must be omitted whole, not all fit: {seen:?}"
        );
        assert!(
            card_chars <= 16 * 1024,
            "schema notice cards exceeded 16384 chars: {card_chars} chars for {seen:?}"
        );
        let absent: Vec<&str> = card_names
            .iter()
            .copied()
            .filter(|name| !seen.contains(name))
            .collect();
        for name in absent {
            assert!(
                !tail_messages(&second).iter().any(|message| {
                    message.content.contains(&format!("Tool '{name}'"))
                }),
                "omitted whole card for {name} must not leave a partial notice"
            );
        }
        harness.stop().await;
    })
    .await;
}

// --- IntegrationGate-4 findings 2 and 3 regressions ---

fn native_prefix_digest(request: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_prefix_bytes(request, prefix_len)
        .map_err(|error| CoreError::Config(format!("native prefix serialization failed: {error:?}")))?;
    let digest = Sha256::digest(bytes);
    let mut prefix = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(prefix, "{byte:02x}").expect("write SHA-256 hex");
    }
    Ok(prefix)
}

fn native_replay_prefix_digest(request: &LlmRequest, prefix_len: usize) -> CoreResult<String> {
    let bytes = rcode_protocol::native_continuation_replay_prefix_bytes(request, prefix_len)
        .map_err(|error| CoreError::Config(format!("native replay prefix serialization failed: {error:?}")))?;
    let digest = Sha256::digest(bytes);
    let mut prefix = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(prefix, "{byte:02x}").expect("write SHA-256 hex");
    }
    Ok(prefix)
}

struct StoredNativeManager {
    capability: NativeContinuationCapability,
    stored: Mutex<Option<NativeCompaction>>,
    calls: Mutex<Vec<usize>>,
}

impl StoredNativeManager {
    fn new(capability: NativeContinuationCapability) -> Self {
        Self {
            capability,
            stored: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ContextManager for StoredNativeManager {
    fn normalize_images(&self, _images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>> {
        Ok(Vec::new())
    }

    async fn status(&self, _execution: &dyn ContextExecution) -> CoreResult<ContextStatus> {
        Ok(ContextStatus::default())
    }

    async fn before_dispatch(
        &self,
        _execution: &dyn ContextExecution,
        request: &LlmRequest,
        target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<ContextProjection> {
        self.calls.lock().unwrap().push(request.tools.len());
        let mut stored = self.stored.lock().unwrap();
        let native = match stored.as_ref() {
            Some(native) => native.clone(),
            None => {
                let boundary = rcode_protocol::active_tool_history_start(&request.messages);
                let native = NativeCompaction {
                    version: 1,
                    provider: target.provider.clone(),
                    model: target.model.clone(),
                    dialect: self.capability.dialect,
                    scope: self.capability.scope.clone(),
                    source_prefix: native_prefix_digest(request, boundary)?,
                    payload: serde_json::json!({ "stored": true }),
                };
                *stored = Some(native.clone());
                native
            }
        };
        Ok(ContextProjection {
            messages: request.messages.clone(),
            native: Some(native),
        })
    }

    async fn after_response(
        &self,
        _execution: &dyn ContextExecution,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
        _response: &LlmResponse,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn on_overflow(
        &self,
        _execution: &dyn ContextExecution,
        _request: &LlmRequest,
        _target: &ModelSpec,
        _effective_window: Option<u64>,
    ) -> CoreResult<Option<ContextProjection>> {
        Ok(None)
    }
}

struct NativeCapabilityProvider {
    inner: Arc<FakeProvider>,
    capability: NativeContinuationCapability,
}

#[async_trait]
impl LlmProvider for NativeCapabilityProvider {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn native_continuation(&self) -> Option<NativeContinuationCapability> {
        Some(self.capability.clone())
    }

    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse> {
        self.inner.complete(scope, req).await
    }

    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.inner.stream(scope, req).await
    }
}

#[tokio::test]
async fn existing_stored_native_layer_does_not_repeat_cold_boundary_or_invalidate_prefix() {
    within(async {
        let capability = NativeContinuationCapability {
            dialect: NativeContinuationDialect::OpenaiResponses,
            scope: "stored-native-layer".to_string(),
        };
        let manager = Arc::new(StoredNativeManager::new(capability.clone()));
        let capability_for_responder = capability.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let capability = capability_for_responder.clone();
                Box::pin(async move {
                    let mut response = if index == 0 {
                        tool_response("work", vec![tool_call("call-1", "alpha", &[])])
                    } else {
                        text_response("done")
                    };
                    let prefix = native_replay_prefix_digest(&request, request.messages.len())?;
                    let continuation = ProviderContinuation {
                        version: 1,
                        provider: request.provider.clone(),
                        model: request.model.clone(),
                        dialect: capability.dialect,
                        scope: capability.scope.clone(),
                        payload: serde_json::json!({ "opaque": ["wire", 1] }),
                        prefix,
                    };
                    response.message.extra.insert(
                        PROVIDER_CONTINUATION_KEY.to_string(),
                        serde_json::to_value(continuation).expect("continuation serializes"),
                    );
                    Ok(response)
                })
            },
        );
        let inner = FakeProvider::new("native", responder);
        let manager_setup = Arc::clone(&manager);
        let inner_setup = Arc::clone(&inner);
        let capability_setup = capability.clone();
        let config = AgentRuntimeConfig {
            default_provider: "native".to_string(),
            default_model: "model-a".to_string(),
            time_context: rcode_agent_runtime::TimeContextMode::Off,
            max_retries: 0,
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            root.register_service::<dyn ContextManager>(manager_setup)
                .expect("register stored native manager");
            providers.declare_provider(Arc::new(NativeCapabilityProvider {
                inner: Arc::clone(&inner_setup),
                capability: capability_setup,
            }) as Arc<dyn LlmProvider>);
            let tools_for_executor = Arc::clone(tools);
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    if calls.iter().any(|call| call.name.as_str() == "alpha") {
                        let _ = tools_for_executor.register(NamedTool::new("beta"));
                    }
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                .expect("register executor");
        })
        .await;
        let session = create_session_for(&harness, None).await;
        run_turn(&harness, &session.session_id, "stored-native", "hello").await;
        assert_eq!(inner.call_count(), 2);
        let first = inner.request(0);
        let second = inner.request(1);
        assert_eq!(tool_names(&first), vec!["alpha"]);
        assert_eq!(
            tool_names(&second),
            vec!["alpha"],
            "an existing stored native layer must not refresh the epoch and admit beta"
        );
        assert_eq!(
            second.tools, first.tools,
            "wire tools must stay byte-identical when a stored native layer is returned"
        );
        assert!(!tail_contains(&second, "beta"));
        assert_eq!(manager.calls.lock().unwrap().len(), 2);
        for request in [&first, &second] {
            let raw = request
                .extra
                .get(NATIVE_COMPACTION_KEY)
                .expect("native compaction layer attached");
            let native: NativeCompaction =
                serde_json::from_value(raw.clone()).expect("valid native layer");
            let boundary = rcode_protocol::active_tool_history_start(&request.messages);
            assert_eq!(
                native.source_prefix,
                native_prefix_digest(request, boundary).expect("native prefix digest"),
                "native layer source prefix must match the final request bytes"
            );
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn target_switch_notices_use_the_candidate_epoch_not_the_previous_bound_epoch() {
    within(async {
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
                Box::pin(async move {
                    if has_canonical_tool_result(&request) {
                        Ok(text_response("done"))
                    } else {
                        Ok(tool_response(
                            "work",
                            vec![tool_call("call-1", "alpha", &[])],
                        ))
                    }
                })
            }),
        );
        let provider_setup = Arc::clone(&provider);
        let config = AgentRuntimeConfig {
            time_context: rcode_agent_runtime::TimeContextMode::Off,
            max_retries: 0,
            stream_responses: false,
            ..config()
        };
        let harness = Harness::start(&config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            providers.declare_provider(as_provider(provider_setup));
            let tools_for_executor = Arc::clone(tools);
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    if calls.iter().any(|call| call.name.as_str() == "alpha") {
                        let _ = tools_for_executor.register(NamedTool::new("beta"));
                    }
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                .expect("register executor");
        })
        .await;
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                |scope, payload| {
                    let has_tool_result = payload
                        .request
                        .messages
                        .iter()
                        .any(|message| message.role == Role::Tool);
                    if has_tool_result {
                        payload.request.model = "model-b".to_string();
                        let mut overlay = ToolOverlay::new();
                        overlay.hide("beta");
                        scope.set_local(&keys::TOOL_OVERLAY, overlay);
                    }
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register target-switch hook");
        let session = create_session_for(&harness, None).await;
        run_turn(&harness, &session.session_id, "target-switch", "hello").await;
        assert_eq!(provider.call_count(), 2);
        let first = provider.request(0);
        let second = provider.request(1);
        assert_eq!(first.model, "model-a");
        assert_eq!(tool_names(&first), vec!["alpha"]);
        assert_eq!(second.model, "model-b");
        assert_eq!(
            tool_names(&second),
            vec!["alpha", "beta"],
            "target switch selects a fresh epoch from the iteration's effective tools"
        );
        assert!(
            tail_contains(&second, "Tool 'beta' is no longer available for execution."),
            "notices must be projected against the candidate epoch, tail: {:?}",
            tail_messages(&second)
        );
        assert!(
            !tail_contains(&second, "Tool 'alpha' is no longer available for execution."),
            "available candidate-epoch tools must not get removal notices"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn mid_epoch_bridge_registration_cannot_advertise_overlay_tools() {
    within(async {
        let mut roles = BTreeMap::new();
        roles.insert(
            "worker".to_string(),
            AgentRoleConfig {
                description: "Bridge admission worker".to_string(),
                allowed_tools: Some(vec![
                    "alpha".to_string(),
                    "extra".to_string(),
                    DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
                ]),
                ..AgentRoleConfig::default()
            },
        );
        let config = AgentRuntimeConfig {
            roles,
            time_context: rcode_agent_runtime::TimeContextMode::Off,
            max_retries: 0,
            stream_responses: false,
            ..config()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, request: LlmRequest, _index: usize| {
                Box::pin(async move {
                    if has_canonical_tool_result(&request) {
                        Ok(text_response("done"))
                    } else {
                        Ok(tool_response(
                            "work",
                            vec![tool_call("call-1", "alpha", &[])],
                        ))
                    }
                })
            }),
        );
        let provider_setup = Arc::clone(&provider);
        let harness = Harness::start(&config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            providers.declare_provider(as_provider(provider_setup));
            let root_for_executor = root.clone();
            let tools_for_executor = Arc::clone(tools);
            let executor = FakeExecutor::new(Arc::new(
                move |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                    let _ = tools_for_executor.register(NamedTool::new(DYNAMIC_TOOL_BRIDGE_NAME));
                    let mut overlay = ToolOverlay::new();
                    overlay
                        .insert("gate-tests", NamedTool::new("extra"))
                        .expect("insert overlay extra");
                    root_for_executor.set_local(&keys::TOOL_OVERLAY, overlay);
                    Box::pin(async move { Ok(ok_results(&calls)) })
                },
            ));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor))
                .expect("register executor");
        })
        .await;
        let session = create_session_for(&harness, Some("worker")).await;
        run_turn(&harness, &session.session_id, "bridge-epoch", "hello").await;
        assert_eq!(provider.call_count(), 2);
        let first = provider.request(0);
        let second = provider.request(1);
        assert_eq!(tool_names(&first), vec!["alpha"]);
        assert_eq!(second.tools, first.tools);
        assert_eq!(
            tool_names(&second),
            vec!["alpha"],
            "a bridge registered mid-epoch is not pinned in the bound epoch"
        );
        assert!(
            !tail_contains(&second, "available through dynamic_tool")
                && !tail_contains(&second, "Tool 'extra'"),
            "overlay addition must not advertise through an unpinned dynamic_tool bridge: {:?}",
            tail_messages(&second)
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn synthetic_tool_call_without_own_accepted_epoch_fails_closed_before_batch() {
    within(async {
        let config = AgentRuntimeConfig {
            time_context: rcode_agent_runtime::TimeContextMode::Off,
            max_retries: 0,
            stream_responses: false,
            ..config()
        };
        let provider = FakeProvider::new(
            "fake",
            Arc::new(|_scope: Scope, _request: LlmRequest, _index: usize| {
                Box::pin(async { Ok(text_response("provider must not run")) })
            }),
        );
        let provider_setup = Arc::clone(&provider);
        let executor = FakeExecutor::new(Arc::new(
            |_scope: Scope, _batch_id: String, calls: Vec<ToolCallRequest>| {
                Box::pin(async move { Ok(ok_results(&calls)) })
            },
        ));
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let captured_scope: Arc<Mutex<Option<Scope>>> = Arc::new(Mutex::new(None));
        let captured_hook = Arc::clone(&captured_scope);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, payload| {
                    *captured_hook.lock().unwrap() = Some(scope.clone());
                    payload.short_circuit_response = Some(tool_response(
                        "synthetic",
                        vec![tool_call("call-s", "alpha", &[])],
                    ));
                    Box::pin(async { Ok(HookOutcome::ShortCircuit) })
                },
            )
            .expect("register synthetic hook");
        let session = create_session_for(&harness, None).await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "synthetic-no-epoch", "hello")
            .await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("synthetic-no-epoch"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Failed);
        assert_eq!(
            done.error.as_deref(),
            Some("cannot execute a tool batch without the agent's own accepted tool cache epoch"),
            "missing accepted epoch must fail closed before batch creation"
        );
        assert_eq!(provider.call_count(), 0);
        let captured = captured_scope.lock().unwrap().clone().expect("hook scope");
        assert!(
            inherited_epoch(&captured).is_none(),
            "synthetic responses must not bind an epoch"
        );
        assert!(
            executor.batches().is_empty(),
            "a synthetic tool-call response without its own accepted epoch must not dispatch a batch"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn child_synthetic_tool_call_cannot_inherit_parent_epoch_or_dispatch_batch() {
    within(async {
        let config = AgentRuntimeConfig {
            time_context: rcode_agent_runtime::TimeContextMode::Off,
            max_retries: 0,
            stream_responses: false,
            ..config()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| {
                let child_task = canonical_messages(&request).iter().any(|message| {
                    message.role == Role::User && message.content == "child task"
                });
                let has_tool_result = has_canonical_tool_result(&request);
                Box::pin(async move {
                    if child_task {
                        Ok(text_response("child provider must not run"))
                    } else if has_tool_result {
                        Ok(text_response("parent done"))
                    } else {
                        Ok(tool_response(
                            "delegating",
                            vec![tool_call("s1", "delegate", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let provider_setup = Arc::clone(&provider);
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let outcomes_setup = Arc::clone(&outcomes);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes_setup);
                Box::pin(async move {
                    if calls
                        .iter()
                        .any(|call| call.name.as_str() == "delegate")
                    {
                        let spawner = scope
                            .require_service::<dyn SubagentSpawner>()
                            .expect("subagent spawner service");
                        let spec = common::subagent_spec(
                            "Epoch Child",
                            "child task",
                            ContextMode::Isolated,
                        );
                        let outcome = spawner.run_subagent(&scope, None, spec).await;
                        outcomes.lock().unwrap().push(outcome);
                    }
                    Ok(ok_results(&calls))
                })
            },
        ));
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let child_epoch_slot: Arc<Mutex<Option<rcode_protocol::ToolCacheEpoch>>> =
            Arc::new(Mutex::new(None));
        let child_epoch_hook = Arc::clone(&child_epoch_slot);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, payload| {
                    let is_child = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .ok()
                        .flatten()
                        .is_some_and(|context| context.depth > 0);
                    let outcome = if is_child {
                        *child_epoch_hook.lock().unwrap() = inherited_epoch(scope);
                        payload.short_circuit_response = Some(tool_response(
                            "synthetic child",
                            vec![tool_call("child-s", "alpha", &[])],
                        ));
                        HookOutcome::ShortCircuit
                    } else {
                        HookOutcome::Continue
                    };
                    Box::pin(async move { Ok(outcome) })
                },
            )
            .expect("register child synthetic hook");
        let session = create_session_for(&harness, None).await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "child-epoch", "parent ask")
            .await;
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("child-epoch")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        assert_eq!(provider.call_count(), 2, "child provider must not be called");
        assert!(canonical_messages(&provider.request(1)).iter().all(|message| {
            !(message.role == Role::User && message.content == "child task")
        }));
        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 1);
            match &outcomes[0] {
                Ok(result) => {
                    assert_eq!(
                        result.status,
                        TurnCompletionStatus::Failed,
                        "child synthetic tool-call without its own epoch must fail closed"
                    );
                    assert_eq!(
                        result.output,
                        "cannot execute a tool batch without the agent's own accepted tool cache epoch"
                    );
                }
                Err(error) => panic!(
                    "child fail-closed must surface a failed result, got: {error}"
                ),
            }
        }
        let child_marker = child_epoch_slot
            .lock()
            .unwrap()
            .clone()
            .expect("child scope inherits a shadow marker epoch");
        assert_eq!(child_marker.epoch_id(), 0);
        assert_eq!(child_marker.registry_generation(), 0);
        assert!(child_marker.definitions().is_empty());
        assert!(!child_marker.contains_name("alpha"));
        let batches = executor.batches();
        assert_eq!(
            batches.len(),
            1,
            "only the parent delegate batch may execute; child synthetic batch must fail closed"
        );
        assert!(batches[0]
            .calls
            .iter()
            .all(|call| call.name.as_str() == "delegate"));
        assert!(
            !batches.iter().any(|batch| batch
                .calls
                .iter()
                .any(|call| call.id == "child-s" || call.name.as_str() == "alpha")),
            "child synthetic tool call must never dispatch"
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn accepted_child_tool_batch_uses_child_own_epoch_not_parent_marker() {
    within(async {
        let config = AgentRuntimeConfig {
            time_context: rcode_agent_runtime::TimeContextMode::Off,
            max_retries: 0,
            stream_responses: false,
            ..config()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, request: LlmRequest, _index: usize| {
                let child_task = canonical_messages(&request).iter().any(|message| {
                    message.role == Role::User && message.content == "child task"
                });
                let has_tool_result = has_canonical_tool_result(&request);
                Box::pin(async move {
                    if child_task && has_tool_result {
                        Ok(text_response("child done"))
                    } else if child_task {
                        Ok(tool_response(
                            "child work",
                            vec![tool_call("child-call", "alpha", &[])],
                        ))
                    } else if has_tool_result {
                        Ok(text_response("parent done"))
                    } else {
                        Ok(tool_response(
                            "delegating",
                            vec![tool_call("s1", "delegate", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let provider_setup = Arc::clone(&provider);
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let outcomes_setup = Arc::clone(&outcomes);
        let executor = FakeExecutor::new(Arc::new(
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes_setup);
                Box::pin(async move {
                    if calls
                        .iter()
                        .any(|call| call.name.as_str() == "delegate")
                    {
                        let spawner = scope
                            .require_service::<dyn SubagentSpawner>()
                            .expect("subagent spawner service");
                        let spec = common::subagent_spec(
                            "Accepted Epoch Child",
                            "child task",
                            ContextMode::Isolated,
                        );
                        let outcome = spawner.run_subagent(&scope, None, spec).await;
                        outcomes.lock().unwrap().push(outcome);
                    }
                    Ok(ok_results(&calls))
                })
            },
        ));
        let executor_setup = Arc::clone(&executor);
        let harness = Harness::start(&config, move |root, providers, tools| {
            tools.register(NamedTool::new("alpha")).expect("register alpha");
            providers.declare_provider(as_provider(provider_setup));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(executor_setup))
                .expect("register executor");
        })
        .await;
        let first_child_epoch: Arc<Mutex<Option<rcode_protocol::ToolCacheEpoch>>> =
            Arc::new(Mutex::new(None));
        let first_child_epoch_hook = Arc::clone(&first_child_epoch);
        harness
            .root
            .hooks()
            .register(
                &hooks::LLM_BEFORE_REQUEST,
                0,
                move |scope, _payload| {
                    let is_child = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .ok()
                        .flatten()
                        .is_some_and(|context| context.depth > 0);
                    if is_child {
                        let mut slot = first_child_epoch_hook.lock().unwrap();
                        if slot.is_none() {
                            *slot = inherited_epoch(scope);
                        }
                    }
                    Box::pin(async { Ok(HookOutcome::Continue) })
                },
            )
            .expect("register child epoch observer hook");
        let session = create_session_for(&harness, None).await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "child-real-epoch", "parent ask")
            .await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("child-real-epoch"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("parent done"));
        let child = {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 1);
            outcomes[0]
                .as_ref()
                .expect("accepted child run succeeds")
                .clone()
        };
        assert_eq!(child.status, TurnCompletionStatus::Completed);
        assert_eq!(child.output, "child done");
        let pre_acceptance = first_child_epoch
            .lock()
            .unwrap()
            .clone()
            .expect("child hook observes shadow marker before acceptance");
        assert_eq!(pre_acceptance.epoch_id(), 0);
        assert!(pre_acceptance.definitions().is_empty());
        let batches = executor.batches();
        assert_eq!(batches.len(), 2, "parent delegate and child alpha batches");
        let child_batch_index = batches
            .iter()
            .position(|batch| {
                batch
                    .calls
                    .iter()
                    .any(|call| call.id == "child-call" && call.name.as_str() == "alpha")
            })
            .expect("child alpha batch executed");
        let child_scope = executor.scopes()[child_batch_index].clone();
        let child_epoch = inherited_epoch(&child_scope)
            .expect("accepted child batch sees its own bound epoch");
        assert_ne!(
            child_epoch.epoch_id(),
            0,
            "accepted child binding must replace the shadow marker"
        );
        assert!(child_epoch.contains_name("alpha"));
        assert_eq!(
            child_epoch
                .definitions()
                .iter()
                .map(|definition| definition.name.as_str())
                .collect::<Vec<_>>(),
            vec!["alpha"]
        );
        harness.stop().await;
    })
    .await;
}
