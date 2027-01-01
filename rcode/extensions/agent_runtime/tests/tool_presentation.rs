//! `PROTO-API-13`, `AGT-API-03`, `AGT-API-04`, `AGT-API-05`, `CTR-EVT-02`:
//! root and concurrent tool-presentation reads, body-free pages with detail slices, metadata
//! persistence, request sanitation, cancellation settlement, and nested launch linkage.

mod common;

use common::{
    as_provider, as_store, subagent_spec, within, FakeProvider, Gate, Harness, MemoryStore,
    Respond,
};
use async_trait::async_trait;
use futures_util::FutureExt;
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope, ScopeId};
use rcode_protocol::{
    hooks, keys, topics, AgentContextState, AgentId, ChildConversation, ContextMode, DialogMessage,
    LlmRequest, LlmRequestHookPayload, LlmResponse, LlmResponseHookPayload, ParamType,
    ParameterSpec, Role, SessionStore, SubagentResume, SubagentSpec, SubagentSpawner, Tool,
    ToolCallRequest, ToolCallResult, ToolDefinition, ToolExecutor, ToolPresentation,
    ToolPresentationHandle, ToolPresentationHints, ToolPresentationMode, ToolPresentationOwner,
    ToolPresentationStatus, ToolReference, ToolRegistry, ToolReservation, ToolResultDisplay,
    ToolResultSegment, ToolVisibility, TurnCompletionStatus, TurnId, TOOL_PRESENTATION_KEY,
};
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn agent_context(scope: &Scope) -> AgentContextState {
    scope
        .get_inherited(&keys::AGENT_CONTEXT)
        .expect("agent context lookup")
        .expect("agent context")
}

fn last_role(request: &LlmRequest) -> Option<Role> {
    request.messages.last().map(|message| message.role)
}

fn has_presentation_extra(request: &LlmRequest) -> bool {
    request.extra.contains_key(TOOL_PRESENTATION_KEY)
        || request
            .messages
            .iter()
            .any(|message| message.extra.contains_key(TOOL_PRESENTATION_KEY))
}

fn inject_presentation_before<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmRequestHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload
            .request
            .extra
            .insert(TOOL_PRESENTATION_KEY.to_string(), serde_json::json!({"forged": true}));
        for message in &mut payload.request.messages {
            message.extra.insert(
                TOOL_PRESENTATION_KEY.to_string(),
                serde_json::json!({"forged": true}),
            );
        }
        Ok(HookOutcome::Continue)
    })
}

fn inject_presentation_after<'a>(
    _scope: &'a Scope,
    payload: &'a mut LlmResponseHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload
            .response
            .extra
            .insert(TOOL_PRESENTATION_KEY.to_string(), serde_json::json!({"forged": true}));
        payload.response.message.extra.insert(
            TOOL_PRESENTATION_KEY.to_string(),
            serde_json::json!({"forged": true}),
        );
        Ok(HookOutcome::Continue)
    })
}

struct GatedExecutor {
    entered: Gate,
    release: Gate,
}

#[async_trait]
impl ToolExecutor for GatedExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "gated executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        _scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        if let Some(presentation) = presentations.first() {
            presentation.chunk("live preview");
        }
        self.entered.open();
        self.release.wait().await;
        Ok(common::ok_results(&calls))
    }
}

struct PendingExecutor {
    entered: Gate,
}

#[async_trait]
impl ToolExecutor for PendingExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "pending executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
        _presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        self.entered.open();
        std::future::pending::<()>().await;
        unreachable!("pending executor never completes")
    }
}

struct SpawnAwareExecutor {
    child_presentation: Mutex<Option<ToolPresentation>>,
    child_entered: Gate,
    release_child_call: Gate,
}

#[async_trait]
impl ToolExecutor for SpawnAwareExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "spawn executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        if calls.len() == 1 && calls[0].name == "spawn_subagent" {
            let presentation = presentations.first().expect("spawn call presentation").clone();
            presentation.configure(ToolPresentationHints {
                mode: ToolPresentationMode::Reference,
                title: None,
                target: None,
                summary: None,
            });
            let spawner = scope.require_service::<dyn SubagentSpawner>()?;
            let forged = ToolPresentationHandle::new(presentation.snapshot());
            assert!(spawner
                .run_subagent_presented(
                    scope,
                    None,
                    subagent_spec(
                        "Forged Invocation Child",
                        "forged invocation",
                        ContextMode::Isolated,
                    ),
                    forged,
                )
                .await
                .is_err());
            spawner
                .run_subagent_presented(
                    scope,
                    None,
                    subagent_spec(
                        "Nested Presentation Child",
                        "nested child task",
                        ContextMode::Isolated,
                    ),
                    presentation,
                )
                .await?;
            return Ok(common::ok_results(&calls));
        }
        let snapshot = presentations
            .first()
            .expect("child call presentation")
            .snapshot();
        *self.child_presentation.lock().unwrap() = Some(snapshot);
        self.child_entered.open();
        self.release_child_call.wait().await;
        Ok(common::ok_results(&calls))
    }
}

fn ready_payloads<T: Send + Sync + 'static>(
    receiver: &mut rcode_core::EventReceiver<T>,
) -> Vec<Arc<T>> {
    let mut payloads = Vec::new();
    while let Some(envelope) = receiver.recv().now_or_never().flatten() {
        payloads.push(Arc::clone(&envelope.payload));
    }
    payloads
}

#[tokio::test]
async fn root_tool_presentations_keep_live_and_legacy_order_without_second_lease() {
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
                Box::pin(async move {
                    if last_role(&request) == Some(Role::Tool) {
                        Ok(common::text_response("done"))
                    } else {
                        Ok(common::tool_response(
                            "working",
                            vec![common::tool_call("call-live", "echo", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let executor = Arc::new(GatedExecutor {
            entered: Gate::new(),
            release: Gate::new(),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let legacy_calls = vec![common::tool_call("call-legacy", "echo", &[])];
        let mut legacy = vec![
            DialogMessage::user("earlier", 1),
            DialogMessage::assistant("legacy batch", legacy_calls.clone(), 2),
        ];
        legacy.extend(
            common::ok_results(&legacy_calls)
                .iter()
                .map(|result| DialogMessage::tool_result(result, 3)),
        );
        legacy[2].content = "é🦀e\u{301}tail".to_string();
        legacy.push(DialogMessage::assistant("earlier done", Vec::new(), 4));
        store.seed_messages(&session.session_id, &root_agent, legacy);

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "turn-a", "continue").await;
        executor.entered.wait().await;
        assert_eq!(store.lease_session_calls(), 1);

        let active_page = tokio::time::timeout(
            Duration::from_secs(3),
            harness
                .controller
                .list_tool_presentations(&session.session_id, None, 50),
        )
        .await
        .expect("active tool list must not wait for the turn lease")
        .expect("active tool list")
        .expect("tool presentations are supported");
        assert_eq!(active_page.items.len(), 2);
        assert_eq!(active_page.items[0].call_id, "call-legacy");
        assert!(active_page.items[0].execution_id.starts_with("legacy-"));
        assert_eq!(active_page.items[1].call_id, "call-live");
        assert_eq!(active_page.items[1].status, ToolPresentationStatus::Running);
        assert!(active_page
            .items
            .iter()
            .all(|item| item.content.is_none()));
        let active_execution_id = active_page.items[1].execution_id.clone();
        let unicode_head = harness.controller
            .view_tool_presentation(&session.session_id, &active_page.items[0].execution_id, 1, 2)
            .await.expect("unicode detail").expect("tool detail is supported");
        assert_eq!(unicode_head.presentation.content.as_deref(), Some("🦀e"));
        assert_eq!(unicode_head.next_offset_chars, Some(3));
        let unicode_tail = harness.controller
            .view_tool_presentation(&session.session_id, &active_page.items[0].execution_id, 3, 64)
            .await.expect("unicode tail").expect("tool detail is supported");
        assert_eq!(unicode_tail.presentation.content.as_deref(), Some("\u{301}tail"));
        assert_eq!(unicode_tail.next_offset_chars, None);
        let active_view = tokio::time::timeout(
            Duration::from_secs(3),
            harness.controller.view_tool_presentation(
                &session.session_id,
                &active_execution_id,
                0,
                64,
            ),
        )
        .await
        .expect("active tool view must not wait for the turn lease")
        .expect("active tool view")
        .expect("tool detail is supported");
        assert_eq!(
            active_view.presentation.status,
            ToolPresentationStatus::Running
        );
        assert_eq!(
            active_view.presentation.content.as_deref(),
            Some("live preview")
        );
        assert_eq!(active_view.next_offset_chars, None);
        assert_eq!(store.lease_session_calls(), 1);

        executor.release.open();
        let first = Harness::next_completion(&mut completed, &TurnId::new("turn-a")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);

        let settled_page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("settled tool list")
            .expect("tool presentations are supported");
        assert_eq!(settled_page.items.len(), 2);
        assert_eq!(settled_page.items[0].call_id, "call-legacy");
        assert_eq!(settled_page.items[1].call_id, "call-live");
        assert_eq!(
            settled_page.items[1].status,
            ToolPresentationStatus::Succeeded
        );
        assert_eq!(settled_page.items[1].execution_id, active_execution_id);
        assert!(settled_page
            .items
            .iter()
            .all(|item| item.content.is_none()));
        let settled_detail = harness
            .controller
            .view_tool_presentation(&session.session_id, &active_execution_id, 0, 8)
            .await
            .expect("settled tool detail")
            .expect("tool detail is supported");
        assert_eq!(
            settled_detail.presentation.content.as_deref(),
            Some("executed")
        );
        assert_eq!(settled_detail.next_offset_chars, Some(8));
        let settled_tail = harness
            .controller
            .view_tool_presentation(&session.session_id, &active_execution_id, 8, 64)
            .await
            .expect("settled tool detail tail")
            .expect("tool detail is supported");
        assert_eq!(
            settled_tail.presentation.content.as_deref(),
            Some(":echo")
        );
        assert_eq!(settled_tail.next_offset_chars, None);

        harness
            .submit(&session.session_id, "turn-b", "again")
            .await;
        let second = Harness::next_completion(&mut completed, &TurnId::new("turn-b")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);

        let repeated_page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("repeated-call tool list")
            .expect("tool presentations are supported");
        assert_eq!(repeated_page.items.len(), 3);
        assert!(repeated_page
            .items
            .iter()
            .all(|item| item.content.is_none()));
        assert_eq!(
            repeated_page
                .items
                .iter()
                .map(|item| item.call_id.as_str())
                .collect::<Vec<_>>(),
            vec!["call-legacy", "call-live", "call-live"]
        );
        let mut execution_ids = repeated_page
            .items
            .iter()
            .map(|item| item.execution_id.as_str())
            .collect::<Vec<_>>();
        let unique_count = execution_ids.len();
        execution_ids.sort_unstable();
        execution_ids.dedup();
        assert_eq!(execution_ids.len(), unique_count);

        for request in provider.requests() {
            assert!(
                !has_presentation_extra(&request),
                "tool presentation metadata reached a provider request"
            );
        }
        let stored_tool_messages: Vec<_> = store
            .messages(&session.session_id, &root_agent)
            .into_iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(stored_tool_messages.len(), 3);
        assert!(!stored_tool_messages[0]
            .extra
            .contains_key(TOOL_PRESENTATION_KEY));
        for message in &stored_tool_messages[1..] {
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("runtime-authored tool presentation metadata");
            assert_eq!(metadata["version"], serde_json::json!(1));
            assert!(metadata.get("content").is_none());
        }
        for message in store.messages(&session.session_id, &root_agent) {
            if message.role == Role::Assistant {
                assert!(!message.extra.contains_key(TOOL_PRESENTATION_KEY));
            }
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn concurrent_tool_presentation_inspection_borrows_active_lease_and_keeps_history_visible() {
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
                Box::pin(async move {
                    if last_role(&request) == Some(Role::Tool) {
                        Ok(common::text_response("done"))
                    } else {
                        Ok(common::tool_response(
                            "working",
                            vec![common::tool_call("call-live", "echo", &[])],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let executor = Arc::new(GatedExecutor {
            entered: Gate::new(),
            release: Gate::new(),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let legacy_calls = vec![common::tool_call("call-legacy", "echo", &[])];
        let mut legacy = vec![
            DialogMessage::user("earlier", 1),
            DialogMessage::assistant("legacy batch", legacy_calls.clone(), 2),
        ];
        legacy.extend(
            common::ok_results(&legacy_calls)
                .iter()
                .map(|result| DialogMessage::tool_result(result, 3)),
        );
        legacy.push(DialogMessage::assistant("earlier done", Vec::new(), 4));
        let legacy_id = {
            let rows = ToolPresentation::history_summaries(&session.session_id, &legacy);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].call_id, "call-legacy");
            assert!(rows[0].content.is_none());
            rows[0].execution_id.clone()
        };
        store.seed_messages(&session.session_id, &root_agent, legacy);

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "turn-concurrent", "continue")
            .await;
        executor.entered.wait().await;
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.active_lease_count(), 1);

        let (full_page, first_page, cursor_page, legacy_head, legacy_tail) = tokio::join!(
            harness
                .controller
                .list_tool_presentations(&session.session_id, None, 50),
            harness
                .controller
                .list_tool_presentations(&session.session_id, None, 1),
            harness
                .controller
                .list_tool_presentations(
                    &session.session_id,
                    Some(legacy_id.as_str()),
                    50,
                ),
            harness.controller.view_tool_presentation(
                &session.session_id,
                &legacy_id,
                0,
                8,
            ),
            harness.controller.view_tool_presentation(
                &session.session_id,
                &legacy_id,
                8,
                64,
            ),
        );
        let full_page = full_page
            .expect("concurrent full list")
            .expect("tool presentations are supported");
        assert_eq!(full_page.items.len(), 2);
        assert_eq!(
            full_page
                .items
                .iter()
                .map(|item| item.call_id.as_str())
                .collect::<Vec<_>>(),
            vec!["call-legacy", "call-live"]
        );
        assert!(full_page
            .items
            .iter()
            .all(|item| item.content.is_none()));

        let first_page = first_page
            .expect("concurrent first page")
            .expect("tool presentations are supported");
        assert_eq!(first_page.items.len(), 1);
        assert_eq!(first_page.items[0].call_id, "call-legacy");
        assert!(first_page.items[0].content.is_none());
        assert_eq!(
            first_page.next_cursor.as_deref(),
            Some(legacy_id.as_str())
        );

        let cursor_page = cursor_page
            .expect("concurrent cursor page")
            .expect("tool presentations are supported");
        assert_eq!(cursor_page.items.len(), 1);
        assert_eq!(cursor_page.items[0].call_id, "call-live");
        assert_eq!(
            cursor_page.items[0].status,
            ToolPresentationStatus::Running
        );
        assert!(cursor_page.items[0].content.is_none());
        let live_execution_id = cursor_page.items[0].execution_id.clone();

        let legacy_head = legacy_head
            .expect("concurrent legacy detail head")
            .expect("tool detail is supported");
        assert_eq!(
            legacy_head.presentation.status,
            ToolPresentationStatus::Succeeded
        );
        assert_eq!(
            legacy_head.presentation.content.as_deref(),
            Some("executed")
        );
        assert_eq!(legacy_head.next_offset_chars, Some(8));
        let legacy_tail = legacy_tail
            .expect("concurrent legacy detail tail")
            .expect("tool detail is supported");
        assert_eq!(
            legacy_tail.presentation.content.as_deref(),
            Some(":echo")
        );
        assert_eq!(legacy_tail.next_offset_chars, None);
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.active_lease_count(), 1);

        let (live_detail, live_detail_again) = tokio::join!(
            harness.controller.view_tool_presentation(
                &session.session_id,
                &live_execution_id,
                0,
                64,
            ),
            harness.controller.view_tool_presentation(
                &session.session_id,
                &live_execution_id,
                0,
                64,
            ),
        );
        for detail in [live_detail, live_detail_again] {
            let detail = detail
                .expect("concurrent live detail")
                .expect("tool detail is supported");
            assert_eq!(detail.presentation.status, ToolPresentationStatus::Running);
            assert_eq!(
                detail.presentation.content.as_deref(),
                Some("live preview")
            );
            assert_eq!(detail.next_offset_chars, None);
        }
        assert_eq!(store.lease_session_calls(), 1);
        assert_eq!(store.active_lease_count(), 1);

        executor.release.open();
        let completion =
            Harness::next_completion(&mut completed, &TurnId::new("turn-concurrent")).await;
        assert_eq!(completion.status, TurnCompletionStatus::Completed);

        let settled_page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("settled concurrent tool list")
            .expect("tool presentations are supported");
        assert_eq!(settled_page.items.len(), 2);
        assert!(settled_page
            .items
            .iter()
            .all(|item| item.content.is_none()));
        let settled_live = harness
            .controller
            .view_tool_presentation(&session.session_id, &live_execution_id, 0, 64)
            .await
            .expect("settled live detail")
            .expect("tool detail is supported");
        assert_eq!(
            settled_live.presentation.status,
            ToolPresentationStatus::Succeeded
        );
        assert_eq!(
            settled_live.presentation.content.as_deref(),
            Some("executed:echo")
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn provider_requests_and_responses_drop_reserved_presentation_metadata() {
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
                Box::pin(async move {
                    if last_role(&request) == Some(Role::Tool) {
                        Ok(common::text_response("done"))
                    } else {
                        let mut response = common::tool_response(
                            "working",
                            vec![common::tool_call("call-sanitize", "echo", &[])],
                        );
                        response.message.extra.insert(
                            TOOL_PRESENTATION_KEY.to_string(),
                            serde_json::json!({"forged": true}),
                        );
                        response.extra.insert(
                            TOOL_PRESENTATION_KEY.to_string(),
                            serde_json::json!({"forged": true}),
                        );
                        Ok(response)
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor = common::FakeExecutor::new(Arc::new(
                    |_scope: Scope,
                     _batch: String,
                     calls: Vec<ToolCallRequest>|
                     -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                        common::respond_ok_results(calls)
                    },
                ));
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        harness
            .root
            .hooks()
            .register(&hooks::LLM_BEFORE_REQUEST, 0, inject_presentation_before)
            .unwrap();
        harness
            .root
            .hooks()
            .register(&hooks::LLM_AFTER_RESPONSE, 0, inject_presentation_after)
            .unwrap();
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "sanitize", "go")
            .await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("sanitize")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        for request in provider.requests() {
            assert!(!has_presentation_extra(&request));
        }
        let history = store.messages(&session.session_id, &root_agent);
        let assistant = history
            .iter()
            .find(|message| message.role == Role::Assistant && !message.tool_calls.is_empty())
            .expect("assistant tool call committed");
        assert!(!assistant.extra.contains_key(TOOL_PRESENTATION_KEY));
        let tool_message = history
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("tool result committed");
        assert!(tool_message.extra.contains_key(TOOL_PRESENTATION_KEY));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn cancelled_dispatched_batch_persists_unknown_metadata_and_display_only_terminal() {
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
                Box::pin(async move {
                    if last_role(&request) == Some(Role::Tool) {
                        Ok(common::text_response("unexpected continuation"))
                    } else {
                        Ok(common::tool_response(
                            "two calls",
                            vec![
                                common::tool_call("unknown-1", "echo", &[]),
                                common::tool_call("unknown-2", "echo", &[]),
                            ],
                        ))
                    }
                })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let executor = Arc::new(PendingExecutor {
            entered: Gate::new(),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut presentations = harness.subscribe(&topics::TOOL_PRESENTATION_COMPLETED);
        let mut tool_calls = harness.subscribe(&topics::TOOL_CALL_COMPLETED);
        let mut tool_batches = harness.subscribe(&topics::TOOL_BATCH_COMPLETED);

        harness
            .submit(&session.session_id, "cancel-batch", "go")
            .await;
        executor.entered.wait().await;
        let cancel = harness
            .controller
            .cancel_turn(
                common::operation_context(),
                &session.session_id,
                Some(&TurnId::new("cancel-batch")),
            )
            .await
            .expect("cancel turn");
        assert!(cancel.outcome.accepted);
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("cancel-batch")).await;
        assert_eq!(done.status, TurnCompletionStatus::Cancelled);
        assert_eq!(provider.call_count(), 1);

        let terminal = ready_payloads(&mut presentations);
        assert_eq!(terminal.len(), 2);
        for presentation in &terminal {
            assert_eq!(presentation.status, ToolPresentationStatus::OutcomeUnknown);
            assert_eq!(presentation.content, None);
            assert!(presentation.duration_ms.is_some());
        }
        assert!(ready_payloads(&mut tool_calls).is_empty());
        assert!(ready_payloads(&mut tool_batches).is_empty());

        let history = store.messages(&session.session_id, &root_agent);
        let tool_messages: Vec<_> = history
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(tool_messages.len(), 2);
        assert_eq!(
            tool_messages
                .iter()
                .map(|message| message.tool_call_id.as_deref().unwrap_or(""))
                .collect::<Vec<_>>(),
            vec!["unknown-1", "unknown-2"]
        );
        for message in tool_messages {
            assert_eq!(
                message.extra.get("tool_result_outcome"),
                Some(&serde_json::json!("outcome_unknown"))
            );
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("unknown settlement metadata");
            assert_eq!(metadata["version"], serde_json::json!(1));
            assert_eq!(metadata["status"], serde_json::json!("outcome_unknown"));
            assert!(metadata.get("content").is_none());
        }
        let page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("cancelled tool list")
            .expect("tool presentations are supported");
        assert_eq!(page.items.len(), 2);
        assert_eq!(
            page.items
                .iter()
                .map(|item| item.call_id.as_str())
                .collect::<Vec<_>>(),
            vec!["unknown-1", "unknown-2"]
        );
        assert!(page
            .items
            .iter()
            .all(|item| item.status == ToolPresentationStatus::OutcomeUnknown
                && item.content.is_none()));
        for item in &page.items {
            let detail = harness
                .controller
                .view_tool_presentation(
                    &session.session_id,
                    &item.execution_id,
                    0,
                    64,
                )
                .await
                .expect("cancelled tool detail")
                .expect("tool detail is supported");
            assert_eq!(
                detail.presentation.status,
                ToolPresentationStatus::OutcomeUnknown
            );
            assert_eq!(
                detail.presentation.content.as_deref(),
                Some("No tool outcome was observed; side effects may have occurred.")
            );
            assert_eq!(detail.next_offset_chars, None);
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn nested_launch_carries_parent_identity_and_reference_during_child_execution() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let release_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let responder: Respond = Arc::new({
            let child_entered = child_entered.clone();
            let release_child = release_child.clone();
            let child_id = Arc::clone(&child_id);
            move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let child_entered = child_entered.clone();
                let release_child = release_child.clone();
                let child_id = Arc::clone(&child_id);
                Box::pin(async move {
                    let context = agent_context(&scope);
                    if context.depth == 0 {
                        if last_role(&request) == Some(Role::Tool) {
                            Ok(common::text_response("parent done"))
                        } else {
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("launch-1", "spawn_subagent", &[])],
                            ))
                        }
                    } else if last_role(&request) == Some(Role::Tool) {
                        Ok(common::text_response("child done"))
                    } else {
                        *child_id.lock().unwrap() = Some(context.agent_id.clone());
                        child_entered.open();
                        release_child.wait().await;
                        Ok(common::tool_response(
                            "child work",
                            vec![common::tool_call("child-echo", "echo", &[])],
                        ))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let store = MemoryStore::new();
        let child_call_entered = Gate::new();
        let release_child_call = Gate::new();
        let executor = Arc::new(SpawnAwareExecutor {
            child_presentation: Mutex::new(None),
            child_entered: child_call_entered.clone(),
            release_child_call: release_child_call.clone(),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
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
            .submit(&session.session_id, "nested-launch", "start")
            .await;
        child_entered.wait().await;
        let actual_child_id = child_id
            .lock()
            .unwrap()
            .clone()
            .expect("child context captured");

        let active_page = tokio::time::timeout(
            Duration::from_secs(3),
            harness
                .controller
                .list_tool_presentations(&session.session_id, None, 50),
        )
        .await
        .expect("active nested launch list must not block")
        .expect("active nested launch list")
        .expect("tool presentations are supported");
        assert_eq!(active_page.items.len(), 1);
        let launch = &active_page.items[0];
        assert_eq!(launch.call_id, "launch-1");
        assert_eq!(launch.status, ToolPresentationStatus::Running);
        assert_eq!(launch.mode, ToolPresentationMode::Reference);
        assert_eq!(
            launch.references,
            vec![ToolReference::Subagent {
                child_agent_id: actual_child_id.clone()
            }]
        );
        let launch_execution_id = launch.execution_id.clone();
        assert_eq!(store.lease_session_calls(), 1);
        let active_detail = tokio::time::timeout(
            Duration::from_secs(3),
            harness.controller.view_tool_presentation(
                &session.session_id,
                &launch_execution_id,
                0,
                64,
            ),
        )
        .await
        .expect("active nested launch detail must not block")
        .expect("active nested launch detail")
        .expect("tool detail is supported");
        assert_eq!(
            active_detail.presentation.status,
            ToolPresentationStatus::Running
        );
        assert_eq!(
            active_detail.presentation.mode,
            ToolPresentationMode::Reference
        );
        assert_eq!(active_detail.presentation.content, None);
        assert_eq!(
            active_detail.presentation.references,
            vec![ToolReference::Subagent {
                child_agent_id: actual_child_id.clone()
            }]
        );

        release_child.open();
        child_call_entered.wait().await;
        let (child_running_page, child_running_detail) = tokio::join!(
            harness
                .controller
                .list_tool_presentations(&session.session_id, None, 50),
            harness.controller.view_tool_presentation(
                &session.session_id,
                &launch_execution_id,
                0,
                64,
            ),
        );
        let child_running_page = child_running_page
            .expect("nested child running list must not block")
            .expect("tool presentations are supported");
        assert_eq!(child_running_page.items.len(), 1);
        let launch_during_child = &child_running_page.items[0];
        assert_eq!(launch_during_child.execution_id, launch_execution_id);
        assert_eq!(
            launch_during_child.status,
            ToolPresentationStatus::Running
        );
        assert_eq!(launch_during_child.content, None);
        assert_eq!(
            launch_during_child.references,
            vec![ToolReference::Subagent {
                child_agent_id: actual_child_id.clone()
            }]
        );
        let child_running_detail = child_running_detail
            .expect("nested child running detail must not block")
            .expect("tool detail is supported");
        assert_eq!(
            child_running_detail.presentation.status,
            ToolPresentationStatus::Running
        );
        assert_eq!(child_running_detail.presentation.content, None);
        assert_eq!(store.lease_session_calls(), 1);

        release_child_call.open();
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("nested-launch")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);

        let child_snapshot = executor
            .child_presentation
            .lock()
            .unwrap()
            .clone()
            .expect("child tool invocation captured");
        assert_eq!(child_snapshot.call_id, "child-echo");
        assert_eq!(child_snapshot.status, ToolPresentationStatus::Running);
        assert_eq!(child_snapshot.agent_id, actual_child_id);
        assert!(!child_snapshot.is_root);
        assert_eq!(
            child_snapshot.parent_execution_id.as_deref(),
            Some(launch_execution_id.as_str())
        );

        let settled_page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("settled nested tool list")
            .expect("tool presentations are supported");
        assert_eq!(settled_page.items.len(), 1);
        let settled = &settled_page.items[0];
        assert_eq!(settled.execution_id, launch_execution_id);
        assert_eq!(settled.status, ToolPresentationStatus::Succeeded);
        assert_eq!(settled.mode, ToolPresentationMode::Reference);
        assert_eq!(settled.content, None);
        assert_eq!(
            settled.references,
            vec![ToolReference::Subagent {
                child_agent_id: actual_child_id.clone()
            }]
        );
        let detail = harness
            .controller
            .view_tool_presentation(&session.session_id, &launch_execution_id, 0, 64)
            .await
            .expect("reference detail")
            .expect("tool detail is supported");
        assert_eq!(detail.presentation.content, None);

        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let root_history = store.messages(&session.session_id, &root_agent);
        let launch_message = root_history
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("launch-1"))
            .expect("launch tool message persisted");
        let launch_metadata = launch_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("launch metadata persisted");
        assert_eq!(launch_metadata["mode"], serde_json::json!("reference"));
        assert!(launch_metadata.get("content").is_none());
        let child_history = store.messages(&session.session_id, &actual_child_id);
        let child_message = child_history
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("child-echo"))
            .expect("child tool message persisted");
        let child_metadata = child_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("child metadata persisted");
        assert_eq!(child_metadata["is_root"], serde_json::json!(false));
        assert_eq!(
            child_metadata["parent_execution_id"],
            serde_json::json!(launch_execution_id)
        );
        assert_eq!(child_metadata["status"], serde_json::json!("succeeded"));
        assert!(child_metadata.get("content").is_none());
        assert_eq!(child_message.content, "executed:echo");

        let child_view = harness
            .controller
            .inspect_subagent(&session.session_id, &actual_child_id)
            .await
            .expect("child inspection")
            .expect("child exists");
        assert!(child_view
            .messages
            .iter()
            .any(|message| message.content == "executed:echo"));
        harness.stop().await;
    })
    .await;
}

enum PresentedRequest {
    Spawn(SubagentSpec),
    Resume(SubagentResume),
}

struct PresentedSpawnExecutor {
    request: PresentedRequest,
    parent_scope_id: Mutex<Option<ScopeId>>,
    configured_snapshot: Mutex<Option<ToolPresentation>>,
}

#[async_trait]
impl ToolExecutor for PresentedSpawnExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "presented spawn executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        if let (Some(call), Some(presentation)) = (calls.first(), presentations.first()) {
            if call.name == "spawn_subagent" {
                let presentation = presentation.clone();
                presentation.configure(ToolPresentationHints {
                    mode: ToolPresentationMode::Reference,
                    title: None,
                    target: None,
                    summary: None,
                });
                *self.parent_scope_id.lock().unwrap() = Some(scope.id());
                *self.configured_snapshot.lock().unwrap() = Some(presentation.snapshot());
                let spawner = scope.require_service::<dyn SubagentSpawner>()?;
                match &self.request {
                    PresentedRequest::Spawn(spec) => {
                        spawner
                            .run_subagent_presented(scope, None, spec.clone(), presentation)
                            .await?;
                    }
                    PresentedRequest::Resume(resume) => {
                        spawner
                            .resume_subagent_presented(scope, None, resume.clone(), presentation)
                            .await?;
                    }
                }
            }
        }
        Ok(common::ok_results(&calls))
    }
}

fn parent_title_responder(
    child_entered: Gate,
    release_child: Gate,
    child_id: Arc<Mutex<Option<AgentId>>>,
) -> Respond {
    Arc::new(
        move |scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let child_entered = child_entered.clone();
            let release_child = release_child.clone();
            let child_id = Arc::clone(&child_id);
            Box::pin(async move {
                let context = agent_context(&scope);
                if context.depth == 0 {
                    if last_role(&request) == Some(Role::Tool) {
                        Ok(common::text_response("parent done"))
                    } else {
                        Ok(common::tool_response(
                            "delegate",
                            vec![common::tool_call("launch-1", "spawn_subagent", &[])],
                        ))
                    }
                } else {
                    *child_id.lock().unwrap() = Some(context.agent_id.clone());
                    child_entered.open();
                    release_child.wait().await;
                    Ok(common::text_response("child done"))
                }
            })
        },
    )
}

#[tokio::test]
async fn presented_new_child_registers_title_and_publishes_running_update() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let release_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = FakeProvider::new(
            "fake",
            parent_title_responder(
                child_entered.clone(),
                release_child.clone(),
                Arc::clone(&child_id),
            ),
        );
        let store = MemoryStore::new();
        let spec = subagent_spec("Child One", "new child task", ContextMode::Isolated);
        let executor = Arc::new(PresentedSpawnExecutor {
            request: PresentedRequest::Spawn(spec),
            parent_scope_id: Mutex::new(None),
            configured_snapshot: Mutex::new(None),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut updates = harness.observe(&topics::TOOL_PRESENTATION_UPDATED);
        harness.submit(&session.session_id, "launch-new", "start").await;
        child_entered.wait().await;
        let actual_child_id = child_id
            .lock()
            .unwrap()
            .clone()
            .expect("child context captured");
        let update = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await
            .expect("new child title update must be published while running")
            .expect("presentation update channel");
        let parent_scope_id = executor
            .parent_scope_id
            .lock()
            .unwrap()
            .expect("parent launch scope id");
        let configured = executor
            .configured_snapshot
            .lock()
            .unwrap()
            .clone()
            .expect("configured presentation");
        assert_eq!(update.scope_id, parent_scope_id);
        let snapshot = &*update.payload;
        assert_eq!(snapshot.execution_id, configured.execution_id);
        assert_eq!(snapshot.call_id, "launch-1");
        assert_eq!(snapshot.status, ToolPresentationStatus::Running);
        assert_eq!(snapshot.mode, ToolPresentationMode::Reference);
        assert_eq!(snapshot.title, "Child One");
        assert_eq!(snapshot.summary, "running");
        assert_eq!(
            snapshot.references,
            vec![ToolReference::Subagent {
                child_agent_id: actual_child_id.clone()
            }]
        );
        assert!(snapshot.revision > configured.revision);
        assert!(
            updates.recv().now_or_never().is_none(),
            "new child must not publish duplicate title updates"
        );

        let page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("live tool presentations")
            .expect("tool presentations are supported");
        assert_eq!(page.items.len(), 1);
        let live = &page.items[0];
        assert_eq!(live.execution_id, snapshot.execution_id);
        assert_eq!(live.title, "Child One");
        assert_eq!(live.mode, ToolPresentationMode::Reference);
        assert_eq!(live.summary, "running");
        assert_eq!(live.references, snapshot.references);
        assert_eq!(live.revision, snapshot.revision);
        let registration = store
            .child_conversation(&session.session_id, &actual_child_id)
            .expect("registered child conversation");
        assert_eq!(registration.title.as_deref(), Some("Child One"));

        release_child.open();
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("launch-new")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn presented_resume_uses_registered_title_and_publishes_running_update() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let release_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = FakeProvider::new(
            "fake",
            parent_title_responder(
                child_entered.clone(),
                release_child.clone(),
                Arc::clone(&child_id),
            ),
        );
        let store = MemoryStore::new();
        let existing_child = AgentId::new("existing-child");
        let executor = Arc::new(PresentedSpawnExecutor {
            request: PresentedRequest::Resume(SubagentResume {
                agent_id: existing_child.clone(),
                task: Some("resumed child task".to_string()),
                allow_builtin: false,
                allow_custom: false,
            }),
            parent_scope_id: Mutex::new(None),
            configured_snapshot: Mutex::new(None),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_child_conversation(
            &session.session_id,
            ChildConversation {
                child_agent_id: existing_child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: Some("Original child name".to_string()),
                context_mode: ContextMode::Isolated,
                created_at: Some(1),
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &existing_child,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut updates = harness.observe(&topics::TOOL_PRESENTATION_UPDATED);
        harness.submit(&session.session_id, "launch-resume", "start").await;
        child_entered.wait().await;
        let actual_child_id = child_id
            .lock()
            .unwrap()
            .clone()
            .expect("resumed child context captured");
        assert_eq!(actual_child_id, existing_child);
        let update = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await
            .expect("resume title update must be published while running")
            .expect("presentation update channel");
        let parent_scope_id = executor
            .parent_scope_id
            .lock()
            .unwrap()
            .expect("parent launch scope id");
        let configured = executor
            .configured_snapshot
            .lock()
            .unwrap()
            .clone()
            .expect("configured presentation");
        assert_eq!(update.scope_id, parent_scope_id);
        let snapshot = &*update.payload;
        assert_eq!(snapshot.execution_id, configured.execution_id);
        assert_eq!(snapshot.call_id, "launch-1");
        assert_eq!(snapshot.status, ToolPresentationStatus::Running);
        assert_eq!(snapshot.mode, ToolPresentationMode::Reference);
        assert_eq!(snapshot.title, "Original child name");
        assert_eq!(snapshot.summary, "running");
        assert_eq!(
            snapshot.references,
            vec![ToolReference::Subagent {
                child_agent_id: existing_child.clone()
            }]
        );
        assert!(snapshot.revision > configured.revision);
        assert!(
            updates.recv().now_or_never().is_none(),
            "resume must not publish duplicate title updates"
        );
        let registration = store
            .child_conversation(&session.session_id, &existing_child)
            .expect("resumed child registration");
        assert_eq!(registration.title.as_deref(), Some("Original child name"));
        assert!(registration.resumed_at.is_some());

        release_child.open();
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("launch-resume")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness.stop().await;
    })
    .await;
}

async fn presented_child_launch_publishes_reference_update(child_name: &str) {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let child_entered = Gate::new();
        let release_child = Gate::new();
        let child_id = Arc::new(Mutex::new(None::<AgentId>));
        let provider = FakeProvider::new(
            "fake",
            parent_title_responder(
                child_entered.clone(),
                release_child.clone(),
                Arc::clone(&child_id),
            ),
        );
        let store = MemoryStore::new();
        let spec = subagent_spec(child_name, "reference child task", ContextMode::Isolated);
        let executor = Arc::new(PresentedSpawnExecutor {
            request: PresentedRequest::Spawn(spec),
            parent_scope_id: Mutex::new(None),
            configured_snapshot: Mutex::new(None),
        });
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut updates = harness.observe(&topics::TOOL_PRESENTATION_UPDATED);
        harness
            .submit(&session.session_id, "launch-reference", "start")
            .await;
        child_entered.wait().await;
        let actual_child_id = child_id
            .lock()
            .unwrap()
            .clone()
            .expect("child context captured");
        let update = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await
            .expect("launch reference update must be published while running")
            .expect("presentation update channel");
        let parent_scope_id = executor
            .parent_scope_id
            .lock()
            .unwrap()
            .expect("parent launch scope id");
        let configured = executor
            .configured_snapshot
            .lock()
            .unwrap()
            .clone()
            .expect("configured presentation");
        assert_eq!(configured.title, "spawn_subagent");
        assert_eq!(update.scope_id, parent_scope_id);
        let snapshot = &*update.payload;
        assert_eq!(snapshot.execution_id, configured.execution_id);
        assert_eq!(snapshot.call_id, "launch-1");
        assert_eq!(snapshot.status, ToolPresentationStatus::Running);
        assert_eq!(snapshot.mode, ToolPresentationMode::Reference);
        assert_eq!(snapshot.title, "spawn_subagent");
        assert_eq!(snapshot.summary, "running");
        assert_eq!(
            snapshot.references,
            vec![ToolReference::Subagent {
                child_agent_id: actual_child_id.clone()
            }]
        );
        assert!(snapshot.revision > configured.revision);
        assert!(
            updates.recv().now_or_never().is_none(),
            "launch reference update must not be duplicated"
        );
        let page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("live tool presentations")
            .expect("tool presentations are supported");
        assert_eq!(page.items.len(), 1);
        let live = &page.items[0];
        assert_eq!(live.execution_id, snapshot.execution_id);
        assert_eq!(live.references, snapshot.references);
        assert_eq!(live.revision, snapshot.revision);

        release_child.open();
        let done =
            Harness::next_completion(&mut completed, &TurnId::new("launch-reference")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn presented_child_with_unchanged_title_publishes_reference_update_at_launch() {
    presented_child_launch_publishes_reference_update("spawn_subagent").await;
}

fn provider_extra(label: &str, wire_secret: &str) -> serde_json::Map<String, serde_json::Value> {
    let mut extra = serde_json::Map::new();
    extra.insert("label".to_string(), serde_json::json!(label));
    extra.insert("wire_secret".to_string(), serde_json::json!(wire_secret));
    extra
}

fn render_probe_definition() -> ToolDefinition {
    ToolDefinition {
        name: "render_probe".to_string(),
        description: "Replay display projection probe".to_string(),
        parameters: vec![ParameterSpec {
            name: "tag".to_string(),
            description: "Scenario tag".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: None,
    }
}

struct ReplayProbeTool {
    observations: Mutex<
        Vec<(
            String,
            String,
            Option<serde_json::Map<String, serde_json::Value>>,
            bool,
        )>,
    >,
    execute_calls: AtomicUsize,
}

impl ReplayProbeTool {
    fn new() -> Self {
        Self {
            observations: Mutex::new(Vec::new()),
            execute_calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Tool for ReplayProbeTool {
    fn definition(&self) -> ToolDefinition {
        render_probe_definition()
    }

    fn display_id(&self) -> Option<&str> {
        Some("render_probe_stable")
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _args: serde_json::Map<String, serde_json::Value>,
    ) -> CoreResult<String> {
        self.execute_calls.fetch_add(1, Ordering::SeqCst);
        Err(CoreError::Config(
            "render probe must not execute during display projection".to_string(),
        ))
    }

    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        extra: Option<&serde_json::Map<String, serde_json::Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        let tag = call
            .arguments
            .get("tag")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("missing");
        self.observations.lock().unwrap().push((
            format!("{tag}:{}", call.id),
            result.output.clone(),
            extra.cloned(),
            hook_rewritten,
        ));
        let label = extra
            .and_then(|extra| extra.get("label"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("none");
        Some(ToolResultDisplay {
            segments: vec![ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: format!(
                    "rendered[{tag}] {} => {} [{label}]",
                    call.id, result.output
                ),
                max_lines: NonZeroU16::new(8),
            }],
            header_suffix: Some(format!("{tag} suffix")),
            failure_reason: None,
        })
    }
}

struct MismatchDisplayTool;

#[async_trait]
impl Tool for MismatchDisplayTool {
    fn definition(&self) -> ToolDefinition {
        render_probe_definition()
    }

    fn display_id(&self) -> Option<&str> {
        Some("render_probe_other")
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _args: serde_json::Map<String, serde_json::Value>,
    ) -> CoreResult<String> {
        Err(CoreError::Config(
            "mismatched display tool must not execute".to_string(),
        ))
    }

    fn render_result(
        &self,
        _call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&serde_json::Map<String, serde_json::Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        Some(ToolResultDisplay {
            segments: vec![ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "mismatched provider display".to_string(),
                max_lines: None,
            }],
            header_suffix: None,
            failure_reason: None,
        })
    }
}

struct ProviderBindingExecutor;

#[async_trait]
impl ToolExecutor for ProviderBindingExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "provider binding executor requires presented dispatch".to_string(),
        ))
    }

    async fn execute_batch_presented(
        &self,
        scope: &Scope,
        _batch_id: String,
        calls: Vec<ToolCallRequest>,
        presentations: Vec<ToolPresentationHandle>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        let registry = scope.service::<ToolRegistry>().ok_or_else(|| {
            CoreError::Config("provider binding executor requires a tool registry".to_string())
        })?;
        let mut results = Vec::with_capacity(calls.len());
        for (call, presentation) in calls.into_iter().zip(presentations) {
            let tool = registry.get(&call.name).ok_or_else(|| {
                CoreError::Config(format!("unknown test tool: {}", call.name))
            })?;
            presentation.bind_provider(tool, call.clone());
            let tag = call
                .arguments
                .get("tag")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("missing");
            let extra = match tag {
                "first" => provider_extra("first-extra", "ROOT_EXTRA_SECRET_FIRST"),
                "second" => provider_extra("second-extra", "ROOT_EXTRA_SECRET_SECOND"),
                _ => provider_extra(&format!("{tag}-extra"), "ROOT_EXTRA_SECRET_OTHER"),
            };
            if tag == "first" {
                presentation.mark_hook_rewritten();
            }
            presentation
                .submit_extra(extra.clone())
                .expect("submit provider extra");
            assert!(
                presentation.submit_extra(extra).is_err(),
                "duplicate provider extra must be rejected"
            );
            presentation.close_extra();
            assert!(
                presentation
                    .submit_extra(serde_json::Map::new())
                    .is_err(),
                "late provider extra after execution return must be rejected"
            );
            let output = format!("out:{tag}");
            results.push(ToolCallResult { call_id: call.id,
            name: call.name,
            output,
            is_error: false, truncated: false, images: Vec::new(),  });
        }
        Ok(results)
    }
}

#[tokio::test]
async fn provider_callback_renders_restored_history_detail_and_child_inspection() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let batch_counter = Arc::new(AtomicUsize::new(0));
        let seen_requests = Arc::new(Mutex::new(Vec::<String>::new()));
        let responder: Respond = {
            let batch_counter = Arc::clone(&batch_counter);
            let seen_requests = Arc::clone(&seen_requests);
            Arc::new(move |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let batch_counter = Arc::clone(&batch_counter);
                let seen_requests = Arc::clone(&seen_requests);
                Box::pin(async move {
                    let snapshot = serde_json::to_string(&(&request.messages, &request.extra))
                        .unwrap_or_default();
                    seen_requests.lock().unwrap().push(snapshot);
                    if last_role(&request) == Some(Role::Tool) {
                        return Ok(common::text_response("done"));
                    }
                    let batch = batch_counter.fetch_add(1, Ordering::SeqCst);
                    let tag = if batch == 0 { "first" } else { "second" };
                    Ok(common::tool_response(
                        "working",
                        vec![common::tool_call(
                            "call-repeat",
                            "render_probe",
                            &[("tag", serde_json::json!(tag))],
                        )],
                    ))
                })
            })
        };
        let provider = FakeProvider::new("fake", Arc::clone(&responder));
        let store = MemoryStore::new();
        let probe = Arc::new(ReplayProbeTool::new());
        let reservation_slot = Arc::new(Mutex::new(None::<ToolReservation>));
        let executor = Arc::new(ProviderBindingExecutor);
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let probe = Arc::clone(&probe);
            let reservation_slot = Arc::clone(&reservation_slot);
            let executor = Arc::clone(&executor);
            move |root, providers, tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
                let reservation = tools.reserve("render_probe").expect("reserve probe tool");
                let tool: Arc<dyn Tool> = probe;
                tools
                    .register_reserved(&reservation, tool, ToolVisibility::Visible)
                    .expect("register probe tool");
                *reservation_slot.lock().unwrap() = Some(reservation);
            }
        })
        .await;
        let session = harness.create_session().await;
        let session_id = session.session_id.clone();
        let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
        let child_agent = AgentId::new("restored-child");
        let mut presentation_events =
            harness.subscribe(&topics::TOOL_PRESENTATION_COMPLETED);
        store.seed_child_conversation(
            &session_id,
            ChildConversation {
                child_agent_id: child_agent.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: Some("Restored child".to_string()),
                context_mode: ContextMode::Isolated,
                created_at: Some(1),
                resumed_at: None,
            },
        );
        let child_call = common::tool_call(
            "child-repeat",
            "render_probe",
            &[("tag", serde_json::json!("child-first"))],
        );
        let child_result = ToolCallResult { call_id: "child-repeat".to_string(),
        name: "render_probe".to_string(),
        output: "out:child-first".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let child_extra = provider_extra("child-extra", "CHILD_EXTRA_SECRET");
        let child_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child_agent.clone(),
            TurnId::new("restored-child-turn"),
            "restored-child-execution".to_string(),
            None,
            false,
            &child_call,
        ));
        let child_tool: Arc<dyn Tool> = probe.clone();
        child_owner
            .handle()
            .bind_provider(child_tool, child_call.clone());
        child_owner.handle().mark_hook_rewritten();
        child_owner
            .handle()
            .submit_extra(child_extra.clone())
            .expect("submit child provider extra");
        assert!(
            child_owner
                .handle()
                .submit_extra(provider_extra("duplicate", "DUPLICATE_SECRET"))
                .is_err(),
            "duplicate child provider extra must be rejected"
        );
        child_owner.handle().close_extra();
        assert!(
            child_owner
                .handle()
                .submit_extra(serde_json::Map::new())
                .is_err(),
            "late child provider extra after close must be rejected"
        );
        child_owner
            .finish(
                ToolPresentationStatus::Succeeded,
                Some(&child_result),
            )
            .expect("seal seeded child tool");
        let mut child_message = DialogMessage::tool_result(&child_result, 3);
        child_owner.write_metadata(&mut child_message);

        let mismatch_call = common::tool_call(
            "child-mismatch",
            "render_probe",
            &[("tag", serde_json::json!("child-mismatch"))],
        );
        let mismatch_result = ToolCallResult { call_id: "child-mismatch".to_string(),
        name: "render_probe".to_string(),
        output: "out:child-mismatch".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let mismatch_owner = ToolPresentationOwner::new(ToolPresentation::running(
            session_id.clone(),
            child_agent.clone(),
            TurnId::new("restored-child-turn"),
            "restored-child-mismatch-execution".to_string(),
            None,
            false,
            &mismatch_call,
        ));
        let mismatch_tool: Arc<dyn Tool> = Arc::new(MismatchDisplayTool);
        mismatch_owner
            .handle()
            .bind_provider(mismatch_tool, mismatch_call.clone());
        mismatch_owner
            .handle()
            .submit_extra(provider_extra(
                "mismatch-extra",
                "MISMATCH_EXTRA_SECRET",
            ))
            .expect("submit mismatched provider extra");
        mismatch_owner.handle().close_extra();
        mismatch_owner
            .finish(
                ToolPresentationStatus::Succeeded,
                Some(&mismatch_result),
            )
            .expect("seal mismatched child tool");
        let mut mismatch_message = DialogMessage::tool_result(&mismatch_result, 4);
        mismatch_owner.write_metadata(&mut mismatch_message);
        store.seed_messages(
            &session_id,
            &child_agent,
            vec![
                DialogMessage::user("child task", 1),
                DialogMessage::assistant(
                    "child batch",
                    vec![child_call, mismatch_call],
                    2,
                ),
                child_message,
                mismatch_message,
                DialogMessage::assistant("child done", Vec::new(), 5),
            ],
        );
        let seeded_child_history = store.messages(&session_id, &child_agent);
        let seeded_matching = seeded_child_history
            .iter()
            .find(|message| {
                message.role == Role::Tool && message.content == "out:child-first"
            })
            .expect("seeded matching child tool");
        let seeded_matching_metadata = seeded_matching
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("seeded matching metadata");
        assert_eq!(
            seeded_matching_metadata
                .get("display_id")
                .and_then(serde_json::Value::as_str),
            Some("render_probe_stable")
        );
        assert!(seeded_matching_metadata.get("provider_extra").is_some());
        let seeded_mismatch = seeded_child_history
            .iter()
            .find(|message| {
                message.role == Role::Tool && message.content == "out:child-mismatch"
            })
            .expect("seeded mismatched child tool");
        let seeded_mismatch_metadata = seeded_mismatch
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("seeded mismatch metadata");
        assert_eq!(
            seeded_mismatch_metadata
                .get("display_id")
                .and_then(serde_json::Value::as_str),
            Some("render_probe_other")
        );
        assert_eq!(
            seeded_mismatch_metadata.get("display_eligible"),
            Some(&serde_json::Value::Bool(true))
        );
        assert!(
            seeded_mismatch_metadata.get("provider_extra").is_some(),
            "mismatch case must carry saved extra but fail stable ID matching"
        );
        store.seed_direct_child_recovery(
            &session_id,
            &child_agent,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        probe.observations.lock().unwrap().clear();

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session_id, "turn-first", "first").await;
        let first =
            Harness::next_completion(&mut completed, &TurnId::new("turn-first")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        harness.submit(&session_id, "turn-second", "second").await;
        let second =
            Harness::next_completion(&mut completed, &TurnId::new("turn-second")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);

        assert_eq!(
            probe.execute_calls.load(Ordering::SeqCst),
            0,
            "display projection must not re-execute tools"
        );
        let live_observations = probe.observations.lock().unwrap().clone();
        assert_eq!(live_observations.len(), 2);
        assert!(live_observations.contains(&(
            "first:call-repeat".to_string(),
            "out:first".to_string(),
            Some(provider_extra("first-extra", "ROOT_EXTRA_SECRET_FIRST")),
            true,
        )));
        assert!(live_observations.contains(&(
            "second:call-repeat".to_string(),
            "out:second".to_string(),
            Some(provider_extra(
                "second-extra",
                "ROOT_EXTRA_SECRET_SECOND"
            )),
            false,
        )));
        let mut presentation_event_count = 0usize;
        let mut live_presentations = Vec::new();
        while let Some(Some(event)) = presentation_events.recv().now_or_never() {
            presentation_event_count += 1;
            let event_json =
                serde_json::to_string(&event.payload).expect("serialize presentation event");
            assert!(event_json.contains("\"execution_id\""));
            assert!(!event_json.contains("\"provider_extra\""));
            assert!(!event_json.contains("ROOT_EXTRA_SECRET_"));
            live_presentations.push(event.payload);
        }
        assert!(
            presentation_event_count >= 2,
            "settlement must publish terminal presentation events"
        );
        let live_terminals: Vec<_> = live_presentations
            .iter()
            .filter(|presentation| {
                presentation.call_id == "call-repeat"
                    && presentation.status == ToolPresentationStatus::Succeeded
            })
            .collect();
        assert_eq!(live_terminals.len(), 2);
        for presentation in &live_terminals {
            let suffix = presentation
                .result_header_suffix
                .as_deref()
                .expect("live terminal header suffix");
            let tag = suffix
                .strip_suffix(" suffix")
                .expect("live terminal suffix tag");
            let label = format!("{tag}-extra");
            let expected = format!("rendered[{tag}] call-repeat => out:{tag} [{label}]");
            assert_eq!(
                presentation.result_segments.as_slice(),
                &[ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: expected.clone(),
                    max_lines: NonZeroU16::new(8),
                }]
            );
            assert_eq!(
                presentation.hook_rewritten,
                tag == "first",
                "live terminal keeps the exact hook rewrite flag"
            );
        }
        let seen_requests = seen_requests.lock().unwrap().clone();
        assert!(!seen_requests.is_empty());
        for request in &seen_requests {
            assert!(!request.contains("\"provider_extra\""));
            assert!(!request.contains("ROOT_EXTRA_SECRET_"));
            assert!(!request.contains("CHILD_EXTRA_SECRET"));
            assert!(!request.contains("first-extra"));
            assert!(!request.contains("second-extra"));
        }

        probe.observations.lock().unwrap().clear();
        let live_page = harness
            .controller
            .list_tool_presentations(&session_id, None, 50)
            .await
            .expect("live tool list")
            .expect("tool presentations are supported");
        assert!(
            probe.observations.lock().unwrap().is_empty(),
            "list endpoints must not invoke provider callbacks"
        );
        let live_page_json = serde_json::to_string(&live_page).expect("serialize live page");
        assert!(!live_page_json.contains("\"provider_extra\""));
        assert!(!live_page_json.contains("ROOT_EXTRA_SECRET_"));
        assert_eq!(live_page.items.len(), 2);
        assert!(live_page.items.iter().all(|item| {
            item.call_id == "call-repeat"
                && item.content.is_none()
                && item.preview.is_none()
                && item.result_segments.is_empty()
                && item.result_header_suffix.is_none()
        }));
        assert_eq!(
            live_page
                .items
                .iter()
                .map(|item| item.hook_rewritten)
                .collect::<Vec<_>>(),
            vec![true, false]
        );
        let live_execution_ids: Vec<_> = live_page
            .items
            .iter()
            .map(|item| item.execution_id.clone())
            .collect();
        assert_ne!(live_execution_ids[0], live_execution_ids[1]);

        let root_history = store.messages(&session_id, &root_agent);
        let stored_tool_messages: Vec<_> = root_history
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(stored_tool_messages.len(), 2);
        for (message, (tag, label, secret, output)) in stored_tool_messages.iter().zip([
            ("first", "first-extra", "ROOT_EXTRA_SECRET_FIRST", "out:first"),
            (
                "second",
                "second-extra",
                "ROOT_EXTRA_SECRET_SECOND",
                "out:second",
            ),
        ]) {
            assert_eq!(message.content.as_str(), output);
            assert!(!message.content.contains(secret));
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("compact tool presentation metadata");
            assert_eq!(
                metadata
                    .get("hook_rewritten")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                tag == "first",
                "compact metadata retains the hook rewrite flag"
            );
            assert!(metadata.get("result_segments").is_none());
            assert!(metadata.get("result_header_suffix").is_none());
            assert_eq!(
                metadata.get("provider_extra"),
                Some(&serde_json::Value::Object(provider_extra(label, secret)))
            );
            assert_eq!(
                metadata.get("display_eligible"),
                Some(&serde_json::Value::Bool(true))
            );
            assert_eq!(
                metadata.get("display_id").and_then(serde_json::Value::as_str),
                Some("render_probe_stable")
            );
            assert!(metadata.get("content").is_none());
            assert!(metadata.get("preview").is_none());
            assert!(metadata.get("result_markdown").is_none());
            assert!(metadata.get("result_segments").is_none());
        }

        harness
            .controller
            .close_session(
                common::operation_context(),
                &session_id,
                "restore callback test".to_string(),
            )
            .await
            .expect("close live session before restore");
        probe.observations.lock().unwrap().clear();

        let replay = harness
            .controller
            .load_session_replay(&session_id, 0)
            .await
            .expect("load restored replay")
            .expect("replay is supported");
        let tool_positions: Vec<usize> = replay
            .root_messages
            .iter()
            .enumerate()
            .filter_map(|(index, message)| (message.role == Role::Tool).then_some(index))
            .collect();
        assert_eq!(replay.tool_results.keys().copied().collect::<Vec<_>>(), tool_positions);
        let first_replay = replay
            .tool_results
            .get(&tool_positions[0])
            .expect("first replay display");
        assert_eq!(
            first_replay.segments.as_slice(),
            &[ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "rendered[first] call-repeat => out:first [first-extra]".to_string(),
                max_lines: NonZeroU16::new(8),
            }]
        );
        assert_eq!(first_replay.header_suffix.as_deref(), Some("first suffix"));
        let second_replay = replay
            .tool_results
            .get(&tool_positions[1])
            .expect("second replay display");
        assert_eq!(
            second_replay.segments.as_slice(),
            &[ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "rendered[second] call-repeat => out:second [second-extra]".to_string(),
                max_lines: NonZeroU16::new(8),
            }]
        );
        assert_eq!(second_replay.header_suffix.as_deref(), Some("second suffix"));
        let replay_results_json =
            serde_json::to_string(&replay.tool_results).expect("serialize replay results");
        assert!(!replay_results_json.contains("\"provider_extra\""));
        assert!(!replay_results_json.contains("ROOT_EXTRA_SECRET_"));
        let replay_root_tool_messages: Vec<_> = replay
            .root_messages
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(replay_root_tool_messages.len(), 2);
        for (message, tag) in replay_root_tool_messages
            .iter()
            .zip(["first", "second"])
        {
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("sanitized replay keeps presentation metadata");
            assert!(
                metadata.get("provider_extra").is_none(),
                "frontend replay copy must redact private provider extra"
            );
            assert!(
                metadata.get("display_id").is_none(),
                "frontend replay copy must redact private provider ID"
            );
            assert!(
                metadata.get("display_eligible").is_none(),
                "frontend replay copy must redact private display eligibility"
            );
            assert_eq!(
                metadata
                    .get("hook_rewritten")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                tag == "first",
                "frontend replay copy retains the hook rewrite flag"
            );
            assert!(metadata.get("result_markdown").is_none());
            assert!(metadata.get("result_segments").is_none());
            assert!(metadata.get("result_header_suffix").is_none());
            assert!(metadata.get("execution_id").is_some());
            let message_json =
                serde_json::to_string(message).expect("serialize replay tool message");
            assert!(!message_json.contains("\"provider_extra\""));
            assert!(!message_json.contains("\"display_id\""));
            assert!(!message_json.contains("\"display_eligible\""));
            assert!(!message_json.contains("render_probe_stable"));
            assert!(!message_json.contains("ROOT_EXTRA_SECRET_"));
        }
        let replay_json = serde_json::to_string(&(&replay.root_messages, &replay.tool_results))
            .expect("serialize replay fields");
        assert!(!replay_json.contains("\"provider_extra\""));
        assert!(!replay_json.contains("\"display_id\""));
        assert!(!replay_json.contains("\"display_eligible\""));
        assert!(!replay_json.contains("render_probe_stable"));
        assert!(!replay_json.contains("ROOT_EXTRA_SECRET_"));
        let stored_after_replay = store.messages(&session_id, &root_agent);
        let stored_after_replay_tools: Vec<_> = stored_after_replay
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(stored_after_replay_tools.len(), 2);
        for (message, secret) in stored_after_replay_tools
            .iter()
            .zip(["ROOT_EXTRA_SECRET_FIRST", "ROOT_EXTRA_SECRET_SECOND"])
        {
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("stored history keeps presentation metadata");
            assert_eq!(
                metadata.get("display_eligible"),
                Some(&serde_json::Value::Bool(true))
            );
            assert_eq!(
                metadata.get("display_id").and_then(serde_json::Value::as_str),
                Some("render_probe_stable")
            );
            assert!(
                metadata
                    .get("provider_extra")
                    .and_then(|extra| extra.get("wire_secret"))
                    .and_then(serde_json::Value::as_str)
                    == Some(secret),
                "replay redaction must preserve stored history"
            );
        }
        let replay_observations = probe.observations.lock().unwrap().clone();
        assert_eq!(
            replay_observations.len(),
            2,
            "replay must invoke one callback per invocation"
        );
        assert!(replay_observations.contains(&(
            "first:call-repeat".to_string(),
            "out:first".to_string(),
            Some(provider_extra("first-extra", "ROOT_EXTRA_SECRET_FIRST")),
            true,
        )));
        assert!(replay_observations.contains(&(
            "second:call-repeat".to_string(),
            "out:second".to_string(),
            Some(provider_extra(
                "second-extra",
                "ROOT_EXTRA_SECRET_SECOND"
            )),
            false,
        )));

        harness
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("reattach restored session");
        probe.observations.lock().unwrap().clear();
        let restored_page = harness
            .controller
            .list_tool_presentations(&session_id, None, 50)
            .await
            .expect("restored tool list")
            .expect("tool presentations are supported");
        assert!(
            probe.observations.lock().unwrap().is_empty(),
            "restored list endpoints must not invoke provider callbacks"
        );
        let restored_execution_ids: Vec<_> = restored_page
            .items
            .iter()
            .map(|item| item.execution_id.clone())
            .collect();
        assert_eq!(restored_execution_ids, live_execution_ids);
        assert!(restored_page.items.iter().all(|item| {
            item.call_id == "call-repeat"
                && item.content.is_none()
                && item.preview.is_none()
                && item.result_segments.is_empty()
                && item.result_header_suffix.is_none()
        }));
        assert_eq!(
            restored_page
                .items
                .iter()
                .map(|item| item.hook_rewritten)
                .collect::<Vec<_>>(),
            vec![true, false]
        );

        let restored_page_json =
            serde_json::to_string(&restored_page).expect("serialize restored page");
        assert!(!restored_page_json.contains("\"provider_extra\""));
        assert!(!restored_page_json.contains("ROOT_EXTRA_SECRET_"));

        probe.observations.lock().unwrap().clear();
        for (execution_id, (tag, label, secret, output)) in restored_execution_ids
            .iter()
            .zip([
                (
                    "first",
                    "first-extra",
                    "ROOT_EXTRA_SECRET_FIRST",
                    "out:first",
                ),
                (
                    "second",
                    "second-extra",
                    "ROOT_EXTRA_SECRET_SECOND",
                    "out:second",
                ),
            ])
        {
            probe.observations.lock().unwrap().clear();
            let detail = harness
                .controller
                .view_tool_presentation(&session_id, execution_id, 0, 4096)
                .await
                .expect("restored detail")
                .expect("tool detail is supported");
            let observations = probe.observations.lock().unwrap().clone();
            assert_eq!(
                observations.len(),
                1,
                "detail renders only its requested invocation"
            );
            assert_eq!(
                observations[0],
                (
                    format!("{tag}:call-repeat"),
                    output.to_string(),
                    Some(provider_extra(label, secret)),
                    tag == "first",
                )
            );
            assert_eq!(detail.presentation.call_id, "call-repeat");
            assert_eq!(detail.presentation.content.as_deref(), Some(output));
            let expected = format!("rendered[{tag}] call-repeat => {output} [{label}]");
            assert_eq!(
                detail.presentation.result_segments.as_slice(),
                &[ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: expected,
                    max_lines: NonZeroU16::new(8),
                }]
            );
            let expected_suffix = format!("{tag} suffix");
            assert_eq!(
                detail.presentation.result_header_suffix.as_deref(),
                Some(expected_suffix.as_str())
            );
            assert_eq!(
                detail.presentation.hook_rewritten,
                tag == "first",
                "detail retains the hook rewrite flag"
            );
            let detail_json = serde_json::to_string(&detail).expect("serialize restored detail");
            assert!(!detail_json.contains("\"provider_extra\""));
            assert!(!detail_json.contains("ROOT_EXTRA_SECRET_"));
        }

        probe.observations.lock().unwrap().clear();
        let child_view = harness
            .controller
            .inspect_subagent(&session_id, &child_agent)
            .await
            .expect("child inspection")
            .expect("registered child");
        let child_observations = probe.observations.lock().unwrap().clone();
        assert_eq!(
            child_observations.len(),
            1,
            "only the matching stable provider ID may invoke the callback"
        );
        assert!(child_observations.iter().any(
            |(call, output, extra, hook_rewritten)| {
                call == "child-first:child-repeat"
                    && output == "out:child-first"
                    && extra.as_ref() == Some(&child_extra)
                    && *hook_rewritten
            }
        ));
        let child_json = serde_json::to_string(&child_view).expect("serialize child view");
        assert!(!child_json.contains("\"provider_extra\""));
        assert!(!child_json.contains("\"display_id\""));
        assert!(!child_json.contains("\"display_eligible\""));
        assert!(!child_json.contains("CHILD_EXTRA_SECRET"));
        assert!(!child_json.contains("MISMATCH_EXTRA_SECRET"));
        let child_tool = child_view
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Tool && message.content == "out:child-first"
            })
            .expect("child tool message projection");
        let child_presentation = child_tool
            .presentation
            .as_ref()
            .expect("child tool presentation");
        assert_eq!(
            child_presentation.result_segments.as_slice(),
            &[ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "rendered[child-first] child-repeat => out:child-first [child-extra]".to_string(),
                max_lines: NonZeroU16::new(8),
            }]
        );
        assert_eq!(
            child_presentation.result_header_suffix.as_deref(),
            Some("child-first suffix")
        );
        assert!(child_presentation.hook_rewritten);
        let mismatch_child_tool = child_view
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Tool && message.content == "out:child-mismatch"
            })
            .expect("mismatched child tool projection");
        let mismatch_presentation = mismatch_child_tool
            .presentation
            .as_ref()
            .expect("mismatched child tool presentation");
        assert!(mismatch_presentation.result_segments.is_empty());
        assert_eq!(mismatch_presentation.result_header_suffix, None);
        assert!(!mismatch_presentation.hook_rewritten);

        let reservation = reservation_slot
            .lock()
            .unwrap()
            .clone()
            .expect("probe reservation");
        harness
            .tools
            .set_visibility(&reservation, ToolVisibility::Hidden)
            .expect("hide probe tool");
        probe.observations.lock().unwrap().clear();
        let fallback_replay = harness
            .controller
            .load_session_replay(&session_id, 0)
            .await
            .expect("load replay without visible provider")
            .expect("replay is supported");
        assert!(fallback_replay.tool_results.is_empty());
        let fallback_detail = harness
            .controller
            .view_tool_presentation(&session_id, &restored_execution_ids[0], 0, 4096)
            .await
            .expect("restored detail without visible provider")
            .expect("tool detail is supported");
        assert_eq!(fallback_detail.presentation.content.as_deref(), Some("out:first"));
        assert!(fallback_detail.presentation.result_segments.is_empty());
        assert_eq!(fallback_detail.presentation.result_header_suffix, None);
        assert!(
            fallback_detail.presentation.hook_rewritten,
            "detail keeps the rewrite flag without a provider"
        );
        let fallback_child = harness
            .controller
            .inspect_subagent(&session_id, &child_agent)
            .await
            .expect("child inspection without visible provider")
            .expect("registered child");
        let fallback_child_tool = fallback_child
            .messages
            .iter()
            .find(|message| {
                message.role == Role::Tool && message.content == "out:child-first"
            })
            .expect("child tool message projection without visible provider");
        let fallback_child_presentation = fallback_child_tool
            .presentation
            .as_ref()
            .expect("child tool presentation without visible provider");
        assert!(fallback_child_presentation.result_segments.is_empty());
        assert_eq!(fallback_child_presentation.result_header_suffix, None);
        assert!(
            fallback_child_presentation.hook_rewritten,
            "child inspection keeps the rewrite flag without a provider"
        );
        assert!(
            probe.observations.lock().unwrap().is_empty(),
            "unavailable providers must not be invoked"
        );
        assert_eq!(probe.execute_calls.load(Ordering::SeqCst), 0);
        harness.stop().await;

        // A deleted/missing provider is distinct from a hidden one: a fresh runtime with no
        // render_probe registration must preserve stored headers, summaries and allowed
        // canonical bodies across replay, child inspection and authorized detail without
        // synthesizing a callback frame or re-executing the tool.
        let restarted_provider = FakeProvider::new("fake", responder);
        let restarted_executor = Arc::new(ProviderBindingExecutor);
        let restarted = Harness::start(&config, {
            let provider = Arc::clone(&restarted_provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&restarted_executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        assert!(
            restarted.tools.get("render_probe").is_none(),
            "restarted runtime must not register the deleted tool provider"
        );
        let attached = restarted
            .controller
            .attach_session(common::operation_context(), &session_id)
            .await
            .expect("attach session without deleted provider")
            .outcome;
        assert_eq!(attached.session_id, session_id);

        let deleted_replay = restarted
            .controller
            .load_session_replay(&session_id, 0)
            .await
            .expect("load replay without deleted provider")
            .expect("replay is supported");
        assert!(
            deleted_replay.tool_results.is_empty(),
            "missing provider must not synthesize a callback frame"
        );
        let deleted_replay_tools: Vec<_> = deleted_replay
            .root_messages
            .iter()
            .filter(|message| message.role == Role::Tool)
            .collect();
        assert_eq!(deleted_replay_tools.len(), 2);
        for (message, (tag, output)) in deleted_replay_tools
            .iter()
            .zip([("first", "out:first"), ("second", "out:second")])
        {
            assert_eq!(message.content, output);
            let metadata = message
                .extra
                .get(TOOL_PRESENTATION_KEY)
                .expect("replay metadata without provider");
            assert_eq!(
                metadata.get("title").and_then(serde_json::Value::as_str),
                Some("render_probe")
            );
            assert_eq!(
                metadata.get("summary").and_then(serde_json::Value::as_str),
                Some("succeeded")
            );
            assert_eq!(
                metadata.get("status").and_then(serde_json::Value::as_str),
                Some("succeeded")
            );
            assert_eq!(
                metadata
                    .get("hook_rewritten")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                tag == "first"
            );
            assert!(metadata.get("provider_extra").is_none());
            assert!(metadata.get("display_id").is_none());
            assert!(metadata.get("display_eligible").is_none());
        }
        let deleted_replay_rows =
            ToolPresentation::history(&session_id, &deleted_replay.root_messages);
        assert_eq!(deleted_replay_rows.len(), 2);
        for (row, (tag, output)) in deleted_replay_rows
            .iter()
            .zip([("first", "out:first"), ("second", "out:second")])
        {
            assert_eq!(row.title, "render_probe");
            assert_eq!(row.summary, "succeeded");
            assert_eq!(row.status, ToolPresentationStatus::Succeeded);
            assert_eq!(row.content.as_deref(), Some(output));
            assert_eq!(row.hook_rewritten, tag == "first");
            assert!(row.result_segments.is_empty());
            assert!(row.result_header_suffix.is_none());
        }

        let deleted_page = restarted
            .controller
            .list_tool_presentations(&session_id, None, 50)
            .await
            .expect("tool list without deleted provider")
            .expect("tool presentations are supported");
        assert_eq!(
            deleted_page
                .items
                .iter()
                .map(|item| item.execution_id.clone())
                .collect::<Vec<_>>(),
            restored_execution_ids
        );
        for (item, tag) in deleted_page
            .items
            .iter()
            .zip(["first", "second"])
        {
            assert_eq!(item.call_id, "call-repeat");
            assert_eq!(item.name, "render_probe");
            assert_eq!(item.title, "render_probe");
            assert_eq!(item.summary, "succeeded");
            assert_eq!(item.status, ToolPresentationStatus::Succeeded);
            assert_eq!(item.hook_rewritten, tag == "first");
            assert!(item.content.is_none());
            assert!(item.preview.is_none());
            assert!(item.result_segments.is_empty());
            assert!(item.result_header_suffix.is_none());
        }
        let deleted_page_json =
            serde_json::to_string(&deleted_page).expect("serialize deleted provider page");
        assert!(!deleted_page_json.contains("\"provider_extra\""));
        assert!(!deleted_page_json.contains("ROOT_EXTRA_SECRET_"));

        for (execution_id, (tag, output)) in restored_execution_ids
            .iter()
            .zip([("first", "out:first"), ("second", "out:second")])
        {
            let detail = restarted
                .controller
                .view_tool_presentation(&session_id, execution_id, 0, 4096)
                .await
                .expect("tool detail without deleted provider")
                .expect("tool detail is supported");
            assert_eq!(&detail.presentation.execution_id, execution_id);
            assert_eq!(detail.presentation.call_id, "call-repeat");
            assert_eq!(detail.presentation.name, "render_probe");
            assert_eq!(detail.presentation.title, "render_probe");
            assert_eq!(detail.presentation.summary, "succeeded");
            assert_eq!(
                detail.presentation.status,
                ToolPresentationStatus::Succeeded
            );
            assert_eq!(detail.presentation.content.as_deref(), Some(output));
            assert_eq!(detail.presentation.hook_rewritten, tag == "first");
            assert_eq!(detail.next_offset_chars, None);
            assert!(detail.presentation.result_segments.is_empty());
            assert!(detail.presentation.result_header_suffix.is_none());
            let detail_json =
                serde_json::to_string(&detail).expect("serialize deleted provider detail");
            assert!(!detail_json.contains("\"provider_extra\""));
            assert!(!detail_json.contains("ROOT_EXTRA_SECRET_"));
        }

        let deleted_child = restarted
            .controller
            .inspect_subagent(&session_id, &child_agent)
            .await
            .expect("child inspection without deleted provider")
            .expect("registered child");
        for (output, hook_rewritten) in [
            ("out:child-first", true),
            ("out:child-mismatch", false),
        ] {
            let child_tool = deleted_child
                .messages
                .iter()
                .find(|message| message.role == Role::Tool && message.content == output)
                .unwrap_or_else(|| {
                    panic!("child tool message projection without deleted provider: {output}")
                });
            assert_eq!(child_tool.content, output);
            let presentation = child_tool
                .presentation
                .as_ref()
                .expect("child tool presentation without deleted provider");
            assert_eq!(presentation.title, "render_probe");
            assert_eq!(presentation.summary, "succeeded");
            assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
            assert_eq!(presentation.content.as_deref(), Some(output));
            assert_eq!(presentation.hook_rewritten, hook_rewritten);
            assert!(presentation.result_segments.is_empty());
            assert!(presentation.result_header_suffix.is_none());
        }
        let deleted_child_json =
            serde_json::to_string(&deleted_child).expect("serialize deleted provider child");
        assert!(!deleted_child_json.contains("\"provider_extra\""));
        assert!(!deleted_child_json.contains("\"display_id\""));
        assert!(!deleted_child_json.contains("CHILD_EXTRA_SECRET"));
        assert!(!deleted_child_json.contains("MISMATCH_EXTRA_SECRET"));
        assert!(
            probe.observations.lock().unwrap().is_empty(),
            "deleted providers must not be invoked"
        );
        assert_eq!(probe.execute_calls.load(Ordering::SeqCst), 0);
        restarted.stop().await;
    })
    .await;
}

struct PresentedFailedResumeExecutor;

fn resume_status_label(status: TurnCompletionStatus) -> &'static str {
    match status {
        TurnCompletionStatus::Completed => "completed",
        TurnCompletionStatus::ShortCircuited => "short_circuited",
        TurnCompletionStatus::Cancelled => "cancelled",
        TurnCompletionStatus::Failed => "failed",
        TurnCompletionStatus::MaxIterationsReached => "max_iterations_reached",
    }
}

#[async_trait]
impl ToolExecutor for PresentedFailedResumeExecutor {
    async fn execute_batch(
        &self,
        _scope: &Scope,
        _batch_id: String,
        _calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>> {
        Err(CoreError::Config(
            "resume presentation executor requires presented dispatch".to_string(),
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
        let mut results = Vec::with_capacity(calls.len());
        for (call, presentation) in calls.into_iter().zip(presentations) {
            presentation.configure(ToolPresentationHints {
                mode: ToolPresentationMode::Reference,
                title: None,
                target: None,
                summary: None,
            });
            let agent_id = call
                .arguments
                .get("agent_id")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string();
            let task = call
                .arguments
                .get("task")
                .and_then(|value| value.as_str())
                .map(str::to_string);
            let resume = SubagentResume {
                agent_id: AgentId::new(agent_id),
                task,
                allow_builtin: false,
                allow_custom: false,
            };
            let result = match spawner
                .resume_subagent_presented(scope, None, resume, presentation.clone())
                .await
            {
                Ok(child) => {
                    presentation.add_child(child.child_agent_id.clone());
                    ToolCallResult { call_id: call.id,
                    name: call.name,
                    output: format!(
                        "child agent id: {}\nsubagent status: {}\n{}",
                        child.child_agent_id.0,
                        resume_status_label(child.status),
                        child.output
                    ),
                    is_error: false, truncated: false, images: Vec::new(),  }
                }
                Err(error) => ToolCallResult { call_id: call.id,
                name: call.name,
                output: error.to_string(),
                is_error: true, truncated: false, images: Vec::new(),  },
            };
            results.push(result);
        }
        Ok(results)
    }
}

#[tokio::test]
async fn failed_reference_resume_diagnostic_survives_settlement_and_replay() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            stream_responses: false,
            ..AgentRuntimeConfig::default()
        };
        let existing_child = AgentId::new("existing-child");
        let mistyped_id = "existing-child-typo".to_string();
        let responder: Respond = Arc::new(|scope: Scope, request: LlmRequest, _index: usize| {
            Box::pin(async move {
                let context = agent_context(&scope);
                if context.depth > 0 {
                    return Ok(common::text_response("child resumed done"));
                }
                match request.messages.last() {
                    Some(message) if message.role == Role::Tool => {
                        Ok(common::text_response("parent ack"))
                    }
                    Some(message) if message.content == "resume-wrong" => {
                        Ok(common::tool_response(
                            "issue mistyped resume",
                            vec![common::tool_call(
                                "resume-wrong-1",
                                "resume_subagent",
                                &[
                                    ("agent_id", serde_json::json!("existing-child-typo")),
                                    ("task", serde_json::json!("continue wrong")),
                                ],
                            )],
                        ))
                    }
                    Some(message) if message.content == "resume-right" => {
                        Ok(common::tool_response(
                            "issue correct resume",
                            vec![common::tool_call(
                                "resume-right-1",
                                "resume_subagent",
                                &[
                                    ("agent_id", serde_json::json!("existing-child")),
                                    ("task", serde_json::json!("continue right")),
                                ],
                            )],
                        ))
                    }
                    _ => Ok(common::text_response("unexpected parent input")),
                }
            })
        });
        let store = MemoryStore::new();
        let provider = FakeProvider::new("fake", Arc::clone(&responder));
        let executor = Arc::new(PresentedFailedResumeExecutor);
        let harness = Harness::start(&config, {
            let provider = Arc::clone(&provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let session = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        store.seed_child_conversation(
            &session.session_id,
            ChildConversation {
                child_agent_id: existing_child.clone(),
                parent_agent_id: root_agent.clone(),
                role: None,
                title: Some("Original child".to_string()),
                context_mode: ContextMode::Isolated,
                created_at: Some(1),
                resumed_at: None,
            },
        );
        store.seed_direct_child_recovery(
            &session.session_id,
            &existing_child,
            &root_agent,
            None,
            ContextMode::Isolated,
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut presentations = harness.subscribe(&topics::TOOL_PRESENTATION_COMPLETED);
        harness
            .submit(&session.session_id, "failed-resume-turn", "resume-wrong")
            .await;
        let done = Harness::next_completion(
            &mut completed,
            &TurnId::new("failed-resume-turn"),
        )
        .await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);

        let terminal = ready_payloads(&mut presentations);
        let failed = terminal
            .iter()
            .find(|presentation| presentation.call_id == "resume-wrong-1")
            .expect("failed reference terminal event");
        assert_eq!(failed.mode, ToolPresentationMode::Reference);
        assert_eq!(failed.status, ToolPresentationStatus::Failed);
        assert!(!failed.summary.trim().is_empty());
        assert_ne!(failed.summary, "failed");
        assert!(!failed.summary.chars().any(|character| character.is_control()));
        assert!(
            failed.summary.contains(mistyped_id.as_str()),
            "terminal reason must identify the supplied child ID: {:?}",
            failed.summary
        );
        assert!(failed.content.is_none(), "failed reference events stay body-free");
        assert!(failed.references.is_empty(), "failed lookup has no typed child link");
        let terminal_summary = failed.summary.clone();
        let failed_execution_id = failed.execution_id.clone();

        let stored = store.messages(&session.session_id, &root_agent);
        let failed_message = stored
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("resume-wrong-1")
            })
            .expect("failed resume message persisted");
        let error_output = failed_message.content.clone();
        assert!(error_output.contains(mistyped_id.as_str()), "{error_output}");
        assert!(
            error_output.to_ascii_lowercase().contains("session"),
            "diagnostic must report the lookup scope: {error_output}"
        );
        let metadata = failed_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("presentation metadata persisted");
        assert_eq!(
            metadata.get("summary").and_then(serde_json::Value::as_str),
            Some(terminal_summary.as_str())
        );
        assert!(metadata.get("content").is_none());
        assert!(metadata.get("output").is_none());
        assert!(metadata.get("error").is_none());

        let page = harness
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("settled tool list")
            .expect("tool presentations are supported");
        let row = page
            .items
            .iter()
            .find(|row| row.execution_id == failed_execution_id)
            .expect("failed reference row");
        assert_eq!(row.status, ToolPresentationStatus::Failed);
        assert_eq!(row.mode, ToolPresentationMode::Reference);
        assert_eq!(row.summary, terminal_summary);
        assert!(row.content.is_none());
        assert!(row.references.is_empty());

        let first_page = harness
            .controller
            .view_tool_presentation(&session.session_id, &failed_execution_id, 0, 16)
            .await
            .expect("failed reference paged detail")
            .expect("tool detail is supported");
        assert_eq!(first_page.presentation.summary, terminal_summary);
        let first_content = first_page
            .presentation
            .content
            .clone()
            .expect("failed reference detail content");
        assert!(!first_content.is_empty());
        assert!(error_output.starts_with(&first_content));
        assert_eq!(first_page.next_offset_chars, Some(first_content.chars().count()));
        let full_detail = harness
            .controller
            .view_tool_presentation(&session.session_id, &failed_execution_id, 0, 16_384)
            .await
            .expect("failed reference full detail")
            .expect("tool detail is supported");
        assert_eq!(full_detail.presentation.summary, terminal_summary);
        assert_eq!(
            full_detail.presentation.content.as_deref(),
            Some(error_output.as_str())
        );
        assert_eq!(full_detail.next_offset_chars, None);

        let mut legacy_stored = store.messages(&session.session_id, &root_agent);
        let legacy_message = legacy_stored
            .iter_mut()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("resume-wrong-1")
            })
            .expect("stored failed resume message");
        let legacy_metadata = legacy_message
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(serde_json::Value::as_object_mut)
            .expect("stored presentation metadata");
        legacy_metadata.insert("summary".to_string(), serde_json::json!("failed"));
        legacy_metadata.remove("failure_reason_trusted");
        store.seed_messages(&session.session_id, &root_agent, legacy_stored);
        harness.stop().await;

        let restarted_provider = FakeProvider::new("fake", Arc::clone(&responder));
        let restarted_executor = Arc::new(PresentedFailedResumeExecutor);
        let restarted = Harness::start(&config, {
            let provider = Arc::clone(&restarted_provider);
            let store = Arc::clone(&store);
            let executor = Arc::clone(&restarted_executor);
            move |root, providers, _tools| {
                providers.declare_provider(as_provider(provider));
                root.register_service::<dyn SessionStore>(as_store(store))
                    .unwrap();
                let executor: Arc<dyn ToolExecutor> = executor;
                root.register_service::<dyn ToolExecutor>(executor).unwrap();
            }
        })
        .await;
        let attached = restarted
            .controller
            .attach_session(common::operation_context(), &session.session_id)
            .await
            .expect("attach restarted session")
            .outcome;
        assert_eq!(attached.session_id, session.session_id);

        let replay = restarted
            .controller
            .load_session_replay(&session.session_id, 0)
            .await
            .expect("load replay after restart")
            .expect("replay is supported");
        let replay_message = replay
            .root_messages
            .iter()
            .find(|message| {
                message.role == Role::Tool
                    && message.tool_call_id.as_deref() == Some("resume-wrong-1")
            })
            .expect("failed resume in replay messages");
        assert_eq!(replay_message.content, error_output);
        let replay_rows = ToolPresentation::history(&session.session_id, &replay.root_messages);
        let replay_row = replay_rows
            .iter()
            .find(|row| row.execution_id == failed_execution_id)
            .expect("failed reference row in replay projection");
        assert_eq!(replay_row.status, ToolPresentationStatus::Failed);
        assert_eq!(replay_row.mode, ToolPresentationMode::Reference);
        assert_eq!(
            replay_row.summary, terminal_summary,
            "replay must re-derive the reason from the canonical error"
        );
        assert_eq!(
            replay_row.content.as_deref(),
            Some(error_output.as_str()),
            "replay keeps the failed reference error detail"
        );

        let restored_page = restarted
            .controller
            .list_tool_presentations(&session.session_id, None, 50)
            .await
            .expect("restored tool list")
            .expect("tool presentations are supported");
        let restored_row = restored_page
            .items
            .iter()
            .find(|row| row.execution_id == failed_execution_id)
            .expect("restored failed reference row");
        assert_eq!(restored_row.summary, terminal_summary);
        assert!(restored_row.content.is_none());
        let restored_detail = restarted
            .controller
            .view_tool_presentation(&session.session_id, &failed_execution_id, 0, 16_384)
            .await
            .expect("restored failed reference detail")
            .expect("tool detail is supported");
        assert_eq!(restored_detail.presentation.summary, terminal_summary);
        assert_eq!(
            restored_detail.presentation.content.as_deref(),
            Some(error_output.as_str())
        );

        let mut resumed_completed = restarted.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut resumed_presentations =
            restarted.subscribe(&topics::TOOL_PRESENTATION_COMPLETED);
        restarted
            .submit(&session.session_id, "resume-success-turn", "resume-right")
            .await;
        let succeeded = Harness::next_completion(
            &mut resumed_completed,
            &TurnId::new("resume-success-turn"),
        )
        .await;
        assert_eq!(succeeded.status, TurnCompletionStatus::Completed);
        let resumed_terminal = ready_payloads(&mut resumed_presentations);
        let success = resumed_terminal
            .iter()
            .find(|presentation| presentation.call_id == "resume-right-1")
            .expect("successful resume presentation");
        assert_eq!(success.mode, ToolPresentationMode::Reference);
        assert_eq!(success.status, ToolPresentationStatus::Succeeded);
        assert_eq!(success.summary, "succeeded");
        assert!(success.content.is_none());
        assert_eq!(
            success.references,
            vec![ToolReference::Subagent {
                child_agent_id: existing_child.clone()
            }]
        );
        let child_history = store.messages(&session.session_id, &existing_child);
        assert!(
            child_history
                .iter()
                .any(|message| message.role == Role::Assistant
                    && message.content == "child resumed done"),
            "the original child must still resume successfully"
        );
        restarted.stop().await;
    })
    .await;
}
