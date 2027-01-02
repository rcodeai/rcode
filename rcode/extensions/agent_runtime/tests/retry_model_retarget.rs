//! `AGT-ACC-54`, `AGT-API-04/05`, `PROTO-API-06`: root explicit model-switch retry retarget.

mod common;

use common::{
    as_provider, as_store, config_document, text_response, wait_until, within, FakeProvider, Gate,
    Harness, MemoryStore, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreResult, Scope};
use rcode_protocol::{
    AgentId, AgentModelSettings, AgentRecovery, AgentRetryBlockReason, ModelFieldPatch, ModelSpec,
    SessionModelConfig, SessionModelPatch, SessionStore, TurnCompletionStatus, TurnId,
};
use std::collections::BTreeMap;
use std::sync::Arc;

fn model(provider: &str, name: &str) -> ModelSpec {
    ModelSpec::parse(&format!("{provider}/{name}:default")).expect("valid model spec")
}

fn root_agent_id(session_id: &rcode_protocol::SessionId) -> AgentId {
    AgentId::new(format!("{}.agent-0", session_id.0))
}

fn primary_patch(primary: ModelSpec, fallbacks: Vec<ModelSpec>) -> SessionModelPatch {
    SessionModelPatch {
        primary: ModelFieldPatch::Set(primary),
        fallbacks: ModelFieldPatch::Set(fallbacks),
    }
}

fn hanging_first_then_ok(first_entered: Gate, label: &'static str) -> Respond {
    Arc::new(
        move |_scope: Scope,
              _request: rcode_protocol::LlmRequest,
              index: usize|
              -> BoxFuture<'static, CoreResult<rcode_protocol::LlmResponse>> {
            let entered = first_entered.clone();
            let _ = (index, label);
            Box::pin(async move {
                entered.open();
                std::future::pending::<()>().await;
                Ok(text_response("unreachable"))
            })
        },
    )
}

fn ok_responder(label: &'static str) -> Respond {
    Arc::new(
        move |_scope: Scope,
              _request: rcode_protocol::LlmRequest,
              _index: usize|
              -> BoxFuture<'static, CoreResult<rcode_protocol::LlmResponse>> {
            Box::pin(async move { Ok(text_response(label)) })
        },
    )
}

/// Runs an initial turn on model A, cancels its in-flight provider call, and returns the
/// persisted root recovery record once the turn lease has been released.
async fn interrupt_initial_turn(
    harness: &Harness,
    store: &Arc<MemoryStore>,
    session_id: &rcode_protocol::SessionId,
    entered: Gate,
) -> AgentRecovery {
    let controller = Arc::clone(&harness.controller);
    let sid = session_id.clone();
    let turn_id = TurnId::new(format!("initial-{}", session_id.0));
    let first_turn = turn_id.clone();
    let first = tokio::spawn(async move {
        controller
            .submit_turn_and_wait(
                common::operation_context(),
                &sid,
                first_turn,
                "please".to_string(),
                Vec::new(),
                "test".to_string(),
                None,
            )
            .await
    });
    within(entered.wait()).await;
    let cancelled = within(harness.controller.cancel_turn(
        common::operation_context(),
        session_id,
        Some(&turn_id),
    ))
    .await
    .expect("cancel initial turn");
    assert!(cancelled.outcome.accepted, "initial turn was not cancelled");
    let outcome = within(first)
        .await
        .expect("initial turn join")
        .expect("initial turn result");
    assert_eq!(outcome.outcome.turn.status, TurnCompletionStatus::Cancelled);
    wait_until(|| store.active_lease_count() == 0).await;
    read_root_recovery(store, session_id).await
}

async fn read_root_recovery(
    store: &Arc<MemoryStore>,
    session_id: &rcode_protocol::SessionId,
) -> AgentRecovery {
    let lease = store
        .lease_session(session_id)
        .await
        .expect("lease session to read recovery");
    let record = lease
        .load_agent_recovery(&root_agent_id(session_id))
        .await
        .expect("load root recovery")
        .expect("root recovery record present");
    lease.release().await.expect("release recovery lease");
    record
}

async fn store_root_recovery(
    store: &Arc<MemoryStore>,
    session_id: &rcode_protocol::SessionId,
    record: &AgentRecovery,
) {
    let lease = store
        .lease_session(session_id)
        .await
        .expect("lease session to seed recovery");
    assert!(
        lease
            .store_agent_recovery(&root_agent_id(session_id), record)
            .await
            .expect("store seeded recovery"),
        "store must support recovery replacement"
    );
    lease.release().await.expect("release seeding lease");
    wait_until(|| store.active_lease_count() == 0).await;
}

/// Exhausts the input-free budget through cancelled retry attempts.
async fn exhaust_root_budget(
    harness: &Harness,
    store: &Arc<MemoryStore>,
    provider: &Arc<FakeProvider>,
    session_id: &rcode_protocol::SessionId,
) -> AgentRecovery {
    let initial = read_root_recovery(store, session_id).await;
    for attempt in 0..initial.retry.remaining_budget {
        let controller = Arc::clone(&harness.controller);
        let sid = session_id.clone();
        let turn_id = TurnId::new(format!("exhaust-{attempt}-{}", session_id.0));
        let task_id = turn_id.clone();
        let calls = provider.call_count();
        let task = tokio::spawn(async move {
            controller.retry_turn(common::operation_context(), &sid, task_id, "test".to_string()).await
        });
        wait_until(|| provider.call_count() > calls).await;
        assert!(harness.controller.cancel_turn(common::operation_context(), session_id, Some(&turn_id))
            .await.expect("cancel retry").outcome.accepted);
        let result = within(task).await.expect("retry join").expect("retry admitted");
        assert_eq!(result.outcome.status, TurnCompletionStatus::Cancelled);
        wait_until(|| store.active_lease_count() == 0).await;
    }
    let record = read_root_recovery(store, session_id).await;
    assert_eq!(record.retry.remaining_budget, 0);
    assert_eq!(record.retry.block_reason, Some(AgentRetryBlockReason::BudgetExhausted));
    record
}

async fn retry(
    harness: &Harness,
    session_id: &rcode_protocol::SessionId,
    label: &str,
) -> CoreResult<rcode_protocol::OperationResult<rcode_protocol::TurnCompletedEvent>> {
    within(harness.controller.retry_turn(
        common::operation_context(),
        session_id,
        TurnId::new(format!("retry-{label}-{}", session_id.0)),
        "test".to_string(),
    ))
    .await
}

/// Positive retarget for both `patch_session_model` and `update_session_metadata` entries:
/// dispatches the new ordered candidates and refreshes budget from frozen `max_retries` once.
#[tokio::test]
async fn exhausted_retry_retargets_new_model_candidates_via_patch_and_metadata_update() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "prov-a".to_string(),
            default_model: "model-a".to_string(),
            max_retries: 2,
            request_timeout_ms: 4_321,
            ..AgentRuntimeConfig::default()
        };
        for use_patch in [true, false] {
            let a_gate = Gate::new();
            let provider_a = FakeProvider::new("prov-a", hanging_first_then_ok(a_gate.clone(), "old-a-retry"));
            let provider_b = FakeProvider::new("prov-b", ok_responder("answer-from-b"));
            let provider_b_fb = FakeProvider::new("prov-b-fb", ok_responder("answer-from-b-fb"));
            let (pa, pb, pfb) = (Arc::clone(&provider_a), Arc::clone(&provider_b), Arc::clone(&provider_b_fb));
            let store = MemoryStore::new();
            let store_service = Arc::clone(&store);
            let harness = Harness::start(&config, move |root, plugin, _tools| {
                plugin.declare_provider(as_provider(pa));
                plugin.declare_provider(as_provider(pb));
                plugin.declare_provider(as_provider(pfb));
                root.register_service::<dyn SessionStore>(as_store(store_service))
                    .unwrap();
            })
            .await;

            let session = harness.create_session().await;
            let model_b = model("prov-b", "model-b");
            let model_b_fb = model("prov-b-fb", "model-b-fallback");
            let frozen = interrupt_initial_turn(&harness, &store, &session.session_id, a_gate).await;
            let initial_explicit = SessionModelConfig::from_metadata(&session.metadata).unwrap();
            assert_eq!(
                frozen.explicit_model_snapshot.as_ref(),
                Some(&initial_explicit),
                "fresh root capture must persist the explicit model snapshot"
            );
            let exhausted = exhaust_root_budget(&harness, &store, &provider_a, &session.session_id).await;
            assert_eq!(exhausted.retry.block_reason, Some(AgentRetryBlockReason::BudgetExhausted));

            let committed_meta = if use_patch {
                harness
                    .controller
                    .patch_session_model(
                        common::operation_context(),
                        &session.session_id,
                        primary_patch(model_b.clone(), vec![model_b_fb.clone()]),
                    )
                    .await
                    .expect("patch session model to B")
                    .outcome
                    .meta
            } else {
                let mut update = BTreeMap::new();
                update.insert("model".to_string(), Some(model_b.to_string()));
                update.insert("model_fallbacks".to_string(), Some(model_b_fb.to_string()));
                harness
                    .controller
                    .update_session_metadata(
                        common::operation_context(),
                        &session.session_id,
                        update,
                    )
                    .await
                    .expect("metadata update session model to B")
                    .outcome
            };
            let expected_explicit = SessionModelConfig::from_metadata(&committed_meta.metadata)
                .expect("committed explicit model config");
            assert_eq!(expected_explicit.primary, Some(model_b.clone()));
            assert_eq!(expected_explicit.fallbacks, vec![model_b_fb.clone()]);

            let history_before = harness
                .controller
                .load_session_messages(&session.session_id)
                .await
                .expect("history before retarget");
            let retried = retry(&harness, &session.session_id, "positive")
                .await
                .expect("retargeted retry after exhausted budget must be admitted");
            assert_eq!(retried.outcome.status, TurnCompletionStatus::Completed);
            assert_eq!(retried.outcome.final_content.as_deref(), Some("answer-from-b"));

            assert_eq!(provider_a.call_count(), 3, "retargeted retry dispatched old model A");
            assert_eq!(provider_b.call_count(), 1, "retargeted retry did not dispatch model B once");
            assert_eq!(provider_b.request(0).model, "model-b");
            assert_eq!(provider_b_fb.call_count(), 0, "fallback must not run when B primary succeeds");

            let after = read_root_recovery(&store, &session.session_id).await;
            assert_eq!(
                after.settings.models,
                AgentModelSettings {
                    candidates: vec![model_b.clone(), model_b_fb.clone()],
                },
                "persisted retry candidates must switch from A to B's ordered candidates"
            );
            assert_eq!(after.explicit_model_snapshot.as_ref(), Some(&expected_explicit));
            assert_eq!(
                after.retry.remaining_budget, 1,
                "budget must refresh from frozen max_retries (2) and spend exactly one on admission"
            );
            assert_eq!(after.settings.max_retries, 2, "frozen max_retries setting must stay unchanged");
            assert_eq!(after.settings.request_timeout_ms, 4_321, "non-model frozen timeout changed");
            assert_eq!(after.ceiling, frozen.ceiling, "recovery ceiling changed");
            let history_after = harness
                .controller
                .load_session_messages(&session.session_id)
                .await
                .expect("history after retarget");
            assert_eq!(history_after.len(), history_before.len() + 1, "retried answer appended once without input duplication");
            harness.stop().await;
        }
    })
    .await;
}

/// After an admitted retarget on `max_retries = 1`, admission consumes the single refreshed
/// budget token; a repeated `/retry` without another model change never refills.
#[tokio::test]
async fn retarget_budget_is_consumed_once_without_repeat_refill() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "prov-a".to_string(),
            default_model: "model-a".to_string(),
            max_retries: 1,
            ..AgentRuntimeConfig::default()
        };
        let a_gate = Gate::new();
        let b_entered = Gate::new();
        let provider_a = FakeProvider::new("prov-a", hanging_first_then_ok(a_gate.clone(), "unexpected-a"));
        let b_responder: Respond = Arc::new({
            let b_entered = b_entered.clone();
            move |_scope, _request, _index| {
                let entered = b_entered.clone();
                Box::pin(async move {
                    entered.open();
                    std::future::pending::<()>().await;
                    Ok(text_response("unreachable-b"))
                })
            }
        });
        let provider_b = FakeProvider::new("prov-b", b_responder);
        let (pa, pb) = (Arc::clone(&provider_a), Arc::clone(&provider_b));
        let store = MemoryStore::new();
        let store_service = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, plugin, _tools| {
            plugin.declare_provider(as_provider(pa));
            plugin.declare_provider(as_provider(pb));
            root.register_service::<dyn SessionStore>(as_store(store_service))
                .unwrap();
        })
        .await;

        let session = harness.create_session().await;
        interrupt_initial_turn(&harness, &store, &session.session_id, a_gate).await;
        exhaust_root_budget(&harness, &store, &provider_a, &session.session_id).await;

        let model_b = model("prov-b", "model-b");
        harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                primary_patch(model_b.clone(), Vec::new()),
            )
            .await
            .expect("switch to B");

        let controller = Arc::clone(&harness.controller);
        let sid = session.session_id.clone();
        let retry_turn_id = TurnId::new("one-time-retarget-turn");
        let task_turn_id = retry_turn_id.clone();
        let first_retry = tokio::spawn(async move {
            controller
                .retry_turn(
                    common::operation_context(),
                    &sid,
                    task_turn_id,
                    "test".to_string(),
                )
                .await
        });
        within(b_entered.wait()).await;

        // Cancel the admitted attempt so settlement is an interruption rather than Completed,
        // isolating budget exhaustion from completion-based rejection.
        let cancelled = within(harness.controller.cancel_turn(
            common::operation_context(),
            &session.session_id,
            Some(&retry_turn_id),
        ))
        .await
        .expect("cancel admitted retarget attempt");
        assert!(cancelled.outcome.accepted);
        let _ = within(first_retry).await.expect("retarget retry task join");
        wait_until(|| store.active_lease_count() == 0).await;

        let after_first = read_root_recovery(&store, &session.session_id).await;
        assert_eq!(after_first.settings.models.candidates, vec![model_b.clone()]);
        assert_eq!(after_first.retry.remaining_budget, 0);
        assert_eq!(
            after_first.retry.block_reason,
            Some(AgentRetryBlockReason::BudgetExhausted)
        );

        let second = retry(&harness, &session.session_id, "repeat-no-switch").await;
        let error = second.expect_err("second retry without model change must not refill budget");
        assert!(
            error.to_string().contains("budget exhausted"),
            "expected budget exhaustion rejection, got: {error}"
        );
        assert_eq!(provider_b.call_count(), 1, "non-refilled retry dispatched model B again");
        assert_eq!(provider_a.call_count(), 2);
        harness.stop().await;
    })
    .await;
}

/// NO refill / NO candidate swap on identical no-op patches, A→B→A switch-back to the last
/// executed snapshot, or default-only configuration hot reload.
#[tokio::test]
async fn exhausted_retry_does_not_retarget_noop_switch_back_or_default_reload() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "prov-a".to_string(),
            default_model: "model-a".to_string(),
            max_retries: 2,
            ..AgentRuntimeConfig::default()
        };
        for mode in ["noop", "switch_back", "default_reload"] {
            let a_gate = Gate::new();
            let provider_a = FakeProvider::new("prov-a", hanging_first_then_ok(a_gate.clone(), "ordinary-a-retry"));
            let provider_b = FakeProvider::new("prov-b", ok_responder("unexpected-b"));
            let (pa, pb) = (Arc::clone(&provider_a), Arc::clone(&provider_b));
            let store = MemoryStore::new();
            let store_service = Arc::clone(&store);
            let harness = Harness::start(&config, move |root, plugin, _tools| {
                plugin.declare_provider(as_provider(pa));
                plugin.declare_provider(as_provider(pb));
                root.register_service::<dyn SessionStore>(as_store(store_service))
                    .unwrap();
            })
            .await;

            let session = harness.create_session().await;
            let model_a = model("prov-a", "model-a");
            let model_b = model("prov-b", "model-b");
            interrupt_initial_turn(&harness, &store, &session.session_id, a_gate).await;
            let exhausted = exhaust_root_budget(&harness, &store, &provider_a, &session.session_id).await;

            match mode {
                "noop" => {
                    let outcome = harness
                        .controller
                        .patch_session_model(
                            common::operation_context(),
                            &session.session_id,
                            SessionModelPatch {
                                primary: ModelFieldPatch::Set(model_a.clone()),
                                fallbacks: ModelFieldPatch::Preserve,
                            },
                        )
                        .await
                        .expect("noop model patch");
                    assert!(!outcome.outcome.changed, "re-applying model A must be a metadata no-op");
                }
                "switch_back" => {
                    harness
                        .controller
                        .patch_session_model(
                            common::operation_context(),
                            &session.session_id,
                            primary_patch(model_b.clone(), Vec::new()),
                        )
                        .await
                        .expect("switch A to B");
                    harness
                        .controller
                        .patch_session_model(
                            common::operation_context(),
                            &session.session_id,
                            primary_patch(model_a.clone(), Vec::new()),
                        )
                        .await
                        .expect("switch B back to A");
                }
                "default_reload" => {
                    let mut reloaded = config.clone();
                    reloaded.default_model = "model-b".to_string();
                    reloaded.fallback_models = vec![model_b.to_string()];
                    harness
                        .config_source
                        .propose_reload(&harness.root, config_document(&reloaded))
                        .await
                        .expect("propose default model reload");
                    let live = harness
                        .controller
                        .list_active_sessions()
                        .await
                        .expect("list live sessions");
                    assert_eq!(
                        live[0].metadata.get("model").map(String::as_str),
                        Some(model_a.to_string().as_str()),
                        "committed session model metadata must stay unchanged across default reload"
                    );
                }
                _ => unreachable!(),
            }

            let rejected = retry(&harness, &session.session_id, mode).await;
            assert!(rejected.is_err(), "{mode} must not retarget or refill exhausted budget");
            assert_eq!(provider_b.call_count(), 0, "{mode} dispatched target B despite no retarget");
            assert_eq!(provider_a.call_count(), 3, "{mode} dispatched old model A despite exhaustion");
            let after = read_root_recovery(&store, &session.session_id).await;
            assert_eq!(after.settings.models.candidates, exhausted.settings.models.candidates);
            assert_eq!(after.retry.remaining_budget, 0);
            assert_eq!(after.explicit_model_snapshot, exhausted.explicit_model_snapshot);
            harness.stop().await;
        }
    })
    .await;
}

/// Legacy records without `explicit_model_snapshot` never retarget and are never backfilled.
#[tokio::test]
async fn legacy_missing_explicit_snapshot_never_retargets_or_backfills() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "prov-a".to_string(),
            default_model: "model-a".to_string(),
            max_retries: 2,
            ..AgentRuntimeConfig::default()
        };
        let a_gate = Gate::new();
        let provider_a = FakeProvider::new("prov-a", hanging_first_then_ok(a_gate.clone(), "unexpected-a"));
        let provider_b = FakeProvider::new("prov-b", ok_responder("unexpected-b"));
        let (pa, pb) = (Arc::clone(&provider_a), Arc::clone(&provider_b));
        let store = MemoryStore::new();
        let store_service = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, plugin, _tools| {
            plugin.declare_provider(as_provider(pa));
            plugin.declare_provider(as_provider(pb));
            root.register_service::<dyn SessionStore>(as_store(store_service))
                .unwrap();
        })
        .await;

        let session = harness.create_session().await;
        interrupt_initial_turn(&harness, &store, &session.session_id, a_gate).await;
        let mut legacy = exhaust_root_budget(&harness, &store, &provider_a, &session.session_id).await;
        legacy.explicit_model_snapshot = None;
        store_root_recovery(&store, &session.session_id, &legacy).await;

        harness
            .controller
            .update_session_metadata(
                common::operation_context(),
                &session.session_id,
                [("model".to_string(), Some(model("prov-b", "model-b").to_string()))]
                    .into_iter()
                    .collect(),
            )
            .await
            .expect("metadata switch to B on legacy record");

        assert!(retry(&harness, &session.session_id, "legacy-none").await.is_err());
        assert_eq!(provider_b.call_count(), 0);
        assert_eq!(provider_a.call_count(), 3);
        let after = read_root_recovery(&store, &session.session_id).await;
        assert_eq!(after.explicit_model_snapshot, None, "legacy None snapshot must never be backfilled");
        assert_eq!(after.settings.models.candidates, vec![model("prov-a", "model-a")]);
        harness.stop().await;
    })
    .await;
}

/// Runtime internal fallback store (no external `SessionStore` service) supports committed
/// model-switch retarget through its lease metadata route.
#[tokio::test]
async fn internal_fallback_store_retargets_after_explicit_model_switch() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "prov-a".to_string(),
            default_model: "model-a".to_string(),
            max_retries: 2,
            ..AgentRuntimeConfig::default()
        };
        let a_gate = Gate::new();
        let first_entered = a_gate.clone();
        let provider_a = FakeProvider::new("prov-a", Arc::new(
            move |_scope: Scope, _request: rcode_protocol::LlmRequest, index: usize|
                -> BoxFuture<'static, CoreResult<rcode_protocol::LlmResponse>> {
                let entered = first_entered.clone();
                Box::pin(async move {
                    if index == 0 {
                        entered.open();
                        std::future::pending::<()>().await;
                    }
                    Ok(text_response("unexpected-a"))
                })
            },
        ));
        let provider_b = FakeProvider::new("prov-b", ok_responder("internal-fallback-b-answer"));
        let (pa, pb) = (Arc::clone(&provider_a), Arc::clone(&provider_b));
        let harness = Harness::start(&config, move |_root, plugin, _tools| {
            plugin.declare_provider(as_provider(pa));
            plugin.declare_provider(as_provider(pb));
        })
        .await;

        let session = harness.create_session().await;
        let controller = Arc::clone(&harness.controller);
        let sid = session.session_id.clone();
        let turn_id = TurnId::new("internal-first-turn");
        let first_turn = turn_id.clone();
        let first = tokio::spawn(async move {
            controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &sid,
                    first_turn,
                    "please".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
        });
        within(a_gate.wait()).await;
        assert!(harness
            .controller
            .cancel_turn(common::operation_context(), &session.session_id, Some(&turn_id))
            .await
            .expect("cancel internal initial turn")
            .outcome
            .accepted);
        let initial = within(first).await.expect("internal first join").expect("internal turn result");
        assert_eq!(initial.outcome.turn.status, TurnCompletionStatus::Cancelled);

        let model_b = model("prov-b", "model-b");
        harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                primary_patch(model_b, Vec::new()),
            )
            .await
            .expect("internal fallback patch to B");

        let retried = retry(&harness, &session.session_id, "internal-fallback")
            .await
            .expect("internal fallback retarget must be admitted");
        assert_eq!(retried.outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(
            retried.outcome.final_content.as_deref(),
            Some("internal-fallback-b-answer")
        );
        assert_eq!(provider_b.call_count(), 1);
        assert_eq!(provider_b.request(0).model, "model-b");
        assert_eq!(provider_a.call_count(), 1);
        harness.stop().await;
    })
    .await;
}
