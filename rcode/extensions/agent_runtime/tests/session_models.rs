//! Session metadata model switching and pre-stream fallback acceptance tests.
//!
//! Spec: AGT-ACC-15

mod common;

use common::{
    as_cache_provider, as_provider, as_store, config_document, text_response,
    with_agent_session_settings, within, FakeProvider, Gate, Harness, MemoryStore,
    PromptCacheOutcome, PromptCacheProvider, PromptCacheRespond, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, ConfigReloadStatus, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, LlmStreamEvent,
    ModelFieldPatch, ModelSpec, PromptCacheBinding, PromptCacheCandidate, PromptCacheStrategy,
    SessionId, SessionMeta, SessionModelPatch, SessionStore, ThinkingLevel, TokenMeasurements,
    TurnCompletionStatus, TurnId, TurnState,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use sha2::Digest;

fn successful_responder() -> Respond {
    Arc::new(
        |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > { Box::pin(async move { Ok(text_response("response")) }) },
    )
}

fn error_responder(message: &'static str) -> Respond {
    Arc::new(
        move |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
            'static,
            CoreResult<LlmResponse>,
        > {
            let message = message.to_string();
            Box::pin(async move {
                Err(CoreError::External {
                    extension: "session-model-tests".to_string(),
                    message,
                })
            })
        },
    )
}

// Spec: AGT-API-02, AGT-API-03, PROTO-API-01
#[tokio::test]
async fn creation_expands_preset_and_preserves_default_fallback_order() {
    within(async {
        let config = AgentRuntimeConfig {
            model_presets: [
                ("fast".to_string(), vec!["p/main:default".to_string(), "p/tail:default".to_string(), "p/main:default".to_string()]),
                ("backups".to_string(), vec!["p/main:default".to_string(), "p/other:default".to_string(), "p/other:default".to_string()]),
            ].into_iter().collect(),
            fallback_models: vec!["p/old:default".to_string()],
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let result = harness.controller.create_session(
            common::operation_context(), None, Vec::new(),
            [("model".to_string(), "@fast".to_string())].into_iter().collect(),
            None, None,
        ).await.unwrap();
        assert_eq!(result.outcome.meta.metadata.get("model").map(String::as_str), Some("p/main:default"));
        assert_eq!(result.outcome.meta.metadata.get("model_fallbacks").map(String::as_str), Some("p/tail:default,p/old:default"));
        let mut reloaded = config.clone();
        reloaded.model_presets.insert("fast".to_string(), vec!["p/new:default".to_string()]);
        reloaded.model_presets.insert("backups".to_string(), vec!["p/new-backup:default".to_string()]);
        harness.config_source.propose_reload(&harness.root, config_document(&reloaded)).await.unwrap();
        let updated = harness.controller.update_session_metadata(
            common::operation_context(),
            &result.outcome.meta.session_id,
            [("model".to_string(), Some("@fast".to_string())),
             ("note".to_string(), Some("retained".to_string()))].into_iter().collect(),
        ).await.unwrap();
        assert_eq!(updated.outcome.metadata.get("model_fallbacks").map(String::as_str), Some("p/tail:default,p/old:default"));
        assert_eq!(updated.outcome.metadata.get("note").map(String::as_str), Some("retained"));
        let updated = harness.controller.update_session_metadata(
            common::operation_context(),
            &result.outcome.meta.session_id,
            [("model_fallbacks".to_string(), Some("@backups".to_string()))].into_iter().collect(),
        ).await.unwrap();
        assert_eq!(updated.outcome.metadata.get("model_fallbacks").map(String::as_str), Some("p/other:default"));
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn sessions_materialize_defaults_and_reload_only_changes_future_creates() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "initial".to_string(),
            default_model: "model-a".to_string(),
            default_thinking_level: "high".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let initial = FakeProvider::new("initial", successful_responder());
        let reloaded_primary = FakeProvider::new(
            "reloaded-primary",
            error_responder("primary failed before streaming"),
        );
        let fallback = FakeProvider::new("fallback", successful_responder());
        let initial_for_setup = Arc::clone(&initial);
        let reloaded_for_setup = Arc::clone(&reloaded_primary);
        let fallback_for_setup = Arc::clone(&fallback);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(initial_for_setup));
            providers.declare_provider(as_provider(reloaded_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
        })
        .await;

        let meta = harness.create_session().await;
        assert_eq!(
            meta.metadata.get("model").map(String::as_str),
            Some("initial/model-a:high")
        );
        assert_eq!(
            meta.metadata.get("model_fallbacks").map(String::as_str),
            Some("")
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&meta.session_id, "initial-turn", "hello").await;
        let first = Harness::next_completion(&mut completed, &TurnId::new("initial-turn")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        assert_eq!(initial.request(0).provider, "initial");
        assert_eq!(initial.request(0).model, "model-a");
        assert_eq!(
            initial.request(0).thinking_level,
            Some(ThinkingLevel::High)
        );

        let mut reloaded = config.clone();
        reloaded.default_provider = "reloaded-primary".to_string();
        reloaded.default_model = "model-b".to_string();
        reloaded.default_thinking_level = "low".to_string();
        reloaded.fallback_models = vec!["fallback/fallback-model:vendor-fast-v2".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid model-routing reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);

        // Existing sessions keep their materialized selection; reload only affects future creates.
        harness.submit(&meta.session_id, "existing-after-reload", "hello again").await;
        let second = Harness::next_completion(
            &mut completed,
            &TurnId::new("existing-after-reload"),
        )
        .await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        assert_eq!(reloaded_primary.call_count(), 0);
        assert_eq!(fallback.call_count(), 0);
        assert_eq!(initial.call_count(), 2);
        assert_eq!(initial.request(1).provider, "initial");
        assert_eq!(initial.request(1).model, "model-a");
        assert_eq!(
            initial.request(1).thinking_level,
            Some(ThinkingLevel::High)
        );

        let reloaded_meta = harness.create_session().await;
        assert_eq!(
            reloaded_meta.metadata.get("model").map(String::as_str),
            Some("reloaded-primary/model-b:low")
        );
        assert_eq!(
            reloaded_meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback/fallback-model:vendor-fast-v2")
        );
        harness
            .submit(&reloaded_meta.session_id, "reloaded-turn", "hello again")
            .await;
        let third =
            Harness::next_completion(&mut completed, &TurnId::new("reloaded-turn")).await;
        assert_eq!(third.status, TurnCompletionStatus::Completed);
        assert_eq!(reloaded_primary.call_count(), 1);
        assert_eq!(reloaded_primary.request(0).provider, "reloaded-primary");
        assert_eq!(reloaded_primary.request(0).model, "model-b");
        assert_eq!(
            reloaded_primary.request(0).thinking_level,
            Some(ThinkingLevel::Low)
        );
        assert_eq!(fallback.call_count(), 1);
        let fallback_request = fallback.request(0);
        assert_eq!(fallback_request.provider, "fallback");
        assert_eq!(fallback_request.model, "fallback-model");
        assert_eq!(
            fallback_request.thinking_level,
            Some(ThinkingLevel::Custom("vendor-fast-v2".to_string()))
        );

        let fallback_scope = fallback.scope(0);
        let turn_state: TurnState = fallback_scope
            .get_inherited(&keys::TURN_STATE)
            .expect("turn state lookup")
            .expect("active fallback candidate is recorded in turn state");
        assert_eq!(turn_state.provider, "fallback");
        assert_eq!(turn_state.model, "fallback-model");
        let scoped_meta: SessionMeta = fallback_scope
            .get_inherited(&keys::SESSION_META)
            .expect("session metadata lookup")
            .expect("session metadata remains inherited by the turn");
        assert_eq!(scoped_meta, reloaded_meta);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn metadata_updates_validate_sync_publish_and_apply_to_subsequent_turns() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "defaults".to_string(),
            default_model: "default-model".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let request_started = Gate::new();
        let request_gate = Gate::new();
        let defaults_responder: Respond = Arc::new({
            let request_started = request_started.clone();
            let request_gate = request_gate.clone();
            move |_scope: Scope, request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let block = request
                    .messages
                    .last()
                    .map(|message| message.content.as_str())
                    == Some("in-flight");
                let request_started = request_started.clone();
                let request_gate = request_gate.clone();
                Box::pin(async move {
                    if block {
                        request_started.open();
                        request_gate.wait().await;
                    }
                    Ok(text_response("response"))
                })
            }
        });
        let defaults = FakeProvider::new("defaults", defaults_responder);
        let selected = FakeProvider::new("selected", successful_responder());
        let defaults_for_setup = Arc::clone(&defaults);
        let selected_for_setup = Arc::clone(&selected);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(defaults_for_setup));
            providers.declare_provider(as_provider(selected_for_setup));
        })
        .await;

        let mut initial_metadata = BTreeMap::new();
        initial_metadata.insert("custom".to_string(), "original".to_string());
        initial_metadata.insert(
            "model_fallbacks".to_string(),
            "backup/backup-model:low".to_string(),
        );
        let initial = harness
            .controller.create_session(common::operation_context(), Some("session title".to_string()), vec!["tag".to_string()], initial_metadata, None, None).await.expect("create session").outcome.meta;
        assert_eq!(
            initial.metadata.get("model").map(String::as_str),
            Some("defaults/default-model:default")
        );
        assert_eq!(
            initial.metadata.get("model_fallbacks").map(String::as_str),
            Some("backup/backup-model:low")
        );
        let mut updated_events = harness.subscribe(&topics::SESSION_METADATA_UPDATED);

        let mut invalid_model = BTreeMap::new();
        invalid_model.insert(
            "model".to_string(),
            Some("selected/selected-model".to_string()),
        );
        let error = harness
            .controller.update_session_metadata(common::operation_context(), &initial.session_id, invalid_model)
            .await
            .expect_err("invalid primary model metadata must be rejected");
        assert!(matches!(error, CoreError::Config(_)));

        let mut invalid_fallbacks = BTreeMap::new();
        invalid_fallbacks.insert(
            "model_fallbacks".to_string(),
            Some("backup/backup-model".to_string()),
        );
        let error = harness
            .controller.update_session_metadata(common::operation_context(), &initial.session_id, invalid_fallbacks)
            .await
            .expect_err("invalid fallback metadata must be rejected");
        assert!(matches!(error, CoreError::Config(_)));
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("list active sessions"),
            vec![initial.clone()]
        );

        let selected_patch = SessionModelPatch {
            primary: ModelFieldPatch::Set(
                ModelSpec::parse("selected/selected-model:vendor-deliberate-v2")
                    .expect("valid selected model"),
            ),
            fallbacks: ModelFieldPatch::Preserve,
        };
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&initial.session_id, "in-flight-turn", "in-flight")
            .await;
        request_started.wait().await;

        let update_controller = Arc::clone(&harness.controller);
        let update_session_id = initial.session_id.clone();
        let update_patch = selected_patch;
        let (update_started_tx, update_started_rx) = tokio::sync::oneshot::channel();
        let (update_operation, update_operation_id) = common::operation_context_with_id();
        let mut update = tokio::spawn(async move {
            let _ = update_started_tx.send(());
            update_controller
                .patch_session_model(update_operation, &update_session_id, update_patch)
                .await
        });
        update_started_rx
            .await
            .expect("metadata update task started");
        tokio::select! {
            biased;
            result = &mut update => panic!("metadata update bypassed the active turn lease: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }

        request_gate.open();
        let in_flight_turn =
            Harness::next_completion(&mut completed, &TurnId::new("in-flight-turn")).await;
        assert_eq!(in_flight_turn.status, TurnCompletionStatus::Completed);
        assert_eq!(defaults.request(0).provider, "defaults");
        assert_eq!(defaults.request(0).model, "default-model");

        let update_result = update
            .await
            .expect("metadata update task")
            .expect("valid model patch");
        assert_eq!(update_result.operation_id, update_operation_id);
        assert!(update_result.outcome.changed);
        let updated = update_result.outcome.meta;
        let mut expected = initial.clone();
        expected
            .metadata
            .insert("model".to_string(), "selected/selected-model:vendor-deliberate-v2".to_string());
        assert_eq!(updated, expected);
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("updated live metadata"),
            vec![updated.clone()]
        );
        let event = updated_events
            .recv()
            .await
            .expect("metadata update event must be published");
        assert_eq!(event.payload.meta, updated);
        assert_eq!(
            event.payload.operation_id,
            Some(update_operation_id.clone())
        );
        let no_op = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &initial.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(
                        ModelSpec::parse("selected/selected-model:vendor-deliberate-v2")
                            .expect("valid selected model"),
                    ),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("repeat model patch");
        assert!(!no_op.outcome.changed);
        assert_eq!(no_op.outcome.meta, updated);
        tokio::select! {
            biased;
            _ = updated_events.recv() => panic!("unchanged model patch emitted metadata_updated"),
            _ = tokio::task::yield_now() => {}
        }
        harness
            .submit(&initial.session_id, "selected-turn", "use session model")
            .await;
        let selected_turn =
            Harness::next_completion(&mut completed, &TurnId::new("selected-turn")).await;
        assert_eq!(selected_turn.status, TurnCompletionStatus::Completed);
        let selected_request = selected.request(0);
        assert_eq!(selected_request.provider, "selected");
        assert_eq!(selected_request.model, "selected-model");
        assert_eq!(
            selected_request.thinking_level,
            Some(ThinkingLevel::Custom("vendor-deliberate-v2".to_string()))
        );
        let selected_scope = selected.scope(0);
        let scoped_meta: SessionMeta = selected_scope
            .get_inherited(&keys::SESSION_META)
            .expect("session metadata lookup")
            .expect("updated session metadata is inherited by the turn");
        assert_eq!(scoped_meta, updated);

        harness
            .controller.close_session(common::operation_context(), &initial.session_id, "reattach for persistence check".to_string())
            .await
            .expect("close session before store read");
        let stored_update = harness
            .controller.attach_session(common::operation_context(), &initial.session_id).await.expect("attach reads updated metadata from the store").outcome;
        assert_eq!(stored_update, updated);

        let (clear_operation, clear_operation_id) = common::operation_context_with_id();
        let cleared = harness
            .controller
            .patch_session_model(
                clear_operation,
                &initial.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("clearing primary model must succeed");
        assert_eq!(cleared.operation_id, clear_operation_id);
        assert!(cleared.outcome.changed);
        let cleared = cleared.outcome.meta;
        assert_eq!(
            cleared.metadata.get("custom").map(String::as_str),
            Some("original")
        );
        assert_eq!(
            cleared.metadata.get("model").map(String::as_str),
            Some("defaults/default-model:default")
        );
        assert_eq!(
            cleared.metadata.get("model_fallbacks").map(String::as_str),
            Some("backup/backup-model:low")
        );
        let clear_event = updated_events
            .recv()
            .await
            .expect("clearing primary model must publish an event");
        assert_eq!(clear_event.payload.meta, cleared);
        assert_eq!(
            clear_event.payload.operation_id,
            Some(clear_operation_id)
        );

        harness
            .submit(&initial.session_id, "default-turn", "use config model")
            .await;
        let default_turn =
            Harness::next_completion(&mut completed, &TurnId::new("default-turn")).await;
        assert_eq!(default_turn.status, TurnCompletionStatus::Completed);
        let default_request = defaults.request(1);
        assert_eq!(default_request.provider, "defaults");
        assert_eq!(default_request.model, "default-model");
        let default_scope = defaults.scope(1);
        let scoped_meta: SessionMeta = default_scope
            .get_inherited(&keys::SESSION_META)
            .expect("session metadata lookup")
            .expect("cleared metadata remains inherited by the turn");
        assert_eq!(scoped_meta, cleared);

        harness
            .controller.close_session(common::operation_context(), &initial.session_id, "reattach after clear".to_string())
            .await
            .expect("close session before final store read");
        let stored_clear = harness
            .controller.attach_session(common::operation_context(), &initial.session_id).await.expect("attach reads cleared metadata from the store").outcome;
        assert_eq!(stored_clear, cleared);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn reset_and_explicit_empty_fallbacks_use_current_session_selection() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "primary".to_string(),
            default_model: "model-a".to_string(),
            default_thinking_level: "high".to_string(),
            fallback_models: vec!["config-fallback/config-backup:low".to_string()],
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let primary = FakeProvider::new(
            "primary",
            error_responder("primary failed before streaming"),
        );
        let config_fallback = FakeProvider::new("config-fallback", successful_responder());
        let primary_for_setup = Arc::clone(&primary);
        let fallback_for_setup = Arc::clone(&config_fallback);
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(primary_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
        })
        .await;

        let session = harness.create_session().await;
        assert_eq!(
            session.metadata.get("model").map(String::as_str),
            Some("primary/model-a:high")
        );
        assert_eq!(
            session.metadata.get("model_fallbacks").map(String::as_str),
            Some("config-fallback/config-backup:low")
        );

        let explicit_empty = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Set(Vec::new()),
                },
            )
            .await
            .expect("explicit empty fallback list")
            .outcome;
        assert!(explicit_empty.changed);
        assert_eq!(
            explicit_empty
                .meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some(""),
            "an explicit empty list stays present as the empty string"
        );
        assert_eq!(
            explicit_empty.meta.metadata.get("model").map(String::as_str),
            Some("primary/model-a:high")
        );

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "explicit-empty-turn", "no fallback")
            .await;
        let completion = Harness::next_completion(
            &mut completed,
            &TurnId::new("explicit-empty-turn"),
        )
        .await;
        assert_eq!(completion.status, TurnCompletionStatus::Failed);
        assert_eq!(primary.call_count(), 1);
        assert_eq!(primary.request(0).provider, "primary");
        assert_eq!(primary.request(0).model, "model-a");
        assert_eq!(primary.request(0).thinking_level, Some(ThinkingLevel::High));
        assert_eq!(
            config_fallback.call_count(),
            0,
            "an explicit empty fallback selection must not fall back to configuration defaults"
        );

        let mut reloaded = config.clone();
        reloaded.default_provider = "reloaded".to_string();
        reloaded.default_model = "model-b".to_string();
        reloaded.default_thinking_level = "minimal".to_string();
        reloaded.fallback_models = vec!["reloaded-fallback/reloaded-backup:max".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid defaults reload");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(
            harness
                .controller
                .list_active_sessions()
                .await
                .expect("active session keeps its current selection"),
            vec![explicit_empty.meta.clone()]
        );

        let reset_fallbacks = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Preserve,
                    fallbacks: ModelFieldPatch::Clear,
                },
            )
            .await
            .expect("reset fallbacks to current defaults")
            .outcome;
        assert!(reset_fallbacks.changed);
        assert_eq!(
            reset_fallbacks
                .meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("reloaded-fallback/reloaded-backup:max")
        );
        assert_eq!(
            reset_fallbacks
                .meta
                .metadata
                .get("model")
                .map(String::as_str),
            Some("primary/model-a:high")
        );

        let other_primary = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(
                        ModelSpec::parse("other/other-model:max").expect("valid model"),
                    ),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("set explicit primary")
            .outcome;
        assert!(other_primary.changed);
        let reset_primary = harness
            .controller
            .patch_session_model(
                common::operation_context(),
                &session.session_id,
                SessionModelPatch {
                    primary: ModelFieldPatch::Clear,
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
            .expect("reset primary to current defaults")
            .outcome;
        assert!(reset_primary.changed);
        assert_eq!(
            reset_primary.meta.metadata.get("model").map(String::as_str),
            Some("reloaded/model-b:minimal")
        );
        assert_eq!(
            reset_primary
                .meta
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("reloaded-fallback/reloaded-backup:max")
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn attach_materializes_missing_legacy_model_metadata_and_reports_status() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "defaults".to_string(),
            default_model: "default-model".to_string(),
            default_thinking_level: "low".to_string(),
            fallback_models: vec!["config-fallback/config-backup:high".to_string()],
            ..AgentRuntimeConfig::default()
        };
        let store = MemoryStore::new();
        let present = SessionMeta {
            session_id: SessionId::new("legacy-present"),
            title: Some("present title".to_string()),
            directory: None,
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: BTreeMap::from([
                (
                    "model".to_string(),
                    "legacy/old-model:custom-effort".to_string(),
                ),
                ("model_fallbacks".to_string(), String::new()),
                ("custom".to_string(), "keep".to_string()),
            ]),
            extra: serde_json::Map::new(),
        };
        let partial = SessionMeta {
            session_id: SessionId::new("legacy-partial"),
            title: Some("partial title".to_string()),
            directory: None,
            created_at_ms: 2,
            tags: Vec::new(),
            metadata: BTreeMap::from([("custom".to_string(), "keep".to_string())]),
            extra: serde_json::Map::new(),
        };
        store.create_session(present.clone()).await.expect("seed present legacy session");
        store.create_session(partial.clone()).await.expect("seed partial legacy session");
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, _providers, _tools| {
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register seeded session store");
        })
        .await;

        let attached_present = harness
            .controller
            .attach_session(common::operation_context(), &present.session_id)
            .await
            .expect("attach present legacy session")
            .outcome;
        let mut expected_present = present.clone();
        with_agent_session_settings(&mut expected_present, &config);
        assert_eq!(
            attached_present, expected_present,
            "present selections, the explicit empty fallback list, and captured settings stay exact"
        );

        let attached_partial = harness
            .controller
            .attach_session(common::operation_context(), &partial.session_id)
            .await
            .expect("attach partial legacy session")
            .outcome;
        let mut expected_partial = partial.clone();
        expected_partial
            .metadata
            .insert("model".to_string(), "defaults/default-model:low".to_string());
        expected_partial.metadata.insert(
            "model_fallbacks".to_string(),
            "config-fallback/config-backup:high".to_string(),
        );
        with_agent_session_settings(&mut expected_partial, &config);
        assert_eq!(attached_partial, expected_partial);
        assert_eq!(
            store
                .load_session(&partial.session_id)
                .await
                .expect("authoritative store metadata"),
            expected_partial,
            "filled legacy fields are persisted authoritatively"
        );

        let present_status = harness
            .controller
            .read_live_session_status(&present.session_id, false)
            .await
            .expect("present status")
            .expect("present session is live");
        assert_eq!(
            present_status.primary_model,
            Some(ModelSpec::parse("legacy/old-model:custom-effort").expect("legacy model"))
        );
        let partial_status = harness
            .controller
            .read_live_session_status(&partial.session_id, false)
            .await
            .expect("partial status")
            .expect("partial session is live");
        assert_eq!(
            partial_status.primary_model,
            Some(ModelSpec::parse("defaults/default-model:low").expect("default model"))
        );

        let mut reloaded = config.clone();
        reloaded.default_provider = "reloaded".to_string();
        reloaded.default_model = "other-model".to_string();
        reloaded.default_thinking_level = "max".to_string();
        reloaded.fallback_models = vec!["other/fb:default".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid defaults reload");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(
            harness
                .controller
                .read_live_session_status(&present.session_id, false)
                .await
                .expect("present status after reload")
                .expect("present session is live")
                .primary_model,
            Some(ModelSpec::parse("legacy/old-model:custom-effort").expect("legacy model"))
        );
        assert_eq!(
            harness
                .controller
                .read_live_session_status(&partial.session_id, false)
                .await
                .expect("partial status after reload")
                .expect("partial session is live")
                .primary_model,
            Some(ModelSpec::parse("defaults/default-model:low").expect("default model"))
        );
        let fresh = harness.create_session().await;
        assert_eq!(
            fresh.metadata.get("model").map(String::as_str),
            Some("reloaded/other-model:max")
        );
        assert_eq!(
            fresh.metadata.get("model_fallbacks").map(String::as_str),
            Some("other/fb:default")
        );
        harness.stop().await;
    })
    .await;
}

struct MidStreamErrorProvider {
    id: String,
    requests: Mutex<Vec<LlmRequest>>,
}

impl MidStreamErrorProvider {
    fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn request(&self, index: usize) -> LlmRequest {
        self.requests.lock().unwrap()[index].clone()
    }

    fn call_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait::async_trait]
impl LlmProvider for MidStreamErrorProvider {
    fn id(&self) -> &str {
        &self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "session-model-tests".to_string(),
            message: "complete is not used by the streaming test".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, request: &LlmRequest) -> CoreResult<LlmEventStream> {
        self.requests.lock().unwrap().push(request.clone());
        let events = vec![
            Ok(LlmStreamEvent::TextDelta("partial output".to_string())),
            Err(CoreError::External {
                extension: "session-model-tests".to_string(),
                message: "failure after text delta".to_string(),
            }),
        ];
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[tokio::test]
async fn pre_stream_failure_uses_fallback_but_mid_stream_failure_stops_routing() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "pre-stream".to_string(),
            default_model: "primary-model".to_string(),
            fallback_models: vec!["fallback/fallback-model:low".to_string()],
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let pre_stream = FakeProvider::new(
            "pre-stream",
            error_responder("failure before any stream delta"),
        );
        let fallback = FakeProvider::new("fallback", successful_responder());
        let mid_stream = MidStreamErrorProvider::new("mid-stream");
        let pre_stream_for_setup = Arc::clone(&pre_stream);
        let fallback_for_setup = Arc::clone(&fallback);
        let mid_stream_for_setup: Arc<dyn LlmProvider> = mid_stream.clone();
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(pre_stream_for_setup));
            providers.declare_provider(as_provider(fallback_for_setup));
            providers.declare_provider(mid_stream_for_setup);
        })
        .await;

        let default_session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut chunks = harness.subscribe(&topics::LLM_RESPONSE_CHUNK);
        let mut llm_errors = harness.subscribe(&topics::LLM_ERROR);
        harness
            .submit(&default_session.session_id, "pre-stream-turn", "try fallback")
            .await;
        let pre_stream_turn =
            Harness::next_completion(&mut completed, &TurnId::new("pre-stream-turn")).await;
        assert_eq!(pre_stream_turn.status, TurnCompletionStatus::Completed);
        assert_eq!(pre_stream.call_count(), 1);
        assert_eq!(pre_stream.request(0).model, "primary-model");
        assert_eq!(fallback.call_count(), 1);
        assert_eq!(fallback.request(0).model, "fallback-model");

        let mut metadata = BTreeMap::new();
        metadata.insert("model".to_string(), "mid-stream/mid-model:default".to_string());
        metadata.insert(
            "model_fallbacks".to_string(),
            "fallback/fallback-model:low".to_string(),
        );
        let mid_session = harness
            .controller.create_session(common::operation_context(), None, Vec::new(), metadata, None, None).await.expect("create session with mid-stream override").outcome.meta;
        harness
            .submit(&mid_session.session_id, "mid-stream-turn", "do not switch")
            .await;
        let mid_stream_turn =
            Harness::next_completion(&mut completed, &TurnId::new("mid-stream-turn")).await;
        assert_eq!(mid_stream_turn.status, TurnCompletionStatus::Failed);
        assert!(mid_stream_turn
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("failure after text delta"));
        assert_eq!(mid_stream.call_count(), 1);
        assert_eq!(mid_stream.request(0).provider, "mid-stream");
        assert_eq!(mid_stream.request(0).model, "mid-model");
        assert_eq!(fallback.call_count(), 1, "mid-stream failure must not switch models");

        let partial = loop {
            let event = chunks.recv().await.expect("response chunk event");
            if &event.payload.turn_id == &TurnId::new("mid-stream-turn") {
                break event;
            }
        };
        assert_eq!(partial.payload.delta, "partial output");
        let error = llm_errors.recv().await.expect("mid-stream LLM error event");
        assert_eq!(error.payload.provider, "mid-stream");
        harness.stop().await;
    })
    .await;
}

fn prompt_cache_candidate(identity: &str) -> PromptCacheCandidate {
    let digest = sha2::Sha256::digest(identity.as_bytes());
    let mut digest_hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        write!(digest_hex, "{byte:02x}").expect("write test cache binding");
    }
    PromptCacheCandidate {
        version: 1,
        binding: PromptCacheBinding {
            version: 1,
            digest: digest_hex,
        },
        strategy: PromptCacheStrategy::Implicit,
    }
}

#[tokio::test]
async fn prompt_cache_pre_stream_fallback_accepts_only_final_provider_candidate() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "cache-primary".to_string(),
            default_model: "primary-model".to_string(),
            fallback_models: vec!["cache-fallback/fallback-model:low".to_string()],
            max_retries: 0,
            stream_responses: true,
            ..AgentRuntimeConfig::default()
        };
        let primary_candidate = prompt_cache_candidate("primary-failed-candidate");
        let primary_responder: PromptCacheRespond = Arc::new({
            let candidate = primary_candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                Box::pin(async move {
                    Ok(PromptCacheOutcome::Stream {
                        events: vec![Err(CoreError::External {
                            extension: "prompt-cache-tests".to_string(),
                            message: "primary failed before stream progress".to_string(),
                        })],
                        candidate: Some(candidate.into()),
                    })
                })
            }
        });
        let fallback_candidate = prompt_cache_candidate("fallback-candidate");
        let fallback_measured = TokenMeasurements {
            input_tokens: Some(17),
            output_tokens: Some(4),
            cache_write_input_tokens: Some(1),
            ..TokenMeasurements::default()
        };
        let fallback_responder: PromptCacheRespond = Arc::new({
            let candidate = fallback_candidate.clone();
            move |_scope, _invocation, _index| {
                let candidate = candidate.clone();
                Box::pin(async move {
                    let mut response = text_response("fallback response");
                    response.usage.measured = fallback_measured;
                    Ok(PromptCacheOutcome::Stream {
                        events: vec![Ok(LlmStreamEvent::Completed(response))],
                        candidate: Some(candidate.into()),
                    })
                })
            }
        });
        let primary = PromptCacheProvider::new("cache-primary", primary_responder);
        let fallback = PromptCacheProvider::new("cache-fallback", fallback_responder);
        let store = MemoryStore::new();
        let primary_setup = Arc::clone(&primary);
        let fallback_setup = Arc::clone(&fallback);
        let store_setup = Arc::clone(&store);
        let harness = Harness::start(&config, move |root, providers, _tools| {
            providers.declare_provider(as_cache_provider(primary_setup));
            providers.declare_provider(as_cache_provider(fallback_setup));
            root.register_service::<dyn SessionStore>(as_store(store_setup))
                .expect("register session store");
        })
        .await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&session.session_id, "cache-fallback", "use fallback")
            .await;
        let outcome =
            Harness::next_completion(&mut completed, &TurnId::new("cache-fallback")).await;
        assert_eq!(outcome.status, TurnCompletionStatus::Completed);
        assert_eq!(outcome.final_content.as_deref(), Some("fallback response"));
        assert_eq!(primary.call_count(), 1);
        assert_eq!(fallback.call_count(), 1);
        let primary_invocation = primary.invocations().remove(0);
        let fallback_invocation = fallback.invocations().remove(0);
        assert!(primary_invocation.records.is_empty());
        assert!(fallback_invocation.records.is_empty());
        assert_eq!(primary_invocation.seed, fallback_invocation.seed);
        assert_eq!(primary_invocation.request.model, "primary-model");
        assert_eq!(fallback_invocation.request.model, "fallback-model");
        let agent = store.session_messages(&session.session_id)[0].0.clone();
        let stored = store.prompt_cache(&session.session_id, &agent);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].binding, fallback_candidate.binding);
        assert_eq!(stored[0].usage, Some(fallback_measured));
        assert!(!stored
            .iter()
            .any(|record| record.binding == primary_candidate.binding));
        harness.stop().await;
    })
    .await;
}
