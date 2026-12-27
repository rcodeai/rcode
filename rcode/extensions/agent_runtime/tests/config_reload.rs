//! `AGT-ACC-05` / `AGT-API-02`: atomic hot reload, per-turn snapshot pinning, and rejection of
//! invalid `"agent_runtime"` candidates.

mod common;

use common::{as_provider, config_document, within, FakeProvider, Gate, Harness, Respond};
use rcode_agent_runtime::{AgentRuntimeConfig, RoleScope};
use rcode_core::{
    BoxFuture, ConfigDocument, ConfigReloadStatus, CoreError, CoreResult, Scope,
};
use rcode_protocol::{topics, LlmRequest, LlmResponse, Role, TurnCompletionStatus, TurnId};
use std::sync::Arc;

fn last_user(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

#[test]
fn partial_agent_runtime_section_uses_default_values_for_missing_fields() {
    let actual: AgentRuntimeConfig = serde_json::from_value(serde_json::json!({
        "default_model": "gpt-4o",
    }))
    .expect("partial agent runtime section must deserialize");
    let expected = AgentRuntimeConfig {
        default_model: "gpt-4o".to_string(),
        ..AgentRuntimeConfig::default()
    };
    assert_eq!(actual.default_thinking_level, "default");
    assert_eq!(
        serde_json::to_value(actual).expect("actual config must serialize"),
        serde_json::to_value(expected).expect("expected config must serialize"),
    );
}

#[tokio::test]
async fn default_thinking_level_validation_accepts_levels_and_rejects_malformed() {
    within(async {
        let config = AgentRuntimeConfig::default();
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        for level in ["default", "auto", "none", "high", "vendor-custom-v2"] {
            let mut candidate = config.clone();
            candidate.default_model = "level-test-model".to_string();
            candidate.default_thinking_level = level.to_string();
            let applied = harness
                .config_source
                .propose_reload(&harness.root, config_document(&candidate))
                .await
                .expect("valid default thinking level must be accepted");
            assert_eq!(applied.status, ConfigReloadStatus::Applied);
            let active = harness
                .root
                .config()
                .section_or_default::<AgentRuntimeConfig>("agent_runtime")
                .expect("active agent runtime config");
            assert_eq!(active.default_thinking_level, level);
        }
        let active_version = harness.root.config().version();
        for level in ["", "high ", "bad level", "bad:level", "bad,level"] {
            let mut candidate = config.clone();
            candidate.default_thinking_level = level.to_string();
            let error = harness
                .config_source
                .propose_reload(&harness.root, config_document(&candidate))
                .await
                .expect_err("malformed default thinking level must be rejected");
            match error {
                CoreError::ConfigReloadRejected { reason } => {
                    assert_eq!(reason.owner(), "agent_runtime");
                    assert_eq!(reason.field(), "default_thinking_level");
                    assert_eq!(reason.code(), "invalid_value");
                    if !level.is_empty() {
                        assert!(
                            !reason.to_string().contains(level),
                            "diagnostic must not expose '{level}': {reason}"
                        );
                    }
                }
                other => panic!("unexpected error: {other:?}"),
            }
            assert_eq!(harness.root.config().version(), active_version);
        }
        harness.stop().await;
    })
    .await;
}

#[test]
fn unknown_agent_runtime_fields_fail_deserialization() {
    let error = serde_json::from_value::<AgentRuntimeConfig>(serde_json::json!({
        "default_model": "gpt-4o",
        "unknown_field": "oops",
    }))
    .expect_err("unknown agent runtime fields must be rejected");
    assert!(error.to_string().contains("unknown_field"));
}

#[tokio::test]
async fn reload_applies_to_new_turns_without_mutating_the_pinned_turn() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "model-a".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let message_gate = Gate::new();
        let request_started = Gate::new();
        let responder: Respond = Arc::new({
            let message_gate = message_gate.clone();
            let request_started = request_started.clone();
            move |_scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let input = last_user(&request);
                let message_gate = message_gate.clone();
                let request_started = request_started.clone();
                Box::pin(async move {
                    if input == "block" {
                        request_started.open();
                        message_gate.wait().await;
                        Ok(common::text_response("pinned reply"))
                    } else {
                        Ok(common::text_response("next reply"))
                    }
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let mut started = harness.observe(&topics::SESSION_TURN_STARTED);
        let meta = harness.create_session().await;
        assert_eq!(
            meta.metadata.get("model").map(String::as_str),
            Some("fake/model-a:default")
        );
        assert_eq!(
            meta.metadata.get("model_fallbacks").map(String::as_str),
            Some("")
        );
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        harness.submit(&meta.session_id, "pinned", "block").await;
        request_started.wait().await;
        assert_eq!(provider.request(0).model, "model-a");

        let mut reloaded = config.clone();
        reloaded.default_model = "model-b".to_string();
        reloaded.default_thinking_level = "high".to_string();
        reloaded.fallback_models = vec!["fallback/fallback-model:low".to_string()];
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(outcome.version, 2);
        assert!(outcome.pending_paths.is_empty());
        assert_eq!(harness.root.config().version(), 2);

        // The in-flight turn continues on its pinned model.
        message_gate.open();
        let pinned = Harness::next_completion(&mut completed, &TurnId::new("pinned")).await;
        assert_eq!(pinned.status, TurnCompletionStatus::Completed);
        assert_eq!(pinned.final_content.as_deref(), Some("pinned reply"));
        assert_eq!(provider.request(0).model, "model-a");

        // Existing sessions keep their materialized selection across the reload.
        harness.submit(&meta.session_id, "next", "next").await;
        let next_completion = Harness::next_completion(&mut completed, &TurnId::new("next")).await;
        assert_eq!(next_completion.status, TurnCompletionStatus::Completed);
        assert_eq!(next_completion.final_content.as_deref(), Some("next reply"));
        assert_eq!(provider.request(1).model, "model-a");
        assert_eq!(provider.request(1).thinking_level, None);

        // A new session materializes the reloaded primary, thinking level, and fallbacks.
        let created_after_reload = harness.create_session().await;
        assert_eq!(
            created_after_reload
                .metadata
                .get("model")
                .map(String::as_str),
            Some("fake/model-b:high")
        );
        assert_eq!(
            created_after_reload
                .metadata
                .get("model_fallbacks")
                .map(String::as_str),
            Some("fallback/fallback-model:low")
        );
        harness
            .submit(&created_after_reload.session_id, "after-reload", "next session")
            .await;
        let after_reload =
            Harness::next_completion(&mut completed, &TurnId::new("after-reload")).await;
        assert_eq!(after_reload.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.request(2).model, "model-b");
        assert_eq!(
            provider.request(2).thinking_level,
            Some(rcode_protocol::ThinkingLevel::High)
        );

        let first_started = started.recv().await.expect("first turn started");
        let second_started = started.recv().await.expect("second turn started");
        let third_started = started.recv().await.expect("third turn started");
        assert_eq!(first_started.payload.config_version, 1);
        assert_eq!(second_started.payload.config_version, 2);
        assert_eq!(third_started.payload.config_version, 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn invalid_reload_is_rejected_and_the_active_snapshot_is_unchanged() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "stable-model".to_string(),
            max_tool_iterations: 4,
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > { Box::pin(async move { Ok(common::text_response("ok")) }) },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let active_version = harness.root.config().version();

        let mut invalid = config.clone();
        invalid.max_tool_iterations = 0;
        let error = harness
            .config_source
            .propose_reload(&harness.root, config_document(&invalid))
            .await
            .expect_err("max_tool_iterations = 0 must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "max_tool_iterations");
                assert_eq!(reason.code(), "range");
                assert!(!reason.guidance().is_empty());
                assert!(
                    !reason.to_string().contains('0'),
                    "rejection reason must not leak raw values: {reason}"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);

        let mut malformed = ConfigDocument::new();
        malformed.insert(
            "agent_runtime".to_string(),
            serde_json::json!("not-an-object"),
        );
        let error = harness
            .config_source
            .propose_reload(&harness.root, malformed)
            .await
            .expect_err("malformed section must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "");
                assert_eq!(reason.code(), "invalid_type");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);

        // The still-active snapshot remains functional.
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "after-reject", "hi").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("after-reject")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(provider.request(0).model, "stable-model");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn zero_mailbox_capacity_reload_is_rejected_without_changing_the_active_snapshot() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            mailbox_capacity: 2,
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let active_version = harness.root.config().version();

        let mut invalid = config.clone();
        invalid.mailbox_capacity = 0;
        let error = harness
            .config_source
            .propose_reload(&harness.root, config_document(&invalid))
            .await
            .expect_err("mailbox_capacity = 0 must be rejected on reload");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "mailbox_capacity");
                assert_eq!(reason.code(), "range");
                assert!(!reason.guidance().is_empty());
                assert!(
                    !reason.to_string().contains('0'),
                    "rejection reason must not leak raw values: {reason}"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active agent runtime section");
        assert_eq!(active.mailbox_capacity, 2);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn unknown_fields_in_reload_are_rejected_without_changing_active_snapshot() {
    within(async {
        let config = AgentRuntimeConfig::default();
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let active_version = harness.root.config().version();

        let mut invalid = ConfigDocument::new();
        invalid.insert(
            "agent_runtime".to_string(),
            serde_json::json!({
                "default_model": "gpt-4o",
                "unknown_field": "oops",
            }),
        );
        let error = harness
            .config_source
            .propose_reload(&harness.root, invalid)
            .await
            .expect_err("unknown agent runtime fields must be rejected on reload");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "");
                assert_eq!(reason.code(), "unknown_field");
                assert!(
                    !reason.to_string().contains("unknown_field")
                        && !reason.to_string().contains("oops"),
                    "rejection reason must not leak raw keys or values: {reason}"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-02, AGT-ACC-15
#[tokio::test]
async fn fallback_models_validation_accepts_valid_and_rejects_invalid_specs() {
    within(async {
        let config = AgentRuntimeConfig {
            fallback_models: vec!["openai/gpt-4o:high".to_string()],
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;

        let mut valid = config.clone();
        valid.fallback_models = vec!["anthropic/claude-3-7-sonnet:medium".to_string()];
        let applied = harness
            .config_source
            .propose_reload(&harness.root, config_document(&valid))
            .await
            .expect("valid fallback model specs must be accepted");
        assert_eq!(applied.status, ConfigReloadStatus::Applied);
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active agent runtime config");
        assert_eq!(active.fallback_models, valid.fallback_models);

        let active_version = harness.root.config().version();
        let mut invalid = valid.clone();
        invalid.fallback_models = vec!["openai/gpt-4o".to_string()];
        let error = harness
            .config_source
            .propose_reload(&harness.root, config_document(&invalid))
            .await
            .expect_err("invalid fallback model specs must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "fallback_models");
                assert_eq!(reason.code(), "invalid_value");
                assert!(
                    !reason.to_string().contains("openai/gpt-4o"),
                    "diagnostic must not expose raw model specs: {reason}"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active agent runtime config remains available");
        assert_eq!(active.fallback_models, valid.fallback_models);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-02, AGT-ACC-16
#[tokio::test]
async fn role_configuration_is_validated_on_reload() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let role_document = |name: &str, role: serde_json::Value| {
            let mut roles = serde_json::Map::new();
            roles.insert(name.to_string(), role);
            let mut document = ConfigDocument::new();
            document.insert(
                "agent_runtime".to_string(),
                serde_json::json!({ "roles": roles }),
            );
            document
        };

        let valid = role_document(
            "code-review",
            serde_json::json!({
                "scope": "main",
                "description": "Reviews code changes",
                "model": "openai/gpt-4o:high",
                "fallback_models": ["anthropic/claude-3-7-sonnet:medium"],
                "max_iterations": 2,
            }),
        );
        let applied = harness
            .config_source
            .propose_reload(&harness.root, valid)
            .await
            .expect("valid role configuration must be accepted");
        assert_eq!(applied.status, ConfigReloadStatus::Applied);
        let active_version = applied.version;
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active agent runtime config");
        assert_eq!(active.roles.len(), 1);
        assert_eq!(active.roles["code-review"].scope, RoleScope::Main);
        assert_eq!(
            active.roles["code-review"].description,
            "Reviews code changes"
        );

        let invalid_roles = [
            (
                "CodeReview",
                serde_json::json!({ "description": "Reviews code changes" }),
                "role_name",
            ),
            (
                "",
                serde_json::json!({ "description": "Reviews code changes" }),
                "role_name",
            ),
            (
                "reviewer",
                serde_json::json!({ "description": "  " }),
                "role_description",
            ),
            (
                "reviewer",
                serde_json::json!({
                    "description": "Reviews code changes",
                    "model": "openai/gpt-4o",
                }),
                "role_model",
            ),
            (
                "reviewer",
                serde_json::json!({
                    "description": "Reviews code changes",
                    "fallback_models": ["anthropic/claude-3-7-sonnet"],
                }),
                "role_fallback_models",
            ),
            (
                "reviewer",
                serde_json::json!({
                    "description": "Reviews code changes",
                    "max_iterations": 0,
                }),
                "role_max_iterations",
            ),
            (
                "reviewer",
                serde_json::json!({
                    "scope": "root",
                    "description": "Reviews code changes",
                }),
                "invalid_type",
            ),
        ];
        for (name, role, code) in invalid_roles {
            let error = harness
                .config_source
                .propose_reload(&harness.root, role_document(name, role))
                .await
                .expect_err("invalid role configuration must be rejected");
            match error {
                CoreError::ConfigReloadRejected { reason } => {
                    assert_eq!(reason.owner(), "agent_runtime");
                    assert_eq!(reason.field(), "roles");
                    assert_eq!(reason.code(), code);
                    if !name.is_empty() {
                        assert!(
                            !reason.to_string().contains(name),
                            "diagnostic must not expose dynamic role name '{name}': {reason}"
                        );
                    }
                }
                other => panic!("unexpected error: {other:?}"),
            }
            assert_eq!(harness.root.config().version(), active_version);
        }
        harness.stop().await;
    })
    .await;
}
