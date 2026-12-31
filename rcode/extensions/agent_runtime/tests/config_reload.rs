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
    assert!(actual.enable_mailbox);
    assert!(actual.enable_shared_workspace);
    assert!(actual.enable_injection);
    assert!(actual.enable_subagents);
    assert!(actual.enable_model_info);
    assert!(actual.enable_session_context);
    assert!(actual.enable_context_trace);
    assert_eq!(
        serde_json::to_value(actual).expect("actual config must serialize"),
        serde_json::to_value(expected).expect("expected config must serialize"),
    );
}

/// Spec: AGT-API-02, DIR-INV-09
#[tokio::test]
async fn enable_switches_reload_hot_independently_and_reject_non_booleans() {
    within(async {
        let config = AgentRuntimeConfig::default();
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let names = [
            "enable_mailbox",
            "enable_shared_workspace",
            "enable_injection",
            "enable_subagents",
            "enable_model_info",
            "enable_session_context",
            "enable_context_trace",
        ];
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active agent runtime config");
        assert!(
            active.enable_mailbox
                && active.enable_shared_workspace
                && active.enable_injection
                && active.enable_subagents
                && active.enable_model_info
                && active.enable_session_context
                && active.enable_context_trace,
            "all enable switches must default to true"
        );

        let mut expected_version = harness.root.config().version();
        for (index, name) in names.iter().enumerate() {
            let mut section = serde_json::Map::new();
            section.insert((*name).to_string(), serde_json::json!(false));
            let mut document = ConfigDocument::new();
            document.insert(
                "agent_runtime".to_string(),
                serde_json::Value::Object(section),
            );
            let outcome = harness
                .config_source
                .propose_reload(&harness.root, document)
                .await
                .unwrap_or_else(|error| panic!("{name} reload failed: {error:?}"));
            assert_eq!(outcome.status, ConfigReloadStatus::Applied);
            assert!(
                outcome.pending_paths.is_empty(),
                "{name} must hot reload without restart-required paths"
            );
            expected_version += 1;
            assert_eq!(outcome.version, expected_version);

            let active = harness
                .root
                .config()
                .section_or_default::<AgentRuntimeConfig>("agent_runtime")
                .expect("reloaded agent runtime config");
            let flags = [
                active.enable_mailbox,
                active.enable_shared_workspace,
                active.enable_injection,
                active.enable_subagents,
                active.enable_model_info,
                active.enable_session_context,
                active.enable_context_trace,
            ];
            for (other, enabled) in flags.iter().enumerate() {
                assert_eq!(
                    *enabled,
                    other != index,
                    "{name} must toggle independently of {}",
                    names[other]
                );
            }
        }

        let active_version = harness.root.config().version();
        let mut invalid = ConfigDocument::new();
        invalid.insert(
            "agent_runtime".to_string(),
            serde_json::json!({ "enable_subagents": "maybe" }),
        );
        let error = harness
            .config_source
            .propose_reload(&harness.root, invalid)
            .await
            .expect_err("non-boolean enable switch must be rejected");
        match error {
            CoreError::ConfigReloadRejected { reason } => {
                assert_eq!(reason.owner(), "agent_runtime");
                assert_eq!(reason.field(), "enable_subagents");
                assert_eq!(reason.code(), "invalid_type");
                assert!(
                    !reason.to_string().contains("maybe"),
                    "diagnostic must not expose the raw value: {reason}"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(harness.root.config().version(), active_version);
        let active = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("active config remains available after rejection");
        assert!(!active.enable_context_trace);
        assert!(active.enable_subagents);
        harness.stop().await;
    })
    .await;
}

/// Spec: AGT-API-02, AGT-API-06, DIR-INV-09
#[tokio::test]
async fn enable_switches_reload_for_new_work_while_pinned_snapshot_keeps_old_values() {
    within(async {
        let config = AgentRuntimeConfig::default();
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let pinned_scope = harness.root.fork_pinned();
        let pinned_snapshot = pinned_scope.config();
        let pinned_before = pinned_snapshot
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("pinned agent runtime config");
        assert!(
            pinned_before.enable_mailbox
                && pinned_before.enable_shared_workspace
                && pinned_before.enable_injection
                && pinned_before.enable_subagents
                && pinned_before.enable_model_info
                && pinned_before.enable_session_context
                && pinned_before.enable_context_trace
        );

        let mut reloaded = config.clone();
        reloaded.enable_mailbox = false;
        reloaded.enable_shared_workspace = false;
        reloaded.enable_injection = false;
        reloaded.enable_subagents = false;
        reloaded.enable_model_info = false;
        reloaded.enable_session_context = false;
        reloaded.enable_context_trace = false;
        let outcome = harness
            .config_source
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("disabling all enable switches must reload atomically");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert!(outcome.pending_paths.is_empty());

        let pinned_after = pinned_snapshot
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("pinned agent runtime config retains old values");
        assert!(
            pinned_after.enable_mailbox
                && pinned_after.enable_shared_workspace
                && pinned_after.enable_injection
                && pinned_after.enable_subagents
                && pinned_after.enable_model_info
                && pinned_after.enable_session_context
                && pinned_after.enable_context_trace,
            "pinned snapshot must keep previous enable switches"
        );
        assert_eq!(
            serde_json::to_value(&pinned_after).expect("pinned config serializes"),
            serde_json::to_value(&pinned_before).expect("pinned config serializes"),
        );

        let effective = harness
            .root
            .config()
            .section_or_default::<AgentRuntimeConfig>("agent_runtime")
            .expect("effective agent runtime config");
        assert!(
            !effective.enable_mailbox
                && !effective.enable_shared_workspace
                && !effective.enable_injection
                && !effective.enable_subagents
                && !effective.enable_model_info
                && !effective.enable_session_context
                && !effective.enable_context_trace,
            "new admissions must observe the reloaded enable switches"
        );
        harness.stop().await;
    })
    .await;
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
