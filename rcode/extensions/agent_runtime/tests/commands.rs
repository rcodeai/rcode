//! Shared session/model command acceptance tests (`AGT-ACC-17`).

mod common;

use async_trait::async_trait;
use common::{within, Gate, Harness};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    BoxFuture, CoreError, CoreResult, EventReceiver, HookOutcome, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{
    hooks, keys, session_metadata_keys, topics, ActivityCompletedEvent, ActivityStatus, AgentId,
    CommandContext, CommandFeedback, CommandKind, CommandOutput, CommandRegistry, ContextMode,
    DialogMessage, LlmRequest, LlmResponse, OperationId, SessionId, SessionLease, SessionMeta,
    SessionStore, TurnCompletionStatus, TurnId,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

#[tokio::test]
async fn registered_agent_commands_expose_new_directory_options() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");

        let specs = registry.specs();
        for name in ["/new", "/model"] {
            assert!(
                specs.iter().any(|spec| spec.name == name),
                "{name} must be registered"
            );
        }
        for name in ["/sessions", "/close"] {
            assert!(
                specs.iter().all(|spec| spec.name != name),
                "{name} must not be registered"
            );
            assert!(registry.prepare(name).is_err(), "{name} must be rejected");
        }

        let expected_directory = std::fs::canonicalize(".").expect("canonical current directory");
        let before_title = common::execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new --dir . first session",
        )
        .await
        .expect("/new accepts --dir before the title");
        assert!(!before_title.is_error);
        let after_title = common::execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new second session -d .",
        )
        .await
        .expect("/new accepts -d after the title");
        assert!(!after_title.is_error);
        let default_directory = common::execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/new",
        )
        .await
        .expect("/new still accepts no title or directory");
        assert!(!default_directory.is_error);

        let sessions = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list created sessions");
        assert_eq!(sessions.len(), 3);
        for (title, meta) in [
            (
                Some("first session"),
                sessions
                    .iter()
                    .find(|meta| meta.title.as_deref() == Some("first session"))
                    .expect("first session created"),
            ),
            (
                Some("second session"),
                sessions
                    .iter()
                    .find(|meta| meta.title.as_deref() == Some("second session"))
                    .expect("second session created"),
            ),
            (
                None,
                sessions
                    .iter()
                    .find(|meta| meta.title.is_none())
                    .expect("untitled session created"),
            ),
        ] {
            assert_eq!(meta.title.as_deref(), title);
            assert_eq!(meta.directory.as_deref(), Some(expected_directory.as_path()));
        }

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn registered_create_command_publishes_one_source_attributed_safe_summary() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent command registry");
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let source = rcode_protocol::OperationSource::cli(false);
        let (operation, operation_id) = common::operation_context_with_id();
        let operation = operation.with_source(source);
        let action = registry
            .prepare("/new private registered title")
            .expect("prepare session creation action");
        assert_eq!(action.kind(), rcode_protocol::CommandKind::Action);

        let output = registry
            .execute(
                &harness.root,
                Some(operation),
                &CommandContext::default(),
                action,
            )
            .await
            .expect("execute registered session creation");
        assert!(!output.is_error);

        let created = created.recv().await.expect("registered session.created event");
        assert_eq!(
            created.payload.meta.title.as_deref(),
            Some("private registered title")
        );
        assert_eq!(
            created.payload.operation_id,
            Some(operation_id.clone())
        );
        let message = messages.recv().await.expect("registered creation message");
        assert_eq!(message.payload.kind, "session.create");
        assert_eq!(message.scope_id, harness.root.id());
        assert_eq!(message.payload.operation_id, Some(operation_id));
        assert_eq!(message.payload.source, source);
        assert_eq!(
            message.payload.status,
            rcode_protocol::ActivityStatus::Succeeded
        );
        assert!(message.payload.content.contains(
            &rcode_protocol::short_session_id(&created.payload.meta.session_id)
        ));
        assert!(!message
            .payload
            .content
            .contains("private registered title"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("registered creation emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

struct RemoveDirOnDrop(std::path::PathBuf);

impl Drop for RemoveDirOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn new_command_missing_relative_directory_emits_failed_display_summary_once() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("command registry");
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut created = harness.subscribe(&topics::SESSION_CREATED);

        let relative = format!("rcode-missing-rel-dir-{}", uuid::Uuid::new_v4());
        let resolved = std::env::current_dir()
            .expect("read current directory")
            .join(&relative);
        assert!(!resolved.exists());
        let expected_io = std::fs::canonicalize(&resolved)
            .expect_err("missing directory must fail canonicalize");

        let (operation, operation_id) = common::operation_context_with_id();
        let result = common::execute_command_with_operation(
            &harness.root,
            &registry,
            Some(operation),
            &CommandContext::default(),
            &format!("/new -d {relative}"),
        )
        .await;
        let error = result.expect_err("missing relative directory returns Err to direct caller");

        assert!(!resolved.exists(), "missing directory must never be created");
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .expect("list active sessions")
            .is_empty());
        assert!(harness
            .controller
            .list_stored_sessions()
            .await
            .expect("list stored sessions")
            .is_empty());

        let message = messages.recv().await.expect("failed create operation message");
        assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
        assert_eq!(
            message.payload.kind,
            rcode_protocol::operation_message_kinds::SESSION_CREATE
        );
        assert_eq!(message.payload.status, ActivityStatus::Failed);
        assert!(message.payload.content.starts_with("Failed to create session:"));
        assert!(message
            .payload
            .content
            .contains(&resolved.display().to_string()));
        assert!(message.payload.content.contains(&expected_io.to_string()));
        assert!(message.payload.content.contains(&error.to_string()));
        assert_eq!(
            message.payload.content,
            format!("Failed to create session: {error}")
        );
        for wrapper in ["configuration error:", "I/O error:"] {
            assert!(!message.payload.content.contains(wrapper));
        }

        let completion = activity.recv().await.expect("failed create activity completion");
        assert_eq!(completion.payload.operation_id, operation_id);
        assert_eq!(completion.payload.status, ActivityStatus::Failed);
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("failed create emitted multiple operation messages"),
            _ = created.recv() => panic!("failed create emitted session.created"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn direct_create_missing_directory_emits_failed_display_summary_once() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let relative = format!("rcode-direct-missing-rel-dir-{}", uuid::Uuid::new_v4());
        let resolved = std::env::current_dir()
            .expect("current directory")
            .join(&relative);
        let expected_io =
            std::fs::canonicalize(&resolved).expect_err("missing directory fails canonicalize");

        let (operation, operation_id) = common::operation_context_with_id();
        let result = harness
            .controller
            .create_session(
                operation,
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(std::path::PathBuf::from(&relative)),
                None,
            )
            .await;
        let error = result.expect_err("direct create with missing directory fails");

        assert!(!resolved.exists());
        let message = messages.recv().await.expect("one failed create message");
        assert_eq!(message.payload.operation_id, Some(operation_id));
        assert_eq!(
            message.payload.kind,
            rcode_protocol::operation_message_kinds::SESSION_CREATE
        );
        assert_eq!(message.payload.status, ActivityStatus::Failed);
        assert_eq!(
            message.payload.content,
            format!("Failed to create session: {error}")
        );
        assert!(message
            .payload
            .content
            .contains(&resolved.display().to_string()));
        assert!(message.payload.content.contains(&expected_io.to_string()));
        for wrapper in ["configuration error:", "I/O error:"] {
            assert!(!message.payload.content.contains(wrapper));
        }
        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .unwrap()
            .is_empty());
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("direct create emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn create_session_non_directory_and_unknown_role_failures_include_display_reason() {
    within(async {
        let temp_root = std::env::temp_dir().join(format!(
            "rcode-session-dir-check-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&temp_root).expect("create temp directory");
        let _cleanup = RemoveDirOnDrop(temp_root.clone());
        let file_path = temp_root.join("regular-file");
        std::fs::write(&file_path, b"not a directory").expect("write temp file");
        let canonical_file = std::fs::canonicalize(&file_path).expect("canonicalize temp file");

        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);

        let (file_operation, file_operation_id) = common::operation_context_with_id();
        let file_result = harness
            .controller
            .create_session(
                file_operation,
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(file_path.clone()),
                None,
            )
            .await;
        let file_error = file_result.expect_err("file path must not be a session directory");
        let file_message = messages.recv().await.expect("non-directory failure message");
        assert_eq!(
            file_message.payload.operation_id,
            Some(file_operation_id)
        );
        assert_eq!(file_message.payload.kind, "session.create");
        assert_eq!(file_message.payload.status, ActivityStatus::Failed);
        assert_eq!(
            file_message.payload.content,
            format!("Failed to create session: {file_error}")
        );
        assert!(file_message
            .payload
            .content
            .contains(&canonical_file.display().to_string()));
        assert!(file_message.payload.content.contains("is not a directory"));
        assert!(!file_message.payload.content.contains("configuration error:"));
        assert!(!file_message.payload.content.contains("I/O error:"));

        let (role_operation, role_operation_id) = common::operation_context_with_id();
        let role_result = harness
            .controller
            .create_session(
                role_operation,
                None,
                Vec::new(),
                BTreeMap::new(),
                None,
                Some("missing-main-role-for-test".to_string()),
            )
            .await;
        let role_error = role_result.expect_err("unknown role must fail creation");
        let role_message = messages.recv().await.expect("unknown role failure message");
        assert_eq!(role_message.payload.operation_id, Some(role_operation_id));
        assert_eq!(role_message.payload.kind, "session.create");
        assert_eq!(role_message.payload.status, ActivityStatus::Failed);
        assert_eq!(
            role_message.payload.content,
            format!("Failed to create session: {role_error}")
        );
        assert!(role_message
            .payload
            .content
            .contains("unknown or ineligible main role 'missing-main-role-for-test'"));
        assert!(!role_message.payload.content.contains("configuration error:"));
        assert!(!role_message.payload.content.contains("I/O error:"));

        assert!(harness
            .controller
            .list_active_sessions()
            .await
            .unwrap()
            .is_empty());
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("unexpected extra operation message for failed create"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn create_session_concurrent_limit_failure_includes_display_reason() {
    within(async {
        let config = AgentRuntimeConfig {
            max_concurrent_sessions: 1,
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _, _| {}).await;
        let existing = harness.create_session().await;

        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let (operation, operation_id) = common::operation_context_with_id();
        let result = harness
            .controller
            .create_session(
                operation,
                None,
                Vec::new(),
                BTreeMap::new(),
                None,
                None,
            )
            .await;
        let error = result.expect_err("second concurrent session must hit limit");
        assert!(matches!(&error, CoreError::LimitExceeded { .. }));

        let message = messages.recv().await.expect("limit failure message");
        assert_eq!(message.payload.operation_id, Some(operation_id));
        assert_eq!(message.payload.kind, "session.create");
        assert_eq!(message.payload.status, ActivityStatus::Failed);
        assert_eq!(
            message.payload.content,
            format!("Failed to create session: {error}")
        );
        assert!(message.payload.content.contains("concurrent_sessions"));
        assert!(message.payload.content.contains("limit: 1"));
        assert_eq!(
            harness.controller.list_active_sessions().await.unwrap(),
            vec![existing]
        );
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("limit failure emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn create_session_existing_relative_directory_still_succeeds_canonically() {
    within(async {
        let cwd = std::env::current_dir().expect("current directory");
        let relative_name = format!(".rcode-rel-session-{}", uuid::Uuid::new_v4());
        let created_path = cwd.join(&relative_name);
        std::fs::create_dir(&created_path).expect("create relative session directory");
        let _cleanup = RemoveDirOnDrop(created_path.clone());
        let canonical_dir = std::fs::canonicalize(&created_path).expect("canonicalize dir");

        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let (operation, operation_id) = common::operation_context_with_id();
        let created = harness
            .controller
            .create_session(
                operation,
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(std::path::PathBuf::from(&relative_name)),
                None,
            )
            .await
            .expect("existing relative directory must create session")
            .outcome.meta;
        assert_eq!(created.directory.as_deref(), Some(canonical_dir.as_path()));

        let message = messages.recv().await.expect("success message");
        assert_eq!(message.payload.operation_id, Some(operation_id));
        assert_eq!(message.payload.kind, "session.create");
        assert_eq!(message.payload.status, ActivityStatus::Succeeded);
        assert_eq!(
            message.payload.content,
            format!(
                "Created session {}",
                rcode_protocol::short_session_id(&created.session_id)
            )
        );
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn registered_model_command_uses_frozen_presets_and_preserves_fallbacks() {
    within(async {
        let mut config = AgentRuntimeConfig::default();
        config.fallback_models = vec!["p/c:default".to_string()];
        config.model_presets.insert("fast".to_string(), vec![
            "p/a:default".to_string(), "p/b:high".to_string(),
        ]);
        config.model_presets.insert("also".to_string(), vec![
            "p/a:default".to_string(), "p/d:default".to_string(),
        ]);
        let harness = Harness::start(&config, |_root, _, _| {}).await;
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let session = harness.create_session().await;
        let context = CommandContext {
            session_id: Some(session.session_id.clone()),
            ..CommandContext::default()
        };
        let mut reloaded = config.clone();
        reloaded.model_presets.insert("fast".to_string(), vec!["p/new:default".to_string()]);
        harness.config_source.propose_reload(&harness.root, common::config_document(&reloaded))
            .await.expect("reload");
        let output = common::execute_command(&registry, &harness.root, &context, "/model @fast")
            .await.expect("registered model command");
        assert!(!output.is_error);
        let current = harness.controller.list_active_sessions().await.unwrap().into_iter().next().unwrap();
        assert_eq!(current.metadata.get(session_metadata_keys::MODEL).map(String::as_str), Some("p/a:default"));
        assert_eq!(current.metadata.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str), Some("p/b:high,p/c:default"));
        let output = common::execute_command(&registry, &harness.root, &context, "/model @fast @also")
            .await.expect("registered explicit fallback command");
        assert!(!output.is_error);
        let current = harness.controller.list_active_sessions().await.unwrap().into_iter().next().unwrap();
        assert_eq!(current.metadata.get(session_metadata_keys::MODEL_FALLBACKS).map(String::as_str), Some("p/b:high,p/d:default"));
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn model_command_inspects_and_updates_session_metadata() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        common::execute_command(&registry, &harness.root, &CommandContext::default(), "/new \"model session\"")
            .await
            .expect("create model test session");
        let session = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list model test session")
            .into_iter()
            .next()
            .expect("model test session is active");
        assert_eq!(session.title.as_deref(), Some("model session"));
        let context = CommandContext {
            session_id: Some(session.session_id.clone()),
            ..CommandContext::default()
        };

        let custom_metadata = BTreeMap::from([(
            "custom".to_string(),
            Some("preserved".to_string()),
        )]);
        harness.controller.update_session_metadata(common::operation_context(), &session.session_id, custom_metadata).await.expect("seed unrelated metadata").outcome;

        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model inspects current selections");
        assert!(!inspected.is_error);
        assert!(inspected.content.contains(&format!(
            "session {} model: openai/gpt-4o-mini:default",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: (empty)",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "usage: {}",
            rcode_command_contract::model_command_spec().usage()
        )));
        let malformed_model = common::execute_command(&registry, &harness.root, &context, "/model reset extra")
            .await;
        assert!(malformed_model.is_err());

        let configured = common::execute_command(&registry, &harness.root, &context, "/model \"openai/gpt-4.1:high\" \"anthropic/claude-sonnet-4:default\" openai/o3:default")
            .await
            .expect("/model sets the primary and fallback models");
        assert_eq!(
            configured.content,
            format!("updated model configuration for session {}", session.session_id.0)
        );
        let current = harness
            .controller
            .list_active_sessions()
            .await
            .expect("read model overrides")
            .into_iter()
            .next()
            .expect("model test session remains active");
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("anthropic/claude-sonnet-4:default,openai/o3:default")
        );
        assert_eq!(current.metadata.get("custom").map(String::as_str), Some("preserved"));

        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model reads updated selections");
        assert!(inspected.content.contains(&format!(
            "session {} model: openai/gpt-4.1:high",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: anthropic/claude-sonnet-4:default,openai/o3:default",
            session.session_id.0
        )));

        let fallbacks = common::execute_command(&registry, &harness.root, &context, "/model fallbacks openai/o3:low,anthropic/claude-3:default")
            .await
            .expect("/model fallbacks replaces the fallback list");
        assert_eq!(
            fallbacks.content,
            format!("updated model fallbacks for session {}", session.session_id.0)
        );
        let invalid = common::execute_command(&registry, &harness.root, &context, "/model fallbacks openai/invalid-model")
            .await
            .expect("invalid fallback syntax returns an error output");
        assert!(invalid.is_error);
        let invalid_primary = common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/model openai/gpt-4.1",
        )
        .await
        .expect("suffixless primary returns an error output");
        assert!(invalid_primary.is_error);
        let current = harness
            .controller
            .list_active_sessions()
            .await
            .expect("invalid model input leaves metadata readable")
            .into_iter()
            .next()
            .expect("model test session remains active");
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("openai/o3:low,anthropic/claude-3:default")
        );

        let cleared = common::execute_command(&registry, &harness.root, &context, "/model fallbacks clear")
            .await
            .expect("/model fallbacks clear stores an empty fallback list");
        assert_eq!(
            cleared.content,
            format!("cleared model fallbacks for session {}", session.session_id.0)
        );
        let current = harness
            .controller
            .list_active_sessions()
            .await
            .expect("read cleared metadata")
            .into_iter()
            .next()
            .expect("model test session remains active");
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("")
        );
        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model reads the present empty fallback list");
        assert!(inspected.content.contains(&format!(
            "session {} model: openai/gpt-4.1:high",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: (empty)",
            session.session_id.0
        )));
        let configured = common::execute_command(&registry, &harness.root, &context, "/model anthropic/claude-3:default openai/o3:default")
            .await
            .expect("/model can set model overrides before reset");
        assert!(!configured.is_error);
        let reset = common::execute_command(&registry, &harness.root, &context, "/model reset")
            .await
            .expect("/model reset copies both current defaults");
        assert_eq!(
            reset.content,
            format!(
                "reset model overrides for session {}; copied current defaults",
                session.session_id.0
            )
        );
        let current = harness
            .controller
            .list_active_sessions()
            .await
            .expect("read reset metadata")
            .into_iter()
            .next()
            .expect("model test session remains active");
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("openai/gpt-4o-mini:default")
        );
        assert_eq!(
            current
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("")
        );
        assert_eq!(current.metadata.get("custom").map(String::as_str), Some("preserved"));

        let no_session = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/model")
            .await
            .expect("/model without a session returns an error output");
        assert!(no_session.is_error);
        assert_eq!(no_session.content, "no session is focused");

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn model_fallbacks_clear_and_reset_distinguish_empty_list_from_global_defaults() {
    within(async {
        let config = AgentRuntimeConfig {
            fallback_models: vec!["global/fallback:default".to_string()],
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |_root, _providers, _tools| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        let session = harness.create_session().await;
        let context = CommandContext {
            session_id: Some(session.session_id.clone()),
            ..CommandContext::default()
        };
        let model_key = session_metadata_keys::MODEL;
        let fallbacks_key = session_metadata_keys::MODEL_FALLBACKS;
        let current_fallbacks = |harness: &Harness| {
            let controller = Arc::clone(&harness.controller);
            async move {
                controller
                    .list_active_sessions()
                    .await
                    .expect("read model overrides")
                    .into_iter()
                    .next()
                    .expect("model test session remains active")
            }
        };

        let initial = current_fallbacks(&harness).await;
        assert_eq!(
            initial.metadata.get(model_key).map(String::as_str),
            Some("openai/gpt-4o-mini:default")
        );
        assert_eq!(
            initial.metadata.get(fallbacks_key).map(String::as_str),
            Some("global/fallback:default")
        );
        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model query reports initialized selections");
        assert!(inspected.content.contains(&format!(
            "session {} model: openai/gpt-4o-mini:default",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: global/fallback:default",
            session.session_id.0
        )));

        let primary_only = common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/model openai/gpt-4.1:high",
        )
        .await
        .expect("/model without fallback tokens stores an empty fallback list");
        assert_eq!(
            primary_only.content,
            format!(
                "updated model configuration for session {}",
                session.session_id.0
            )
        );
        let current = current_fallbacks(&harness).await;
        assert_eq!(
            current.metadata.get(model_key).map(String::as_str),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            current.metadata.get(fallbacks_key).map(String::as_str),
            Some("")
        );

        let reset_fallbacks = common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/model fallbacks reset",
        )
        .await
        .expect("/model fallbacks reset copies only the global fallback list");
        assert_eq!(
            reset_fallbacks.content,
            format!(
                "reset model fallbacks for session {}; copied current defaults",
                session.session_id.0
            )
        );
        let current = current_fallbacks(&harness).await;
        assert_eq!(
            current.metadata.get(model_key).map(String::as_str),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            current.metadata.get(fallbacks_key).map(String::as_str),
            Some("global/fallback:default")
        );
        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model query reports reset fallbacks");
        assert!(inspected.content.contains(&format!(
            "session {} model: openai/gpt-4.1:high",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: global/fallback:default",
            session.session_id.0
        )));

        let clear_fallbacks = common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/model fallbacks clear",
        )
        .await
        .expect("/model fallbacks clear stores an empty fallback list");
        assert_eq!(
            clear_fallbacks.content,
            format!("cleared model fallbacks for session {}", session.session_id.0)
        );
        let current = current_fallbacks(&harness).await;
        assert_eq!(
            current.metadata.get(model_key).map(String::as_str),
            Some("openai/gpt-4.1:high")
        );
        assert_eq!(
            current.metadata.get(fallbacks_key).map(String::as_str),
            Some("")
        );
        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model query reports cleared fallbacks");
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: (empty)",
            session.session_id.0
        )));

        let reset = common::execute_command(&registry, &harness.root, &context, "/model reset")
            .await
            .expect("/model reset copies both current defaults");
        assert_eq!(
            reset.content,
            format!(
                "reset model overrides for session {}; copied current defaults",
                session.session_id.0
            )
        );
        let current = current_fallbacks(&harness).await;
        assert_eq!(
            current.metadata.get(model_key).map(String::as_str),
            Some("openai/gpt-4o-mini:default")
        );
        assert_eq!(
            current.metadata.get(fallbacks_key).map(String::as_str),
            Some("global/fallback:default")
        );
        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model query reports copied current defaults");
        assert!(inspected.content.contains(&format!(
            "session {} model: openai/gpt-4o-mini:default",
            session.session_id.0
        )));
        assert!(inspected.content.contains(&format!(
            "session {} model_fallbacks: global/fallback:default",
            session.session_id.0
        )));
        let invalid = common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/model fallbacks reset extra",
        )
        .await;
        assert!(invalid.is_err());

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn model_catalog_commands_are_sessionless_and_publish_one_root_refresh_summary() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, providers, _tools| {
            let provider = common::FakeProvider::new(
                "catalog-provider",
                Arc::new(|_, _, _| Box::pin(async { panic!("catalog commands must not call providers") })),
            );
            providers.declare_provider(common::as_provider(provider));
        })
        .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent command registry");
        let fork = harness.root.fork();
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut activities = harness.subscribe(&topics::ACTIVITY_COMPLETED);

        let listed = common::execute_command(
            &registry,
            &fork,
            &CommandContext::default(),
            "/model ls catalog-provider",
        )
        .await
        .expect("catalog query works without a focused session");
        assert!(!listed.is_error);
        assert!(listed.content.contains("catalog-provider"));

        let unknown_provider = common::execute_command(
            &registry,
            &fork,
            &CommandContext::default(),
            "/model ls private-unconfigured-provider",
        )
        .await
        .expect("unknown provider is a user-facing query error");
        assert!(unknown_provider.is_error);
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("catalog queries must not publish operation messages"),
            _ = activities.recv() => panic!("catalog queries must not publish activity completions"),
            _ = tokio::task::yield_now() => {}
        }

        let (expected_status, expected_summary) =
            harness.providers.model_catalog_snapshot().refresh_summary();
        let source = rcode_protocol::OperationSource::cli(false);
        let (operation, operation_id) = common::operation_context_with_id();
        let refreshed = common::execute_command_with_operation(
            &fork,
            &registry,
            Some(operation.with_source(source.clone())),
            &CommandContext::default(),
            "/model refresh catalog-provider",
        )
        .await
        .expect("explicit refresh works without a focused session");
        assert_eq!(refreshed.content, expected_summary);
        assert!(!refreshed.is_error);

        let message = messages.recv().await.expect("one global refresh message");
        assert_eq!(message.scope_id, harness.root.id());
        assert_eq!(message.payload.kind, "model.catalog.refresh");
        assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
        assert_eq!(message.payload.source, source);
        assert_eq!(message.payload.status, expected_status);
        assert_eq!(message.payload.content, expected_summary);

        let activity = activities.recv().await.expect("one refresh activity");
        assert_eq!(activity.scope_id, harness.root.id());
        assert_eq!(activity.payload.kind, "model.catalog.refresh");
        assert_eq!(activity.payload.operation_id, operation_id);
        assert_eq!(activity.payload.session_id, None);
        assert_eq!(activity.payload.status, expected_status);
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("one refresh must publish only one operation message"),
            _ = activities.recv() => panic!("one refresh must publish only one activity completion"),
            _ = tokio::task::yield_now() => {}
        }

        let (operation, operation_id) = common::operation_context_with_id();
        let failed = common::execute_command_with_operation(
            &fork,
            &registry,
            Some(operation.with_source(source.clone())),
            &CommandContext::default(),
            "/model refresh private-unconfigured-provider",
        )
        .await;
        assert!(failed.is_err());
        let failed_message = messages.recv().await.expect("failed refresh message");
        assert_eq!(failed_message.scope_id, harness.root.id());
        assert_eq!(failed_message.payload.operation_id, Some(operation_id.clone()));
        assert_eq!(failed_message.payload.kind, "model.catalog.refresh");
        assert_eq!(failed_message.payload.status, rcode_protocol::ActivityStatus::Failed);
        assert_eq!(
            failed_message.payload.content,
            "Model catalog refresh failed."
        );
        assert!(!failed_message
            .payload
            .content
            .contains("private-unconfigured-provider"));
        let failed_activity = activities.recv().await.expect("failed refresh activity");
        assert_eq!(failed_activity.scope_id, harness.root.id());
        assert_eq!(failed_activity.payload.operation_id, operation_id);
        assert_eq!(failed_activity.payload.session_id, None);
        assert_eq!(
            failed_activity.payload.status,
            rcode_protocol::ActivityStatus::Failed
        );
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("failed refresh must not publish duplicate messages"),
            _ = activities.recv() => panic!("failed refresh must not publish duplicate activities"),
            _ = tokio::task::yield_now() => {}
        }

        harness.stop().await;
    })
    .await;
}

struct CancelledModelCatalogProducer;

#[async_trait]
impl rcode_protocol::ModelCatalogProducer for CancelledModelCatalogProducer {
    fn snapshot(&self) -> rcode_protocol::ModelCatalogSnapshot {
        rcode_protocol::ModelCatalogSnapshot::default()
    }

    async fn refresh(
        &self,
        _scope: &rcode_core::Scope,
        _provider_id: Option<&str>,
    ) -> CoreResult<rcode_protocol::ModelCatalogSnapshot> {
        Err(CoreError::Cancelled)
    }
}

#[tokio::test]
async fn model_catalog_refresh_cancellation_reports_cancelled_at_root() {
    within(async {
        let producer = Arc::new(CancelledModelCatalogProducer);
        let producer_for_setup = Arc::clone(&producer);
        let harness = Harness::start(
            &AgentRuntimeConfig::default(),
            move |root, _providers, _tools| {
                let registry = root.get_or_init_service::<rcode_protocol::ProviderRegistry, _>(|| {
                    Arc::new(rcode_protocol::ProviderRegistry::new(root))
                });
                let owner = registry
                    .claim_owner("cancelled_catalog_test", rcode_protocol::ProviderDeclaration::physical(|_| Ok(Vec::new())))
                    .expect("configured catalog producer owner");
                let producer: Arc<dyn rcode_protocol::ModelCatalogProducer> = producer_for_setup;
                owner
                    .install_catalog(Arc::downgrade(&producer))
                    .expect("install test catalog producer");
            },
        )
        .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent command registry");
        let fork = harness.root.fork();
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut activities = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let source = rcode_protocol::OperationSource::cli(false);
        let (operation, operation_id) = common::operation_context_with_id();
        let result = common::execute_command_with_operation(
            &fork,
            &registry,
            Some(operation.with_source(source)),
            &CommandContext::default(),
            "/model refresh",
        )
        .await;
        assert!(matches!(result, Err(CoreError::Cancelled)));

        let message = messages.recv().await.expect("cancelled refresh message");
        assert_eq!(message.scope_id, harness.root.id());
        assert_eq!(message.payload.operation_id, Some(operation_id.clone()));
        assert_eq!(message.payload.status, rcode_protocol::ActivityStatus::Cancelled);
        assert_eq!(
            message.payload.content,
            "Model catalog refresh cancelled."
        );
        let activity = activities.recv().await.expect("cancelled refresh activity");
        assert_eq!(activity.scope_id, harness.root.id());
        assert_eq!(activity.payload.operation_id, operation_id);
        assert_eq!(
            activity.payload.status,
            rcode_protocol::ActivityStatus::Cancelled
        );
        assert_eq!(activity.payload.session_id, None);
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("cancelled refresh must not publish duplicate messages"),
            _ = activities.recv() => panic!("cancelled refresh must not publish duplicate activities"),
            _ = tokio::task::yield_now() => {}
        }

        harness.stop().await;
        drop(producer);
    })
    .await;
}

struct ObservedStore {
    inner: Arc<common::MemoryStore>,
    delete_calls: AtomicUsize,
    active_leases_at_delete: AtomicUsize,
    fail_delete: AtomicBool,
    delete_entered: Gate,
}

impl ObservedStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: common::MemoryStore::new(),
            delete_calls: AtomicUsize::new(0),
            active_leases_at_delete: AtomicUsize::new(0),
            fail_delete: AtomicBool::new(false),
            delete_entered: Gate::new(),
        })
    }
}

#[async_trait]
impl SessionStore for ObservedStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.inner.create_session(meta).await
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        self.inner.list_sessions().await
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.inner.load_session(session_id).await
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        self.inner.update_session_metadata(session_id, metadata).await
    }

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: rcode_protocol::SessionModelPatch,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        self.inner.patch_session_model(session_id, patch).await
    }

    async fn initialize_session_settings(
        &self,
        session_id: &SessionId,
        initializer: &dyn rcode_protocol::SessionSettingsInitializer,
    ) -> CoreResult<rcode_protocol::StoreModelPatchOutcome> {
        self.inner
            .initialize_session_settings(session_id, initializer)
            .await
    }

    async fn delete_session(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<rcode_protocol::StoreDeleteOutcome> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        self.active_leases_at_delete
            .store(self.inner.active_lease_count(), Ordering::SeqCst);
        self.delete_entered.open();
        if self.fail_delete.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "test_store".to_string(),
                message: "store lock contention".to_string(),
            });
        }
        self.inner.delete_session(session_id).await
    }

    async fn lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        self.inner.lease_session(session_id).await
    }
}

fn stored_meta(id: &str) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: Some("stored".to_string()),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        directory: None,
        extra: serde_json::Map::new(),
    }
}

fn command_context(session_id: &SessionId) -> CommandContext {
    CommandContext {
        session_id: Some(session_id.clone()),
        ..CommandContext::default()
    }
}

async fn seed_history(store: &ObservedStore, session_id: &SessionId, agent: &str, content: &str) {
    let lease = store.lease_session(session_id).await.expect("seed lease");
    lease
        .append_message(&AgentId::new(agent), DialogMessage::user(content, 1))
        .await
        .expect("seed message");
    lease.release().await.expect("release seed lease");
}


#[tokio::test]
async fn confirmed_delete_removes_live_and_stored_history_without_touching_siblings() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let focused = harness.create_session().await;
        let target = harness.create_session().await;
        let archived = stored_meta("archived-session");
        store.create_session(archived.clone()).await.unwrap();
        let keyword = stored_meta("confirm");
        store.create_session(keyword.clone()).await.unwrap();
        seed_history(&store, &focused.session_id, "focused-agent", "keep").await;
        seed_history(&store, &target.session_id, "root", "remove root").await;
        seed_history(&store, &target.session_id, "child", "remove child").await;
        seed_history(&store, &archived.session_id, "archived-agent", "remove stored").await;
        seed_history(&store, &keyword.session_id, "keyword-agent", "remove keyword").await;
        let sibling_history = store.inner.session_messages(&focused.session_id);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        let mut status_updates = harness
            .root
            .event_bus()
            .subscribe(
                &topics::STATUS_BAR_UPDATED,
                rcode_core::ScopeFilter::Exact(harness.root.id()),
            )
            .unwrap();

        let (operation, operation_id) = common::operation_context_with_id();
        let deleted_target = harness
            .controller
            .delete_session_confirmed(operation, &target.session_id)
            .await
            .unwrap();
        assert_eq!(deleted_target.operation_id, operation_id);
        assert_eq!(
            deleted_target.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(deleted_target.outcome.was_live);
        let closed_event = closed.recv().await.unwrap();
        let deleted_event = deleted.recv().await.expect("live deletion event");
        assert_eq!(closed_event.payload.session_id, target.session_id);
        assert_eq!(deleted_event.payload.session_id, target.session_id);
        assert_eq!(
            closed_event.payload.operation_id,
            Some(operation_id.clone())
        );
        assert_eq!(deleted_event.payload.operation_id, Some(operation_id));
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(closed_event.id < deleted_event.id);
        let status_update = status_updates.recv().await.expect("live deletion invalidation");
        assert_eq!(status_update.scope_id, harness.root.id());
        assert_eq!(status_update.payload.session_id, None);
        assert_eq!(
            status_update.payload.key.as_deref(),
            Some("live_session_count")
        );
        assert!(store.inner.session_messages(&target.session_id).is_empty());
        assert_eq!(store.inner.session_messages(&focused.session_id), sibling_history);
        assert!(!store
            .list_sessions()
            .await
            .unwrap()
            .iter()
            .any(|meta| meta.session_id == target.session_id));
        assert_eq!(
            harness.controller.list_active_sessions().await.unwrap(),
            vec![focused.clone()]
        );

        let loads_before = store.inner.load_session_calls();
        let (operation, operation_id) = common::operation_context_with_id();
        let deleted_archived = harness
            .controller
            .delete_session_confirmed(operation, &archived.session_id)
            .await
            .unwrap();
        assert_eq!(deleted_archived.operation_id, operation_id);
        assert_eq!(
            deleted_archived.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(!deleted_archived.outcome.was_live);
        assert_eq!(store.inner.load_session_calls(), loads_before);
        let deleted_event = deleted.recv().await.expect("stored-only deletion event");
        assert_eq!(deleted_event.payload.session_id, archived.session_id);
        assert_eq!(deleted_event.payload.operation_id, Some(operation_id));
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(store.inner.session_messages(&archived.session_id).is_empty());
        let remaining_stored = store.list_sessions().await.unwrap();
        assert_eq!(remaining_stored.len(), 2);
        assert!(remaining_stored.iter().any(|meta| meta.session_id == focused.session_id));
        assert!(remaining_stored.iter().any(|meta| meta.session_id == keyword.session_id));
        assert_eq!(store.inner.session_messages(&focused.session_id), sibling_history);

        let keyword_loads_before = store.inner.load_session_calls();
        let (operation, operation_id) = common::operation_context_with_id();
        let deleted_keyword = harness
            .controller
            .delete_session_confirmed(operation, &keyword.session_id)
            .await
            .unwrap();
        assert_eq!(deleted_keyword.operation_id, operation_id);
        assert_eq!(
            deleted_keyword.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(!deleted_keyword.outcome.was_live);
        assert_eq!(store.inner.load_session_calls(), keyword_loads_before);
        let deleted_event = deleted.recv().await.expect("keyword-session deletion event");
        assert_eq!(deleted_event.payload.session_id, keyword.session_id);
        assert_eq!(deleted_event.payload.operation_id, Some(operation_id));
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(store.inner.session_messages(&keyword.session_id).is_empty());
        assert_eq!(store.list_sessions().await.unwrap(), vec![focused.clone()]);
        assert_eq!(store.inner.session_messages(&focused.session_id), sibling_history);
        assert_eq!(
            harness.controller.list_active_sessions().await.unwrap(),
            vec![focused]
        );
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("stored-only deletion emitted session.closed"),
            _ = status_updates.recv() => panic!("stored-only deletion emitted a status invalidation"),
            _ = deleted.recv() => panic!("unexpected duplicate session.deleted event"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn direct_store_delete_does_not_publish_session_deleted() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let target = stored_meta("direct-store-delete");
        store.create_session(target.clone()).await.unwrap();
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);

        assert_eq!(
            store.delete_session(&target.session_id).await.unwrap(),
            rcode_protocol::StoreDeleteOutcome::Deleted
        );
        assert_eq!(
            store.delete_session(&target.session_id).await.unwrap(),
            rcode_protocol::StoreDeleteOutcome::NotFound
        );
        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("direct store deletion emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}
#[tokio::test]
async fn confirmed_delete_returns_typed_missing_and_partial_outcomes() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);

        let missing_id = SessionId::new("missing-delete-target");
        let (missing_operation, missing_operation_id) = common::operation_context_with_id();
        let missing = harness
            .controller
            .delete_session_confirmed(missing_operation, &missing_id)
            .await
            .expect("confirmed deletion of an absent session");
        assert_eq!(missing.operation_id, missing_operation_id);
        assert_eq!(
            missing.outcome.status,
            rcode_protocol::SessionDeleteStatus::NotFound
        );
        assert!(!missing.outcome.was_live);
        let missing_activity = activity.recv().await.expect("missing deletion completion");
        assert_eq!(
            missing_activity.payload.operation_id,
            missing_operation_id
        );
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("missing deletion emitted session.closed"),
            _ = deleted.recv() => panic!("missing deletion emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }

        let target = harness.create_session().await;
        let creation_activity = activity.recv().await.expect("session creation completion");
        assert_eq!(creation_activity.payload.kind, "session.create");
        assert_eq!(
            store.delete_session(&target.session_id).await.unwrap(),
            rcode_protocol::StoreDeleteOutcome::Deleted
        );
        let (partial_operation, partial_operation_id) = common::operation_context_with_id();
        let partial = harness
            .controller
            .delete_session_confirmed(partial_operation, &target.session_id)
            .await
            .expect("live close followed by a missing store deletion");
        assert_eq!(partial.operation_id, partial_operation_id);
        assert_eq!(
            partial.outcome.status,
            rcode_protocol::SessionDeleteStatus::ClosedButNotDeleted
        );
        assert!(partial.outcome.was_live);
        let close_event = closed.recv().await.expect("partial delete closed event");
        assert_eq!(close_event.payload.session_id, target.session_id);
        assert_eq!(
            close_event.payload.operation_id,
            Some(partial_operation_id.clone())
        );
        let completion = activity.recv().await.expect("partial delete completion");
        assert_eq!(completion.payload.operation_id, partial_operation_id);
        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("partial deletion emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}


#[tokio::test]
async fn confirmed_delete_reports_partial_and_failure_display_summaries_without_erasing_history() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let target = harness.create_session().await;
        let sibling = harness.create_session().await;
        seed_history(&store, &target.session_id, "root", "preserve on failure").await;
        let history = store.inner.session_messages(&target.session_id);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let mut status_updates = harness
            .root
            .event_bus()
            .subscribe(
                &topics::STATUS_BAR_UPDATED,
                rcode_core::ScopeFilter::Exact(harness.root.id()),
            )
            .unwrap();
        store.fail_delete.store(true, Ordering::SeqCst);

        let source = rcode_protocol::OperationSource::rpc();
        let (operation, operation_id) = common::operation_context_with_id();
        let operation = operation.with_source(source);
        let live_result = harness
            .controller
            .delete_session_confirmed(operation, &target.session_id)
            .await
            .unwrap();
        assert_eq!(live_result.operation_id, operation_id);
        assert_eq!(
            live_result.outcome.status,
            rcode_protocol::SessionDeleteStatus::ClosedButNotDeleted
        );
        assert!(live_result.outcome.was_live);
        assert_eq!(closed.recv().await.unwrap().payload.session_id, target.session_id);
        let status_update = status_updates.recv().await.expect("live-close invalidation");
        assert_eq!(status_update.scope_id, harness.root.id());
        assert_eq!(status_update.payload.session_id, None);
        assert_eq!(
            status_update.payload.key.as_deref(),
            Some("live_session_count")
        );
        let partial_message = messages
            .recv()
            .await
            .expect("partial deletion operation message");
        assert_eq!(partial_message.payload.kind, "session.delete");
        assert_eq!(
            partial_message.payload.operation_id,
            Some(operation_id.clone())
        );
        assert_eq!(partial_message.payload.source, source);
        assert_eq!(
            partial_message.payload.status,
            rcode_protocol::ActivityStatus::Partial
        );
        let partial_summary = partial_message.payload.content.to_ascii_lowercase();
        assert_eq!(
            partial_summary,
            "closed session, but deletion could not be completed"
        );
        assert!(partial_summary.contains("closed"));
        assert!(partial_summary.contains("deletion could not be completed"));
        assert!(!partial_message
            .payload
            .content
            .contains("preserve on failure"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("partial deletion emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), vec![sibling.clone()]);
        assert_eq!(store.inner.session_messages(&target.session_id), history);
        assert!(store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == target.session_id));

        let archived = stored_meta("failed-stored-delete");
        store.create_session(archived.clone()).await.unwrap();
        seed_history(
            &store,
            &archived.session_id,
            "archived-agent",
            "private archived history",
        )
        .await;
        let archived_history = store.inner.session_messages(&archived.session_id);
        let stored_source = rcode_protocol::OperationSource::Internal;
        let (operation, operation_id) = common::operation_context_with_id();
        let operation = operation.with_source(stored_source);
        let stored_result = harness
            .controller
            .delete_session_confirmed(operation, &archived.session_id)
            .await;
        assert!(matches!(
            &stored_result,
            Err(CoreError::External { extension, message })
                if extension == "test_store" && message == "store lock contention"
        ));
        let stored_error = stored_result.expect_err("stored delete must fail");
        let stored_message = messages
            .recv()
            .await
            .expect("stored delete failure operation message");
        assert_eq!(stored_message.payload.kind, "session.delete");
        assert_eq!(
            stored_message.payload.operation_id,
            Some(operation_id.clone())
        );
        assert_eq!(stored_message.payload.source, stored_source);
        assert_eq!(
            stored_message.payload.status,
            rcode_protocol::ActivityStatus::Failed
        );
        assert_eq!(
            stored_message.payload.content,
            format!("Failed to delete session: {stored_error}")
        );
        assert!(stored_message
            .payload
            .content
            .contains("store lock contention"));
        for wrapper in ["extension 'test_store' error:", "configuration error:", "I/O error:"] {
            assert!(!stored_message.payload.content.contains(wrapper));
        }
        assert!(!stored_message
            .payload
            .content
            .contains("private archived history"));
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("stored partial deletion emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        assert!(store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == archived.session_id));
        assert_eq!(
            store.inner.session_messages(&archived.session_id),
            archived_history
        );
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("failed stored-only deletion emitted session.closed"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
            _ = status_updates.recv() => panic!("stored-only deletion emitted a status invalidation"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("failed deletion emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn busy_confirmed_delete_settles_turn_before_deletion_and_keeps_sibling_available() {
    within(async {
        let store = ObservedStore::new();
        let provider_gate = Gate::new();
        let after_entered = Gate::new();
        let after_release = Gate::new();
        let provider = common::FakeProvider::new(
            "fake",
            Arc::new({
                let provider_gate = provider_gate.clone();
                move |_scope, request, _index| {
                    let blocked = request.messages.iter().any(|message| message.content == "block");
                    let provider_gate = provider_gate.clone();
                    Box::pin(async move {
                        if blocked {
                            provider_gate.wait().await;
                        }
                        Ok(common::text_response("reply"))
                    })
                }
            }),
        );
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            auto_create_session: true,
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |root, providers, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
            providers.declare_provider(common::as_provider(provider.clone()));
            let entered = after_entered.clone();
            let release = after_release.clone();
            root.hooks()
                .register(&hooks::SESSION_AFTER_TURN, 0, move |_scope, payload| {
                    let blocked = payload.event.turn_id == TurnId::new("busy");
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        if blocked {
                            entered.open();
                            release.wait().await;
                        }
                        Ok(HookOutcome::Continue)
                    })
                })
                .unwrap();
        })
        .await;
        let target = harness.create_session().await;
        let sibling = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        harness.submit(&target.session_id, "busy", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;
        assert_eq!(store.inner.active_lease_count(), 1);

        let (operation, operation_id) = common::operation_context_with_id();
        let delete_task = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = target.session_id.clone();
            async move { controller.delete_session_confirmed(operation, &session_id).await }
        });
        after_entered.wait().await;
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("turn completed while the after-turn hook was held"),
            _ = closed.recv() => panic!("session.closed preceded the authoritative turn terminal"),
            _ = tokio::task::yield_now() => {}
        }
        assert!(!delete_task.is_finished());
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        assert_eq!(store.inner.active_lease_count(), 1);
        assert!(harness.controller.attach_session(common::operation_context(), &target.session_id).await.is_err());

        harness.submit(&target.session_id, "late", "late").await;
        let late = Harness::next_completion(&mut completed, &TurnId::new("late")).await;
        assert_eq!(late.status, TurnCompletionStatus::Failed);
        harness.submit(&sibling.session_id, "sibling", "quick").await;
        let sibling_done = Harness::next_completion(&mut completed, &TurnId::new("sibling")).await;
        assert_eq!(sibling_done.status, TurnCompletionStatus::Completed);
        common::wait_until(|| store.inner.active_lease_count() == 1).await;
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);

        after_release.open();
        let busy_event = completed.recv().await.expect("busy turn terminal event");
        assert_eq!(busy_event.payload.turn_id, TurnId::new("busy"));
        assert_eq!(busy_event.payload.status, TurnCompletionStatus::Cancelled);
        let closed_event = closed.recv().await.expect("close follows turn terminal");
        assert_eq!(closed_event.payload.session_id, target.session_id);
        assert!(busy_event.id < closed_event.id);
        let deleted_event = deleted.recv().await.expect("delete follows session.closed");
        assert_eq!(deleted_event.payload.session_id, target.session_id);
        assert!(closed_event.id < deleted_event.id);
        let deletion = delete_task.await.unwrap().unwrap();
        assert_eq!(deletion.operation_id, operation_id);
        assert_eq!(
            deletion.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(deletion.outcome.was_live);
        assert_eq!(store.active_leases_at_delete.load(Ordering::SeqCst), 0);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.list_sessions().await.unwrap(), vec![sibling]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn failed_worker_delete_never_attempts_store_deletion() {
    within(async {
        let store = ObservedStore::new();
        let provider = common::FakeProvider::new(
            "fake",
            Arc::new(|_scope, _request, _index| {
                Box::pin(async move { panic!("test worker failure") })
            }),
        );
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |root, providers, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
            providers.declare_provider(common::as_provider(provider.clone()));
        })
        .await;
        let target = harness.create_session().await;
        harness.submit(&target.session_id, "panic", "panic").await;
        common::wait_until(|| provider.call_count() == 1).await;
        let deleted = harness
            .controller
            .delete_session_confirmed(common::operation_context(), &target.session_id)
            .await
            .unwrap();
        assert_eq!(
            deleted.outcome.status,
            rcode_protocol::SessionDeleteStatus::ClosedButNotDeleted
        );
        assert!(deleted.outcome.was_live);
        assert!(harness.controller.list_active_sessions().await.unwrap().is_empty());
        assert!(store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == target.session_id));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn held_lease_and_cancelled_caller_still_finish_before_drain() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let stored = stored_meta("held-session");
        store.create_session(stored.clone()).await.unwrap();
        let holder = store.lease_session(&stored.session_id).await.unwrap();
        let deletion_task = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = stored.session_id.clone();
            async move {
                controller
                    .delete_session_confirmed(common::operation_context(), &session_id)
                    .await
            }
        });
        store.delete_entered.wait().await;
        assert!(!deletion_task.is_finished());
        assert!(harness.controller.attach_session(common::operation_context(), &stored.session_id).await.is_err());
        deletion_task.abort();
        let _ = deletion_task.await;

        let drain = tokio::spawn({
            let extension = harness.extension.clone();
            let root = harness.root.clone();
            async move { extension.quiesce(&root, QuiescePhase::DrainObservers).await }
        });
        let mut sealed = false;
        for _ in 0..100_000 {
            if matches!(
                harness.controller.attach_session(common::operation_context(), &SessionId::new("probe")).await,
                Err(CoreError::Cancelled)
            ) {
                sealed = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(sealed, "observer drain must install its admission seal");
        for _ in 0..32 {
            tokio::task::yield_now().await;
            assert!(!drain.is_finished(), "drain passed an admitted deletion");
        }
        holder.release().await.unwrap();
        drain.await.unwrap().unwrap();
        assert!(store.list_sessions().await.unwrap().is_empty());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn live_only_close_keeps_history_and_direct_delete_waits_for_its_worker() {
    within(async {
        let store = ObservedStore::new();
        let provider_gate = Gate::new();
        let after_entered = Gate::new();
        let after_release = Gate::new();
        let provider = common::FakeProvider::new(
            "fake",
            Arc::new({
                let provider_gate = provider_gate.clone();
                move |_scope, _request, _index| {
                    let provider_gate = provider_gate.clone();
                    Box::pin(async move {
                        provider_gate.wait().await;
                        Ok(common::text_response("reply"))
                    })
                }
            }),
        );
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |root, providers, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
            providers.declare_provider(common::as_provider(provider.clone()));
            let entered = after_entered.clone();
            let release = after_release.clone();
            root.hooks()
                .register(&hooks::SESSION_AFTER_TURN, 0, move |_scope, payload| {
                    let blocked = payload.event.turn_id == TurnId::new("rpc-busy");
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        if blocked {
                            entered.open();
                            release.wait().await;
                        }
                        Ok(HookOutcome::Continue)
                    })
                })
                .unwrap();
        })
        .await;
        let target = harness.create_session().await;
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        harness.submit(&target.session_id, "rpc-busy", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;
        let (live_close_operation, live_close_id) = common::operation_context_with_id();
        let live_close_controller = Arc::clone(&harness.controller);
        let live_close_session = target.session_id.clone();
        let live_close = tokio::spawn(async move {
            live_close_controller
                .close_session(
                    live_close_operation,
                    &live_close_session,
                    "rpc close".to_string(),
                )
                .await
        });
        after_entered.wait().await;
        assert!(!live_close.is_finished());
        assert_eq!(store.list_sessions().await.unwrap(), vec![target.clone()]);
        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("live-only close emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("turn completed while the after-turn hook was held"),
            _ = closed.recv() => panic!("session.closed preceded the authoritative turn terminal"),
            _ = tokio::task::yield_now() => {}
        }
        assert!(!store.inner.session_messages(&target.session_id).is_empty());

        let (delete_operation, delete_operation_id) = common::operation_context_with_id();
        let deletion_task = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = target.session_id.clone();
            async move {
                controller
                    .delete_session_confirmed(delete_operation, &session_id)
                    .await
            }
        });
        let attach_task = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = target.session_id.clone();
            async move { controller.attach_session(common::operation_context(), &session_id).await }
        });
        common::wait_until(|| attach_task.is_finished()).await;
        assert!(attach_task.await.unwrap().is_err());
        assert!(!deletion_task.is_finished());
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        after_release.open();
        let terminal = completed.recv().await.expect("live-only close turn terminal");
        assert_eq!(terminal.payload.turn_id, TurnId::new("rpc-busy"));
        assert_eq!(terminal.payload.status, TurnCompletionStatus::Cancelled);
        let close_event = closed.recv().await.expect("session.closed after turn terminal");
        assert_eq!(close_event.payload.session_id, target.session_id);
        assert_eq!(
            close_event.payload.operation_id,
            Some(live_close_id.clone())
        );
        assert!(terminal.id < close_event.id);
        let live_close_result = live_close
            .await
            .expect("live-only close task")
            .expect("live-only close result");
        assert_eq!(live_close_result.operation_id, live_close_id);
        assert!(live_close_result.outcome.closed);
        assert!(harness.controller.list_active_sessions().await.unwrap().is_empty());

        let deletion = deletion_task.await.unwrap().unwrap();
        assert_eq!(deletion.operation_id, delete_operation_id);
        assert_eq!(
            deletion.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(!deletion.outcome.was_live);
        let deleted_event = deleted.recv().await.expect("confirmed delete event");
        assert_eq!(deleted_event.payload.session_id, target.session_id);
        assert!(close_event.id < deleted_event.id);
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(store.list_sessions().await.unwrap().is_empty());
        assert!(store.inner.session_messages(&target.session_id).is_empty());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn confirmed_delete_waits_for_detached_subagent_and_store_lease() {
    within(async {
        let store = ObservedStore::new();
        let parent_scope_ready = Gate::new();
        let parent_release = Gate::new();
        let entered = Gate::new();
        let release = Gate::new();
        let captured_parent_scope = Arc::new(std::sync::Mutex::new(
            None::<rcode_core::Scope>,
        ));
        let captured_child_agent = Arc::new(std::sync::Mutex::new(None::<AgentId>));
        let provider = common::FakeProvider::new(
            "fake",
            Arc::new({
                let parent_scope_ready = parent_scope_ready.clone();
                let parent_release = parent_release.clone();
                let captured_parent_scope = Arc::clone(&captured_parent_scope);
                let captured_child_agent = Arc::clone(&captured_child_agent);
                let entered = entered.clone();
                let release = release.clone();
                move |scope, _request, _index| {
                    let context = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .expect("provider runs with agent context")
                        .expect("agent context is installed");
                    let depth = context.depth;
                    let child_agent_id = context.agent_id.clone();
                    let parent_scope_ready = parent_scope_ready.clone();
                    let parent_release = parent_release.clone();
                    let captured_parent_scope = Arc::clone(&captured_parent_scope);
                    let captured_child_agent = Arc::clone(&captured_child_agent);
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        if depth == 0 {
                            *captured_parent_scope.lock().unwrap() = Some(scope);
                            parent_scope_ready.open();
                            parent_release.wait().await;
                            Ok(common::text_response("parent turn finished"))
                        } else {
                            *captured_child_agent.lock().unwrap() = Some(child_agent_id);
                            entered.open();
                            release.wait().await;
                            Ok(common::text_response("child finished"))
                        }
                    })
                }
            }),
        );
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, |root, providers, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
            providers.declare_provider(common::as_provider(provider.clone()));
        })
        .await;
        let target = harness.create_session().await;
        let mut parent_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let parent_turn_id = TurnId::new("detached-parent");
        harness
            .submit(&target.session_id, &parent_turn_id.0, "hold parent turn")
            .await;
        tokio::select! {
            biased;
            _ = parent_scope_ready.wait() => {}
            _ = parent_completed.recv() => {
                panic!("parent turn exited before its real turn scope was captured")
            }
        }

        let turn_scope = captured_parent_scope
            .lock()
            .unwrap()
            .take()
            .expect("parent provider captured its turn scope");
        parent_release.open();
        let parent_result =
            Harness::next_completion(&mut parent_completed, &parent_turn_id).await;
        assert_eq!(parent_result.status, TurnCompletionStatus::Completed);
        let lease = store.lease_session(&target.session_id).await.unwrap();
        let parent_scope = turn_scope.fork();
        let lease_key: rcode_core::StateKey<Arc<dyn SessionLease>> =
            rcode_core::StateKey::new("agent_runtime.session.lease");
        parent_scope.set_local(&lease_key, Arc::clone(&lease));
        let mut child = tokio::spawn({
            let spawner = harness.spawner.clone();
            async move {
                spawner
                    .run_subagent(
                        &parent_scope,
                        None,
                        common::subagent_spec("Deletion Detached Child", "child", ContextMode::Isolated),
                    )
                    .await
            }
        });
        tokio::select! {
            biased;
            result = &mut child => {
                panic!("detached subagent exited before entering the fake provider: {result:?}")
            }
            _ = entered.wait() => {}
        }
        let child_agent = captured_child_agent
            .lock()
            .unwrap()
            .clone()
            .expect("child provider captured its agent id");
        let recovery_entered = Gate::new();
        let recovery_release = Gate::new();
        store.inner.gate_recovery_store(
            &child_agent,
            recovery_entered.clone(),
            recovery_release.clone(),
        );
        release.open();
        tokio::select! {
            biased;
            result = &mut child => {
                panic!("detached subagent exited before its terminal recovery write: {result:?}")
            }
            _ = recovery_entered.wait() => {}
        }
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let (operation, operation_id) = common::operation_context_with_id();
        let mut deletion_task = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = target.session_id.clone();
            async move { controller.delete_session_confirmed(operation, &session_id).await }
        });
        tokio::select! {
            biased;
            result = &mut deletion_task => {
                panic!("confirmed delete returned while the detached subagent was settling: {result:?}")
            }
            _ = closed.recv() => {
                panic!("session.closed preceded the detached subagent settlement")
            }
            _ = tokio::task::yield_now() => {}
        }
        for _ in 0..32 {
            tokio::task::yield_now().await;
            assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
            assert!(!deletion_task.is_finished());
        }
        recovery_release.open();
        let child_result = child.await.unwrap().unwrap();
        assert_eq!(child_result.status, TurnCompletionStatus::Completed);
        let close_event = closed
            .recv()
            .await
            .expect("session.closed after detached subagent settlement");
        assert_eq!(close_event.payload.session_id, target.session_id);
        tokio::select! {
            biased;
            result = &mut deletion_task => {
                panic!("confirmed delete returned before entering deletion: {result:?}")
            }
            _ = store.delete_entered.wait() => {}
        }
        assert!(!deletion_task.is_finished());
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
        lease.release().await.unwrap();
        let deleted = deletion_task.await.unwrap().unwrap();
        assert_eq!(deleted.operation_id, operation_id);
        assert_eq!(
            deleted.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(store
            .list_sessions()
            .await
            .unwrap()
            .iter()
            .all(|session| session.session_id != target.session_id));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn confirmed_delete_deletes_a_stored_only_fallback_session() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_, _, _| {}).await;
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        let target = harness.create_session().await;
        harness
            .controller.close_session(common::operation_context(), &target.session_id, "live-only".to_string())
            .await
            .unwrap();
        assert_eq!(harness.controller.attach_session(common::operation_context(), &target.session_id).await.unwrap().outcome, target);
        harness
            .controller.close_session(common::operation_context(), &target.session_id, "live-only again".to_string())
            .await
            .unwrap();

        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("direct live-only close emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        let deletion_result = harness
            .controller
            .delete_session_confirmed(common::operation_context(), &target.session_id)
            .await
            .unwrap();
        assert_eq!(
            deletion_result.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(!deletion_result.outcome.was_live);
        let deleted_event = deleted.recv().await.expect("fallback stored-only deletion event");
        assert_eq!(deleted_event.payload.session_id, target.session_id);
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(harness.controller.attach_session(common::operation_context(), &target.session_id).await.is_err());
        harness.stop().await;
    })
    .await;
}


#[tokio::test]
async fn confirmed_delete_fences_an_attach_already_loading_metadata() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let target = stored_meta("attach-race");
        store.create_session(target.clone()).await.unwrap();
        seed_history(&store, &target.session_id, "root", "must be deleted").await;
        let release = Gate::new();
        store.inner.hold_loads_until(release.clone());
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let attach = tokio::spawn({
            let controller = harness.controller.clone();
            let id = target.session_id.clone();
            async move { controller.attach_session(common::operation_context(), &id).await }
        });
        store.inner.load_entered().wait().await;
        let deletion = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = target.session_id.clone();
            async move {
                controller
                    .delete_session_confirmed(common::operation_context(), &session_id)
                    .await
            }
        });
        let probe = tokio::spawn({
            let controller = harness.controller.clone();
            let id = target.session_id.clone();
            async move { controller.attach_session(common::operation_context(), &id).await }
        });
        common::wait_until(|| probe.is_finished()).await;
        assert!(probe.await.unwrap().is_err(), "confirmed deletion must fence new attaches");
        assert!(!deletion.is_finished());
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        release.open();
        assert!(attach.await.unwrap().is_err());
        let deleted = deletion.await.unwrap().unwrap();
        assert_eq!(
            deleted.outcome.status,
            rcode_protocol::SessionDeleteStatus::Deleted
        );
        assert!(!deleted.outcome.was_live);
        assert!(harness.controller.list_active_sessions().await.unwrap().is_empty());
        assert!(store.list_sessions().await.unwrap().is_empty());
        assert!(store.inner.session_messages(&target.session_id).is_empty());
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("unattached deletion emitted session.closed"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}
#[tokio::test]
async fn command_kind_controls_operation_completion_ownership() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_, _, _| {}).await;
        let session = harness.create_session().await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("command registry");
        let context = command_context(&session.session_id);
        common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/model openai/gpt-4.1:high",
        )
        .await
        .expect("seed model override before reset");
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);

        let query = registry.prepare("/model").expect("prepare model query");
        assert_eq!(query.kind(), rcode_protocol::CommandKind::Query);
        let output = registry
            .execute(&harness.root, None, &context, query)
            .await
            .expect("execute model query");
        assert!(!output.is_error);
        tokio::select! {
            biased;
            _ = activity.recv() => panic!("query emitted activity completion"),
            _ = messages.recv() => panic!("query emitted operation message"),
            _ = tokio::task::yield_now() => {}
        }

        let action = registry.prepare("/model reset").expect("prepare model action");
        assert_eq!(action.kind(), rcode_protocol::CommandKind::Action);
        let (operation, operation_id) = common::operation_context_with_id();
        let output = registry
            .execute(&harness.root, Some(operation), &context, action)
            .await
            .expect("execute model action");
        assert!(!output.is_error);
        let completion = activity.recv().await.expect("action completion");
        assert_eq!(completion.payload.operation_id, operation_id.clone());
        assert_eq!(completion.payload.kind, "session.update_model");
        assert_eq!(
            completion.payload.session_id,
            Some(session.session_id.clone())
        );
        let receipt = messages.recv().await.expect("model update operation message");
        assert_eq!(receipt.payload.kind, "session.model.update");
        assert_eq!(receipt.payload.operation_id, Some(operation_id));
        assert_eq!(
            receipt.payload.status,
            rcode_protocol::ActivityStatus::Succeeded
        );
        tokio::select! {
            biased;
            _ = activity.recv() => panic!("one action emitted multiple completions"),
            _ = messages.recv() => panic!("one action emitted multiple operation messages"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

async fn execute_inject_action_with_completion(
    harness: &Harness,
    registry: &CommandRegistry,
    activities: &mut EventReceiver<ActivityCompletedEvent>,
    context: &CommandContext,
    input: &str,
    expected_kind: &str,
    expected_status: ActivityStatus,
) -> (CoreResult<CommandOutput>, OperationId) {
    let (operation, operation_id) = common::operation_context_with_id();
    let result = common::execute_command_with_operation(
        &harness.root,
        registry,
        Some(operation),
        context,
        input,
    )
    .await;
    let activity = activities
        .recv()
        .await
        .expect("injection action activity completion");
    assert_eq!(activity.payload.operation_id, operation_id, "{input}");
    assert_eq!(activity.payload.kind, expected_kind, "{input}");
    assert_eq!(activity.payload.status, expected_status, "{input}");
    assert_eq!(
        activity.payload.session_id.as_ref(),
        context.session_id.as_ref(),
        "{input}"
    );
    (result, operation_id)
}

fn injection_list_ids(content: &str) -> Vec<String> {
    content
        .lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("- ")?;
            rest.split_whitespace().next().map(str::to_string)
        })
        .collect()
}

#[tokio::test]
async fn injection_command_registers_canonical_descriptor_and_classifies_invocations() {
    within(async {
        let harness =
            Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        let spec = registry
            .specs()
            .into_iter()
            .find(|spec| spec.name == "/inject")
            .expect("/inject must be registered");
        assert_eq!(spec, rcode_command_contract::inject_command_spec());

        for input in [
            "/inject",
            "/inject list",
            "/inject to exec-root",
            "/inject to exec-root list",
        ] {
            let prepared = registry.prepare(input).expect("prepare inject query");
            assert_eq!(prepared.kind(), CommandKind::Query, "{input}");
            assert_eq!(prepared.feedback(), CommandFeedback::Direct, "{input}");
        }
        for input in [
            "/inject user hello",
            "/inject system \"hold on\" --timeout 250",
            "/inject --timeout 0 user immediate",
            "/inject pop user",
            "/inject to exec-child pop system",
            "/inject remove pending-7",
            "/inject to exec-child remove pending-7",
        ] {
            let prepared = registry.prepare(input).expect("prepare inject action");
            assert_eq!(prepared.kind(), CommandKind::Action, "{input}");
            assert_eq!(prepared.feedback(), CommandFeedback::Direct, "{input}");
        }
        for input in [
            "/inject pop",
            "/inject user",
            "/inject list extra",
            "/inject remove",
            "/inject user hello --timeout",
            "/inject user hello --timeout 1 --timeout 2",
            "/inject unknown",
            "/inject to exec-root system",
        ] {
            assert!(registry.prepare(input).is_err(), "{input}");
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_command_queries_require_focused_live_target_without_raw_ids() {
    within(async {
        let harness =
            Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        let session = harness.create_session().await;
        let context = command_context(&session.session_id);
        let mut activities = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);

        let no_focus = common::execute_command(
            &registry,
            &harness.root,
            &CommandContext::default(),
            "/inject",
        )
        .await
        .expect("inject query returns direct output");
        assert!(no_focus.is_error);
        assert_eq!(no_focus.content, "no session is focused");

        let no_target =
            common::execute_command(&registry, &harness.root, &context, "/inject list")
                .await
                .expect("inject query returns direct output");
        assert!(no_target.is_error);
        assert_eq!(no_target.content, "no live execution matches the target");
        assert!(!no_target.content.contains(&session.session_id.0));

        let explicit_missing = common::execute_command(
            &registry,
            &harness.root,
            &context,
            "/inject to missing-exec list",
        )
        .await
        .expect("inject query returns direct output");
        assert!(explicit_missing.is_error);
        assert_eq!(
            explicit_missing.content,
            "no live execution matches the target"
        );
        assert!(!explicit_missing.content.contains("missing-exec"));

        tokio::select! {
            biased;
            _ = activities.recv() => panic!("injection query emitted activity completion"),
            _ = messages.recv() => panic!("injection query emitted operation message"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_command_actions_validate_blank_text_and_timeouts_without_raw_text() {
    within(async {
        let harness =
            Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {}).await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        let session = harness.create_session().await;
        let context = command_context(&session.session_id);
        let mut activities = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);
        let blank = "injection text must not be blank";
        let invalid_timeout =
            "invalid timeout; expected a nonnegative decimal millisecond count";
        let no_target = "no live execution matches the target";

        for (input, expected) in [
            (r#"/inject user """#, blank),
            (r#"/inject system "   ""#, blank),
            (r#"/inject user hello --timeout "-1""#, invalid_timeout),
            (r#"/inject user hello --timeout "+5""#, invalid_timeout),
            (r#"/inject user hello --timeout "1.5""#, invalid_timeout),
            (r#"/inject user hello --timeout "0x10""#, invalid_timeout),
            (r#"/inject user hello --timeout """#, invalid_timeout),
            (
                r#"/inject user hello --timeout "18446744073709551616""#,
                invalid_timeout,
            ),
            (r#"/inject user hello --timeout " 5""#, invalid_timeout),
        ] {
            let (result, _) = execute_inject_action_with_completion(
                &harness,
                &registry,
                &mut activities,
                &context,
                input,
                "turn.injection.enqueue",
                ActivityStatus::Failed,
            )
            .await;
            let output = result.expect("domain validation returns a direct error output");
            assert!(output.is_error, "{input}");
            assert_eq!(output.content, expected, "{input}");
            assert!(!output.content.contains("hello"), "{input}");
        }

        for input in [
            r#"/inject user hello --timeout 0"#,
            r#"/inject system "ok" --timeout "18446744073709551615""#,
        ] {
            let (result, _) = execute_inject_action_with_completion(
                &harness,
                &registry,
                &mut activities,
                &context,
                input,
                "turn.injection.enqueue",
                ActivityStatus::Failed,
            )
            .await;
            let output = result.expect("missing target returns a direct error output");
            assert!(output.is_error, "{input}");
            assert_eq!(output.content, no_target, "{input}");
        }

        let (result, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &CommandContext::default(),
            "/inject user hello",
            "turn.injection.enqueue",
            ActivityStatus::Failed,
        )
        .await;
        let output = result.expect("unfocused action returns a direct error output");
        assert!(output.is_error);
        assert_eq!(output.content, "no session is focused");

        tokio::select! {
            biased;
            _ = messages.recv() => panic!("injection action emitted operation message"),
            _ = activities.recv() => panic!("injection action emitted duplicate completion"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_command_manages_live_execution_queue_with_visible_ids() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let entered = Gate::new();
        let release = Gate::new();
        let responder: common::Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    entered.open();
                    release.wait().await;
                    Ok(common::text_response("blocked turn complete"))
                })
            }
        });
        let provider = common::FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(common::as_provider(Arc::clone(&provider)));
        })
        .await;
        let session = harness.create_session().await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        let context = command_context(&session.session_id);

        let (turn_operation, _turn_operation_id) = common::operation_context_with_id();
        let active_controller = Arc::clone(&harness.controller);
        let active_session = session.session_id.clone();
        let active_task = tokio::spawn(async move {
            active_controller.submit_turn_and_wait(turn_operation, &active_session, TurnId::new("inject-command-live-turn"), "blocked turn input".to_string(), Vec::new(), "test".to_string(), None)
                .await
        });
        entered.wait().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        let target = loop {
            let targets = harness
                .controller
                .list_injection_targets(&session.session_id)
                .await
                .expect("list live injection targets");
            if let Some(target) = targets
                .into_iter()
                .find(|target| target.agent_id == root_agent)
            {
                break target;
            }
            tokio::task::yield_now().await;
        };
        let mut activities = harness.subscribe(&topics::ACTIVITY_COMPLETED);
        let mut messages = harness.subscribe(&topics::OPERATION_MESSAGE);

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            r#"/inject system "hold on" --timeout 600000"#,
            "turn.injection.enqueue",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("enqueue system injection");
        assert!(!output.is_error);
        assert!(output.content.contains("queued injection"));
        assert!(output.content.contains("as system"));
        assert!(output.content.contains("600000"));

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            r#"/inject user "hello user""#,
            "turn.injection.enqueue",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("enqueue user injection");
        assert!(!output.is_error);
        assert!(output.content.contains("queued injection"));
        assert!(output.content.contains("as user"));

        let listed = common::execute_command(&registry, &harness.root, &context, "/inject list")
            .await
            .expect("list pending injections");
        assert!(!listed.is_error);
        assert!(listed.content.starts_with("pending injections: 2"));
        let system_position = listed.content.find("hold on").expect("system text listed");
        let user_position = listed
            .content
            .find("hello user")
            .expect("user text listed");
        assert!(system_position < user_position);
        let ids = injection_list_ids(&listed.content);
        assert_eq!(ids.len(), 2);
        let system_id = ids[0].clone();
        let user_id = ids[1].clone();
        assert!(listed
            .content
            .contains(&format!("- {system_id} [system, timeout 600000 ms]: hold on")));
        assert!(listed
            .content
            .contains(&format!("- {user_id} [user]: hello user")));

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            "/inject pop user",
            "turn.injection.pop",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("pop newest user injection");
        assert!(!output.is_error);
        assert!(output.content.contains("withdrew injection"));
        assert!(output.content.contains(&user_id));
        assert!(!output.content.contains("hello user"));

        let listed = common::execute_command(&registry, &harness.root, &context, "/inject list")
            .await
            .expect("list after pop");
        assert!(!listed.is_error);
        assert!(listed.content.starts_with("pending injections: 1"));
        assert!(listed.content.contains(&system_id));
        assert!(!listed.content.contains("hello user"));

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            &format!("/inject remove {system_id}"),
            "turn.injection.remove",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("remove pending system injection");
        assert!(!output.is_error);
        assert!(output.content.contains("withdrew injection"));
        assert!(output.content.contains(&system_id));

        let listed = common::execute_command(&registry, &harness.root, &context, "/inject list")
            .await
            .expect("list after remove");
        assert!(!listed.is_error);
        assert_eq!(listed.content, "no pending injections");
        assert!(injection_list_ids(&listed.content).is_empty());

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            "/inject remove missing-entry-id",
            "turn.injection.remove",
            ActivityStatus::NoOp,
        )
        .await;
        let output = output.expect("removing an absent pending entry");
        assert!(!output.is_error);
        assert_eq!(output.content, "no pending injection matches that id");
        assert!(!output.content.contains("missing-entry-id"));

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            "/inject pop user",
            "turn.injection.pop",
            ActivityStatus::NoOp,
        )
        .await;
        let output = output.expect("popping an empty user queue");
        assert!(!output.is_error);
        assert_eq!(output.content, "no pending user injection to withdraw");

        let execution_id = target.execution_id.clone();
        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            &format!("/inject to {execution_id} user \"targeted text\""),
            "turn.injection.enqueue",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("enqueue targeted injection");
        assert!(!output.is_error);
        assert!(output.content.contains("queued injection"));

        let listed = common::execute_command(
            &registry,
            &harness.root,
            &context,
            &format!("/inject to {execution_id} list"),
        )
        .await
        .expect("list targeted injections");
        assert!(!listed.is_error);
        assert!(listed.content.starts_with("pending injections: 1"));
        assert!(listed.content.contains("targeted text"));
        let targeted_ids = injection_list_ids(&listed.content);
        assert_eq!(targeted_ids.len(), 1);
        let targeted_id = targeted_ids[0].clone();

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            &format!("/inject to {execution_id} remove {targeted_id}"),
            "turn.injection.remove",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("remove targeted injection");
        assert!(!output.is_error);
        assert!(output.content.contains(&targeted_id));

        let listed = common::execute_command(
            &registry,
            &harness.root,
            &context,
            &format!("/inject to {execution_id} list"),
        )
        .await
        .expect("list after targeted remove");
        assert!(!listed.is_error);
        assert_eq!(listed.content, "no pending injections");

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut activities,
            &context,
            "/inject to missing-exec pop user",
            "turn.injection.pop",
            ActivityStatus::Failed,
        )
        .await;
        let output = output.expect("missing target returns a direct error output");
        assert!(output.is_error);
        assert_eq!(output.content, "no live execution matches the target");
        assert!(!output.content.contains("missing-exec"));

        tokio::select! {
            biased;
            _ = messages.recv() => panic!("injection action emitted operation message"),
            _ = activities.recv() => panic!("injection action emitted extra activity completion"),
            _ = tokio::task::yield_now() => {}
        }

        release.open();
        let completed = active_task
            .await
            .expect("blocked turn task join")
            .expect("blocked turn execution");
        assert_eq!(completed.outcome.turn.status, TurnCompletionStatus::Completed);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn injection_command_completions_publish_under_the_live_session_scope() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let entered = Gate::new();
        let release = Gate::new();
        let responder: common::Respond = Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_scope: Scope, _request: LlmRequest, _index: usize| -> BoxFuture<
                'static,
                CoreResult<LlmResponse>,
            > {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    entered.open();
                    release.wait().await;
                    Ok(common::text_response("blocked turn complete"))
                })
            }
        });
        let provider = common::FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(common::as_provider(Arc::clone(&provider)));
        })
        .await;
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let session = harness.create_session().await;
        let created_event = created.recv().await.expect("session.created event");
        let session_scope_id = created_event.payload.scope_id;
        assert_eq!(created_event.scope_id, session_scope_id);
        assert_ne!(session_scope_id, harness.root.id());
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");
        let context = command_context(&session.session_id);
        let mut session_activities = harness
            .root
            .event_bus()
            .subscribe(
                &topics::ACTIVITY_COMPLETED,
                ScopeFilter::Exact(session_scope_id),
            )
            .expect("subscribe exact live session activity completions");
        let (turn_operation, _turn_operation_id) = common::operation_context_with_id();
        let active_controller = Arc::clone(&harness.controller);
        let active_session = session.session_id.clone();
        let active_task = tokio::spawn(async move {
            active_controller.submit_turn_and_wait(turn_operation, &active_session, TurnId::new("inject-command-session-scope-turn"), "blocked turn input".to_string(), Vec::new(), "test".to_string(), None)
                .await
        });
        entered.wait().await;
        let root_agent = AgentId::new(format!("{}.agent-0", session.session_id.0));
        loop {
            let targets = harness
                .controller
                .list_injection_targets(&session.session_id)
                .await
                .expect("list live injection targets");
            if targets.iter().any(|target| target.agent_id == root_agent) {
                break;
            }
            tokio::task::yield_now().await;
        }

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut session_activities,
            &context,
            r#"/inject system "session scoped""#,
            "turn.injection.enqueue",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("enqueue session-scoped injection");
        assert!(!output.is_error);

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut session_activities,
            &context,
            r#"/inject user hello --timeout "-1""#,
            "turn.injection.enqueue",
            ActivityStatus::Failed,
        )
        .await;
        let output = output.expect("invalid timeout returns direct error");
        assert!(output.is_error);
        assert_eq!(
            output.content,
            "invalid timeout; expected a nonnegative decimal millisecond count"
        );

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut session_activities,
            &context,
            "/inject to missing-exec pop user",
            "turn.injection.pop",
            ActivityStatus::Failed,
        )
        .await;
        let output = output.expect("missing target returns direct error");
        assert!(output.is_error);
        assert_eq!(output.content, "no live execution matches the target");

        let (output, _) = execute_inject_action_with_completion(
            &harness,
            &registry,
            &mut session_activities,
            &context,
            "/inject pop system",
            "turn.injection.pop",
            ActivityStatus::Succeeded,
        )
        .await;
        let output = output.expect("pop session-scoped injection");
        assert!(!output.is_error);
        assert!(output.content.contains("withdrew injection"));

        tokio::select! {
            biased;
            _ = session_activities.recv() => panic!("injection action emitted extra session-scoped activity"),
            _ = tokio::task::yield_now() => {}
        }
        release.open();
        let completed = active_task
            .await
            .expect("blocked turn task join")
            .expect("blocked turn execution");
        assert_eq!(completed.outcome.turn.status, TurnCompletionStatus::Completed);
        harness.stop().await;
    })
    .await;
}
