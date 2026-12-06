//! Shared session/model command acceptance tests (`AGT-ACC-17`).

mod common;

use common::{within, Harness};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_protocol::{
    session_metadata_keys, CommandArgKind, CommandContext, CommandRegistry,
};
use rcode_protocol::SessionStore;
use std::sync::Arc;
use std::collections::BTreeMap;

#[tokio::test]
async fn registered_session_commands_create_list_and_close_sessions() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");

        for (name, arg_kind, takes_argument) in [
            ("/new", CommandArgKind::FreeText, true),
            ("/sessions", CommandArgKind::None, false),
            ("/close", CommandArgKind::SessionId, true),
            ("/model", CommandArgKind::FreeText, true),
        ] {
            let spec = registry
                .specs()
                .into_iter()
                .find(|spec| spec.name == name)
                .unwrap_or_else(|| panic!("{name} must be registered"));
            assert_eq!(spec.arg_kind, arg_kind);
            assert_eq!(spec.takes_argument, takes_argument);
        }

        let created = registry
            .execute(
                &harness.root,
                &CommandContext::default(),
                "/new first session",
            )
            .await
            .expect("/new creates a session");
        assert!(!created.is_error);
        let sessions = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list created session");
        assert_eq!(sessions.len(), 1);
        let first = sessions[0].clone();
        assert_eq!(first.title.as_deref(), Some("first session"));
        assert_eq!(created.content, format!("created session {}", first.session_id.0));

        let first_context = CommandContext {
            session_id: Some(first.session_id.clone()),
            ..CommandContext::default()
        };
        let listing = registry
            .execute(&harness.root, &first_context, "/sessions")
            .await
            .expect("/sessions lists active sessions");
        assert_eq!(
            listing.content,
            format!("sessions:\n* {} (first session)", first.session_id.0)
        );

        let created_without_title = registry
            .execute(&harness.root, &CommandContext::default(), "/new")
            .await
            .expect("/new also creates a session without a title");
        assert!(!created_without_title.is_error);
        let sessions = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list both sessions");
        assert_eq!(sessions.len(), 2);
        let second = sessions
            .iter()
            .find(|meta| meta.session_id != first.session_id)
            .expect("second session is active")
            .clone();
        assert!(second.title.is_none());
        assert_eq!(
            created_without_title.content,
            format!("created session {}", second.session_id.0)
        );

        let listing = registry
            .execute(&harness.root, &first_context, "/sessions")
            .await
            .expect("/sessions marks only the context session");
        assert!(listing
            .content
            .contains(&format!("\n* {} (first session)", first.session_id.0)));
        assert!(listing
            .content
            .contains(&format!("\n  {}", second.session_id.0)));

        let close_explicit_input = format!("/close {}", second.session_id.0);
        let closed = registry
            .execute(&harness.root, &first_context, &close_explicit_input)
            .await
            .expect("/close uses the explicit ID before the context ID");
        assert!(!closed.is_error);
        assert_eq!(closed.content, format!("closed session {}", second.session_id.0));
        let remaining = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list session after explicit close");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].session_id, first.session_id);

        let closed = registry
            .execute(&harness.root, &first_context, "/close")
            .await
            .expect("/close falls back to the context session");
        assert!(!closed.is_error);
        assert_eq!(closed.content, format!("closed session {}", first.session_id.0));

        let listing = registry
            .execute(&harness.root, &first_context, "/sessions")
            .await
            .expect("/sessions reports an empty live set");
        assert_eq!(listing.content, "no active sessions.");
        let close_without_target = registry
            .execute(&harness.root, &CommandContext::default(), "/close")
            .await
            .expect("/close without a target returns an error output");
        assert!(close_without_target.is_error);
        assert_eq!(close_without_target.content, "no active session to close");

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn sessions_command_includes_stored_sessions_not_yet_attached() {
    within(async {
        let store = Arc::new(common::MemoryStore::new());
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _providers, _tools| {
            root.register_service::<dyn rcode_protocol::SessionStore>(common::as_store(Arc::clone(&store)))
                .expect("register store");
        })
        .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("registry present");

        // Create a stored-only session directly in store
        let stored_meta = rcode_protocol::SessionMeta {
            session_id: rcode_protocol::SessionId::new("stored-1"),
            title: Some("archived".to_string()),
            created_at_ms: 100,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        };
        store
            .create_session(stored_meta)
            .await
            .expect("seed stored session");

        let listing = registry
            .execute(&harness.root, &CommandContext::default(), "/sessions")
            .await
            .expect("/sessions succeeds");
        assert!(
            listing.content.contains("stored-1 (archived)"),
            "output: {}",
            listing.content
        );

        harness.stop().await;
    })
    .await;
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
        registry
            .execute(
                &harness.root,
                &CommandContext::default(),
                "/new model session",
            )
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
        let context = CommandContext {
            session_id: Some(session.session_id.clone()),
            ..CommandContext::default()
        };

        let mut custom_metadata = BTreeMap::new();
        custom_metadata.insert("custom".to_string(), "preserved".to_string());
        harness
            .controller
            .update_session_metadata(&session.session_id, custom_metadata)
            .await
            .expect("seed unrelated metadata");

        let inspected = registry
            .execute(&harness.root, &context, "/model")
            .await
            .expect("/model inspects current overrides");
        assert!(!inspected.is_error);
        assert!(inspected
            .content
            .contains("inherits global agent_runtime defaults"));
        assert!(inspected.content.contains("usage: /model"));

        let configured = registry
            .execute(
                &harness.root,
                &context,
                "/model openai/gpt-4.1:high anthropic/claude-sonnet-4 openai/o3",
            )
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
            Some("anthropic/claude-sonnet-4,openai/o3")
        );
        assert_eq!(current.metadata.get("custom").map(String::as_str), Some("preserved"));

        let inspected = registry
            .execute(&harness.root, &context, "/model")
            .await
            .expect("/model reads updated overrides");
        assert!(inspected.content.contains("model override: openai/gpt-4.1:high"));
        assert!(inspected
            .content
            .contains("model_fallbacks override: anthropic/claude-sonnet-4,openai/o3"));

        let fallbacks = registry
            .execute(
                &harness.root,
                &context,
                "/model fallbacks openai/o3:low,anthropic/claude-3",
            )
            .await
            .expect("/model fallbacks replaces the fallback list");
        assert_eq!(
            fallbacks.content,
            format!("updated model fallbacks for session {}", session.session_id.0)
        );
        let invalid = registry
            .execute(&harness.root, &context, "/model fallbacks invalid")
            .await
            .expect("invalid fallback syntax returns an error output");
        assert!(invalid.is_error);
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
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("openai/o3:low,anthropic/claude-3")
        );

        let cleared = registry
            .execute(&harness.root, &context, "/model fallbacks clear")
            .await
            .expect("/model fallbacks clear removes only fallback overrides");
        assert_eq!(
            cleared.content,
            format!("cleared model fallbacks for session {}", session.session_id.0)
        );
        let configured = registry
            .execute(&harness.root, &context, "/model anthropic/claude-3 openai/o3")
            .await
            .expect("/model can set model overrides before reset");
        assert!(!configured.is_error);
        let reset = registry
            .execute(&harness.root, &context, "/model reset")
            .await
            .expect("/model reset removes both model overrides");
        assert_eq!(
            reset.content,
            format!(
                "reset model overrides for session {}; inheriting global agent_runtime defaults",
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
        assert!(!current.metadata.contains_key(session_metadata_keys::MODEL));
        assert!(!current
            .metadata
            .contains_key(session_metadata_keys::MODEL_FALLBACKS));
        assert_eq!(current.metadata.get("custom").map(String::as_str), Some("preserved"));

        let no_session = registry
            .execute(&harness.root, &CommandContext::default(), "/model")
            .await
            .expect("/model without a session returns an error output");
        assert!(no_session.is_error);
        assert_eq!(no_session.content, "no session is focused");

        harness.stop().await;
    })
    .await;
}
