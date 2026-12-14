//! Shared session/model command acceptance tests (`AGT-ACC-17`).

mod common;

use async_trait::async_trait;
use common::{within, Gate, Harness};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{
    CheckpointBackend, CheckpointData, CoreError, CoreResult, HookOutcome,
    InMemoryCheckpointBackend, ParticipantSnapshot, QuiescePhase, CHECKPOINT_FORMAT_VERSION,
};
use rcode_protocol::{
    complete_input, hooks, keys, session_metadata_keys, topics, AgentContextState, AgentId,
    ArtifactStore, CommandArgCardinality, CommandArgKind, CommandCandidateSource,
    CommandCompletionContext, CommandContext, CommandRegistry, CompletionSession, ContextMode,
    DialogMessage, SessionId, SessionLease, SessionMeta, SessionStore, TurnCompletionStatus, TurnId,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

#[tokio::test]
async fn registered_session_commands_create_list_and_close_sessions() {
    within(async {
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _providers, _tools| {})
            .await;
        let registry = harness
            .root
            .require_service::<CommandRegistry>()
            .expect("agent runtime registers the shared command registry");

        let specs = registry.specs();
        for name in ["/new", "/sessions", "/close", "/model"] {
            assert!(
                specs.iter().any(|spec| spec.name == name),
                "{name} must be registered"
            );
        }
        let new_spec = specs.iter().find(|spec| spec.name == "/new").unwrap();
        let title = &new_spec.grammar.alternatives[0].arguments[0];
        assert_eq!(title.name, "title");
        assert_eq!(title.kind, CommandArgKind::FreeTextRemainder);
        assert_eq!(title.cardinality, CommandArgCardinality::Optional);

        let sessions_spec = specs.iter().find(|spec| spec.name == "/sessions").unwrap();
        assert!(sessions_spec.grammar.alternatives[0].arguments.is_empty());

        let close_spec = specs.iter().find(|spec| spec.name == "/close").unwrap();
        assert_eq!(close_spec.grammar.alternatives.len(), 3);
        let explicit = &close_spec.grammar.alternatives[0].arguments;
        assert_eq!(
            explicit.iter().map(|argument| argument.name.as_str()).collect::<Vec<_>>(),
            vec!["session_id", "confirm"]
        );
        assert_eq!(explicit[0].kind, CommandArgKind::SessionId);
        assert_eq!(
            explicit[0].candidate_source,
            Some(CommandCandidateSource::Sessions)
        );
        assert_eq!(
            explicit[1].kind,
            CommandArgKind::Literal {
                value: "confirm".to_string()
            }
        );
        assert_eq!(
            close_spec.grammar.alternatives[1].arguments[0].name,
            "confirm"
        );
        assert!(close_spec.grammar.alternatives[2].arguments.is_empty());

        let created = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/new first session")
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
        let malformed_title = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/new \"unterminated")
            .await;
        assert!(malformed_title.is_err());
        assert_eq!(harness.controller.list_active_sessions().await.unwrap().len(), 1);

        let first_context = CommandContext {
            session_id: Some(first.session_id.clone()),
            ..CommandContext::default()
        };
        let listing = common::execute_command(&registry, &harness.root, &first_context, "/sessions")
            .await
            .expect("/sessions lists active sessions");
        let extra_session_argument = common::execute_command(&registry, &harness.root, &first_context, "/sessions unexpected")
            .await;
        assert!(extra_session_argument.is_err());
        assert_eq!(
            listing.content,
            format!("sessions:\n* {} (first session)", first.session_id.0)
        );

        let created_without_title = common::execute_command(&registry, &harness.root, &first_context, "/new")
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
        let completion_context = CommandCompletionContext {
            sessions: vec![
                CompletionSession {
                    id: first.session_id.clone(),
                    title: first.title.clone(),
                    focused: true,
                    busy: false,
                },
                CompletionSession {
                    id: second.session_id.clone(),
                    title: second.title.clone(),
                    focused: false,
                    busy: false,
                },
            ],
            ..CommandCompletionContext::default()
        };
        let close_id_prefix = format!("/close {}", second.session_id.0);
        let id_completion = complete_input(
            &close_id_prefix,
            close_id_prefix.len(),
            &specs,
            &completion_context,
        )
        .expect("registered /close explicit ID slot has session candidates");
        assert_eq!(id_completion.candidates.len(), 1);
        assert_eq!(
            id_completion.candidates[0].insert_text,
            second.session_id.0
        );
        assert!(id_completion.candidates[0].trailing_space);
        let close_confirm_prefix = format!("{close_id_prefix} con");
        let confirm_completion = complete_input(
            &close_confirm_prefix,
            close_confirm_prefix.len(),
            &specs,
            &completion_context,
        )
        .expect("registered /close explicit confirmation slot has literal candidates");
        assert_eq!(confirm_completion.candidates.len(), 1);
        assert_eq!(confirm_completion.candidates[0].insert_text, "confirm");
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        assert_eq!(
            created_without_title.extra["created_session_id"].as_str(),
            Some(second.session_id.0.as_str())
        );
        assert_eq!(
            created_without_title.content,
            format!("created session {}", second.session_id.0)
        );

        let listing = common::execute_command(&registry, &harness.root, &first_context, "/sessions")
            .await
            .expect("/sessions marks only the context session");
        assert!(listing
            .content
            .contains(&format!("\n* {} (first session)", first.session_id.0)));
        assert!(listing
            .content
            .contains(&format!("\n  {}", second.session_id.0)));

        let close_explicit_input = format!("/close {} confirm", second.session_id.0);
        let close_registry = registry.clone();
        let close_root = harness.root.clone();
        let close_session_id = first.session_id.clone();
        let mut close_task = tokio::spawn(async move {
            let context = CommandContext {
                session_id: Some(close_session_id),
                ..CommandContext::default()
            };
            common::execute_command(&close_registry, &close_root, &context, &close_explicit_input)
                .await
        });
        let deleted_event = tokio::select! {
            biased;
            event = deleted.recv() => event.expect("registered live close deletion event"),
            _ = &mut close_task => panic!("registered close returned before session.deleted"),
        };
        let closed = close_task
            .await
            .unwrap()
            .expect("confirmed close uses the explicit ID before the context ID");
        assert!(!closed.is_error);
        assert_eq!(closed.extra["session_closed"], true);
        assert_eq!(closed.extra["session_deleted"], true);
        assert_eq!(
            closed.extra["deleted_session_id"].as_str(),
            Some(second.session_id.0.as_str())
        );
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert_eq!(deleted_event.payload.session_id, second.session_id);
        let remaining = harness
            .controller
            .list_active_sessions()
            .await
            .expect("list session after explicit close");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].session_id, first.session_id);
        let warning = common::execute_command(&registry, &harness.root, &first_context, "/close")
            .await
            .expect("bare close warns without changing the session");
        assert!(!warning.is_error);
        assert!(warning.content.contains("/close [<id>] confirm"));
        assert!(warning.content.contains("deletes"));
        assert!(warning.extra.is_empty());
        assert_eq!(harness.controller.list_active_sessions().await.unwrap().len(), 1);

        let closed = common::execute_command(&registry, &harness.root, &first_context, "/close confirm")
            .await
            .expect("confirmed close falls back to the context session");
        assert!(!closed.is_error);
        assert_eq!(closed.extra["session_closed"], true);
        assert_eq!(closed.extra["session_deleted"], true);
        assert_eq!(
            closed.extra["deleted_session_id"].as_str(),
            Some(first.session_id.0.as_str())
        );
        let deleted_event = deleted.recv().await.expect("registered focused close deletion event");
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert_eq!(deleted_event.payload.session_id, first.session_id);

        let listing = common::execute_command(&registry, &harness.root, &first_context, "/sessions")
            .await
            .expect("/sessions reports an empty live set");
        assert_eq!(listing.content, "no active sessions.");
        let close_without_target = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/close confirm")
            .await
            .expect("confirmed close without a target returns an error output");
        assert!(close_without_target.is_error);
        assert!(close_without_target.content.contains("no session"));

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

        let listing = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/sessions")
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

        let mut custom_metadata = BTreeMap::new();
        custom_metadata.insert("custom".to_string(), "preserved".to_string());
        harness.controller.update_session_metadata(common::operation_context(), &session.session_id, custom_metadata).await.expect("seed unrelated metadata").outcome;

        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model inspects current overrides");
        assert!(!inspected.is_error);
        assert!(inspected
            .content
            .contains("inherits global agent_runtime defaults"));
        assert!(inspected.content.contains("usage: /model"));
        let malformed_model = common::execute_command(&registry, &harness.root, &context, "/model reset extra")
            .await;
        assert!(malformed_model.is_err());

        let configured = common::execute_command(&registry, &harness.root, &context, "/model \"openai/gpt-4.1:high\" \"anthropic/claude-sonnet-4\" openai/o3")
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

        let inspected = common::execute_command(&registry, &harness.root, &context, "/model")
            .await
            .expect("/model reads updated overrides");
        assert!(inspected.content.contains("model override: openai/gpt-4.1:high"));
        assert!(inspected
            .content
            .contains("model_fallbacks override: anthropic/claude-sonnet-4,openai/o3"));

        let fallbacks = common::execute_command(&registry, &harness.root, &context, "/model fallbacks openai/o3:low,anthropic/claude-3")
            .await
            .expect("/model fallbacks replaces the fallback list");
        assert_eq!(
            fallbacks.content,
            format!("updated model fallbacks for session {}", session.session_id.0)
        );
        let invalid = common::execute_command(&registry, &harness.root, &context, "/model fallbacks invalid")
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

        let cleared = common::execute_command(&registry, &harness.root, &context, "/model fallbacks clear")
            .await
            .expect("/model fallbacks clear removes only fallback overrides");
        assert_eq!(
            cleared.content,
            format!("cleared model fallbacks for session {}", session.session_id.0)
        );
        let configured = common::execute_command(&registry, &harness.root, &context, "/model anthropic/claude-3 openai/o3")
            .await
            .expect("/model can set model overrides before reset");
        assert!(!configured.is_error);
        let reset = common::execute_command(&registry, &harness.root, &context, "/model reset")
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

        let no_session = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/model")
            .await
            .expect("/model without a session returns an error output");
        assert!(no_session.is_error);
        assert_eq!(no_session.content, "no session is focused");

        harness.stop().await;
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
        metadata: BTreeMap<String, String>,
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
                message: "private-store-details".to_string(),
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
async fn close_rejects_invalid_syntax_and_targets_without_side_effects() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let focused = harness.create_session().await;
        let sibling = harness.create_session().await;
        let stored = stored_meta("stored-only");
        store.create_session(stored.clone()).await.unwrap();
        seed_history(&store, &focused.session_id, "root", "focused history").await;
        let active_before = harness.controller.list_active_sessions().await.unwrap();
        let stored_before = store.list_sessions().await.unwrap();
        let history_before = store.inner.session_messages(&focused.session_id);
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let context = command_context(&focused.session_id);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);

        for input in [
            "/close old-syntax",
            "/close conf",
            "/close Confirm",
            "/close confirm ../private",
            "/close confirm .",
            "/close confirm ..",
            "/close confirm stored-only extra",
            "/close confirm confirm extra",
            "/close stored-only",
            "/close \"unterminated",
        ] {
            let result = common::execute_command(&registry, &harness.root, &context, input).await;
            assert!(result.is_err(), "{input}");
            assert_eq!(harness.controller.list_active_sessions().await.unwrap(), active_before);
            assert_eq!(store.list_sessions().await.unwrap(), stored_before);
            assert_eq!(store.inner.session_messages(&focused.session_id), history_before);
            assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        }
        for input in [
            "/close ../private confirm",
            "/close . confirm",
            "/close .. confirm",
            "/close résumé confirm",
        ] {
            let output = common::execute_command(&registry, &harness.root, &context, input).await.unwrap();
            assert!(output.is_error, "{input}");
            assert!(output.extra.is_empty(), "{input}");
            assert!(!output.content.contains("private"), "{input}");
            assert_eq!(harness.controller.list_active_sessions().await.unwrap(), active_before);
            assert_eq!(store.list_sessions().await.unwrap(), stored_before);
            assert_eq!(store.inner.session_messages(&focused.session_id), history_before);
            assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        }
        let unknown = common::execute_command(&registry, &harness.root, &context, "/close not-known confirm")
            .await
            .unwrap();
        assert!(unknown.is_error);
        assert_eq!(unknown.content, "unknown session");
        assert!(unknown.extra.is_empty());
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), active_before);
        assert_eq!(store.list_sessions().await.unwrap(), stored_before);
        assert_eq!(store.inner.session_messages(&focused.session_id), history_before);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
        let no_target = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/close confirm")
            .await
            .unwrap();
        assert!(no_target.is_error);
        let invalid_focus = command_context(&SessionId::new("../private"));
        let output = common::execute_command(&registry, &harness.root, &invalid_focus, "/close confirm")
            .await
            .unwrap();
        assert!(output.is_error);
        assert!(!output.content.contains("private"));

        store.fail_delete.store(true, Ordering::SeqCst);
        let deletion_failure =
            common::execute_command(&registry, &harness.root, &context, "/close not-known confirm")
                .await
                .unwrap();
        assert!(deletion_failure.is_error);
        assert!(!deletion_failure.content.contains("private-store-details"));
        store.fail_delete.store(false, Ordering::SeqCst);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), active_before);
        assert_eq!(store.list_sessions().await.unwrap(), stored_before);
        assert!(active_before.iter().any(|meta| meta.session_id == sibling.session_id));
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("rejected close emitted session.closed"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("rejected close emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn confirmed_close_deletes_live_and_stored_only_history_without_touching_siblings() {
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
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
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
        let output = common::execute_command_with_operation(
            &harness.root,
            &registry,
            Some(operation),
            &command_context(&focused.session_id),
            &format!("/close {} confirm", target.session_id.0),
        )
        .await
        .unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], true);
        assert_eq!(output.extra["session_deleted"], true);
        assert_eq!(
            output.extra["deleted_session_id"].as_str(),
            Some(target.session_id.0.as_str())
        );
        let closed_event = closed.recv().await.unwrap();
        let deleted_event = deleted.recv().await.expect("successful live close deletion event");
        assert_eq!(closed_event.payload.session_id, target.session_id);
        assert_eq!(deleted_event.payload.session_id, target.session_id);
        assert_eq!(
            closed_event.payload.operation_id,
            Some(operation_id.clone())
        );
        assert_eq!(deleted_event.payload.operation_id, Some(operation_id));
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(closed_event.id < deleted_event.id);
        let status_update = status_updates.recv().await.expect("live-close invalidation");
        assert_eq!(status_update.scope_id, harness.root.id());
        assert_eq!(status_update.payload.session_id, None);
        assert_eq!(
            status_update.payload.key.as_deref(),
            Some("live_session_count")
        );
        assert!(store.inner.session_messages(&target.session_id).is_empty());
        assert_eq!(store.inner.session_messages(&focused.session_id), sibling_history);
        assert!(!store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == target.session_id));
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), vec![focused.clone()]);

        let loads_before = store.inner.load_session_calls();
        let output = common::execute_command(&registry, &harness.root, &command_context(&focused.session_id), "/close archived-session confirm")
            .await
            .unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], false);
        assert_eq!(output.extra["session_deleted"], true);
        assert_eq!(
            output.extra["deleted_session_id"].as_str(),
            Some(archived.session_id.0.as_str())
        );
        assert_eq!(store.inner.load_session_calls(), loads_before);
        let deleted_event = deleted.recv().await.expect("successful stored-only deletion event");
        assert_eq!(deleted_event.payload.session_id, archived.session_id);
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(store.inner.session_messages(&archived.session_id).is_empty());
        let remaining_stored = store.list_sessions().await.unwrap();
        assert_eq!(remaining_stored.len(), 2);
        assert!(remaining_stored.iter().any(|meta| meta.session_id == focused.session_id));
        assert!(remaining_stored.iter().any(|meta| meta.session_id == keyword.session_id));
        assert_eq!(store.inner.session_messages(&focused.session_id), sibling_history);

        let keyword_loads_before = store.inner.load_session_calls();
        let output = common::execute_command(&registry, &harness.root, &command_context(&focused.session_id), "/close confirm confirm")
            .await
            .unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], false);
        assert_eq!(output.extra["session_deleted"], true);
        assert_eq!(
            output.extra["deleted_session_id"].as_str(),
            Some(keyword.session_id.0.as_str())
        );
        assert_eq!(store.inner.load_session_calls(), keyword_loads_before);
        let deleted_event = deleted.recv().await.expect("successful keyword-session deletion event");
        assert_eq!(deleted_event.payload.session_id, keyword.session_id);
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(store.inner.session_messages(&keyword.session_id).is_empty());
        assert_eq!(store.list_sessions().await.unwrap(), vec![focused.clone()]);
        assert_eq!(store.inner.session_messages(&focused.session_id), sibling_history);
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), vec![focused]);
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("stored-only deletion emitted session.closed"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
            _ = status_updates.recv() => panic!("stored-only deletion emitted a status invalidation"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            biased;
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
async fn failed_delete_reports_partial_close_without_erasing_history() {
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
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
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
        store.fail_delete.store(true, Ordering::SeqCst);

        let output = common::execute_command(&registry, &harness.root, &command_context(&target.session_id), "/close confirm")
            .await
            .unwrap();
        assert!(output.is_error);
        assert_eq!(output.extra["session_closed"], true);
        assert_eq!(output.extra["session_deleted"], false);
        assert!(output.content.contains("closed"));
        assert!(output.content.contains("could not be deleted"));
        assert!(!output.content.contains("private-store-details"));
        assert!(output.extra.get("deleted_session_id").is_none());
        assert_eq!(closed.recv().await.unwrap().payload.session_id, target.session_id);
        let status_update = status_updates.recv().await.expect("live-close invalidation");
        assert_eq!(status_update.scope_id, harness.root.id());
        assert_eq!(status_update.payload.session_id, None);
        assert_eq!(
            status_update.payload.key.as_deref(),
            Some("live_session_count")
        );
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), vec![sibling.clone()]);
        assert_eq!(store.inner.session_messages(&target.session_id), history);
        assert!(store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == target.session_id));

        let archived = stored_meta("failed-stored-delete");
        store.create_session(archived.clone()).await.unwrap();
        let output = common::execute_command(&registry, &harness.root, &CommandContext::default(), "/close failed-stored-delete confirm")
            .await
            .unwrap();
        assert!(output.is_error);
        assert_eq!(output.extra["session_closed"], false);
        assert_eq!(output.extra["session_deleted"], false);
        assert!(output.extra.get("deleted_session_id").is_none());
        assert!(store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == archived.session_id));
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
async fn busy_close_settles_turn_before_delete_and_keeps_sibling_available() {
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
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut deleted = harness.subscribe(&topics::SESSION_DELETED);
        harness.submit(&target.session_id, "busy", "block").await;
        common::wait_until(|| provider.call_count() == 1).await;
        assert_eq!(store.inner.active_lease_count(), 1);

        let close_task = tokio::spawn({
            let registry = registry.clone();
            let root = harness.root.clone();
            let context = command_context(&target.session_id);
            async move { common::execute_command(&registry, &root, &context, "/close confirm").await }
        });
        after_entered.wait().await;
        tokio::select! {
            biased;
            _ = completed.recv() => panic!("turn completed while the after-turn hook was held"),
            _ = closed.recv() => panic!("session.closed preceded the authoritative turn terminal"),
            _ = tokio::task::yield_now() => {}
        }
        assert!(!close_task.is_finished());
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
        let output = close_task.await.unwrap().unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], true);
        assert_eq!(output.extra["session_deleted"], true);
        assert_eq!(store.active_leases_at_delete.load(Ordering::SeqCst), 0);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.list_sessions().await.unwrap(), vec![sibling]);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn failed_worker_close_never_attempts_store_deletion() {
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
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let output = common::execute_command(&registry, &harness.root, &command_context(&target.session_id), "/close confirm")
            .await
            .unwrap();
        assert!(output.is_error);
        assert_eq!(output.extra["session_closed"], true);
        assert_eq!(output.extra["session_deleted"], false);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        assert!(harness.controller.list_active_sessions().await.unwrap().is_empty());
        assert!(store.list_sessions().await.unwrap().iter().any(|meta| meta.session_id == target.session_id));
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn held_lease_and_cancelled_caller_still_finish_before_checkpoint_drain() {
    within(async {
        let store = ObservedStore::new();
        let backend = Arc::new(InMemoryCheckpointBackend::new());
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
            let checkpoint: Arc<dyn CheckpointBackend> = backend.clone();
            root.register_service::<dyn CheckpointBackend>(checkpoint).unwrap();
        })
        .await;
        let stored = stored_meta("held-session");
        store.create_session(stored.clone()).await.unwrap();
        let holder = store.lease_session(&stored.session_id).await.unwrap();
        let snapshot = CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants: vec![ParticipantSnapshot {
                participant_id: "agent_runtime".to_string(),
                schema_version: 1,
                payload: format!("snapshot:{}", stored.session_id.0).into_bytes(),
            }],
        };
        backend
            .stage(snapshot, &["agent_runtime".to_string()], None)
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let committed = backend.load_latest().await.unwrap();
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let close_task = tokio::spawn({
            let root = harness.root.clone();
            async move {
                common::execute_command(&registry, &root, &CommandContext::default(), "/close held-session confirm")
                    .await
            }
        });
        store.delete_entered.wait().await;
        assert!(!close_task.is_finished());
        assert!(harness.controller.attach_session(common::operation_context(), &stored.session_id).await.is_err());
        close_task.abort();
        let _ = close_task.await;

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
            assert!(!drain.is_finished(), "checkpoint drain passed an admitted deletion");
        }
        assert_eq!(backend.load_latest().await.unwrap(), committed);
        holder.release().await.unwrap();
        drain.await.unwrap().unwrap();
        assert!(store.list_sessions().await.unwrap().is_empty());
        assert_eq!(backend.load_latest().await.unwrap(), committed);
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn live_only_close_keeps_history_and_confirmed_delete_waits_for_its_worker() {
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
        assert!(harness.controller.list_active_sessions().await.unwrap().is_empty());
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

        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let close_task = tokio::spawn({
            let root = harness.root.clone();
            let context = command_context(&target.session_id);
            async move { common::execute_command(&registry, &root, &context, "/close confirm").await }
        });
        let attach_task = tokio::spawn({
            let controller = harness.controller.clone();
            let session_id = target.session_id.clone();
            async move { controller.attach_session(common::operation_context(), &session_id).await }
        });
        common::wait_until(|| attach_task.is_finished()).await;
        assert!(attach_task.await.unwrap().is_err());
        assert!(!close_task.is_finished());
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

        let output = close_task.await.unwrap().unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], false);
        assert_eq!(output.extra["session_deleted"], true);
        assert_eq!(
            output.extra["deleted_session_id"].as_str(),
            Some(target.session_id.0.as_str())
        );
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
async fn confirmed_close_waits_for_detached_subagent_and_store_lease() {
    within(async {
        let store = ObservedStore::new();
        let parent_scope_ready = Gate::new();
        let parent_release = Gate::new();
        let entered = Gate::new();
        let release = Gate::new();
        let captured_parent_scope = Arc::new(std::sync::Mutex::new(
            None::<rcode_core::Scope>,
        ));
        let provider = common::FakeProvider::new(
            "fake",
            Arc::new({
                let parent_scope_ready = parent_scope_ready.clone();
                let parent_release = parent_release.clone();
                let captured_parent_scope = Arc::clone(&captured_parent_scope);
                let entered = entered.clone();
                let release = release.clone();
                move |scope, _request, _index| {
                    let depth = scope
                        .get_inherited(&keys::AGENT_CONTEXT)
                        .expect("provider runs with agent context")
                        .expect("agent context is installed")
                        .depth;
                    let parent_scope_ready = parent_scope_ready.clone();
                    let parent_release = parent_release.clone();
                    let captured_parent_scope = Arc::clone(&captured_parent_scope);
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        if depth == 0 {
                            *captured_parent_scope.lock().unwrap() = Some(scope);
                            parent_scope_ready.open();
                            parent_release.wait().await;
                            Ok(common::text_response("parent turn finished"))
                        } else {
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
        let parent_session = harness.create_session().await;
        let lease = store.lease_session(&target.session_id).await.unwrap();
        let mut parent_completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        let parent_turn_id = TurnId::new("detached-parent");
        harness
            .submit(&parent_session.session_id, &parent_turn_id.0, "hold parent turn")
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
        let parent_scope = turn_scope.fork();
        parent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: target.session_id.clone(),
                agent_id: AgentId::new(format!("{}.agent-0", target.session_id.0)),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        parent_scope.set_local(&keys::SHARED_ARTIFACTS, Arc::new(ArtifactStore::new()));
        let lease_key: rcode_core::StateKey<Arc<dyn SessionLease>> =
            rcode_core::StateKey::new("agent_runtime.session_lease");
        parent_scope.set_local(&lease_key, Arc::clone(&lease));
        let mut child = tokio::spawn({
            let spawner = harness.spawner.clone();
            async move {
                spawner
                    .run_subagent(
                        &parent_scope,
                        None,
                        common::subagent_spec("child", ContextMode::Isolated),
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
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let mut close_task = tokio::spawn({
            let root = harness.root.clone();
            let context = command_context(&target.session_id);
            async move { common::execute_command(&registry, &root, &context, "/close confirm").await }
        });
        tokio::select! {
            biased;
            result = &mut close_task => {
                panic!("confirmed close returned before publishing SESSION_CLOSED: {result:?}")
            }
            event = closed.recv() => {
                assert_eq!(event.unwrap().payload.session_id, target.session_id);
            }
        }
        for _ in 0..32 {
            tokio::task::yield_now().await;
            assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
            assert!(!close_task.is_finished());
        }
        release.open();
        let child_result = child.await.unwrap().unwrap();
        assert_eq!(child_result.status, TurnCompletionStatus::Completed);
        parent_release.open();
        let parent_result = Harness::next_completion(&mut parent_completed, &parent_turn_id).await;
        assert_eq!(parent_result.status, TurnCompletionStatus::Completed);
        tokio::select! {
            biased;
            result = &mut close_task => {
                panic!("confirmed close returned before entering deletion: {result:?}")
            }
            _ = store.delete_entered.wait() => {}
        }
        assert!(
            !close_task.is_finished(),
            "deletion must wait for the external lease"
        );
        lease.release().await.unwrap();
        let output = close_task.await.unwrap().unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], true);
        assert_eq!(output.extra["session_deleted"], true);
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
async fn confirmed_close_deletes_a_stored_only_fallback_session() {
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

        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        tokio::select! {
            biased;
            _ = deleted.recv() => panic!("direct live-only close emitted session.deleted"),
            _ = tokio::task::yield_now() => {}
        }
        let output = common::execute_command(&registry, &harness.root, &command_context(&target.session_id), "/close confirm")
            .await
            .unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], false);
        assert_eq!(output.extra["session_deleted"], true);
        assert_eq!(
            output.extra["deleted_session_id"].as_str(),
            Some(target.session_id.0.as_str())
        );
        let deleted_event = deleted.recv().await.expect("fallback stored-only deletion event");
        assert_eq!(deleted_event.payload.session_id, target.session_id);
        assert_eq!(deleted_event.scope_id, harness.root.id());
        assert!(harness.controller.attach_session(common::operation_context(), &target.session_id).await.is_err());
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn bare_close_warns_without_closing_or_deleting_stored_history() {
    within(async {
        let store = ObservedStore::new();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |root, _, _| {
            let service: Arc<dyn SessionStore> = store.clone();
            root.register_service::<dyn SessionStore>(service).unwrap();
        })
        .await;
        let target = harness.create_session().await;
        seed_history(&store, &target.session_id, "root", "keep history").await;
        let history = store.inner.session_messages(&target.session_id);
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let mut closed = harness.subscribe(&topics::SESSION_CLOSED);
        let output = common::execute_command(&registry, &harness.root, &command_context(&target.session_id), "/close")
            .await
            .unwrap();
        assert!(!output.is_error);
        assert!(output.content.contains("/close [<id>] confirm"));
        assert!(output.content.contains("deletes"));
        assert!(output.extra.is_empty());
        assert_eq!(harness.controller.list_active_sessions().await.unwrap(), vec![target.clone()]);
        assert_eq!(store.list_sessions().await.unwrap(), vec![target.clone()]);
        assert_eq!(store.inner.session_messages(&target.session_id), history);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
        tokio::select! {
            biased;
            _ = closed.recv() => panic!("bare close emitted session.closed"),
            _ = tokio::task::yield_now() => {}
        }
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
        let registry = harness.root.require_service::<CommandRegistry>().unwrap();
        let deletion = tokio::spawn({
            let root = harness.root.clone();
            async move {
                common::execute_command(&registry, &root, &CommandContext::default(), "/close attach-race confirm")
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
        let output = deletion.await.unwrap().unwrap();
        assert!(!output.is_error);
        assert_eq!(output.extra["session_closed"], false);
        assert_eq!(output.extra["session_deleted"], true);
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
        let mut activity = harness.subscribe(&topics::ACTIVITY_COMPLETED);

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
        assert_eq!(completion.payload.operation_id, operation_id);
        assert_eq!(completion.payload.kind, "session.update_model");
        assert_eq!(
            completion.payload.session_id,
            Some(session.session_id.clone())
        );
        tokio::select! {
            biased;
            _ = activity.recv() => panic!("one action emitted multiple completions"),
            _ = tokio::task::yield_now() => {}
        }
        harness.stop().await;
    })
    .await;
}
