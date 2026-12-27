//! `AGT-API-03`, `AGT-API-05`, `PROTO-API-01`: session and turn identifiers are UUIDv4 with a
//! type prefix, child agent identifiers are readable `agent-<word>-<word>-<word>` IDs, the root
//! agent ID stays derived from the session ID, and caller-supplied IDs are preserved verbatim.

mod common;

use common::{
    as_executor, as_provider, subagent_spec, within, FakeExecutor, FakeProvider, Harness, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, ContextMode, LlmRequest, LlmResponse, SessionId, SubagentResult, SubagentSpawner,
    ToolCallRequest, ToolCallResult, TurnCompletionStatus, TurnId,
};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// Asserts `value` is `prefix` followed by a canonical lowercase hyphenated UUIDv4.
fn assert_generated_id(value: &str, prefix: &str) {
    let raw = value
        .strip_prefix(prefix)
        .unwrap_or_else(|| panic!("generated ID '{value}' must start with '{prefix}'"));
    let parsed = Uuid::parse_str(raw)
        .unwrap_or_else(|error| panic!("generated ID '{value}' must embed a UUID: {error}"));
    assert_eq!(
        parsed.get_version_num(),
        4,
        "generated ID '{value}' must be UUIDv4"
    );
    assert_eq!(
        raw,
        parsed.hyphenated().to_string(),
        "generated ID '{value}' must use the lowercase hyphenated UUID form"
    );
}

/// Asserts `value` is a canonical `agent-<word>-<word>-<word>` lowercase word ID.
fn assert_child_agent_id(value: &str) {
    let words = value
        .strip_prefix("agent-")
        .unwrap_or_else(|| panic!("generated child ID '{value}' must start with 'agent-'"));
    let words: Vec<&str> = words.split('-').collect();
    assert_eq!(
        words.len(),
        3,
        "generated child ID '{value}' must have exactly three words"
    );
    for word in words {
        assert!(
            !word.is_empty() && word.chars().all(|ch| ch.is_ascii_lowercase()),
            "generated child ID '{value}' must use lowercase word parts"
        );
    }
}

/// `<session_id>.agent-0` must stay inside the shared safe path-character set (`STR-API-03`).
fn assert_root_agent_id(agent_id: &str, session_id: &SessionId) {
    let expected = format!("{}.agent-0", session_id.0);
    assert_eq!(agent_id, expected);
    assert!(
        agent_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-')),
        "root agent ID '{agent_id}' must use only [A-Za-z0-9._-]"
    );
}

fn has_user_content(request: &LlmRequest, expected: &str) -> bool {
    request
        .messages
        .iter()
        .any(|message| message.role == rcode_protocol::Role::User && message.content == expected)
}

fn has_tool_result(request: &LlmRequest) -> bool {
    request
        .messages
        .iter()
        .any(|message| message.role == rcode_protocol::Role::Tool)
}

fn text_responder() -> Respond {
    Arc::new(
        |_scope: Scope,
         _request: LlmRequest,
         _index: usize|
         -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move { Ok(common::text_response("reply")) })
        },
    )
}

#[tokio::test]
async fn generated_session_ids_and_the_root_agent_id_follow_the_uuid_contract() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder());
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;

        let first = harness.create_session().await;
        let second = harness.create_session().await;
        assert_generated_id(&first.session_id.0, "session-");
        assert_generated_id(&second.session_id.0, "session-");
        assert_ne!(
            first.session_id, second.session_id,
            "each generated session ID must be distinct"
        );

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&first.session_id, "root-turn", "hello").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("root-turn")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.session_id, first.session_id);
        // The submitted turn ID is used verbatim.
        assert_eq!(done.turn_id, TurnId::new("root-turn"));
        // The root agent ID remains deterministic, derived from the session ID.
        assert_root_agent_id(&done.agent_id.0, &first.session_id);
        let root_agent = format!("{}.agent-0", first.session_id.0);

        let context = provider
            .scope(0)
            .get_inherited(&keys::AGENT_CONTEXT)
            .unwrap()
            .expect("root agent context");
        assert_eq!(context.session_id, first.session_id);
        assert_eq!(context.agent_id.0, root_agent);
        assert_eq!(context.parent_agent_id, None);
        assert_eq!(context.depth, 0);

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn explicitly_supplied_session_and_turn_ids_are_never_rewritten() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            auto_create_session: true,
            ..AgentRuntimeConfig::default()
        };
        let provider = FakeProvider::new("fake", text_responder());
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;

        let explicit_session = SessionId::new("caller-selected-session");
        let explicit_turn = TurnId::new("caller-selected-turn");
        let mut created = harness.subscribe(&topics::SESSION_CREATED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        // Auto-create must adopt the submitted session ID instead of minting a new one.
        harness
            .submit(&explicit_session, &explicit_turn.0, "hello")
            .await;
        let created_event = created.recv().await.expect("auto-created session event");
        assert_eq!(created_event.payload.meta.session_id, explicit_session);
        let done = Harness::next_completion(&mut completed, &explicit_turn).await;
        assert_eq!(done.session_id, explicit_session);
        assert_eq!(done.turn_id, explicit_turn);
        assert_root_agent_id(&done.agent_id.0, &explicit_session);

        // A later turn reuses the same explicit session and its own explicit turn ID.
        let second_turn = TurnId::new("second-explicit-turn");
        harness
            .submit(&explicit_session, &second_turn.0, "again")
            .await;
        let second = Harness::next_completion(&mut completed, &second_turn).await;
        assert_eq!(second.session_id, explicit_session);
        assert_eq!(second.turn_id, second_turn);

        let sessions = harness.controller.list_active_sessions().await.unwrap();
        assert_eq!(sessions.len(), 1, "explicit sessions must not be duplicated");
        assert_eq!(sessions[0].session_id, explicit_session);

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn subagent_agent_ids_are_fresh_words_and_turns_are_fresh_uuid_v4_values() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if has_user_content(&request, "root ask") && !has_tool_result(&request) {
                    Box::pin(async move {
                        Ok(common::tool_response(
                            "delegating",
                            vec![common::tool_call("spawn", "delegate", &[])],
                        ))
                    })
                } else {
                    Box::pin(async move { Ok(common::text_response("done")) })
                }
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let outcomes: Arc<Mutex<Vec<CoreResult<SubagentResult>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                Box::pin(async move {
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("subagent spawner service");
                    for (name, task) in [
                        ("First Subagent", "first subagent"),
                        ("Second Subagent", "second subagent"),
                    ] {
                        let outcome = spawner
                            .run_subagent(&scope, None, subagent_spec(name, task, ContextMode::Isolated))
                            .await;
                        outcomes.lock().unwrap().push(outcome);
                    }
                    Ok(common::ok_results(&calls))
                })
            }
        }));
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
            root.register_service::<dyn rcode_protocol::ToolExecutor>(as_executor(Arc::clone(
                &executor,
            )))
            .unwrap();
        })
        .await;

        let meta = harness.create_session().await;
        let mut spawned = harness.subscribe(&topics::AGENT_SUBAGENT_SPAWNED);
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "tree", "root ask").await;
        let done = Harness::next_completion(&mut completed, &TurnId::new("tree")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_root_agent_id(&done.agent_id.0, &meta.session_id);

        let (first_agent, second_agent) = {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 2);
            let first = outcomes[0].as_ref().expect("first subagent must succeed");
            let second = outcomes[1].as_ref().expect("second subagent must succeed");
            assert_child_agent_id(&first.child_agent_id.0);
            assert_child_agent_id(&second.child_agent_id.0);
            assert_ne!(
                first.child_agent_id, second.child_agent_id,
                "each subagent must receive a distinct agent ID"
            );
            (first.child_agent_id.clone(), second.child_agent_id.clone())
        };

        let mut spawned_ids = Vec::new();
        for _ in 0..2 {
            let event = spawned.recv().await.expect("spawned event");
            assert_child_agent_id(&event.payload.child_agent_id.0);
            spawned_ids.push(event.payload.child_agent_id.clone());
        }
        assert_eq!(
            spawned_ids,
            vec![first_agent.clone(), second_agent.clone()]
        );

        // Subagent turn IDs are only observable through the pinned turn scope the provider sees.
        let mut child_agents = Vec::new();
        let mut child_turns = Vec::new();
        for index in 0..provider.call_count() {
            let scope = provider.scope(index);
            let context = scope
                .get_inherited(&keys::AGENT_CONTEXT)
                .unwrap()
                .expect("agent context");
            if context.depth != 1 {
                continue;
            }
            let turn = scope
                .get_inherited(&keys::TURN_STATE)
                .unwrap()
                .expect("subagent turn state");
            assert_eq!(turn.agent_id, context.agent_id);
            assert_generated_id(&turn.turn_id.0, "turn-");
            child_agents.push(context.agent_id);
            child_turns.push(turn.turn_id);
        }
        assert_eq!(child_agents, vec![first_agent, second_agent]);
        assert_eq!(child_turns.len(), 2);
        assert_ne!(
            child_turns[0], child_turns[1],
            "each subagent turn must receive a distinct turn ID"
        );

        harness.stop().await;
    })
    .await;
}
