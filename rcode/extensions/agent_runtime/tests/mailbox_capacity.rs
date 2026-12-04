//! `AGT-API-05`, `AGT-API-06`, `AGT-ACC-05`, `AGT-ACC-06`: mailbox capacity is captured at
//! context creation, existing contexts are never resized by reload, and later turns/subagents
//! adopt the reloaded value through their pinned snapshot.

mod common;

use common::{
    as_executor, as_provider, config_document, subagent_spec, within, FakeExecutor, FakeProvider,
    Gate, Harness, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, ConfigReloadStatus, CoreResult, Scope};
use rcode_protocol::{
    keys, topics, AgentId, AgentMailbox, AgentMailboxMessage, ContextMode, LlmRequest,
    LlmResponse, Role, SessionId, SubagentSpawner, ToolCallRequest, ToolCallResult,
    ToolExecutor, TurnCompletionStatus, TurnId,
};
use std::sync::{Arc, Mutex};

fn last_user_content(request: &LlmRequest) -> String {
    request
        .messages
        .iter()
        .rev()
        .find(|message| message.role == Role::User)
        .map(|message| message.content.clone())
        .unwrap_or_default()
}

/// Whether the current iteration has already appended a tool result after its user prompt.
fn has_tool_after_last_user(request: &LlmRequest) -> bool {
    let start = request
        .messages
        .iter()
        .rposition(|message| message.role == Role::User)
        .map(|index| index + 1)
        .unwrap_or(0);
    request.messages[start..]
        .iter()
        .any(|message| message.role == Role::Tool)
}

fn push_body(mailbox: &AgentMailbox, body: &str) -> bool {
    mailbox.push(AgentMailboxMessage {
        session_id: SessionId::new("capacity-test"),
        from: AgentId::new("peer"),
        to: AgentId::new("target"),
        kind: "note".to_string(),
        body: body.to_string(),
    })
}

fn push_messages(mailbox: &AgentMailbox, prefix: &str, count: usize) -> Vec<bool> {
    (1..=count)
        .map(|index| push_body(mailbox, &format!("{prefix}-{index}")))
        .collect()
}

fn drain_bodies(mailbox: &AgentMailbox) -> Vec<String> {
    mailbox
        .drain_all()
        .into_iter()
        .map(|message| message.body)
        .collect()
}

#[tokio::test]
async fn in_flight_tree_keeps_creation_capacity_and_later_turns_use_the_reload() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 2,
            ..AgentRuntimeConfig::default()
        };
        let parent_seen = Gate::new();
        let spawn_release = Gate::new();
        let child_one_started = Gate::new();
        let child_one_release = Gate::new();
        let child_two_started = Gate::new();
        let child_two_release = Gate::new();
        let parent_mailbox = Arc::new(Mutex::new(None::<Arc<AgentMailbox>>));
        let child_one_mailbox = Arc::new(Mutex::new(None::<Arc<AgentMailbox>>));
        let child_two_mailbox = Arc::new(Mutex::new(None::<Arc<AgentMailbox>>));
        let parent_scope = Arc::new(Mutex::new(None::<Scope>));
        let child_one_scope = Arc::new(Mutex::new(None::<Scope>));

        let responder: Respond = Arc::new({
            let parent_seen = parent_seen.clone();
            let child_one_started = child_one_started.clone();
            let child_one_release = child_one_release.clone();
            let child_two_started = child_two_started.clone();
            let child_two_release = child_two_release.clone();
            let parent_mailbox = Arc::clone(&parent_mailbox);
            let child_one_mailbox = Arc::clone(&child_one_mailbox);
            let child_two_mailbox = Arc::clone(&child_two_mailbox);
            let parent_scope = Arc::clone(&parent_scope);
            let child_one_scope = Arc::clone(&child_one_scope);
            move |scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let parent_seen = parent_seen.clone();
                let child_one_started = child_one_started.clone();
                let child_one_release = child_one_release.clone();
                let child_two_started = child_two_started.clone();
                let child_two_release = child_two_release.clone();
                let parent_mailbox = Arc::clone(&parent_mailbox);
                let child_one_mailbox = Arc::clone(&child_one_mailbox);
                let child_two_mailbox = Arc::clone(&child_two_mailbox);
                let parent_scope = Arc::clone(&parent_scope);
                let child_one_scope = Arc::clone(&child_one_scope);
                Box::pin(async move {
                    let last_user = last_user_content(&request);
                    if last_user == "pinned child" {
                        let mailbox = scope
                            .get_inherited(&keys::AGENT_MAILBOX)
                            .expect("child mailbox lookup")
                            .expect("child mailbox state");
                        *child_one_mailbox.lock().unwrap() = Some(mailbox);
                        *child_one_scope.lock().unwrap() = Some(scope.clone());
                        child_one_started.open();
                        child_one_release.wait().await;
                        Ok(common::text_response("pinned child done"))
                    } else if last_user == "next child" {
                        let mailbox = scope
                            .get_inherited(&keys::AGENT_MAILBOX)
                            .expect("child mailbox lookup")
                            .expect("child mailbox state");
                        *child_two_mailbox.lock().unwrap() = Some(mailbox);
                        child_two_started.open();
                        child_two_release.wait().await;
                        Ok(common::text_response("next child done"))
                    } else if last_user == "parent one" || last_user == "parent two" {
                        if has_tool_after_last_user(&request) {
                            return Ok(common::text_response(if last_user == "parent one" {
                                "parent one done"
                            } else {
                                "parent two done"
                            }));
                        }
                        if last_user == "parent one" {
                            let mailbox = scope
                                .get_inherited(&keys::AGENT_MAILBOX)
                                .expect("parent mailbox lookup")
                                .expect("parent mailbox state");
                            *parent_mailbox.lock().unwrap() = Some(mailbox);
                            *parent_scope.lock().unwrap() = Some(scope.clone());
                            parent_seen.open();
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("p1", "delegate-pinned", &[])],
                            ))
                        } else {
                            Ok(common::tool_response(
                                "delegate",
                                vec![common::tool_call("p2", "delegate-next", &[])],
                            ))
                        }
                    } else {
                        Ok(common::text_response("unexpected prompt"))
                    }
                })
            }
        });

        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let executor = FakeExecutor::new(Arc::new({
            let outcomes = Arc::clone(&outcomes);
            let spawn_release = spawn_release.clone();
            move |scope: Scope,
                  _batch_id: String,
                  calls: Vec<ToolCallRequest>|
                  -> BoxFuture<'static, CoreResult<Vec<ToolCallResult>>> {
                let outcomes = Arc::clone(&outcomes);
                let spawn_release = spawn_release.clone();
                Box::pin(async move {
                    spawn_release.wait().await;
                    let spawner = scope
                        .require_service::<dyn SubagentSpawner>()
                        .expect("spawner service");
                    let mut results = Vec::with_capacity(calls.len());
                    for call in calls {
                        let task = match call.name.as_str() {
                            "delegate-pinned" => "pinned child",
                            "delegate-next" => "next child",
                            other => {
                                return Err(rcode_core::CoreError::External {
                                    extension: "mailbox_capacity_test".to_string(),
                                    message: format!("unexpected tool: {other}"),
                                })
                            }
                        };
                        let result = spawner
                            .run_subagent(&scope, None, subagent_spec(task, ContextMode::Isolated))
                            .await?;
                        let output = result.output.clone();
                        outcomes.lock().unwrap().push(result);
                        results.push(ToolCallResult {
                            call_id: call.id,
                            name: call.name,
                            output,
                            is_error: false,
                            truncated: false,
                        });
                    }
                    Ok(results)
                })
            }
        }));

        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers
                .register(as_provider(Arc::clone(&provider)))
                .unwrap();
            root.register_service::<dyn ToolExecutor>(as_executor(Arc::clone(&executor)))
                .unwrap();
        })
        .await;
        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);

        // Turn one pins capacity 2. Reload while the turn is blocked before spawning; the
        // child must still use the turn's pinned value rather than the new active value.
        harness.submit(&meta.session_id, "one", "parent one").await;
        parent_seen.wait().await;
        let parent_mailbox = parent_mailbox
            .lock()
            .unwrap()
            .clone()
            .expect("parent mailbox captured");
        assert_eq!(
            push_messages(&parent_mailbox, "parent", 2),
            vec![false, false]
        );
        assert_eq!(parent_mailbox.len(), 2);

        let mut reloaded = config.clone();
        reloaded.mailbox_capacity = 5;
        let outcome = harness
            .root
            .config_store()
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid mailbox capacity reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(outcome.version, 2);
        assert!(outcome.pending_paths.is_empty());
        spawn_release.open();
        child_one_started.wait().await;
        let child_one_mailbox = child_one_mailbox
            .lock()
            .unwrap()
            .clone()
            .expect("child mailbox captured");

        let parent_scope = parent_scope
            .lock()
            .unwrap()
            .clone()
            .expect("parent scope captured");
        let current_parent_mailbox = parent_scope
            .get_inherited(&keys::AGENT_MAILBOX)
            .expect("parent mailbox lookup")
            .expect("parent mailbox state");
        assert!(
            Arc::ptr_eq(&parent_mailbox, &current_parent_mailbox),
            "reload must not replace the existing main-agent mailbox"
        );
        let child_one_scope = child_one_scope
            .lock()
            .unwrap()
            .clone()
            .expect("child scope captured");
        let current_child_one_mailbox = child_one_scope
            .get_inherited(&keys::AGENT_MAILBOX)
            .expect("child mailbox lookup")
            .expect("child mailbox state");
        assert!(
            Arc::ptr_eq(&child_one_mailbox, &current_child_one_mailbox),
            "reload must not replace an in-flight subagent mailbox"
        );
        assert_eq!(
            parent_mailbox.len(),
            2,
            "reload must not drain or resize the existing main-agent mailbox"
        );
        assert!(push_body(&parent_mailbox, "parent-3"));
        assert_eq!(parent_mailbox.len(), 2);
        assert_eq!(
            drain_bodies(&parent_mailbox),
            vec!["parent-2".to_string(), "parent-3".to_string()]
        );

        assert_eq!(
            push_messages(&child_one_mailbox, "pinned", 3),
            vec![false, false, true]
        );
        assert_eq!(child_one_mailbox.len(), 2);
        assert_eq!(
            drain_bodies(&child_one_mailbox),
            vec!["pinned-2".to_string(), "pinned-3".to_string()]
        );

        child_one_release.open();
        let one = Harness::next_completion(&mut completed, &TurnId::new("one")).await;
        assert_eq!(one.status, TurnCompletionStatus::Completed);
        assert_eq!(one.final_content.as_deref(), Some("parent one done"));

        // Turn two pins capacity 5; its child adopts the reloaded value.
        harness.submit(&meta.session_id, "two", "parent two").await;
        child_two_started.wait().await;
        let child_two_mailbox = child_two_mailbox
            .lock()
            .unwrap()
            .clone()
            .expect("second child mailbox captured");
        assert_eq!(
            push_messages(&child_two_mailbox, "next", 6),
            vec![false, false, false, false, false, true]
        );
        assert_eq!(child_two_mailbox.len(), 5);
        assert_eq!(
            drain_bodies(&child_two_mailbox),
            vec![
                "next-2".to_string(),
                "next-3".to_string(),
                "next-4".to_string(),
                "next-5".to_string(),
                "next-6".to_string(),
            ]
        );

        child_two_release.open();
        let two = Harness::next_completion(&mut completed, &TurnId::new("two")).await;
        assert_eq!(two.status, TurnCompletionStatus::Completed);
        assert_eq!(two.final_content.as_deref(), Some("parent two done"));

        {
            let outcomes = outcomes.lock().unwrap();
            assert_eq!(outcomes.len(), 2);
            assert!(outcomes
                .iter()
                .all(|result| result.status == TurnCompletionStatus::Completed));
        }
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn session_created_after_reload_uses_new_mailbox_capacity() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 2,
            ..AgentRuntimeConfig::default()
        };
        let started = Gate::new();
        let release = Gate::new();
        let new_main_mailbox = Arc::new(Mutex::new(None::<Arc<AgentMailbox>>));
        let responder: Respond = Arc::new({
            let started = started.clone();
            let release = release.clone();
            let new_main_mailbox = Arc::clone(&new_main_mailbox);
            move |scope: Scope,
                  request: LlmRequest,
                  _index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                let started = started.clone();
                let release = release.clone();
                let new_main_mailbox = Arc::clone(&new_main_mailbox);
                Box::pin(async move {
                    assert_eq!(last_user_content(&request), "new main");
                    let mailbox = scope
                        .get_inherited(&keys::AGENT_MAILBOX)
                        .expect("new main mailbox lookup")
                        .expect("new main mailbox state");
                    *new_main_mailbox.lock().unwrap() = Some(mailbox);
                    started.open();
                    release.wait().await;
                    Ok(common::text_response("new main done"))
                })
            }
        });
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers
                .register(as_provider(Arc::clone(&provider)))
                .unwrap();
        })
        .await;

        let mut reloaded = config.clone();
        reloaded.mailbox_capacity = 5;
        let outcome = harness
            .root
            .config_store()
            .propose_reload(&harness.root, config_document(&reloaded))
            .await
            .expect("valid mailbox capacity reload must commit");
        assert_eq!(outcome.status, ConfigReloadStatus::Applied);
        assert_eq!(outcome.version, 2);
        assert!(outcome.pending_paths.is_empty());

        let meta = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "new-main", "new main").await;
        started.wait().await;
        let mailbox = new_main_mailbox
            .lock()
            .unwrap()
            .clone()
            .expect("new main mailbox captured");
        assert_eq!(
            push_messages(&mailbox, "main", 6),
            vec![false, false, false, false, false, true]
        );
        assert_eq!(mailbox.len(), 5);
        assert_eq!(
            drain_bodies(&mailbox),
            vec![
                "main-2".to_string(),
                "main-3".to_string(),
                "main-4".to_string(),
                "main-5".to_string(),
                "main-6".to_string(),
            ]
        );
        release.open();
        let done = Harness::next_completion(&mut completed, &TurnId::new("new-main")).await;
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        assert_eq!(done.final_content.as_deref(), Some("new main done"));
        harness.stop().await;
    })
    .await;
}
