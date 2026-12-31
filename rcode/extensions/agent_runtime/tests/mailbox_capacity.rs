//! `AGT-API-05`, `AGT-API-06`, `AGT-ACC-05`, `AGT-ACC-06`: mailbox capacity is captured at
//! context creation, existing contexts are never resized by reload, and later turns/subagents
//! adopt the reloaded value through their pinned snapshot.

mod common;

use common::{
    as_executor, as_provider, config_document, subagent_spec, within, FakeExecutor, FakeProvider,
    Gate, Harness, Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, ConfigReloadStatus, CoreError, CoreResult, QuiescePhase, Scope};
use rcode_protocol::{
    keys, topics, AgentId, AgentMailbox, AgentMailboxMessage, ContextMode, DataApplied,
    DataCommit, DataEntry, DataExpectation, DataMutationOutcome, LlmRequest, LlmResponse,
    MessageId, Role, SessionId, SessionDataMutation, SubagentSpawner, ToolCallRequest,
    ToolCallResult, ToolExecutor, TurnCompletionStatus, TurnId,
};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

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

type DurableMap = Arc<Mutex<HashMap<String, DataEntry>>>;

static TEST_MUTATIONS: LazyLock<Mutex<HashMap<usize, DurableMap>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static NEXT_MESSAGE: LazyLock<Mutex<u64>> = LazyLock::new(|| Mutex::new(0));

struct TestMutation {
    session_id: SessionId,
    map: DurableMap,
}

fn mutation_for(mailbox: &AgentMailbox) -> TestMutation {
    let id = mailbox as *const AgentMailbox as usize;
    let map = {
        let mut maps = TEST_MUTATIONS.lock().unwrap();
        Arc::clone(maps.entry(id).or_default())
    };
    TestMutation {
        session_id: SessionId::new("capacity-test"),
        map,
    }
}

#[async_trait::async_trait]
impl SessionDataMutation for TestMutation {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>> {
        Ok(self.map.lock().unwrap().get(key).cloned())
    }

    async fn contains(&self, key: &str) -> CoreResult<bool> {
        Ok(self.map.lock().unwrap().contains_key(key))
    }

    async fn keys(&self) -> CoreResult<Vec<String>> {
        Ok(self.map.lock().unwrap().keys().cloned().collect())
    }

    async fn set(
        &self,
        key: &str,
        expectation: DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<DataMutationOutcome> {
        let mut map = self.map.lock().unwrap();
        let current = map.get(key).cloned();
        let matches = match expectation {
            DataExpectation::Any => true,
            DataExpectation::Absent => current.is_none(),
            DataExpectation::Revision(revision) => {
                current.as_ref().is_some_and(|entry| entry.revision == revision)
            }
        };
        if !matches {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        let revision = current.map(|entry| entry.revision).unwrap_or(0) + 1;
        let entry = DataEntry { value, revision };
        map.insert(key.to_string(), entry.clone());
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Set(entry),
        }))
    }

    async fn remove(
        &self,
        key: &str,
        _expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        let removed = self.map.lock().unwrap().remove(key).is_some();
        if removed {
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Removed,
            }))
        } else {
            Ok(DataMutationOutcome::Unchanged)
        }
    }

    async fn clear(&self) -> CoreResult<DataMutationOutcome> {
        let removed = self.map.lock().unwrap().len();
        self.map.lock().unwrap().clear();
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Cleared { removed },
        }))
    }
}

async fn push_body(mailbox: &AgentMailbox, body: &str) -> bool {
    let mutation = mutation_for(mailbox);
    let seq = {
        let mut next = NEXT_MESSAGE.lock().unwrap();
        *next += 1;
        *next
    };
    let message = AgentMailboxMessage {
        session_id: SessionId::new("capacity-test"),
        from: AgentId::new("peer"),
        to: AgentId::new("target"),
        kind: "note".to_string(),
        body: body.to_string(),
        message_id: MessageId::new(format!("{body}-{seq}")),
    };
    let outcome = mailbox
        .push(&mutation, message)
        .await
        .expect("durable push");
    match outcome.mutation {
        DataMutationOutcome::Applied(_) => outcome.overflowed,
        other => panic!("expected durable Applied push, got {other:?}"),
    }
}

async fn push_messages(mailbox: &AgentMailbox, prefix: &str, count: usize) -> Vec<bool> {
    let mut outcomes = Vec::with_capacity(count);
    for index in 1..=count {
        outcomes.push(push_body(mailbox, &format!("{prefix}-{index}")).await);
    }
    outcomes
}

async fn drain_bodies(mailbox: &AgentMailbox) -> Vec<String> {
    let mutation = mutation_for(mailbox);
    let messages = mailbox.unread();
    let mut bodies = Vec::with_capacity(messages.len());
    for message in messages {
        bodies.push(message.body.clone());
        mailbox
            .acknowledge_consumed(&mutation, &message.message_id)
            .await
            .expect("durable ack");
    }
    bodies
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
                        let (name, task) = match call.name.as_str() {
                            "delegate-pinned" => ("Pinned Mailbox Child", "pinned child"),
                            "delegate-next" => ("Next Mailbox Child", "next child"),
                            other => {
                                return Err(rcode_core::CoreError::External {
                                    extension: "mailbox_capacity_test".to_string(),
                                    message: format!("unexpected tool: {other}"),
                                })
                            }
                        };
                        let result = spawner
                            .run_subagent(&scope, None, subagent_spec(name, task, ContextMode::Isolated))
                            .await?;
                        let output = result.output.clone();
                        outcomes.lock().unwrap().push(result);
                        results.push(ToolCallResult { call_id: call.id,
                        name: call.name,
                        output,
                        is_error: false, truncated: false, images: Vec::new(),  });
                    }
                    Ok(results)
                })
            }
        }));

        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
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
            push_messages(&parent_mailbox, "parent", 2).await,
            vec![false, false]
        );
        assert_eq!(parent_mailbox.len(), 2);

        let mut reloaded = config.clone();
        reloaded.mailbox_capacity = 5;
        let outcome = harness
            .config_source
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
        assert!(push_body(&parent_mailbox, "parent-3").await);
        assert_eq!(parent_mailbox.len(), 2);
        assert_eq!(
            drain_bodies(&parent_mailbox).await,
            vec!["parent-2".to_string(), "parent-3".to_string()]
        );

        assert_eq!(
            push_messages(&child_one_mailbox, "pinned", 3).await,
            vec![false, false, true]
        );
        assert_eq!(child_one_mailbox.len(), 2);
        assert_eq!(
            drain_bodies(&child_one_mailbox).await,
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
            push_messages(&child_two_mailbox, "next", 6).await,
            vec![false, false, false, false, false, true]
        );
        assert_eq!(child_two_mailbox.len(), 5);
        assert_eq!(
            drain_bodies(&child_two_mailbox).await,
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
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;

        let mut reloaded = config.clone();
        reloaded.mailbox_capacity = 5;
        let outcome = harness
            .config_source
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
            push_messages(&mailbox, "main", 6).await,
            vec![false, false, false, false, false, true]
        );
        assert_eq!(mailbox.len(), 5);
        assert_eq!(
            drain_bodies(&mailbox).await,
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

#[tokio::test]
async fn disabled_mailbox_rejects_deliveries_skips_injection_and_restores_on_reenable() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            ..AgentRuntimeConfig::default()
        };
        let responder: Respond = Arc::new(
            |_scope: Scope,
             _request: LlmRequest,
             _index: usize|
             -> BoxFuture<'static, CoreResult<LlmResponse>> {
                Box::pin(async move { Ok(common::text_response("ok")) })
            },
        );
        let provider = FakeProvider::new("fake", responder);
        let harness = Harness::start(&config, |_root, providers, _tools| {
            providers.declare_provider(as_provider(Arc::clone(&provider)));
        })
        .await;
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let queued = AgentMailboxMessage {
            session_id: meta.session_id.clone(),
            from: AgentId::new("peer"),
            to: root_agent.clone(),
            kind: "note".to_string(),
            body: "queued while enabled".to_string(),
            message_id: MessageId::new("mailbox-disabled-queued"),
        };
        let outcome = harness
            .controller
            .send_agent_mailbox_message(queued.clone())
            .await
            .expect("enabled mailbox delivery");
        assert!(matches!(outcome.mutation, DataMutationOutcome::Applied(_)));

        let mut disabled = config.clone();
        disabled.enable_mailbox = false;
        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&disabled))
            .await
            .expect("valid mailbox toggle reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);

        let direct = AgentMailboxMessage {
            session_id: meta.session_id.clone(),
            from: AgentId::new("peer"),
            to: root_agent.clone(),
            kind: "note".to_string(),
            body: "rejected direct".to_string(),
            message_id: MessageId::new("mailbox-disabled-direct"),
        };
        assert!(matches!(
            harness.controller.send_agent_mailbox_message(direct).await,
            Err(CoreError::Config(_))
        ));
        harness
            .publish(
                &topics::AGENT_MAILBOX_MESSAGE,
                AgentMailboxMessage {
                    session_id: meta.session_id.clone(),
                    from: AgentId::new("peer"),
                    to: root_agent.clone(),
                    kind: "note".to_string(),
                    body: "rejected event".to_string(),
                    message_id: MessageId::new("mailbox-disabled-event"),
                },
            )
            .await;
        // Drain the reliable receiver while still disabled so the rejected publication cannot
        // race a later re-enable.
        harness.quiesce(QuiescePhase::DrainProducers).await;

        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness
            .submit(&meta.session_id, "disabled-mailbox", "first")
            .await;
        let first = Harness::next_completion(&mut completed, &TurnId::new("disabled-mailbox")).await;
        assert_eq!(first.status, TurnCompletionStatus::Completed);
        let mailbox = provider
            .scope(0)
            .get_inherited(&keys::AGENT_MAILBOX)
            .expect("mailbox lookup")
            .expect("mailbox state");
        assert_eq!(mailbox.len(), 1, "queued mailbox entry must be preserved");
        assert!(
            provider
                .request(0)
                .messages
                .iter()
                .all(|message| message.content != queued.body),
            "disabled mailbox must not inject queued messages into prompts"
        );
        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load history while mailbox disabled");
        assert!(
            history
                .iter()
                .all(|message| message.content != queued.body),
            "disabled mailbox must not consume history notices"
        );

        let reload = harness
            .config_source
            .propose_reload(&harness.root, config_document(&config))
            .await
            .expect("valid mailbox re-enable reload");
        assert_eq!(reload.status, ConfigReloadStatus::Applied);
        harness
            .submit(&meta.session_id, "enabled-mailbox", "second")
            .await;
        let second = Harness::next_completion(&mut completed, &TurnId::new("enabled-mailbox")).await;
        assert_eq!(second.status, TurnCompletionStatus::Completed);
        let second_request = provider.request(1);
        let notice = second_request
            .messages
            .iter()
            .find(|message| message.content == queued.body)
            .expect("re-enabled turn injects the preserved mailbox message");
        assert_eq!(notice.role, Role::System);
        assert_eq!(
            notice.extra.get("mailbox_from"),
            Some(&serde_json::Value::String("peer".to_string()))
        );
        let mailbox = provider
            .scope(1)
            .get_inherited(&keys::AGENT_MAILBOX)
            .expect("mailbox lookup")
            .expect("mailbox state");
        assert!(mailbox.is_empty(), "re-enabled turn consumes the queued message");
        let history = harness
            .controller
            .load_session_messages(&meta.session_id)
            .await
            .expect("load history after re-enable");
        assert_eq!(
            history
                .iter()
                .filter(|message| {
                    message.role == Role::System && message.content == queued.body
                })
                .count(),
            1,
            "preserved mailbox notice is appended exactly once"
        );
        assert!(history
            .iter()
            .all(|message| message.content != "rejected direct"
                && message.content != "rejected event"));
        harness.stop().await;
    })
    .await;
}
