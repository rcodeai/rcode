//! Durable session-data mutation wiring: mailbox push/overflow/ack, artifact append/load, grants.

mod common;

use common::{
    as_provider, operation_context, text_response, within, FakeProvider, Harness, MemoryStore,
    Respond,
};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    keys, topics, AgentId, AgentMailbox, AgentMailboxMessage, ArtifactEntry, ArtifactStore,
    DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, MessageId, SessionDataBinding,
    SessionDataGrant, SessionDataMutation, SessionDataOwner, SessionId, SessionStore, TurnId,
};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

fn config() -> AgentRuntimeConfig {
    AgentRuntimeConfig::default()
}

fn message(session_id: &rcode_protocol::SessionId, to: &AgentId, id: &str, body: &str) -> AgentMailboxMessage {
    AgentMailboxMessage {
        session_id: session_id.clone(),
        from: AgentId::new("peer"),
        to: to.clone(),
        kind: "note".to_string(),
        body: body.to_string(),
        message_id: MessageId::new(id),
    }
}

#[tokio::test]
async fn mailbox_push_overflow_ack_and_capability_revoke_are_durable() {
    within(async {
        let store = MemoryStore::new();
        let harness = Harness::start(&config(), |_, _, _| {}).await;
        harness.register_store(store.clone());
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        let (capability, revoker) = SessionDataGrant::new(lease.clone());
        let namespace = DataNamespace::parse("agent_runtime.mailbox").unwrap();
        let binding = SessionDataBinding::new(
            capability.clone(),
            SessionDataOwner::Agent(root_agent.clone()),
            namespace.clone(),
        );
        let mailbox = AgentMailbox::new(2);

        let first = message(&meta.session_id, &root_agent, "m1", "one");
        let second = message(&meta.session_id, &root_agent, "m2", "two");
        let third = message(&meta.session_id, &root_agent, "m3", "three");
        mailbox.push(&binding, first.clone()).await.expect("push 1");
        mailbox.push(&binding, second.clone()).await.expect("push 2");
        assert_eq!(mailbox.snapshot().unread, vec![first.clone(), second.clone()]);

        let overflow = mailbox.push(&binding, third.clone()).await.expect("overflow push");
        assert!(overflow.overflowed);
        assert_eq!(overflow.evicted, Some(MessageId::new("m1")));
        assert_eq!(mailbox.snapshot().unread, vec![second.clone(), third.clone()]);
        let keys = capability
            .data_keys(&SessionDataOwner::Agent(root_agent.clone()), &namespace)
            .await
            .expect("mailbox keys");
        let slot_count = keys.iter().filter(|key| key.starts_with("slot-")).count();
        assert_eq!(slot_count, 2, "overflow overwrites one slot, no orphan");
        let loaded = AgentMailbox::load(&binding, 2).await.expect("load mailbox");
        assert_eq!(loaded.snapshot().unread, vec![second.clone(), third.clone()]);

        let ack = mailbox
            .acknowledge_consumed(&binding, &MessageId::new("m2"))
            .await
            .expect("ack");
        assert!(matches!(ack, rcode_protocol::DataMutationOutcome::Applied(_)));
        assert_eq!(mailbox.snapshot().unread, vec![third.clone()]);
        let keys = capability
            .data_keys(&SessionDataOwner::Agent(root_agent.clone()), &namespace)
            .await
            .expect("keys after ack");
        let slot_count = keys.iter().filter(|key| key.starts_with("slot-")).count();
        assert_eq!(slot_count, 1, "ack removes only the consumed slot");
        let loaded = AgentMailbox::load(&binding, 2).await.expect("load after ack");
        assert_eq!(loaded.snapshot().unread, vec![third.clone()]);

        revoker.revoke();
        let revoked = mailbox
            .push(&binding, message(&meta.session_id, &root_agent, "m4", "four"))
            .await
            .expect_err("revoked capability must fail closed");
        assert!(matches!(revoked, CoreError::Cancelled));
        assert_eq!(mailbox.snapshot().unread, vec![third]);

        lease.release().await.expect("release");
        harness.stop().await;
    })
    .await;
}

/// Wraps a real lease-backed binding and yields before storage calls so concurrent mailbox
/// operations exercise interleaved executor scheduling against real CAS semantics.
struct YieldMutation {
    inner: Arc<SessionDataBinding>,
}

#[async_trait::async_trait]
impl SessionDataMutation for YieldMutation {
    fn session_id(&self) -> &SessionId {
        self.inner.session_id()
    }

    async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>> {
        tokio::task::yield_now().await;
        self.inner.get(key).await
    }

    async fn contains(&self, key: &str) -> CoreResult<bool> {
        tokio::task::yield_now().await;
        self.inner.contains(key).await
    }

    async fn keys(&self) -> CoreResult<Vec<String>> {
        self.inner.keys().await
    }

    async fn set(
        &self,
        key: &str,
        expectation: DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<DataMutationOutcome> {
        tokio::task::yield_now().await;
        self.inner.set(key, expectation, value).await
    }

    async fn remove(
        &self,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        tokio::task::yield_now().await;
        self.inner.remove(key, expectation).await
    }

    async fn clear(&self) -> CoreResult<DataMutationOutcome> {
        self.inner.clear().await
    }
}

fn applied(outcome: DataMutationOutcome) {
    assert!(
        matches!(outcome, DataMutationOutcome::Applied(_)),
        "expected Applied, got {outcome:?}"
    );
}

#[tokio::test]
async fn concurrent_distinct_pushes_obey_capacity_unique_ids_and_order() {
    within(async {
        let store = MemoryStore::new();
        let harness = Harness::start(&config(), |_, _, _| {}).await;
        harness.register_store(store.clone());
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        let (capability, revoker) = SessionDataGrant::new(lease.clone());
        let binding = Arc::new(SessionDataBinding::new(
            capability,
            SessionDataOwner::Agent(root_agent.clone()),
            DataNamespace::parse("agent_runtime.mailbox").unwrap(),
        ));
        let mutation = Arc::new(YieldMutation {
            inner: Arc::clone(&binding),
        });
        let mailbox = Arc::new(AgentMailbox::new(4));

        let mut tasks = Vec::new();
        for index in 0..24 {
            let mailbox = Arc::clone(&mailbox);
            let mutation = Arc::clone(&mutation);
            let msg = message(&meta.session_id, &root_agent, &format!("m{index}"), &format!("body-{index}"));
            tasks.push(tokio::spawn(async move {
                mailbox.push(mutation.as_ref(), msg).await.expect("push")
            }));
        }
        let mut applied_count = 0;
        let mut overflow_count = 0;
        let mut evicted_ids = HashSet::new();
        for task in tasks {
            let outcome = task.await.expect("join push");
            applied(outcome.mutation);
            applied_count += 1;
            if outcome.overflowed {
                overflow_count += 1;
                assert!(evicted_ids.insert(outcome.evicted.expect("evicted id")), "unique evicted id");
            } else {
                assert!(outcome.evicted.is_none());
            }
        }
        assert_eq!(applied_count, 24);
        assert_eq!(overflow_count, 20, "exactly 20 of 24 pushes overflow capacity 4");
        assert_eq!(evicted_ids.len(), 20);

        let unread = mailbox.unread();
        assert_eq!(mailbox.len(), 4);
        assert_eq!(unread.len(), 4);
        let mut all_ids = evicted_ids;
        for entry in &unread {
            assert!(all_ids.insert(entry.message_id.clone()), "evicted and unread IDs are disjoint");
        }
        assert_eq!(all_ids.len(), 24, "every pushed ID is either evicted once or still unread");
        let keys = mutation.keys().await.unwrap();
        let slot_count = keys.iter().filter(|key| key.starts_with("slot-")).count();
        assert_eq!(slot_count, 4, "durable slot keys never exceed capacity");
        let loaded = AgentMailbox::load(binding.as_ref(), 4).await.expect("load");
        assert_eq!(loaded.unread(), unread, "durable sequence order matches live FIFO order");

        // Concurrent acknowledgements on the same handle serialize with each other and durable CAS.
        let mut ack_tasks = Vec::new();
        for entry in &unread {
            let mailbox = Arc::clone(&mailbox);
            let mutation = Arc::clone(&mutation);
            let id = entry.message_id.clone();
            ack_tasks.push(tokio::spawn(async move {
                mailbox.acknowledge_consumed(mutation.as_ref(), &id).await
            }));
        }
        for task in ack_tasks {
            applied(task.await.expect("join ack").expect("ack"));
        }
        assert!(mailbox.is_empty());
        let keys = mutation.keys().await.unwrap();
        assert!(!keys.iter().any(|key| key.starts_with("slot-")));

        revoker.revoke();
        lease.release().await.expect("release");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn concurrent_duplicate_pushes_conflict_without_corrupting_sequence_or_slots() {
    within(async {
        let store = MemoryStore::new();
        let harness = Harness::start(&config(), |_, _, _| {}).await;
        harness.register_store(store.clone());
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        let (capability, revoker) = SessionDataGrant::new(lease.clone());
        let binding = Arc::new(SessionDataBinding::new(
            capability,
            SessionDataOwner::Agent(root_agent.clone()),
            DataNamespace::parse("agent_runtime.mailbox").unwrap(),
        ));
        let mutation = Arc::new(YieldMutation {
            inner: Arc::clone(&binding),
        });
        let mailbox = Arc::new(AgentMailbox::new(2));
        let duplicate = message(&meta.session_id, &root_agent, "dup", "duplicate");

        let mut tasks = Vec::new();
        for _ in 0..16 {
            let mailbox = Arc::clone(&mailbox);
            let mutation = Arc::clone(&mutation);
            let msg = duplicate.clone();
            tasks.push(tokio::spawn(async move {
                mailbox.push(mutation.as_ref(), msg).await.expect("push")
            }));
        }
        let mut applied_count = 0;
        let mut conflict_count = 0;
        for task in tasks {
            let outcome = task.await.expect("join push");
            match outcome.mutation {
                DataMutationOutcome::Applied(_) => applied_count += 1,
                DataMutationOutcome::Conflict { .. } => conflict_count += 1,
                other => panic!("unexpected duplicate push outcome: {other:?}"),
            }
        }
        assert_eq!(applied_count, 1, "only one concurrent duplicate commits");
        assert_eq!(conflict_count, 15);
        assert_eq!(mailbox.unread(), vec![duplicate.clone()]);
        let keys = mutation.keys().await.unwrap();
        assert_eq!(keys.iter().filter(|key| key.starts_with("slot-")).count(), 1);

        // Follow-up pushes must not collide with stale sequence allocations after conflicts.
        for id in ["second", "third", "fourth"] {
            let outcome = mailbox
                .push(mutation.as_ref(), message(&meta.session_id, &root_agent, id, id))
                .await
                .expect("follow-up push");
            applied(outcome.mutation);
        }
        assert_eq!(mailbox.len(), 2);
        let keys = mutation.keys().await.unwrap();
        assert_eq!(keys.iter().filter(|key| key.starts_with("slot-")).count(), 2);
        let loaded = AgentMailbox::load(binding.as_ref(), 2).await.expect("load");
        assert_eq!(loaded.unread(), mailbox.unread());

        revoker.revoke();
        lease.release().await.expect("release");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn overflowed_mailbox_load_preserves_permuted_slots_for_push_and_ack() {
    within(async {
        let store = MemoryStore::new();
        let harness = Harness::start(&config(), |_, _, _| {}).await;
        harness.register_store(store.clone());
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        let (capability, revoker) = SessionDataGrant::new(lease.clone());
        let binding = SessionDataBinding::new(
            capability,
            SessionDataOwner::Agent(root_agent.clone()),
            DataNamespace::parse("agent_runtime.mailbox").unwrap(),
        );
        let original = AgentMailbox::new(2);
        let m1 = message(&meta.session_id, &root_agent, "m1", "one");
        let m2 = message(&meta.session_id, &root_agent, "m2", "two");
        let m3 = message(&meta.session_id, &root_agent, "m3", "three");
        applied(original.push(&binding, m1).await.unwrap().mutation);
        applied(original.push(&binding, m2.clone()).await.unwrap().mutation);
        let third = original.push(&binding, m3.clone()).await.unwrap();
        applied(third.mutation);
        assert_eq!(original.unread(), vec![m2.clone(), m3.clone()]);

        // Durable layout after overflow: m2 in slot-1 (sequence 1), m3 in slot-0 (sequence 2).
        let loaded = AgentMailbox::load(&binding, 2).await.expect("load after overflow");
        assert_eq!(loaded.unread(), vec![m2.clone(), m3.clone()]);

        // Oldest FIFO entry (m2) lives at slot-1, not slot-0: overflow must overwrite slot-1.
        let m4 = message(&meta.session_id, &root_agent, "m4", "four");
        let fourth = loaded.push(&binding, m4.clone()).await.expect("overflow push");
        applied(fourth.mutation);
        assert!(fourth.overflowed);
        assert_eq!(fourth.evicted, Some(MessageId::new("m2")));
        assert_eq!(loaded.unread(), vec![m3.clone(), m4.clone()]);
        let keys = binding.keys().await.unwrap();
        assert_eq!(keys.iter().filter(|key| key.starts_with("slot-")).count(), 2);

        // Acknowledge m3 (stored in slot-0) and then reload: no perpetual Conflict, keys cleaned.
        applied(loaded.acknowledge_consumed(&binding, &m3.message_id).await.unwrap());
        assert_eq!(loaded.unread(), vec![m4.clone()]);
        let reloaded = AgentMailbox::load(&binding, 2).await.expect("reload");
        assert_eq!(reloaded.unread(), vec![m4.clone()]);
        applied(reloaded.acknowledge_consumed(&binding, &m4.message_id).await.unwrap());
        assert!(reloaded.is_empty());
        let keys = binding.keys().await.unwrap();
        assert!(!keys.iter().any(|key| key.starts_with("slot-")));

        revoker.revoke();
        lease.release().await.expect("release");
        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn root_mailbox_after_overflow_recovers_slots_and_ack_on_session_reattach() {
    within(async {
        // No external SessionStore service: the runtime uses its persistent in-memory store,
        // which supports nonblocking try_lease_session and survives close/attach.
        struct MailboxProbe {
            mailbox: Arc<AgentMailbox>,
            unread_before_ack: Vec<AgentMailboxMessage>,
            keys_after_ack: Vec<String>,
        }
        let captured = Arc::new(Mutex::new(None::<MailboxProbe>));
        let provider_capture = Arc::clone(&captured);
        let responder: Respond = Arc::new(move |scope, _request, _index| {
            let provider_capture = Arc::clone(&provider_capture);
            Box::pin(async move {
                let mailbox = scope
                    .get_inherited(&keys::AGENT_MAILBOX)
                    .expect("mailbox lookup")
                    .expect("mailbox in scope");
                let agent_context = scope
                    .get_inherited(&keys::AGENT_CONTEXT)
                    .expect("agent context lookup")
                    .expect("agent context in scope");
                let capability = scope
                    .get_inherited(&keys::SESSION_DATA)
                    .expect("session data lookup")
                    .expect("session data in scope");
                let binding = SessionDataBinding::new(
                    capability,
                    SessionDataOwner::Agent(agent_context.agent_id),
                    DataNamespace::parse("agent_runtime.mailbox").unwrap(),
                );
                let unread_before_ack = mailbox.unread();
                let keys_after_ack = binding.keys().await.expect("keys after ack");
                *provider_capture.lock().unwrap() = Some(MailboxProbe {
                    mailbox,
                    unread_before_ack,
                    keys_after_ack,
                });
                Ok(text_response("ok"))
            })
        });
        let provider = FakeProvider::new("fake", responder);
        let config = AgentRuntimeConfig {
            default_provider: "fake".to_string(),
            default_model: "m".to_string(),
            mailbox_capacity: 2,
            ..AgentRuntimeConfig::default()
        };
        let harness = Harness::start(&config, move |_root, providers, _tools| {
            providers.declare_provider(as_provider(provider));
        })
        .await;

        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let m1 = message(&meta.session_id, &root_agent, "m1", "one");
        let m2 = message(&meta.session_id, &root_agent, "m2", "two");
        let m3 = message(&meta.session_id, &root_agent, "m3", "three");
        for (msg, expected_overflow, expected_evicted) in [
            (m1, false, None),
            (m2.clone(), false, None),
            (m3.clone(), true, Some(MessageId::new("m1"))),
        ] {
            let outcome = harness
                .controller
                .send_agent_mailbox_message(msg)
                .await
                .expect("send mailbox message");
            applied(outcome.mutation);
            assert_eq!(outcome.overflowed, expected_overflow);
            assert_eq!(outcome.evicted, expected_evicted);
        }

        harness
            .controller
            .close_session(operation_context(), &meta.session_id, "test reattach".to_string())
            .await
            .expect("close session");
        harness
            .controller
            .attach_session(operation_context(), &meta.session_id)
            .await
            .expect("attach session");

        // Overflow push on the restored root handle must evict m2 (durable slot-1), never Conflict.
        let m4 = message(&meta.session_id, &root_agent, "m4", "four");
        let fourth = harness
            .controller
            .send_agent_mailbox_message(m4.clone())
            .await
            .expect("send after attach");
        applied(fourth.mutation);
        assert!(fourth.overflowed);
        assert_eq!(fourth.evicted, Some(MessageId::new("m2")));

        // Capture the live restored root mailbox from a turn scope and acknowledge remaining IDs.
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&meta.session_id, "mailbox-ack-turn", "check").await;
        Harness::next_completion(&mut completed, &TurnId::new("mailbox-ack-turn")).await;
        let probe = captured
            .lock()
            .unwrap()
            .take()
            .expect("provider captured root mailbox");
        assert!(probe.unread_before_ack.is_empty(), "turn consumes restored notices before model dispatch");
        assert!(probe.mailbox.is_empty());
        assert!(!probe.keys_after_ack.iter().any(|key| key.starts_with("slot-")));

        harness.stop().await;
    })
    .await;
}

#[tokio::test]
async fn artifact_append_and_load_are_durable_and_revocable() {
    within(async {
        let store = MemoryStore::new();
        let harness = Harness::start(&config(), |_, _, _| {}).await;
        harness.register_store(store.clone());
        let meta = harness.create_session().await;
        let root_agent = AgentId::new(format!("{}.agent-0", meta.session_id.0));
        let lease = store.lease_session(&meta.session_id).await.expect("lease");
        let (capability, revoker) = SessionDataGrant::new(lease.clone());
        let namespace = DataNamespace::parse("agent_runtime.artifacts").unwrap();
        let binding = SessionDataBinding::new(
            capability.clone(),
            SessionDataOwner::Session,
            namespace,
        );
        let artifacts = ArtifactStore::new();
        let first = ArtifactEntry {
            key: "notes".to_string(),
            author: root_agent.clone(),
            content: "v1".to_string(),
            created_at_ms: 1,
        };
        let second = ArtifactEntry {
            key: "notes".to_string(),
            author: root_agent.clone(),
            content: "v2".to_string(),
            created_at_ms: 2,
        };
        let applied = artifacts.append(&binding, first.clone()).await.expect("append 1");
        assert!(matches!(applied, rcode_protocol::DataMutationOutcome::Applied(_)));
        artifacts.append(&binding, second.clone()).await.expect("append 2");
        assert_eq!(
            artifacts.latest("notes"),
            Some(second.clone())
        );
        let loaded = ArtifactStore::load(&binding).await.expect("load");
        assert_eq!(loaded.snapshot(), vec![first, second]);

        revoker.revoke();
        let denied = artifacts
            .append(
                &binding,
                ArtifactEntry {
                    key: "notes".to_string(),
                    author: root_agent,
                    content: "v3".to_string(),
                    created_at_ms: 3,
                },
            )
            .await
            .expect_err("revoked artifact mutation must fail closed");
        assert!(matches!(denied, CoreError::Cancelled));

        lease.release().await.expect("release");
        harness.stop().await;
    })
    .await;
}
