//! `PROTO-ACC-04`: `ArtifactStore` versioning and durable `AgentMailbox` behavior
//! (`PROTO-API-02`, `PROTO-INV-06`).
//!
//! CTR-INV-07: stores, mailboxes, and worker threads are created per test; no global state is used.

use rcode_protocol::{
    AgentId, AgentMailbox, AgentMailboxMessage, ArtifactEntry, ArtifactStore, DataApplied,
    DataCommit, DataEntry, DataExpectation, DataMutationOutcome, MessageId, SessionDataMutation,
    SessionId,
};
use rcode_core::{CoreError, CoreResult};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("protocol mock mutation must complete on the first poll"),
    }
}

fn entry(key: &str, content: &str, created_at_ms: u64) -> ArtifactEntry {
    ArtifactEntry {
        key: key.to_string(),
        author: AgentId::new(format!("agent-{created_at_ms}")),
        content: content.to_string(),
        created_at_ms,
    }
}

fn message(from: &str, body: &str) -> AgentMailboxMessage {
    AgentMailboxMessage {
        message_id: MessageId::new(format!("message-{body}")),
        session_id: SessionId::new("session-1"),
        from: AgentId::new(from),
        to: AgentId::new("agent-child"),
        kind: "note".to_string(),
        body: body.to_string(),
    }
}

fn applied(outcome: DataMutationOutcome) -> DataCommit {
    match outcome {
        DataMutationOutcome::Applied(commit) => commit,
        other => panic!("expected Applied, got {other:?}"),
    }
}

struct MockMutation {
    session_id: SessionId,
    entries: Mutex<BTreeMap<String, DataEntry>>,
}

impl MockMutation {
    fn new() -> Self {
        Self {
            session_id: SessionId::new("session-1"),
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    fn get_sync(&self, key: &str) -> CoreResult<Option<DataEntry>> {
        Ok(self.entries.lock().unwrap().get(key).cloned())
    }

    fn contains_sync(&self, key: &str) -> CoreResult<bool> {
        Ok(self.entries.lock().unwrap().contains_key(key))
    }

    fn keys_sync(&self) -> CoreResult<Vec<String>> {
        Ok(self.entries.lock().unwrap().keys().cloned().collect())
    }

    fn set_sync(
        &self,
        key: &str,
        expectation: DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<DataMutationOutcome> {
        let mut entries = self.entries.lock().unwrap();
        let current = entries.get(key).cloned();
        let allowed = match expectation {
            DataExpectation::Any => true,
            DataExpectation::Absent => current.is_none(),
            DataExpectation::Revision(revision) => {
                current.as_ref().map(|entry| entry.revision) == Some(revision)
            }
        };
        if !allowed {
            return Ok(DataMutationOutcome::Conflict { current });
        }
        let revision = match current {
            Some(entry) => entry.revision.checked_add(1).ok_or_else(|| {
                CoreError::LimitExceeded {
                    resource: "data revision".to_string(),
                    limit: usize::MAX,
                }
            })?,
            None => 1,
        };
        let entry = DataEntry { value, revision };
        entries.insert(key.to_string(), entry.clone());
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Set(entry),
        }))
    }

    fn remove_sync(
        &self,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        let mut entries = self.entries.lock().unwrap();
        let current = entries.get(key).cloned();
        let allowed = match expectation {
            DataExpectation::Any => current.is_some(),
            DataExpectation::Absent => current.is_none(),
            DataExpectation::Revision(revision) => {
                current.as_ref().map(|entry| entry.revision) == Some(revision)
            }
        };
        if !allowed {
            return Ok(if expectation == DataExpectation::Any && current.is_none() {
                DataMutationOutcome::Unchanged
            } else {
                DataMutationOutcome::Conflict { current }
            });
        }
        if current.is_none() {
            return Ok(DataMutationOutcome::Unchanged);
        }
        entries.remove(key);
        Ok(DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Removed,
        }))
    }

    fn clear_sync(&self) -> CoreResult<DataMutationOutcome> {
        let mut entries = self.entries.lock().unwrap();
        let removed = entries.len();
        entries.clear();
        if removed == 0 {
            Ok(DataMutationOutcome::Unchanged)
        } else {
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Cleared { removed },
            }))
        }
    }
}

#[async_trait::async_trait]
impl SessionDataMutation for MockMutation {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>> {
        self.get_sync(key)
    }

    async fn contains(&self, key: &str) -> CoreResult<bool> {
        self.contains_sync(key)
    }

    async fn keys(&self) -> CoreResult<Vec<String>> {
        self.keys_sync()
    }

    async fn set(
        &self,
        key: &str,
        expectation: DataExpectation,
        value: serde_json::Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.set_sync(key, expectation, value)
    }

    async fn remove(
        &self,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.remove_sync(key, expectation)
    }

    async fn clear(&self) -> CoreResult<DataMutationOutcome> {
        self.clear_sync()
    }
}

#[test]
fn artifact_versions_append_and_report_latest() {
    let mutation = MockMutation::new();
    let store = ArtifactStore::new();
    poll_ready(async {
        assert!(store.latest("plan").is_none());
        assert!(store.history("plan").is_empty());
        assert!(store.keys().is_empty());

        applied(store.append(&mutation, entry("plan", "v1", 10)).await.unwrap());
        applied(store.append(&mutation, entry("notes", "n1", 11)).await.unwrap());
        applied(store.append(&mutation, entry("plan", "v2", 12)).await.unwrap());
    });

    let latest = store.latest("plan").expect("latest version");
    assert_eq!(latest.content, "v2");
    assert_eq!(latest.created_at_ms, 12);

    let history = store.history("plan");
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].content, "v1");
    assert_eq!(history[1].content, "v2");
    assert_eq!(store.keys(), vec!["notes".to_string(), "plan".to_string()]);

    let loaded = poll_ready(ArtifactStore::load(&mutation)).expect("durable store loads");
    assert_eq!(loaded.snapshot(), store.snapshot());
}

#[test]
fn artifact_store_commits_many_appends_and_reloads() {
    let mutation = MockMutation::new();
    let store = Arc::new(ArtifactStore::new());
    poll_ready(async {
        for step in 0..25u64 {
            applied(
                store
                    .append(&mutation, entry("shared", &format!("{step}"), step))
                    .await
                    .unwrap(),
            );
        }
    });
    assert_eq!(store.history("shared").len(), 25);
    let loaded = poll_ready(ArtifactStore::load(&mutation)).expect("durable store loads");
    assert_eq!(loaded.snapshot(), store.snapshot());
}

#[test]
fn mailbox_preserves_fifo_order_and_acknowledges_consumption() {
    let mutation = MockMutation::new();
    let mailbox = AgentMailbox::new(8);
    assert!(mailbox.is_empty());
    assert_eq!(mailbox.len(), 0);

    let first = message("agent-root", "first");
    let first_id = first.message_id.clone();
    let second = message("agent-root", "second");
    let second_id = second.message_id.clone();
    poll_ready(async {
        let first_outcome = mailbox.push(&mutation, first.clone()).await.unwrap();
        assert!(!first_outcome.overflowed);
        assert!(first_outcome.evicted.is_none());
        applied(first_outcome.mutation);
        let second_outcome = mailbox.push(&mutation, second.clone()).await.unwrap();
        assert!(!second_outcome.overflowed);
        applied(second_outcome.mutation);
    });
    assert_eq!(mailbox.len(), 2);
    assert!(!mailbox.is_empty());

    let unread = mailbox.unread();
    let bodies: Vec<&str> = unread.iter().map(|msg| msg.body.as_str()).collect();
    assert_eq!(bodies, vec!["first", "second"]);
    assert_eq!(mailbox.unread().len(), 2, "unread must be read-only");

    poll_ready(async {
        applied(mailbox.acknowledge_consumed(&mutation, &first_id).await.unwrap());
        assert!(matches!(
            mailbox.acknowledge_consumed(&mutation, &first_id).await.unwrap(),
            DataMutationOutcome::Unchanged
        ));
    });
    assert_eq!(mailbox.unread().len(), 1);
    assert_eq!(mailbox.unread()[0].message_id, second_id);
    let slot_keys: Vec<String> = poll_ready(mutation.keys())
        .unwrap()
        .into_iter()
        .filter(|key| key.starts_with("slot-"))
        .collect();
    assert_eq!(slot_keys, vec!["slot-1".to_string()]);

    let loaded = poll_ready(AgentMailbox::load(&mutation, 8)).expect("mailbox loads");
    assert_eq!(loaded.unread(), mailbox.unread());
}

#[test]
fn mailbox_overflow_durably_removes_oldest_message() {
    let mutation = MockMutation::new();
    let mailbox = AgentMailbox::new(2);
    poll_ready(async {
        let first = mailbox.push(&mutation, message("agent-root", "first")).await.unwrap();
        assert!(!first.overflowed);
        applied(first.mutation);
        let second = mailbox.push(&mutation, message("agent-root", "second")).await.unwrap();
        assert!(!second.overflowed);
        applied(second.mutation);
        let third = mailbox.push(&mutation, message("agent-root", "third")).await.unwrap();
        assert!(third.overflowed);
        assert_eq!(third.evicted, Some(MessageId::new("message-first")));
        applied(third.mutation);
    });

    let bodies: Vec<String> = mailbox.unread().into_iter().map(|msg| msg.body).collect();
    assert_eq!(bodies, vec!["second".to_string(), "third".to_string()]);
    let slot_keys: Vec<String> = poll_ready(mutation.keys())
        .unwrap()
        .into_iter()
        .filter(|key| key.starts_with("slot-"))
        .collect();
    assert_eq!(
        slot_keys,
        vec!["slot-0".to_string(), "slot-1".to_string()],
        "overflow atomically replaces the oldest slot without adding a third key"
    );
    let loaded = poll_ready(AgentMailbox::load(&mutation, 2)).expect("mailbox loads");
    assert_eq!(loaded.unread(), mailbox.unread());
    assert_eq!(
        loaded
            .unread()
            .iter()
            .map(|message| message.message_id.clone())
            .collect::<Vec<_>>(),
        vec![
            MessageId::new("message-second"),
            MessageId::new("message-third")
        ]
    );
}

#[test]
fn mailbox_duplicate_identity_conflicts_without_live_change() {
    let mutation = MockMutation::new();
    let mailbox = AgentMailbox::new(2);
    poll_ready(async {
        applied(
            mailbox
                .push(&mutation, message("agent-root", "same"))
                .await
                .unwrap()
                .mutation,
        );
        let duplicate = mailbox
            .push(&mutation, message("agent-root", "same"))
            .await
            .unwrap();
        assert!(matches!(duplicate.mutation, DataMutationOutcome::Conflict { .. }));
    });
    assert_eq!(mailbox.unread().len(), 1);
}

#[test]
fn mailbox_with_zero_capacity_stores_nothing() {
    let mutation = MockMutation::new();
    let mailbox = AgentMailbox::new(0);
    let outcome = poll_ready(mailbox.push(&mutation, message("agent-root", "dropped"))).unwrap();
    assert!(outcome.overflowed);
    assert!(outcome.evicted.is_none());
    assert!(matches!(outcome.mutation, DataMutationOutcome::Unchanged));
    assert_eq!(mailbox.len(), 0);
    assert!(mailbox.is_empty());
    assert!(poll_ready(mutation.keys()).unwrap().is_empty());
    assert!(poll_ready(AgentMailbox::load(&mutation, 0)).unwrap().is_empty());
}
