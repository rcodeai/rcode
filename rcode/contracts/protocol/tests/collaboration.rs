//! `PROTO-ACC-04`: `ArtifactStore` versioning/thread safety and bounded FIFO `AgentMailbox`
//! overflow/drain (`PROTO-API-02`).
//!
//! CTR-INV-07: stores, mailboxes, and worker threads are created per test; no global state is used.

use rcode_protocol::{
    AgentId, AgentMailbox, AgentMailboxMessage, ArtifactEntry, ArtifactStore, SessionId,
};
use std::collections::BTreeSet;
use std::sync::Arc;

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
        session_id: SessionId::new("session-1"),
        from: AgentId::new(from),
        to: AgentId::new("agent-child"),
        kind: "note".to_string(),
        body: body.to_string(),
    }
}

#[test]
fn artifact_versions_append_and_report_latest() {
    let store = ArtifactStore::new();
    assert!(store.latest("plan").is_none());
    assert!(store.history("plan").is_empty());
    assert!(store.keys().is_empty());

    store.append(entry("plan", "v1", 10));
    store.append(entry("notes", "n1", 11));
    store.append(entry("plan", "v2", 12));

    let latest = store.latest("plan").expect("latest version");
    assert_eq!(latest.content, "v2");
    assert_eq!(latest.created_at_ms, 12);

    let history = store.history("plan");
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].content, "v1");
    assert_eq!(history[1].content, "v2");
    assert_eq!(store.keys(), vec!["notes".to_string(), "plan".to_string()]);
}

#[test]
fn artifact_store_serializes_concurrent_appends() {
    let store = Arc::new(ArtifactStore::new());
    let mut workers = Vec::new();

    for worker in 0..4u64 {
        let store = Arc::clone(&store);
        workers.push(std::thread::spawn(move || {
            for step in 0..25u64 {
                store.append(entry("shared", &format!("{worker}-{step}"), worker * 100 + step));
            }
        }));
    }

    for worker in workers {
        worker.join().expect("append worker must not panic");
    }

    let history = store.history("shared");
    assert_eq!(history.len(), 100, "no concurrent append may be lost");

    let mut timestamps: Vec<u64> = history.iter().map(|version| version.created_at_ms).collect();
    timestamps.sort_unstable();
    let unique: BTreeSet<u64> = timestamps.iter().copied().collect();
    assert_eq!(unique.len(), 100);
}

#[test]
fn mailbox_preserves_fifo_order_and_drains() {
    let mailbox = AgentMailbox::new(8);
    assert!(mailbox.is_empty());
    assert_eq!(mailbox.len(), 0);

    assert!(!mailbox.push(message("agent-root", "first")));
    assert!(!mailbox.push(message("agent-root", "second")));
    assert_eq!(mailbox.len(), 2);
    assert!(!mailbox.is_empty());

    let drained = mailbox.drain_all();
    let bodies: Vec<&str> = drained.iter().map(|msg| msg.body.as_str()).collect();
    assert_eq!(bodies, vec!["first", "second"]);
    assert!(mailbox.is_empty());
    assert!(mailbox.drain_all().is_empty(), "drain clears the queue");
}

#[test]
fn mailbox_drops_oldest_message_on_overflow() {
    let mailbox = AgentMailbox::new(2);
    assert!(!mailbox.push(message("agent-root", "first")));

    assert!(
        !mailbox.push(message("agent-root", "second")),
        "filling the last slot is not an overflow"
    );
    assert!(
        mailbox.push(message("agent-root", "third")),
        "pushing into a full mailbox must signal overflow"
    );

    let bodies: Vec<String> = mailbox
        .drain_all()
        .into_iter()
        .map(|msg| msg.body)
        .collect();
    assert_eq!(bodies, vec!["second".to_string(), "third".to_string()]);
}

#[test]
fn mailbox_with_zero_capacity_stores_nothing() {
    let mailbox = AgentMailbox::new(0);
    assert!(mailbox.push(message("agent-root", "dropped")));
    assert_eq!(mailbox.len(), 0);
    assert!(mailbox.is_empty());
    assert!(mailbox.drain_all().is_empty());
}
