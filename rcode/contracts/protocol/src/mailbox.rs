//! Bounded per-agent inbox fed by `agent.mailbox.message` events.
//!
//! Spec: PROTO-API-02, CTR-API-03 key `agent.mailbox`

use crate::{AgentMailboxMessage, AgentMailboxSnapshot};
use rcode_core::CoreResult;
use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

/// Thread-safe bounded FIFO inbox stored per `AgentContext Scope`.
///
/// Spec: PROTO-API-02
pub struct AgentMailbox {
    max_capacity: usize,
    queue: Mutex<VecDeque<AgentMailboxMessage>>,
}

impl AgentMailbox {
    /// Creates an inbox holding at most `max_capacity` pending messages.
    pub fn new(max_capacity: usize) -> Self {
        Self {
            max_capacity,
            queue: Mutex::new(VecDeque::new()),
        }
    }

    /// Appends a message; if full, drops the oldest unread message and returns `true` to signal
    /// overflow. A zero-capacity inbox stores nothing and always signals overflow.
    pub fn push(&self, msg: AgentMailboxMessage) -> bool {
        if self.max_capacity == 0 {
            return true;
        }

        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        let overflowed = queue.len() >= self.max_capacity;
        if overflowed {
            queue.pop_front();
        }
        queue.push_back(msg);
        overflowed
    }

    /// Drains all currently queued messages in FIFO order.
    pub fn drain_all(&self) -> Vec<AgentMailboxMessage> {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        queue.drain(..).collect()
    }

    /// Number of currently queued messages.
    pub fn len(&self) -> usize {
        let queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        queue.len()
    }

    /// Whether no messages are currently queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Creation capacity retained for deterministic recovery capture.
    pub fn capacity(&self) -> usize {
        self.max_capacity
    }

    /// Non-destructive snapshot of the unread queue and creation capacity.
    pub fn snapshot(&self) -> AgentMailboxSnapshot {
        let queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        AgentMailboxSnapshot {
            capacity: self.max_capacity,
            unread: queue.iter().cloned().collect(),
        }
    }

    /// Rebuilds an inbox from a validated snapshot, preserving FIFO order and capacity.
    pub fn from_snapshot(snapshot: &AgentMailboxSnapshot) -> CoreResult<Self> {
        snapshot.validate()?;
        let mailbox = Self::new(snapshot.capacity);
        for message in &snapshot.unread {
            mailbox.push(message.clone());
        }
        Ok(mailbox)
    }
}
