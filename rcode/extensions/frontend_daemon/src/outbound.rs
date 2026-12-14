//! Independent bounded reply and notification queues for one daemon connection.

use crate::lock_or_recover;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Notify;
use tokio::time::timeout;

const MAX_FRAME_BYTES: usize = 1_048_576;
const REPLY_CAPACITY: usize = 64;
const REPLY_BYTES: usize = 8_388_608;
const NOTIFICATION_CAPACITY: usize = 128;
const NOTIFICATION_BYTES: usize = 1_048_576;
const WRITE_DEADLINE: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub(crate) struct OutboundQueue {
    inner: Arc<OutboundInner>,
}
pub(crate) struct NotificationBarrier {
    queue: OutboundQueue,
}

impl Drop for NotificationBarrier {
    fn drop(&mut self) {
        let mut state = lock_or_recover(&self.queue.inner.state);
        state.notification_barriers = state.notification_barriers.saturating_sub(1);
        drop(state);
        self.queue.inner.ready.notify_one();
    }
}

struct OutboundInner {
    state: Mutex<OutboundState>,
    ready: Notify,
}

struct OutboundState {
    replies: VecDeque<Vec<u8>>,
    reply_bytes: usize,
    notifications: VecDeque<QueuedNotification>,
    notification_bytes: usize,
    notification_barriers: usize,
    closed: bool,
}

struct QueuedNotification {
    frame: Vec<u8>,
    routes: HashSet<u64>,
}

impl OutboundQueue {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(OutboundInner {
                state: Mutex::new(OutboundState {
                    replies: VecDeque::new(),
                    reply_bytes: 0,
                    notifications: VecDeque::new(),
                    notification_bytes: 0,
                    notification_barriers: 0,
                    closed: false,
                }),
                ready: Notify::new(),
            }),
        }
    }
    pub(crate) fn pause_notifications(&self) -> NotificationBarrier {
        lock_or_recover(&self.inner.state).notification_barriers += 1;
        NotificationBarrier { queue: self.clone() }
    }


    /// Queues a reliable response without waiting for a socket write.
    /// A limit failure seals the connection rather than dropping a response.
    pub(crate) fn enqueue_reply(&self, frame: Vec<u8>) -> bool {
        let Some(size) = frame.len().checked_add(1).filter(|size| *size <= MAX_FRAME_BYTES) else {
            self.close();
            return false;
        };
        let queued = {
            let mut state = lock_or_recover(&self.inner.state);
            if state.closed
                || state.replies.len() >= REPLY_CAPACITY
                || state.reply_bytes.saturating_add(size) > REPLY_BYTES
            {
                state.closed = true;
                state.replies.clear();
                state.reply_bytes = 0;
                state.notifications.clear();
                state.notification_bytes = 0;
                false
            } else {
                state.reply_bytes += size;
                state.replies.push_back(frame);
                true
            }
        };
        self.inner.ready.notify_one();
        queued
    }

    /// Queues a lossy notification authorized by at least one live route.
    /// The newest notification is dropped when its independent queue is full.
    pub(crate) fn try_enqueue_notification(
        &self,
        frame: Vec<u8>,
        routes: HashSet<u64>,
    ) -> bool {
        if routes.is_empty() {
            return true;
        }
        let Some(size) = frame.len().checked_add(1).filter(|size| *size <= MAX_FRAME_BYTES) else {
            return true;
        };
        let queued = {
            let mut state = lock_or_recover(&self.inner.state);
            if state.closed {
                return false;
            }
            if state.notifications.len() >= NOTIFICATION_CAPACITY
                || state.notification_bytes.saturating_add(size) > NOTIFICATION_BYTES
            {
                return true;
            }
            state.notification_bytes += size;
            state.notifications.push_back(QueuedNotification { frame, routes });
            true
        };
        self.inner.ready.notify_one();
        queued
    }

    /// Removes queued notifications whose only remaining authorization was removed.
    pub(crate) fn remove_routes(&self, removed: &HashSet<u64>) {
        if removed.is_empty() {
            return;
        }
        let mut state = lock_or_recover(&self.inner.state);
        let mut kept_bytes = 0usize;
        state.notifications.retain_mut(|queued| {
            queued.routes.retain(|route| !removed.contains(route));
            if queued.routes.is_empty() {
                false
            } else {
                kept_bytes = kept_bytes.saturating_add(queued.frame.len() + 1);
                true
            }
        });
        state.notification_bytes = kept_bytes;
    }

    pub(crate) fn pending_notification_routes(&self) -> HashSet<u64> {
        lock_or_recover(&self.inner.state)
            .notifications
            .iter()
            .flat_map(|queued| queued.routes.iter().copied())
            .collect()
    }

    pub(crate) fn close(&self) {
        let mut state = lock_or_recover(&self.inner.state);
        state.closed = true;
        state.replies.clear();
        state.reply_bytes = 0;
        state.notifications.clear();
        state.notification_bytes = 0;
        drop(state);
        self.inner.ready.notify_waiters();
    }

    pub(crate) async fn run<W>(&self, mut writer: W)
    where
        W: AsyncWrite + Unpin,
    {
        while let Some(mut frame) = self.next_frame().await {
            frame.push(b'\n');
            let written = timeout(WRITE_DEADLINE, async {
                writer.write_all(&frame).await?;
                writer.flush().await
            })
            .await;
            if !matches!(written, Ok(Ok(()))) {
                self.close();
                break;
            }
        }
        let _ = writer.shutdown().await;
    }

    async fn next_frame(&self) -> Option<Vec<u8>> {
        loop {
            let notified = self.inner.ready.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            let next = {
                let mut state = lock_or_recover(&self.inner.state);
                if let Some(frame) = state.replies.pop_front() {
                    state.reply_bytes = state.reply_bytes.saturating_sub(frame.len() + 1);
                    Some(Some(frame))
                } else if state.closed {
                    Some(None)
                } else if state.notification_barriers == 0 {
                    if let Some(queued) = state.notifications.pop_front() {
                        state.notification_bytes = state.notification_bytes.saturating_sub(queued.frame.len() + 1);
                        Some(Some(queued.frame))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            match next {
                Some(frame) => return frame,
                None => notified.await,
            }
        }
    }
}
