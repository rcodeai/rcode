//! Independent bounded reply and notification queues for one daemon connection.

use crate::lock_or_recover;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use rcode_core::{Scope, ScopeId};
use rcode_protocol::SessionId;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Notify;
use tokio::time::timeout;

pub(crate) const MAX_FRAME_BYTES: usize = 1_048_576;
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
    replies: VecDeque<QueuedReply>,
    reply_bytes: usize,
    notifications: VecDeque<QueuedNotification>,
    notification_bytes: usize,
    notification_barriers: usize,
    presentation_routes: HashMap<u64, PresentationGuard>,
    close_hook: Option<Box<dyn FnOnce() + Send>>,
    closed: bool,
}
struct QueuedReply {
    frame: Vec<u8>,
    write_gate: Option<Box<dyn ReliableNotificationWriteGate>>,
    after_flush: Option<Box<dyn FnOnce() + Send>>,
}

pub(crate) enum ReliableNotificationWritePoll {
    Write(Poll<io::Result<usize>>),
    Skip,
    Abort,
}

pub(crate) trait ReliableNotificationWriteGate: Send {
    fn poll_write(
        &mut self,
        remaining: usize,
        attempt: &mut (dyn FnMut() -> Poll<io::Result<usize>> + '_),
    ) -> ReliableNotificationWritePoll;
}

#[derive(Clone, PartialEq, Eq)]
struct PresentationGuard {
    route_id: u64,
    session_id: SessionId,
    scope_id: ScopeId,
}

struct QueuedNotification {
    frame: Vec<u8>,
    routes: HashSet<u64>,
    presentation: Option<PresentationGuard>,
}

enum QueuedFrame {
    Reply(QueuedReply),
    Notification(QueuedNotification),
}

enum GatedWriteStep {
    Written(io::Result<usize>),
    Skip,
    Abort,
}

async fn write_gated_frame<W>(writer: &mut W, queued: &mut QueuedReply) -> io::Result<bool>
where
    W: AsyncWrite + Unpin,
{
    let QueuedReply { frame, write_gate, .. } = queued;
    let gate = write_gate.as_mut().expect("gated reply requires a write gate");
    let mut offset = 0;
    while offset < frame.len() {
        let remaining = frame.len() - offset;
        let step = poll_fn(|context| {
            let buffer = &frame[offset..];
            let mut attempt = || Pin::new(&mut *writer).poll_write(context, buffer);
            match gate.poll_write(remaining, &mut attempt) {
                ReliableNotificationWritePoll::Write(Poll::Pending) => Poll::Pending,
                ReliableNotificationWritePoll::Write(Poll::Ready(result)) => {
                    Poll::Ready(GatedWriteStep::Written(result))
                }
                ReliableNotificationWritePoll::Skip => Poll::Ready(GatedWriteStep::Skip),
                ReliableNotificationWritePoll::Abort => Poll::Ready(GatedWriteStep::Abort),
            }
        })
        .await;
        match step {
            GatedWriteStep::Written(Ok(0)) => {
                return Err(io::Error::from(io::ErrorKind::WriteZero));
            }
            GatedWriteStep::Written(Ok(written)) => offset += written,
            GatedWriteStep::Written(Err(error)) => return Err(error),
            GatedWriteStep::Skip => return Ok(false),
            GatedWriteStep::Abort => {
                return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
            }
        }
    }
    Ok(true)
}

fn close_outbound_state(state: &mut OutboundState) {
    if state.closed {
        return;
    }
    if let Some(close_hook) = state.close_hook.take() {
        close_hook();
    }
    state.closed = true;
    state.replies.clear();
    state.reply_bytes = 0;
    state.notifications.clear();
    state.notification_bytes = 0;
    state.presentation_routes.clear();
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
                    presentation_routes: HashMap::new(),
                    close_hook: None,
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
    pub(crate) fn set_close_hook(&self, close_hook: Box<dyn FnOnce() + Send>) {
        let mut state = lock_or_recover(&self.inner.state);
        if state.closed {
            close_hook();
        } else {
            state.close_hook = Some(close_hook);
        }
    }


    /// Queues a reliable response without waiting for a socket write.
    /// A limit failure seals the connection rather than dropping a response.
    #[cfg(test)]
    pub(crate) fn enqueue_reply(&self, frame: Vec<u8>) -> bool {
        self.enqueue_reply_after_flush(frame, None)
    }

    /// Queues a reliable response and runs its acknowledgement only after a full flush.
    pub(crate) fn enqueue_reply_after_flush(
        &self,
        frame: Vec<u8>,
        after_flush: Option<Box<dyn FnOnce() + Send>>,
    ) -> bool {
        self.enqueue_reliable_frame(frame, None, after_flush)
    }

    /// Queues a reliable private notification, authorizing each write poll against current state.
    pub(crate) fn enqueue_reliable_notification(
        &self,
        frame: Vec<u8>,
        write_gate: Box<dyn ReliableNotificationWriteGate>,
    ) -> bool {
        self.enqueue_reliable_frame(frame, Some(write_gate), None)
    }

    fn enqueue_reliable_frame(
        &self,
        frame: Vec<u8>,
        write_gate: Option<Box<dyn ReliableNotificationWriteGate>>,
        after_flush: Option<Box<dyn FnOnce() + Send>>,
    ) -> bool {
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
                close_outbound_state(&mut state);
                false
            } else {
                state.reply_bytes += size;
                state.replies.push_back(QueuedReply {
                    frame,
                    write_gate,
                    after_flush,
                });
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
            state.notifications.push_back(QueuedNotification {
                frame,
                routes,
                presentation: None,
            });
            true
        };
        self.inner.ready.notify_one();
        queued
    }
    pub(crate) fn register_presentation_route(
        &self,
        route_id: u64,
        session_id: SessionId,
        scope_id: ScopeId,
    ) {
        let guard = PresentationGuard { route_id, session_id, scope_id };
        let mut state = lock_or_recover(&self.inner.state);
        if !state.closed {
            state.presentation_routes.insert(route_id, guard);
        }
    }

    pub(crate) fn try_enqueue_presentation(
        &self,
        frame: Vec<u8>,
        route_id: u64,
        session_id: SessionId,
        scope_id: ScopeId,
    ) -> bool {
        let Some(size) = frame.len().checked_add(1).filter(|size| *size <= MAX_FRAME_BYTES) else {
            return true;
        };
        let guard = PresentationGuard { route_id, session_id, scope_id };
        let queued = {
            let mut state = lock_or_recover(&self.inner.state);
            if state.closed {
                return false;
            }
            if state.presentation_routes.get(&route_id) != Some(&guard) {
                return true;
            }
            if state.notifications.len() >= NOTIFICATION_CAPACITY
                || state.notification_bytes.saturating_add(size) > NOTIFICATION_BYTES
            {
                return true;
            }
            state.notification_bytes += size;
            state.notifications.push_back(QueuedNotification {
                frame,
                routes: HashSet::from([route_id]),
                presentation: Some(guard),
            });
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
        for route_id in removed {
            state.presentation_routes.remove(route_id);
        }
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
        close_outbound_state(&mut state);
        drop(state);
        self.inner.ready.notify_waiters();
    }

    async fn prepare_presentation_write(
        &self,
        notification: QueuedNotification,
        scope: &Scope,
    ) -> Option<QueuedNotification> {
        let Some(guard) = notification.presentation.as_ref().cloned() else {
            return Some(notification);
        };
        match crate::status_api::live_scope(scope, &guard.session_id).await {
            Ok(Some(scope_id)) if scope_id == guard.scope_id => {}
            Ok(_) => {
                self.remove_routes(&HashSet::from([guard.route_id]));
                return None;
            }
            Err(_) => return None,
        }

        self.begin_presentation_write(notification)
    }

    fn begin_presentation_write(
        &self,
        notification: QueuedNotification,
    ) -> Option<QueuedNotification> {
        let guard = (*notification.presentation.as_ref()?).clone();
        let size = notification.frame.len().checked_add(1)?;
        let mut state = lock_or_recover(&self.inner.state);
        if state.closed || state.presentation_routes.get(&guard.route_id) != Some(&guard) {
            return None;
        }
        if !state.replies.is_empty() || state.notification_barriers != 0 {
            if state.notifications.len() < NOTIFICATION_CAPACITY
                && state.notification_bytes.saturating_add(size) <= NOTIFICATION_BYTES
            {
                state.notification_bytes += size;
                state.notifications.push_front(notification);
            }
            drop(state);
            self.inner.ready.notify_one();
            return None;
        }
        Some(notification)
    }

    pub(crate) async fn run<W>(&self, mut writer: W, scope: Scope)
    where
        W: AsyncWrite + Unpin,
    {
        while let Some(frame) = self.next_frame().await {
            let mut queued = match frame {
                QueuedFrame::Reply(reply) => reply,
                QueuedFrame::Notification(notification) => {
                    let Some(notification) = self.prepare_presentation_write(notification, &scope).await else {
                        continue;
                    };
                    QueuedReply {
                        frame: notification.frame,
                        write_gate: None,
                        after_flush: None,
                    }
                }
            };
            queued.frame.push(b'\n');
            let written = timeout(WRITE_DEADLINE, async {
                if queued.write_gate.is_some() {
                    if !write_gated_frame(&mut writer, &mut queued).await? {
                        return Ok::<bool, io::Error>(false);
                    }
                } else {
                    writer.write_all(&queued.frame).await?;
                }
                writer.flush().await?;
                if let Some(after_flush) = queued.after_flush.take() {
                    after_flush();
                }
                Ok::<bool, io::Error>(true)
            })
            .await;
            match written {
                Ok(Ok(false)) => continue,
                Ok(Ok(true)) => {}
                _ => {
                    self.close();
                    break;
                }
            }
        }
        let _ = writer.shutdown().await;
    }

    async fn next_frame(&self) -> Option<QueuedFrame> {
        loop {
            let notified = self.inner.ready.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            let next = {
                let mut state = lock_or_recover(&self.inner.state);
                if let Some(reply) = state.replies.pop_front() {
                    state.reply_bytes = state.reply_bytes.saturating_sub(reply.frame.len() + 1);
                    Some(Some(QueuedFrame::Reply(reply)))
                } else if state.closed {
                    Some(None)
                } else if state.notification_barriers == 0 {
                    if let Some(queued) = state.notifications.pop_front() {
                        state.notification_bytes = state.notification_bytes.saturating_sub(queued.frame.len() + 1);
                        Some(Some(QueuedFrame::Notification(queued)))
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

#[cfg(test)]
mod tests {
    use super::{OutboundQueue, QueuedFrame};
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::SessionId;
    use std::collections::HashSet;

    #[tokio::test]
    async fn retired_presentation_route_cannot_start_after_dequeue() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = SessionId("session".to_string());
        let route_id = 7;
        let queue = OutboundQueue::new();
        queue.register_presentation_route(route_id, session_id.clone(), scope.id());
        assert!(queue.try_enqueue_presentation(
            b"presentation".to_vec(),
            route_id,
            session_id,
            scope.id(),
        ));

        let Some(QueuedFrame::Notification(notification)) = queue.next_frame().await else {
            panic!("presentation was not dequeued");
        };
        queue.remove_routes(&HashSet::from([route_id]));

        assert!(queue.begin_presentation_write(notification).is_none());
    }

}
