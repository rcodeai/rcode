//! Invocation and batch approval-wait clocks (`PROTO-API-04`).
//!
//! `ApprovalWaitTracker` measures the monotonic union of pending approval intervals for one
//! managed invocation. `ToolApprovalBatchMonitor` aggregates active foreground voters only and
//! measures the intervals during which the active set is nonempty and all voters are pending.
//! Both expose transient pause state and std-only change notification; neither clock pauses
//! cancellation, and clock state is never authorization or model input.
//!
//! Spec: PROTO-API-04, PROTO-ACC-34, CTR-API-02, CTR-API-03

use rcode_core::Scope;
use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Per-invocation clock tracking pending scoped approval intervals.
///
/// Clones share the same underlying state. Bind one instance per invocation on its child
/// `Scope` via `scope.set_local(&crate::keys::TOOL_APPROVAL_WAIT, tracker.clone())` and keep
/// the same instance across background transfer.
///
/// Spec: PROTO-API-04, CTR-API-03
#[derive(Clone, Default)]
pub struct ApprovalWaitTracker {
    inner: Arc<TrackerInner>,
}

impl ApprovalWaitTracker {
    /// Creates an idle tracker with zero paused time and no pending requests.
    pub fn new() -> Self {
        Self::default()
    }

    /// Finds the inherited invocation tracker bound under `keys::TOOL_APPROVAL_WAIT`.
    pub fn from_scope(scope: &Scope) -> Option<Self> {
        scope
            .get_inherited(&crate::keys::TOOL_APPROVAL_WAIT)
            .ok()
            .flatten()
    }

    /// Starts one pending approval interval on this tracker.
    ///
    /// The interval contributes to the union from this call until the returned guard is
    /// dropped or finished. Overlapping guards never double-count paused time.
    pub fn begin_pending(&self) -> ApprovalPendingGuard {
        let (guard, notes) = self.begin_pending_deferred();
        notes.notify();
        guard
    }

    /// Starts one pending interval, committing tracker and batch-monitor clock edges under
    /// their common lock boundary but returning notifications undispatched.
    ///
    /// Callers holding an external lock (such as the approval broker mutex) must release that
    /// lock before calling `ApprovalClockNotifications::notify`.
    pub fn begin_pending_deferred(&self) -> (ApprovalPendingGuard, ApprovalClockNotifications) {
        self.begin_pending_transition(Instant::now())
    }

    fn begin_pending_transition(
        &self,
        now: Instant,
    ) -> (ApprovalPendingGuard, ApprovalClockNotifications) {
        let notes = apply_tracker_transition(&self.inner, true, now);
        (
            ApprovalPendingGuard {
                inner: Some(Arc::clone(&self.inner)),
            },
            notes,
        )
    }

    #[cfg(test)]
    fn begin_pending_at(&self, now: Instant) -> ApprovalPendingGuard {
        self.begin_pending_transition(now).0
    }

    /// Atomically reads whether any approval is pending together with the final-clear counter
    /// under one tracker state lock (no revision side effects).
    pub fn pending_and_clear_snapshot(&self) -> (bool, u64) {
        let state = lock(&self.inner.state);
        (state.pending_count > 0, state.final_clear_count)
    }

    /// Returns whether at least one scoped approval request is currently pending.
    pub fn is_pending(&self) -> bool {
        self.pending_count() > 0
    }

    /// Returns the number of currently outstanding pending approval requests.
    pub fn pending_count(&self) -> usize {
        lock(&self.inner.state).pending_count
    }

    /// Returns the monotonic union of paused intervals, including any currently open interval
    /// measured up to now. Never decreases.
    pub fn paused_duration(&self) -> Duration {
        self.paused_duration_at(Instant::now())
    }

    fn paused_duration_at(&self, now: Instant) -> Duration {
        lock(&self.inner.state).clock.duration(now)
    }

    /// Returns the remaining hard budget given total `budget` and the deadline's original
    /// `started_at` monotonic instant: `budget - ((now - started_at) - paused_duration())`,
    /// saturating at zero. Remaining budget resumes after approvals rather than resetting.
    pub fn remaining_budget(&self, budget: Duration, started_at: Instant) -> Duration {
        let now = Instant::now();
        self.remaining_budget_at(budget, started_at, now)
    }

    fn remaining_budget_at(&self, budget: Duration, started_at: Instant, now: Instant) -> Duration {
        let elapsed = now.saturating_duration_since(started_at);
        let paused = self.paused_duration_at(now);
        budget.saturating_sub(elapsed.saturating_sub(paused))
    }

    /// Returns the monotonic change revision paired with [`ApprovalWaitTracker::poll_change`]
    /// and [`ApprovalWaitTracker::wait_for_change`].
    pub fn revision(&self) -> u64 {
        lock(&self.inner.state).revision
    }

    /// Resolves immediately with a newer revision when `revision() > since_revision`; otherwise
    /// registers the caller waker atomically under the state lock.
    pub fn poll_change(&self, since_revision: u64, cx: &mut Context<'_>) -> Poll<u64> {
        poll_change_lock(&self.inner.state, since_revision, cx)
    }

    /// Waits until the tracker revision exceeds `since_revision`, returning the newer revision.
    /// Safe against missed notifications when `since_revision` was captured before reading state.
    pub async fn wait_for_change(&self, since_revision: u64) -> u64 {
        poll_fn(|cx| self.poll_change(since_revision, cx)).await
    }

    /// Registers and returns a future resolving on the next pending transition after this call.
    ///
    /// Registration happens immediately (not on first poll): create `let changed = t.changed();`
    /// before reading `paused_duration()`/`is_pending()`, then await or select on `changed`.
    pub fn changed(&self) -> ApprovalClockChanged {
        changed_lock(&self.inner.state)
    }

    /// Records the transient transfer cause for this invocation immediately before transfer.
    ///
    /// The slot lives and dies with this invocation's tracker; it is never serialized and never
    /// shared across siblings. The latest set reason wins.
    pub fn set_transfer_reason(&self, reason: crate::BgTaskTransferReason) {
        lock(&self.inner.state).transfer_reason = Some(reason);
    }

    /// Non-consuming read of the recorded transfer cause, readable by the transfer owner and
    /// later (including interrupted) settlement readers.
    pub fn transfer_reason(&self) -> Option<crate::BgTaskTransferReason> {
        lock(&self.inner.state).transfer_reason
    }

    /// Monotonic count of final outstanding approval clears (transitions of `pending_count`
    /// from nonzero to zero), for detecting coalesced clear transitions between timer polls.
    pub fn final_clear_count(&self) -> u64 {
        lock(&self.inner.state).final_clear_count
    }
}

impl std::fmt::Debug for ApprovalWaitTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = lock(&self.inner.state);
        f.debug_struct("ApprovalWaitTracker")
            .field("pending_count", &state.pending_count)
            .field("paused", &state.clock.duration(Instant::now()))
            .finish_non_exhaustive()
    }
}

/// RAII lease for one pending approval interval on an [`ApprovalWaitTracker`].
///
/// Dropping the guard (or calling [`ApprovalPendingGuard::finish`]) ends this pending interval
/// immediately and exactly once. Safe to move into broker pending entries (`Send + 'static`).
pub struct ApprovalPendingGuard {
    inner: Option<Arc<TrackerInner>>,
}

impl ApprovalPendingGuard {
    /// Ends this pending interval early and idempotently.
    pub fn finish(mut self) {
        if let Some(inner) = self.inner.take() {
            end_pending_inner(&inner, Instant::now());
        }
    }

    #[cfg(test)]
    fn end_at(mut self, now: Instant) {
        if let Some(inner) = self.inner.take() {
            end_pending_inner(&inner, now);
        }
    }
}

impl Drop for ApprovalPendingGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            end_pending_inner(&inner, Instant::now());
        }
    }
}

impl std::fmt::Debug for ApprovalPendingGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApprovalPendingGuard")
            .field("active", &self.inner.is_some())
            .finish()
    }
}

fn end_pending_inner(inner: &Arc<TrackerInner>, now: Instant) {
    apply_tracker_transition(inner, false, now).notify();
}

/// Serializes tracker and all linked monitor edge accounting under the common monitor-lock
/// boundary, then releases every lock before the caller dispatches returned notifications.
///
/// Lock hierarchy: monitor state locks (acquired in sorted pointer order) -> tracker state
/// locks. No tracker lock is held while acquiring a monitor lock or waking a waker.
fn apply_tracker_transition(
    inner: &Arc<TrackerInner>,
    begin: bool,
    now: Instant,
) -> ApprovalClockNotifications {
    // Snapshot linked live monitors without holding tracker state.
    let mut monitors: Vec<Arc<MonitorInner>> = {
        let mut links = lock(&inner.monitors);
        links.retain(|m| m.strong_count() > 0);
        links.iter().filter_map(Weak::upgrade).collect()
    };
    monitors.sort_by_key(|m| Arc::as_ptr(m) as usize);
    monitors.dedup_by(|a, b| Arc::ptr_eq(a, b));

    // Hold every linked monitor lock across both the tracker mutation and monitor edge math so
    // no concurrent voter transition can interleave between them (or miss an all-pending span).
    let mut monitor_guards: Vec<MutexGuard<'_, MonitorState>> =
        monitors.iter().map(|m| lock(&m.state)).collect();

    let mut notes = {
        let mut state = lock(&inner.state);
        let changed = if begin {
            state.pending_count += 1;
            state.clock.set_paused(true, now);
            true
        } else if state.pending_count > 0 {
            state.pending_count -= 1;
            if state.pending_count == 0 {
                state.clock.set_paused(false, now);
                state.final_clear_count = state.final_clear_count.saturating_add(1);
            }
            true
        } else {
            false
        };
        if changed {
            state.revision = state.revision.saturating_add(1);
            ApprovalClockNotifications {
                wakers: std::mem::take(&mut state.wakers),
                tokens: take_tokens(&mut state.tokens),
            }
        } else {
            ApprovalClockNotifications::default()
        }
    };

    for (monitor, mstate) in monitors.iter().zip(monitor_guards.iter_mut()) {
        notes.extend(monitor.refresh_locked(mstate, now, false));
    }
    drop(monitor_guards);
    notes
}

/// Per-batch clock aggregating active foreground invocation trackers.
///
/// Only active foreground calls registered via [`ToolApprovalBatchMonitor::register`] vote.
/// Removing a completed or background-transferred call removes its vote. The batch clock
/// pauses only while that active voter set is nonempty and every voter `is_pending()`.
///
/// Spec: PROTO-API-04, CTR-API-03
#[derive(Clone, Default)]
pub struct ToolApprovalBatchMonitor {
    inner: Arc<MonitorInner>,
}

impl ToolApprovalBatchMonitor {
    /// Creates an empty batch monitor (not paused).
    pub fn new() -> Self {
        Self::default()
    }

    /// Finds the inherited batch monitor bound under `keys::TOOL_APPROVAL_MONITOR`.
    pub fn from_scope(scope: &Scope) -> Option<Self> {
        scope
            .get_inherited(&crate::keys::TOOL_APPROVAL_MONITOR)
            .ok()
            .flatten()
    }

    /// Registers (or replaces) an active foreground voter under a caller-unique `key`.
    pub fn register(&self, key: &str, tracker: ApprovalWaitTracker) {
        let now = Instant::now();
        tracker.inner.add_monitor(&self.inner);
        let notes = {
            let mut state = lock(&self.inner.state);
            state.voters.insert(key.to_string(), tracker);
            self.inner.refresh_locked(&mut state, now, true)
        };
        notes.notify();
    }

    /// Removes an active foreground voter on completion or background transfer.
    /// Returns `true` if the voter was present. Removed voters never vote, even if their own
    /// invocation tracker still has pending approvals.
    pub fn remove(&self, key: &str) -> bool {
        let now = Instant::now();
        let (removed, notes) = {
            let mut state = lock(&self.inner.state);
            if !state.voters.contains_key(key) {
                (false, ApprovalClockNotifications::default())
            } else {
                state.voters.remove(key);
                let notes = self.inner.refresh_locked(&mut state, now, true);
                (true, notes)
            }
        };
        notes.notify();
        removed
    }

    /// Returns the number of currently registered active foreground voters.
    pub fn active_count(&self) -> usize {
        lock(&self.inner.state).voters.len()
    }

    /// Returns whether the active foreground voter set is nonempty and every voter is pending.
    pub fn is_paused(&self) -> bool {
        let state = lock(&self.inner.state);
        self.inner.is_paused_locked(&state)
    }

    /// Returns cumulative monotonic paused time (union of batch-paused intervals, including
    /// any currently open batch pause interval up to now).
    pub fn paused_duration(&self) -> Duration {
        self.paused_duration_at(Instant::now())
    }

    fn paused_duration_at(&self, now: Instant) -> Duration {
        lock(&self.inner.state).clock.duration(now)
    }

    /// Returns remaining batch budget after excluding cumulative paused time without resetting.
    pub fn remaining_budget(&self, budget: Duration, started_at: Instant) -> Duration {
        let now = Instant::now();
        self.remaining_budget_at(budget, started_at, now)
    }

    fn remaining_budget_at(&self, budget: Duration, started_at: Instant, now: Instant) -> Duration {
        let elapsed = now.saturating_duration_since(started_at);
        let paused = self.paused_duration_at(now);
        budget.saturating_sub(elapsed.saturating_sub(paused))
    }

    /// Returns the monotonic change revision for pause/resume and voter changes.
    pub fn revision(&self) -> u64 {
        lock(&self.inner.state).revision
    }

    /// Polls change notification relative to `since_revision` (same semantics as
    /// [`ApprovalWaitTracker::poll_change`]).
    pub fn poll_change(&self, since_revision: u64, cx: &mut Context<'_>) -> Poll<u64> {
        poll_change_lock(&self.inner.state, since_revision, cx)
    }

    /// Waits until monitor revision exceeds `since_revision` (wakes on pause/resume and voter
    /// changes).
    pub async fn wait_for_change(&self, since_revision: u64) -> u64 {
        poll_fn(|cx| self.poll_change(since_revision, cx)).await
    }

    /// Registers and returns a future resolving on the next pause/resume or voter change after
    /// this call. Registration happens immediately at call time.
    pub fn changed(&self) -> ApprovalClockChanged {
        changed_lock(&self.inner.state)
    }
}

impl std::fmt::Debug for ToolApprovalBatchMonitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = lock(&self.inner.state);
        f.debug_struct("ToolApprovalBatchMonitor")
            .field("active_count", &state.voters.len())
            .field("paused", &state.clock.duration(Instant::now()))
            .finish_non_exhaustive()
    }
}

struct TrackerInner {
    state: Mutex<TrackerState>,
    monitors: Mutex<Vec<Weak<MonitorInner>>>,
}

impl Default for TrackerInner {
    fn default() -> Self {
        Self {
            state: Mutex::new(TrackerState::default()),
            monitors: Mutex::new(Vec::new()),
        }
    }
}

impl TrackerInner {
    fn add_monitor(&self, monitor: &Arc<MonitorInner>) {
        let mut links = lock(&self.monitors);
        links.retain(|m| m.strong_count() > 0);
        let exists = links
            .iter()
            .filter_map(Weak::upgrade)
            .any(|existing| Arc::ptr_eq(&existing, monitor));
        if !exists {
            links.push(Arc::downgrade(monitor));
        }
    }
}

struct TrackerState {
    pending_count: usize,
    clock: PausedClock,
    revision: u64,
    wakers: Vec<Waker>,
    tokens: Vec<Weak<TokenState>>,
    transfer_reason: Option<crate::BgTaskTransferReason>,
    final_clear_count: u64,
}

impl Default for TrackerState {
    fn default() -> Self {
        Self {
            pending_count: 0,
            clock: PausedClock::default(),
            revision: 0,
            wakers: Vec::new(),
            tokens: Vec::new(),
            transfer_reason: None,
            final_clear_count: 0,
        }
    }
}

struct MonitorInner {
    state: Mutex<MonitorState>,
}

impl Default for MonitorInner {
    fn default() -> Self {
        Self {
            state: Mutex::new(MonitorState::default()),
        }
    }
}

impl MonitorInner {
    /// Lock order invariant: holding monitor lock may briefly acquire a child tracker lock
    /// (tracker transitions acquire monitor locks BEFORE tracker state locks).
    fn is_paused_locked(&self, state: &MonitorState) -> bool {
        !state.voters.is_empty() && state.voters.values().all(|t| t.is_pending())
    }

    fn refresh_locked(
        &self,
        state: &mut MonitorState,
        now: Instant,
        force_revision: bool,
    ) -> ApprovalClockNotifications {
        let paused = self.is_paused_locked(state);
        let changed_pause = state.clock.set_paused(paused, now);
        if changed_pause || force_revision {
            state.revision = state.revision.saturating_add(1);
            ApprovalClockNotifications {
                wakers: std::mem::take(&mut state.wakers),
                tokens: take_tokens(&mut state.tokens),
            }
        } else {
            ApprovalClockNotifications::default()
        }
    }
}

struct MonitorState {
    voters: HashMap<String, ApprovalWaitTracker>,
    clock: PausedClock,
    revision: u64,
    wakers: Vec<Waker>,
    tokens: Vec<Weak<TokenState>>,
}

impl Default for MonitorState {
    fn default() -> Self {
        Self {
            voters: HashMap::new(),
            clock: PausedClock::default(),
            revision: 0,
            wakers: Vec::new(),
            tokens: Vec::new(),
        }
    }
}

#[derive(Default)]
struct PausedClock {
    accumulated: Duration,
    open_since: Option<Instant>,
}

impl PausedClock {
    /// Updates open/closed union interval; returns true if paused/open state transitioned.
    fn set_paused(&mut self, paused: bool, now: Instant) -> bool {
        if paused && self.open_since.is_none() {
            self.open_since = Some(now);
            true
        } else if !paused {
            if let Some(since) = self.open_since.take() {
                self.accumulated = self
                    .accumulated
                    .saturating_add(now.saturating_duration_since(since));
                return true;
            }
            false
        } else {
            false
        }
    }

    fn duration(&self, now: Instant) -> Duration {
        self.accumulated.saturating_add(
            self.open_since
                .map_or(Duration::ZERO, |since| now.saturating_duration_since(since)),
        )
    }
}

trait NotifyFields {
    fn fields_mut(&mut self) -> (&mut u64, &mut Vec<Waker>, &mut Vec<Weak<TokenState>>);
}

impl NotifyFields for TrackerState {
    fn fields_mut(&mut self) -> (&mut u64, &mut Vec<Waker>, &mut Vec<Weak<TokenState>>) {
        (&mut self.revision, &mut self.wakers, &mut self.tokens)
    }
}

impl NotifyFields for MonitorState {
    fn fields_mut(&mut self) -> (&mut u64, &mut Vec<Waker>, &mut Vec<Weak<TokenState>>) {
        (&mut self.revision, &mut self.wakers, &mut self.tokens)
    }
}

fn poll_change_lock<S: NotifyFields>(
    mutex: &Mutex<S>,
    since_revision: u64,
    cx: &mut Context<'_>,
) -> Poll<u64> {
    let mut state = lock(mutex);
    let (revision, wakers, _) = state.fields_mut();
    if *revision > since_revision {
        return Poll::Ready(*revision);
    }
    if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
        wakers.push(cx.waker().clone());
    }
    Poll::Pending
}

fn changed_lock<S: NotifyFields>(mutex: &Mutex<S>) -> ApprovalClockChanged {
    let token = Arc::new(TokenState {
        state: Mutex::new(TokenInner::default()),
    });
    let mut state = lock(mutex);
    let (_, _, tokens) = state.fields_mut();
    tokens.retain(|t| t.strong_count() > 0);
    tokens.push(Arc::downgrade(&token));
    ApprovalClockChanged { token }
}

fn take_tokens(list: &mut Vec<Weak<TokenState>>) -> Vec<Arc<TokenState>> {
    let tokens = std::mem::take(list);
    tokens.into_iter().filter_map(|w| w.upgrade()).collect()
}

#[derive(Default)]
struct TokenInner {
    notified: bool,
    waker: Option<Waker>,
}

struct TokenState {
    state: Mutex<TokenInner>,
}

/// Future returned by `changed()` on either clock; resolves to `()` on the next change after
/// registration. Construct before reading clock state to avoid missed notifications.
pub struct ApprovalClockChanged {
    token: Arc<TokenState>,
}

impl Future for ApprovalClockChanged {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = lock(&self.token.state);
        if state.notified {
            return Poll::Ready(());
        }
        let update = state
            .waker
            .as_ref()
            .is_none_or(|w| !w.will_wake(cx.waker()));
        if update {
            state.waker = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

impl std::fmt::Debug for ApprovalClockChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApprovalClockChanged").finish_non_exhaustive()
    }
}

/// Collected clock wake-ups from one committed transition, dispatched outside all clock and
/// external locks via [`ApprovalClockNotifications::notify`].
#[derive(Default)]
pub struct ApprovalClockNotifications {
    wakers: Vec<Waker>,
    tokens: Vec<Arc<TokenState>>,
}

impl ApprovalClockNotifications {
    /// Dispatches waker and pre-registered change-future notifications. Safe to call with no
    /// broker, monitor, or tracker mutex held.
    pub fn notify(self) {
        wake_all(self.wakers);
        wake_tokens(self.tokens);
    }

    fn extend(&mut self, other: Self) {
        self.wakers.extend(other.wakers);
        self.tokens.extend(other.tokens);
    }
}

fn wake_tokens(tokens: Vec<Arc<TokenState>>) {
    for token in tokens {
        let waker = {
            let mut state = lock(&token.state);
            state.notified = true;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

fn wake_all(wakers: Vec<Waker>) {
    for waker in wakers {
        waker.wake();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    fn ms(value: u64) -> Duration {
        Duration::from_millis(value)
    }

    struct CountingWake(AtomicUsize);

    impl Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn counting_waker() -> Waker {
        Waker::from(Arc::new(CountingWake(AtomicUsize::new(0))))
    }

    fn poll_changed_once(fut: &mut ApprovalClockChanged, waker: &Waker) -> Poll<()> {
        let mut cx = Context::from_waker(waker);
        Pin::new(fut).poll(&mut cx)
    }

    #[test]
    fn bg_wait_tracker_overlapping_union_and_remaining_resume() {
        let tracker = ApprovalWaitTracker::new();
        let t0 = Instant::now();
        assert!(!tracker.is_pending());
        assert_eq!(tracker.paused_duration_at(t0), Duration::ZERO);

        let first = tracker.begin_pending_at(t0);
        let second = tracker.begin_pending_at(t0 + ms(100));
        assert_eq!(tracker.pending_count(), 2);
        assert!(tracker.is_pending());
        assert_eq!(tracker.paused_duration_at(t0 + ms(200)), ms(200));

        first.end_at(t0 + ms(200));
        assert!(tracker.is_pending());
        assert_eq!(tracker.pending_count(), 1);
        assert_eq!(tracker.paused_duration_at(t0 + ms(250)), ms(250));
        assert_eq!(
            tracker.remaining_budget_at(ms(1000), t0, t0 + ms(250)),
            ms(1000)
        );

        second.end_at(t0 + ms(300));
        assert!(!tracker.is_pending());
        assert_eq!(tracker.paused_duration_at(t0 + ms(400)), ms(300));
        assert_eq!(tracker.paused_duration_at(t0 + ms(500)), ms(300));
        assert_eq!(tracker.remaining_budget_at(ms(1000), t0, t0 + ms(500)), ms(800));

        // Second cycle accumulates rather than resetting.
        tracker
            .begin_pending_at(t0 + ms(500))
            .end_at(t0 + ms(700));
        assert!(!tracker.is_pending());
        assert_eq!(tracker.paused_duration_at(t0 + ms(900)), ms(500));
        assert_eq!(tracker.remaining_budget_at(ms(1000), t0, t0 + ms(900)), ms(600));
        assert_eq!(
            tracker.remaining_budget_at(ms(300), t0, t0 + ms(900)),
            Duration::ZERO
        );
    }

    #[test]
    fn bg_wait_change_notifications_and_pre_registered_future() {
        let waker = counting_waker();
        let mut cx = Context::from_waker(&waker);

        let tracker = ApprovalWaitTracker::new();
        let rev = tracker.revision();
        assert_eq!(tracker.poll_change(rev, &mut cx), Poll::Pending);

        let mut fut = tracker.changed();
        assert_eq!(poll_changed_once(&mut fut, &waker), Poll::Pending);
        let guard = tracker.begin_pending();
        assert_eq!(tracker.poll_change(rev, &mut cx), Poll::Ready(rev + 1));
        assert_eq!(poll_changed_once(&mut fut, &waker), Poll::Ready(()));
        assert_eq!(poll_changed_once(&mut fut, &waker), Poll::Ready(()));

        // Future resolved by a change that happens before its very first poll.
        let mut pre_polled = tracker.changed();
        drop(guard);
        assert_eq!(poll_changed_once(&mut pre_polled, &waker), Poll::Ready(()));
    }

    #[test]
    fn bg_wait_guard_finish_and_drop_end_once() {
        let tracker = ApprovalWaitTracker::new();
        let first = tracker.begin_pending();
        let second = tracker.begin_pending();
        assert_eq!(tracker.pending_count(), 2);
        drop(first);
        assert_eq!(tracker.pending_count(), 1);
        second.finish();
        assert_eq!(tracker.pending_count(), 0);
        assert!(!tracker.is_pending());
        assert_eq!(tracker.paused_duration(), tracker.paused_duration());
    }

    #[test]
    fn bg_wait_monitor_pauses_only_when_nonempty_and_all_active_pending() {
        let monitor = ToolApprovalBatchMonitor::new();
        let a = ApprovalWaitTracker::new();
        let b = ApprovalWaitTracker::new();
        let outside = ApprovalWaitTracker::new();

        assert!(!monitor.is_paused());
        let _external = outside.begin_pending();
        assert!(!monitor.is_paused(), "non-voter pending must not pause batch");

        monitor.register("a", a.clone());
        monitor.register("b", b.clone());
        assert_eq!(monitor.active_count(), 2);
        let ga = a.begin_pending();
        assert!(!monitor.is_paused(), "running sibling prevents batch pause");

        let gb = b.begin_pending();
        assert!(monitor.is_paused());

        // Detach a on simulated completion/transfer even though its approval is still pending.
        assert!(monitor.remove("a"));
        assert!(!monitor.remove("a"));
        assert_eq!(monitor.active_count(), 1);
        assert!(monitor.is_paused());
        drop(ga);
        assert!(monitor.is_paused(), "removed voter no longer votes");

        // Removing final voter empties active set -> must not pause on empty set.
        assert!(monitor.remove("b"));
        assert!(!monitor.is_paused());
        drop(gb);
        assert!(!monitor.is_paused());
    }

    #[test]
    fn bg_wait_monitor_cumulative_paused_duration_and_remaining() {
        let monitor = ToolApprovalBatchMonitor::new();
        let t0 = Instant::now();
        // Drive batch PausedClock transitions directly with synthetic instants.
        {
            let mut state = lock(&monitor.inner.state);
            assert!(!state.clock.set_paused(false, t0));
            assert!(state.clock.set_paused(true, t0 + ms(100)));
            assert!(state.clock.set_paused(false, t0 + ms(300)));
            assert_eq!(state.clock.duration(t0 + ms(500)), ms(200));

            assert!(state.clock.set_paused(true, t0 + ms(600)));
            assert!(!state.clock.set_paused(true, t0 + ms(650)));
            assert_eq!(state.clock.duration(t0 + ms(700)), ms(300));
            assert!(state.clock.set_paused(false, t0 + ms(750)));
            assert_eq!(state.clock.duration(t0 + ms(1000)), ms(350));
        }
        // Accumulated closed intervals feed remaining-budget helper without reset.
        let paused = {
            let state = lock(&monitor.inner.state);
            state.clock.duration(t0)
        };
        let elapsed = ms(900).saturating_sub(paused);
        assert_eq!(ms(1000).saturating_sub(elapsed), ms(450));
        assert_eq!(
            monitor.remaining_budget_at(ms(1000), t0, t0 + ms(900)),
            ms(450)
        );
    }

    #[test]
    fn bg_wait_scoped_lookup_inheritance_and_sibling_isolation() {
        let root = Scope::new_root(Default::default());
        assert!(ApprovalWaitTracker::from_scope(&root).is_none());
        assert!(ToolApprovalBatchMonitor::from_scope(&root).is_none());

        let child_a = root.fork();
        let child_b = root.fork();
        let tracker_a = ApprovalWaitTracker::new();
        let tracker_b = ApprovalWaitTracker::new();
        let monitor = ToolApprovalBatchMonitor::new();
        child_a.set_local(&crate::keys::TOOL_APPROVAL_WAIT, tracker_a.clone());
        child_b.set_local(&crate::keys::TOOL_APPROVAL_WAIT, tracker_b.clone());
        root.set_local(&crate::keys::TOOL_APPROVAL_MONITOR, monitor.clone());

        assert!(ApprovalWaitTracker::from_scope(&root).is_none());
        assert!(ApprovalWaitTracker::from_scope(&child_a).is_some());
        let grandchild_a = child_a.fork();
        assert!(ApprovalWaitTracker::from_scope(&grandchild_a).is_some());
        assert!(ToolApprovalBatchMonitor::from_scope(&grandchild_a).is_some());

        monitor.register("a", tracker_a.clone());
        monitor.register("b", tracker_b.clone());
        let guard = tracker_a.begin_pending();
        assert!(ApprovalWaitTracker::from_scope(&grandchild_a)
            .unwrap()
            .is_pending());
        assert!(!ApprovalWaitTracker::from_scope(&child_b)
            .unwrap()
            .is_pending());
        assert!(!monitor.is_paused(), "sibling tracker must not share sibling's pause");
        drop(guard);
    }

    #[test]
    fn bg_wait_monitor_changed_future_and_waker_delivery() {
        let waker = counting_waker();
        let monitor = ToolApprovalBatchMonitor::new();
        let mut fut = monitor.changed();
        assert_eq!(poll_changed_once(&mut fut, &waker), Poll::Pending);
        let tracker = ApprovalWaitTracker::new();
        monitor.register("a", tracker.clone());
        assert_eq!(poll_changed_once(&mut fut, &waker), Poll::Ready(()));

        let mut pause_fut = monitor.changed();
        assert_eq!(poll_changed_once(&mut pause_fut, &waker), Poll::Pending);
        let guard = tracker.begin_pending();
        assert_eq!(poll_changed_once(&mut pause_fut, &waker), Poll::Ready(()));
        drop(guard);
    }

    #[test]
    fn bg_wait_transfer_reason_slot_is_non_consuming_and_latest_wins() {
        let tracker = ApprovalWaitTracker::new();
        assert_eq!(tracker.transfer_reason(), None);
        tracker.set_transfer_reason(crate::BgTaskTransferReason::AutoApprovalPending);
        assert_eq!(
            tracker.transfer_reason(),
            Some(crate::BgTaskTransferReason::AutoApprovalPending)
        );
        assert_eq!(
            tracker.transfer_reason(),
            Some(crate::BgTaskTransferReason::AutoApprovalPending)
        );
        tracker.set_transfer_reason(crate::BgTaskTransferReason::AutoThreshold);
        assert_eq!(
            tracker.transfer_reason(),
            Some(crate::BgTaskTransferReason::AutoThreshold)
        );
    }

    #[test]
    fn bg_wait_clear_generation_counts_only_final_clears() {
        let tracker = ApprovalWaitTracker::new();
        assert_eq!(tracker.final_clear_count(), 0);

        let first = tracker.begin_pending_at(Instant::now());
        let second = tracker.begin_pending_at(Instant::now());
        assert_eq!(tracker.final_clear_count(), 0);
        drop(second); // 2 -> 1 is not a final clear.
        assert_eq!(tracker.final_clear_count(), 0);
        drop(first); // 1 -> 0 final clear.
        assert_eq!(tracker.final_clear_count(), 1);

        // Coalesced rapid clear-and-repend cycle still advances generation each final clear.
        let third = tracker.begin_pending();
        assert_eq!(tracker.final_clear_count(), 1);
        third.finish();
        assert_eq!(tracker.final_clear_count(), 2);
        assert!(!tracker.is_pending());
    }

    #[test]
    fn bg_wait_pending_and_clear_snapshot_is_atomic() {
        let tracker = ApprovalWaitTracker::new();
        assert_eq!(tracker.pending_and_clear_snapshot(), (false, 0));
        let first = tracker.begin_pending();
        let _second = tracker.begin_pending();
        assert_eq!(tracker.pending_and_clear_snapshot(), (true, 0));
        drop(_second);
        assert_eq!(tracker.pending_and_clear_snapshot(), (true, 0));
        drop(first);
        assert_eq!(tracker.pending_and_clear_snapshot(), (false, 1));
    }

    struct SharedCountWake(Arc<std::sync::atomic::AtomicUsize>);

    impl Wake for SharedCountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[test]
    fn bg_wait_deferred_begin_commits_edges_without_early_wakes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let counter = Arc::new(AtomicUsize::new(0));
        let waker = Waker::from(Arc::new(SharedCountWake(Arc::clone(&counter))));
        let mut cx = Context::from_waker(&waker);

        let tracker = ApprovalWaitTracker::new();
        let monitor = ToolApprovalBatchMonitor::new();
        monitor.register("a", tracker.clone());
        assert_eq!(tracker.poll_change(0, &mut cx), Poll::Pending);
        let mut begin_fut = tracker.changed();
        assert_eq!(poll_changed_once(&mut begin_fut, &waker), Poll::Pending);
        let mrev = monitor.revision();
        assert_eq!(monitor.poll_change(mrev, &mut cx), Poll::Pending);

        let (guard, notes) = tracker.begin_pending_deferred();
        // State and batch-monitor edge are already committed atomically before any wake runs.
        assert!(tracker.is_pending());
        assert!(monitor.is_paused());
        assert_eq!(counter.load(Ordering::SeqCst), 0);
        assert_eq!(poll_changed_once(&mut begin_fut, &waker), Poll::Pending);

        notes.notify();
        assert_eq!(poll_changed_once(&mut begin_fut, &waker), Poll::Ready(()));
        assert!(counter.load(Ordering::SeqCst) >= 2);

        let rev = tracker.revision();
        let mrev = monitor.revision();
        assert_eq!(tracker.poll_change(rev, &mut cx), Poll::Pending);
        assert_eq!(monitor.poll_change(mrev, &mut cx), Poll::Pending);
        let mut end_fut = tracker.changed();
        assert_eq!(poll_changed_once(&mut end_fut, &waker), Poll::Pending);

        let wakes_after_notify = counter.load(Ordering::SeqCst);
        drop(guard);
        assert!(!tracker.is_pending());
        assert!(!monitor.is_paused());
        assert_eq!(poll_changed_once(&mut end_fut, &waker), Poll::Ready(()));
        assert!(counter.load(Ordering::SeqCst) > wakes_after_notify);
    }

    #[test]
    fn bg_wait_monitor_edge_accounting_serialized_with_voter_transitions() {
        let monitor = ToolApprovalBatchMonitor::new();
        let a = ApprovalWaitTracker::new();
        let b = ApprovalWaitTracker::new();
        monitor.register("a", a.clone());
        monitor.register("b", b.clone());

        for _ in 0..32 {
            let ga = a.begin_pending();
            assert!(!monitor.is_paused());
            let gb = b.begin_pending();
            assert!(monitor.is_paused());
            // Only A stops pending while B is still pending: all-pending condition breaks.
            drop(ga);
            assert!(!monitor.is_paused());
            let ga2 = a.begin_pending();
            assert!(monitor.is_paused());
            drop(ga2);
            assert!(!monitor.is_paused());
            drop(gb);
            assert!(!monitor.is_paused());
        }
        // Closed monitor clock is fully settled and monotonic when read repeatedly.
        let paused = monitor.paused_duration();
        assert_eq!(monitor.paused_duration(), paused);
    }
}
