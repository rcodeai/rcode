//! Runtime-owned session routing preferences (`AGT-API-04`, `PROTO-API-05`).
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use crate::runtime::{RuntimeServiceBinding, SessionHandle, SessionLeaseParticipant};
use crate::util::lock_or_recover;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{keys, AgentId, BalanceService, ModelSpec, ProviderRouter, RouteLoadGuard, RouteLoadScope, RoutePreference, RoutePreferenceMove, RouteSelection, SessionLease, SessionStore};

#[derive(Default)]
pub(crate) struct RouteState {
    pub revision: u64,
    pub preferences: Vec<RoutePreference>,
    pub initialized: bool,
    pub pending: Vec<(RoutePreferenceMove, u64)>,
    pub segment_epochs: HashMap<AgentId, u64>,
    pub segment_targets: HashMap<AgentId, (String, String)>,
    pub segment_revision: u64,
}

struct Reservation {
    router: Arc<dyn ProviderRouter>,
    selection: RouteSelection,
    revision: Option<u64>,
    settled: bool,
}
impl Drop for Reservation {
    fn drop(&mut self) { if !self.settled { self.router.settle(&self.selection, None); } }
}

struct ReadWait(Arc<AtomicBool>);
impl Drop for ReadWait {
    fn drop(&mut self) { self.0.store(true, Ordering::Release); }
}

impl SessionHandle {
    fn adopt_route_meta(&self, meta: rcode_protocol::SessionMeta) {
        *lock_or_recover(&self.meta) = meta.clone();
        self.scope.set_local(&keys::SESSION_META, meta);
    }

    fn route_participant(self: &Arc<Self>, lease: &Arc<dyn SessionLease>) -> CoreResult<Option<SessionLeaseParticipant>> {
        if lease.session_id() != &self.session_id || self.scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
        if !self.has_active_worker_lease() { return Err(CoreError::Cancelled); }
        let binding = self.scope.service::<RuntimeServiceBinding>().ok_or(CoreError::Cancelled)?;
        let runtime = binding.upgrade_runtime()?;
        let participant = runtime.acquire_worker_lease_participant(self)?;
        if !Arc::ptr_eq(participant.lease(), lease) { return Err(CoreError::Cancelled); }
        Ok(Some(participant))
    }

    pub(crate) async fn route_preferences(self: &Arc<Self>, lease: Arc<dyn SessionLease>) -> CoreResult<Vec<RoutePreference>> {
        self.route_read(lease, true).await
    }
    pub(crate) async fn route_preferences_pinned(self: &Arc<Self>, lease: Arc<dyn SessionLease>) -> CoreResult<Vec<RoutePreference>> {
        self.route_read(lease, false).await
    }
    async fn route_read(self: &Arc<Self>, lease: Arc<dyn SessionLease>, pending: bool) -> CoreResult<Vec<RoutePreference>> {
        let participant = self.route_participant(&lease)?;
        let handle = Arc::clone(self);
        let abandoned = Arc::new(AtomicBool::new(false));
        let guard = ReadWait(Arc::clone(&abandoned));
        let task = tokio::spawn(async move {
            let result = handle.read_route_preferences_until(lease.as_ref(), pending, Some(&abandoned)).await;
            if let Some(participant) = participant { participant.release().await?; }
            result
        });
        let result = task.await.map_err(|_| CoreError::Cancelled)?;
        drop(guard);
        result
    }

    pub(crate) async fn read_route_preferences_inner(&self, lease: &dyn SessionLease, apply_pending: bool) -> CoreResult<Vec<RoutePreference>> {
        self.read_route_preferences_until(lease, apply_pending, None).await
    }

    async fn read_route_preferences_until(&self, lease: &dyn SessionLease, apply_pending: bool, abandoned: Option<&AtomicBool>) -> CoreResult<Vec<RoutePreference>> {
        let mut state = self.routes.lock().await;
        if self.scope.service::<dyn SessionStore>().is_some() {
            let meta = lease.route_metadata().await?;
            let preferences = rcode_protocol::route_preferences(&meta)?;
            if state.initialized && state.preferences != preferences { state.revision = next(state.revision)?; }
            state.preferences = preferences;
            self.adopt_route_meta(meta);
        }
        state.initialized = true;
        while apply_pending && !state.pending.is_empty() {
            if abandoned.is_some_and(|flag| flag.load(Ordering::Acquire)) { break; }
            let pending_revision = state.revision;
            let (pending, expected_revision) = state.pending[0].clone();
            let valid = expected_revision == pending_revision && pending.incarnation == self.scope.id()
                && !self.scope.cancellation().is_cancelled()
                && self.scope.service::<dyn BalanceService>().is_some_and(|service| service.validate_move(&pending));
            if valid {
                next(next(state.revision)?)?;
                let matched = self.patch_locked(lease, &mut state, pending.expected.clone(), pending.replacement.clone()).await?;
                if matched {
                    let applied = self.publish_route_move(&pending, state.revision);
                    if !applied {
                        self.restore_locked(lease, &mut state, pending.replacement.clone(), pending.expected.clone()).await?;
                    }
                }
            }
            if state.revision != pending_revision {
                let revision = state.revision;
                for queued in state.pending.iter_mut().skip(1) {
                    if queued.1 == pending_revision { queued.1 = revision; }
                }
            }
            state.pending.remove(0);
        }
        Ok(state.preferences.clone())
    }

    async fn patch_locked(&self, lease: &dyn SessionLease, state: &mut RouteState, expected: Option<RoutePreference>, replacement: RoutePreference) -> CoreResult<bool> {
        let next_revision = next(state.revision)?;
        let matched = if self.scope.service::<dyn SessionStore>().is_some() {
            let (meta, matched) = lease.patch_route_preference(expected, replacement).await?;
            state.preferences = rcode_protocol::route_preferences(&meta)?;
            self.adopt_route_meta(meta);
            matched
        } else {
            let current = state.preferences.iter().find(|p| p.group == replacement.group && p.model == replacement.model);
            if current != expected.as_ref() { false } else { replace(&mut state.preferences, replacement); true }
        };
        state.initialized = true;
        if matched { state.revision = next_revision; }
        Ok(matched)
    }

    async fn restore_locked(&self, lease: &dyn SessionLease, state: &mut RouteState, expected: RoutePreference, replacement: Option<RoutePreference>) -> CoreResult<()> {
        if self.scope.service::<dyn SessionStore>().is_some() {
            let (meta, matched) = lease.restore_route_preference(expected, replacement).await?;
            state.preferences = rcode_protocol::route_preferences(&meta)?;
            self.adopt_route_meta(meta);
            if !matched { return Err(CoreError::Config("stale route restoration".into())); }
        } else {
            let index = state.preferences.iter().position(|p| p.group == expected.group && p.model == expected.model && *p == expected).ok_or_else(|| CoreError::Config("stale route restoration".into()))?;
            if let Some(replacement) = replacement { state.preferences[index] = replacement; } else { state.preferences.remove(index); }
        }
        state.revision = next(state.revision)?;
        Ok(())
    }

    /// Synchronously transfers reservation and lease ownership before the caller can be cancelled.
    #[cfg(test)]
    pub(crate) fn commit_route_preference(self: &Arc<Self>, lease: Arc<dyn SessionLease>, expected: Option<RoutePreference>, selection: RouteSelection, router: Arc<dyn ProviderRouter>) -> impl Future<Output = CoreResult<bool>> + Send + 'static {
        let reservation = Reservation { router, selection, revision: None, settled: false };
        let participant = self.route_participant(&lease);
        let handle = Arc::clone(self);
        let task = tokio::spawn(async move {
            let mut reservation = reservation;
            let participant = participant?;
            let result = async {
                let mut state = handle.routes.lock().await;
                if handle.scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
                let replacement = reservation.selection.preference.clone();
                let matched = handle.patch_locked(lease.as_ref(), &mut state, expected, replacement).await?;
                if matched { reservation.revision = Some(state.revision); }
                Ok(matched)
            }.await;
            let admitted = handle.settle_route(reservation.router.as_ref(), &reservation.selection, reservation.revision);
            reservation.settled = true;
            drop(reservation);
            if let Some(participant) = participant { participant.release().await?; }
            if !admitted { return Err(CoreError::Cancelled); }
            result
        });
        async move { task.await.map_err(|_| CoreError::Cancelled)? }
    }

    /// Returns the current per-agent segment epoch, advancing once on an unpinned target switch.
    // Spec: AGT-API-04, BAL-API-03
    pub(crate) async fn segment_epoch_for(&self, agent_id: &AgentId, logical: &ModelSpec, check_switch: bool) -> CoreResult<u64> {
        let mut state = self.routes.lock().await;
        let current = state.segment_epochs.get(agent_id).copied().unwrap_or(0);
        let target = (logical.provider.clone(), logical.model.clone());
        let next_epoch = if check_switch && state.segment_targets.get(agent_id).is_some_and(|prior| *prior != target) {
            current.checked_add(1).ok_or_else(|| CoreError::Config("segment epoch exhausted".into()))?
        } else { current };
        if next_epoch != current { state.segment_epochs.insert(agent_id.clone(), next_epoch); }
        state.segment_targets.insert(agent_id.clone(), target);
        Ok(next_epoch)
    }

    pub(crate) async fn advance_segment_epoch(&self, agent_id: &AgentId) -> CoreResult<u64> {
        let mut state = self.routes.lock().await;
        let current = state.segment_epochs.get(agent_id).copied().unwrap_or(0);
        let next = current.checked_add(1).ok_or_else(|| CoreError::Config("segment epoch exhausted".into()))?;
        state.segment_epochs.insert(agent_id.clone(), next);
        Ok(next)
    }

    /// Synchronous per-segment safe-cutover permit and Attempt-first handoff under the route lock.
    // Spec: AGT-API-04, PROTO-API-05, BAL-API-03
    pub(crate) async fn adopt_segment_route(
        &self,
        agent_id: &AgentId,
        epoch: u64,
        router: &Arc<dyn ProviderRouter>,
        selection: &RouteSelection,
    ) -> (Option<Arc<dyn RouteLoadGuard>>, Option<Arc<dyn RouteLoadGuard>>, bool) {
        let mut state = self.routes.lock().await;
        let admitted = self.is_accepting_turns() && !self.scope.cancellation().is_cancelled()
            && state.segment_epochs.get(agent_id).copied().unwrap_or(0) == epoch
            && selection.segment_scoped;
        let Some(revision) = state.segment_revision.checked_add(1) else {
            router.settle(selection, None);
            return (None, None, false);
        };
        if !admitted {
            router.settle(selection, None);
            return (None, None, false);
        }
        // Attempt guard FIRST converts the outstanding reservation before segment commit.
        let attempt_guard = router.retain_load(selection, RouteLoadScope::Attempt);
        state.segment_revision = revision;
        router.settle(selection, Some(revision));
        let segment_guard = router.retain_load(selection, RouteLoadScope::Segment);
        (attempt_guard, segment_guard, true)
    }

    /// Fenced legacy CAS for one live iteration: skips or restores tentative writes once abandoned.
    // Spec: AGT-API-04, PROTO-API-05
    pub(crate) fn commit_route_preference_fenced(
        self: &Arc<Self>,
        lease: Arc<dyn SessionLease>,
        expected: Option<RoutePreference>,
        selection: RouteSelection,
        router: Arc<dyn ProviderRouter>,
        abandoned: Arc<AtomicBool>,
        cancel_scope: rcode_core::Scope,
    ) -> impl Future<Output = CoreResult<bool>> + Send + 'static {
        let reservation = Reservation { router, selection, revision: None, settled: false };
        let participant = self.route_participant(&lease);
        let handle = Arc::clone(self);
        let task = tokio::spawn(async move {
            let aborted = |handle: &SessionHandle| {
                abandoned.load(Ordering::Acquire) || cancel_scope.cancellation().is_cancelled()
                    || handle.scope.cancellation().is_cancelled() || !handle.is_accepting_turns()
            };
            let mut reservation = reservation;
            let participant = participant?;
            let result = async {
                let mut state = handle.routes.lock().await;
                if aborted(&handle) { return Err(CoreError::Cancelled); }
                let replacement = reservation.selection.preference.clone();
                let matched = handle.patch_locked(lease.as_ref(), &mut state, expected.clone(), replacement.clone()).await?;
                if aborted(&handle) {
                    // Best-effort conditional restore: only restores if no winner superseded us.
                    if matched { let _ = handle.restore_locked(lease.as_ref(), &mut state, replacement, expected).await; }
                    return Err(CoreError::Cancelled);
                }
                if matched { reservation.revision = Some(state.revision); }
                Ok(matched)
            }.await;
            let admitted = handle.settle_route(reservation.router.as_ref(), &reservation.selection, reservation.revision);
            reservation.settled = true;
            drop(reservation);
            if let Some(participant) = participant { participant.release().await?; }
            if !admitted { return Err(CoreError::Cancelled); }
            result
        });
        async move { task.await.map_err(|_| CoreError::Cancelled)? }
    }

    #[cfg(test)]
    pub(crate) async fn test_patch_route(&self, lease: &dyn SessionLease, expected: Option<RoutePreference>, replacement: RoutePreference) -> CoreResult<bool> {
        let mut state = self.routes.lock().await;
        self.patch_locked(lease, &mut state, expected, replacement).await
    }

    pub(crate) async fn apply_route_move_inner(&self, lease: &dyn SessionLease, proposed: &RoutePreferenceMove) -> CoreResult<bool> {
        let mut state = self.routes.lock().await;
        if state.revision != proposed.revision || self.scope.cancellation().is_cancelled()
            || !self.scope.service::<dyn BalanceService>().is_some_and(|s| s.validate_move(proposed)) { return Ok(false); }
        next(next(state.revision)?)?;
        if !self.patch_locked(lease, &mut state, proposed.expected.clone(), proposed.replacement.clone()).await? { return Ok(false); }
        let applied = self.publish_route_move(proposed, state.revision);
        if !applied {
            self.restore_locked(lease, &mut state, proposed.replacement.clone(), proposed.expected.clone()).await?;
            return Ok(false);
        }
        Ok(true)
    }
}

fn next(revision: u64) -> CoreResult<u64> { revision.checked_add(1).ok_or_else(|| CoreError::Config("route revision exhausted".into())) }
fn replace(preferences: &mut Vec<RoutePreference>, replacement: RoutePreference) {
    if let Some(existing) = preferences.iter_mut().find(|p| p.group == replacement.group && p.model == replacement.model) { *existing = replacement; }
    else { preferences.push(replacement); }
}
