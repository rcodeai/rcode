//! Invocation routing and reservation ownership (`AGT-API-04`, `PROTO-API-05`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{AgentContextState, AgentId, ModelSpec, ProviderRegistry, ProviderRouter, ResolvedProviderRoute, RouteLoadGuard, RouteLoadScope, RoutePreference, RouteRequest, RouteSelection, SessionLease};

use crate::runtime::SessionHandle;

struct Reservation {
    router: Arc<dyn ProviderRouter>,
    selection: RouteSelection,
    handed_off: bool,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.handed_off {
            self.router.settle(&self.selection, None);
        }
    }
}

/// Provisional route whose uncommitted reservation settles via RAII until adoption.
// Spec: AGT-API-04, PROTO-API-05
pub(super) struct ProvisionalRoute {
    pub physical_provider: String,
    pub physical_model: String,
    pub thinking_level: Option<rcode_protocol::ThinkingLevel>,
    pub admission: Arc<rcode_protocol::ProviderAdmission>,
    pub routed: Option<(Arc<dyn ProviderRouter>, RouteSelection)>,
    reservation: Option<Reservation>,
    preferences: Vec<RoutePreference>,
}

fn wrap_provisional(
    resolved: ResolvedProviderRoute,
    preferences: Vec<RoutePreference>,
) -> ProvisionalRoute {
    let ResolvedProviderRoute {
        physical_provider, physical_model, thinking_level, admission, routed,
    } = resolved;
    let admission = Arc::new(admission);
    let reservation = routed.as_ref().map(|(router, selection)| Reservation {
        router: Arc::clone(router),
        selection: selection.clone(),
        handed_off: false,
    });
    ProvisionalRoute {
        physical_provider, physical_model, thinking_level, admission, routed,
        reservation, preferences,
    }
}

impl ProvisionalRoute {
    pub fn selection(&self) -> Option<&RouteSelection> {
        self.reservation.as_ref().map(|reservation| &reservation.selection)
    }

    pub fn mark_handed_off(&mut self) {
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.handed_off = true;
        }
    }

    pub async fn commit_lease_fenced(&mut self, session: &Arc<SessionHandle>, lease: &Arc<dyn SessionLease>, cancel_scope: &Scope) -> CoreResult<bool> {
        let Some(reservation) = self.reservation.as_mut() else { return Ok(false); };
        let expected = self.preferences.iter().find(|preference| {
            preference.group == reservation.selection.preference.group
                && preference.model == reservation.selection.preference.model
        }).cloned();
        let abandoned = Arc::new(AtomicBool::new(false));
        let commit = session.commit_route_preference_fenced(
            Arc::clone(lease), expected, reservation.selection.clone(), Arc::clone(&reservation.router),
            Arc::clone(&abandoned), cancel_scope.clone(),
        );
        reservation.handed_off = true;
        let mut guard = AbandonOnDrop { flag: abandoned, armed: true };
        let result = commit.await;
        guard.armed = false;
        result
    }
}

struct AbandonOnDrop {
    flag: Arc<AtomicBool>,
    armed: bool,
}
impl Drop for AbandonOnDrop {
    fn drop(&mut self) {
        if self.armed { self.flag.store(true, Ordering::Release); }
    }
}

pub(super) enum Handoff {
    Segment { router: Arc<dyn ProviderRouter>, selection: RouteSelection, epoch: u64 },
    Native { router: Arc<dyn ProviderRouter>, selection: RouteSelection },
    Least { router: Arc<dyn ProviderRouter>, selection: RouteSelection },
}

pub(super) enum HandoffOutcome {
    Adopted(Option<Arc<dyn RouteLoadGuard>>),
    Rejected,
    RetryCas,
    Cancelled,
}

/// Synchronous Attempt guard handoff (`PROTO-API-05`); no Runtime work after guard capture.
pub(super) fn retain_attempt(router: &Arc<dyn ProviderRouter>, selection: &RouteSelection, native_pinned: bool) -> Option<Arc<dyn RouteLoadGuard>> {
    let guard = router.retain_load(selection, RouteLoadScope::Attempt);
    if native_pinned {
        router.settle(selection, None);
    }
    guard
}

pub(super) async fn execute_handoff(
    handoff: &Handoff,
    session: &Arc<SessionHandle>,
    lease: &Arc<dyn SessionLease>,
    cancel_scope: &Scope,
    provisional: &mut Option<ProvisionalRoute>,
    agent_id: &AgentId,
    segment_guard: &mut Option<Arc<dyn RouteLoadGuard>>,
) -> HandoffOutcome {
    match handoff {
        Handoff::Segment { router, selection, epoch } => {
            let (attempt, segment, committed) = session.adopt_segment_route(agent_id, *epoch, router, selection).await;
            *segment_guard = segment;
            if let Some(candidate) = provisional.as_mut() { candidate.mark_handed_off(); }
            if committed { HandoffOutcome::Adopted(attempt) } else { HandoffOutcome::Rejected }
        }
        Handoff::Native { router, selection } => {
            *segment_guard = None;
            let guard = retain_attempt(router, selection, true);
            if let Some(candidate) = provisional.as_mut() { candidate.mark_handed_off(); }
            HandoffOutcome::Adopted(guard)
        }
        Handoff::Least { router, selection } => {
            *segment_guard = None;
            let Some(candidate) = provisional.as_mut() else { return HandoffOutcome::Cancelled; };
            match candidate.commit_lease_fenced(session, lease, cancel_scope).await {
                Ok(true) => {
                    let guard = retain_attempt(router, selection, false);
                    HandoffOutcome::Adopted(guard)
                }
                Ok(false) => HandoffOutcome::RetryCas,
                Err(CoreError::Cancelled) => HandoffOutcome::Cancelled,
                Err(_) => HandoffOutcome::Rejected,
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve(
    scope: &Scope,
    registry: &ProviderRegistry,
    session: &Arc<SessionHandle>,
    lease: &Arc<dyn SessionLease>,
    logical: &ModelSpec,
    excluded_members: &[String],
    native_target: Option<(&str, &str)>,
    native_pinned: bool,
    agent: &AgentContextState,
    segment_epoch: u64,
) -> CoreResult<ProvisionalRoute> {
    let pinned = native_pinned || native_target.is_some();
    if registry.router(&logical.provider).is_none() {
        let request = RouteRequest {
            session_id: session.session_id.clone(),
            logical: logical.clone(),
            preferences: Vec::new(),
            excluded_members: excluded_members.to_vec(),
            physical_candidates: Vec::new(),
            session_incarnation: session.scope.id(),
            agent_id: agent.agent_id.clone(),
            parent_agent_id: agent.parent_agent_id.clone(),
            segment_epoch,
            native_pinned: pinned,
        };
        let resolved = registry.resolve_route(scope, &request).await?;
        if resolved.routed.is_some() {
            let provisional = wrap_provisional(resolved, Vec::new());
            if let Some(selection) = provisional.selection() {
                if let Some((router, _)) = provisional.routed.as_ref() {
                    router.settle(selection, None);
                }
            }
            let mut provisional = provisional;
            provisional.mark_handed_off();
            if native_target.is_some_and(|(provider, model)| {
                provisional.physical_provider != provider || provisional.physical_model != model
            }) {
                return Err(CoreError::Config("native continuation route no longer matches its physical target".into()));
            }
            return Ok(provisional);
        }
        if native_target.is_some_and(|(provider, model)| {
            resolved.physical_provider != provider || resolved.physical_model != model
        }) {
            return Err(CoreError::Config("native continuation route no longer matches its physical target".into()));
        }
        return Ok(wrap_provisional(resolved, Vec::new()));
    }
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    // Native-pinned resolution never applies pending session-affinity moves via lease CAS.
    let preferences = if pinned {
        session.route_preferences_pinned(Arc::clone(lease)).await?
    } else {
        session.route_preferences(Arc::clone(lease)).await?
    };
    let request = RouteRequest {
        session_id: session.session_id.clone(),
        logical: logical.clone(),
        preferences: preferences.clone(),
        excluded_members: excluded_members.to_vec(),
        physical_candidates: registry.enabled_providers().into_iter()
            .map(|(id, _)| id)
            .filter(|id| native_target.map_or(true, |(provider, _)| id == provider))
            .collect(),
        session_incarnation: session.scope.id(),
        agent_id: agent.agent_id.clone(),
        parent_agent_id: agent.parent_agent_id.clone(),
        segment_epoch,
        native_pinned: pinned,
    };
    let resolved = registry.resolve_route(scope, &request).await?;
    let provisional = wrap_provisional(resolved, preferences);
    if native_target.is_some_and(|(provider, model)| {
        provisional.physical_provider != provider || provisional.physical_model != model
    }) {
        drop(provisional);
        return Err(CoreError::Config("native continuation route no longer matches its physical target".into()));
    }
    Ok(provisional)
}
