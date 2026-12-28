//! Invocation routing and reservation ownership (`AGT-API-04`, `PROTO-API-05`).

use std::sync::Arc;

use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{ModelSpec, ProviderRegistry, ProviderRouter, ResolvedProviderRoute, RouteRequest, RouteSelection, SessionLease};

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

pub(super) async fn resolve(
    scope: &Scope,
    registry: &ProviderRegistry,
    session: &Arc<SessionHandle>,
    lease: &Arc<dyn SessionLease>,
    logical: &ModelSpec,
    excluded_members: &[String],
    native_target: Option<(&str, &str)>,
) -> CoreResult<ResolvedProviderRoute> {
    if registry.router(&logical.provider).is_none() {
        let request = RouteRequest {
            session_id: session.session_id.clone(),
            logical: logical.clone(),
            preferences: Vec::new(),
            excluded_members: excluded_members.to_vec(),
            physical_candidates: Vec::new(),
        };
        let resolved = registry.resolve_route(scope, &request).await?;
        if let Some((router, selection)) = resolved.routed.as_ref() {
            router.settle(selection, None);
        } else {
            if native_target.is_some_and(|(provider, model)| {
                resolved.physical_provider != provider || resolved.physical_model != model
            }) {
                return Err(CoreError::Config("native continuation route no longer matches its physical target".into()));
            }
            return Ok(resolved);
        }
    }
    loop {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let preferences = if native_target.is_some() {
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
        };
        let resolved = registry.resolve_route(scope, &request).await?;
        if native_target.is_some_and(|(provider, model)| {
            resolved.physical_provider != provider || resolved.physical_model != model
        }) {
            if let Some((router, selection)) = resolved.routed.as_ref() {
                router.settle(selection, None);
            }
            return Err(CoreError::Config("native continuation route no longer matches its physical target".into()));
        }
        let Some((router, selection)) = resolved.routed.as_ref() else {
            return Ok(resolved);
        };
        let mut reservation = Reservation {
            router: Arc::clone(router),
            selection: selection.clone(),
            handed_off: false,
        };
        let expected = preferences.iter().find(|preference| {
            preference.group == selection.preference.group && preference.model == selection.preference.model
        }).cloned();
        if native_target.is_some() && expected.as_ref() != Some(&selection.preference) {
            drop(reservation);
            return Ok(resolved);
        }
        let commit = session.commit_route_preference(
            Arc::clone(lease), expected, selection.clone(), Arc::clone(router),
        );
        reservation.handed_off = true;
        if commit.await? {
            return Ok(resolved);
        }
    }
}
