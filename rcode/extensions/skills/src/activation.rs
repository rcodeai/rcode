//! Explicit skill activation/revocation service (`SKL-API-01`, `SKC-API-04`, `SKC-API-05`).

use crate::errors::activation_denied_error;
use crate::state::{
    admit_direct, recheck_metadata_admission, scope_policy, SkillsShared,
};
use rcode_core::{CoreError, CoreResult, HookOutcome, Scope};
use rcode_protocol::{keys as protocol_keys, AgentId, SessionId};
use rcode_skills_contract::{
    hooks, keys as skill_keys, topics, SkillActivation, SkillActivationOrigin,
    SkillActivationService, SkillActivations, SkillFuture, SkillId, SkillMetadata,
    SkillOmissionReason, SkillRevokedEvent, SkillActivatedEvent, SkillActivateHookPayload,
};
use std::sync::Arc;

pub(crate) struct SkillsActivationService {
    shared: Arc<SkillsShared>,
}

impl SkillsActivationService {
    pub(crate) fn new(shared: Arc<SkillsShared>) -> Self {
        Self { shared }
    }

    fn identity(&self, scope: &Scope) -> CoreResult<(SessionId, AgentId)> {
        let session = scope
            .get_inherited(&protocol_keys::SESSION_META)
            .ok()
            .flatten()
            .ok_or_else(activation_denied_error)?;
        let agent = scope
            .get_inherited(&protocol_keys::AGENT_CONTEXT)
            .ok()
            .flatten()
            .ok_or_else(activation_denied_error)?;
        if session.session_id != agent.session_id {
            return Err(activation_denied_error());
        }
        Ok((session.session_id.clone(), agent.agent_id.clone()))
    }

    fn resolve_target(
        &self,
        scope: &Scope,
        id: &SkillId,
    ) -> CoreResult<(u64, SkillMetadata)> {
        admit_direct(&self.shared, scope, id).map_err(map_registry_error)
    }

    fn ensure_activations_map(&self, scope: &Scope) -> CoreResult<()> {
        if scope
            .get_local(&skill_keys::SKILLS_ACTIVATIONS)
            .map_err(map_registry_error)?
            .is_none()
        {
            scope.set_local(
                &skill_keys::SKILLS_ACTIVATIONS,
                Arc::new(SkillActivations::new()),
            );
        }
        Ok(())
    }

    async fn activate_inner(
        &self,
        scope: &Scope,
        id: &SkillId,
        origin: SkillActivationOrigin,
    ) -> CoreResult<SkillActivation> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let (session_id, agent_id) = self.identity(scope)?;
        let policy = scope_policy(scope).ok_or_else(activation_denied_error)?;
        let (generation, metadata) = self.resolve_target(scope, id)?;
        let mut payload = SkillActivateHookPayload {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            metadata: metadata.clone(),
            origin,
            deny_reason: None,
        };
        match scope
            .hooks()
            .trigger(&hooks::SKILLS_BEFORE_ACTIVATE, scope, &mut payload)
            .await
            .map_err(map_hook_error)?
        {
            HookOutcome::ShortCircuit => return Err(activation_denied_error()),
            HookOutcome::Continue => {}
        }
        let activation = {
            let _guard = self.shared.activation_lock.lock().await;
            if scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let (session_after, agent_after) = self.identity(scope)?;
            if session_after != session_id || agent_after != agent_id
                || scope_policy(scope).as_ref() != Some(&policy)
            {
                return Err(activation_denied_error());
            }
            let (generation_after, metadata_after) = self.resolve_target(scope, id)?;
            if generation_after != generation || metadata_after != metadata {
                return Err(activation_denied_error());
            }
            recheck_metadata_admission(&self.shared, scope, &metadata_after)
                .map_err(map_registry_error)?;
            let activation = SkillActivation {
                id: metadata_after.id.clone(),
                source_id: metadata_after.source.source_id.clone(),
                version: metadata_after.version.clone(),
                generation: generation_after,
                origin,
                activated_at_ms: now_ms(),
            };
            self.ensure_activations_map(scope)?;
            let updated = activation.clone();
            scope
                .update_local(&skill_keys::SKILLS_ACTIVATIONS, move |current| {
                    let next = (**current).with_activated(updated);
                    *current = Arc::new(next);
                })
                .map_err(map_registry_error)?
                .ok_or_else(activation_denied_error)?;
            activation
        };
        let event = SkillActivatedEvent {
            session_id,
            agent_id,
            activation: activation.clone(),
        };
        if let Err(error) = scope
            .event_bus()
            .publish(&topics::SKILLS_ACTIVATED, scope, "skills", None, event)
            .await
        {
            tracing::warn!(
                error = %error.diagnostic(),
                "failed to publish skills.activated event"
            );
        }
        Ok(activation)
    }

    async fn revoke_inner(
        &self,
        scope: &Scope,
        id: &SkillId,
        reason: SkillOmissionReason,
    ) -> CoreResult<Option<SkillActivation>> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let (session_id, agent_id) = self.identity(scope)?;
        let removed = {
            let _guard = self.shared.activation_lock.lock().await;
            if scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            if self.identity(scope)? != (session_id.clone(), agent_id) {
                return Err(activation_denied_error());
            }
            self.ensure_activations_map(scope)?;
            let target = id.clone();
            scope
                .update_local(&skill_keys::SKILLS_ACTIVATIONS, move |current| {
                    let removed = (**current).get(&target).cloned();
                    if removed.is_some() {
                        let next = (**current).without(&target);
                        *current = Arc::new(next);
                    }
                    removed
                })
                .map_err(map_registry_error)?
                .ok_or_else(activation_denied_error)?
        };
        let Some(activation) = removed else {
            return Ok(None);
        };
        let session_id = Some(session_id);
        let event = SkillRevokedEvent {
            session_id,
            source_id: Some(activation.source_id.clone()),
            skill_id: Some(id.clone()),
            reason,
        };
        if let Err(error) = scope
            .event_bus()
            .publish(&topics::SKILLS_REVOKED, scope, "skills", None, event)
            .await
        {
            tracing::warn!(
                error = %error.diagnostic(),
                "failed to publish skills.revoked event"
            );
        }
        Ok(Some(activation))
    }
}

fn map_registry_error(error: CoreError) -> CoreError {
    match error {
        CoreError::Cancelled => CoreError::Cancelled,
        _ => activation_denied_error(),
    }
}

fn map_hook_error(error: CoreError) -> CoreError {
    match error {
        CoreError::Cancelled => CoreError::Cancelled,
        _ => activation_denied_error(),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

impl SkillActivationService for SkillsActivationService {
    fn activate<'a>(
        &'a self,
        scope: &'a Scope,
        id: &'a SkillId,
        origin: SkillActivationOrigin,
    ) -> SkillFuture<'a, CoreResult<SkillActivation>> {
        Box::pin(async move { self.activate_inner(scope, id, origin).await })
    }

    fn revoke<'a>(
        &'a self,
        scope: &'a Scope,
        id: &'a SkillId,
        reason: SkillOmissionReason,
    ) -> SkillFuture<'a, CoreResult<Option<SkillActivation>>> {
        Box::pin(async move { self.revoke_inner(scope, id, reason).await })
    }
}
