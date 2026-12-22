//! Attach-time materialization of unresolved background outcomes from hydrated history.
//!
//! Attaching a stored session without submitting a turn still exposes durable history, so any
//! background acknowledgement whose terminal report never committed must become one durable
//! `OutcomeUnknown` report for the root agent and every authorized registered descendant. Each
//! report is delivered through the shared mandatory report path under that owner's authenticated
//! agent context; recovered unknown outcomes never schedule an autonomous wake.
//!
//! Spec: AGT-API-04, AGT-API-05, AGT-API-07, PROTO-API-01, PROTO-API-06

use crate::runtime::{RuntimeCore, SessionHandle};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, AgentContextState, AgentId, ChildConversation, SessionLease,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Materializes unresolved background outcomes for the root owner and registered descendants.
///
/// `descendants` must already be the registered descendants authorized for this session root
/// (direct and nested chains reaching the root, with ambiguous registrations excluded). Nested
/// scopes are constructed parent-before-child so every child owner carries its exact parent link
/// and depth.
///
/// Spec: AGT-API-04, AGT-API-05, PROTO-API-06
pub(crate) async fn materialize_unresolved(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    lease: &Arc<dyn SessionLease>,
    descendants: Vec<ChildConversation>,
) -> CoreResult<()> {
    let root_context = handle
        .agent_scope
        .get_local(&keys::AGENT_CONTEXT)?
        .ok_or_else(|| CoreError::Config("session root agent context is missing".to_string()))?;
    if root_context.session_id != handle.session_id
        || root_context.agent_id != handle.agent_id
        || root_context.parent_agent_id.is_some()
        || root_context.depth != 0
    {
        return Err(CoreError::Config(
            "session root agent context is invalid".to_string(),
        ));
    }

    // This temporary scope tree carries the shared settlement registry used by the mandatory
    // report path. It is dropped with the attach operation and never retained by the idle handle.
    let recovery_root = handle.agent_scope.fork();
    crate::settlement::install_root_state(
        &recovery_root,
        Some(Arc::clone(&handle.tool_presentations)),
        Some(Arc::clone(&handle.background)),
    )?;
    recover_owner(runtime, handle, &recovery_root, lease, &handle.agent_id).await?;

    if descendants.is_empty() {
        return Ok(());
    }

    let mut by_child: HashMap<AgentId, ChildConversation> =
        HashMap::with_capacity(descendants.len());
    for registration in descendants {
        by_child.insert(registration.child_agent_id.clone(), registration);
    }
    let mut ordered: Vec<(u32, ChildConversation)> = by_child
        .values()
        .filter_map(|registration| {
            let depth = descendant_depth(
                &registration.child_agent_id,
                &handle.agent_id,
                &by_child,
            )?;
            (depth > 0).then(|| (depth, registration.clone()))
        })
        .collect();
    ordered.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| left.1.child_agent_id.0.cmp(&right.1.child_agent_id.0))
    });

    let mut scopes: HashMap<AgentId, Scope> = HashMap::new();
    scopes.insert(handle.agent_id.clone(), recovery_root);
    for (depth, registration) in ordered {
        let Some(parent_scope) = scopes.get(&registration.parent_agent_id).cloned() else {
            tracing::warn!(
                agent = %registration.child_agent_id.0,
                "skipped attach report recovery for a descendant without an authorized parent"
            );
            continue;
        };
        let child_scope = parent_scope.fork();
        child_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: handle.session_id.clone(),
                agent_id: registration.child_agent_id.clone(),
                parent_agent_id: Some(registration.parent_agent_id.clone()),
                depth,
                context_mode: registration.context_mode.clone(),
                allowed_tools: None,
                role: registration.role.clone(),
            },
        );
        recover_owner(
            runtime,
            handle,
            &child_scope,
            lease,
            &registration.child_agent_id,
        )
        .await?;
        scopes.insert(registration.child_agent_id.clone(), child_scope);
    }
    Ok(())
}

async fn recover_owner(
    runtime: &Arc<RuntimeCore>,
    handle: &Arc<SessionHandle>,
    scope: &Scope,
    lease: &Arc<dyn SessionLease>,
    agent_id: &AgentId,
) -> CoreResult<()> {
    handle
        .background
        .persistence
        .recover_unresolved_for_owner(
            Arc::clone(runtime),
            Arc::clone(handle),
            scope,
            lease,
            &handle.session_id,
            agent_id,
        )
        .await
        .map(|_| ())
}

fn descendant_depth(
    agent_id: &AgentId,
    root_agent_id: &AgentId,
    by_child: &HashMap<AgentId, ChildConversation>,
) -> Option<u32> {
    let mut depth = 0u32;
    let mut current = agent_id.clone();
    let mut visited = HashSet::new();
    loop {
        if &current == root_agent_id {
            return Some(depth);
        }
        if !visited.insert(current.clone()) {
            return None;
        }
        let registration = by_child.get(&current)?;
        depth = depth.checked_add(1)?;
        current = registration.parent_agent_id.clone();
    }
}
