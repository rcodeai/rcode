//! Captured virtual provider authorization (`TOOL-API-06`, `PROTO-API-04`).

use crate::{events, policy};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    parse_virtual_target, ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalUnavailable,
    FileAction, FileOperation, VirtualFileProviderHandle, VirtualFileRegistry, VirtualFileRequest,
    WorkspacePolicy,
};
use std::sync::Arc;

pub(crate) struct CanonicalRegistry(pub(crate) Arc<VirtualFileRegistry>);

pub(crate) struct AuthorizedVirtual {
    pub(crate) handle: VirtualFileProviderHandle,
    pub(crate) request: VirtualFileRequest,
    pub(crate) destination: Option<VirtualFileRequest>,
    scope: Scope,
}

impl AuthorizedVirtual {
    pub(crate) fn revalidate(&self) -> CoreResult<()> {
        if self.scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let agent = events::require_agent_context(&self.scope)?;
        let turn = events::require_turn_state(&self.scope)?;
        if agent.session_id != self.request.agent.session_id
            || agent.agent_id != self.request.agent.agent_id
            || turn.session_id != self.request.turn.session_id
            || turn.agent_id != self.request.turn.agent_id
            || turn.turn_id != self.request.turn.turn_id
        {
            return Err(policy::tool_error("virtual file operation caller identity changed"));
        }
        Ok(())
    }
}

pub(crate) async fn authorize(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &str,
    destination: Option<&str>,
    call_id: &str,
    description: Option<&str>,
) -> CoreResult<AuthorizedVirtual> {
    authorize_inner(scope, policy, action, path, destination, call_id, description, None).await
}

pub(crate) async fn authorize_with_handle(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &str,
    destination: Option<&str>,
    call_id: &str,
    description: Option<&str>,
    handle: VirtualFileProviderHandle,
    pinned_prefix: &str,
) -> CoreResult<AuthorizedVirtual> {
    authorize_inner(
        scope, policy, action, path, destination, call_id, description,
        Some((handle, pinned_prefix)),
    ).await
}

async fn authorize_inner(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &str,
    destination: Option<&str>,
    call_id: &str,
    description: Option<&str>,
    pinned: Option<(VirtualFileProviderHandle, &str)>,
) -> CoreResult<AuthorizedVirtual> {
    let target = parse_virtual_target(path)?.ok_or_else(|| policy::tool_error("invalid virtual file target"))?;
    let destination_target = destination.map(|value| {
        parse_virtual_target(value)?.ok_or_else(|| policy::tool_error("invalid virtual file destination"))
    }).transpose()?;
    if destination_target.as_ref().is_some_and(|other| !target.prefix.eq_ignore_ascii_case(other.prefix)) {
        return Err(policy::tool_error("virtual file moves require the same prefix"));
    }
    let agent = events::require_agent_context(scope)?;
    let turn = events::require_turn_state(scope)?;
    if agent.session_id != turn.session_id || agent.agent_id != turn.agent_id {
        return Err(policy::tool_error("virtual file operation caller identity is inconsistent"));
    }
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let handle = match pinned {
        Some((handle, prefix)) if target.prefix.eq_ignore_ascii_case(prefix) => handle,
        Some(_) => return Err(policy::tool_error("virtual file provider prefix changed")),
        None => {
            let registry = scope.require_service::<CanonicalRegistry>()?;
            registry.0.get(target.prefix).ok_or_else(|| policy::tool_error("virtual file provider is not registered"))?
        }
    };
    let decision = policy.virtual_files.action(path, action);
    let destination_decision = destination.map(|value| policy.virtual_files.action(value, action));
    if decision == FileAction::Deny || destination_decision == Some(FileAction::Deny) {
        return Err(policy::tool_error("virtual file operation denied by virtual file policy"));
    }
    let request = VirtualFileRequest { agent: agent.clone(), turn: turn.clone(), intent: action, path: target.path.to_string() };
    let destination_request = destination_target.map(|target| VirtualFileRequest {
        agent: agent.clone(), turn: turn.clone(), intent: action, path: target.path.to_string(),
    });
    let authorized = AuthorizedVirtual { handle, request, destination: destination_request, scope: scope.clone() };
    if decision == FileAction::Ask || destination_decision == Some(FileAction::Ask) {
        let broker = scope.service::<ApprovalBroker>().ok_or_else(|| policy::tool_error("virtual file operation approval unavailable: no approval broker is available"))?;
        let operation = ApprovalOperation::VirtualFile { action, path: path.to_string(), destination: destination.map(str::to_string) };
        let description = description.filter(|value| !value.trim().is_empty()).unwrap_or("Access virtual file");
        let pending = broker.request(agent.session_id, agent.agent_id, turn.turn_id, call_id.to_string(), description, operation);
        let decision = tokio::select! {
            decision = pending => decision,
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
        };
        match decision {
            ApprovalDecision::Allow => {},
            ApprovalDecision::Deny(advice) => return Err(policy::tool_error(match advice {
                Some(advice) => format!("User denied. What to do instead:\n{advice}"),
                None => "User explicitly denied this virtual file operation.".to_string(),
            })),
            ApprovalDecision::Unavailable(cause) => return Err(policy::tool_error(format!("virtual file operation approval unavailable: {}", unavailable_reason(cause)))),
        }
    }
    authorized.revalidate()?;
    Ok(authorized)
}

fn unavailable_reason(cause: ApprovalUnavailable) -> &'static str {
    match cause {
        ApprovalUnavailable::NoResponder => "no approval responder is subscribed",
        ApprovalUnavailable::Disconnected => "the approval responder disconnected",
        ApprovalUnavailable::Unsubscribed => "the approval responder unsubscribed",
        ApprovalUnavailable::SessionClosed => "the approval session was closed",
        ApprovalUnavailable::Shutdown => "the approval broker shut down",
        ApprovalUnavailable::DeliveryFailed => "approval delivery failed",
    }
}
