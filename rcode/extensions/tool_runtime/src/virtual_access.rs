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

const GENERIC_TARGET_GUIDANCE: &str = "Use prefix://nonempty-suffix.";
const CONFIG_TARGET_GUIDANCE: &str = "Use prefix://nonempty-suffix, for example config://groups/.";

/// Formats the two-line agent diagnostic for a malformed virtual target.
///
/// The first line names the invalid target and its defect. The second line gives safe recovery
/// guidance; for a `config` target it includes the displayable `config://groups/` example only
/// when the canonical root registry currently has a registered `config` provider.
///
/// Spec: TOOL-API-06, PROTO-API-04
pub(crate) fn malformed_target_message(scope: &Scope, target: &str) -> String {
    let config_provider = is_config_target(target) && config_provider_registered(scope);
    malformed_target_message_for(target, config_provider)
}

/// Builds a policy/tool error carrying [`malformed_target_message`].
///
/// Spec: TOOL-API-06, PROTO-API-04
pub(crate) fn malformed_target_error(scope: &Scope, target: &str) -> CoreError {
    policy::tool_error(malformed_target_message(scope, target))
}

fn malformed_target_message_for(target: &str, config_provider: bool) -> String {
    let guidance = if config_provider {
        CONFIG_TARGET_GUIDANCE
    } else {
        GENERIC_TARGET_GUIDANCE
    };
    format!(
        "invalid virtual target '{}': {}\n{}",
        escape_target(target),
        malformed_target_defect(target),
        guidance,
    )
}

fn malformed_target_defect(target: &str) -> &'static str {
    let Some((prefix, remainder)) = target.split_once(':') else {
        return "missing or invalid suffix";
    };
    if remainder.starts_with("//") {
        if valid_scheme_syntax(prefix) && !reserved_scheme(prefix) {
            "missing or invalid suffix"
        } else {
            "invalid or reserved scheme"
        }
    } else if remainder.starts_with(['/', '\\']) {
        "malformed virtual URI"
    } else {
        "missing or invalid suffix"
    }
}

fn valid_scheme_syntax(prefix: &str) -> bool {
    let mut bytes = prefix.bytes();
    prefix.len() > 1
        && bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
}

fn reserved_scheme(prefix: &str) -> bool {
    ["file", "http", "https", "ftp", "ftps", "ws", "wss", "ssh", "sftp", "data", "mailto"]
        .iter()
        .any(|reserved| prefix.eq_ignore_ascii_case(reserved))
}

fn is_config_target(target: &str) -> bool {
    target
        .split_once(':')
        .is_some_and(|(prefix, _)| prefix.eq_ignore_ascii_case("config"))
}

fn config_provider_registered(scope: &Scope) -> bool {
    scope
        .service::<CanonicalRegistry>()
        .and_then(|registry| registry.0.get("config"))
        .is_some()
}

fn escape_target(target: &str) -> String {
    if !target
        .chars()
        .any(|character| character.is_control() || matches!(character, '\u{2028}' | '\u{2029}'))
    {
        return target.to_string();
    }
    let mut escaped = String::with_capacity(target.len());
    for character in target.chars() {
        if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') {
            escaped.extend(character.escape_default());
        } else {
            escaped.push(character);
        }
    }
    escaped
}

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
    let target = match parse_virtual_target(path) {
        Ok(Some(target)) => target,
        Ok(None) => return Err(policy::tool_error("invalid virtual file target")),
        Err(_) => return Err(malformed_target_error(scope, path)),
    };
    let destination_target = destination.map(|value| match parse_virtual_target(value) {
        Ok(Some(target)) => Ok(target),
        Ok(None) => Err(policy::tool_error("invalid virtual file destination")),
        Err(_) => Err(malformed_target_error(scope, value)),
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
    let explicit = policy.virtual_files.action(path, action);
    let destination_explicit = destination.and_then(|value| policy.virtual_files.action(value, action));
    // Precheck explicit first-match rules for both endpoints before any provider default so an
    // explicit deny on either endpoint rejects without consulting a provider or asking.
    if explicit == Some(FileAction::Deny) || destination_explicit == Some(FileAction::Deny) {
        return Err(policy::tool_error("virtual file operation denied by virtual file policy"));
    }
    let request = VirtualFileRequest { agent: agent.clone(), turn: turn.clone(), intent: action, path: target.path.to_string() };
    let destination_request = destination_target.map(|target| VirtualFileRequest {
        agent: agent.clone(), turn: turn.clone(), intent: action, path: target.path.to_string(),
    });
    let authorized = AuthorizedVirtual { handle, request, destination: destination_request, scope: scope.clone() };
    let decision = resolve_endpoint(&authorized, &authorized.request, explicit).await?;
    if decision == FileAction::Deny {
        return Err(policy::tool_error("virtual file operation denied by virtual file policy"));
    }
    let destination_decision = match (&authorized.destination, destination_explicit) {
        (Some(request), explicit) => Some(resolve_endpoint(&authorized, request, explicit).await?),
        (None, _) => None,
    };
    if destination_decision == Some(FileAction::Deny) {
        return Err(policy::tool_error("virtual file operation denied by virtual file policy"));
    }
    if decision == FileAction::Ask || destination_decision == Some(FileAction::Ask) {
        authorized.revalidate()?;
        let broker = scope.service::<ApprovalBroker>().ok_or_else(|| policy::tool_error("virtual file operation approval unavailable: no approval broker is available"))?;
        let operation = ApprovalOperation::VirtualFile { action, path: path.to_string(), destination: destination.map(str::to_string) };
        let description = description.filter(|value| !value.trim().is_empty()).unwrap_or("Access virtual file");
        let pending = broker.request(agent.session_id, agent.agent_id, turn.turn_id, call_id.to_string(), description, operation);
        let decision = tokio::select! {
            decision = pending => decision,
            _ = authorized.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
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

/// Resolves one endpoint's tri-state decision (`TOOL-API-06`, `PROTO-API-04`).
///
/// Explicit first-match `allow`/`deny`/`ask` always wins and never calls the provider. Only an
/// unmatched endpoint calls the pinned provider's `default_action` with the trusted request;
/// cancellation and trusted caller identity are rechecked across the await.
async fn resolve_endpoint(
    authorized: &AuthorizedVirtual,
    request: &VirtualFileRequest,
    explicit: Option<FileAction>,
) -> CoreResult<FileAction> {
    let decision = match explicit {
        Some(action) => action,
        None => {
            authorized.revalidate()?;
            let provider = authorized.handle.provider();
            tokio::select! {
                decision = provider.default_action(request) => decision,
                _ = authorized.scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            }
        }
    };
    authorized.revalidate()?;
    Ok(decision)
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

#[cfg(test)]
mod tests {
    use super::malformed_target_message_for;

    #[test]
    fn malformed_config_target_uses_registered_config_example() {
        assert_eq!(
            malformed_target_message_for("config://", true),
            "invalid virtual target 'config://': missing or invalid suffix\nUse prefix://nonempty-suffix, for example config://groups/."
        );
        assert_eq!(
            malformed_target_message_for("config://", false),
            "invalid virtual target 'config://': missing or invalid suffix\nUse prefix://nonempty-suffix."
        );
    }

    #[test]
    fn malformed_reserved_scheme_reports_defect_and_generic_guidance() {
        assert_eq!(
            malformed_target_message_for("file://target", false),
            "invalid virtual target 'file://target': invalid or reserved scheme\nUse prefix://nonempty-suffix."
        );
    }

    #[test]
    fn malformed_target_escaping_keeps_diagnostic_two_lines() {
        let message = malformed_target_message_for("mem:/bad\nsuffix", false);
        assert_eq!(
            message,
            "invalid virtual target 'mem:/bad\\nsuffix': malformed virtual URI\nUse prefix://nonempty-suffix."
        );
        assert_eq!(message.lines().count(), 2);
    }
}
