//! Captured virtual provider authorization and pinned forwarding chains
//! (`TOOL-API-06`, `PROTO-API-04`).

use crate::policy;
use rcode_core::{CoreError, Scope};
use rcode_protocol::VirtualFileRegistry;
use std::sync::Arc;

mod routing;

pub(crate) use routing::{
    authorize_read_route, authorize_route, authorize_virtual_move, RouteChain,
};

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
