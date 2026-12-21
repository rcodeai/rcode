//! Provider-facing projection of canonical turn-injection messages.
//!
//! The canonical conversation history keeps runtime-authored user/system injection messages in
//! their original role with `extra["turn_injection"] = {"id", "source_id"}` provenance. Providers
//! that advertise `positional_system_injection() == true` consume those messages in place.
//! Unsupported adapters receive a provider-facing copy whose canonical system injections are
//! labelled user notices at the same positions; the canonical history and native continuation
//! prefix remain unchanged.
//!
//! Spec: PROTO-API-05, AGT-API-04

use rcode_protocol::{DialogMessage, LlmProvider, LlmRequest, Role};
use serde_json::Value;

/// Reserved `DialogMessage.extra` key carrying canonical injection provenance.
///
/// Shape: `{"id": <string>, "source_id": <string>}`. The marker is never serialized to any
/// provider wire format.
pub(crate) const TURN_INJECTION_KEY: &str = "turn_injection";
/// Internal provider-facing key set only by `project`; never persisted or sent on any wire.
pub(crate) const TURN_INJECTION_PROJECTED_KEY: &str = "turn_injection_projected";
/// The only value of `TURN_INJECTION_PROJECTED_KEY`.
pub(crate) const TURN_INJECTION_PROJECTED_SYSTEM: &str = "system";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TurnInjectionMarker<'a> {
    pub(crate) id: &'a str,
    pub(crate) source_id: &'a str,
}

/// Parses a well-formed canonical turn-injection marker.
pub(crate) fn marker(message: &DialogMessage) -> Option<TurnInjectionMarker<'_>> {
    let object = match message.extra.get(TURN_INJECTION_KEY) {
        Some(Value::Object(object)) => object,
        _ => return None,
    };
    if object.len() != 2 {
        return None;
    }
    let id = object.get("id")?.as_str()?;
    let source_id = object.get("source_id")?.as_str()?;
    Some(TurnInjectionMarker { id, source_id })
}

/// Builds the labelled user notice used when a system injection cannot be preserved in place.
pub(crate) fn labelled_system_notice(id: &str, source_id: &str, content: &str) -> String {
    format!("[Turn injection {id} from {source_id}]\n{content}")
}

/// Returns the canonical system-injection content for a message, if it is an authored injection
/// with intact role shape (no synthetic tool fields).
pub(crate) fn canonical_system_injection(message: &DialogMessage) -> Option<TurnInjectionMarker<'_>> {
    if message.role != Role::System
        || !message.tool_calls.is_empty()
        || message.tool_call_id.is_some()
    {
        return None;
    }
    marker(message)
}

/// Projects canonical system injections for one resolved provider candidate.
///
/// This mutates only the provider-facing copy. Message count, order, tool fields, canonical user
/// injections, unmarked system/mailbox messages, assistant messages, and tool results are
/// preserved. Positional providers keep canonical system messages unchanged.
pub(crate) fn project(provider: &dyn LlmProvider, request: &mut LlmRequest) {
    if provider.positional_system_injection() {
        return;
    }
    for message in &mut request.messages {
        let Some(marker) = canonical_system_injection(message) else {
            continue;
        };
        let notice = labelled_system_notice(marker.id, marker.source_id, &message.content);
        message.role = Role::User;
        message.content = notice;
        message.extra.insert(
            TURN_INJECTION_PROJECTED_KEY.to_string(),
            Value::String(TURN_INJECTION_PROJECTED_SYSTEM.to_string()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{CoreError, CoreResult, Scope};
    use rcode_protocol::{LlmEventStream, LlmResponse};
    use serde_json::json;

    struct CapabilityProvider {
        positional: bool,
    }

    #[async_trait::async_trait]
    impl LlmProvider for CapabilityProvider {
        fn id(&self) -> &str {
            "test-provider"
        }

        fn positional_system_injection(&self) -> bool {
            self.positional
        }

        async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
            Err(CoreError::Config(
                "test provider cannot complete".to_string(),
            ))
        }

        async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
            Err(CoreError::Config(
                "test provider cannot stream".to_string(),
            ))
        }
    }

    fn request(messages: Vec<DialogMessage>) -> LlmRequest {
        LlmRequest {
            provider: "test-provider".to_string(),
            model: "model".to_string(),
            system_prompt: Some("base".to_string()),
            messages,
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            timeout_ms: None,
            streaming_timeout_ms: None,
            max_retries: None,
            thinking_level: None,
            extra: serde_json::Map::new(),
        }
    }

    fn marked(role: Role, content: &str, id: &str, source_id: &str) -> DialogMessage {
        let mut message = match role {
            Role::System => DialogMessage::system(content, 1),
            Role::User => DialogMessage::user(content, 1),
            Role::Assistant => DialogMessage::assistant(content, Vec::new(), 1),
            Role::Tool => DialogMessage::tool_result(
                &rcode_protocol::ToolCallResult {
                    call_id: "call".to_string(),
                    name: "tool".to_string(),
                    output: content.to_string(),
                    is_error: false,
                    truncated: false,
                },
                1,
            ),
        };
        message.extra.insert(
            TURN_INJECTION_KEY.to_string(),
            json!({"id": id, "source_id": source_id}),
        );
        message
    }

    #[test]
    fn injection_projection_projects_marked_system_in_place_for_unsupported_provider() {
        let provider = CapabilityProvider { positional: false };
        let mut request = request(vec![
            DialogMessage::user("hello", 1),
            marked(Role::System, "system injection body", "inj-1", "cli"),
            marked(Role::User, "user injection body", "inj-2", "rpc"),
            DialogMessage::assistant("reply", Vec::new(), 2),
        ]);
        let original_user_injection = request.messages[2].clone();

        project(&provider, &mut request);

        assert_eq!(request.messages.len(), 4);
        assert_eq!(request.messages[0], DialogMessage::user("hello", 1));
        assert_eq!(request.messages[1].role, Role::User);
        assert_eq!(
            request.messages[1].content,
            "[Turn injection inj-1 from cli]\nsystem injection body"
        );
        assert_eq!(
            request.messages[1].extra.get(TURN_INJECTION_KEY),
            Some(&json!({"id": "inj-1", "source_id": "cli"}))
        );
        assert_eq!(
            request.messages[1].extra.get(TURN_INJECTION_PROJECTED_KEY),
            Some(&json!(TURN_INJECTION_PROJECTED_SYSTEM))
        );
        assert_eq!(request.messages[2], original_user_injection);
        assert_eq!(request.messages[3], DialogMessage::assistant("reply", Vec::new(), 2));
    }

    #[test]
    fn injection_projection_preserves_positional_system_and_role_integrity() {
        let provider = CapabilityProvider { positional: true };
        let mut positional_request = request(vec![
            marked(Role::System, "positional", "inj-1", "cli"),
            marked(Role::User, "user", "inj-2", "cli"),
        ]);
        let before = positional_request.messages.clone();
        project(&provider, &mut positional_request);
        assert_eq!(positional_request.messages, before);

        let unsupported = CapabilityProvider { positional: false };
        let malformed_marker = {
            let mut message = DialogMessage::system("malformed", 1);
            message
                .extra
                .insert(TURN_INJECTION_KEY.to_string(), json!({"id": "only-id"}));
            message
        };
        let interior_key_marker = {
            let mut message = DialogMessage::system("extra-key", 1);
            message.extra.insert(
                TURN_INJECTION_KEY.to_string(),
                json!({"id": "inj", "source_id": "src", "role": "system"}),
            );
            message
        };
        let assistant_marker = marked(Role::Assistant, "assistant", "inj-3", "cli");
        let tool_marker = marked(Role::Tool, "tool output", "inj-4", "cli");
        let system_with_tools = {
            let mut message = DialogMessage::system("with tools", 1);
            message.extra.insert(
                TURN_INJECTION_KEY.to_string(),
                json!({"id": "inj-5", "source_id": "cli"}),
            );
            message.tool_calls = vec![rcode_protocol::ToolCallRequest {
                id: "call".to_string(),
                name: "tool".to_string(),
                arguments: serde_json::Map::new(),
            }];
            message
        };
        let original = vec![
            malformed_marker.clone(),
            interior_key_marker.clone(),
            assistant_marker.clone(),
            tool_marker.clone(),
            system_with_tools.clone(),
            DialogMessage::system("unmarked system", 1),
        ];
        let mut integrity_request = request(original.clone());
        project(&unsupported, &mut integrity_request);
        assert_eq!(integrity_request.messages, original);
    }
}
