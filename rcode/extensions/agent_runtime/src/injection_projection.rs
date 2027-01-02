//! Provider-facing projection of canonical turn-injection and report notice messages.
//!
//! The canonical conversation history keeps runtime-authored user/system injection messages in
//! their original role with `extra["turn_injection"] = {"id", "source_id"}` provenance. Mandatory
//! background reports are canonical marked system injections as well, and older report rows are
//! identified positionally by their validated report provenance before private extras are
//! stripped. Providers that advertise `positional_system_injection() == true` consume those
//! messages in place. Unsupported adapters receive a provider-facing copy whose canonical system
//! injections become labelled user notices at the same positions; the canonical history and
//! native continuation prefix remain unchanged.
//!
//! Spec: PROTO-API-05, AGT-API-04

use rcode_protocol::{
    strip_bgtask_extra, DialogMessage, LlmProvider, LlmRequest, Role, BGTASK_REPORT_KEY,
};
use serde_json::Value;

/// Reserved `DialogMessage.extra` key carrying canonical injection provenance.
///
/// Shape: `{"id": <string>, "source_id": <string>}`. The marker is never serialized to any
/// provider wire format.
pub(crate) const TURN_INJECTION_KEY: &str = "turn_injection";
/// Canonical injection source label for mandatory background report notices.
pub(crate) const BACKGROUND_REPORT_SOURCE_ID: &str = "background_task";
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
///
/// Unmarked background report rows are still recognized positionally by their validated report
/// provenance; callers classify them before private background extras are stripped.
pub(crate) fn canonical_system_injection(message: &DialogMessage) -> Option<TurnInjectionMarker<'_>> {
    if message.role != Role::System
        || !message.tool_calls.is_empty()
        || message.tool_call_id.is_some()
    {
        return None;
    }
    if let Some(marker) = marker(message) {
        return Some(marker);
    }
    if !message.extra.contains_key(BGTASK_REPORT_KEY) {
        return None;
    }
    let _ = message.bg_task_report()?;
    let task_id = message
        .extra
        .get(BGTASK_REPORT_KEY)?
        .get("task_id")?
        .as_str()?;
    Some(TurnInjectionMarker {
        id: task_id,
        source_id: BACKGROUND_REPORT_SOURCE_ID,
    })
}

/// Projects canonical system injections for one resolved provider candidate.
///
/// This mutates only the provider-facing copy. Canonical system injections (ordinary live
/// injections and marked background report rows) are identified and converted to labelled user
/// notices at the same positions before private background-task extras are stripped from the
/// copy. Message count, order, tool fields, canonical user injections, unmarked system/mailbox
/// messages, assistant messages, and tool results are preserved. Positional providers keep
/// canonical system messages unchanged while still losing private extras.
pub(crate) fn project(provider: &dyn LlmProvider, request: &mut LlmRequest) {
    let positional = provider.positional_system_injection();
    for message in &mut request.messages {
        let has_images = message
            .extra
            .contains_key(rcode_protocol::IMAGE_ATTACHMENTS_KEY);
        if positional && !has_images {
            continue;
        }
        let Some(marker) = canonical_system_injection(message) else {
            continue;
        };
        let id = marker.id.to_string();
        let source_id = marker.source_id.to_string();
        let notice = labelled_system_notice(&id, &source_id, &message.content);
        if !message.extra.contains_key(TURN_INJECTION_KEY) {
            let mut canonical_marker = serde_json::Map::new();
            canonical_marker.insert("id".to_string(), Value::String(id));
            canonical_marker.insert("source_id".to_string(), Value::String(source_id));
            message.extra.insert(
                TURN_INJECTION_KEY.to_string(),
                Value::Object(canonical_marker),
            );
        }
        message.role = Role::User;
        message.content = notice;
        message.extra.insert(
            TURN_INJECTION_PROJECTED_KEY.to_string(),
            Value::String(TURN_INJECTION_PROJECTED_SYSTEM.to_string()),
        );
    }
    strip_bgtask_extra(&mut request.extra);
    for message in &mut request.messages {
        strip_bgtask_extra(&mut message.extra);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{CoreError, CoreResult, Scope};
    use rcode_protocol::{
        AgentId, BgTaskId, BgTaskOrigin, BgTaskPolicy, BgTaskReport, BgTaskStatus, LlmEventStream,
        LlmResponse, SessionId, ToolCallRequest, ToolCallResult, TurnId, BGTASK_RECORD_VERSION,
        BGTASK_REPORT_KEY,
    };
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
            native_tool_appends: Vec::new(),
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
                &rcode_protocol::ToolCallResult { call_id: "call".to_string(),
                name: "tool".to_string(),
                output: content.to_string(),
                is_error: false, truncated: false, images: Vec::new(),  },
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

    #[test]
    fn injection_projection_strips_bgtask_private_extras_and_preserves_visible_text() {
        use rcode_protocol::{BGTASK_KEY, BGTASK_REPORT_KEY};
        let mut report = DialogMessage::system("visible report body", 1);
        report
            .extra
            .insert(BGTASK_REPORT_KEY.to_string(), json!({"status": "succeeded"}));
        report
            .extra
            .insert("report_sibling".to_string(), json!("kept"));
        let mut ack = DialogMessage::tool_result(
            &rcode_protocol::ToolCallResult { call_id: "call".to_string(),
            name: "tool".to_string(),
            output: "visible ack body".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            2,
        );
        ack.extra
            .insert(BGTASK_KEY.to_string(), json!({"task_id": "job-1"}));
        let mut request = request(vec![report, ack]);
        request
            .extra
            .insert(BGTASK_REPORT_KEY.to_string(), json!({"private": true}));

        for positional in [false, true] {
            let provider = CapabilityProvider { positional };
            let mut request = request.clone();
            project(&provider, &mut request);
            assert!(!request.extra.contains_key(BGTASK_REPORT_KEY));
            assert!(!request.messages[0].extra.contains_key(BGTASK_REPORT_KEY));
            assert!(!request.messages[1].extra.contains_key(BGTASK_KEY));
            assert_eq!(request.messages[0].content, "visible report body");
            assert_eq!(request.messages[1].content, "visible ack body");
            assert_eq!(
                request.messages[0].extra.get("report_sibling"),
                Some(&json!("kept"))
            );
        }
    }

    fn report_message() -> DialogMessage {
        let session = SessionId::new("session-report");
        let agent = AgentId::new("session-report.agent-0");
        let report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-projection"),
            description: "run lookup".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin: BgTaskOrigin {
                session_id: session,
                agent_id: agent,
                turn_id: TurnId::new("turn-1"),
                execution_id: "exec-1".to_string(),
                call_id: "call-1".to_string(),
                tool_name: "lookup".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
            request: ToolCallRequest {
                id: "call-1".to_string(),
                name: "lookup".to_string(),
                arguments: serde_json::Map::new(),
            },
            result: Some(ToolCallResult { call_id: "call-1".to_string(),
            name: "lookup".to_string(),
            output: "done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(4),
        };
        crate::background_store::report_message(&report).expect("report message")
    }

    #[test]
    fn injection_projection_positions_report_notice_before_private_extra_strip() {
        let report = report_message();
        assert!(report.extra.contains_key(BGTASK_REPORT_KEY));
        let mut canonical = request(vec![
            DialogMessage::user("hello", 1),
            report.clone(),
        ]);
        canonical
            .extra
            .insert(BGTASK_REPORT_KEY.to_string(), json!({"private": true}));

        let positional = CapabilityProvider { positional: true };
        let mut positional_request = canonical.clone();
        project(&positional, &mut positional_request);
        assert_eq!(positional_request.messages[1].role, Role::System);
        assert_eq!(positional_request.messages[1].content, report.content);
        assert!(!positional_request.messages[1].extra.contains_key(BGTASK_REPORT_KEY));
        assert!(!positional_request.extra.contains_key(BGTASK_REPORT_KEY));
        assert_eq!(
            positional_request.messages[1].extra.get(TURN_INJECTION_KEY),
            report.extra.get(TURN_INJECTION_KEY)
        );

        let unsupported = CapabilityProvider { positional: false };
        let mut projected = canonical.clone();
        project(&unsupported, &mut projected);
        assert_eq!(projected.messages.len(), canonical.messages.len());
        assert_eq!(projected.messages[1].role, Role::User);
        assert_eq!(
            projected.messages[1].content,
            format!(
                "[Turn injection job-projection from background_task]\n{}",
                report.content
            )
        );
        assert!(!projected.messages[1].extra.contains_key(BGTASK_REPORT_KEY));
        assert!(!projected.extra.contains_key(BGTASK_REPORT_KEY));
        assert_eq!(
            projected.messages[1].extra.get(TURN_INJECTION_PROJECTED_KEY),
            Some(&json!("system"))
        );

        let mut unmarked = report.clone();
        unmarked.extra.remove(TURN_INJECTION_KEY);
        let mut unmarked_request = request(vec![DialogMessage::user("hello", 1), unmarked]);
        project(&unsupported, &mut unmarked_request);
        assert_eq!(unmarked_request.messages[1].role, Role::User);
        assert_eq!(
            unmarked_request.messages[1].content,
            format!(
                "[Turn injection job-projection from background_task]\n{}",
                report.content
            )
        );
        assert!(!unmarked_request.messages[1].extra.contains_key(BGTASK_REPORT_KEY));
        assert_eq!(
            unmarked_request.messages[1].extra.get(TURN_INJECTION_KEY),
            Some(&json!({"id": "job-projection", "source_id": "background_task"}))
        );

        let canonical_prefix = rcode_protocol::native_continuation_prefix_bytes(
            &canonical,
            canonical.messages.len(),
        )
        .expect("canonical prefix");
        let projected_prefix = rcode_protocol::native_continuation_prefix_bytes(
            &projected,
            projected.messages.len(),
        )
        .expect("projected prefix");
        assert_eq!(
            canonical_prefix, projected_prefix,
            "projected report notice must canonicalize to the marked system report"
        );
    }

    #[test]
    fn background_report_with_images_projects_to_user_even_for_positional_providers() {
        let positional = CapabilityProvider { positional: true };
        let origin = BgTaskOrigin {
            session_id: SessionId::new("session-img"),
            agent_id: AgentId::new("agent-img"),
            turn_id: TurnId::new("turn-img"),
            execution_id: "exec-img".to_string(),
            parent_execution_id: None,
            is_root: true,
            call_id: "call-img".to_string(),
            tool_name: "mcp_screenshot".to_string(),
        };
        let report_data = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-img"),
            description: "capture screenshot".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status: BgTaskStatus::Succeeded,
            origin,
            request: ToolCallRequest {
                id: "call-img".to_string(),
                name: "mcp_screenshot".to_string(),
                arguments: Default::default(),
            },
            result: Some(ToolCallResult {
                call_id: "call-img".to_string(),
                name: "mcp_screenshot".to_string(),
                output: "[image]".to_string(),
                is_error: false,
                truncated: false,
                images: vec![rcode_protocol::ImageAttachment {
                    mime_type: "image/png".to_string(),
                    data_base64: "YWJj".to_string(),
                }],
            }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(12),
        };
        let report_msg = crate::background_store::report_message(&report_data)
            .expect("report_message attaches images");
        assert!(report_msg
            .extra
            .contains_key(rcode_protocol::IMAGE_ATTACHMENTS_KEY));

        let mut req = request(vec![DialogMessage::user("hello", 1), report_msg]);
        project(&positional, &mut req);
        assert_eq!(req.messages[1].role, Role::User);
        assert!(req.messages[1]
            .extra
            .contains_key(rcode_protocol::IMAGE_ATTACHMENTS_KEY));
        assert!(!req.messages[1].extra.contains_key(BGTASK_REPORT_KEY));
    }
}
