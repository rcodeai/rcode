//! `PROTO-ACC-30` (`PROTO-API-03`, `CTR-EVT-02`): `ToolFileVisitedEvent` and `TOOL_FILE_VISITED`.

use rcode_core::DeliveryMode;
use rcode_protocol::{topics, AgentId, SessionId, ToolFileVisitedEvent, TurnId};
use std::path::PathBuf;

fn sample_event() -> ToolFileVisitedEvent {
    ToolFileVisitedEvent {
        session_id: SessionId::new("session-w06"),
        agent_id: AgentId::new("agent-w06"),
        turn_id: TurnId::new("turn-w06"),
        call_id: "call-w06".to_string(),
        path: PathBuf::from("/tmp/w06 dir/nested/./target.txt"),
    }
}

#[test]
fn w06_tool_file_visited_topic_is_broadcast_and_exact_name() {
    assert_eq!(topics::TOOL_FILE_VISITED.name(), "tool.file_visited");
    assert_eq!(topics::TOOL_FILE_VISITED.delivery(), DeliveryMode::Broadcast);
}

#[test]
fn w06_tool_file_visited_wire_shape_roundtrip_and_required_fields() {
    let event = sample_event();
    let value = serde_json::to_value(&event).expect("serialize event");
    let object = value.as_object().expect("event object");
    let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!["agent_id", "call_id", "path", "session_id", "turn_id"]);

    let roundtrip: ToolFileVisitedEvent =
        serde_json::from_value(value.clone()).expect("deserialize event");
    assert_eq!(roundtrip, event);

    for field in ["session_id", "agent_id", "turn_id", "call_id", "path"] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<ToolFileVisitedEvent>(missing).is_err(),
            "missing field {field} must be rejected"
        );
    }
}
