//! Focused `PROTO-API-13` tool-presentation projection, handle, metadata, and paging tests.
//!
//! CTR-INV-07: every test builds local in-memory values and shares no global state.

use rcode_protocol::*;
use serde_json::{json, Map, Value};
use std::collections::HashSet;
use std::num::NonZeroU16;
use std::sync::{Arc, Mutex};

fn tool_call(id: &str, name: &str) -> ToolCallRequest {
    ToolCallRequest {
        id: id.to_string(),
        name: name.to_string(),
        arguments: Map::new(),
    }
}

fn result_for(
    call_id: &str,
    name: &str,
    output: &str,
    is_error: bool,
    truncated: bool,
) -> ToolCallResult {
    ToolCallResult {
        call_id: call_id.to_string(),
        name: name.to_string(),
        output: output.to_string(),
        is_error,
        truncated,
        images: Vec::new(),
    }
}

fn session_id() -> SessionId {
    SessionId::new("session-presentation")
}

fn running_root(call: &ToolCallRequest, execution_id: &str) -> ToolPresentation {
    ToolPresentation::running(
        session_id(),
        AgentId::new("agent-root"),
        TurnId::new("turn-1"),
        execution_id.to_string(),
        None,
        true,
        call,
    )
}

fn finished_root(call_id: &str, name: &str, execution_id: &str, content: &str) -> ToolPresentation {
    let call = tool_call(call_id, name);
    let mut presentation = running_root(&call, execution_id);
    presentation.status = ToolPresentationStatus::Succeeded;
    presentation.revision = 1;
    presentation.content = Some(content.to_string());
    presentation
}

#[test]
fn tool_presentation_dto_roundtrips_all_modes_statuses_and_references() {
    assert_eq!(TOOL_PRESENTATION_KEY, "tool_presentation");

    for (mode, wire) in [
        (ToolPresentationMode::Inline, "inline"),
        (ToolPresentationMode::Collapsible, "collapsible"),
        (ToolPresentationMode::Stream, "stream"),
        (ToolPresentationMode::Reference, "reference"),
    ] {
        assert_eq!(serde_json::to_value(mode).expect("serialize mode"), json!(wire));
        let decoded: ToolPresentationMode =
            serde_json::from_value(json!(wire)).expect("deserialize mode");
        assert_eq!(decoded, mode);
    }
    assert_eq!(
        ToolPresentationMode::default(),
        ToolPresentationMode::Collapsible
    );

    for (status, wire) in [
        (ToolPresentationStatus::Running, "running"),
        (ToolPresentationStatus::Succeeded, "succeeded"),
        (ToolPresentationStatus::Failed, "failed"),
        (ToolPresentationStatus::Cancelled, "cancelled"),
        (ToolPresentationStatus::OutcomeUnknown, "outcome_unknown"),
        (ToolPresentationStatus::Backgrounded, "backgrounded"),
    ] {
        assert_eq!(serde_json::to_value(status).expect("serialize status"), json!(wire));
        let decoded: ToolPresentationStatus =
            serde_json::from_value(json!(wire)).expect("deserialize status");
        assert_eq!(decoded, status);
    }

    let reference = ToolReference::Subagent {
        child_agent_id: AgentId::new("child-1"),
    };
    let reference_value = serde_json::to_value(&reference).expect("serialize reference");
    assert_eq!(
        reference_value,
        json!({"kind": "subagent", "child_agent_id": "child-1"})
    );
    assert_eq!(
        serde_json::from_value::<ToolReference>(reference_value).expect("reference roundtrip"),
        reference
    );
    assert!(serde_json::from_value::<ToolReference>(
        json!({"kind": "subagent", "child_agent_id": "child-1", "extra": true})
    )
    .is_err());

    let call = tool_call("call-1", "read_file");
    let initial = running_root(&call, "exec-1");
    let initial_json = serde_json::to_value(&initial).expect("serialize initial");
    assert!(initial_json.get("parent_execution_id").is_none());
    assert!(initial_json.get("content").is_none());
    assert!(initial_json.get("duration_ms").is_none());
    assert!(initial_json.get("turn_interval").is_none());
    assert!(initial_json.get("preview").is_none());
    assert!(initial_json.get("result_segments").is_none());
    assert!(initial_json.get("result_markdown").is_none());
    assert!(initial_json.get("result_header_suffix").is_none());
    assert!(initial_json.get("hook_rewritten").is_none());
    assert!(initial_json.get("consumed_report_execution_ids").is_none());

    for (kind, wire) in [
        (ToolPreviewKind::Status, "status"),
        (ToolPreviewKind::Thinking, "thinking"),
        (ToolPreviewKind::Answer, "answer"),
        (ToolPreviewKind::Tool, "tool"),
    ] {
        assert_eq!(serde_json::to_value(kind).expect("serialize preview kind"), json!(wire));
        let decoded: ToolPreviewKind =
            serde_json::from_value(json!(wire)).expect("deserialize preview kind");
        assert_eq!(decoded, kind);
    }

    let full = ToolPresentation {
        session_id: session_id(),
        agent_id: AgentId::new("agent-child"),
        turn_id: TurnId::new("turn-2"),
        execution_id: "exec-full".to_string(),
        call_id: "call-full".to_string(),
        name: "spawn_subagent".to_string(),
        title: "Spawn".to_string(),
        target: Some("mem://project/docs/…/today.md:10@301-600".to_string()),
        summary: "child started".to_string(),
        is_root: false,
        truncated: true,
        revision: 7,
        mode: ToolPresentationMode::Reference,
        status: ToolPresentationStatus::OutcomeUnknown,
        references: vec![reference],
        consumed_report_execution_ids: vec![
            "bgtask-report:job-1@exec-bg-1".to_string(),
            "bgtask-report:job-2@exec-bg-2".to_string(),
        ],
        parent_execution_id: Some("exec-parent".to_string()),
        content: Some("body".to_string()),
        duration_ms: Some(25),
        turn_interval: None,
        preview: Some(ToolPreview {
            title: "Child".to_string(),
            message: "thinking tail".to_string(),
            max_lines: 3,
            kind: ToolPreviewKind::Thinking,
        }),
        result_segments: vec![
            ToolResultSegment {
                format: TextFormat::Markdown, text: "**done**".to_string(),
                max_lines: NonZeroU16::new(8),
            },
            ToolResultSegment {
                format: TextFormat::Markdown, text: "second block".to_string(),
                max_lines: None,
            },
        ],
        result_header_suffix: Some("12 lines".to_string()),
        hook_rewritten: true,
    };
    let encoded = serde_json::to_string(&full).expect("serialize full presentation");
    let decoded: ToolPresentation =
        serde_json::from_str(&encoded).expect("deserialize full presentation");
    assert_eq!(decoded, full);
    let encoded_value: Value = serde_json::from_str(&encoded).expect("json value");
    assert_eq!(encoded_value["mode"], json!("reference"));
    assert_eq!(
        encoded_value["target"],
        json!("mem://project/docs/…/today.md:10@301-600")
    );
    assert_eq!(encoded_value["status"], json!("outcome_unknown"));
    assert_eq!(encoded_value["duration_ms"], json!(25));
    assert_eq!(encoded_value["parent_execution_id"], json!("exec-parent"));
    assert_eq!(
        encoded_value["consumed_report_execution_ids"],
        json!([
            "bgtask-report:job-1@exec-bg-1",
            "bgtask-report:job-2@exec-bg-2"
        ])
    );
    assert_eq!(
        encoded_value["preview"],
        json!({
            "title": "Child",
            "message": "thinking tail",
            "max_lines": 3,
            "kind": "thinking"
        })
    );
    assert_eq!(
        encoded_value["result_segments"],
        json!([
            {"format": "markdown", "text": "**done**", "max_lines": 8},
            {"format": "markdown", "text": "second block"}
        ])
    );
    assert!(encoded_value.get("result_markdown").is_none());
    assert!(encoded_value.get("result_max_lines").is_none());
    assert_eq!(encoded_value["result_header_suffix"], json!("12 lines"));
    assert_eq!(encoded_value["hook_rewritten"], json!(true));
    let legacy_without_display_fields: ToolPresentation =
        serde_json::from_value({
            let mut value = encoded_value.clone();
            let object = value
                .as_object_mut()
                .expect("presentation JSON object");
            object.remove("preview");
            object.remove("result_segments");
            object.insert("result_markdown".to_string(), json!("legacy singular"));
            object.insert("result_max_lines".to_string(), json!(4));
            object.remove("result_header_suffix");
            object.remove("hook_rewritten");
            object.remove("consumed_report_execution_ids");
            object.remove("target");
            value
        })
        .expect("legacy presentation without display fields deserializes");
    assert_eq!(legacy_without_display_fields.target, None);
    assert_eq!(legacy_without_display_fields.preview, None);
    assert!(legacy_without_display_fields.result_segments.is_empty());
    assert_eq!(legacy_without_display_fields.result_header_suffix, None);
    assert!(!legacy_without_display_fields.hook_rewritten);
    assert!(legacy_without_display_fields
        .consumed_report_execution_ids
        .is_empty());
}

#[test]
fn tool_invocation_execution_id_codec_roundtrips_and_rejects_malformed_ids() {
    let cases = [
        ("record-a", 0u32, 0usize),
        ("record:with:colons", 2, 3),
        ("007", u32::MAX, usize::MAX),
        ("é:😀", 5, 9),
    ];
    for (record_id, iteration, position) in cases {
        let encoded = tool_invocation_execution_id(record_id, iteration, position);
        assert_eq!(
            encoded,
            format!(
                "tool:{}:{}:{}:{}",
                record_id.len(),
                record_id,
                iteration,
                position
            )
        );
        assert_eq!(
            parse_tool_invocation_execution_id(&encoded),
            Some((record_id, iteration, position))
        );
    }

    assert_eq!(tool_invocation_execution_id("é", 1, 2), "tool:2:é:1:2");
    assert_eq!(
        parse_tool_invocation_execution_id("tool:2:é:1:2"),
        Some(("é", 1, 2))
    );
    assert_eq!(
        parse_tool_invocation_execution_id(&tool_invocation_execution_id(
            "rec:a:é😀",
            4,
            7
        )),
        Some(("rec:a:é😀", 4, 7))
    );

    let malformed = [
        "",
        "tool:",
        "tool:2",
        "tool:2:",
        "tool:2:ab",
        "tool:2:ab:0",
        "tool:2:ab:0:",
        "tool:0::0:0",
        "tool:1:é:0:0",
        "tool:1:😀:0:0",
        "tool:2:é:0",
        "tool:4:é:0:0",
        "tool:2:a:b:0:0",
        "tool:02:ab:0:0",
        "tool:2:ab:00:0",
        "tool:2:ab:0:00",
        "tool:2:ab:+0:0",
        "tool:2:ab:-1:0",
        "tool:2:ab:0:-1",
        "tool:2:ab:0:+0",
        "tool:2:ab:0: 0",
        "tool:2:ab:4294967296:0",
        "tool:2:ab:0:18446744073709551616",
        "tool:999999999999999999999999999999:ab:0:0",
        "tool:3:abc:0:0:0",
        "tool:3:abc:0:0 ",
        "other:3:abc:0:0",
        "legacy-0000000000000001",
        "tool:２:ab:0:0",
    ];
    for id in malformed {
        assert_eq!(
            parse_tool_invocation_execution_id(id),
            None,
            "expected rejection for {id:?}"
        );
    }
}

#[test]
fn handle_configures_streams_bounded_previews_links_children_and_seals_once() {
    let call = tool_call("call-1", "read_file");
    let initial = running_root(&call, "exec-1");
    assert_eq!(initial.mode, ToolPresentationMode::Collapsible);
    assert_eq!(initial.status, ToolPresentationStatus::Running);
    assert_eq!(initial.title, "read_file");
    assert_eq!(initial.summary, "running");
    assert_eq!(initial.revision, 0);
    assert_eq!(initial.content, None);

    let owner = ToolPresentationOwner::new(initial.clone());
    let handle = owner.handle();
    let clone = handle.clone();
    assert!(handle.same_invocation(&clone));
    assert!(handle.same_invocation(&owner.handle()));
    assert!(owner.same_invocation(&clone));
    assert!(!handle.same_invocation(&ToolPresentationHandle::new(initial.clone())));
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: Some("Read file".to_string()),
        target: Some("src/main.rs:10@301-600".to_string()),
        summary: Some("reading".to_string()),
    });
    let configured = clone.snapshot();
    assert_eq!(configured.mode, ToolPresentationMode::Stream);
    assert_eq!(configured.title, "Read file");
    assert_eq!(configured.target.as_deref(), Some("src/main.rs:10@301-600"));
    assert_eq!(configured.summary, "reading");
    assert!(configured.revision > initial.revision);

    assert_eq!(handle.chunk(""), None);
    let first = handle.chunk("hello").expect("first chunk updates preview");
    assert_eq!(first.content.as_deref(), Some("hello"));
    assert!(first.revision > configured.revision);
    assert_eq!(first.summary, "reading");
    assert_eq!(clone.snapshot(), first);

    let oversized = "x".repeat(TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS + 500);
    let bounded = handle.chunk(&oversized).expect("large chunk updates bounded preview");
    let preview = bounded.content.as_deref().expect("preview content");
    assert_eq!(preview.len(), TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS);
    assert!(preview.bytes().all(|byte| byte == b'x'));

    let unicode_handle = ToolPresentationHandle::new(running_root(&call, "exec-unicode"));
    unicode_handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: None,
        target: None,
        summary: None,
    });
    let repeated = "é".repeat(3_000);
    let unicode = unicode_handle
        .chunk(&repeated)
        .expect("unicode chunk updates preview");
    let unicode_preview = unicode.content.as_deref().expect("unicode preview");
    assert_eq!(unicode_preview.chars().count(), 3_000);
    assert!(unicode_preview.chars().all(|character| character == 'é'));

    let before_children = handle.snapshot();
    handle.add_child(AgentId::new("child-1"));
    let with_child = handle.snapshot();
    assert_eq!(
        with_child.references,
        vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-1"),
        }]
    );
    assert!(with_child.revision > before_children.revision);
    handle.add_child(AgentId::new("child-1"));
    assert_eq!(handle.snapshot(), with_child, "duplicate child links are ignored");
    handle.add_child(AgentId::new(""));
    handle.add_child(AgentId::new("agent-root"));
    assert_eq!(handle.snapshot(), with_child, "empty and self links are rejected");

    let result = result_for("call-1", "read_file", "FINAL-BODY-SENTINEL", false, true);
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("first finish seals");
    assert_eq!(finished.status, ToolPresentationStatus::Succeeded);
    assert_eq!(finished.content.as_deref(), Some("FINAL-BODY-SENTINEL"));
    assert!(finished.truncated);
    assert!(finished.duration_ms.is_some());
    assert_eq!(finished.summary, "reading");
    assert!(!finished.summary.contains("FINAL-BODY-SENTINEL"));
    assert!(finished.revision > with_child.revision);
    assert_eq!(handle.snapshot(), finished);

    assert_eq!(
        owner.finish(ToolPresentationStatus::Failed, None),
        None,
        "finish seals exactly once"
    );
    assert_eq!(owner.finish(ToolPresentationStatus::Running, None), None);
    assert_eq!(handle.chunk("late chunk"), None);
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Inline,
        title: Some("Late".to_string()),
        target: None,
        summary: Some("late".to_string()),
    });
    handle.add_child(AgentId::new("child-late"));
    assert_eq!(handle.snapshot(), finished, "sealed handles ignore later updates");
}

#[test]
fn target_is_sanitized_bounded_independent_of_title_and_preserved_across_projections() {
    let session = session_id();
    let call = tool_call("call-target", "read_file");
    let result = result_for("call-target", "read_file", "hidden-target-body", false, false);

    let owner = ToolPresentationOwner::new(running_root(&call, "exec-target"));
    let handle = owner.handle();
    let oversized = format!(" \u{1b}[31m{}\u{1b}[0m\t\n tail ", "é".repeat(400));
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: Some("Read selected range".to_string()),
        target: Some(oversized),
        summary: Some("reading".to_string()),
    });
    let live = handle.snapshot();
    assert_eq!(live.title, "Read selected range");
    let target = live.target.as_deref().expect("bounded target configured");
    assert!(target.chars().count() <= TOOL_PRESENTATION_TARGET_MAX_CHARS);
    assert!(target.starts_with("éé"));
    assert!(target.ends_with('…'));
    assert!(target.chars().all(|character| !character.is_control()));
    assert!(!target.contains('\u{1b}'));
    assert!(!target.contains('\n'));

    let clear_handle = ToolPresentationHandle::new(running_root(&call, "exec-clear"));
    clear_handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Collapsible,
        title: None,
        target: Some("file.rs".to_string()),
        summary: None,
    });
    assert_eq!(clear_handle.snapshot().target.as_deref(), Some("file.rs"));
    clear_handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Collapsible,
        title: None,
        target: None,
        summary: None,
    });
    assert_eq!(clear_handle.snapshot().target, None);
    let absent = serde_json::to_value(clear_handle.snapshot()).expect("serialize absent target");
    assert!(absent.get("target").is_none());

    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: Some("Read selected range".to_string()),
        target: Some("file.rs:10@301-600".to_string()),
        summary: Some("reading".to_string()),
    });
    let configured = handle.snapshot();
    assert_eq!(configured.target.as_deref(), Some("file.rs:10@301-600"));
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("target finish");
    assert_eq!(finished.target.as_deref(), Some("file.rs:10@301-600"));
    assert_eq!(finished.title, "Read selected range");

    let mut message = DialogMessage::tool_result(&result, 70);
    finished.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("target metadata");
    assert_eq!(metadata["target"], json!("file.rs:10@301-600"));

    let messages = vec![message.clone()];
    let full = ToolPresentation::history(&session, &messages);
    let summaries = ToolPresentation::history_summaries(&session, &messages);
    let indexed = ToolPresentation::history_indexed_summaries(&session, &messages);
    let detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("target detail")
    .expect("target row");
    let page = tool_presentation_page(&full, None, 10).expect("target page");
    let child = SubagentMessage::from_dialog(&message);
    assert_eq!(full[0].target.as_deref(), Some("file.rs:10@301-600"));
    assert_eq!(summaries[0].target.as_deref(), Some("file.rs:10@301-600"));
    assert_eq!(indexed[&0].target.as_deref(), Some("file.rs:10@301-600"));
    assert_eq!(detail.presentation.target.as_deref(), Some("file.rs:10@301-600"));
    assert_eq!(page.items[0].target.as_deref(), Some("file.rs:10@301-600"));
    assert_eq!(
        child
            .presentation
            .as_ref()
            .expect("child target presentation")
            .target
            .as_deref(),
        Some("file.rs:10@301-600")
    );
    assert!(summaries[0].content.is_none());
    assert_eq!(detail.presentation.content.as_deref(), Some("hidden-target-body"));

    let legacy = DialogMessage::tool_result(
        &result_for("call-legacy-target", "read_file", "legacy body", false, false),
        71,
    );
    let legacy_rows = ToolPresentation::history(&session, &[legacy]);
    assert_eq!(legacy_rows[0].target, None);
    assert_eq!(legacy_rows[0].title, "tool");

    let mut missing_target = message.clone();
    let metadata_object = missing_target
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object");
    metadata_object.remove("target");
    metadata_object.insert(
        "title".to_string(),
        json!("mem://project/docs/archive/notes/today.md"),
    );
    let missing_rows = ToolPresentation::history(&session, &[missing_target]);
    assert_eq!(missing_rows[0].target, None);
    assert_eq!(
        missing_rows[0].title,
        "mem://project/docs/archive/notes/today.md"
    );

    let mut unsanitized = message;
    unsanitized
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert(
            "target".to_string(),
            json!(format!(" \u{1b}[31m{}\t\n ", "é".repeat(400))),
        );
    let sanitized_rows = ToolPresentation::history(&session, &[unsanitized]);
    let decoded_target = sanitized_rows[0]
        .target
        .as_deref()
        .expect("decoded target");
    assert!(decoded_target.chars().count() <= TOOL_PRESENTATION_TARGET_MAX_CHARS);
    assert!(decoded_target.ends_with('…'));
    assert!(decoded_target.chars().all(|character| !character.is_control()));
    assert!(!decoded_target.contains('\u{1b}'));
}

#[test]
fn owner_rejects_running_and_clones_share_the_only_sealing_capability() {
    let call = tool_call("call-owner", "read_file");
    let initial = running_root(&call, "exec-owner");
    let owner = ToolPresentationOwner::new(initial.clone());
    let handle = owner.handle();
    let owner_clone = owner.clone();

    assert!(handle.same_invocation(&owner_clone.handle()));
    assert!(!handle.same_invocation(&ToolPresentationHandle::new(initial)));

    assert_eq!(
        owner.finish(ToolPresentationStatus::Running, None),
        None,
        "running is rejected without sealing"
    );
    assert_eq!(handle.snapshot().status, ToolPresentationStatus::Running);
    assert_eq!(handle.snapshot().duration_ms, None);

    let sealed = owner_clone
        .finish(ToolPresentationStatus::Succeeded, None)
        .expect("terminal status seals once");
    assert_eq!(sealed.status, ToolPresentationStatus::Succeeded);
    assert_eq!(handle.snapshot(), sealed);
    assert_eq!(
        owner.finish(ToolPresentationStatus::Failed, None),
        None,
        "only one terminal seal succeeds across owner clones"
    );
    assert_eq!(handle.snapshot(), sealed);
}

#[test]
fn reference_and_unknown_settlement_never_copy_or_invent_a_body() {
    let call = tool_call("call-ref", "spawn_subagent");
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-ref"));
    let handle = owner.handle();
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Reference,
        title: Some("Spawn".to_string()),
        target: None,
        summary: Some("spawn".to_string()),
    });
    assert_eq!(handle.chunk("bridge streaming body"), None);
    assert_eq!(handle.snapshot().content, None);
    let result = result_for(
        "call-ref",
        "spawn_subagent",
        "canonical bridge body",
        false,
        false,
    );
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("reference seals");
    assert_eq!(finished.mode, ToolPresentationMode::Reference);
    assert_eq!(finished.content, None);
    assert!(!finished.summary.contains("canonical bridge body"));
    assert!(finished.duration_ms.is_some());

    let unknown_call = tool_call("call-unknown", "execute_command");
    let unknown_owner = ToolPresentationOwner::new(running_root(&unknown_call, "exec-unknown"));
    let unknown_handle = unknown_owner.handle();
    unknown_handle
        .chunk("observed partial output")
        .expect("preview updates");
    let sealed = unknown_owner
        .finish(ToolPresentationStatus::OutcomeUnknown, None)
        .expect("unknown settlement seals");
    assert_eq!(sealed.status, ToolPresentationStatus::OutcomeUnknown);
    assert_eq!(sealed.content.as_deref(), Some("observed partial output"));
    assert_eq!(sealed.summary, "outcome_unknown");
    assert!(!sealed.truncated);
    assert!(sealed.duration_ms.is_some());
    assert_eq!(
        unknown_owner.finish(ToolPresentationStatus::Succeeded, None),
        None
    );
}

#[test]
fn accepts_requires_identity_revision_progress_and_valid_linkage() {
    let call = tool_call("call-1", "read_file");
    let base = running_root(&call, "exec-1");
    let mut newer = base.clone();
    newer.revision = 1;
    newer.content = Some("replacement".to_string());
    assert!(base.accepts(&newer));
    assert!(!base.accepts(&base), "duplicate revisions are ignored");

    let mut stale = base.clone();
    stale.revision = 0;
    stale.content = Some("stale".to_string());
    assert!(!base.accepts(&stale));

    let mut different_session = newer.clone();
    different_session.revision = 2;
    different_session.session_id = SessionId::new("session-other");
    assert!(!base.accepts(&different_session));

    let mut different_execution = newer.clone();
    different_execution.revision = 2;
    different_execution.execution_id = "exec-other".to_string();
    assert!(!base.accepts(&different_execution));

    let mut different_call = newer.clone();
    different_call.revision = 2;
    different_call.call_id = "call-other".to_string();
    assert!(!base.accepts(&different_call));

    let mut different_name = newer.clone();
    different_name.revision = 2;
    different_name.name = "write_file".to_string();
    assert!(!base.accepts(&different_name));

    let mut invalid_root_parent = newer.clone();
    invalid_root_parent.revision = 2;
    invalid_root_parent.parent_execution_id = Some("exec-parent".to_string());
    assert!(!base.accepts(&invalid_root_parent));

    let mut self_reference = newer.clone();
    self_reference.revision = 2;
    self_reference.references = vec![ToolReference::Subagent {
        child_agent_id: AgentId::new("agent-root"),
    }];
    assert!(!base.accepts(&self_reference));

    let mut duplicate_reference = newer.clone();
    duplicate_reference.revision = 2;
    duplicate_reference.references = vec![
        ToolReference::Subagent {
            child_agent_id: AgentId::new("child-1"),
        },
        ToolReference::Subagent {
            child_agent_id: AgentId::new("child-1"),
        },
    ];
    assert!(!base.accepts(&duplicate_reference));

    let mut terminal = base.clone();
    terminal.revision = 1;
    terminal.status = ToolPresentationStatus::Succeeded;
    let mut after_terminal = terminal.clone();
    after_terminal.revision = 2;
    assert!(!terminal.accepts(&after_terminal));

    let child = ToolPresentation::running(
        session_id(),
        AgentId::new("agent-child"),
        TurnId::new("turn-child"),
        "exec-child".to_string(),
        Some("exec-1".to_string()),
        false,
        &call,
    );
    let mut child_newer = child.clone();
    child_newer.revision = 1;
    assert!(child.accepts(&child_newer), "a linked child presentation merges");
    let mut unlinked_child = child.clone();
    unlinked_child.parent_execution_id = None;
    unlinked_child.revision = 1;
    assert!(
        !child.accepts(&unlinked_child),
        "parent linkage is part of execution identity"
    );

    let parentless_child = ToolPresentation::running(
        session_id(),
        AgentId::new("agent-child-direct"),
        TurnId::new("turn-direct"),
        "exec-direct".to_string(),
        None,
        false,
        &call,
    );
    let mut parentless_newer = parentless_child.clone();
    parentless_newer.revision = 1;
    assert!(
        parentless_child.accepts(&parentless_newer),
        "a direct non-root invocation may omit a parent tool execution"
    );
    let mut parentless_with_parent = parentless_child.clone();
    parentless_with_parent.parent_execution_id = Some("exec-1".to_string());
    parentless_with_parent.revision = 1;
    assert!(!parentless_child.accepts(&parentless_with_parent));
}

#[test]
fn metadata_is_versioned_body_free_and_history_restores_full_bodies_except_reference() {
    let call = tool_call("call-body", "read_file");
    let result = result_for("call-body", "read_file", "body-sentinel", false, true);
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-body"));
    let handle = owner.handle();
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: Some("Read body".to_string()),
        target: Some("mem://project/docs/…/today.md:10@301-600".to_string()),
        summary: Some("reading".to_string()),
    });
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("finish");

    let mut message = DialogMessage::tool_result(&result, 42);
    message
        .extra
        .insert("opaque_extension".to_string(), json!({"kept": true}));
    finished.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("metadata written");
    assert_eq!(metadata["version"], json!(1));
    assert!(metadata.get("content").is_none());
    assert!(
        !serde_json::to_string(metadata)
            .expect("serialize metadata")
            .contains("body-sentinel"),
        "metadata must not copy the canonical body"
    );
    assert_eq!(message.extra["opaque_extension"], json!({"kept": true}));

    let messages = vec![
        DialogMessage::user("input", 1),
        DialogMessage::assistant("calling", vec![call.clone()], 2),
        message.clone(),
    ];
    let history = ToolPresentation::history(&session_id(), &messages);
    assert_eq!(history, vec![finished.clone()]);

    let reference_call = tool_call("call-ref", "spawn_subagent");
    let reference_result = result_for(
        "call-ref",
        "spawn_subagent",
        "bridge-body-sentinel",
        false,
        false,
    );
    let reference_owner =
        ToolPresentationOwner::new(running_root(&reference_call, "exec-ref"));
    let reference_handle = reference_owner.handle();
    reference_handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Reference,
        title: Some("Child".to_string()),
        target: Some("mem://project/docs/archive/notes/today.md".to_string()),
        summary: Some("spawned".to_string()),
    });
    let reference_finished = reference_owner
        .finish(
            ToolPresentationStatus::Succeeded,
            Some(&reference_result),
        )
        .expect("reference finish");
    let mut reference_message = DialogMessage::tool_result(&reference_result, 43);
    reference_finished.write_metadata(&mut reference_message);
    assert!(reference_message.content.contains("bridge-body-sentinel"));
    let reference_history =
        ToolPresentation::history(&session_id(), &[reference_message.clone()]);
    assert_eq!(reference_history.len(), 1);
    assert_eq!(reference_history[0], reference_finished);
    assert_eq!(reference_history[0].content, None);

    let mut mismatched_message = DialogMessage::tool_result(
        &result_for("other-call", "read_file", "other-body", false, false),
        44,
    );
    finished.write_metadata(&mut mismatched_message);
    assert!(!mismatched_message.extra.contains_key(TOOL_PRESENTATION_KEY));
    let fallback = ToolPresentation::history(&session_id(), &[mismatched_message]);
    assert_eq!(fallback.len(), 1);
    assert!(fallback[0].execution_id.starts_with("legacy-"));
    assert_eq!(fallback[0].content.as_deref(), Some("other-body"));

    let mut user_message = DialogMessage::user("not a tool result", 45);
    finished.write_metadata(&mut user_message);
    assert!(!user_message.extra.contains_key(TOOL_PRESENTATION_KEY));

    let parentless_call = tool_call("call-direct", "read_file");
    let parentless_result = result_for("call-direct", "read_file", "direct body", false, false);
    let parentless_owner = ToolPresentationOwner::new(ToolPresentation::running(
        session_id(),
        AgentId::new("agent-child-direct"),
        TurnId::new("turn-direct"),
        "exec-direct".to_string(),
        None,
        false,
        &parentless_call,
    ));
    let parentless_finished = parentless_owner
        .finish(ToolPresentationStatus::Succeeded, Some(&parentless_result))
        .expect("parentless direct invocation seals");
    let mut parentless_message = DialogMessage::tool_result(&parentless_result, 46);
    parentless_finished.write_metadata(&mut parentless_message);
    assert!(parentless_message.extra.contains_key(TOOL_PRESENTATION_KEY));
    assert_eq!(
        ToolPresentation::history(&session_id(), &[parentless_message]),
        vec![parentless_finished]
    );
}

#[test]
fn consumed_report_links_are_owner_trusted_ordered_and_survive_terminal_serialization() {
    let session = session_id();
    let call = tool_call("call-wait", "bgtask_wait");
    let result = result_for("call-wait", "bgtask_wait", "wait body", false, false);
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-wait"));
    let ids = vec![
        "bgtask-report:job-a@exec-a".to_string(),
        "bgtask-report:job-b@exec-b".to_string(),
    ];

    for invalid in [
        vec![String::new()],
        vec!["plain-report".to_string()],
        vec!["bgtask-report:@exec-a".to_string()],
        vec!["bgtask-report:job-a@".to_string()],
        vec!["bgtask-report:   @exec-a".to_string()],
        vec![ids[0].clone(), ids[0].clone()],
    ] {
        assert!(owner.set_consumed_report_execution_ids(invalid).is_err());
    }
    assert!(owner.snapshot().consumed_report_execution_ids.is_empty());

    let initial_revision = owner.snapshot().revision;
    owner
        .set_consumed_report_execution_ids(ids.clone())
        .expect("valid ordered links accepted");
    assert_eq!(owner.snapshot().consumed_report_execution_ids, ids);
    assert_eq!(owner.snapshot().revision, initial_revision + 1);
    owner
        .set_consumed_report_execution_ids(ids.clone())
        .expect("identical links are idempotent");
    assert_eq!(owner.snapshot().revision, initial_revision + 1);

    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("finish");
    assert_eq!(finished.consumed_report_execution_ids, ids);
    assert_eq!(finished.content.as_deref(), Some("wait body"));
    assert_eq!(finished.revision, initial_revision + 2);
    assert!(owner.set_consumed_report_execution_ids(ids.clone()).is_err());
    assert_eq!(owner.snapshot().consumed_report_execution_ids, ids);

    let mut message = DialogMessage::tool_result(&result, 50);
    finished.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("metadata written");
    assert_eq!(metadata["consumed_report_execution_ids"], json!(&ids));
    assert!(metadata.get("content").is_none());
    assert_eq!(message.content, "wait body");

    let history = ToolPresentation::history(&session, &[message.clone()]);
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].consumed_report_execution_ids, ids);
    assert_eq!(history[0].content.as_deref(), Some("wait body"));
    let summaries = ToolPresentation::history_summaries(&session, &[message.clone()]);
    assert_eq!(summaries[0].consumed_report_execution_ids, ids);
    assert_eq!(summaries[0].content, None);
    let indexed = ToolPresentation::history_indexed_summaries(&session, &[message.clone()]);
    assert_eq!(indexed[&0].consumed_report_execution_ids, ids);
    let detail = ToolPresentation::history_detail(
        &session,
        &[message.clone()],
        &finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("detail")
    .expect("row");
    assert_eq!(detail.presentation.consumed_report_execution_ids, ids);
    assert_eq!(detail.presentation.content.as_deref(), Some("wait body"));

    let encoded = serde_json::to_value(&finished).expect("serialize finished");
    assert_eq!(encoded["consumed_report_execution_ids"], json!(&ids));
    let decoded: ToolPresentation =
        serde_json::from_value(encoded).expect("decode finished presentation");
    assert_eq!(decoded, finished);

    let mut invalid_message = message.clone();
    invalid_message
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert(
            "consumed_report_execution_ids".to_string(),
            json!(["bgtask-report:job-x"]),
        );
    let fallback = ToolPresentation::history(&session, &[invalid_message]);
    assert_eq!(fallback.len(), 1);
    assert!(fallback[0].execution_id.starts_with("legacy-"));
    assert!(fallback[0].consumed_report_execution_ids.is_empty());
    assert_eq!(fallback[0].content.as_deref(), Some("wait body"));

    let mut duplicate_message = message.clone();
    duplicate_message
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert(
            "consumed_report_execution_ids".to_string(),
            json!([ids[0].clone(), ids[0].clone()]),
        );
    let fallback = ToolPresentation::history(&session, &[duplicate_message]);
    assert_eq!(fallback.len(), 1);
    assert!(fallback[0].execution_id.starts_with("legacy-"));
    assert!(fallback[0].consumed_report_execution_ids.is_empty());

    let mut legacy_message = message.clone();
    legacy_message
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .remove("consumed_report_execution_ids");
    let hydrated = ToolPresentation::history(&session, &[legacy_message]);
    assert_eq!(hydrated.len(), 1);
    assert_eq!(hydrated[0].execution_id, finished.execution_id);
    assert!(hydrated[0].consumed_report_execution_ids.is_empty());
    assert_eq!(hydrated[0].content.as_deref(), Some("wait body"));

    let mut tampered = finished.clone();
    tampered.consumed_report_execution_ids = vec!["plain-report".to_string()];
    let mut tampered_message = DialogMessage::tool_result(&result, 51);
    tampered.write_metadata(&mut tampered_message);
    assert!(!tampered_message.extra.contains_key(TOOL_PRESENTATION_KEY));

    let clear_owner = ToolPresentationOwner::new(running_root(&call, "exec-clear"));
    clear_owner
        .set_consumed_report_execution_ids(vec!["bgtask-report:job-c@exec-c".to_string()])
        .expect("set links");
    clear_owner
        .set_consumed_report_execution_ids(Vec::new())
        .expect("clear links");
    assert!(clear_owner.snapshot().consumed_report_execution_ids.is_empty());
    let empty = finished_root("call-empty", "bgtask_wait", "exec-empty", "body");
    let empty_value = serde_json::to_value(&empty).expect("serialize empty");
    assert!(empty_value.get("consumed_report_execution_ids").is_none());
}

#[test]
fn deferred_consumed_links_write_metadata_without_mutation_and_commit_after_append() {
    let session = session_id();
    let call = tool_call("call-deferred-wait", "bgtask_wait");
    let result = result_for(
        "call-deferred-wait",
        "bgtask_wait",
        "wait deferred body",
        false,
        false,
    );
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-deferred-wait"));
    let ids = vec![
        "bgtask-report:job-d1@exec-d1".to_string(),
        "bgtask-report:job-d2@exec-d2".to_string(),
    ];

    let mut early = DialogMessage::tool_result(&result, 70);
    assert!(owner
        .write_metadata_with_consumed_report_execution_ids(&mut early, &ids)
        .is_err());
    assert!(!early.extra.contains_key(TOOL_PRESENTATION_KEY));
    assert!(owner.commit_consumed_report_execution_ids(ids.clone()).is_err());
    assert!(owner
        .snapshot()
        .consumed_report_execution_ids
        .is_empty());

    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("finish");
    assert!(finished.consumed_report_execution_ids.is_empty());
    let sealed_revision = finished.revision;
    let handle = owner.handle();

    let mut invalid_message = DialogMessage::tool_result(&result, 71);
    assert!(owner
        .write_metadata_with_consumed_report_execution_ids(
            &mut invalid_message,
            &["bad".to_string()],
        )
        .is_err());
    assert!(!invalid_message.extra.contains_key(TOOL_PRESENTATION_KEY));

    let mut mismatched = DialogMessage::tool_result(
        &result_for("other-call", "bgtask_wait", "other", false, false),
        72,
    );
    assert!(owner
        .write_metadata_with_consumed_report_execution_ids(&mut mismatched, &ids)
        .is_err());
    assert!(!mismatched.extra.contains_key(TOOL_PRESENTATION_KEY));

    let mut baseline = DialogMessage::tool_result(&result, 73);
    owner.write_metadata(&mut baseline);
    let mut deferred_empty = DialogMessage::tool_result(&result, 73);
    owner
        .write_metadata_with_consumed_report_execution_ids(&mut deferred_empty, &[])
        .expect("empty deferred metadata");
    assert_eq!(
        baseline.extra.get(TOOL_PRESENTATION_KEY),
        deferred_empty.extra.get(TOOL_PRESENTATION_KEY)
    );

    let mut queued = DialogMessage::tool_result(&result, 74);
    queued
        .extra
        .insert("opaque".to_string(), json!({"kept": true}));
    owner
        .write_metadata_with_consumed_report_execution_ids(&mut queued, &ids)
        .expect("deferred metadata with links");
    let metadata = queued
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("metadata written");
    assert_eq!(metadata["consumed_report_execution_ids"], json!(&ids));
    assert_eq!(queued.extra["opaque"], json!({"kept": true}));
    assert!(owner
        .snapshot()
        .consumed_report_execution_ids
        .is_empty());
    assert_eq!(owner.snapshot().revision, sealed_revision);
    assert!(handle
        .snapshot()
        .consumed_report_execution_ids
        .is_empty());

    let queued_history = ToolPresentation::history(&session, &[queued]);
    assert_eq!(queued_history.len(), 1);
    assert_eq!(queued_history[0].consumed_report_execution_ids, ids);
    assert_eq!(queued_history[0].content.as_deref(), Some("wait deferred body"));

    assert!(owner
        .commit_consumed_report_execution_ids(vec!["bgtask-report:job-d1@".to_string()])
        .is_err());
    assert_eq!(owner.snapshot().revision, sealed_revision);
    assert!(owner
        .snapshot()
        .consumed_report_execution_ids
        .is_empty());

    let committed = owner
        .commit_consumed_report_execution_ids(ids.clone())
        .expect("commit after durable append");
    assert_eq!(committed.consumed_report_execution_ids, ids);
    assert_eq!(committed.revision, sealed_revision + 1);
    assert_eq!(committed.status, ToolPresentationStatus::Succeeded);
    assert_eq!(committed.content.as_deref(), Some("wait deferred body"));
    assert_eq!(owner.snapshot(), committed);
    assert_eq!(handle.snapshot(), committed);
    let repeated = owner
        .commit_consumed_report_execution_ids(ids.clone())
        .expect("idempotent commit");
    assert_eq!(repeated, committed);

    let mut committed_message = DialogMessage::tool_result(&result, 75);
    owner.write_metadata(&mut committed_message);
    assert_eq!(
        committed_message.extra[TOOL_PRESENTATION_KEY]["consumed_report_execution_ids"],
        json!(&ids)
    );
    let encoded = serde_json::to_value(&committed).expect("serialize committed");
    assert_eq!(encoded["consumed_report_execution_ids"], json!(&ids));
    let decoded: ToolPresentation =
        serde_json::from_value(encoded).expect("decode committed");
    assert_eq!(decoded, committed);
}

#[test]
fn report_compact_metadata_hydrates_validated_consumed_links_without_overriding_report_truth() {
    let session = session_id();
    let agent = AgentId::new("session-presentation.agent-0");
    let call = tool_call("call-wait", "bgtask_wait");
    let result = result_for("call-wait", "bgtask_wait", "wait output", false, false);
    let report = BgTaskReport {
        version: BGTASK_RECORD_VERSION,
        task_id: BgTaskId::new("wait-1"),
        description: "wait for jobs".to_string(),
        target: Some("bgtask_wait:jobs".to_string()),
        policy: BgTaskPolicy::Always,
        status: BgTaskStatus::Succeeded,
        origin: BgTaskOrigin {
            session_id: session.clone(),
            agent_id: agent.clone(),
            turn_id: TurnId::new("turn-report"),
            execution_id: "exec-wait-bg".to_string(),
            call_id: call.id.clone(),
            tool_name: call.name.clone(),
            is_root: true,
            parent_execution_id: None,
        },
        request: call.clone(),
        result: Some(result.clone()),
        provider_extra: None,
        display_eligible: false,
        display_id: None,
        hook_rewritten: false,
        duration_ms: Some(7),
    };
    report.validate().expect("valid report");
    let mut message = DialogMessage::system("Background task report body", 60);
    report.write_to_message(&mut message).expect("report extra");

    let linked_ids = vec![
        "bgtask-report:job-a@exec-a".to_string(),
        "bgtask-report:job-b@exec-b".to_string(),
    ];
    let mut presentation =
        ToolPresentation::from_bg_task_report(&report, &session, &agent, None)
            .expect("report presentation");
    assert_eq!(presentation.target.as_deref(), Some("bgtask_wait:jobs"));
    assert!(presentation.consumed_report_execution_ids.is_empty());
    assert!(presentation
        .set_consumed_report_execution_ids(vec!["bad".to_string()])
        .is_err());
    presentation
        .set_consumed_report_execution_ids(linked_ids.clone())
        .expect("valid links");
    assert!(presentation.write_report_replay_metadata(&mut message));
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("stored compact metadata");
    assert_eq!(
        metadata["consumed_report_execution_ids"],
        json!(&linked_ids)
    );
    assert_eq!(metadata["target"], json!("bgtask_wait:jobs"));
    assert!(metadata.get("content").is_none());
    assert!(message.extra.contains_key(BGTASK_REPORT_KEY));
    assert_eq!(message.content, "Background task report body");

    let history = ToolPresentation::history(&session, std::slice::from_ref(&message));
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].consumed_report_execution_ids, linked_ids);
    assert_eq!(history[0].execution_id, report.presentation_execution_id());
    assert_eq!(history[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(history[0].title, "wait for jobs");
    assert_eq!(history[0].target.as_deref(), Some("bgtask_wait:jobs"));
    assert_eq!(history[0].content.as_deref(), Some("wait output"));

    let summaries = ToolPresentation::history_summaries(&session, std::slice::from_ref(&message));
    assert_eq!(summaries[0].consumed_report_execution_ids, linked_ids);
    assert_eq!(summaries[0].target.as_deref(), Some("bgtask_wait:jobs"));
    assert_eq!(summaries[0].content, None);

    let detail = ToolPresentation::history_detail(
        &session,
        std::slice::from_ref(&message),
        &report.presentation_execution_id(),
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("detail")
    .expect("report row");
    assert_eq!(
        detail.presentation.consumed_report_execution_ids,
        linked_ids
    );
    assert_eq!(detail.presentation.target.as_deref(), Some("bgtask_wait:jobs"));
    assert_eq!(detail.presentation.content.as_deref(), Some("wait output"));

    let child = SubagentMessage::from_dialog_for(&session, &agent, &message);
    assert_eq!(
        child
            .presentation
            .as_ref()
            .expect("report presentation")
            .target
            .as_deref(),
        Some("bgtask_wait:jobs")
    );
    assert_eq!(
        child
            .presentation
            .as_ref()
            .expect("report presentation")
            .consumed_report_execution_ids,
        linked_ids
    );
    let unbound_child = SubagentMessage::from_dialog(&message);
    assert_eq!(
        unbound_child
            .presentation
            .as_ref()
            .expect("unbound report presentation")
            .consumed_report_execution_ids,
        linked_ids
    );

    let plain = ToolPresentation::from_bg_task_report(&report, &session, &agent, None)
        .expect("plain report presentation");
    let mut replay = message.clone();
    assert!(plain.write_report_replay_metadata(&mut replay));
    assert_eq!(
        replay.extra[TOOL_PRESENTATION_KEY]["consumed_report_execution_ids"],
        json!(&linked_ids)
    );

    let mut metadata_only = replay.clone();
    metadata_only.extra.remove(BGTASK_REPORT_KEY);
    let metadata_history = ToolPresentation::history(&session, &[metadata_only]);
    assert_eq!(metadata_history.len(), 1);
    assert_eq!(metadata_history[0].consumed_report_execution_ids, linked_ids);
    assert_eq!(metadata_history[0].target.as_deref(), Some("bgtask_wait:jobs"));
    assert_eq!(metadata_history[0].content, None);

    let mut untargeted_report = report.clone();
    untargeted_report.target = None;
    untargeted_report.description =
        "mem://project/docs/archive/notes/today.md".to_string();
    let untargeted = ToolPresentation::from_bg_task_report(
        &untargeted_report,
        &session,
        &agent,
        None,
    )
    .expect("untargeted report presentation");
    assert_eq!(untargeted.target, None);
    assert_eq!(
        untargeted.title,
        "mem://project/docs/archive/notes/today.md"
    );

    let mut tampered = message.clone();
    tampered
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert("title".to_string(), json!("metadata title"));
    let projected = ToolPresentation::history(&session, &[tampered]);
    assert_eq!(projected[0].title, "wait for jobs");
    assert_eq!(projected[0].target.as_deref(), Some("bgtask_wait:jobs"));
    assert_eq!(projected[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(projected[0].consumed_report_execution_ids, linked_ids);

    for tamper in [
        ("status", json!("failed")),
        ("execution_id", json!("bgtask-report:other@exec-other")),
        ("session_id", json!("other-session")),
        ("consumed_report_execution_ids", json!(["bgtask-report:job-x"])),
        (
            "consumed_report_execution_ids",
            json!([linked_ids[0].clone(), linked_ids[0].clone()]),
        ),
        ("version", json!(2)),
    ] {
        let mut tampered = message.clone();
        tampered
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(Value::as_object_mut)
            .expect("metadata object")
            .insert(tamper.0.to_string(), tamper.1);
        let projected = ToolPresentation::history(&session, &[tampered]);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].execution_id, report.presentation_execution_id());
        assert_eq!(projected[0].status, ToolPresentationStatus::Succeeded);
        assert_eq!(projected[0].title, "wait for jobs");
        assert_eq!(projected[0].content.as_deref(), Some("wait output"));
        assert!(projected[0].consumed_report_execution_ids.is_empty());
    }
}

#[test]
fn invalid_or_incompatible_metadata_falls_back_to_generic_legacy_projection() {
    let session = session_id();
    let call = tool_call("call-1", "read_file");
    let result = result_for("call-1", "read_file", "canonical body", false, false);
    let finished = {
        let owner = ToolPresentationOwner::new(running_root(&call, "exec-1"));
        owner
            .finish(ToolPresentationStatus::Succeeded, Some(&result))
            .expect("finish")
    };
    let mut message = DialogMessage::tool_result(&result, 10);
    finished.write_metadata(&mut message);

    let other_session = ToolPresentation::history(&SessionId::new("session-other"), &[message.clone()]);
    assert_eq!(other_session.len(), 1);
    assert!(other_session[0].execution_id.starts_with("legacy-"));
    assert_eq!(other_session[0].content.as_deref(), Some("canonical body"));

    let mut other_version = message.clone();
    other_version.extra.insert(
        TOOL_PRESENTATION_KEY.to_string(),
        json!({
            "version": 2,
            "session_id": "session-presentation",
            "agent_id": "agent-root",
            "turn_id": "turn-1",
            "execution_id": "exec-1",
            "call_id": "call-1",
            "name": "read_file",
            "title": "read_file",
            "summary": "succeeded",
            "is_root": true,
            "truncated": false,
            "revision": 1,
            "mode": "collapsible",
            "status": "succeeded",
            "references": []
        }),
    );
    let fallback = ToolPresentation::history(&session, &[other_version]);
    assert!(fallback[0].execution_id.starts_with("legacy-"));

    let mut with_content = message.clone();
    with_content
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert("content".to_string(), json!("must not be stored"));
    let fallback = ToolPresentation::history(&session, &[with_content]);
    assert!(fallback[0].execution_id.starts_with("legacy-"));

    let mut invalid_parent = message.clone();
    invalid_parent
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert("parent_execution_id".to_string(), json!("exec-parent"));
    let fallback = ToolPresentation::history(&session, &[invalid_parent]);
    assert!(fallback[0].execution_id.starts_with("legacy-"));
    assert_eq!(fallback[0].parent_execution_id, None);

    let mut wrong_call = message.clone();
    wrong_call.tool_call_id = Some("different-call".to_string());
    let fallback = ToolPresentation::history(&session, &[wrong_call]);
    assert!(fallback[0].execution_id.starts_with("legacy-"));
    assert_eq!(fallback[0].call_id, "different-call");
}

#[test]
fn legacy_projection_identity_is_stable_across_pruning_and_keeps_repeated_call_ids_distinct() {
    let session = session_id();
    let mut success = DialogMessage::tool_result(
        &result_for("same-call", "read_file", "first body", false, false),
        10,
    );
    success
        .extra
        .insert("opaque".to_string(), json!({"kept": true}));
    let failed = DialogMessage::tool_result(
        &result_for("same-call", "read_file", "second body", true, false),
        20,
    );
    let unknown = DialogMessage::tool_outcome_unknown("same-call".to_string(), 30);
    let mut malformed = DialogMessage::tool_result(
        &result_for("same-call", "read_file", "third body", false, false),
        40,
    );
    malformed
        .extra
        .insert(TOOL_RESULT_IS_ERROR_KEY.to_string(), json!("true"));

    let messages = vec![
        DialogMessage::user("request", 1),
        success,
        failed,
        unknown,
        malformed,
    ];
    let history = ToolPresentation::history(&session, &messages);
    assert_eq!(history.len(), 4);
    for presentation in &history {
        assert_eq!(presentation.mode, ToolPresentationMode::Collapsible);
        assert_eq!(presentation.name, "tool");
        assert_eq!(presentation.title, "tool");
        assert!(presentation.is_root);
        assert_eq!(presentation.parent_execution_id, None);
        assert_eq!(presentation.references, Vec::new());
        assert!(presentation.execution_id.starts_with("legacy-"));
        assert!(!presentation.execution_id.contains("first body"));
        if presentation.status != ToolPresentationStatus::Failed {
            assert!(!presentation.summary.contains("body"));
        }
    }
    assert_eq!(history[1].summary, "second body");
    assert_eq!(
        history
            .iter()
            .map(|presentation| presentation.status)
            .collect::<Vec<_>>(),
        vec![
            ToolPresentationStatus::Succeeded,
            ToolPresentationStatus::Failed,
            ToolPresentationStatus::OutcomeUnknown,
            ToolPresentationStatus::Succeeded,
        ]
    );
    assert_eq!(history[0].content.as_deref(), Some("first body"));
    assert_eq!(history[1].content.as_deref(), Some("second body"));
    assert_eq!(
        history[2].content.as_deref(),
        Some("No tool outcome was observed; side effects may have occurred.")
    );
    assert_eq!(history[3].content.as_deref(), Some("third body"));
    let unique: HashSet<&str> = history
        .iter()
        .map(|presentation| presentation.execution_id.as_str())
        .collect();
    assert_eq!(unique.len(), 4, "repeated call IDs remain distinct");

    let pruned = ToolPresentation::history(&session, &messages[2..]);
    assert_eq!(pruned.len(), 3);
    assert_eq!(pruned[0].execution_id, history[1].execution_id);
    assert_eq!(pruned[1].execution_id, history[2].execution_id);
    assert_eq!(pruned[2].execution_id, history[3].execution_id);

    let empty = ToolPresentation::history(&session, &[]);
    assert!(empty.is_empty());
    let non_tool = ToolPresentation::history(
        &session,
        &[DialogMessage::assistant("answer", Vec::new(), 1)],
    );
    assert!(non_tool.is_empty());
}

#[test]
fn pages_bind_cursors_to_stable_identities_and_reject_stale_or_invalid_limits() {
    let rows: Vec<ToolPresentation> = (1..=5)
        .map(|index| {
            finished_root(
                &format!("call-{index}"),
                "read_file",
                &format!("exec-{index}"),
                &format!("body-{index}"),
            )
        })
        .collect();
    let ids = |items: &[ToolPresentation]| -> Vec<String> {
        items
            .iter()
            .map(|presentation| presentation.execution_id.clone())
            .collect()
    };

    let first = tool_presentation_page(&rows, None, 2).expect("first page");
    assert_eq!(ids(&first.items), vec!["exec-1", "exec-2"]);
    assert_eq!(first.next_cursor.as_deref(), Some("exec-2"));
    assert!(first.items.iter().all(|item| item.content.is_none()));

    let second =
        tool_presentation_page(&rows, first.next_cursor.as_deref(), 2).expect("second page");
    assert_eq!(ids(&second.items), vec!["exec-3", "exec-4"]);
    assert_eq!(second.next_cursor.as_deref(), Some("exec-4"));
    assert!(second.items.iter().all(|item| item.content.is_none()));

    let third =
        tool_presentation_page(&rows, second.next_cursor.as_deref(), 2).expect("third page");
    assert_eq!(ids(&third.items), vec!["exec-5"]);
    assert_eq!(third.next_cursor, None);
    assert!(third.items.iter().all(|item| item.content.is_none()));

    let after_last = tool_presentation_page(&rows, Some("exec-5"), 2).expect("after last row");
    assert!(after_last.items.is_empty());
    assert_eq!(after_last.next_cursor, None);

    for invalid_limit in [0, TOOL_PRESENTATION_PAGE_MAX_LIMIT + 1] {
        assert!(tool_presentation_page(&rows, None, invalid_limit).is_err());
    }
    assert!(tool_presentation_page(&rows, Some("missing"), 2).is_err());
    assert!(tool_presentation_page(&rows, Some(""), 2).is_err());
    assert!(tool_presentation_page(&[], Some("exec-1"), 2).is_err());
    let empty = tool_presentation_page(&[], None, 2).expect("empty page");
    assert!(empty.items.is_empty());
    assert_eq!(empty.next_cursor, None);

    let pruned = &rows[2..];
    assert!(
        tool_presentation_page(pruned, Some("exec-1"), 2).is_err(),
        "a cursor naming a pruned row is stale rather than an offset"
    );
    let resumed =
        tool_presentation_page(pruned, None, 2).expect("resumed page over pruned view");
    assert_eq!(ids(&resumed.items), vec!["exec-3", "exec-4"]);
    assert!(resumed.items.iter().all(|item| item.content.is_none()));
    let continued = tool_presentation_page(
        pruned,
        resumed.next_cursor.as_deref(),
        2,
    )
    .expect("identity cursor continues after pruning");
    assert_eq!(ids(&continued.items), vec!["exec-5"]);
    assert!(continued.items.iter().all(|item| item.content.is_none()));

    let session = session_id();
    let legacy_messages = vec![
        DialogMessage::tool_result(&result_for("call-a", "x", "a", false, false), 1),
        DialogMessage::tool_result(&result_for("call-b", "x", "b", false, false), 2),
        DialogMessage::tool_result(&result_for("call-c", "x", "c", false, false), 3),
    ];
    let legacy_rows = ToolPresentation::history(&session, &legacy_messages);
    let pruned_legacy = ToolPresentation::history(&session, &legacy_messages[1..]);
    assert_eq!(
        pruned_legacy[0].execution_id, legacy_rows[1].execution_id,
        "legacy identities stay bound to the validated view"
    );
    let legacy_page = tool_presentation_page(
        &pruned_legacy,
        Some(legacy_rows[1].execution_id.as_str()),
        1,
    )
    .expect("legacy cursor remains valid after earlier pruning");
    assert_eq!(ids(&legacy_page.items), vec![legacy_rows[2].execution_id.clone()]);
    assert_eq!(legacy_page.next_cursor, None);
    assert!(legacy_page.items.iter().all(|item| item.content.is_none()));
}

#[test]
fn detail_pages_unicode_scalars_and_never_reprints_reference_bodies() {
    let row = finished_root("call-1", "read_file", "exec-1", "aé😀z");
    assert_eq!(row.content.as_deref().map(|s| s.chars().count()), Some(4));

    let full = tool_presentation_detail(&row, 0, TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT)
        .expect("full detail");
    assert_eq!(full.presentation.content.as_deref(), Some("aé😀z"));
    assert_eq!(full.next_offset_chars, None);

    let first = tool_presentation_detail(&row, 0, 2).expect("first character page");
    assert_eq!(first.presentation.content.as_deref(), Some("aé"));
    assert_eq!(first.next_offset_chars, Some(2));
    let wire = serde_json::to_value(&first).unwrap();
    assert_eq!(wire["next_offset_chars"], 2);
    assert!(wire.get("next_offset").is_none());

    let second = tool_presentation_detail(&row, 2, 1).expect("second character page");
    assert_eq!(second.presentation.content.as_deref(), Some("😀"));
    assert_eq!(second.next_offset_chars, Some(3));

    let third = tool_presentation_detail(&row, 3, 1).expect("final character page");
    assert_eq!(third.presentation.content.as_deref(), Some("z"));
    assert_eq!(third.next_offset_chars, None);

    let at_end = tool_presentation_detail(&row, 4, 1).expect("offset at content end");
    assert_eq!(at_end.presentation.content.as_deref(), Some(""));
    assert_eq!(at_end.next_offset_chars, None);
    assert!(tool_presentation_detail(&row, 5, 4).is_err());
    for invalid_limit in [0, TOOL_PRESENTATION_DETAIL_MAX_LIMIT + 1] {
        assert!(tool_presentation_detail(&row, 0, invalid_limit).is_err());
    }

    let mut split_limit = row.clone();
    split_limit.content = Some("é".to_string());
    assert_eq!(tool_presentation_detail(&split_limit, 0, 1).unwrap().presentation.content.as_deref(), Some("é"));

    let mut no_content = row.clone();
    no_content.content = None;
    let absent = tool_presentation_detail(&no_content, 0, 8).expect("absent content detail");
    assert_eq!(absent.presentation.content, None);
    assert_eq!(absent.next_offset_chars, None);
    assert!(tool_presentation_detail(&no_content, 1, 8).is_err());

    let mut reference = row.clone();
    reference.mode = ToolPresentationMode::Reference;
    reference.content = Some("canonical bridge body".to_string());
    let reference_detail =
        tool_presentation_detail(&reference, 0, 1024).expect("reference detail");
    assert_eq!(reference_detail.presentation.content, None);
    assert_eq!(reference_detail.next_offset_chars, None);
    assert!(tool_presentation_detail(&reference, 1, 1024).is_err());
}

#[test]
fn history_summaries_and_detail_never_copy_bodies_into_summaries() {
    let session = session_id();

    let metadata_call = tool_call("call-meta", "read_file");
    let metadata_result = result_for("call-meta", "read_file", "aé😀z", false, true);
    let metadata_owner = ToolPresentationOwner::new(running_root(&metadata_call, "exec-meta"));
    let metadata_handle = metadata_owner.handle();
    metadata_handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: Some("Read".to_string()),
        target: Some("src/lib.rs:10@301-600".to_string()),
        summary: Some("reading".to_string()),
    });
    let metadata_finished = metadata_owner
        .finish(ToolPresentationStatus::Succeeded, Some(&metadata_result))
        .expect("metadata finish");
    let mut metadata_message = DialogMessage::tool_result(&metadata_result, 10);
    metadata_finished.write_metadata(&mut metadata_message);

    let reference_call = tool_call("call-ref", "spawn_subagent");
    let reference_result = result_for(
        "call-ref",
        "spawn_subagent",
        "bridge-body-hidden",
        false,
        false,
    );
    let reference_owner = ToolPresentationOwner::new(running_root(&reference_call, "exec-ref"));
    let reference_handle = reference_owner.handle();
    reference_handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Reference,
        title: Some("Child".to_string()),
        target: Some("mem://project/docs/…/today.md".to_string()),
        summary: Some("spawn".to_string()),
    });
    let reference_finished = reference_owner
        .finish(ToolPresentationStatus::Succeeded, Some(&reference_result))
        .expect("reference finish");
    let mut reference_message = DialogMessage::tool_result(&reference_result, 20);
    reference_finished.write_metadata(&mut reference_message);

    let legacy_result = result_for("call-legacy", "write_file", "legacy-body-😀", true, false);
    let legacy_message = DialogMessage::tool_result(&legacy_result, 30);

    let messages = vec![
        DialogMessage::user("input", 1),
        metadata_message,
        reference_message,
        legacy_message,
    ];

    let summaries = ToolPresentation::history_summaries(&session, &messages);
    let history = ToolPresentation::history(&session, &messages);
    assert_eq!(summaries.len(), 3);
    assert_eq!(history.len(), 3);
    assert!(
        summaries.iter().all(|summary| summary.content.is_none()),
        "summaries never carry canonical bodies"
    );
    assert_eq!(summaries[0].execution_id, metadata_finished.execution_id);
    assert_eq!(summaries[0].status, ToolPresentationStatus::Succeeded);
    assert!(summaries[0].truncated);
    assert_eq!(summaries[0].title, "Read");
    assert_eq!(summaries[1], reference_finished);
    assert_eq!(summaries[1].content, None);
    assert_eq!(summaries[2].execution_id, history[2].execution_id);
    assert_eq!(summaries[2].status, ToolPresentationStatus::Failed);
    assert!(summaries[2].execution_id.starts_with("legacy-"));
    assert_eq!(history[0].content.as_deref(), Some("aé😀z"));
    assert_eq!(history[1].content, None);
    assert_eq!(history[2].content.as_deref(), Some("legacy-body-😀"));

    let metadata_detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &metadata_finished.execution_id,
        1,
        2,
    )
    .expect("metadata detail")
    .expect("metadata row found");
    let expected_metadata = ToolPresentation {
        content: Some("é😀".to_string()),
        ..history[0].clone()
    };
    assert_eq!(metadata_detail.presentation, expected_metadata);
    assert_eq!(metadata_detail.next_offset_chars, Some(3));

    let metadata_full = ToolPresentation::history_detail(
        &session,
        &messages,
        &metadata_finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("full metadata detail")
    .expect("metadata row found");
    assert_eq!(metadata_full.presentation.content.as_deref(), Some("aé😀z"));
    assert_eq!(metadata_full.next_offset_chars, None);

    let reference_detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &reference_finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("reference detail")
    .expect("reference row found");
    assert_eq!(reference_detail.presentation, reference_finished);
    assert_eq!(reference_detail.presentation.content, None);
    assert_eq!(reference_detail.next_offset_chars, None);
    assert!(ToolPresentation::history_detail(
        &session,
        &messages,
        &reference_finished.execution_id,
        1,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .is_err());

    let legacy_id = history[2].execution_id.as_str();
    let legacy_detail = ToolPresentation::history_detail(&session, &messages, legacy_id, 0, 6)
        .expect("legacy detail")
        .expect("legacy row found");
    assert_eq!(legacy_detail.presentation.content.as_deref(), Some("legacy"));
    assert_eq!(legacy_detail.next_offset_chars, Some(6));
    let legacy_rest = ToolPresentation::history_detail(&session, &messages, legacy_id, 6, 64)
        .expect("legacy rest")
        .expect("legacy row found");
    assert_eq!(
        legacy_rest.presentation.content.as_deref(),
        Some("-body-😀")
    );
    assert_eq!(legacy_rest.next_offset_chars, None);

    assert_eq!(
        ToolPresentation::history_detail(&session, &messages, "missing-execution", 0, 16)
            .expect("missing row is none"),
        None
    );
    for invalid_limit in [0, TOOL_PRESENTATION_DETAIL_MAX_LIMIT + 1] {
        assert!(ToolPresentation::history_detail(
            &session,
            &messages,
            &metadata_finished.execution_id,
            0,
            invalid_limit,
        )
        .is_err());
    }
    let legacy_at_end = ToolPresentation::history_detail(
        &session, &messages, legacy_id, 13, 4,
    )
    .expect("legacy detail offset at content end")
    .expect("legacy row found at content end");
    assert_eq!(legacy_at_end.presentation.content.as_deref(), Some(""));
    assert_eq!(legacy_at_end.next_offset_chars, None);
    assert!(ToolPresentation::history_detail(
        &session,
        &messages,
        legacy_id,
        14,
        4,
    )
    .is_err());
}

#[test]
fn turn_interval_is_live_only_and_never_serialized_into_metadata() {
    let interval = TurnInterval {
        record_id: "record-live".to_string(),
        index: 0,
        tool_execution_id: Some("exec-interval".to_string()),
        duration_ms: 12,
        completed_at_ms: 34,
        totals: TurnMetricsTotals::default(),
    };
    let result = result_for("call-interval", "read_file", "interval body", false, false);
    let mut live = finished_root(
        "call-interval",
        "read_file",
        "exec-interval",
        "interval body",
    );
    live.turn_interval = Some(interval.clone());
    let encoded_live = serde_json::to_value(&live).expect("serialize live presentation");
    assert_eq!(
        encoded_live["turn_interval"]["record_id"],
        json!("record-live")
    );
    assert_eq!(encoded_live["turn_interval"]["index"], json!(0));
    assert_eq!(
        encoded_live["turn_interval"]["tool_execution_id"],
        json!("exec-interval")
    );
    let decoded: ToolPresentation =
        serde_json::from_value(encoded_live).expect("deserialize live presentation");
    assert_eq!(decoded, live);

    let page =
        tool_presentation_page(std::slice::from_ref(&live), None, 10).expect("live page");
    assert_eq!(page.items[0].turn_interval, Some(interval.clone()));

    let mut message = DialogMessage::tool_result(&result, 42);
    live.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("metadata written");
    assert!(metadata.get("turn_interval").is_none());
    assert!(
        !serde_json::to_string(metadata)
            .expect("serialize metadata")
            .contains("record-live"),
        "live intervals are never serialized into message metadata"
    );

    let history = ToolPresentation::history(&session_id(), &[message.clone()]);
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].turn_interval, None);
    let expected = ToolPresentation {
        turn_interval: None,
        ..live.clone()
    };
    assert_eq!(history[0], expected);

    let mut injected = message;
    injected
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("metadata object")
        .insert(
            "turn_interval".to_string(),
            serde_json::to_value(&interval).expect("interval value"),
        );
    let fallback = ToolPresentation::history(&session_id(), &[injected]);
    assert_eq!(fallback.len(), 1);
    assert!(fallback[0].execution_id.starts_with("legacy-"));
    assert_eq!(fallback[0].turn_interval, None);
}

#[test]
fn provider_extra_storage_metadata_is_absent_from_presentation_and_child_wire() {
    const SENTINEL: &str = "provider-extra-wire-sentinel";
    let session = session_id();
    let call = tool_call("call-extra", "read_file");
    let result = result_for("call-extra", "read_file", "canonical result", false, false);
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-extra"));
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("finish");
    let mut message = DialogMessage::tool_result(&result, 42);
    finished.write_metadata(&mut message);
    message
        .extra
        .get_mut(TOOL_PRESENTATION_KEY)
        .and_then(Value::as_object_mut)
        .expect("tool presentation metadata object")
        .insert(
            "provider_extra".to_string(),
            json!({"display": SENTINEL, "items": [1, {"nested": SENTINEL}]}),
        );
    assert_eq!(
        message.extra[TOOL_PRESENTATION_KEY]["provider_extra"]["display"],
        json!(SENTINEL)
    );

    let history = ToolPresentation::history(&session, &[message.clone()]);
    assert_eq!(history.len(), 1);
    assert_eq!(
        history[0].execution_id, finished.execution_id,
        "metadata carrying provider_extra remains valid presentation metadata"
    );
    let summaries = ToolPresentation::history_summaries(&session, &[message.clone()]);
    let detail = ToolPresentation::history_detail(
        &session,
        &[message.clone()],
        &finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("detail read")
    .expect("presentation exists");
    let presentations = [
        history[0].clone(),
        summaries[0].clone(),
        detail.presentation,
    ];
    for presentation in presentations {
        let encoded = serde_json::to_string(&presentation).expect("serialize presentation");
        assert!(!encoded.contains("provider_extra"));
        assert!(!encoded.contains(SENTINEL));
    }

    let projected = SubagentMessage::from_dialog(&message);
    assert_eq!(
        projected
            .presentation
            .as_ref()
            .expect("child projection retains presentation")
            .execution_id,
        finished.execution_id
    );
    let projected_json = serde_json::to_string(&projected).expect("serialize child message");
    assert!(!projected_json.contains("provider_extra"));
    assert!(!projected_json.contains(SENTINEL));
}

#[test]
fn failed_reference_projection_keeps_events_body_free_and_pages_stored_error() {
    let session = session_id();
    let call = tool_call("call-failed-ref", "spawn_subagent");
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-failed-ref"));
    let handle = owner.handle();
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Reference,
        title: Some("Child".to_string()),
        target: None,
        summary: Some("spawn".to_string()),
    });
    handle.add_child(AgentId::new("child-failed"));
    let output = "first failure é😀\nsecond\tline";
    let reason = "first failure é😀";
    let result = result_for("call-failed-ref", "spawn_subagent", output, true, true);
    let finished = owner
        .finish(ToolPresentationStatus::Failed, Some(&result))
        .expect("failed reference seals");
    assert_eq!(finished.status, ToolPresentationStatus::Failed);
    assert_eq!(finished.summary, reason);
    assert_eq!(finished.content, None, "reference events stay body-free");
    assert!(finished.truncated);
    assert_eq!(
        finished.references,
        vec![ToolReference::Subagent {
            child_agent_id: AgentId::new("child-failed"),
        }]
    );

    let mut message = DialogMessage::tool_result(&result, 50);
    finished.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("failed reference metadata");
    assert_eq!(metadata["summary"], json!(reason));
    assert!(metadata.get("content").is_none());
    assert!(metadata.get("error").is_none());
    let metadata_json = serde_json::to_string(metadata).expect("metadata json");
    assert_eq!(
        metadata_json.matches(reason).count(),
        1,
        "the bounded reason is not duplicated in metadata"
    );

    let messages = vec![message.clone()];
    let summaries = ToolPresentation::history_summaries(&session, &messages);
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].summary, reason);
    assert_eq!(summaries[0].content, None);
    assert_eq!(summaries[0].references, finished.references);

    let history = ToolPresentation::history(&session, &messages);
    assert_eq!(history[0].summary, reason);
    assert_eq!(history[0].content.as_deref(), Some(output));
    let page = tool_presentation_page(&history, None, 10).expect("failed reference page");
    assert_eq!(page.items[0].summary, reason);
    assert_eq!(page.items[0].content, None);
    assert_eq!(page.items[0].references, finished.references);

    let full_detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("failed reference detail")
    .expect("failed reference row");
    assert_eq!(full_detail.presentation.summary, reason);
    assert_eq!(full_detail.presentation.content.as_deref(), Some(output));
    assert_eq!(full_detail.next_offset_chars, None);

    let mut offset = 0;
    let mut paged = String::new();
    loop {
        let detail = ToolPresentation::history_detail(
            &session,
            &messages,
            &finished.execution_id,
            offset,
            4,
        )
        .expect("paged failed reference detail")
        .expect("failed reference row");
        paged.push_str(detail.presentation.content.as_deref().unwrap_or_default());
        match detail.next_offset_chars {
            Some(next) => {
                assert!(next > offset);
                offset = next;
            }
            None => break,
        }
    }
    assert_eq!(paged, output);

    let row = history[0].clone();
    let row_detail = tool_presentation_detail(&row, 0, 4).expect("stored failed reference row detail");
    assert_eq!(row_detail.presentation.content.as_deref(), Some("firs"));
    assert_eq!(row_detail.next_offset_chars, Some(4));

    let projected = SubagentMessage::from_dialog(&message);
    let presentation = projected
        .presentation
        .as_ref()
        .expect("failed reference child presentation");
    assert_eq!(presentation.summary, reason);
    assert_eq!(presentation.content.as_deref(), Some(output));
    assert_eq!(projected.content, output);
}

#[test]
fn backgrounded_ack_is_body_free_even_after_replay_and_retains_late_extra() {
    let session = session_id();
    let call = tool_call("call-bg", "read_file");
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-bg"));
    let handle = owner.handle();
    handle.configure(ToolPresentationHints {
        mode: ToolPresentationMode::Stream,
        title: Some("Read".to_string()),
        target: Some("hidden/body.txt:10-".to_string()),
        summary: None,
    });
    handle.chunk("preview-body-sentinel").expect("preview chunk");
    assert!(owner.mark_backgrounded());
    assert!(owner.is_backgrounded());

    let ack_result = result_for("call-bg", "read_file", "ack-body-sentinel", false, true);
    let sealed = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&ack_result))
        .expect("backgrounded handoff seals");
    assert_eq!(sealed.status, ToolPresentationStatus::Backgrounded);
    assert_eq!(sealed.summary, "backgrounded");
    assert_eq!(sealed.content, None);
    assert_eq!(sealed.target.as_deref(), Some("hidden/body.txt:10-"));
    assert!(!sealed.truncated);
    assert!(sealed.result_segments.is_empty());
    assert_eq!(sealed.preview, None);
    assert_eq!(owner.finish(ToolPresentationStatus::Failed, Some(&ack_result)), None);

    let late_extra = json!({"display": "late-extra-sentinel"})
        .as_object()
        .cloned()
        .expect("extra object");
    handle
        .submit_extra(late_extra.clone())
        .expect("late extra remains accepted after the ack");
    assert_eq!(owner.accepted_extra(), Some(late_extra.clone()));
    handle.close_extra();
    assert!(handle
        .submit_extra(json!({"display": "closed"}).as_object().cloned().unwrap())
        .is_err());

    let mut ack_message = DialogMessage::tool_result(&ack_result, 20);
    owner.write_metadata(&mut ack_message);
    let metadata = ack_message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("ack metadata");
    assert_eq!(metadata["status"], json!("backgrounded"));
    assert_eq!(metadata["display_eligible"], json!(false));
    assert_eq!(metadata["target"], json!("hidden/body.txt:10-"));
    assert!(metadata.get("content").is_none());
    assert!(metadata.get("result_markdown").is_none());
    assert!(metadata.get("display_id").is_none());
    assert!(metadata.get("provider_extra").is_none());
    let metadata_json = serde_json::to_string(metadata).expect("metadata json");
    assert!(!metadata_json.contains("ack-body-sentinel"));
    assert!(!metadata_json.contains("late-extra-sentinel"));

    let messages = vec![
        DialogMessage::assistant("calling", vec![call], 10),
        ack_message.clone(),
    ];
    let history = ToolPresentation::history(&session, &messages);
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].status, ToolPresentationStatus::Backgrounded);
    assert_eq!(history[0].target.as_deref(), Some("hidden/body.txt:10-"));
    assert_eq!(history[0].content, None);
    assert!(history[0].result_segments.is_empty());
    let summaries = ToolPresentation::history_summaries(&session, &messages);
    assert_eq!(summaries[0].target.as_deref(), Some("hidden/body.txt:10-"));
    assert_eq!(summaries[0].content, None);
    assert!(summaries[0].result_segments.is_empty());
    let page = tool_presentation_page(&history, None, 10).expect("backgrounded page");
    assert_eq!(page.items[0].target.as_deref(), Some("hidden/body.txt:10-"));
    assert_eq!(page.items[0].content, None);
    assert!(page.items[0].result_segments.is_empty());
    let detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &history[0].execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("backgrounded detail")
    .expect("backgrounded row");
    assert_eq!(detail.presentation.target.as_deref(), Some("hidden/body.txt:10-"));
    assert_eq!(detail.presentation.content, None);
    assert!(detail.presentation.result_segments.is_empty());
    assert!(ToolPresentation::history_detail(
        &session,
        &messages,
        &history[0].execution_id,
        1,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .is_err());

    let child_message = SubagentMessage::from_dialog(&ack_message);
    assert_eq!(child_message.content, "");
    let child_presentation = child_message
        .presentation
        .expect("child backgrounded presentation");
    assert_eq!(child_presentation.status, ToolPresentationStatus::Backgrounded);
    assert_eq!(child_presentation.target.as_deref(), Some("hidden/body.txt:10-"));
    assert_eq!(child_presentation.content, None);
    assert!(child_presentation.result_segments.is_empty());

    let mut newer = history[0].clone();
    newer.revision += 1;
    newer.status = ToolPresentationStatus::Succeeded;
    assert!(!history[0].accepts(&newer));
}

#[test]
fn failed_reference_legacy_status_summary_and_paging_derive_canonical_error() {
    let session = session_id();
    let canonical = "canonical legacy-meta error\nsecond line";
    let reason = "canonical legacy-meta error";
    let result = result_for("call-stale-meta", "spawn_subagent", canonical, true, false);
    let call = tool_call("call-stale-meta", "spawn_subagent");
    let mut stale = running_root(&call, "exec-stale-meta");
    stale.mode = ToolPresentationMode::Reference;
    stale.status = ToolPresentationStatus::Failed;
    stale.summary = "failed".to_string();
    stale.revision = 1;
    let mut message = DialogMessage::tool_result(&result, 55);
    stale.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("legacy status-only metadata");
    assert_eq!(metadata["summary"], json!("failed"));
    assert!(metadata.get("content").is_none());

    let messages = vec![message];
    let summaries = ToolPresentation::history_summaries(&session, &messages);
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].mode, ToolPresentationMode::Reference);
    assert_eq!(summaries[0].status, ToolPresentationStatus::Failed);
    assert_eq!(summaries[0].summary, reason);
    assert_eq!(summaries[0].content, None);
    let detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &stale.execution_id,
        0,
        9,
    )
    .expect("legacy metadata failed reference detail")
    .expect("legacy metadata failed reference row");
    assert_eq!(detail.presentation.summary, reason);
    assert_eq!(
        detail.presentation.content.as_deref(),
        Some("canonical")
    );
    assert_eq!(detail.next_offset_chars, Some(9));

    let legacy_output = "legacy boom\nfull detail";
    let legacy_result = result_for("call-legacy-fail", "write_file", legacy_output, true, false);
    let legacy_message = DialogMessage::tool_result(&legacy_result, 56);
    let legacy_messages = vec![legacy_message];
    let legacy_summaries = ToolPresentation::history_summaries(&session, &legacy_messages);
    assert_eq!(legacy_summaries.len(), 1);
    assert_eq!(legacy_summaries[0].status, ToolPresentationStatus::Failed);
    assert_eq!(legacy_summaries[0].summary, "legacy boom");
    assert_eq!(legacy_summaries[0].content, None);
    let legacy_id = legacy_summaries[0].execution_id.clone();
    let legacy_detail = ToolPresentation::history_detail(
        &session,
        &legacy_messages,
        &legacy_id,
        0,
        6,
    )
    .expect("legacy failed detail")
    .expect("legacy failed row");
    assert_eq!(legacy_detail.presentation.summary, "legacy boom");
    assert_eq!(legacy_detail.presentation.content.as_deref(), Some("legacy"));
    assert_eq!(legacy_detail.next_offset_chars, Some(6));

    let unknown = DialogMessage::tool_outcome_unknown("call-unknown".to_string(), 57);
    let unknown_summaries = ToolPresentation::history_summaries(&session, &[unknown]);
    assert_eq!(unknown_summaries.len(), 1);
    assert_eq!(unknown_summaries[0].status, ToolPresentationStatus::OutcomeUnknown);
    assert_eq!(unknown_summaries[0].summary, "outcome_unknown");

    let no_result_call = tool_call("call-no-result", "read_file");
    let no_result_owner =
        ToolPresentationOwner::new(running_root(&no_result_call, "exec-no-result"));
    let no_result = no_result_owner
        .finish(ToolPresentationStatus::Failed, None)
        .expect("missing result seals without inventing a reason");
    assert_eq!(no_result.summary, "failed");
    assert_eq!(no_result.content, None);

    let mismatched = result_for("other-call", "read_file", "other error", true, false);
    let mismatch_call = tool_call("call-mismatch", "read_file");
    let mismatch_owner =
        ToolPresentationOwner::new(running_root(&mismatch_call, "exec-mismatch"));
    let mismatch = mismatch_owner
        .finish(ToolPresentationStatus::Failed, Some(&mismatched))
        .expect("mismatched result seals without a reason");
    assert_eq!(mismatch.summary, "failed");
    assert_eq!(mismatch.content, None);

    let huge = format!(
        "{}\n\u{1b}[31mtail",
        "x".repeat(TOOL_PRESENTATION_LIVE_PREVIEW_MAX_CHARS + 128)
    );
    let huge_call = tool_call("call-huge", "read_file");
    let huge_result = result_for("call-huge", "read_file", &huge, true, false);
    let huge_owner = ToolPresentationOwner::new(running_root(&huge_call, "exec-huge"));
    let huge_finished = huge_owner
        .finish(ToolPresentationStatus::Failed, Some(&huge_result))
        .expect("huge failure seals");
    assert!(huge_finished.summary.chars().count() <= 240);
    assert!(huge_finished.summary.ends_with('…'));
    assert!(!huge_finished
        .summary
        .chars()
        .any(|character| character.is_control()));
    assert!(huge_finished.summary.starts_with("xxxx"));
}

#[test]
fn tool_result_display_serde_and_sanitation_contract() {
    assert_eq!(
        serde_json::to_value(ToolResultDisplay::default()).expect("serialize default display"),
        json!({})
    );
    let display = ToolResultDisplay {
        segments: vec![
            ToolResultSegment {
                format: TextFormat::Markdown, text: "**md**".to_string(),
                max_lines: NonZeroU16::new(8),
            },
            ToolResultSegment {
                format: TextFormat::Markdown, text: "plain".to_string(),
                max_lines: None,
            },
        ],
        header_suffix: Some("8 lines".to_string()),
        failure_reason: Some("disk write failed".to_string()),
    };
    let encoded = serde_json::to_value(&display).expect("serialize display");
    assert_eq!(
        encoded,
        json!({
            "segments": [
                {"format": "markdown", "text": "**md**", "max_lines": 8},
                {"format": "markdown", "text": "plain"}
            ],
            "header_suffix": "8 lines",
            "failure_reason": "disk write failed"
        })
    );
    assert_eq!(
        serde_json::from_value::<ToolResultDisplay>(encoded).expect("decode display"),
        display
    );
    let segment_roundtrip: ToolResultSegment = serde_json::from_value(
        serde_json::to_value(&display.segments[0]).expect("encode segment"),
    )
    .expect("decode segment");
    assert_eq!(segment_roundtrip, display.segments[0]);

    let legacy: ToolResultDisplay = serde_json::from_value(json!({
        "markdown": "legacy singular",
        "max_lines": 3,
        "header_suffix": "kept suffix"
    }))
    .expect("decode legacy display");
    assert!(legacy.segments.is_empty());
    assert_eq!(legacy.header_suffix.as_deref(), Some("kept suffix"));
    assert_eq!(legacy.failure_reason, None);

    let plain_segment = ToolResultSegment {
        format: TextFormat::Plain,
        text: "plain **body**".to_string(),
        max_lines: NonZeroU16::new(4),
    };
    let plain_json = serde_json::to_value(&plain_segment).expect("serialize plain segment");
    assert_eq!(
        plain_json,
        json!({"format": "plain", "text": "plain **body**", "max_lines": 4})
    );
    assert!(plain_json.get("markdown").is_none());
    assert_eq!(
        serde_json::from_value::<ToolResultSegment>(plain_json).unwrap(),
        plain_segment
    );
    assert!(serde_json::from_value::<ToolResultSegment>(
        json!({"markdown": "legacy body", "max_lines": 4})
    )
    .is_err());
    let mut plain_presentation =
        running_root(&tool_call("call-plain-display", "read_file"), "exec-plain-display");
    plain_presentation.set_result_display(Some(ToolResultDisplay {
        segments: vec![plain_segment.clone()],
        header_suffix: None,
        failure_reason: None,
    }));
    assert_eq!(plain_presentation.result_segments, vec![plain_segment]);
    assert_eq!(plain_presentation.result_segments[0].format, TextFormat::Plain);

    let call = tool_call("call-display", "read_file");
    let mut presentation = running_root(&call, "exec-display");
    presentation.status = ToolPresentationStatus::Succeeded;
    presentation.set_result_display(Some(ToolResultDisplay {
        segments: vec![ToolResultSegment {
            format: TextFormat::Markdown, text: "  \n".to_string(),
            max_lines: NonZeroU16::new(8),
        }],
        header_suffix: Some("line\t1\nline 2".to_string()),
        failure_reason: None,
    }));
    assert!(presentation.result_segments.is_empty());
    assert_eq!(
        presentation.result_header_suffix.as_deref(),
        Some("line 1 line 2")
    );

    let long_lines = (0..400)
        .map(|index| format!("row-{index}"))
        .collect::<Vec<_>>()
        .join("\n");
    presentation.set_result_display(Some(ToolResultDisplay::markdown(long_lines.clone())));
    assert_eq!(presentation.result_segments.len(), 1);
    assert_eq!(presentation.result_segments[0].text, long_lines);
    assert_eq!(presentation.result_segments[0].max_lines, None);
    assert_eq!(presentation.result_header_suffix, None);
    assert_eq!(
        presentation.result_segments[0].text.lines().count(),
        400,
        "advisory hints never truncate server-side"
    );
    let page = tool_presentation_page(std::slice::from_ref(&presentation), None, 10)
        .expect("summary page");
    assert!(page.items[0].result_segments.is_empty());
    let page_json = serde_json::to_value(&page.items[0]).expect("serialize summary row");
    assert!(page_json.get("result_segments").is_none());
    assert!(page_json.get("result_markdown").is_none());

    let huge = format!("{}TAIL-SENTINEL", "é".repeat(70_000));
    presentation.set_result_display(Some(ToolResultDisplay {
        segments: vec![
            ToolResultSegment {
                format: TextFormat::Markdown,
                text: huge.clone(),
                max_lines: NonZeroU16::new(8),
            },
            ToolResultSegment {
                format: TextFormat::Markdown,
                text: huge,
                max_lines: Some(NonZeroU16::new(2).unwrap()),
            },
        ],
        header_suffix: Some(format!("{}TAIL", "é".repeat(300))),
        failure_reason: None,
    }));
    assert_eq!(presentation.result_segments.len(), 2);
    for segment in &presentation.result_segments {
        assert_eq!(segment.text.chars().count(), 65_535);
        assert!(segment.text.ends_with("[truncated]"));
        assert!(!segment.text.contains("TAIL-SENTINEL"));
    }
    assert_eq!(presentation.result_segments[0].max_lines, NonZeroU16::new(8));
    assert_eq!(presentation.result_segments[1].max_lines, NonZeroU16::new(2));
    let suffix = presentation
        .result_header_suffix
        .as_deref()
        .expect("bounded header suffix");
    assert!(suffix.chars().count() <= 256);
    assert!(!suffix.chars().any(char::is_control));
    assert!(suffix.ends_with('…'));
}

#[test]
fn handle_hook_rewritten_propagates_to_metadata_and_backgrounded_provenance() {
    let call = tool_call("call-rewrite", "renderer");
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-rewrite"));
    let handle = owner.handle();
    assert!(!handle.hook_rewritten());
    handle.mark_hook_rewritten();
    assert!(handle.hook_rewritten());
    assert!(handle.snapshot().hook_rewritten);

    let result = result_for("call-rewrite", "renderer", "body", false, false);
    let finished = owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("seal");
    assert!(finished.hook_rewritten);
    let mut message = DialogMessage::tool_result(&result, 1);
    owner.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("presentation metadata");
    assert_eq!(metadata.get("hook_rewritten"), Some(&json!(true)));
    let summaries = ToolPresentation::history_summaries(&session_id(), &[message]);
    assert!(summaries[0].hook_rewritten);
    assert!(summaries[0].result_segments.is_empty());
    assert_eq!(summaries[0].result_header_suffix, None);

    let bg_owner = ToolPresentationOwner::new(running_root(&call, "exec-bg-rewrite"));
    let bg_handle = bg_owner.handle();
    assert!(bg_owner.mark_backgrounded());
    let ack = bg_owner
        .finish(ToolPresentationStatus::Succeeded, Some(&result))
        .expect("backgrounded ack");
    assert_eq!(ack.status, ToolPresentationStatus::Backgrounded);
    assert!(!ack.hook_rewritten);
    bg_handle.mark_hook_rewritten();
    assert!(bg_handle.hook_rewritten());
    assert_eq!(
        bg_handle.snapshot(),
        ack,
        "late mark leaves the published acknowledgement unchanged"
    );
}

struct RewriteProbeTool {
    observed: Arc<Mutex<Vec<(String, bool)>>>,
}

#[async_trait::async_trait]
impl Tool for RewriteProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "rewrite_probe".to_string(),
            description: "records the persisted rewrite flag".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn display_id(&self) -> Option<&str> {
        Some("rewrite-probe-v1")
    }

    async fn execute(
        &self,
        _scope: &rcode_core::Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> rcode_core::CoreResult<String> {
        Ok(String::new())
    }

    fn render_result(
        &self,
        call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        self.observed
            .lock()
            .unwrap()
            .push((result.output.clone(), hook_rewritten));
        Some(ToolResultDisplay::markdown(format!(
            "md:{}:{hook_rewritten}",
            call.id
        )))
    }
}

#[test]
fn provider_callback_receives_persisted_rewrite_flag_live_replay_and_reports() {
    let session = session_id();
    let root_agent = AgentId::new(format!("{}.agent-0", session.0));
    let observed = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(ToolRegistry::new());
    registry
        .register(Arc::new(RewriteProbeTool {
            observed: Arc::clone(&observed),
        }))
        .expect("register rewrite probe");
    let probe_tool = registry.get("rewrite_probe").expect("registered probe");

    let live_call = tool_call("call-live-rewrite", "rewrite_probe");
    let live_owner = ToolPresentationOwner::new(running_root(&live_call, "exec-live-rewrite"));
    let live_handle = live_owner.handle();
    live_handle.bind_provider(Arc::clone(&probe_tool), live_call.clone());
    live_handle.mark_hook_rewritten();
    let live_result = result_for("call-live-rewrite", "rewrite_probe", "live", false, false);
    let finished = live_owner
        .finish(ToolPresentationStatus::Succeeded, Some(&live_result))
        .expect("live seal");
    assert_eq!(finished.result_segments[0].text, "md:call-live-rewrite:true");
    assert_eq!(
        *observed.lock().unwrap(),
        vec![("live".to_string(), true)]
    );

    observed.lock().unwrap().clear();
    let mut live_message = DialogMessage::tool_result(&live_result, 21);
    live_owner.write_metadata(&mut live_message);
    let replay_messages = vec![
        DialogMessage::assistant("calling", vec![live_call], 20),
        live_message,
    ];
    let replayed = ToolPresentation::history_results(&session, &replay_messages, &registry);
    assert_eq!(
        replayed.get(&1).map(|display| display.segments[0].text.as_str()),
        Some("md:call-live-rewrite:true")
    );
    assert_eq!(
        *observed.lock().unwrap(),
        vec![("live".to_string(), true)]
    );

    observed.lock().unwrap().clear();
    let legacy_call = tool_call("call-legacy-rewrite", "rewrite_probe");
    let legacy_result = result_for(
        "call-legacy-rewrite",
        "rewrite_probe",
        "legacy",
        false,
        false,
    );
    let legacy_messages = vec![
        DialogMessage::assistant("calling", vec![legacy_call], 22),
        DialogMessage::tool_result(&legacy_result, 23),
    ];
    let legacy = ToolPresentation::history_results(&session, &legacy_messages, &registry);
    assert_eq!(
        legacy.get(&1).map(|display| display.segments[0].text.as_str()),
        Some("md:call-legacy-rewrite:false")
    );
    assert_eq!(
        *observed.lock().unwrap(),
        vec![("legacy".to_string(), false)]
    );

    observed.lock().unwrap().clear();
    let bg_call = tool_call("call-bg-rewrite", "rewrite_probe");
    let bg_result = result_for("call-bg-rewrite", "rewrite_probe", "report", false, false);
    let mut assistant_arguments = bg_call.arguments.clone();
    assistant_arguments.insert(
        BACKGROUND_TASK_ARGUMENT.to_string(),
        json!({"description": "background rewrite"}),
    );
    let assistant_call = ToolCallRequest {
        id: bg_call.id.clone(),
        name: bg_call.name.clone(),
        arguments: assistant_arguments,
    };
    let origin = BgTaskOrigin {
        session_id: session.clone(),
        agent_id: root_agent,
        turn_id: TurnId::new("turn-bg-rewrite"),
        execution_id: "exec-bg-rewrite".to_string(),
        call_id: bg_call.id.clone(),
        tool_name: bg_call.name.clone(),
        is_root: true,
        parent_execution_id: None,
    };
    let ack = BgTaskAck {
        version: BGTASK_RECORD_VERSION,
        task_id: BgTaskId::new("rewrite-probe-1"),
        description: "background rewrite".to_string(),
        policy: BgTaskPolicy::Always,
        origin: origin.clone(),
    };
    let report = BgTaskReport {
        version: BGTASK_RECORD_VERSION,
        task_id: ack.task_id.clone(),
        description: ack.description.clone(),
        target: None,
        policy: ack.policy,
        status: BgTaskStatus::Succeeded,
        origin: origin.clone(),
        request: bg_call.clone(),
        result: Some(bg_result.clone()),
        provider_extra: None,
        display_eligible: true,
        display_id: Some("rewrite-probe-v1".to_string()),
        hook_rewritten: true,
        duration_ms: Some(3),
    };
    report.validate().expect("valid report");
    let original_owner = ToolPresentationOwner::new(ToolPresentation::running(
        session.clone(),
        origin.agent_id.clone(),
        origin.turn_id.clone(),
        origin.execution_id.clone(),
        None,
        true,
        &bg_call,
    ));
    assert!(original_owner.mark_backgrounded());
    original_owner
        .finish(ToolPresentationStatus::Succeeded, Some(&bg_result))
        .expect("backgrounded ack seals");
    let mut ack_message = DialogMessage::tool_result(&ack.tool_result(), 29);
    original_owner.write_metadata(&mut ack_message);
    ack.write_to_message(&mut ack_message).expect("ack extra");
    let mut report_message = DialogMessage::system("report body", 30);
    report
        .write_to_message(&mut report_message)
        .expect("report extra");
    let report_messages = vec![
        DialogMessage::assistant("calling", vec![assistant_call], 28),
        ack_message,
        report_message,
    ];
    let rendered = ToolPresentation::history_results(&session, &report_messages, &registry);
    assert_eq!(
        rendered.get(&2).map(|display| display.segments[0].text.as_str()),
        Some("md:call-bg-rewrite:true")
    );
    assert_eq!(
        *observed.lock().unwrap(),
        vec![("report".to_string(), true)]
    );
}

struct FailureProbeTool {
    display_id: Option<&'static str>,
    reason: Option<String>,
}

#[async_trait::async_trait]
impl Tool for FailureProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "failure_probe".to_string(),
            description: "returns a direct failure reason for projection tests".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn display_id(&self) -> Option<&str> {
        self.display_id
    }

    async fn execute(
        &self,
        _scope: &rcode_core::Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> rcode_core::CoreResult<String> {
        Ok(String::new())
    }

    fn render_result(
        &self,
        _call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        Some(ToolResultDisplay {
            segments: vec![ToolResultSegment {
                format: TextFormat::Markdown, text: "**detail body**".to_string(),
                max_lines: NonZeroU16::new(8),
            }],
            header_suffix: Some("frame suffix".to_string()),
            failure_reason: self.reason.clone(),
        })
    }
}

struct ReasonOnlyProbeTool {
    reason: String,
}

#[async_trait::async_trait]
impl Tool for ReasonOnlyProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "failure_probe".to_string(),
            description: "returns a reason-only direct failure display".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn display_id(&self) -> Option<&str> {
        Some("failure-probe-v1")
    }

    async fn execute(
        &self,
        _scope: &rcode_core::Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> rcode_core::CoreResult<String> {
        Ok(String::new())
    }

    fn render_result(
        &self,
        _call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        Some(ToolResultDisplay {
            segments: Vec::new(),
            header_suffix: None,
            failure_reason: Some(self.reason.clone()),
        })
    }
}

fn report_for_failure(
    session: &SessionId,
    agent: &AgentId,
    call: &ToolCallRequest,
    result: &ToolCallResult,
    provider_extra: Option<Map<String, Value>>,
    display_id: Option<&str>,
) -> BgTaskReport {
    let display_eligible = display_id.is_some();
    let report = BgTaskReport {
        version: BGTASK_RECORD_VERSION,
        task_id: BgTaskId::new("failure-probe-1"),
        description: "probe failure".to_string(),
        target: None,
        policy: BgTaskPolicy::Always,
        status: BgTaskStatus::Failed,
        origin: BgTaskOrigin {
            session_id: session.clone(),
            agent_id: agent.clone(),
            turn_id: TurnId::new("turn-failure"),
            execution_id: "exec-failure".to_string(),
            call_id: call.id.clone(),
            tool_name: call.name.clone(),
            is_root: true,
            parent_execution_id: None,
        },
        request: call.clone(),
        result: Some(result.clone()),
        provider_extra,
        display_eligible,
        display_id: display_id.map(str::to_string),
        hook_rewritten: false,
        duration_ms: Some(4),
    };
    report.validate().expect("valid failure report");
    report
}

#[test]
fn confirmed_failure_prefers_direct_reason_and_bounds_scalar_limits() {
    let session = session_id();
    let call = tool_call("call-direct", "failure_probe");
    let result = result_for("call-direct", "failure_probe", "canonical error", true, false);
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-direct"));
    let handle = owner.handle();
    let tool: Arc<dyn Tool> = Arc::new(FailureProbeTool {
        display_id: Some("failure-probe-v1"),
        reason: Some("\n \u{1b}[31mfirst\t line  \u{1b}[0m\nsecond guidance".to_string()),
    });
    handle.bind_provider(tool, call.clone());
    let finished = owner
        .finish(ToolPresentationStatus::Failed, Some(&result))
        .expect("direct failure seals");
    assert_eq!(finished.summary, "first line");
    assert_eq!(
        finished.result_header_suffix.as_deref(),
        Some("frame suffix")
    );
    assert!(!finished.summary.contains("**detail body**"));
    assert!(!finished.summary.contains("frame suffix"));

    let mut message = DialogMessage::tool_result(&result, 10);
    owner.write_metadata(&mut message);
    let metadata = message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .expect("metadata written");
    assert_eq!(metadata["summary"], json!("first line"));
    assert_eq!(metadata["failure_reason_trusted"], json!(true));
    assert!(metadata.get("result_markdown").is_none());

    let messages = vec![message];
    let summaries = ToolPresentation::history_summaries(&session, &messages);
    assert_eq!(summaries[0].summary, "first line");
    let history = ToolPresentation::history(&session, &messages);
    assert_eq!(history[0].summary, "first line");
    assert_eq!(history[0].content.as_deref(), Some("canonical error"));
    let page = tool_presentation_page(&history, None, 10).expect("page");
    assert_eq!(page.items[0].summary, "first line");
    let detail = ToolPresentation::history_detail(
        &session,
        &messages,
        &finished.execution_id,
        0,
        TOOL_PRESENTATION_DETAIL_DEFAULT_LIMIT,
    )
    .expect("detail")
    .expect("row");
    assert_eq!(detail.presentation.summary, "first line");
    assert_eq!(detail.presentation.content.as_deref(), Some("canonical error"));

    let long_reason = "é".repeat(300);
    let long_call = tool_call("call-long", "failure_probe");
    let long_result = result_for("call-long", "failure_probe", "plain", true, false);
    let long_owner = ToolPresentationOwner::new(running_root(&long_call, "exec-long"));
    long_owner.handle().bind_provider(
        Arc::new(FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: Some(long_reason.clone()),
        }),
        long_call,
    );
    let long_finished = long_owner
        .finish(ToolPresentationStatus::Failed, Some(&long_result))
        .expect("long reason seals");
    assert_eq!(long_finished.summary.chars().count(), 240);
    assert!(long_finished.summary.ends_with('…'));

    for (status, result) in [
        (
            ToolPresentationStatus::Cancelled,
            result_for("call-direct", "failure_probe", "cancelled error", true, false),
        ),
        (
            ToolPresentationStatus::Succeeded,
            result_for("call-direct", "failure_probe", "succeeded body", false, false),
        ),
    ] {
        let owner = ToolPresentationOwner::new(running_root(&call, "exec-not-failure"));
        owner.handle().bind_provider(
            Arc::new(FailureProbeTool {
                display_id: Some("failure-probe-v1"),
                reason: Some("must not be used".to_string()),
            }),
            call.clone(),
        );
        let finished = owner
            .finish(status, Some(&result))
            .expect("non-failure seals");
        assert_eq!(finished.summary, status_label(status));
    }
}

fn status_label(status: ToolPresentationStatus) -> &'static str {
    match status {
        ToolPresentationStatus::Running => "running",
        ToolPresentationStatus::Succeeded => "succeeded",
        ToolPresentationStatus::Failed => "failed",
        ToolPresentationStatus::Cancelled => "cancelled",
        ToolPresentationStatus::OutcomeUnknown => "outcome_unknown",
        ToolPresentationStatus::Backgrounded => "backgrounded",
    }
}

#[test]
fn arbitrary_virtual_extra_never_extracts_structured_fields() {
    let session = session_id();
    let agent = AgentId::new("session-presentation.agent-0");
    let call = tool_call("call-virtual", "failure_probe");
    let envelope = json!({
        "status": "partial",
        "results": [
            {
                "path": "config://global/values/a",
                "status": "failure",
                "output": null,
                "error": "must not be mined\nsecond guidance line",
                "truncated": false
            },
            {
                "path": "config://global/values/b",
                "status": "success",
                "output": "ok",
                "error": null,
                "truncated": false
            }
        ]
    })
    .to_string();
    let result = result_for("call-virtual", "failure_probe", &envelope, true, false);

    let owner = ToolPresentationOwner::new(running_root(&call, "exec-virtual"));
    owner.handle().bind_provider(
        Arc::new(FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: None,
        }),
        call.clone(),
    );
    owner
        .handle()
        .submit_extra(json!({"virtual": true}).as_object().cloned().unwrap())
        .expect("arbitrary extra accepted");
    let finished = owner
        .finish(ToolPresentationStatus::Failed, Some(&result))
        .expect("failure seals");
    assert_eq!(finished.summary, "failed");
    assert!(!finished.summary.contains("config://"));
    assert!(!finished.summary.contains("mined"));

    let mut message = DialogMessage::tool_result(&result, 20);
    owner.write_metadata(&mut message);
    assert!(message.extra[TOOL_PRESENTATION_KEY]
        .get("failure_reason_trusted")
        .is_none());
    assert_eq!(
        ToolPresentation::history_summaries(&session, &[message])[0].summary,
        "failed"
    );

    let report = report_for_failure(
        &session,
        &agent,
        &call,
        &result,
        Some(json!({"virtual": true}).as_object().cloned().unwrap()),
        Some("failure-probe-v1"),
    );
    let report_presentation = ToolPresentation::from_bg_task_report(
        &report,
        &session,
        &agent,
        Some(&FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: None,
        }),
    )
    .expect("report projection");
    assert_eq!(report_presentation.summary, "failed");

    let direct_call = tool_call("call-direct-virtual", "failure_probe");
    let direct_result = result_for(
        "call-direct-virtual",
        "failure_probe",
        &envelope,
        true,
        false,
    );
    let direct_owner = ToolPresentationOwner::new(running_root(&direct_call, "exec-direct-virtual"));
    direct_owner.handle().bind_provider(
        Arc::new(FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: Some("tool-owned direct reason".to_string()),
        }),
        direct_call.clone(),
    );
    direct_owner
        .handle()
        .submit_extra(json!({"virtual": true}).as_object().cloned().unwrap())
        .expect("arbitrary extra accepted");
    let direct_finished = direct_owner
        .finish(ToolPresentationStatus::Failed, Some(&direct_result))
        .expect("direct failure seals");
    assert_eq!(direct_finished.summary, "tool-owned direct reason");
    let mut direct_message = DialogMessage::tool_result(&direct_result, 21);
    direct_owner.write_metadata(&mut direct_message);
    assert_eq!(
        direct_message.extra[TOOL_PRESENTATION_KEY]["failure_reason_trusted"],
        json!(true)
    );
    assert_eq!(
        ToolPresentation::history_summaries(&session, &[direct_message])[0].summary,
        "tool-owned direct reason"
    );
}

#[test]
fn reason_only_direct_display_is_retained_sanitized_and_replayed() {
    let session = session_id();
    let call = tool_call("call-reason-only", "failure_probe");
    let result = result_for(
        "call-reason-only",
        "failure_probe",
        r#"{"status":"failure","results":[{"error":"structured detail"}]}"#,
        true,
        false,
    );
    let tool = Arc::new(ReasonOnlyProbeTool {
        reason: "\n \u{1b}[31m  only\t reason  \u{1b}[0m\nignored".to_string(),
    });
    let registered: Arc<dyn Tool> = tool.clone();
    let registry = Arc::new(ToolRegistry::new());
    registry
        .register(registered.clone())
        .expect("register failure probe");
    let owner = ToolPresentationOwner::new(running_root(&call, "exec-reason-only"));
    owner.handle().submit_extra(json!({"virtual": true}).as_object().cloned().unwrap()).expect("extra accepted");
    owner.handle().bind_provider(registered, call.clone());
    let finished = owner
        .finish(ToolPresentationStatus::Failed, Some(&result))
        .expect("reason-only failure seals");
    assert_eq!(finished.summary, "only reason");
    assert!(finished.result_segments.is_empty());
    assert_eq!(finished.result_header_suffix, None);

    let mut message = DialogMessage::tool_result(&result, 22);
    owner.write_metadata(&mut message);
    let messages = vec![
        DialogMessage::assistant("calling", vec![call], 21),
        message,
    ];
    let replayed = ToolPresentation::history_results(&session, &messages, &registry);
    let display = replayed.get(&1).expect("reason-only display replayed");
    assert!(display.segments.is_empty());
    assert_eq!(display.header_suffix, None);
    assert_eq!(display.failure_reason.as_deref(), Some("only reason"));
    assert_eq!(
        ToolPresentation::history_summaries(&session, &messages)[0].summary,
        "only reason"
    );

    let long_call = tool_call("call-reason-only-long", "failure_probe");
    let long_result = result_for(
        "call-reason-only-long",
        "failure_probe",
        "canonical",
        true,
        false,
    );
    let long_tool = Arc::new(ReasonOnlyProbeTool {
        reason: "é".repeat(300),
    });
    let long_owner = ToolPresentationOwner::new(running_root(&long_call, "exec-reason-only-long"));
    long_owner
        .handle()
        .bind_provider(long_tool.clone(), long_call);
    let long_finished = long_owner
        .finish(ToolPresentationStatus::Failed, Some(&long_result))
        .expect("long reason-only failure seals");
    assert_eq!(long_finished.summary.chars().count(), 240);
    assert!(long_finished.summary.ends_with('…'));
}

#[test]
fn canonical_error_projection_handles_plain_json_legacy_metadata_and_reports() {
    let session = session_id();
    let agent = AgentId::new("session-presentation.agent-0");
    let plain_call = tool_call("call-plain", "failure_probe");
    let plain_result = result_for(
        "call-plain",
        "failure_probe",
        "\n \n \u{1b}[31m  first\tline  \u{1b}[0m\nsecond\nthird",
        true,
        false,
    );
    let plain_owner = ToolPresentationOwner::new(running_root(&plain_call, "exec-plain"));
    plain_owner.handle().bind_provider(
        Arc::new(FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: None,
        }),
        plain_call.clone(),
    );
    let plain_finished = plain_owner
        .finish(ToolPresentationStatus::Failed, Some(&plain_result))
        .expect("plain failure seals");
    assert_eq!(plain_finished.summary, "first line");
    let mut plain_message = DialogMessage::tool_result(&plain_result, 30);
    plain_owner.write_metadata(&mut plain_message);
    assert!(plain_message
        .extra
        .get(TOOL_PRESENTATION_KEY)
        .and_then(|value| value.get("failure_reason_trusted"))
        .is_none());

    let mut stale = plain_message.clone();
    stale.extra[TOOL_PRESENTATION_KEY]
        .as_object_mut()
        .unwrap()
        .insert("summary".to_string(), json!("status-only failed"));
    assert_eq!(
        ToolPresentation::history_summaries(&session, std::slice::from_ref(&stale))[0].summary,
        "first line",
        "metadata without the marker recomputes the generic canonical projection"
    );

    for output in [
        r#"{"detail":"secret"}"#,
        r#"["secret"]"#,
        "   \n\t  ",
        "",
    ] {
        let legacy_result = result_for("call-json", "failure_probe", output, true, false);
        let legacy_message = DialogMessage::tool_result(&legacy_result, 31);
        let legacy_summaries =
            ToolPresentation::history_summaries(&session, &[legacy_message]);
        assert_eq!(legacy_summaries[0].summary, "failed");
    }

    let plain_report = report_for_failure(
        &session,
        &agent,
        &plain_call,
        &plain_result,
        None,
        None,
    );
    let report_presentation =
        ToolPresentation::from_bg_task_report(&plain_report, &session, &agent, None)
            .expect("report projection");
    assert_eq!(report_presentation.summary, "first line");
    let mut report_message = DialogMessage::system("report", 32);
    plain_report
        .write_to_message(&mut report_message)
        .expect("report provenance");
    assert!(report_presentation.write_report_replay_metadata(&mut report_message));
    assert!(report_message.extra[TOOL_PRESENTATION_KEY]
        .get("failure_reason_trusted")
        .is_none());
    assert_eq!(
        ToolPresentation::history_summaries(&session, std::slice::from_ref(&report_message))[0]
            .summary,
        "first line"
    );
    let mut metadata_only = report_message.clone();
    metadata_only.extra.remove(BGTASK_REPORT_KEY);
    assert_eq!(
        ToolPresentation::history_summaries(&session, &[metadata_only])[0].summary,
        "failed",
        "generic report reasons are not persisted as trusted metadata"
    );

    let virtual_extra = json!({"virtual": true}).as_object().cloned().unwrap();
    let virtual_result = result_for(
        "call-plain",
        "failure_probe",
        &json!({
            "status": "failure",
            "results": [{
                "path": "config://x",
                "status": "failure",
                "output": null,
                "error": "provider rejected target",
                "truncated": false
            }]
        })
        .to_string(),
        true,
        false,
    );
    let virtual_report = report_for_failure(
        &session,
        &agent,
        &plain_call,
        &virtual_result,
        Some(virtual_extra),
        Some("failure-probe-v1"),
    );
    let virtual_report_presentation = ToolPresentation::from_bg_task_report(
        &virtual_report,
        &session,
        &agent,
        Some(&FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: None,
        }),
    )
    .expect("report projection");
    assert_eq!(virtual_report_presentation.summary, "failed");
    let mut virtual_message = DialogMessage::system("report", 34);
    virtual_report
        .write_to_message(&mut virtual_message)
        .expect("virtual report provenance");
    assert!(virtual_report_presentation.write_report_replay_metadata(&mut virtual_message));
    assert!(virtual_message.extra[TOOL_PRESENTATION_KEY]
        .get("failure_reason_trusted")
        .is_none());

    let direct_report = report_for_failure(
        &session,
        &agent,
        &plain_call,
        &plain_result,
        None,
        Some("failure-probe-v1"),
    );
    let direct_report_presentation = ToolPresentation::from_bg_task_report(
        &direct_report,
        &session,
        &agent,
        Some(&FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: Some("direct report reason".to_string()),
        }),
    )
    .expect("direct report projection");
    assert_eq!(direct_report_presentation.summary, "direct report reason");
    let mut direct_message = DialogMessage::system("report", 33);
    direct_report
        .write_to_message(&mut direct_message)
        .expect("direct report provenance");
    assert!(direct_report_presentation.write_report_replay_metadata(&mut direct_message));
    assert_eq!(
        direct_message.extra[TOOL_PRESENTATION_KEY]["failure_reason_trusted"],
        json!(true)
    );
    assert_eq!(
        ToolPresentation::history_summaries(&session, std::slice::from_ref(&direct_message))[0]
            .summary,
        "direct report reason"
    );
    let mut direct_metadata_only = direct_message.clone();
    direct_metadata_only.extra.remove(BGTASK_REPORT_KEY);
    assert_eq!(
        ToolPresentation::history_summaries(&session, &[direct_metadata_only])[0].summary,
        "direct report reason"
    );

    let mut tampered = plain_message.clone();
    {
        let metadata = tampered.extra[TOOL_PRESENTATION_KEY]
            .as_object_mut()
            .expect("metadata object");
        metadata.insert("failure_reason_trusted".to_string(), json!(true));
        metadata.insert("summary".to_string(), json!("multi\nline"));
    }
    assert_eq!(
        ToolPresentation::history_summaries(&session, &[tampered])[0].summary,
        "first line",
        "malformed trusted summaries fall back to generic projection"
    );

    let missing_call = tool_call("call-missing", "failure_probe");
    let missing_owner = ToolPresentationOwner::new(running_root(&missing_call, "exec-missing"));
    missing_owner.handle().bind_provider(
        Arc::new(FailureProbeTool {
            display_id: Some("failure-probe-v1"),
            reason: Some("must not be used".to_string()),
        }),
        missing_call,
    );
    let missing_finished = missing_owner
        .finish(ToolPresentationStatus::Failed, None)
        .expect("missing result seals");
    assert_eq!(missing_finished.summary, "failed");
}
