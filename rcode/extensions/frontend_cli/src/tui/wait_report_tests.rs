use super::*;
use rcode_protocol::{
    ContextMode, DialogMessage, Role, SubagentMessage, SubagentSummary, SubagentView,
    TurnCompletionStatus, TurnInterval, TurnMetricCount, TurnMetricsRecord, TurnMetricsTotals,
};

fn shared_footer() -> SharedFrontendTemplates {
    let mut shared = SharedFrontendTemplates::default();
    shared.top_status_bar.clear();
    shared.status_bar.clear();
    shared.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    shared
}

fn live_model(session_id: &SessionId) -> TuiModel {
    let config = CliConfig::default();
    let shared = shared_footer();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    model.focus_session(Some(session_id));
    model
}

fn report_id(task: &str, origin: &str) -> String {
    format!(
        "{}{}@{}",
        rcode_protocol::BGTASK_REPORT_EXECUTION_PREFIX,
        task,
        origin
    )
}

fn interval_totals(output_tokens: u64) -> TurnMetricsTotals {
    let mut totals = TurnMetricsTotals {
        completed_responses: 1,
        ..Default::default()
    };
    totals.output_tokens = TurnMetricCount {
        known_sum: output_tokens,
        reported_responses: 1,
        overflowed: false,
    };
    totals
}

fn turn_interval(
    record_id: &str,
    index: u32,
    tool_execution_id: Option<&str>,
    output_tokens: u64,
) -> TurnInterval {
    TurnInterval {
        record_id: record_id.to_string(),
        index,
        tool_execution_id: tool_execution_id.map(str::to_string),
        duration_ms: 300,
        completed_at_ms: 1_700_000_000_000 + u64::from(index),
        totals: interval_totals(output_tokens),
    }
}

fn presentation(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    execution_id: &str,
    call_id: &str,
    title: &str,
    name: &str,
    status: ToolPresentationStatus,
    revision: u64,
) -> ToolPresentation {
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        execution_id: execution_id.to_string(),
        call_id: call_id.to_string(),
        name: name.to_string(),
        title: title.to_string(),
        summary: crate::display::tool_status_label(status).to_string(),
        is_root: true,
        truncated: false,
        revision,
        mode: ToolPresentationMode::Collapsible,
        status,
        references: Vec::new(),
        consumed_report_execution_ids: Vec::new(),
        parent_execution_id: None,
        content: None,
        duration_ms: None,
        turn_interval: None,
        preview: None,
        result_markdown: None,
        result_max_lines: None,
        result_header_suffix: None,
        target: None,
        hook_rewritten: false,
    }
}

fn write_presentation(model: &mut TuiModel, session_id: &SessionId, value: &ToolPresentation) {
    assert!(model.write_tool_presentation(Some(session_id), value, true));
}

fn transcript_text(model: &TuiModel, width: usize) -> Vec<String> {
    model
        .transcript_visual_lines(width)
        .into_iter()
        .map(|line| {
            line.spans
                .into_iter()
                .map(|span| span.content.into_owned())
                .collect::<String>()
        })
        .collect()
}

fn nonempty_rows(model: &TuiModel) -> Vec<String> {
    transcript_text(model, 80)
        .into_iter()
        .filter(|row| !row.is_empty())
        .collect()
}

fn succeeded_header(title: &str, name: &str) -> String {
    format!("✓ {title} · {name} · succeeded")
}

fn system_report_message(value: &ToolPresentation) -> DialogMessage {
    let mut message = DialogMessage {
        id: None,
        role: Role::System,
        content: "report".to_string(),
        tool_calls: Vec::new(),
        tool_call_id: None,
        timestamp_ms: 1,
        extra: serde_json::Map::new(),
    };
    assert!(value.write_report_replay_metadata(&mut message));
    message
}

fn tool_message(value: &ToolPresentation, call_id: &str) -> DialogMessage {
    let mut message = DialogMessage {
        id: None,
        role: Role::Tool,
        content: "wait result".to_string(),
        tool_calls: Vec::new(),
        tool_call_id: Some(call_id.to_string()),
        timestamp_ms: 1,
        extra: serde_json::Map::new(),
    };
    value.write_metadata(&mut message);
    message
}

fn subagent_message(role: Role, value: ToolPresentation) -> SubagentMessage {
    SubagentMessage {
        role,
        content: String::new(),
        tool_call_names: Vec::new(),
        thinking: None,
        anchor: None,
        presentation: Some(value),
    }
}

#[test]
fn wait_reports_group_under_wait_before_footer_after_late_arrival() {
    let session = SessionId::new("wait-group-live");
    let agent = AgentId::new("wait-group-agent");
    let turn = TurnId::new("wait-group-turn");
    let mut model = live_model(&session);
    let report_a = report_id("task-a", "exec-a");
    let report_b = report_id("task-b", "exec-b");

    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report_a.clone(), report_b.clone()];
    wait.turn_interval = Some(turn_interval(
        "wait-record",
        0,
        Some("exec-wait"),
        33,
    ));
    write_presentation(&mut model, &session, &wait);
    assert_eq!(
        nonempty_rows(&model),
        vec![succeeded_header("Wait", "bgtask_wait"), "out 33".to_string()]
    );

    let report_b_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_b,
        "call-b",
        "Report B",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_b_presentation);
    assert_eq!(
        nonempty_rows(&model),
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report B", "spawn_subagent"),
            "out 33".to_string(),
        ]
    );

    let report_a_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_a,
        "call-a",
        "Report A",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_a_presentation);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report A", "spawn_subagent"),
            succeeded_header("Report B", "spawn_subagent"),
            "out 33".to_string(),
        ]
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.starts_with("✓ Report"))
            .count(),
        2
    );
    assert_eq!(rows.iter().filter(|row| row.as_str() == "out 33").count(), 1);
}

#[test]
fn wait_report_grouping_reprojects_reports_that_arrived_before_wait() {
    let session = SessionId::new("wait-group-before");
    let agent = AgentId::new("wait-group-before-agent");
    let turn = TurnId::new("wait-group-before-turn");
    let mut model = live_model(&session);
    let report_a = report_id("task-a", "exec-a");
    let report_b = report_id("task-b", "exec-b");

    let report_b_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_b,
        "call-b",
        "Report B",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let report_a_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_a,
        "call-a",
        "Report A",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_b_presentation);
    write_presentation(&mut model, &session, &report_a_presentation);
    assert_eq!(
        nonempty_rows(&model),
        vec![
            succeeded_header("Report B", "spawn_subagent"),
            succeeded_header("Report A", "spawn_subagent"),
        ]
    );

    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report_a, report_b];
    wait.turn_interval = Some(turn_interval("wait-record", 0, Some("exec-wait"), 7));
    write_presentation(&mut model, &session, &wait);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report A", "spawn_subagent"),
            succeeded_header("Report B", "spawn_subagent"),
            "out 7".to_string(),
        ]
    );
    assert_eq!(rows.iter().filter(|row| row.as_str() == "out 7").count(), 1);
}

#[test]
fn multiple_and_repeated_waits_display_each_report_once_at_the_earliest_wait() {
    let session = SessionId::new("wait-group-repeated");
    let agent = AgentId::new("wait-group-repeated-agent");
    let turn = TurnId::new("wait-group-repeated-turn");
    let mut model = live_model(&session);
    let report_one = report_id("task-1", "exec-1");
    let report_two = report_id("task-2", "exec-2");

    let mut first = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait-1",
        "call-wait-1",
        "First wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    first.consumed_report_execution_ids = vec![report_one.clone(), report_two.clone()];
    let mut second = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait-2",
        "call-wait-2",
        "Second wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    second.consumed_report_execution_ids = vec![report_two.clone(), report_one.clone()];
    write_presentation(&mut model, &session, &first);
    write_presentation(&mut model, &session, &second);

    let report_two_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_two,
        "call-2",
        "Report Two",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let report_one_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_one,
        "call-1",
        "Report One",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_two_presentation);
    write_presentation(&mut model, &session, &report_one_presentation);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("First wait", "bgtask_wait"),
            succeeded_header("Report One", "spawn_subagent"),
            succeeded_header("Report Two", "spawn_subagent"),
            succeeded_header("Second wait", "bgtask_wait"),
        ]
    );
    for header in [
        succeeded_header("First wait", "bgtask_wait"),
        succeeded_header("Second wait", "bgtask_wait"),
        succeeded_header("Report One", "spawn_subagent"),
        succeeded_header("Report Two", "spawn_subagent"),
    ] {
        assert_eq!(
            rows.iter()
                .filter(|row| row.as_str() == header.as_str())
                .count(),
            1,
            "duplicate row {header:?} in {rows:?}"
        );
    }
}

#[test]
fn parallel_batch_keeps_wait_reports_before_later_tools_and_batch_footer() {
    let session = SessionId::new("wait-group-parallel");
    let agent = AgentId::new("wait-group-parallel-agent");
    let turn = TurnId::new("wait-group-parallel-turn");
    let mut model = live_model(&session);
    let report = report_id("task-p", "exec-p");
    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report.clone()];
    let mut other = presentation(
        &session,
        &agent,
        &turn,
        "exec-other",
        "call-other",
        "Other tool",
        "echo",
        ToolPresentationStatus::Succeeded,
        1,
    );
    other.turn_interval = Some(turn_interval(
        "batch-record",
        0,
        Some("exec-other"),
        44,
    ));
    write_presentation(&mut model, &session, &wait);
    write_presentation(&mut model, &session, &other);
    let report_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report,
        "call-p",
        "Report P",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_presentation);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report P", "spawn_subagent"),
            succeeded_header("Other tool", "echo"),
            "out 44".to_string(),
        ]
    );
}

#[test]
fn nested_wait_reports_group_recursively_without_duplication() {
    let session = SessionId::new("wait-group-nested");
    let agent = AgentId::new("wait-group-nested-agent");
    let turn = TurnId::new("wait-group-nested-turn");
    let mut model = live_model(&session);
    let report_one = report_id("task-1", "exec-1");
    let report_two = report_id("task-2", "exec-2");
    let report_three = report_id("task-3", "exec-3");

    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report_one.clone(), report_two.clone()];
    write_presentation(&mut model, &session, &wait);

    let mut nested = presentation(
        &session,
        &agent,
        &turn,
        &report_one,
        "call-1",
        "Wait report",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    nested.consumed_report_execution_ids = vec![report_three.clone()];
    let report_two_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_two,
        "call-2",
        "Report Two",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let report_three_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report_three,
        "call-3",
        "Report Three",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_two_presentation);
    write_presentation(&mut model, &session, &nested);
    write_presentation(&mut model, &session, &report_three_presentation);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Wait report", "bgtask_wait"),
            succeeded_header("Report Three", "spawn_subagent"),
            succeeded_header("Report Two", "spawn_subagent"),
        ]
    );
    for row in &rows {
        assert_eq!(
            rows.iter().filter(|candidate| *candidate == row).count(),
            1,
            "duplicate row {row:?} in {rows:?}"
        );
    }
}

#[test]
fn cyclic_report_wait_links_do_not_recurse_or_duplicate() {
    let session = SessionId::new("wait-group-cycle");
    let agent = AgentId::new("wait-group-cycle-agent");
    let turn = TurnId::new("wait-group-cycle-turn");
    let mut model = live_model(&session);
    let report_a = report_id("task-a", "exec-a");
    let report_b = report_id("task-b", "exec-b");

    let mut first = presentation(
        &session,
        &agent,
        &turn,
        &report_a,
        "call-a",
        "Report A",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    first.consumed_report_execution_ids = vec![report_b.clone()];
    let mut second = presentation(
        &session,
        &agent,
        &turn,
        &report_b,
        "call-b",
        "Report B",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    second.consumed_report_execution_ids = vec![report_a];
    write_presentation(&mut model, &session, &first);
    write_presentation(&mut model, &session, &second);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Report A", "spawn_subagent"),
            succeeded_header("Report B", "spawn_subagent"),
        ]
    );
    for row in &rows {
        assert_eq!(
            rows.iter().filter(|candidate| *candidate == row).count(),
            1,
            "duplicate row {row:?} in {rows:?}"
        );
    }
}

#[test]
fn missing_links_and_unmatched_reports_keep_identity_only_fallbacks() {
    let session = SessionId::new("wait-group-missing");
    let agent = AgentId::new("wait-group-missing-agent");
    let turn = TurnId::new("wait-group-missing-turn");
    let mut model = live_model(&session);
    let unmatched = report_id("task-other", "exec-other");
    let matched = report_id("task-matched", "exec-matched");

    let unmatched_presentation = presentation(
        &session,
        &agent,
        &turn,
        &unmatched,
        "call-shared",
        "Unrelated report",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &unmatched_presentation);

    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report_id("task-missing", "exec-gone"), matched.clone()];
    write_presentation(&mut model, &session, &wait);

    let matched_presentation = presentation(
        &session,
        &agent,
        &turn,
        &matched,
        "call-shared",
        "Matched report",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &matched_presentation);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Unrelated report", "spawn_subagent"),
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Matched report", "spawn_subagent"),
        ]
    );
    let matched_header = succeeded_header("Matched report", "spawn_subagent");
    assert_eq!(
        rows.iter()
            .filter(|row| row.as_str() == matched_header.as_str())
            .count(),
        1
    );
}

#[test]
fn replay_projects_wait_reports_from_stored_history_in_protocol_order() {
    let session = SessionId::new("wait-group-replay");
    let root_agent = AgentId::new(format!("{}.agent-0", session.0));
    let turn = TurnId::new("wait-group-replay-turn");
    let report_a = report_id("task-a", "exec-a");
    let report_b = report_id("task-b", "exec-b");
    let mut wait = presentation(
        &session,
        &root_agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report_a.clone(), report_b.clone()];
    let report_a_presentation = presentation(
        &session,
        &root_agent,
        &turn,
        &report_a,
        "call-a",
        "Report A",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let report_b_presentation = presentation(
        &session,
        &root_agent,
        &turn,
        &report_b,
        "call-b",
        "Report B",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let messages = vec![
        system_report_message(&report_b_presentation),
        system_report_message(&report_a_presentation),
        tool_message(&wait, "call-wait"),
    ];
    let mut model = live_model(&session);
    assert!(model.seed_session_history(&session, &messages));
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report A", "spawn_subagent"),
            succeeded_header("Report B", "spawn_subagent"),
        ]
    );
}

#[test]
fn child_inspection_projects_wait_reports_in_protocol_order() {
    let session = SessionId::new("wait-group-child");
    let child_agent = AgentId::new("wait-group-child-agent");
    let parent_agent = AgentId::new("wait-group-parent-agent");
    let turn = TurnId::new("wait-group-child-turn");
    let report_a = report_id("task-a", "exec-a");
    let report_b = report_id("task-b", "exec-b");
    let mut wait = presentation(
        &session,
        &child_agent,
        &turn,
        "exec-child-wait",
        "call-wait",
        "Child wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.is_root = false;
    wait.parent_execution_id = Some("parent-exec".to_string());
    wait.consumed_report_execution_ids = vec![report_a.clone(), report_b.clone()];
    let mut report_a_presentation = presentation(
        &session,
        &child_agent,
        &turn,
        &report_a,
        "call-a",
        "Report A",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    report_a_presentation.is_root = false;
    report_a_presentation.parent_execution_id = Some("parent-exec".to_string());
    let mut report_b_presentation = presentation(
        &session,
        &child_agent,
        &turn,
        &report_b,
        "call-b",
        "Report B",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    report_b_presentation.is_root = false;
    report_b_presentation.parent_execution_id = Some("parent-exec".to_string());
    let view = SubagentView {
        summary: SubagentSummary {
            child_agent_id: child_agent,
            parent_agent_id: parent_agent,
            role: Some("subagent".to_string()),
            title: None,
            context_mode: ContextMode::Isolated,
            running: false,
            task_summary: None,
            created_at: None,
            resumed_at: None,
            failed: Some(false),
            retryable: Some(false),
        },
        messages: vec![
            subagent_message(Role::System, report_b_presentation),
            subagent_message(Role::System, report_a_presentation),
            subagent_message(Role::Tool, wait),
        ],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    let parent = live_model(&session);
    let inspection = super::subagent_inspection::SubagentInspection::new(&parent, &view, None);
    let rows = nonempty_rows(&inspection.transcript);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Child wait", "bgtask_wait"),
            succeeded_header("Report A", "spawn_subagent"),
            succeeded_header("Report B", "spawn_subagent"),
        ]
    );
}

#[test]
fn parallel_wait_reports_follow_owner_invocation_order_before_batch_footer() {
    let session = SessionId::new("batch-order-live");
    let agent = AgentId::new("batch-order-live-agent");
    let turn = TurnId::new("batch-order-live-turn");
    let mut model = live_model(&session);
    let record_id = "batch-order-live-record";
    let wait_execution = rcode_protocol::tool_invocation_execution_id(record_id, 1, 0);
    let other_execution = rcode_protocol::tool_invocation_execution_id(record_id, 1, 1);
    let report = report_id("task-batch", "exec-batch");

    let mut other_running = presentation(
        &session,
        &agent,
        &turn,
        &other_execution,
        "call-other",
        "Other tool",
        "echo",
        ToolPresentationStatus::Running,
        1,
    );
    write_presentation(&mut model, &session, &other_running);
    let started = nonempty_rows(&model);
    assert_eq!(started.len(), 1);
    assert!(started[0].ends_with("Other tool · echo · running"));

    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        &wait_execution,
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report.clone()];
    write_presentation(&mut model, &session, &wait);
    let waiting = nonempty_rows(&model);
    assert_eq!(waiting.len(), 2);
    assert_eq!(waiting[0], succeeded_header("Wait", "bgtask_wait"));
    assert!(waiting[1].ends_with("Other tool · echo · running"));

    let report_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report,
        "call-report",
        "Report Batch",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_presentation);
    let regrouped = nonempty_rows(&model);
    assert_eq!(regrouped.len(), 3);
    assert_eq!(regrouped[0], succeeded_header("Wait", "bgtask_wait"));
    assert_eq!(
        regrouped[1],
        succeeded_header("Report Batch", "spawn_subagent")
    );
    assert!(regrouped[2].ends_with("Other tool · echo · running"));

    other_running.revision = 2;
    other_running.status = ToolPresentationStatus::Succeeded;
    other_running.summary = "succeeded".to_string();
    other_running.turn_interval = Some(turn_interval(
        record_id,
        0,
        Some(&other_execution),
        55,
    ));
    write_presentation(&mut model, &session, &other_running);
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report Batch", "spawn_subagent"),
            succeeded_header("Other tool", "echo"),
            "out 55".to_string(),
        ]
    );
}

#[test]
fn replay_batch_order_and_wait_reports_use_owner_invocation_identity() {
    let session = SessionId::new("batch-order-replay");
    let root_agent = AgentId::new(format!("{}.agent-0", session.0));
    let turn = TurnId::new("batch-order-replay-turn");
    let record_id = "batch-order-replay-record";
    let wait_execution = rcode_protocol::tool_invocation_execution_id(record_id, 2, 0);
    let other_execution = rcode_protocol::tool_invocation_execution_id(record_id, 2, 1);
    let report = report_id("task-replay-batch", "exec-replay-batch");

    let mut wait = presentation(
        &session,
        &root_agent,
        &turn,
        &wait_execution,
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report.clone()];
    let report_presentation = presentation(
        &session,
        &root_agent,
        &turn,
        &report,
        "call-report",
        "Report Replay",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let other = presentation(
        &session,
        &root_agent,
        &turn,
        &other_execution,
        "call-other",
        "Other tool",
        "echo",
        ToolPresentationStatus::Succeeded,
        1,
    );
    let messages = vec![
        tool_message(&other, "call-other"),
        tool_message(&wait, "call-wait"),
        system_report_message(&report_presentation),
    ];
    let mut model = live_model(&session);
    assert!(model.seed_session_history(&session, &messages));

    let metrics_record_id = "batch-order-replay-metrics";
    let interval = TurnInterval {
        record_id: metrics_record_id.to_string(),
        index: 0,
        tool_execution_id: Some(other_execution),
        duration_ms: 300,
        completed_at_ms: 1_700_000_000_000,
        totals: interval_totals(55),
    };
    let metric = TurnMetricsView {
        record: TurnMetricsRecord {
            record_id: metrics_record_id.to_string(),
            parent_record_id: None,
            agent_id: root_agent,
            turn_id: turn,
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 1_700_000_000_000,
            duration_ms: 300,
            totals: interval_totals(55),
            intervals: vec![interval],
            response_ledger: true,
        },
        total_tokens: None,
    };
    assert!(model.hydrate_turn_footer_metrics(&session, vec![metric]));
    let rows = nonempty_rows(&model);
    assert_eq!(
        rows,
        vec![
            succeeded_header("Wait", "bgtask_wait"),
            succeeded_header("Report Replay", "spawn_subagent"),
            succeeded_header("Other tool", "echo"),
            "out 55".to_string(),
        ]
    );
}

#[test]
fn ordinary_scroll_reuses_cached_report_group_order_without_scanning() {
    let session = SessionId::new("wait-group-scroll");
    let agent = AgentId::new("wait-group-scroll-agent");
    let turn = TurnId::new("wait-group-scroll-turn");
    let mut model = live_model(&session);
    let report = report_id("task-scroll", "exec-scroll");
    let mut wait = presentation(
        &session,
        &agent,
        &turn,
        "exec-wait",
        "call-wait",
        "Wait",
        "bgtask_wait",
        ToolPresentationStatus::Succeeded,
        1,
    );
    wait.consumed_report_execution_ids = vec![report.clone()];
    write_presentation(&mut model, &session, &wait);
    let report_presentation = presentation(
        &session,
        &agent,
        &turn,
        &report,
        "call-report",
        "Report Scroll",
        "spawn_subagent",
        ToolPresentationStatus::Succeeded,
        1,
    );
    write_presentation(&mut model, &session, &report_presentation);
    let _ = nonempty_rows(&model);
    let builds_after_projection = model.streams.display_order_builds.get();
    assert!(builds_after_projection >= 1);
    model.viewport_height = 2;
    model.transcript_viewport_width = 80;
    model.viewport_width = 80;
    let _ = model.scroll_transcript(ScrollMotion::LineUp);
    let _ = model.scroll_transcript(ScrollMotion::PageUp);
    let _ = model.scroll_transcript(ScrollMotion::LineDown);
    let _ = model.scroll_transcript(ScrollMotion::PageDown);
    assert_eq!(
        model.streams.display_order_builds.get(),
        builds_after_projection,
        "ordinary scroll must not rebuild the grouped display order"
    );
}
