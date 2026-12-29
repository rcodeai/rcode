//! TUI-only projections of shared status-provider values (`CLI-API-07`).

use crate::state::CliState;
use rcode_protocol::{
    project_status_value, status_variable_declarations, StatusDisplayInput, TurnMetricsSummary,
};
use std::collections::BTreeMap;


#[cfg(test)]
fn project_tui_status(
    items: &mut BTreeMap<String, String>,
    state: &CliState,
    summary: Option<&TurnMetricsSummary>,
    live_session_count: Option<usize>,
) {
    project_tui_status_with_context(items, state, summary, live_session_count, None);
}

/// Keeps the shared registry untouched while projecting focused, ID-free TUI values.
pub(crate) fn project_tui_status_with_context(
    items: &mut BTreeMap<String, String>,
    state: &CliState,
    summary: Option<&TurnMetricsSummary>,
    live_session_count: Option<usize>,
    context: Option<&rcode_protocol::ContextStatus>,
) {
    let focused_meta = state.focused.as_ref().and_then(|focused| {
        state.sessions.iter().find(|meta| &meta.session_id == focused)
    });
    let input = StatusDisplayInput {
        session_id: state.focused.as_ref(),
        title: focused_meta.and_then(|meta| meta.title.as_deref()),
        role: focused_meta.and_then(|meta| meta.main_role()),
        created_at_ms: focused_meta.map(|meta| meta.created_at_ms),
        busy: state
            .focused
            .as_ref()
            .map(|focused| state.busy.contains(focused)),
        turn_active: state
            .focused
            .as_ref()
            .map(|focused| state.active_turns.contains_key(focused)),
        primary_model: None,
        config_version: None,
        background_busy_count: None,
        summary,
        live_session_count,
        context,
    };

    for declaration in status_variable_declarations() {
        let Some(value) = project_status_value(
            &input,
            declaration.key,
            state.sessions.iter().map(|meta| &meta.session_id),
        ) else {
            continue;
        };
        items.insert(declaration.key.to_string(), value.into_owned());
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        AgentId, SessionId, SessionMeta, TurnCompletionStatus, TurnId, TurnMetricCount,
        TurnMetricsRecord, TurnMetricsTotals,
    };

    fn meta(id: &str, title: Option<&str>) -> SessionMeta {
        SessionMeta {
            session_id: SessionId::new(id),
            title: title.map(str::to_string),
            created_at_ms: 1,
            directory: None,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn context_status_uses_focused_measured_window_ctx_acc_02() {
        let mut state = CliState::default();
        state.focused = Some(SessionId::new("session"));
        let mut context = rcode_protocol::ContextStatus {
            observation: Some(rcode_protocol::ContextObservation {
                model: rcode_protocol::ModelSpec {
                    provider: "provider".into(),
                    model: "model".into(),
                    thinking_level: None,
                },
                input_tokens: Some(20),
                output_tokens: Some(5),
                context_window: Some(100),
            }),
            used_tokens: Some(25),
            input_budget: Some(85),
        };
        let mut items = BTreeMap::new();
        project_tui_status_with_context(&mut items, &state, None, None, Some(&context));
        assert_eq!(items.get("context").map(String::as_str), Some("25/100"));
        items.clear();
        context.used_tokens = None;
        project_tui_status_with_context(&mut items, &state, None, None, Some(&context));
        assert!(!items.contains_key("context"));
    }

    #[test]
    fn focus_labels_are_safe_and_background_values_are_unchanged() {
        let id = SessionId::new("session-full-123");
        let mut state = CliState::default();
        state.sessions = vec![meta(&id.0, None)];
        state.focused = Some(id.clone());
        state.busy.insert(id.clone());
        let shared = BTreeMap::from([
            ("session".to_string(), id.0.clone()),
            ("turn_status".to_string(), format!("turn running in {}", id.0)),
            ("background_busy".to_string(), "2 background session(s) busy".to_string()),
            ("model".to_string(), "provider-model".to_string()),
            ("config_version".to_string(), "provider-version".to_string()),
            ("recorded_root_turns".to_string(), "provider-summary".to_string()),
        ]);
        let mut display = shared.clone();
        project_tui_status(&mut display, &state, None, None);
        assert_eq!(display["session"], "session");
        assert_eq!(display["turn_status"], "turn running");
        assert_eq!(display["session_state"], "busy");
        assert_eq!(display["background_busy"], "2 background session(s) busy");
        assert_eq!(display["model"], "provider-model");
        assert_eq!(display["config_version"], "provider-version");
        assert_eq!(display["recorded_root_turns"], "provider-summary");
        assert_eq!(shared["session"], id.0);

        state.sessions[0].title = Some("friendly title".to_string());
        display = shared.clone();
        project_tui_status(&mut display, &state, None, None);
        assert_eq!(display["session"], "friendly title");
        state.sessions[0].title = Some(format!("title with {}", id.0));
        display = shared.clone();
        project_tui_status(&mut display, &state, None, None);
        assert_eq!(display["session"], "session");

        state.focused = None;
        display = shared;
        display.remove("session");
        display.remove("turn_status");
        project_tui_status(&mut display, &state, None, None);
        assert_eq!(display.get("session"), None);
        assert_eq!(display.get("turn_status"), None);
        assert_eq!(display["session_state"], "unknown");
        assert_eq!(display["background_busy"], "2 background session(s) busy");
    }

    #[test]
    fn role_projects_frozen_main_role_name_for_focused_session() {
        let id = SessionId::new("session-roled");
        let mut focused = meta(&id.0, Some("roled"));
        focused.extra.insert(
            "session_settings_v1".to_string(),
            serde_json::json!({
                "agent_runtime.roles": {
                    "name": "reviewer",
                    "config": {}
                }
            }),
        );
        let mut state = CliState::default();
        state.sessions = vec![focused];
        state.focused = Some(id.clone());
        let mut items = BTreeMap::new();
        project_tui_status(&mut items, &state, None, None);
        assert_eq!(items["role"], "reviewer");

        state.sessions[0].extra.insert(
            "session_settings_v1".to_string(),
            serde_json::json!({"agent_runtime.roles": null}),
        );
        items.clear();
        project_tui_status(&mut items, &state, None, None);
        assert_eq!(items.get("role").map(String::as_str), Some(""));

        state.focused = None;
        items.clear();
        project_tui_status(&mut items, &state, None, None);
        assert_eq!(items.get("role"), None);
    }

    #[test]
    fn metric_placeholders_preserve_coverage_and_lower_bounds() {
        let id = SessionId::new("session-metrics");
        let mut state = CliState::default();
        let mut focused_meta = meta(&id.0, Some("safe title"));
        focused_meta.created_at_ms = 1234;
        state.sessions = vec![focused_meta];
        state.focused = Some(id.clone());
        state.active_turns.insert(id.clone(), TurnId::new("turn-active"));

        let mut totals = TurnMetricsTotals {
            completed_responses: 4,
            tool_successes: 5,
            tool_failures: 6,
            input_tokens: TurnMetricCount {
                known_sum: 10,
                reported_responses: 4,
                overflowed: false,
            },
            output_tokens: TurnMetricCount {
                known_sum: 20,
                reported_responses: 3,
                overflowed: false,
            },
            cache_read_input_tokens: TurnMetricCount {
                known_sum: 0,
                reported_responses: 4,
                overflowed: false,
            },
            cache_write_input_tokens: TurnMetricCount {
                known_sum: 8,
                reported_responses: 0,
                overflowed: false,
            },
            uncached_input_tokens: TurnMetricCount {
                known_sum: 10,
                reported_responses: 4,
                overflowed: false,
            },
            stream_output: None,
            request_output: None,
            cache_usage: None,
        };
        let child_totals = TurnMetricsTotals {
            completed_responses: 2,
            tool_successes: u64::MAX,
            tool_failures: 1,
            input_tokens: TurnMetricCount {
                known_sum: 3,
                reported_responses: 2,
                overflowed: false,
            },
            output_tokens: TurnMetricCount {
                known_sum: 4,
                reported_responses: 1,
                overflowed: false,
            },
            cache_read_input_tokens: TurnMetricCount {
                known_sum: 0,
                reported_responses: 2,
                overflowed: false,
            },
            cache_write_input_tokens: TurnMetricCount {
                known_sum: 9,
                reported_responses: 2,
                overflowed: true,
            },
            uncached_input_tokens: TurnMetricCount {
                known_sum: 3,
                reported_responses: 2,
                overflowed: false,
            },
            stream_output: None,
            request_output: None,
            cache_usage: None,
        };
        let mut summary = TurnMetricsSummary {
            root_turns: 2,
            subagent_turns: 3,
            totals,
            subagent_totals: Some(child_totals),
            last_root_turn: Some(TurnMetricsRecord {
                record_id: "root-record".to_string(),
                parent_record_id: None,
                agent_id: AgentId::new("root"),
                turn_id: TurnId::new("turn-root"),
                status: TurnCompletionStatus::MaxIterationsReached,
                completed_at_ms: 9876,
                duration_ms: 42,
                totals: TurnMetricsTotals::default(),
                intervals: Vec::new(),
                response_ledger: false,
            }),
        };
        let mut items = BTreeMap::new();
        project_tui_status(&mut items, &state, Some(&summary), Some(7));

        assert_eq!(items["session"], "safe title");
        assert_eq!(items["session_state"], "busy");
        assert_eq!(items["session_created_at_ms"], "1234");
        assert_eq!(items["live_session_count"], "7");
        assert_eq!(items["last_root_turn_status"], "max_iterations_reached");
        assert_eq!(items["last_root_turn_completed_at_ms"], "9876");
        assert_eq!(items["last_root_turn_duration_ms"], "42");
        assert_eq!(items["recorded_root_turns"], "2");
        assert_eq!(items["recorded_subagent_turns"], "3");
        assert_eq!(items["provider_completed_responses"], "4");
        assert_eq!(items["tool_successes"], "5");
        assert_eq!(items["tool_failures"], "6");
        assert_eq!(items["input_tokens"], "10");
        assert_eq!(items["output_tokens"], "≥20");
        assert_eq!(items["cache_read_input_tokens"], "0");
        assert_eq!(
            items
                .get("cache_write_input_tokens")
                .map_or("", String::as_str),
            ""
        );
        assert!(!items.contains_key("cache_write_input_tokens"));
        assert_eq!(items["subagent_provider_completed_responses"], "2");
        assert_eq!(
            items["subagent_tool_successes"],
            format!("≥{}", u64::MAX)
        );
        assert_eq!(items["subagent_tool_failures"], "1");
        assert_eq!(items["subagent_input_tokens"], "3");
        assert_eq!(items["subagent_output_tokens"], "≥4");
        assert_eq!(items["subagent_cache_read_input_tokens"], "0");
        assert_eq!(items["subagent_cache_write_input_tokens"], "≥9");

        totals.completed_responses = u64::MAX;
        summary.root_turns = u64::MAX;
        summary.totals = totals;
        summary.subagent_totals = None;
        summary.last_root_turn = None;
        items.clear();
        project_tui_status(&mut items, &state, Some(&summary), None);
        assert_eq!(items["recorded_root_turns"], format!("≥{}", u64::MAX));
        assert_eq!(items["input_tokens"], format!("≥{}", 10));
        assert_eq!(items.get("live_session_count").map_or("", String::as_str), "");
        assert_eq!(items.get("last_root_turn_status").map_or("", String::as_str), "");
        assert_eq!(items.get("last_root_turn_completed_at_ms").map_or("", String::as_str), "");
        assert_eq!(items.get("last_root_turn_duration_ms").map_or("", String::as_str), "");
        assert_eq!(items.get("subagent_provider_completed_responses").map_or("", String::as_str), "");
        assert_eq!(items.get("subagent_input_tokens").map_or("", String::as_str), "");

        items.clear();
        project_tui_status(&mut items, &state, None, None);
        assert_eq!(items.get("recorded_root_turns").map_or("", String::as_str), "");
        assert_eq!(items.get("provider_completed_responses").map_or("", String::as_str), "");
        assert_eq!(items.get("input_tokens").map_or("", String::as_str), "");
    }
}
