//! Runtime-owned bar providers and declarations (`AGT-API-10`, `PROTO-API-09`, `PROTO-API-11`).
//!
//! Every provider is a synchronous pure projection from `StatusDisplayInput`; path labels use
//! the owner's startup-captured home and the fenced `StatusPaths` snapshot without I/O.

use rcode_core::CoreResult;
use rcode_protocol::{
    cache_rate_value, lower_bound_counter, metric_count_value, safe_status_title, status_path_label,
    turn_completion_label, StatusBarItemProvider, StatusBarRegistry, StatusDisplayInput,
    StatusValueDemand, StatusValueKind, StatusVariableDeclaration, TurnMetricsSummary,
};
use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const EMPTY_DEMAND: StatusValueDemand = StatusValueDemand {
    session_metadata: false,
    session_activity: false,
    background_busy_count: false,
    primary_model: false,
    config_version: false,
    live_session_count: false,
    turn_metrics_summary: false,
    context: false,
    paths: false,
};

const SESSION_METADATA_DEMAND: StatusValueDemand = StatusValueDemand {
    session_metadata: true,
    ..EMPTY_DEMAND
};
const SESSION_ACTIVITY_DEMAND: StatusValueDemand = StatusValueDemand {
    session_activity: true,
    ..EMPTY_DEMAND
};
const SESSION_METADATA_ACTIVITY_DEMAND: StatusValueDemand = StatusValueDemand {
    session_metadata: true,
    session_activity: true,
    ..EMPTY_DEMAND
};
const PRIMARY_MODEL_DEMAND: StatusValueDemand = StatusValueDemand {
    primary_model: true,
    ..EMPTY_DEMAND
};
const LIVE_SESSION_COUNT_DEMAND: StatusValueDemand = StatusValueDemand {
    live_session_count: true,
    ..EMPTY_DEMAND
};
const BACKGROUND_BUSY_COUNT_DEMAND: StatusValueDemand = StatusValueDemand {
    background_busy_count: true,
    ..EMPTY_DEMAND
};
const TURN_METRICS_SUMMARY_DEMAND: StatusValueDemand = StatusValueDemand {
    turn_metrics_summary: true,
    ..EMPTY_DEMAND
};
const PATHS_DEMAND: StatusValueDemand = StatusValueDemand {
    paths: true,
    ..EMPTY_DEMAND
};

/// One runtime-owned status key with its static declaration and pure projection rules.
#[derive(Clone, Copy, Debug)]
enum StatusKey {
    Session,
    Role,
    SessionCreatedAtMs,
    SessionDir,
    SessionDirName,
    Model,
    Busy,
    SessionState,
    TurnStatus,
    LiveSessionCount,
    BackgroundBusyCount,
    LastRootTurnStatus,
    LastRootTurnCompletedAtMs,
    LastRootTurnDurationMs,
    RecordedRootTurns,
    RecordedSubagentTurns,
    ProviderCompletedResponses,
    ToolSuccesses,
    ToolFailures,
    InputTokens,
    OutputTokens,
    CacheRate,
    CacheReadInputTokens,
    CacheWriteInputTokens,
    SubagentProviderCompletedResponses,
    SubagentToolSuccesses,
    SubagentToolFailures,
    SubagentInputTokens,
    SubagentOutputTokens,
    SubagentCacheReadInputTokens,
    SubagentCacheWriteInputTokens,
}

impl StatusKey {
    const ALL: [Self; 31] = [
        Self::Session,
        Self::Role,
        Self::SessionCreatedAtMs,
        Self::SessionDir,
        Self::SessionDirName,
        Self::Model,
        Self::Busy,
        Self::SessionState,
        Self::TurnStatus,
        Self::LiveSessionCount,
        Self::BackgroundBusyCount,
        Self::LastRootTurnStatus,
        Self::LastRootTurnCompletedAtMs,
        Self::LastRootTurnDurationMs,
        Self::RecordedRootTurns,
        Self::RecordedSubagentTurns,
        Self::ProviderCompletedResponses,
        Self::ToolSuccesses,
        Self::ToolFailures,
        Self::InputTokens,
        Self::OutputTokens,
        Self::CacheRate,
        Self::CacheReadInputTokens,
        Self::CacheWriteInputTokens,
        Self::SubagentProviderCompletedResponses,
        Self::SubagentToolSuccesses,
        Self::SubagentToolFailures,
        Self::SubagentInputTokens,
        Self::SubagentOutputTokens,
        Self::SubagentCacheReadInputTokens,
        Self::SubagentCacheWriteInputTokens,
    ];

    fn declaration(self) -> StatusVariableDeclaration {
        let (key, description, kind, demand) = match self {
            Self::Session => (
                "session",
                "focused session title or generic session label",
                StatusValueKind::Text,
                SESSION_METADATA_DEMAND,
            ),
            Self::Role => (
                "role",
                "frozen main role name for the focused session",
                StatusValueKind::Text,
                SESSION_METADATA_DEMAND,
            ),
            Self::SessionCreatedAtMs => (
                "session_created_at_ms",
                "focused session creation time in Unix milliseconds",
                StatusValueKind::Timestamp,
                SESSION_METADATA_DEMAND,
            ),
            Self::SessionDir => (
                "session_dir",
                "focused session directory with captured home abbreviated to ~",
                StatusValueKind::Text,
                PATHS_DEMAND,
            ),
            Self::SessionDirName => (
                "session_dir_name",
                "basename of the focused session directory",
                StatusValueKind::Text,
                PATHS_DEMAND,
            ),
            Self::Model => (
                "model",
                "effective primary model specification for the focused session",
                StatusValueKind::Text,
                PRIMARY_MODEL_DEMAND,
            ),
            Self::Busy => (
                "busy",
                "whether the focused session is busy",
                StatusValueKind::Text,
                SESSION_ACTIVITY_DEMAND,
            ),
            Self::SessionState => (
                "session_state",
                "busy or idle state of the focused session when known",
                StatusValueKind::Text,
                SESSION_METADATA_ACTIVITY_DEMAND,
            ),
            Self::TurnStatus => (
                "turn_status",
                "active turn status for the focused session",
                StatusValueKind::Text,
                SESSION_METADATA_ACTIVITY_DEMAND,
            ),
            Self::LiveSessionCount => (
                "live_session_count",
                "number of live sessions",
                StatusValueKind::Count,
                LIVE_SESSION_COUNT_DEMAND,
            ),
            Self::BackgroundBusyCount => (
                "background_busy_count",
                "number of busy live sessions other than the focused session",
                StatusValueKind::Count,
                BACKGROUND_BUSY_COUNT_DEMAND,
            ),
            Self::LastRootTurnStatus => (
                "last_root_turn_status",
                "status of the last recorded root turn for the focused session",
                StatusValueKind::Text,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::LastRootTurnCompletedAtMs => (
                "last_root_turn_completed_at_ms",
                "completion time of the last recorded root turn in Unix milliseconds",
                StatusValueKind::Timestamp,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::LastRootTurnDurationMs => (
                "last_root_turn_duration_ms",
                "duration of the last recorded root turn in milliseconds",
                StatusValueKind::Duration,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::RecordedRootTurns => (
                "recorded_root_turns",
                "number of recorded root turns for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::RecordedSubagentTurns => (
                "recorded_subagent_turns",
                "number of recorded subagent turns for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::ProviderCompletedResponses => (
                "provider_completed_responses",
                "completed provider responses for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::ToolSuccesses => (
                "tool_successes",
                "successful tool calls for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::ToolFailures => (
                "tool_failures",
                "failed tool calls for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::InputTokens => (
                "input_tokens",
                "reported input tokens for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::OutputTokens => (
                "output_tokens",
                "reported output tokens for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::CacheRate => (
                "cache_rate",
                "paired cache-read ratio over input tokens for the focused session",
                StatusValueKind::Ratio,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::CacheReadInputTokens => (
                "cache_read_input_tokens",
                "reported cache-read input tokens for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::CacheWriteInputTokens => (
                "cache_write_input_tokens",
                "reported cache-write input tokens for the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentProviderCompletedResponses => (
                "subagent_provider_completed_responses",
                "completed provider responses for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentToolSuccesses => (
                "subagent_tool_successes",
                "successful tool calls for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentToolFailures => (
                "subagent_tool_failures",
                "failed tool calls for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentInputTokens => (
                "subagent_input_tokens",
                "reported input tokens for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentOutputTokens => (
                "subagent_output_tokens",
                "reported output tokens for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentCacheReadInputTokens => (
                "subagent_cache_read_input_tokens",
                "reported cache-read input tokens for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            Self::SubagentCacheWriteInputTokens => (
                "subagent_cache_write_input_tokens",
                "reported cache-write input tokens for subagents in the focused session",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
        };
        StatusVariableDeclaration {
            key,
            description,
            kind,
            demand,
        }
    }

    fn value(self, input: &StatusDisplayInput<'_>, home: Option<&Path>) -> Option<String> {
        match self {
            Self::Session => {
                let session_id = input.session_id?;
                let title = input.title.and_then(|title| {
                    safe_status_title(title, std::iter::once(session_id))
                });
                Some(
                    title
                        .map(Cow::into_owned)
                        .unwrap_or_else(|| "session".to_string()),
                )
            }
            Self::Role => {
                input.session_id?;
                input.role.map(str::to_string)
            }
            Self::SessionCreatedAtMs => {
                input.session_id?;
                Some(input.created_at_ms?.to_string())
            }
            Self::SessionDir => {
                input.session_id?;
                let directory = input.paths?.directory.as_deref()?;
                Some(status_path_label(directory, home, false))
            }
            Self::SessionDirName => {
                input.session_id?;
                let directory = input.paths?.directory.as_deref()?;
                Some(status_path_label(directory, home, true))
            }
            Self::Model => {
                input.session_id?;
                let model = input.primary_model?;
                Some(sanitize_status_value(model.to_string()))
            }
            Self::Busy => input.busy.map(|busy| if busy { "true" } else { "false" }.to_string()),
            Self::SessionState => {
                input.session_id?;
                if input.busy == Some(true) || input.turn_active == Some(true) {
                    Some("busy".to_string())
                } else if input.created_at_ms.is_some()
                    && input.busy == Some(false)
                    && input.turn_active == Some(false)
                {
                    Some("idle".to_string())
                } else {
                    None
                }
            }
            Self::TurnStatus => {
                input.session_id?;
                if input.busy == Some(true) || input.turn_active == Some(true) {
                    Some("turn running".to_string())
                } else if input.busy == Some(false) && input.turn_active == Some(false) {
                    Some(String::new())
                } else {
                    None
                }
            }
            Self::LiveSessionCount => input.live_session_count.map(|count| count.to_string()),
            Self::BackgroundBusyCount => {
                input.session_id?;
                input.background_busy_count.map(|count| count.to_string())
            }
            _ => {
                input.session_id?;
                project_summary_value(input.summary?, self)
            }
        }
    }
}

fn project_summary_value(summary: &TurnMetricsSummary, key: StatusKey) -> Option<String> {
    match key {
        StatusKey::LastRootTurnStatus => Some(
            turn_completion_label(summary.last_root_turn.as_ref()?.status).to_string(),
        ),
        StatusKey::LastRootTurnCompletedAtMs => Some(
            summary
                .last_root_turn
                .as_ref()?
                .completed_at_ms
                .to_string(),
        ),
        StatusKey::LastRootTurnDurationMs => {
            Some(summary.last_root_turn.as_ref()?.duration_ms.to_string())
        }
        StatusKey::RecordedRootTurns => Some(lower_bound_counter(summary.root_turns).into_owned()),
        StatusKey::RecordedSubagentTurns => {
            Some(lower_bound_counter(summary.subagent_turns).into_owned())
        }
        StatusKey::ProviderCompletedResponses => {
            Some(lower_bound_counter(summary.totals.completed_responses).into_owned())
        }
        StatusKey::ToolSuccesses => {
            Some(lower_bound_counter(summary.totals.tool_successes).into_owned())
        }
        StatusKey::ToolFailures => {
            Some(lower_bound_counter(summary.totals.tool_failures).into_owned())
        }
        StatusKey::InputTokens => metric_count_value(
            summary.totals.input_tokens,
            summary.totals.completed_responses,
        )
        .map(Cow::into_owned),
        StatusKey::OutputTokens => metric_count_value(
            summary.totals.output_tokens,
            summary.totals.completed_responses,
        )
        .map(Cow::into_owned),
        StatusKey::CacheRate => cache_rate_value(
            summary.totals.cache_usage,
            summary.totals.completed_responses,
        ),
        StatusKey::CacheReadInputTokens => metric_count_value(
            summary.totals.cache_read_input_tokens,
            summary.totals.completed_responses,
        )
        .map(Cow::into_owned),
        StatusKey::CacheWriteInputTokens => metric_count_value(
            summary.totals.cache_write_input_tokens,
            summary.totals.completed_responses,
        )
        .map(Cow::into_owned),
        StatusKey::SubagentProviderCompletedResponses => {
            let totals = summary.subagent_totals.as_ref()?;
            Some(lower_bound_counter(totals.completed_responses).into_owned())
        }
        StatusKey::SubagentToolSuccesses => {
            let totals = summary.subagent_totals.as_ref()?;
            Some(lower_bound_counter(totals.tool_successes).into_owned())
        }
        StatusKey::SubagentToolFailures => {
            let totals = summary.subagent_totals.as_ref()?;
            Some(lower_bound_counter(totals.tool_failures).into_owned())
        }
        StatusKey::SubagentInputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.input_tokens, totals.completed_responses)
                .map(Cow::into_owned)
        }
        StatusKey::SubagentOutputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.output_tokens, totals.completed_responses)
                .map(Cow::into_owned)
        }
        StatusKey::SubagentCacheReadInputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.cache_read_input_tokens, totals.completed_responses)
                .map(Cow::into_owned)
        }
        StatusKey::SubagentCacheWriteInputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.cache_write_input_tokens, totals.completed_responses)
                .map(Cow::into_owned)
        }
        _ => None,
    }
}

fn sanitize_status_value(value: String) -> String {
    if !value.chars().any(char::is_control) {
        return value;
    }
    value
        .chars()
        .map(|character| if character.is_control() { ' ' } else { character })
        .collect()
}

struct AgentStatusProvider {
    key: StatusKey,
    home: Option<PathBuf>,
}

impl StatusBarItemProvider for AgentStatusProvider {
    fn declaration(&self) -> StatusVariableDeclaration {
        self.key.declaration()
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        self.key.value(input, self.home.as_deref())
    }
}

/// Registers every runtime-owned bar provider with the shared registry using one captured home.
pub(crate) fn register_status_providers(
    registry: &StatusBarRegistry,
    home: Option<PathBuf>,
) -> CoreResult<()> {
    for key in StatusKey::ALL {
        registry.register(Arc::new(AgentStatusProvider {
            key,
            home: home.clone(),
        }))?;
    }
    Ok(())
}

/// Samples the process home directory once for this owner's lifetime.
pub(crate) fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        AgentId, SessionId, StatusPaths, TurnCacheUsage, TurnCompletionStatus, TurnId,
        TurnMetricCount, TurnMetricsRecord, TurnMetricsSummary, TurnMetricsTotals,
    };

    fn target() -> SessionId {
        SessionId("target".to_string())
    }

    fn project<'a>(key: StatusKey, input: &StatusDisplayInput<'a>) -> Option<String> {
        key.value(input, None)
    }

    #[test]
    fn declarations_cover_exact_owned_keys_kinds_and_demands() {
        let expected: [(&str, StatusValueKind, StatusValueDemand); 31] = [
            ("session", StatusValueKind::Text, SESSION_METADATA_DEMAND),
            ("role", StatusValueKind::Text, SESSION_METADATA_DEMAND),
            (
                "session_created_at_ms",
                StatusValueKind::Timestamp,
                SESSION_METADATA_DEMAND,
            ),
            ("session_dir", StatusValueKind::Text, PATHS_DEMAND),
            ("session_dir_name", StatusValueKind::Text, PATHS_DEMAND),
            ("model", StatusValueKind::Text, PRIMARY_MODEL_DEMAND),
            ("busy", StatusValueKind::Text, SESSION_ACTIVITY_DEMAND),
            (
                "session_state",
                StatusValueKind::Text,
                SESSION_METADATA_ACTIVITY_DEMAND,
            ),
            (
                "turn_status",
                StatusValueKind::Text,
                SESSION_METADATA_ACTIVITY_DEMAND,
            ),
            (
                "live_session_count",
                StatusValueKind::Count,
                LIVE_SESSION_COUNT_DEMAND,
            ),
            (
                "background_busy_count",
                StatusValueKind::Count,
                BACKGROUND_BUSY_COUNT_DEMAND,
            ),
            (
                "last_root_turn_status",
                StatusValueKind::Text,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "last_root_turn_completed_at_ms",
                StatusValueKind::Timestamp,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "last_root_turn_duration_ms",
                StatusValueKind::Duration,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "recorded_root_turns",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "recorded_subagent_turns",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "provider_completed_responses",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "tool_successes",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "tool_failures",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "input_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "output_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "cache_rate",
                StatusValueKind::Ratio,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "cache_read_input_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "cache_write_input_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_provider_completed_responses",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_tool_successes",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_tool_failures",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_input_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_output_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_cache_read_input_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
            (
                "subagent_cache_write_input_tokens",
                StatusValueKind::Count,
                TURN_METRICS_SUMMARY_DEMAND,
            ),
        ];
        let mut declarations: Vec<StatusVariableDeclaration> =
            StatusKey::ALL.iter().map(|key| key.declaration()).collect();
        declarations.sort_by(|left, right| left.key.cmp(right.key));
        let mut expected_sorted = expected
            .iter()
            .map(|(key, kind, demand)| StatusVariableDeclaration {
                key,
                description: "",
                kind: *kind,
                demand: *demand,
            })
            .collect::<Vec<_>>();
        expected_sorted.sort_by(|left, right| left.key.cmp(right.key));
        assert_eq!(declarations.len(), 31);
        for (declaration, expected) in declarations.iter().zip(expected_sorted.iter()) {
            assert_eq!(declaration.key, expected.key);
            assert_eq!(declaration.kind, expected.kind);
            assert_eq!(declaration.demand, expected.demand);
            assert!(!declaration.description.is_empty());
            assert!(!declaration.description.chars().any(char::is_control));
        }
        for declaration in &declarations {
            assert_ne!(declaration.key, "background_busy");
            assert_ne!(declaration.key, "context");
            assert_ne!(declaration.key, "config_version");
        }
    }

    #[test]
    fn registry_selects_registered_base_keys_and_projects_raw_values() {
        let registry = StatusBarRegistry::default();
        register_status_providers(&registry, None).expect("register providers");
        let selection = registry.select([
            "{session}",
            "{background_busy_count|hide_zero} background busy",
            "{live_session_count}",
            "{unknown}",
        ]);
        assert!(selection.demand().background_busy_count);
        assert!(selection.demand().session_metadata);
        assert!(selection.demand().live_session_count);
        let target = target();
        let input = StatusDisplayInput {
            session_id: Some(&target),
            title: Some("Target target"),
            live_session_count: Some(0),
            background_busy_count: Some(0),
            ..StatusDisplayInput::default()
        };
        let values = selection.values(&input);
        assert_eq!(values.get("session").map(String::as_str), Some("session"));
        assert_eq!(
            values.get("background_busy_count").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            values.get("live_session_count").map(String::as_str),
            Some("0")
        );
        assert!(!values.contains_key("unknown"));
    }

    #[test]
    fn session_projection_preserves_focus_safety_and_generic_label() {
        let target = target();
        let focused = StatusDisplayInput {
            session_id: Some(&target),
            title: Some("Target target"),
            created_at_ms: Some(1234),
            busy: Some(false),
            turn_active: Some(false),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project(StatusKey::Session, &focused).as_deref(),
            Some("session")
        );
        let safe_title = String::from("Safe\u{001b}title");
        let titled_input = StatusDisplayInput {
            title: Some(&safe_title),
            ..focused.clone()
        };
        assert_eq!(
            project(StatusKey::Session, &titled_input).as_deref(),
            Some("Safe title")
        );
        let blank = StatusDisplayInput {
            title: Some("   "),
            ..focused.clone()
        };
        assert_eq!(
            project(StatusKey::Session, &blank).as_deref(),
            Some("session")
        );
        let no_focus = StatusDisplayInput {
            title: Some("Focused"),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::Session, &no_focus), None);
        assert_eq!(
            project(StatusKey::SessionCreatedAtMs, &no_focus),
            None
        );
        assert_eq!(
            project(StatusKey::SessionCreatedAtMs, &focused).as_deref(),
            Some("1234")
        );
    }

    #[test]
    fn role_projection_requires_focus_and_absent_role_is_absent() {
        let target = target();
        let focused = StatusDisplayInput {
            session_id: Some(&target),
            role: Some("writer"),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::Role, &focused).as_deref(), Some("writer"));
        let unroled = StatusDisplayInput {
            role: None,
            ..focused.clone()
        };
        assert_eq!(project(StatusKey::Role, &unroled), None);
        let no_focus = StatusDisplayInput {
            role: Some("writer"),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::Role, &no_focus), None);
    }

    #[test]
    fn model_projection_sanitizes_control_characters() {
        let target = target();
        let model = rcode_protocol::ModelSpec {
            provider: "prov\u{001b}ider".to_string(),
            model: "mod\nel".to_string(),
            thinking_level: None,
        };
        let input = StatusDisplayInput {
            session_id: Some(&target),
            primary_model: Some(&model),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project(StatusKey::Model, &input).as_deref(),
            Some("prov ider/mod el:default")
        );
        let no_focus = StatusDisplayInput {
            primary_model: Some(&model),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::Model, &no_focus), None);
    }

    #[test]
    fn activity_and_count_projection_preserves_unknown_and_zero() {
        let unavailable = StatusDisplayInput::default();
        for key in [
            StatusKey::Busy,
            StatusKey::SessionState,
            StatusKey::TurnStatus,
            StatusKey::LiveSessionCount,
            StatusKey::BackgroundBusyCount,
        ] {
            assert_eq!(project(key, &unavailable), None, "{:?}", key);
        }
        let target = target();
        let focused = StatusDisplayInput {
            session_id: Some(&target),
            created_at_ms: Some(1),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project(
                StatusKey::Busy,
                &StatusDisplayInput {
                    busy: Some(false),
                    ..focused.clone()
                }
            )
            .as_deref(),
            Some("false")
        );
        assert_eq!(
            project(
                StatusKey::Busy,
                &StatusDisplayInput {
                    busy: Some(true),
                    ..focused.clone()
                }
            )
            .as_deref(),
            Some("true")
        );
        let idle = StatusDisplayInput {
            busy: Some(false),
            turn_active: Some(false),
            ..focused.clone()
        };
        assert_eq!(
            project(StatusKey::SessionState, &idle).as_deref(),
            Some("idle")
        );
        assert_eq!(
            project(StatusKey::TurnStatus, &idle).as_deref(),
            Some("")
        );
        let busy_known = StatusDisplayInput {
            busy: Some(true),
            turn_active: None,
            ..focused.clone()
        };
        assert_eq!(
            project(StatusKey::TurnStatus, &busy_known).as_deref(),
            Some("turn running")
        );
        assert_eq!(
            project(StatusKey::SessionState, &busy_known).as_deref(),
            Some("busy")
        );
        let unknown_activity = StatusDisplayInput {
            busy: Some(false),
            turn_active: None,
            ..focused.clone()
        };
        assert_eq!(project(StatusKey::SessionState, &unknown_activity), None);
        assert_eq!(project(StatusKey::TurnStatus, &unknown_activity), None);
        let no_focus = StatusDisplayInput {
            busy: Some(true),
            turn_active: Some(true),
            created_at_ms: Some(1),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::SessionState, &no_focus), None);
        assert_eq!(project(StatusKey::TurnStatus, &no_focus), None);
        assert_eq!(
            project(
                StatusKey::LiveSessionCount,
                &StatusDisplayInput {
                    live_session_count: Some(0),
                    ..StatusDisplayInput::default()
                }
            )
            .as_deref(),
            Some("0")
        );
        assert_eq!(
            project(
                StatusKey::LiveSessionCount,
                &StatusDisplayInput {
                    live_session_count: Some(12),
                    ..StatusDisplayInput::default()
                }
            )
            .as_deref(),
            Some("12")
        );
        assert_eq!(
            project(
                StatusKey::BackgroundBusyCount,
                &StatusDisplayInput {
                    session_id: Some(&target),
                    background_busy_count: Some(0),
                    ..StatusDisplayInput::default()
                }
            )
            .as_deref(),
            Some("0")
        );
        assert_eq!(
            project(
                StatusKey::BackgroundBusyCount,
                &StatusDisplayInput {
                    session_id: Some(&target),
                    background_busy_count: None,
                    ..StatusDisplayInput::default()
                }
            ),
            None
        );
    }

    #[test]
    fn path_projection_uses_fenced_directory_and_captured_home() {
        let target = target();
        let home = PathBuf::from("/home/user");
        let root_scope = rcode_core::Scope::new_root(Default::default());
        let scope_id = root_scope.id();
        let paths = rcode_protocol::StatusPaths {
            scope_id,
            directory: Some(PathBuf::from("/home/user/projects/demo")),
            workspace_root: None,
            base_directory: None,
        };
        let input = StatusDisplayInput {
            session_id: Some(&target),
            paths: Some(&paths),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            StatusKey::SessionDir
                .value(&input, Some(home.as_path()))
                .as_deref(),
            Some("~/projects/demo")
        );
        assert_eq!(
            StatusKey::SessionDirName
                .value(&input, Some(home.as_path()))
                .as_deref(),
            Some("demo")
        );
        let sibling_prefix = StatusPaths {
            scope_id,
            directory: Some(PathBuf::from("/home/username/demo")),
            workspace_root: None,
            base_directory: None,
        };
        assert_eq!(
            StatusKey::SessionDir
                .value(
                    &StatusDisplayInput {
                        paths: Some(&sibling_prefix),
                        ..input.clone()
                    },
                    Some(home.as_path())
                )
                .as_deref(),
            Some("/home/username/demo")
        );
        let root = StatusPaths {
            scope_id,
            directory: Some(PathBuf::from("/")),
            workspace_root: None,
            base_directory: None,
        };
        let root_input = StatusDisplayInput {
            session_id: Some(&target),
            paths: Some(&root),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            StatusKey::SessionDir
                .value(&root_input, Some(home.as_path()))
                .as_deref(),
            Some("/")
        );
        assert_eq!(
            StatusKey::SessionDirName
                .value(&root_input, Some(home.as_path()))
                .as_deref(),
            Some("/")
        );
        let missing_directory = StatusPaths {
            scope_id,
            directory: None,
            workspace_root: None,
            base_directory: None,
        };
        let missing_input = StatusDisplayInput {
            session_id: Some(&target),
            paths: Some(&missing_directory),
            ..StatusDisplayInput::default()
        };
        assert_eq!(StatusKey::SessionDir.value(&missing_input, Some(home.as_path())), None);
        assert_eq!(
            StatusKey::SessionDirName.value(&missing_input, Some(home.as_path())),
            None
        );
        assert_eq!(
            StatusKey::SessionDir.value(
                &StatusDisplayInput {
                    session_id: Some(&target),
                    paths: None,
                    ..StatusDisplayInput::default()
                },
                Some(home.as_path())
            ),
            None
        );
        assert_eq!(
            StatusKey::SessionDir.value(
                &StatusDisplayInput {
                    session_id: None,
                    paths: Some(&paths),
                    ..StatusDisplayInput::default()
                },
                Some(home.as_path())
            ),
            None
        );
    }

    fn summary_fixture() -> TurnMetricsSummary {
        TurnMetricsSummary {
            root_turns: u64::MAX,
            subagent_turns: 2,
            totals: TurnMetricsTotals {
                completed_responses: u64::MAX,
                tool_successes: u64::MAX,
                input_tokens: TurnMetricCount {
                    known_sum: 0,
                    reported_responses: 1,
                    overflowed: false,
                },
                ..TurnMetricsTotals::default()
            },
            subagent_totals: Some(TurnMetricsTotals {
                completed_responses: 2,
                input_tokens: TurnMetricCount {
                    known_sum: 44,
                    reported_responses: 2,
                    overflowed: false,
                },
                ..TurnMetricsTotals::default()
            }),
            last_root_turn: Some(TurnMetricsRecord {
                record_id: "record".to_string(),
                parent_record_id: None,
                agent_id: AgentId("agent".to_string()),
                turn_id: TurnId("turn".to_string()),
                status: TurnCompletionStatus::Failed,
                completed_at_ms: 123,
                duration_ms: 45,
                totals: TurnMetricsTotals::default(),
                response_ledger: false,
                intervals: Vec::new(),
            }),
        }
    }

    #[test]
    fn summary_projection_preserves_lower_bounds_child_totals_and_absence() {
        let target = target();
        let summary = summary_fixture();
        let input = StatusDisplayInput {
            session_id: Some(&target),
            summary: Some(&summary),
            ..StatusDisplayInput::default()
        };
        let saturated = format!("≥{}", u64::MAX);
        assert_eq!(
            project(StatusKey::RecordedRootTurns, &input).as_deref(),
            Some(saturated.as_str())
        );
        assert_eq!(
            project(StatusKey::ProviderCompletedResponses, &input).as_deref(),
            Some(saturated.as_str())
        );
        assert_eq!(
            project(StatusKey::InputTokens, &input).as_deref(),
            Some("≥0")
        );
        assert_eq!(project(StatusKey::OutputTokens, &input), None);
        assert_eq!(
            project(StatusKey::SubagentInputTokens, &input).as_deref(),
            Some("44")
        );
        assert_eq!(
            project(StatusKey::LastRootTurnStatus, &input).as_deref(),
            Some("failed")
        );
        assert_eq!(
            project(StatusKey::LastRootTurnCompletedAtMs, &input).as_deref(),
            Some("123")
        );
        assert_eq!(
            project(StatusKey::LastRootTurnDurationMs, &input).as_deref(),
            Some("45")
        );

        let legacy_summary = TurnMetricsSummary {
            subagent_totals: None,
            ..summary.clone()
        };
        let legacy_input = StatusDisplayInput {
            summary: Some(&legacy_summary),
            ..input.clone()
        };
        assert_eq!(project(StatusKey::SubagentInputTokens, &legacy_input), None);
        let no_summary = StatusDisplayInput {
            session_id: Some(&target),
            summary: None,
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::RecordedRootTurns, &no_summary), None);
        let no_focus = StatusDisplayInput {
            summary: Some(&summary),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::RecordedRootTurns, &no_focus), None);

        let without_last_root = TurnMetricsSummary {
            last_root_turn: None,
            ..summary
        };
        let without_last_root_input = StatusDisplayInput {
            session_id: Some(&target),
            summary: Some(&without_last_root),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project(StatusKey::LastRootTurnStatus, &without_last_root_input),
            None
        );
        assert_eq!(
            project(
                StatusKey::LastRootTurnCompletedAtMs,
                &without_last_root_input
            ),
            None
        );
        assert_eq!(
            project(StatusKey::LastRootTurnDurationMs, &without_last_root_input),
            None
        );
    }

    #[test]
    fn cache_rate_projects_summary_paired_usage_with_quality_guards() {
        let target = target();
        let project_usage = |usage| {
            let summary = TurnMetricsSummary {
                totals: TurnMetricsTotals {
                    completed_responses: 3,
                    cache_usage: usage,
                    ..TurnMetricsTotals::default()
                },
                subagent_totals: Some(TurnMetricsTotals {
                    cache_usage: Some(TurnCacheUsage {
                        input_tokens: 5,
                        cache_read_input_tokens: 5,
                        reported_responses: 1,
                        overflowed: false,
                    }),
                    ..TurnMetricsTotals::default()
                }),
                ..TurnMetricsSummary::default()
            };
            let input = StatusDisplayInput {
                session_id: Some(&target),
                summary: Some(&summary),
                ..StatusDisplayInput::default()
            };
            project(StatusKey::CacheRate, &input)
        };
        let usage = |input_tokens, cache_read_input_tokens, reported_responses, overflowed| {
            Some(TurnCacheUsage {
                input_tokens,
                cache_read_input_tokens,
                reported_responses,
                overflowed,
            })
        };

        assert_eq!(project_usage(usage(4, 1, 2, false)).as_deref(), Some("0.25"));
        let one_third = (1.0_f64 / 3.0_f64).to_string();
        assert_eq!(
            project_usage(usage(3, 1, 1, false)).as_deref(),
            Some(one_third.as_str())
        );
        assert_eq!(project_usage(usage(10, 0, 1, false)).as_deref(), Some("0"));
        assert_eq!(project_usage(None), None);
        assert_eq!(project_usage(usage(0, 0, 1, false)), None);
        assert_eq!(project_usage(usage(4, 5, 1, false)), None);
        assert_eq!(project_usage(usage(10, 2, 0, false)), None);
        assert_eq!(project_usage(usage(10, 2, 4, false)), None);
        assert_eq!(project_usage(usage(10, 2, u64::MAX, false)), None);
        assert_eq!(project_usage(usage(10, 2, 1, true)), None);

        let legacy_only = TurnMetricsSummary {
            totals: TurnMetricsTotals {
                completed_responses: 1,
                input_tokens: TurnMetricCount {
                    known_sum: 10,
                    reported_responses: 1,
                    overflowed: false,
                },
                cache_read_input_tokens: TurnMetricCount {
                    known_sum: 2,
                    reported_responses: 1,
                    overflowed: false,
                },
                ..TurnMetricsTotals::default()
            },
            ..TurnMetricsSummary::default()
        };
        let legacy_summary_without_pairs = StatusDisplayInput {
            session_id: Some(&target),
            summary: Some(&legacy_only),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project(StatusKey::CacheRate, &legacy_summary_without_pairs),
            None
        );
        let missing_focus = StatusDisplayInput {
            summary: Some(&legacy_only),
            ..StatusDisplayInput::default()
        };
        assert_eq!(project(StatusKey::CacheRate, &missing_focus), None);
    }
}
