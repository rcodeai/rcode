// Spec: PROTO-API-09

use crate::SessionId;
use rcode_core::{CoreError, CoreResult, Scope};
use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};

/// Default template for the top status bar.
pub const DEFAULT_TOP_STATUS_TEMPLATE: &[&str] = &["{session}"];

/// Default template for the bottom status bar.
pub const DEFAULT_BOTTOM_STATUS_TEMPLATE: &[&str] = &[
    "{turn_status}",
    "{background_busy}",
    "{model}",
    "config v{config_version}",
    "cache rate {cache_rate|percent}",
];
/// Default template for the per-turn footer.
pub const DEFAULT_TURN_FOOTER_TEMPLATE: &[&str] = &[
    "in {turn_uncached_input_tokens|compact}",
    "out {turn_output_tokens|compact}",
    "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})",
    "{turn_duration_seconds} s",
    "~{turn_estimated_output_tokens_per_second} tps",
];

/// The formatting operation represented by one recognized status style tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusTemplateStyle {
    Bold,
    Italic,
    Dim,
    Underline,
    Rust,
    Reset,
    ForegroundRgb(u8, u8, u8),
    BackgroundRgb(u8, u8, u8),
}

/// One borrowed token from a status template; escaped braces are emitted as single braces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusTemplateToken<'a> {
    Literal(&'a str),
    EscapedBrace(char),
    Placeholder(&'a str),
    Style(StatusTemplateStyle),
}

/// Allocation-light, pure, single-pass scanner over a template string.
pub struct StatusTemplateScanner<'a> {
    remaining: &'a str,
}

impl<'a> Iterator for StatusTemplateScanner<'a> {
    type Item = StatusTemplateToken<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining.is_empty() {
            return None;
        }

        let Some(special) = self
            .remaining
            .bytes()
            .position(|byte| matches!(byte, b'{' | b'}'))
        else {
            let literal = self.remaining;
            self.remaining = "";
            return Some(StatusTemplateToken::Literal(literal));
        };
        if special > 0 {
            let (literal, remaining) = self.remaining.split_at(special);
            self.remaining = remaining;
            return Some(StatusTemplateToken::Literal(literal));
        }

        let bytes = self.remaining.as_bytes();
        let brace = bytes[0] as char;
        if bytes.get(1) == Some(&bytes[0]) {
            self.remaining = &self.remaining[2..];
            return Some(StatusTemplateToken::EscapedBrace(brace));
        }
        if brace == '}' {
            self.remaining = &self.remaining[1..];
            return Some(StatusTemplateToken::Literal("}"));
        }

        let Some(closing) = self.remaining[1..].find('}') else {
            self.remaining = &self.remaining[1..];
            return Some(StatusTemplateToken::Literal("{"));
        };
        let end = closing + 1;
        if end == 1 {
            self.remaining = &self.remaining[end + 1..];
            return Some(StatusTemplateToken::Literal("{}"));
        }
        let name = &self.remaining[1..end];
        self.remaining = &self.remaining[end + 1..];
        if let Some(style) = parse_status_style(name) {
            Some(StatusTemplateToken::Style(style))
        } else {
            Some(StatusTemplateToken::Placeholder(name))
        }
    }
}

/// Scans a status template without allocating tokens or applying UI styling.
pub fn scan_status_template(template: &str) -> StatusTemplateScanner<'_> {
    StatusTemplateScanner {
        remaining: template,
    }
}

/// Returns the base name for a declared bar or turn key expression with a pipe suffix.
/// Unknown and extension expressions are returned exactly as supplied.
pub fn status_placeholder_key(expression: &str) -> &str {
    let Some((base, _)) = expression.split_once('|') else {
        return expression;
    };
    if status_variable_index(base).is_some() || turn_status_key(base).is_some() {
        base
    } else {
        expression
    }
}

fn parse_status_style(name: &str) -> Option<StatusTemplateStyle> {
    Some(match name {
        "bold" => StatusTemplateStyle::Bold,
        "italic" => StatusTemplateStyle::Italic,
        "dim" => StatusTemplateStyle::Dim,
        "underline" => StatusTemplateStyle::Underline,
        "rust" => StatusTemplateStyle::Rust,
        "reset" => StatusTemplateStyle::Reset,
        _ => {
            if let Some(color) = name.strip_prefix("bg:#") {
                let (red, green, blue) = parse_status_rgb(color)?;
                StatusTemplateStyle::BackgroundRgb(red, green, blue)
            } else if let Some(color) = name.strip_prefix('#') {
                let (red, green, blue) = parse_status_rgb(color)?;
                StatusTemplateStyle::ForegroundRgb(red, green, blue)
            } else {
                return None;
            }
        }
    })
}

fn parse_status_rgb(hex: &str) -> Option<(u8, u8, u8)> {
    if hex.len() != 6 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    Some((
        u8::from_str_radix(&hex[0..2], 16).ok()?,
        u8::from_str_radix(&hex[2..4], 16).ok()?,
        u8::from_str_radix(&hex[4..6], 16).ok()?,
    ))
}

/// Typed fact categories required by a built-in status display variable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatusValueDemand {
    pub session_metadata: bool,
    pub session_activity: bool,
    pub background_busy_count: bool,
    pub primary_model: bool,
    pub config_version: bool,
    pub live_session_count: bool,
    pub turn_metrics_summary: bool,
    pub context: bool,
}

impl StatusValueDemand {
    /// Combines requirements by logical OR in every field.
    pub const fn union(self, other: Self) -> Self {
        Self {
            session_metadata: self.session_metadata || other.session_metadata,
            session_activity: self.session_activity || other.session_activity,
            background_busy_count: self.background_busy_count || other.background_busy_count,
            primary_model: self.primary_model || other.primary_model,
            config_version: self.config_version || other.config_version,
            live_session_count: self.live_session_count || other.live_session_count,
            turn_metrics_summary: self.turn_metrics_summary || other.turn_metrics_summary,
            context: self.context || other.context,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusVariableDeclaration {
    pub key: &'static str,
    pub demand: StatusValueDemand,
}

const EMPTY_STATUS_VALUE_DEMAND: StatusValueDemand = StatusValueDemand {
    session_metadata: false,
    session_activity: false,
    background_busy_count: false,
    primary_model: false,
    config_version: false,
    live_session_count: false,
    turn_metrics_summary: false,
    context: false,
};
const SESSION_METADATA_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    session_metadata: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const SESSION_ACTIVITY_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    session_activity: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const SESSION_METADATA_ACTIVITY_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    session_metadata: true,
    session_activity: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const BACKGROUND_BUSY_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    background_busy_count: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const PRIMARY_MODEL_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    primary_model: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const CONFIG_VERSION_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    config_version: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const LIVE_SESSION_COUNT_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    live_session_count: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const TURN_METRICS_SUMMARY_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    turn_metrics_summary: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};
const CONTEXT_STATUS_DEMAND: StatusValueDemand = StatusValueDemand {
    context: true,
    ..EMPTY_STATUS_VALUE_DEMAND
};

static STATUS_VARIABLE_DECLARATIONS: [StatusVariableDeclaration; 31] = [
    StatusVariableDeclaration {
        key: "background_busy",
        demand: BACKGROUND_BUSY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "busy",
        demand: SESSION_ACTIVITY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "cache_rate",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "cache_read_input_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "cache_write_input_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "config_version",
        demand: CONFIG_VERSION_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "context",
        demand: CONTEXT_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "input_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "last_root_turn_completed_at_ms",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "last_root_turn_duration_ms",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "last_root_turn_status",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "live_session_count",
        demand: LIVE_SESSION_COUNT_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "model",
        demand: PRIMARY_MODEL_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "output_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "provider_completed_responses",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "recorded_root_turns",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "recorded_subagent_turns",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "role",
        demand: SESSION_METADATA_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "session",
        demand: SESSION_METADATA_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "session_created_at_ms",
        demand: SESSION_METADATA_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "session_state",
        demand: SESSION_METADATA_ACTIVITY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_cache_read_input_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_cache_write_input_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_input_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_output_tokens",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_provider_completed_responses",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_tool_failures",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "subagent_tool_successes",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "tool_failures",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "tool_successes",
        demand: TURN_METRICS_SUMMARY_STATUS_DEMAND,
    },
    StatusVariableDeclaration {
        key: "turn_status",
        demand: SESSION_METADATA_ACTIVITY_STATUS_DEMAND,
    },
];

/// Finite built-in status-display declarations in ascending case-sensitive key order.
pub fn status_variable_declarations() -> &'static [StatusVariableDeclaration] {
    &STATUS_VARIABLE_DECLARATIONS
}

fn status_variable_index(key: &str) -> Option<usize> {
    STATUS_VARIABLE_DECLARATIONS
        .binary_search_by(|declaration| declaration.key.cmp(key))
        .ok()
}

/// Returns the declared input demand, or `None` for an unknown key.
pub fn status_value_demand(key: &str) -> Option<StatusValueDemand> {
    status_variable_index(key).map(|index| STATUS_VARIABLE_DECLARATIONS[index].demand)
}

/// Returns whether `key` requires a durable turn-metrics summary.
pub fn status_value_needs_summary(key: &str) -> bool {
    status_value_demand(key).is_some_and(|demand| demand.turn_metrics_summary)
}


/// Borrowed, typed facts for a pure status-value projection; no live scope identity is required.
#[derive(Debug, Clone, Copy, Default)]
pub struct StatusDisplayInput<'a> {
    /// `None` is a valid no-focus input.
    pub session_id: Option<&'a SessionId>,
    pub title: Option<&'a str>,
    /// Selected main role name, when the focused session has one.
    pub role: Option<&'a str>,
    pub created_at_ms: Option<u64>,
    pub busy: Option<bool>,
    pub turn_active: Option<bool>,
    pub primary_model: Option<&'a crate::ModelSpec>,
    pub config_version: Option<u64>,
    /// Excludes the target session; `None` means not requested.
    pub background_busy_count: Option<usize>,
    pub summary: Option<&'a crate::TurnMetricsSummary>,
    pub live_session_count: Option<usize>,
    pub context: Option<&'a crate::ContextStatus>,
}

fn sanitize_status_value<'a>(value: std::borrow::Cow<'a, str>) -> std::borrow::Cow<'a, str> {
    if !value.chars().any(char::is_control) {
        return value;
    }
    std::borrow::Cow::Owned(
        value
            .chars()
            .map(|character| {
                if character.is_control() {
                    ' '
                } else {
                    character
                }
            })
            .collect(),
    )
}

/// Returns a safe single-line title, or `None` for a blank title or one exposing a known ID.
/// The caller supplies every known ID, including the target; this helper never adds a fallback.
pub fn safe_status_title<'a>(
    title: &'a str,
    known_session_ids: impl IntoIterator<Item = &'a SessionId>,
) -> Option<std::borrow::Cow<'a, str>> {
    let safe_title = sanitize_status_value(std::borrow::Cow::Borrowed(title));
    if safe_title.trim().is_empty() {
        return None;
    }
    if known_session_ids.into_iter().any(|session_id| {
        !session_id.0.is_empty()
            && (title.contains(session_id.0.as_str()) || safe_title.contains(session_id.0.as_str()))
    }) {
        return None;
    }
    Some(safe_title)
}

/// Resolves only `key`, borrowing unchanged text and owning only formatted/sanitized output.
pub fn project_status_value<'a>(
    input: &StatusDisplayInput<'a>,
    key: &str,
    known_session_ids: impl IntoIterator<Item = &'a SessionId>,
) -> Option<std::borrow::Cow<'a, str>> {
    let index = status_variable_index(key)?;
    if key == "context" {
        input.session_id?;
        let context = input.context?;
        return Some(std::borrow::Cow::Owned(format!(
            "{}/{}",
            context.used_tokens?,
            context.observation.as_ref()?.context_window?
        )));
    }
    // The existing projection indices exclude the context declaration.
    let declaration_index = if index > 6 { index - 1 } else { index };
    if matches!(
        declaration_index,
        2 | 3 | 4 | 6 | 7 | 8 | 9 | 12 | 13 | 14 | 15 | 20 | 21 | 22 | 23 | 24 | 25 | 26 | 27 | 28
    ) {
        return project_summary_status_value(input, declaration_index);
    }

    use std::borrow::Cow;
    Some(match declaration_index {
        0 => match input.background_busy_count? {
            0 => Cow::Borrowed(""),
            count => Cow::Owned(format!("{count} background session(s) busy")),
        },
        1 => Cow::Borrowed(if input.busy? { "true" } else { "false" }),
        5 => Cow::Owned(input.config_version?.to_string()),
        10 => Cow::Owned(input.live_session_count?.to_string()),
        11 => {
            input.session_id?;
            sanitize_status_value(Cow::Owned(input.primary_model?.to_string()))
        }
        16 => {
            input.session_id?;
            Cow::Borrowed(input.role.unwrap_or(""))
        }
        17 => {
            let session_id = input.session_id?;
            let title = input.title.and_then(|title| {
                safe_status_title(
                    title,
                    known_session_ids
                        .into_iter()
                        .chain(std::iter::once(session_id)),
                )
            });
            title.unwrap_or(Cow::Borrowed("session"))
        }
        18 => {
            input.session_id?;
            Cow::Owned(input.created_at_ms?.to_string())
        }
        19 => {
            let state = if input.session_id.is_none() {
                "unknown"
            } else if input.busy == Some(true) || input.turn_active == Some(true) {
                "busy"
            } else if input.created_at_ms.is_some()
                && input.busy == Some(false)
                && input.turn_active == Some(false)
            {
                "idle"
            } else {
                "unknown"
            };
            Cow::Borrowed(state)
        }
        29 => {
            input.session_id?;
            if input.busy == Some(true) || input.turn_active == Some(true) {
                Cow::Borrowed("turn running")
            } else if input.busy == Some(false) && input.turn_active == Some(false) {
                Cow::Borrowed("")
            } else {
                return None;
            }
        }
        _ => return None,
    })
}

fn project_summary_status_value<'a>(
    input: &StatusDisplayInput<'a>,
    declaration_index: usize,
) -> Option<std::borrow::Cow<'a, str>> {
    use std::borrow::Cow;

    input.session_id?;
    let summary = input.summary?;
    match declaration_index {
        2 => cache_rate_value(
            summary.totals.cache_usage,
            summary.totals.completed_responses,
        )
        .map(Cow::Owned),
        3 => metric_count_value(
            summary.totals.cache_read_input_tokens,
            summary.totals.completed_responses,
        ),
        4 => metric_count_value(
            summary.totals.cache_write_input_tokens,
            summary.totals.completed_responses,
        ),
        6 => metric_count_value(
            summary.totals.input_tokens,
            summary.totals.completed_responses,
        ),
        7 => Some(Cow::Owned(
            summary.last_root_turn.as_ref()?.completed_at_ms.to_string(),
        )),
        8 => Some(Cow::Owned(
            summary.last_root_turn.as_ref()?.duration_ms.to_string(),
        )),
        9 => Some(Cow::Borrowed(turn_completion_label(
            summary.last_root_turn.as_ref()?.status,
        ))),
        12 => metric_count_value(
            summary.totals.output_tokens,
            summary.totals.completed_responses,
        ),
        13 => Some(lower_bound_counter(summary.totals.completed_responses)),
        14 => Some(lower_bound_counter(summary.root_turns)),
        15 => Some(lower_bound_counter(summary.subagent_turns)),
        20 => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.cache_read_input_tokens, totals.completed_responses)
        }
        21 => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.cache_write_input_tokens, totals.completed_responses)
        }
        22 => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.input_tokens, totals.completed_responses)
        }
        23 => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.output_tokens, totals.completed_responses)
        }
        24 => Some(lower_bound_counter(
            summary.subagent_totals.as_ref()?.completed_responses,
        )),
        25 => Some(lower_bound_counter(
            summary.subagent_totals.as_ref()?.tool_failures,
        )),
        26 => Some(lower_bound_counter(
            summary.subagent_totals.as_ref()?.tool_successes,
        )),
        27 => Some(lower_bound_counter(summary.totals.tool_failures)),
        28 => Some(lower_bound_counter(summary.totals.tool_successes)),
        _ => None,
    }
}


fn cache_rate_value(
    usage: Option<crate::TurnCacheUsage>,
    completed_responses: u64,
) -> Option<String> {
    let usage = usage?;
    if usage.overflowed
        || usage.reported_responses == 0
        || usage.reported_responses == u64::MAX
        || usage.reported_responses > completed_responses
        || usage.input_tokens == 0
        || usage.cache_read_input_tokens > usage.input_tokens
    {
        return None;
    }
    Some((usage.cache_read_input_tokens as f64 / usage.input_tokens as f64).to_string())
}


fn lower_bound_counter<'a>(value: u64) -> std::borrow::Cow<'a, str> {
    if value == u64::MAX {
        std::borrow::Cow::Owned(format!("≥{value}"))
    } else {
        std::borrow::Cow::Owned(value.to_string())
    }
}

fn metric_count_value<'a>(
    count: crate::TurnMetricCount,
    completed_responses: u64,
) -> Option<std::borrow::Cow<'a, str>> {
    if count.reported_responses == 0 {
        return None;
    }
    let exact = exact_turn_metric_coverage(
        count.reported_responses,
        completed_responses,
        count.overflowed,
    );
    Some(if exact {
        std::borrow::Cow::Owned(count.known_sum.to_string())
    } else {
        std::borrow::Cow::Owned(format!("≥{}", count.known_sum))
    })
}

fn turn_completion_label(status: crate::TurnCompletionStatus) -> &'static str {
    match status {
        crate::TurnCompletionStatus::Completed => "completed",
        crate::TurnCompletionStatus::ShortCircuited => "short_circuited",
        crate::TurnCompletionStatus::Cancelled => "cancelled",
        crate::TurnCompletionStatus::MaxIterationsReached => "max_iterations_reached",
        crate::TurnCompletionStatus::Failed => "failed",
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnStatusKey {
    InputTokens,
    UncachedInputTokens,
    OutputTokens,
    CacheRate,
    CacheReadInputTokens,
    CacheWriteInputTokens,
    TotalTokens,
    CompletedAtMs,
    DurationMs,
    DurationSeconds,
    EstimatedOutputTokensPerSecond,
}

fn turn_status_key(key: &str) -> Option<TurnStatusKey> {
    Some(match key {
        "turn_input_tokens" => TurnStatusKey::InputTokens,
        "turn_uncached_input_tokens" => TurnStatusKey::UncachedInputTokens,
        "turn_output_tokens" => TurnStatusKey::OutputTokens,
        "turn_cache_rate" => TurnStatusKey::CacheRate,
        "turn_cache_read_input_tokens" => TurnStatusKey::CacheReadInputTokens,
        "turn_cache_write_input_tokens" => TurnStatusKey::CacheWriteInputTokens,
        "turn_total_tokens" => TurnStatusKey::TotalTokens,
        "turn_completed_at_ms" => TurnStatusKey::CompletedAtMs,
        "turn_duration_ms" => TurnStatusKey::DurationMs,
        "turn_duration_seconds" => TurnStatusKey::DurationSeconds,
        "turn_estimated_output_tokens_per_second" => TurnStatusKey::EstimatedOutputTokensPerSecond,
        _ => return None,
    })
}

/// Returns whether `key` requires one exact turn-metrics record.
pub fn turn_status_value_needs_metrics(key: &str) -> bool {
    turn_status_key(key).is_some()
}

/// Projects one numeric value from an exact per-turn metrics view.
pub fn project_turn_status_value(view: &crate::TurnMetricsView, key: &str) -> Option<String> {
    let key = turn_status_key(key)?;
    let totals = &view.record.totals;
    Some(match key {
        TurnStatusKey::InputTokens => {
            metric_count_value(totals.input_tokens, totals.completed_responses)
                .map(|value| value.into_owned())?
        }
        TurnStatusKey::UncachedInputTokens => metric_count_value(
            totals.uncached_input_tokens,
            totals.completed_responses,
        )
        .map(|value| value.into_owned())?,
        TurnStatusKey::OutputTokens => {
            metric_count_value(totals.output_tokens, totals.completed_responses)
                .map(|value| value.into_owned())?
        }
        TurnStatusKey::CacheRate => {
            cache_rate_value(totals.cache_usage_for_record(), totals.completed_responses)?
        }
        TurnStatusKey::CacheReadInputTokens => metric_count_value(
            totals.cache_read_input_tokens,
            totals.completed_responses,
        )
        .map(|value| value.into_owned())?,
        TurnStatusKey::CacheWriteInputTokens => metric_count_value(
            totals.cache_write_input_tokens,
            totals.completed_responses,
        )
        .map(|value| value.into_owned())?,
        TurnStatusKey::TotalTokens => view.total_tokens?.to_string(),
        TurnStatusKey::CompletedAtMs => view.record.completed_at_ms.to_string(),
        TurnStatusKey::DurationMs | TurnStatusKey::DurationSeconds => {
            lower_bound_counter(view.record.duration_ms).into_owned()
        }
        TurnStatusKey::EstimatedOutputTokensPerSecond => {
            let request_output = totals.request_output?;
            if !exact_turn_metric_coverage(
                request_output.reported_responses,
                totals.completed_responses,
                request_output.overflowed,
            ) || request_output.output_tokens == 0
                || request_output.duration_ns == 0
            {
                return None;
            }
            let numerator = u128::from(request_output.output_tokens) * 10_000_000_000;
            let denominator = u128::from(request_output.duration_ns);
            let rate_tenths = (numerator + denominator / 2) / denominator;
            format!("{}.{}", rate_tenths / 10, rate_tenths % 10)
        }
    })
}


fn exact_turn_metric_coverage(
    reported_responses: u64,
    completed_responses: u64,
    overflowed: bool,
) -> bool {
    completed_responses > 0
        && completed_responses < u64::MAX
        && reported_responses == completed_responses
        && !overflowed
}

/// Error returned when a present status template is not an array of strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusTemplateError {
    ExpectedStringArray,
}

/// Parses a raw status template, using `default` only when the field is absent.
pub fn status_template_from_raw(
    raw: Option<&serde_json::Value>,
    default: &[&str],
) -> Result<Vec<String>, StatusTemplateError> {
    let Some(raw) = raw else {
        return Ok(default.iter().map(|item| (*item).to_string()).collect());
    };
    let Some(items) = raw.as_array() else {
        return Err(StatusTemplateError::ExpectedStringArray);
    };
    items
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or(StatusTemplateError::ExpectedStringArray)
        })
        .collect()
}

/// Provides the value for one status bar item.
pub trait StatusBarItemProvider: Send + Sync {
    fn key(&self) -> &'static str;
    fn value(&self, scope: &Scope, session_id: Option<&SessionId>) -> Option<String>;
}

/// Thread-safe registry of status bar item providers.
#[derive(Default)]
pub struct StatusBarRegistry {
    providers: RwLock<Arc<BTreeMap<&'static str, Arc<dyn StatusBarItemProvider>>>>,
}

impl StatusBarRegistry {
    /// Creates an empty status bar registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a provider, rejecting duplicate item keys.
    pub fn register(&self, provider: Arc<dyn StatusBarItemProvider>) -> CoreResult<()> {
        let key = provider.key();
        let mut providers = self
            .providers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if providers.contains_key(key) {
            return Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: format!("duplicate status bar item key: {key}"),
            });
        }
        Arc::make_mut(&mut providers).insert(key, provider);
        Ok(())
    }

    /// Returns available status bar item values in key order.
    pub fn items(&self, scope: &Scope, session_id: Option<&SessionId>) -> BTreeMap<String, String> {
        let providers = self
            .providers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut items = BTreeMap::new();
        for (key, provider) in providers.iter() {
            if let Some(value) = provider.value(scope, session_id) {
                items.insert((*key).to_string(), value);
            }
        }
        items
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AgentId, TurnCacheUsage, TurnCompletionStatus, TurnId, TurnMetricCount,
        TurnMetricsRecord, TurnMetricsSummary, TurnMetricsTotals, TurnRequestOutputMetrics,
        TurnStreamOutputMetrics,
    };
    use std::borrow::Cow;
    fn turn_metrics_view(
        totals: TurnMetricsTotals,
        completed_at_ms: u64,
        duration_ms: u64,
        total_tokens: Option<u64>,
    ) -> crate::TurnMetricsView {
        crate::TurnMetricsView {
            record: TurnMetricsRecord {
                record_id: "record".to_string(),
                parent_record_id: None,
                agent_id: AgentId("agent".to_string()),
                turn_id: TurnId("turn".to_string()),
                status: TurnCompletionStatus::Completed,
                completed_at_ms,
                duration_ms,
                totals,
                response_ledger: false,
                intervals: Vec::new(),
            },
            total_tokens,
        }
    }


    #[test]
    fn status_template_scanner_preserves_literals_escapes_and_styles() {
        let template = "{bold}{italic}{dim}{underline}{rust}{reset}{#FF00aA}{bg:#00ff11}{{x}}";
        assert_eq!(
            scan_status_template(template).collect::<Vec<_>>(),
            vec![
                StatusTemplateToken::Style(StatusTemplateStyle::Bold),
                StatusTemplateToken::Style(StatusTemplateStyle::Italic),
                StatusTemplateToken::Style(StatusTemplateStyle::Dim),
                StatusTemplateToken::Style(StatusTemplateStyle::Underline),
                StatusTemplateToken::Style(StatusTemplateStyle::Rust),
                StatusTemplateToken::Style(StatusTemplateStyle::Reset),
                StatusTemplateToken::Style(StatusTemplateStyle::ForegroundRgb(255, 0, 170)),
                StatusTemplateToken::Style(StatusTemplateStyle::BackgroundRgb(0, 255, 17)),
                StatusTemplateToken::EscapedBrace('{'),
                StatusTemplateToken::Literal("x"),
                StatusTemplateToken::EscapedBrace('}'),
            ]
        );
    }

    #[test]
    fn status_template_scanner_keeps_unknown_and_malformed_braces_literal_or_placeholders() {
        assert_eq!(
            scan_status_template("{}{key}x}{#12xz00}{open")
                .collect::<Vec<_>>(),
            vec![
                StatusTemplateToken::Literal("{}"),
                StatusTemplateToken::Placeholder("key"),
                StatusTemplateToken::Literal("x"),
                StatusTemplateToken::Literal("}"),
                StatusTemplateToken::Placeholder("#12xz00"),
                StatusTemplateToken::Literal("{"),
                StatusTemplateToken::Literal("open"),
            ]
        );
    }

    #[test]
    fn safe_status_title_rejects_blank_or_known_ids_and_sanitizes_controls() {
        let known = [
            SessionId("target-id".to_string()),
            SessionId("other-id".to_string()),
            SessionId(String::new()),
        ];
        assert_eq!(safe_status_title(" \t\n", known.iter()), None);
        assert_eq!(
            safe_status_title("Session target-id details", known.iter()),
            None
        );
        assert_eq!(
            safe_status_title("Session other-id details", known.iter()),
            None
        );
        assert_eq!(
            safe_status_title("\u{001b}", std::iter::empty()),
            None
        );
        assert_eq!(
            safe_status_title("A\nB\u{007f}C", std::iter::empty()),
            Some(Cow::Owned("A B C".to_string()))
        );

        let title = String::from("Safe title");
        assert!(matches!(
            safe_status_title(&title, std::iter::empty()),
            Some(Cow::Borrowed(value)) if std::ptr::eq(value, title.as_str())
        ));
    }

    #[test]
    fn status_projection_preserves_focus_unknown_and_global_values() {
        let target = SessionId("target-id".to_string());
        let focused = StatusDisplayInput {
            session_id: Some(&target),
            title: Some("Target target-id"),
            created_at_ms: Some(1234),
            busy: Some(false),
            turn_active: Some(false),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project_status_value(&focused, "session", std::iter::empty()),
            Some(Cow::Borrowed("session"))
        );
        assert_eq!(
            project_status_value(&focused, "turn_status", std::iter::empty()),
            Some(Cow::Borrowed(""))
        );
        assert_eq!(
            project_status_value(&focused, "session_state", std::iter::empty()),
            Some(Cow::Borrowed("idle"))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    busy: Some(true),
                    turn_active: None,
                    ..focused
                },
                "turn_status",
                std::iter::empty()
            ),
            Some(Cow::Borrowed("turn running"))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    session_id: Some(&target),
                    busy: Some(false),
                    turn_active: None,
                    ..StatusDisplayInput::default()
                },
                "turn_status",
                std::iter::empty()
            ),
            None
        );

        let no_focus = StatusDisplayInput {
            busy: Some(true),
            turn_active: Some(true),
            config_version: Some(7),
            live_session_count: Some(3),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project_status_value(&no_focus, "session", std::iter::empty()),
            None
        );
        assert_eq!(
            project_status_value(&no_focus, "turn_status", std::iter::empty()),
            None
        );
        assert_eq!(
            project_status_value(&no_focus, "session_state", std::iter::empty()),
            Some(Cow::Borrowed("unknown"))
        );
        assert_eq!(
            project_status_value(&no_focus, "config_version", std::iter::empty()),
            Some(Cow::Owned("7".to_string()))
        );
        assert_eq!(
            project_status_value(&no_focus, "live_session_count", std::iter::empty()),
            Some(Cow::Owned("3".to_string()))
        );
        assert_eq!(
            project_status_value(&no_focus, "session_created_at_ms", std::iter::empty()),
            None
        );
        assert_eq!(
            project_status_value(&no_focus, "unknown", std::iter::empty()),
            None
        );
    }

    #[test]
    fn model_status_projection_sanitizes_control_characters() {
        let session_id = SessionId("session".to_string());
        let model = crate::ModelSpec {
            provider: "prov\u{001b}ider".to_string(),
            model: "mod\nel".to_string(),
            thinking_level: None,
        };
        let input = StatusDisplayInput {
            session_id: Some(&session_id),
            primary_model: Some(&model),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project_status_value(&input, "model", std::iter::empty()),
            Some(Cow::Owned("prov ider/mod el:default".to_string()))
        );
    }

    #[test]
    fn role_status_projection_renders_selected_name_or_empty_string() {
        let session_id = SessionId("session".to_string());
        let focused = StatusDisplayInput {
            session_id: Some(&session_id),
            role: Some("writer"),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project_status_value(&focused, "role", std::iter::empty()),
            Some(Cow::Borrowed("writer"))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    role: None,
                    ..focused
                },
                "role",
                std::iter::empty()
            ),
            Some(Cow::Borrowed(""))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    session_id: None,
                    role: Some("writer"),
                    ..StatusDisplayInput::default()
                },
                "role",
                std::iter::empty()
            ),
            None
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput::default(),
                "role",
                std::iter::empty()
            ),
            None
        );
    }

    #[test]
    fn status_variable_declarations_exactly_cover_projectable_builtin_keys() {
        let expected_keys = [
            "background_busy",
            "busy",
            "cache_rate",
            "cache_read_input_tokens",
            "cache_write_input_tokens",
            "config_version",
            "context",
            "input_tokens",
            "last_root_turn_completed_at_ms",
            "last_root_turn_duration_ms",
            "last_root_turn_status",
            "live_session_count",
            "model",
            "output_tokens",
            "provider_completed_responses",
            "recorded_root_turns",
            "recorded_subagent_turns",
            "role",
            "session",
            "session_created_at_ms",
            "session_state",
            "subagent_cache_read_input_tokens",
            "subagent_cache_write_input_tokens",
            "subagent_input_tokens",
            "subagent_output_tokens",
            "subagent_provider_completed_responses",
            "subagent_tool_failures",
            "subagent_tool_successes",
            "tool_failures",
            "tool_successes",
            "turn_status",
        ];
        assert!(
            status_variable_declarations()
                .iter()
                .map(|declaration| declaration.key)
                .eq(expected_keys)
        );

        let session_id = SessionId("target".to_string());
        let model = crate::ModelSpec {
            provider: "provider".to_string(),
            model: "model".to_string(),
            thinking_level: None,
        };
        let measured = || TurnMetricCount {
            known_sum: 1,
            reported_responses: 1,
            overflowed: false,
        };
        let complete_totals = || TurnMetricsTotals {
            completed_responses: 1,
            tool_successes: 1,
            tool_failures: 1,
            input_tokens: measured(),
            output_tokens: measured(),
            cache_read_input_tokens: measured(),
            cache_write_input_tokens: measured(),
            cache_usage: Some(TurnCacheUsage {
                input_tokens: 1,
                cache_read_input_tokens: 0,
                reported_responses: 1,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        };
        let summary = TurnMetricsSummary {
            root_turns: 1,
            subagent_turns: 1,
            totals: complete_totals(),
            subagent_totals: Some(complete_totals()),
            last_root_turn: Some(TurnMetricsRecord {
                record_id: "record".to_string(),
                parent_record_id: None,
                agent_id: AgentId("agent".to_string()),
                turn_id: TurnId("turn".to_string()),
                status: TurnCompletionStatus::Completed,
                completed_at_ms: 1,
                duration_ms: 1,
                totals: TurnMetricsTotals::default(),
                response_ledger: false,
                intervals: Vec::new(),
            }),
        };
        let context = crate::ContextStatus {
            observation: Some(crate::ContextObservation {
                model: model.clone(),
                input_tokens: Some(1),
                output_tokens: Some(1),
                context_window: Some(100),
            }),
            used_tokens: Some(2),
            input_budget: Some(85),
        };
        let input = StatusDisplayInput {
            session_id: Some(&session_id),
            title: Some("Target title"),
            role: Some("writer"),
            created_at_ms: Some(1),
            busy: Some(false),
            turn_active: Some(false),
            primary_model: Some(&model),
            config_version: Some(1),
            background_busy_count: Some(1),
            summary: Some(&summary),
            live_session_count: Some(1),
            context: Some(&context),
        };
        for declaration in status_variable_declarations() {
            assert_eq!(
                status_value_demand(declaration.key),
                Some(declaration.demand),
                "{}",
                declaration.key
            );
            assert!(
                project_status_value(&input, declaration.key, std::iter::empty()).is_some(),
                "{}",
                declaration.key
            );
        }

        for key in ["", "Busy", "busy ", "unknown"] {
            assert_eq!(status_value_demand(key), None, "{key}");
            assert_eq!(
                project_status_value(&input, key, std::iter::empty()),
                None,
                "{key}"
            );
        }
    }

    #[test]
    fn status_value_demand_union_is_fieldwise_or() {
        let first = StatusValueDemand {
            session_metadata: true,
            background_busy_count: true,
            config_version: true,
            turn_metrics_summary: true,
            ..StatusValueDemand::default()
        };
        let second = StatusValueDemand {
            session_activity: true,
            primary_model: true,
            live_session_count: true,
            context: true,
            ..StatusValueDemand::default()
        };
        assert_eq!(
            first.union(second),
            StatusValueDemand {
                session_metadata: true,
                session_activity: true,
                background_busy_count: true,
                primary_model: true,
                config_version: true,
                live_session_count: true,
                turn_metrics_summary: true,
                context: true,
            }
        );
    }

    #[test]
    fn context_status_projects_measured_used_and_total_ctx_acc_02() {
        let session = SessionId("session".to_owned());
        let mut context = crate::ContextStatus {
            observation: Some(crate::ContextObservation {
                model: crate::ModelSpec {
                    provider: "provider".into(),
                    model: "model".into(),
                    thinking_level: None,
                },
                input_tokens: Some(0),
                output_tokens: Some(0),
                context_window: Some(100),
            }),
            used_tokens: Some(0),
            input_budget: Some(85),
        };
        let project = |context: &crate::ContextStatus| {
            project_status_value(
                &StatusDisplayInput { session_id: Some(&session), context: Some(context), ..Default::default() },
                "context",
                std::iter::empty(),
            ).map(|value| value.into_owned())
        };
        assert_eq!(project(&context).as_deref(), Some("0/100"));
        context.used_tokens = None;
        assert_eq!(project(&context), None);
        context.used_tokens = Some(5);
        context.observation.as_mut().unwrap().context_window = None;
        assert_eq!(project(&context), None);
        assert!(status_value_demand("context").unwrap().context);
    }

    #[test]
    fn busy_and_live_session_count_preserve_unavailable_and_zero_values() {
        let unavailable = StatusDisplayInput::default();
        assert_eq!(
            project_status_value(&unavailable, "busy", std::iter::empty()),
            None
        );
        assert_eq!(
            project_status_value(&unavailable, "live_session_count", std::iter::empty()),
            None
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    busy: Some(false),
                    ..unavailable
                },
                "busy",
                std::iter::empty()
            ),
            Some(Cow::Borrowed("false"))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    busy: Some(true),
                    ..unavailable
                },
                "busy",
                std::iter::empty()
            ),
            Some(Cow::Borrowed("true"))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    live_session_count: Some(0),
                    ..unavailable
                },
                "live_session_count",
                std::iter::empty()
            ),
            Some(Cow::Owned("0".to_string()))
        );
        assert_eq!(
            project_status_value(
                &StatusDisplayInput {
                    live_session_count: Some(12),
                    ..unavailable
                },
                "live_session_count",
                std::iter::empty()
            ),
            Some(Cow::Owned("12".to_string()))
        );
    }

    #[test]
    fn status_value_demands_and_summary_classification_are_exact() {
        assert_eq!(
            status_value_demand("session"),
            Some(StatusValueDemand {
                session_metadata: true,
                ..StatusValueDemand::default()
            })
        );
        assert_eq!(
            status_value_demand("role"),
            Some(StatusValueDemand {
                session_metadata: true,
                ..StatusValueDemand::default()
            })
        );
        assert_eq!(
            status_value_demand("session_created_at_ms"),
            Some(StatusValueDemand {
                session_metadata: true,
                ..StatusValueDemand::default()
            })
        );
        for key in ["turn_status", "session_state"] {
            assert_eq!(
                status_value_demand(key),
                Some(StatusValueDemand {
                    session_metadata: true,
                    session_activity: true,
                    ..StatusValueDemand::default()
                }),
                "{key}"
            );
        }
        assert_eq!(
            status_value_demand("busy"),
            Some(StatusValueDemand {
                session_activity: true,
                ..StatusValueDemand::default()
            })
        );
        assert_eq!(
            status_value_demand("background_busy"),
            Some(StatusValueDemand {
                background_busy_count: true,
                ..StatusValueDemand::default()
            })
        );
        assert_eq!(
            status_value_demand("model"),
            Some(StatusValueDemand {
                primary_model: true,
                ..StatusValueDemand::default()
            })
        );
        assert_eq!(
            status_value_demand("config_version"),
            Some(StatusValueDemand {
                config_version: true,
                ..StatusValueDemand::default()
            })
        );
        assert_eq!(
            status_value_demand("live_session_count"),
            Some(StatusValueDemand {
                live_session_count: true,
                ..StatusValueDemand::default()
            })
        );
        for declaration in status_variable_declarations() {
            assert_eq!(
                status_value_needs_summary(declaration.key),
                declaration.demand.turn_metrics_summary,
                "{}",
                declaration.key
            );
        }
        assert_eq!(status_value_demand("unknown"), None);
        assert!(!status_value_needs_summary("unknown"));
    }

    #[test]
    fn summary_status_classification_matches_supported_projection_keys() {
        let summary_keys = [
            "last_root_turn_status",
            "last_root_turn_completed_at_ms",
            "last_root_turn_duration_ms",
            "recorded_root_turns",
            "recorded_subagent_turns",
            "provider_completed_responses",
            "tool_successes",
            "tool_failures",
            "input_tokens",
            "output_tokens",
            "cache_rate",
            "cache_read_input_tokens",
            "cache_write_input_tokens",
            "subagent_provider_completed_responses",
            "subagent_tool_successes",
            "subagent_tool_failures",
            "subagent_input_tokens",
            "subagent_output_tokens",
            "subagent_cache_read_input_tokens",
            "subagent_cache_write_input_tokens",
        ];
        let summary_demand = StatusValueDemand {
            turn_metrics_summary: true,
            ..StatusValueDemand::default()
        };
        for key in summary_keys {
            assert!(status_value_needs_summary(key), "{key}");
            assert_eq!(status_value_demand(key), Some(summary_demand), "{key}");
        }
        for key in [
            "busy",
            "role",
            "session",
            "turn_status",
            "background_busy",
            "model",
            "config_version",
            "session_state",
            "session_created_at_ms",
            "live_session_count",
            "turn_cache_rate",
            "unknown",
        ] {
            assert!(!status_value_needs_summary(key), "{key}");
        }
    }

    #[test]
    fn summary_projection_preserves_lower_bounds_and_child_totals() {
        let target = SessionId("target".to_string());
        let summary = TurnMetricsSummary {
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
        };
        let input = StatusDisplayInput {
            session_id: Some(&target),
            summary: Some(&summary),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project_status_value(&input, "recorded_root_turns", std::iter::empty()),
            Some(Cow::Owned(format!("≥{}", u64::MAX)))
        );
        assert_eq!(
            project_status_value(&input, "provider_completed_responses", std::iter::empty()),
            Some(Cow::Owned(format!("≥{}", u64::MAX)))
        );
        assert_eq!(
            project_status_value(&input, "input_tokens", std::iter::empty()),
            Some(Cow::Owned("≥0".to_string()))
        );
        assert_eq!(
            project_status_value(&input, "output_tokens", std::iter::empty()),
            None
        );
        assert_eq!(
            project_status_value(&input, "subagent_input_tokens", std::iter::empty()),
            Some(Cow::Owned("44".to_string()))
        );
        assert_eq!(
            project_status_value(&input, "last_root_turn_status", std::iter::empty()),
            Some(Cow::Borrowed("failed"))
        );
        assert_eq!(
            project_status_value(&input, "last_root_turn_completed_at_ms", std::iter::empty()),
            Some(Cow::Owned("123".to_string()))
        );
        assert_eq!(
            project_status_value(&input, "last_root_turn_duration_ms", std::iter::empty()),
            Some(Cow::Owned("45".to_string()))
        );

        let legacy_summary = TurnMetricsSummary {
            subagent_totals: None,
            ..summary.clone()
        };
        let legacy_input = StatusDisplayInput {
            summary: Some(&legacy_summary),
            ..input
        };
        assert_eq!(
            project_status_value(
                &legacy_input,
                "subagent_input_tokens",
                std::iter::empty()
            ),
            None
        );
    }
    #[test]
    fn turn_footer_template_and_classification_are_exact() {
        assert_eq!(
            DEFAULT_TURN_FOOTER_TEMPLATE,
            &[
                "in {turn_uncached_input_tokens|compact}",
                "out {turn_output_tokens|compact}",
                "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})",
                "{turn_duration_seconds} s",
                "~{turn_estimated_output_tokens_per_second} tps",
            ]
        );

        let keys = [
            "turn_input_tokens",
            "turn_uncached_input_tokens",
            "turn_output_tokens",
            "turn_cache_rate",
            "turn_cache_read_input_tokens",
            "turn_cache_write_input_tokens",
            "turn_total_tokens",
            "turn_completed_at_ms",
            "turn_duration_ms",
            "turn_duration_seconds",
            "turn_estimated_output_tokens_per_second",
        ];
        for key in keys {
            assert!(turn_status_value_needs_metrics(key), "{key}");
        }
        assert!(!turn_status_value_needs_metrics("turn_output_tokens_per_second"));

        for key in ["unknown", "turn_status", "bold"] {
            assert!(!turn_status_value_needs_metrics(key), "{key}");
        }

        assert_eq!(
            scan_status_template(
                "{bold}{turn_input_tokens}{unknown}{#00ff11}{turn_completed_at_ms}{reset}"
            )
            .collect::<Vec<_>>(),
            vec![
                StatusTemplateToken::Style(StatusTemplateStyle::Bold),
                StatusTemplateToken::Placeholder("turn_input_tokens"),
                StatusTemplateToken::Placeholder("unknown"),
                StatusTemplateToken::Style(StatusTemplateStyle::ForegroundRgb(0, 255, 17)),
                StatusTemplateToken::Placeholder("turn_completed_at_ms"),
                StatusTemplateToken::Style(StatusTemplateStyle::Reset),
            ]
        );
    }

    #[test]
    fn turn_footer_projection_formats_exact_counts_and_omits_unknown_values() {
        let exact_count = |known_sum| TurnMetricCount {
            known_sum,
            reported_responses: 2,
            overflowed: false,
        };
        let view = turn_metrics_view(
            TurnMetricsTotals {
                completed_responses: 2,
                input_tokens: exact_count(0),
                output_tokens: exact_count(9),
                request_output: Some(TurnRequestOutputMetrics {
                    output_tokens: 9,
                    duration_ns: 56_000_000,
                    reported_responses: 2,
                    overflowed: false,
                }),
                cache_read_input_tokens: TurnMetricCount::default(),
                cache_write_input_tokens: exact_count(4),
                uncached_input_tokens: exact_count(0),
                ..TurnMetricsTotals::default()
            },

            1_234,
            56,
            Some(0),
        );

        for (key, expected) in [
            ("turn_input_tokens", "0"),
            ("turn_output_tokens", "9"),
            ("turn_cache_write_input_tokens", "4"),
            ("turn_uncached_input_tokens", "0"),
            ("turn_total_tokens", "0"),
            ("turn_completed_at_ms", "1234"),
            ("turn_duration_ms", "56"),
            ("turn_duration_seconds", "56"),
            ("turn_estimated_output_tokens_per_second", "160.7"),
        ] {
            assert_eq!(
                project_turn_status_value(&view, key).as_deref(),
                Some(expected),
                "{key}"
            );
        }
        assert_eq!(
            project_turn_status_value(&view, "turn_cache_read_input_tokens"),
            None
        );
        assert_eq!(
            project_turn_status_value(&view, "turn_uncached_input_tokens"),
            Some("0".to_string())
        );
        assert_eq!(project_turn_status_value(&view, "unknown"), None);
        let missing = turn_metrics_view(
            TurnMetricsTotals {
                completed_responses: 1,
                ..TurnMetricsTotals::default()
            },
            0,
            1,
            None,
        );
        assert_eq!(
            project_turn_status_value(&missing, "turn_uncached_input_tokens"),
            None
        );

    }

    #[test]
    fn turn_footer_projection_marks_partial_overflow_and_saturated_counts() {
        let partial = turn_metrics_view(
            TurnMetricsTotals {
                completed_responses: 3,
                input_tokens: TurnMetricCount {
                    known_sum: 12,
                    reported_responses: 2,
                    overflowed: false,
                },
                output_tokens: TurnMetricCount {
                    known_sum: 34,
                    reported_responses: 3,
                    overflowed: true,
                },
                uncached_input_tokens: TurnMetricCount {
                    known_sum: 7,
                    reported_responses: 2,
                    overflowed: false,
                },
                ..TurnMetricsTotals::default()
            },
            10,
            20,
            None,
        );
        assert_eq!(
            project_turn_status_value(&partial, "turn_input_tokens"),
            Some("≥12".to_string())
        );
        assert_eq!(
            project_turn_status_value(&partial, "turn_output_tokens"),
            Some("≥34".to_string())
        );
        assert_eq!(
            project_turn_status_value(&partial, "turn_uncached_input_tokens"),
            Some("≥7".to_string())
        );

        assert_eq!(
            project_turn_status_value(&partial, "turn_estimated_output_tokens_per_second"),
            None
        );
        assert_eq!(project_turn_status_value(&partial, "turn_total_tokens"), None);
        assert_eq!(
            project_turn_status_value(&partial, "turn_output_tokens_per_second"),
            None
        );

        let overflowed_uncached = turn_metrics_view(
            TurnMetricsTotals {
                completed_responses: 2,
                uncached_input_tokens: TurnMetricCount {
                    known_sum: 8,
                    reported_responses: 2,
                    overflowed: true,
                },
                ..TurnMetricsTotals::default()
            },
            10,
            20,
            None,
        );
        assert_eq!(
            project_turn_status_value(&overflowed_uncached, "turn_uncached_input_tokens"),
            Some("≥8".to_string())
        );

        let saturated_count = TurnMetricsTotals {
            completed_responses: u64::MAX,
            input_tokens: TurnMetricCount {
                known_sum: u64::MAX,
                reported_responses: u64::MAX,
                overflowed: false,
            },
            output_tokens: TurnMetricCount {
                known_sum: 17,
                reported_responses: u64::MAX,
                overflowed: false,
            },
            uncached_input_tokens: TurnMetricCount {
                known_sum: 9,
                reported_responses: u64::MAX,
                overflowed: false,
            },
            request_output: Some(TurnRequestOutputMetrics {
                output_tokens: 17,
                duration_ns: 20,
                reported_responses: u64::MAX,
                overflowed: false,
            }),
            ..TurnMetricsTotals::default()
        };

        let saturated = turn_metrics_view(saturated_count, u64::MAX, u64::MAX, None);
        assert_eq!(
            project_turn_status_value(&saturated, "turn_input_tokens"),
            Some(format!("≥{}", u64::MAX))
        );
        assert_eq!(
            project_turn_status_value(&saturated, "turn_output_tokens"),
            Some("≥17".to_string())
        );
        assert_eq!(
            project_turn_status_value(&saturated, "turn_completed_at_ms"),
            Some(u64::MAX.to_string())
        );
        assert_eq!(
            project_turn_status_value(&saturated, "turn_uncached_input_tokens"),
            Some("≥9".to_string())
        );
        assert_eq!(
            project_turn_status_value(&saturated, "turn_duration_ms"),
            Some(format!("≥{}", u64::MAX))
        );
        assert_eq!(
            project_turn_status_value(&saturated, "turn_duration_seconds"),
            Some(format!("≥{}", u64::MAX))
        );
        assert_eq!(
            project_turn_status_value(&saturated, "turn_estimated_output_tokens_per_second"),
            None
        );
    }

    #[test]
    fn turn_footer_duration_projects_raw_milliseconds() {
        for (duration_ms, expected) in [
            (0, "0"),
            (1, "1"),
            (1_000, "1000"),
            (1_200, "1200"),
            (u64::MAX, "≥18446744073709551615"),
        ] {
            let view = turn_metrics_view(TurnMetricsTotals::default(), 0, duration_ms, None);
            for key in ["turn_duration_ms", "turn_duration_seconds"] {
                assert_eq!(
                    project_turn_status_value(&view, key).as_deref(),
                    Some(expected),
                    "{key} {duration_ms}"
                );
            }
        }
    }

    #[test]
    fn status_placeholder_key_strips_only_declared_base_keys() {
        assert_eq!(
            status_placeholder_key("turn_uncached_input_tokens|compact"),
            "turn_uncached_input_tokens"
        );
        assert_eq!(
            status_placeholder_key("input_tokens|grouped"),
            "input_tokens"
        );
        assert_eq!(
            status_placeholder_key("cache_rate|percent"),
            "cache_rate"
        );
        assert_eq!(
            status_placeholder_key("turn_cache_rate|percent"),
            "turn_cache_rate"
        );
        assert_eq!(
            status_placeholder_key("session_created_at_ms|yyyy|UTC"),
            "session_created_at_ms"
        );
        assert_eq!(status_placeholder_key("session"), "session");
        assert_eq!(
            status_placeholder_key("extension_item|compact"),
            "extension_item|compact"
        );
        assert_eq!(
            status_placeholder_key("unknown|session|UTC"),
            "unknown|session|UTC"
        );
        assert_eq!(
            status_placeholder_key("turn_input_tokens_extra|compact"),
            "turn_input_tokens_extra|compact"
        );
        assert_eq!(
            status_placeholder_key("turn_output_tokens_per_second|ms"),
            "turn_output_tokens_per_second|ms"
        );
    }

    #[test]
    fn turn_footer_estimated_rate_uses_paired_sums_and_rounds_half_up() {
        let make_rate_view = |completed_responses, output_tokens, duration_ns| {
            turn_metrics_view(
                TurnMetricsTotals {
                    completed_responses,
                    request_output: Some(TurnRequestOutputMetrics {
                        output_tokens,
                        duration_ns,
                        reported_responses: completed_responses,
                        overflowed: false,
                    }),
                    ..TurnMetricsTotals::default()
                },
                0,
                123_456,
                None,
            )
        };

        let tie = make_rate_view(1, 1, 4_000_000_000);
        assert_eq!(
            project_turn_status_value(&tie, "turn_estimated_output_tokens_per_second"),
            Some("0.3".to_string())
        );
        let below_tie = make_rate_view(1, 1, 4_001_000_000);
        assert_eq!(
            project_turn_status_value(&below_tie, "turn_estimated_output_tokens_per_second"),
            Some("0.2".to_string())
        );

        let ratio_of_sums = make_rate_view(2, 4, 1_100_000_000);
        assert_eq!(
            project_turn_status_value(
                &ratio_of_sums,
                "turn_estimated_output_tokens_per_second"
            ),
            Some("3.6".to_string())
        );

        let very_large = make_rate_view(1, u64::MAX, 1);
        assert_eq!(
            project_turn_status_value(
                &very_large,
                "turn_estimated_output_tokens_per_second"
            ),
            Some("18446744073709551615000000000.0".to_string())
        );
        assert_eq!(
            project_turn_status_value(&very_large, "turn_output_tokens_per_second"),
            None
        );
    }

    #[test]
    fn turn_footer_estimated_rate_requires_complete_positive_request_pairs() {
        let exact_output = TurnMetricCount {
            known_sum: 12,
            reported_responses: 1,
            overflowed: false,
        };
        let make_view = |completed_responses, request_output| {
            turn_metrics_view(
                TurnMetricsTotals {
                    completed_responses,
                    output_tokens: exact_output,
                    request_output,
                    ..TurnMetricsTotals::default()
                },
                0,
                1_000,
                None,
            )
        };
        let pair = |output_tokens, duration_ns, reported_responses, overflowed| {
            Some(TurnRequestOutputMetrics {
                output_tokens,
                duration_ns,
                reported_responses,
                overflowed,
            })
        };
        let invalid_views = [
            make_view(1, None),
            make_view(2, pair(12, 1_000_000_000, 1, false)),
            make_view(1, pair(12, 1_000_000_000, 1, true)),
            make_view(u64::MAX, pair(12, 1_000_000_000, u64::MAX, false)),
            make_view(0, pair(12, 1_000_000_000, 0, false)),
            make_view(1, pair(0, 1_000_000_000, 1, false)),
            make_view(1, pair(12, 0, 1, false)),
            make_view(1, pair(12, 1_000_000_000, 0, false)),
        ];
        for view in invalid_views {
            assert_eq!(
                project_turn_status_value(
                    &view,
                    "turn_estimated_output_tokens_per_second"
                ),
                None
            );
        }
    }

    #[test]
    fn turn_footer_estimated_rate_ignores_legacy_stream_spans_and_incomplete_mixes() {
        let legacy_only = turn_metrics_view(
            TurnMetricsTotals {
                completed_responses: 1,
                output_tokens: TurnMetricCount {
                    known_sum: u64::MAX,
                    reported_responses: 1,
                    overflowed: false,
                },
                stream_output: Some(TurnStreamOutputMetrics {
                    output_tokens: u64::MAX,
                    duration_ns: 1,
                    reported_responses: 1,
                    overflowed: false,
                }),
                ..TurnMetricsTotals::default()
            },
            0,
            0,
            None,
        );
        assert_eq!(
            project_turn_status_value(
                &legacy_only,
                "turn_estimated_output_tokens_per_second"
            ),
            None
        );

        let mixed = turn_metrics_view(
            TurnMetricsTotals {
                completed_responses: 2,
                request_output: Some(TurnRequestOutputMetrics {
                    output_tokens: 12,
                    duration_ns: 1_000_000_000,
                    reported_responses: 1,
                    overflowed: false,
                }),
                stream_output: Some(TurnStreamOutputMetrics {
                    output_tokens: u64::MAX,
                    duration_ns: 1,
                    reported_responses: 2,
                    overflowed: false,
                }),
                ..TurnMetricsTotals::default()
            },
            0,
            0,
            None,
        );
        assert_eq!(
            project_turn_status_value(
                &mixed,
                "turn_estimated_output_tokens_per_second"
            ),
            None
        );
    }

    #[test]
    fn cache_rate_projects_summary_paired_usage_with_quality_guards() {
        let target = SessionId("target".to_string());
        let project = |usage| {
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
            project_status_value(&input, "cache_rate", std::iter::empty())
                .map(|value| value.into_owned())
        };
        let usage = |input_tokens, cache_read_input_tokens, reported_responses, overflowed| {
            Some(TurnCacheUsage {
                input_tokens,
                cache_read_input_tokens,
                reported_responses,
                overflowed,
            })
        };

        assert_eq!(
            project(usage(4, 1, 2, false)),
            Some("0.25".to_string())
        );
        assert_eq!(
            project(usage(3, 1, 1, false)),
            Some((1.0_f64 / 3.0_f64).to_string())
        );
        assert_eq!(project(usage(10, 0, 1, false)), Some("0".to_string()));
        assert_eq!(project(None), None);
        assert_eq!(project(usage(0, 0, 1, false)), None);
        assert_eq!(project(usage(4, 5, 1, false)), None);
        assert_eq!(project(usage(10, 2, 0, false)), None);
        assert_eq!(project(usage(10, 2, 4, false)), None);
        assert_eq!(project(usage(10, 2, u64::MAX, false)), None);
        assert_eq!(project(usage(10, 2, 1, true)), None);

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
            project_status_value(
                &legacy_summary_without_pairs,
                "cache_rate",
                std::iter::empty()
            ),
            None
        );
        let missing_focus = StatusDisplayInput {
            summary: Some(&legacy_only),
            ..StatusDisplayInput::default()
        };
        assert_eq!(
            project_status_value(&missing_focus, "cache_rate", std::iter::empty()),
            None
        );
    }

    #[test]
    fn turn_cache_rate_projects_paired_usage_with_quality_guards() {
        let project = |cache_usage| {
            let view = turn_metrics_view(
                TurnMetricsTotals {
                    completed_responses: 3,
                    cache_usage,
                    ..TurnMetricsTotals::default()
                },
                0,
                1,
                None,
            );
            project_turn_status_value(&view, "turn_cache_rate")
        };
        let usage = |input_tokens, cache_read_input_tokens, reported_responses, overflowed| {
            Some(TurnCacheUsage {
                input_tokens,
                cache_read_input_tokens,
                reported_responses,
                overflowed,
            })
        };

        assert_eq!(
            project(usage(4, 1, 2, false)),
            Some("0.25".to_string())
        );
        assert_eq!(
            project(usage(3, 1, 1, false)),
            Some((1.0_f64 / 3.0_f64).to_string())
        );
        assert_eq!(project(usage(10, 0, 1, false)), Some("0".to_string()));
        assert_eq!(project(None), None);
        assert_eq!(project(usage(0, 0, 1, false)), None);
        assert_eq!(project(usage(4, 5, 1, false)), None);
        assert_eq!(project(usage(10, 2, 0, false)), None);
        assert_eq!(project(usage(10, 2, 4, false)), None);
        assert_eq!(project(usage(10, 2, u64::MAX, false)), None);
        assert_eq!(project(usage(10, 2, 1, true)), None);
    }

    #[test]
    fn turn_cache_rate_applies_legacy_pair_validation() {
        let project = |completed_responses,
                       input_tokens: TurnMetricCount,
                       cache_read_input_tokens: TurnMetricCount,
                       uncached_input_tokens: TurnMetricCount| {
            let view = turn_metrics_view(
                TurnMetricsTotals {
                    completed_responses,
                    input_tokens,
                    cache_read_input_tokens,
                    uncached_input_tokens,
                    ..TurnMetricsTotals::default()
                },
                0,
                1,
                None,
            );
            project_turn_status_value(&view, "turn_cache_rate")
        };
        let count = |known_sum, reported_responses, overflowed| TurnMetricCount {
            known_sum,
            reported_responses,
            overflowed,
        };

        assert_eq!(
            project(1, count(10, 1, false), count(2, 1, false), TurnMetricCount::default()),
            Some("0.2".to_string())
        );
        assert_eq!(
            project(1, count(10, 1, false), count(0, 1, false), TurnMetricCount::default()),
            Some("0".to_string())
        );
        assert_eq!(
            project(
                2,
                count(10, 2, false),
                count(4, 2, false),
                count(6, 2, false)
            ),
            Some("0.4".to_string())
        );
        assert_eq!(
            project(2, count(10, 2, false), count(4, 2, false), TurnMetricCount::default()),
            None
        );
        assert_eq!(
            project(1, count(0, 1, false), count(0, 1, false), TurnMetricCount::default()),
            None
        );
        assert_eq!(
            project(1, count(2, 1, false), count(3, 1, false), TurnMetricCount::default()),
            None
        );
        assert_eq!(
            project(1, count(10, 1, true), count(2, 1, false), TurnMetricCount::default()),
            None
        );
        assert_eq!(
            project(
                u64::MAX,
                count(10, u64::MAX, false),
                count(2, u64::MAX, false),
                TurnMetricCount::default()
            ),
            None
        );
        assert_eq!(
            project(1, count(10, 1, false), count(2, 0, false), TurnMetricCount::default()),
            None
        );
    }

    #[test]
    fn turn_cache_rate_uses_only_selected_interval_or_legacy_execution() {
        let record = TurnMetricsRecord {
            record_id: "record".to_string(),
            parent_record_id: None,
            agent_id: AgentId("agent".to_string()),
            turn_id: TurnId("turn".to_string()),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 1,
            duration_ms: 1,
            totals: TurnMetricsTotals {
                completed_responses: 1,
                cache_usage: Some(TurnCacheUsage {
                    input_tokens: 2,
                    cache_read_input_tokens: 1,
                    reported_responses: 1,
                    overflowed: false,
                }),
                ..TurnMetricsTotals::default()
            },
            response_ledger: false,
            intervals: vec![crate::TurnInterval {
                record_id: "record".to_string(),
                index: 0,
                tool_execution_id: None,
                duration_ms: 1,
                completed_at_ms: 1,
                totals: TurnMetricsTotals {
                    completed_responses: 1,
                    cache_usage: Some(TurnCacheUsage {
                        input_tokens: 5,
                        cache_read_input_tokens: 1,
                        reported_responses: 1,
                        overflowed: false,
                    }),
                    ..TurnMetricsTotals::default()
                },
            }],
        };
        let view = crate::TurnMetricsView::from(record);
        assert_eq!(
            project_turn_status_value(&view, "turn_cache_rate"),
            Some("0.5".to_string())
        );
        let selected = view.select_interval(Some(0)).unwrap();
        assert_eq!(
            project_turn_status_value(&selected, "turn_cache_rate"),
            Some("0.2".to_string())
        );
    }

    #[test]
    fn response_status_projection_uses_selected_new_interval_and_rejects_new_empty_fallback() {
        let interval =
            |index, tool_execution_id: Option<&str>, completed_at_ms, duration_ms, input, output| {
                crate::TurnInterval {
                    record_id: "record".to_string(),
                    index,
                    tool_execution_id: tool_execution_id.map(str::to_string),
                    duration_ms,
                    completed_at_ms,
                    totals: TurnMetricsTotals {
                        completed_responses: 1,
                        input_tokens: TurnMetricCount {
                            known_sum: input,
                            reported_responses: 1,
                            overflowed: false,
                        },
                        output_tokens: TurnMetricCount {
                            known_sum: output,
                            reported_responses: 1,
                            overflowed: false,
                        },
                        ..TurnMetricsTotals::default()
                    },
                }
            };
        let mut record = TurnMetricsRecord {
            record_id: "record".to_string(),
            parent_record_id: None,
            agent_id: AgentId("agent".to_string()),
            turn_id: TurnId("turn".to_string()),
            status: TurnCompletionStatus::Failed,
            completed_at_ms: 999,
            duration_ms: 999,
            totals: TurnMetricsTotals::default(),
            response_ledger: true,
            intervals: vec![
                interval(0, Some("exec-0"), 20, 10, 4, 2),
                interval(1, None, 50, 30, 8, 6),
            ],
        };
        let view = crate::TurnMetricsView::from(record.clone());
        let latest = view.select_interval(None).expect("latest response");
        assert_eq!(latest.record.status, TurnCompletionStatus::Completed);
        assert!(latest.record.response_ledger);
        assert_eq!(latest.record.completed_at_ms, 50);
        assert_eq!(latest.record.duration_ms, 30);
        assert_eq!(
            project_turn_status_value(&latest, "turn_completed_at_ms").as_deref(),
            Some("50")
        );
        assert_eq!(
            project_turn_status_value(&latest, "turn_duration_seconds").as_deref(),
            Some("30")
        );
        assert_eq!(
            project_turn_status_value(&latest, "turn_input_tokens").as_deref(),
            Some("8")
        );
        assert_eq!(
            project_turn_status_value(&latest, "turn_output_tokens").as_deref(),
            Some("6")
        );
        assert_eq!(
            project_turn_status_value(&latest, "turn_total_tokens").as_deref(),
            Some("14")
        );
        let first = view.select_interval(Some(0)).expect("first response");
        assert_eq!(first.record.status, TurnCompletionStatus::Completed);
        assert_eq!(first.record.completed_at_ms, 20);
        assert_eq!(first.record.duration_ms, 10);
        assert_eq!(
            project_turn_status_value(&first, "turn_total_tokens").as_deref(),
            Some("6")
        );
        assert_eq!(
            project_turn_status_value(&first, "turn_estimated_output_tokens_per_second"),
            None
        );
        assert_eq!(view.select_interval(Some(2)), None);
        assert_eq!(view.select_interval(Some(u32::MAX)), None);

        record.intervals.clear();
        let empty_new = crate::TurnMetricsView::from(record);
        assert_eq!(empty_new.select_interval(None), None);
        assert_eq!(empty_new.select_interval(Some(0)), None);
        assert_eq!(
            project_turn_status_value(&empty_new, "turn_output_tokens"),
            None
        );

        let mut legacy = empty_new.record.clone();
        legacy.response_ledger = false;
        legacy.completed_at_ms = 77;
        legacy.duration_ms = 33;
        legacy.totals = TurnMetricsTotals {
            completed_responses: 1,
            output_tokens: TurnMetricCount {
                known_sum: 5,
                reported_responses: 1,
                overflowed: false,
            },
            ..TurnMetricsTotals::default()
        };
        let legacy_view = crate::TurnMetricsView::from(legacy);
        let fallback = legacy_view
            .select_interval(None)
            .expect("legacy whole-execution fallback");
        assert!(!fallback.record.response_ledger);
        assert_eq!(fallback.record.status, TurnCompletionStatus::Failed);
        assert_eq!(
            project_turn_status_value(&fallback, "turn_duration_seconds").as_deref(),
            Some("33")
        );
        assert_eq!(
            project_turn_status_value(&fallback, "turn_output_tokens").as_deref(),
            Some("5")
        );
        assert_eq!(legacy_view.select_interval(Some(0)), None);
    }

}
