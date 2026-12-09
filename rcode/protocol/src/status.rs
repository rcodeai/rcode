// Spec: PROTO-API-09

use crate::SessionId;
use rcode_core::{CoreError, CoreResult, Scope};
use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};

/// Default template for the top status bar.
pub const DEFAULT_TOP_STATUS_TEMPLATE: &[&str] = &["{session}"];

/// Default template for the bottom status bar.
pub const DEFAULT_BOTTOM_STATUS_TEMPLATE: &[&str] =
    &["{turn_status}", "{background_busy}", "{model}", "config v{config_version}"];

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SummaryStatusKey {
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

fn summary_status_key(key: &str) -> Option<SummaryStatusKey> {
    Some(match key {
        "last_root_turn_status" => SummaryStatusKey::LastRootTurnStatus,
        "last_root_turn_completed_at_ms" => SummaryStatusKey::LastRootTurnCompletedAtMs,
        "last_root_turn_duration_ms" => SummaryStatusKey::LastRootTurnDurationMs,
        "recorded_root_turns" => SummaryStatusKey::RecordedRootTurns,
        "recorded_subagent_turns" => SummaryStatusKey::RecordedSubagentTurns,
        "provider_completed_responses" => SummaryStatusKey::ProviderCompletedResponses,
        "tool_successes" => SummaryStatusKey::ToolSuccesses,
        "tool_failures" => SummaryStatusKey::ToolFailures,
        "input_tokens" => SummaryStatusKey::InputTokens,
        "output_tokens" => SummaryStatusKey::OutputTokens,
        "cache_read_input_tokens" => SummaryStatusKey::CacheReadInputTokens,
        "cache_write_input_tokens" => SummaryStatusKey::CacheWriteInputTokens,
        "subagent_provider_completed_responses" => {
            SummaryStatusKey::SubagentProviderCompletedResponses
        }
        "subagent_tool_successes" => SummaryStatusKey::SubagentToolSuccesses,
        "subagent_tool_failures" => SummaryStatusKey::SubagentToolFailures,
        "subagent_input_tokens" => SummaryStatusKey::SubagentInputTokens,
        "subagent_output_tokens" => SummaryStatusKey::SubagentOutputTokens,
        "subagent_cache_read_input_tokens" => SummaryStatusKey::SubagentCacheReadInputTokens,
        "subagent_cache_write_input_tokens" => SummaryStatusKey::SubagentCacheWriteInputTokens,
        _ => return None,
    })
}

/// Returns whether `key` requires a durable turn-metrics summary.
pub fn status_value_needs_summary(key: &str) -> bool {
    summary_status_key(key).is_some()
}

/// Borrowed, typed facts for a pure status-value projection; no live scope identity is required.
#[derive(Debug, Clone, Copy, Default)]
pub struct StatusDisplayInput<'a> {
    /// `None` is a valid no-focus input.
    pub session_id: Option<&'a SessionId>,
    pub title: Option<&'a str>,
    pub created_at_ms: Option<u64>,
    pub busy: Option<bool>,
    pub turn_active: Option<bool>,
    pub primary_model: Option<&'a crate::ModelSpec>,
    pub config_version: Option<u64>,
    /// Excludes the target session; `None` means not requested.
    pub background_busy_count: Option<usize>,
    pub summary: Option<&'a crate::TurnMetricsSummary>,
    pub live_session_count: Option<usize>,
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
    if let Some(summary_key) = summary_status_key(key) {
        return project_summary_status_value(input, summary_key);
    }

    use std::borrow::Cow;
    Some(match key {
        "session" => {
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
        "turn_status" => {
            input.session_id?;
            if input.busy == Some(true) || input.turn_active == Some(true) {
                Cow::Borrowed("turn running")
            } else if input.busy == Some(false) && input.turn_active == Some(false) {
                Cow::Borrowed("")
            } else {
                return None;
            }
        }
        "background_busy" => match input.background_busy_count? {
            0 => Cow::Borrowed(""),
            count => Cow::Owned(format!("{count} background session(s) busy")),
        },
        "model" => {
            input.session_id?;
            sanitize_status_value(Cow::Owned(input.primary_model?.to_string()))
        }
        "config_version" => Cow::Owned(input.config_version?.to_string()),
        "session_state" => {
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
        "session_created_at_ms" => {
            input.session_id?;
            Cow::Owned(input.created_at_ms?.to_string())
        }
        "live_session_count" => Cow::Owned(input.live_session_count?.to_string()),
        _ => return None,
    })
}

fn project_summary_status_value<'a>(
    input: &StatusDisplayInput<'a>,
    key: SummaryStatusKey,
) -> Option<std::borrow::Cow<'a, str>> {
    use std::borrow::Cow;

    input.session_id?;
    let summary = input.summary?;
    match key {
        SummaryStatusKey::LastRootTurnStatus => Some(Cow::Borrowed(turn_completion_label(
            summary.last_root_turn.as_ref()?.status,
        ))),
        SummaryStatusKey::LastRootTurnCompletedAtMs => Some(Cow::Owned(
            summary.last_root_turn.as_ref()?.completed_at_ms.to_string(),
        )),
        SummaryStatusKey::LastRootTurnDurationMs => Some(Cow::Owned(
            summary.last_root_turn.as_ref()?.duration_ms.to_string(),
        )),
        SummaryStatusKey::RecordedRootTurns => {
            Some(lower_bound_counter(summary.root_turns))
        }
        SummaryStatusKey::RecordedSubagentTurns => {
            Some(lower_bound_counter(summary.subagent_turns))
        }
        SummaryStatusKey::ProviderCompletedResponses => {
            Some(lower_bound_counter(summary.totals.completed_responses))
        }
        SummaryStatusKey::ToolSuccesses => Some(lower_bound_counter(summary.totals.tool_successes)),
        SummaryStatusKey::ToolFailures => Some(lower_bound_counter(summary.totals.tool_failures)),
        SummaryStatusKey::InputTokens => {
            metric_count_value(summary.totals.input_tokens, summary.totals.completed_responses)
        }
        SummaryStatusKey::OutputTokens => {
            metric_count_value(summary.totals.output_tokens, summary.totals.completed_responses)
        }
        SummaryStatusKey::CacheReadInputTokens => metric_count_value(
            summary.totals.cache_read_input_tokens,
            summary.totals.completed_responses,
        ),
        SummaryStatusKey::CacheWriteInputTokens => metric_count_value(
            summary.totals.cache_write_input_tokens,
            summary.totals.completed_responses,
        ),
        SummaryStatusKey::SubagentProviderCompletedResponses => Some(lower_bound_counter(
            summary.subagent_totals.as_ref()?.completed_responses,
        )),
        SummaryStatusKey::SubagentToolSuccesses => Some(lower_bound_counter(
            summary.subagent_totals.as_ref()?.tool_successes,
        )),
        SummaryStatusKey::SubagentToolFailures => Some(lower_bound_counter(
            summary.subagent_totals.as_ref()?.tool_failures,
        )),
        SummaryStatusKey::SubagentInputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.input_tokens, totals.completed_responses)
        }
        SummaryStatusKey::SubagentOutputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.output_tokens, totals.completed_responses)
        }
        SummaryStatusKey::SubagentCacheReadInputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.cache_read_input_tokens, totals.completed_responses)
        }
        SummaryStatusKey::SubagentCacheWriteInputTokens => {
            let totals = summary.subagent_totals.as_ref()?;
            metric_count_value(totals.cache_write_input_tokens, totals.completed_responses)
        }
    }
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
    let exact = completed_responses < u64::MAX
        && count.reported_responses == completed_responses
        && !count.overflowed;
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
        AgentId, TurnCompletionStatus, TurnId, TurnMetricCount, TurnMetricsRecord,
        TurnMetricsSummary, TurnMetricsTotals,
    };
    use std::borrow::Cow;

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
            Some(Cow::Owned("prov ider/mod el".to_string()))
        );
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
        for key in summary_keys {
            assert!(status_value_needs_summary(key), "{key}");
        }
        for key in [
            "session",
            "turn_status",
            "background_busy",
            "model",
            "config_version",
            "session_state",
            "session_created_at_ms",
            "live_session_count",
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
}
