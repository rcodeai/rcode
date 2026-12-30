// Spec: PROTO-API-09

use crate::SessionId;
use rcode_core::{CoreError, CoreResult, ScopeId};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};

/// Default template for the top status bar.
pub const DEFAULT_TOP_STATUS_TEMPLATE: &[&str] = &["{session}"];

/// Default template for the bottom status bar.
pub const DEFAULT_BOTTOM_STATUS_TEMPLATE: &[&str] = &[
    "{turn_status}",
    "{background_busy_count|hide_zero} background busy",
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

/// Typed fact categories required by a registered status display variable.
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
    pub paths: bool,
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
            paths: self.paths || other.paths,
        }
    }
}

/// Registered declaration kind; determines the formatting directives clients apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusValueKind {
    Count,
    Duration,
    Ratio,
    Timestamp,
    Text,
}

/// Public static metadata for one registered status bar key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusVariableDeclaration {
    pub key: &'static str,
    pub description: &'static str,
    pub kind: StatusValueKind,
    pub demand: StatusValueDemand,
}

/// Borrowed, typed facts for pure status-value provider projections.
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
    /// Live-session paths; supplied only when selected declarations demand them.
    pub paths: Option<&'a StatusPaths>,
}

/// Synchronous live-session path snapshot fenced by the live incarnation's `ScopeId`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusPaths {
    pub scope_id: ScopeId,
    pub directory: Option<PathBuf>,
    pub workspace_root: Option<PathBuf>,
    pub base_directory: Option<PathBuf>,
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

/// Lexical display helper for path keys without filesystem access or canonicalization.
///
/// When `name_only` is true it returns the original basename (a root uses its root
/// representation); otherwise a captured `home` prefix is abbreviated by exact path components
/// to `~`.
pub fn status_path_label(path: &Path, home: Option<&Path>, name_only: bool) -> String {
    if name_only {
        return match path.file_name() {
            Some(name) => name.to_string_lossy().into_owned(),
            None => path.to_string_lossy().into_owned(),
        };
    }
    if let Some(home) = home {
        let mut home_components = home.components().peekable();
        if home_components.peek().is_some() {
            let mut path_components = path.components();
            let matches_home = home_components.all(|home_component| {
                path_components.next().is_some_and(|path_component| path_component == home_component)
            });
            if matches_home {
                let mut abbreviated = PathBuf::from("~");
                for component in path_components {
                    abbreviated.push(component.as_os_str());
                }
                return abbreviated.to_string_lossy().into_owned();
            }
        }
    }
    path.to_string_lossy().into_owned()
}

/// Paired cache-read rate fraction for one completed-response count.
pub fn cache_rate_value(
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


/// Bounded decimal text for a count; saturated counters remain a truthful lower bound.
pub fn lower_bound_counter<'a>(value: u64) -> std::borrow::Cow<'a, str> {
    if value == u64::MAX {
        std::borrow::Cow::Owned(format!("≥{value}"))
    } else {
        std::borrow::Cow::Owned(value.to_string())
    }
}

/// Projects one count dimension from reported response coverage.
pub fn metric_count_value<'a>(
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

/// Stable snake_case label for one turn completion status.
pub fn turn_completion_label(status: crate::TurnCompletionStatus) -> &'static str {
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

/// Canonical per-turn key names shared by lookup and guide enumeration.
const TURN_STATUS_KEY_NAMES: [&str; 11] = [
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

/// Enumerates the canonical per-turn keys for guide generation without reading a turn.
pub fn turn_status_keys() -> &'static [&'static str] {
    &TURN_STATUS_KEY_NAMES
}

fn turn_status_key(key: &str) -> Option<TurnStatusKey> {
    let index = TURN_STATUS_KEY_NAMES
        .iter()
        .position(|candidate| *candidate == key)?;
    Some(match index {
        0 => TurnStatusKey::InputTokens,
        1 => TurnStatusKey::UncachedInputTokens,
        2 => TurnStatusKey::OutputTokens,
        3 => TurnStatusKey::CacheRate,
        4 => TurnStatusKey::CacheReadInputTokens,
        5 => TurnStatusKey::CacheWriteInputTokens,
        6 => TurnStatusKey::TotalTokens,
        7 => TurnStatusKey::CompletedAtMs,
        8 => TurnStatusKey::DurationMs,
        9 => TurnStatusKey::DurationSeconds,
        10 => TurnStatusKey::EstimatedOutputTokensPerSecond,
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


/// True only for exact, complete positive response coverage without overflow.
pub fn exact_turn_metric_coverage(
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

/// Provides the declaration and synchronous safe value for one status bar item.
pub trait StatusBarItemProvider: Send + Sync {
    fn declaration(&self) -> StatusVariableDeclaration;
    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String>;
}

#[derive(Clone)]
struct StatusBarRegistration {
    declaration: StatusVariableDeclaration,
    provider: Arc<dyn StatusBarItemProvider>,
}

/// Thread-safe registry of status bar item providers.
#[derive(Default)]
pub struct StatusBarRegistry {
    providers: RwLock<Arc<BTreeMap<&'static str, StatusBarRegistration>>>,
}

impl StatusBarRegistry {
    /// Creates an empty status bar registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a provider, rejecting duplicate item keys.
    pub fn register(&self, provider: Arc<dyn StatusBarItemProvider>) -> CoreResult<()> {
        let declaration = provider.declaration();
        let key = declaration.key;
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
        Arc::make_mut(&mut providers).insert(
            key,
            StatusBarRegistration {
                declaration,
                provider,
            },
        );
        Ok(())
    }

    /// Returns every registered declaration in deterministic case-sensitive key order.
    pub fn declarations(&self) -> Vec<StatusVariableDeclaration> {
        let providers = self
            .providers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        providers
            .values()
            .map(|registration| registration.declaration)
            .collect()
    }

    /// Selects distinct registered keys referenced by the supplied templates.
    pub fn select<'a>(&self, templates: impl IntoIterator<Item = &'a str>) -> StatusSelection {
        let providers = self
            .providers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut selected = BTreeMap::new();
        for template in templates {
            for token in scan_status_template(template) {
                let StatusTemplateToken::Placeholder(expression) = token else {
                    continue;
                };
                let resolved = expression
                    .split_once('|')
                    .map(|(base, _)| base)
                    .filter(|base| providers.contains_key(base))
                    .unwrap_or(expression);
                if let Some(registration) = providers.get(resolved) {
                    selected.insert(registration.declaration.key, registration.clone());
                }
            }
        }
        StatusSelection {
            selected: Arc::new(selected),
        }
    }
}

/// Result of template selection over registered declarations; each selected key appears once.
#[derive(Clone, Default)]
pub struct StatusSelection {
    selected: Arc<BTreeMap<&'static str, StatusBarRegistration>>,
}

impl StatusSelection {
    /// Fieldwise union of selected declarations' demands.
    pub fn demand(&self) -> StatusValueDemand {
        self.selected
            .values()
            .fold(StatusValueDemand::default(), |demand, registration| {
                demand.union(registration.declaration.demand)
            })
    }

    /// Selected declarations in deterministic case-sensitive key order.
    pub fn declarations(&self) -> Vec<StatusVariableDeclaration> {
        self.selected
            .values()
            .map(|registration| registration.declaration)
            .collect()
    }

    /// Synchronous I/O-free values from selected registered providers in deterministic key order.
    pub fn values(&self, input: &StatusDisplayInput<'_>) -> BTreeMap<String, String> {
        let mut values = BTreeMap::new();
        for (key, registration) in self.selected.iter() {
            if let Some(value) = registration.provider.value(input) {
                values.insert((*key).to_string(), value);
            }
        }
        values
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AgentId, TurnCacheUsage, TurnCompletionStatus, TurnId, TurnMetricCount,
        TurnMetricsRecord, TurnMetricsTotals, TurnRequestOutputMetrics, TurnStreamOutputMetrics,
    };
    use std::borrow::Cow;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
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

    struct TestStatusProvider {
        declaration: StatusVariableDeclaration,
        value: Option<&'static str>,
        calls: Arc<AtomicUsize>,
    }

    fn status_declaration(key: &'static str, demand: StatusValueDemand) -> StatusVariableDeclaration {
        StatusVariableDeclaration {
            key,
            description: "test status item",
            kind: StatusValueKind::Text,
            demand,
        }
    }

    impl StatusBarItemProvider for TestStatusProvider {
        fn declaration(&self) -> StatusVariableDeclaration {
            self.declaration
        }

        fn value(&self, _input: &StatusDisplayInput<'_>) -> Option<String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.value.map(str::to_string)
        }
    }

    #[test]
    fn status_path_label_abbreviates_exact_home_components_and_names_use_basename() {
        let home = Path::new("/home/user");
        assert_eq!(
            status_path_label(Path::new("/home/user"), Some(home), false),
            "~"
        );
        assert_eq!(
            status_path_label(Path::new("/home/user/projects/app"), Some(home), false),
            "~/projects/app"
        );
        assert_eq!(
            status_path_label(Path::new("/home/user2/projects"), Some(home), false),
            "/home/user2/projects"
        );
        assert_eq!(
            status_path_label(Path::new("/tmp/file"), Some(home), false),
            "/tmp/file"
        );
        assert_eq!(
            status_path_label(Path::new("/home/user/projects/app"), None, false),
            "/home/user/projects/app"
        );
        assert_eq!(
            status_path_label(Path::new("/home/user/projects/app"), Some(home), true),
            "app"
        );
        assert_eq!(
            status_path_label(Path::new("/home/user/"), Some(home), true),
            "user"
        );
        assert_eq!(status_path_label(Path::new("/"), Some(home), true), "/");
        assert_eq!(status_path_label(Path::new("/"), Some(home), false), "/");
    }

    #[test]
    fn status_bar_registry_declares_selects_demands_and_projects_selected_only() {
        let registry = StatusBarRegistry::default();
        assert!(registry.declarations().is_empty());
        let empty_templates = registry.select(std::iter::empty::<&str>());
        assert!(empty_templates.declarations().is_empty());
        assert_eq!(empty_templates.demand(), StatusValueDemand::default());
        assert!(empty_templates
            .values(&StatusDisplayInput::default())
            .is_empty());

        let alpha_calls = Arc::new(AtomicUsize::new(0));
        let middle_calls = Arc::new(AtomicUsize::new(0));
        let zeta_calls = Arc::new(AtomicUsize::new(0));
        registry
            .register(Arc::new(TestStatusProvider {
                declaration: status_declaration(
                    "zeta",
                    StatusValueDemand {
                        turn_metrics_summary: true,
                        ..StatusValueDemand::default()
                    },
                ),
                value: Some("0"),
                calls: Arc::clone(&zeta_calls),
            }))
            .expect("unique zeta key registers");
        registry
            .register(Arc::new(TestStatusProvider {
                declaration: status_declaration("middle", StatusValueDemand::default()),
                value: None,
                calls: Arc::clone(&middle_calls),
            }))
            .expect("unique middle key registers");
        registry
            .register(Arc::new(TestStatusProvider {
                declaration: status_declaration(
                    "alpha",
                    StatusValueDemand {
                        paths: true,
                        ..StatusValueDemand::default()
                    },
                ),
                value: Some(""),
                calls: Arc::clone(&alpha_calls),
            }))
            .expect("unique alpha key registers");

        assert!(matches!(
            registry.register(Arc::new(TestStatusProvider {
                declaration: status_declaration("alpha", StatusValueDemand::default()),
                value: Some("duplicate"),
                calls: Arc::new(AtomicUsize::new(0)),
            })),
            Err(CoreError::External { extension, .. }) if extension == "rcode-protocol"
        ));

        let declarations = registry.declarations();
        assert_eq!(
            declarations
                .iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["alpha", "middle", "zeta"]
        );
        assert_eq!(declarations[0].kind, StatusValueKind::Text);
        assert_eq!(declarations[0].description, "test status item");

        let selection = registry.select([
            "{zeta|compact}",
            "{alpha|percent|UTC}",
            "{unknown|compact}",
            "{missing}",
            "literal {bold} {{alpha}} {alpha}",
        ]);
        assert_eq!(
            selection
                .declarations()
                .iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["alpha", "zeta"]
        );
        assert_eq!(
            selection.demand(),
            StatusValueDemand {
                turn_metrics_summary: true,
                paths: true,
                ..StatusValueDemand::default()
            }
        );
        let values = selection.values(&StatusDisplayInput::default());
        assert_eq!(
            values.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["alpha", "zeta"]
        );
        assert_eq!(values.get("alpha").map(String::as_str), Some(""));
        assert_eq!(values.get("zeta").map(String::as_str), Some("0"));
        assert_eq!(alpha_calls.load(Ordering::SeqCst), 1);
        assert_eq!(zeta_calls.load(Ordering::SeqCst), 1);
        assert_eq!(middle_calls.load(Ordering::SeqCst), 0);

        assert!(registry
            .select(["{alpha_extra|compact}", "{unknown}"])
            .declarations()
            .is_empty());

        registry
            .register(Arc::new(TestStatusProvider {
                declaration: status_declaration("beta", StatusValueDemand::default()),
                value: Some("late"),
                calls: Arc::new(AtomicUsize::new(0)),
            }))
            .expect("unique beta key registers");
        assert_eq!(
            selection
                .declarations()
                .iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["alpha", "zeta"]
        );
        assert_eq!(
            registry
                .select(["{beta}"])
                .declarations()
                .iter()
                .map(|declaration| declaration.key)
                .collect::<Vec<_>>(),
            vec!["beta"]
        );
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
            paths: true,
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
                paths: true,
            }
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
        assert_eq!(turn_status_keys(), &keys);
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
