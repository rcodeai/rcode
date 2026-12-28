//! Shared quota query (`LLM-API-01`, `PROTO-API-05`, `PROTO-API-09`).
use std::collections::HashMap;
use std::sync::Arc;
use async_trait::async_trait;
use rcode_command_contract::usage_command_spec;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    CommandContext, CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec,
    OperationContext, Presentation, ProviderRegistry, ProviderUsageReport, ProviderUsageSnapshot,
    SharedCommand, UsageLimit, UsageScope, UsageStatus, UsageUnit,
};

const BAR_WIDTH: usize = 14;
const MAX_LABEL_WIDTH: usize = 24;
const INLINE_DIAGNOSTIC_MAX_CHARS: usize = 48;

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    scope.get_or_init_service(|| Arc::new(CommandRegistry::new())).register(Arc::new(UsageCommand { spec: usage_command_spec() }))
}

struct UsageCommand { spec: CommandSpec }

#[async_trait]
impl SharedCommand for UsageCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }
    fn kind(&self, _: &CommandInvocation) -> CommandKind { CommandKind::Query }
    async fn execute(&self, scope: &Scope, _: Option<OperationContext>, _: &CommandContext, invocation: &CommandInvocation) -> CoreResult<CommandOutput> {
        let registry = scope.require_service::<ProviderRegistry>()?;
        let service = registry.usage().ok_or_else(|| CoreError::Config("provider usage service unavailable".into()))?;
        let provider = invocation.arguments.iter().find(|arg| arg.name == "provider").map(|arg| arg.value.as_str());
        let refresh = invocation.options.iter().any(|option| option.name == "refresh");
        Ok(usage_output(&service.query(scope, provider, refresh).await?))
    }
}

fn styled(p: &mut Presentation, style: &str, text: &str) {
    p.template.push_str(style);
    p.push_literal(text);
    p.template.push_str("{reset}");
}

fn usage_output(snapshot: &ProviderUsageSnapshot) -> CommandOutput {
    usage_output_at(snapshot, crate::now_ms())
}

// Spec: LLM-API-01, PROTO-API-09
fn usage_output_at(snapshot: &ProviderUsageSnapshot, now_ms: u64) -> CommandOutput {
    let mut p = Presentation::popup("{#58A6FF}{bold}Provider usage{reset}");
    if snapshot.providers.is_empty() {
        p.template.push_str("\n\n");
        styled(&mut p, "{#8A9BA8}", "No provider usage available.");
        return CommandOutput::presented(p, false);
    }

    let summary = summarize_providers(&snapshot.providers);
    styled(&mut p, "{#808080}", "  ·  ");
    styled(&mut p, "{#8A9BA8}", &summary);

    let (active, unsupported): (Vec<&ProviderUsageReport>, Vec<&ProviderUsageReport>) = snapshot
        .providers
        .iter()
        .partition(|report| report.status != UsageStatus::Unsupported);

    for report in active {
        p.template.push_str("\n\n");
        render_active_provider(&mut p, report, now_ms);
    }

    if !unsupported.is_empty() {
        p.template.push_str("\n\n");
        render_unsupported_row(&mut p, &unsupported, now_ms);
    }

    CommandOutput::presented(p, false)
}

fn summarize_providers(providers: &[ProviderUsageReport]) -> String {
    let (mut ready, mut stale, mut failed, mut unsupported) = (0usize, 0usize, 0usize, 0usize);
    for report in providers {
        match report.status {
            UsageStatus::Ready => ready += 1,
            UsageStatus::Stale => stale += 1,
            UsageStatus::Failed => failed += 1,
            UsageStatus::Unsupported => unsupported += 1,
        }
    }
    let mut parts = Vec::with_capacity(4);
    if ready > 0 { parts.push(format!("{ready} ready")); }
    if stale > 0 { parts.push(format!("{stale} stale")); }
    if failed > 0 { parts.push(format!("{failed} failed")); }
    if unsupported > 0 { parts.push(format!("{unsupported} unsupported")); }
    let noun = if providers.len() == 1 { "provider" } else { "providers" };
    format!("{} {noun} ({})", providers.len(), parts.join(", "))
}

fn render_active_provider(p: &mut Presentation, report: &ProviderUsageReport, now_ms: u64) {
    styled(p, "{#C4A7FF}{bold}", &report.provider_id);
    p.template.push_str("  ");
    let (badge, style) = match report.status {
        UsageStatus::Ready => ("● ready", "{#6FCF97}"),
        UsageStatus::Stale => ("▲ stale", "{#C8A96A}"),
        UsageStatus::Failed => ("✕ failed", "{#CF8E8E}{bold}"),
        UsageStatus::Unsupported => ("○ unsupported", "{#808080}"),
    };
    styled(p, style, badge);
    if let Some(observed_at_ms) = report.observed_at_ms {
        styled(p, "{#808080}", &format!("  ·  {}", fmt_age(now_ms, observed_at_ms)));
    }
    let mut deferred_diag = None;
    if let Some(diagnostic) = report.diagnostic.as_deref() {
        if diagnostic.chars().count() <= INLINE_DIAGNOSTIC_MAX_CHARS {
            styled(p, "{#808080}", "  ·  ");
            styled(p, "{#CF8E8E}", diagnostic);
        } else {
            deferred_diag = Some(diagnostic);
        }
    }
    if let Some(diagnostic) = deferred_diag {
        p.template.push_str("\n  ");
        styled(p, "{#CF8E8E}", "✕ ");
        styled(p, "{#CF8E8E}", diagnostic);
    }

    if report.limits.is_empty() {
        if report.status != UsageStatus::Failed && report.diagnostic.is_none() {
            p.template.push_str("\n  ");
            styled(p, "{#8A9BA8}", "No quota limits reported.");
        }
        return;
    }

    let prepared = prepare_limit_rows(&report.limits);
    let label_width = prepared
        .iter()
        .map(|row| row.label.chars().count())
        .max()
        .unwrap_or(0)
        .min(MAX_LABEL_WIDTH);
    let show_window = prepared.iter().any(|row| row.window.is_some());
    let window_width = prepared
        .iter()
        .filter_map(|row| row.window.as_deref().map(|w| w.chars().count()))
        .max()
        .unwrap_or(0)
        .max(2);
    let pct_width = prepared
        .iter()
        .filter_map(|row| row.used_pct.as_deref().map(str::len))
        .max()
        .unwrap_or(0)
        .max(4);
    let rem_pct_width = prepared
        .iter()
        .filter_map(|row| row.rem_pct.as_deref().map(str::len))
        .max()
        .unwrap_or(0)
        .max(4);
    let cap_width = prepared
        .iter()
        .map(|row| row.capacity_len(pct_width, rem_pct_width))
        .max()
        .unwrap_or(0);

    for row in &prepared {
        p.template.push_str("\n  ");
        styled(p, "{#C4A7FF}", &pad_right(&row.label, label_width));
        if show_window {
            p.template.push_str("  ");
            match row.window.as_deref() {
                Some(win) => styled(p, "{#7DC4FF}", &pad_right(win, window_width)),
                None => styled(p, "{#808080}", &pad_right("--", window_width)),
            }
        }
        p.template.push_str("  ");
        render_bar(p, report.status, row.ratio);
        p.template.push_str("  ");
        let used_len = render_capacity(p, row, pct_width, rem_pct_width);
        let pad = cap_width.saturating_sub(used_len);
        if pad > 0 && (row.limit.reset_at_ms.is_some() || row.trailing_scope.is_some()) {
            p.template.push_str(&" ".repeat(pad));
        }
        if let Some(reset_ms) = row.limit.reset_at_ms {
            let rel = if reset_ms <= now_ms {
                "now".to_string()
            } else {
                fmt_duration_compact(reset_ms - now_ms)
            };
            styled(p, "{#808080}", "  ↻ ");
            styled(p, "{#7DC4FF}", &rel);
            styled(p, "{#808080}", " (");
            p.template.push_str("{#7DC4FF}");
            p.push_timestamp(reset_ms, Some("short"));
            p.template.push_str("{reset}");
            styled(p, "{#808080}", ")");
        }
        if let Some(scope) = row.trailing_scope.as_deref() {
            styled(p, "{#808080}", " · ");
            styled(p, "{#8A9BA8}", scope);
        }
    }
}

fn render_unsupported_row(p: &mut Presentation, reports: &[&ProviderUsageReport], now_ms: u64) {
    styled(p, "{#8A9BA8}{bold}", "Unsupported");
    styled(p, "{#808080}", "  ○ ");
    for (index, report) in reports.iter().enumerate() {
        if index > 0 {
            styled(p, "{#808080}", " · ");
        }
        styled(p, "{#A0A9B2}", &report.provider_id);
        if let Some(observed_at_ms) = report.observed_at_ms {
            styled(p, "{#808080}", &format!(" ({})", fmt_age(now_ms, observed_at_ms)));
        }
        if let Some(diagnostic) = report.diagnostic.as_deref() {
            styled(p, "{#808080}", " — ");
            styled(p, "{#CF8E8E}", diagnostic);
        }
    }
}

struct PreparedRow<'a> {
    limit: &'a UsageLimit,
    label: String,
    window: Option<String>,
    ratio: Option<f64>,
    used_pct: Option<String>,
    rem_pct: Option<String>,
    qty_text: Option<(String, String)>,
    trailing_scope: Option<String>,
}

impl PreparedRow<'_> {
    fn capacity_len(&self, pct_width: usize, rem_pct_width: usize) -> usize {
        match (&self.used_pct, &self.rem_pct, &self.qty_text) {
            (Some(_), Some(_), None) => pct_width + 3 + rem_pct_width + 5,
            (Some(_), _, Some((num, unit))) => {
                pct_width + 3 + num.chars().count() + if unit.is_empty() { 0 } else { 1 + unit.chars().count() }
            }
            (Some(_), None, None) => pct_width + 5,
            (None, Some(_), None) => rem_pct_width + 5,
            (None, _, Some((num, unit))) => {
                num.chars().count() + if unit.is_empty() { 0 } else { 1 + unit.chars().count() }
            }
            (None, None, None) => 3,
        }
    }
}

fn prepare_limit_rows(limits: &[UsageLimit]) -> Vec<PreparedRow<'_>> {
    let mut label_counts: HashMap<&str, usize> = HashMap::new();
    for limit in limits {
        *label_counts.entry(base_label(limit)).or_insert(0) += 1;
    }

    limits
        .iter()
        .map(|limit| {
            let base = base_label(limit);
            let scope_text = format_scope(&limit.scope);
            let duplicate = label_counts.get(base).copied().unwrap_or(0) > 1;
            let (label, used_scope_for_label) = if duplicate {
                if let Some(scope) = scope_text.as_deref() {
                    (format!("{base} ({scope})"), true)
                } else {
                    (format!("{base} [{}]", limit.id), false)
                }
            } else {
                (base.to_owned(), false)
            };
            let ratio = compute_used_ratio(limit);
            let used_pct = ratio.map(fmt_percent);
            let is_pct_unit = matches!(limit.unit, UsageUnit::Percentage);
            let rem_pct = if is_pct_unit {
                limit
                    .remaining_ratio
                    .filter(|v| v.is_finite())
                    .or_else(|| ratio.map(|r| (1.0 - r).clamp(0.0, 1.0)))
                    .map(fmt_percent)
            } else {
                None
            };
            let qty_text = if is_pct_unit {
                None
            } else {
                format_quantity(limit)
            };
            let trailing_scope = if used_scope_for_label { None } else { scope_text };
            PreparedRow {
                limit,
                label,
                window: limit.window_ms.map(fmt_duration_compact),
                ratio,
                used_pct,
                rem_pct,
                qty_text,
                trailing_scope,
            }
        })
        .collect()
}

fn render_bar(p: &mut Presentation, status: UsageStatus, ratio: Option<f64>) {
    let color = if status != UsageStatus::Ready || ratio.is_none() {
        "{#808080}"
    } else if ratio.unwrap() < 0.60 {
        "{#6FCF97}"
    } else if ratio.unwrap() < 0.85 {
        "{#E5C07B}"
    } else {
        "{#E06C75}"
    };
    let filled = ratio
        .map(|v| (v.clamp(0.0, 1.0) * BAR_WIDTH as f64).round() as usize)
        .unwrap_or(0)
        .min(BAR_WIDTH);
    let empty = BAR_WIDTH - filled;
    if filled > 0 {
        p.template.push_str(color);
        p.template.push_str(&"█".repeat(filled));
        p.template.push_str("{reset}");
    }
    if empty > 0 {
        p.template.push_str("{#808080}{dim}");
        p.template.push_str(&"░".repeat(empty));
        p.template.push_str("{reset}");
    }
}

fn render_capacity(
    p: &mut Presentation,
    row: &PreparedRow<'_>,
    pct_width: usize,
    rem_pct_width: usize,
) -> usize {
    match (&row.used_pct, &row.rem_pct, &row.qty_text) {
        (Some(used), Some(rem), None) => {
            styled(p, "{#FFB86C}", &pad_left(used, pct_width));
            styled(p, "{#808080}", " · ");
            styled(p, "{#FFB86C}", &pad_left(rem, rem_pct_width));
            styled(p, "{#8A9BA8}", " left");
            pct_width + 3 + rem_pct_width + 5
        }
        (Some(used), _, Some((num, unit))) => {
            styled(p, "{#FFB86C}", &pad_left(used, pct_width));
            styled(p, "{#808080}", " · ");
            styled(p, "{#FFB86C}", num);
            let mut len = pct_width + 3 + num.chars().count();
            if !unit.is_empty() {
                p.template.push(' ');
                styled(p, "{#8A9BA8}", unit);
                len += 1 + unit.chars().count();
            }
            len
        }
        (Some(used), None, None) => {
            styled(p, "{#FFB86C}", &pad_left(used, pct_width));
            styled(p, "{#8A9BA8}", " used");
            pct_width + 5
        }
        (None, Some(rem), None) => {
            styled(p, "{#FFB86C}", &pad_left(rem, rem_pct_width));
            styled(p, "{#8A9BA8}", " left");
            rem_pct_width + 5
        }
        (None, _, Some((num, unit))) => {
            styled(p, "{#FFB86C}", num);
            let mut len = num.chars().count();
            if !unit.is_empty() {
                p.template.push(' ');
                styled(p, "{#8A9BA8}", unit);
                len += 1 + unit.chars().count();
            }
            len
        }
        (None, None, None) => {
            styled(p, "{#808080}", "n/a");
            3
        }
    }
}

fn base_label(limit: &UsageLimit) -> &str {
    let trimmed = limit.label.trim();
    if trimmed.is_empty() {
        limit.id.as_str()
    } else {
        trimmed
    }
}

fn compute_used_ratio(limit: &UsageLimit) -> Option<f64> {
    limit
        .used_ratio
        .or_else(|| limit.remaining_ratio.map(|r| 1.0 - r))
        .or_else(|| match (limit.used, limit.total) {
            (Some(used), Some(total)) if total > 0.0 => Some(used / total),
            _ => None,
        })
        .or_else(|| match (limit.remaining, limit.total) {
            (Some(remaining), Some(total)) if total > 0.0 => Some((total - remaining) / total),
            _ => None,
        })
        .filter(|v| v.is_finite())
        .map(|v| v.clamp(0.0, 1.0))
}

fn format_quantity(limit: &UsageLimit) -> Option<(String, String)> {
    let unit = unit_short(&limit.unit);
    match (limit.remaining, limit.total) {
        (Some(rem), Some(total)) => Some((
            format!("{}/{}", fmt_compact_number(rem), fmt_compact_number(total)),
            unit.to_owned(),
        )),
        (Some(rem), None) => Some((
            fmt_compact_number(rem),
            if unit.is_empty() {
                "left".to_owned()
            } else {
                format!("{unit} left")
            },
        )),
        (None, Some(total)) => Some((
            format!("total {}", fmt_compact_number(total)),
            unit.to_owned(),
        )),
        (None, None) => limit.used.map(|used| {
            (
                fmt_compact_number(used),
                if unit.is_empty() {
                    "used".to_owned()
                } else {
                    format!("{unit} used")
                },
            )
        }),
    }
}

fn format_scope(scope: &UsageScope) -> Option<String> {
    match scope {
        UsageScope::Account => None,
        UsageScope::Custom(value) if value == "unspecified" => None,
        UsageScope::Organization => Some("org".to_owned()),
        UsageScope::Project => Some("project".to_owned()),
        UsageScope::Model(model) => Some(format!("model:{model}")),
        UsageScope::ModelGroup(group) => Some(format!("group:{group}")),
        UsageScope::Custom(custom) => Some(custom.clone()),
    }
}

fn unit_short(unit: &UsageUnit) -> &str {
    match unit {
        UsageUnit::Requests => "req",
        UsageUnit::Tokens => "tok",
        UsageUnit::Credits => "cr",
        UsageUnit::Percentage => "",
        UsageUnit::Currency(code) | UsageUnit::Custom(code) => code.as_str(),
    }
}

fn fmt_percent(ratio: f64) -> String {
    let tenths = (ratio.clamp(0.0, 1.0) * 1_000.0).round() as u32;
    if tenths % 10 == 0 {
        format!("{}%", tenths / 10)
    } else {
        format!("{}.{}%", tenths / 10, tenths % 10)
    }
}

fn fmt_compact_number(value: f64) -> String {
    let (scaled, suffix) = if value >= 1_000_000_000.0 {
        (value / 1_000_000_000.0, "B")
    } else if value >= 1_000_000.0 {
        (value / 1_000_000.0, "M")
    } else if value >= 1_000.0 {
        (value / 1_000.0, "K")
    } else if (value - value.round()).abs() < 1e-9 {
        return format!("{}", value.round() as u64);
    } else {
        return trim_dot_zero(format!("{value:.1}"));
    };
    let mut text = trim_dot_zero(format!("{scaled:.1}"));
    text.push_str(suffix);
    text
}

fn trim_dot_zero(mut text: String) -> String {
    if let Some(stripped) = text.strip_suffix(".0") {
        text.truncate(stripped.len());
    }
    text
}

fn fmt_age(now_ms: u64, observed_at_ms: u64) -> String {
    if now_ms <= observed_at_ms || now_ms - observed_at_ms < 1_000 {
        return "just now".to_owned();
    }
    let secs = (now_ms - observed_at_ms) / 1_000;
    if secs < 60 {
        format!("{secs}s ago")
    } else if secs < 3_600 {
        format!("{}m ago", secs / 60)
    } else if secs < 86_400 {
        format!("{}h ago", secs / 3_600)
    } else {
        format!("{}d ago", secs / 86_400)
    }
}

fn fmt_duration_compact(ms: u64) -> String {
    if ms == 0 {
        return "0s".to_owned();
    }
    if ms < 1_000 {
        return format!("{ms}ms");
    }
    let total_secs = ms / 1_000;
    let days = total_secs / 86_400;
    let hours = (total_secs % 86_400) / 3_600;
    let minutes = (total_secs % 3_600) / 60;
    let seconds = total_secs % 60;
    if days > 0 {
        if hours > 0 {
            format!("{days}d {hours}h")
        } else {
            format!("{days}d")
        }
    } else if hours > 0 {
        if minutes > 0 {
            format!("{hours}h {minutes}m")
        } else {
            format!("{hours}h")
        }
    } else if minutes > 0 {
        format!("{minutes}m")
    } else {
        format!("{seconds}s")
    }
}

fn pad_right(text: &str, width: usize) -> String {
    let len = text.chars().count();
    if len >= width {
        text.to_owned()
    } else {
        format!("{text}{}", " ".repeat(width - len))
    }
}

fn pad_left(text: &str, width: usize) -> String {
    let len = text.chars().count();
    if len >= width {
        text.to_owned()
    } else {
        format!("{}{text}", " ".repeat(width - len))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_bars_use_thresholds_and_stale_grey() {
        let limit = |ratio| UsageLimit {
            id: "requests".into(), label: "Requests".into(), scope: UsageScope::Account,
            unit: UsageUnit::Requests, total: Some(100.0), used: None, remaining: None,
            remaining_ratio: None, used_ratio: Some(ratio), window_ms: None, reset_at_ms: None,
        };
        let report = |status, ratio| ProviderUsageReport {
            provider_id: "provider".into(), observed_at_ms: Some(1), status,
            limits: vec![limit(ratio)], diagnostic: None,
        };
        for (status, ratio, color) in [
            (UsageStatus::Ready, 0.59, "#6FCF97"),
            (UsageStatus::Ready, 0.60, "#E5C07B"),
            (UsageStatus::Ready, 0.85, "#E06C75"),
            (UsageStatus::Stale, 0.90, "#808080"),
        ] {
            let output = usage_output_at(&ProviderUsageSnapshot { providers: vec![report(status, ratio)] }, 2_000);
            let template = output.presentation.unwrap().template;
            assert!(template.contains(color), "missing {color} in {template}");
            assert!(template.contains('█'));
            assert!(template.contains('░'));
            assert!(output.content.contains("Requests"));
        }
    }

    #[test]
    fn usage_output_formats_compact_table_with_localtime_directives_and_bottom_unsupported() {
        let now_ms = 1798433773000;
        let snapshot = ProviderUsageSnapshot {
            providers: vec![
                // Deliberately placed first to verify unsupported moves to bottom.
                ProviderUsageReport {
                    provider_id: "neneai".into(),
                    observed_at_ms: Some(1798433612267),
                    status: UsageStatus::Unsupported,
                    limits: vec![],
                    diagnostic: None,
                },
                ProviderUsageReport {
                    provider_id: "codex-5fa8e83c".into(),
                    observed_at_ms: Some(1798433614034),
                    status: UsageStatus::Ready,
                    limits: vec![
                        UsageLimit {
                            id: "codex-primary".into(),
                            label: "Codex primary".into(),
                            scope: UsageScope::Account,
                            unit: UsageUnit::Percentage,
                            total: None,
                            used: None,
                            remaining: None,
                            remaining_ratio: Some(0.0),
                            used_ratio: Some(1.0),
                            window_ms: Some(18_000_000),
                            reset_at_ms: Some(1798435941000),
                        },
                        UsageLimit {
                            id: "codex-secondary".into(),
                            label: "Codex secondary".into(),
                            scope: UsageScope::Account,
                            unit: UsageUnit::Percentage,
                            total: None,
                            used: None,
                            remaining: None,
                            remaining_ratio: Some(0.84),
                            used_ratio: Some(0.16),
                            window_ms: Some(604_800_000),
                            reset_at_ms: Some(1799022741000),
                        },
                    ],
                    diagnostic: None,
                },
            ],
        };

        let output = usage_output_at(&snapshot, now_ms);
        let template = output.presentation.unwrap().template;
        assert!(template.contains("{ts:1798435941000|short}"));
        assert!(template.contains("{ts:1799022741000|short}"));
        assert!(output.content.contains("2 providers (1 ready, 1 unsupported)"));
        assert!(output.content.contains("2026-12-28 05:32Z"));
        assert!(output.content.contains("2027-01-04 00:32Z"));
        assert!(!output.content.contains("{ts:"));
        assert!(!output.content.contains("{#"));
        assert!(output.content.contains("5h"));
        assert!(output.content.contains("7d"));
        assert!(output.content.contains("↻ 36m"));
        assert!(output.content.contains("↻ 6d 19h"));
        let codex_pos = output.content.find("codex-5fa8e83c").unwrap();
        let unsupported_pos = output.content.find("Unsupported  ○ neneai (2m ago)").unwrap();
        assert!(codex_pos < unsupported_pos);
    }

    #[test]
    fn usage_output_computes_bar_from_remaining_and_total_and_escapes_literals() {
        let now_ms = 1_000_000;
        let snapshot = ProviderUsageSnapshot {
            providers: vec![ProviderUsageReport {
                provider_id: "{ts:123|short}{bold}".into(),
                observed_at_ms: Some(now_ms - 5_000),
                status: UsageStatus::Ready,
                limits: vec![
                    UsageLimit {
                        id: "req-a".into(),
                        label: "Requests".into(),
                        scope: UsageScope::Model("gpt-5".into()),
                        unit: UsageUnit::Requests,
                        total: Some(100.0),
                        used: None,
                        remaining: Some(28.0),
                        remaining_ratio: None,
                        used_ratio: None,
                        window_ms: None,
                        reset_at_ms: None,
                    },
                    UsageLimit {
                        id: "req-b".into(),
                        label: "Requests".into(),
                        scope: UsageScope::Account,
                        unit: UsageUnit::Requests,
                        total: Some(200_000.0),
                        used: None,
                        remaining: Some(128_000.0),
                        remaining_ratio: None,
                        used_ratio: None,
                        window_ms: None,
                        reset_at_ms: None,
                    },
                ],
                diagnostic: None,
            }],
        };

        let output = usage_output_at(&snapshot, now_ms);
        let template = output.presentation.unwrap().template;
        assert!(template.contains("{{ts:123|short}}{{bold}}"));
        assert!(template.contains("#E5C07B")); // 72% used
        assert!(template.contains("#6FCF97")); // 36% used
        assert!(output.content.contains("{ts:123|short}{bold}"));
        assert!(output.content.contains("Requests (model:gpt-5)"));
        assert!(output.content.contains("Requests [req-b]"));
        assert!(output.content.contains("72% · 28/100 req"));
        assert!(output.content.contains("36% · 128K/200K req"));
        // Scope used for disambiguation should not repeat as trailing suffix.
        assert!(!output.content.contains("· model:gpt-5"));
    }
}
