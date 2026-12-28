//! Shared quota query (`LLM-API-01`, `PROTO-API-05`).
use std::sync::Arc;
use async_trait::async_trait;
use rcode_command_contract::usage_command_spec;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{CommandContext, CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec, OperationContext, Presentation, ProviderRegistry, ProviderUsageSnapshot, SharedCommand, UsageStatus};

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
    let mut p = Presentation::popup("{#58A6FF}{bold}Provider usage{reset}\n");
    if snapshot.providers.is_empty() { styled(&mut p, "{#8A9BA8}", "No provider usage available."); }
    for report in &snapshot.providers {
        styled(&mut p, "{#C4A7FF}{bold}", &report.provider_id);
        p.template.push_str(" — ");
        let (status, style) = match report.status {
            UsageStatus::Ready => ("ready", "{#6FCF97}"),
            UsageStatus::Unsupported => ("unsupported", "{#808080}"),
            UsageStatus::Failed => ("failed", "{#CF8E8E}{bold}"),
            UsageStatus::Stale => ("stale", "{#C8A96A}"),
        };
        styled(&mut p, style, status);
        if let Some(time) = report.observed_at_ms { p.template.push_str(" (observed at ms: "); styled(&mut p, "{#808080}", &time.to_string()); p.template.push_str(")"); }
        if let Some(diagnostic) = &report.diagnostic { p.template.push_str(" — "); styled(&mut p, "{#CF8E8E}", diagnostic); }
        for limit in &report.limits {
            p.template.push_str("\n  "); styled(&mut p, "{#C4A7FF}", &limit.label);
            p.template.push_str(" ["); styled(&mut p, "{#808080}", &limit.id); p.template.push_str("] ");
            let ratio = limit.used_ratio.or_else(|| limit.remaining_ratio.map(|r| 1.0-r)).or_else(|| match (limit.used, limit.total) { (Some(used), Some(total)) if total > 0.0 => Some(used / total), _ => None }).filter(|v| v.is_finite());
            let color = if report.status != UsageStatus::Ready || ratio.is_none() { "#808080" } else if ratio.unwrap() < 0.60 { "#00AA00" } else if ratio.unwrap() < 0.85 { "#D4AA00" } else { "#DD3333" };
            p.template.push('{'); p.template.push_str(color); p.template.push('}');
            let filled = ratio.map(|v| (v.clamp(0.0, 1.0) * 10.0).round() as usize).unwrap_or(0);
            p.template.push('['); p.template.push_str(&"#".repeat(filled)); p.template.push_str(&"-".repeat(10-filled)); p.template.push_str("]{reset}");
            if let Some(value) = limit.remaining { p.template.push_str(" remaining: "); styled(&mut p, "{#FFB86C}", &value.to_string()); }
            if let Some(value) = limit.total { p.template.push_str(" total: "); styled(&mut p, "{#FFB86C}", &value.to_string()); }
            if let Some(value) = limit.remaining_ratio { p.template.push_str(" remaining: "); styled(&mut p, "{#FFB86C}", &format!("{:.1}%", value * 100.0)); }
            if let Some(value) = ratio { p.template.push_str(" used: "); styled(&mut p, "{#FFB86C}", &format!("{:.1}%", value * 100.0)); }
            p.template.push_str(" scope: "); styled(&mut p, "{#A0A9B2}", &format!("{:?}", limit.scope));
            p.template.push_str(" "); styled(&mut p, "{#A0A9B2}", &format!("{:?}", limit.unit));
            if let Some(value) = limit.reset_at_ms { p.template.push_str(" reset at ms: "); styled(&mut p, "{#7DC4FF}", &value.to_string()); }
            if let Some(value) = limit.window_ms { p.template.push_str(" window ms: "); styled(&mut p, "{#7DC4FF}", &value.to_string()); }
        }
        p.template.push('\n');
    }
    CommandOutput::presented(p, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{ProviderUsageReport, UsageLimit, UsageScope, UsageUnit};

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
        for (status, ratio, color) in [(UsageStatus::Ready, 0.59, "#00AA00"), (UsageStatus::Ready, 0.60, "#D4AA00"), (UsageStatus::Ready, 0.85, "#DD3333"), (UsageStatus::Stale, 0.9, "#808080")] {
            let output = usage_output(&ProviderUsageSnapshot { providers: vec![report(status, ratio)] });
            assert!(output.presentation.unwrap().template.contains(color));
            assert!(output.content.contains("Requests"));
        }
    }
}
