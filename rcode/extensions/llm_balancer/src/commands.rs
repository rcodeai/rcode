//! Shared balancing administration (`BAL-API-05`, `PROTO-API-12`).
use std::sync::Arc;
use async_trait::async_trait;
use rcode_command_contract::balance_command_spec;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{operation_message_kinds, topics, ActivityStatus, BalanceGroup, BalanceService, CommandContext, CommandFeedback, CommandInvocation, CommandKind, CommandOutput, CommandRegistry, CommandSpec, OperationContext, Presentation, SharedCommand};

pub(crate) fn register(scope: &Scope) -> CoreResult<()> {
    scope.get_or_init_service(|| Arc::new(CommandRegistry::new())).register(Arc::new(BalanceCommand { spec: balance_command_spec() }))
}
struct BalanceCommand { spec: CommandSpec }
fn argument<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a str> {
    invocation.arguments.iter().find(|arg| arg.name == name).map(|arg| arg.value.as_str())
}
#[async_trait]
impl SharedCommand for BalanceCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }
    fn kind(&self, invocation: &CommandInvocation) -> CommandKind {
        if argument(invocation, "action") == Some("rebalance") { CommandKind::Action } else { CommandKind::Query }
    }
    fn feedback(&self) -> CommandFeedback { CommandFeedback::OperationMessage }
    async fn execute(&self, scope: &Scope, operation: Option<OperationContext>, ctx: &CommandContext, invocation: &CommandInvocation) -> CoreResult<CommandOutput> {
        let provider = argument(invocation, "provider");
        if self.kind(invocation) == CommandKind::Query {
            let service = scope.require_service::<dyn BalanceService>()?;
            return Ok(balance_output(&service.show(scope, provider, ctx.session_id.as_ref()).await?));
        }
        let operation = operation.ok_or_else(|| CoreError::Config("balance rebalance requires an operation context".into()))?;
        let result = match scope.require_service::<dyn BalanceService>() {
            Ok(service) => service.rebalance(scope, provider).await,
            Err(error) => Err(error),
        };
        let (status, content) = match &result {
            Ok(outcome) => rebalance_feedback(outcome),
            Err(CoreError::Cancelled) => (ActivityStatus::Cancelled, "Balance rebalance cancelled.".to_string()),
            Err(_) => (ActivityStatus::Failed, "Balance rebalance failed.".to_string()),
        };
        if let Some(permit) = operation.take_completion() {
            let (message, activity) = permit.into_message_and_event(operation_message_kinds::BALANCE_REBALANCE.to_string(), status, None, operation_message_kinds::BALANCE_REBALANCE, content.clone());
            if let Err(error) = message.publish(scope).await { tracing::warn!(error = %error.diagnostic(), "failed to publish balance message"); }
            if let Err(error) = scope.event_bus().publish(&topics::ACTIVITY_COMPLETED, scope, "llm_balancer", None, activity).await { tracing::warn!(error = %error.diagnostic(), "failed to publish balance activity"); }
        }
        result.map(|_| CommandOutput::presented(Presentation::message(content), false))
    }
}
// Spec: BAL-API-05 — exact summary wording is owned once by RebalanceOutcome::message.
fn rebalance_feedback(outcome: &rcode_protocol::RebalanceOutcome) -> (ActivityStatus, String) {
    let status = if outcome.pending > 0 { ActivityStatus::Partial } else if outcome.moved == 0 { ActivityStatus::NoOp } else { ActivityStatus::Succeeded };
    (status, outcome.message())
}

fn balance_output(groups: &[BalanceGroup]) -> CommandOutput {
    let mut p = Presentation::popup("Provider balance\n");
    if groups.is_empty() { p.template.push_str("No balanced providers are enabled."); }
    for group in groups {
        p.push_literal(&group.id); p.template.push_str(" — strategy: "); p.push_literal(&group.strategy);
        p.template.push_str(", sessions: "); p.push_literal(&group.session_count.to_string());
        for member in &group.members {
            p.template.push_str("\n  "); p.push_literal(&member.id);
            p.template.push_str(" — "); p.push_literal(&format!("{:?}", member.health));
            p.template.push_str(", sessions: "); p.push_literal(&member.session_count.to_string());
            if let Some(value) = member.cooldown_until_ms { p.template.push_str(", cooldown until ms: "); p.push_literal(&value.to_string()); }
            if let Some(value) = member.remaining_ratio { p.template.push_str(", quota remaining: "); p.push_literal(&format!("{:.1}%", value * 100.0)); }
        }
        if let Some(binding) = &group.focused_binding {
            p.template.push_str("\n  Focused binding: "); p.push_literal(&binding.logical.provider); p.template.push_str("/"); p.push_literal(&binding.logical.model);
            p.template.push_str(" → "); p.push_literal(&binding.physical_provider); p.template.push_str("/"); p.push_literal(&binding.physical_model);
        }
        p.template.push('\n');
    }
    CommandOutput::presented(p, false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{BalanceHealth, BalanceMember};

    // Spec: BAL-API-05, BAL-ACC-04
    #[test]
    fn rebalance_feedback_uses_shared_message_and_status_mapping() {
        use rcode_protocol::RebalanceOutcome;
        let noop = rebalance_feedback(&RebalanceOutcome { moved: 0, pending: 0, unchanged: 3 });
        assert_eq!(noop.0, ActivityStatus::NoOp);
        assert_eq!(noop.1, "Balance rebalance: 0 moved, 0 pending, 3 unchanged.");
        let moved = rebalance_feedback(&RebalanceOutcome { moved: 2, pending: 0, unchanged: 1 });
        assert_eq!(moved.0, ActivityStatus::Succeeded);
        assert_eq!(moved.1, "Balance rebalance: 2 moved, 0 pending, 1 unchanged.");
        let queued = rebalance_feedback(&RebalanceOutcome { moved: 0, pending: 2, unchanged: 1 });
        assert_eq!(queued.0, ActivityStatus::Partial);
        assert_eq!(queued.1, "Balance rebalance: 0 applied, 2 queued, 1 unchanged. Queued moves take effect on the next safe request for each agent. Active requests and native continuations stay on their current provider. No restart required.");
        assert_eq!(queued.1, RebalanceOutcome { moved: 0, pending: 2, unchanged: 1 }.message());
    }

    #[test]
    fn balance_output_contains_health_load_and_safe_names() {
        let group = BalanceGroup {
            id: "{red}".into(), strategy: "least_sessions".into(), session_count: 2,
            members: vec![BalanceMember { id: "member".into(), session_count: 2,
                health: BalanceHealth::Cooldown, cooldown_until_ms: Some(123), remaining_ratio: Some(0.25) }],
            focused_binding: None,
        };
        let output = balance_output(&[group]);
        assert!(output.content.contains("{red}"));
        assert!(output.content.contains("Cooldown"));
        assert!(output.content.contains("sessions: 2"));
        assert!(output.content.contains("cooldown until ms: 123"));
        assert!(output.content.contains("25.0%"));
        assert!(output.presentation.unwrap().template.contains("{{red}}"));
    }
}
