//! Shared provider account management (`PCM-API-01..02`).
#![forbid(unsafe_code)]

use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Waker};
use async_trait::async_trait;
use rcode_core::{CheckpointParticipation, CoreError, CoreResult, Extension, Scope};
use rcode_protocol::{operation_message_kinds as kinds, topics, ActivityStatus, CallerCommand,
    CallerCommandResult, CommandAlternative, CommandArgCardinality as Cardinality, CommandArgKind,
    CommandArgSpec, CommandCaller, CommandCandidateSource, CommandContext, CommandGrammar,
    CommandInputContext, CommandInputSource, CommandInvocation, CommandOutput,
    CommandRegistry, CommandSpec, OperationContext, OperationIdIssuer, OperationMessage,
    Presentation, SegmentedCandidate};
use rcode_provider_auth_contract::{validate_method, AuthReporter, Family, ProviderAuth, ProviderAuthRegistry};
use tokio::sync::{mpsc, oneshot};

const SOURCE: &str = "provider_command";
const FAMILIES: &str = "provider_families";
const RECONCILABLE: &str = "provider_reconcilable";
const TARGETS: &str = "provider_targets";
const ACCOUNTS: &str = "provider_accounts";
const REMOVABLE_ACCOUNTS: &str = "provider_removable_accounts";
const METHODS: &str = "provider_methods";

#[derive(Default)]
struct ProviderCommandExtension { stop: Mutex<Option<oneshot::Sender<()>>> }
#[async_trait]
impl Extension for ProviderCommandExtension {
    fn name(&self) -> &str { SOURCE }
    fn checkpoint_participation(&self) -> CheckpointParticipation { CheckpointParticipation::Stateless }
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope.get_or_init_service(|| Arc::new(ProviderAuthRegistry::default()));
        let root = Arc::new(scope.clone());
        let weak = Arc::downgrade(&root);
        scope.get_or_init_service(|| Arc::new(CommandRegistry::new()))
            .register_caller(Arc::new(ProviderCommand { spec: command_spec(), root: weak }))?;
        let (stop, stopped) = oneshot::channel();
        *self.stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(stop);
        let shutdown = scope.shutdown_signal().clone();
        let cancelled = scope.cancellation().clone();
        tokio::spawn(async move {
            tokio::select! { _ = stopped => {}, _ = shutdown.cancelled() => {}, _ = cancelled.cancelled() => {} }
            drop(root);
        });
        Ok(())
    }
    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        if let Some(stop) = self.stop.lock().unwrap_or_else(|e| e.into_inner()).take() { let _ = stop.send(()); }
        Ok(())
    }
}

pub fn create_extension() -> CoreResult<Arc<dyn Extension>> { Ok(Arc::new(ProviderCommandExtension::default())) }

fn literal(value: &str, description: &str) -> CommandArgSpec {
    CommandArgSpec { name: "action".into(), syntax_label: None,
        kind: CommandArgKind::Literal { value: value.into(), description: description.into() },
        cardinality: Cardinality::Required, candidate_source: None, raw_syntax: None }
}
fn token(name: &str, key: &str, optional: bool) -> CommandArgSpec {
    CommandArgSpec { name: name.into(), syntax_label: None, kind: CommandArgKind::Token,
        cardinality: if optional { Cardinality::Optional } else { Cardinality::Required },
        candidate_source: Some(CommandCandidateSource::Context { key: key.into() }), raw_syntax: None }
}
fn command_spec() -> CommandSpec {
    let alternatives = vec![vec![], vec![literal("ls", "List provider accounts"), token("family", FAMILIES, true)],
        vec![literal("login", "Log in or reauthorize an account"), token("target", TARGETS, false), token("method", METHODS, true)],
        vec![literal("cancel", "Cancel a pending login"), token("family", FAMILIES, false)],
        vec![literal("logout", "Log out one account"), token("account", ACCOUNTS, false)],
        vec![literal("rm", "Remove one account registration"), token("account", REMOVABLE_ACCOUNTS, false)],
        vec![literal("reconcile", "Recover provider registration"), token("family", RECONCILABLE, false)]];
    CommandSpec { name: "/provider".into(), aliases: vec![], summary: "Manage provider accounts".into(),
        grammar: CommandGrammar { alternatives: alternatives.into_iter().map(|arguments| CommandAlternative { arguments, options: vec![], input_policy: None }).collect() },
        input_policy: Default::default() }
}
fn argument<'a>(invocation: &'a CommandInvocation, name: &str) -> Option<&'a str> {
    invocation.arguments.iter().find(|arg| arg.name == name).map(|arg| arg.value.as_str())
}
fn styled(presentation: &mut Presentation, style: &str, text: &str) {
    presentation.template.push_str(style);
    presentation.push_literal(text);
    presentation.template.push_str("{reset}");
}
fn output(text: &str, error: bool) -> CommandOutput {
    let mut presentation = Presentation::popup("");
    styled(&mut presentation, if error { "{#CF8E8E}{bold}" } else { "{#6FCF97}" }, text);
    CommandOutput::presented(presentation, error)
}
fn candidate(value: String, description: String) -> SegmentedCandidate {
    SegmentedCandidate { label: value.clone(), value, description, boundaries: vec![] }
}
fn inputs(scope: &Scope, preceding: &[String]) -> Vec<CommandInputSource> {
    let mut families = vec![]; let mut reconciliable = vec![]; let mut targets = vec![]; let mut accounts = vec![]; let mut removable = vec![]; let mut methods = vec![];
    if let Some(registry) = scope.service::<ProviderAuthRegistry>() {
        for handler in registry.handlers() {
            let family = handler.snapshot();
            if matches!(registry.resolve(&family.id), Ok((_, None))) {
                let item = candidate(family.id.clone(), family.description.clone());
                families.push(item.clone()); targets.push(item.clone());
                if family.can_reconcile { reconciliable.push(item); }
            }
            for account in family.accounts {
                if matches!(registry.resolve(&account.id), Ok((_, Some(_)))) {
                    let item = candidate(account.id, account.description);
                    targets.push(item.clone());
                    if account.active { accounts.push(item.clone()); }
                    if handler.can_remove() { removable.push(item); }
                }
            }
        }
        if preceding.first().map(String::as_str) == Some("login") {
            if let Some(target) = preceding.get(1) {
                if let Ok((handler, _)) = registry.resolve(target) {
                    methods.extend(handler.snapshot().methods.into_iter().map(|method| candidate(method.id, method.description)));
                }
            }
        }
    }
    [(FAMILIES, families), (RECONCILABLE, reconciliable), (TARGETS, targets), (ACCOUNTS, accounts), (REMOVABLE_ACCOUNTS, removable), (METHODS, methods)]
        .into_iter().map(|(key, candidates)| CommandInputSource { key, candidates, list_separator: None }).collect()
}
fn display_family(p: &mut Presentation, family: &Family) {
    styled(p, "{#C4A7FF}{bold}", &family.id); p.template.push_str(" — "); p.push_literal(&family.description);
    p.template.push_str("\n  "); styled(p, "{#8A9BA8}", "Status:"); p.template.push(' '); styled(p, "{#6FCF97}", &family.status);
    if let Some(challenge) = &family.challenge {
        p.template.push_str("\n  "); styled(p, "{#8A9BA8}", "Instructions:"); p.template.push(' ');
        styled(p, "{#7DC4FF}", challenge);
    }
    p.template.push_str("\n  "); styled(p, "{#58A6FF}{bold}", "Methods:");
    for method in &family.methods {
        p.template.push_str("\n    "); styled(p, "{#C4A7FF}", &method.id); p.template.push_str(" — "); p.push_literal(&method.description);
    }
    p.template.push_str("\n  "); styled(p, "{#58A6FF}{bold}", "Accounts:");
    for account in &family.accounts {
        let color = if account.active { "{#C4A7FF}" } else { "{#808080}" };
        p.template.push_str("\n    "); styled(p, color, &account.id); p.template.push_str(" — ");
        if account.active { p.push_literal(&account.description); } else { styled(p, "{#808080}", &account.description); }
        p.template.push(' ');
        if account.active { styled(p, "{#6FCF97}", "(active)"); } else { styled(p, "{#808080}", "(signed out)"); }
        if account.pending_recovery { p.template.push(' '); styled(p, "{#C8A96A}", "(pending recovery)"); }
        if account.active {
            for (label, value) in &account.details {
                p.template.push_str("\n      "); styled(p, "{#8A9BA8}", label); p.template.push_str(": "); styled(p, "{#A0A9B2}", value);
            }
        }
    }
    p.template.push('\n');
}
async fn listing(registry: &ProviderAuthRegistry, target: Option<&str>) -> Result<CommandOutput, String> {
    let handlers = if let Some(target) = target {
        let (handler, account) = registry.resolve(target).map_err(|error| format!("{error}. Use /provider ls to list families."))?;
        if account.is_some() { return Err("Select a provider family; use /provider ls to list families.".into()); }
        vec![handler]
    } else { registry.handlers() };
    let mut p = Presentation::popup("{#58A6FF}{bold}Provider accounts{reset}\n");
    if handlers.is_empty() { styled(&mut p, "{#8A9BA8}", "No provider account handlers are available."); }
    for handler in handlers {
        match handler.list().await {
            Ok(family) => display_family(&mut p, &family),
            Err(error) if target.is_some() => return Err(error),
            Err(_) => {
                let family = handler.snapshot();
                styled(&mut p, "{#C4A7FF}{bold}", &family.id);
                p.template.push_str(" — ");
                styled(&mut p, "{#C8A96A}", "refresh failed; try /provider ls for this family.");
                p.template.push('\n');
            }
        }
    }
    Ok(CommandOutput::presented(p, false))
}

enum Notice { Challenge(String), Finished(Result<String, String>), Cancelled }
struct Reporter { sender: mpsc::Sender<Notice>, state: Arc<Mutex<(bool, bool)>> }
impl AuthReporter for Reporter {
    fn challenge(&self, instructions: String) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.0 && !state.1 { state.0 = true; let _ = self.sender.try_send(Notice::Challenge(instructions)); }
    }
    fn finished(&self, result: Result<String, String>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.1 { state.1 = true; let _ = self.sender.try_send(Notice::Finished(result)); }
    }
    fn cancelled(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.1 { state.1 = true; let _ = self.sender.try_send(Notice::Cancelled); }
    }
}
struct NoticeRelay { receiver: mpsc::Receiver<Notice>, state: Arc<Mutex<(bool, bool)>> }
fn reporter() -> (Arc<dyn AuthReporter>, NoticeRelay) {
    let (sender, receiver) = mpsc::channel(2);
    let state = Arc::new(Mutex::new((false, false)));
    (Arc::new(Reporter { sender, state: state.clone() }), NoticeRelay { receiver, state })
}
fn publish_notices(root: Weak<Scope>, operation: &OperationContext, mut relay: NoticeRelay) {
    let Some(scope) = root.upgrade() else { return };
    let shutdown = scope.shutdown_signal().clone();
    let cancelled = scope.cancellation().clone();
    drop(scope);
    let id = operation.operation_id().clone(); let source = operation.source();
    tokio::spawn(async move {
        loop {
            let notice = tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = cancelled.cancelled() => break,
                notice = relay.receiver.recv() => match notice { Some(notice) => notice, None => break },
            };
            let Some(scope) = root.upgrade() else { break };
            match notice {
                Notice::Challenge(content) => {
                    // Claim and publish synchronously under the same lock as terminal acceptance.
                    // A pending publication is dropped rather than outliving that claim.
                    let state = relay.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.1 { continue; }
                    let message = OperationMessage { operation_id: Some(id.clone()), kind: kinds::PROVIDER_AUTH_CHALLENGE, source, status: ActivityStatus::Partial, content };
                    let mut future = std::pin::pin!(message.publish(&scope));
                    let mut cx = Context::from_waker(Waker::noop());
                    let _ = Future::poll(future.as_mut(), &mut cx);
                }
                terminal => {
                    let (status, content) = match terminal {
                        Notice::Finished(Ok(text)) => (ActivityStatus::Succeeded, text),
                        Notice::Finished(Err(text)) => (ActivityStatus::Failed, text),
                        Notice::Cancelled => (ActivityStatus::Cancelled, "Provider authorization cancelled.".into()),
                        Notice::Challenge(_) => unreachable!(),
                    };
                    let message = OperationMessage { operation_id: Some(id.clone()), kind: kinds::PROVIDER_AUTH_RESULT, source, status, content };
                    let _ = message.publish(&scope).await;
                    break;
                }
            }
        }
    });
}

struct PreparedAction { handler: Arc<dyn ProviderAuth>, action: Action }
enum Action { Login(Option<String>, Option<String>), Cancel, Logout(String), Remove(String), Reconcile }
impl Action {
    fn summary(&self, success: bool) -> &'static str {
        match (self, success) {
            (Self::Login(..), true) => "Provider login admitted. Use /provider ls for status and instructions.",
            (Self::Login(..), false) => "Provider login could not be started. Use /provider ls for status and available methods.",
            (Self::Cancel, true) => "Provider login cancellation requested.",
            (Self::Cancel, false) => "Provider login could not be cancelled. Use /provider ls for status.",
            (Self::Logout(_), true) => "Provider account logged out.",
            (Self::Logout(_), false) => "Provider account logout failed. Use /provider ls for status.",
            (Self::Remove(_), true) => "Provider account removed locally; remote revocation may be unconfirmed.",
            (Self::Remove(_), false) => "Provider account removal failed. Use /provider ls for status.",
            (Self::Reconcile, true) => "Provider registration reconciled.",
            (Self::Reconcile, false) => "Provider registration reconciliation failed. Use /provider ls for status.",
        }
    }
}
fn prepare_action(registry: &ProviderAuthRegistry, invocation: &CommandInvocation) -> Result<PreparedAction, String> {
    let action = argument(invocation, "action").ok_or("Missing provider action.")?;
    let target = argument(invocation, "target").or_else(|| argument(invocation, "family")).or_else(|| argument(invocation, "account")).ok_or("Missing provider target.")?;
    let (handler, account) = registry.resolve(target).map_err(|error| format!("{error}. Use /provider ls to list available targets."))?;
    let family = handler.snapshot();
    let action = match action {
        "login" => { let method = argument(invocation, "method"); validate_method(&family, method).map_err(|error| format!("{error}. Use /provider ls to list methods."))?; Action::Login(account, method.map(str::to_owned)) }
        "cancel" if account.is_none() => Action::Cancel,
        "logout" => Action::Logout(account.ok_or("Select an account to log out; use /provider ls to list accounts.")?),
        "rm" => {
            let account = account.ok_or("Select an account to remove; use /provider ls to list accounts.")?;
            if !handler.can_remove() { return Err("This provider does not support account removal.".into()); }
            Action::Remove(account)
        }
        "reconcile" if account.is_none() && family.can_reconcile => Action::Reconcile,
        "cancel" | "reconcile" if account.is_some() => return Err("Select a provider family; use /provider ls to list families.".into()),
        "reconcile" => return Err("This provider does not support reconciliation.".into()),
        _ => return Err("Unknown provider action. Use /provider ls to list providers.".into()),
    };
    Ok(PreparedAction { handler, action })
}
async fn settle(scope: &Scope, operation: OperationContext, action: &Action, succeeded: bool) {
    let status = if succeeded { ActivityStatus::Succeeded } else { ActivityStatus::Failed };
    if let Some(permit) = operation.take_completion() {
        let (message, event) = permit.into_message_and_event(kinds::PROVIDER_AUTH_ACTION.into(), status, None, kinds::PROVIDER_AUTH_ACTION, action.summary(succeeded).into());
        let _ = message.publish(scope).await;
        let _ = scope.event_bus().publish(&topics::ACTIVITY_COMPLETED, scope, SOURCE, None, event).await;
    }
}
struct ProviderCommand { spec: CommandSpec, root: Weak<Scope> }
#[async_trait]
impl CallerCommand for ProviderCommand {
    fn spec(&self) -> &CommandSpec { &self.spec }
    fn checkpoint_sources(&self, scope: &Scope) -> Vec<CommandInputSource> { inputs(scope, &[]) }
    fn checkpoint_sources_for_input(&self, scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> { inputs(scope, &context.preceding) }
    async fn input_sources_for_input(&self, scope: &Scope, context: &CommandInputContext) -> Vec<CommandInputSource> { inputs(scope, &context.preceding) }
    async fn execute(&self, scope: &Scope, caller: &mut CommandCaller, _operation: Option<OperationContext>, _ctx: &CommandContext, invocation: &CommandInvocation) -> CoreResult<CallerCommandResult> {
        let registry = scope.require_service::<ProviderAuthRegistry>()?;
        let action = argument(invocation, "action");
        if action.is_none() || action == Some("ls") {
            let result = listing(&registry, argument(invocation, "family")).await;
            return Ok(CallerCommandResult { operation_id: None, output: match result { Ok(value) => value, Err(error) => output(&error, true) } });
        }
        let prepared = match prepare_action(&registry, invocation) {
            Ok(prepared) => prepared,
            Err(error) => return Ok(CallerCommandResult { operation_id: None, output: output(&error, true) }),
        };
        let root = self.root.upgrade().ok_or_else(|| CoreError::Config("Provider command is shutting down.".into()))?;
        let id = scope.require_service::<OperationIdIssuer>()?.issue()?;
        let operation = OperationContext::new(id.clone()).with_source(caller.source());
        let mut relay = None;
        let result = match &prepared.action {
            Action::Login(account, method) => {
                let (reporter, notices) = reporter();
                let result = prepared.handler.login(account.clone(), method.clone(), reporter).await;
                if result.is_ok() { relay = Some(notices); }
                result.map(|()| prepared.action.summary(true).to_string())
            }
            Action::Cancel => prepared.handler.cancel().await.map(|()| prepared.action.summary(true).to_string()),
            Action::Logout(account) => prepared.handler.logout(account.clone()).await,
            Action::Remove(account) => prepared.handler.remove(account.clone()).await,
            Action::Reconcile => prepared.handler.reconcile().await.map(|()| prepared.action.summary(true).to_string()),
        };
        // Preserve the correlation for the relay while the root permit is settled exactly once.
        let nested = operation.nested();
        settle(&root, operation, &prepared.action, result.is_ok()).await;
        if let Some(relay) = relay { publish_notices(self.root.clone(), &nested, relay); }
        let result = match result { Ok(text) => output(&text, false), Err(error) => output(&error, true) };
        Ok(CallerCommandResult { operation_id: Some(id), output: result })
    }
}

#[cfg(test)]
mod tests;
