use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use rcode_core::{ConfigDocument, ScopeFilter};
use rcode_protocol::{CommandCompletionContext, CompletionCandidate, OperationSource};
use rcode_provider_auth_contract::{Account, AuthFuture, Method};

struct Fixture {
    family: Mutex<Family>,
    calls: Mutex<Vec<String>>,
    reporter: Mutex<Option<Arc<dyn AuthReporter>>>,
    reject_cancel: AtomicBool,
    fail_list: AtomicBool,
    finish_inline: AtomicBool,
    removable: bool,
}
impl Fixture {
    fn new(id: &str, account: &str, method: &str, reconcile: bool) -> Self {
        Self { family: Mutex::new(Family { id: id.into(), description: format!("{id} family"),
            methods: vec![Method { id: method.into(), description: format!("{method} method") }],
            accounts: vec![Account { id: account.into(), description: "Personal profile".into(), active: true, pending_recovery: false, details: vec![] }],
            status: "ready".into(), challenge: Some("Visit the authorization page".into()), can_reconcile: reconcile }),
            calls: Mutex::new(vec![]), reporter: Mutex::new(None), reject_cancel: AtomicBool::new(false),
            fail_list: AtomicBool::new(false), finish_inline: AtomicBool::new(false), removable: reconcile }
    }
}
impl ProviderAuth for Fixture {
    fn snapshot(&self) -> Family { self.family.lock().unwrap().clone() }
    fn list(&self) -> AuthFuture<'_, Family> { Box::pin(async move {
        if self.fail_list.load(Ordering::Relaxed) { return Err("Private refresh diagnostic".into()); }
        let mut family = self.snapshot();
        for account in &mut family.accounts {
            account.details = vec![("Workspace {name}".into(), format!("Detail for {}", account.id))];
        }
        Ok(family)
    }) }
    fn login(&self, account: Option<String>, method: Option<String>, reporter: Arc<dyn AuthReporter>) -> AuthFuture<'_, ()> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(format!("login:{account:?}:{method:?}"));
            if self.finish_inline.load(Ordering::Relaxed) {
                reporter.challenge("Expired instructions".into());
                reporter.cancelled();
            }
            *self.reporter.lock().unwrap() = Some(reporter);
            Ok(())
        })
    }
    fn cancel(&self) -> AuthFuture<'_, ()> { Box::pin(async move {
        self.calls.lock().unwrap().push("cancel".into());
        if self.reject_cancel.load(Ordering::Relaxed) { Err("No login is pending.".into()) } else { Ok(()) }
    }) }
    fn logout(&self, account: String) -> AuthFuture<'_, String> { Box::pin(async move { self.calls.lock().unwrap().push(format!("logout:{account}")); Ok("Account logged out.".into()) }) }
    fn can_remove(&self) -> bool { self.removable }
    fn remove(&self, account: String) -> AuthFuture<'_, String> { Box::pin(async move {
        self.calls.lock().unwrap().push(format!("remove:{account}"));
        Ok("Registration removed; remote revocation is unconfirmed.".into())
    }) }
    fn reconcile(&self) -> AuthFuture<'_, ()> { Box::pin(async move { self.calls.lock().unwrap().push("reconcile".into()); Ok(()) }) }
}
async fn setup() -> (Scope, Arc<CommandRegistry>, Arc<Fixture>, Arc<Fixture>, ProviderCommandExtension) {
    let scope = Scope::new_root(ConfigDocument::new());
    scope.register_service(Arc::new(OperationIdIssuer::new())).unwrap();
    let extension = ProviderCommandExtension::default();
    extension.init(&scope).await.unwrap();
    let first = Arc::new(Fixture::new("family", "account", "device", true));
    let second = Arc::new(Fixture::new("other", "other-account", "browser", false));
    let auth = scope.require_service::<ProviderAuthRegistry>().unwrap();
    auth.register(first.clone()).unwrap(); auth.register(second.clone()).unwrap();
    let registry = scope.require_service::<CommandRegistry>().unwrap();
    (scope, registry, first, second, extension)
}
async fn run(scope: &Scope, registry: &CommandRegistry, input: &str) -> CallerCommandResult {
    let prepared = registry.prepare(input).unwrap();
    registry.execute_caller(scope, &mut CommandCaller::with_source(OperationSource::Internal), None, &CommandContext::default(), prepared).await.unwrap()
}
async fn complete(scope: &Scope, registry: &CommandRegistry, input: &str, synchronous: bool) -> Vec<CompletionCandidate> {
    let inputs = if synchronous { registry.checkpoint_inputs(scope).for_completion(input, input.len()) }
        else { registry.command_inputs(scope, input).await };
    rcode_protocol::complete_input_with_sources(input, input.len(), &registry.specs(), &CommandCompletionContext::default(), &inputs.completion_sources(input)).unwrap().candidates
}
#[tokio::test]
async fn listing_completion_and_dispatch() {
    let (scope, registry, first, second, _extension) = setup().await;
    let list = run(&scope, &registry, "/provider ls family").await;
    assert!(list.operation_id.is_none());
    assert!(list.output.content.contains("Personal profile"));
    assert!(list.output.content.contains("(active)"));
    assert!(list.output.content.contains("Visit the authorization page"));
    for synchronous in [false, true] {
        let candidates = complete(&scope, &registry, "/provider login account ", synchronous).await;
        assert!(candidates.iter().any(|c| c.label == "device" && c.description == "device method"));
        assert!(!candidates.iter().any(|c| c.label == "browser"));
        let candidates = complete(&scope, &registry, "/provider login other ", synchronous).await;
        assert!(candidates.iter().any(|c| c.label == "browser"));
        assert!(!candidates.iter().any(|c| c.label == "device"));
        assert!(complete(&scope, &registry, "/provider login missing ", synchronous).await.is_empty());
        let candidates = complete(&scope, &registry, "/provider reconcile ", synchronous).await;
        assert!(candidates.iter().any(|c| c.label == "family"));
        assert!(!candidates.iter().any(|c| c.label == "other"));
    }
    assert!(!run(&scope, &registry, "/provider login family device").await.output.is_error);
    assert!(!run(&scope, &registry, "/provider login account device").await.output.is_error);
    assert!(!run(&scope, &registry, "/provider cancel family").await.output.is_error);
    assert!(!run(&scope, &registry, "/provider logout account").await.output.is_error);
    assert!(!run(&scope, &registry, "/provider reconcile family").await.output.is_error);
    for command in ["/provider login missing", "/provider login family missing", "/provider logout family", "/provider cancel account", "/provider reconcile other"] {
        let rejected = run(&scope, &registry, command).await;
        assert!(rejected.output.is_error); assert!(rejected.operation_id.is_none());
    }
    assert_eq!(*first.calls.lock().unwrap(), vec!["login:None:Some(\"device\")", "login:Some(\"account\"):Some(\"device\")", "cancel", "logout:account", "reconcile"]);
    second.family.lock().unwrap().accounts[0].id = "account".into();
    let candidates = complete(&scope, &registry, "/provider login ", false).await;
    assert!(!candidates.iter().any(|c| c.label == "account"));
    assert!(complete(&scope, &registry, "/provider login account ", false).await.is_empty());
}
#[tokio::test]
async fn forked_scope_notices_and_activity_use_root_provenance() {
    let (root, registry, fixture, _, _extension) = setup().await;
    let scope = root.fork();
    let mut messages = root.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(root.id())).unwrap();
    let mut activities = root.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::Exact(root.id())).unwrap();
    let query = run(&scope, &registry, "/provider").await;
    assert!(query.operation_id.is_none());
    let rejected = run(&scope, &registry, "/provider login missing").await;
    assert!(rejected.operation_id.is_none());
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
    let result = run(&scope, &registry, "/provider login family").await;
    let id = result.operation_id.unwrap();
    let action = messages.recv().await.unwrap();
    assert_eq!(action.scope_id, root.id());
    assert_eq!(action.payload.kind, kinds::PROVIDER_AUTH_ACTION);
    assert!(action.payload.content.contains("login admitted"));
    let activity = activities.recv().await.unwrap();
    assert_eq!(activity.scope_id, root.id()); assert_eq!(activity.payload.operation_id, id);
    let reporter = fixture.reporter.lock().unwrap().take().unwrap();
    reporter.challenge("Open a public authorization page".into());
    let challenge = messages.recv().await.unwrap();
    assert_eq!(challenge.scope_id, root.id()); assert_eq!(challenge.payload.kind, kinds::PROVIDER_AUTH_CHALLENGE);
    reporter.cancelled(); reporter.challenge("Expired".into()); reporter.finished(Err("Duplicate".into()));
    let terminal = messages.recv().await.unwrap();
    assert_eq!(terminal.scope_id, root.id()); assert_eq!(terminal.payload.kind, kinds::PROVIDER_AUTH_RESULT);
    assert_eq!(terminal.payload.status, ActivityStatus::Cancelled);
    assert_eq!(terminal.payload.operation_id.as_ref(), Some(&id));
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
    assert!(activities.drain_observer_snapshot().unwrap().is_empty());
}
#[tokio::test]
async fn inline_terminal_suppresses_expired_challenge_after_settlement() {
    let (scope, registry, fixture, _, _extension) = setup().await;
    fixture.finish_inline.store(true, Ordering::Relaxed);
    let mut messages = scope.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let result = run(&scope, &registry, "/provider login family").await;
    let id = result.operation_id.unwrap();
    let action = messages.recv().await.unwrap();
    let terminal = messages.recv().await.unwrap();
    assert_eq!(action.payload.kind, kinds::PROVIDER_AUTH_ACTION);
    assert_eq!(terminal.payload.kind, kinds::PROVIDER_AUTH_RESULT);
    assert_eq!(terminal.payload.status, ActivityStatus::Cancelled);
    assert_eq!(terminal.payload.operation_id.as_ref(), Some(&id));
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
}
#[tokio::test]
async fn rejected_handler_action_still_settles() {
    let (scope, registry, fixture, _, _extension) = setup().await;
    fixture.reject_cancel.store(true, Ordering::Relaxed);
    let mut activities = scope.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    let mut messages = scope.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let result = run(&scope, &registry, "/provider cancel family").await;
    let id = result.operation_id.unwrap();
    assert!(result.output.is_error); assert!(result.output.content.contains("No login is pending."));
    let activity = activities.recv().await.unwrap();
    assert_eq!(activity.payload.operation_id, id); assert_eq!(activity.payload.status, ActivityStatus::Failed);
    let message = messages.recv().await.unwrap();
    assert_eq!(message.payload.kind, kinds::PROVIDER_AUTH_ACTION);
    assert_eq!(message.payload.operation_id.as_ref(), Some(&id));
    assert!(message.payload.content.contains("could not be cancelled"));
    assert!(!message.payload.content.contains("No login is pending."));
    assert!(activities.drain_observer_snapshot().unwrap().is_empty());
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
}
#[tokio::test]
async fn failed_family_refresh_does_not_hide_healthy_families() {
    let (scope, registry, first, _, _extension) = setup().await;
    first.fail_list.store(true, Ordering::Relaxed);
    let result = run(&scope, &registry, "/provider ls").await;
    assert!(!result.output.is_error); assert!(result.output.content.contains("family — refresh failed"));
    assert!(!result.output.content.contains("Private refresh diagnostic"));
    assert!(result.output.content.contains("other-account"));
    let result = run(&scope, &registry, "/provider ls family").await;
    assert!(result.output.is_error); assert!(result.output.content.contains("Private refresh diagnostic"));
}

#[tokio::test]
async fn account_removal_completions_and_list_details() {
    let (scope, registry, first, second, _extension) = setup().await;
    first.family.lock().unwrap().accounts.push(Account {
        id: "signed-out".into(), description: "Work profile".into(), active: false,
        pending_recovery: true, details: vec![],
    });
    first.family.lock().unwrap().accounts.push(Account {
        id: "idle".into(), description: "Idle profile".into(), active: false,
        pending_recovery: false, details: vec![],
    });
    let list = run(&scope, &registry, "/provider ls family").await.output;
    assert!(list.content.contains("account — Personal profile (active)"));
    assert!(list.content.contains("signed-out — Work profile (signed out) (pending recovery)"));
    assert!(list.content.contains("idle — Idle profile (signed out)"));
    assert!(list.content.contains("Workspace {name}: Detail for account"));
    assert!(!list.content.contains("Detail for signed-out"));
    let presentation = list.presentation.unwrap();
    assert!(presentation.template.contains("{#808080}signed-out{reset}"));
    assert!(presentation.template.contains("{#C8A96A}(pending recovery){reset}"));
    assert!(presentation.template.contains("Workspace {{name}}"));
    assert_eq!(presentation.plain_text(), list.content);
    for synchronous in [false, true] {
        let login = complete(&scope, &registry, "/provider login ", synchronous).await;
        let signed_out = login.iter().find(|candidate| candidate.label == "signed-out").unwrap();
        assert_eq!(signed_out.insert_text, "signed-out");
        assert_eq!(signed_out.description, "Work profile");
        assert!(!signed_out.description.contains("Detail"));
        let logout = complete(&scope, &registry, "/provider logout ", synchronous).await;
        assert!(logout.iter().any(|candidate| candidate.label == "account"));
        assert!(!logout.iter().any(|candidate| candidate.label == "signed-out"));
        let remove = complete(&scope, &registry, "/provider rm ", synchronous).await;
        assert!(remove.iter().any(|candidate| candidate.label == "account"));
        assert!(remove.iter().any(|candidate| candidate.label == "signed-out"));
        assert!(!remove.iter().any(|candidate| candidate.label == "other-account"));
    }
    let unsupported = run(&scope, &registry, "/provider rm other-account").await;
    assert!(unsupported.output.is_error); assert!(unsupported.operation_id.is_none());
    let family = run(&scope, &registry, "/provider rm family").await;
    assert!(family.output.is_error); assert!(family.operation_id.is_none());
    assert!(!run(&scope, &registry, "/provider login signed-out device").await.output.is_error);
    let mut messages = scope.event_bus().subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All).unwrap();
    let mut activities = scope.event_bus().subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::All).unwrap();
    for account in ["account", "signed-out"] {
        let result = run(&scope, &registry, &format!("/provider rm {account}")).await;
        assert!(!result.output.is_error);
        assert!(result.output.content.contains("remote revocation is unconfirmed"));
        let id = result.operation_id.unwrap();
        let message = messages.recv().await.unwrap();
        assert_eq!(message.payload.operation_id.as_ref(), Some(&id));
        assert_eq!(message.payload.kind, kinds::PROVIDER_AUTH_ACTION);
        assert!(message.payload.content.contains("removed locally"));
        assert!(!message.payload.content.contains("Work profile"));
        let activity = activities.recv().await.unwrap();
        assert_eq!(activity.payload.operation_id, id);
        assert_eq!(activity.payload.status, ActivityStatus::Succeeded);
    }
    assert!(messages.drain_observer_snapshot().unwrap().is_empty());
    assert!(activities.drain_observer_snapshot().unwrap().is_empty());
    assert_eq!(*first.calls.lock().unwrap(), vec![
        "login:Some(\"signed-out\"):Some(\"device\")", "remove:account", "remove:signed-out"
    ]);
    second.family.lock().unwrap().accounts[0].id = "account".into();
    let remove = complete(&scope, &registry, "/provider rm ", false).await;
    assert!(!remove.iter().any(|candidate| candidate.label == "account"));
    let ambiguous = run(&scope, &registry, "/provider rm account").await;
    assert!(ambiguous.output.is_error); assert!(ambiguous.operation_id.is_none());
}
