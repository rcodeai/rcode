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
}
impl Fixture {
    fn new(id: &str, account: &str, method: &str, reconcile: bool) -> Self {
        Self { family: Mutex::new(Family { id: id.into(), description: format!("{id} family"),
            methods: vec![Method { id: method.into(), description: format!("{method} method") }],
            accounts: vec![Account { id: account.into(), description: format!("{account} account"), active: true }],
            status: "ready".into(), challenge: Some("Visit the authorization page".into()), can_reconcile: reconcile }),
            calls: Mutex::new(vec![]), reporter: Mutex::new(None), reject_cancel: AtomicBool::new(false),
            fail_list: AtomicBool::new(false), finish_inline: AtomicBool::new(false) }
    }
}
impl ProviderAuth for Fixture {
    fn snapshot(&self) -> Family { self.family.lock().unwrap().clone() }
    fn list(&self) -> AuthFuture<'_, Family> { Box::pin(async move {
        if self.fail_list.load(Ordering::Relaxed) { Err("Private refresh diagnostic".into()) } else { Ok(self.snapshot()) }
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
    assert!(list.output.content.contains("account account"));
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
