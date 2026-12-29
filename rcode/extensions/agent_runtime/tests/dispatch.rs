//! Virtual dispatch consumer coverage (`AGT-API-04`, `BAL-API-03`, `BAL-API-04`).
mod common;

use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use futures_util::StreamExt;
use common::{as_provider, text_response, within, FakeProvider, Harness, Respond};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, Scope};
use rcode_protocol::{
    topics, InvocationFailureFeedback, InvocationRetryPolicy, LlmEventStream, LlmProvider,
    LlmRequest, LlmResponse, LlmStreamEvent, ModelCatalogSnapshot, ProviderDeclaration,
    ProviderFailure, ProviderModelCatalog, ProviderRegistry, ProviderRouter, RouteFeedback,
    RouteOutcome, RoutePreference, RouteRequest, RouteSelection, TurnCompletionStatus, TurnId,
};

#[derive(Default)]
struct Router {
    feedback: AtomicUsize,
    settlements: Mutex<Vec<bool>>,
    identities: Mutex<Vec<Option<String>>>,
    policy_disabled: AtomicBool,
}

#[async_trait::async_trait]
impl ProviderRouter for Router {
    async fn resolve(&self, _scope: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection> {
        let member = request.physical_candidates.iter()
            .find(|id| (id.as_str() == "a" || id.as_str() == "b") && !request.excluded_members.contains(id))
            .ok_or_else(|| CoreError::Config("no eligible member".into()))?.clone();
        Ok(RouteSelection {
            physical_provider: member.clone(),
            physical_model: format!("physical-{member}"),
            thinking_level: request.logical.thinking_level.clone(),
            outcome: RouteOutcome {
                group_id: request.logical.provider.clone(), member_id: member.clone(),
                model: request.logical.model.clone(), generation: 1,
                activation_identity: member.clone(), account_identity: None, revision: 1,
            },
            retry_policy: InvocationRetryPolicy {
                http_status: if self.policy_disabled.load(Ordering::SeqCst) { Vec::new() } else { vec![429] },
                network_error: false, timeout: false,
            },
            cooldown_secs: 60,
            respect_retry_after: true,
            preference: RoutePreference { group: request.logical.provider.clone(), model: None, member },
            reservation: 1,
            effective_window: None,
        })
    }
    fn feedback(&self, selection: &RouteSelection, failure: &ProviderFailure, identity: Option<&str>) -> RouteFeedback {
        self.feedback.fetch_add(1, Ordering::SeqCst);
        self.identities.lock().unwrap().push(identity.map(str::to_owned));
        if selection.retry_policy.matches(failure) { RouteFeedback::Failover }
        else { RouteFeedback::OrdinaryRetry }
    }
    fn settle(&self, _selection: &RouteSelection, committed: Option<u64>) {
        self.settlements.lock().unwrap().push(committed.is_some());
    }
    fn project_catalog(&self, _group: &str, _physical: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog> { None }
    fn catalog_members(&self, _group: &str) -> Vec<String> { vec!["a".into(), "b".into()] }
}

fn install_router(root: &Scope, router: Arc<Router>) {
    let registry = root.get_or_init_service::<ProviderRegistry, _>(|| Arc::new(ProviderRegistry::new(root)));
    let owner = registry.claim_owner("test-router", ProviderDeclaration::virtual_groups(
        |_| Ok(vec![("group".into(), "group".into())]), |_, _| Ok(()),
    )).unwrap();
    owner.install_router(router).unwrap();
}

fn rate_limit(scope: &Scope) {
    let policy = scope.require_service::<InvocationRetryPolicy>().unwrap();
    let failure = ProviderFailure::Http { status: 429, retry_after: None };
    assert!(policy.matches(&failure));
    let feedback = scope.require_service::<InvocationFailureFeedback>().unwrap();
    feedback.record_dispatch_identity(Some("actual-account".into()));
    feedback.record(failure);
}

#[tokio::test]
async fn routed_pre_progress_failure_switches_once_without_spending_retry_budget() {
    within(async {
        let config = AgentRuntimeConfig { default_provider: "group".into(), default_model: "alias".into(), stream_responses: false, max_retries: 3, ..AgentRuntimeConfig::default() };
        let fail: Respond = Arc::new(|scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move { rate_limit(&scope); Err(CoreError::Config("rate limited".into())) })
        });
        let success: Respond = Arc::new(|_scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async { Ok(text_response("ok")) })
        });
        let a = FakeProvider::new("a", fail);
        let b = FakeProvider::new("b", success);
        let router = Arc::new(Router::default());
        let (a_setup, b_setup, router_setup) = (a.clone(), b.clone(), router.clone());
        let harness = Harness::start(&config, move |root, providers, _| {
            install_router(root, router_setup);
            providers.declare_provider(as_provider(a_setup));
            providers.declare_provider(as_provider(b_setup));
        }).await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "routed", "hello").await;
        let result = Harness::next_completion(&mut completed, &TurnId::new("routed")).await;
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(a.call_count(), 1);
        assert_eq!(b.call_count(), 1);
        assert_eq!(a.request(0).model, "physical-a");
        assert_eq!(b.request(0).model, "physical-b");
        assert_eq!(router.feedback.load(Ordering::SeqCst), 1);
        assert_eq!(*router.identities.lock().unwrap(), vec![Some("actual-account".to_string())]);
        assert_eq!(*router.settlements.lock().unwrap(), vec![true, true]);
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn failure_uses_invocation_policy_and_actual_dispatch_identity_after_reload() {
    within(async {
        let config = AgentRuntimeConfig { default_provider: "group".into(), default_model: "alias".into(), stream_responses: false, max_retries: 3, ..AgentRuntimeConfig::default() };
        let router = Arc::new(Router::default());
        let changing_router = router.clone();
        let fail: Respond = Arc::new(move |scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            let router = changing_router.clone();
            Box::pin(async move {
                router.policy_disabled.store(true, Ordering::SeqCst);
                rate_limit(&scope);
                Err(CoreError::Config("rate limited".into()))
            })
        });
        let success: Respond = Arc::new(|_scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async { Ok(text_response("ok")) })
        });
        let a = FakeProvider::new("a", fail);
        let b = FakeProvider::new("b", success);
        let (a_setup, b_setup, router_setup) = (a.clone(), b.clone(), router.clone());
        let harness = Harness::start(&config, move |root, providers, _| {
            install_router(root, router_setup);
            providers.declare_provider(as_provider(a_setup));
            providers.declare_provider(as_provider(b_setup));
        }).await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "policy-reload", "hello").await;
        let result = Harness::next_completion(&mut completed, &TurnId::new("policy-reload")).await;
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(a.call_count(), 1);
        assert_eq!(b.call_count(), 1);
        assert_eq!(*router.identities.lock().unwrap(), vec![Some("actual-account".to_string())]);
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn exhausted_group_continues_to_ordered_fallback() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "group".into(), default_model: "alias".into(),
            fallback_models: vec!["c/fallback:default".into()], stream_responses: false,
            max_retries: 3, ..AgentRuntimeConfig::default()
        };
        let fail: Respond = Arc::new(|scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async move { rate_limit(&scope); Err(CoreError::Config("rate limited".into())) })
        });
        let success: Respond = Arc::new(|_scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async { Ok(text_response("fallback")) })
        });
        let a = FakeProvider::new("a", fail.clone());
        let b = FakeProvider::new("b", fail);
        let c = FakeProvider::new("c", success);
        let (a_setup, b_setup, c_setup) = (a.clone(), b.clone(), c.clone());
        let harness = Harness::start(&config, move |root, providers, _| {
            install_router(root, Arc::new(Router::default()));
            providers.declare_provider(as_provider(a_setup));
            providers.declare_provider(as_provider(b_setup));
            providers.declare_provider(as_provider(c_setup));
        }).await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "exhausted", "hello").await;
        let result = Harness::next_completion(&mut completed, &TurnId::new("exhausted")).await;
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(a.call_count(), 1);
        assert_eq!(b.call_count(), 1);
        assert_eq!(c.call_count(), 1);
        assert_eq!(c.request(0).model, "fallback");
        harness.stop().await;
    }).await;
}

struct PartialProvider { visible: bool }
#[async_trait::async_trait]
impl LlmProvider for PartialProvider {
    fn id(&self) -> &str { "a" }
    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::Config("unexpected complete".into()))
    }
    async fn stream(&self, scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        let feedback = scope.require_service::<InvocationFailureFeedback>()?;
        let policy = scope.require_service::<InvocationRetryPolicy>()?;
        let mut events = Vec::new();
        if self.visible {
            events.push(Ok(LlmStreamEvent::TextDelta("partial".into())));
        }
        events.push(Err(CoreError::Config("rate limited".into())));
        Ok(Box::pin(futures_util::stream::iter(events).map(move |event| {
            if event.is_err() {
                let failure = ProviderFailure::Http { status: 429, retry_after: None };
                assert!(policy.matches(&failure));
                feedback.record(failure);
            }
            event
        })))
    }
}

#[tokio::test]
async fn routed_stream_failure_after_progress_never_switches_member() {
    within(async {
        let config = AgentRuntimeConfig { default_provider: "group".into(), default_model: "alias".into(), stream_responses: true, max_retries: 3, ..AgentRuntimeConfig::default() };
        let success: Respond = Arc::new(|_scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async { Ok(text_response("unexpected")) })
        });
        let b = FakeProvider::new("b", success);
        let router = Arc::new(Router::default());
        let (b_setup, router_setup) = (b.clone(), router.clone());
        let harness = Harness::start(&config, move |root, providers, _| {
            install_router(root, router_setup);
            providers.declare_provider(Arc::new(PartialProvider { visible: true }));
            providers.declare_provider(as_provider(b_setup));
        }).await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "partial", "hello").await;
        let result = Harness::next_completion(&mut completed, &TurnId::new("partial")).await;
        assert_eq!(result.status, TurnCompletionStatus::Failed);
        assert_eq!(b.call_count(), 0);
        assert_eq!(router.feedback.load(Ordering::SeqCst), 1);
        harness.stop().await;
    }).await;
}

#[tokio::test]
async fn routed_stream_item_failure_before_progress_switches_member() {
    within(async {
        let config = AgentRuntimeConfig { default_provider: "group".into(), default_model: "alias".into(), stream_responses: true, max_retries: 3, ..AgentRuntimeConfig::default() };
        let success: Respond = Arc::new(|_scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async { Ok(text_response("ok")) })
        });
        let b = FakeProvider::new("b", success);
        let router = Arc::new(Router::default());
        let (b_setup, router_setup) = (b.clone(), router.clone());
        let harness = Harness::start(&config, move |root, providers, _| {
            install_router(root, router_setup);
            providers.declare_provider(Arc::new(PartialProvider { visible: false }));
            providers.declare_provider(as_provider(b_setup));
        }).await;
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "stream-failover", "hello").await;
        let result = Harness::next_completion(&mut completed, &TurnId::new("stream-failover")).await;
        assert_eq!(result.status, TurnCompletionStatus::Completed);
        assert_eq!(b.call_count(), 1);
        assert_eq!(router.feedback.load(Ordering::SeqCst), 1);
        harness.stop().await;
    }).await;
}
