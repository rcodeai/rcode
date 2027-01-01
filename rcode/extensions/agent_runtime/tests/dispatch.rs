//! Virtual dispatch consumer coverage (`AGT-API-04`, `BAL-API-03`, `BAL-API-04`).
mod common;

use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use futures_util::StreamExt;
use common::{as_provider, text_response, within, FakeProvider, Harness, Respond};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_core::{BoxFuture, CoreError, CoreResult, Scope};
use rcode_protocol::{
    topics, InvocationFailureFeedback, InvocationRetryPolicy, LlmEventStream, LlmProvider,
    LlmRequest, LlmResponse, LlmStreamEvent, ModelCatalogSnapshot, ProviderDeclaration,
    ProviderFailure, ProviderModelCatalog, ProviderRegistry, ProviderRouter, RouteFeedback,
    RouteOutcome, RoutePreference, RouteRequest, RouteSelection, SessionStore, TurnCompletionStatus, TurnId,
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
            segment_scoped: false,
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

fn install_router<R: ProviderRouter + 'static>(root: &Scope, router: Arc<R>) {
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

#[derive(Default)]
struct SegmentLoadLedger {
    attempts: AtomicUsize,
    segments: AtomicUsize,
}

struct SegmentLoadGuard {
    ledger: Arc<SegmentLoadLedger>,
    attempt: bool,
}

impl Drop for SegmentLoadGuard {
    fn drop(&mut self) {
        if self.attempt { self.ledger.attempts.fetch_sub(1, Ordering::SeqCst); }
        else { self.ledger.segments.fetch_sub(1, Ordering::SeqCst); }
    }
}

impl rcode_protocol::RouteLoadGuard for SegmentLoadGuard {}

#[derive(Default)]
struct SegmentRouter {
    token: AtomicU64,
    requests: Mutex<Vec<RouteRequest>>,
    events: Mutex<Vec<String>>,
    settlements: Mutex<Vec<(u64, Option<u64>)>>,
    ledger: Arc<SegmentLoadLedger>,
}

#[async_trait::async_trait]
impl ProviderRouter for SegmentRouter {
    async fn resolve(&self, _scope: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection> {
        self.requests.lock().unwrap().push(request.clone());
        let member = ["a", "b"].into_iter()
            .find(|id| !request.excluded_members.iter().any(|excluded| excluded == id))
            .ok_or_else(|| CoreError::Config("no member".into()))?.to_string();
        let token = self.token.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(RouteSelection {
            physical_provider: member.clone(),
            physical_model: format!("physical-{member}"),
            thinking_level: request.logical.thinking_level.clone(),
            outcome: RouteOutcome {
                group_id: request.logical.provider.clone(), member_id: member.clone(),
                model: request.logical.model.clone(), generation: 1,
                activation_identity: member.clone(), account_identity: None, revision: 1,
            },
            retry_policy: InvocationRetryPolicy::default(),
            cooldown_secs: 0,
            respect_retry_after: false,
            preference: RoutePreference { group: request.logical.provider.clone(), model: None, member },
            reservation: token,
            effective_window: None,
            segment_scoped: true,
        })
    }
    fn feedback(&self, _: &RouteSelection, _: &ProviderFailure, _: Option<&str>) -> RouteFeedback { RouteFeedback::OrdinaryRetry }
    fn settle(&self, selection: &RouteSelection, committed: Option<u64>) {
        self.events.lock().unwrap().push(format!("settle:{:?}", committed.is_some()));
        self.settlements.lock().unwrap().push((selection.reservation, committed));
    }
    fn retain_load(&self, selection: &RouteSelection, scope: rcode_protocol::RouteLoadScope) -> Option<Arc<dyn rcode_protocol::RouteLoadGuard>> {
        let attempt = match scope {
            rcode_protocol::RouteLoadScope::Attempt => {
                self.ledger.attempts.fetch_add(1, Ordering::SeqCst);
                self.events.lock().unwrap().push(format!("retain:attempt:{}", selection.physical_provider));
                true
            }
            rcode_protocol::RouteLoadScope::Segment => {
                self.ledger.segments.fetch_add(1, Ordering::SeqCst);
                self.events.lock().unwrap().push(format!("retain:segment:{}", selection.physical_provider));
                false
            }
        };
        Some(Arc::new(SegmentLoadGuard { ledger: Arc::clone(&self.ledger), attempt }))
    }
    fn project_catalog(&self, _: &str, _: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog> { None }
    fn catalog_members(&self, _: &str) -> Vec<String> { vec!["a".into(), "b".into()] }
}

// Spec: AGT-API-04, PROTO-API-05, BAL-API-03
#[tokio::test]
async fn segment_scoped_routes_commit_per_session_identity_with_attempt_first_handoff() {
    within(async {
        let config = AgentRuntimeConfig {
            default_provider: "group".into(), default_model: "alias".into(),
            stream_responses: false, ..AgentRuntimeConfig::default()
        };
        let store = common::MemoryStore::new();
        let success: Respond = Arc::new(|_scope: Scope, _request: LlmRequest, _index| -> BoxFuture<'static, CoreResult<LlmResponse>> {
            Box::pin(async { Ok(text_response("ok")) })
        });
        let a = FakeProvider::new("a", success);
        let scope_provider = a.clone();
        let router = Arc::new(SegmentRouter { token: AtomicU64::new(0), ..Default::default() });
        let router_setup = router.clone();
        let harness = Harness::start(&config, move |root, providers, _| {
            install_router(root, router_setup);
            providers.declare_provider(as_provider(a));
        }).await;
        harness.register_store(store.clone());
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        for turn in ["seg-one", "seg-two"] {
            harness.submit(&session.session_id, turn, "hello").await;
            let result = Harness::next_completion(&mut completed, &TurnId::new(turn)).await;
            assert_eq!(result.status, TurnCompletionStatus::Completed);
        }
        let requests = router.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].agent_id, requests[1].agent_id);
        assert_eq!(requests[0].agent_id, rcode_protocol::AgentId::new(format!("{}.agent-0", session.session_id.0)));
        assert_eq!(requests[0].parent_agent_id, None);
        assert_eq!(requests[0].session_incarnation, requests[1].session_incarnation);
        assert_ne!(requests[0].session_incarnation, scope_provider.scope(0).id());
        assert_eq!(requests[0].segment_epoch, 0);
        assert_eq!(requests[1].segment_epoch, 0);
        assert!(!requests[0].native_pinned && !requests[1].native_pinned);
        drop(requests);

        let events = router.events.lock().unwrap();
        let attempt_at = events.iter().position(|event| event == "retain:attempt:a").expect("attempt handoff");
        let commit_at = events.iter().position(|event| event == "settle:true").expect("segment commit");
        let segment_at = events.iter().position(|event| event == "retain:segment:a").expect("segment guard");
        assert!(attempt_at < commit_at && commit_at < segment_at, "events: {events:?}");
        drop(events);
        assert_eq!(router.ledger.attempts.load(Ordering::SeqCst), 0);
        assert_eq!(router.ledger.segments.load(Ordering::SeqCst), 0);
        assert_eq!(router.settlements.lock().unwrap().iter().filter(|(_, revision)| revision.is_some()).count(), 2);
        assert!(store.load_session(&session.session_id).await.unwrap().extra.get(rcode_protocol::PROVIDER_ROUTES_KEY).is_none());
        harness.stop().await;
    }).await;
}

fn replay_capability() -> rcode_protocol::NativeContinuationCapability {
    rcode_protocol::NativeContinuationCapability {
        dialect: rcode_protocol::NativeContinuationDialect::OpenaiResponses,
        scope: "replay-scope".into(),
    }
}

struct NativeReplayManager;

#[async_trait::async_trait]
impl rcode_protocol::ContextManager for NativeReplayManager {
    fn normalize_images(&self, _: &[rcode_protocol::ImageInput]) -> CoreResult<Vec<rcode_protocol::ImageAttachment>> { Ok(Vec::new()) }
    async fn status(&self, _: &dyn rcode_protocol::ContextExecution) -> CoreResult<rcode_protocol::ContextStatus> { Ok(Default::default()) }
    async fn before_dispatch(
        &self, _: &dyn rcode_protocol::ContextExecution, request: &LlmRequest, _: &rcode_protocol::ModelSpec, _: Option<u64>,
    ) -> CoreResult<rcode_protocol::ContextProjection> {
        use sha2::{Digest, Sha256};
        // Native replay is bound to physical member b/physical-b; the static prompt is
        // target-independent here (enable_model_info = false) and history is authentic.
        let mut probe = request.clone();
        probe.provider = "b".into();
        probe.model = "physical-b".into();
        probe.native_tool_appends.clear();
        probe.extra.remove(rcode_protocol::NATIVE_COMPACTION_KEY);
        let boundary = rcode_protocol::active_tool_history_start(&probe.messages);
        let bytes = rcode_protocol::native_continuation_prefix_bytes(&probe, boundary)
            .expect("native compaction prefix serializes");
        let digest = Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        Ok(rcode_protocol::ContextProjection {
            messages: request.messages.clone(),
            native: Some(rcode_protocol::NativeCompaction {
                version: 1, provider: probe.provider.clone(), model: probe.model.clone(),
                dialect: replay_capability().dialect, scope: replay_capability().scope,
                source_prefix: digest, payload: serde_json::json!({"replay": true}),
            }),
        })
    }
    async fn after_response(&self, _: &dyn rcode_protocol::ContextExecution, _: &rcode_protocol::ModelSpec, _: Option<u64>, _: &LlmResponse) -> CoreResult<()> { Ok(()) }
    async fn on_overflow(&self, _: &dyn rcode_protocol::ContextExecution, _: &LlmRequest, _: &rcode_protocol::ModelSpec, _: Option<u64>) -> CoreResult<Option<rcode_protocol::ContextProjection>> { Ok(None) }
}

#[tokio::test]
async fn native_compaction_replay_429_never_fails_over_or_commits_affinity() {
    within(async {
        let throttled = Arc::new(AtomicUsize::new(0));
        let throttled_wire = throttled.clone();
        struct Provider {
            id: String,
            calls: AtomicUsize,
            throttles: bool,
            throttled: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl rcode_protocol::LlmProvider for Provider {
            fn id(&self) -> &str { &self.id }
            fn native_continuation(&self) -> Option<rcode_protocol::NativeContinuationCapability> { Some(replay_capability()) }
            async fn complete(&self, scope: &Scope, request: &LlmRequest) -> CoreResult<LlmResponse> {
                assert_eq!(request.provider, self.id);
                assert_eq!(request.model, format!("physical-{}", self.id));
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.throttles {
                    self.throttled.fetch_add(1, Ordering::SeqCst);
                    let feedback = scope.require_service::<InvocationFailureFeedback>()?;
                    feedback.record(ProviderFailure::Http { status: 429, retry_after: None });
                    return Err(CoreError::Config("rate limited".into()));
                }
                Ok(text_response("ok"))
            }
            async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> { Err(CoreError::Config("no stream".into())) }
        }
        #[derive(Default)]
        struct PinRouter {
            token: AtomicU64,
            tokens: Mutex<Vec<u64>>,
            requests: Mutex<Vec<RouteRequest>>,
            settlements: Mutex<Vec<(u64, Option<u64>)>>,
        }
        #[async_trait::async_trait]
        impl ProviderRouter for PinRouter {
            async fn resolve(&self, _: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection> {
                let member = if request.native_pinned {
                    assert_eq!(request.physical_candidates, vec!["b".to_string()]);
                    "b"
                } else {
                    assert!(request.physical_candidates.contains(&"a".to_string()));
                    "a"
                };
                self.requests.lock().unwrap().push(request.clone());
                let token = self.token.fetch_add(1, Ordering::SeqCst) + 1;
                self.tokens.lock().unwrap().push(token);
                Ok(RouteSelection {
                    physical_provider: member.into(), physical_model: format!("physical-{member}"),
                    thinking_level: None,
                    outcome: RouteOutcome {
                        group_id: request.logical.provider.clone(), member_id: member.into(), model: "physical".into(),
                        generation: 1, activation_identity: member.into(), account_identity: None, revision: 1,
                    },
                    retry_policy: InvocationRetryPolicy { http_status: vec![429], network_error: false, timeout: false },
                    cooldown_secs: 0, respect_retry_after: false,
                    preference: RoutePreference { group: request.logical.provider.clone(), model: None, member: member.into() },
                    reservation: token,
                    effective_window: None, segment_scoped: false,
                })
            }
            fn feedback(&self, selection: &RouteSelection, failure: &ProviderFailure, _: Option<&str>) -> RouteFeedback {
                if selection.retry_policy.matches(failure) { RouteFeedback::Failover } else { RouteFeedback::OrdinaryRetry }
            }
            fn settle(&self, selection: &RouteSelection, committed: Option<u64>) {
                self.settlements.lock().unwrap().push((selection.reservation, committed));
            }
            fn project_catalog(&self, _: &str, _: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog> { None }
            fn catalog_members(&self, _: &str) -> Vec<String> { vec!["a".into(), "b".into()] }
        }

        let config = AgentRuntimeConfig {
            default_provider: "group".into(), default_model: "alias".into(),
            fallback_models: vec!["b/outer-fallback:medium".into()],
            stream_responses: false, max_retries: 2, enable_model_info: false, ..AgentRuntimeConfig::default()
        };
        let store = common::MemoryStore::new();
        let a = Arc::new(Provider { id: "a".into(), calls: AtomicUsize::new(0), throttles: false, throttled: throttled.clone() });
        let b = Arc::new(Provider { id: "b".into(), calls: AtomicUsize::new(0), throttles: true, throttled: throttled_wire });
        let router = Arc::new(PinRouter::default());
        let (a_reg, b_reg, router_reg) = (a.clone(), b.clone(), router.clone());
        let harness = Harness::start(&config, move |root, providers, _| {
            root.register_service::<dyn rcode_protocol::ContextManager>(Arc::new(NativeReplayManager)).unwrap();
            install_router(root, router_reg);
            providers.declare_provider(a_reg);
            providers.declare_provider(b_reg);
        }).await;
        harness.register_store(store.clone());
        let session = harness.create_session().await;
        let mut completed = harness.subscribe(&topics::SESSION_TURN_COMPLETED);
        harness.submit(&session.session_id, "native-pin", "hello").await;
        let result = Harness::next_completion(&mut completed, &TurnId::new("native-pin")).await;
        // Unpinned provisional a is re-resolved once to pinned native target b/physical-b. Repeated
        // 429s retry only pinned b within max_retries and never fail over to a or outer fallback.
        assert_eq!(result.status, TurnCompletionStatus::Failed);
        assert!(result.error.as_deref().is_some_and(|error| error.contains("rate limited")), "unexpected error: {:?}", result.error);
        assert_eq!(b.calls.load(Ordering::SeqCst), 3);
        assert_eq!(throttled.load(Ordering::SeqCst), 3);
        assert_eq!(a.calls.load(Ordering::SeqCst), 0);
        let requests = router.requests.lock().unwrap();
        assert!(!requests.is_empty() && !requests[0].native_pinned);
        assert!(requests.len() >= 2, "expected a pinned re-resolution after provisional a");
        assert_eq!(requests.iter().filter(|request| !request.native_pinned).count(), 1);
        for request in &requests[1..] {
            assert!(request.native_pinned);
            assert_eq!(request.physical_candidates, vec!["b".to_string()]);
            assert!(request.excluded_members.is_empty());
        }
        drop(requests);
        let tokens = router.tokens.lock().unwrap().clone();
        let settlements = router.settlements.lock().unwrap();
        assert_eq!(settlements.len(), tokens.len());
        for token in &tokens {
            let matching: Vec<_> = settlements.iter().filter(|(settled, _)| settled == token).collect();
            assert_eq!(matching.len(), 1, "token {token} settled unexpectedly: {settlements:?}");
            assert_eq!(matching[0].1, None);
        }
        assert!(store.load_session(&session.session_id).await.unwrap().extra.get(rcode_protocol::PROVIDER_ROUTES_KEY).is_none());
        harness.stop().await;
    }).await;
}
