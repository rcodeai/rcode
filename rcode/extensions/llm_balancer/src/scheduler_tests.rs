//! Affinity, load-accounting, hot-reload and rebalance regressions (`BAL-API-03..05`).

use std::sync::{Arc, Mutex};
use std::time::Instant;

use rcode_core::{ConfigDocument, CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{AgentId, BalanceService, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelSpec, ProviderDeclaration, ProviderFailure, ProviderOwner, ProviderRegistry, ProviderRouter, RouteFeedback, RouteLoadScope, RouteMoveResult, RoutePreference, RoutePreferenceMove, RoutePreferenceRuntime, RoutePreferenceSnapshot, RouteRequest, SessionId, UsageEvidence, UsageLimit, UsageScope, UsageUnit};

use crate::scheduler::Balancer;

struct TestProvider { id: String, identity: Mutex<Option<String>> }
#[async_trait::async_trait]
impl LlmProvider for TestProvider {
    fn id(&self) -> &str { &self.id }
    fn usage_identity(&self) -> Option<String> { self.identity.lock().unwrap().clone() }
    async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> { Err(CoreError::Config("unexpected inference".into())) }
    async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> { Err(CoreError::Config("unexpected inference".into())) }
}

struct TestUsage;
#[async_trait::async_trait]
impl rcode_protocol::ProviderUsageService for TestUsage {
    fn snapshot(&self) -> rcode_protocol::ProviderUsageSnapshot { Default::default() }
    fn evidence(&self, provider: &Arc<dyn LlmProvider>, _: &str, _: &[String]) -> Option<UsageEvidence> {
        if provider.id() != "a" { return None; }
        Some(UsageEvidence {
            provider: provider.clone(), identity: "old".into(), revision: 1,
            limits: vec![UsageLimit {
                id: "requests".into(), label: "Requests".into(), scope: UsageScope::Account,
                unit: UsageUnit::Requests, total: Some(10.0), used: Some(10.0),
                remaining: Some(0.0), remaining_ratio: Some(0.0), used_ratio: Some(1.0),
                window_ms: None, reset_at_ms: None,
            }],
            remaining_ratio: Some(0.0), expires_at_ms: u64::MAX,
        })
    }
    fn evidence_current(&self, evidence: &UsageEvidence) -> bool { evidence.provider.usage_identity().as_deref() == Some(evidence.identity.as_str()) }
    fn begin_observation(&self, _: &str, _: &str) -> Option<u64> { None }
    fn observe(&self, _: &str, _: &str, _: u64, _: u64, _: Instant, _: Vec<UsageLimit>) {}
    async fn query(&self, _: &Scope, _: Option<&str>, _: bool) -> CoreResult<rcode_protocol::ProviderUsageSnapshot> { Ok(Default::default()) }
}

struct TestRuntime {
    snapshots: Vec<RoutePreferenceSnapshot>,
    calls: Mutex<Vec<RoutePreferenceMove>>,
    result: RouteMoveResult,
}
#[async_trait::async_trait]
impl RoutePreferenceRuntime for TestRuntime {
    async fn snapshots(&self, _: &Scope) -> CoreResult<Vec<RoutePreferenceSnapshot>> { Ok(self.snapshots.clone()) }
    async fn apply_move(&self, _: &Scope, proposed: RoutePreferenceMove) -> CoreResult<RouteMoveResult> {
        self.calls.lock().unwrap().push(proposed);
        Ok(self.result)
    }
}
// Allow TestRuntime literal construction with non-Default fields.
impl TestRuntime {
    fn new(snapshots: Vec<RoutePreferenceSnapshot>, result: RouteMoveResult) -> Arc<Self> {
        Arc::new(Self { snapshots, calls: Mutex::new(Vec::new()), result })
    }
}

struct Env {
    root: Scope,
    registry: Arc<ProviderRegistry>,
    balancer: Arc<Balancer>,
    owner: ProviderOwner,
    providers: Vec<Arc<TestProvider>>,
}

fn env(group: serde_json::Value, ids: &[(&str, Option<&str>)]) -> Env {
    let mut document = ConfigDocument::new();
    document.insert("llm_balancer".into(), serde_json::json!({ "providers": { "group": group } }));
    let root = Scope::new_root(document);
    let registry = Arc::new(ProviderRegistry::new(&root));
    let declared: Vec<String> = ids.iter().map(|(id, _)| (*id).to_owned()).collect();
    let owner = registry.claim_owner("test", ProviderDeclaration::fixed(declared)).unwrap();
    registry.publish_initial().unwrap();
    let providers: Vec<Arc<TestProvider>> = ids.iter().map(|(id, ident)| Arc::new(TestProvider { id: (*id).into(), identity: Mutex::new(ident.map(str::to_owned)) })).collect();
    let dyn_providers: Vec<Arc<dyn LlmProvider>> = providers.iter().cloned().map(|p| p as Arc<dyn LlmProvider>).collect();
    owner.replace_all(registry.generation(), dyn_providers).unwrap();
    let balancer = Arc::new(Balancer::new(root.config_store().clone(), Arc::downgrade(&registry)));
    Env { root, registry, balancer, owner, providers }
}

fn legacy_env() -> Env {
    env(serde_json::json!({
        "members": ["a", "b"],
        "strategy": "least_sessions",
        "models": { "special": { "b": "physical-special" } },
        "failover": { "usage": [{ "limit": "requests", "remaining_below": 1.0 }] }
    }), &[("a", Some("old")), ("b", Some("other"))])
}

fn req(incarnation: ScopeId, session: &str, agent: &str, model: &str, candidates: &[&str]) -> RouteRequest {
    RouteRequest {
        session_id: SessionId::new(session),
        logical: ModelSpec { provider: "group".into(), model: model.into(), thinking_level: None },
        preferences: Vec::new(), excluded_members: Vec::new(),
        physical_candidates: candidates.iter().map(|s| (*s).into()).collect(),
        session_incarnation: incarnation, agent_id: AgentId::new(agent),
        parent_agent_id: None, segment_epoch: 0, native_pinned: false,
    }
}

fn register_runtime(root: &Scope, snapshots: Vec<RoutePreferenceSnapshot>, result: RouteMoveResult) -> Arc<TestRuntime> {
    let runtime = TestRuntime::new(snapshots, result);
    root.register_service::<dyn RoutePreferenceRuntime>(runtime.clone()).unwrap();
    runtime
}

// Spec: BAL-API-02, BAL-ACC-07
#[tokio::test]
async fn unlisted_pass_through_carries_group_window() {
    let e = env(serde_json::json!({"members": ["a"], "context_window": 12345}), &[("a", Some("account"))]);
    let selection = e.balancer.resolve(&e.root, &req(e.root.id(), "s", "a1", "not-in-catalog", &["a"])).await.unwrap();
    assert_eq!(selection.physical_model, "not-in-catalog");
    assert_eq!(selection.effective_window, Some(12345));
    assert!(selection.segment_scoped);
    e.balancer.settle(&selection, None);
}

// Spec: BAL-API-03, BAL-ACC-02 — explicit least_sessions preserves legacy affinity and exceptions.
#[tokio::test]
async fn least_sessions_reservations_stickiness_exceptions_and_close() {
    let e = legacy_env();
    let root = &e.root;
    let inc = root.id();
    let first = e.balancer.resolve(root, &req(inc, "first", "a1", "regular", &["a", "b"])).await.unwrap();
    let second = e.balancer.resolve(root, &req(inc, "second", "a2", "regular", &["a", "b"])).await.unwrap();
    assert!(!first.segment_scoped && !second.segment_scoped);
    assert_ne!(first.physical_provider, second.physical_provider);
    e.balancer.settle(&first, Some(1));
    e.balancer.settle(&second, None);
    let third = e.balancer.resolve(root, &req(inc, "third", "a3", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(third.physical_provider, second.physical_provider);
    e.balancer.settle(&third, Some(1));

    let mut primary_req = req(inc, "sess", "root-agent", "regular", &["a"]);
    let primary = e.balancer.resolve(root, &primary_req).await.unwrap();
    e.balancer.settle(&primary, Some(1));
    primary_req.preferences.push(primary.preference.clone());
    let mut special_req = req(inc, "sess", "child-agent", "special", &["a", "b"]);
    special_req.preferences = primary_req.preferences.clone();
    let special = e.balancer.resolve(root, &special_req).await.unwrap();
    assert_eq!(special.physical_provider, "b");
    assert_eq!(special.physical_model, "physical-special");
    assert_eq!(special.preference.model.as_deref(), Some("special"));
    e.balancer.settle(&special, Some(2));
    primary_req.preferences.push(special.preference.clone());
    let reused = e.balancer.resolve(root, &primary_req).await.unwrap();
    assert_eq!(reused.physical_provider, "a");
    assert_eq!(reused.preference.model, None);
    e.balancer.settle(&reused, Some(2));
    assert!(e.balancer.has_allocation(&primary_req.session_id, &primary.preference));

    e.balancer.session_closed_index(&primary_req.session_id, inc);
    assert!(!e.balancer.has_allocation(&primary_req.session_id, &primary.preference));
}

// Spec: BAL-API-03, BAL-ACC-02 — concurrent first selections reserve atomically (both strategies).
#[tokio::test]
async fn concurrent_first_selections_spread_evenly_under_both_strategies() {
    for strategy in [None, Some("least_sessions")] {
        let group = match strategy {
            Some(s) => serde_json::json!({"members": ["a", "b"], "strategy": s}),
            None => serde_json::json!({"members": ["a", "b"]}),
        };
        let e = env(group, &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
        let inc = e.root.id();
        let q1 = req(inc, "c1", "a1", "regular", &["a", "b"]);
        let q2 = req(inc, "c2", "a2", "regular", &["a", "b"]);
        let q3 = req(inc, "c3", "a3", "regular", &["a", "b"]);
        let q4 = req(inc, "c4", "a4", "regular", &["a", "b"]);
        let (r1, r2, r3, r4) = tokio::join!(
            e.balancer.resolve(&e.root, &q1),
            e.balancer.resolve(&e.root, &q2),
            e.balancer.resolve(&e.root, &q3),
            e.balancer.resolve(&e.root, &q4),
        );
        let all = [r1.unwrap(), r2.unwrap(), r3.unwrap(), r4.unwrap()];
        assert_eq!(all.iter().filter(|s| s.physical_provider == "a").count(), 2);
        for s in &all { e.balancer.settle(s, None); }
    }
}

// Spec: BAL-API-03 — cache_aware resume stickiness survives load changes and Segment guard drops.
#[tokio::test]
async fn cache_aware_resume_sticky_across_load_and_guard_drop() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();
    let bound = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&bound, Some(1));
    drop(bound);
    let probe_res = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    let g = e.balancer.retain_load(&probe_res, RouteLoadScope::Segment).unwrap();
    e.balancer.settle(&probe_res, None);
    drop(g);
    // Put heavy load on a from other sessions; bound segment still sticks to a.
    let mut guards = Vec::new();
    for i in 0..3 {
        let s = e.balancer.resolve(&e.root, &req(inc, &format!("other-{i}"), &format!("oa-{i}"), "regular", &["a"])).await.unwrap();
        let guard = e.balancer.retain_load(&s, RouteLoadScope::Attempt).unwrap();
        e.balancer.settle(&s, None);
        guards.push(guard);
    }
    let resume = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(resume.physical_provider, "a");
    e.balancer.settle(&resume, None);
    drop(guards);
}

// Spec: BAL-API-03, PROTO-API-05 — account bucket merging, None isolation and credential rotation.
#[tokio::test]
async fn cache_aware_account_buckets_merge_some_and_isolate_none_and_rotation() {
    let e = env(serde_json::json!({"members": ["a", "b", "c"]}), &[("a", Some("acct1")), ("b", Some("acct1")), ("c", Some("acct2"))]);
    let b_load = e.balancer.resolve(&e.root, &req(e.root.id(), "load", "load-agent", "regular", &["b"])).await.unwrap();
    let fresh = e.balancer.resolve(&e.root, &req(e.root.id(), "fresh", "fresh-agent", "regular", &["a", "b", "c"])).await.unwrap();
    assert_eq!(fresh.physical_provider, "c", "b's reservation must penalize shared-account bucket member a too");
    e.balancer.settle(&fresh, None);
    e.balancer.settle(&b_load, None);

    // Unknown identities are isolated per physical member: load on b must not penalize a.
    let n = env(serde_json::json!({"members": ["a", "b"]}), &[("a", None), ("b", None)]);
    let b_load = n.balancer.resolve(&n.root, &req(n.root.id(), "load", "la", "regular", &["b"])).await.unwrap();
    let choice = n.balancer.resolve(&n.root, &req(n.root.id(), "fresh", "fa", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(choice.physical_provider, "a");
    n.balancer.settle(&choice, None);
    n.balancer.settle(&b_load, None);

    // Rotating credentials recomputes buckets from live usage_identity().
    *e.providers[0].identity.lock().unwrap() = Some("acct2".into());
    let b_load2 = e.balancer.resolve(&e.root, &req(e.root.id(), "fresh2", "fresh2", "regular", &["b"])).await.unwrap();
    let after = e.balancer.resolve(&e.root, &req(e.root.id(), "fresh3", "fresh3", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(after.physical_provider, "a", "a rotated away from b's bucket so b's load no longer penalizes a");
    e.balancer.settle(&after, None);
    e.balancer.settle(&b_load2, None);
}

// Spec: PROTO-API-05 — atomic reservation-to-attempt transfer, settle no-op on guard unit, Segment dedup.
#[tokio::test]
async fn load_guards_transfer_release_and_refcount_without_underflow() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();
    let first = e.balancer.resolve(&e.root, &req(inc, "s1", "a1", "regular", &["a"])).await.unwrap();
    let guard = e.balancer.retain_load(&first, RouteLoadScope::Attempt).expect("attempt guard");
    e.balancer.settle(&first, Some(1));
    let other = e.balancer.resolve(&e.root, &req(inc, "s2", "a2", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(other.physical_provider, "b", "settle must not release a live guard's transferred Attempt unit");
    e.balancer.settle(&other, None);
    drop(guard);

    // Fresh acquisition on an already-settled token adds a fresh Attempt unit.
    let settled = e.balancer.resolve(&e.root, &req(inc, "s3", "a3", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&settled, Some(1));
    let fresh_guard = e.balancer.retain_load(&settled, RouteLoadScope::Attempt).unwrap();
    let next = e.balancer.resolve(&e.root, &req(inc, "s4", "a4", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(next.physical_provider, "b");
    e.balancer.settle(&next, None);
    drop(fresh_guard);

    // Two Segment guards on one segment identity count once against two distinct active segments on b.
    let s1 = e.balancer.resolve(&e.root, &req(inc, "sa", "ga", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&s1, Some(1));
    let g1 = e.balancer.retain_load(&s1, RouteLoadScope::Segment).unwrap();
    let g2 = e.balancer.retain_load(&s1, RouteLoadScope::Segment).unwrap();
    let sb1 = e.balancer.resolve(&e.root, &req(inc, "sb1", "gb1", "regular", &["b"])).await.unwrap();
    let sb2 = e.balancer.resolve(&e.root, &req(inc, "sb2", "gb2", "regular", &["b"])).await.unwrap();
    e.balancer.settle(&sb1, None);
    e.balancer.settle(&sb2, None);
    let h1 = e.balancer.retain_load(&sb1, RouteLoadScope::Segment).unwrap();
    let h2 = e.balancer.retain_load(&sb2, RouteLoadScope::Segment).unwrap();
    let probe = e.balancer.resolve(&e.root, &req(inc, "probe", "gp", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(probe.physical_provider, "a");
    e.balancer.settle(&probe, None);
    drop(g2);
    // One remaining guard on s1@a still refcounts to 1 active segment (< 2 on b).
    let probe2 = e.balancer.resolve(&e.root, &req(inc, "probe2", "gp2", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(probe2.physical_provider, "a");
    e.balancer.settle(&probe2, None);
    drop((g1, h1, h2));
}

// Spec: BAL-API-03 — parent account penalty from parent binding and no session preference inheritance.
#[tokio::test]
async fn cache_aware_parent_account_avoidance_and_no_session_preference_inheritance() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();
    let parent = e.balancer.resolve(&e.root, &req(inc, "sess", "parent", "regular", &["b"])).await.unwrap();
    assert_eq!(parent.physical_provider, "b");
    e.balancer.settle(&parent, Some(1));

    let mut child_req = req(inc, "sess", "child", "regular", &["a", "b"]);
    child_req.parent_agent_id = Some(AgentId::new("parent"));
    child_req.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let child = e.balancer.resolve(&e.root, &child_req).await.unwrap();
    assert_eq!(child.physical_provider, "a", "parent penalty avoids parent's account and session preference is not inherited");
    e.balancer.settle(&child, Some(1));

    // Child on acct-a: its own child must avoid child's account (a) even when session preference says a.
    let mut grand = req(inc, "sess", "grandchild", "regular", &["a", "b"]);
    grand.parent_agent_id = Some(AgentId::new("child"));
    grand.preferences.push(RoutePreference { group: "group".into(), model: None, member: "a".into() });
    let grand_sel = e.balancer.resolve(&e.root, &grand).await.unwrap();
    assert_eq!(grand_sel.physical_provider, "b");
    e.balancer.settle(&grand_sel, None);
}

// Spec: BAL-API-03 — epoch advance retires prior binding; native pin writes no affinity.
#[tokio::test]
async fn epoch_advance_retires_old_epoch_and_native_pin_never_writes() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();
    let old = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&old, Some(1));
    let mut pinned = req(inc, "s", "agent", "regular", &["b"]);
    pinned.native_pinned = true;
    let pinned_sel = e.balancer.resolve(&e.root, &pinned).await.unwrap();
    assert_eq!(pinned_sel.physical_provider, "b");
    e.balancer.settle(&pinned_sel, Some(999));
    let sticky = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sticky.physical_provider, "a");
    e.balancer.settle(&sticky, None);

    let mut next_epoch = req(inc, "s", "agent", "regular", &["b"]);
    next_epoch.segment_epoch = 1;
    let next_sel = e.balancer.resolve(&e.root, &next_epoch).await.unwrap();
    e.balancer.settle(&next_sel, Some(2));
    e.balancer.settle(&old, Some(999_999));
    let again = e.balancer.resolve(&e.root, &next_epoch).await.unwrap();
    assert_eq!(again.physical_provider, "b");
    e.balancer.settle(&again, None);

    let mut only_unavailable = req(inc, "s", "agent", "regular", &["missing"]);
    only_unavailable.native_pinned = true;
    assert!(e.balancer.resolve(&e.root, &only_unavailable).await.is_err());
}

// Spec: BAL-API-03, PROTO-API-05 — session_closed incarnation fencing and late drops.
#[tokio::test]
async fn session_close_fences_incarnation_and_late_guard_drops() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc1 = e.root.id();
    let s1 = e.balancer.resolve(&e.root, &req(inc1, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&s1, Some(1));
    let g1 = e.balancer.retain_load(&s1, RouteLoadScope::Segment).unwrap();
    let other_root = Scope::new_root(ConfigDocument::new());
    let inc2 = other_root.id();
    assert_ne!(inc1, inc2);
    let s2 = e.balancer.resolve(&e.root, &req(inc2, "s", "agent", "regular", &["b"])).await.unwrap();
    e.balancer.settle(&s2, Some(1));
    e.balancer.session_closed_index(&SessionId::new("s"), inc1);
    assert!(e.balancer.segment_preference(&SessionId::new("s"), "group", inc2, "b"));
    e.balancer.session_closed_index(&SessionId::new("s"), inc2);
    assert!(!e.balancer.segment_preference(&SessionId::new("s"), "group", inc2, "b"));
    drop(g1);
    let guard_b = e.balancer.retain_load(&s2, RouteLoadScope::Attempt).unwrap();
    drop(guard_b);
    let again = e.balancer.resolve(&e.root, &req(inc2, "s", "agent", "regular", &["a"])).await.unwrap();
    assert_eq!(again.physical_provider, "a");
    e.balancer.settle(&again, None);
}

// Spec: BAL-API-03, BAL-API-01 — warm strategy reload, one commit path, preferences never converted.
#[tokio::test]
async fn warm_strategy_reload_preserves_segment_and_uses_new_strategy_for_new_epochs() {
    let mut doc = ConfigDocument::new();
    doc.insert("llm_balancer".into(), serde_json::json!({"providers": {"group": {"members": ["a", "b"], "strategy": "cache_aware"}}}));
    let (root, source) = Scope::new_root_with_config_source(doc);
    let registry = Arc::new(ProviderRegistry::new(&root));
    let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
    registry.publish_initial().unwrap();
    let pa: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "a".into(), identity: Mutex::new(Some("acct-a".into())) });
    let pb: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "b".into(), identity: Mutex::new(Some("acct-b".into())) });
    owner.replace_all(registry.generation(), vec![pa, pb]).unwrap();
    let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));

    let s = balancer.resolve(&root, &req(root.id(), "sess", "agent1", "regular", &["a"])).await.unwrap();
    balancer.settle(&s, Some(1));

    let mut least_doc = ConfigDocument::new();
    least_doc.insert("llm_balancer".into(), serde_json::json!({"providers": {"group": {"members": ["a", "b"], "strategy": "least_sessions"}}}));
    source.replace_initial(&root, least_doc).unwrap();

    let mut warm = req(root.id(), "sess", "agent1", "regular", &["a", "b"]);
    warm.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let warm_sel = balancer.resolve(&root, &warm).await.unwrap();
    assert!(warm_sel.segment_scoped, "warm reusable segment keeps segment_scoped so Runtime never writes Session preferences");
    assert_eq!(warm_sel.physical_provider, "a");
    balancer.settle(&warm_sel, Some(2));
    assert!(!balancer.has_allocation(&SessionId::new("sess"), &RoutePreference { group: "group".into(), model: None, member: "a".into() }));

    let mut other_agent = req(root.id(), "sess2", "agent2", "regular", &["a", "b"]);
    other_agent.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let other_sel = balancer.resolve(&root, &other_agent).await.unwrap();
    assert!(!other_sel.segment_scoped, "new agent segment uses least_sessions immediately");
    assert_eq!(other_sel.physical_provider, "b");
    balancer.settle(&other_sel, Some(2));

    // A new child on agent1's same session does NOT inherit agent1's warm segment binding.
    let mut new_child = req(root.id(), "sess", "child-new", "regular", &["a", "b"]);
    new_child.parent_agent_id = Some(AgentId::new("agent1"));
    new_child.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let child_sel = balancer.resolve(&root, &new_child).await.unwrap();
    assert!(!child_sel.segment_scoped);
    assert_eq!(child_sel.physical_provider, "b");
    balancer.settle(&child_sel, None);

    // Warm segment also ignores Session preferences on advanced epoch: advanced epoch retires it to least_sessions.
    let mut advanced = req(root.id(), "sess", "agent1", "regular", &["a", "b"]);
    advanced.segment_epoch = 1;
    advanced.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let adv_sel = balancer.resolve(&root, &advanced).await.unwrap();
    assert!(!adv_sel.segment_scoped, "retired/advanced epoch uses current least_sessions strategy");
    assert_eq!(adv_sel.physical_provider, "b");
    balancer.settle(&adv_sel, None);
}

// Spec: BAL-API-04, BAL-ACC-03 — cooldown/exclusions override cache_aware stickiness; overflow no cooldown.
#[tokio::test]
async fn cache_aware_exclusions_failover_and_overflow_policy() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();
    let first = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&first, Some(1));
    assert_eq!(e.balancer.feedback(&first, &ProviderFailure::ContextOverflow, Some("acct-a")), RouteFeedback::OrdinaryRetry);
    assert_eq!(e.balancer.feedback(&first, &ProviderFailure::Cancelled, Some("acct-a")), RouteFeedback::OrdinaryRetry);

    let mut excluded = req(inc, "s", "agent", "regular", &["a", "b"]);
    excluded.excluded_members = vec!["a".into()];
    let moved = e.balancer.resolve(&e.root, &excluded).await.unwrap();
    assert_eq!(moved.physical_provider, "b");
    e.balancer.settle(&moved, Some(2));
    let sticky_b = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sticky_b.physical_provider, "b");
    e.balancer.settle(&sticky_b, None);

    assert_eq!(e.balancer.feedback(&first, &ProviderFailure::Http { status: 429, retry_after: None }, Some("acct-a")), RouteFeedback::Failover);
    let mut only_a = req(inc, "s2", "other", "regular", &["a"]);
    assert!(e.balancer.resolve(&e.root, &only_a).await.is_err());
    only_a.native_pinned = true;
    assert!(e.balancer.resolve(&e.root, &only_a).await.is_err());
}

// Spec: BAL-API-05 — distinct-live-session session_count under cache_aware; group removal invalidation.
#[tokio::test]
async fn cache_aware_session_count_and_group_removal_recreation() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    register_runtime(&e.root, Vec::new(), RouteMoveResult::Moved);
    for agent in ["agent-1", "agent-2"] {
        let s = e.balancer.resolve(&e.root, &req(e.root.id(), "shared-session", agent, "regular", &["a"])).await.unwrap();
        e.balancer.settle(&s, Some(1));
    }
    let groups = e.balancer.show(&e.root, Some("group"), None).await.unwrap();
    assert_eq!(groups[0].strategy, "cache_aware");
    assert_eq!(groups[0].session_count, 1);
    assert_eq!(groups[0].members.iter().find(|m| m.id == "a").unwrap().session_count, 1);

    // Group removal and re-creation drops pre-removal bindings and prevents late old settle commits.
    let e = {
        let mut doc = ConfigDocument::new();
        doc.insert("llm_balancer".into(), serde_json::json!({"providers": {"group": {"members": ["a", "b"]}}}));
        let (root, source) = Scope::new_root_with_config_source(doc);
        let registry = Arc::new(ProviderRegistry::new(&root));
        let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
        registry.publish_initial().unwrap();
        let pa: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "a".into(), identity: Mutex::new(Some("acct-a".into())) });
        let pb: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "b".into(), identity: Mutex::new(Some("acct-b".into())) });
        owner.replace_all(registry.generation(), vec![pa, pb]).unwrap();
        let balancer = Arc::new(Balancer::new(root.config_store().clone(), Arc::downgrade(&registry)));
        (root, source, registry, balancer)
    };
    let (root, source, _registry, balancer) = e;
    let old = balancer.resolve(&root, &req(root.id(), "s", "agent", "regular", &["b"])).await.unwrap();
    balancer.settle(&old, Some(1));
    let pending_old = balancer.resolve(&root, &req(root.id(), "shared-session", "agent-3", "regular", &["b"])).await.unwrap();
    source.replace_initial(&root, ConfigDocument::new()).unwrap();
    assert!(balancer.resolve(&root, &req(root.id(), "s", "a", "regular", &["a"])).await.is_err());
    let mut restored = ConfigDocument::new();
    restored.insert("llm_balancer".into(), serde_json::json!({"providers": {"group": {"members": ["a", "b"]}}}));
    source.replace_initial(&root, restored).unwrap();
    balancer.settle(&pending_old, Some(999));
    assert!(!balancer.segment_preference(&SessionId::new("shared-session"), "group", root.id(), &pending_old.physical_provider), "pre-removal reservation token never commits into recreated group");
    let fresh = balancer.resolve(&root, &req(root.id(), "new-session", "new-agent", "regular", &["a", "b"])).await.unwrap();
    balancer.settle(&fresh, Some(1));
    assert!(balancer.segment_preference(&SessionId::new("new-session"), "group", root.id(), &fresh.physical_provider));
}

// Spec: BAL-API-05, BAL-ACC-04 — cache_aware intents stage in pending and adopt only on safe settle.
#[tokio::test]
async fn cache_aware_rebalance_queues_intent_and_adopts_only_on_matching_settle() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let runtime = register_runtime(&e.root, Vec::new(), RouteMoveResult::Moved);
    let inc = e.root.id();
    let base = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&base, Some(1));

    let outcome = e.balancer.rebalance(&e.root, Some("group")).await.unwrap();
    assert_eq!((outcome.moved, outcome.pending, outcome.unchanged), (0, 1, 0));
    assert!(runtime.calls.lock().unwrap().is_empty());

    let prov = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(prov.physical_provider, "b");
    assert!(e.balancer.segment_preference(&SessionId::new("s"), "group", inc, "a"));
    e.balancer.settle(&prov, None);
    assert!(e.balancer.segment_preference(&SessionId::new("s"), "group", inc, "a"));

    let narrow = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    assert_eq!(narrow.physical_provider, "a");
    e.balancer.settle(&narrow, Some(5));
    let prov2 = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(prov2.physical_provider, "b");

    let attempt_guard = e.balancer.retain_load(&prov2, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&prov2, Some(10));
    assert!(e.balancer.segment_preference(&SessionId::new("s"), "group", inc, "b"));
    drop(attempt_guard);
    let after = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(after.physical_provider, "b");
    e.balancer.settle(&after, None);

    // Epoch advance retires the queued intent: load on a makes normal ranking avoid a once intent is gone.
    let _ = e.balancer.rebalance(&e.root, Some("group")).await.unwrap();
    let load_a = e.balancer.resolve(&e.root, &req(inc, "other", "other-agent", "regular", &["a"])).await.unwrap();
    let g_a = e.balancer.retain_load(&load_a, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&load_a, None);
    let mut next_epoch = req(inc, "s", "agent", "regular", &["a", "b"]);
    next_epoch.segment_epoch = 1;
    let after_epoch = e.balancer.resolve(&e.root, &next_epoch).await.unwrap();
    assert_eq!(after_epoch.physical_provider, "b", "advancing segment_epoch retired prior epoch's intent to a");
    e.balancer.settle(&after_epoch, None);
    drop(g_a);
}

#[tokio::test]
async fn cache_aware_rebalance_counts_unchanged_and_skips_fixed_pinned_segments() {
    let e1 = env(serde_json::json!({"members": ["a"]}), &[("a", Some("acct-a"))]);
    register_runtime(&e1.root, Vec::new(), RouteMoveResult::Moved);
    let s = e1.balancer.resolve(&e1.root, &req(e1.root.id(), "s", "agent", "regular", &["a"])).await.unwrap();
    e1.balancer.settle(&s, Some(1));
    let out = e1.balancer.rebalance(&e1.root, None).await.unwrap();
    assert_eq!((out.moved, out.pending, out.unchanged), (0, 0, 1));

    let e2 = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    register_runtime(&e2.root, Vec::new(), RouteMoveResult::Moved);
    let s = e2.balancer.resolve(&e2.root, &req(e2.root.id(), "s", "agent", "regular", &["a"])).await.unwrap();
    e2.balancer.settle(&s, Some(1));
    let mut pin = req(e2.root.id(), "s", "agent", "regular", &["a"]);
    pin.native_pinned = true;
    let p = e2.balancer.resolve(&e2.root, &pin).await.unwrap();
    e2.balancer.settle(&p, None);
    let out = e2.balancer.rebalance(&e2.root, None).await.unwrap();
    assert_eq!((out.moved, out.pending, out.unchanged), (0, 0, 1), "fixed native-pinned binding counts as unchanged");
}

// Spec: BAL-API-03, BAL-API-01 — concurrent least_sessions children share eligible same-key reservations.
#[tokio::test]
async fn least_sessions_concurrent_first_reservations_are_shared_and_eligibility_gated() {
    let e = env(serde_json::json!({"members": ["a", "b"], "strategy": "least_sessions"}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();
    let first = e.balancer.resolve(&e.root, &req(inc, "family", "child-1", "regular", &["a", "b"])).await.unwrap();
    let second = e.balancer.resolve(&e.root, &req(inc, "family", "child-2", "regular", &["a", "b"])).await.unwrap();
    assert!(!first.segment_scoped && !second.segment_scoped);
    assert_eq!(first.physical_provider, second.physical_provider, "same-key children share outstanding reservation member");
    assert_ne!(first.reservation, second.reservation, "each resolve still issues a distinct token");

    // A member excluded by request.excluded_members is never shared even if reserved for the session.
    let mut excluded_req = req(inc, "family", "child-3", "regular", &["a", "b"]);
    excluded_req.excluded_members = vec![first.physical_provider.clone()];
    let excluded = e.balancer.resolve(&e.root, &excluded_req).await.unwrap();
    assert_ne!(excluded.physical_provider, first.physical_provider);
    e.balancer.settle(&excluded, None);

    // Simulate CAS winner commit then loser re-resolve with winner preference -> converges on winner member.
    e.balancer.settle(&first, Some(1));
    let mut retry_req = req(inc, "family", "child-2", "regular", &["a", "b"]);
    retry_req.preferences.push(first.preference.clone());
    let retry_sel = e.balancer.resolve(&e.root, &retry_req).await.unwrap();
    assert_eq!(retry_sel.physical_provider, first.physical_provider);
    e.balancer.settle(&retry_sel, Some(2));
    assert!(e.balancer.has_allocation(&SessionId::new("family"), &first.preference));
}

// Spec: BAL-API-01, BAL-API-03 — least_sessions -> cache_aware keeps remembered segments warm, new child fresh.
#[tokio::test]
async fn least_sessions_to_cache_aware_warm_segments_and_fresh_child_placement() {
    let mut doc = ConfigDocument::new();
    doc.insert("llm_balancer".into(), serde_json::json!({"providers": {"group": {"members": ["a", "b"], "strategy": "least_sessions"}}}));
    let (root, source) = Scope::new_root_with_config_source(doc);
    let registry = Arc::new(ProviderRegistry::new(&root));
    let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
    registry.publish_initial().unwrap();
    let pa: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "a".into(), identity: Mutex::new(Some("acct-a".into())) });
    let pb: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "b".into(), identity: Mutex::new(Some("acct-b".into())) });
    owner.replace_all(registry.generation(), vec![pa, pb]).unwrap();
    let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));
    let inc = root.id();

    // Turn 1 legacy session on least_sessions commits on b with lease revision; per-agent mirror created.
    let ls = balancer.resolve(&root, &req(inc, "fam", "agent-1", "regular", &["b"])).await.unwrap();
    assert!(!ls.segment_scoped);
    balancer.settle(&ls, Some(1));
    // Mirrored per-agent memory adds no Segment-guard or reservation load and does not flip least_sessions segment_scoped.
    assert_eq!(balancer.segment_base_loads("group").get("b").copied().unwrap_or(0), 0);
    let ls_turn2 = balancer.resolve(&root, &req(inc, "fam", "agent-1", "regular", &["b"])).await.unwrap();
    assert!(!ls_turn2.segment_scoped);
    assert_eq!(ls_turn2.physical_provider, "b");
    balancer.settle(&ls_turn2, Some(2));

    let mut aware = ConfigDocument::new();
    aware.insert("llm_balancer".into(), serde_json::json!({"providers": {"group": {"members": ["a", "b"], "strategy": "cache_aware"}}}));
    source.replace_initial(&root, aware).unwrap();

    // After switch, agent-1's OWN segment reuses its warm remembered member b even with extra load on b.
    let load_b = balancer.resolve(&root, &req(inc, "load-sess", "load-agent", "regular", &["b"])).await.unwrap();
    let mut agent1 = req(inc, "fam", "agent-1", "regular", &["a", "b"]);
    agent1.preferences.push(RoutePreference { group: "group".into(), model: None, member: "a".into() });
    let agent1_sel = balancer.resolve(&root, &agent1).await.unwrap();
    assert!(agent1_sel.segment_scoped);
    assert_eq!(agent1_sel.physical_provider, "b", "same agent segment keeps its own committed warm member on switch");
    balancer.settle(&agent1_sel, Some(3));

    // A NEW child agent on the same session does NOT inherit b's session preference or agent-1's mirror: ranks fresh -> a.
    let mut child = req(inc, "fam", "child-1", "regular", &["a", "b"]);
    child.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let child_sel = balancer.resolve(&root, &child).await.unwrap();
    assert!(child_sel.segment_scoped);
    assert_eq!(child_sel.physical_provider, "a", "new child segment never inherits session preference or sibling warm memory");
    balancer.settle(&child_sel, Some(1));
    balancer.settle(&load_b, None);

    // Child's remembered segment binding (a) stays sticky on resume.
    let sticky = balancer.resolve(&root, &req(inc, "fam", "child-1", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sticky.physical_provider, "a");
    balancer.settle(&sticky, None);
}

// Spec: BAL-API-05 — legacy least_sessions admin moves and show focused bindings stay intact.
#[tokio::test]
async fn legacy_least_sessions_show_move_and_rebalance_paths() {
    let e = legacy_env();
    let inc = e.root.id();
    let mut r1 = req(inc, "s1", "a1", "regular", &["a"]);
    let s1 = e.balancer.resolve(&e.root, &r1).await.unwrap();
    e.balancer.settle(&s1, Some(1));
    r1.preferences.push(s1.preference.clone());
    let mut r2 = req(inc, "s2", "a2", "regular", &["a"]);
    let s2 = e.balancer.resolve(&e.root, &r2).await.unwrap();
    e.balancer.settle(&s2, Some(1));
    r2.preferences.push(s2.preference.clone());

    let snap = vec![
        RoutePreferenceSnapshot { session_id: r1.session_id.clone(), incarnation: inc, revision: 1, busy: false, preferences: r1.preferences.clone() },
        RoutePreferenceSnapshot { session_id: r2.session_id.clone(), incarnation: inc, revision: 1, busy: false, preferences: r2.preferences.clone() },
    ];
    let runtime = register_runtime(&e.root, snap, RouteMoveResult::Pending);
    let proposal = RoutePreferenceMove {
        session_id: r1.session_id.clone(), incarnation: inc, revision: 1, generation: e.balancer.generation(),
        expected: Some(s1.preference.clone()),
        replacement: RoutePreference { member: "b".into(), ..s1.preference.clone() },
    };
    e.balancer.register_admin_move(&proposal);
    assert!(e.balancer.validate_admin_move(&proposal));
    assert!(e.balancer.apply_admin_move(&proposal, 5));
    assert!(e.balancer.has_allocation(&r1.session_id, &proposal.replacement));

    // Stale proposal against superseded allocation is rejected.
    assert!(!e.balancer.validate_admin_move(&proposal));

    let outcome = e.balancer.rebalance(&e.root, Some("group")).await.unwrap();
    assert_eq!((outcome.moved, outcome.pending, outcome.unchanged), (0, 1, 0));
    assert_eq!(runtime.calls.lock().unwrap().len(), 1);

    let focused_r2 = e.balancer.show(&e.root, Some("group"), Some(&r2.session_id)).await.unwrap();
    assert_eq!(focused_r2[0].focused_binding.as_ref().map(|b| b.physical_provider.as_str()), Some("a"));

    // Removing member a from activation hides it from members and focused binding without deleting allocation.
    let b_only: Vec<Arc<dyn LlmProvider>> = e.providers[1..].iter().cloned().map(|p| p as Arc<dyn LlmProvider>).collect();
    e.owner.replace_all(e.registry.generation(), b_only).unwrap();
    let after = e.balancer.show(&e.root, Some("group"), Some(&r2.session_id)).await.unwrap();
    assert!(after[0].members.iter().all(|m| m.id != "a"));
    assert!(after[0].focused_binding.is_none());
}

#[tokio::test]
async fn failure_cooldown_and_stale_usage_do_not_cross_account_rotation() {
    let e = legacy_env();
    e.registry.install_usage(Arc::new(TestUsage)).unwrap();
    let only_a = req(e.root.id(), "session", "agent", "regular", &["a"]);
    assert!(e.balancer.resolve(&e.root, &only_a).await.is_err());
    *e.providers[0].identity.lock().unwrap() = Some("new".into());
    let first = e.balancer.resolve(&e.root, &only_a).await.unwrap();
    e.balancer.settle(&first, Some(1));
    assert_eq!(e.balancer.feedback(&first, &ProviderFailure::Http { status: 429, retry_after: None }, Some("new")), RouteFeedback::Failover);
    assert!(e.balancer.resolve(&e.root, &only_a).await.is_err());
    *e.providers[0].identity.lock().unwrap() = Some("newer".into());
    let after_rotation = e.balancer.resolve(&e.root, &only_a).await.unwrap();
    assert_eq!(after_rotation.physical_provider, "a");
    e.balancer.settle(&after_rotation, None);
}

#[tokio::test]
async fn settlement_revision_fencing_and_captured_policy_survive_config_change() {
    let mut initial = ConfigDocument::new();
    initial.insert("llm_balancer".into(), serde_json::json!({
        "providers": { "group": { "members": ["a", "b"], "strategy": "least_sessions", "failover": { "http_status": [429], "cooldown_secs": 60 } } }
    }));
    let (root, source) = Scope::new_root_with_config_source(initial);
    let registry = Arc::new(ProviderRegistry::new(&root));
    let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
    registry.publish_initial().unwrap();
    let pa: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "a".into(), identity: Mutex::new(Some("account".into())) });
    let pb: Arc<dyn LlmProvider> = Arc::new(TestProvider { id: "b".into(), identity: Mutex::new(Some("b".into())) });
    owner.replace_all(registry.generation(), vec![pa, pb]).unwrap();
    let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));

    let mut initial_req = req(root.id(), "session", "agent", "regular", &["a"]);
    let initial_sel = balancer.resolve(&root, &initial_req).await.unwrap();
    balancer.settle(&initial_sel, Some(1));
    initial_req.preferences.push(initial_sel.preference.clone());
    let mut move_req = req(root.id(), "session", "agent", "regular", &["b"]);
    move_req.preferences = initial_req.preferences.clone();
    let moved = balancer.resolve(&root, &move_req).await.unwrap();
    let noop = balancer.resolve(&root, &initial_req).await.unwrap();
    balancer.settle(&noop, Some(2));
    balancer.settle(&moved, Some(3));
    assert!(balancer.has_allocation(&move_req.session_id, &moved.preference));

    let mut changed = ConfigDocument::new();
    changed.insert("llm_balancer".into(), serde_json::json!({
        "providers": { "group": { "members": ["a", "b"], "strategy": "least_sessions", "failover": { "http_status": [503], "cooldown_secs": 0 } } }
    }));
    source.replace_initial(&root, changed).unwrap();
    assert_eq!(balancer.feedback(&initial_sel, &ProviderFailure::Http { status: 429, retry_after: None }, Some("account")), RouteFeedback::Failover);
    let only_a = req(root.id(), "other", "other", "regular", &["a"]);
    assert!(balancer.resolve(&root, &only_a).await.is_err());
    assert!(balancer.resolve(&root, &req(root.id(), "session", "agent", "regular", &["b"])).await.is_ok());
}

// Spec: BAL-API-03, BAL-API-04, PROTO-API-05 — same-epoch failover transfers active-segment attribution to the rebound member.
#[tokio::test]
async fn same_epoch_failover_transfers_segment_attribution_from_predecessor_guard() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();

    // Initial committed segment on a, acquired with Runtime's Attempt -> settle -> Segment sequence.
    let first = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    assert_eq!(first.physical_provider, "a");
    let att_first = e.balancer.retain_load(&first, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&first, Some(1));
    let seg_guard = e.balancer.retain_load(&first, RouteLoadScope::Segment).unwrap();
    drop(att_first);

    // Independent active segment on b (2 distinct identities active overall).
    let sb = e.balancer.resolve(&e.root, &req(inc, "s2", "other-agent", "regular", &["b"])).await.unwrap();
    let att_sb = e.balancer.retain_load(&sb, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&sb, Some(1));
    let other_guard = e.balancer.retain_load(&sb, RouteLoadScope::Segment).unwrap();
    drop(att_sb);

    // Same-epoch member failover: replacement Segment guard is captured before the old guard is replaced.
    let mut failover_req = req(inc, "s", "agent", "regular", &["a", "b"]);
    failover_req.excluded_members = vec!["a".into()];
    let rebound = e.balancer.resolve(&e.root, &failover_req).await.unwrap();
    assert_eq!(rebound.physical_provider, "b");
    assert!(rebound.segment_scoped);
    let att_rebound = e.balancer.retain_load(&rebound, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&rebound, Some(2));
    let next_guard = e.balancer.retain_load(&rebound, RouteLoadScope::Segment).unwrap();
    drop(att_rebound);

    let loads = e.balancer.segment_base_loads("group");
    assert_eq!(loads.get("a").copied().unwrap_or(0), 0, "rebound segment must not stay attributed to failed member");
    assert_eq!(loads.get("b"), Some(&2), "distinct rebound segment and other segment both attribute to b once each");

    // Replacing the guard drops the predecessor guard after replacement acquisition; attribution must stay on b.
    let seg_guard = { drop(seg_guard); next_guard };
    let loads = e.balancer.segment_base_loads("group");
    assert_eq!(loads.get("a").copied().unwrap_or(0), 0);
    assert_eq!(loads.get("b"), Some(&2));

    drop(other_guard);
    assert_eq!(e.balancer.segment_base_loads("group").get("b"), Some(&1));
    drop(seg_guard);
    assert!(e.balancer.segment_base_loads("group").is_empty(), "dropping last Segment guard removes active contribution");

    // Dropping guards leaves current-epoch remembered binding on b intact.
    let sticky = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sticky.physical_provider, "b");
    e.balancer.settle(&sticky, None);
}

// Spec: PROTO-API-05, BAL-API-03 — seg_tokens retain only the latest adoption identity per segment and retire superseded tokens on settle.
#[tokio::test]
async fn seg_tokens_retire_superseded_tokens_without_accumulating() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();

    // Repeated failed/abandoned candidates (settle(None)) never accumulate tokens for the same segment identity,
    // and each latest settled selection still supports Segment guard adoption.
    for i in 1..=32u32 {
        let s = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
        assert!(e.balancer.seg_token_count() <= 1, "resolve never inserts seg_tokens; at most prior retained token exists");
        e.balancer.settle(&s, None);
        assert_eq!(e.balancer.seg_token_count(), 1, "iteration {i}: superseded token retired at terminal settle");
        let g = e.balancer.retain_load(&s, RouteLoadScope::Segment).expect("latest settled token supports guard adoption");
        drop(g);
        assert!(e.balancer.segment_base_loads("group").is_empty());
    }

    // Repeated same-epoch commits likewise keep exactly one token for the segment identity.
    for rev in 1..=32u64 {
        let s = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
        assert_eq!(e.balancer.seg_token_count(), 1);
        let att = e.balancer.retain_load(&s, RouteLoadScope::Attempt).unwrap();
        e.balancer.settle(&s, Some(rev));
        drop(att);
        let guard = e.balancer.retain_load(&s, RouteLoadScope::Segment).expect("post-settle guard adoption succeeds");
        drop(guard);
        assert_eq!(e.balancer.seg_token_count(), 1);
    }

    e.balancer.session_closed_index(&SessionId::new("s"), inc);
    assert_eq!(e.balancer.seg_token_count(), 0);
}

// Spec: PROTO-API-05, BAL-API-03 — out-of-order overlapping settles never evict committed adoption or revert attribution via stale retain.
#[tokio::test]
async fn overlapping_out_of_order_settles_preserve_committed_adoption_and_attribution() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();

    let old = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    let mut req_b = req(inc, "s", "agent", "regular", &["a", "b"]);
    req_b.excluded_members = vec!["a".into()];
    let new = e.balancer.resolve(&e.root, &req_b).await.unwrap();
    assert_eq!(old.physical_provider, "a");
    assert_eq!(new.physical_provider, "b");
    assert_eq!(e.balancer.seg_token_count(), 0, "outstanding reservations live in reservations, not seg_tokens");

    // While old is outstanding, Segment guard acquisition resolves identity from its live reservation.
    let old_guard = e.balancer.retain_load(&old, RouteLoadScope::Segment).unwrap();
    assert_eq!(e.balancer.active_segment_loads("group").get("a"), Some(&1));

    // Commit new on b (Runtime handoff order) while old guard is still alive.
    let att_new = e.balancer.retain_load(&new, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&new, Some(10));
    let new_guard = e.balancer.retain_load(&new, RouteLoadScope::Segment).unwrap();
    drop(att_new);
    assert_eq!(e.balancer.active_segment_loads("group").get("b"), Some(&1), "rebound identity counts once on b even with both guards alive");
    drop(old_guard);
    assert_eq!(e.balancer.active_segment_loads("group").get("b"), Some(&1));
    assert_eq!(e.balancer.active_segment_loads("group").get("a").copied().unwrap_or(0), 0);

    // A still-outstanding stale selection retains Segment guard: must NOT move active attribution back to a.
    let stale_retain = e.balancer.retain_load(&old, RouteLoadScope::Segment).unwrap();
    assert_eq!(e.balancer.active_segment_loads("group").get("b"), Some(&1));
    assert_eq!(e.balancer.active_segment_loads("group").get("a").copied().unwrap_or(0), 0);
    drop(stale_retain);

    // Late failed settle(None) from old candidate must NOT evict new's committed adoption token.
    e.balancer.settle(&old, None);
    assert_eq!(e.balancer.seg_token_count(), 1);
    drop(new_guard);
    assert!(e.balancer.active_segment_loads("group").is_empty());
    let re_adopted = e.balancer.retain_load(&new, RouteLoadScope::Segment).expect("committed adoption token survives late settle(None)");
    assert_eq!(e.balancer.active_segment_loads("group").get("b"), Some(&1));
    drop(re_adopted);

    // Stale lower-revision commit from another outstanding candidate likewise leaves token and attribution alone.
    let stale_commit = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&stale_commit, Some(5));
    assert_eq!(e.balancer.seg_token_count(), 1);
    assert!(e.balancer.active_segment_loads("group").is_empty());
    assert!(e.balancer.retain_load(&new, RouteLoadScope::Segment).is_some());
    let sticky = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sticky.physical_provider, "b");
    e.balancer.settle(&sticky, None);
}

// Spec: PROTO-API-05, BAL-API-03 — retired-epoch tokens/load never resurrect; zero-count attribution restores committed member.
#[tokio::test]
async fn stale_epoch_settle_and_retain_never_resurrect_tokens_or_load() {
    let e = env(serde_json::json!({"members": ["a", "b"]}), &[("a", Some("acct-a")), ("b", Some("acct-b"))]);
    let inc = e.root.id();

    let initial = e.balancer.resolve(&e.root, &req(inc, "s", "agent", "regular", &["a"])).await.unwrap();
    e.balancer.settle(&initial, Some(1));
    assert_eq!(e.balancer.seg_token_count(), 1);
    // Old-epoch outstanding candidate left unsettled across epoch advance.
    let mut b_req = req(inc, "s", "agent", "regular", &["a", "b"]);
    b_req.excluded_members = vec!["a".into()];
    let old_pending = e.balancer.resolve(&e.root, &b_req).await.unwrap();
    assert_eq!(old_pending.physical_provider, "b");

    let mut epoch1_req = b_req.clone();
    epoch1_req.segment_epoch = 1;
    let current = e.balancer.resolve(&e.root, &epoch1_req).await.unwrap();
    e.balancer.settle(&current, Some(2));
    assert_eq!(e.balancer.seg_token_count(), 1, "epoch advance retired epoch-0 tokens");

    // Late settle (both None and stale Some) of retired-epoch reservation must not re-insert cleaned tokens.
    e.balancer.settle(&old_pending, None);
    assert_eq!(e.balancer.seg_token_count(), 1);
    assert!(e.balancer.retain_load(&old_pending, RouteLoadScope::Segment).is_none());

    // Old-epoch reservation still outstanding cannot retain Segment load via reservation lookup either.
    let mut old_epoch_req = req(inc, "s", "agent", "regular", &["a"]);
    old_epoch_req.segment_epoch = 0;
    let old_again = e.balancer.resolve(&e.root, &old_epoch_req).await.unwrap();
    assert!(e.balancer.retain_load(&old_again, RouteLoadScope::Segment).is_none());
    assert!(e.balancer.active_segment_loads("group").is_empty());
    e.balancer.settle(&old_again, Some(999));
    assert_eq!(e.balancer.seg_token_count(), 1);

    // Current-epoch non-binding selection with zero live guards restores active attribution to committed member b.
    let mut alt_req = req(inc, "s", "agent", "regular", &["a"]);
    alt_req.segment_epoch = 1;
    let alt_a = e.balancer.resolve(&e.root, &alt_req).await.unwrap();
    assert_eq!(alt_a.physical_provider, "a");
    let g = e.balancer.retain_load(&alt_a, RouteLoadScope::Segment).unwrap();
    assert_eq!(e.balancer.active_segment_loads("group").get("b"), Some(&1), "zero-count restore uses committed binding member, not old selection member");
    assert_eq!(e.balancer.active_segment_loads("group").get("a").copied().unwrap_or(0), 0);
    drop(g);
    assert!(e.balancer.active_segment_loads("group").is_empty());
    e.balancer.settle(&alt_a, None);
}
