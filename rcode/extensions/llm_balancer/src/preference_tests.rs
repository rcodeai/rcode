//! Router-level `preference` ranking, on-demand quota wave and post-await revalidation (`BAL-API-03`, `BAL-ACC-08`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rcode_core::{ConfigDocument, ConfigSourceAuthority, CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{
    AgentId, BalanceService, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelSpec,
    ProviderDeclaration, ProviderFailure, ProviderOwner, ProviderRegistry, ProviderRouter,
    ProviderUsageReport, ProviderUsageService, ProviderUsageSnapshot, RouteFeedback, RouteLoadScope,
    RouteMoveResult, RoutePreference, RoutePreferenceMove, RoutePreferenceRuntime,
    RoutePreferenceSnapshot, RouteRequest, RouteSelection, SessionId, UsageEvidence, UsageLimit,
    UsageScope, UsageStatus, UsageUnit,
};
use tokio::sync::Semaphore;

use crate::scheduler::Balancer;

struct TestProvider { id: String, identity: Mutex<Option<String>> }
#[async_trait::async_trait]
impl LlmProvider for TestProvider {
    fn id(&self) -> &str { &self.id }
    fn usage_identity(&self) -> Option<String> { self.identity.lock().unwrap().clone() }
    async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> { Err(CoreError::Config("unexpected inference".into())) }
    async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> { Err(CoreError::Config("unexpected inference".into())) }
}

#[derive(Clone)]
struct MockEvidence {
    identity: String,
    ratio: Option<f64>,
    limits: Vec<UsageLimit>,
    expires_at_ms: u64,
}

#[derive(Clone)]
struct QueryBehavior {
    error: Option<String>,
    cancel_error: bool,
    cancel_scope: bool,
    status: UsageStatus,
    // Some(r) caches fresh evidence with ratio r; None leaves routing evidence absent (zero-TTL / failed report).
    cache_ratio: Option<Option<f64>>,
    cache_limits: Vec<UsageLimit>,
    report_limits: Vec<UsageLimit>,
}
impl Default for QueryBehavior {
    fn default() -> Self {
        Self { error: None, cancel_error: false, cancel_scope: false, status: UsageStatus::Ready, cache_ratio: None, cache_limits: Vec::new(), report_limits: Vec::new() }
    }
}

struct InFlightGuard(Arc<AtomicUsize>);
impl Drop for InFlightGuard {
    fn drop(&mut self) { self.0.fetch_sub(1, Ordering::SeqCst); }
}
struct DropCounter(Arc<AtomicUsize>);
impl Drop for DropCounter {
    fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); }
}

struct MockUsage {
    providers: HashMap<String, Arc<TestProvider>>,
    rows: Mutex<HashMap<String, MockEvidence>>,
    behaviors: Mutex<HashMap<String, QueryBehavior>>,
    query_calls: Mutex<Vec<(Option<String>, bool)>>,
    evidence_reads: Mutex<Vec<(String, String, Vec<String>)>>,
    in_flight: Arc<AtomicUsize>,
    max_in_flight: AtomicUsize,
    dropped_queries: Arc<AtomicUsize>,
    delay_ms: AtomicUsize,
    never_complete: AtomicBool,
    gate: Mutex<Option<Arc<Semaphore>>>,
    gate_members: Mutex<HashSet<String>>,
}

impl MockUsage {
    fn new(providers: &[Arc<TestProvider>]) -> Arc<Self> {
        Arc::new(Self {
            providers: providers.iter().map(|p| (p.id.clone(), p.clone())).collect(),
            rows: Mutex::new(HashMap::new()),
            behaviors: Mutex::new(HashMap::new()),
            query_calls: Mutex::new(Vec::new()),
            evidence_reads: Mutex::new(Vec::new()),
            in_flight: Arc::new(AtomicUsize::new(0)),
            max_in_flight: AtomicUsize::new(0),
            dropped_queries: Arc::new(AtomicUsize::new(0)),
            delay_ms: AtomicUsize::new(0),
            never_complete: AtomicBool::new(false),
            gate: Mutex::new(None),
            gate_members: Mutex::new(HashSet::new()),
        })
    }

    fn identity_of(&self, member: &str) -> String {
        self.providers.get(member).and_then(|p| p.identity.lock().unwrap().clone()).unwrap_or_default()
    }

    fn seed(&self, member: &str, ratio: Option<f64>, limits: Vec<UsageLimit>, expires_at_ms: u64) {
        let identity = self.identity_of(member);
        self.rows.lock().unwrap().insert(member.to_owned(), MockEvidence { identity, ratio, limits, expires_at_ms });
    }

    fn behavior(&self, member: &str, behavior: QueryBehavior) {
        self.behaviors.lock().unwrap().insert(member.to_owned(), behavior);
    }

    fn set_gate(&self, members: &[&str]) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        *self.gate.lock().unwrap() = Some(gate.clone());
        *self.gate_members.lock().unwrap() = members.iter().map(|s| (*s).to_owned()).collect();
        gate
    }

    fn queried_ids(&self) -> Vec<String> {
        self.query_calls.lock().unwrap().iter().map(|(id, _)| id.clone().unwrap_or_default()).collect()
    }

    fn query_count_for(&self, member: &str) -> usize {
        self.query_calls.lock().unwrap().iter().filter(|(id, _)| id.as_deref() == Some(member)).count()
    }

    fn was_queried(&self, member: &str) -> bool { self.query_count_for(member) > 0 }
}

#[async_trait::async_trait]
impl ProviderUsageService for MockUsage {
    fn snapshot(&self) -> ProviderUsageSnapshot { Default::default() }
    fn evidence(&self, provider: &Arc<dyn LlmProvider>, model: &str, model_groups: &[String]) -> Option<UsageEvidence> {
        self.evidence_reads.lock().unwrap().push((provider.id().to_owned(), model.to_owned(), model_groups.to_vec()));
        let rows = self.rows.lock().unwrap();
        let row = rows.get(provider.id())?;
        Some(UsageEvidence {
            provider: provider.clone(), identity: row.identity.clone(), revision: 1,
            limits: row.limits.clone(), remaining_ratio: row.ratio, expires_at_ms: row.expires_at_ms,
        })
    }
    fn evidence_current(&self, evidence: &UsageEvidence) -> bool {
        evidence.provider.usage_identity().as_deref() == Some(evidence.identity.as_str())
    }
    fn begin_observation(&self, _: &str, _: &str) -> Option<u64> { None }
    fn observe(&self, _: &str, _: &str, _: u64, _: u64, _: Instant, _: Vec<UsageLimit>) {}
    async fn query(&self, scope: &Scope, provider_id: Option<&str>, refresh: bool) -> CoreResult<ProviderUsageSnapshot> {
        let id = provider_id.unwrap_or("").to_owned();
        self.query_calls.lock().unwrap().push((provider_id.map(str::to_owned), refresh));
        let identity_at_start = self.identity_of(&id);
        let _in_flight = InFlightGuard(self.in_flight.clone());
        let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(current, Ordering::SeqCst);
        let _drop_counter = DropCounter(self.dropped_queries.clone());
        let behavior = { self.behaviors.lock().unwrap().get(&id).cloned().unwrap_or_default() };
        let gate = { self.gate.lock().unwrap().clone() };
        let gate_members = { self.gate_members.lock().unwrap().clone() };
        if let Some(gate) = gate {
            if gate_members.is_empty() || gate_members.contains(&id) {
                let permit = gate.clone().acquire_owned().await.map_err(|_| CoreError::Cancelled)?;
                permit.forget();
            }
        }
        let delay = self.delay_ms.load(Ordering::SeqCst);
        if delay > 0 { tokio::time::sleep(Duration::from_millis(delay as u64)).await; }
        if self.never_complete.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if behavior.cancel_scope {
            scope.cancel();
            return Ok(ProviderUsageSnapshot::default());
        }
        if behavior.cancel_error { return Err(CoreError::Cancelled); }
        if let Some(message) = &behavior.error { return Err(CoreError::Config(message.clone())); }
        if let Some(ratio) = &behavior.cache_ratio {
            let limits = if behavior.cache_limits.is_empty() {
                vec![usage_limit("requests", ratio.map(|r| r * 100.0), *ratio)]
            } else { behavior.cache_limits.clone() };
            self.rows.lock().unwrap().insert(id.clone(), MockEvidence {
                identity: identity_at_start, ratio: *ratio, limits, expires_at_ms: u64::MAX,
            });
        }
        Ok(ProviderUsageSnapshot {
            providers: vec![ProviderUsageReport {
                provider_id: id, observed_at_ms: None, status: behavior.status,
                limits: behavior.report_limits.clone(), diagnostic: None,
            }],
        })
    }
}

fn usage_limit(id: &str, remaining: Option<f64>, ratio: Option<f64>) -> UsageLimit {
    UsageLimit {
        id: id.into(), label: id.into(), scope: UsageScope::Account, unit: UsageUnit::Requests,
        total: Some(100.0), used: ratio.map(|r| 100.0 * (1.0 - r)), remaining,
        remaining_ratio: ratio, used_ratio: ratio.map(|r| 1.0 - r), window_ms: None, reset_at_ms: None,
    }
}

struct TestRuntime {
    snapshots: Vec<RoutePreferenceSnapshot>,
    result: RouteMoveResult,
}
#[async_trait::async_trait]
impl RoutePreferenceRuntime for TestRuntime {
    async fn snapshots(&self, _: &Scope) -> CoreResult<Vec<RoutePreferenceSnapshot>> { Ok(self.snapshots.clone()) }
    async fn apply_move(&self, _: &Scope, _: RoutePreferenceMove) -> CoreResult<RouteMoveResult> { Ok(self.result) }
}

struct Env {
    root: Scope,
    source: ConfigSourceAuthority,
    registry: Arc<ProviderRegistry>,
    balancer: Arc<Balancer>,
    owner: ProviderOwner,
    providers: Vec<Arc<TestProvider>>,
    usage: Arc<MockUsage>,
}

fn document(group: Option<serde_json::Value>) -> ConfigDocument {
    let mut doc = ConfigDocument::new();
    let providers = match group {
        Some(group) => serde_json::json!({ "group": group }),
        None => serde_json::json!({}),
    };
    doc.insert("llm_balancer".into(), serde_json::json!({ "providers": providers }));
    doc
}

fn env_with(group: serde_json::Value, ids: &[(&str, Option<&str>)]) -> Env {
    let (root, source) = Scope::new_root_with_config_source(document(Some(group)));
    let registry = Arc::new(ProviderRegistry::new(&root));
    let declared: Vec<String> = ids.iter().map(|(id, _)| (*id).to_owned()).collect();
    let owner = registry.claim_owner("test", ProviderDeclaration::fixed(declared)).unwrap();
    registry.publish_initial().unwrap();
    let providers: Vec<Arc<TestProvider>> = ids.iter().map(|(id, ident)| Arc::new(TestProvider { id: (*id).into(), identity: Mutex::new(ident.map(str::to_owned)) })).collect();
    let dyn_providers: Vec<Arc<dyn LlmProvider>> = providers.iter().cloned().map(|p| p as Arc<dyn LlmProvider>).collect();
    owner.replace_all(registry.generation(), dyn_providers).unwrap();
    let usage = MockUsage::new(&providers);
    registry.install_usage(usage.clone()).unwrap();
    let balancer = Arc::new(Balancer::new(root.config_store().clone(), Arc::downgrade(&registry)));
    let runtime = Arc::new(TestRuntime { snapshots: Vec::new(), result: RouteMoveResult::Moved });
    root.register_service::<dyn RoutePreferenceRuntime>(runtime).unwrap();
    Env { root, source, registry, balancer, owner, providers, usage }
}

fn reload_group(e: &Env, group: Option<serde_json::Value>) {
    e.source.replace_initial(&e.root, document(group)).unwrap();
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

async fn bind(e: &Env, session: &str, agent: &str, member: &str, revision: u64) -> RouteSelection {
    let sel = e.balancer.resolve(&e.root, &req(e.root.id(), session, agent, "regular", &[member])).await.unwrap();
    assert_eq!(sel.physical_provider, member);
    e.balancer.settle(&sel, Some(revision));
    sel
}

async fn member_session_counts(e: &Env) -> BTreeMap<String, u64> {
    let groups = e.balancer.show(&e.root, Some("group"), None).await.unwrap();
    groups[0].members.iter().map(|m| (m.id.clone(), m.session_count)).collect()
}

fn zero_behavior_ratio(ratio: f64) -> QueryBehavior {
    QueryBehavior { cache_ratio: Some(Some(ratio)), ..QueryBehavior::default() }
}

// Spec: BAL-API-03, BAL-ACC-08 — preference absent issues no queries and leaves original strategy ranking intact.
#[tokio::test]
async fn bal_pref_absent_issues_no_queries_and_keeps_strategy_ranking() {
    for strategy in ["cache_aware", "least_sessions"] {
        let e = env_with(serde_json::json!({"members": ["a", "b"], "strategy": strategy}), &[("a", Some("ia")), ("b", Some("ib"))]);
        // Both lack evidence and would return high ratios if queried; absent preference must never query.
        e.usage.behavior("a", zero_behavior_ratio(0.99));
        e.usage.behavior("b", zero_behavior_ratio(0.99));
        // Put an unsettled outstanding reservation on a: counts in BOTH cache_aware t1 and least_sessions session load.
        let load_sel = e.balancer.resolve(&e.root, &req(e.root.id(), "load", "load-agent", "regular", &["a"])).await.unwrap();

        let sel = e.balancer.resolve(&e.root, &req(e.root.id(), "fresh", "fresh-agent", "regular", &["a", "b"])).await.unwrap();
        assert_eq!(sel.physical_provider, "b", "absent preference under {strategy} still ranks original load term");
        e.balancer.settle(&sel, None);
        assert!(e.usage.queried_ids().is_empty(), "absent preference must issue zero usage queries under {strategy}");
        e.balancer.settle(&load_sel, None);
    }
}

// Spec: BAL-API-03, BAL-ACC-08 — ordered multi-key comparison under both strategies and original strategy tie fallback.
#[tokio::test]
async fn bal_pref_lexicographic_key_order_before_strategy_ranking() {
    for strategy in ["cache_aware", "least_sessions"] {
        let e = env_with(serde_json::json!({
            "members": ["a", "b"], "strategy": strategy,
            "preference": ["remaining_ratio_desc", "in_flight_asc"]
        }), &[("a", Some("ia")), ("b", Some("ib"))]);
        e.usage.seed("a", Some(0.9), Vec::new(), u64::MAX);
        e.usage.seed("b", Some(0.5), Vec::new(), u64::MAX);
        // Give a one Attempt unit (attempt_load only, no session load).
        let a_load = e.balancer.resolve(&e.root, &req(e.root.id(), "load-a", "load-a", "regular", &["a"])).await.unwrap();
        let guard_a = e.balancer.retain_load(&a_load, RouteLoadScope::Attempt).unwrap();
        e.balancer.settle(&a_load, None);

        let ratio_first = e.balancer.resolve(&e.root, &req(e.root.id(), "s-ratio", "s-ratio", "regular", &["a", "b"])).await.unwrap();
        assert_eq!(ratio_first.physical_provider, "a", "{strategy}: remaining_ratio_desc first prefers higher ratio despite in-flight");
        e.balancer.settle(&ratio_first, None);

        // Hot-reload to reverse key priority: in_flight_asc first now prefers b without a restart.
        reload_group(&e, Some(serde_json::json!({
            "members": ["a", "b"], "strategy": strategy,
            "preference": ["in_flight_asc", "remaining_ratio_desc"]
        })));
        let flight_first = e.balancer.resolve(&e.root, &req(e.root.id(), "s-flight", "s-flight", "regular", &["a", "b"])).await.unwrap();
        assert_eq!(flight_first.physical_provider, "b", "{strategy}: in_flight_asc first prefers lower in-flight despite ratio");
        e.balancer.settle(&flight_first, None);

        // All preference keys tie -> fall back to original strategy ranking before random tie.
        drop(guard_a); // release attempt load so original t1/load differences come from b's pending reservation below.
        e.usage.seed("a", Some(0.4), Vec::new(), u64::MAX);
        e.usage.seed("b", Some(0.4), Vec::new(), u64::MAX);
        reload_group(&e, Some(serde_json::json!({
            "members": ["a", "b"], "strategy": strategy,
            "preference": ["remaining_ratio_desc"]
        })));
        // b holds an unsettled reservation: t1(b)=1 and load(b)=1, while a has 0 for both.
        let b_res = e.balancer.resolve(&e.root, &req(e.root.id(), "b-pending", "b-pending", "regular", &["b"])).await.unwrap();
        assert_eq!(b_res.physical_provider, "b");
        let tie_sel = e.balancer.resolve(&e.root, &req(e.root.id(), "s-tie", "s-tie", "regular", &["a", "b"])).await.unwrap();
        assert_eq!(tie_sel.physical_provider, "a", "{strategy}: equal ratios fall through to original strategy ranking");
        e.balancer.settle(&tie_sel, None);
        e.balancer.settle(&b_res, None);
        assert!(e.usage.queried_ids().is_empty(), "all ratio evidence was fresh and reusable -> zero queries");
    }
}

// Spec: BAL-API-03, BAL-ACC-08 — preference ties break randomly among equal candidates.
#[tokio::test]
async fn bal_pref_random_tie_among_equal_preference_candidates() {
    let e = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.seed("a", Some(0.5), Vec::new(), u64::MAX);
    e.usage.seed("b", Some(0.5), Vec::new(), u64::MAX);
    let mut seen = HashSet::new();
    for i in 0..64 {
        let session = format!("rand-{i}");
        let agent = format!("rand-agent-{i}");
        let sel = e.balancer.resolve(&e.root, &req(e.root.id(), &session, &agent, "regular", &["a", "b"])).await.unwrap();
        seen.insert(sel.physical_provider.clone());
        e.balancer.settle(&sel, None);
    }
    assert_eq!(seen.len(), 2, "random tie-break must still select both equally preferred members");
}

// Spec: BAL-API-03, BAL-ACC-08 — remaining_ratio_desc per member, never bucket-aggregated, mapped physical model read.
#[tokio::test]
async fn bal_pref_remaining_ratio_is_per_member_and_uses_physical_model() {
    for strategy in ["cache_aware", "least_sessions"] {
        let e = env_with(serde_json::json!({
            "members": ["a", "a2", "b"], "strategy": strategy,
            "preference": ["remaining_ratio_desc"],
            "models": { "special": { "a": "phys-a", "a2": "phys-a2", "b": "phys-b" } }
        }), &[("a", Some("shared")), ("a2", Some("shared")), ("b", Some("other"))]);
        // Shared account bucket: averaging (0.9 + 0.0)/2 = 0.45 < b's 0.5, but per-member a (0.9) must win.
        e.usage.seed("a", Some(0.9), Vec::new(), u64::MAX);
        e.usage.seed("a2", Some(0.0), Vec::new(), u64::MAX);
        e.usage.seed("b", Some(0.5), Vec::new(), u64::MAX);
        for idx in 0..2 {
            let sel = e.balancer.resolve(&e.root, &req(e.root.id(), &format!("s{idx}"), &format!("ag{idx}"), "special", &["a", "a2", "b"])).await.unwrap();
            assert_eq!(sel.physical_provider, "a", "{strategy}: per-member min ratio wins over same-account lower-ratio sibling");
            assert_eq!(sel.physical_model, "phys-a");
            e.balancer.settle(&sel, None);
        }
        assert!(e.usage.queried_ids().is_empty());
        let reads = e.usage.evidence_reads.lock().unwrap();
        assert!(reads.iter().any(|(id, model, groups)| id == "a" && model == "phys-a" && groups.is_empty()), "evidence read for mapped physical model with empty model_groups");
        assert!(reads.iter().all(|(_, model, groups)| model != "special" && groups.is_empty()));
    }
}

// Spec: BAL-API-03, BAL-ACC-08 — unknown ratio strictly after known 0.0; unknown-vs-unknown tie falls through; identity-less never queried.
#[tokio::test]
async fn bal_pref_unknown_ratio_last_and_unknown_tie_fallthrough() {
    for strategy in ["cache_aware", "least_sessions"] {
        let e = env_with(serde_json::json!({
            "members": ["zero", "miss", "no-id"], "strategy": strategy,
            "preference": ["remaining_ratio_desc"]
        }), &[("zero", Some("iz")), ("miss", Some("im")), ("no-id", None)]);
        e.usage.seed("zero", Some(0.0), Vec::new(), u64::MAX);
        // miss query returns Ready but never caches usable evidence (stays unknown).
        e.usage.behavior("miss", QueryBehavior { status: UsageStatus::Ready, cache_ratio: None, ..QueryBehavior::default() });
        let sel = e.balancer.resolve(&e.root, &req(e.root.id(), "s1", "a1", "regular", &["zero", "miss", "no-id"])).await.unwrap();
        assert_eq!(sel.physical_provider, "zero", "{strategy}: known 0.0 must rank ahead of unknown ratios");
        e.balancer.settle(&sel, None);
        assert_eq!(e.usage.query_count_for("zero"), 0, "fresh known 0.0 evidence reused without query");
        assert_eq!(e.usage.query_count_for("miss"), 1);
        assert_eq!(e.usage.query_count_for("no-id"), 0, "identity-less member never queried");

        // Two unknowns (miss + no-id) tie on ratio -> fall back to original strategy ranking.
        // Give no-id worse original standing via an outstanding reservation or load so tie-break is deterministic.
        let e2 = env_with(serde_json::json!({
            "members": ["u1", "u2"], "strategy": "least_sessions", "preference": ["remaining_ratio_desc"]
        }), &[("u1", Some("iu1")), ("u2", Some("iu2"))]);
        // Use an unsettled b-style reservation-free load: commit u1 session via least_sessions candidates ["u1"]
        // (its setup wave queries u1 once; measure deltas from after setup).
        let u1_busy = bind(&e2, "u1-session", "u1-agent", "u1", 1).await;
        drop(u1_busy);
        let u1_base = e2.usage.query_count_for("u1");
        assert_eq!(e2.usage.query_count_for("u2"), 0);
        let pick = e2.balancer.resolve(&e2.root, &req(e2.root.id(), "u-probe", "u-probe", "regular", &["u1", "u2"])).await.unwrap();
        assert_eq!(pick.physical_provider, "u2", "unknown-vs-unknown tie falls through to original least_sessions session load");
        e2.balancer.settle(&pick, None);
        assert_eq!(e2.usage.query_count_for("u1") - u1_base, 1);
        assert_eq!(e2.usage.query_count_for("u2"), 1);
    }
}

// Spec: BAL-API-03, BAL-ACC-08 — in_flight_asc includes outstanding reservations and uses account buckets.
#[tokio::test]
async fn bal_pref_in_flight_asc_counts_reservations_and_buckets() {
    let e = env_with(serde_json::json!({
        "members": ["a", "a2", "b"], "strategy": "least_sessions", "preference": ["in_flight_asc"]
    }), &[("a", Some("shared-a")), ("a2", Some("shared-a")), ("b", Some("other-b"))]);
    // Give b higher distinct-session load (2 sessions committed on b) while a/a2 have 0.
    let b1 = bind(&e, "bs1", "ba1", "b", 1).await;
    let b2 = bind(&e, "bs2", "ba2", "b", 1).await;
    drop((b1, b2));
    // Outstanding unsettled reservation on a only -> account bucket (a, a2) t1 = 1, b bucket t1 = 0.
    let r_a = e.balancer.resolve(&e.root, &req(e.root.id(), "res-s", "res-agent", "regular", &["a"])).await.unwrap();
    assert_eq!(r_a.physical_provider, "a");

    for probe_session in ["p1", "p2"] {
        let pick = e.balancer.resolve(&e.root, &req(e.root.id(), probe_session, &format!("ag-{probe_session}"), "regular", &["a", "a2", "b"])).await.unwrap();
        assert_eq!(pick.physical_provider, "b", "in_flight_asc counts unsettled reservation across shared account bucket before session load");
        e.balancer.settle(&pick, None);
    }
    assert!(e.usage.queried_ids().is_empty(), "in_flight_asc without remaining_ratio_desc never queries usage");

    // Live Attempt guards also count and are not session load: move attempt guard onto b's account and keep b clean in a fresh env.
    let e2 = env_with(serde_json::json!({
        "members": ["a", "b"], "strategy": "least_sessions", "preference": ["in_flight_asc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    let a_sel = e2.balancer.resolve(&e2.root, &req(e2.root.id(), "la", "la", "regular", &["a"])).await.unwrap();
    let g = e2.balancer.retain_load(&a_sel, RouteLoadScope::Attempt).unwrap();
    e2.balancer.settle(&a_sel, None); // session load on a stays 0; attempt_load on a = 1.
    let pick2 = e2.balancer.resolve(&e2.root, &req(e2.root.id(), "probe", "probe", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(pick2.physical_provider, "b", "in_flight_asc counts live Attempt guards even when session load ties");
    e2.balancer.settle(&pick2, None);
    drop(g);
    e.balancer.settle(&r_a, None);
}

// Spec: BAL-API-03, BAL-ACC-08 — active_segments_asc compares account-bucket active segments before original strategy.
#[tokio::test]
async fn bal_pref_active_segments_asc_overrides_original_ranking() {
    let e = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["active_segments_asc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    // a: 1 active Segment guard on settled segment (reservation released -> t1(a)=0, active_segments(a)=1).
    let sa = bind(&e, "sa", "ga", "a", 1).await;
    let seg_guard = e.balancer.retain_load(&sa, RouteLoadScope::Segment).unwrap();
    // b: 1 outstanding reservation (t1(b)=1, active_segments(b)=0).
    let rb = e.balancer.resolve(&e.root, &req(e.root.id(), "sb", "gb", "regular", &["b"])).await.unwrap();
    assert_eq!(rb.physical_provider, "b");

    for (s, ag) in [("probe1", "pa1"), ("probe2", "pa2")] {
        let pick = e.balancer.resolve(&e.root, &req(e.root.id(), s, ag, "regular", &["a", "b"])).await.unwrap();
        assert_eq!(pick.physical_provider, "b", "active_segments_asc picks member with fewer active segments even though original cache_aware t1 prefers a");
        e.balancer.settle(&pick, None);
    }
    assert!(e.usage.queried_ids().is_empty());
    drop(seg_guard);
    e.balancer.settle(&rb, None);
}

// Spec: BAL-API-03, BAL-ACC-08 — sessions_asc per-member distinct session count before original strategy, unaffected by Attempt load.
#[tokio::test]
async fn bal_pref_sessions_asc_per_member_before_strategy_ranking() {
    let group = serde_json::json!({"members": ["a", "b"], "preference": ["sessions_asc"]});
    let e = env_with(group, &[("a", Some("ia")), ("b", Some("ib"))]);
    let a1 = bind(&e, "as1", "ag1", "a", 1).await;
    let a2 = bind(&e, "as2", "ag2", "a", 1).await;
    drop((a1, a2)); // two distinct sessions bound to a -> load(a) = 2, t1(a) = 0.
    let b1 = bind(&e, "bs1", "bg1", "b", 1).await;
    drop(b1); // one session on b -> load(b) = 1.
    // Attempt guard on b (settle None so no extra session binding) -> t1(b) = 1 while load(b) stays 1.
    let b4 = e.balancer.resolve(&e.root, &req(e.root.id(), "bs4", "bg4", "regular", &["b"])).await.unwrap();
    let guard_b = e.balancer.retain_load(&b4, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&b4, None);

    let pick = e.balancer.resolve(&e.root, &req(e.root.id(), "fresh-s", "fresh-a", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(pick.physical_provider, "b", "sessions_asc prefers fewer distinct sessions (1<2) before original t1 Attempt term (1>0)");
    e.balancer.settle(&pick, None);

    // Control: absent preference original cache_aware tuple prefers a (t1 0 < 1).
    reload_group(&e, Some(serde_json::json!({"members": ["a", "b"]})));
    let control = e.balancer.resolve(&e.root, &req(e.root.id(), "ctrl-s", "ctrl-a", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(control.physical_provider, "a", "control without preference confirms original t1 ranking differs");
    e.balancer.settle(&control, None);
    assert!(e.usage.queried_ids().is_empty());
    drop(guard_b);
}

// Spec: BAL-API-03, BAL-ACC-08 — parent_account_last penalizes parent's whole account bucket under both strategies.
#[tokio::test]
async fn bal_pref_parent_account_last_uses_account_bucket() {
    for strategy in ["cache_aware", "least_sessions"] {
        let e = env_with(serde_json::json!({
            "members": ["a", "a2", "b"], "strategy": strategy, "preference": ["parent_account_last"]
        }), &[("a", Some("acct-parent")), ("a2", Some("acct-parent")), ("b", Some("acct-other"))]);
        bind(&e, "fam", "parent", "a", 1).await;
        // Give b extra session load so original least_sessions would avoid b if parent_account_last were ignored.
        bind(&e, "b-s1", "b-a1", "b", 1).await;
        bind(&e, "b-s2", "b-a2", "b", 1).await;

        for (agent, candidates) in [("child1", &["a", "a2", "b"][..]), ("child2", &["a2", "b"][..])] {
            let mut child = req(e.root.id(), "fam", agent, "regular", candidates);
            child.parent_agent_id = Some(AgentId::new("parent"));
            let sel = e.balancer.resolve(&e.root, &child).await.unwrap();
            assert_eq!(sel.physical_provider, "b", "{strategy}: parent_account_last sorts non-parent account bucket first (a2 shares parent's account)");
            e.balancer.settle(&sel, None);
        }
        assert!(e.usage.queried_ids().is_empty());
    }
}

// Spec: BAL-API-03, BAL-ACC-08 — pin, sticky, session preference, shared reservation, intent and warm segment short-circuit with zero queries.
#[tokio::test]
async fn bal_pref_short_circuit_paths_skip_preference_and_queries() {
    // 1) Native pin: narrowed candidate b chosen despite missing ratio on b and high cached ratio on a.
    let e = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.seed("a", Some(0.99), Vec::new(), u64::MAX);
    let mut pin = req(e.root.id(), "pin-s", "pin-a", "regular", &["b"]);
    pin.native_pinned = true;
    let pinned = e.balancer.resolve(&e.root, &pin).await.unwrap();
    assert_eq!(pinned.physical_provider, "b");
    e.balancer.settle(&pinned, None);
    assert!(e.usage.queried_ids().is_empty(), "native pin never queries");

    // 2) cache_aware sticky segment bound on b; a has missing ratio (would query if ranking ran).
    let sticky_base = bind(&e, "s", "agent", "b", 1).await;
    drop(sticky_base);
    let before = e.usage.queried_ids().len();
    let sticky = e.balancer.resolve(&e.root, &req(e.root.id(), "s", "agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sticky.physical_provider, "b", "eligible sticky segment binding beats preference");
    e.balancer.settle(&sticky, None);
    assert_eq!(e.usage.queried_ids().len(), before, "sticky segment short-circuits before query wave");

    // 3) Rebalance provisional intent on a clean env (only one bound segment): intent desires b (missing ratio) -> intent wins, zero queries.
    let ei = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    let base_a = bind(&ei, "intent-s", "intent-agent", "a", 1).await;
    drop(base_a);
    let outcome = ei.balancer.rebalance(&ei.root, Some("group")).await.unwrap();
    assert_eq!((outcome.moved, outcome.pending, outcome.unchanged), (0, 1, 0));
    let q_before = ei.usage.queried_ids().len();
    let prov = ei.balancer.resolve(&ei.root, &req(ei.root.id(), "intent-s", "intent-agent", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(prov.physical_provider, "b", "eligible queued intent guides provisional selection before preference");
    assert_eq!(ei.usage.queried_ids().len(), q_before, "provisional intent short-circuit issues zero preference queries");
    ei.balancer.settle(&prov, None);

    // 4) least_sessions session preference + shared outstanding reservation.
    let ls = env_with(serde_json::json!({
        "members": ["a", "b"], "strategy": "least_sessions", "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    ls.usage.seed("b", Some(0.5), Vec::new(), u64::MAX); // b cached so initial b-only reservation issues no query.
    let mut pref_req = req(ls.root.id(), "ls-s", "ls-a1", "regular", &["a", "b"]);
    pref_req.preferences.push(RoutePreference { group: "group".into(), model: None, member: "b".into() });
    let by_pref = ls.balancer.resolve(&ls.root, &pref_req).await.unwrap();
    assert_eq!(by_pref.physical_provider, "b", "least_sessions preferred session binding wins over preference");
    ls.balancer.settle(&by_pref, None);
    assert!(ls.usage.queried_ids().is_empty(), "session preference short-circuit issues zero queries even with a missing ratio on a");

    // Fresh session with shared outstanding reservation on b (a has missing ratio and higher hypothetical ratio).
    let first_child = ls.balancer.resolve(&ls.root, &req(ls.root.id(), "fam-ls", "child1", "regular", &["b"])).await.unwrap();
    assert!(ls.usage.queried_ids().is_empty());
    let second_child = ls.balancer.resolve(&ls.root, &req(ls.root.id(), "fam-ls", "child2", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(second_child.physical_provider, "b", "shareable outstanding same-key reservation wins over preference ranking");
    assert!(ls.usage.queried_ids().is_empty(), "shared reservation short-circuit issues zero queries");
    ls.balancer.settle(&first_child, None);
    ls.balancer.settle(&second_child, None);

    // 5) Warm cross-strategy segment binding survives least_sessions reload and skips preference/queries.
    let warm = env_with(serde_json::json!({
        "members": ["a", "b"], "strategy": "cache_aware"
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    warm.usage.seed("b", Some(0.95), Vec::new(), u64::MAX);
    bind(&warm, "warm-s", "warm-agent", "a", 1).await;
    reload_group(&warm, Some(serde_json::json!({
        "members": ["a", "b"], "strategy": "least_sessions", "preference": ["remaining_ratio_desc"]
    })));
    let calls_before_warm = warm.usage.queried_ids().len();
    let warm_sel = warm.balancer.resolve(&warm.root, &req(warm.root.id(), "warm-s", "warm-agent", "regular", &["a", "b"])).await.unwrap();
    assert!(warm_sel.segment_scoped && warm_sel.physical_provider == "a");
    assert_eq!(warm.usage.queried_ids().len(), calls_before_warm, "warm remembered segment skips preference ranking and query wave");
    warm.balancer.settle(&warm_sel, None);
}

// Spec: BAL-API-03, BAL-ACC-08 — one concurrent foreground query wave per new selection for exactly the missing-ratio eligible candidates.
#[tokio::test]
async fn bal_pref_single_concurrent_wave_queries_only_missing_applicable_ratios() {
    let e = env_with(serde_json::json!({
        "members": ["a", "b", "c", "d", "e", "f"],
        "preference": ["remaining_ratio_desc"],
        "models": { "special": { "a": "ma", "b": "mb", "c": "mc", "d": "md", "e": "me", "f": "mf" } }
    }), &[("a", Some("ia")), ("b", Some("ib")), ("c", None), ("d", Some("id")), ("e", Some("ie")), ("f", Some("if"))]);
    e.usage.behavior("a", zero_behavior_ratio(0.8));
    e.usage.seed("b", Some(0.0), Vec::new(), u64::MAX); // valid known zero ratio -> never queried
    // c: identity-less -> never queried, unknown last.
    e.usage.seed("d", None, Vec::new(), u64::MAX); // fresh Ready report with ratio-less limit -> queried with refresh=true
    e.usage.behavior("d", zero_behavior_ratio(0.6));
    // e: excluded by request -> never queried.
    e.usage.behavior("e", zero_behavior_ratio(0.99));
    // f: expired cached evidence -> stale for routing, so missing -> queried.
    e.usage.seed("f", Some(0.99), Vec::new(), 1);
    e.usage.behavior("f", zero_behavior_ratio(0.7));
    e.usage.delay_ms.store(40, Ordering::SeqCst);

    let mut request = req(e.root.id(), "wave-s", "wave-agent", "special", &["a", "b", "c", "d", "e", "f"]);
    request.excluded_members = vec!["e".into()];
    let sel = e.balancer.resolve(&e.root, &request).await.unwrap();
    assert_eq!(sel.physical_provider, "a", "post-query fresh ratios rank a(0.8) above f(0.7), d(0.6), b(0.0), c(unknown)");
    e.balancer.settle(&sel, None);

    let mut queried = e.usage.queried_ids();
    queried.sort();
    assert_eq!(queried, vec!["a", "d", "f"], "exactly the missing/stale/ratio-less identity-having candidates are queried once each");
    assert!(e.usage.query_calls.lock().unwrap().iter().all(|(_, refresh)| *refresh), "all wave queries pass refresh = true");
    assert_eq!(e.usage.max_in_flight.load(Ordering::SeqCst), 3, "per-member queries are polled concurrently to completion in the current task");
    let reads = e.usage.evidence_reads.lock().unwrap();
    assert!(reads.iter().any(|(id, model, groups)| id == "a" && model == "ma" && groups.is_empty()), "evidence sampled with mapped physical model and empty model_groups");
    assert!(reads.iter().all(|(_, model, groups)| model != "special" && groups.is_empty()));
}

// Spec: BAL-API-03, BAL-ACC-08 — router state lock is released while queries are pending; concurrent routing readers progress.
#[tokio::test]
async fn bal_pref_no_router_lock_held_across_query_await() {
    let e = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.behavior("a", zero_behavior_ratio(0.95));
    e.usage.seed("b", Some(0.5), Vec::new(), u64::MAX);
    let gate = e.usage.set_gate(&["a"]);

    let lock_req = req(e.root.id(), "lock-s", "lock-a", "regular", &["a", "b"]);
    let main = e.balancer.resolve(&e.root, &lock_req);
    let concurrent_reader = async {
        while !e.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        tokio::time::sleep(Duration::from_millis(5)).await;
        // A concurrent resolve (locks router state) and admin show (locks router state) must finish before gate opens.
        let mut pinned = req(e.root.id(), "other-s", "other-a", "regular", &["b"]);
        pinned.native_pinned = true;
        let other = e.balancer.resolve(&e.root, &pinned).await.expect("concurrent resolve progresses while wave awaits");
        e.balancer.settle(&other, None);
        let _shown = e.balancer.show(&e.root, Some("group"), None).await.unwrap();
        gate.add_permits(1);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        let (r, u) = tokio::join!(main, concurrent_reader);
        (r, u)
    }).await.expect("state lock must not be held across query .await (deadlock timeout)");
    let sel = result.unwrap();
    assert_eq!(sel.physical_provider, "a");
    e.balancer.settle(&sel, None);
}

// Spec: BAL-API-03, BAL-ACC-08 — cancellation propagates without reservations/bindings; scope cancellation honored.
#[tokio::test]
async fn bal_pref_cancellation_propagates_without_state_writes() {
    // Case A: child query returns CoreError::Cancelled.
    let e = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.behavior("a", QueryBehavior { cancel_error: true, ..QueryBehavior::default() });
    e.usage.behavior("b", zero_behavior_ratio(0.5));
    let err = e.balancer.resolve(&e.root, &req(e.root.id(), "cs", "ca", "regular", &["a", "b"])).await.unwrap_err();
    assert!(matches!(err, CoreError::Cancelled), "CoreError::Cancelled propagated, got {err:?}");
    assert!(!e.balancer.segment_preference(&SessionId::new("cs"), "group", e.root.id(), "a"));
    assert!(!e.balancer.segment_preference(&SessionId::new("cs"), "group", e.root.id(), "b"));
    assert!(member_session_counts(&e).await.values().all(|count| *count == 0), "cancelled wave leaves zero outstanding reservations");

    // Case B: query cancels scope.cancellation() (returns Ok) -> wave aborts with Cancelled and no state mutation.
    let e2 = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e2.usage.behavior("a", QueryBehavior { cancel_scope: true, ..QueryBehavior::default() });
    let err2 = e2.balancer.resolve(&e2.root, &req(e2.root.id(), "cs2", "ca2", "regular", &["a", "b"])).await.unwrap_err();
    assert!(matches!(err2, CoreError::Cancelled), "cancelled scope.cancellation() propagates Cancelled, got {err2:?}");
    assert!(member_session_counts(&e2).await.values().all(|count| *count == 0));
    assert!(!e2.balancer.segment_preference(&SessionId::new("cs2"), "group", e2.root.id(), "b"));
}

// Spec: BAL-API-03, BAL-ACC-08 — dropping resolve mid-query drops child queries in place (zero detached background tasks).
#[tokio::test]
async fn bal_pref_dropping_resolve_cancels_in_flight_queries_without_residue() {
    let e = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.never_complete.store(true, Ordering::SeqCst);
    let drop_req = req(e.root.id(), "drop-s", "drop-a", "regular", &["a", "b"]);
    let fut = e.balancer.resolve(&e.root, &drop_req);
    assert!(tokio::time::timeout(Duration::from_millis(50), fut).await.is_err(), "query wave waits for pending adapters and times out when caller times out");
    assert_eq!(e.usage.dropped_queries.load(Ordering::SeqCst), 2, "both child query futures dropped in place when resolve future is dropped (no spawned tasks)");
    assert_eq!(e.usage.in_flight.load(Ordering::SeqCst), 0);
    assert!(member_session_counts(&e).await.values().all(|count| *count == 0));
    assert!(!e.balancer.segment_preference(&SessionId::new("drop-s"), "group", e.root.id(), "a"));
}

// Spec: BAL-API-03, BAL-ACC-08 — non-cancellation errors, Failed/Stale/Unsupported reports and zero-TTL stay unknown-last without retry loops.
#[tokio::test]
async fn bal_pref_nonfatal_query_outcomes_unknown_last_without_retry() {
    for status in [UsageStatus::Failed, UsageStatus::Stale, UsageStatus::Unsupported] {
        let e = env_with(serde_json::json!({
            "members": ["a", "b", "z"], "preference": ["remaining_ratio_desc"]
        }), &[("a", Some("ia")), ("b", Some("ib")), ("z", Some("iz"))]);
        e.usage.behavior("a", QueryBehavior { error: Some("adapter quota endpoint unavailable".into()), ..QueryBehavior::default() });
        // a returns non-cancel error; b returns Ok snapshot with non-Ready status and caches nothing (zero-TTL-like absence).
        e.usage.behavior("b", QueryBehavior { status, cache_ratio: None, ..QueryBehavior::default() });
        e.usage.seed("z", Some(0.0), Vec::new(), u64::MAX); // known 0.0 beats unknown
        let sel = e.balancer.resolve(&e.root, &req(e.root.id(), "nf-s", "nf-a", "regular", &["a", "b", "z"])).await.unwrap();
        assert_eq!(sel.physical_provider, "z", "error/non-ready/zero-TTL members stay unknown-last below known 0.0");
        e.balancer.settle(&sel, None);
        assert_eq!(e.usage.query_count_for("a"), 1, "failed member queried once with no retry loop");
        assert_eq!(e.usage.query_count_for("b"), 1, "non-cached member queried once with no polling loop");
        assert_eq!(e.usage.query_count_for("z"), 0);
    }

    // Zero-TTL-style: query succeeds with Ready snapshot carrying ratio, but evidence() still yields nothing afterwards.
    let e2 = env_with(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e2.usage.behavior("a", QueryBehavior {
        report_limits: vec![usage_limit("requests", Some(99.0), Some(0.99))],
        cache_ratio: None, ..QueryBehavior::default()
    });
    e2.usage.seed("b", Some(0.2), Vec::new(), u64::MAX);
    let sel2 = e2.balancer.resolve(&e2.root, &req(e2.root.id(), "ttl-s", "ttl-a", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sel2.physical_provider, "b", "member whose query is not cached into evidence ranks unknown-last without retry");
    e2.balancer.settle(&sel2, None);
    assert_eq!(e2.usage.query_count_for("a"), 1);
}

// Helper for single gated `a` wave tests: b has fresh cached ratio 0.5, a queries to fresh 0.95.
fn gated_ab(group_extra: serde_json::Value) -> Env {
    let mut group = serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    });
    for (k, v) in group_extra.as_object().unwrap() {
        group[k.as_str()] = v.clone();
    }
    let e = env_with(group, &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.behavior("a", zero_behavior_ratio(0.95));
    e.usage.seed("b", Some(0.5), Vec::new(), u64::MAX);
    e
}

// Spec: BAL-API-03, BAL-ACC-08 — post-await revalidation respects cooldowns and fresh-evidence failover.usage exclusions.
#[tokio::test]
async fn bal_pref_post_await_revalidates_cooldown_and_quota_exclusion() {
    // 1) Cooldown landing during query await filters a even though a's post-query ratio (0.95) beats b (0.5).
    let e = gated_ab(serde_json::json!({}));
    let mut pin = req(e.root.id(), "pin-s", "pin-a", "regular", &["a"]);
    pin.native_pinned = true;
    let a_pin = e.balancer.resolve(&e.root, &pin).await.unwrap();
    let gate = e.usage.set_gate(&["a"]);
    let cd_req = req(e.root.id(), "cd-s", "cd-agent", "regular", &["a", "b"]);
    let main = e.balancer.resolve(&e.root, &cd_req);
    let side = async {
        while !e.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        assert_eq!(e.balancer.feedback(&a_pin, &ProviderFailure::Http { status: 429, retry_after: None }, Some("ia")), RouteFeedback::Failover);
        gate.add_permits(1);
    };
    let res = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main, side); r }).await.expect("no lock across await").unwrap();
    assert_eq!(res.physical_provider, "b", "cooldown started during query wave is respected before post-await reservation");
    e.balancer.settle(&res, None);
    e.balancer.settle(&a_pin, None);

    // 2) Fresh evidence fetched by the wave newly triggers failover.usage remaining_below threshold -> exclude a.
    let q = gated_ab(serde_json::json!({
        "failover": { "usage": [{ "limit": "requests", "remaining_below": 10.0 }] }
    }));
    q.usage.behavior("a", QueryBehavior {
        cache_ratio: Some(Some(0.95)),
        cache_limits: vec![usage_limit("requests", Some(2.0), Some(0.98))],
        ..QueryBehavior::default()
    });
    let gate_q = q.usage.set_gate(&["a"]);
    let quota_req = req(q.root.id(), "quota-s", "quota-a", "regular", &["a", "b"]);
    let main_q = q.balancer.resolve(&q.root, &quota_req);
    let side_q = async {
        while !q.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        gate_q.add_permits(1);
    };
    let res_q = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main_q, side_q); r }).await.expect("no lock across await").unwrap();
    assert_eq!(res_q.physical_provider, "b", "fresh quota evidence fetched by the wave can newly exclude a candidate via failover.usage");
    q.balancer.settle(&res_q, None);
}

// Spec: BAL-API-03, BAL-ACC-05, BAL-ACC-08 — credential identity rotation and disabled member during query are respected post-await.
#[tokio::test]
async fn bal_pref_post_await_identity_rotation_and_membership_change() {
    // 1) Rotate a's credential during the query: evidence fetched for old identity fails evidence_current -> unknown-last.
    let e = gated_ab(serde_json::json!({}));
    let gate = e.usage.set_gate(&["a"]);
    let rot_req = req(e.root.id(), "rot-s", "rot-a", "regular", &["a", "b"]);
    let main = e.balancer.resolve(&e.root, &rot_req);
    let side = async {
        while !e.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        *e.providers[0].identity.lock().unwrap() = Some("ia-rotated".into());
        gate.add_permits(1);
    };
    let res = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main, side); r }).await.expect("no lock across await").unwrap();
    assert_eq!(res.physical_provider, "b", "rotated credential invalidates old-identity ratio evidence so a ranks unknown-last");
    e.balancer.settle(&res, None);

    // 2) Member a removed from enabled registry handles during query await -> excluded from post-await candidates.
    let e2 = gated_ab(serde_json::json!({}));
    let gate2 = e2.usage.set_gate(&["a"]);
    let mem_req = req(e2.root.id(), "mem-s", "mem-a", "regular", &["a", "b"]);
    let main2 = e2.balancer.resolve(&e2.root, &mem_req);
    let b_only: Vec<Arc<dyn LlmProvider>> = vec![e2.providers[1].clone() as Arc<dyn LlmProvider>];
    let side2 = async {
        while !e2.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        e2.owner.replace_all(e2.registry.generation(), b_only).unwrap();
        gate2.add_permits(1);
    };
    let res2 = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main2, side2); r }).await.expect("no lock across await").unwrap();
    assert_eq!(res2.physical_provider, "b", "member disabled during query is not selected after wave");
    e2.balancer.settle(&res2, None);
}

// Spec: BAL-API-03, BAL-ACC-08 — concurrent settle creating sticky affinity or shareable reservation lands during query await.
#[tokio::test]
async fn bal_pref_post_await_rechecks_sticky_and_shared_reservation() {
    // 1) cache_aware: another dispatch settles segment binding to b during a's query -> post-await sticky b beats ratio ranking a.
    let e = gated_ab(serde_json::json!({}));
    let gate = e.usage.set_gate(&["a"]);
    let stick_req = req(e.root.id(), "stick-s", "stick-agent", "regular", &["a", "b"]);
    let main = e.balancer.resolve(&e.root, &stick_req);
    let side = async {
        while !e.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        let other = e.balancer.resolve(&e.root, &req(e.root.id(), "stick-s", "stick-agent", "regular", &["b"])).await.unwrap();
        assert_eq!(other.physical_provider, "b");
        e.balancer.settle(&other, Some(7));
        gate.add_permits(1);
    };
    let res = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main, side); r }).await.expect("no lock across await").unwrap();
    assert_eq!(res.physical_provider, "b", "sticky binding committed during query await wins on re-check");
    e.balancer.settle(&res, Some(8));
    assert!(e.balancer.segment_preference(&SessionId::new("stick-s"), "group", e.root.id(), "b"));

    // 2) least_sessions: shareable outstanding reservation on b created during a's query -> main reuses b.
    let ls = gated_ab(serde_json::json!({ "strategy": "least_sessions" }));
    let gate_ls = ls.usage.set_gate(&["a"]);
    let sh_req = req(ls.root.id(), "sh-s", "sh-main", "regular", &["a", "b"]);
    let main_ls = ls.balancer.resolve(&ls.root, &sh_req);
    let side_ls = async {
        while !ls.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        let helper = ls.balancer.resolve(&ls.root, &req(ls.root.id(), "sh-s", "sh-helper", "regular", &["b"])).await.unwrap();
        assert_eq!(helper.physical_provider, "b");
        gate_ls.add_permits(1);
        helper
    };
    let (res_ls, helper) = tokio::time::timeout(Duration::from_secs(2), async { let (r, h) = tokio::join!(main_ls, side_ls); (r, h) }).await.expect("no lock across await");
    let res_ls = res_ls.unwrap();
    assert_eq!(res_ls.physical_provider, "b", "least_sessions outstanding same-key reservation landing during query is reused post-await");
    ls.balancer.settle(&res_ls, None);
    ls.balancer.settle(&helper, None);
}

// Spec: BAL-API-03, BAL-ACC-08 — group_gen change / removal-recreation and superseded session incarnation fail without state writes.
#[tokio::test]
async fn bal_pref_post_await_stale_generation_and_incarnation_fail_cleanly() {
    // 1) Group removed and recreated during query -> group_gen rotated -> existing unavailable error, zero reservation/binding.
    let e = gated_ab(serde_json::json!({}));
    let group_cfg = serde_json::json!({ "members": ["a", "b"], "preference": ["remaining_ratio_desc"] });
    let gate = e.usage.set_gate(&["a"]);
    let gen_req = req(e.root.id(), "gen-s", "gen-agent", "regular", &["a", "b"]);
    let main = e.balancer.resolve(&e.root, &gen_req);
    let side = async {
        while !e.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        reload_group(&e, None);
        // Group-missing resolve runs sync_groups -> removes group_epochs while the group is absent.
        assert!(e.balancer.resolve(&e.root, &req(e.root.id(), "probe-removed", "probe-removed", "regular", &["a"])).await.is_err());
        reload_group(&e, Some(group_cfg));
        gate.add_permits(1);
    };
    let res = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main, side); r }).await.expect("no lock across await");
    assert!(res.is_err(), "group removal/recreation during query wave must fail selection rather than reserve under stale group_gen");
    assert!(member_session_counts(&e).await.values().all(|count| *count == 0), "stale-generation failure leaves zero reservations");
    assert!(!e.balancer.segment_preference(&SessionId::new("gen-s"), "group", e.root.id(), "a"));
    assert!(!e.balancer.segment_preference(&SessionId::new("gen-s"), "group", e.root.id(), "b"));

    // 2) Session incarnation superseded during query -> stale-incarnation request fails with zero bindings.
    let e2 = gated_ab(serde_json::json!({}));
    let gate2 = e2.usage.set_gate(&["a"]);
    let inc1 = e2.root.id();
    let other_root = Scope::new_root(ConfigDocument::new());
    let mut inc2 = other_root.id();
    while inc2.raw() <= inc1.raw() {
        inc2 = Scope::new_root(ConfigDocument::new()).id();
    }
    let inc_req = req(inc1, "inc-s", "inc-agent", "regular", &["a", "b"]);
    let main2 = e2.balancer.resolve(&e2.root, &inc_req);
    let side2 = async {
        while !e2.usage.was_queried("a") { tokio::time::sleep(Duration::from_millis(2)).await; }
        let newer = e2.balancer.resolve(&e2.root, &req(inc2, "inc-s", "inc-agent-2", "regular", &["b"])).await.unwrap();
        e2.balancer.settle(&newer, None);
        gate2.add_permits(1);
    };
    let res2 = tokio::time::timeout(Duration::from_secs(2), async { let (r, ()) = tokio::join!(main2, side2); r }).await.expect("no lock across await");
    assert!(res2.is_err(), "superseded session_incarnation must fail post-await revalidation");
    assert!(!e2.balancer.segment_preference(&SessionId::new("inc-s"), "group", inc1, "a"));
    assert!(!e2.balancer.segment_preference(&SessionId::new("inc-s"), "group", inc1, "b"));
}

// Spec: BAL-API-01, BAL-ACC-08 — warm no-restart preference hot reload on subsequent new selections; existing affinity retained.
#[tokio::test]
async fn bal_pref_warm_hot_reload_on_subsequent_new_selections() {
    // Start without preference: control fresh selection avoids Attempt-loaded a -> b.
    let e = env_with(serde_json::json!({ "members": ["a", "b"] }), &[("a", Some("ia")), ("b", Some("ib"))]);
    e.usage.seed("a", Some(0.9), Vec::new(), u64::MAX);
    e.usage.seed("b", Some(0.2), Vec::new(), u64::MAX);
    let load_a = e.balancer.resolve(&e.root, &req(e.root.id(), "load", "load", "regular", &["a"])).await.unwrap();
    let guard_a = e.balancer.retain_load(&load_a, RouteLoadScope::Attempt).unwrap();
    e.balancer.settle(&load_a, None);
    assert!(e.usage.queried_ids().is_empty());

    // Add preference remaining_ratio_desc: new session picks higher-ratio a immediately despite attempt load on a.
    reload_group(&e, Some(serde_json::json!({
        "members": ["a", "b"], "preference": ["remaining_ratio_desc"]
    })));
    let sel_a = e.balancer.resolve(&e.root, &req(e.root.id(), "new-1", "new-1", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sel_a.physical_provider, "a", "newly added preference applies to subsequent new selections without restart");
    e.balancer.settle(&sel_a, None);

    // Remove preference again -> subsequent new selections return to original strategy tuple.
    reload_group(&e, Some(serde_json::json!({ "members": ["a", "b"] })));
    let sel_b = e.balancer.resolve(&e.root, &req(e.root.id(), "new-2", "new-2", "regular", &["a", "b"])).await.unwrap();
    assert_eq!(sel_b.physical_provider, "b", "removing preference restores original cache_aware load ranking on fresh segments");
    e.balancer.settle(&sel_b, None);
    assert!(e.usage.queried_ids().is_empty(), "fresh cached ratios mean no wave queries ran throughout reload test");
    drop(guard_a);
}
