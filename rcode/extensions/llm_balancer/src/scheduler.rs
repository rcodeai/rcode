//! Session-affine virtual provider routing.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rcode_core::{ConfigStore, CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{BalanceHealth, BalanceMember, InvocationRetryPolicy, LlmProvider, ModelCatalogSnapshot, ProviderFailure, ProviderModelCatalog, ProviderRegistry, ProviderRouter, RouteFeedback, RouteOutcome, RoutePreference, RoutePreferenceMove, RouteRequest, RouteSelection, SessionId};

use crate::{catalog, config::{self, Group}};

type Key = (SessionId, String, Option<String>);
struct Reservation { key: Key, member: String, logical_model: String }
struct Cooldown { provider: Arc<dyn LlmProvider>, identity: Option<String>, group: String, model: String, until: u64 }
#[derive(Default)]
struct State {
    allocations: HashMap<Key, String>,
    reservations: HashMap<u64, Reservation>,
    committed: HashMap<Key, u64>,
    primary_models: HashMap<(SessionId, String), String>,
    plans: HashMap<Key, (ScopeId, u64, u64, Option<RoutePreference>, RoutePreference)>,
    cooldowns: Vec<Cooldown>,
    next: u64,
    sealed: bool,
    ingress_stopped: bool,
    admins: usize,
}

pub(crate) struct Balancer {
    store: ConfigStore,
    registry: Weak<ProviderRegistry>,
    state: Mutex<State>,
    drained: tokio::sync::Notify,
}

pub(crate) struct AdminGuard<'a>(&'a Balancer);
impl Drop for AdminGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.admins -= 1;
        if state.admins == 0 { self.0.drained.notify_one(); }
    }
}

fn now_ms() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis().min(u64::MAX as u128) as u64 }
fn unavailable() -> CoreError { CoreError::Config("no eligible provider in balance group".into()) }
fn activation(provider: &Arc<dyn LlmProvider>) -> String { format!("{:p}", Arc::as_ptr(provider)) }
fn retry(group: &Group) -> InvocationRetryPolicy {
    InvocationRetryPolicy { http_status: group.failover.http_status.clone(), network_error: group.failover.network_error, timeout: group.failover.timeout }
}
fn load(state: &State, group: &str, member: &str) -> usize {
    let mut sessions = HashSet::new();
    for ((session, g, _), m) in &state.allocations { if g == group && m == member { sessions.insert(session); } }
    for reservation in state.reservations.values() { if reservation.key.1 == group && reservation.member == member { sessions.insert(&reservation.key.0); } }
    sessions.len()
}
impl Balancer {
    pub(crate) fn new(store: ConfigStore, registry: Weak<ProviderRegistry>) -> Self { Self { store, registry, state: Mutex::new(State::default()), drained: tokio::sync::Notify::new() } }
    pub(crate) fn group_configs(&self) -> BTreeMap<String, Group> { config::parse(&self.store.current()).map(|c| c.providers).unwrap_or_default() }
    fn members(&self, group: &Group) -> Vec<(String, Arc<dyn LlmProvider>)> {
        self.registry.upgrade().map(|registry| registry.enabled_providers().into_iter().filter(|(id, _)| config::contains(group, id)).collect()).unwrap_or_default()
    }
    fn quota(&self, group: &Group, provider: &Arc<dyn LlmProvider>, model: &str) -> (bool, Option<f64>) {
        let Some(service) = self.registry.upgrade().and_then(|registry| registry.usage()) else { return (false, None); };
        let Some(evidence) = service.evidence(provider, model, &[]) else { return (false, None); };
        if evidence.expires_at_ms <= now_ms() || !service.evidence_current(&evidence) { return (false, None); }
        let excluded = evidence.limits.iter().any(|limit| group.failover.usage.iter().any(|rule| {
            config::matches(&rule.limit, &limit.id) && (rule.remaining_ratio_below.zip(limit.remaining_ratio).is_some_and(|(threshold, value)| value < threshold) || rule.remaining_below.zip(limit.remaining).is_some_and(|(threshold, value)| value < threshold))
        }));
        (excluded, evidence.remaining_ratio)
    }
    fn cooling(state: &State, group: &str, model: Option<&str>, provider: &Arc<dyn LlmProvider>) -> Option<u64> {
        let identity = provider.usage_identity(); let now = now_ms();
        state.cooldowns.iter().filter(|c| c.group == group && model.map_or(true, |m| c.model == m) && Arc::ptr_eq(&c.provider, provider) && c.identity == identity && c.until > now).map(|c| c.until).max()
    }
    pub(crate) fn eligible_members(&self, id: &str, model: Option<&str>) -> Vec<String> {
        let Some(group) = self.group_configs().remove(id) else { return Vec::new(); };
        let candidates: Vec<_> = self.members(&group).into_iter().filter_map(|(member, provider)| {
            let physical = match model { Some(m) => config::model(&group, m, &member).ok().flatten()?, None => "" };
            if self.quota(&group, &provider, physical).0 { None } else { Some((member, provider)) }
        }).collect();
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        candidates.into_iter().filter_map(|(member, provider)| {
            if Self::cooling(&state, id, model, &provider).is_some() { None } else { Some(member) }
        }).collect()
    }
    pub(crate) fn member_snapshot(&self, id: &str) -> Vec<BalanceMember> {
        let Some(group) = self.group_configs().remove(id) else { return Vec::new(); };
        let members: Vec<_> = self.members(&group).into_iter().map(|(member, provider)| {
            let quota = self.quota(&group, &provider, "");
            (member, provider, quota)
        }).collect();
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        members.into_iter().map(|(member, provider, (excluded, remaining_ratio))| {
            let cooldown = Self::cooling(&state, id, None, &provider);
            BalanceMember { session_count: load(&state, id, &member) as u64, id: member, health: if cooldown.is_some() { BalanceHealth::Cooldown } else if excluded { BalanceHealth::QuotaExcluded } else { BalanceHealth::Healthy }, cooldown_until_ms: cooldown, remaining_ratio }
        }).collect()
    }
    pub(crate) fn session_closed_index(&self, session: &SessionId, _incarnation: ScopeId) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.allocations.retain(|key, _| &key.0 != session);
        state.committed.retain(|key, _| &key.0 != session);
        state.reservations.retain(|_, reservation| &reservation.key.0 != session);
        state.primary_models.retain(|key, _| &key.0 != session);
        state.plans.retain(|key, _| &key.0 != session);
    }
    pub(crate) fn primary_model(&self, session: &SessionId, group: &str) -> Option<String> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner).primary_models.get(&(session.clone(), group.to_owned())).cloned()
    }
    pub(crate) fn has_allocation(&self, session: &SessionId, preference: &RoutePreference) -> bool {
        let key = (session.clone(), preference.group.clone(), preference.model.clone());
        self.state.lock().unwrap_or_else(PoisonError::into_inner).allocations.get(&key) == Some(&preference.member)
    }
    pub(crate) fn planner_snapshot(&self) -> Vec<(SessionId, String, String, Option<String>, bool)> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.allocations.iter()
            .map(|((session, group, model), member)| (session.clone(), group.clone(), member.clone(), model.clone(), false))
            .chain(state.reservations.values().map(|reservation| {
                (reservation.key.0.clone(), reservation.key.1.clone(), reservation.member.clone(), reservation.key.2.clone(), true)
            }))
            .collect()
    }
    pub(crate) fn register_admin_move(&self, proposal: &RoutePreferenceMove) {
        let p = &proposal.replacement;
        let key = (proposal.session_id.clone(), p.group.clone(), p.model.clone());
        self.state.lock().unwrap_or_else(PoisonError::into_inner).plans.insert(key, (proposal.incarnation, proposal.revision, proposal.generation, proposal.expected.clone(), p.clone()));
    }
    pub(crate) fn unregister_admin_move(&self, proposal: &RoutePreferenceMove) {
        let p = &proposal.replacement;
        let key = (proposal.session_id.clone(), p.group.clone(), p.model.clone());
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.plans.get(&key).is_some_and(|plan| plan.0 == proposal.incarnation && plan.1 == proposal.revision && plan.2 == proposal.generation && plan.3 == proposal.expected && plan.4 == *p) {
            state.plans.remove(&key);
        }
    }
    pub(crate) fn validate_admin_move(&self, proposal: &RoutePreferenceMove) -> bool {
        let p = &proposal.replacement;
        let key = (proposal.session_id.clone(), p.group.clone(), p.model.clone());
        let Some(registry) = self.registry.upgrade() else { return false; };
        let generation = registry.generation();
        let valid = {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let allocation_matches = match &proposal.expected {
                Some(expected) => expected.group == p.group && expected.model == p.model && state.allocations.get(&key) == Some(&expected.member),
                None => !state.allocations.contains_key(&key),
            };
            allocation_matches && proposal.generation == generation && state.plans.get(&key).is_some_and(|plan| plan.0 == proposal.incarnation && plan.1 == proposal.revision && plan.2 == generation && plan.3 == proposal.expected && plan.4 == *p)
        };
        let primary = self.primary_model(&proposal.session_id, &p.group);
        valid && self.eligible_members(&p.group, p.model.as_deref().or(primary.as_deref())).contains(&p.member)
    }
    pub(crate) fn apply_admin_move(&self, proposal: &RoutePreferenceMove, revision: u64) -> bool {
        let p = &proposal.replacement;
        let key = (proposal.session_id.clone(), p.group.clone(), p.model.clone());
        let Some(registry) = self.registry.upgrade() else { return false; };
        let Some(group) = self.group_configs().remove(&p.group) else { return false; };
        if !config::contains(&group, &p.member) { return false; }
        let Some(admission) = registry.capture_owners(&p.member, &p.member) else { return false; };
        let Some(provider) = registry.admit(&admission) else { return false; };
        let primary = self.primary_model(&proposal.session_id, &p.group);
        let Some(logical_model) = p.model.as_deref().or(primary.as_deref()) else { return false; };
        let Some(model) = config::model(&group, logical_model, &p.member).ok().flatten() else { return false; };
        if self.quota(&group, &provider, model).0 { return false; }
        registry.with_generation_admission(proposal.generation, &admission, || {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let expected_matches = match &proposal.expected {
                Some(expected) => expected.group == p.group && expected.model == p.model && state.allocations.get(&key) == Some(&expected.member),
                None => !state.allocations.contains_key(&key),
            };
            let plan_matches = state.plans.get(&key).is_some_and(|plan| plan.0 == proposal.incarnation && plan.1 == proposal.revision && plan.2 == proposal.generation && plan.3 == proposal.expected && plan.4 == *p);
            let primary_matches = p.model.is_some() || state.primary_models.get(&(proposal.session_id.clone(), p.group.clone())) == primary.as_ref();
            if !expected_matches || !plan_matches || !primary_matches || state.committed.get(&key).is_some_and(|version| revision <= *version) || Self::cooling(&state, &p.group, Some(logical_model), &provider).is_some() { return false; }
            state.committed.insert(key.clone(), revision);
            state.allocations.insert(key.clone(), p.member.clone());
            state.plans.remove(&key);
            true
        }).unwrap_or(false)
    }
    pub(crate) fn generation(&self) -> u64 { self.registry.upgrade().map_or(0, |registry| registry.generation()) }
    pub(crate) fn admit_admin(&self) -> CoreResult<AdminGuard<'_>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.ingress_stopped || state.sealed { return Err(unavailable()); }
        state.admins += 1;
        Ok(AdminGuard(self))
    }
    pub(crate) fn stop_ingress(&self) { self.state.lock().unwrap_or_else(PoisonError::into_inner).ingress_stopped = true; }
    pub(crate) async fn seal_and_drain(&self) {
        loop {
            let notified = self.drained.notified();
            {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.sealed = true;
                if state.admins == 0 { return; }
            }
            notified.await;
        }
    }
}

#[async_trait::async_trait]
impl ProviderRouter for Balancer {
    async fn resolve(&self, _scope: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection> {
        let groups = self.group_configs();
        let group = groups.get(&request.logical.provider).ok_or_else(unavailable)?;
        let id = &request.logical.provider;
        let logical_model = &request.logical.model;
        let registry = self.registry.upgrade().ok_or_else(unavailable)?;
        let members = self.members(group);
        let primary = request.preferences.iter().find(|p| p.group == *id && p.model.is_none());
        let primary_in_group = primary.is_some_and(|p| members.iter().any(|(id, _)| id == &p.member));
        let generation = registry.generation();
        let effective_window = if group.context_window.is_some() {
            group.context_window
        } else {
            let snapshot = registry.model_catalog_snapshot();
            let member_ids: Vec<_> = members.iter().map(|(id, _)| id.clone()).collect();
            catalog::route_window(group, &member_ids, &snapshot, logical_model)
        };
        let mut candidates = Vec::new();
        for (member, provider) in members {
            if !request.physical_candidates.contains(&member) || request.excluded_members.contains(&member) { continue; }
            let Some(model) = config::model(group, logical_model, &member)? else { continue; };
            if self.quota(group, &provider, model).0 { continue; }
            candidates.push((member, model.to_owned(), provider));
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.sealed { return Err(unavailable()); }
        state.cooldowns.retain(|c| c.until > now_ms());
        let mut eligible: Vec<_> = candidates.into_iter().filter(|(_, _, provider)| Self::cooling(&state, id, Some(logical_model), provider).is_none()).collect();
        if eligible.is_empty() { return Err(unavailable()); }
        let exception = request.preferences.iter().find(|p| p.group == *id && p.model.as_deref() == Some(logical_model));
        let preferred = exception.or(primary);
        let selected = preferred.and_then(|p| eligible.iter().position(|(m, _, _)| m == &p.member));
        let index = selected.unwrap_or_else(|| {
            let minimum = eligible.iter().map(|(m, _, _)| load(&state, id, m)).min().unwrap();
            let tied: Vec<_> = eligible.iter().enumerate().filter(|(_, (m, _, _))| load(&state, id, m) == minimum).map(|(i, _)| i).collect();
            let random = std::collections::hash_map::RandomState::new(); let mut hash = random.build_hasher(); request.session_id.hash(&mut hash); state.next.hash(&mut hash); tied[(hash.finish() as usize) % tied.len()]
        });
        let (member, model, provider) = eligible.swap_remove(index);
        let primary_mapping_blocked = primary_in_group && primary.is_some_and(|p| config::model(group, logical_model, &p.member).ok().flatten().is_none());
        let preference_model = if exception.is_some() || primary_mapping_blocked { Some(logical_model.clone()) } else { None };
        let preference = RoutePreference { group: id.clone(), model: preference_model.clone(), member: member.clone() };
        let key = (request.session_id.clone(), id.clone(), preference_model);
        state.next = state.next.checked_add(1).ok_or_else(unavailable)?; let token = state.next;
        state.reservations.insert(token, Reservation { key, member: member.clone(), logical_model: logical_model.clone() });
        Ok(RouteSelection { physical_provider: member.clone(), physical_model: model, thinking_level: request.logical.thinking_level.clone(), effective_window, outcome: RouteOutcome { group_id: id.clone(), member_id: member, model: logical_model.clone(), generation, activation_identity: activation(&provider), account_identity: provider.usage_identity(), revision: generation }, retry_policy: retry(group), cooldown_secs: group.failover.cooldown_secs, respect_retry_after: group.failover.respect_retry_after, preference, reservation: token })
    }
    fn feedback(&self, selection: &RouteSelection, failure: &ProviderFailure, dispatch_identity: Option<&str>) -> RouteFeedback {
        if matches!(failure, ProviderFailure::ContextOverflow) { return RouteFeedback::OrdinaryRetry; }
        if !selection.retry_policy.matches(failure) { return RouteFeedback::OrdinaryRetry; }
        let outcome = &selection.outcome;
        let Some(identity) = dispatch_identity else { return RouteFeedback::Failover; };
        let Some(registry) = self.registry.upgrade() else { return RouteFeedback::Failover; };
        let Some(provider) = registry.get(&outcome.member_id) else { return RouteFeedback::Failover; };
        if registry.generation() != outcome.generation || activation(&provider) != outcome.activation_identity || provider.usage_identity().as_deref() != Some(identity) { return RouteFeedback::Failover; }
        let mut duration = Duration::from_secs(selection.cooldown_secs);
        if selection.respect_retry_after { if let ProviderFailure::Http { retry_after: Some(delay), .. } = failure { duration = duration.max(*delay); } }
        let until = now_ms().saturating_add(duration.as_millis().min(u64::MAX as u128) as u64);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.cooldowns.push(Cooldown { provider, identity: Some(identity.to_owned()), group: outcome.group_id.clone(), model: outcome.model.clone(), until });
        RouteFeedback::Failover
    }
    fn settle(&self, selection: &RouteSelection, committed: Option<u64>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(reservation) = state.reservations.remove(&selection.reservation) else { return; };
        if let Some(revision) = committed.filter(|revision| state.committed.get(&reservation.key).map_or(true, |version| revision > version)) {
            state.committed.insert(reservation.key.clone(), revision);
            if reservation.key.2.is_none() { state.primary_models.insert((reservation.key.0.clone(), reservation.key.1.clone()), reservation.logical_model); }
            state.allocations.insert(reservation.key, reservation.member);
        }
    }
    fn project_catalog(&self, group_id: &str, physical: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog> {
        let groups = self.group_configs(); let group = groups.get(group_id)?;
        let members: Vec<_> = self.members(group).into_iter().map(|(id, _)| id).collect();
        Some(catalog::project(group_id, group, &members, physical))
    }
    fn catalog_members(&self, group_id: &str) -> Vec<String> {
        let groups = self.group_configs(); groups.get(group_id).map(|group| self.members(group).into_iter().map(|(id, _)| id).collect()).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{LlmEventStream, LlmRequest, LlmResponse, ModelSpec, ProviderDeclaration, ProviderUsageService, ProviderUsageSnapshot, UsageEvidence, UsageLimit, UsageScope, UsageUnit};
    use std::time::Instant;

    struct TestProvider { id: &'static str, identity: Mutex<String> }
    #[async_trait::async_trait]
    impl LlmProvider for TestProvider {
        fn id(&self) -> &str { self.id }
        fn usage_identity(&self) -> Option<String> { Some(self.identity.lock().unwrap().clone()) }
        async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> { Err(CoreError::Config("unexpected inference".into())) }
        async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> { Err(CoreError::Config("unexpected inference".into())) }
    }

    struct TestUsage;
    #[async_trait::async_trait]
    impl ProviderUsageService for TestUsage {
        fn snapshot(&self) -> ProviderUsageSnapshot { ProviderUsageSnapshot::default() }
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
        async fn query(&self, _: &Scope, _: Option<&str>, _: bool) -> CoreResult<ProviderUsageSnapshot> { Ok(ProviderUsageSnapshot::default()) }
    }

    fn fixture(usage: bool) -> (Scope, Balancer, Arc<TestProvider>) {
        let mut document = ConfigDocument::new();
        document.insert("llm_balancer".into(), serde_json::json!({
            "providers": {
                "group": {
                    "members": ["a", "b"],
                    "models": { "special": { "b": "physical-special" } },
                    "failover": { "usage": [{ "limit": "requests", "remaining_below": 1.0 }] }
                }
            }
        }));
        let root = Scope::new_root(document);
        let registry = Arc::new(ProviderRegistry::new(&root));
        let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
        registry.publish_initial().unwrap();
        let a = Arc::new(TestProvider { id: "a", identity: Mutex::new("old".into()) });
        let b = Arc::new(TestProvider { id: "b", identity: Mutex::new("other".into()) });
        owner.replace_all(registry.generation(), vec![a.clone(), b]).unwrap();
        if usage { registry.install_usage(Arc::new(TestUsage)).unwrap(); }
        root.register_service(Arc::clone(&registry)).unwrap();
        let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));
        (root, balancer, a)
    }

    // Spec: BAL-API-02, BAL-ACC-07
    #[tokio::test]
    async fn unlisted_pass_through_carries_group_window() {
        let mut document = ConfigDocument::new();
        document.insert("llm_balancer".into(), serde_json::json!({
            "providers": { "group": { "members": ["a"], "context_window": 12345 } }
        }));
        let root = Scope::new_root(document);
        let registry = Arc::new(ProviderRegistry::new(&root));
        let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
        registry.publish_initial().unwrap();
        let provider = Arc::new(TestProvider { id: "a", identity: Mutex::new("account".into()) });
        owner.replace_all(registry.generation(), vec![provider]).unwrap();
        let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));
        let selection = balancer.resolve(&root, &request("session", "not-in-catalog")).await.unwrap();
        assert_eq!(selection.physical_model, "not-in-catalog");
        assert_eq!(selection.effective_window, Some(12345));
        balancer.settle(&selection, None);
    }

    fn request(session: &str, model: &str) -> RouteRequest {
        RouteRequest {
            session_id: SessionId::new(session),
            logical: ModelSpec { provider: "group".into(), model: model.into(), thinking_level: None },
            preferences: Vec::new(), excluded_members: Vec::new(), physical_candidates: vec!["a".into(), "b".into()],
        }
    }
    struct TestPreferences(Vec<rcode_protocol::RoutePreferenceSnapshot>);
    #[async_trait::async_trait]
    impl rcode_protocol::RoutePreferenceRuntime for TestPreferences {
        async fn snapshots(&self, _: &Scope) -> CoreResult<Vec<rcode_protocol::RoutePreferenceSnapshot>> { Ok(self.0.clone()) }
        async fn apply_move(&self, _: &Scope, _: RoutePreferenceMove) -> CoreResult<rcode_protocol::RouteMoveResult> { panic!("unexpected move") }
    }

    #[tokio::test]
    async fn show_hides_removed_member_until_reresolution_and_keeps_valid_binding() {
        use rcode_protocol::{BalanceService, RoutePreferenceRuntime, RoutePreferenceSnapshot};
        let mut document = ConfigDocument::new();
        document.insert("llm_balancer".into(), serde_json::json!({ "providers": { "group": { "members": ["a", "b"] } } }));
        let root = Scope::new_root(document);
        let registry = Arc::new(ProviderRegistry::new(&root));
        let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
        registry.publish_initial().unwrap();
        let a = Arc::new(TestProvider { id: "a", identity: Mutex::new("a".into()) });
        let b = Arc::new(TestProvider { id: "b", identity: Mutex::new("b".into()) });
        owner.replace_all(registry.generation(), vec![a, b.clone()]).unwrap();
        let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));
        let mut removed_request = request("removed", "regular");
        removed_request.physical_candidates = vec!["a".into()];
        let removed = balancer.resolve(&root, &removed_request).await.unwrap();
        balancer.settle(&removed, Some(1));
        let mut retained_request = request("retained", "regular");
        retained_request.physical_candidates = vec!["b".into()];
        let retained = balancer.resolve(&root, &retained_request).await.unwrap();
        balancer.settle(&retained, Some(1));
        let snapshots = vec![
            RoutePreferenceSnapshot { session_id: removed_request.session_id.clone(), incarnation: root.id(), revision: 1, busy: false, preferences: vec![removed.preference.clone()] },
            RoutePreferenceSnapshot { session_id: retained_request.session_id.clone(), incarnation: root.id(), revision: 1, busy: false, preferences: vec![retained.preference.clone()] },
        ];
        root.register_service::<dyn RoutePreferenceRuntime>(Arc::new(TestPreferences(snapshots))).unwrap();
        let before = balancer.show(&root, Some("group"), Some(&removed_request.session_id)).await.unwrap();
        assert_eq!(before[0].focused_binding.as_ref().unwrap().physical_provider, "a");
        owner.replace_all(registry.generation(), vec![b]).unwrap();
        let after = balancer.show(&root, Some("group"), Some(&removed_request.session_id)).await.unwrap();
        assert!(after[0].focused_binding.is_none());
        assert!(after[0].members.iter().all(|member| member.id != "a"));
        assert!(balancer.has_allocation(&removed_request.session_id, &removed.preference));
        let valid = balancer.show(&root, Some("group"), Some(&retained_request.session_id)).await.unwrap();
        assert_eq!(valid[0].focused_binding.as_ref().unwrap().physical_provider, "b");
        assert!(balancer.has_allocation(&retained_request.session_id, &retained.preference));
    }


    #[tokio::test]
    async fn reservations_balance_rollback_and_sticky_reuse() {
        let (root, balancer, _) = fixture(false);
        let first_request = request("first", "regular");
        let first = balancer.resolve(&root, &first_request).await.unwrap();
        let second = balancer.resolve(&root, &request("second", "regular")).await.unwrap();
        assert_ne!(first.physical_provider, second.physical_provider);
        balancer.settle(&first, Some(1));
        balancer.settle(&second, None);
        let third = balancer.resolve(&root, &request("third", "regular")).await.unwrap();
        assert_eq!(third.physical_provider, second.physical_provider);
        balancer.settle(&third, Some(1));
        let mut sticky_request = first_request;
        sticky_request.preferences.push(first.preference.clone());
        let sticky = balancer.resolve(&root, &sticky_request).await.unwrap();
        assert_eq!(sticky.physical_provider, first.physical_provider);
        balancer.settle(&sticky, Some(1));
        balancer.session_closed_index(&sticky_request.session_id, root.id());
        let fourth = balancer.resolve(&root, &request("fourth", "regular")).await.unwrap();
        assert_eq!(fourth.physical_provider, first.physical_provider);
        balancer.settle(&fourth, None);
    }

    #[tokio::test]
    async fn mapped_model_exception_preserves_primary_binding() {
        let (root, balancer, _) = fixture(false);
        let mut primary_request = request("session", "regular");
        primary_request.physical_candidates = vec!["a".into()];
        let primary = balancer.resolve(&root, &primary_request).await.unwrap();
        balancer.settle(&primary, Some(1));
        let mut exceptional_request = request("session", "special");
        exceptional_request.preferences.push(primary.preference.clone());
        let exceptional = balancer.resolve(&root, &exceptional_request).await.unwrap();
        assert_eq!(exceptional.physical_provider, "b");
        assert_eq!(exceptional.physical_model, "physical-special");
        assert_eq!(exceptional.preference.model.as_deref(), Some("special"));
        balancer.settle(&exceptional, Some(2));
        primary_request.preferences = vec![primary.preference.clone(), exceptional.preference];
        let reused = balancer.resolve(&root, &primary_request).await.unwrap();
        assert_eq!(reused.physical_provider, "a");
        assert_eq!(reused.preference.model, None);
        balancer.settle(&reused, Some(2));
    }

    #[tokio::test]
    async fn failure_cooldown_and_stale_usage_do_not_cross_account_rotation() {
        let (root, balancer, provider) = fixture(true);
        let mut only_a = request("session", "regular");
        only_a.physical_candidates = vec!["a".into()];
        assert!(balancer.resolve(&root, &only_a).await.is_err());
        *provider.identity.lock().unwrap() = "new".into();
        let first = balancer.resolve(&root, &only_a).await.unwrap();
        balancer.settle(&first, Some(1));
        assert_eq!(balancer.feedback(&first, &ProviderFailure::Cancelled, Some("new")), RouteFeedback::OrdinaryRetry);
        assert_eq!(balancer.feedback(&first, &ProviderFailure::ContextOverflow, Some("new")), RouteFeedback::OrdinaryRetry);
        assert_eq!(balancer.feedback(&first, &ProviderFailure::Http { status: 429, retry_after: None }, Some("new")), RouteFeedback::Failover);
        assert!(balancer.resolve(&root, &only_a).await.is_err());
        let alternate = balancer.resolve(&root, &request("other", "regular")).await.unwrap();
        assert_eq!(alternate.physical_provider, "b");
        balancer.settle(&alternate, None);
        *provider.identity.lock().unwrap() = "newer".into();
        let after_rotation = balancer.resolve(&root, &only_a).await.unwrap();
        assert_eq!(after_rotation.physical_provider, "a");
        balancer.settle(&after_rotation, None);
    }

    #[tokio::test]
    async fn settlement_uses_commit_revision_not_reservation_order() {
        let (root, balancer, _) = fixture(false);
        let mut initial_request = request("session", "regular");
        initial_request.physical_candidates = vec!["a".into()];
        let initial = balancer.resolve(&root, &initial_request).await.unwrap();
        balancer.settle(&initial, Some(1));

        let mut move_request = request("session", "regular");
        move_request.preferences.push(initial.preference.clone());
        move_request.physical_candidates = vec!["b".into()];
        let moved = balancer.resolve(&root, &move_request).await.unwrap();
        let mut noop_request = request("session", "regular");
        noop_request.preferences.push(initial.preference.clone());
        let noop = balancer.resolve(&root, &noop_request).await.unwrap();
        balancer.settle(&noop, Some(2));
        balancer.settle(&moved, Some(3));
        assert!(balancer.has_allocation(&move_request.session_id, &moved.preference));
        assert!(!balancer.has_allocation(&move_request.session_id, &initial.preference));
    }

    #[tokio::test]
    async fn feedback_uses_dispatch_identity_and_captured_policy() {
        let (root, balancer, provider) = fixture(false);
        let mut only_a = request("session", "regular");
        only_a.physical_candidates = vec!["a".into()];
        let selected = balancer.resolve(&root, &only_a).await.unwrap();
        balancer.settle(&selected, Some(1));
        let failure = ProviderFailure::Http { status: 429, retry_after: None };
        assert_eq!(balancer.feedback(&selected, &failure, None), RouteFeedback::Failover);
        assert_eq!(balancer.feedback(&selected, &failure, Some("different-account")), RouteFeedback::Failover);
        let retry = balancer.resolve(&root, &only_a).await.unwrap();
        balancer.settle(&retry, None);
        *provider.identity.lock().unwrap() = "different-account".into();
        assert_eq!(balancer.feedback(&selected, &failure, Some("old")), RouteFeedback::Failover);
        let retry = balancer.resolve(&root, &only_a).await.unwrap();
        balancer.settle(&retry, None);
        assert_eq!(balancer.feedback(&selected, &failure, Some("different-account")), RouteFeedback::Failover);
        assert!(balancer.resolve(&root, &only_a).await.is_err());
    }

    #[tokio::test]
    async fn move_validation_rejects_changed_allocation() {
        let (root, balancer, _) = fixture(false);
        let mut original_request = request("session", "regular");
        original_request.physical_candidates = vec!["a".into()];
        let original = balancer.resolve(&root, &original_request).await.unwrap();
        balancer.settle(&original, Some(1));
        let proposal = RoutePreferenceMove {
            session_id: original_request.session_id.clone(), incarnation: root.id(), revision: 1,
            generation: balancer.generation(), expected: Some(original.preference.clone()),
            replacement: RoutePreference { member: "b".into(), ..original.preference.clone() },
        };
        balancer.register_admin_move(&proposal);
        assert!(balancer.validate_admin_move(&proposal));
        let mut replacement_request = request("session", "regular");
        replacement_request.preferences.push(original.preference.clone());
        replacement_request.physical_candidates = vec!["b".into()];
        let replacement = balancer.resolve(&root, &replacement_request).await.unwrap();
        balancer.settle(&replacement, Some(2));
        assert!(!balancer.validate_admin_move(&proposal));
        assert!(!balancer.apply_admin_move(&proposal, 3));
        assert!(balancer.has_allocation(&original_request.session_id, &replacement.preference));
    }

    #[tokio::test]
    async fn feedback_keeps_policy_from_selection_when_config_changes() {
        let mut initial = ConfigDocument::new();
        initial.insert("llm_balancer".into(), serde_json::json!({
            "providers": { "group": { "members": ["a"], "failover": { "http_status": [429], "cooldown_secs": 60 } } }
        }));
        let (root, source) = Scope::new_root_with_config_source(initial);
        let registry = Arc::new(ProviderRegistry::new(&root));
        let owner = registry.claim_owner("test", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
        registry.publish_initial().unwrap();
        let provider = Arc::new(TestProvider { id: "a", identity: Mutex::new("account".into()) });
        owner.replace_all(registry.generation(), vec![provider]).unwrap();
        let balancer = Balancer::new(root.config_store().clone(), Arc::downgrade(&registry));
        let selected = balancer.resolve(&root, &request("session", "regular")).await.unwrap();
        balancer.settle(&selected, Some(1));
        let mut changed = ConfigDocument::new();
        changed.insert("llm_balancer".into(), serde_json::json!({
            "providers": { "group": { "members": ["a"], "failover": { "http_status": [503], "cooldown_secs": 0 } } }
        }));
        source.replace_initial(&root, changed).unwrap();
        assert_eq!(balancer.feedback(&selected, &ProviderFailure::Http { status: 429, retry_after: None }, Some("account")), RouteFeedback::Failover);
        assert!(balancer.resolve(&root, &request("other", "regular")).await.is_err());
    }

    #[test]
    fn load_counts_distinct_sessions_across_bindings_and_reservations() {
        let mut state = State::default();
        let first = SessionId::new("first");
        let second = SessionId::new("second");
        state.allocations.insert((first.clone(), "g".into(), None), "a".into());
        state.allocations.insert((first.clone(), "g".into(), Some("m".into())), "a".into());
        state.reservations.insert(1, Reservation { key: (first, "g".into(), None), member: "a".into(), logical_model: "m".into() });
        state.reservations.insert(2, Reservation { key: (second, "g".into(), None), member: "a".into(), logical_model: "m".into() });
        assert_eq!(load(&state, "g", "a"), 2);
        assert_eq!(load(&state, "g", "b"), 0);
        state.reservations.remove(&2);
        assert_eq!(load(&state, "g", "a"), 1);
    }
}
