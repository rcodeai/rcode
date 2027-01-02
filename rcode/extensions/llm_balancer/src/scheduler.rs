//! Session-affine virtual provider routing.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rcode_core::{ConfigStore, CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{AgentId, BalanceHealth, BalanceMember, InvocationRetryPolicy, LlmProvider, ModelCatalogSnapshot, ProviderFailure, ProviderModelCatalog, ProviderRegistry, ProviderRouter, RouteFeedback, RouteLoadGuard, RouteLoadScope, RouteOutcome, RoutePreference, RoutePreferenceMove, RouteRequest, RouteSelection, SessionId};

use crate::{catalog, config::{self, Group}};

type Key = (SessionId, String, Option<String>);

struct Allocation { member: String, incarnation: ScopeId }
struct Reservation {
    key: Key,
    member: String,
    logical_model: String,
    incarnation: ScopeId,
    outstanding: bool,
    native_pinned: bool,
    segment_scoped: bool,
    seg_id: Option<SegIdentity>,
    binding_model: Option<String>,
}
struct Cooldown { provider: Arc<dyn LlmProvider>, identity: Option<String>, group: String, model: String, until: u64 }

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SegIdentity {
    session: SessionId,
    incarnation: ScopeId,
    agent: AgentId,
    group: String,
    epoch: u64,
    group_gen: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SegBindingKey {
    seg: SegIdentity,
    model: Option<String>,
}

struct SegmentBinding { member: String, logical_model: String, native_segment: bool }

struct PendingIntent {
    desired: String,
    expected: String,
    incarnation: ScopeId,
    group_gen: u64,
    generation: u64,
}

pub(crate) struct SegmentAdminEntry {
    pub key: SegBindingKey,
    pub member: String,
    pub logical_model: String,
    pub fixed: bool,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Bucket { Account(String), Member(String) }

#[derive(Default)]
struct State {
    allocations: HashMap<Key, Allocation>,
    reservations: HashMap<u64, Reservation>,
    committed: HashMap<Key, u64>,
    primary_models: HashMap<(SessionId, String), String>,
    plans: HashMap<Key, (ScopeId, u64, u64, Option<RoutePreference>, RoutePreference)>,
    cooldowns: Vec<Cooldown>,
    incarnations: HashMap<SessionId, ScopeId>,
    group_epochs: HashMap<String, u64>,
    next_group_gen: u64,
    current_epoch: HashMap<(SessionId, AgentId, String, ScopeId), u64>,
    segments: HashMap<SegBindingKey, SegmentBinding>,
    seg_committed: HashMap<SegBindingKey, u64>,
    intents: HashMap<SegBindingKey, PendingIntent>,
    seg_tokens: HashMap<u64, SegIdentity>,
    seg_retained: HashMap<SegIdentity, (u64, bool)>,
    active_segments: HashMap<SegIdentity, (String, usize)>,
    attempt_load: HashMap<String, usize>,
    pinned_segments: HashSet<SegIdentity>,
    next: u64,
    sealed: bool,
    ingress_stopped: bool,
    admins: usize,
}

pub(crate) struct Balancer {
    store: ConfigStore,
    registry: Weak<ProviderRegistry>,
    state: Arc<Mutex<State>>,
    drained: tokio::sync::Notify,
}

enum LoadGuardKind { Attempt(String), Segment(SegIdentity) }
struct LoadGuard { state: Weak<Mutex<State>>, kind: LoadGuardKind }
impl RouteLoadGuard for LoadGuard {}
impl Drop for LoadGuard {
    fn drop(&mut self) {
        let Some(shared) = self.state.upgrade() else { return; };
        let mut state = shared.lock().unwrap_or_else(PoisonError::into_inner);
        match &self.kind {
            LoadGuardKind::Attempt(member) => {
                if let Some(count) = state.attempt_load.get_mut(member) {
                    *count = count.saturating_sub(1);
                    if *count == 0 { state.attempt_load.remove(member); }
                }
            }
            LoadGuardKind::Segment(identity) => {
                if let Some((_, count)) = state.active_segments.get_mut(identity) {
                    *count = count.saturating_sub(1);
                    if *count == 0 { state.active_segments.remove(identity); }
                }
            }
        }
    }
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
fn primary_mapping_blocked_calc(in_group: bool, primary: Option<&RoutePreference>, group: &Group, model: &str) -> bool {
    in_group && primary.is_some_and(|p| config::model(group, model, &p.member).ok().flatten().is_none())
}
fn seg_identity_live(state: &State, seg: &SegIdentity) -> bool {
    state.incarnations.get(&seg.session).copied() == Some(seg.incarnation)
        && state.group_epochs.get(&seg.group).copied() == Some(seg.group_gen)
        && state.current_epoch.get(&(seg.session.clone(), seg.agent.clone(), seg.group.clone(), seg.incarnation)).copied() == Some(seg.epoch)
}
fn load(state: &State, group: &str, member: &str) -> usize {
    let mut sessions = HashSet::new();
    for ((session, g, _), allocation) in &state.allocations {
        if g == group && allocation.member == member { sessions.insert(session); }
    }
    for binding_key in state.segments.keys() {
        if binding_key.seg.group == group {
            if let Some(binding) = state.segments.get(binding_key) {
                if binding.member == member { sessions.insert(&binding_key.seg.session); }
            }
        }
    }
    for reservation in state.reservations.values().filter(|r| r.outstanding) {
        if reservation.key.1 == group && reservation.member == member { sessions.insert(&reservation.key.0); }
    }
    sessions.len()
}

impl Balancer {
    pub(crate) fn new(store: ConfigStore, registry: Weak<ProviderRegistry>) -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        // BAL-API-01 / BAL-API-03: observe every committed transition so group removal/recreation
        // between balancer calls still rotates the group generation token synchronously.
        let weak_state = Arc::downgrade(&state);
        let _ = store.register_observer("llm_balancer.group_generation", move |previous, next| {
            if let (Ok(previous_cfg), Ok(next_cfg)) = (config::parse(previous), config::parse(next)) {
                if let Some(shared) = weak_state.upgrade() {
                    let mut state = shared.lock().unwrap_or_else(PoisonError::into_inner);
                    Self::apply_committed_groups(&mut state, &previous_cfg.providers, &next_cfg.providers);
                }
            }
        });
        Self { store, registry, state, drained: tokio::sync::Notify::new() }
    }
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

    fn invalidate_group_state(state: &mut State, id: &str) {
        state.group_epochs.remove(id);
        state.allocations.retain(|k, _| k.1 != id);
        state.committed.retain(|k, _| k.1 != id);
        state.primary_models.retain(|(_, g), _| g != id);
        state.plans.retain(|k, _| k.1 != id);
        state.reservations.retain(|_, r| r.key.1 != id);
        state.segments.retain(|k, _| k.seg.group != id);
        state.seg_committed.retain(|k, _| k.seg.group != id);
        state.intents.retain(|k, _| k.seg.group != id);
        state.seg_tokens.retain(|_, seg| seg.group != id);
        state.seg_retained.retain(|seg, _| seg.group != id);
        state.active_segments.retain(|seg, _| seg.group != id);
        state.pinned_segments.retain(|seg| seg.group != id);
        state.current_epoch.retain(|(_, _, g, _), _| g != id);
    }
    fn ensure_group_gen(state: &mut State, id: &str) {
        if !state.group_epochs.contains_key(id) {
            state.next_group_gen = state.next_group_gen.saturating_add(1);
            state.group_epochs.insert(id.to_owned(), state.next_group_gen);
        }
    }
    fn apply_committed_groups(state: &mut State, previous: &BTreeMap<String, Group>, next: &BTreeMap<String, Group>) {
        let ids: HashSet<&String> = previous.keys().chain(next.keys()).collect();
        for id in ids {
            match (previous.contains_key(id), next.contains_key(id)) {
                (_, false) => Self::invalidate_group_state(state, id),
                (false, true) => {
                    Self::invalidate_group_state(state, id);
                    Self::ensure_group_gen(state, id);
                }
                (true, true) => Self::ensure_group_gen(state, id),
            }
        }
    }

    // BAL-API-01: fallback sync of group-local generation tokens against current config.
    fn sync_groups(state: &mut State, groups: &BTreeMap<String, Group>) {
        let removed: Vec<String> = state.group_epochs.keys().filter(|id| !groups.contains_key(*id)).cloned().collect();
        for id in removed { Self::invalidate_group_state(state, &id); }
        for id in groups.keys() { Self::ensure_group_gen(state, id); }
    }

    // BAL-API-03 / PROTO-API-05: only the newest session incarnation mutates live state.
    fn sync_incarnation(state: &mut State, session: &SessionId, incarnation: ScopeId) {
        if let Some(existing) = state.incarnations.get(session).copied() {
            if existing == incarnation { return; }
            if existing.raw() > incarnation.raw() { return; }
        }
        state.incarnations.insert(session.clone(), incarnation);
        state.allocations.retain(|(s, _, _), a| s != session || a.incarnation == incarnation);
        state.committed.retain(|(s, _, _), _| s != session);
        state.primary_models.retain(|(s, _), _| s != session);
        state.plans.retain(|(s, _, _), p| s != session || p.0 == incarnation);
        state.reservations.retain(|_, r| &r.key.0 != session || r.incarnation == incarnation);
        state.segments.retain(|k, _| &k.seg.session != session || k.seg.incarnation == incarnation);
        state.seg_committed.retain(|k, _| &k.seg.session != session || k.seg.incarnation == incarnation);
        state.intents.retain(|k, _| &k.seg.session != session || k.seg.incarnation == incarnation);
        state.seg_tokens.retain(|_, seg| &seg.session != session || seg.incarnation == incarnation);
        state.seg_retained.retain(|seg, _| &seg.session != session || seg.incarnation == incarnation);
        state.active_segments.retain(|seg, _| &seg.session != session || seg.incarnation == incarnation);
        state.pinned_segments.retain(|seg| &seg.session != session || seg.incarnation == incarnation);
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
    pub(crate) fn group_session_count(&self, id: &str) -> u64 {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut sessions: HashSet<&SessionId> = state.allocations.keys().filter(|(_, g, _)| g == id).map(|(s, _, _)| s).collect();
        for key in state.segments.keys() { if key.seg.group == id { sessions.insert(&key.seg.session); } }
        sessions.len() as u64
    }
    pub(crate) fn session_closed_index(&self, session: &SessionId, incarnation: ScopeId) {
        // Spec: BAL-API-03, PROTO-API-05 — stale close for a superseded incarnation is a no-op.
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.incarnations.get(session).copied() != Some(incarnation) { return; }
        state.allocations.retain(|(s, _, _), _| s != session);
        state.committed.retain(|(s, _, _), _| s != session);
        state.primary_models.retain(|(s, _), _| s != session);
        state.reservations.retain(|_, r| &r.key.0 != session);
        state.plans.retain(|(s, _, _), _| s != session);
        state.segments.retain(|k, _| &k.seg.session != session);
        state.seg_committed.retain(|k, _| &k.seg.session != session);
        state.intents.retain(|k, _| &k.seg.session != session);
        state.seg_tokens.retain(|_, seg| &seg.session != session);
        state.seg_retained.retain(|seg, _| &seg.session != session);
        state.active_segments.retain(|seg, _| &seg.session != session);
        state.pinned_segments.retain(|seg| &seg.session != session);
    }
    pub(crate) fn primary_model(&self, session: &SessionId, group: &str) -> Option<String> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner).primary_models.get(&(session.clone(), group.to_owned())).cloned()
    }
    pub(crate) fn has_allocation(&self, session: &SessionId, preference: &RoutePreference) -> bool {
        let key = (session.clone(), preference.group.clone(), preference.model.clone());
        self.state.lock().unwrap_or_else(PoisonError::into_inner).allocations.get(&key).is_some_and(|a| a.member == preference.member)
    }
    pub(crate) fn planner_snapshot(&self) -> Vec<(SessionId, String, String, Option<String>, bool)> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.allocations.iter()
            .map(|((session, group, model), allocation)| (session.clone(), group.clone(), allocation.member.clone(), model.clone(), false))
            .chain(state.reservations.values().filter(|r| !r.segment_scoped).map(|reservation| {
                (reservation.key.0.clone(), reservation.key.1.clone(), reservation.member.clone(), reservation.key.2.clone(), true)
            }))
            .collect()
    }
    pub(crate) fn segment_admin_entries(&self, group: &str) -> Vec<SegmentAdminEntry> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let live = state.incarnations.clone();
        state.segments.retain(|k, _| k.seg.group != group || live.get(&k.seg.session).copied() == Some(k.seg.incarnation));
        let state = &state;
        state.segments.iter().filter(|(k, _)| k.seg.group == group).map(|(key, binding)| {
            let active_guard = state.active_segments.get(&key.seg).is_some_and(|(_, count)| *count > 0);
            let reserved = state.reservations.values().any(|r| r.outstanding && r.seg_id.as_ref() == Some(&key.seg));
            let pinned = state.pinned_segments.contains(&key.seg);
            SegmentAdminEntry { key: key.clone(), member: binding.member.clone(), logical_model: binding.logical_model.clone(), fixed: active_guard || reserved || pinned }
        }).collect()
    }
    pub(crate) fn segment_base_loads(&self, group: &str) -> BTreeMap<String, usize> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut loads = BTreeMap::new();
        for (seg, (member, _)) in &state.active_segments {
            if seg.group == group { *loads.entry(member.clone()).or_insert(0) += 1; }
        }
        for reservation in state.reservations.values().filter(|r| r.outstanding && r.key.1 == group) {
            *loads.entry(reservation.member.clone()).or_insert(0) += 1;
        }
        loads
    }
    pub(crate) fn queue_segment_intent(&self, key: &SegBindingKey, desired: &str, generation: u64) -> bool {
        if generation != self.generation() { return false; }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        // Spec: BAL-API-05 — process-local pending intent, never an immediate apply.
        if state.incarnations.get(&key.seg.session).copied() != Some(key.seg.incarnation)
            || state.group_epochs.get(&key.seg.group).copied() != Some(key.seg.group_gen)
            || state.pinned_segments.contains(&key.seg) { return false; }
        let expected = {
            let Some(binding) = state.segments.get(key) else { return false; };
            if binding.member == desired { return false; }
            binding.member.clone()
        };
        state.intents.insert(key.clone(), PendingIntent {
            desired: desired.to_owned(), expected,
            incarnation: key.seg.incarnation, group_gen: key.seg.group_gen, generation,
        });
        true
    }
    #[cfg(test)]
    pub(crate) fn segment_preference(&self, session: &SessionId, group: &str, incarnation: ScopeId, member: &str) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.segments.keys().any(|k| &k.seg.session == session && k.seg.group == group && k.seg.incarnation == incarnation && state.segments.get(k).is_some_and(|b| b.member == member))
    }

    #[cfg(test)]
    pub(crate) fn seg_token_count(&self) -> usize {
        self.state.lock().unwrap_or_else(PoisonError::into_inner).seg_tokens.len()
    }

    #[cfg(test)]
    pub(crate) fn active_segment_loads(&self, group: &str) -> BTreeMap<String, usize> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut loads = BTreeMap::new();
        for (seg, (member, _)) in &state.active_segments {
            if seg.group == group { *loads.entry(member.clone()).or_insert(0) += 1; }
        }
        loads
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
                Some(expected) => expected.group == p.group && expected.model == p.model && state.allocations.get(&key).is_some_and(|a| a.member == expected.member),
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
                Some(expected) => expected.group == p.group && expected.model == p.model && state.allocations.get(&key).is_some_and(|a| a.member == expected.member),
                None => !state.allocations.contains_key(&key),
            };
            let plan_matches = state.plans.get(&key).is_some_and(|plan| plan.0 == proposal.incarnation && plan.1 == proposal.revision && plan.2 == proposal.generation && plan.3 == proposal.expected && plan.4 == *p);
            let primary_matches = p.model.is_some() || state.primary_models.get(&(proposal.session_id.clone(), p.group.clone())) == primary.as_ref();
            if !expected_matches || !plan_matches || !primary_matches || state.committed.get(&key).is_some_and(|version| revision <= *version) || Self::cooling(&state, &p.group, Some(logical_model), &provider).is_some() { return false; }
            state.committed.insert(key.clone(), revision);
            state.allocations.insert(key.clone(), Allocation { member: p.member.clone(), incarnation: proposal.incarnation });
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

    fn plan_selection(
        &self, state: &State, group: &Group, members: &[(String, Arc<dyn LlmProvider>)], request: &RouteRequest, segment_strategy: bool,
        generation: u64, group_gen: u64, seg_id: &SegIdentity,
        eligible: &[(String, String, Arc<dyn LlmProvider>)],
    ) -> Plan {
        let id = &request.logical.provider;
        let logical_model = &request.logical.model;
        if request.native_pinned {
            let key_model = if request.preferences.iter().any(|pr| pr.group == *id && pr.model.as_deref() == Some(logical_model.as_str())) { Some(logical_model.clone()) } else { None };
            return Plan { choice: PlanChoice::Ready(0), preference_model: key_model, segment_scoped: segment_strategy };
        }
        if segment_strategy {
            let exception_key = SegBindingKey { seg: seg_id.clone(), model: Some(logical_model.clone()) };
            let primary_key = SegBindingKey { seg: seg_id.clone(), model: None };
            let has_exception = state.segments.contains_key(&exception_key);
            let primary_binding = state.segments.get(&primary_key);
            let binding_model = if has_exception { Some(logical_model.clone()) } else if let Some(primary) = primary_binding {
                if config::model(group, logical_model, &primary.member).ok().flatten().is_some() { None } else { Some(logical_model.clone()) }
            } else { None };
            let binding_key = SegBindingKey { seg: seg_id.clone(), model: binding_model.clone() };
            let intent_member = state.intents.get(&binding_key).filter(|intent| {
                intent.incarnation == request.session_incarnation && intent.group_gen == group_gen && intent.generation == generation
            }).map(|intent| intent.desired.clone());
            let sticky = state.segments.get(&binding_key).map(|b| b.member.clone());
            if let Some(pos) = intent_member.and_then(|m| eligible.iter().position(|(em, _, _)| em == &m)) {
                return Plan { choice: PlanChoice::Ready(pos), preference_model: binding_model, segment_scoped: true };
            }
            if let Some(pos) = sticky.and_then(|m| eligible.iter().position(|(em, _, _)| em == &m)) {
                return Plan { choice: PlanChoice::Ready(pos), preference_model: binding_model, segment_scoped: true };
            }
            return Plan { choice: PlanChoice::Rank, preference_model: binding_model, segment_scoped: true };
        }
        // Warm cross-strategy reusable native segment binding keeps the segment commit path.
        let warm_segment: Option<(String, Option<String>)> = {
            let exception_key = SegBindingKey { seg: seg_id.clone(), model: Some(logical_model.clone()) };
            let primary_key = SegBindingKey { seg: seg_id.clone(), model: None };
            let binding_model = if state.segments.contains_key(&exception_key) {
                Some(logical_model.clone())
            } else if let Some(primary) = state.segments.get(&primary_key) {
                if config::model(group, logical_model, &primary.member).ok().flatten().is_some() { None } else { Some(logical_model.clone()) }
            } else { Some(logical_model.clone()) };
            let key = SegBindingKey { seg: seg_id.clone(), model: binding_model.clone() };
            state.segments.get(&key).filter(|b| b.native_segment).map(|b| b.member.clone())
                .filter(|m| eligible.iter().any(|(em, _, _)| em == m))
                .map(|m| (m, binding_model))
        };
        if let Some((warm_member, binding_model)) = warm_segment {
            let pos = eligible.iter().position(|(em, _, _)| em == &warm_member).expect("warm member is eligible");
            return Plan { choice: PlanChoice::Ready(pos), preference_model: binding_model, segment_scoped: true };
        }
        // Explicit least_sessions: prefer existing session binding, share eligible same-key reservation, then least-loaded.
        let primary = request.preferences.iter().find(|p| p.group == *id && p.model.is_none());
        let primary_in_group = primary.is_some_and(|p| members.iter().any(|(m, _)| m == &p.member));
        let exception = request.preferences.iter().find(|p| p.group == *id && p.model.as_deref() == Some(logical_model.as_str()));
        let preferred = exception.or(primary);
        let preference_index = preferred.and_then(|p| eligible.iter().position(|(m, _, _)| m == &p.member));
        let preference_model = if exception.is_some() || primary_mapping_blocked_calc(primary_in_group, primary, group, logical_model) { Some(logical_model.clone()) } else { None };
        let shared_index = state.reservations.iter()
            .filter(|(_, r)| r.outstanding && !r.native_pinned && !r.segment_scoped && r.incarnation == request.session_incarnation && r.key.0 == request.session_id && r.key.1 == *id && r.key.2 == preference_model)
            .filter(|(_, r)| eligible.iter().any(|(em, _, _)| em == &r.member))
            .min_by_key(|(token, _)| *token)
            .and_then(|(_, r)| eligible.iter().position(|(em, _, _)| em == &r.member));
        match preference_index.or(shared_index) {
            Some(index) => Plan { choice: PlanChoice::Ready(index), preference_model, segment_scoped: false },
            None => Plan { choice: PlanChoice::Rank, preference_model, segment_scoped: false },
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reserve_with_plan(
        &self, state: &mut State, group: &Group, request: &RouteRequest, seg_id: SegIdentity,
        generation: u64, effective_window: Option<u64>, strategy: &str, preference: Option<&[String]>,
        mut eligible: Vec<(String, String, Arc<dyn LlmProvider>)>,
        buckets: &HashMap<String, Bucket>, ratios: &HashMap<String, Option<f64>>,
        plan: Plan,
    ) -> CoreResult<RouteSelection> {
        let id = &request.logical.provider;
        let logical_model = &request.logical.model;
        let segment_scoped = plan.segment_scoped;
        let preference_model = plan.preference_model;
        let index = match plan.choice {
            PlanChoice::Ready(index) => index,
            PlanChoice::Rank => Self::rank_index(state, id, request, strategy == "cache_aware", preference, &eligible, buckets, ratios),
        };
        let (member, model, provider) = eligible.swap_remove(index);

        if !request.native_pinned {
            // BAL-API-03: advancing segment_epoch retires prior epoch bindings and intents only.
            let epoch_scope = (request.session_id.clone(), request.agent_id.clone(), id.clone(), request.session_incarnation);
            let current = state.current_epoch.get(&epoch_scope).copied().unwrap_or(0);
            if state.current_epoch.get(&epoch_scope).is_none() || request.segment_epoch >= current {
                state.current_epoch.insert(epoch_scope.clone(), request.segment_epoch);
                state.segments.retain(|k, _| !(k.seg.session == request.session_id && k.seg.agent == request.agent_id && k.seg.group == *id && k.seg.incarnation == request.session_incarnation && k.seg.epoch < request.segment_epoch));
                state.intents.retain(|k, _| !(k.seg.session == request.session_id && k.seg.agent == request.agent_id && k.seg.group == *id && k.seg.incarnation == request.session_incarnation && k.seg.epoch < request.segment_epoch));
                state.seg_tokens.retain(|_, seg| !(seg.session == request.session_id && seg.agent == request.agent_id && seg.group == *id && seg.incarnation == request.session_incarnation && seg.epoch < request.segment_epoch));
                state.seg_retained.retain(|seg, _| !(seg.session == request.session_id && seg.agent == request.agent_id && seg.group == *id && seg.incarnation == request.session_incarnation && seg.epoch < request.segment_epoch));
            }
            state.pinned_segments.remove(&seg_id);
        } else {
            state.pinned_segments.insert(seg_id.clone());
        }

        let preference = RoutePreference { group: id.clone(), model: preference_model.clone(), member: member.clone() };
        let key = (request.session_id.clone(), id.clone(), preference_model.clone());
        state.next = state.next.checked_add(1).ok_or_else(unavailable)?;
        let token = state.next;
        state.reservations.insert(token, Reservation {
            key, member: member.clone(), logical_model: logical_model.clone(), incarnation: request.session_incarnation,
            outstanding: true, native_pinned: request.native_pinned, segment_scoped,
            seg_id: Some(seg_id), binding_model: preference_model,
        });
        Ok(RouteSelection {
            physical_provider: member.clone(), physical_model: model, thinking_level: request.logical.thinking_level.clone(), effective_window,
            outcome: RouteOutcome { group_id: id.clone(), member_id: member, model: logical_model.clone(), generation, activation_identity: activation(&provider), account_identity: provider.usage_identity(), revision: generation },
            retry_policy: retry(group), cooldown_secs: group.failover.cooldown_secs, respect_retry_after: group.failover.respect_retry_after,
            preference, reservation: token, segment_scoped,
        })
    }

    fn rank_index(
        state: &State, id: &str, request: &RouteRequest, segment_strategy: bool, preference: Option<&[String]>,
        eligible: &[(String, String, Arc<dyn LlmProvider>)], buckets: &HashMap<String, Bucket>, ratios: &HashMap<String, Option<f64>>,
    ) -> usize {
        let bucket_for = |member: &str| buckets.get(member).cloned().unwrap_or_else(|| Bucket::Member(member.to_owned()));
        let mut t1: HashMap<Bucket, usize> = HashMap::new();
        for (m, count) in &state.attempt_load { *t1.entry(bucket_for(m)).or_default() += *count; }
        for r in state.reservations.values().filter(|r| r.outstanding) { *t1.entry(bucket_for(&r.member)).or_default() += 1; }
        let mut t2: HashMap<Bucket, usize> = HashMap::new();
        for (seg, (m, _)) in &state.active_segments { let _ = seg; *t2.entry(bucket_for(m)).or_default() += 1; }
        let parent_bucket: Option<Bucket> = request.parent_agent_id.as_ref().and_then(|pa| {
            state.segments.iter()
                .filter(|(k, _)| k.seg.session == request.session_id && &k.seg.agent == pa && k.seg.group == id && k.seg.incarnation == request.session_incarnation && k.seg.epoch == state.current_epoch.get(&(request.session_id.clone(), pa.clone(), id.to_owned(), request.session_incarnation)).copied().unwrap_or(k.seg.epoch))
                .max_by_key(|(k, _)| usize::from(k.model.is_none()))
                .map(|(_, b)| bucket_for(&b.member))
        });
        let random = std::collections::hash_map::RandomState::new();
        let seed = state.next;
        let bucket_terms: Vec<(usize, usize, usize)> = eligible.iter().map(|(m, _, _)| {
            let b = bucket_for(m);
            (t1.get(&b).copied().unwrap_or(0), t2.get(&b).copied().unwrap_or(0), parent_bucket.as_ref().map_or(0, |pb| usize::from(*pb == b)))
        }).collect();
        if let Some(keys) = preference.filter(|keys| !keys.is_empty()) {
            let loads: Vec<usize> = eligible.iter().map(|(m, _, _)| load(state, id, m)).collect();
            let ratios: Vec<Option<f64>> = eligible.iter().map(|(m, _, _)| ratios.get(m).copied().flatten()).collect();
            let mut rand = Vec::with_capacity(eligible.len());
            for (index, (m, _, _)) in eligible.iter().enumerate() {
                let mut hasher = random.build_hasher();
                (seed, m, index).hash(&mut hasher);
                rand.push(hasher.finish());
            }
            let mut best = 0usize;
            for candidate in 1..eligible.len() {
                let mut ord = Ordering::Equal;
                for key in keys {
                    ord = match key.as_str() {
                        "remaining_ratio_desc" => match (ratios[candidate], ratios[best]) {
                            (Some(c), Some(b)) => b.partial_cmp(&c).unwrap_or(Ordering::Equal),
                            (Some(_), None) => Ordering::Less,
                            (None, Some(_)) => Ordering::Greater,
                            (None, None) => Ordering::Equal,
                        },
                        "in_flight_asc" => bucket_terms[candidate].0.cmp(&bucket_terms[best].0),
                        "active_segments_asc" => bucket_terms[candidate].1.cmp(&bucket_terms[best].1),
                        "sessions_asc" => loads[candidate].cmp(&loads[best]),
                        "parent_account_last" => bucket_terms[candidate].2.cmp(&bucket_terms[best].2),
                        _ => Ordering::Equal,
                    };
                    if ord != Ordering::Equal { break; }
                }
                if ord == Ordering::Equal {
                    ord = if segment_strategy {
                        let a = (bucket_terms[candidate].0, bucket_terms[candidate].1, bucket_terms[candidate].2, rand[candidate]);
                        let b = (bucket_terms[best].0, bucket_terms[best].1, bucket_terms[best].2, rand[best]);
                        a.cmp(&b)
                    } else {
                        (loads[candidate], rand[candidate]).cmp(&(loads[best], rand[best]))
                    };
                }
                if ord.is_lt() { best = candidate; }
            }
            best
        } else if segment_strategy {
            let mut best: Option<((usize, usize, usize, u64), usize)> = None;
            for (index, (m, _, _)) in eligible.iter().enumerate() {
                let (a1, a2, a3) = bucket_terms[index];
                let mut hasher = random.build_hasher();
                (seed, m, index).hash(&mut hasher);
                let tuple = (a1, a2, a3, hasher.finish());
                if best.as_ref().map_or(true, |(old, _)| tuple < *old) { best = Some((tuple, index)); }
            }
            best.map(|(_, i)| i).unwrap_or(0)
        } else {
            let minimum = eligible.iter().map(|(m, _, _)| load(state, id, m)).min().unwrap();
            let tied: Vec<_> = eligible.iter().enumerate().filter(|(_, (m, _, _))| load(state, id, m) == minimum).map(|(i, _)| i).collect();
            let mut hash = random.build_hasher(); request.session_id.hash(&mut hash); state.next.hash(&mut hash);
            tied[(hash.finish() as usize) % tied.len()]
        }
    }
}

enum PlanChoice { Ready(usize), Rank }
struct Plan { choice: PlanChoice, preference_model: Option<String>, segment_scoped: bool }

// BAL-API-03: poll all member queries concurrently in this task with zero spawned tasks.
async fn query_wave<'a>(service: Arc<dyn rcode_protocol::ProviderUsageService>, scope: &'a Scope, members: Vec<String>) -> CoreResult<()> {
    if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
    let mut futures: Vec<_> = members.iter().map(|member| service.query(scope, Some(member.as_str()), true)).collect();
    let mut pending = vec![true; futures.len()];
    let mut remaining = futures.len();
    std::future::poll_fn(move |cx| {
        if scope.cancellation().is_cancelled() { return std::task::Poll::Ready(Err(CoreError::Cancelled)); }
        for (i, future) in futures.iter_mut().enumerate() {
            if !pending[i] { continue; }
            match future.as_mut().poll(cx) {
                std::task::Poll::Ready(Ok(_)) => { pending[i] = false; remaining -= 1; }
                std::task::Poll::Ready(Err(err)) => {
                    if matches!(err, CoreError::Cancelled) || scope.cancellation().is_cancelled() {
                        return std::task::Poll::Ready(Err(CoreError::Cancelled));
                    }
                    pending[i] = false;
                    remaining -= 1;
                }
                std::task::Poll::Pending => {}
            }
        }
        if remaining == 0 {
            if scope.cancellation().is_cancelled() { std::task::Poll::Ready(Err(CoreError::Cancelled)) } else { std::task::Poll::Ready(Ok(())) }
        } else {
            std::task::Poll::Pending
        }
    }).await
}

#[async_trait::async_trait]
impl ProviderRouter for Balancer {
    async fn resolve(&self, scope: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection> {
        enum FirstPass {
            Done(CoreResult<RouteSelection>),
            Wave { group_gen: u64, members: Vec<String> },
        }

        let groups = self.group_configs();
        let Some(group) = groups.get(&request.logical.provider) else {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            Self::sync_groups(&mut state, &groups);
            return Err(unavailable());
        };
        let id = &request.logical.provider;
        let logical_model = &request.logical.model;
        let strategy = group.strategy.as_str();
        let segment_strategy = strategy == "cache_aware";
        let preference: Option<Vec<String>> = group.preference.clone();
        let ratio_pref = preference.as_deref().is_some_and(|keys| keys.iter().any(|k| k == "remaining_ratio_desc"));
        let registry = self.registry.upgrade().ok_or_else(unavailable)?;
        let members = self.members(group);
        let generation = registry.generation();
        let effective_window = if group.context_window.is_some() {
            group.context_window
        } else {
            let snapshot = registry.model_catalog_snapshot();
            let member_ids: Vec<_> = members.iter().map(|(id, _)| id.clone()).collect();
            catalog::route_window(group, &member_ids, &snapshot, logical_model)
        };
        // Sample live account identities once per resolution, never caching across credential rotation.
        let mut buckets: HashMap<String, Bucket> = HashMap::new();
        for (member, provider) in &members {
            buckets.insert(member.clone(), match provider.usage_identity() {
                Some(identity) => Bucket::Account(identity),
                None => Bucket::Member(member.clone()),
            });
        }

        let mut candidates = Vec::new();
        let mut ratios: HashMap<String, Option<f64>> = HashMap::new();
        for (member, provider) in &members {
            if !request.physical_candidates.contains(member) || request.excluded_members.contains(member) { continue; }
            let Some(model) = config::model(group, logical_model, member)? else { continue; };
            let (excluded, ratio) = self.quota(group, provider, model);
            if excluded { continue; }
            let known = if provider.usage_identity().is_some() { ratio.filter(|r| r.is_finite()) } else { None };
            ratios.insert(member.clone(), known);
            candidates.push((member.clone(), model.to_owned(), provider.clone()));
        }

        let first = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.sealed {
                FirstPass::Done(Err(unavailable()))
            } else {
                Self::sync_groups(&mut state, &groups);
                Self::sync_incarnation(&mut state, &request.session_id, request.session_incarnation);
                match state.group_epochs.get(id).copied() {
                    None => FirstPass::Done(Err(unavailable())),
                    Some(group_gen) => {
                        let seg_id = SegIdentity { session: request.session_id.clone(), incarnation: request.session_incarnation, agent: request.agent_id.clone(), group: id.clone(), epoch: request.segment_epoch, group_gen };
                        state.cooldowns.retain(|c| c.until > now_ms());
                        let eligible: Vec<_> = candidates.into_iter().filter(|(_, _, provider)| Self::cooling(&state, id, Some(logical_model), provider).is_none()).collect();
                        if eligible.is_empty() {
                            FirstPass::Done(Err(unavailable()))
                        } else {
                            let plan = self.plan_selection(&state, group, &members, request, segment_strategy, generation, group_gen, &seg_id, &eligible);
                            let missing: Vec<String> = if ratio_pref && matches!(plan.choice, PlanChoice::Rank) {
                                eligible.iter()
                                    .filter(|(m, _, p)| p.usage_identity().is_some() && ratios.get(m).copied().flatten().is_none())
                                    .map(|(m, _, _)| m.clone())
                                    .collect()
                            } else { Vec::new() };
                            if !missing.is_empty() && registry.usage().is_some() {
                                // Release the router lock before the query wave's first `.await`.
                                FirstPass::Wave { group_gen, members: missing }
                            } else {
                                FirstPass::Done(self.reserve_with_plan(&mut state, group, request, seg_id, generation, effective_window, strategy, preference.as_deref(), eligible, &buckets, &ratios, plan))
                            }
                        }
                    }
                }
            }
        }; // state guard dropped here, before any query `.await`.

        let (group_gen, query_members) = match first {
            FirstPass::Done(result) => return result,
            FirstPass::Wave { group_gen, members } => (group_gen, members),
        };
        if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
        let service = registry.usage().ok_or_else(unavailable)?;
        query_wave(service, scope, query_members).await?;
        if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }

        // BAL-API-03 post-await revalidation: synchronous config/registry/quota sampling BEFORE taking state.
        let groups_after = self.group_configs();
        let group_after = groups_after.get(id);
        let members_after = group_after.map(|g| self.members(g)).unwrap_or_default();
        let generation_after = registry.generation();
        let mut buckets_after: HashMap<String, Bucket> = HashMap::new();
        for (member, provider) in &members_after {
            buckets_after.insert(member.clone(), match provider.usage_identity() {
                Some(identity) => Bucket::Account(identity),
                None => Bucket::Member(member.clone()),
            });
        }
        let mut prepared: Vec<(String, String, Arc<dyn LlmProvider>, bool)> = Vec::new();
        let mut ratios_after: HashMap<String, Option<f64>> = HashMap::new();
        if let Some(group_after) = group_after {
            for (member, provider) in &members_after {
                if !request.physical_candidates.contains(member) || request.excluded_members.contains(member) { continue; }
                let Some(model) = config::model(group_after, logical_model, member)? else { continue; };
                let (excluded, ratio) = self.quota(group_after, provider, model);
                let known = if provider.usage_identity().is_some() { ratio.filter(|r| r.is_finite()) } else { None };
                ratios_after.insert(member.clone(), known);
                prepared.push((member.clone(), model.to_owned(), provider.clone(), excluded));
            }
        }

        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.sealed { return Err(unavailable()); }
        Self::sync_groups(&mut state, &groups_after);
        if group_after.is_none() || state.group_epochs.get(id).copied() != Some(group_gen) { return Err(unavailable()); }
        Self::sync_incarnation(&mut state, &request.session_id, request.session_incarnation);
        if state.incarnations.get(&request.session_id).copied() != Some(request.session_incarnation) { return Err(unavailable()); }
        state.cooldowns.retain(|c| c.until > now_ms());
        let group_after = group_after.expect("checked group_after presence");
        let eligible: Vec<_> = prepared.into_iter()
            .filter(|(_, _, provider, excluded)| !excluded && Self::cooling(&state, id, Some(logical_model), provider).is_none())
            .map(|(m, model, p, _)| (m, model, p))
            .collect();
        if eligible.is_empty() { return Err(unavailable()); }
        let seg_id = SegIdentity { session: request.session_id.clone(), incarnation: request.session_incarnation, agent: request.agent_id.clone(), group: id.clone(), epoch: request.segment_epoch, group_gen };
        let plan = self.plan_selection(&state, group_after, &members_after, request, segment_strategy, generation_after, group_gen, &seg_id, &eligible);
        self.reserve_with_plan(&mut state, group_after, request, seg_id, generation_after, effective_window, strategy, preference.as_deref(), eligible, &buckets_after, &ratios_after, plan)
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
        let registry_generation = self.generation();
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        // Removing the entry releases only still-outstanding reservation weight; Attempt guards own transferred units.
        let Some(reservation) = state.reservations.remove(&selection.reservation) else { return; };
        let committed_seg = if reservation.segment_scoped && !reservation.native_pinned {
            (|state: &mut State| -> bool {
                let Some(revision) = committed else { return false; };
                let Some(seg_id) = reservation.seg_id.clone() else { return false; };
                let epoch_key = (seg_id.session.clone(), seg_id.agent.clone(), seg_id.group.clone(), seg_id.incarnation);
                // Spec: PROTO-API-05 — sole segment adoption point with incarnation, epoch and group-generation fences.
                if state.incarnations.get(&seg_id.session).copied() != Some(seg_id.incarnation)
                    || state.group_epochs.get(&seg_id.group).copied() != Some(seg_id.group_gen)
                    || state.current_epoch.get(&epoch_key).copied() != Some(seg_id.epoch) { return false; }
                let key = SegBindingKey { seg: seg_id, model: reservation.binding_model.clone() };
                if state.seg_committed.get(&key).is_some_and(|old| revision <= *old) { return false; }
                let prior = state.segments.get(&key).map(|b| b.member.clone());
                state.seg_committed.insert(key.clone(), revision);
                state.segments.insert(key.clone(), SegmentBinding { member: reservation.member.clone(), logical_model: reservation.logical_model.clone(), native_segment: true });
                // Only a newest committed rebind transfers live active-segment attribution; stale settles never touch it.
                if let Some((member, _)) = state.active_segments.get_mut(&key.seg) { *member = reservation.member.clone(); }
                let consume = state.intents.get(&key).is_some_and(|intent| {
                    intent.incarnation == key.seg.incarnation && intent.group_gen == key.seg.group_gen
                        && intent.generation == registry_generation
                        && selection.physical_provider == intent.desired
                        && prior.as_deref().map_or(true, |p| p == intent.expected || p == intent.desired)
                });
                if consume { state.intents.remove(&key); }
                true
            })(&mut state)
        } else { false };
        // O(1) per-settle token retirement: retain only one live adoption token per segment identity (committed adoption wins).
        if reservation.segment_scoped && !reservation.native_pinned {
            if let Some(seg_id) = reservation.seg_id.filter(|seg| seg_identity_live(&state, seg)) {
                match state.seg_retained.get(&seg_id).copied() {
                    Some((_, true)) if !committed_seg => {
                        // Keep the committed adoption token; never let settle(None)/stale settle evict it or touch other tokens.
                    }
                    _ => {
                        if let Some((old_token, _)) = state.seg_retained.insert(seg_id.clone(), (selection.reservation, committed_seg)) {
                            if old_token != selection.reservation { state.seg_tokens.remove(&old_token); }
                        }
                        state.seg_tokens.insert(selection.reservation, seg_id);
                    }
                }
            }
        } else if let Some(revision) = committed.filter(|_| !reservation.native_pinned).filter(|rev| state.committed.get(&reservation.key).map_or(true, |version| rev > version)) {
            state.committed.insert(reservation.key.clone(), revision);
            if let Some(seg_id) = reservation.seg_id.clone() {
                let mirror_key = SegBindingKey { seg: seg_id, model: reservation.binding_model.clone() };
                state.segments.insert(mirror_key, SegmentBinding { member: reservation.member.clone(), logical_model: reservation.logical_model.clone(), native_segment: false });
            }
            if reservation.key.2.is_none() { state.primary_models.insert((reservation.key.0.clone(), reservation.key.1.clone()), reservation.logical_model.clone()); }
            state.allocations.insert(reservation.key, Allocation { member: reservation.member, incarnation: reservation.incarnation });
        }
    }

    // Spec: PROTO-API-05 — one-lock reservation-to-attempt handoff and refcounted segment guards.
    fn retain_load(&self, selection: &RouteSelection, scope: RouteLoadScope) -> Option<Arc<dyn RouteLoadGuard>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match scope {
            RouteLoadScope::Attempt => {
                if let Some(reservation) = state.reservations.get_mut(&selection.reservation) {
                    reservation.outstanding = false;
                }
                *state.attempt_load.entry(selection.physical_provider.clone()).or_insert(0) += 1;
                Some(Arc::new(LoadGuard { state: Arc::downgrade(&self.state), kind: LoadGuardKind::Attempt(selection.physical_provider.clone()) }))
            }
            RouteLoadScope::Segment => {
                let identity = state.reservations.get(&selection.reservation).and_then(|r| r.seg_id.clone())
                    .or_else(|| state.seg_tokens.get(&selection.reservation).cloned())?;
                if !seg_identity_live(&state, &identity) { return None; }
                // Fresh entry (active count was zero) restores attribution from the committed binding when present.
                let member = state.segments.get(&SegBindingKey { seg: identity.clone(), model: selection.preference.model.clone() })
                    .or_else(|| state.segments.get(&SegBindingKey { seg: identity.clone(), model: None }))
                    .map(|b| b.member.clone())
                    .unwrap_or_else(|| selection.physical_provider.clone());
                state.active_segments.entry(identity.clone())
                    .and_modify(|(_, count)| *count += 1)
                    .or_insert((member, 1));
                Some(Arc::new(LoadGuard { state: Arc::downgrade(&self.state), kind: LoadGuardKind::Segment(identity) }))
            }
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
