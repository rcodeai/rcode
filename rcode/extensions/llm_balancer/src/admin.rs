//! Constrained administration of live virtual-provider bindings.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope, ScopeId};
use rcode_protocol::{BalanceBinding, BalanceGroup, BalanceService, ModelSpec, RebalanceOutcome, RouteMoveResult, RoutePreference, RoutePreferenceMove, RoutePreferenceRuntime, SessionId};

use crate::{config, scheduler::Balancer};

#[derive(Clone)]
struct Binding {
    session: usize,
    old: String,
    options: Vec<String>,
}

const PLANNER_WORK_LIMIT: usize = 2_000_000;
const PLANNER_DEPTH_LIMIT: usize = 128;

struct Budget<'a> { remaining: usize, cancelled: &'a dyn Fn() -> bool }
impl Budget<'_> {
    fn spend(&mut self, work: usize) -> CoreResult<()> {
        if (self.cancelled)() { return Err(CoreError::Cancelled); }
        self.remaining = self.remaining.checked_sub(work).ok_or_else(|| CoreError::Config("balance plan exceeds the exact planning work limit".into()))?;
        Ok(())
    }
}
struct CancelPlanning(Arc<AtomicBool>);
impl Drop for CancelPlanning {
    fn drop(&mut self) { self.0.store(true, Ordering::Relaxed); }
}

#[derive(Clone)]
struct Edge { to: usize, reverse: usize, capacity: i32, cost: i64 }
fn edge(graph: &mut [Vec<Edge>], from: usize, to: usize, cost: i64) {
    let a = graph[from].len();
    let b = graph[to].len();
    graph[from].push(Edge { to, reverse: b, capacity: 1, cost });
    graph[to].push(Edge { to: from, reverse: a, capacity: 0, cost: -cost });
}

// A single binding per session is a convex-cost bipartite flow. The residual
// graph allows earlier choices to be revised without enumerating assignments.
fn flow_plan(bindings: &[Binding], members: &[String], fixed: &[BTreeMap<usize, usize>], budget: &mut Budget<'_>) -> CoreResult<Vec<String>> {
    let n = bindings.len();
    budget.spend(n.saturating_mul(members.len()).saturating_add(n).saturating_add(members.len()).saturating_add(1))?;
    let source = 0;
    let first_binding = 1;
    let first_member = first_binding + n;
    let first_virtual = first_member + members.len();
    let virtual_members: Vec<_> = bindings.iter().flat_map(|binding| binding.options.iter().filter_map(move |option| {
        let j = members.binary_search(option).expect("member belongs to plan");
        fixed[j].contains_key(&binding.session).then_some(j)
    })).collect();
    let sink = first_virtual + virtual_members.len();
    let mut graph = vec![Vec::new(); sink + 1];
    let total = n + fixed.iter().map(BTreeMap::len).sum::<usize>();
    let total = i64::try_from(total).map_err(|_| CoreError::Config("balance plan exceeds the exact planning work limit".into()))?;
    let weight = (members.len() as i64).checked_mul(total).and_then(|v| v.checked_mul(total)).and_then(|v| v.checked_add(1)).ok_or_else(|| CoreError::Config("balance plan exceeds the exact planning work limit".into()))?;
    let mut virtual_index = 0;
    for (i, binding) in bindings.iter().enumerate() {
        edge(&mut graph, source, first_binding + i, 0);
        for option in &binding.options {
            let j = members.binary_search(option).expect("member belongs to plan");
            let target = if fixed[j].contains_key(&binding.session) {
                let target = first_virtual + virtual_index;
                virtual_index += 1;
                edge(&mut graph, target, sink, 0);
                target
            } else { first_member + j };
            edge(&mut graph, first_binding + i, target, if *option == binding.old { weight } else { 0 });
        }
    }
    for j in 0..members.len() {
        for load in fixed[j].len()..fixed[j].len() + n { edge(&mut graph, first_member + j, sink, (2 * load + 1) as i64); }
    }
    for _ in 0..n {
        let mut distance = vec![i64::MAX; graph.len()];
        let mut previous = vec![None; graph.len()];
        distance[source] = 0;
        for _ in 1..graph.len() {
            budget.spend(graph.iter().map(Vec::len).sum::<usize>().saturating_add(graph.len()))?;
            let mut changed = false;
            for u in 0..graph.len() {
                if distance[u] == i64::MAX { continue; }
                for (index, e) in graph[u].iter().enumerate() {
                    if e.capacity > 0 && distance[e.to] > distance[u] + e.cost {
                        distance[e.to] = distance[u] + e.cost;
                        previous[e.to] = Some((u, index));
                        changed = true;
                    }
                }
            }
            if !changed { break; }
        }
        let mut v = sink;
        while v != source {
            let (u, index) = previous[v].expect("every binding has an option");
            let reverse = graph[u][index].reverse;
            graph[u][index].capacity -= 1;
            graph[v][reverse].capacity += 1;
            v = u;
        }
    }
    Ok((0..n).map(|i| {
        let e = graph[first_binding + i].iter().find(|e| e.to >= first_member && e.to < sink && e.capacity == 0).expect("assigned binding");
        let member = if e.to < first_virtual { e.to - first_member } else { virtual_members[e.to - first_virtual] };
        members[member].clone()
    }).collect())
}

// Multiple bindings of the same session share a unit of load when they land on
// the same member. Search that exceptional case exactly, pruning by changes.
fn plan(bindings: &[Binding], fixed: &[(usize, String)], budget: &mut Budget<'_>) -> CoreResult<Vec<String>> {
    budget.spend(bindings.len().saturating_add(fixed.len()).saturating_add(bindings.iter().map(|b| b.options.len()).sum::<usize>()))?;
    let members: Vec<_> = bindings.iter().flat_map(|b| b.options.iter().cloned()).chain(fixed.iter().map(|(_, member)| member.clone())).collect::<BTreeSet<_>>().into_iter().collect();
    let mut sizes = BTreeMap::new();
    for binding in bindings { *sizes.entry(binding.session).or_insert(0usize) += 1; }
    let complex: Vec<_> = bindings.iter().enumerate().filter(|(_, b)| sizes[&b.session] > 1).map(|(i, b)| (i, b.clone())).collect();
    let simple: Vec<_> = bindings.iter().enumerate().filter(|(_, b)| sizes[&b.session] == 1).map(|(i, b)| (i, b.clone())).collect();
    if complex.len() > PLANNER_DEPTH_LIMIT { return Err(CoreError::Config("balance plan exceeds the exact planning depth limit".into())); }
    struct Search<'a, 'b> {
        complex: &'a [(usize, Binding)], simple: &'a [(usize, Binding)], members: &'a [String],
        counts: Vec<BTreeMap<usize, usize>>, current: Vec<String>,
        best: Vec<String>, best_changes: usize, best_square: usize, found: bool,
        memo: HashMap<(usize, Vec<Vec<usize>>), usize>, budget: &'a mut Budget<'b>,
    }
    impl Search<'_, '_> {
        fn visit(&mut self, i: usize, changes: usize) -> CoreResult<()> {
            self.budget.spend(1usize.saturating_add(self.counts.len()).saturating_add(self.counts.iter().map(BTreeMap::len).sum::<usize>()))?;
            if self.found && changes + self.complex.len() - i + self.simple.len() < self.best_changes { return Ok(()); }
            let state = (i, self.counts.iter().map(|c| c.keys().copied().collect()).collect());
            if self.memo.get(&state).is_some_and(|old| *old >= changes) { return Ok(()); }
            self.memo.insert(state, changes);
            if i == self.complex.len() {
                let singles: Vec<_> = self.simple.iter().map(|(_, b)| b.clone()).collect();
                let assigned = flow_plan(&singles, self.members, &self.counts, self.budget)?;
                let fixed: Vec<_> = self.counts.iter().map(BTreeMap::len).collect();
                let mut loads = fixed;
                let mut changes = changes;
                for ((_, binding), destination) in self.simple.iter().zip(&assigned) {
                    let member = self.members.binary_search(destination).expect("member belongs to plan");
                    if !self.counts[member].contains_key(&binding.session) { loads[member] += 1; }
                    changes += usize::from(*destination != binding.old);
                }
                let square = loads.iter().map(|load| load * load).sum();
                if !self.found || changes > self.best_changes || (changes == self.best_changes && square < self.best_square) {
                    self.found = true; self.best_changes = changes; self.best_square = square;
                    for ((index, _), destination) in self.complex.iter().zip(&self.current) { self.best[*index] = destination.clone(); }
                    for ((index, _), destination) in self.simple.iter().zip(assigned) { self.best[*index] = destination; }
                }
                return Ok(());
            }
            let binding = self.complex[i].1.clone();
            for option in &binding.options {
                let member = self.members.binary_search(option).expect("member belongs to plan");
                *self.counts[member].entry(binding.session).or_default() += 1;
                self.current.push(option.clone());
                self.visit(i + 1, changes + usize::from(*option != binding.old))?;
                self.current.pop();
                let count = self.counts[member].get_mut(&binding.session).expect("count exists");
                *count -= 1;
                if *count == 0 { self.counts[member].remove(&binding.session); }
            }
            Ok(())
        }
    }
    let mut counts = vec![BTreeMap::new(); members.len()];
    for (session, member) in fixed { counts[members.binary_search(member).expect("fixed member belongs to plan")].insert(*session, 1); }
    let mut search = Search { complex: &complex, simple: &simple, members: &members, counts, current: Vec::new(), best: vec![String::new(); bindings.len()], best_changes: 0, best_square: 0, found: false, memo: HashMap::new(), budget };
    search.visit(0, 0)?;
    Ok(search.best)
}

#[async_trait]
impl BalanceService for Balancer {
    async fn show(&self, scope: &Scope, group_id: Option<&str>, focused_session: Option<&SessionId>) -> CoreResult<Vec<BalanceGroup>> {
        let _admission = self.admit_admin()?;
        let groups = self.group_configs();
        if group_id.is_some_and(|id| !groups.contains_key(id)) { return Err(CoreError::Config("unknown balanced provider".into())); }
        let snapshots = scope.require_service::<dyn RoutePreferenceRuntime>()?.snapshots(scope).await?;
        let mut result = Vec::new();
        for (id, group) in groups {
            if group_id.is_some_and(|wanted| wanted != id) { continue; }
            let session_count = self.group_session_count(&id);
            let members = self.member_snapshot(&id);
            let focused_binding = focused_session.and_then(|session| snapshots.iter().find(|s| &s.session_id == session)).and_then(|s| {
                let p = s.preferences.iter().find(|p| p.group == id && p.model.is_none() && self.has_allocation(&s.session_id, p))?;
                if !members.iter().any(|member| member.id == p.member) { return None; }
                let model = self.primary_model(&s.session_id, &id)?;
                let physical_model = config::model(&group, &model, &p.member).ok().flatten()?;
                Some(BalanceBinding { logical: ModelSpec { provider: id.clone(), model: model.clone(), thinking_level: None }, physical_provider: p.member.clone(), physical_model: physical_model.to_owned() })
            });
            result.push(BalanceGroup { members, id, strategy: group.strategy, session_count, focused_binding });
        }
        Ok(result)
    }

    async fn rebalance(&self, scope: &Scope, group_id: Option<&str>) -> CoreResult<RebalanceOutcome> {
        let _admission = self.admit_admin()?;
        let generation = self.generation();
        let groups = self.group_configs();
        if group_id.is_some_and(|id| !groups.contains_key(id)) { return Err(CoreError::Config("unknown balanced provider".into())); }
        let runtime = scope.require_service::<dyn RoutePreferenceRuntime>()?;
        let snapshots = runtime.snapshots(scope).await?;
        let allocations = self.planner_snapshot();
        let mut prep_work = snapshots.len().saturating_add(allocations.len());
        if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
        if prep_work > PLANNER_WORK_LIMIT { return Err(CoreError::Config("balance plan exceeds the exact planning work limit".into())); }
        let allocated: HashSet<_> = allocations.iter().filter(|entry| !entry.4).map(|(session, group, member, model, _)| (session, group, member, model)).collect();
        let mut sessions: HashMap<SessionId, usize> = snapshots.iter().enumerate().map(|(i, s)| (s.session_id.clone(), i)).collect();
        for (session, _, _, _, _) in &allocations {
            let next = sessions.len();
            sessions.entry(session.clone()).or_insert(next);
        }
        let mut legacy_inputs = Vec::new();
        let mut segment_inputs = Vec::new();
        for (id, group) in groups.iter().filter(|(id, _)| group_id.is_none_or(|wanted| wanted == id.as_str())) {
            if scope.cancellation().is_cancelled() { return Err(CoreError::Cancelled); }
            prep_work = prep_work.saturating_add(allocations.len()).saturating_add(snapshots.iter().map(|s| s.preferences.len() + 1).sum::<usize>());
            if prep_work > PLANNER_WORK_LIMIT { return Err(CoreError::Config("balance plan exceeds the exact planning work limit".into())); }
            if group.strategy == "cache_aware" {
                // BAL-API-05: fixed/unmovable loads come from live active segments plus reservations.
                let entries = self.segment_admin_entries(id);
                let base_loads = self.segment_base_loads(id);
                let mut fixed_count = 0u64;
                let mut movable = Vec::new();
                let mut bindings = Vec::new();
                for entry in entries {
                    if entry.fixed {
                        fixed_count += 1;
                        continue;
                    }
                    let mut options = self.eligible_members(id, Some(&entry.logical_model));
                    options.sort(); options.dedup();
                    if options.is_empty() { options.push(entry.member.clone()); }
                    let session = bindings.len();
                    bindings.push(Binding { session, old: entry.member.clone(), options });
                    movable.push(entry);
                }
                let members: Vec<String> = bindings.iter().flat_map(|b| b.options.iter().cloned()).collect::<BTreeSet<_>>().into_iter().collect();
                let fixed_maps: Vec<BTreeMap<usize, usize>> = members.iter().map(|m| {
                    let count = base_loads.get(m).copied().unwrap_or(0);
                    (0..count).map(|k| (usize::MAX - k, 1usize)).collect()
                }).collect();
                prep_work = prep_work.saturating_add(movable.len().saturating_mul(members.len()));
                if prep_work > PLANNER_WORK_LIMIT { return Err(CoreError::Config("balance plan exceeds the exact planning work limit".into())); }
                segment_inputs.push((bindings, members, fixed_maps, movable, fixed_count));
                continue;
            }
            let mut bindings = Vec::new();
            let mut preferences = Vec::new();
            for (session, snapshot) in snapshots.iter().enumerate() {
                for preference in snapshot.preferences.iter().filter(|p| &p.group == id && allocated.contains(&(&snapshot.session_id, id, &p.member, &p.model))) {
                    let primary_model = if preference.model.is_none() { self.primary_model(&snapshot.session_id, id) } else { None };
                    let model = preference.model.as_deref().or(primary_model.as_deref());
                    let mut options = if model.is_some() { self.eligible_members(id, model) } else { Vec::new() };
                    options.sort(); options.dedup();
                    if options.is_empty() { options.push(preference.member.clone()); }
                    bindings.push(Binding { session, old: preference.member.clone(), options });
                    preferences.push(preference.clone());
                }
            }
            let movable: HashSet<_> = bindings.iter().zip(&preferences).map(|(binding, preference)| (&snapshots[binding.session].session_id, &preference.member, &preference.model)).collect();
            let fixed: Vec<_> = allocations.iter().filter(|(session, group, member, model, reservation)| {
                group == id && (*reservation || !movable.contains(&(session, member, model)))
            }).map(|(session, _, member, _, _)| (sessions[session], member.clone())).collect();
            legacy_inputs.push((bindings, preferences, fixed));
        }
        let stopped = Arc::new(AtomicBool::new(false));
        let _cancel = CancelPlanning(stopped.clone());
        let cancellation = scope.cancellation().clone();
        let worker_cancel = cancellation.clone();
        let task = tokio::task::spawn_blocking(move || {
            let cancelled = || stopped.load(Ordering::Relaxed) || worker_cancel.is_cancelled();
            let mut budget = Budget { remaining: PLANNER_WORK_LIMIT.saturating_sub(prep_work), cancelled: &cancelled };
            let mut plans = Vec::with_capacity(legacy_inputs.len());
            for (bindings, preferences, fixed) in legacy_inputs {
                let destinations = plan(&bindings, &fixed, &mut budget)?;
                plans.push((bindings, preferences, destinations));
            }
            let mut seg_plans = Vec::with_capacity(segment_inputs.len());
            for (bindings, members, fixed_maps, movable, fixed_count) in segment_inputs {
                budget.spend(bindings.len().saturating_mul(members.len()))?;
                let destinations = flow_plan(&bindings, &members, &fixed_maps, &mut budget)?;
                seg_plans.push((movable, destinations, fixed_count));
            }
            Ok::<_, CoreError>((plans, seg_plans))
        });
        let (plans, seg_plans) = tokio::select! {
            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
            result = task => result.map_err(|_| CoreError::Config("balance planner task failed".into()))??,
        };
        let mut outcome = RebalanceOutcome::default();
        for (movable, destinations, fixed_count) in seg_plans {
            outcome.unchanged += fixed_count;
            for (entry, destination) in movable.iter().zip(destinations) {
                if destination == entry.member || !self.queue_segment_intent(&entry.key, &destination, generation) {
                    outcome.unchanged += 1;
                } else {
                    outcome.pending += 1;
                }
            }
        }
        for (bindings, preferences, destinations) in plans {
            for ((binding, preference), destination) in bindings.iter().zip(preferences).zip(destinations) {
                if destination == preference.member { outcome.unchanged += 1; continue; }
                let original = &snapshots[binding.session];
                let current = runtime.snapshots(scope).await?;
                let Some(snapshot) = current.iter().find(|s| s.session_id == original.session_id && s.incarnation == original.incarnation) else { outcome.unchanged += 1; continue; };
                let proposal = RoutePreferenceMove { session_id: snapshot.session_id.clone(), incarnation: snapshot.incarnation, revision: snapshot.revision, generation, expected: Some(preference.clone()), replacement: RoutePreference { member: destination, ..preference } };
                self.register_admin_move(&proposal);
                match runtime.apply_move(scope, proposal.clone()).await {
                    Ok(RouteMoveResult::Moved) => outcome.moved += 1,
                    Ok(RouteMoveResult::Pending) => outcome.pending += 1,
                    Ok(RouteMoveResult::Stale) => { self.unregister_admin_move(&proposal); outcome.unchanged += 1; }
                    Err(error) => { self.unregister_admin_move(&proposal); return Err(error); }
                }
            }
        }
        Ok(outcome)
    }

    fn validate_move(&self, proposed: &RoutePreferenceMove) -> bool {
        let replacement = &proposed.replacement;
        let primary_model = if replacement.model.is_none() { self.primary_model(&proposed.session_id, &replacement.group) } else { None };
        let model = replacement.model.as_deref().or(primary_model.as_deref());
        proposed.expected.as_ref().is_some_and(|old| old.group == replacement.group && old.model == replacement.model && old.member != replacement.member)
            && self.validate_admin_move(proposed)
            && model.is_some()
            && self.eligible_members(&replacement.group, model).contains(&replacement.member)
    }

    fn move_applied(&self, proposed: &RoutePreferenceMove, revision: u64) -> bool { self.apply_admin_move(proposed, revision) }

    fn session_closed(&self, session_id: &SessionId, incarnation: ScopeId) { self.session_closed_index(session_id, incarnation); }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn binding(session: usize, old: &str, options: &[&str]) -> Binding {
        Binding { session, old: old.into(), options: options.iter().map(|s| (*s).into()).collect() }
    }
    fn solve(bindings: &[Binding], fixed: &[(usize, String)]) -> Vec<String> {
        plan(bindings, fixed, &mut Budget { remaining: PLANNER_WORK_LIMIT, cancelled: &|| false }).unwrap()
    }
    #[test]
    fn maximizes_changes_before_balancing() {
        let inputs = vec![binding(0, "a", &["a", "b"]), binding(1, "a", &["a", "b"]), binding(2, "b", &["b"])];
        assert_eq!(solve(&inputs, &[]), vec!["b", "b", "b"]);
    }
    #[test]
    fn balances_equal_change_plans() {
        let inputs = vec![binding(0, "a", &["b", "c"]), binding(1, "a", &["b", "c"]), binding(2, "a", &["b", "c"])];
        let result = solve(&inputs, &[]);
        assert_eq!(result.iter().filter(|s| *s == "b").count().abs_diff(result.iter().filter(|s| *s == "c").count()), 1);
    }
    #[test]
    fn shared_session_counts_once_per_member() {
        let inputs = vec![binding(0, "a", &["b", "c"]), binding(0, "a", &["b", "c"]), binding(1, "a", &["b"]), binding(2, "a", &["c"])];
        let result = solve(&inputs, &[]);
        assert_eq!(result[0], result[1]);
    }
    #[test]
    fn fixed_reservations_count_distinct_sessions() {
        let inputs = vec![binding(0, "a", &["b", "c"]), binding(1, "a", &["b", "c"])];
        let fixed = vec![(0, "b".to_string()), (3, "b".to_string()), (2, "c".to_string()), (2, "c".to_string())];
        let result = solve(&inputs, &fixed);
        assert_eq!(result[0], "b");
        assert_eq!(result[1], "c");
    }
    #[test]
    fn rejects_plans_over_budget_and_honors_cancellation() {
        let inputs = vec![binding(0, "a", &["a", "b"])];
        let limited = plan(&inputs, &[], &mut Budget { remaining: 0, cancelled: &|| false });
        assert!(matches!(limited, Err(CoreError::Config(_))));
        let cancelled = plan(&inputs, &[], &mut Budget { remaining: PLANNER_WORK_LIMIT, cancelled: &|| true });
        assert!(matches!(cancelled, Err(CoreError::Cancelled)));
    }
}
