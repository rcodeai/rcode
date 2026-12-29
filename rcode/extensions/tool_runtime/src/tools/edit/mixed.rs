//! Ordered independent edit units for virtual and mixed requests.

use super::{apply, disk_unit, display::EditDisplay, policy, virtual_edit, EditState};
use crate::tools::fs::{self, AuthorizedFile};
use crate::virtual_access::{self, AuthorizedVirtual};
use crate::virtual_output::{envelope, mark_virtual_dispatch, TargetResult};
use omp_edit::path_policy::PathPolicy;
use omp_edit::{ArgSnapshot, EditMode, EditUnit, Inspection, Location};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{parse_virtual_target, FileOperation, ToolPresentationHandle, VirtualFileFeedback, VirtualFileInstanceId, WorkspacePolicy};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

static DIRECT_EDIT_ID: AtomicU64 = AtomicU64::new(0);

fn validate_destinations(path: &str, destinations: &[String]) -> Result<(), (rcode_core::CoreError, Vec<String>)> {
    let source = parse_virtual_target(path).map_err(|error| (error, Vec::new()))?;
    let mut rejected = Vec::new();
    let mut first_error = None;
    for path in destinations {
        match parse_virtual_target(path) {
            Ok(destination) => {
                let same_domain = match (&source, &destination) {
                    (None, None) => true,
                    (Some(source), Some(destination)) => source.prefix.eq_ignore_ascii_case(destination.prefix),
                    _ => false,
                };
                if !same_domain {
                    rejected.push(path.clone());
                    first_error.get_or_insert_with(|| policy::tool_error("edit moves cannot cross target domains"));
                }
            }
            Err(error) => {
                rejected.push(path.clone());
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err((error, rejected)),
        None => Ok(()),
    }
}

fn key(path: &str, policy: &PathPolicy) -> String {
    match parse_virtual_target(path) {
        Ok(Some(target)) => format!("virtual:{}:{}", target.prefix.to_ascii_lowercase(), target.path),
        Ok(None) => policy.resolve(path, &HashMap::new()).map(|resolved| format!("disk:{}", resolved.location.display()))
            .unwrap_or_else(|_| format!("disk:{path}")),
        Err(_) => format!("invalid:{path}"),
    }
}
fn endpoint_destinations(
    unit: &EditUnit<'_>,
    rejected: &[String],
    effects: &apply::EndpointEffects,
    path_policy: &PathPolicy,
) -> HashSet<String> {
    if !rejected.is_empty() {
        rejected.iter().map(|path| key(path, path_policy)).collect()
    } else if !effects.attempted.is_empty() {
        effects.attempted.iter().filter(|path| *path != &unit.path).map(|path| key(path, path_policy)).collect()
    } else {
        unit.move_to.iter().map(|path| key(path, path_policy)).collect()
    }
}

fn canonicalize_endpoints(
    keys: &mut Vec<String>,
    source: String,
    destinations: HashSet<String>,
    committed: HashSet<String>,
    aliases: &HashMap<String, String>,
) -> (String, HashSet<String>, HashSet<String>) {
    let canonicalize = |identity: String| aliases.get(&identity).cloned().unwrap_or(identity);
    for identity in keys.iter_mut() { *identity = canonicalize(std::mem::take(identity)); }
    let mut seen = HashSet::new();
    keys.retain(|identity| seen.insert(identity.clone()));
    (canonicalize(source), destinations.into_iter().map(&canonicalize).collect(), committed.into_iter().map(canonicalize).collect())
}

fn aggregate_endpoints(
    keys: Vec<String>,
    source: &str,
    destinations: &HashSet<String>,
    committed: &HashSet<String>,
    result: &CoreResult<String>,
    result_indices: &HashMap<String, usize>,
    results: &mut [TargetResult],
    feedbacks: &mut [Option<VirtualFileFeedback>],
    target_feedback: Option<&str>,
    feedback: Option<&VirtualFileFeedback>,
    content_withheld: bool,
    active_results: &mut HashSet<usize>,
    failed: &mut HashSet<String>,
) {
    for identity in keys {
        let index = result_indices[&identity];
        let was_committed = committed.contains(&identity);
        if identity != source && !was_committed && (result.is_ok() || !destinations.contains(&identity)) { continue; }
        active_results.insert(index);
        let last_feedback = if target_feedback == Some(identity.as_str()) {
            feedback.filter(|value| !value.is_empty()).cloned()
        } else {
            None
        };
        match result {
            Ok(output) => {
                if content_withheld {
                    results[index].output = None;
                } else if let Some(existing) = results[index].output.as_mut() {
                    existing.push_str("\n\n");
                    existing.push_str(output);
                } else {
                    results[index].output = Some(output.clone());
                }
                feedbacks[index] = last_feedback;
            }
            Err(_) if was_committed => { feedbacks[index] = last_feedback; }
            Err(error) => {
                failed.insert(identity);
                results[index].status = "failure".into();
                results[index].error = Some(error.to_string());
                feedbacks[index] = None;
            }
        }
    }
}


enum PreAuthorization {
    Disk(Arc<AuthorizedFile>),
    Virtual(AuthorizedVirtual),
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum UniqueIdentity {
    Disk(PathBuf),
    Virtual(VirtualFileInstanceId, String, String),
}

pub(super) fn contains_virtual(inspection: &Inspection) -> bool {
    let virtual_candidate = |path: &str| !matches!(parse_virtual_target(path), Ok(None));
    inspection.paths.iter().any(|path| virtual_candidate(path))
        || inspection.file_ops.iter().any(|operation| match operation {
            omp_edit::FileOpIntent::Delete { path } => virtual_candidate(path),
            omp_edit::FileOpIntent::Move { from, to } => virtual_candidate(from) || virtual_candidate(to),
        })
}

pub(super) fn plan_contains_virtual(units: &[EditUnit<'_>]) -> bool {
    units.iter().any(|unit| {
        std::iter::once(&unit.path).chain(&unit.destinations)
            .any(|path| !matches!(parse_virtual_target(path), Ok(None)))
    })
}

/// Replaces malformed-virtual-target failures with the two-line actionable diagnostic.
///
/// Spec: TOOL-API-06, PROTO-API-04
fn enrich_malformed_results(scope: &Scope, mut results: Vec<TargetResult>) -> Vec<TargetResult> {
    for result in &mut results {
        if result.status == "failure" && parse_virtual_target(&result.path).is_err() {
            result.error = Some(crate::virtual_access::malformed_target_message(scope, &result.path));
        }
    }
    results
}

pub(super) async fn execute(
    state: &EditState,
    scope: &Scope,
    workspace: &WorkspacePolicy,
    mode: EditMode,
    snapshot: &ArgSnapshot,
    plan: Result<Vec<EditUnit<'_>>, omp_edit::error::EditError>,
    path_policy: &PathPolicy,
    inspection: &Inspection,
    call_id: &str,
    description: Option<&str>,
    presentation: Option<&ToolPresentationHandle>,
) -> CoreResult<String> {
    mark_virtual_dispatch();
    let direct = presentation.is_none();
    let execution_id = presentation.map(|handle| handle.snapshot().execution_id)
        .unwrap_or_else(|| format!("virtual-edit-direct-{}", DIRECT_EDIT_ID.fetch_add(1, Ordering::Relaxed)));
    let mut display = presentation.map(|_| EditDisplay::default());
    if let Some(display) = display.as_mut() {
        display.mark_virtual();
    }
    let units = match plan {
        Ok(units) => units,
        Err(error) => {
            let mut seen = HashSet::new();
            let results = inspection.paths.iter().filter(|path| seen.insert(key(path, &path_policy)))
                .map(|path| TargetResult { path: path.clone(), status: "failure".into(), output: None, error: Some(error.to_string()), truncated: false, feedback: None }).collect();
            let results = enrich_malformed_results(scope, results);
            if let (Some(presentation), Some(display)) = (presentation, display) {
                if let Some(extra) = display.into_extra() {
                    let _ = presentation.submit_extra(extra);
                }
            }
            return Ok(envelope(results, workspace.max_output_bytes));
        }
    };
    let mut preflight: Vec<Option<Result<PreAuthorization, String>>> = (0..units.len()).map(|_| None).collect();
    let mut preflight_resolved: Vec<Vec<(String, PathBuf)>> = (0..units.len()).map(|_| Vec::new()).collect();
    let mut unique_keys: Vec<Option<UniqueIdentity>> = vec![None; units.len()];
    if units.iter().filter(|unit| unit.requires_unique_target()).count() > 1 {
        for (index, unit) in units.iter().enumerate().filter(|(_, unit)| unit.requires_unique_target()) {
            if let Err((error, _)) = validate_destinations(&unit.path, &unit.destinations) {
                preflight[index] = Some(Err(error.to_string()));
                continue;
            }
            let authorized = match parse_virtual_target(&unit.path) {
                Ok(Some(target)) => {
                    match virtual_access::authorize(scope, workspace, FileOperation::Edit, &unit.path, unit.move_to.as_deref(), call_id, description).await {
                        Ok(auth) => {
                            unique_keys[index] = Some(UniqueIdentity::Virtual(
                                auth.handle.instance_id(), target.prefix.to_ascii_lowercase(), target.path.to_owned(),
                            ));
                            Ok(PreAuthorization::Virtual(auth))
                        }
                        Err(error) => Err(error.to_string()),
                    }
                }
                Ok(None) => {
                    match path_policy.resolve(&unit.path, &HashMap::new()) {
                        Ok(resolved) => match resolved.location {
                            Location::Disk(path) => {
                                let destination = unit.move_to.as_ref().map(PathBuf::from);
                                let mut observed = Vec::new();
                                let authorization = fs::authorize_with_resolved(scope, workspace, FileOperation::Edit, &path, destination.as_deref(), call_id, description, Some(&mut observed)).await;
                                for (position, (_, canonical)) in observed.into_iter().enumerate() {
                                    if let Some(authored) = std::iter::once(&unit.path).chain(unit.move_to.iter()).nth(position) {
                                        preflight_resolved[index].push((authored.clone(), canonical));
                                    }
                                }
                                match authorization {
                                    Ok(auth) => {
                                        unique_keys[index] = Some(UniqueIdentity::Disk(auth.resolved_path.clone()));
                                        Ok(PreAuthorization::Disk(Arc::new(auth)))
                                    }
                                    Err(error) => Err(error.to_string()),
                                }
                            }
                            Location::Virtual(_) => Err("invalid disk edit target".into()),
                        },
                        Err(error) => Err(error.to_string()),
                    }
                }
                Err(error) => Err(error.to_string()),
            };
            preflight[index] = Some(authorized);
        }
    }
    let mut unique_counts = HashMap::new();
    for identity in unique_keys.iter().flatten() { *unique_counts.entry(identity.clone()).or_insert(0usize) += 1; }
    let mut identities = Vec::with_capacity(units.len());
    let mut result_indices = HashMap::new();
    let mut results: Vec<TargetResult> = Vec::new();
    let mut feedbacks: Vec<Option<VirtualFileFeedback>> = Vec::new();
    for unit in &units {
        let mut unit_keys = Vec::new();
        for path in std::iter::once(&unit.path).chain(unit.destinations.iter()) {
            let identity = key(path, &path_policy);
            if !result_indices.contains_key(&identity) {
                result_indices.insert(identity.clone(), results.len());
                results.push(TargetResult { path: path.clone(), status: "success".into(), output: None, error: None, truncated: false, feedback: None });
                feedbacks.push(None);
            }
            if !unit_keys.contains(&identity) { unit_keys.push(identity); }
        }
        identities.push(unit_keys);
    }
    let mut failed = HashSet::new();
    let mut failed_disk = HashSet::new();
    let mut canonical_disk: HashMap<PathBuf, String> = HashMap::new();
    let mut hidden_results = HashSet::new();
    let mut active_results = HashSet::new();
    for (index, (unit, mut keys)) in units.iter().zip(identities).enumerate() {
        let source_kind = parse_virtual_target(&unit.path);
        let destination_kind = unit.move_to.as_deref().map(parse_virtual_target).transpose();
        let duplicate = unique_keys[index].as_ref().is_some_and(|identity| unique_counts.get(identity).copied().unwrap_or(0) > 1);
        let pinned = preflight[index].take();
        let mut resolved = std::mem::take(&mut preflight_resolved[index]);
        let mut effects = apply::EndpointEffects::default();
        let mut rejected_destinations = Vec::new();
        let credit_path = results[result_indices[&keys[0]]].path.clone();
        let result = if let Err((error, rejected)) = validate_destinations(&unit.path, &unit.destinations) {
            rejected_destinations = rejected;
            Err(error)
        } else if duplicate {
            Err(policy::tool_error("duplicate edit target"))
        } else if keys.iter().any(|identity| failed.contains(identity)) {
            Err(policy::tool_error("dependent edit target failed"))
        } else if let Some(Err(error)) = pinned.as_ref() {
            Err(policy::tool_error(error.clone()))
        } else {
            match (source_kind, destination_kind, pinned) {
                (Err(error), _, _) | (_, Err(error), _) => Err(error),
                (Ok(Some(source)), Ok(Some(Some(destination))), _) if !source.prefix.eq_ignore_ascii_case(destination.prefix) => Err(policy::tool_error("edit moves cannot cross virtual providers")),
                (Ok(Some(_)), Ok(Some(None)), _) | (Ok(None), Ok(Some(Some(_))), _) => Err(policy::tool_error("edit moves cannot cross disk and virtual domains")),
                (Ok(Some(_)), _, pinned) => {
                    let pinned = match pinned { Some(Ok(PreAuthorization::Virtual(auth))) => Some(auth), _ => None };
                    virtual_edit::execute_unit(state, scope, workspace, &unit.path, unit.move_to.as_deref(), call_id, description, mode, snapshot.input.as_deref().unwrap_or_default(), unit, &execution_id, &credit_path, display.as_mut(), pinned, &mut effects).await
                }
                (Ok(None), _, pinned) => {
                    let pinned = match pinned { Some(Ok(PreAuthorization::Disk(auth))) => Some(auth), _ => None };
                    disk_unit::execute_unit(state, scope, workspace, unit, call_id, description, mode, snapshot.input.as_deref().unwrap_or_default(), display.as_mut(), pinned, &failed_disk, &mut resolved, &execution_id, &credit_path, &mut effects).await
                }
            }
        };
        if resolved.is_empty() {
            if let Some(UniqueIdentity::Disk(canonical)) = &unique_keys[index] {
                resolved.push((unit.path.clone(), canonical.clone()));
            }
        }
        let mut aliases = HashMap::new();
        for (requested, canonical) in &resolved {
            let identity = key(requested, path_policy);
            let canonical_identity = format!("disk:{}", canonical.display());
            let first = if let Some(first) = canonical_disk.get(canonical) {
                first.clone()
            } else if result_indices.contains_key(&identity) {
                canonical_disk.insert(canonical.clone(), identity.clone());
                identity.clone()
            } else {
                continue;
            };
            if first != canonical_identity { aliases.insert(canonical_identity, first.clone()); }
            if first != identity {
                if let Some(index) = result_indices.get(&identity) {
                    hidden_results.insert(*index);
                    state.remap_virtual_edit_path(scope, &execution_id, &results[*index].path, &results[result_indices[&first]].path);
                }
                aliases.insert(identity, first);
            }
        }
        let source = key(&unit.path, &path_policy);
        let destinations = endpoint_destinations(unit, &rejected_destinations, &effects, path_policy);
        let committed: HashSet<String> = effects.committed.iter().map(|path| key(path, &path_policy)).collect();
        let (source, destinations, committed) = canonicalize_endpoints(&mut keys, source, destinations, committed, &aliases);
        for (requested, canonical) in resolved {
            let identity = key(&requested, path_policy);
            let identity = aliases.get(&identity).unwrap_or(&identity);
            let relevant = identity == &source || destinations.contains(identity) || committed.contains(identity);
            if relevant && result.is_err() && !committed.contains(identity) { failed_disk.insert(canonical); }
        }
        let feedback = effects.feedback.take();
        let feedback_target = feedback.as_ref().map(|effect| {
            let identity = key(&effect.path, path_policy);
            aliases.get(&identity).cloned().unwrap_or(identity)
        });
        let feedback_value = feedback.as_ref().and_then(|effect| effect.feedback.as_ref());
        aggregate_endpoints(keys, &source, &destinations, &committed, &result, &result_indices, &mut results, &mut feedbacks, feedback_target.as_deref(), feedback_value, effects.content_withheld, &mut active_results, &mut failed);
    }
    if let (Some(presentation), Some(display)) = (presentation, display) {
        if let Some(extra) = display.into_extra() {
            let _ = presentation.submit_extra(extra);
        }
    }
    let results = results.into_iter().zip(feedbacks).enumerate()
        .filter_map(|(index, (result, feedback))| {
            (active_results.contains(&index) && !hidden_results.contains(&index))
                .then(|| result.with_feedback(feedback))
        }).collect();
    let results = enrich_malformed_results(scope, results);
    let output = envelope(results, workspace.max_output_bytes);
    if direct {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(&output) {
            let outputs: Vec<_> = value.get("results").and_then(|value| value.as_array()).into_iter().flatten()
                .filter_map(|result| Some((
                    result.get("path")?.as_str()?.to_owned(),
                    if result.get("status")?.as_str()? == "success" { result.get("output").and_then(|value| value.as_str()).map(str::to_owned) } else { None },
                    result.get("truncated")?.as_bool()?,
                ))).collect();
            let mode = match mode {
                EditMode::Replace => crate::config::EditMode::Replace,
                EditMode::Patch => crate::config::EditMode::Patch,
                EditMode::ApplyPatch => crate::config::EditMode::ApplyPatch,
                EditMode::Hashline => crate::config::EditMode::Hashline,
                EditMode::Sloppy => crate::config::EditMode::Sloppy,
            };
            state.settle_virtual_edit_call(scope, &execution_id, &outputs, mode);
        } else {
            state.discard_read_call(scope, &execution_id);
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successful_plan_excludes_headers_after_abort() {
        let engine = omp_edit::modes::engine_for(EditMode::Hashline, false, 0.0, false, 0);
        let policy = PathPolicy {
            cwd: "/".into(), home_dir: "/".into(), url_schemes: vec![],
            url_alias_schemes: vec![], plan_writable_roots: vec![],
            plan_active: false, block_auto_generated: false,
        };
        let args = ArgSnapshot {
            input: Some("[disk.txt#ABCD]\nREM\n*** Abort\n[vault://ignored#ABCD]\nREM\n".into()),
            complete: true,
            ..ArgSnapshot::default()
        };
        assert!(contains_virtual(&engine.inspect(&args)));
        let units = engine.plan(&args, &policy).unwrap();
        assert!(!plan_contains_virtual(&units));
    }

    fn target(path: &str) -> TargetResult {
        TargetResult { path: path.into(), status: "success".into(), output: None, error: None, truncated: false, feedback: None }
    }

    #[test]
    fn partial_disk_move_aggregates_destination_success_and_source_failure() {
        let mut results = vec![target("/source"), target("/destination")];
        let indices = HashMap::from([("source".into(), 0), ("destination".into(), 1)]);
        let committed = HashSet::from(["destination".into()]);
        let mut active = HashSet::new();
        let mut failed = HashSet::new();
        let mut feedbacks = vec![None; results.len()];
        let result = Err(policy::tool_error("destination written; source removal failed"));
        aggregate_endpoints(vec!["source".into(), "destination".into()], "source", &HashSet::from(["destination".into()]), &committed, &result, &indices, &mut results, &mut feedbacks, None, None, false, &mut active, &mut failed);
        assert_eq!(results[0].status, "failure");
        assert!(results[0].error.as_deref().unwrap().contains("source removal failed"));
        assert_eq!(results[1].status, "success");
        assert!(results[1].error.is_none());
        assert_eq!(active, HashSet::from([0, 1]));
        assert_eq!(failed, HashSet::from(["source".into()]));
    }

    #[test]
    fn virtual_files_withheld_aggregation_clears_content_and_keeps_destination_feedback() {
        let mut results = vec![target("mem://source"), target("mem://destination")];
        results[0].output = Some("stale source diff".into());
        results[1].output = Some("stale destination diff".into());
        let indices = HashMap::from([("source".into(), 0), ("destination".into(), 1)]);
        let committed = HashSet::from(["source".into(), "destination".into()]);
        let mut active = HashSet::new();
        let mut failed = HashSet::new();
        let mut feedbacks = vec![None; results.len()];
        let feedback = VirtualFileFeedback {
            message: Some("accepted".into()),
            ..VirtualFileFeedback::default()
        };
        let result = Ok("staged diff".into());
        aggregate_endpoints(
            vec!["source".into(), "destination".into()],
            "source",
            &HashSet::new(),
            &committed,
            &result,
            &indices,
            &mut results,
            &mut feedbacks,
            Some("destination"),
            Some(&feedback),
            true,
            &mut active,
            &mut failed,
        );
        assert_eq!(active, HashSet::from([0, 1]));
        assert!(results[0].output.is_none());
        assert!(results[1].output.is_none());
        assert!(feedbacks[0].is_none());
        assert_eq!(
            feedbacks[1].as_ref().and_then(|value| value.message.as_deref()),
            Some("accepted")
        );
    }

    #[test]
    fn aggregation_reports_staged_destination_not_inspected_destination() {
        let mut results = vec![target("source"), target("staged"), target("inspected")];
        let indices = HashMap::from([("source".into(), 0), ("staged".into(), 1), ("inspected".into(), 2)]);
        let committed = HashSet::from(["source".into(), "staged".into()]);
        let mut active = HashSet::new();
        let mut failed = HashSet::new();
        let mut feedbacks = vec![None; results.len()];
        let result = Ok("moved".into());
        aggregate_endpoints(vec!["source".into(), "staged".into(), "inspected".into()], "source", &HashSet::from(["inspected".into()]), &committed, &result, &indices, &mut results, &mut feedbacks, None, None, false, &mut active, &mut failed);
        assert_eq!(active, HashSet::from([0, 1]));
        assert_eq!(results[1].output.as_deref(), Some("moved"));
        assert!(results[2].output.is_none());
        assert!(failed.is_empty());
    }
}

#[cfg(test)]
mod alias_regression_tests {
    use super::*;

    fn target(path: &str) -> TargetResult {
        TargetResult { path: path.into(), status: "success".into(), output: None, error: None, truncated: false, feedback: None }
    }

    #[test]
    fn alias_source_failure_updates_prior_success() {
        let mut results = vec![target("/real"), target("/link")];
        results[0].output = Some("earlier edit".into());
        let indices = HashMap::from([("real".into(), 0), ("link".into(), 1)]);
        let aliases = HashMap::from([("link".into(), "real".into())]);
        let mut keys = vec!["link".into()];
        let (source, destinations, committed) = canonicalize_endpoints(
            &mut keys, "link".into(), HashSet::new(), HashSet::new(), &aliases,
        );
        let mut active = HashSet::from([0]);
        let mut failed = HashSet::new();
        let mut feedbacks = vec![None; results.len()];
        let result = Err(policy::tool_error("hunk did not match"));
        aggregate_endpoints(keys, &source, &destinations, &committed, &result, &indices, &mut results, &mut feedbacks, None, None, false, &mut active, &mut failed);
        assert_eq!(results[0].status, "failure");
        assert!(results[0].error.as_deref().unwrap().contains("hunk did not match"));
        assert_eq!(active, HashSet::from([0]));
        assert_eq!(failed, HashSet::from(["real".into()]));
    }

    #[test]
    fn destination_alias_commit_is_not_marked_failed() {
        let mut results = vec![target("/source"), target("/destination"), target("/link")];
        let indices = HashMap::from([("source".into(), 0), ("destination".into(), 1), ("link".into(), 2)]);
        let aliases = HashMap::from([("link".into(), "destination".into())]);
        let mut keys = vec!["source".into(), "link".into()];
        let (source, destinations, committed) = canonicalize_endpoints(
            &mut keys, "source".into(), HashSet::from(["link".into()]),
            HashSet::from(["link".into()]), &aliases,
        );
        let mut active = HashSet::new();
        let mut failed = HashSet::new();
        let mut feedbacks = vec![None; results.len()];
        let result = Err(policy::tool_error("source removal failed"));
        aggregate_endpoints(keys, &source, &destinations, &committed, &result, &indices, &mut results, &mut feedbacks, None, None, false, &mut active, &mut failed);
        assert_eq!(results[0].status, "failure");
        assert_eq!(results[1].status, "success");
        assert_eq!(active, HashSet::from([0, 1]));
        assert_eq!(failed, HashSet::from(["source".into()]));
    }

    #[test]
    fn rejected_early_cross_domain_destination_is_reported() {
        let paths = vec!["memory://outside".to_owned(), "/same-domain".to_owned()];
        let (error, rejected) = validate_destinations("/source", &paths).unwrap_err();
        let mut results = vec![target("/source"), target("memory://outside"), target("/same-domain")];
        let indices = HashMap::from([("/source".into(), 0), ("memory://outside".into(), 1), ("/same-domain".into(), 2)]);
        let mut active = HashSet::new();
        let mut failed = HashSet::new();
        let mut feedbacks = vec![None; results.len()];
        let result = Err(error);
        aggregate_endpoints(vec!["/source".into(), "memory://outside".into(), "/same-domain".into()], "/source", &rejected.into_iter().collect(), &HashSet::new(), &result, &indices, &mut results, &mut feedbacks, None, None, false, &mut active, &mut failed);
        assert_eq!(active, HashSet::from([0, 1]));
        assert_eq!(results[0].status, "failure");
        assert_eq!(results[1].status, "failure");
        assert!(results[1].error.as_deref().unwrap().contains("cross target domains"));
        assert_eq!(results[2].status, "success");
    }
}

#[cfg(test)]
mod attempted_endpoint_tests {
    use super::*;

    #[test]
    fn virtual_conflict_reports_attempted_move_not_last_planned_destination() {
        let mut unit = EditUnit::new("mem://source".into(), Some("mem://later".into()), |_, _| Ok(Vec::new()));
        unit.destinations = vec!["mem://actual".into(), "mem://later".into()];
        let policy = PathPolicy {
            cwd: PathBuf::from("/"), home_dir: PathBuf::from("/"), url_schemes: Vec::new(),
            url_alias_schemes: Vec::new(), plan_writable_roots: Vec::new(), plan_active: false,
            block_auto_generated: false,
        };
        let effects = apply::EndpointEffects {
            attempted: vec!["mem://source".into(), "mem://actual".into()],
            committed: Vec::new(),
            feedback: None,
            content_withheld: false,
        };
        let paths = ["mem://source", "mem://actual", "mem://later"];
        let keys: Vec<_> = paths.iter().map(|path| key(path, &policy)).collect();
        let indices: HashMap<_, _> = keys.iter().cloned().enumerate().map(|(index, key)| (key, index)).collect();
        let mut results: Vec<_> = paths.iter().map(|path| TargetResult {
            path: (*path).into(), status: "success".into(), output: None, error: None, truncated: false, feedback: None,
        }).collect();
        let mut feedbacks = vec![None; results.len()];
        let destinations = endpoint_destinations(&unit, &[], &effects, &policy);
        let mut active = HashSet::new();
        let mut failed = HashSet::new();
        let result = Err(policy::tool_error("version conflict"));
        aggregate_endpoints(keys, &key(&unit.path, &policy), &destinations, &HashSet::new(), &result, &indices, &mut results, &mut feedbacks, None, None, false, &mut active, &mut failed);
        assert_eq!(active, HashSet::from([0, 1]));
        assert_eq!(results[0].status, "failure");
        assert_eq!(results[1].status, "failure");
        assert!(results[1].error.as_deref().unwrap().contains("version conflict"));
        assert!(results[2].error.is_none());
    }
}
