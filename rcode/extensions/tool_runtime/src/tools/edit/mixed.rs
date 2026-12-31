//! Ordered independent edit units for virtual and mixed requests.

use super::route::{self, FinalEndpointIdentity};
use super::{apply, disk_unit, display::EditDisplay, policy, virtual_edit, EditState};
use crate::tools::fs::{self, AuthorizedFile, FileApprovalPreviewSource};
use crate::virtual_access::{self, RouteChain};
use crate::virtual_output::{envelope, mark_virtual_dispatch, TargetResult};
use omp_edit::modes::apply_patch::{parse_apply_patch, parse_apply_patch_streaming};
use omp_edit::modes::hashline::input::{Patch, SplitOptions};
use omp_edit::path_policy::PathPolicy;
use omp_edit::{ArgSnapshot, EditMode, EditUnit, FileOpIntent, Inspection, Location};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{parse_virtual_target, FileOperation, ToolPresentationHandle, VirtualFileFeedback, WorkspacePolicy};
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
        unit.move_to
            .iter()
            .chain(unit.destinations.iter())
            .map(|path| key(path, path_policy))
            .collect()
    }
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
    Route {
        source: RouteChain,
        destinations: Vec<(String, RouteChain)>,
    },
}

#[derive(Clone)]
struct UnitSuccess {
    committed: Option<virtual_edit::CommittedDestination>,
    withheld: bool,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum UniqueIdentity {
    Disk(PathBuf),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum MutationKind {
    Delete,
    Move,
    Write,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct MutationFingerprint {
    kind: MutationKind,
    source: Option<FinalEndpointIdentity>,
    entries: Vec<String>,
    move_to: Option<String>,
    condition: String,
    structured: Option<String>,
}

#[derive(Clone, Debug)]
struct ParsedUnitCondition {
    path: String,
    move_to: Option<String>,
    condition: String,
    tag: Option<String>,
}

/// Parses every request section/group in planner order so each unit receives its own operation
/// content and preconditions (never the first section matching its path).
fn parsed_unit_conditions(input: &str, mode: EditMode) -> Vec<ParsedUnitCondition> {
    let mut parsed = Vec::new();
    match mode {
        EditMode::Hashline => {
            if let Ok(patch) = Patch::parse(input, &SplitOptions { cwd: None, path: None }) {
                for section in patch.sections {
                    let move_to = match section.file_op() {
                        Ok(Some(file_op)) => match file_op {
                            omp_edit::modes::hashline::types::FileOp::Move { dest } => {
                                Some(dest.to_string())
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    let diff = section.diff.replace("\r\n", "\n");
                    let condition = format!(
                        "tag={:?};diff={}",
                        section.file_hash,
                        diff.trim_end_matches(['\n', '\r'])
                    );
                    parsed.push(ParsedUnitCondition {
                        path: section.path,
                        move_to,
                        condition,
                        tag: section.file_hash,
                    });
                }
            }
        }
        EditMode::ApplyPatch => {
            if let Ok(entries) =
                parse_apply_patch(input).or_else(|_| parse_apply_patch_streaming(input))
            {
                let mut index = 0usize;
                while index < entries.len() {
                    let path = entries[index].path.clone();
                    let move_to = entries[index].rename.clone();
                    let mut condition = String::new();
                    let first = index;
                    index += 1;
                    if move_to.is_none() {
                        while index < entries.len()
                            && entries[index].path == path
                            && entries[index].rename.is_none()
                        {
                            index += 1;
                        }
                    }
                    for entry in &entries[first..index] {
                        condition.push_str(&format!(
                            "op={:?};rename={:?};diff={:?}\n",
                            entry.op, entry.rename, entry.diff
                        ));
                    }
                    parsed.push(ParsedUnitCondition {
                        path,
                        move_to,
                        condition,
                        tag: None,
                    });
                }
            }
        }
        EditMode::Sloppy => {
            let first = input.lines().map(str::trim).find(|line| !line.is_empty());
            if first.is_some_and(|line| line.starts_with("*** Update File: ")) {
                let mut current: Option<(String, String)> = None;
                for line in input.lines() {
                    if let Some(path) = line.strip_prefix("*** Update File: ") {
                        if let Some((path, condition)) = current.take() {
                            parsed.push(ParsedUnitCondition {
                                path,
                                move_to: None,
                                condition,
                                tag: None,
                            });
                        }
                        current = Some((path.to_owned(), String::new()));
                    } else if line == "*** End Patch" {
                        // Closing envelope is not a condition row.
                    } else if let Some((_, condition)) = current.as_mut() {
                        condition.push_str(line);
                        condition.push('\n');
                    }
                }
                if let Some((path, condition)) = current.take() {
                    parsed.push(ParsedUnitCondition {
                        path,
                        move_to: None,
                        condition,
                        tag: None,
                    });
                }
            } else if let Ok(sections) =
                omp_edit::modes::sloppy::parse::split_sloppy_sections(input)
            {
                parsed.extend(sections.into_iter().map(|section| ParsedUnitCondition {
                    path: section.path,
                    move_to: None,
                    condition: section.body,
                    tag: None,
                }));
            }
        }
        EditMode::Replace | EditMode::Patch => {}
    }
    parsed
}

fn take_unit_condition(
    unit: &EditUnit<'_>,
    remaining: &mut Vec<ParsedUnitCondition>,
) -> (String, Option<String>) {
    if let Some(index) = remaining
        .iter()
        .position(|entry| entry.path == unit.path && entry.move_to == unit.move_to)
    {
        let entry = remaining.remove(index);
        return (entry.condition, entry.tag);
    }
    if let Some(index) = remaining.iter().position(|entry| entry.path == unit.path) {
        let entry = remaining.remove(index);
        return (entry.condition, entry.tag);
    }
    (String::new(), None)
}

fn unit_destination_list(unit: &EditUnit<'_>) -> Vec<String> {
    let mut destinations = Vec::new();
    for destination in &unit.destinations {
        if !destinations.contains(destination) {
            destinations.push(destination.clone());
        }
    }
    if let Some(move_to) = &unit.move_to {
        if !destinations.contains(move_to) {
            destinations.push(move_to.clone());
        }
    }
    destinations
}

fn mutation_fingerprint(
    unit: &EditUnit<'_>,
    inspection: &Inspection,
    snapshot: &ArgSnapshot,
    mode: EditMode,
    source: Option<FinalEndpointIdentity>,
    condition: String,
) -> MutationFingerprint {
    let has_delete = inspection
        .file_ops
        .iter()
        .any(|operation| matches!(operation, FileOpIntent::Delete { path } if path == &unit.path));
    let has_move = unit.move_to.is_some()
        || !unit.destinations.is_empty()
        || inspection
            .file_ops
            .iter()
            .any(|operation| matches!(operation, FileOpIntent::Move { from, .. } if from == &unit.path));
    let kind = if has_move {
        MutationKind::Move
    } else if has_delete {
        MutationKind::Delete
    } else {
        MutationKind::Write
    };
    let destinations = unit_destination_list(unit);
    let entries = inspection
        .entries
        .iter()
        .filter(|(path, _)| path == &unit.path || destinations.contains(path))
        .map(|(_, digest)| digest.clone())
        .collect();
    let structured = match mode {
        EditMode::Replace | EditMode::Patch => Some(format!(
            "{:?}|{:?}|{:?}|{:?}",
            snapshot.old_string, snapshot.new_string, snapshot.replace_all, snapshot.edits
        )),
        _ => None,
    };
    MutationFingerprint {
        kind,
        source,
        entries,
        move_to: unit.move_to.clone(),
        condition,
        structured,
    }
}

fn preflight_endpoint_identities(
    authorization: &PreAuthorization,
) -> Vec<FinalEndpointIdentity> {
    match authorization {
        PreAuthorization::Disk(authorized) => {
            let mut identities = vec![FinalEndpointIdentity::Disk(
                authorized.resolved_path.clone(),
            )];
            if let Some(destination) = &authorized.resolved_destination {
                identities.push(FinalEndpointIdentity::Disk(destination.clone()));
            }
            identities
        }
        PreAuthorization::Route {
            source,
            destinations,
        } => {
            let mut identities = Vec::new();
            if let Some(identity) = route::final_endpoint_identity(source) {
                identities.push(identity);
            }
            for (_, destination) in destinations {
                if let Some(identity) = route::final_endpoint_identity(destination) {
                    identities.push(identity);
                }
            }
            identities
        }
    }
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

#[allow(clippy::too_many_arguments)]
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
    preview: FileApprovalPreviewSource<'_>,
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
            return Ok(envelope(results, workspace.max_output_chars));
        }
    };
    let planned_destinations: Vec<Vec<String>> =
        units.iter().map(|unit| unit_destination_list(unit)).collect();
    let mut remaining_conditions = snapshot
        .input
        .as_deref()
        .map(|input| parsed_unit_conditions(input, mode))
        .unwrap_or_default();
    let unit_conditions: Vec<(String, Option<String>)> = units
        .iter()
        .map(|unit| take_unit_condition(unit, &mut remaining_conditions))
        .collect();
    let mut preflight: Vec<Option<Result<PreAuthorization, String>>> =
        (0..units.len()).map(|_| None).collect();
    let mut preflight_resolved: Vec<Vec<(String, PathBuf)>> =
        (0..units.len()).map(|_| Vec::new()).collect();
    let mut unique_keys: Vec<Option<UniqueIdentity>> = vec![None; units.len()];
    // Independently authorize every original target's complete chain — including every hop and
    // approval — in original request order, before any deduplication and before any preimage I/O.
    for (index, unit) in units.iter().enumerate() {
        let planned = &planned_destinations[index];
        if let Err((error, _)) = validate_destinations(&unit.path, planned) {
            preflight[index] = Some(Err(error.to_string()));
            continue;
        }
        let authorized = match parse_virtual_target(&unit.path) {
            Ok(Some(_)) => {
                let result = if planned.is_empty() {
                    virtual_access::authorize_route(
                        scope,
                        workspace,
                        FileOperation::Edit,
                        &unit.path,
                        call_id,
                        description,
                        preview,
                    )
                    .await
                    .map(|source| PreAuthorization::Route {
                        source,
                        destinations: Vec::new(),
                    })
                } else {
                    let references: Vec<&str> = planned.iter().map(String::as_str).collect();
                    virtual_access::authorize_virtual_move(
                        scope,
                        workspace,
                        FileOperation::Edit,
                        &unit.path,
                        &references,
                        call_id,
                        description,
                        preview,
                    )
                    .await
                    .map(|(source, chains)| PreAuthorization::Route {
                        source,
                        destinations: planned.iter().cloned().zip(chains).collect(),
                    })
                };
                result.map_err(|error| error.to_string())
            }
            Ok(None) => match path_policy.resolve(&unit.path, &HashMap::new()) {
                Ok(resolved) => match resolved.location {
                    Location::Disk(path) => {
                        let destination = unit.move_to.as_ref().map(PathBuf::from);
                        let mut observed = Vec::new();
                        let authorization = fs::authorize_with_resolved(
                            scope,
                            workspace,
                            FileOperation::Edit,
                            &path,
                            destination.as_deref(),
                            call_id,
                            description,
                            preview,
                            Some(&mut observed),
                        )
                        .await;
                        for (position, (_, canonical)) in observed.into_iter().enumerate() {
                            if let Some(authored) =
                                std::iter::once(&unit.path).chain(unit.move_to.iter()).nth(position)
                            {
                                preflight_resolved[index].push((authored.clone(), canonical));
                            }
                        }
                        match authorization {
                            Ok(auth) => {
                                unique_keys[index] = Some(UniqueIdentity::Disk(
                                    auth.resolved_path.clone(),
                                ));
                                Ok(PreAuthorization::Disk(Arc::new(auth)))
                            }
                            Err(error) => Err(error.to_string()),
                        }
                    }
                    Location::Virtual(_) => Err("invalid disk edit target".into()),
                },
                Err(error) => Err(error.to_string()),
            },
            Err(error) => Err(error.to_string()),
        };
        preflight[index] = Some(authorized);
    }

    // Deduplicate endpoints by resolved final destination identity in original request order.
    // Conflicting mutations to the same final endpoint are rejected before any preimage read or
    // effect; identical duplicate endpoints execute once and retain ordered results.
    let mut endpoint_owner: HashMap<FinalEndpointIdentity, (usize, MutationFingerprint)> =
        HashMap::new();
    let mut conflicting_units: HashSet<usize> = HashSet::new();
    let mut duplicate_of: HashMap<usize, usize> = HashMap::new();
    for (index, unit) in units.iter().enumerate() {
        let Some(Ok(authorization)) = preflight[index].as_ref() else {
            continue;
        };
        let endpoints = preflight_endpoint_identities(authorization);
        if endpoints.is_empty() {
            continue;
        }
        let source = endpoints.first().cloned();
        let fingerprint = mutation_fingerprint(
            unit,
            inspection,
            snapshot,
            mode,
            source,
            unit_conditions[index].0.clone(),
        );
        let mut owners = HashSet::new();
        let mut saw_new = false;
        let mut saw_duplicate = false;
        for identity in endpoints {
            if let Some((owner, existing)) = endpoint_owner.get(&identity) {
                if *owner == index || existing != &fingerprint {
                    conflicting_units.insert(*owner);
                    conflicting_units.insert(index);
                } else {
                    owners.insert(*owner);
                    saw_duplicate = true;
                }
            } else {
                saw_new = true;
                endpoint_owner.insert(identity, (index, fingerprint.clone()));
            }
        }
        if saw_duplicate {
            if !saw_new && owners.len() == 1 && !conflicting_units.contains(&index) {
                if let Some(owner) = owners.into_iter().next() {
                    duplicate_of.insert(index, owner);
                }
            } else if saw_new || owners.len() > 1 {
                for owner in owners {
                    conflicting_units.insert(owner);
                }
                conflicting_units.insert(index);
            }
        }
    }
    // Equivalent duplicate units validate their own chain credit against the primary route's
    // single shared preimage; direct-disk primaries retain independent preimage validation.
    let input = snapshot.input.as_deref().unwrap_or_default();
    let mut duplicate_previews: Vec<Option<Result<virtual_edit::DuplicatePreview, String>>> =
        (0..units.len()).map(|_| None).collect();
    let mut duplicate_pairs: Vec<(usize, usize)> = duplicate_of
        .iter()
        .map(|(index, primary)| (*index, *primary))
        .collect();
    duplicate_pairs.sort_unstable_by_key(|(index, _)| *index);
    let mut duplicates_by_primary: HashMap<usize, Vec<usize>> = HashMap::new();
    for (index, primary) in duplicate_pairs {
        if conflicting_units.contains(&index) || conflicting_units.contains(&primary) {
            continue;
        }
        let primary_is_direct_disk =
            matches!(preflight[primary].as_ref(), Some(Ok(PreAuthorization::Disk(_))));
        if !primary_is_direct_disk {
            duplicates_by_primary.entry(primary).or_default().push(index);
            continue;
        }
        let Some(auth) = preflight[index].take() else {
            continue;
        };
        let auth = match auth {
            Ok(PreAuthorization::Route {
                source,
                destinations,
            }) => virtual_edit::DuplicateAuthorization::Route {
                source,
                destinations,
            },
            Ok(PreAuthorization::Disk(auth)) => virtual_edit::DuplicateAuthorization::Disk(auth),
            Err(error) => {
                duplicate_previews[index] = Some(Err(error));
                continue;
            }
        };
        let unit = &units[index];
        let validation = virtual_edit::validate_duplicate(
            state,
            scope,
            workspace,
            &unit.path,
            unit.move_to.as_deref(),
            unit,
            unit_conditions[index].1.as_deref(),
            call_id,
            description,
            auth,
        )
        .await;
        duplicate_previews[index] = Some(validation.map_err(|error| error.to_string()));
    }

    let mut identities = Vec::with_capacity(units.len());
    let mut result_indices = HashMap::new();
    let mut results: Vec<TargetResult> = Vec::new();
    let mut feedbacks: Vec<Option<VirtualFileFeedback>> = Vec::new();
    for (unit, planned) in units.iter().zip(&planned_destinations) {
        let mut unit_keys = Vec::new();
        for path in std::iter::once(&unit.path).chain(planned.iter()) {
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
    let unit_keys_all = identities.clone();
    let mut failed = HashSet::new();
    let mut failed_disk = HashSet::new();
    let mut active_results = HashSet::new();
    let mut unit_outcomes: Vec<Option<Result<UnitSuccess, String>>> = vec![None; units.len()];
    for (index, (unit, keys)) in units.iter().zip(identities).enumerate() {
        let source_kind = parse_virtual_target(&unit.path);
        let destination_kind = unit.move_to.as_deref().map(parse_virtual_target).transpose();
        let planned = &planned_destinations[index];
        let pinned = preflight[index].take();
        let mut resolved = std::mem::take(&mut preflight_resolved[index]);
        let mut effects = apply::EndpointEffects::default();
        let mut rejected_destinations = Vec::new();
        let credit_path = results[result_indices[&keys[0]]].path.clone();
        let mut result_withheld = false;
        let mut result_committed = None;
        let result = if let Err((error, rejected)) = validate_destinations(&unit.path, planned) {
            rejected_destinations = rejected;
            Err(error)
        } else if conflicting_units.contains(&index) {
            rejected_destinations = planned.to_vec();
            Err(policy::tool_error(
                "conflicting edit targets resolve to the same destination",
            ))
        } else if keys.iter().any(|identity| failed.contains(identity)) {
            Err(policy::tool_error("dependent edit target failed"))
        } else if duplicate_of.contains_key(&index) {
            let primary = duplicate_of[&index];
            match unit_outcomes.get(primary).and_then(Option::as_ref).cloned() {
                Some(Ok(primary_success)) => {
                    let shared_original = keys
                        .iter()
                        .all(|identity| unit_keys_all[primary].contains(identity));
                    if shared_original {
                        Ok(String::new())
                    } else {
                        let preview = duplicate_previews.get_mut(index).and_then(Option::take);
                        match preview {
                            Some(Ok(preview)) => {
                                let committed = primary_success
                                    .committed
                                    .clone()
                                    .unwrap_or(virtual_edit::CommittedDestination::Noop);
                                match virtual_edit::finalize_duplicate(
                                    state,
                                    scope,
                                    &execution_id,
                                    &credit_path,
                                    preview,
                                    &committed,
                                    primary_success.withheld,
                                    display.as_mut(),
                                )
                                .await
                                {
                                    Ok(Some(output)) => {
                                        result_withheld = false;
                                        Ok(output)
                                    }
                                    Ok(None) => {
                                        result_withheld = true;
                                        Ok(String::new())
                                    }
                                    Err(error) => Err(error),
                                }
                            }
                            Some(Err(error)) => Err(policy::tool_error(error)),
                            None => Err(policy::tool_error(
                                "duplicate edit target has no validated chain",
                            )),
                        }
                    }
                }
                Some(Err(message)) => Err(policy::tool_error(message)),
                None => Err(policy::tool_error("duplicate edit target has no prior outcome")),
            }
        } else if let Some(Err(error)) = pinned.as_ref() {
            Err(policy::tool_error(error.clone()))
        } else {
            match (source_kind, destination_kind, pinned) {
                (Err(error), _, _) | (_, Err(error), _) => Err(error),
                (Ok(Some(source)), Ok(Some(Some(destination))), _)
                    if !source.prefix.eq_ignore_ascii_case(destination.prefix) =>
                {
                    Err(policy::tool_error("edit moves cannot cross virtual providers"))
                }
                (Ok(Some(_)), Ok(Some(None)), _) | (Ok(None), Ok(Some(Some(_))), _) => {
                    Err(policy::tool_error("edit moves cannot cross disk and virtual domains"))
                }
                (
                    Ok(Some(_)),
                    _,
                    Some(Ok(PreAuthorization::Route {
                        source,
                        destinations,
                    })),
                ) => {
                    let mut duplicate_requests = Vec::new();
                    if let Some(duplicate_indices) = duplicates_by_primary.remove(&index) {
                        for duplicate_index in duplicate_indices {
                            let duplicate_auth = match preflight[duplicate_index].take() {
                                Some(Ok(PreAuthorization::Route {
                                    source,
                                    destinations,
                                })) => virtual_edit::DuplicateAuthorization::Route {
                                    source,
                                    destinations,
                                },
                                Some(Ok(PreAuthorization::Disk(auth))) => {
                                    virtual_edit::DuplicateAuthorization::Disk(auth)
                                }
                                Some(Err(error)) => {
                                    duplicate_previews[duplicate_index] = Some(Err(error));
                                    continue;
                                }
                                None => {
                                    duplicate_previews[duplicate_index] = Some(Err(
                                        "duplicate edit target was not authorized".into(),
                                    ));
                                    continue;
                                }
                            };
                            let duplicate_unit = &units[duplicate_index];
                            duplicate_requests.push(virtual_edit::DuplicateRequest {
                                index: duplicate_index,
                                unit: duplicate_unit,
                                path: &duplicate_unit.path,
                                destination: duplicate_unit.move_to.as_deref(),
                                tag: unit_conditions[duplicate_index].1.as_deref(),
                                authorization: duplicate_auth,
                            });
                        }
                    }
                    match virtual_edit::execute_unit(
                        state,
                        scope,
                        workspace,
                        &unit.path,
                        unit.move_to.as_deref(),
                        mode,
                        input,
                        unit,
                        &execution_id,
                        &credit_path,
                        display.as_mut(),
                        source,
                        destinations,
                        duplicate_requests,
                        &mut effects,
                    )
                    .await
                    {
                        Ok(outcome) => {
                            for (duplicate_index, result) in outcome.duplicates {
                                duplicate_previews[duplicate_index] =
                                    Some(result.map_err(|error| error.to_string()));
                            }
                            result_withheld = effects.content_withheld;
                            result_committed = Some(outcome.committed);
                            Ok(outcome.output)
                        }
                        Err(error) => Err(error),
                    }
                }
                (Ok(Some(_)), _, _) => Err(policy::tool_error("edit target was not authorized")),
                (Ok(None), _, Some(Ok(PreAuthorization::Disk(auth)))) => {
                    disk_unit::execute_unit(
                        state,
                        scope,
                        workspace,
                        unit,
                        call_id,
                        description,
                        mode,
                        input,
                        preview,
                        display.as_mut(),
                        Some(auth),
                        &failed_disk,
                        &mut resolved,
                        &execution_id,
                        &credit_path,
                        &mut effects,
                    )
                    .await
                }
                (Ok(None), _, _) => Err(policy::tool_error("edit target was not authorized")),
            }
        };
        if duplicate_of.contains_key(&index) {
            let primary = duplicate_of[&index];
            let shared_original = keys
                .iter()
                .all(|identity| unit_keys_all[primary].contains(identity));
            for identity in &keys {
                if let Some(slot) = result_indices.get(identity) {
                    active_results.insert(*slot);
                }
            }
            match (&result, shared_original) {
                (Ok(output), false) => {
                    for identity in &keys {
                        let Some(slot) = result_indices.get(identity) else {
                            continue;
                        };
                        if result_withheld {
                            results[*slot].output = None;
                        } else if results[*slot].output.is_none() && !output.is_empty() {
                            results[*slot].output = Some(output.clone());
                        }
                    }
                }
                (Err(error), _) => {
                    for identity in &keys {
                        let Some(slot) = result_indices.get(identity) else {
                            continue;
                        };
                        results[*slot].status = "failure".into();
                        results[*slot].error = Some(error.to_string());
                        failed.insert(identity.clone());
                    }
                }
                (Ok(_), true) => {}
            }
            continue;
        }
        unit_outcomes[index] = Some(match &result {
            Ok(_) => Ok(UnitSuccess {
                committed: result_committed.clone(),
                withheld: result_withheld,
            }),
            Err(error) => Err(error.to_string()),
        });
        if resolved.is_empty() {
            if let Some(UniqueIdentity::Disk(canonical)) = &unique_keys[index] {
                resolved.push((unit.path.clone(), canonical.clone()));
            }
        }
        let source = key(&unit.path, &path_policy);
        let destinations = endpoint_destinations(unit, &rejected_destinations, &effects, path_policy);
        let committed: HashSet<String> = effects
            .committed
            .iter()
            .map(|path| key(path, &path_policy))
            .collect();
        for (requested, canonical) in resolved {
            let identity = key(&requested, path_policy);
            let relevant = identity == source
                || destinations.contains(&identity)
                || committed.contains(&identity);
            if relevant && result.is_err() && !committed.contains(&identity) {
                failed_disk.insert(canonical);
            }
        }
        let feedback = effects.feedback.take();
        let feedback_target = feedback
            .as_ref()
            .map(|effect| key(&effect.path, path_policy));
        let feedback_value = feedback.as_ref().and_then(|effect| effect.feedback.as_ref());
        aggregate_endpoints(
            keys,
            &source,
            &destinations,
            &committed,
            &result,
            &result_indices,
            &mut results,
            &mut feedbacks,
            feedback_target.as_deref(),
            feedback_value,
            effects.content_withheld,
            &mut active_results,
            &mut failed,
        );
    }
    if let (Some(presentation), Some(display)) = (presentation, display) {
        if let Some(extra) = display.into_extra() {
            let _ = presentation.submit_extra(extra);
        }
    }
    let results = results.into_iter().zip(feedbacks).enumerate()
        .filter_map(|(index, (result, feedback))| {
            active_results.contains(&index).then(|| result.with_feedback(feedback))
        }).collect();
    let results = enrich_malformed_results(scope, results);
    let output = envelope(results, workspace.max_output_chars);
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
