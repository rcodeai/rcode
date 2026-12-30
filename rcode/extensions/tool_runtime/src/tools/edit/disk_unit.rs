//! Disk edit unit execution for mixed virtual and disk requests.

use super::{apply, display::EditDisplay, path_policy_for, policy, source, verify_hashline_provenance, EditState, MAX_AUTHORIZE_ROUNDS};
use omp_edit::{EditMode, EditUnit, FileOpIntent, Inspection};
use rcode_core::{CoreResult, Scope};
use crate::tools::fs::{AuthorizedFile, FileApprovalPreviewSource};
use std::sync::Arc;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use rcode_protocol::WorkspacePolicy;

fn pair_plan_endpoints(
    unit: &EditUnit<'_>,
    path_policy: &omp_edit::path_policy::PathPolicy,
    resolved: &[(PathBuf, PathBuf)],
) -> Vec<(String, PathBuf)> {
    std::iter::once(&unit.path).chain(unit.destinations.iter()).filter_map(|path| {
        let resolved_path = path_policy.resolve(path, &HashMap::new()).ok()?;
        let omp_edit::Location::Disk(requested) = resolved_path.location else { return None; };
        resolved.iter().find(|(candidate, _)| *candidate == requested)
            .map(|(_, canonical)| (path.clone(), canonical.clone()))
    }).collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_unit(
    state: &EditState,
    scope: &Scope,
    workspace: &WorkspacePolicy,
    unit: &EditUnit<'_>,
    call_id: &str,
    description: Option<&str>,
    mode: EditMode,
    input: &str,
    preview: FileApprovalPreviewSource<'_>,
    display: Option<&mut EditDisplay>,
    authorized: Option<Arc<AuthorizedFile>>,
    failed: &HashSet<PathBuf>,
    resolved: &mut Vec<(String, PathBuf)>,
    execution_id: &str,
    credit_path: &str,
    effects: &mut apply::EndpointEffects,
) -> CoreResult<String> {
    let path_policy = path_policy_for(workspace).await?;
    let mut requested = Vec::new();
    let result = execute_unit_inner(state, scope, workspace, unit, call_id, description, mode, input, preview, display, authorized, failed, &mut requested, execution_id, credit_path, effects, &path_policy).await;
    resolved.extend(pair_plan_endpoints(unit, &path_policy, &requested));
    result
}

#[allow(clippy::too_many_arguments)]
async fn execute_unit_inner(
    state: &EditState,
    scope: &Scope,
    workspace: &WorkspacePolicy,
    unit: &EditUnit<'_>,
    call_id: &str,
    description: Option<&str>,
    mode: EditMode,
    input: &str,
    preview: FileApprovalPreviewSource<'_>,
    display: Option<&mut EditDisplay>,
    authorized: Option<Arc<AuthorizedFile>>,
    failed: &HashSet<PathBuf>,
    resolved: &mut Vec<(PathBuf, PathBuf)>,
    execution_id: &str,
    credit_path: &str,
    effects: &mut apply::EndpointEffects,
    path_policy: &omp_edit::path_policy::PathPolicy,
) -> CoreResult<String> {
    let mut inspection = Inspection::default();
    inspection.paths.push(unit.path.clone());
    for destination in &unit.destinations {
        inspection.paths.push(destination.clone());
        inspection.file_ops.push(FileOpIntent::Move { from: unit.path.clone(), to: destination.clone() });
    }
    let store = state.store_for(scope);
    let mut auth = if let Some(authorized) = authorized {
        source::AuthorizedSet::load_pre_authorized(scope, workspace, path_policy.clone(), &unit.path, unit.move_to.as_deref(), call_id, description, authorized, Some((failed, &mut *resolved))).await?
    } else {
        source::AuthorizedSet::load_initial(scope, workspace, path_policy.clone(), call_id, description, preview, &inspection, Some((failed, &mut *resolved))).await?
    };
    for _ in 0..MAX_AUTHORIZE_ROUNDS {
        if mode == EditMode::Hashline { verify_hashline_provenance(&auth, &store, input)?; }
        let probe = store.fork();
        let (outcome, pending) = {
            let mut source = auth.source();
            let outcome = unit.stage(&mut source, &probe);
            (outcome, source.take_pending())
        };
        let missing = if !pending.is_empty() { pending } else if let Ok(staged) = &outcome {
            auth.missing_staged_targets(staged)
        } else { Vec::new() };
        if !missing.is_empty() {
            if auth.authorize_pending(scope, workspace, missing, call_id, preview, Some((failed, &mut *resolved))).await? { continue; }
            return Err(policy::tool_error("edit target authorization did not converge"));
        }
        break;
    }
    for _ in 0..MAX_AUTHORIZE_ROUNDS {
        let guard = state.lock_settlement(scope).await;
        if mode == EditMode::Hashline { verify_hashline_provenance(&auth, &store, input)?; }
        let probe = store.fork();
        let (outcome, pending) = {
            let mut source = auth.source();
            let outcome = unit.stage(&mut source, &probe);
            (outcome, source.take_pending())
        };
        let missing = if !pending.is_empty() { pending } else if let Ok(staged) = &outcome {
            auth.missing_staged_targets(staged)
        } else { Vec::new() };
        if !missing.is_empty() {
            drop(guard);
            if auth.authorize_pending(scope, workspace, missing, call_id, preview, Some((failed, &mut *resolved))).await? { continue; }
            return Err(policy::tool_error("edit target authorization did not converge"));
        }
        let staged = outcome.map_err(|error| policy::tool_error(error.to_string()))?;
        let confirmed = staged.clone();
        let result = apply::commit_effects(&auth, staged, store, display, Some(effects), Some((state, scope, execution_id, credit_path))).await;
        if result.is_ok() { unit.settle(&confirmed); }
        return result;
    }
    Err(policy::tool_error("edit target authorization did not converge"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairs_authored_endpoints_with_canonical_paths_under_symlink_workspace() {
        let mut unit = EditUnit::new("file.txt".into(), Some("next.txt".into()), |_, _| Ok(Vec::new()));
        unit.destinations = vec!["next.txt".into()];
        let policy = omp_edit::path_policy::PathPolicy {
            cwd: PathBuf::from("/real/workspace"), home_dir: PathBuf::from("/real/workspace"),
            url_schemes: Vec::new(), url_alias_schemes: Vec::new(), plan_writable_roots: Vec::new(),
            plan_active: false, block_auto_generated: false,
        };
        let resolved = vec![
            (PathBuf::from("/real/workspace/file.txt"), PathBuf::from("/real/workspace/file.txt")),
            (PathBuf::from("/real/workspace/next.txt"), PathBuf::from("/elsewhere/next.txt")),
        ];
        assert_eq!(pair_plan_endpoints(&unit, &policy, &resolved), vec![
            ("file.txt".to_owned(), PathBuf::from("/real/workspace/file.txt")),
            ("next.txt".to_owned(), PathBuf::from("/elsewhere/next.txt")),
        ]);
    }
}
