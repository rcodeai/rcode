//! Owner-scoped per-workspace extension override staging and apply (`CFG-API-10`, `CFG-API-13`, `CQC-API-04`).

use crate::overrides::Overrides;
use rcode_config_contract::{OverrideOp, ProjectFile, WorkspaceOverlayLayer};
use rcode_core::{
    ConfigPath, ConfigReloadOutcome, ConfigReloadStatus, CoreError, CoreResult,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Maps a workspace extension target layer to its per-workspace extension `Overrides` slot
/// (`Shared` for Shared extension overlay, `Local` for Local extension overlay).
pub(crate) fn project_file(layer: WorkspaceOverlayLayer) -> ProjectFile {
    match layer {
        WorkspaceOverlayLayer::Shared => ProjectFile::Shared,
        WorkspaceOverlayLayer::Local => ProjectFile::Local,
    }
}

/// Builds a candidate `Overrides` contribution for one owner on one workspace layer without
/// mutating `prior`, enforcing non-empty batch, owner isolation, plain-data/selector rules,
/// and frozen restart-path checks (`CFG-API-10`, `CQC-API-04`).
pub(crate) fn stage_layer_runtime(
    prior: &Overrides,
    owner: &str,
    ops: Vec<OverrideOp>,
    restart_paths: &[ConfigPath],
) -> CoreResult<Overrides> {
    if ops.is_empty() {
        return Err(CoreError::Config(
            "extension override batch must not be empty; include at least one set or remove operation"
                .to_owned(),
        ));
    }
    let mut candidate = prior.clone();
    candidate.apply_runtime(owner, ops, restart_paths)?;
    Ok(candidate)
}

fn inactive_workspace_error() -> CoreError {
    CoreError::Config(
        "workspace override target does not match an active workspace projection".to_owned(),
    )
}

fn exact_lookup_key(canonical_cwd: &Path) -> PathBuf {
    std::fs::canonicalize(canonical_cwd).unwrap_or_else(|_| canonical_cwd.to_path_buf())
}

/// Applies one owner-bound workspace extension override batch under Loader's serialized
/// source transaction without touching root `ConfigStore` (`CFG-API-10`, `CFG-API-13`).
pub(crate) async fn apply_workspace_target(
    core: &crate::LoaderCore,
    canonical_cwd: PathBuf,
    layer: WorkspaceOverlayLayer,
    owner: &str,
    ops: Vec<OverrideOp>,
) -> CoreResult<ConfigReloadOutcome> {
    let permit = core
        .admit_programmatic_reload()
        .ok_or(CoreError::Cancelled)?;
    let scope = crate::lock(&core.state)
        .scope
        .clone()
        .ok_or_else(|| {
            CoreError::Config(
                "'config_loader' has not been initialized; initialize rcode before applying extension overrides"
                    .to_owned(),
            )
        })?;
    crate::runtime::preflight(&scope)?;

    // Caller holds `core.transaction`; `rebuild_workspace_locked` relies on that guard.
    let transaction = Arc::clone(&core.transaction).lock_owned().await;
    crate::runtime::preflight(&scope)?;
    if ops.is_empty() {
        return Err(CoreError::Config(
            "extension override batch must not be empty; include at least one set or remove operation"
                .to_owned(),
        ));
    }

    // Exact active canonical key only: never create a projection or orphan bucket.
    let canonical_key = exact_lookup_key(&canonical_cwd);
    let workspace = crate::lock(&core.state).workspace.clone();
    let entry = workspace
        .lookup(&canonical_key)
        .ok_or_else(inactive_workspace_error)?;

    let file = project_file(layer);
    let prior = entry.extension_overrides(file);
    let candidate = stage_layer_runtime(
        &prior,
        owner,
        ops,
        &scope.config_store().restart_required_paths(),
    )
    .map_err(|error| CoreError::Config(crate::extension_override_failure("runtime", owner, &error)))?;
    let changed = candidate != prior;

    // Commit the private candidate via strict validation and atomic publication: the
    // accepted extension slot and file baselines advance only inside that single commit,
    // and a rejected candidate never mutates accepted state or falls back to last-good.
    core.commit_workspace_extension_candidate_locked(&canonical_key, file, candidate)
        .await?;

    drop(transaction);
    drop(permit);
    // Workspace acceptance advances only that workspace's local revision: report the
    // untouched root version and pending set (`CFG-API-13`).
    Ok(ConfigReloadOutcome {
        status: if changed {
            ConfigReloadStatus::Applied
        } else {
            ConfigReloadStatus::Unchanged
        },
        version: scope.config_store().current().version(),
        pending_paths: scope.config_store().pending_restart_paths(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{ConfigOverrideSink, OverrideTarget};
    use rcode_core::ConfigDocument;
    use serde_json::{json, Value};

    fn path(segments: &[&str]) -> ConfigPath {
        ConfigPath::new(segments.iter().copied()).expect("valid test path")
    }

    fn set(segments: &[&str], value: Value) -> OverrideOp {
        OverrideOp::Set(path(segments), value)
    }

    fn get<'a>(document: &'a ConfigDocument, segments: &[&str]) -> Option<&'a Value> {
        let (first, rest) = segments.split_first()?;
        let mut value = document.get(*first)?;
        for segment in rest {
            value = value.get(*segment)?;
        }
        Some(value)
    }

    #[test]
    fn workspace_overlay_shared_local_and_workspace_buckets_stay_isolated() {
        assert_eq!(project_file(WorkspaceOverlayLayer::Shared), ProjectFile::Shared);
        assert_eq!(project_file(WorkspaceOverlayLayer::Local), ProjectFile::Local);

        let shared_a = stage_layer_runtime(
            &Overrides::default(),
            "owner",
            vec![set(&["ui", "theme"], json!("shared"))],
            &[],
        )
        .unwrap();
        let local_a = stage_layer_runtime(
            &Overrides::default(),
            "owner",
            vec![set(&["ui", "theme"], json!("local"))],
            &[],
        )
        .unwrap();
        let shared_b = stage_layer_runtime(
            &Overrides::default(),
            "owner",
            vec![set(&["ui", "theme"], json!("other-ws"))],
            &[],
        )
        .unwrap();

        assert_eq!(get(&shared_a.merge().unwrap().0, &["ui", "theme"]), Some(&json!("shared")));
        assert_eq!(get(&local_a.merge().unwrap().0, &["ui", "theme"]), Some(&json!("local")));
        assert_eq!(get(&shared_b.merge().unwrap().0, &["ui", "theme"]), Some(&json!("other-ws")));
    }

    #[test]
    fn workspace_overlay_omits_conflicts_and_restores_when_contender_withdraws() {
        let mut overlays = Overrides::default();
        overlays
            .apply_runtime(
                "owner_a",
                vec![
                    set(&["app", "shared_leaf"], json!(7)),
                    set(&["app", "only_a"], json!("a")),
                    set(&["app", "same"], json!(true)),
                ],
                &[],
            )
            .unwrap();
        overlays = stage_layer_runtime(
            &overlays,
            "owner_b",
            vec![
                set(&["app", "shared_leaf"], json!(9)),
                set(&["app", "only_b"], json!("b")),
                set(&["app", "same"], json!(true)),
            ],
            &[],
        )
        .unwrap();

        let (merged, conflicts) = overlays.merge().unwrap();
        assert!(get(&merged, &["app", "shared_leaf"]).is_none());
        assert_eq!(conflicts, vec!["app.shared_leaf".to_owned()]);
        assert_eq!(get(&merged, &["app", "only_a"]), Some(&json!("a")));
        assert_eq!(get(&merged, &["app", "only_b"]), Some(&json!("b")));
        assert_eq!(get(&merged, &["app", "same"]), Some(&json!(true)));

        overlays = stage_layer_runtime(
            &overlays,
            "owner_b",
            vec![OverrideOp::Remove(path(&["app", "shared_leaf"]))],
            &[],
        )
        .unwrap();
        let (after, after_conflicts) = overlays.merge().unwrap();
        assert_eq!(get(&after, &["app", "shared_leaf"]), Some(&json!(7)));
        assert!(after_conflicts.is_empty());
    }

    #[test]
    fn workspace_overlay_staging_rejects_empty_plain_selector_and_restart_violations_atomically() {
        let restart = vec![path(&["server", "port"])];
        let mut accepted = Overrides::default();
        accepted
            .apply(
                "owner",
                vec![set(&["server", "port"], json!(8080)), set(&["ok"], json!(1))],
            )
            .unwrap();

        assert!(stage_layer_runtime(&accepted, "owner", vec![], &restart).is_err());
        assert!(stage_layer_runtime(
            &accepted,
            "owner",
            vec![set(&["ok"], json!(2)), set(&["server", "port"], json!(9090))],
            &restart,
        )
        .is_err());
        assert!(stage_layer_runtime(
            &accepted,
            "owner",
            vec![set(&["bad"], json!(["plain", "!touch /tmp/pwn"]))],
            &restart,
        )
        .is_err());
        assert!(stage_layer_runtime(
            &accepted,
            "owner",
            vec![set(&["config_loader", "path"], json!("/tmp/other"))],
            &restart,
        )
        .is_err());
        assert!(stage_layer_runtime(
            &accepted,
            "owner",
            vec![set(&["config_loader", "env_prefix"], json!("EVIL"))],
            &restart,
        )
        .is_err());

        let (unchanged, _) = accepted.merge().unwrap();
        assert_eq!(get(&unchanged, &["ok"]), Some(&json!(1)));
        assert_eq!(get(&unchanged, &["server", "port"]), Some(&json!(8080)));
        assert!(get(&unchanged, &["bad"]).is_none());
    }

    #[test]
    fn workspace_overlay_clear_and_remove_prune_only_target_owner() {
        let mut overrides = Overrides::default();
        overrides
            .apply_runtime("a", vec![set(&["tree", "branch", "leaf"], json!(1))], &[])
            .unwrap();
        overrides = stage_layer_runtime(
            &overrides,
            "b",
            vec![set(&["tree", "branch", "other"], json!(2))],
            &[],
        )
        .unwrap();
        overrides = stage_layer_runtime(
            &overrides,
            "a",
            vec![
                OverrideOp::Remove(path(&["missing", "path"])),
                OverrideOp::Remove(path(&["tree", "branch", "leaf"])),
            ],
            &[],
        )
        .unwrap();
        let (merged, _) = overrides.merge().unwrap();
        assert_eq!(get(&merged, &["tree", "branch", "other"]), Some(&json!(2)));
        assert!(get(&merged, &["tree", "branch", "leaf"]).is_none());

        overrides = stage_layer_runtime(&overrides, "b", vec![OverrideOp::Clear], &[]).unwrap();
        assert!(overrides.merge().unwrap().0.is_empty());
    }

    #[tokio::test]
    async fn project_target_apply_rejects_inactive_workspace_without_side_effects() {
        let scope = rcode_core::Scope::new_root(ConfigDocument::new());
        scope.config_store().freeze_startup().unwrap();
        let core = crate::LoaderCore::for_test(Arc::new(crate::ProcessEnvironment), None);
        crate::lock(&core.state).scope = Some(scope.clone());
        let root_version = scope.config_store().current().version();
        let cwd = std::env::temp_dir().join("rcode-overlay-inactive-does-not-exist-9f31");
        let value = "secret-overlay-value-123";

        let error = core
            .apply_target(
                "owner_x",
                OverrideTarget::Workspace {
                    canonical_cwd: cwd.clone(),
                    layer: WorkspaceOverlayLayer::Shared,
                },
                vec![set(&["demo", "k"], json!(value))],
            )
            .await
            .expect_err("inactive workspace target must be rejected");

        let text = error.to_string();
        assert!(text.contains("active workspace projection"));
        assert!(!text.contains(value));
        assert!(!text.contains("owner_x"));
        assert!(!text.contains(&cwd.to_string_lossy().into_owned()));
        assert_eq!(scope.config_store().current().version(), root_version);
        let state = crate::lock(&core.state);
        assert!(state.workspace.lookup(&cwd).is_none());
        assert!(state.extension_overrides.merge().unwrap().0.is_empty());
    }

    #[tokio::test]
    async fn project_target_apply_global_delegates_and_workspace_honors_drain_seal() {
        let scope = rcode_core::Scope::new_root(ConfigDocument::new());
        scope.config_store().freeze_startup().unwrap();
        let core = crate::LoaderCore::for_test(Arc::new(crate::ProcessEnvironment), None);
        crate::lock(&core.state).scope = Some(scope.clone());

        let global_err = core
            .apply_target("owner", OverrideTarget::Global, Vec::new())
            .await
            .expect_err("empty global batch rejected");
        assert!(global_err.to_string().contains("must not be empty"));

        crate::lock(&core.state).reload_gate_closed = true;
        let err = apply_workspace_target(
            &core,
            PathBuf::from("/nonexistent-workspace"),
            WorkspaceOverlayLayer::Local,
            "owner",
            vec![set(&["demo", "k"], json!(1))],
        )
        .await
        .expect_err("sealed DrainObservers gate refuses workspace override");
        assert!(matches!(err, CoreError::Cancelled));
    }
}
