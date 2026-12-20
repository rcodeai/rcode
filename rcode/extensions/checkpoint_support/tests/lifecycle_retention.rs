//! Real `ConfigStore` -> `CheckpointSupport` -> file backend hot-retention integration
//! (`CSP-API-07`, `CSP-ACC-01`, `CSP-ACC-07`).

use async_trait::async_trait;
use rcode_checkpoint_support::{CheckpointConfig, CheckpointNamespace, CheckpointSupport};
use rcode_core::{
    CheckpointBackend, CheckpointData, CheckpointParticipation, ConfigDocument,
    ConfigReloadStatus, ConfigSourceAuthority, CoreError, CoreResult, EngineBuilder, Extension,
    Scope, CHECKPOINT_FORMAT_VERSION,
};
use serde_json::json;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

const NAMESPACE: &str = "retention";
const SOURCE_COORDINATOR: &str = "checkpoint_retention_source_coordinator";

/// Minimal source-coordinator fixture that proposes through the privately bound authority.
#[derive(Clone, Default)]
struct SourceCoordinator {
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl SourceCoordinator {
    async fn propose_reload(
        &self,
        scope: &Scope,
        desired: ConfigDocument,
    ) -> CoreResult<rcode_core::ConfigReloadOutcome> {
        let authority = self
            .authority
            .lock()
            .expect("source authority lock")
            .clone()
            .ok_or_else(|| CoreError::Config("source authority was not bound".to_string()))?;
        authority.propose_reload(scope, desired).await
    }
}

#[async_trait]
impl Extension for SourceCoordinator {
    fn name(&self) -> &str {
        SOURCE_COORDINATOR
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        let mut slot = self.authority.lock().expect("source authority lock");
        if slot.is_some() {
            return Err(CoreError::Config(
                "source authority was already bound".to_string(),
            ));
        }
        *slot = Some(authority);
        Ok(())
    }
}

fn path_text(path: &Path) -> String {
    path.to_str()
        .expect("temporary checkpoint root must be UTF-8")
        .to_owned()
}

fn checkpoint_document(directory: &Path, retention: usize) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "checkpoint".to_string(),
        json!({ "directory": path_text(directory), "retention": retention }),
    );
    document
}

fn empty_data() -> CheckpointData {
    CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants: Vec::new(),
    }
}

fn generation_name(generation: u64) -> String {
    format!("{generation:020}")
}

fn expected_names(generations: &[u64]) -> Vec<String> {
    generations.iter().map(|generation| generation_name(*generation)).collect()
}

fn committed_names(root: &Path) -> Vec<String> {
    let generations = root.join(NAMESPACE).join("generations");
    let mut names = std::fs::read_dir(generations)
        .expect("read generations directory")
        .map(|entry| {
            entry
                .expect("generation entry")
                .file_name()
                .into_string()
                .expect("generation name")
        })
        .filter(|name| name.len() == 20 && name.bytes().all(|byte| byte.is_ascii_digit()))
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[tokio::test]
async fn hot_retention_reload_pins_the_held_stage_and_applies_to_the_next_stage() {
    let temp = TempDir::new().expect("temporary checkpoint root");
    let root = temp.path().to_path_buf();
    let coordinator = SourceCoordinator::default();

    let engine = EngineBuilder::new()
        .with_initial_config(checkpoint_document(&root, 3))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(5))
        .with_shutdown_timeout(Duration::from_secs(5))
        .register(
            CheckpointSupport::new(
                CheckpointNamespace::new(NAMESPACE).expect("valid namespace"),
            )
            .expect("checkpoint support"),
        )
        .expect("register checkpoint support")
        .register(coordinator.clone())
        .expect("register source coordinator")
        .with_config_source_coordinator(SOURCE_COORDINATOR)
        .build()
        .expect("build engine");
    engine.init().await.expect("initialize engine");

    let scope = engine.root_scope();
    let store = scope.config_store().clone();
    let backend = scope
        .require_service::<dyn CheckpointBackend>()
        .expect("backend service");
    let initial_version = store.current().version();

    for generation in 1u64..=3 {
        let staging = backend
            .stage(empty_data(), &[], None)
            .await
            .expect("stage initial generation");
        assert_eq!(
            staging.commit().await.expect("commit initial generation"),
            generation
        );
    }
    assert_eq!(committed_names(&root), expected_names(&[1, 2, 3]));

    // Retention 3 is sampled when this stage starts. The staging handle is held while the
    // effective configuration changes below.
    let held = backend
        .stage(empty_data(), &[], None)
        .await
        .expect("stage pinned generation");

    let applied = coordinator
        .propose_reload(&scope, checkpoint_document(&root, 1))
        .await
        .expect("reload retention");
    assert_eq!(applied.status, ConfigReloadStatus::Applied);
    assert_eq!(applied.version, initial_version + 1);
    assert!(applied.pending_paths.is_empty());
    let effective: CheckpointConfig = store
        .current()
        .section("checkpoint")
        .expect("effective checkpoint section")
        .expect("checkpoint section present");
    assert_eq!(effective.retention, 1);

    // Reloading alone never prunes, and the held commit still uses its stage-start retention.
    assert_eq!(committed_names(&root), expected_names(&[1, 2, 3]));
    assert_eq!(
        held.commit().await.expect("commit pinned generation"),
        4,
        "the held staging must publish the next generation"
    );
    assert_eq!(
        committed_names(&root),
        expected_names(&[2, 3, 4]),
        "the held commit must prune with the retention sampled at stage start"
    );

    // The next stage samples the newly effective retention 1.
    let next = backend
        .stage(empty_data(), &[], None)
        .await
        .expect("stage post-reload generation");
    assert_eq!(
        next.commit().await.expect("commit post-reload generation"),
        5,
        "the next generation must follow the published held generation"
    );
    assert_eq!(
        committed_names(&root),
        expected_names(&[5]),
        "the next commit must apply the reloaded retention 1"
    );

    engine.shutdown().await.expect("shutdown engine");
}
