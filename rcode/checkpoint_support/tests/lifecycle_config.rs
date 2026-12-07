//! Deterministic `CheckpointConfig`, validation-hook, and restart-comparator tests
//! (`CSP-ACC-01`, `CSP-API-02`).
//!
//! Startup and reload tests keep checkpoint roots under `tempfile::TempDir`. Invalid startup
//! configurations and startup cases that resolve the default home run in controlled child
//! processes whose HOME/USERPROFILE and cwd are inside that TempDir; no test touches the real
//! home directory, mutates process-global environment or cwd, or contacts external services.

use async_trait::async_trait;
use rcode_checkpoint_support::{
    default_retention, CheckpointConfig, CheckpointNamespace, CheckpointSupport,
};
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, ConfigPath, ConfigReloadStatus,
    CoreError, CoreResult, Engine, EngineBuilder, Extension, Scope,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const NAMESPACE: &str = "config";
const INVALID_PROBE_ROOT_ENV: &str = "RCODE_CSP_INVALID_PROBE_ROOT";
const INVALID_PROBE_CASE_ENV: &str = "RCODE_CSP_INVALID_PROBE_CASE";
const INVALID_CASE_COUNT: u32 = 5;
const DEFAULT_HOME_PROBE_ROOT_ENV: &str = "RCODE_CSP_DEFAULT_HOME_PROBE_ROOT";
const DEFAULT_HOME_PROBE_CASE_ENV: &str = "RCODE_CSP_DEFAULT_HOME_PROBE_CASE";
const DEFAULT_HOME_CASE_COUNT: u32 = 3;

fn checkpoint_document(directory: Value, retention: usize) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "checkpoint".to_string(),
        json!({ "directory": directory, "retention": retention }),
    );
    document
}

fn directory_path() -> ConfigPath {
    ConfigPath::new(["checkpoint", "directory"]).unwrap()
}

fn build_engine(document: ConfigDocument) -> CoreResult<Engine> {
    EngineBuilder::new()
        .with_initial_config(document)
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(5))
        .with_shutdown_timeout(Duration::from_secs(5))
        .register(CheckpointSupport::new(CheckpointNamespace::new(NAMESPACE)?)?)?
        .build()
}

fn same_id_comparator(
    _active: &ConfigDocument,
    _desired: &ConfigDocument,
    _path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(true)
}

/// Re-registers the directory path during `init` to exercise the core registry rules.
struct RegistrationProbe {
    recorded: Arc<Mutex<(bool, bool)>>,
}

#[async_trait]
impl Extension for RegistrationProbe {
    fn name(&self) -> &str {
        "registration_probe"
    }

    fn after(&self) -> &[&str] {
        &["checkpoint_support"]
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let path = directory_path();
        let same_id = scope.config_store().declare_restart_required_with_comparator(
            path.clone(),
            "checkpoint_support.directory",
            same_id_comparator,
        );
        let different_id = scope.config_store().declare_restart_required_with_comparator(
            path,
            "checkpoint_support.other",
            same_id_comparator,
        );
        *self.recorded.lock().unwrap() = (
            same_id.is_ok(),
            matches!(different_id, Err(CoreError::Config(_))),
        );
        Ok(())
    }
}

#[test]
fn config_defaults_and_partial_sections_follow_the_schema() {
    assert_eq!(default_retention(), 3);
    assert_eq!(
        CheckpointConfig::default(),
        CheckpointConfig { directory: None, retention: 3 }
    );

    let absent: CheckpointConfig = serde_json::from_value(json!({})).unwrap();
    assert_eq!(absent, CheckpointConfig::default());

    let partial: CheckpointConfig = serde_json::from_value(json!({ "retention": 7 })).unwrap();
    assert_eq!(partial, CheckpointConfig { directory: None, retention: 7 });

    let directory_only: CheckpointConfig =
        serde_json::from_value(json!({ "directory": "/tmp/checkpoints" })).unwrap();
    assert_eq!(
        directory_only,
        CheckpointConfig {
            directory: Some(PathBuf::from("/tmp/checkpoints")),
            retention: 3,
        }
    );

    // Unknown fields follow the workspace convention and are ignored.
    let with_unknown: CheckpointConfig =
        serde_json::from_value(json!({ "namespace": "ignored", "retention": 2 })).unwrap();
    assert_eq!(with_unknown, CheckpointConfig { directory: None, retention: 2 });
}

fn path_text(path: PathBuf) -> String {
    path.to_str()
        .expect("temporary checkpoint probe path must be UTF-8")
        .to_owned()
}

fn invalid_checkpoint_document(root: &Path, case: u32) -> ConfigDocument {
    match case {
        0 => checkpoint_document(json!(path_text(root.join("checkpoints").join("zero"))), 0),
        1 => checkpoint_document(json!(""), 3),
        2 => checkpoint_document(json!("relative/base"), 3),
        3 => checkpoint_document(
            json!(path_text(root.join("nested").join("..").join("escape"))),
            3,
        ),
        4 => {
            let mut document = ConfigDocument::new();
            document.insert("checkpoint".to_string(), json!(["not", "an", "object"]));
            document
        }
        other => panic!("unknown invalid checkpoint probe case {other}"),
    }
}

/// Runs one invalid startup configuration in a child whose HOME/USERPROFILE and cwd both point
/// inside the parent's temporary root. Even if the validation under test regresses entirely, a
/// default `~` resolution or a relative checkpoint root can only write inside that root.
#[ignore = "spawned as a child helper by the invalid-section acceptance test"]
#[tokio::test]
async fn invalid_checkpoint_sections_child_probe() {
    let Some(root) = std::env::var_os(INVALID_PROBE_ROOT_ENV) else {
        return;
    };
    let Some(case) = std::env::var_os(INVALID_PROBE_CASE_ENV) else {
        return;
    };
    let case = case
        .to_str()
        .expect("invalid checkpoint probe case must be valid UTF-8")
        .parse::<u32>()
        .expect("numeric invalid checkpoint probe case");
    let root = PathBuf::from(root);
    if case == 3 {
        std::fs::create_dir_all(root.join("nested")).expect("temporary nested directory");
    }

    let engine = build_engine(invalid_checkpoint_document(&root, case)).unwrap();
    let error = match engine.init().await {
        Ok(()) => panic!("an invalid 'checkpoint' section must fail startup"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, CoreError::Config(_)),
        "unexpected startup error: {error}"
    );
}

#[test]
fn startup_rejects_invalid_checkpoint_sections() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().to_path_buf();
    let home = root.join("home");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let executable = std::env::current_exe().unwrap();

    for case in 0..INVALID_CASE_COUNT {
        let mut command = std::process::Command::new(&executable);
        command
            .arg("--exact")
            .arg("invalid_checkpoint_sections_child_probe")
            .arg("--ignored")
            .arg("--nocapture")
            .env_clear()
            .env(INVALID_PROBE_ROOT_ENV, &root)
            .env(INVALID_PROBE_CASE_ENV, case.to_string())
            .env("HOME", &home)
            .env("USERPROFILE", &home)
            .current_dir(&cwd);
        #[cfg(windows)]
        {
            for key in ["SystemRoot", "windir"] {
                if let Some(value) = std::env::var_os(key) {
                    command.env(key, value);
                }
            }
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "invalid checkpoint case {case} failed in isolated child; stdout: {}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn default_home_document(root: &Path, case: u32) -> ConfigDocument {
    match case {
        0 => ConfigDocument::new(),
        1 => {
            let mut document = ConfigDocument::new();
            document.insert("checkpoint".to_string(), json!({ "retention": 5 }));
            document
        }
        2 => {
            let mut document = ConfigDocument::new();
            document.insert(
                "checkpoint".to_string(),
                json!({ "directory": path_text(root.join("explicit")) }),
            );
            document
        }
        other => panic!("unknown default-home probe case {other}"),
    }
}

/// Runs an absent/partial startup in a child whose HOME/USERPROFILE and cwd are inside the
/// parent's temporary root. A default `~` therefore resolves inside that root, never the real
/// home, and an explicit relative fallback would write only into the controlled cwd.
#[ignore = "spawned as a child helper by the absent/partial startup acceptance test"]
#[tokio::test]
async fn default_home_startup_child_probe() {
    let Some(root) = std::env::var_os(DEFAULT_HOME_PROBE_ROOT_ENV) else {
        return;
    };
    let Some(case) = std::env::var_os(DEFAULT_HOME_PROBE_CASE_ENV) else {
        return;
    };
    let case = case
        .to_str()
        .expect("default-home probe case must be valid UTF-8")
        .parse::<u32>()
        .expect("numeric default-home probe case");
    let root = PathBuf::from(root);
    let expected_namespace = match case {
        0 | 1 => root
            .join("home")
            .join(".rcode")
            .join("local")
            .join("checkpoints")
            .join(NAMESPACE),
        2 => root.join("explicit").join(NAMESPACE),
        other => panic!("unknown default-home probe case {other}"),
    };

    let engine = build_engine(default_home_document(&root, case)).unwrap();
    engine.init().await.unwrap();
    assert!(
        engine
            .root_scope()
            .require_service::<dyn CheckpointBackend>()
            .is_ok(),
        "startup must register the backend for an absent/partial checkpoint section"
    );
    assert!(
        expected_namespace.is_dir(),
        "startup resolved the checkpoint root outside the controlled temporary location"
    );
    engine.shutdown().await.unwrap();
    assert!(
        expected_namespace.is_dir(),
        "shutdown must not remove the durable namespace directory"
    );
}

#[test]
fn startup_accepts_absent_and_partial_checkpoint_sections() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().to_path_buf();
    let home = root.join("home");
    let cwd = root.join("cwd");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let executable = std::env::current_exe().unwrap();

    for case in 0..DEFAULT_HOME_CASE_COUNT {
        let mut command = std::process::Command::new(&executable);
        command
            .arg("--exact")
            .arg("default_home_startup_child_probe")
            .arg("--ignored")
            .arg("--nocapture")
            .env_clear()
            .env(DEFAULT_HOME_PROBE_ROOT_ENV, &root)
            .env(DEFAULT_HOME_PROBE_CASE_ENV, case.to_string())
            .env("HOME", &home)
            .env("USERPROFILE", &home)
            .current_dir(&cwd);
        #[cfg(windows)]
        {
            for key in ["SystemRoot", "windir"] {
                if let Some(value) = std::env::var_os(key) {
                    command.env(key, value);
                }
            }
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "absent/partial checkpoint case {case} failed in isolated child; stdout: {}; stderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[tokio::test]
async fn startup_accepts_partial_fields_and_declares_exactly_the_restart_path() {
    let temp = tempfile::tempdir().unwrap();
    let engine = build_engine(checkpoint_document(
        json!(temp.path().to_string_lossy().into_owned()),
        4,
    ))
    .unwrap();
    engine.init().await.unwrap();

    let store = engine.root_scope().config_store().clone();
    assert_eq!(store.restart_required_paths(), vec![directory_path()]);
    assert!(store.pending_restart_paths().is_empty());

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn same_id_registration_is_idempotent_and_a_different_id_is_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let recorded = Arc::new(Mutex::new((false, false)));
    let mut document = ConfigDocument::new();
    document.insert(
        "checkpoint".to_string(),
        json!({ "directory": temp.path().to_string_lossy().into_owned() }),
    );
    let engine = EngineBuilder::new()
        .with_initial_config(document)
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(5))
        .with_shutdown_timeout(Duration::from_secs(5))
        .register(CheckpointSupport::new(CheckpointNamespace::new(NAMESPACE).unwrap()).unwrap())
        .unwrap()
        .register(RegistrationProbe { recorded: Arc::clone(&recorded) })
        .unwrap()
        .build()
        .unwrap();
    engine.init().await.unwrap();

    let recorded_value = *recorded.lock().unwrap();
    assert_eq!(recorded_value, (true, true));
    let store = engine.root_scope().config_store().clone();
    assert_eq!(store.restart_required_paths(), vec![directory_path()]);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn reload_applies_normalized_equal_raw_changes_and_pends_directory_changes() {
    let temp = tempfile::tempdir().unwrap();
    let active_raw = format!("{}/active", temp.path().display());
    let raw_equal = format!("{}/active//./", temp.path().display());
    let normalized_different = format!("{}/other", temp.path().display());

    let engine = build_engine(checkpoint_document(json!(active_raw), 3)).unwrap();
    engine.init().await.unwrap();
    let scope = engine.root_scope();
    let store = scope.config_store().clone();
    let initial_version = store.current().version();

    let applied = store
        .propose_reload(&scope, checkpoint_document(json!(raw_equal.clone()), 3))
        .await
        .unwrap();
    assert_eq!(applied.status, ConfigReloadStatus::Applied);
    assert_eq!(applied.version, initial_version + 1);
    assert!(applied.pending_paths.is_empty());
    assert_eq!(
        store
            .current()
            .document()
            .get("checkpoint")
            .and_then(|section| section.get("directory"))
            .and_then(Value::as_str),
        Some(raw_equal.as_str()),
        "a normalized-equal raw change still applies to the effective snapshot"
    );

    let pending = store
        .propose_reload(&scope, checkpoint_document(json!(normalized_different), 3))
        .await
        .unwrap();
    assert_eq!(pending.status, ConfigReloadStatus::Partial);
    assert_eq!(pending.version, applied.version);
    assert_eq!(pending.pending_paths, vec![directory_path()]);
    assert_eq!(
        store
            .current()
            .document()
            .get("checkpoint")
            .and_then(|section| section.get("directory"))
            .and_then(Value::as_str),
        Some(raw_equal.as_str()),
        "a restart-required directory change is never applied live"
    );

    let cleared = store
        .propose_reload(&scope, store.current().document().clone())
        .await
        .unwrap();
    assert_eq!(cleared.status, ConfigReloadStatus::Unchanged);
    assert_eq!(cleared.version, applied.version);
    assert!(cleared.pending_paths.is_empty());

    let rejected = store
        .propose_reload(&scope, checkpoint_document(json!(raw_equal), 0))
        .await
        .unwrap_err();
    assert!(matches!(rejected, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(store.current().version(), applied.version);
    assert!(store.pending_restart_paths().is_empty());

    engine.shutdown().await.unwrap();
}
