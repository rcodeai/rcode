include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

use rcode_checkpoint_support::{CheckpointNamespace, CheckpointSupport};
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, ConfigDocument, EngineBuilder, ExtensionRegistry,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn checkpoint_config(directory: &Path) -> ConfigDocument {
    let mut checkpoint = ConfigDocument::new();
    checkpoint.insert(
        "directory".to_string(),
        directory.to_string_lossy().into_owned().into(),
    );
    checkpoint.insert("retention".to_string(), 1.into());

    let mut config = ConfigDocument::new();
    config.insert("checkpoint".to_string(), checkpoint.into());
    config
}

#[tokio::test]
async fn generated_registry_is_empty_and_explicit_checkpoint_backend_is_installed_once() {
    let generated = build_generated_registry().expect("build minimal generated registry");
    assert_eq!(generated.iter().count(), 0);

    let temporary = tempfile::tempdir().expect("create isolated checkpoint directory");
    let checkpoint_directory = temporary.path().join("checkpoints");
    let namespace = CheckpointNamespace::new("minimal").expect("validate minimal namespace");
    let mut explicit = ExtensionRegistry::new();
    explicit
        .register(Arc::new(
            CheckpointSupport::new(namespace).expect("construct explicit checkpoint support"),
        ))
        .expect("register explicit checkpoint support");
    assert_eq!(explicit.iter().count(), 1);
    assert_eq!(
        explicit
            .iter()
            .filter(|extension| extension.name() == "checkpoint_support")
            .count(),
        1
    );

    let engine = EngineBuilder::new()
        .with_registry(explicit)
        .expect("install explicit checkpoint extension")
        .with_initial_config(checkpoint_config(&checkpoint_directory))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()
        .expect("build minimal composition");
    let root = engine.root_scope();
    engine.init().await.expect("initialize minimal composition");

    assert!(root.service::<dyn CheckpointBackend>().is_some());
    assert!(checkpoint_directory.join("minimal").join("lock").is_file());
    engine.shutdown().await.expect("shut down minimal composition");
}
