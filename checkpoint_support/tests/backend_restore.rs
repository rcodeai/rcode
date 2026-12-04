//! Real-filesystem public API restore, generation, and retention integration tests.
//!
//! Spec: CSP-ACC-03, CSP-ACC-06, CSP-ACC-07

use rcode_checkpoint_support::{CheckpointNamespace, FileCheckpointBackend};
use rcode_core::{
    CheckpointBackend, CheckpointData, ConfigStore, CoreError,
    ParticipantSnapshot, CHECKPOINT_FORMAT_VERSION,
};
use std::path::Path;
use tempfile::TempDir;

fn store_for(root: &Path, retention: usize) -> ConfigStore {
    let document = serde_json::json!({
        "checkpoint": {
            "directory": root.to_string_lossy(),
            "retention": retention,
        }
    });
    ConfigStore::new(document.as_object().expect("object root").clone())
}

fn namespace() -> CheckpointNamespace {
    CheckpointNamespace::new("chatbot").expect("valid namespace")
}

fn data_with(payload: &[u8]) -> (CheckpointData, Vec<String>) {
    let participants = vec![
        ParticipantSnapshot {
            participant_id: "agent_runtime".to_string(),
            schema_version: 4,
            payload: payload.to_vec(),
        },
        ParticipantSnapshot {
            participant_id: "session_store".to_string(),
            schema_version: 2,
            payload: vec![0, 255, b'\n', b'{', b'}'],
        },
    ];
    let expected =
        participants.iter().map(|participant| participant.participant_id.clone()).collect();
    (
        CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants,
        },
        expected,
    )
}

async fn commit(
    backend: &FileCheckpointBackend,
    payload: &[u8],
) -> u64 {
    let (data, expected) = data_with(payload);
    let staging = backend.stage(data, &expected, None).await.expect("stage");
    staging.commit().await.expect("commit")
}

#[tokio::test]
async fn public_api_commits_restores_and_retains_newest_generations() {
    let temp = TempDir::new().expect("temporary root");
    let root = temp.path().join("checkpoints");
    let backend = FileCheckpointBackend::open_default(namespace(), store_for(&root, 2))
        .await
        .expect("open backend");
    assert!(backend.load_latest().await.expect("empty load").is_none());
    assert_eq!(commit(&backend, b"one").await, 1);
    assert_eq!(commit(&backend, b"two").await, 2);
    assert_eq!(commit(&backend, b"three").await, 3);

    let loaded = backend.load_latest().await.expect("load latest").expect("a generation");
    assert_eq!(loaded.generation, 3);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"three");
    let generations = root.join("chatbot").join("generations");
    let mut names: Vec<String> = std::fs::read_dir(&generations)
        .expect("read generations")
        .map(|entry| entry.expect("generation entry").file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "00000000000000000002".to_string(),
            "00000000000000000003".to_string(),
        ]
    );
}

#[tokio::test]
async fn corrupt_newest_generation_never_falls_back_to_the_older_one() {
    let temp = TempDir::new().expect("temporary root");
    let root = temp.path().join("checkpoints");
    let backend = FileCheckpointBackend::open_default(namespace(), store_for(&root, 3))
        .await
        .expect("open backend");
    assert_eq!(commit(&backend, b"first").await, 1);
    assert_eq!(commit(&backend, b"second").await, 2);

    let newest = root
        .join("chatbot")
        .join("generations")
        .join("00000000000000000002");
    std::fs::write(newest.join("manifest.json"), b"{corrupt").expect("corrupt newest manifest");
    let error = backend.load_latest().await.expect_err("corrupt newest fails closed");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert!(
        root.join("chatbot")
            .join("generations")
            .join("00000000000000000001")
            .is_dir(),
        "the older generation is retained and never used as a fallback"
    );
    assert_eq!(
        std::fs::read(newest.join("manifest.json")).expect("corrupt manifest remains"),
        b"{corrupt".to_vec(),
        "the newest generation is never repaired"
    );
}
