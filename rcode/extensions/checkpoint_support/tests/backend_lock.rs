//! Real child-process namespace lock exclusion and immediate reacquisition.
//!
//! Spec: CSP-ACC-02, CSP-ACC-15

use rcode_checkpoint_support::{CheckpointNamespace, FileCheckpointBackend};
use rcode_core::{
    CheckpointBackend, CheckpointData, ConfigStore, CoreError,
    ParticipantSnapshot, CHECKPOINT_FORMAT_VERSION,
};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use tempfile::TempDir;

fn store_for(root: &Path) -> ConfigStore {
    let document = serde_json::json!({
        "checkpoint": {
            "directory": root.to_string_lossy(),
            "retention": 3,
        }
    });
    ConfigStore::new(document.as_object().expect("object root").clone())
}

fn namespace() -> CheckpointNamespace {
    CheckpointNamespace::new("chatbot").expect("valid namespace")
}

/// Helper executed in a real child process by the cross-process test below. It is ignored
/// in the ordinary suite; the parent explicitly passes `--ignored` when spawning it.
#[test]
#[ignore = "spawned as a child helper by the cross-process acceptance test"]
fn child_lock_probe() {
    let (Some(root), Some(_probe)) = (
        std::env::var_os("RCODE_CSP_LOCK_CHILD_ROOT"),
        std::env::var_os("RCODE_CSP_LOCK_CHILD_PROBE"),
    ) else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("child runtime");
    runtime.block_on(async move {
        let backend =
            FileCheckpointBackend::open_default(namespace(), store_for(Path::new(&root)))
                .await
                .expect("child acquires the namespace lock");
        println!("CSP_LOCKED");
        std::io::stdout().flush().expect("flush child marker");
        let mut byte = [0u8; 1];
        std::io::stdin()
            .read_exact(&mut byte)
            .expect("parent release signal");
        drop(backend);
        println!("CSP_RELEASED");
        std::io::stdout().flush().expect("flush child release marker");
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_process_lock_exclusion_and_immediate_reacquisition() {
    let temp = TempDir::new().expect("temporary root");
    let root = temp.path().join("checkpoints");
    let child_home = temp.path().join("child-home");
    let child_tmp = temp.path().join("child-tmp");
    let child_cwd = temp.path().join("child-cwd");
    for directory in [&child_home, &child_tmp, &child_cwd] {
        std::fs::create_dir_all(directory).expect("prepare isolated child directory");
    }

    let mut command = Command::new(std::env::current_exe().expect("test executable"));
    command
        .arg("--exact")
        .arg("child_lock_probe")
        .arg("--ignored")
        .arg("--nocapture")
        .env_clear()
        .env("RCODE_CSP_LOCK_CHILD_ROOT", root.as_os_str())
        .env("RCODE_CSP_LOCK_CHILD_PROBE", "1")
        .env("HOME", child_home.as_os_str())
        .env("TMPDIR", child_tmp.as_os_str())
        .current_dir(&child_cwd);
    #[cfg(windows)]
    {
        command
            .env("USERPROFILE", child_home.as_os_str())
            .env("TEMP", child_tmp.as_os_str())
            .env("TMP", child_tmp.as_os_str());
        if let Some(system_root) = std::env::var_os("SYSTEMROOT") {
            command.env("SYSTEMROOT", system_root);
        }
        if let Some(windir) = std::env::var_os("WINDIR") {
            command.env("WINDIR", windir);
        }
    }
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child = command.spawn().expect("spawn child lock probe");

    let mut stdout = BufReader::new(child.stdout.take().expect("child stdout"));
    loop {
        let mut line = String::new();
        let read = stdout.read_line(&mut line).expect("read child output");
        assert!(read > 0, "child exited before acquiring the namespace lock");
        if line.trim() == "CSP_LOCKED" {
            break;
        }
    }

    let error = FileCheckpointBackend::open_default(namespace(), store_for(&root))
        .await
        .err()
        .expect("parent must not acquire a namespace locked by the child");
    assert!(matches!(error, CoreError::Checkpoint(_)));

    child
        .stdin
        .take()
        .expect("child stdin")
        .write_all(b"g")
        .expect("signal child release");
    let status = child.wait().expect("wait for child");
    assert!(
        status.success(),
        "child lock probe failed; its inherited stderr is shown above"
    );

    let backend = FileCheckpointBackend::open_default(namespace(), store_for(&root))
        .await
        .expect("immediate reacquisition after child exit");
    drop(backend);
}

fn single_participant(payload: &[u8]) -> (CheckpointData, Vec<String>) {
    let participant = ParticipantSnapshot {
        participant_id: "agent_runtime".to_string(),
        schema_version: 1,
        payload: payload.to_vec(),
    };
    let expected = vec![participant.participant_id.clone()];
    (
        CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants: vec![participant],
        },
        expected,
    )
}

#[tokio::test]
async fn lock_file_is_stable_across_commit_and_release() {
    let temp = TempDir::new().expect("temporary root");
    let root = temp.path().join("checkpoints");
    let lock_path = root.join("chatbot").join("lock");
    let backend = FileCheckpointBackend::open_default(namespace(), store_for(&root))
        .await
        .expect("open backend");
    let before = std::fs::metadata(&lock_path).expect("lock metadata");
    assert_eq!(before.len(), 0);
    let (data, expected) = single_participant(b"stable lock");
    let staging = backend.stage(data, &expected, None).await.expect("stage");
    assert_eq!(staging.commit().await.expect("commit"), 1);
    let after = std::fs::metadata(&lock_path).expect("lock metadata after commit");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(before.ino(), after.ino(), "lock path is never recreated");
    }
    assert_eq!(std::fs::read(&lock_path).expect("read lock file"), Vec::<u8>::new());

    backend.release_lock().await.expect("release");
    assert!(lock_path.is_file(), "the stable lock file persists");
    let reopened = FileCheckpointBackend::open_default(namespace(), store_for(&root))
        .await
        .expect("reacquire with the same stable lock path");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let current = std::fs::metadata(&lock_path).expect("current lock metadata");
        assert_eq!(before.ino(), current.ino());
    }
    drop(reopened);
}
