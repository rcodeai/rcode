//! Process-local JSONL lease and legacy lock-file regressions over the public extension API
//! (`STR-ACC-08`, `STR-ACC-09`, `STR-EXC-05`). Cross-process sharing is unsupported.

use rcode_core::{ConfigDocument, CoreError, Extension, Scope};
use rcode_protocol::{
    AgentId, DialogMessage, ModelFieldPatch, ModelSpec, SessionId, SessionMeta,
    SessionModelConfig, SessionModelPatch, SessionStore, StoreDeleteOutcome,
};
use rcode_session_store::SessionStoreExtension;
use serde_json::Value;
use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(20);

fn config_document(data_dir: &Path) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "data_dir": data_dir.display().to_string(),
            "fsync_on_append": false,
        }),
    );
    document
}

async fn open_store(data_dir: &Path) -> (Scope, Arc<dyn SessionStore>) {
    let scope = Scope::new_root(config_document(data_dir));
    let extension = Arc::new(SessionStoreExtension::new());
    extension.init(&scope).await.expect("extension init");
    scope.config_store().freeze_startup().expect("freeze config store");
    extension.post_init(&scope).await.expect("extension post-init");
    let store = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    (scope, store)
}

fn meta(session_id: &SessionId, created_at_ms: u64) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        title: Some(format!("session {}", session_id.0)),
        created_at_ms,
        directory: None,
        tags: vec!["process-local".to_string()],
        metadata: BTreeMap::new(),
        extra: serde_json::Map::<String, Value>::new(),
    }
}

async fn must_complete<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("operation did not complete before the safety timeout")
}

async fn assert_pending<F: Future>(future: &mut Pin<Box<F>>, operation: &str) {
    tokio::select! {
        biased;
        _ = &mut *future => panic!("{operation}: completed while another handle held the lease"),
        _ = std::future::ready(()) => {}
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_public_handles_serialize_in_process_and_try_lease_is_nonblocking() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (_scope_a, store_a) = open_store(&data_dir).await;
    let (_scope_b, store_b) = open_store(&data_dir).await;
    let session = SessionId::new("process-local");
    let other = SessionId::new("process-local-other");
    let agent = AgentId::new("main");
    store_a.create_session(meta(&session, 1)).await.expect("create session");
    store_a.create_session(meta(&other, 2)).await.expect("create other session");

    let held = must_complete(store_a.lease_session(&session)).await.expect("held lease");
    assert!(matches!(
        must_complete(store_b.try_lease_session(&session)).await,
        Err(CoreError::External { extension, message })
            if extension == "session_store" && message == "session is busy"
    ));

    let mut queued = Box::pin(store_b.lease_session(&session));
    assert_pending(&mut queued, "cross-store same-session lease").await;
    let mut load = Box::pin(store_b.load_session(&session));
    assert_pending(&mut load, "load during held lease").await;
    drop(load);

    let other_lease = must_complete(store_b.lease_session(&other))
        .await
        .expect("distinct session proceeds concurrently");
    other_lease.release().await.expect("release distinct lease");

    held.append_message(&agent, DialogMessage::user("kept", 3)).await.expect("append");
    must_complete(held.release()).await.expect("release held lease");
    let acquired = must_complete(queued).await.expect("queued lease after release");
    assert_eq!(acquired.session_id(), &session);
    must_complete(acquired.release()).await.expect("release queued lease");

    let try_lease = must_complete(store_b.try_lease_session(&session))
        .await
        .expect("nonblocking lease after release");
    must_complete(try_lease.release()).await.expect("release nonblocking lease");
    assert!(!data_dir.join("sessions/process-local.lock").exists());
    assert!(!data_dir.join("sessions/process-local-other.lock").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_preexisting_lock_file_is_not_locked_read_or_cleaned() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (_scope, store) = open_store(&data_dir).await;
    let session = SessionId::new("legacy-lock");
    let agent = AgentId::new("main");
    store.create_session(meta(&session, 1)).await.expect("create session");

    let legacy_path = data_dir.join("sessions/legacy-lock.lock");
    std::fs::write(&legacy_path, b"user-owned-legacy-bytes").expect("seed legacy lock file");
    let legacy_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&legacy_path)
        .expect("open legacy file");
    legacy_file.try_lock().expect("hold OS lock on legacy file");

    let lease = must_complete(store.lease_session(&session))
        .await
        .expect("session lease ignores locked legacy sibling file");
    lease.append_message(&agent, DialogMessage::user("before-delete", 2)).await.expect("append");
    must_complete(lease.release()).await.expect("release lease");
    assert_eq!(
        must_complete(store.delete_session(&session)).await.expect("delete session"),
        StoreDeleteOutcome::Deleted
    );
    store.create_session(meta(&session, 3)).await.expect("recreate session");

    assert_eq!(
        std::fs::read(&legacy_path).expect("legacy file bytes preserved"),
        b"user-owned-legacy-bytes"
    );
    let listed = store.list_sessions().await.expect("list sessions");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].session_id, session);
    assert!(!data_dir.join("sessions/process-local.lock").exists());
    drop(legacy_file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_in_process_concurrent_disjoint_model_patches_preserve_both_fields() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (_scope, store) = open_store(&data_dir).await;
    let session = SessionId::new("in-process-model-patch");
    let mut initial_meta = meta(&session, 1);
    SessionModelConfig {
        primary: Some(test_model("initial/primary:default")),
        fallbacks: vec![test_model("initial/fallback:default")],
    }
    .apply_to_metadata(&mut initial_meta.metadata);
    store.create_session(initial_meta.clone()).await.expect("create model-patch session");

    let first_store = Arc::clone(&store);
    let first_session = session.clone();
    let primary = tokio::spawn(async move {
        first_store
            .patch_session_model(
                &first_session,
                SessionModelPatch {
                    primary: ModelFieldPatch::Set(test_model("process/primary:default")),
                    fallbacks: ModelFieldPatch::Preserve,
                },
            )
            .await
    });
    let fallback = store
        .patch_session_model(
            &session,
            SessionModelPatch {
                primary: ModelFieldPatch::Preserve,
                fallbacks: ModelFieldPatch::Set(vec![test_model("process/fallback:default")]),
            },
        )
        .await
        .expect("fallback patch");
    assert!(fallback.changed);
    assert!(must_complete(primary).await.expect("primary task").expect("primary patch").changed);

    let mut expected = initial_meta;
    SessionModelConfig {
        primary: Some(test_model("process/primary:default")),
        fallbacks: vec![test_model("process/fallback:default")],
    }
    .apply_to_metadata(&mut expected.metadata);
    assert_eq!(store.load_session(&session).await.expect("load model patches"), expected);
}

fn test_model(raw: &str) -> ModelSpec {
    ModelSpec::parse(raw).expect("valid test model")
}
