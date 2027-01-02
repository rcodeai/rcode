//! Workspace-scoped namespace persistence (`DST-API-06`, `DST-INV-03`).
//!
//! A handle is bound to one workspace root `<entry.root>/data_store/namespaces`. Every operation
//! acquires the DataStore-owned workspace gate, revalidates the workspace binding under that gate,
//! and reuses the exact `DST-API-03` snapshot format, limits, CAS/revision rules, cancellation
//! handoff and durability barriers. Missing directories/files read as empty without creating
//! anything; only an actual mutation lazily creates `data_store/namespaces`.

use crate::storage::{
    data_error, encode_component, mutate_workspace_namespace_sync, namespace_gate,
    read_workspace_namespace_sync, validate_key, validate_value_bytes, CancelOnDrop,
    CommitHandoff, NamespaceOp, NamespaceSnapshot,
};
use crate::workspace::WorkspaceNamespaceBinding;
use async_trait::async_trait;
use rcode_core::CoreResult;
use rcode_protocol::{
    DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, WorkspaceNamespaces,
};
use serde_json::Value;
use std::sync::Arc;

/// Workspace-bound namespace handle (`PROTO-API-15`, `DST-API-06`).
pub(crate) struct WorkspaceNamespaceHandle {
    binding: WorkspaceNamespaceBinding,
}

impl WorkspaceNamespaceHandle {
    pub(crate) fn new(binding: WorkspaceNamespaceBinding) -> Self {
        Self { binding }
    }

    async fn read(&self, namespace: &DataNamespace) -> CoreResult<NamespaceSnapshot> {
        let namespace = encode_component(namespace.as_str());
        let binding = self.binding.clone();
        let workspace_root = self.binding.workspace_root().to_path_buf();
        let gate = self.binding.lock_gate().await;
        tokio::task::spawn_blocking(move || {
            let _gate = gate;
            binding.revalidate_locked()?;
            read_workspace_namespace_sync(&workspace_root, &namespace)
        })
        .await
        .map_err(|_| data_error("namespace read task failed"))?
    }

    async fn mutate(
        &self,
        namespace: &DataNamespace,
        operation: NamespaceOp,
    ) -> CoreResult<DataMutationOutcome> {
        let namespace = encode_component(namespace.as_str());
        let workspace_root = self.binding.workspace_root().to_path_buf();
        let data_path = workspace_root
            .join("data_store")
            .join("namespaces")
            .join(format!("{namespace}.json"));
        // The workspace gate is always acquired before the per-namespace gate; global namespace
        // mutations never acquire the workspace gate, so this ordering cannot deadlock.
        let workspace_gate = self.binding.lock_gate().await;
        let namespace_gate = namespace_gate(data_path);
        let namespace_gate_guard = namespace_gate.lock_owned().await;
        let handoff = CommitHandoff::new();
        let cancel_guard = CancelOnDrop::new(Arc::clone(&handoff));
        let binding = self.binding.clone();
        let hooks = self.binding.commit_hooks();
        let result = tokio::task::spawn_blocking(move || {
            let _workspace_gate = workspace_gate;
            let _namespace_gate = namespace_gate_guard;
            binding.revalidate_locked()?;
            mutate_workspace_namespace_sync(
                &workspace_root,
                &namespace,
                operation,
                &handoff,
                &hooks,
            )
        })
        .await;
        drop(cancel_guard);
        match result {
            Ok(result) => result,
            Err(_) => Err(data_error("namespace mutation task failed")),
        }
    }
}

#[async_trait]
impl WorkspaceNamespaces for WorkspaceNamespaceHandle {
    async fn get(&self, namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>> {
        validate_key(key)?;
        let snapshot = self.read(namespace).await?;
        Ok(snapshot.get_entry(key))
    }

    async fn contains(&self, namespace: &DataNamespace, key: &str) -> CoreResult<bool> {
        validate_key(key)?;
        let snapshot = self.read(namespace).await?;
        Ok(snapshot.contains_key(key))
    }

    async fn keys(&self, namespace: &DataNamespace) -> CoreResult<Vec<String>> {
        let snapshot = self.read(namespace).await?;
        Ok(snapshot.sorted_keys())
    }

    async fn set(
        &self,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        validate_key(key)?;
        validate_value_bytes(&value)?;
        self.mutate(
            namespace,
            NamespaceOp::Set {
                key: key.to_string(),
                expectation,
                value,
            },
        )
        .await
    }

    async fn remove(
        &self,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        validate_key(key)?;
        self.mutate(
            namespace,
            NamespaceOp::Remove {
                key: key.to_string(),
                expectation,
            },
        )
        .await
    }

    async fn clear(&self, namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        self.mutate(namespace, NamespaceOp::Clear).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{activate_sync, ActiveDataStore, CommitHooks};
    use crate::workspace::namespace_binding;
    use rcode_core::CoreError;
    use rcode_protocol::{
        DataApplied, DataCommit, WorkspaceStorageEntry, WorkspaceStorageMetadata,
    };
    use serde_json::{json, Value};
    use std::path::{Path, PathBuf};
    use std::sync::{Condvar, Mutex as StdMutex};
    use std::time::Duration;

    const WORKSPACE_ID: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";
    const SECOND_WORKSPACE_ID: &str = "a3b9c0d1-1234-4abc-8def-0123456789ab";

    struct Harness {
        _temp: tempfile::TempDir,
        active: Arc<ActiveDataStore>,
        entry: WorkspaceStorageEntry,
        handle: Arc<dyn WorkspaceNamespaces>,
    }

    fn namespace(name: &str) -> DataNamespace {
        DataNamespace::new("mcp", name).expect("valid namespace")
    }

    fn external_error(result: CoreResult<impl std::fmt::Debug>) {
        match result {
            Err(CoreError::External { extension, .. }) => assert_eq!(extension, "data_store"),
            other => panic!("expected value-free data_store error, got {other:?}"),
        }
    }

    fn workspace_entry(
        active: &ActiveDataStore,
        id: &str,
        bound: &Path,
    ) -> WorkspaceStorageEntry {
        let root = active.workspaces_root().join(id);
        std::fs::create_dir_all(&root).expect("workspace root");
        let metadata = WorkspaceStorageMetadata {
            directory: bound.to_path_buf(),
        };
        std::fs::write(
            root.join("metadata.json"),
            serde_json::to_vec(&metadata).expect("encode metadata"),
        )
        .expect("write metadata");
        WorkspaceStorageEntry {
            id: id.to_string(),
            directory: bound.to_path_buf(),
            root,
        }
    }

    fn setup_with_hooks(hooks: CommitHooks) -> Harness {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let active = Arc::new(
            activate_sync(temp.path().join("data-root")).expect("activate data store"),
        );
        let project = temp.path().join("project");
        std::fs::create_dir_all(&project).expect("project dir");
        let bound = std::fs::canonicalize(&project).expect("canonical project");
        let entry = workspace_entry(&active, WORKSPACE_ID, &bound);
        let binding = namespace_binding(Arc::clone(&active), &entry, hooks).expect("binding");
        let handle: Arc<dyn WorkspaceNamespaces> = Arc::new(WorkspaceNamespaceHandle::new(binding));
        Harness {
            _temp: temp,
            active,
            entry,
            handle,
        }
    }

    fn setup() -> Harness {
        setup_with_hooks(CommitHooks::default())
    }

    fn namespaces_dir(entry: &WorkspaceStorageEntry) -> PathBuf {
        entry.root.join("data_store").join("namespaces")
    }

    fn snapshot_path(entry: &WorkspaceStorageEntry, namespace: &DataNamespace) -> PathBuf {
        namespaces_dir(entry).join(format!("{}.json", encode_component(namespace.as_str())))
    }

    #[tokio::test]
    async fn lazy_reads_cas_revisions_and_limits_match_global_namespace_parity() {
        let harness = setup();
        let ns = namespace("servers");
        let other = namespace("other");
        assert!(!harness.entry.root.join("data_store").exists());

        // Missing directories and namespace read as empty without creating anything.
        assert!(harness.handle.get(&ns, "k").await.expect("get").is_none());
        assert!(!harness.handle.contains(&ns, "k").await.expect("contains"));
        assert!(harness.handle.keys(&ns).await.expect("keys").is_empty());
        assert!(!harness.entry.root.join("data_store").exists());

        // A present data_store without namespaces also reads empty and creates nothing.
        std::fs::create_dir(harness.entry.root.join("data_store")).expect("create data_store");
        assert!(harness.handle.get(&ns, "k").await.expect("get").is_none());
        assert!(harness.handle.keys(&ns).await.expect("keys").is_empty());
        assert!(!harness.entry.root.join("data_store").join("namespaces").exists());
        std::fs::remove_dir(harness.entry.root.join("data_store")).expect("remove data_store");

        // Absent no-op/conflict mutations create no directories.
        assert!(matches!(
            harness.handle.clear(&ns).await.expect("clear absent"),
            DataMutationOutcome::Unchanged
        ));
        assert!(matches!(
            harness
                .handle
                .remove(&ns, "missing", DataExpectation::Any)
                .await
                .expect("remove absent"),
            DataMutationOutcome::Unchanged
        ));
        match harness
            .handle
            .remove(&ns, "missing", DataExpectation::Revision(1))
            .await
            .expect("conflict absent")
        {
            DataMutationOutcome::Conflict { current: None } => {}
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(!harness.entry.root.join("data_store").exists());

        // Key/value validation happens before any mutation or directory creation.
        assert!(matches!(
            harness.handle.set(&ns, "", DataExpectation::Any, json!(1)).await,
            Err(CoreError::External { .. })
        ));
        let oversized = Value::String("x".repeat(rcode_protocol::DATA_VALUE_MAX_BYTES + 1));
        assert!(matches!(
            harness
                .handle
                .set(&ns, "big", DataExpectation::Absent, oversized)
                .await,
            Err(CoreError::LimitExceeded { .. })
        ));
        assert!(!harness.entry.root.join("data_store").exists());

        // First applied mutation lazily creates data_store/namespaces and the snapshot file.
        match harness
            .handle
            .set(&ns, "b", DataExpectation::Absent, json!({"v": 1}))
            .await
            .expect("create b")
        {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }) => {
                assert_eq!(entry.revision, 1);
                assert_eq!(entry.value, json!({"v": 1}));
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(namespaces_dir(&harness.entry).is_dir());
        assert!(snapshot_path(&harness.entry, &ns).is_file());

        // Sorted unique keys and isolation from other namespaces.
        harness
            .handle
            .set(&ns, "a", DataExpectation::Any, Value::Null)
            .await
            .expect("create a");
        assert_eq!(
            harness.handle.keys(&ns).await.expect("keys"),
            vec!["a".to_string(), "b".to_string()]
        );
        assert!(harness.handle.keys(&other).await.expect("other keys").is_empty());
        let null_entry = harness
            .handle
            .get(&ns, "a")
            .await
            .expect("get null")
            .expect("present null");
        assert_eq!(null_entry.value, Value::Null);
        assert_eq!(null_entry.revision, 1);

        // CAS conflict/unchanged/revision increment semantics.
        match harness
            .handle
            .set(&ns, "b", DataExpectation::Absent, json!(2))
            .await
            .expect("conflict")
        {
            DataMutationOutcome::Conflict {
                current: Some(current),
            } => assert_eq!(current.revision, 1),
            other => panic!("unexpected outcome: {other:?}"),
        }
        match harness
            .handle
            .set(&ns, "b", DataExpectation::Revision(1), json!({"v": 2}))
            .await
            .expect("replace")
        {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }) => assert_eq!(entry.revision, 2),
            other => panic!("unexpected outcome: {other:?}"),
        }
        match harness
            .handle
            .remove(&ns, "b", DataExpectation::Revision(1))
            .await
            .expect("stale remove")
        {
            DataMutationOutcome::Conflict {
                current: Some(current),
            } => assert_eq!(current.revision, 2),
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(matches!(
            harness
                .handle
                .remove(&ns, "b", DataExpectation::Revision(2))
                .await
                .expect("remove"),
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Removed
            })
        ));
        assert!(!harness.handle.contains(&ns, "b").await.expect("contains"));

        // Clear reports the removed count and is idempotent once empty.
        match harness.handle.clear(&ns).await.expect("clear") {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Cleared { removed },
            }) => assert_eq!(removed, 1),
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(matches!(
            harness.handle.clear(&ns).await.expect("clear empty"),
            DataMutationOutcome::Unchanged
        ));
    }

    #[tokio::test]
    async fn revalidates_binding_under_gate_on_every_operation() {
        let harness = setup();
        let ns = namespace("servers");
        harness
            .handle
            .set(&ns, "k", DataExpectation::Any, json!("v"))
            .await
            .expect("initial write");

        // Deleting the workspace root fails every operation closed and never recreates it.
        std::fs::remove_dir_all(&harness.entry.root).expect("delete workspace root");
        external_error(harness.handle.get(&ns, "k").await);
        external_error(harness.handle.contains(&ns, "k").await);
        external_error(harness.handle.keys(&ns).await);
        external_error(
            harness
                .handle
                .set(&ns, "k", DataExpectation::Any, json!("new"))
                .await,
        );
        external_error(
            harness
                .handle
                .remove(&ns, "k", DataExpectation::Any)
                .await,
        );
        external_error(harness.handle.clear(&ns).await);
        assert!(!harness.entry.root.exists());
        assert!(!harness.active.workspaces_root().join(WORKSPACE_ID).exists());

        // Corrupt metadata for a second valid UUID lookup fails closed with zero writes.
        let second_id = SECOND_WORKSPACE_ID;
        let second_root = harness.active.workspaces_root().join(second_id);
        std::fs::create_dir_all(&second_root).expect("second workspace root");
        std::fs::write(
            second_root.join("metadata.json"),
            b"{\"directory\":\"/tmp\",\"unexpected\":true}",
        )
        .expect("corrupt metadata");
        let entry = WorkspaceStorageEntry {
            id: second_id.to_string(),
            directory: harness.entry.directory.clone(),
            root: second_root,
        };
        let binding = namespace_binding(Arc::clone(&harness.active), &entry, CommitHooks::default())
            .expect("lexical binding");
        let handle: Arc<dyn WorkspaceNamespaces> =
            Arc::new(WorkspaceNamespaceHandle::new(binding));
        external_error(handle.get(&ns, "k").await);
        external_error(handle.set(&ns, "k", DataExpectation::Any, json!("v")).await);
        assert!(!entry.root.join("data_store").exists());
    }

    #[tokio::test]
    async fn corrupt_snapshot_fails_closed_and_is_never_repaired() {
        let harness = setup();
        let ns = namespace("servers");
        harness
            .handle
            .set(&ns, "k", DataExpectation::Any, json!("ok"))
            .await
            .expect("write");
        let path = snapshot_path(&harness.entry, &ns);
        let corrupt = b"{\"version\":99,\"entries\":{}}".to_vec();
        std::fs::write(&path, &corrupt).expect("corrupt snapshot");

        external_error(harness.handle.get(&ns, "k").await);
        external_error(harness.handle.contains(&ns, "k").await);
        external_error(harness.handle.keys(&ns).await);
        external_error(
            harness
                .handle
                .set(&ns, "k", DataExpectation::Any, json!("new"))
                .await,
        );
        external_error(harness.handle.clear(&ns).await);
        assert_eq!(std::fs::read(&path).expect("read corrupt"), corrupt);
        let files: Vec<_> = std::fs::read_dir(namespaces_dir(&harness.entry))
            .expect("read namespaces dir")
            .map(|entry| entry.expect("dir entry").file_name())
            .collect();
        assert_eq!(files.len(), 1);
    }

    #[tokio::test]
    async fn commit_handoff_cancellation_and_durability_failures() {
        let base = setup();
        let ns = namespace("servers");
        base.handle
            .set(&ns, "k", DataExpectation::Any, json!("old"))
            .await
            .expect("baseline");

        // Pre-commit rename failure leaves the prior committed snapshot intact.
        let failing = bind_on_root(&base, CommitHooks {
            fail_rename: true,
            ..Default::default()
        });
        external_error(
            failing
                .set(&ns, "k", DataExpectation::Revision(1), json!("failed"))
                .await,
        );
        let current = base
            .handle
            .get(&ns, "k")
            .await
            .expect("get old")
            .expect("old present");
        assert_eq!(current.revision, 1);
        assert_eq!(current.value, json!("old"));
        let leftovers: Vec<_> = std::fs::read_dir(namespaces_dir(&base.entry))
            .expect("read dir")
            .map(|entry| entry.expect("entry").file_name())
            .filter(|name| name.to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "staging files must be cleaned");

        // Post-publication durability failure is reported explicitly and is not rolled back.
        let durability = bind_on_root(&base, CommitHooks {
            fail_parent_directory_sync: true,
            ..Default::default()
        });
        match durability
            .set(&ns, "k", DataExpectation::Revision(1), json!("new"))
            .await
            .expect("durability outcome")
        {
            DataMutationOutcome::CommittedDurabilityFailure {
                commit:
                    DataCommit {
                        applied: DataApplied::Set(entry),
                    },
                ..
            } => assert_eq!(entry.revision, 2),
            other => panic!("unexpected outcome: {other:?}"),
        }
        let current = base
            .handle
            .get(&ns, "k")
            .await
            .expect("get new")
            .expect("new present");
        assert_eq!(current.revision, 2);
        assert_eq!(current.value, json!("new"));

        // Cancellation before commit handoff aborts publication and leaves prior bytes.
        let entered = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(tokio::sync::Notify::new());
        let entered_hook = Arc::clone(&entered);
        let finished_hook = Arc::clone(&finished);
        let release = Arc::new((StdMutex::new(false), Condvar::new()));
        let release_hook = Arc::clone(&release);
        let handle = bind_on_root(&base, CommitHooks {
            pre_rename: Some(Arc::new(move || {
                entered_hook.notify_one();
                let (lock, condvar) = &*release_hook;
                let mut released = lock.lock().expect("barrier mutex");
                while !*released {
                    released = condvar.wait(released).expect("barrier condvar");
                }
            })),
            on_finish: Some(Arc::new(move || {
                finished_hook.notify_one();
            })),
            ..Default::default()
        });
        let ns_clone = ns.clone();
        let task = tokio::spawn(async move {
            handle
                .set(&ns_clone, "k", DataExpectation::Revision(2), json!("cancelled"))
                .await
        });
        entered.notified().await;
        task.abort();
        assert!(task.await.expect_err("task aborted").is_cancelled());
        {
            let (lock, condvar) = &*release;
            *lock.lock().expect("barrier mutex") = true;
            condvar.notify_all();
        }
        tokio::time::timeout(Duration::from_secs(5), finished.notified())
            .await
            .expect("worker finished");
        let current = base
            .handle
            .get(&ns, "k")
            .await
            .expect("get after cancel")
            .expect("old present");
        assert_eq!(current.revision, 2);
        assert_eq!(current.value, json!("new"));
        let leftovers: Vec<_> = std::fs::read_dir(namespaces_dir(&base.entry))
            .expect("read dir")
            .map(|entry| entry.expect("entry").file_name())
            .filter(|name| name.to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "staging files must be cleaned");
    }

    /// Builds another handle over the same activated store/workspace with distinct test hooks.
    fn bind_on_root(base: &Harness, hooks: CommitHooks) -> Arc<dyn WorkspaceNamespaces> {
        let binding = namespace_binding(Arc::clone(&base.active), &base.entry, hooks)
            .expect("rebind");
        Arc::new(WorkspaceNamespaceHandle::new(binding))
    }
}
