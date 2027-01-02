use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{MoveOutcome, WorkspaceNamespaces, WorkspaceStorage, WorkspaceStorageEntry, WorkspaceStorageTransaction};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedMutexGuard};

pub(super) struct WorkspaceFixture {
    root: PathBuf,
    entries: Arc<Mutex<Vec<WorkspaceStorageEntry>>>,
}

impl WorkspaceFixture {
    pub(super) fn new(root: PathBuf) -> Self {
        Self { root, entries: Arc::new(Mutex::new(Vec::new())) }
    }
}

struct Transaction {
    root: PathBuf,
    entries: OwnedMutexGuard<Vec<WorkspaceStorageEntry>>,
}

#[async_trait::async_trait]
impl WorkspaceStorageTransaction for Transaction {
    async fn list(&mut self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        Ok(self.entries.clone())
    }

    async fn ensure(&mut self, directory: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        if let Some(entry) = self.entries.iter().find(|entry| entry.directory == directory) {
            return Ok(MoveOutcome { value: entry.clone(), durability_warning: false });
        }
        let id = format!("00000000-0000-4000-8000-{:012x}", self.entries.len() + 1);
        let root = self.root.join("workspaces").join(&id);
        std::fs::create_dir_all(&root)?;
        let root = std::fs::canonicalize(root)?;
        std::fs::write(root.join("metadata.json"), serde_json::to_vec(&serde_json::json!({"directory": directory})).expect("serialize fixture metadata"))?;
        let entry = WorkspaceStorageEntry { id, directory: directory.to_path_buf(), root };
        self.entries.push(entry.clone());
        Ok(MoveOutcome { value: entry, durability_warning: false })
    }

    async fn relocate(&mut self, from: &Path, to: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        if self.entries.iter().any(|entry| entry.directory == to && from != to) {
            return Err(CoreError::Config("workspace already bound".into()));
        }
        let entry = self.entries.iter_mut().find(|entry| entry.directory == from)
            .ok_or_else(|| CoreError::Config("workspace not found".into()))?;
        if from != to {
            std::fs::write(entry.root.join("metadata.json"), serde_json::to_vec(&serde_json::json!({"directory": to})).expect("serialize fixture metadata"))?;
            entry.directory = to.to_path_buf();
        }
        Ok(MoveOutcome { value: entry.clone(), durability_warning: false })
    }
}

#[async_trait::async_trait]
impl WorkspaceStorage for WorkspaceFixture {
    async fn lookup(&self, directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>> {
        Ok(self.entries.lock().await.iter().find(|entry| entry.directory == directory).cloned())
    }

    async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        Ok(self.entries.lock().await.clone())
    }

    async fn ensure(&self, directory: &Path) -> CoreResult<WorkspaceStorageEntry> {
        Ok(self.transaction().await?.ensure(directory).await?.value)
    }

    async fn transaction(&self) -> CoreResult<Box<dyn WorkspaceStorageTransaction>> {
        Ok(Box::new(Transaction { root: self.root.clone(), entries: self.entries.clone().lock_owned().await }))
    }

    fn workspace_namespaces(&self, _entry: &WorkspaceStorageEntry) -> CoreResult<Arc<dyn WorkspaceNamespaces>> {
        Err(CoreError::Config("fixture namespaces unsupported".into()))
    }
}
