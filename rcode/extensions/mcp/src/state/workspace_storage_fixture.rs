use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{DataApplied, DataCommit, DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, MoveOutcome, WorkspaceNamespaces, WorkspaceStorage, WorkspaceStorageEntry, WorkspaceStorageTransaction};
use std::{collections::BTreeMap, path::{Path, PathBuf}, sync::{Arc, Mutex}};

#[derive(Default)]
struct State {
    entries: BTreeMap<PathBuf, WorkspaceStorageEntry>,
    values: BTreeMap<(String, String, String), DataEntry>,
    next: u64,
}

#[derive(Default)]
pub(crate) struct TestWorkspaceStorage { state: Arc<Mutex<State>> }

fn error() -> CoreError {
    CoreError::External { extension: "test".into(), message: "invalid workspace binding".into() }
}

fn ensure(state: &mut State, directory: &Path) -> WorkspaceStorageEntry {
    if let Some(entry) = state.entries.get(directory) { return entry.clone(); }
    state.next += 1;
    let id = format!("00000000-0000-4000-8000-{:012x}", state.next);
    let entry = WorkspaceStorageEntry { root: PathBuf::from("/tmp/test-workspaces").join(&id), id, directory: directory.to_path_buf() };
    state.entries.insert(directory.to_path_buf(), entry.clone());
    entry
}

#[async_trait]
impl WorkspaceStorage for TestWorkspaceStorage {
    async fn lookup(&self, directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>> { Ok(self.state.lock().unwrap().entries.get(directory).cloned()) }
    async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> { Ok(self.state.lock().unwrap().entries.values().cloned().collect()) }
    async fn ensure(&self, directory: &Path) -> CoreResult<WorkspaceStorageEntry> { Ok(ensure(&mut self.state.lock().unwrap(), directory)) }
    async fn transaction(&self) -> CoreResult<Box<dyn WorkspaceStorageTransaction>> { Ok(Box::new(Transaction { state: self.state.clone() })) }
    fn workspace_namespaces(&self, entry: &WorkspaceStorageEntry) -> CoreResult<Arc<dyn WorkspaceNamespaces>> {
        if self.state.lock().unwrap().entries.get(&entry.directory) != Some(entry) { return Err(error()); }
        Ok(Arc::new(Namespaces { state: self.state.clone(), entry: entry.clone() }))
    }
}

struct Transaction { state: Arc<Mutex<State>> }
#[async_trait]
impl WorkspaceStorageTransaction for Transaction {
    async fn list(&mut self) -> CoreResult<Vec<WorkspaceStorageEntry>> { Ok(self.state.lock().unwrap().entries.values().cloned().collect()) }
    async fn ensure(&mut self, directory: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> { Ok(MoveOutcome { value: ensure(&mut self.state.lock().unwrap(), directory), durability_warning: false }) }
    async fn relocate(&mut self, from: &Path, to: &Path) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        let mut state = self.state.lock().unwrap();
        if from != to && state.entries.contains_key(to) { return Err(error()); }
        let mut entry = state.entries.remove(from).ok_or_else(error)?;
        entry.directory = to.to_path_buf();
        state.entries.insert(to.to_path_buf(), entry.clone());
        Ok(MoveOutcome { value: entry, durability_warning: false })
    }
}

struct Namespaces { state: Arc<Mutex<State>>, entry: WorkspaceStorageEntry }
impl Namespaces {
    fn key(&self, state: &State, namespace: &DataNamespace, key: &str) -> CoreResult<(String, String, String)> {
        if state.entries.get(&self.entry.directory) != Some(&self.entry) { return Err(error()); }
        Ok((self.entry.id.clone(), format!("{namespace:?}"), key.to_string()))
    }
}
#[async_trait]
impl WorkspaceNamespaces for Namespaces {
    async fn get(&self, namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>> {
        let state = self.state.lock().unwrap(); let key = self.key(&state, namespace, key)?; Ok(state.values.get(&key).cloned())
    }
    async fn contains(&self, namespace: &DataNamespace, key: &str) -> CoreResult<bool> { Ok(self.get(namespace, key).await?.is_some()) }
    async fn keys(&self, namespace: &DataNamespace) -> CoreResult<Vec<String>> {
        let state = self.state.lock().unwrap(); let (id, ns, _) = self.key(&state, namespace, "")?;
        Ok(state.values.keys().filter(|(i, n, _)| *i == id && *n == ns).map(|(_, _, k)| k.clone()).collect())
    }
    async fn set(&self, namespace: &DataNamespace, key: &str, expectation: DataExpectation, value: serde_json::Value) -> CoreResult<DataMutationOutcome> {
        let mut state = self.state.lock().unwrap(); let key = self.key(&state, namespace, key)?; let current = state.values.get(&key).cloned();
        if !matches_expectation(expectation, current.as_ref()) { return Ok(DataMutationOutcome::Conflict { current }); }
        let entry = DataEntry { value, revision: current.map_or(1, |entry| entry.revision + 1) };
        state.values.insert(key, entry.clone()); Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(entry) }))
    }
    async fn remove(&self, namespace: &DataNamespace, key: &str, expectation: DataExpectation) -> CoreResult<DataMutationOutcome> {
        let mut state = self.state.lock().unwrap(); let key = self.key(&state, namespace, key)?; let current = state.values.get(&key).cloned();
        if !matches_expectation(expectation, current.as_ref()) { return Ok(DataMutationOutcome::Conflict { current }); }
        if state.values.remove(&key).is_none() { return Ok(DataMutationOutcome::Unchanged); }
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed }))
    }
    async fn clear(&self, namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        let mut state = self.state.lock().unwrap(); let (id, ns, _) = self.key(&state, namespace, "")?; let before = state.values.len();
        state.values.retain(|(i, n, _), _| *i != id || *n != ns); let removed = before - state.values.len();
        if removed == 0 { return Ok(DataMutationOutcome::Unchanged); }
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Cleared { removed } }))
    }
}
fn matches_expectation(expectation: DataExpectation, current: Option<&DataEntry>) -> bool {
    match expectation { DataExpectation::Any => true, DataExpectation::Absent => current.is_none(), DataExpectation::Revision(revision) => current.is_some_and(|entry| entry.revision == revision) }
}
