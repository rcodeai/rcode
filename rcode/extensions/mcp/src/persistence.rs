use crate::error::fixed_error;
use crate::state::enable_namespace;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{DataEntry, DataExpectation, DataMutationOutcome, DataScope, DataStore, WorkspaceNamespaces, WorkspaceStorage};
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

pub(crate) enum Persistence {
    Global(Arc<dyn DataStore>),
    Workspace(Arc<dyn WorkspaceNamespaces>),
}

impl Persistence {
    pub(crate) async fn resolve(scope: &Scope, cwd: Option<&Path>, create: bool) -> CoreResult<Option<Self>> {
        match cwd {
            None => {
                let store = scope.service::<dyn DataStore>().ok_or_else(fixed_error)?;
                store.data_root()?;
                Ok(Some(Self::Global(store)))
            }
            Some(cwd) => {
                let store = scope.service::<dyn WorkspaceStorage>().ok_or_else(fixed_error)?;
                let entry = if create { Some(store.ensure(cwd).await?) } else { store.lookup(cwd).await? };
                entry.map(|entry| store.workspace_namespaces(&entry).map(Self::Workspace)).transpose()
            }
        }
    }

    pub(crate) async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>> {
        let namespace = enable_namespace();
        match self {
            Self::Global(store) => store.get(DataScope::Local, &namespace, key).await,
            Self::Workspace(store) => store.get(&namespace, key).await,
        }
    }

    pub(crate) async fn set(&self, key: &str, expectation: DataExpectation, value: Value) -> CoreResult<DataMutationOutcome> {
        let namespace = enable_namespace();
        match self {
            Self::Global(store) => store.set(DataScope::Local, &namespace, key, expectation, value).await,
            Self::Workspace(store) => store.set(&namespace, key, expectation, value).await,
        }
    }

    pub(crate) async fn remove(&self, key: &str, expectation: DataExpectation) -> CoreResult<DataMutationOutcome> {
        let namespace = enable_namespace();
        match self {
            Self::Global(store) => store.remove(DataScope::Local, &namespace, key, expectation).await,
            Self::Workspace(store) => store.remove(&namespace, key, expectation).await,
        }
    }
}
