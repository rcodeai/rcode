//! Workspace storage, move ownership and move notification contract tests
//! (`PROTO-ACC-33`, `PROTO-API-03/06/15`).

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, DeliveryMode, EventTopic, Scope};
use rcode_protocol::{
    topics, DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, MoveOutcome,
    OperationContext, OperationIdIssuer, OperationResult, SessionId, SessionMeta,
    SessionMovedEvent, WorkspaceMovedEvent, WorkspaceMoves, WorkspaceNamespaces, WorkspaceStorage,
    WorkspaceStorageEntry, WorkspaceStorageMetadata, WorkspaceStorageTransaction,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

const WORKSPACE_ID: &str = "11111111-1111-4111-8111-111111111111";
const WORKSPACE_ROOT: &str = "/data/workspaces/11111111-1111-4111-8111-111111111111";

struct NoopWake;

impl Wake for NoopWake {
    fn wake(self: Arc<Self>) {}
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    match Future::poll(future.as_mut(), &mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("protocol mock must complete on the first poll"),
    }
}

fn entry_for(directory: &Path) -> WorkspaceStorageEntry {
    WorkspaceStorageEntry {
        id: WORKSPACE_ID.to_string(),
        directory: directory.to_path_buf(),
        root: PathBuf::from(WORKSPACE_ROOT),
    }
}

struct MockNamespaces;

#[async_trait]
impl WorkspaceNamespaces for MockNamespaces {
    async fn get(&self, _namespace: &DataNamespace, _key: &str) -> CoreResult<Option<DataEntry>> {
        Ok(None)
    }

    async fn contains(&self, _namespace: &DataNamespace, _key: &str) -> CoreResult<bool> {
        Ok(false)
    }

    async fn keys(&self, _namespace: &DataNamespace) -> CoreResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn set(
        &self,
        _namespace: &DataNamespace,
        _key: &str,
        _expectation: DataExpectation,
        _value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        Ok(DataMutationOutcome::Unchanged)
    }

    async fn remove(
        &self,
        _namespace: &DataNamespace,
        _key: &str,
        _expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        Ok(DataMutationOutcome::Unchanged)
    }

    async fn clear(&self, _namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        Ok(DataMutationOutcome::Unchanged)
    }
}

struct MockTransaction {
    entries: Vec<WorkspaceStorageEntry>,
}

#[async_trait]
impl WorkspaceStorageTransaction for MockTransaction {
    async fn list(&mut self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        Ok(self.entries.clone())
    }

    async fn ensure(
        &mut self,
        directory: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        if let Some(existing) = self
            .entries
            .iter()
            .find(|entry| entry.directory.as_path() == directory)
        {
            return Ok(MoveOutcome {
                value: existing.clone(),
                durability_warning: false,
            });
        }
        let entry = entry_for(directory);
        self.entries.push(entry.clone());
        Ok(MoveOutcome {
            value: entry,
            durability_warning: false,
        })
    }

    async fn relocate(
        &mut self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.directory.as_path() == from)
            .ok_or_else(|| CoreError::External {
                extension: "test".to_string(),
                message: "unbound workspace".to_string(),
            })?;
        entry.directory = to.to_path_buf();
        Ok(MoveOutcome {
            value: entry.clone(),
            durability_warning: false,
        })
    }
}

#[derive(Default)]
struct MockStorage {
    entries: Mutex<Vec<WorkspaceStorageEntry>>,
}

#[async_trait]
impl WorkspaceStorage for MockStorage {
    async fn lookup(&self, directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>> {
        Ok(self
            .entries
            .lock()
            .unwrap()
            .iter()
            .find(|entry| entry.directory.as_path() == directory)
            .cloned())
    }

    async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>> {
        Ok(self.entries.lock().unwrap().clone())
    }

    async fn ensure(&self, directory: &Path) -> CoreResult<WorkspaceStorageEntry> {
        let mut entries = self.entries.lock().unwrap();
        if let Some(existing) = entries
            .iter()
            .find(|entry| entry.directory.as_path() == directory)
        {
            return Ok(existing.clone());
        }
        let entry = entry_for(directory);
        entries.push(entry.clone());
        Ok(entry)
    }

    async fn transaction(&self) -> CoreResult<Box<dyn WorkspaceStorageTransaction>> {
        Ok(Box::new(MockTransaction {
            entries: self.entries.lock().unwrap().clone(),
        }))
    }

    fn workspace_namespaces(
        &self,
        entry: &WorkspaceStorageEntry,
    ) -> CoreResult<Arc<dyn WorkspaceNamespaces>> {
        if entry.root != PathBuf::from(WORKSPACE_ROOT) {
            return Err(CoreError::External {
                extension: "test".to_string(),
                message: "mismatched workspace entry".to_string(),
            });
        }
        Ok(Arc::new(MockNamespaces))
    }
}

struct MockMoves;

#[async_trait]
impl WorkspaceMoves for MockMoves {
    async fn move_workspace(
        &self,
        operation: OperationContext,
        _from: &Path,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<WorkspaceStorageEntry>>> {
        Ok(OperationResult {
            operation_id: operation.operation_id().clone(),
            outcome: MoveOutcome {
                value: entry_for(to),
                durability_warning: true,
            },
        })
    }

    async fn move_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<SessionMeta>>> {
        Ok(OperationResult {
            operation_id: operation.operation_id().clone(),
            outcome: MoveOutcome {
                value: SessionMeta {
                    session_id: session_id.clone(),
                    title: Some("moved".to_string()),
                    directory: Some(to.to_path_buf()),
                    created_at_ms: 1,
                    tags: Vec::new(),
                    metadata: BTreeMap::new(),
                    extra: Map::new(),
                },
                durability_warning: false,
            },
        })
    }
}

// Spec: PROTO-ACC-33, PROTO-API-15
#[test]
fn ws01_proto_acc_33_workspace_storage_metadata_is_closed_and_roundtrips() {
    let raw = json!({"directory": "/canonical/workspace-a"});
    let metadata: WorkspaceStorageMetadata =
        serde_json::from_value(raw.clone()).expect("known metadata shape decodes");
    assert_eq!(metadata.directory, PathBuf::from("/canonical/workspace-a"));
    assert_eq!(
        serde_json::to_value(&metadata).expect("metadata serializes"),
        raw
    );

    for invalid in [
        json!({"directory": "/canonical/workspace-a", "id": WORKSPACE_ID}),
        json!({"directory": "/canonical/workspace-a", "extra": null}),
        json!({"directory": "/canonical/workspace-a", "root": WORKSPACE_ROOT}),
        json!({}),
    ] {
        assert!(
            serde_json::from_value::<WorkspaceStorageMetadata>(invalid).is_err(),
            "closed metadata shape must reject unknown or missing fields"
        );
    }

    let entry = entry_for(Path::new("/canonical/workspace-a"));
    assert_eq!(entry.id, WORKSPACE_ID);
    assert_eq!(entry.directory, PathBuf::from("/canonical/workspace-a"));
    assert_eq!(entry.root, PathBuf::from(WORKSPACE_ROOT));
}

// Spec: PROTO-ACC-33, PROTO-API-15
#[test]
fn ws01_proto_acc_33_move_outcome_fields_and_serde_roundtrip() {
    let entry = entry_for(Path::new("/canonical/workspace-a"));
    let storage_outcome = MoveOutcome {
        value: entry.clone(),
        durability_warning: true,
    };
    assert_eq!(storage_outcome.value, entry);
    assert!(storage_outcome.durability_warning);

    let session_id = SessionId::new("session-moved");
    let meta = SessionMeta {
        session_id: session_id.clone(),
        title: Some("moved".to_string()),
        directory: Some(PathBuf::from("/canonical/workspace-b")),
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    };
    let outcome = MoveOutcome {
        value: meta.clone(),
        durability_warning: true,
    };
    let encoded = serde_json::to_value(&outcome).expect("serialize move outcome");
    let object = encoded.as_object().expect("move outcome object");
    let meta_json = serde_json::to_value(&meta).expect("serialize session meta");
    assert_eq!(object.len(), 2);
    assert_eq!(object.get("value"), Some(&meta_json));
    assert_eq!(object.get("durability_warning"), Some(&json!(true)));
    let decoded: MoveOutcome<SessionMeta> =
        serde_json::from_value(encoded).expect("deserialize move outcome");
    assert_eq!(decoded, outcome);
    assert_eq!(decoded.value, meta);
    assert!(decoded.durability_warning);

    let no_op = MoveOutcome {
        value: meta,
        durability_warning: false,
    };
    let encoded = serde_json::to_value(&no_op).expect("serialize no-op move outcome");
    assert_eq!(encoded["durability_warning"], json!(false));
    let decoded: MoveOutcome<SessionMeta> =
        serde_json::from_value(encoded).expect("deserialize no-op move outcome");
    assert_eq!(decoded, no_op);
    assert!(!decoded.durability_warning);
}

// Spec: PROTO-ACC-33, PROTO-API-15
#[test]
fn ws01_proto_acc_33_workspace_storage_transaction_and_namespaces_are_object_safe() {
    fn assert_storage_object_safe(_: &dyn WorkspaceStorage) {}
    fn assert_transaction_object_safe(_: &mut dyn WorkspaceStorageTransaction) {}
    fn assert_namespaces_object_safe(_: &dyn WorkspaceNamespaces) {}

    let storage: Arc<dyn WorkspaceStorage> = Arc::new(MockStorage::default());
    assert_storage_object_safe(storage.as_ref());

    let from = Path::new("/canonical/workspace-a");
    let to = Path::new("/canonical/workspace-b");
    assert_eq!(
        poll_ready(storage.lookup(from)).expect("lookup unbound"),
        None
    );
    assert!(poll_ready(storage.list()).expect("list empty").is_empty());

    let entry = poll_ready(storage.ensure(from)).expect("ensure workspace");
    assert_eq!(entry.directory.as_path(), from);
    assert_eq!(
        poll_ready(storage.lookup(from)).expect("lookup bound"),
        Some(entry.clone())
    );
    assert_eq!(
        poll_ready(storage.list()).expect("list bound"),
        vec![entry.clone()]
    );

    let mut transaction = poll_ready(storage.transaction()).expect("transaction");
    assert_transaction_object_safe(transaction.as_mut());
    assert_eq!(
        poll_ready(transaction.list()).expect("transaction list"),
        vec![entry.clone()]
    );
    let outcome = poll_ready(transaction.relocate(from, to)).expect("transaction relocate");
    assert!(
        !outcome.durability_warning,
        "full-success relocation reports no durability warning"
    );
    let relocated = outcome.value;
    assert_eq!(relocated.id, entry.id, "relocation preserves workspace id");
    assert_eq!(
        relocated.root, entry.root,
        "relocation preserves workspace root"
    );
    assert_eq!(relocated.directory.as_path(), to);
    let ensured = poll_ready(transaction.ensure(to)).expect("transaction ensure");
    assert!(
        !ensured.durability_warning,
        "existing binding ensure reports no durability warning"
    );
    assert_eq!(
        ensured.value, relocated,
        "transaction ensure returns the existing committed entry"
    );
    let no_op = poll_ready(transaction.relocate(to, to)).expect("no-op transaction relocate");
    assert!(
        !no_op.durability_warning,
        "no-op relocation reports durability_warning false"
    );
    assert_eq!(
        no_op.value, relocated,
        "no-op relocation retains the current committed entry"
    );

    let namespaces = storage
        .workspace_namespaces(&entry)
        .expect("namespace handle");
    assert_namespaces_object_safe(namespaces.as_ref());
    let namespace = DataNamespace::new("mcp", "servers").expect("namespace");
    assert_eq!(
        poll_ready(namespaces.get(&namespace, "key")).expect("namespace get"),
        None
    );
    assert!(!poll_ready(namespaces.contains(&namespace, "key")).expect("namespace contains"));
    assert!(poll_ready(namespaces.keys(&namespace))
        .expect("namespace keys")
        .is_empty());
    assert!(matches!(
        poll_ready(namespaces.set(&namespace, "key", DataExpectation::Any, Value::Null))
            .expect("namespace set"),
        DataMutationOutcome::Unchanged
    ));
    assert!(matches!(
        poll_ready(namespaces.remove(&namespace, "key", DataExpectation::Any))
            .expect("namespace remove"),
        DataMutationOutcome::Unchanged
    ));
    assert!(matches!(
        poll_ready(namespaces.clear(&namespace)).expect("namespace clear"),
        DataMutationOutcome::Unchanged
    ));
}

// Spec: PROTO-ACC-33, PROTO-API-15, PROTO-API-06
#[test]
fn ws01_proto_acc_33_workspace_moves_service_and_root_registration() {
    fn assert_moves_object_safe(_: &dyn WorkspaceMoves) {}
    fn assert_storage_object_safe(_: &dyn WorkspaceStorage) {}

    let root = Scope::new_root(Map::new());
    let child = root.fork();
    let storage: Arc<dyn WorkspaceStorage> = Arc::new(MockStorage::default());
    let moves: Arc<dyn WorkspaceMoves> = Arc::new(MockMoves);
    assert_storage_object_safe(storage.as_ref());
    assert_moves_object_safe(moves.as_ref());

    root.register_service::<dyn WorkspaceStorage>(Arc::clone(&storage))
        .expect("root workspace storage registration");
    root.register_service::<dyn WorkspaceMoves>(Arc::clone(&moves))
        .expect("root workspace moves registration");
    assert!(matches!(
        root.register_service::<dyn WorkspaceStorage>(Arc::new(MockStorage::default())),
        Err(CoreError::DuplicateService(_))
    ));
    assert!(matches!(
        root.register_service::<dyn WorkspaceMoves>(Arc::new(MockMoves)),
        Err(CoreError::DuplicateService(_))
    ));
    assert!(Arc::ptr_eq(
        &storage,
        &child
            .service::<dyn WorkspaceStorage>()
            .expect("inherited workspace storage service")
    ));
    assert!(Arc::ptr_eq(
        &moves,
        &child
            .service::<dyn WorkspaceMoves>()
            .expect("inherited workspace moves service")
    ));

    let issuer = OperationIdIssuer::new();
    let from = Path::new("/canonical/workspace-a");
    let to = Path::new("/canonical/workspace-b");

    let operation = OperationContext::new(issuer.issue().expect("operation id"));
    let operation_id = operation.operation_id().clone();
    let moved: OperationResult<MoveOutcome<WorkspaceStorageEntry>> =
        poll_ready(moves.move_workspace(operation, from, to)).expect("move workspace");
    assert_eq!(moved.operation_id, operation_id);
    assert!(
        moved.outcome.durability_warning,
        "committed workspace move outcome preserves its warning flag"
    );
    assert_eq!(moved.outcome.value.directory.as_path(), to);

    let session_id = SessionId::new("session-moved");
    let operation = OperationContext::new(issuer.issue().expect("operation id"));
    let operation_id = operation.operation_id().clone();
    let moved_session: OperationResult<MoveOutcome<SessionMeta>> =
        poll_ready(moves.move_session(operation, &session_id, to)).expect("move session");
    assert_eq!(moved_session.operation_id, operation_id);
    assert!(!moved_session.outcome.durability_warning);
    assert_eq!(moved_session.outcome.value.session_id, session_id);
    assert_eq!(moved_session.outcome.value.directory.as_deref(), Some(to));
}

// Spec: PROTO-ACC-33, PROTO-API-03
#[test]
fn ws01_proto_acc_33_move_events_and_topics_match_exact_wire_shape() {
    let operation_id = OperationIdIssuer::new().issue().expect("operation id");
    let source = PathBuf::from("/canonical/workspace-a");
    let destination = PathBuf::from("/canonical/workspace-b");

    let workspace_event = WorkspaceMovedEvent {
        operation_id: operation_id.clone(),
        source_directory: source.clone(),
        destination_directory: destination.clone(),
        workspace_id: WORKSPACE_ID.to_string(),
    };
    let encoded = serde_json::to_value(&workspace_event).expect("serialize workspace move");
    assert_eq!(
        encoded,
        json!({
            "operation_id": operation_id.as_str(),
            "source_directory": "/canonical/workspace-a",
            "destination_directory": "/canonical/workspace-b",
            "workspace_id": WORKSPACE_ID,
        })
    );
    let decoded: WorkspaceMovedEvent =
        serde_json::from_value(encoded.clone()).expect("deserialize workspace move");
    assert_eq!(decoded, workspace_event);
    for field in [
        "operation_id",
        "source_directory",
        "destination_directory",
        "workspace_id",
    ] {
        let mut missing = encoded.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<WorkspaceMovedEvent>(missing).is_err(),
            "missing workspace move field {field} must be rejected"
        );
    }

    let session_id = SessionId::new("session-moved");
    let session_event = SessionMovedEvent {
        operation_id: operation_id.clone(),
        source_directory: source,
        destination_directory: destination,
        session_id: session_id.clone(),
    };
    let encoded = serde_json::to_value(&session_event).expect("serialize session move");
    assert_eq!(
        encoded,
        json!({
            "operation_id": operation_id.as_str(),
            "source_directory": "/canonical/workspace-a",
            "destination_directory": "/canonical/workspace-b",
            "session_id": "session-moved",
        })
    );
    let decoded: SessionMovedEvent =
        serde_json::from_value(encoded.clone()).expect("deserialize session move");
    assert_eq!(decoded, session_event);
    for field in [
        "operation_id",
        "source_directory",
        "destination_directory",
        "session_id",
    ] {
        let mut missing = encoded.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<SessionMovedEvent>(missing).is_err(),
            "missing session move field {field} must be rejected"
        );
    }

    let workspace_topic: &EventTopic<WorkspaceMovedEvent> = &topics::WORKSPACE_MOVED;
    assert_eq!(workspace_topic.name(), "workspace.moved");
    assert_eq!(workspace_topic.delivery(), DeliveryMode::Broadcast);
    let session_topic: &EventTopic<SessionMovedEvent> = &topics::SESSION_MOVED;
    assert_eq!(session_topic.name(), "session.moved");
    assert_eq!(session_topic.delivery(), DeliveryMode::Broadcast);
}
