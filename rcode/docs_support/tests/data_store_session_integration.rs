//! `DST-ACC-05` / `DST-API-04` integration tests: DataStore's public session-access facade over
//! real Memory and JSONL `SessionStore` backends in a workspace integration-test host.
//!
//! Composition activates the real `SessionStoreExtension` and `DataStoreExtension` on isolated
//! root scopes with explicit temporary roots and home seams (never touching the real home
//! directory), resolves `Arc<dyn DataStore>` and `Arc<dyn SessionStore>` from root `Services`,
//! and exercises `open_session_data` / `current_session_data` against real session leases.

use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigValidationPayload, CoreError, CoreResult, Extension,
    HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_data_store::DataStoreExtension;
use rcode_protocol::keys::SESSION_DATA;
use rcode_protocol::{
    AgentBlob, AgentId, ChildConversation, ContextMode, DataApplied, DataCommit, DataEntry,
    DataExpectation, DataMutationOutcome, DataNamespace, DataRoot, DataScope, DataStore,
    DialogMessage, SessionDataGrant, SessionDataMap, SessionDataOwner, SessionId, SessionMeta,
    SessionStore, StoreDeleteOutcome, ToolCallRequest,
};
use rcode_session_store::{SessionStoreExtension, StoreBackend};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn session_meta(session_id: &SessionId, created_at_ms: u64) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        title: Some(format!("session {}", session_id.0)),
        created_at_ms,
        directory: None,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn namespace(owner: &str, name: &str) -> DataNamespace {
    DataNamespace::new(owner, name).expect("valid namespace")
}

async fn validate_startup(scope: &Scope) -> CoreResult<()> {
    let snapshot = scope.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await?
    {
        HookOutcome::Continue => Ok(()),
        HookOutcome::ShortCircuit => Err(CoreError::ConfigReloadRejected {
            reason: payload.rejection_reason.unwrap_or_else(|| {
                ConfigDiagnostic::new("data_store_integration", "config", "rejected", "validation rejected")
            }),
        }),
    }
}

struct ActivatedStores {
    scope: Scope,
    session_ext: Arc<SessionStoreExtension>,
    data_ext: Arc<DataStoreExtension>,
    sessions: Arc<dyn SessionStore>,
    data: Arc<dyn DataStore>,
    data_dir: PathBuf,
}

impl ActivatedStores {
    fn session_dir(&self, session_id: &SessionId) -> PathBuf {
        self.data_dir.join("sessions").join(&session_id.0)
    }

    fn journal_path(&self, session_id: &SessionId) -> PathBuf {
        self.session_dir(session_id).join("session_data.jsonl")
    }

    async fn shutdown(&self) {
        self.data_ext
            .shutdown(&self.scope)
            .await
            .expect("shutdown data_store");
        self.session_ext
            .shutdown(&self.scope)
            .await
            .expect("shutdown session_store");
    }
}

async fn activate_at(backend: StoreBackend, base: &Path) -> ActivatedStores {
    let data_dir = base.join("session-store");
    let data_root_path = base.join("data-root");
    let mut document = ConfigDocument::new();
    document.insert(
        "session_store".to_string(),
        json!({
            "backend": match backend {
                StoreBackend::Memory => "memory",
                StoreBackend::Jsonl => "jsonl",
            },
            "data_dir": data_dir.to_string_lossy(),
            "fsync_on_append": false,
        }),
    );

    let (scope, _authority) = Scope::new_root_with_config_source(document);
    let data_root = DataRoot::new(data_root_path.clone()).expect("absolute data root");
    scope
        .register_service::<DataRoot>(Arc::new(data_root))
        .expect("register data root service");
    let session_ext = Arc::new(SessionStoreExtension::new());
    let data_ext = Arc::new(DataStoreExtension::with_home(Some(base.join("injected-home"))));
    session_ext.init(&scope).await.expect("init session_store");
    data_ext.init(&scope).await.expect("init data_store");
    validate_startup(&scope).await.expect("startup validation");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup restart metadata");
    session_ext
        .post_init(&scope)
        .await
        .expect("activate session_store backend");
    data_ext
        .post_init(&scope)
        .await
        .expect("activate data_store root");

    let sessions = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    let data = scope
        .require_service::<dyn DataStore>()
        .expect("DataStore service registered");
    assert_eq!(
        data.data_root().expect("activated data root").path(),
        data_root_path.as_path()
    );
    ActivatedStores {
        scope,
        session_ext,
        data_ext,
        sessions,
        data,
        data_dir,
    }
}

fn assert_set_applied(outcome: &DataMutationOutcome, expected_value: &Value, expected_rev: u64) {
    assert!(
        matches!(
            outcome,
            DataMutationOutcome::Applied(commit)
                if commit.applied
                    == DataApplied::Set(DataEntry {
                        value: expected_value.clone(),
                        revision: expected_rev,
                    })
        ),
        "expected applied set with revision {expected_rev}, got {outcome:?}"
    );
}

async fn check_blob_and_fork_boundary(stores: &ActivatedStores) {
    let session_id = SessionId::new("blob-fork-session");
    let parent = AgentId::new("parent-agent");
    let child = AgentId::new("child-agent");
    let named_child_id = AgentId::new("named-child-agent");
    let failed_child = AgentId::new("failed-child-agent");
    let named_failed = AgentId::new("named-failed-agent");
    let blob_ns = "context_management.notes";
    let raw_ns =
        DataNamespace::parse(blob_ns).expect("blob namespace doubles as a valid DataNamespace");
    let parent_owner = SessionDataOwner::Agent(parent.clone());

    stores
        .sessions
        .create_session(session_meta(&session_id, 1))
        .await
        .expect("create session");

    // Lease-only opaque AgentBlob API via the SessionStore service.
    let lease = stores
        .sessions
        .lease_session(&session_id)
        .await
        .expect("lease for blob seeding");
    let blob_v1 = AgentBlob {
        version: 4,
        revision: 1,
        payload: b"\x00\xffopaque-context-payload".to_vec(),
    };
    assert!(lease
        .save_agent_blob(&parent, blob_ns, None, &blob_v1)
        .await
        .expect("save initial blob"));
    lease.release().await.expect("release blob seeding lease");
    drop(lease);

    // Raw DataStore facade access on the exact matching owner/namespace spelling never
    // enumerates, aliases, or touches the opaque AgentBlob entry.
    let access = stores
        .data
        .open_session_data(&stores.scope, &session_id)
        .await
        .expect("open session data facade");
    assert_set_applied(
        &access
            .data_set(
                &parent_owner,
                &raw_ns,
                "generic-a",
                DataExpectation::Absent,
                json!("raw-a"),
            )
            .await
            .expect("set generic-a"),
        &json!("raw-a"),
        1,
    );
    assert_set_applied(
        &access
            .data_set(
                &parent_owner,
                &raw_ns,
                "generic-b",
                DataExpectation::Absent,
                json!({"k": 1}),
            )
            .await
            .expect("set generic-b"),
        &json!({"k": 1}),
        1,
    );
    assert_eq!(
        access
            .data_keys(&parent_owner, &raw_ns)
            .await
            .expect("raw keys under matching namespace"),
        vec!["generic-a".to_string(), "generic-b".to_string()]
    );
    assert!(matches!(
        access
            .data_remove(&parent_owner, &raw_ns, "generic-b", DataExpectation::Revision(1))
            .await
            .expect("remove generic-b"),
        DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed })
    ));
    assert_eq!(
        access.data_keys(&parent_owner, &raw_ns).await.unwrap(),
        vec!["generic-a".to_string()]
    );
    access.close().await.expect("close raw access");

    let lease = stores
        .sessions
        .lease_session(&session_id)
        .await
        .expect("reacquire lease after raw ops");
    assert_eq!(
        lease
            .load_agent_blob(&parent, blob_ns)
            .await
            .expect("load blob after raw set/remove"),
        Some(blob_v1.clone()),
        "raw set/remove on matching owner/namespace must not touch AgentBlob"
    );

    // Blob CAS shares revision discipline; blobs and retained child history fork together.
    let blob_v2 = AgentBlob {
        version: 4,
        revision: 2,
        payload: b"updated-context-payload".to_vec(),
    };
    assert!(lease
        .save_agent_blob(&parent, blob_ns, Some(1), &blob_v2)
        .await
        .expect("CAS update blob"));
    assert!(lease
        .save_agent_blob(&parent, blob_ns, Some(1), &blob_v1)
        .await
        .is_err());
    assert_eq!(
        lease.load_agent_blob(&parent, blob_ns).await.unwrap(),
        Some(blob_v2.clone())
    );

    lease
        .append_message(&parent, DialogMessage::user("source message", 1))
        .await
        .expect("append source user message");
    lease
        .append_message(
            &parent,
            DialogMessage::assistant(
                "",
                vec![ToolCallRequest {
                    id: "active-tool".to_string(),
                    name: "tool".to_string(),
                    arguments: Map::new(),
                }],
                2,
            ),
        )
        .await
        .expect("append trailing tool call");

    lease
        .fork_child_messages(
            &parent,
            &child,
            Some(Arc::from(["active-tool".to_string()])),
        )
        .await
        .expect("fork child excluding active tool batch");
    assert_eq!(
        lease.load_agent_blob(&child, blob_ns).await.unwrap(),
        Some(blob_v2.clone())
    );
    assert_eq!(
        lease.load_messages(&child).await.expect("child history"),
        vec![DialogMessage::user("source message", 1)]
    );

    // Named-child admission fork copies blobs and retains child history.
    let named_child = ChildConversation {
        child_agent_id: named_child_id.clone(),
        parent_agent_id: parent.clone(),
        role: Some("worker".to_string()),
        title: Some("named-child".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
        created_at: Some(10),
        resumed_at: None,
    };
    assert!(lease
        .register_named_child_conversation(
            &named_child,
            Some((&parent, Some(Arc::from(["active-tool".to_string()])))),
        )
        .await
        .expect("admit named child with fork"));
    assert_eq!(
        lease.load_agent_blob(&named_child_id, blob_ns).await.unwrap(),
        Some(blob_v2.clone())
    );
    assert_eq!(
        lease
            .load_messages(&named_child_id)
            .await
            .expect("named child retained history"),
        vec![DialogMessage::user("source message", 1)]
    );

    // Failed forks expose neither blobs nor child history/registration.
    assert!(lease
        .fork_child_messages(
            &parent,
            &failed_child,
            Some(Arc::from(["missing-call".to_string()])),
        )
        .await
        .is_err());
    assert_eq!(
        lease.load_agent_blob(&failed_child, blob_ns).await.unwrap(),
        None
    );
    assert!(lease
        .load_messages(&failed_child)
        .await
        .expect("failed child messages")
        .is_empty());

    let failed_named = ChildConversation {
        child_agent_id: named_failed.clone(),
        title: Some("failed-named".to_string()),
        ..named_child.clone()
    };
    assert!(lease
        .register_named_child_conversation(
            &failed_named,
            Some((&parent, Some(Arc::from(["missing-call".to_string()])))),
        )
        .await
        .is_err());
    assert_eq!(
        lease.load_agent_blob(&named_failed, blob_ns).await.unwrap(),
        None
    );
    assert_eq!(
        lease.load_child_conversation(&named_failed).await.unwrap(),
        None
    );
    lease.release().await.expect("release fork lease");
    drop(lease);

    // Generic session namespace data is never copied by forks through the DataStore facade,
    // while parent generic data remains intact.
    let verify_access = stores
        .data
        .open_session_data(&stores.scope, &session_id)
        .await
        .expect("open facade to verify fork data exclusion");
    for target_owner in [
        SessionDataOwner::Agent(child.clone()),
        SessionDataOwner::Agent(named_child_id.clone()),
    ] {
        assert!(verify_access
            .data_keys(&target_owner, &raw_ns)
            .await
            .expect("fork target generic keys")
            .is_empty());
    }
    assert_eq!(
        verify_access
            .data_get(&parent_owner, &raw_ns, "generic-a")
            .await
            .unwrap(),
        Some(DataEntry {
            value: json!("raw-a"),
            revision: 1,
        })
    );

    // Raw data_clear on the matching owner/namespace removes generic keys but never AgentBlobs.
    assert!(matches!(
        verify_access
            .data_clear(&parent_owner, &raw_ns)
            .await
            .expect("clear parent generic namespace"),
        DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Cleared { removed: 1 }
        })
    ));
    verify_access.close().await.expect("close verify access");

    let lease = stores
        .sessions
        .lease_session(&session_id)
        .await
        .expect("final lease for blob check");
    assert_eq!(
        lease.load_agent_blob(&parent, blob_ns).await.unwrap(),
        Some(blob_v2),
        "AgentBlob survives facade clear on matching namespace"
    );
    lease.release().await.expect("release final lease");
}

#[tokio::test]
async fn memory_session_data_facade_roundtrips_isolates_and_delegates() {
    let temp = tempfile::tempdir().expect("create isolated temp dir");
    let stores = activate_at(StoreBackend::Memory, temp.path()).await;
    let session_a = SessionId::new("memory-session-a");
    let session_b = SessionId::new("memory-session-b");
    stores
        .sessions
        .create_session(session_meta(&session_a, 1))
        .await
        .expect("create session a");
    stores
        .sessions
        .create_session(session_meta(&session_b, 1))
        .await
        .expect("create session b");

    // Root scope carries no active-turn SESSION_DATA binding.
    assert!(matches!(
        stores.data.current_session_data(&stores.scope),
        Err(CoreError::StateKeyMissing(name)) if name == "session.data"
    ));
    // Cancelled scope is rejected before lease acquisition.
    let cancelled_scope = stores.scope.fork();
    cancelled_scope.cancel();
    assert!(matches!(
        stores
            .data
            .open_session_data(&cancelled_scope, &session_a)
            .await,
        Err(CoreError::Cancelled)
    ));

    let ns_main = namespace("sample", "notes");
    let ns_alt = namespace("sample", "other");
    let session_owner = SessionDataOwner::Session;
    let agent_owner = SessionDataOwner::Agent(AgentId::new("agent-one"));

    let access_a = stores
        .data
        .open_session_data(&stores.scope, &session_a)
        .await
        .expect("open session a via facade");
    assert_eq!(access_a.session_id(), &session_a);

    // Raw round-trip, revision CAS, null presence, and remove/clear semantics.
    assert_set_applied(
        &access_a
            .data_set(
                &session_owner,
                &ns_main,
                "counter",
                DataExpectation::Absent,
                json!(10),
            )
            .await
            .expect("initial set"),
        &json!(10),
        1,
    );
    let conflict = access_a
        .data_set(
            &session_owner,
            &ns_main,
            "counter",
            DataExpectation::Absent,
            json!(99),
        )
        .await
        .expect("absent conflict");
    assert!(matches!(
        &conflict,
        DataMutationOutcome::Conflict { current: Some(entry) }
            if entry.revision == 1 && entry.value == json!(10)
    ));
    assert_set_applied(
        &access_a
            .data_set(
                &session_owner,
                &ns_main,
                "counter",
                DataExpectation::Revision(1),
                json!(20),
            )
            .await
            .expect("CAS update"),
        &json!(20),
        2,
    );
    assert_set_applied(
        &access_a
            .data_set(
                &session_owner,
                &ns_main,
                "nullable",
                DataExpectation::Any,
                Value::Null,
            )
            .await
            .expect("set null"),
        &Value::Null,
        1,
    );
    assert!(access_a
        .data_contains(&session_owner, &ns_main, "nullable")
        .await
        .expect("contains null"));
    assert_eq!(
        access_a
            .data_get(&session_owner, &ns_main, "counter")
            .await
            .expect("get counter"),
        Some(DataEntry {
            value: json!(20),
            revision: 2,
        })
    );
    assert_eq!(
        access_a
            .data_keys(&session_owner, &ns_main)
            .await
            .expect("sorted keys"),
        vec!["counter".to_string(), "nullable".to_string()]
    );

    // Typed SessionDataMap round-trip over the facade handle.
    {
        let typed: SessionDataMap<BTreeMap<String, u64>> =
            SessionDataMap::new(access_a.as_ref(), session_owner.clone(), ns_alt.clone());
        let value = BTreeMap::from([("a".to_string(), 1_u64), ("b".to_string(), 2_u64)]);
        assert!(matches!(
            typed.set("map-key", &value).await.expect("typed set"),
            DataMutationOutcome::Applied(_)
        ));
        assert_eq!(
            typed.get("map-key").await.expect("typed get"),
            Some(value.clone())
        );
        assert!(typed.contains("map-key").await.expect("typed contains"));
        assert_eq!(typed.keys().await.expect("typed keys"), vec!["map-key"]);
        assert!(matches!(
            typed
                .update("map-key", |current| {
                    let mut next = current.unwrap_or_default();
                    next.insert("c".to_string(), 3);
                    Ok(Some(next))
                })
                .await
                .expect("typed CAS update"),
            DataMutationOutcome::Applied(_)
        ));
        let mut updated = value;
        updated.insert("c".to_string(), 3);
        assert_eq!(typed.get("map-key").await.unwrap(), Some(updated));
        assert!(matches!(
            typed.remove("map-key").await.expect("typed remove"),
            DataMutationOutcome::Applied(_)
        ));
    }

    // Owner, namespace, and session isolation through the facade.
    assert!(access_a
        .data_get(&agent_owner, &ns_main, "counter")
        .await
        .unwrap()
        .is_none());
    assert_set_applied(
        &access_a
            .data_set(
                &agent_owner,
                &ns_main,
                "counter",
                DataExpectation::Absent,
                json!("agent"),
            )
            .await
            .expect("agent owner set"),
        &json!("agent"),
        1,
    );
    let access_b = stores
        .data
        .open_session_data(&stores.scope, &session_b)
        .await
        .expect("open independent session b concurrently");
    assert!(access_b
        .data_get(&session_owner, &ns_main, "counter")
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        access_a
            .data_remove(
                &session_owner,
                &ns_main,
                "counter",
                DataExpectation::Revision(1)
            )
            .await
            .unwrap(),
        DataMutationOutcome::Conflict { .. }
    ));
    assert!(matches!(
        access_a
            .data_remove(
                &session_owner,
                &ns_main,
                "counter",
                DataExpectation::Revision(2)
            )
            .await
            .unwrap(),
        DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Removed
        })
    ));
    assert!(matches!(
        access_a
            .data_clear(&session_owner, &ns_main)
            .await
            .unwrap(),
        DataMutationOutcome::Applied(DataCommit {
            applied: DataApplied::Cleared { removed: 1 }
        })
    ));
    assert!(matches!(
        access_a.data_clear(&session_owner, &ns_main).await.unwrap(),
        DataMutationOutcome::Unchanged
    ));
    assert!(access_b
        .data_get(&session_owner, &ns_main, "counter")
        .await
        .unwrap()
        .is_none());

    // Drop SessionAccess without close releases the real lease for immediate reacquisition.
    drop(access_a);
    let reacquired = stores
        .data
        .open_session_data(&stores.scope, &session_a)
        .await
        .expect("immediate reacquisition after drop without close");
    assert_eq!(
        reacquired
            .data_get(&agent_owner, &ns_main, "counter")
            .await
            .unwrap(),
        Some(DataEntry {
            value: json!("agent"),
            revision: 1,
        })
    );
    reacquired
        .close()
        .await
        .expect("explicit close releases lease");
    drop(access_b);

    // Active-turn session scope: current_session_data delegates to the bound capability
    // without acquiring/releasing, and open_session_data rejects without waiting even while
    // the underlying real lease is held.
    let lease = stores
        .sessions
        .lease_session(&session_a)
        .await
        .expect("hold real session lease for active turn");
    let (capability, revoker) = SessionDataGrant::new(Arc::clone(&lease));
    let turn_scope = stores.scope.fork();
    turn_scope.set_local(&SESSION_DATA, Arc::clone(&capability));
    let inherited_turn_scope = turn_scope.fork();

    let current = stores
        .data
        .current_session_data(&inherited_turn_scope)
        .expect("inherited current_session_data");
    assert_eq!(current.session_id(), &session_a);
    assert!(matches!(
        current
            .data_set(
                &session_owner,
                &ns_main,
                "in-turn",
                DataExpectation::Absent,
                json!(true)
            )
            .await
            .expect("capability set"),
        DataMutationOutcome::Applied(_)
    ));
    assert_eq!(
        current
            .data_get(&session_owner, &ns_main, "in-turn")
            .await
            .unwrap(),
        Some(DataEntry {
            value: json!(true),
            revision: 1,
        })
    );

    for scoped in [&turn_scope, &inherited_turn_scope] {
        match stores.data.open_session_data(scoped, &session_a).await {
            Ok(_) => panic!("open_session_data must reject active SESSION_DATA scope"),
            Err(error) => assert!(matches!(
                &error,
                CoreError::External { extension, message }
                    if extension == "data_store"
                        && message == "active session data capability is already bound"
            )),
        }
    }
    // Standalone root scope cannot bypass or wait on the busy held lease.
    match stores.data.open_session_data(&stores.scope, &session_a).await {
        Ok(_) => panic!("busy session must fail fast"),
        Err(error) => assert!(matches!(
            &error,
            CoreError::External { extension, message }
                if extension == "session_store" && message == "session is busy"
        )),
    }

    // Revocation is shared and observed without touching the lease; after explicit release
    // standalone facade access works and sees the capability's committed value.
    revoker.revoke();
    assert!(matches!(
        current.data_get(&session_owner, &ns_main, "in-turn").await,
        Err(CoreError::Cancelled)
    ));
    lease.release().await.expect("release turn lease");
    drop(lease);

    let standalone = stores
        .data
        .open_session_data(&stores.scope, &session_a)
        .await
        .expect("standalone access after turn release");
    assert_eq!(
        standalone
            .data_get(&session_owner, &ns_main, "in-turn")
            .await
            .unwrap(),
        Some(DataEntry {
            value: json!(true),
            revision: 1,
        })
    );
    standalone.close().await.expect("close standalone");

    // Session data never writes into DataStore global roots.
    assert!(stores
        .data
        .keys(DataScope::Shared, &ns_main)
        .await
        .expect("global shared keys")
        .is_empty());
    assert!(stores
        .data
        .keys(DataScope::Local, &ns_main)
        .await
        .expect("global local keys")
        .is_empty());

    stores.shutdown().await;
}

#[tokio::test]
async fn jsonl_session_data_facade_close_reopen_persistence_and_delete_removal() {
    let temp = tempfile::tempdir().expect("create isolated temp dir");
    let stores = activate_at(StoreBackend::Jsonl, temp.path()).await;
    let session_id = SessionId::new("jsonl-persist-session");
    stores
        .sessions
        .create_session(session_meta(&session_id, 1))
        .await
        .expect("create jsonl session");

    let ns = namespace("sample", "persisted");
    let owner = SessionDataOwner::Agent(AgentId::new("persist-agent"));
    let session_owner = SessionDataOwner::Session;
    let journal = stores.journal_path(&session_id);
    assert!(!journal.exists(), "journal is created lazily");

    let access = stores
        .data
        .open_session_data(&stores.scope, &session_id)
        .await
        .expect("open facade on jsonl session");
    assert_set_applied(
        &access
            .data_set(&owner, &ns, "entry", DataExpectation::Absent, json!({"v": 1}))
            .await
            .expect("set entry rev 1"),
        &json!({"v": 1}),
        1,
    );
    assert_set_applied(
        &access
            .data_set(
                &owner,
                &ns,
                "entry",
                DataExpectation::Revision(1),
                json!({"v": 2}),
            )
            .await
            .expect("update entry rev 2"),
        &json!({"v": 2}),
        2,
    );
    assert_set_applied(
        &access
            .data_set(
                &session_owner,
                &ns,
                "session-key",
                DataExpectation::Any,
                json!("kept"),
            )
            .await
            .expect("set session owner key"),
        &json!("kept"),
        1,
    );
    {
        let typed: SessionDataMap<Vec<String>> =
            SessionDataMap::new(access.as_ref(), owner.clone(), namespace("sample", "typed-list"));
        typed
            .set("tags", &vec!["alpha".to_string(), "beta".to_string()])
            .await
            .expect("typed set before reopen");
    }
    access.close().await.expect("close access before reopen");

    assert!(
        journal.is_file(),
        "session_data.jsonl must exist beside meta.json"
    );
    assert!(
        std::fs::metadata(&journal).expect("journal metadata").len() > 0,
        "journal must be non-empty after committed writes"
    );

    // Full shutdown and reopen with fresh extension instances on the exact same directories.
    stores.shutdown().await;
    drop(stores);

    let reopened = activate_at(StoreBackend::Jsonl, temp.path()).await;
    // Attach-style read of the already-stored session (no create_session) via facade.
    let reopened_access = reopened
        .data
        .open_session_data(&reopened.scope, &session_id)
        .await
        .expect("attach read after reopen via facade");
    assert_eq!(
        reopened_access.data_get(&owner, &ns, "entry").await.unwrap(),
        Some(DataEntry {
            value: json!({"v": 2}),
            revision: 2,
        }),
        "reopen must preserve value and exact revision"
    );
    assert_eq!(
        reopened_access
            .data_get(&session_owner, &ns, "session-key")
            .await
            .unwrap(),
        Some(DataEntry {
            value: json!("kept"),
            revision: 1,
        })
    );
    {
        let typed: SessionDataMap<Vec<String>> = SessionDataMap::new(
            reopened_access.as_ref(),
            owner.clone(),
            namespace("sample", "typed-list"),
        );
        assert_eq!(
            typed.get("tags").await.unwrap(),
            Some(vec!["alpha".to_string(), "beta".to_string()])
        );
    }

    // Drop without close also releases the JSONL lease/lock for immediate reacquisition.
    drop(reopened_access);
    let after_drop = reopened
        .data
        .open_session_data(&reopened.scope, &session_id)
        .await
        .expect("immediate JSONL reacquisition after drop without close");
    after_drop.close().await.expect("close after drop");

    // Session data did not replay or persist into global DataStore namespaces.
    assert!(reopened
        .data
        .keys(DataScope::Shared, &ns)
        .await
        .unwrap()
        .is_empty());
    assert!(reopened.data.keys(DataScope::Local, &ns).await.unwrap().is_empty());

    // Deleting the session removes its session_data.jsonl and stored values; recreation starts empty.
    let outcome = reopened
        .sessions
        .delete_session(&session_id)
        .await
        .expect("delete session");
    assert_eq!(outcome, StoreDeleteOutcome::Deleted);
    assert!(!journal.exists(), "session_data.jsonl deleted with session");
    assert!(
        !reopened.session_dir(&session_id).exists(),
        "session directory removed by delete"
    );
    assert!(reopened
        .data
        .open_session_data(&reopened.scope, &session_id)
        .await
        .is_err());

    reopened
        .sessions
        .create_session(session_meta(&session_id, 2))
        .await
        .expect("recreate session with same id");
    let recreated_access = reopened
        .data
        .open_session_data(&reopened.scope, &session_id)
        .await
        .expect("open facade on recreated session");
    assert!(recreated_access
        .data_keys(&owner, &ns)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(recreated_access.data_get(&owner, &ns, "entry").await.unwrap(), None);
    assert_set_applied(
        &recreated_access
            .data_set(&owner, &ns, "entry", DataExpectation::Absent, json!("fresh"))
            .await
            .expect("set after recreate"),
        &json!("fresh"),
        1,
    );
    recreated_access.close().await.expect("close recreated access");

    reopened.shutdown().await;
}

#[tokio::test]
async fn memory_agent_blob_raw_separation_and_fork_exclusion() {
    let temp = tempfile::tempdir().expect("create isolated temp dir");
    let stores = activate_at(StoreBackend::Memory, temp.path()).await;
    check_blob_and_fork_boundary(&stores).await;
    stores.shutdown().await;
}

#[tokio::test]
async fn jsonl_agent_blob_raw_separation_and_fork_exclusion() {
    let temp = tempfile::tempdir().expect("create isolated temp dir");
    let stores = activate_at(StoreBackend::Jsonl, temp.path()).await;
    check_blob_and_fork_boundary(&stores).await;
    stores.shutdown().await;
}
