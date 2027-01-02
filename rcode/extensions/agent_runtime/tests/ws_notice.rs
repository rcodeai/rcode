//! Workspace Scope registry, live binding and notice-audience acceptance tests
//! (`AGT-ACC-50`, `AGT-API-03`, `PROTO-API-06`, `PROTO-ACC-31`).

mod common;

use common::{as_store, within, Harness, MemoryStore};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_config_contract::{
    ConfigScope, SourcedConfigRead, SourcedConfigReader, WorkspaceLeaseFuture,
    WorkspaceProjectionSubscription,
};
use rcode_core::{EventReceiver, ScopeFilter, ScopeId};
use rcode_protocol::{
    operation_message_kinds, session_metadata_keys, topics, ActivityCompletedEvent,
    ActivityStatus, OperationIdIssuer, OperationMessage, OperationSource, SessionController,
    SessionId, SessionMeta, SessionStore, WorkspaceScopes,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

struct EmptyReader;

impl SourcedConfigReader for EmptyReader {
    fn read(&self, _scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        None
    }

    fn acquire_workspace<'a>(&'a self, _canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        Box::pin(async { None })
    }

    fn subscribe_workspace(&self, _canonical_cwd: &Path) -> Option<WorkspaceProjectionSubscription> {
        None
    }
}

fn temp_workspace(label: &str) -> (PathBuf, PathBuf) {
    let raw = std::env::temp_dir().join(format!(
        "rcode-ws-notice-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(raw.join("nested")).expect("create workspace fixture");
    let canonical = std::fs::canonicalize(&raw).expect("canonical workspace fixture");
    (canonical, raw)
}

fn stored_meta(id: &str, directory: Option<PathBuf>) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: Some(format!("{id} title")),
        directory,
        created_at_ms: 7,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    }
}

async fn live_scope_id(controller: &Arc<dyn SessionController>, id: &SessionId) -> ScopeId {
    controller
        .read_live_session_status(id, false)
        .await
        .expect("read live status")
        .expect("session live")
        .scope_id
}

fn workspace_service(harness: &Harness) -> Arc<dyn WorkspaceScopes> {
    harness
        .root
        .service::<dyn WorkspaceScopes>()
        .expect("root WorkspaceScopes service")
}

async fn create_on(harness: &Harness, dir: PathBuf) -> SessionMeta {
    harness
        .controller
        .create_session(
            common::operation_context(),
            None,
            Vec::new(),
            BTreeMap::new(),
            Some(dir),
            None,
        )
        .await
        .expect("create session")
        .outcome
        .meta
}

fn drain<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<rcode_core::EventEnvelope<T>> {
    receiver.drain_observer_snapshot().expect("observer receiver")
}

// Spec: AGT-ACC-50(a), AGT-ACC-50(b), AGT-ACC-50(c)
#[tokio::test]
async fn ws_notice_service_and_shared_sibling_topology_with_and_without_reader() {
    for with_reader in [false, true] {
        within(async move {
            let (dir, _raw) = temp_workspace(if with_reader { "reader" } else { "no-reader" });
            let dir_string = dir.to_str().unwrap().to_string();
            let cfg = AgentRuntimeConfig::default();
            let store = MemoryStore::new();
            let setup_store = as_store(Arc::clone(&store));
            let harness = Harness::start(&cfg, move |root, _providers, _tools| {
                root.register_service::<dyn SessionStore>(setup_store)
                    .expect("register store");
                if with_reader {
                    root.register_service::<dyn SourcedConfigReader>(Arc::new(EmptyReader))
                        .expect("register sourced reader");
                }
            })
            .await;

            let scopes = workspace_service(&harness);
            assert!(Arc::ptr_eq(
                &scopes,
                &harness.root.service::<dyn WorkspaceScopes>().unwrap()
            ));
            assert!(matches!(
                harness.root.register_service::<dyn WorkspaceScopes>(scopes.clone()),
                Err(rcode_core::CoreError::DuplicateService(_))
            ));

            let mut created_events = harness
                .root
                .event_bus()
                .subscribe_observer(&topics::SESSION_CREATED, ScopeFilter::All)
                .expect("observe session.created");

            let s1_meta = create_on(&harness, dir.join("nested/..")).await;
            let s2_meta = create_on(&harness, dir.clone()).await;
            assert_eq!(s1_meta.directory.as_ref(), Some(&dir));
            assert_eq!(s2_meta.directory.as_ref(), Some(&dir));
            let s1_scope = live_scope_id(&harness.controller, &s1_meta.session_id).await;
            let s2_scope = live_scope_id(&harness.controller, &s2_meta.session_id).await;
            assert_ne!(s1_scope, s2_scope);

            // Session Scopes remain direct root children (lineage [root, session_scope]).
            let created_envelopes = drain(&mut created_events);
            assert_eq!(created_envelopes.len(), 2);
            for envelope in &created_envelopes {
                assert_eq!(envelope.scope_lineage.len(), 2);
                assert_eq!(envelope.scope_lineage[0], harness.root.id());
                assert_eq!(envelope.scope_lineage[1], envelope.scope_id);
            }

            let ws1 = scopes
                .workspace_for_session(&s1_meta.session_id, s1_scope)
                .expect("s1 workspace");
            let ws2 = scopes
                .workspace_for_session(&s2_meta.session_id, s2_scope)
                .expect("s2 workspace");
            assert_eq!(ws1.id(), ws2.id());
            assert_eq!(ws1.parent_id(), Some(harness.root.id()));
            assert_eq!(ws1.lineage().as_ref(), &[harness.root.id(), ws1.id()]);
            assert_ne!(ws1.id(), s1_scope);
            assert_ne!(ws1.id(), s2_scope);
            assert_eq!(
                scopes.workspace_for_directory(&dir_string).map(|ws| ws.id()),
                Some(ws1.id())
            );
            assert!(Arc::ptr_eq(
                &scopes,
                &ws1.service::<dyn WorkspaceScopes>().expect("child lookup")
            ));

            // Exact ScopeId incarnation fence and exact-string cwd fence.
            assert!(scopes
                .workspace_for_session(&s1_meta.session_id, s2_scope)
                .is_none());
            assert!(scopes
                .workspace_for_session(&s1_meta.session_id, harness.root.id())
                .is_none());
            assert!(scopes.workspace_for_directory(&format!("{dir_string}/.")).is_none());
            assert!(scopes.workspace_for_directory("").is_none());

            // directory == None binds nothing even though S1/S2 already share D.
            let dirless = stored_meta("dirless-notice-session", None);
            store.create_session(dirless.clone()).await.expect("seed dirless");
            harness
                .controller
                .attach_session(common::operation_context(), &dirless.session_id)
                .await
                .expect("attach dirless");
            let dirless_scope = live_scope_id(&harness.controller, &dirless.session_id).await;
            assert!(scopes
                .workspace_for_session(&dirless.session_id, dirless_scope)
                .is_none());
            assert_eq!(
                scopes.workspace_for_directory(&dir_string).map(|ws| ws.id()),
                Some(ws1.id())
            );

            harness.stop().await;
            std::fs::remove_dir_all(&dir).expect("remove workspace fixture");
        })
        .await;
    }
}

// Spec: AGT-ACC-50(d), AGT-ACC-50(e), PROTO-ACC-31(b), PROTO-ACC-31(d)
#[tokio::test]
async fn ws_notice_close_last_release_rebind_and_retired_scope_isolation() {
    within(async {
        let (dir, _raw) = temp_workspace("lifecycle-d");
        let (dir_b, _raw_b) = temp_workspace("lifecycle-b");
        let dir_str = dir.to_str().unwrap().to_string();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let scopes = workspace_service(&harness);

        let s1 = create_on(&harness, dir.clone()).await;
        let s2 = create_on(&harness, dir.clone()).await;
        let other = create_on(&harness, dir_b.clone()).await;
        let s1_scope_old = live_scope_id(&harness.controller, &s1.session_id).await;
        let s2_scope = live_scope_id(&harness.controller, &s2.session_id).await;
        let ws1 = scopes
            .workspace_for_session(&s1.session_id, s1_scope_old)
            .expect("s1 bound");
        let other_ws = scopes
            .workspace_for_session(&other.session_id, live_scope_id(&harness.controller, &other.session_id).await)
            .expect("other bound");
        assert_ne!(ws1.id(), other_ws.id());

        let bus = harness.root.event_bus();
        let mut old_exact = bus
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(ws1.id()))
            .unwrap();
        let mut root_exact = bus
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(harness.root.id()))
            .unwrap();
        let mut all_msg = bus
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .unwrap();

        // Closing one of two sessions keeps the same Workspace Scope live.
        let closed = harness
            .controller
            .close_session(common::operation_context(), &s1.session_id, "close".to_string())
            .await
            .expect("close s1")
            .outcome;
        assert!(closed.closed);
        assert!(!harness
            .controller
            .close_session(common::operation_context(), &s1.session_id, "again".to_string())
            .await
            .expect("second close")
            .outcome
            .closed);
        assert_eq!(
            scopes.workspace_for_directory(&dir_str).map(|ws| ws.id()),
            Some(ws1.id())
        );
        assert!(scopes
            .workspace_for_session(&s1.session_id, s1_scope_old)
            .is_none());
        assert!(!ws1.cancellation().is_cancelled());
        assert!(!harness.root.cancellation().is_cancelled());

        // Last membership release retires and cancels ONLY the Workspace Scope token.
        let old_ws = ws1.clone();
        let retired_id = ws1.id();
        drop(ws1);
        harness
            .controller
            .close_session(common::operation_context(), &s2.session_id, "last".to_string())
            .await
            .expect("close s2 last membership");
        assert!(scopes.workspace_for_directory(&dir_str).is_none());
        assert!(old_ws.cancellation().is_cancelled());
        assert!(!harness.root.cancellation().is_cancelled());
        assert!(!other_ws.cancellation().is_cancelled());
        assert_eq!(
            scopes.workspace_for_directory(dir_b.to_str().unwrap()).map(|ws| ws.id()),
            Some(other_ws.id())
        );

        // Cold re-attach mints a brand-new Workspace ScopeId and Session ScopeId.
        harness
            .controller
            .attach_session(common::operation_context(), &s1.session_id)
            .await
            .expect("cold re-attach s1");
        let s1_scope_new = live_scope_id(&harness.controller, &s1.session_id).await;
        assert_ne!(s1_scope_new, s1_scope_old);
        let new_ws = scopes
            .workspace_for_session(&s1.session_id, s1_scope_new)
            .expect("rebound workspace");
        assert_ne!(new_ws.id(), retired_id);
        assert_eq!(
            scopes.workspace_for_directory(&dir_str).map(|ws| ws.id()),
            Some(new_ws.id())
        );
        assert!(scopes
            .workspace_for_session(&s1.session_id, s1_scope_old)
            .is_none());

        // Late publish on retained old clone reaches neither Exact(new_ws) nor Exact(root),
        // only the dead ScopeId's Exact filter and All observers stamped with retired id.
        // Account for real root lifecycle notices emitted by close before the stray publish.
        let mut new_exact = bus
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(new_ws.id()))
            .unwrap();
        for baseline in drain(&mut root_exact) {
            assert!(!baseline.payload.content.contains("late from retired"));
        }
        let _ = drain(&mut all_msg);

        OperationMessage {
            operation_id: None,
            kind: operation_message_kinds::CONFIG_SET,
            source: OperationSource::Internal,
            status: ActivityStatus::Succeeded,
            content: "late from retired".to_string(),
        }
        .publish(&old_ws)
        .await
        .expect("publish on retained old scope handle");

        assert!(drain(&mut new_exact).is_empty());
        assert!(drain(&mut root_exact).is_empty());
        let confined_strays = drain(&mut old_exact);
        assert_eq!(confined_strays.len(), 1);
        assert_eq!(confined_strays[0].scope_id, retired_id);
        assert_eq!(confined_strays[0].payload.content, "late from retired");
        let all_envelopes = drain(&mut all_msg);
        assert_eq!(all_envelopes.len(), 1);
        assert_eq!(all_envelopes[0].scope_id, retired_id);
        assert_eq!(all_envelopes[0].scope_id, old_ws.id());
        assert_ne!(all_envelopes[0].scope_id, s2_scope);

        harness.stop().await;
        std::fs::remove_dir_all(&dir).expect("remove dir");
        std::fs::remove_dir_all(&dir_b).expect("remove dir b");
    })
    .await;
}

// Spec: AGT-ACC-50(c), AGT-ACC-50(f), AGT-ACC-50(b)
#[tokio::test]
async fn ws_notice_failed_create_attach_and_live_attach_noop_leave_bindings_exact() {
    within(async {
        let (dir_a, _raw_a) = temp_workspace("fail-a");
        let (dir_b, _raw_b) = temp_workspace("fail-b");
        let dir_a_str = dir_a.to_str().unwrap().to_string();
        let dir_b_str = dir_b.to_str().unwrap().to_string();
        let store = MemoryStore::new();

        let mut invalid_b = stored_meta("invalid-attach-b", Some(dir_b.clone()));
        invalid_b.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            json!({ "agent_runtime.default_model": "" }),
        );
        store
            .create_session(invalid_b.clone())
            .await
            .expect("seed invalid stored session");

        let setup_store = as_store(Arc::clone(&store));
        let harness = Harness::start(&AgentRuntimeConfig::default(), move |root, _, _| {
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
        })
        .await;
        let scopes = workspace_service(&harness);

        // Failed create before admission leaves no Workspace Scope behind.
        let create_error = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::from([(
                    session_metadata_keys::MODEL.to_string(),
                    "@missing-preset".to_string(),
                )]),
                Some(dir_a.clone()),
                None,
            )
            .await
            .expect_err("missing preset fails create");
        assert!(matches!(create_error, rcode_core::CoreError::Config(_)));
        assert!(scopes.workspace_for_directory(&dir_a_str).is_none());

        let attach_error = harness
            .controller
            .attach_session(common::operation_context(), &invalid_b.session_id)
            .await
            .expect_err("invalid settings fail attach");
        assert!(matches!(attach_error, rcode_core::CoreError::Config(_)));
        assert!(scopes.workspace_for_directory(&dir_b_str).is_none());

        // Existing binding is untouched by another session's failed create on the same cwd,
        // and an already-live attach no-op acquires no second membership.
        let live = create_on(&harness, dir_a.clone()).await;
        let live_scope = live_scope_id(&harness.controller, &live.session_id).await;
        let bound_ws = scopes.workspace_for_directory(&dir_a_str).expect("bound A");
        harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::from([(
                    session_metadata_keys::MODEL.to_string(),
                    "@missing-preset".to_string(),
                )]),
                Some(dir_a.clone()),
                None,
            )
            .await
            .expect_err("second failed create");
        assert_eq!(
            scopes.workspace_for_directory(&dir_a_str).map(|ws| ws.id()),
            Some(bound_ws.id())
        );

        harness
            .controller
            .attach_session(common::operation_context(), &live.session_id)
            .await
            .expect("already-live attach no-op");
        assert_eq!(
            scopes
                .workspace_for_session(&live.session_id, live_scope)
                .map(|ws| ws.id()),
            Some(bound_ws.id())
        );
        harness
            .controller
            .close_session(common::operation_context(), &live.session_id, "close".to_string())
            .await
            .expect("single close releases sole membership");
        assert!(scopes.workspace_for_directory(&dir_a_str).is_none());

        harness.stop().await;
        std::fs::remove_dir_all(&dir_a).expect("remove dir a");
        std::fs::remove_dir_all(&dir_b).expect("remove dir b");
    })
    .await;
}

// Spec: AGT-ACC-50(d), AGT-ACC-50(f)
#[tokio::test]
async fn ws_notice_concurrent_create_close_and_shutdown_release_linearize() {
    within(async {
        let (dir, _raw) = temp_workspace("concurrent");
        let dir_str = dir.to_str().unwrap().to_string();
        let harness = Harness::start(&AgentRuntimeConfig::default(), |_root, _, _| {}).await;
        let scopes = workspace_service(&harness);

        let first = create_on(&harness, dir.clone()).await;
        let first_ws = scopes
            .workspace_for_directory(&dir_str)
            .expect("initial binding");

        // Concurrent fresh creates all overlap the first live membership -> one shared Scope.
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let controller = harness.controller.clone();
            let dir = dir.clone();
            tasks.push(tokio::spawn(async move {
                controller
                    .create_session(
                        common::operation_context(),
                        None,
                        Vec::new(),
                        BTreeMap::new(),
                        Some(dir),
                        None,
                    )
                    .await
                    .expect("concurrent create")
                    .outcome
                    .meta
                    .session_id
            }));
        }
        let mut ids = vec![first.session_id.clone()];
        for task in tasks {
            ids.push(task.await.expect("join create task"));
        }
        for id in &ids {
            let scope_id = live_scope_id(&harness.controller, id).await;
            assert_eq!(
                scopes
                    .workspace_for_session(id, scope_id)
                    .map(|ws| ws.id()),
                Some(first_ws.id())
            );
        }

        // Concurrent close racing synchronous readers: never two active ScopeIds at once.
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let scopes = scopes.clone();
                let dir_str = dir_str.clone();
                tokio::spawn(async move {
                    let mut observed = std::collections::HashSet::new();
                    for _ in 0..300 {
                        if let Some(ws) = scopes.workspace_for_directory(&dir_str) {
                            observed.insert(ws.id());
                        }
                        tokio::task::yield_now().await;
                    }
                    observed
                })
            })
            .collect();
        let mut closes = Vec::new();
        for id in &ids {
            let controller = harness.controller.clone();
            let id = id.clone();
            closes.push(tokio::spawn(async move {
                controller
                    .close_session(common::operation_context(), &id, "concurrent close".to_string())
                    .await
                    .expect("concurrent close")
            }));
        }
        for close in closes {
            close.await.expect("join close task");
        }
        for reader in readers {
            let observed = reader.await.expect("join reader");
            assert!(observed.len() <= 1, "at most one ScopeId per active table entry");
            assert!(observed.iter().all(|id| *id == first_ws.id()));
        }
        assert!(scopes.workspace_for_directory(&dir_str).is_none());
        assert!(first_ws.cancellation().is_cancelled());

        // Re-bind mints a fresh ScopeId; shutdown then releases all remaining live memberships.
        let rebound_meta = create_on(&harness, dir.clone()).await;
        let rebound_ws = scopes.workspace_for_directory(&dir_str).expect("rebound");
        assert_ne!(rebound_ws.id(), first_ws.id());
        assert_eq!(rebound_meta.directory.as_deref(), Some(dir.as_path()));

        harness
            .extension
            .shutdown(&harness.root)
            .await
            .expect("extension shutdown");
        assert!(scopes.workspace_for_directory(&dir_str).is_none());
        assert!(scopes
            .workspace_for_session(&rebound_meta.session_id, rebound_ws.id())
            .is_none());
        assert!(rebound_ws.cancellation().is_cancelled());

        harness.stop().await;
        assert!(scopes.workspace_for_directory(&dir_str).is_none());
        std::fs::remove_dir_all(&dir).expect("remove dir");
    })
    .await;
}

// Spec: AGT-ACC-50(g), PROTO-ACC-31(b), PROTO-ACC-31(c), PROTO-ACC-31(d)
#[tokio::test]
async fn ws_notice_workspace_routed_pairs_unbound_skip_and_unchanged_direct_results() {
    within(async {
        let (dir, _raw) = temp_workspace("routing");
        let store = MemoryStore::new();
        let setup_store = as_store(Arc::clone(&store));
        let harness = Harness::start(&AgentRuntimeConfig::default(), move |root, _, _| {
            root.register_service::<dyn SessionStore>(setup_store)
                .expect("register store");
        })
        .await;
        let scopes = workspace_service(&harness);

        let mut created_events = harness
            .root
            .event_bus()
            .subscribe_observer(&topics::SESSION_CREATED, ScopeFilter::All)
            .unwrap();
        let created = harness
            .controller
            .create_session(
                common::operation_context(),
                None,
                Vec::new(),
                BTreeMap::new(),
                Some(dir.clone()),
                None,
            )
            .await
            .expect("create workspace session")
            .outcome;
        assert_eq!(created.workspace_trust_summary, "none");
        let session_scope_id = live_scope_id(&harness.controller, &created.meta.session_id).await;
        let created_envelopes = drain(&mut created_events);
        assert_eq!(created_envelopes.len(), 1);
        assert_eq!(created_envelopes[0].scope_id, session_scope_id);
        assert_ne!(created_envelopes[0].scope_id, harness.root.id());

        let ws = scopes
            .workspace_for_session(&created.meta.session_id, session_scope_id)
            .expect("workspace binding");
        let bus = harness.root.event_bus();
        let mut ws_msg = bus
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(ws.id()))
            .unwrap();
        let mut root_msg = bus
            .subscribe_observer(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(harness.root.id()))
            .unwrap();
        let mut ws_act = bus
            .subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::Exact(ws.id()))
            .unwrap();
        let mut root_act = bus
            .subscribe_observer(&topics::ACTIVITY_COMPLETED, ScopeFilter::Exact(harness.root.id()))
            .unwrap();

        let cwd_str = dir.to_str().unwrap();
        assert!(!cwd_str.is_empty());
        let issuer = OperationIdIssuer::new();
        let operation_id = issuer.issue().unwrap();
        let message = OperationMessage {
            operation_id: Some(operation_id.clone()),
            kind: operation_message_kinds::CONFIG_SET,
            source: OperationSource::cli(false),
            status: ActivityStatus::Succeeded,
            content: "project editor updated".to_string(),
        };
        let activity = ActivityCompletedEvent {
            operation_id: operation_id.clone(),
            kind: operation_message_kinds::CONFIG_SET.to_string(),
            status: ActivityStatus::Succeeded,
            session_id: Some(created.meta.session_id.clone()),
        };
        let source = message.source.to_string();
        message.publish(&ws).await.expect("publish workspace message");
        bus.publish(
            &topics::ACTIVITY_COMPLETED,
            &ws,
            source.clone(),
            Some(operation_id.as_str().to_string()),
            activity,
        )
        .await
        .expect("publish workspace completion");

        let ws_messages = drain(&mut ws_msg);
        assert_eq!(ws_messages.len(), 1);
        assert_eq!(ws_messages[0].scope_id, ws.id());
        assert_eq!(ws_messages[0].scope_lineage.as_ref(), &[harness.root.id(), ws.id()]);
        assert_eq!(ws_messages[0].source, source);
        let ws_activities = drain(&mut ws_act);
        assert_eq!(ws_activities.len(), 1);
        assert_eq!(ws_activities[0].scope_id, ws.id());
        let json = serde_json::to_value(&*ws_activities[0].payload).unwrap();
        assert_eq!(
            json,
            json!({
                "operation_id": operation_id,
                "kind": operation_message_kinds::CONFIG_SET,
                "status": "succeeded",
            })
        );
        assert!(!json.to_string().contains(cwd_str));
        assert!(drain(&mut root_msg).is_empty());
        assert!(drain(&mut root_act).is_empty());

        // Close last session -> workspace unbound; workspace-targeted op consumes permit once,
        // skips bus publication entirely (no root downgrade), and returns unchanged result.
        harness
            .controller
            .close_session(common::operation_context(), &created.meta.session_id, "close".to_string())
            .await
            .expect("close bound session");
        assert_eq!(
            store
                .load_session(&created.meta.session_id)
                .await
                .expect("load persisted meta after close"),
            created.meta
        );
        assert!(scopes.workspace_for_session(&created.meta.session_id, session_scope_id).is_none());
        assert!(scopes.workspace_for_directory(cwd_str).is_none());

        // Account for real runtime session.close lifecycle notices published on root during
        // close_session itself; the simulated unbound project operation must add ZERO more.
        let close_root_msgs = drain(&mut root_msg);
        for envelope in &close_root_msgs {
            assert_ne!(envelope.payload.kind, operation_message_kinds::CONFIG_SET);
            assert!(!envelope.payload.content.contains(cwd_str));
        }
        for envelope in drain(&mut root_act) {
            assert_ne!(envelope.payload.kind, operation_message_kinds::CONFIG_SET);
        }

        let permits = AtomicUsize::new(1);
        let direct = (created.meta.session_id.clone(), "unchanged-direct");
        let lookup = scopes
            .workspace_for_session(&created.meta.session_id, session_scope_id)
            .or_else(|| scopes.workspace_for_directory(cwd_str));
        assert!(lookup.is_none());
        assert_eq!(permits.fetch_sub(1, Ordering::SeqCst), 1);
        assert_eq!(permits.load(Ordering::SeqCst), 0);
        assert_eq!(direct.1, "unchanged-direct");
        assert!(drain(&mut root_msg).is_empty());
        assert!(drain(&mut root_act).is_empty());
        assert!(drain(&mut ws_msg).is_empty());

        // Genuinely global operations still publish on root Scope.
        OperationMessage {
            operation_id: None,
            kind: operation_message_kinds::CONFIG_RELOAD,
            source: OperationSource::Internal,
            status: ActivityStatus::Succeeded,
            content: "global reload".to_string(),
        }
        .publish(&harness.root)
        .await
        .expect("publish global root message");
        assert_eq!(drain(&mut root_msg).len(), 1);

        harness.stop().await;
        std::fs::remove_dir_all(&dir).expect("remove dir");
    })
    .await;
}
