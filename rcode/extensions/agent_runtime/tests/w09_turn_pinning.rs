//! Nested subagent and descendant scope inheritance of a turn's pinned workspace snapshot
//! (`AGT-API-03/04/05`, `CQC-API-05`, `CTR-INV-04`, `AGT-ACC-51(c)`).

mod common;

use common::{as_provider, config_document, subagent_spec, text_response, within, FakeProvider, Gate, Harness, Respond};
use rcode_agent_runtime::AgentRuntimeConfig;
use rcode_config_contract::{
    ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourcedConfigReader,
    SourceFlags, WorkspaceLeaseFuture, WorkspaceProjectionLease, WorkspaceProjectionSource,
    WorkspaceProjectionSubscription,
};
use rcode_core::{BoxFuture, ConfigSnapshot, CoreResult, Scope};
use rcode_protocol::{ContextMode, LlmRequest, LlmResponse, TurnCompletionStatus, TurnId};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

struct FixedSource {
    read: Mutex<Option<Arc<SourcedConfigRead>>>,
    revision: AtomicU64,
}

impl FixedSource {
    fn publish(&self, read: Arc<SourcedConfigRead>) {
        *self.read.lock().unwrap() = Some(read);
        self.revision.fetch_add(1, Ordering::SeqCst);
    }
}

impl WorkspaceProjectionSource for FixedSource {
    fn read(&self) -> Option<Arc<SourcedConfigRead>> {
        self.read.lock().unwrap().clone()
    }

    fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
        (self.current_revision(), self.read())
    }

    fn current_revision(&self) -> u64 {
        self.revision.load(Ordering::SeqCst)
    }

    fn changed(&self) -> rcode_config_contract::WorkspaceRevisionFuture<'_> {
        Box::pin(async move { self.current_revision() })
    }

    fn release_lease(&self) {
        self.revision.fetch_add(1, Ordering::SeqCst);
    }
}

struct OneWorkspaceReader {
    canonical_cwd: PathBuf,
    initial: Arc<SourcedConfigRead>,
    source: Mutex<Option<Arc<FixedSource>>>,
}

impl OneWorkspaceReader {
    fn source(&self) -> Arc<FixedSource> {
        self.source
            .lock()
            .unwrap()
            .clone()
            .expect("lease source acquired before turn started")
    }
}

impl SourcedConfigReader for OneWorkspaceReader {
    fn read(&self, _scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
        None
    }

    fn acquire_workspace<'a>(&'a self, canonical_cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
        Box::pin(async move {
            if canonical_cwd != self.canonical_cwd {
                return None;
            }
            let mut slot = self.source.lock().unwrap();
            let source = slot.get_or_insert_with(|| {
                Arc::new(FixedSource {
                    read: Mutex::new(Some(Arc::clone(&self.initial))),
                    revision: AtomicU64::new(1),
                })
            });
            let dyn_source: Arc<dyn WorkspaceProjectionSource> = source.clone();
            Some(WorkspaceProjectionLease::from_source(
                canonical_cwd.to_path_buf(),
                dyn_source,
            ))
        })
    }

    fn subscribe_workspace(
        &self,
        _canonical_cwd: &Path,
    ) -> Option<WorkspaceProjectionSubscription> {
        None
    }
}

fn sourced_read(
    canonical_cwd: &Path,
    snapshot: Arc<ConfigSnapshot>,
) -> Arc<SourcedConfigRead> {
    Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
        scope: ConfigScope::Workspace {
            canonical_cwd: canonical_cwd.to_path_buf(),
        },
        snapshot,
        global_layer: None,
        project_shared: None,
        project_local: None,
        aggregate_source: Disclosure::Known(SourceFlags::default()),
        field_sources: Vec::new(),
        trust_generation: Some(1),
        global_fallback: false,
    }))
}

#[tokio::test]
async fn w09_child_and_descendant_scopes_keep_turn_pinned_arc() {
    within(async {
        let raw = std::env::temp_dir().join(format!(
            "rcode-w09-child-pin-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&raw).expect("create workspace fixture");
        let dir = std::fs::canonicalize(&raw).expect("canonical workspace fixture");

        let root_cfg = AgentRuntimeConfig {
            default_provider: "pin-provider".to_string(),
            default_model: "pin-model".to_string(),
            max_retries: 0,
            ..AgentRuntimeConfig::default()
        };
        let ws_v1 = AgentRuntimeConfig {
            temperature: Some(0.21),
            system_prompt: Some("WS_V1_PROMPT_MARKER".to_string()),
            ..root_cfg.clone()
        };
        let ws_v2 = AgentRuntimeConfig {
            temperature: Some(0.44),
            system_prompt: Some("WS_V2_PROMPT_MARKER".to_string()),
            ..root_cfg.clone()
        };
        let snap_v1 = ConfigSnapshot::detached(config_document(&ws_v1), 1, 1);
        let snap_v2 = ConfigSnapshot::detached(config_document(&ws_v2), 2, 2);
        let reader = Arc::new(OneWorkspaceReader {
            canonical_cwd: dir.clone(),
            initial: sourced_read(&dir, Arc::clone(&snap_v1)),
            source: Mutex::new(None),
        });
        let dyn_reader: Arc<dyn SourcedConfigReader> = reader.clone();

        // Root LLM call parks mid-turn; child/subsequent calls answer immediately.
        let turn_entered = Gate::new();
        let turn_release = Gate::new();
        let entered_in_provider = turn_entered.clone();
        let release_in_provider = turn_release.clone();
        let responder: Respond = Arc::new(
            move |_scope: Scope,
                  _request: LlmRequest,
                  index: usize|
                  -> BoxFuture<'static, CoreResult<LlmResponse>> {
                if index == 0 {
                    let entered = entered_in_provider.clone();
                    let release = release_in_provider.clone();
                    return Box::pin(async move {
                        entered.open();
                        release.wait().await;
                        Ok(text_response("root turn done"))
                    });
                }
                Box::pin(async move { Ok(text_response("child ok")) })
            },
        );
        let provider = FakeProvider::new("pin-provider", responder);
        let provider_for_setup = provider.clone();
        let harness = Harness::start(&root_cfg, move |root, providers, _tools| {
            root.register_service::<dyn SourcedConfigReader>(dyn_reader)
                .expect("register sourced config reader");
            providers.declare_provider(as_provider(provider_for_setup));
        })
        .await;

        let session_id = harness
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
            .expect("create session")
            .outcome
            .meta
            .session_id;

        let controller = harness.controller.clone();
        let turn_session = session_id.clone();
        let t1_task = tokio::spawn(async move {
            controller
                .submit_turn_and_wait(
                    common::operation_context(),
                    &turn_session,
                    TurnId::new("w09-pin-turn"),
                    "turn one".to_string(),
                    Vec::new(),
                    "test".to_string(),
                    None,
                )
                .await
                .expect("t1 result")
                .outcome
                .turn
        });
        turn_entered.wait().await;

        let turn1_scope = provider.scope(0);
        assert!(Arc::ptr_eq(&turn1_scope.config(), &snap_v1));

        // Publish v2 mid-turn on the lease only; turn 1 and its descendants must keep v1.
        reader.source().publish(sourced_read(&dir, Arc::clone(&snap_v2)));
        let forked = turn1_scope.fork_pinned();
        assert!(Arc::ptr_eq(&forked.config(), &snap_v1));
        let supervised = turn1_scope
            .fork_supervised(&harness.root)
            .expect("supervised fork under root ancestor");
        assert!(Arc::ptr_eq(&supervised.config(), &snap_v1));

        let child = harness
            .spawner
            .run_subagent(
                &turn1_scope,
                None,
                subagent_spec("child", "child task", ContextMode::Isolated),
            )
            .await
            .expect("nested subagent run");
        assert_eq!(child.status, TurnCompletionStatus::Completed);
        let scopes = provider.scopes();
        assert!(scopes.len() >= 2, "expected nested child LLM request");
        for scope in &scopes {
            assert!(
                Arc::ptr_eq(&scope.config(), &snap_v1),
                "child/descendant LLM scope must inherit the turn's pinned v1 snapshot Arc"
            );
        }

        turn_release.open();
        let done = t1_task.await.expect("t1 join");
        assert_eq!(done.status, TurnCompletionStatus::Completed);
        harness.stop().await;
    })
    .await;
}
