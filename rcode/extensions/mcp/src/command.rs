//! `/mcp` `SharedCommand` (`MCP-API-06`, `MCP-ACC-10`, `MCP-EXC-06`).

#[path = "persistence.rs"]
pub(crate) mod persistence;

use persistence::Persistence;

use crate::config::McpServerId;
use crate::server::McpSupervisor;
use crate::state::{
    classify_record, enable_value, live_session_cwd, DataStoreRecordState, McpCommandTarget,
    McpShared,
};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandAlternative,
    CommandCandidateSource, CommandContext, CommandGrammar, CommandInputSource, CommandInvocation,
    CommandKind, CommandOutput, CommandSpec, DataExpectation, DataMutationOutcome,
    OperationContext, SegmentedCandidate, SessionController, SessionMeta, SharedCommand,
};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

const COMMAND_NAME: &str = "/mcp";
const SERVER_CANDIDATE_KEY: &str = "mcp.servers";

/// Completion resolves the target workspace directory from the completion child Scope's trusted
/// `CommandContext` (`PROTO-API-08`, `MCP-API-06`), falling back to inherited `SESSION_META`
/// when called directly on a session Scope.
fn completion_session_cwd(scope: &Scope) -> Option<PathBuf> {
    let controller = scope.service::<dyn SessionController>()?;
    if let Some(session_id) = scope
        .service::<CommandContext>()
        .and_then(|ctx| ctx.session_id.clone())
    {
        return controller
            .live_status_paths(&session_id)
            .and_then(|paths| paths.directory);
    }
    let meta: SessionMeta = scope.get_inherited(&keys::SESSION_META).ok().flatten()?;
    let paths = controller.live_status_paths(&meta.session_id)?;
    if paths.directory != meta.directory {
        return None;
    }
    paths.directory
}

fn output(content: impl Into<String>, is_error: bool) -> CommandOutput {
    CommandOutput {
        content: content.into(),
        is_error,
        extra: Map::new(),
        presentation: None,
    }
}

fn literal_arg(name: &str, value: &str, description: &str) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind: CommandArgKind::Literal { value: value.to_string(), description: description.to_string() },
        cardinality: CommandArgCardinality::Required,
        candidate_source: None,
        raw_syntax: None,
    }
}

fn token_arg(name: &str) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind: CommandArgKind::Token,
        cardinality: CommandArgCardinality::Required,
        candidate_source: Some(CommandCandidateSource::Context {
            key: SERVER_CANDIDATE_KEY.to_string(),
        }),
        raw_syntax: None,
    }
}

fn spec() -> CommandSpec {
    CommandSpec {
        name: COMMAND_NAME.to_string(),
        aliases: Vec::new(),
        summary: "enable or disable an MCP server in local DataStore".to_string(),
        grammar: CommandGrammar {
            alternatives: vec![
                CommandAlternative {
                    arguments: vec![
                        literal_arg("action", "enable", "enable an MCP server after local DataStore opt-in"),
                        token_arg("id"),
                    ],
                    options: Vec::new(),
                    input_policy: None,
                },
                CommandAlternative {
                    arguments: vec![
                        literal_arg("action", "disable", "disable an MCP server and remove its local opt-in"),
                        token_arg("id"),
                    ],
                    options: Vec::new(),
                    input_policy: None,
                },
            ],
        },
        input_policy: Default::default(),
    }
}

pub struct McpCommand {
    spec: CommandSpec,
    shared: std::sync::Arc<McpShared>,
    supervisor: std::sync::Arc<McpSupervisor>,
}

impl McpCommand {
    pub fn new(shared: std::sync::Arc<McpShared>, supervisor: std::sync::Arc<McpSupervisor>) -> Self {
        Self { spec: spec(), shared, supervisor }
    }

    fn command_timeout_ms(&self, target: &McpCommandTarget) -> u64 {
        let configured = self.shared.command_timeout_ms(target);
        if configured == 0 { 120_000 } else { configured.max(50) }
    }
}

fn candidate(id: &str) -> SegmentedCandidate {
    SegmentedCandidate {
        value: id.to_string(),
        boundaries: Vec::new(),
        label: id.to_string(),
        description: "MCP server".to_string(),
    }
}

enum EnableVerdict {
    Confirmed,
    NotConfirmed,
    Superseded,
}

fn record_is_desired(value: &Value, digest: &str) -> bool {
    matches!(classify_record(value, digest), DataStoreRecordState::Enabled(_))
}

async fn read_desired(store: &Persistence, key: &str, digest: &str) -> Option<bool> {
    match store.get(key).await {
        Ok(Some(entry)) => Some(record_is_desired(&entry.value, digest)),
        Ok(None) => Some(false),
        Err(_) => None,
    }
}

async fn enable_cas(store: &Persistence, key: &str, digest: &str) -> EnableVerdict {
    let desired = enable_value(digest);
    let prior = match store.get(key).await {
        Ok(entry) => entry,
        Err(_) => return EnableVerdict::NotConfirmed,
    };
    let expectation = match prior {
        Some(entry) => DataExpectation::Revision(entry.revision),
        None => DataExpectation::Absent,
    };
    let result = store.set(key, expectation, desired.clone()).await;
    match result {
        Ok(DataMutationOutcome::Applied(_)) => EnableVerdict::Confirmed,
        Ok(DataMutationOutcome::Unchanged) => {
            match read_desired(store, key, digest).await {
                Some(true) => EnableVerdict::Confirmed,
                _ => EnableVerdict::NotConfirmed,
            }
        }
        Ok(DataMutationOutcome::Conflict { .. }) => {
            // Exactly one re-read; equal desired value confirms, otherwise error without success.
            match read_desired(store, key, digest).await {
                Some(true) => EnableVerdict::Confirmed,
                _ => EnableVerdict::NotConfirmed,
            }
        }
        Ok(DataMutationOutcome::CommittedDurabilityFailure { .. }) | Err(_) => EnableVerdict::NotConfirmed,
    }
}

async fn disable_remove(store: &Persistence, key: &str) -> bool {
    match store.remove(key, DataExpectation::Any).await {
        Ok(DataMutationOutcome::Applied(_) | DataMutationOutcome::Unchanged) => true,
        Ok(DataMutationOutcome::Conflict { .. } | DataMutationOutcome::CommittedDurabilityFailure { .. }) | Err(_) => false,
    }
}

// Spec: MCP-API-06, MCP-EXC-06
#[async_trait]
impl SharedCommand for McpCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Action
    }

    fn completion_sources(&self, scope: &Scope) -> Vec<CommandInputSource> {
        let mut ids: BTreeSet<String> = self
            .shared
            .config_snapshot()
            .1
            .servers
            .keys()
            .map(|id| id.as_str().to_string())
            .collect();
        if let Some(cwd) = completion_session_cwd(scope) {
            for id in self.shared.workspace_command_server_ids(&cwd) {
                ids.insert(id);
            }
        }
        let candidates = ids.into_iter().map(|id| candidate(&id)).collect();
        vec![CommandInputSource {
            key: SERVER_CANDIDATE_KEY,
            candidates,
            list_separator: None,
        }]
    }

    async fn execute(
        &self,
        scope: &Scope,
        _operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        if self.shared.command_sealed() {
            return Err(CoreError::Cancelled);
        }
        if invocation.command_name != COMMAND_NAME {
            return Ok(output("MCP command name is invalid.", true));
        }
        let action = invocation.arguments.iter().find(|arg| arg.name == "action").map(|arg| arg.value.as_str());
        let raw_id = invocation.arguments.iter().find(|arg| arg.name == "id").map(|arg| arg.value.as_str());
        let Some(raw_id) = raw_id else {
            return Ok(output("MCP server id is required and must be a valid server identifier.", true));
        };
        let server_id: McpServerId = match McpServerId::parse(raw_id) {
            Ok(id) => id,
            Err(()) => {
                return Ok(output("Invalid MCP server id; expected [a-z0-9][a-z0-9_-]* of 1 to 64 bytes. No write performed.", true));
            }
        };
        let id_str = server_id.as_str();

        match action {
            Some("enable") => {
                if self.shared.is_stop_ingress() {
                    return Ok(output(
                        format!("MCP server {id_str} enable is not confirmed: ingress is stopping and enable writes are halted."),
                        true,
                    ));
                }
                // Global literal IDs (including literal `ws-...` globals) always win first.
                let target = if let Some(global) = self.shared.command_global_target(id_str) {
                    global
                } else if id_str.starts_with("ws-") {
                    let Some(cwd) = live_session_cwd(scope, ctx.session_id.as_ref()).await else {
                        return Ok(output(
                            format!("MCP server {id_str} enable is not confirmed: session does not select a live workspace and no write was made."),
                            true,
                        ));
                    };
                    let Some(project) = self.shared.command_workspace_target(&cwd, id_str) else {
                        return Ok(output(format!("Unknown MCP server {id_str}; enable is not confirmed and no write was made."), true));
                    };
                    project
                } else {
                    return Ok(output(format!("Unknown MCP server {id_str}; enable is not confirmed and no write was made."), true));
                };
                let Some(digest) = self.shared.command_identity_digest(&target) else {
                    return Ok(output(format!("MCP server {id_str} enable is not confirmed: server configuration is unavailable."), true));
                };
                if !self.shared.command_enable_allowed(&target) {
                    return Ok(output(format!("Unknown MCP server {id_str}; enable is not confirmed and no write was made."), true));
                }
                let timeout_ms = self.command_timeout_ms(&target);
                let epoch = self.shared.command_fence_epoch(&target);
                let sequence = self.shared.command_operation_sequence(&target);
                let shared = std::sync::Arc::clone(&self.shared);
                let digest_for_task = digest.clone();
                let target_for_task = target;
                let (verdict, memory_applied) = tokio::time::timeout(
                    Duration::from_millis(timeout_ms),
                    async move {
                        let _operation = sequence.lock().await;
                        if shared.is_stop_ingress()
                            || shared.command_fence_epoch(&target_for_task) != epoch
                            || !shared.command_enable_allowed(&target_for_task)
                            || shared.command_identity_digest(&target_for_task).as_deref()
                                != Some(digest_for_task.as_str())
                        {
                            return (EnableVerdict::Superseded, false);
                        }
                        let Ok(Some(store)) = Persistence::resolve(
                            scope,
                            target_for_task.canonical_cwd.as_deref(),
                            true,
                        ).await else {
                            return (EnableVerdict::NotConfirmed, false);
                        };
                        if shared.is_stop_ingress()
                            || shared.command_fence_epoch(&target_for_task) != epoch
                            || !shared.command_enable_allowed(&target_for_task)
                            || shared.command_identity_digest(&target_for_task).as_deref()
                                != Some(digest_for_task.as_str())
                        {
                            return (EnableVerdict::Superseded, false);
                        }
                        let verdict = enable_cas(
                            &store,
                            &target_for_task.data_key,
                            &digest_for_task,
                        )
                        .await;
                        if matches!(verdict, EnableVerdict::Confirmed) {
                            // Confirm inside the same per-server sequence as the DataStore CAS.
                            let applied = shared.confirm_command_enable_digest_if_current(
                                &target_for_task,
                                &digest_for_task,
                                epoch,
                            );
                            return (verdict, applied);
                        }
                        (verdict, false)
                    },
                )
                .await
                .unwrap_or((EnableVerdict::NotConfirmed, false));

                match verdict {
                    EnableVerdict::Confirmed => {
                        if !memory_applied {
                            // Superseded confirmed write leaves the newer fence untouched.
                            self.supervisor.wake_reconcile();
                        }
                        Ok(output(
                            format!("MCP server {id_str} enabled in local DataStore; connection proceeds asynchronously."),
                            false,
                        ))
                    }
                    EnableVerdict::Superseded => {
                        self.supervisor.wake_reconcile();
                        Ok(output(
                            format!("MCP server {id_str} enable is not confirmed: superseded by a newer disable, identity change, or shutdown."),
                            true,
                        ))
                    }
                    EnableVerdict::NotConfirmed => {
                        self.supervisor.wake_reconcile();
                        Ok(output(
                            format!("MCP server {id_str} enable is not confirmed (durability or commit outcome is unknown or rejected); local memory was not enabled from this write."),
                            true,
                        ))
                    }
                }
            }
            Some("disable") => {
                let target = if let Some(global) = self.shared.command_global_target(id_str) {
                    global
                } else if id_str.starts_with("ws-") {
                    // Project targeting is impossible without a currently live session selector.
                    let Some(cwd) = live_session_cwd(scope, ctx.session_id.as_ref()).await else {
                        return Ok(output(
                            format!("MCP server {id_str} disable failed: session does not select a live workspace; nothing was fenced or removed."),
                            true,
                        ));
                    };
                    match self.shared.command_workspace_disable_target(&cwd, id_str) {
                        Some(project) => project,
                        None => {
                            return Ok(output(
                                format!("MCP server {id_str} is not a valid project server id; nothing was fenced or removed."),
                                true,
                            ));
                        }
                    }
                } else {
                    McpCommandTarget {
                        data_key: id_str.to_string(),
                        server_id: id_str.to_string(),
                        canonical_cwd: None,
                    }
                };
                // Local fence, cancel, and unpublish happen synchronously FIRST before DataStore remove.
                if let Some(cwd) = target.canonical_cwd.as_deref() {
                    self.supervisor.local_disable_workspace_first(cwd, &target.server_id);
                } else {
                    self.supervisor.local_disable_first(&target.server_id);
                }
                let timeout_ms = self.command_timeout_ms(&target);
                let sequence = self.shared.command_operation_sequence(&target);
                let key = target.data_key.clone();
                let removed = tokio::time::timeout(Duration::from_millis(timeout_ms), async move {
                    let _operation = sequence.lock().await;
                    match Persistence::resolve(scope, target.canonical_cwd.as_deref(), false).await {
                        Ok(Some(store)) => disable_remove(&store, &key).await,
                        Ok(None) => true,
                        Err(_) => false,
                    }
                })
                .await
                .unwrap_or(false);
                self.supervisor.wake_reconcile();
                if removed {
                    Ok(output(format!("MCP server {id_str} is disabled locally and removed from local DataStore."), false))
                } else {
                    Ok(output(
                        format!("MCP server {id_str} stays locally off, but persistent disable is not confirmed; restart may re-enable if removal did not commit."),
                        true,
                    ))
                }
            }
            _ => Ok(output("MCP action must be enable or disable for a valid server id.", true)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{parse_mcp_config, McpConfig};
    use crate::discovery::Discovery;
    use crate::state::{enable_namespace, enable_value, workspace_storage_fixture::TestWorkspaceStorage};
    use rcode_core::{ConfigDocument, ConfigResolutionContext, ConfigSnapshot};
    use rcode_config_contract::{
        ConfigScope, ConfigSourceLayer, Disclosure, SourcedConfigRead, SourcedConfigReadInput,
        WorkspaceProjectionSource, WorkspaceProjectionSubscription, WorkspaceRevisionFuture,
    };
    use rcode_workspace_trust_contract::{
        WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
        PERMISSION_CONFIG_SHARED_MCP,
    };
    use rcode_protocol::{
        complete_input_with_segments, CommandArgument, CommandByteSpan, CommandCompletionContext,
        DataApplied, DataCommit, DataEntry, DataNamespace, DataScope, DataStore, DeferredToolSet, ImageInput,
        OperationResult, SessionCloseOutcome, SessionController, SessionCreateResult, SessionDataAccess,
        SessionDataCapability, SessionDeleteOutcome, SessionId, SessionMeta, SessionModelPatch,
        StatusPaths, StoreModelPatchOutcome, ToolRegistry, TurnAdmissionObserver, TurnCancelOutcome,
        TurnId, TurnSubmitResult, WorkspaceNamespaces, WorkspaceStorage,
    };
    use std::collections::{BTreeMap, HashMap};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    #[derive(Default)]
    struct MockStore {
        entries: Mutex<HashMap<String, (Value, u64)>>,
        set_durability_failure: AtomicBool,
        remove_durability_failure: AtomicBool,
        block_set: AtomicBool,
        set_started: tokio::sync::Notify,
        release_set: tokio::sync::Notify,
    }

    impl MockStore {
        fn new() -> Self {
            Self::default()
        }

        fn has_key(&self, key: &str) -> bool {
            self.entries.lock().unwrap().contains_key(key)
        }
    }

    fn out_err() -> CoreError {
        CoreError::External { extension: "mock".to_string(), message: "unused".to_string() }
    }

    #[async_trait]
    impl DataStore for MockStore {
        fn data_root(&self) -> CoreResult<rcode_protocol::DataRoot> {
            rcode_protocol::DataRoot::new(PathBuf::from("/tmp/rcode-mcp-test-root"))
        }

        async fn extension_dir(&self, _scope: DataScope, _extension: &str) -> CoreResult<PathBuf> {
            Err(out_err())
        }

        async fn get(&self, _scope: DataScope, _namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>> {
            Ok(self.entries.lock().unwrap().get(key).map(|(value, revision)| DataEntry {
                value: value.clone(),
                revision: *revision,
            }))
        }

        async fn contains(&self, _scope: DataScope, _namespace: &DataNamespace, key: &str) -> CoreResult<bool> {
            Ok(self.entries.lock().unwrap().contains_key(key))
        }

        async fn keys(&self, _scope: DataScope, _namespace: &DataNamespace) -> CoreResult<Vec<String>> {
            Ok(self.entries.lock().unwrap().keys().cloned().collect())
        }

        async fn set(
            &self,
            _scope: DataScope,
            _namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
            value: Value,
        ) -> CoreResult<DataMutationOutcome> {
            if self.block_set.load(Ordering::SeqCst) {
                self.set_started.notify_one();
                self.release_set.notified().await;
            }
            let mut entries = self.entries.lock().unwrap();
            let prior = entries.get(key).cloned();
            match expectation {
                DataExpectation::Absent if prior.is_some() => {
                    let (value, revision) = prior.unwrap();
                    return Ok(DataMutationOutcome::Conflict {
                        current: Some(DataEntry { value, revision }),
                    });
                }
                DataExpectation::Revision(expected) if prior.as_ref().map(|(_, rev)| *rev) != Some(expected) => {
                    return Ok(DataMutationOutcome::Conflict {
                        current: prior.map(|(value, revision)| DataEntry { value, revision }),
                    });
                }
                _ => {}
            }
            if self.set_durability_failure.load(Ordering::SeqCst) {
                let revision = prior.as_ref().map(|(_, rev)| rev + 1).unwrap_or(1);
                return Ok(DataMutationOutcome::CommittedDurabilityFailure {
                    commit: DataCommit { applied: DataApplied::Set(DataEntry { value, revision }) },
                    source: out_err(),
                });
            }
            if prior.as_ref().is_some_and(|(existing, _)| existing == &value) {
                return Ok(DataMutationOutcome::Unchanged);
            }
            let revision = prior.as_ref().map(|(_, rev)| rev + 1).unwrap_or(1);
            entries.insert(key.to_string(), (value.clone(), revision));
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(DataEntry { value, revision }),
            }))
        }

        async fn remove(
            &self,
            _scope: DataScope,
            _namespace: &DataNamespace,
            key: &str,
            _expectation: DataExpectation,
        ) -> CoreResult<DataMutationOutcome> {
            if self.remove_durability_failure.load(Ordering::SeqCst) {
                return Ok(DataMutationOutcome::CommittedDurabilityFailure {
                    commit: DataCommit { applied: DataApplied::Removed },
                    source: out_err(),
                });
            }
            let removed = self.entries.lock().unwrap().remove(key).is_some();
            if removed {
                Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed }))
            } else {
                Ok(DataMutationOutcome::Unchanged)
            }
        }

        async fn clear(&self, _scope: DataScope, _namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
            let removed = self.entries.lock().unwrap().len();
            self.entries.lock().unwrap().clear();
            Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Cleared { removed } }))
        }

        fn current_session_data(&self, _scope: &Scope) -> CoreResult<std::sync::Arc<dyn SessionDataCapability>> {
            Err(out_err())
        }

        async fn open_session_data(&self, _scope: &Scope, _session_id: &SessionId) -> CoreResult<Box<dyn SessionDataAccess>> {
            Err(out_err())
        }
    }

    struct TestSessions {
        live: std::sync::Mutex<Vec<SessionMeta>>,
        scope_id: rcode_core::ScopeId,
    }

    fn unsupported() -> CoreError {
        out_err()
    }

    #[async_trait]
    impl SessionController for TestSessions {
        async fn create_session(
            &self,
            _operation: OperationContext,
            _title: Option<String>,
            _tags: Vec<String>,
            _metadata: BTreeMap<String, String>,
            _directory: Option<PathBuf>,
            _role: Option<String>,
        ) -> CoreResult<OperationResult<SessionCreateResult>> {
            Err(unsupported())
        }

        async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
            Ok(self.live.lock().unwrap().clone())
        }

        async fn attach_session(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<OperationResult<SessionMeta>> {
            Err(unsupported())
        }

        async fn close_session(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _reason: String,
        ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
            Err(unsupported())
        }

        async fn delete_session_confirmed(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
        ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
            Err(unsupported())
        }

        async fn update_session_metadata(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _metadata: BTreeMap<String, Option<String>>,
        ) -> CoreResult<OperationResult<SessionMeta>> {
            Err(unsupported())
        }

        async fn patch_session_model(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _patch: SessionModelPatch,
        ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
            Err(unsupported())
        }

        async fn cancel_turn(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _turn_id: Option<&TurnId>,
        ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
            Err(unsupported())
        }

        async fn submit_turn_and_wait(
            &self,
            _operation: OperationContext,
            _session_id: &SessionId,
            _turn_id: TurnId,
            _input: String,
            _images: Vec<ImageInput>,
            _source_frontend: String,
            _admission: Option<std::sync::Arc<dyn TurnAdmissionObserver>>,
        ) -> CoreResult<OperationResult<TurnSubmitResult>> {
            Err(unsupported())
        }

        fn live_status_paths(&self, id: &SessionId) -> Option<StatusPaths> {
            let live = self.live.lock().unwrap();
            let meta = live.iter().find(|meta| &meta.session_id == id)?;
            Some(StatusPaths {
                scope_id: self.scope_id,
                directory: meta.directory.clone(),
                workspace_root: None,
                base_directory: None,
            })
        }
    }

    impl TestSessions {
        fn with_scope_id(scope_id: rcode_core::ScopeId) -> Self {
            Self { live: std::sync::Mutex::new(Vec::new()), scope_id }
        }

        fn add(&self, id: &str, directory: Option<PathBuf>) -> SessionMeta {
            let meta = SessionMeta {
                session_id: SessionId::new(id),
                title: None,
                directory,
                created_at_ms: 1,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: Map::new(),
            };
            self.live.lock().unwrap().push(meta.clone());
            meta
        }
    }

    struct Harness {
        scope: Scope,
        shared: std::sync::Arc<McpShared>,
        command: std::sync::Arc<McpCommand>,
        store: std::sync::Arc<MockStore>,
        workspaces: std::sync::Arc<TestWorkspaceStorage>,
        sessions: std::sync::Arc<TestSessions>,
    }

    fn harness() -> Harness {
        harness_with_store(std::sync::Arc::new(MockStore::new()))
    }

    fn harness_with_store(store: std::sync::Arc<MockStore>) -> Harness {
        let document: ConfigDocument = serde_json::json!({
            "mcp": {"servers": {"srv": {"transport": "stdio", "command": "srv-bin"}}}
        })
        .as_object()
        .unwrap()
        .clone();
        let config: McpConfig = parse_mcp_config(&document, &ConfigResolutionContext::new(None), None).unwrap();
        let scope = Scope::new_root(document);
        scope
            .register_service::<dyn DataStore>(store.clone())
            .unwrap();
        let workspaces = std::sync::Arc::new(TestWorkspaceStorage::default());
        scope.register_service::<dyn WorkspaceStorage>(workspaces.clone()).unwrap();
        let sessions = std::sync::Arc::new(TestSessions::with_scope_id(scope.id()));
        scope
            .register_service::<dyn SessionController>(sessions.clone())
            .unwrap();
        let shared = std::sync::Arc::new(McpShared::new(config, 1));
        let discovery = Discovery::new(
            std::sync::Arc::clone(&shared),
            DeferredToolSet::new(),
            std::sync::Arc::new(ToolRegistry::new()),
            scope.clone(),
        );
        let supervisor = crate::server::McpSupervisor::new(std::sync::Arc::clone(&shared), discovery);
        let command = std::sync::Arc::new(McpCommand::new(std::sync::Arc::clone(&shared), supervisor));
        Harness { scope, shared, command, store, workspaces, sessions }
    }

    async fn workspace(h: &Harness, cwd: &std::path::Path) -> std::sync::Arc<dyn WorkspaceNamespaces> {
        let entry = h.workspaces.ensure(cwd).await.unwrap();
        h.workspaces.workspace_namespaces(&entry).unwrap()
    }

    fn invocation(action: &str, id: &str) -> CommandInvocation {
        let arg = |name: &str, value: &str| CommandArgument {
            name: name.to_string(),
            value: value.to_string(),
            raw_span: CommandByteSpan { start: 0, end: 0 },
        };
        CommandInvocation {
            command_name: "/mcp".to_string(),
            arguments: vec![arg("action", action), arg("id", id)],
            options: Vec::new(),
        }
    }

    fn store_of(scope: &Scope) -> std::sync::Arc<dyn DataStore> {
        scope.service::<dyn DataStore>().unwrap()
    }

    #[tokio::test]
    async fn invalid_and_unknown_ids_do_not_write() {
        let h = harness();
        let ctx = CommandContext::default();
        let invalid = h
            .command
            .execute(&h.scope, None, &ctx, &invocation("enable", "BAD ID"))
            .await
            .unwrap();
        assert!(invalid.is_error);
        assert!(!invalid.content.contains("BAD ID"));
        let unknown = h
            .command
            .execute(&h.scope, None, &ctx, &invocation("enable", "missing"))
            .await
            .unwrap();
        assert!(unknown.is_error);
        let store = store_of(&h.scope);
        assert!(store.get(DataScope::Local, &enable_namespace(), "missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn enable_then_disable_round_trip_confirms() {
        let h = harness();
        let ctx = CommandContext::default();
        let enabled = h
            .command
            .execute(&h.scope, None, &ctx, &invocation("enable", "srv"))
            .await
            .unwrap();
        assert!(!enabled.is_error, "{}", enabled.content);
        assert!(h.shared.is_server_enabled("srv"));
        let store = store_of(&h.scope);
        let digest = h.shared.server_identity_digest("srv").unwrap();
        let entry = store.get(DataScope::Local, &enable_namespace(), "srv").await.unwrap().unwrap();
        assert_eq!(entry.value, enable_value(&digest));
        let disabled = h
            .command
            .execute(&h.scope, None, &ctx, &invocation("disable", "srv"))
            .await
            .unwrap();
        assert!(!disabled.is_error, "{}", disabled.content);
        assert!(!h.shared.is_server_enabled("srv"));
        assert!(store.get(DataScope::Local, &enable_namespace(), "srv").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn unconfirmed_writes_never_enable_memory_and_warn_on_disable() {
        let ctx = CommandContext::default();
        // Force durability failure on a mock store without touching any real DataStore.
        let document: ConfigDocument = serde_json::json!({
            "mcp": {"servers": {"srv": {"transport": "stdio", "command": "srv-bin"}}}
        })
        .as_object()
        .unwrap()
        .clone();
        let config = parse_mcp_config(&document, &ConfigResolutionContext::new(None), None).unwrap();
        let scope = Scope::new_root(document);
        let mock = std::sync::Arc::new(MockStore::new());
        mock.set_durability_failure.store(true, Ordering::SeqCst);
        scope.register_service::<dyn DataStore>(mock.clone()).unwrap();
        let shared = std::sync::Arc::new(McpShared::new(config, 1));
        let discovery = Discovery::new(
            std::sync::Arc::clone(&shared),
            DeferredToolSet::new(),
            std::sync::Arc::new(ToolRegistry::new()),
            scope.clone(),
        );
        let supervisor = crate::server::McpSupervisor::new(std::sync::Arc::clone(&shared), discovery);
        let command = McpCommand::new(std::sync::Arc::clone(&shared), supervisor);
        let unconfirmed = command
            .execute(&scope, None, &ctx, &invocation("enable", "srv"))
            .await
            .unwrap();
        assert!(unconfirmed.is_error);
        assert!(unconfirmed.content.contains("not confirmed"));
        assert!(!shared.is_server_enabled("srv"));
        assert!(!mock.has_key("srv"));

        // Successful enable then durability-failed disable: stays locally off + not-confirmed warning.
        mock.set_durability_failure.store(false, Ordering::SeqCst);
        let enabled = command
            .execute(&scope, None, &ctx, &invocation("enable", "srv"))
            .await
            .unwrap();
        assert!(!enabled.is_error);
        assert!(shared.is_server_enabled("srv"));
        mock.remove_durability_failure.store(true, Ordering::SeqCst);
        let warned = command
            .execute(&scope, None, &ctx, &invocation("disable", "srv"))
            .await
            .unwrap();
        assert!(warned.is_error);
        assert!(warned.content.contains("not confirmed"));
        assert!(!shared.is_server_enabled("srv"));
        let epoch = shared.server_fence_epoch("srv");
        let digest = shared.server_identity_digest("srv").unwrap();
        assert!(shared.apply_verified_datastore_state("srv", DataStoreRecordState::Enabled(&digest), epoch));
        assert!(shared.apply_verified_datastore_state("srv", DataStoreRecordState::Absent, epoch));
        assert!(!shared.is_server_enabled("srv"), "failed disable stays off against passive rereads");
    }

    #[tokio::test]
    async fn in_flight_enable_cannot_reenable_after_disable_fence() {
        let store = std::sync::Arc::new(MockStore::new());
        store.block_set.store(true, Ordering::SeqCst);
        let h = harness_with_store(store.clone());
        let initial_epoch = h.shared.server_fence_epoch("srv");

        let enable = tokio::spawn({
            let scope = h.scope.clone();
            let command = std::sync::Arc::clone(&h.command);
            async move {
                command.execute(&scope, None, &CommandContext::default(), &invocation("enable", "srv")).await.unwrap()
            }
        });
        store.set_started.notified().await;

        let disable = tokio::spawn({
            let scope = h.scope.clone();
            let command = std::sync::Arc::clone(&h.command);
            async move {
                command.execute(&scope, None, &CommandContext::default(), &invocation("disable", "srv")).await.unwrap()
            }
        });
        for _ in 0..100 {
            if h.shared.server_fence_epoch("srv") != initial_epoch {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_ne!(h.shared.server_fence_epoch("srv"), initial_epoch, "disable fence ran while enable CAS was in flight");
        assert!(!h.shared.is_server_enabled("srv"));
        store.release_set.notify_one();

        let enable_out = enable.await.unwrap();
        let disable_out = disable.await.unwrap();
        assert!(!enable_out.is_error, "{}", enable_out.content);
        assert!(!disable_out.is_error, "{}", disable_out.content);
        assert!(!h.shared.is_server_enabled("srv"));
        assert!(!store.has_key("srv"));
    }

    #[tokio::test]
    async fn in_flight_enable_cannot_cross_identity_reset() {
        let store = std::sync::Arc::new(MockStore::new());
        store.block_set.store(true, Ordering::SeqCst);
        let h = harness_with_store(store);
        let initial_epoch = h.shared.server_fence_epoch("srv");

        let enable = tokio::spawn({
            let scope = h.scope.clone();
            let command = std::sync::Arc::clone(&h.command);
            async move {
                command.execute(&scope, None, &CommandContext::default(), &invocation("enable", "srv")).await.unwrap()
            }
        });
        h.store.set_started.notified().await;
        let reset_config = parse_mcp_config(
            &serde_json::json!({"mcp": {"servers": {"srv": {"transport": "stdio", "command": "other-bin"}}}})
                .as_object()
                .unwrap()
                .clone(),
            &ConfigResolutionContext::new(None),
            None,
        )
        .unwrap();
        assert!(h.shared.apply_config(reset_config));
        assert_ne!(h.shared.server_fence_epoch("srv"), initial_epoch);
        h.store.release_set.notify_one();

        enable.await.unwrap();
        assert!(!h.shared.is_server_enabled("srv"));
        assert_eq!(h.shared.server_fence_epoch("srv"), initial_epoch.wrapping_add(1));
    }

    #[tokio::test]
    async fn stop_ingress_and_sealed_command_refuse_enable_writes() {
        let h = harness();
        let ctx = CommandContext::default();
        h.shared.set_stop_ingress();
        let refused = h
            .command
            .execute(&h.scope, None, &ctx, &invocation("enable", "srv"))
            .await
            .unwrap();
        assert!(refused.is_error);
        assert!(refused.content.contains("not confirmed"));
        assert!(!h.shared.is_server_enabled("srv"));
        assert!(!store_of(&h.scope).contains(DataScope::Local, &enable_namespace(), "srv").await.unwrap());

        h.shared.seal_observers();
        let sealed = h
            .command
            .execute(&h.scope, None, &ctx, &invocation("disable", "srv"))
            .await;
        assert!(matches!(sealed, Err(CoreError::Cancelled)));
    }

    fn ctx_for(id: &str) -> CommandContext {
        CommandContext {
            session_id: Some(SessionId::new(id)),
            extra: Map::from_iter([("cwd".to_string(), Value::String("/forged".into()))]),
        }
    }

    #[tokio::test]
    async fn w08_project_target_requires_live_session_and_ignores_extra() {
        let h = harness();
        // Absent session_id: ws- project enable/disable are errors with zero DataStore writes.
        let ctx = CommandContext::default();
        for action in ["enable", "disable"] {
            let out = h.command.execute(&h.scope, None, &ctx, &invocation(action, "ws-srv")).await.unwrap();
            assert!(out.is_error, "{action} without session must fail");
        }
        // Non-live session_id (and forged extra fields) never prove workspace membership.
        let forged = ctx_for("stored-but-closed");
        for action in ["enable", "disable"] {
            let out = h.command.execute(&h.scope, None, &forged, &invocation(action, "ws-srv")).await.unwrap();
            assert!(out.is_error);
            assert!(!out.content.contains("/forged"));
        }
        assert!(h.store.entries.lock().unwrap().is_empty(), "no DataStore keys touched");

        // Even a live session cannot enable an unadmitted/ungranted project server.
        let cwd_a = PathBuf::from("/tmp/w08-cmd-ws-a");
        h.sessions.add("live-a", Some(cwd_a.clone()));
        let out = h.command.execute(&h.scope, None, &ctx_for("live-a"), &invocation("enable", "ws-srv")).await.unwrap();
        assert!(out.is_error);
        assert!(h.store.entries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn w08_project_disable_touches_only_selected_workspace_key() {
        let h = harness();
        let cwd_a = PathBuf::from("/tmp/w08-cmd-key-a");
        let cwd_b = PathBuf::from("/tmp/w08-cmd-key-b");
        h.sessions.add("live-a", Some(cwd_a.clone()));
        h.sessions.add("live-b", Some(cwd_b.clone()));
        let a = workspace(&h, &cwd_a).await;
        let b = workspace(&h, &cwd_b).await;
        a.set(&enable_namespace(), "srv", DataExpectation::Absent, enable_value("digest-a")).await.unwrap();
        b.set(&enable_namespace(), "srv", DataExpectation::Absent, enable_value("digest-b")).await.unwrap();
        let legacy = format!("ws.{}", "a".repeat(64));
        h.store.entries.lock().unwrap().insert(legacy.clone(), (enable_value("legacy"), 1));

        let out = h
            .command
            .execute(&h.scope, None, &ctx_for("live-a"), &invocation("disable", "ws-srv"))
            .await
            .unwrap();
        assert!(!out.is_error, "{}", out.content);
        assert!(out.content.contains("ws-srv"));
        assert!(!out.content.contains("/tmp/w08-cmd-key-a"), "receipts never leak cwd");
        assert!(!a.contains(&enable_namespace(), "srv").await.unwrap());
        assert!(b.contains(&enable_namespace(), "srv").await.unwrap());
        assert_eq!(h.store.entries.lock().unwrap().get(&legacy).unwrap(), &(enable_value("legacy"), 1));
    }

    #[tokio::test]
    async fn ws02_disable_missing_workspace_does_not_create_storage() {
        let h = harness();
        let cwd = PathBuf::from("/tmp/ws02-disable-missing");
        h.sessions.add("missing", Some(cwd.clone()));
        let out = h.command.execute(&h.scope, None, &ctx_for("missing"), &invocation("disable", "ws-srv")).await.unwrap();
        assert!(!out.is_error, "{}", out.content);
        assert!(h.workspaces.lookup(&cwd).await.unwrap().is_none());
    }

    #[test]
    fn w08_completion_sources_expose_globals_and_only_live_bound_session() {
        let h = harness();
        let root_sources = h.command.completion_sources(&h.scope);
        assert_eq!(root_sources.len(), 1);
        assert_eq!(root_sources[0].key, SERVER_CANDIDATE_KEY);
        assert!(root_sources[0].candidates.iter().any(|c| c.value == "srv"));

        // Grammar wires contextual source on id; pure completion engine offers global candidates.
        let sources = &root_sources[0];
        let completed = complete_input_with_segments(
            "/mcp enable ",
            "/mcp enable ".len(),
            std::slice::from_ref(h.command.spec()),
            &CommandCompletionContext::default(),
            SERVER_CANDIDATE_KEY,
            &sources.candidates,
            sources.list_separator,
        )
        .expect("completion result");
        assert!(completed.candidates.iter().any(|c| c.insert_text.contains("srv")));
        for alt in &h.command.spec().grammar.alternatives {
            let id_spec = alt.arguments.iter().find(|a| a.name == "id").unwrap();
            assert_eq!(
                id_spec.candidate_source,
                Some(CommandCandidateSource::Context { key: SERVER_CANDIDATE_KEY.to_string() })
            );
        }

        // Session scope whose session is live in A resolves A; once session closes it stops.
        let cwd_a = PathBuf::from("/tmp/w08-cmd-comp-a");
        let meta = h.sessions.add("comp-live", Some(cwd_a.clone()));
        let session_scope = h.scope.fork();
        session_scope.set_local(&keys::SESSION_META, meta);
        assert_eq!(completion_session_cwd(&session_scope), Some(cwd_a));
        h.sessions.live.lock().unwrap().clear();
        assert_eq!(completion_session_cwd(&session_scope), None, "closed session is not a live selector");
        let closed_sources = h.command.completion_sources(&session_scope);
        assert!(closed_sources[0].candidates.iter().any(|c| c.value == "srv"));
    }

    #[tokio::test]
    async fn w08_global_literal_ws_id_wins_without_session_and_leaves_project_key_alone() {
        let document: ConfigDocument = serde_json::json!({
            "mcp": {"servers": {"ws-g": {"transport": "stdio", "command": "global-ws-bin"}}}
        })
        .as_object()
        .unwrap()
        .clone();
        let config = parse_mcp_config(&document, &ConfigResolutionContext::new(None), None).unwrap();
        let scope = Scope::new_root(document);
        let store = std::sync::Arc::new(MockStore::new());
        scope.register_service::<dyn DataStore>(store.clone()).unwrap();
        let cwd = PathBuf::from("/tmp/w08-global-ws-cwd");
        let workspaces = std::sync::Arc::new(TestWorkspaceStorage::default());
        scope.register_service::<dyn WorkspaceStorage>(workspaces.clone()).unwrap();
        let entry = workspaces.ensure(&cwd).await.unwrap();
        let namespace = workspaces.workspace_namespaces(&entry).unwrap();
        namespace.set(&enable_namespace(), "g", DataExpectation::Absent, enable_value("proj-digest")).await.unwrap();
        let shared = std::sync::Arc::new(McpShared::new(config, 1));
        let discovery = Discovery::new(
            std::sync::Arc::clone(&shared),
            DeferredToolSet::new(),
            std::sync::Arc::new(ToolRegistry::new()),
            scope.clone(),
        );
        let supervisor = crate::server::McpSupervisor::new(std::sync::Arc::clone(&shared), discovery);
        let command = McpCommand::new(std::sync::Arc::clone(&shared), supervisor);
        let ctx = CommandContext::default();

        let enabled = command.execute(&scope, None, &ctx, &invocation("enable", "ws-g")).await.unwrap();
        assert!(!enabled.is_error, "{}", enabled.content);
        assert!(shared.is_server_enabled("ws-g"));
        assert!(store.entries.lock().unwrap().contains_key("ws-g"));

        let disabled = command.execute(&scope, None, &ctx, &invocation("disable", "ws-g")).await.unwrap();
        assert!(!disabled.is_error, "{}", disabled.content);
        assert!(!store.entries.lock().unwrap().contains_key("ws-g"));
        assert!(namespace.contains(&enable_namespace(), "g").await.unwrap(), "project key untouched by global ws-g");
    }

    struct TestProjectionSource {
        state: std::sync::Mutex<(u64, Option<std::sync::Arc<SourcedConfigRead>>)>,
    }

    impl WorkspaceProjectionSource for TestProjectionSource {
        fn read(&self) -> Option<std::sync::Arc<SourcedConfigRead>> {
            self.state.lock().unwrap().1.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<std::sync::Arc<SourcedConfigRead>>) {
            let guard = self.state.lock().unwrap();
            (guard.0, guard.1.clone())
        }

        fn current_revision(&self) -> u64 {
            self.state.lock().unwrap().0
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            Box::pin(std::future::pending())
        }

        fn release_lease(&self) {}
    }

    struct TestGate {
        generation: AtomicU64,
        permissions: std::sync::Mutex<BTreeSet<String>>,
    }

    impl WorkspaceTrustGate for TestGate {
        fn snapshot(&self, _w: &std::path::Path) -> WorkspaceTrustSnapshot {
            let generation = self.generation.load(Ordering::SeqCst);
            WorkspaceTrustSnapshot {
                generation,
                permission_version: generation,
                permissions: self.permissions.lock().unwrap().clone(),
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }
        }

        fn load<'a>(&'a self, w: &'a std::path::Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            let snap = self.snapshot(w);
            Box::pin(std::future::ready(Ok(snap)))
        }
    }

    struct ProjectSeed {
        layer: std::sync::Arc<ConfigSnapshot>,
        source: std::sync::Arc<TestProjectionSource>,
        gate: std::sync::Arc<TestGate>,
    }

    fn make_sourced_read(
        cwd: &std::path::Path,
        layer: &std::sync::Arc<ConfigSnapshot>,
        trust_generation: u64,
        global_fallback: bool,
    ) -> std::sync::Arc<SourcedConfigRead> {
        std::sync::Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace { canonical_cwd: cwd.to_path_buf() },
            snapshot: std::sync::Arc::clone(layer),
            global_layer: None,
            project_shared: Some(std::sync::Arc::clone(layer)),
            project_local: None,
            aggregate_source: Disclosure::Withheld,
            field_sources: Vec::new(),
            trust_generation: Some(trust_generation),
            global_fallback,
        }))
    }

    fn seed_project(
        shared: &McpShared,
        cwd: &std::path::Path,
        local_id: &str,
        command: &str,
    ) -> ProjectSeed {
        let effective = format!("ws-{local_id}");
        let doc: ConfigDocument = serde_json::from_str(&format!(
            r#"{{"mcp":{{"servers":{{"{effective}":{{"transport":"stdio","command":"{command}"}}}}}}}}"#
        ))
        .unwrap();
        let cfg = parse_mcp_config(&doc, &ConfigResolutionContext::new(None), None)
            .unwrap()
            .servers
            .into_values()
            .next()
            .unwrap();
        let raw_cwd = crate::config::project_server_raw_cwd(&doc, local_id).map(str::to_string);
        let layer = Scope::new_root(doc).config_store().current();
        let source = std::sync::Arc::new(TestProjectionSource {
            state: std::sync::Mutex::new((7, Some(make_sourced_read(cwd, &layer, 1, false)))),
        });
        let gate = std::sync::Arc::new(TestGate {
            generation: AtomicU64::new(1),
            permissions: std::sync::Mutex::new(BTreeSet::from([PERMISSION_CONFIG_SHARED_MCP.to_string()])),
        });
        let cursor = std::sync::Arc::new(std::sync::Mutex::new(
            WorkspaceProjectionSubscription::from_source(source.clone()),
        ));
        shared.set_trust_gate(Some(gate.clone()));
        shared.register_workspace_cursor(cwd, cursor);
        let pin = crate::state::WorkspaceToolPin {
            canonical_cwd: cwd.to_path_buf(),
            layer: ConfigSourceLayer::ProjectShared,
            pinned_revision: 7,
            pinned_layer: std::sync::Arc::clone(&layer),
            pinned_trust_generation: 1,
        };
        let digest = crate::bindings::project_identity_digest(&McpServerId::parse(local_id).unwrap(), &cfg, raw_cwd.as_deref());
        shared.apply_workspace_servers(
            cwd,
            BTreeMap::from([(
                effective,
                crate::state::WorkspaceServerEntry {
                    local_id: local_id.to_string(),
                    config: cfg,
                    identity_digest: digest,
                    pin,
                },
            )]),
        );
        ProjectSeed { layer, source, gate }
    }

    #[tokio::test]
    async fn ws02_reconcile_missing_workspace_is_passive_and_mismatch_keeps_record() {
        let h = harness();
        let cwd = PathBuf::from("/tmp/ws02-reconcile");
        let _seed = seed_project(&h.shared, &cwd, "shared", "bin");
        crate::server::reconcile_workspace_datastore_entry(&h.shared, &h.scope, &cwd, "ws-shared").await;
        assert!(h.workspaces.lookup(&cwd).await.unwrap().is_none());
        let namespace = workspace(&h, &cwd).await;
        namespace.set(&enable_namespace(), "shared", DataExpectation::Absent, enable_value("other-digest")).await.unwrap();
        crate::server::reconcile_workspace_datastore_entry(&h.shared, &h.scope, &cwd, "ws-shared").await;
        assert!(!h.shared.is_workspace_server_enabled(&cwd, "ws-shared"));
        let stored = namespace.get(&enable_namespace(), "shared").await.unwrap().unwrap();
        assert_eq!(stored.value, enable_value("other-digest"));
    }

    #[tokio::test]
    async fn w08_seeded_project_enable_cas_and_disable_are_workspace_isolated() {
        let h = harness();
        let cwd_a = PathBuf::from("/tmp/w08-seed-a");
        let cwd_b = PathBuf::from("/tmp/w08-seed-b");
        let meta_a = h.sessions.add("seed-a", Some(cwd_a.clone()));
        let meta_b = h.sessions.add("seed-b", Some(cwd_b.clone()));
        let _seed_a = seed_project(&h.shared, &cwd_a, "shared", "bin-a");
        let _seed_b = seed_project(&h.shared, &cwd_b, "shared", "bin-a");
        let _seed_b_only = seed_project(&h.shared, &cwd_b, "only_b", "bin-b");

        // Completions: live session A scope sees A's ws- ids and globals, never B-only ids or root leak.
        let scope_a = h.scope.fork();
        scope_a.set_local(&keys::SESSION_META, meta_a);
        let ids_a: Vec<String> = h
            .command
            .completion_sources(&scope_a)[0]
            .candidates
            .iter()
            .map(|c| c.value.clone())
            .collect();
        assert!(ids_a.iter().any(|id| id == "ws-shared") && ids_a.iter().any(|id| id == "srv"));
        assert!(!ids_a.iter().any(|id| id == "ws-only_b"), "workspace B project candidate must not leak into A");
        let ids_b_scope = h.scope.fork();
        ids_b_scope.set_local(&keys::SESSION_META, meta_b);
        let ids_b: Vec<String> = h.command.completion_sources(&ids_b_scope)[0]
            .candidates.iter().map(|c| c.value.clone()).collect();
        assert!(ids_b.iter().any(|id| id == "ws-only_b"));
        let root_ids: Vec<String> = h.command.completion_sources(&h.scope)[0]
            .candidates.iter().map(|c| c.value.clone()).collect();
        assert!(root_ids.contains(&"srv".to_string()) && !root_ids.contains(&"ws-only_b".to_string()));

        // Enable in A writes only A's workspace namespace.
        let enabled = h
            .command
            .execute(&h.scope, None, &ctx_for("seed-a"), &invocation("enable", "ws-shared"))
            .await
            .unwrap();
        assert!(!enabled.is_error, "{}", enabled.content);
        assert!(h.shared.is_workspace_server_enabled(&cwd_a, "ws-shared"));
        assert!(!h.shared.is_workspace_server_enabled(&cwd_b, "ws-shared"));
        assert!(!h.shared.is_server_enabled("srv"));
        let a = workspace(&h, &cwd_a).await;
        assert!(a.contains(&enable_namespace(), "shared").await.unwrap());

        // Enable B-only server in B so cross-workspace disable can be proven harmless to B.
        let enabled_b = h
            .command
            .execute(&h.scope, None, &ctx_for("seed-b"), &invocation("enable", "ws-only_b"))
            .await
            .unwrap();
        assert!(!enabled_b.is_error, "{}", enabled_b.content);
        let b = workspace(&h, &cwd_b).await;
        assert!(b.contains(&enable_namespace(), "only_b").await.unwrap());

        // Disable from session A on an id that only exists in B must NOT touch B's instance or key.
        let cross_disable = h
            .command
            .execute(&h.scope, None, &ctx_for("seed-a"), &invocation("disable", "ws-only_b"))
            .await
            .unwrap();
        assert!(!cross_disable.is_error);
        assert!(h.shared.is_workspace_server_enabled(&cwd_b, "ws-only_b"));
        assert!(b.contains(&enable_namespace(), "only_b").await.unwrap());

        // Normal disable in A fences synchronously and removes only A's key.
        let epoch_before = h.shared.workspace_server_fence_epoch(&cwd_a, "ws-shared");
        let disabled = h
            .command
            .execute(&h.scope, None, &ctx_for("seed-a"), &invocation("disable", "ws-shared"))
            .await
            .unwrap();
        assert!(!disabled.is_error, "{}", disabled.content);
        assert!(h.shared.workspace_server_fence_epoch(&cwd_a, "ws-shared") > epoch_before);
        assert!(!h.shared.is_workspace_server_enabled(&cwd_a, "ws-shared"));
        assert!(!a.contains(&enable_namespace(), "shared").await.unwrap());
    }

    #[tokio::test]
    async fn w08_project_lost_hint_fallback_and_revoke_fail_closed_then_disable_cleans_up() {
        let h = harness();
        let cwd = PathBuf::from("/tmp/w08-revoke-ws");
        h.sessions.add("revoke-live", Some(cwd.clone()));
        let seed = seed_project(&h.shared, &cwd, "shared", "bin");
        let namespace = workspace(&h, &cwd).await;

        // Dropped-hint fallback at the SAME revision/layer Arc with no event hint delivered.
        seed.source.state.lock().unwrap().1 =
            Some(make_sourced_read(&cwd, &seed.layer, 1, true));
        let refused = h
            .command
            .execute(&h.scope, None, &ctx_for("revoke-live"), &invocation("enable", "ws-shared"))
            .await
            .unwrap();
        assert!(refused.is_error);
        assert!(!namespace.contains(&enable_namespace(), "shared").await.unwrap());

        // Restore live projection, enable cleanly, then revoke `.mcp` grant (no hint consulted).
        seed.source.state.lock().unwrap().1 =
            Some(make_sourced_read(&cwd, &seed.layer, 1, false));
        let enabled = h
            .command
            .execute(&h.scope, None, &ctx_for("revoke-live"), &invocation("enable", "ws-shared"))
            .await
            .unwrap();
        assert!(!enabled.is_error, "{}", enabled.content);
        assert!(h.shared.is_workspace_server_enabled(&cwd, "ws-shared"));
        seed.gate.permissions.lock().unwrap().clear();
        assert!(!h.shared.is_workspace_server_enabled(&cwd, "ws-shared"), "grant loss is immediately live-false");

        // Manual enable after revocation is refused without rewriting the key.
        let reenable = h
            .command
            .execute(&h.scope, None, &ctx_for("revoke-live"), &invocation("enable", "ws-shared"))
            .await
            .unwrap();
        assert!(reenable.is_error);

        // Disable still fences locally and removes this workspace's persisted key after revoke.
        let epoch = h.shared.workspace_server_fence_epoch(&cwd, "ws-shared");
        let disabled = h
            .command
            .execute(&h.scope, None, &ctx_for("revoke-live"), &invocation("disable", "ws-shared"))
            .await
            .unwrap();
        assert!(!disabled.is_error, "{}", disabled.content);
        assert!(!namespace.contains(&enable_namespace(), "shared").await.unwrap());
        assert!(h.shared.workspace_server_fence_epoch(&cwd, "ws-shared") > epoch);

        // Terminal released `(rev, None)` read also blocks project enable.
        seed.gate.permissions.lock().unwrap().insert(PERMISSION_CONFIG_SHARED_MCP.to_string());
        *seed.source.state.lock().unwrap() = (8, None);
        let after_release = h
            .command
            .execute(&h.scope, None, &ctx_for("revoke-live"), &invocation("enable", "ws-shared"))
            .await
            .unwrap();
        assert!(after_release.is_error);
        assert!(!namespace.contains(&enable_namespace(), "shared").await.unwrap());
    }

    #[test]
    fn completion_sources_resolve_workspace_servers_from_command_context() {
        let h = harness();
        let cwd = PathBuf::from("/tmp/w08-cmd-ctx-comp");
        let _ = h.sessions.add("live-ctx", Some(cwd.clone()));

        // Ephemeral child Scope with CommandContext only (no SESSION_META), matching PROTO-API-08.
        let completion_scope = h.scope.fork();
        completion_scope
            .register_service::<CommandContext>(std::sync::Arc::new(CommandContext {
                session_id: Some(SessionId::new("live-ctx")),
                extra: Default::default(),
            }))
            .unwrap();
        assert_eq!(completion_session_cwd(&completion_scope), Some(cwd));
        let sources = h.command.completion_sources(&completion_scope);
        let values: Vec<&str> = sources[0]
            .candidates
            .iter()
            .map(|c| c.value.as_str())
            .collect();
        assert!(values.contains(&"srv"), "{values:?}");
    }
}
