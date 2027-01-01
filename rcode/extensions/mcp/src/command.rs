//! `/mcp` `SharedCommand` (`MCP-API-06`, `MCP-ACC-10`, `MCP-EXC-06`).

use crate::config::McpServerId;
use crate::server::McpSupervisor;
use crate::state::{enable_namespace, enable_value, classify_record, DataStoreRecordState, McpShared};
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandAlternative, CommandContext,
    CommandGrammar, CommandInvocation, CommandKind, CommandOutput, CommandSpec, DataExpectation,
    DataMutationOutcome, DataScope, DataStore, OperationContext, SharedCommand,
};
use serde_json::{Map, Value};
use std::time::Duration;

const COMMAND_NAME: &str = "/mcp";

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
        candidate_source: None,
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

    fn command_timeout_ms(&self, server_id: &str) -> u64 {
        self.shared.server_timeout_ms(server_id).unwrap_or(120_000).max(50)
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

async fn read_desired(store: &dyn DataStore, key: &str, digest: &str) -> Option<bool> {
    let ns = enable_namespace();
    match store.get(DataScope::Local, &ns, key).await {
        Ok(Some(entry)) => Some(record_is_desired(&entry.value, digest)),
        Ok(None) => Some(false),
        Err(_) => None,
    }
}

async fn enable_cas(store: &dyn DataStore, key: &str, digest: &str) -> EnableVerdict {
    let ns = enable_namespace();
    let desired = enable_value(digest);
    let prior = match store.get(DataScope::Local, &ns, key).await {
        Ok(entry) => entry,
        Err(_) => return EnableVerdict::NotConfirmed,
    };
    let expectation = match prior {
        Some(entry) => DataExpectation::Revision(entry.revision),
        None => DataExpectation::Absent,
    };
    let result = store.set(DataScope::Local, &ns, key, expectation, desired.clone()).await;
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

async fn disable_remove(store: &dyn DataStore, key: &str) -> bool {
    let ns = enable_namespace();
    match store.remove(DataScope::Local, &ns, key, DataExpectation::Any).await {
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

    async fn execute(
        &self,
        scope: &Scope,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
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
                let exists = self
                    .shared
                    .server_identity_digest(id_str)
                    .is_some_and(|_| self.shared.server_config(id_str).is_some());
                if !exists {
                    return Ok(output(format!("Unknown MCP server {id_str}; enable is not confirmed and no write was made."), true));
                }
                let Some(digest) = self.shared.server_identity_digest(id_str) else {
                    return Ok(output(format!("MCP server {id_str} enable is not confirmed: server configuration is unavailable."), true));
                };
                let Some(store) = scope.service::<dyn DataStore>() else {
                    return Ok(output(format!("MCP server {id_str} enable is not confirmed: DataStore is unavailable."), true));
                };
                if store.data_root().is_err() {
                    return Ok(output(format!("MCP server {id_str} enable is not confirmed: DataStore is not active."), true));
                }
                let timeout_ms = self.command_timeout_ms(id_str);
                let epoch = self.shared.server_fence_epoch(id_str);
                let sequence = self.shared.server_operation_sequence(id_str);
                let shared = std::sync::Arc::clone(&self.shared);
                let digest_for_task = digest.clone();
                let id_for_task = id_str.to_string();
                let (verdict, memory_applied) = tokio::time::timeout(
                    Duration::from_millis(timeout_ms),
                    async move {
                        let _operation = sequence.lock().await;
                        if shared.is_stop_ingress()
                            || shared.server_fence_epoch(&id_for_task) != epoch
                            || shared.server_identity_digest(&id_for_task).as_deref()
                                != Some(digest_for_task.as_str())
                        {
                            return (EnableVerdict::Superseded, false);
                        }
                        let verdict = enable_cas(store.as_ref(), &id_for_task, &digest_for_task).await;
                        if matches!(verdict, EnableVerdict::Confirmed) {
                            // Confirm inside the same per-server sequence as the DataStore CAS.
                            let applied = shared.confirm_local_enable_if_current(
                                &id_for_task,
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
                // Local fence, cancel, and unpublish happen synchronously FIRST before DataStore remove.
                self.supervisor.local_disable_first(id_str);
                let Some(store) = scope.service::<dyn DataStore>() else {
                    return Ok(output(
                        format!("MCP server {id_str} is locally off, but persistent disable is not confirmed because DataStore is unavailable; restart may re-enable."),
                        true,
                    ));
                };
                let timeout_ms = self.command_timeout_ms(id_str);
                let sequence = self.shared.server_operation_sequence(id_str);
                let key = id_str.to_string();
                let removed = tokio::time::timeout(Duration::from_millis(timeout_ms), async move {
                    let _operation = sequence.lock().await;
                    disable_remove(store.as_ref(), &key).await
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
    use crate::state::enable_value;
    use rcode_core::{ConfigDocument, ConfigResolutionContext};
    use rcode_protocol::{
        CommandArgument, CommandByteSpan, DataApplied, DataCommit, DataEntry, DataNamespace,
        DeferredToolSet, SessionDataAccess, SessionDataCapability, SessionId, ToolRegistry,
    };
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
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

    struct Harness {
        scope: Scope,
        shared: std::sync::Arc<McpShared>,
        command: std::sync::Arc<McpCommand>,
        store: std::sync::Arc<MockStore>,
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
        let shared = std::sync::Arc::new(McpShared::new(config, 1));
        let discovery = Discovery::new(
            std::sync::Arc::clone(&shared),
            DeferredToolSet::new(),
            std::sync::Arc::new(ToolRegistry::new()),
            scope.clone(),
        );
        let supervisor = crate::server::McpSupervisor::new(std::sync::Arc::clone(&shared), discovery);
        let command = std::sync::Arc::new(McpCommand::new(std::sync::Arc::clone(&shared), supervisor));
        Harness { scope, shared, command, store }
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
}
