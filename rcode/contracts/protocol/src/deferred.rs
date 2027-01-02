//! Scoped deferred tool declarations, native selections, route bindings, and handoff receipts.
//!
//! Spec: PROTO-API-04, PROTO-API-02, PROTO-INV-03, PROTO-INV-07

use crate::{
    SessionId, Tool, ToolCallResult, ToolDefinition, ToolOverlay, ToolRegistry,
    VirtualFileRequest, VirtualFileVersion, DYNAMIC_TOOL_BRIDGE_NAME,
};
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

fn external_error(message: &str) -> CoreError {
    CoreError::External {
        extension: "protocol.deferred".to_string(),
        message: message.to_string(),
    }
}

fn limit_error(resource: &str) -> CoreError {
    CoreError::LimitExceeded {
        resource: resource.to_string(),
        limit: u64::MAX as usize,
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn mint_nonzero(counter: &AtomicU64, resource: &str) -> CoreResult<u64> {
    counter
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| current.checked_add(1))
        .map_err(|_| limit_error(resource))
}

static NEXT_DECLARATION_VERSION: AtomicU64 = AtomicU64::new(1);
static NEXT_OWNER_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_OWNER_GENERATION: AtomicU64 = AtomicU64::new(1);

struct DeferredToolDeclarationInner {
    tool: Arc<dyn Tool>,
    definition: ToolDefinition,
    version: u64,
}

/// Immutable pinned deferred tool declaration handle.
///
/// Spec: PROTO-API-04
pub struct DeferredToolDeclaration {
    inner: Arc<DeferredToolDeclarationInner>,
}

impl Clone for DeferredToolDeclaration {
    fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
    }
}

impl fmt::Debug for DeferredToolDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredToolDeclaration")
            .field("name", &self.name())
            .field("version", &self.version())
            .finish()
    }
}

impl DeferredToolDeclaration {
    /// Spec: PROTO-API-04
    pub fn new(tool: Arc<dyn Tool>, definition: ToolDefinition) -> CoreResult<Self> {
        crate::tools::validate_executable_definition(&definition)?;
        if definition.name.is_empty() || definition.name == DYNAMIC_TOOL_BRIDGE_NAME {
            return Err(external_error("invalid deferred tool name"));
        }
        let version = mint_nonzero(&NEXT_DECLARATION_VERSION, "deferred declaration version")?;
        Ok(Self {
            inner: Arc::new(DeferredToolDeclarationInner { tool, definition, version }),
        })
    }

    pub fn name(&self) -> &str { &self.inner.definition.name }
    pub fn version(&self) -> u64 { self.inner.version }
    pub fn definition(&self) -> &ToolDefinition { &self.inner.definition }
    pub fn tool(&self) -> &Arc<dyn Tool> { &self.inner.tool }
}

/// Opaque owner capability token invalidated when the owner's generation advances.
///
/// Spec: PROTO-API-04
#[derive(Clone)]
pub struct DeferredToolOwnerToken {
    set_identity: Arc<()>,
    owner_id: u64,
    generation: u64,
}

impl fmt::Debug for DeferredToolOwnerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredToolOwnerToken")
            .field("owner_id", &self.owner_id)
            .field("generation", &self.generation)
            .finish()
    }
}

struct DeferredToolOwnerState {
    generation: u64,
    workspace: Option<PathBuf>,
}

struct DeferredToolSetState {
    revision: u64,
    owners: HashMap<u64, DeferredToolOwnerState>,
    snapshot: DeferredToolSnapshot,
    scoped_entries: HashMap<PathBuf, BTreeMap<String, (u64, DeferredToolDeclaration)>>,
}

struct DeferredToolSetInner {
    identity: Arc<()>,
    state: Mutex<DeferredToolSetState>,
}

/// Shared scoped deferred declaration set, independent of `ToolRegistry`.
///
/// Spec: PROTO-API-04
#[derive(Clone)]
pub struct DeferredToolSet {
    inner: Arc<DeferredToolSetInner>,
}

impl Default for DeferredToolSet {
    fn default() -> Self { Self::new() }
}

impl fmt::Debug for DeferredToolSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredToolSet")
            .field("revision", &self.snapshot().revision())
            .finish()
    }
}

impl DeferredToolSet {
    pub fn new() -> Self {
        let snapshot = DeferredToolSnapshot {
            revision: 0,
            entries: Arc::new(BTreeMap::new()),
        };
        Self {
            inner: Arc::new(DeferredToolSetInner {
                identity: Arc::new(()),
                state: Mutex::new(DeferredToolSetState {
                    revision: 0,
                    owners: HashMap::new(),
                    snapshot,
                    scoped_entries: HashMap::new(),
                }),
            }),
        }
    }

    pub fn create_owner(&self) -> DeferredToolOwnerToken {
        self.create_owner_inner(None)
    }

    pub fn create_scoped_owner(&self, workspace: &Path) -> DeferredToolOwnerToken {
        self.create_owner_inner(Some(workspace.to_path_buf()))
    }

    fn create_owner_inner(&self, workspace: Option<PathBuf>) -> DeferredToolOwnerToken {
        let owner_id = mint_nonzero(&NEXT_OWNER_ID, "deferred owner identity")
            .expect("process-unique deferred owner id space exhausted");
        let generation = mint_nonzero(&NEXT_OWNER_GENERATION, "deferred owner generation")
            .expect("process-unique deferred generation space exhausted");
        lock_unpoisoned(&self.inner.state).owners.insert(
            owner_id,
            DeferredToolOwnerState { generation, workspace },
        );
        DeferredToolOwnerToken { set_identity: self.inner.identity.clone(), owner_id, generation }
    }

    pub fn replace_owner(
        &self,
        registry: &ToolRegistry,
        token: &DeferredToolOwnerToken,
        declarations: Vec<DeferredToolDeclaration>,
    ) -> CoreResult<DeferredToolOwnerToken> {
        let mut batch_names = HashSet::with_capacity(declarations.len());
        for declaration in &declarations {
            let name = declaration.name();
            if !batch_names.insert(name) {
                return Err(external_error("duplicate deferred tool name"));
            }
            if registry.is_reserved(name) || registry.is_registered(name) {
                return Err(external_error("deferred tool collides with registered or reserved tool"));
            }
        }

        let next_owner_generation = mint_nonzero(&NEXT_OWNER_GENERATION, "deferred owner generation")?;
        let mut guard = lock_unpoisoned(&self.inner.state);
        let workspace = match guard.owners.get(&token.owner_id) {
            Some(owner)
                if Arc::ptr_eq(&self.inner.identity, &token.set_identity)
                    && owner.generation == token.generation =>
            {
                owner.workspace.clone()
            }
            _ => return Err(external_error("invalid or stale deferred owner token")),
        };
        for declaration in &declarations {
            if let Some((existing_owner, _)) = guard.snapshot.entries.get(declaration.name()) {
                if *existing_owner != token.owner_id {
                    return Err(external_error("deferred tool name owned by global owner"));
                }
            }
            if let Some(ws) = workspace.as_ref() {
                if let Some(existing_owner) = guard
                    .scoped_entries
                    .get(ws)
                    .and_then(|entries| entries.get(declaration.name()))
                    .map(|(owner_id, _)| *owner_id)
                {
                    if existing_owner != token.owner_id {
                        return Err(external_error(
                            "deferred tool name owned by another owner in workspace partition",
                        ));
                    }
                }
            }
        }
        let next_revision = guard
            .revision
            .checked_add(1)
            .ok_or_else(|| limit_error("deferred set revision"))?;

        let mut next_global: BTreeMap<String, (u64, DeferredToolDeclaration)> = guard
            .snapshot
            .entries
            .iter()
            .filter(|(_, (owner_id, _))| *owner_id != token.owner_id)
            .map(|(name, (owner_id, declaration))| (name.clone(), (*owner_id, declaration.clone())))
            .collect();
        if workspace.is_none() {
            for declaration in &declarations {
                next_global.insert(
                    declaration.name().to_string(),
                    (token.owner_id, declaration.clone()),
                );
            }
        }
        if let Some(ws) = workspace.as_ref() {
            let partition = guard.scoped_entries.entry(ws.clone()).or_default();
            partition.retain(|_, (owner_id, _)| *owner_id != token.owner_id);
            for declaration in declarations {
                partition.insert(declaration.name().to_string(), (token.owner_id, declaration));
            }
            if partition.is_empty() {
                guard.scoped_entries.remove(ws);
            }
        }
        let retired_snapshot = guard.snapshot.clone();
        guard.owners.insert(
            token.owner_id,
            DeferredToolOwnerState { generation: next_owner_generation, workspace },
        );
        guard.revision = next_revision;
        guard.snapshot = DeferredToolSnapshot {
            revision: next_revision,
            entries: Arc::new(next_global),
        };
        drop(guard);
        drop(retired_snapshot);

        Ok(DeferredToolOwnerToken {
            set_identity: self.inner.identity.clone(),
            owner_id: token.owner_id,
            generation: next_owner_generation,
        })
    }

    pub fn get(&self, name: &str) -> Option<DeferredToolDeclaration> {
        lock_unpoisoned(&self.inner.state).snapshot.get(name)
    }

    pub fn snapshot(&self) -> DeferredToolSnapshot {
        lock_unpoisoned(&self.inner.state).snapshot.clone()
    }

    pub fn get_for_scope(&self, scope: &Scope, name: &str) -> Option<DeferredToolDeclaration> {
        self.snapshot_for_scope(scope).get(name)
    }

    pub fn snapshot_for_scope(&self, scope: &Scope) -> DeferredToolSnapshot {
        let directory = scope
            .get_inherited(&crate::keys::SESSION_META)
            .ok()
            .flatten()
            .and_then(|meta| meta.directory);
        let guard = lock_unpoisoned(&self.inner.state);
        let mut entries = (*guard.snapshot.entries).clone();
        if let Some(ws) = directory.as_ref() {
            if let Some(partition) = guard.scoped_entries.get(ws) {
                for (name, entry) in partition {
                    entries.entry(name.clone()).or_insert_with(|| entry.clone());
                }
            }
        }
        DeferredToolSnapshot {
            revision: guard.revision,
            entries: Arc::new(entries),
        }
    }
}

/// Immutable point-in-time deferred declaration view.
///
/// Spec: PROTO-API-04
#[derive(Clone)]
pub struct DeferredToolSnapshot {
    revision: u64,
    entries: Arc<BTreeMap<String, (u64, DeferredToolDeclaration)>>,
}

impl fmt::Debug for DeferredToolSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredToolSnapshot")
            .field("revision", &self.revision)
            .field("len", &self.entries.len())
            .finish()
    }
}

impl DeferredToolSnapshot {
    pub fn revision(&self) -> u64 { self.revision }
    pub fn get(&self, name: &str) -> Option<DeferredToolDeclaration> {
        self.entries.get(name).map(|(_, declaration)| declaration.clone())
    }
}

/// Per-selection deferred invocation policy mode.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeferredToolMode {
    #[default]
    Auto,
    Dynamic,
    Native,
    NativeIfSupport,
}

impl DeferredToolMode {
    /// Resolves `NativeIfSupport` against whether the active candidate supports native dynamic
    /// tool injection (`Auto`, `Dynamic`, and `Native` keep their exact original behavior).
    ///
    /// Spec: PROTO-API-04
    pub const fn effective(self, native_append_supported: bool) -> Self {
        match self {
            Self::NativeIfSupport => {
                if native_append_supported {
                    Self::Native
                } else {
                    Self::Dynamic
                }
            }
            other => other,
        }
    }
}

/// One pinned native tool selection record (private fields; no public constructor).
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone)]
pub struct NativeToolSelection {
    name: String,
    version: u64,
    definition: ToolDefinition,
    schema_ref: Option<String>,
}

impl NativeToolSelection {
    pub fn name(&self) -> &str { &self.name }
    pub fn version(&self) -> u64 { self.version }
    pub fn definition(&self) -> &ToolDefinition { &self.definition }
    pub fn schema_ref(&self) -> Option<&str> { self.schema_ref.as_deref() }

    fn same_binding(&self, other: &Self) -> bool {
        self.version == other.version
            && self.definition == other.definition
            && self.schema_ref == other.schema_ref
    }

    fn eligible(
        &self,
        registry: &ToolRegistry,
        deferred: &DeferredToolSnapshot,
        overlay: &ToolOverlay,
        allowlist: Option<&[String]>,
    ) -> Option<DeferredToolDeclaration> {
        let declaration = deferred.get(&self.name)?;
        if declaration.version() != self.version || declaration.definition() != &self.definition {
            return None;
        }
        if registry.is_reserved(&self.name) || registry.is_registered(&self.name) {
            return None;
        }
        if overlay.is_hidden(&self.name) || !allowlist_permits(allowlist, &self.name) {
            return None;
        }
        Some(declaration)
    }
}

fn allowlist_permits(allowlist: Option<&[String]>, name: &str) -> bool {
    allowlist.is_none_or(|allowed| allowed.iter().any(|entry| entry == name))
}

struct SelectionState {
    revision: u64,
    entries: BTreeMap<String, NativeToolSelection>,
}

struct NativeToolSelectionsInner {
    session_id: SessionId,
    state: Mutex<SelectionState>,
}

/// Live-session scoped native tool selection store.
///
/// Spec: PROTO-API-04
#[derive(Clone)]
pub struct NativeToolSelections {
    inner: Arc<NativeToolSelectionsInner>,
}

impl fmt::Debug for NativeToolSelections {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NativeToolSelections")
            .field("session_id", &self.inner.session_id)
            .finish()
    }
}

impl NativeToolSelections {
    pub fn new(session_id: SessionId) -> Self {
        Self {
            inner: Arc::new(NativeToolSelectionsInner {
                session_id,
                state: Mutex::new(SelectionState { revision: 0, entries: BTreeMap::new() }),
            }),
        }
    }

    pub fn session_id(&self) -> &SessionId { &self.inner.session_id }

    pub fn select(&self, declaration: &DeferredToolDeclaration, schema_ref: Option<String>) -> CoreResult<()> {
        let candidate = NativeToolSelection {
            name: declaration.name().to_string(),
            version: declaration.version(),
            definition: declaration.definition().clone(),
            schema_ref,
        };
        let mut guard = lock_unpoisoned(&self.inner.state);
        if guard.entries.get(&candidate.name).is_some_and(|existing| existing.same_binding(&candidate)) {
            return Ok(());
        }
        let next_revision = guard
            .revision
            .checked_add(1)
            .ok_or_else(|| limit_error("native tool selection revision"))?;
        guard.entries.insert(candidate.name.clone(), candidate);
        guard.revision = next_revision;
        Ok(())
    }

    pub fn revoke(&self, name: &str) -> CoreResult<bool> {
        let mut guard = lock_unpoisoned(&self.inner.state);
        if !guard.entries.contains_key(name) {
            return Ok(false);
        }
        let next_revision = guard
            .revision
            .checked_add(1)
            .ok_or_else(|| limit_error("native tool selection revision"))?;
        guard.entries.remove(name);
        guard.revision = next_revision;
        Ok(true)
    }

    pub fn snapshot(&self) -> NativeToolSelectionSnapshot {
        let guard = lock_unpoisoned(&self.inner.state);
        NativeToolSelectionSnapshot {
            revision: guard.revision,
            entries: guard.entries.clone(),
        }
    }

    pub fn resolve_eligible(
        &self,
        registry: &ToolRegistry,
        deferred: &DeferredToolSnapshot,
        overlay: &ToolOverlay,
        allowlist: Option<&[String]>,
    ) -> Vec<NativeToolSelection> {
        self.snapshot().resolve_eligible(registry, deferred, overlay, allowlist)
    }

    pub fn resolve_selected_tool(
        &self,
        registry: &ToolRegistry,
        deferred: &DeferredToolSnapshot,
        name: &str,
        overlay: &ToolOverlay,
        allowlist: Option<&[String]>,
    ) -> Option<(Arc<dyn Tool>, ToolDefinition)> {
        self.snapshot().resolve_selected_tool(registry, deferred, name, overlay, allowlist)
    }
}

/// Immutable point-in-time native selection snapshot.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone)]
pub struct NativeToolSelectionSnapshot {
    revision: u64,
    entries: BTreeMap<String, NativeToolSelection>,
}

impl NativeToolSelectionSnapshot {
    pub fn revision(&self) -> u64 { self.revision }
    pub fn get(&self, name: &str) -> Option<&NativeToolSelection> { self.entries.get(name) }
    pub fn iter(&self) -> impl Iterator<Item = &NativeToolSelection> + '_ { self.entries.values() }

    pub fn resolve_eligible(
        &self,
        registry: &ToolRegistry,
        deferred: &DeferredToolSnapshot,
        overlay: &ToolOverlay,
        allowlist: Option<&[String]>,
    ) -> Vec<NativeToolSelection> {
        self.entries
            .values()
            .filter(|selection| selection.eligible(registry, deferred, overlay, allowlist).is_some())
            .cloned()
            .collect()
    }

    pub fn resolve_selected_tool(
        &self,
        registry: &ToolRegistry,
        deferred: &DeferredToolSnapshot,
        name: &str,
        overlay: &ToolOverlay,
        allowlist: Option<&[String]>,
    ) -> Option<(Arc<dyn Tool>, ToolDefinition)> {
        let selection = self.get(name)?;
        let declaration = selection.eligible(registry, deferred, overlay, allowlist)?;
        Some((declaration.tool().clone(), selection.definition.clone()))
    }
}

/// Exact accepted projected native tool set `P` paired with an accepted candidate.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone)]
pub struct ProjectedNativeToolSet {
    entries: BTreeMap<String, NativeToolSelection>,
    native_append_supported: bool,
}

impl ProjectedNativeToolSet {
    pub fn new(projected: Vec<NativeToolSelection>) -> CoreResult<Self> {
        Self::with_native_append_supported(projected, false)
    }

    pub fn with_native_append_supported(
        projected: Vec<NativeToolSelection>,
        native_append_supported: bool,
    ) -> CoreResult<Self> {
        let mut entries = BTreeMap::new();
        for selection in projected {
            if !crate::tools::valid_epoch_definition(&selection.definition) {
                return Err(external_error("invalid projected native tool definition"));
            }
            if entries.insert(selection.name.clone(), selection).is_some() {
                return Err(external_error("duplicate projected native tool name"));
            }
        }
        Ok(Self {
            entries,
            native_append_supported,
        })
    }

    pub fn native_append_supported(&self) -> bool {
        self.native_append_supported
    }

    pub fn get(&self, name: &str) -> Option<&NativeToolSelection> { self.entries.get(name) }

    pub fn resolve_projected_tool(
        &self,
        registry: &ToolRegistry,
        deferred: &DeferredToolSnapshot,
        selections: &NativeToolSelectionSnapshot,
        name: &str,
        overlay: &ToolOverlay,
        allowlist: Option<&[String]>,
    ) -> Option<(Arc<dyn Tool>, ToolDefinition)> {
        let current = selections.get(name)?;
        let projected = self.get(name)?;
        if projected.version() != current.version() || projected.definition() != current.definition() {
            return None;
        }
        selections.resolve_selected_tool(registry, deferred, name, overlay, allowlist)
    }
}

/// Live deferred tool presentation policy (domain-free root service).
///
/// Spec: PROTO-API-04
pub trait DeferredToolPresentationPolicy: Send + Sync {
    fn tool_mode(&self, deferred_name: &str) -> DeferredToolMode;
    fn always_show_schema(&self) -> bool;

    fn tool_mode_for_scope(&self, _scope: &Scope, deferred_name: &str) -> DeferredToolMode {
        self.tool_mode(deferred_name)
    }
}

/// Provider-confirmed detail-read selection authority (sole method `confirm_detail_read`).
///
/// Spec: PROTO-API-04
pub trait DeferredToolSelectionAuthority: Send + Sync {
    fn confirm_detail_read(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        version: &VirtualFileVersion,
    ) -> CoreResult<bool>;
}

/// Executor-admitted route for an MCP deferred call.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpInvocationRoute {
    Native,
    Bridge,
}

/// Call-scoped trusted in-process route binding minted after final argument normalization.
///
/// Spec: PROTO-API-04
#[derive(Clone)]
pub struct McpInvocationBinding {
    route: McpInvocationRoute,
    call_id: String,
    arguments_digest: [u8; 32],
    stamp: u64,
}

impl McpInvocationBinding {
    pub fn new(
        route: McpInvocationRoute,
        call_id: String,
        arguments_digest: [u8; 32],
        stamp: u64,
    ) -> Self {
        Self { route, call_id, arguments_digest, stamp }
    }

    pub fn route(&self) -> McpInvocationRoute { self.route }
    pub fn call_id(&self) -> &str { &self.call_id }
    pub fn arguments_digest(&self) -> &[u8; 32] { &self.arguments_digest }
    pub fn stamp(&self) -> u64 { self.stamp }
}

impl fmt::Debug for McpInvocationBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpInvocationBinding")
            .field("route", &self.route)
            .field("stamp", &self.stamp)
            .finish()
    }
}

/// Lease-owned once-only settlement slot per `call_id`, independent of batch future lifetime.
///
/// Spec: PROTO-API-04
#[derive(Clone)]
pub struct ToolHandoffReceipt {
    outcomes: Arc<Mutex<HashMap<String, ToolCallResult>>>,
}

impl Default for ToolHandoffReceipt {
    fn default() -> Self { Self::new() }
}

impl fmt::Debug for ToolHandoffReceipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = lock_unpoisoned(&self.outcomes).len();
        f.debug_struct("ToolHandoffReceipt")
            .field("settled_entries", &count)
            .finish()
    }
}

impl ToolHandoffReceipt {
    pub fn new() -> Self {
        Self { outcomes: Arc::new(Mutex::new(HashMap::new())) }
    }

    pub fn try_settle(&self, outcome: ToolCallResult) -> bool {
        let mut guard = lock_unpoisoned(&self.outcomes);
        if guard.contains_key(&outcome.call_id) {
            return false;
        }
        guard.insert(outcome.call_id.clone(), outcome);
        true
    }

    pub fn outcome(&self, call_id: &str) -> Option<ToolCallResult> {
        lock_unpoisoned(&self.outcomes).get(call_id).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ParameterSpec, ParamType, WorkspacePolicy};

    struct StubTool {
        definition: ToolDefinition,
    }

    #[async_trait::async_trait]
    impl Tool for StubTool {
        fn definition(&self) -> ToolDefinition { self.definition.clone() }
        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            Ok("stub".to_string())
        }
    }

    fn definition(name: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.to_string(),
            description: "deferred test tool".to_string(),
            parameters: vec![ParameterSpec {
                name: "value".to_string(),
                description: "value".to_string(),
                param_type: ParamType::String,
                required: false,
                default: None,
            }],
            raw_json_schema: None,
        }
    }

    fn tool(name: &str) -> Arc<dyn Tool> {
        Arc::new(StubTool { definition: definition(name) })
    }

    fn declaration(name: &str) -> DeferredToolDeclaration {
        DeferredToolDeclaration::new(tool(name), definition(name)).expect("valid declaration")
    }

    #[test]
    fn declaration_pins_sample_and_rejects_invalid_names_without_tool_callbacks() {
        let decl = declaration("alpha");
        assert_eq!(decl.name(), "alpha");
        assert_eq!(decl.definition().name, "alpha");
        assert!(format!("{decl:?}").contains("alpha"));
        assert!(DeferredToolDeclaration::new(tool("dynamic_tool"), definition("dynamic_tool")).is_err());
        let mut bad = definition("beta");
        bad.parameters.push(bad.parameters[0].clone());
        assert!(DeferredToolDeclaration::new(tool("beta"), bad).is_err());
        let next = declaration("alpha");
        assert_ne!(decl.version(), next.version());
    }

    #[test]
    fn replace_owner_is_atomic_owner_scoped_and_stale_safe() {
        let set = DeferredToolSet::new();
        let registry = ToolRegistry::new();
        let owner_a = set.create_owner();
        let owner_b = set.create_owner();

        let d_a1 = declaration("shared_or_a");
        let next_a = set.replace_owner(&registry, &owner_a, vec![d_a1.clone()]).expect("first publish");
        assert_eq!(set.snapshot().revision(), 1);
        assert_eq!(set.get("shared_or_a").map(|d| d.version()), Some(d_a1.version()));
        assert!(set.replace_owner(&registry, &owner_a, vec![declaration("stale_write")]).is_err());
        assert!(set.get("stale_write").is_none());

        // Cross-owner collision fails without touching either owner or invalidating owner_a.
        assert!(set.replace_owner(&registry, &owner_b, vec![declaration("shared_or_a")]).is_err());
        assert_eq!(set.get("shared_or_a").map(|d| d.version()), Some(d_a1.version()));

        // Base registry reservation blocks publication.
        let _reservation = registry.reserve("reserved_later").expect("reserve");
        assert!(set.replace_owner(&registry, &owner_b, vec![declaration("reserved_later")]).is_err());
        assert_eq!(set.snapshot().revision(), 1);

        // Unchanged declaration clone preserves version; removal clears only that owner's names.
        let next_a2 = set.replace_owner(&registry, &next_a, vec![d_a1.clone()]).expect("idempotent republish");
        assert_eq!(set.get("shared_or_a").map(|d| d.version()), Some(d_a1.version()));
        assert!(set.replace_owner(&registry, &next_a, Vec::new()).is_err());
        set.replace_owner(&registry, &next_a2, Vec::new()).expect("clear owner");
        assert!(set.get("shared_or_a").is_none());
        assert!(set.replace_owner(&registry, &owner_a, Vec::new()).is_err());

        // Foreign set token fails closed.
        let other_set = DeferredToolSet::new();
        assert!(other_set.replace_owner(&registry, &next_a2, Vec::new()).is_err());
    }

    #[test]
    fn selections_bump_revision_only_on_binding_change_and_resolve_three_way() {
        let set = DeferredToolSet::new();
        let registry = ToolRegistry::new();
        let owner = set.create_owner();
        let decl = declaration("mcp_search");
        set.replace_owner(&registry, &owner, vec![decl.clone()]).expect("publish");
        let selections = NativeToolSelections::new(SessionId("session-1".into()));
        selections.select(&decl, Some("mcp://schemas/ref1".into())).expect("select");
        assert_eq!(selections.snapshot().revision(), 1);
        selections.select(&decl, Some("mcp://schemas/ref1".into())).expect("idempotent");
        assert_eq!(selections.snapshot().revision(), 1);

        let snap = selections.snapshot();
        let deferred = set.snapshot();
        let overlay = ToolOverlay::new();
        assert!(snap.resolve_selected_tool(&registry, &deferred, "mcp_search", &overlay, None).is_some());
        assert_eq!(snap.resolve_eligible(&registry, &deferred, &overlay, None).len(), 1);

        let projected = ProjectedNativeToolSet::new(snap.iter().cloned().collect()).expect("P");
        assert!(projected.resolve_projected_tool(&registry, &deferred, &snap, "mcp_search", &overlay, None).is_some());
        assert!(projected.resolve_projected_tool(&registry, &deferred, &snap, "mcp_search", &overlay, Some(&["other".into()])).is_none());

        // Hidden overlay or live base reservation blocks resolution without mutating selection.
        let mut hidden = ToolOverlay::new();
        hidden.hide("mcp_search");
        assert!(snap.resolve_selected_tool(&registry, &deferred, "mcp_search", &hidden, None).is_none());
        let _reservation = registry.reserve("mcp_search").expect("reserve collides");
        assert!(snap.resolve_selected_tool(&registry, &deferred, "mcp_search", &overlay, None).is_none());
        drop(_reservation);
        assert!(selections.revoke("mcp_search").expect("revoke"));
        assert!(!selections.revoke("mcp_search").expect("second revoke"));
        assert_eq!(selections.snapshot().revision(), 2);
    }

    #[test]
    fn projected_rejects_duplicate_names_and_drift_and_mode_wire() {
        let decl = declaration("dup");
        let selections = NativeToolSelections::new(SessionId("s".into()));
        selections.select(&decl, None).unwrap();
        let entry = selections.snapshot().get("dup").cloned().unwrap();
        assert!(ProjectedNativeToolSet::new(vec![entry.clone(), entry]).is_err());
        assert_eq!(serde_json::to_string(&DeferredToolMode::Dynamic).unwrap(), "\"dynamic\"");
        assert_eq!(serde_json::from_str::<DeferredToolMode>("\"native\"").unwrap(), DeferredToolMode::Native);
        assert_eq!(
            serde_json::to_string(&DeferredToolMode::NativeIfSupport).unwrap(),
            "\"native_if_support\""
        );
        assert_eq!(
            serde_json::from_str::<DeferredToolMode>("\"native_if_support\"").unwrap(),
            DeferredToolMode::NativeIfSupport
        );
        assert_eq!(DeferredToolMode::NativeIfSupport.effective(true), DeferredToolMode::Native);
        assert_eq!(DeferredToolMode::NativeIfSupport.effective(false), DeferredToolMode::Dynamic);
        assert_eq!(DeferredToolMode::Auto.effective(true), DeferredToolMode::Auto);
        assert_eq!(DeferredToolMode::Auto.effective(false), DeferredToolMode::Auto);
        assert_eq!(DeferredToolMode::Dynamic.effective(true), DeferredToolMode::Dynamic);
        assert_eq!(DeferredToolMode::Native.effective(false), DeferredToolMode::Native);
        assert_eq!(DeferredToolMode::default(), DeferredToolMode::Auto);
        assert_eq!(crate::keys::TOOL_DEFERRED.name(), "tool.deferred");
        assert_eq!(crate::keys::NATIVE_TOOL_SELECTIONS.name(), "tool.native_selections");
        assert_eq!(crate::keys::TOOL_PROJECTED_NATIVE.name(), "tool.projected_native");
        assert_eq!(crate::keys::TOOL_HANDOFF_RECEIPT.name(), "tool.handoff_receipt");
    }

    #[test]
    fn invocation_binding_debug_and_handoff_receipt_first_writer_wins() {
        let binding = McpInvocationBinding::new(McpInvocationRoute::Bridge, "call-1".into(), [7u8; 32], 42);
        assert_eq!(binding.route(), McpInvocationRoute::Bridge);
        assert_eq!(binding.call_id(), "call-1");
        assert_eq!(binding.arguments_digest(), &[7u8; 32]);
        assert_eq!(binding.stamp(), 42);
        let debug = format!("{binding:?}");
        assert!(debug.contains("Bridge") && debug.contains("42") && !debug.contains("call-1"));

        let receipt = ToolHandoffReceipt::new();
        let clone = receipt.clone();
        let first = ToolCallResult {
            call_id: "call-1".into(),
            name: "mcp_tool".into(),
            output: "first".into(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        };
        assert!(receipt.try_settle(first));
        let mut second = ToolCallResult {
            call_id: "call-1".into(),
            name: "mcp_tool".into(),
            output: "second".into(),
            is_error: true,
            truncated: false,
            images: Vec::new(),
        };
        assert!(!clone.try_settle(second.clone()));
        assert_eq!(receipt.outcome("call-1").map(|r| r.output), Some("first".into()));
        assert!(format!("{receipt:?}").contains('1'));
        second.output = "unrelated".into();
        second.call_id = "call-2".into();
        assert!(clone.try_settle(second));
        drop(receipt);
        assert_eq!(clone.outcome("call-2").map(|r| r.output), Some("unrelated".into()));
    }

    fn scope_for_workspace(directory: Option<&str>) -> Scope {
        let root = Scope::new_root(Default::default());
        let session = root.fork();
        session.set_local(
            &crate::keys::SESSION_META,
            crate::SessionMeta {
                session_id: SessionId("s-w08".into()),
                title: None,
                directory: directory.map(std::path::PathBuf::from),
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: std::collections::BTreeMap::new(),
                extra: serde_json::Map::new(),
            },
        );
        session
    }

    #[test]
    fn w08_scoped_partitions_isolate_workspaces_and_none_directory() {
        let set = DeferredToolSet::new();
        let registry = ToolRegistry::new();
        let ws_a = std::path::Path::new("/canonical/ws-a");
        let ws_b = std::path::Path::new("/canonical/ws-b");
        let owner_a = set.create_scoped_owner(ws_a);
        let owner_b = set.create_scoped_owner(ws_b);
        let global = set.create_owner();

        let decl_a = declaration("ws-same");
        let decl_b = declaration("ws-same");
        let token_a = set.replace_owner(&registry, &owner_a, vec![decl_a.clone(), declaration("ws-only-a")]).unwrap();
        let token_b = set.replace_owner(&registry, &owner_b, vec![decl_b.clone()]).unwrap();
        assert_ne!(decl_a.version(), decl_b.version());

        // Legacy global-only views fail closed and never expose scoped entries.
        assert!(set.get("ws-same").is_none());
        assert!(set.snapshot().get("ws-only-a").is_none());

        let global_decl = declaration("ws-global");
        set.replace_owner(&registry, &global, vec![global_decl.clone()]).unwrap();

        let scope_a = scope_for_workspace(Some("/canonical/ws-a"));
        let scope_b = scope_for_workspace(Some("/canonical/ws-b"));
        let scope_none = scope_for_workspace(None);
        let bare_scope = Scope::new_root(Default::default());

        assert_eq!(set.get_for_scope(&scope_a, "ws-same").map(|d| d.version()), Some(decl_a.version()));
        assert_eq!(set.get_for_scope(&scope_b, "ws-same").map(|d| d.version()), Some(decl_b.version()));
        assert!(set.get_for_scope(&scope_a, "ws-only-a").is_some());
        assert!(set.get_for_scope(&scope_b, "ws-only-a").is_none());
        assert!(set.get_for_scope(&scope_none, "ws-same").is_none());
        assert!(set.get_for_scope(&bare_scope, "ws-same").is_none());
        assert_eq!(set.get_for_scope(&scope_none, "ws-global").map(|d| d.version()), Some(global_decl.version()));
        assert_eq!(set.get_for_scope(&scope_b, "ws-global").map(|d| d.version()), Some(global_decl.version()));

        // Empty replacement revokes only that owner's partition entries.
        set.replace_owner(&registry, &token_a, Vec::new()).unwrap();
        assert!(set.get_for_scope(&scope_a, "ws-same").is_none());
        assert!(set.get_for_scope(&scope_a, "ws-only-a").is_none());
        assert_eq!(set.get_for_scope(&scope_b, "ws-same").map(|d| d.version()), Some(decl_b.version()));
        assert_eq!(set.get_for_scope(&scope_a, "ws-global").map(|d| d.version()), Some(global_decl.version()));
        assert!(set.replace_owner(&registry, &owner_a, vec![declaration("ws-same")]).is_err());
        let _ = token_b;
    }

    #[test]
    fn w08_alias_collision_both_orders_global_priority_and_cutover() {
        let registry = ToolRegistry::new();

        // Order 1: global first -> scoped collision with global rejected with zero mutation.
        let set = DeferredToolSet::new();
        let global = set.create_owner();
        let global_x = declaration("ws-x");
        set.replace_owner(&registry, &global, vec![global_x.clone()]).unwrap();
        let scoped = set.create_scoped_owner(std::path::Path::new("/ws/a"));
        let keep = declaration("ws-keep");
        let scoped_tok = set.replace_owner(&registry, &scoped, vec![keep.clone()]).unwrap();
        let rev_before = set.snapshot().revision();
        assert!(set.replace_owner(&registry, &scoped_tok, vec![keep.clone(), declaration("ws-x")]).is_err());
        assert_eq!(set.snapshot().revision(), rev_before);
        let scope_a = scope_for_workspace(Some("/ws/a"));
        assert!(set.get_for_scope(&scope_a, "ws-x").map(|d| d.version()) == Some(global_x.version()));
        assert!(set.get_for_scope(&scope_a, "ws-keep").is_some());
        // Same-partition other-owner collision is also rejected without touching prior state.
        let other_scoped = set.create_scoped_owner(std::path::Path::new("/ws/a"));
        assert!(set.replace_owner(&registry, &other_scoped, vec![declaration("ws-keep")]).is_err());
        assert_eq!(set.get_for_scope(&scope_a, "ws-keep").map(|d| d.version()), Some(keep.version()));

        // Order 2: project first -> late global succeeds and wins any transient overlap.
        let set2 = DeferredToolSet::new();
        let project = set2.create_scoped_owner(std::path::Path::new("/ws/a"));
        let proj_x = declaration("ws-x");
        let proj_keep = declaration("ws-keep");
        let proj_tok = set2.replace_owner(&registry, &project, vec![proj_x.clone(), proj_keep.clone()]).unwrap();
        let scope_a2 = scope_for_workspace(Some("/ws/a"));
        assert_eq!(set2.get_for_scope(&scope_a2, "ws-x").map(|d| d.version()), Some(proj_x.version()));

        let global2 = set2.create_owner();
        let late_global_x = declaration("ws-x");
        let global2_tok = set2.replace_owner(&registry, &global2, vec![late_global_x.clone()]).expect("late global never blocked by scoped");
        assert_eq!(set2.get("ws-x").map(|d| d.version()), Some(late_global_x.version()));
        assert_eq!(set2.get_for_scope(&scope_a2, "ws-x").map(|d| d.version()), Some(late_global_x.version()));
        assert_eq!(set2.snapshot_for_scope(&scope_a2).get("ws-x").map(|d| d.version()), Some(late_global_x.version()));

        // Publisher cutover omits only colliding alias; non-colliding project tool stays.
        let proj_tok2 = set2.replace_owner(&registry, &proj_tok, vec![proj_keep.clone()]).unwrap();
        assert_eq!(set2.get_for_scope(&scope_a2, "ws-x").map(|d| d.version()), Some(late_global_x.version()));
        assert_eq!(set2.get_for_scope(&scope_a2, "ws-keep").map(|d| d.version()), Some(proj_keep.version()));

        // Global withdrawal permits later project re-admission; other workspace never sees project names.
        set2.replace_owner(&registry, &global2_tok, Vec::new()).unwrap();
        let proj_tok3 = set2.replace_owner(&registry, &proj_tok2, vec![proj_x.clone(), proj_keep.clone()]).unwrap();
        assert_eq!(set2.get_for_scope(&scope_a2, "ws-x").map(|d| d.version()), Some(proj_x.version()));
        let scope_b2 = scope_for_workspace(Some("/ws/b"));
        assert!(set2.get_for_scope(&scope_b2, "ws-keep").is_none());
        let _ = proj_tok3;
    }

    #[test]
    fn w08_lost_hint_withdrawal_and_live_selection_eligibility() {
        let set = DeferredToolSet::new();
        let registry = ToolRegistry::new();
        let project = set.create_scoped_owner(std::path::Path::new("/ws/a"));
        let decl = declaration("ws-pick");
        let sibling = declaration("ws-pick-sib");
        let token = set.replace_owner(&registry, &project, vec![decl.clone(), sibling.clone()]).unwrap();
        let scope_a = scope_for_workspace(Some("/ws/a"));
        let overlay = ToolOverlay::new();

        let selections = NativeToolSelections::new(SessionId("s-w08-sel".into()));
        selections.select(&decl, Some("mcp://schemas/ref".into())).unwrap();
        selections.select(&sibling, None).unwrap();
        let sel_snap = selections.snapshot();
        let deferred_snap = set.snapshot_for_scope(&scope_a);
        assert!(selections.resolve_selected_tool(&registry, &deferred_snap, "ws-pick", &overlay, None).is_some());
        assert_eq!(selections.resolve_eligible(&registry, &deferred_snap, &overlay, None).len(), 2);
        let projected = ProjectedNativeToolSet::new(sel_snap.iter().cloned().collect()).unwrap();
        assert!(projected.resolve_projected_tool(&registry, &deferred_snap, &sel_snap, "ws-pick", &overlay, None).is_some());

        // Live registry reservation blocks only that name at lookup; dropping the handle never releases it.
        let reservation = registry.reserve("ws-pick").unwrap();
        let fresh = set.snapshot_for_scope(&scope_a);
        assert!(selections.resolve_selected_tool(&registry, &fresh, "ws-pick", &overlay, None).is_none());
        let eligible = selections.resolve_eligible(&registry, &fresh, &overlay, None);
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].name(), "ws-pick-sib");
        drop(reservation);
        assert!(selections.resolve_selected_tool(&registry, &set.snapshot_for_scope(&scope_a), "ws-pick", &overlay, None).is_none());

        // Partial withdrawal without any hint/callback: fresh scope views and resolvers omit only withdrawn alias.
        set.replace_owner(&registry, &token, vec![sibling.clone()]).unwrap();
        assert!(set.get_for_scope(&scope_a, "ws-pick").is_none());
        let withdrawn_view = set.snapshot_for_scope(&scope_a);
        assert!(selections.resolve_selected_tool(&registry, &withdrawn_view, "ws-pick", &overlay, None).is_none());
        assert!(projected.resolve_projected_tool(&registry, &withdrawn_view, &sel_snap, "ws-pick", &overlay, None).is_none());
        assert!(selections.resolve_selected_tool(&registry, &withdrawn_view, "ws-pick-sib", &overlay, None).is_some());
        assert!(selections.snapshot().get("ws-pick").is_some(), "stale selection is omitted, never silently refreshed");
        assert!(set.replace_owner(&registry, &token, vec![decl]).is_err());
    }

    #[test]
    fn w08_presentation_policy_tool_mode_for_scope_seam() {
        struct GlobalOnly;
        impl DeferredToolPresentationPolicy for GlobalOnly {
            fn tool_mode(&self, deferred_name: &str) -> DeferredToolMode {
                if deferred_name == "ws-dyn" { DeferredToolMode::Dynamic } else { DeferredToolMode::Auto }
            }
            fn always_show_schema(&self) -> bool { false }
        }
        struct ScopedOverride;
        impl DeferredToolPresentationPolicy for ScopedOverride {
            fn tool_mode(&self, _deferred_name: &str) -> DeferredToolMode { DeferredToolMode::Auto }
            fn always_show_schema(&self) -> bool { true }
            fn tool_mode_for_scope(&self, scope: &Scope, deferred_name: &str) -> DeferredToolMode {
                let ws = scope.get_inherited(&crate::keys::SESSION_META).ok().flatten().and_then(|m| m.directory);
                if ws.as_deref() == Some(std::path::Path::new("/ws/a")) && deferred_name == "ws-native" {
                    DeferredToolMode::Native
                } else {
                    self.tool_mode(deferred_name)
                }
            }
        }

        let policy: Arc<dyn DeferredToolPresentationPolicy> = Arc::new(GlobalOnly);
        let scope_a = scope_for_workspace(Some("/ws/a"));
        assert_eq!(policy.tool_mode_for_scope(&scope_a, "ws-dyn"), DeferredToolMode::Dynamic);
        assert_eq!(policy.tool_mode_for_scope(&scope_a, "ws-native"), DeferredToolMode::Auto);

        let policy: Arc<dyn DeferredToolPresentationPolicy> = Arc::new(ScopedOverride);
        let scope_b = scope_for_workspace(Some("/ws/b"));
        assert_eq!(policy.tool_mode_for_scope(&scope_a, "ws-native"), DeferredToolMode::Native);
        assert_eq!(policy.tool_mode_for_scope(&scope_b, "ws-native"), DeferredToolMode::Auto);
        assert!(policy.always_show_schema());
    }
}
