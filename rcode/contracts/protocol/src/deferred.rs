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

struct DeferredToolSetState {
    revision: u64,
    owners: HashMap<u64, u64>,
    snapshot: DeferredToolSnapshot,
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
                }),
            }),
        }
    }

    pub fn create_owner(&self) -> DeferredToolOwnerToken {
        let owner_id = mint_nonzero(&NEXT_OWNER_ID, "deferred owner identity")
            .expect("process-unique deferred owner id space exhausted");
        let generation = mint_nonzero(&NEXT_OWNER_GENERATION, "deferred owner generation")
            .expect("process-unique deferred generation space exhausted");
        lock_unpoisoned(&self.inner.state).owners.insert(owner_id, generation);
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
        if !Arc::ptr_eq(&self.inner.identity, &token.set_identity)
            || guard.owners.get(&token.owner_id).copied() != Some(token.generation)
        {
            return Err(external_error("invalid or stale deferred owner token"));
        }
        for declaration in &declarations {
            if let Some((existing_owner, _)) = guard.snapshot.entries.get(declaration.name()) {
                if *existing_owner != token.owner_id {
                    return Err(external_error("deferred tool name owned by another owner"));
                }
            }
        }
        let next_revision = guard
            .revision
            .checked_add(1)
            .ok_or_else(|| limit_error("deferred set revision"))?;

        let mut next_entries: BTreeMap<String, (u64, DeferredToolDeclaration)> = guard
            .snapshot
            .entries
            .iter()
            .filter(|(_, (owner_id, _))| *owner_id != token.owner_id)
            .map(|(name, (owner_id, declaration))| (name.clone(), (*owner_id, declaration.clone())))
            .collect();
        for declaration in declarations {
            next_entries.insert(declaration.name().to_string(), (token.owner_id, declaration));
        }
        let retired_snapshot = guard.snapshot.clone();
        guard.owners.insert(token.owner_id, next_owner_generation);
        guard.revision = next_revision;
        guard.snapshot = DeferredToolSnapshot {
            revision: next_revision,
            entries: Arc::new(next_entries),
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
}

impl ProjectedNativeToolSet {
    pub fn new(projected: Vec<NativeToolSelection>) -> CoreResult<Self> {
        let mut entries = BTreeMap::new();
        for selection in projected {
            if !crate::tools::valid_epoch_definition(&selection.definition) {
                return Err(external_error("invalid projected native tool definition"));
            }
            if entries.insert(selection.name.clone(), selection).is_some() {
                return Err(external_error("duplicate projected native tool name"));
            }
        }
        Ok(Self { entries })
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
}
