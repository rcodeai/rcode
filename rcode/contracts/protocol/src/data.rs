//! Shared/local roots, namespaced small-data contracts and session-data access
//! (`PROTO-API-15`, `PROTO-API-06`, `PROTO-INV-06`).
//!
//! This module is deliberately zero-I/O: storage, in-process namespace serialization gates, and
//! durability are implemented by `rcode-data-store` and `rcode-session-store`; stores never acquire
//! cross-process namespace locks (`PROTO-INV-06`).
//!
//! Workspace storage layout (`PROTO-API-15`, `PROTO-DEC-20`): default root-backed JSONL stores
//! live under `<DataRoot>/workspaces/<uuid-v4>/{metadata.json, data_store/namespaces/,
//! sessions/<session_id>/meta.json}`. Storage keys are UUIDs only, with no persisted
//! directory-to-UUID or session-to-workspace index. Persisted session `meta.json` holds no
//! authoritative directory: loaded `SessionMeta.directory` projects from the containing
//! workspace's `metadata.json.directory`. Default stores never read, migrate or delete legacy
//! `local/sessions` JSONL (legacy files and path-hash records stay inert and never revive
//! sessions or opt-in). Custom `session_store.data_dir` and memory stores remain independent and
//! keep the default unsupported `move_session`/`relocate_workspace`; only the direct default
//! store rejects `SessionMeta.directory == None` on `create_session` (controller creation with a
//! missing cwd resolves the process cwd).
//!
//! Durable project-data identity and relocation stability (`CTR-INV-17`): durable project data
//! (session metadata/history/journals/sidecars/recovery state, workspace `data_store/namespaces`,
//! project MCP manual-enable records and other persistent workspace/session-owned data) uses the
//! stable workspace UUID and/or `SessionId` for durable placement; project paths, path-derived
//! hashes/digests and path-resolved defaults never serve as durable placement, identity-digest
//! inputs or invalidation triggers. Canonical paths remain metadata values, user-configured
//! values, live lookup/scopes (`WorkspaceScopes`, projections, deferred-tool partitions),
//! runtime containment and exact-path security trust; trust and layer grants are rechecked at the
//! new exact path and never copied or inferred from retained project data. Whole-workspace
//! `relocate` updates only `metadata.json.directory` under the gate, keeps the workspace UUID
//! and root unchanged, and performs zero rewriting, removal or invalidation of session files,
//! `prompt-cache.json` sidecars, namespaces or MCP enable records. Only an explicit
//! `move_session` transfer to another workspace UUID clears that session's disposable
//! `prompt-cache.json` (same-workspace no-op never clears), and it must establish durable target
//! workspace parent entries (including the synced parent entry linking the destination UUID
//! root) before source transfer, retirement or deletion. Transaction `ensure`/`relocate` report
//! a post-commit required directory-sync failure through `MoveOutcome.durability_warning`
//! without rollback, retry or error; public `WorkspaceStorage::ensure` retains its entry result
//! and logs a value-free warning instead. `WorkspaceStorage` owns serialization through one
//! held-gate `transaction()`, and `SessionStore` move primitives check affected sessions through
//! their own per-`SessionId` try-locks (never waiting on a lease while holding the transaction),
//! with no composition-injected mutex, sibling-crate dependency, `DataStore`/
//! `SessionController`/Core change.

use crate::{
    AgentId, OperationContext, OperationResult, SessionId, SessionLease, SessionMeta,
};
use rcode_core::{CoreError, CoreResult, Scope};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Maximum UTF-8 key length; keys are nonempty and NUL-free.
pub const DATA_KEY_MAX_BYTES: usize = 512;
/// Maximum compact JSON value bytes.
pub const DATA_VALUE_MAX_BYTES: usize = 1_048_576;
/// Maximum keys in one namespace.
pub const DATA_NAMESPACE_MAX_KEYS: usize = 8_192;
/// Maximum encoded namespace snapshot bytes.
pub const DATA_NAMESPACE_MAX_BYTES: usize = 16_777_216;

/// Selects the configured shared or local root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataScope {
    Shared,
    Local,
}

/// Immutable absolute data root selected before configuration source preparation.
///
/// Spec: PROTO-API-15
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DataRoot {
    path: PathBuf,
}

impl DataRoot {
    /// Wraps one non-empty absolute lexical path without expansion, canonicalization, or I/O.
    ///
    /// Spec: PROTO-API-15
    pub fn new(path: PathBuf) -> CoreResult<Self> {
        let bytes = path.as_os_str().as_encoded_bytes();
        if bytes.is_empty() || bytes.first() == Some(&b'~') || !path.is_absolute() {
            return Err(invalid_data_root());
        }
        Ok(Self { path })
    }

    /// Returns the stored absolute path verbatim.
    ///
    /// Spec: PROTO-API-15
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Pure selector for the single immutable data root.
    ///
    /// Precedence: `argument` > non-empty `environment` > `injected` > `home/.rcode`.
    /// A leading `~` or `~/...` (native Windows `~\...`) expands only from the supplied `home`.
    ///
    /// Spec: PROTO-API-15
    pub fn resolve(
        argument: Option<&Path>,
        environment: Option<&Path>,
        injected: Option<&DataRoot>,
        home: Option<&Path>,
    ) -> CoreResult<Option<DataRoot>> {
        let explicit = match (argument, environment) {
            (Some(raw), _) => Some(expand_explicit_root(raw, home)?),
            (None, Some(raw)) if !raw.as_os_str().is_empty() => {
                Some(expand_explicit_root(raw, home)?)
            }
            (None, _) => None,
        };
        if let Some(root) = explicit {
            if let Some(existing) = injected {
                if existing != &root {
                    return Err(invalid_data_root());
                }
            }
            return Ok(Some(root));
        }
        if let Some(existing) = injected {
            return Ok(Some(existing.clone()));
        }
        match home {
            Some(home) => DataRoot::new(home.join(".rcode")).map(Some),
            None => Ok(None),
        }
    }
}

fn invalid_data_root() -> CoreError {
    CoreError::Config("invalid data root".to_string())
}

/// Pure home-tilde path expansion without I/O or environment access (`PROTO-API-15`, `CTR-INV-18`).
///
/// Expands bare `~` and `~/...` (plus `~\...` on Windows) strictly against `home`, stripping
/// repeated leading separators after `~/` so `home.join` never replaces `home` with a rooted path.
/// `~user` forms and non-tilde paths are returned unchanged. Missing `home` for a bare `~` or
/// `~/...` path fails closed with `CoreError::Config`.
pub fn expand_tilde(raw: &Path, home: Option<&Path>) -> CoreResult<PathBuf> {
    let mut components = raw.components();
    let is_home_tilde = matches!(
        components.next(),
        Some(std::path::Component::Normal(part)) if part == "~"
    );
    if !is_home_tilde {
        return Ok(raw.to_path_buf());
    }
    let home = home.ok_or_else(|| {
        CoreError::Config("cannot expand '~': home directory is unavailable".to_string())
    })?;
    let rest = raw.strip_prefix("~").map_err(|_| {
        CoreError::Config("cannot expand '~': invalid tilde path".to_string())
    })?;
    if rest.as_os_str().is_empty() {
        return Ok(home.to_path_buf());
    }
    // Strip any leading root/separator components defensively so `join` stays inside `home`.
    let mut joined = home.to_path_buf();
    for component in rest.components() {
        if !matches!(component, std::path::Component::RootDir) {
            joined.push(component.as_os_str());
        }
    }
    Ok(joined)
}

/// Convenience wrapper over [`expand_tilde`] for `&str` paths (`PROTO-API-15`, `CTR-INV-18`).
pub fn expand_tilde_str(raw: &str, home: Option<&Path>) -> CoreResult<PathBuf> {
    expand_tilde(Path::new(raw), home)
}

fn expand_explicit_root(raw: &Path, home: Option<&Path>) -> CoreResult<DataRoot> {
    if raw.as_os_str().as_encoded_bytes().first() == Some(&b'~') {
        let mut components = raw.components();
        let bare = matches!(
            components.next(),
            Some(std::path::Component::Normal(part)) if part.to_str() == Some("~")
        );
        if !bare {
            return Err(invalid_data_root());
        }
        let expanded = expand_tilde(raw, home).map_err(|_| invalid_data_root())?;
        return DataRoot::new(expanded);
    }
    DataRoot::new(raw.to_path_buf())
}

/// Opaque validated data namespace spelling.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DataNamespace(String);

impl DataNamespace {
    /// Parses and validates one complete dotted namespace.
    ///
    /// Spec: PROTO-API-15
    pub fn parse(raw: &str) -> CoreResult<Self> {
        if raw.is_empty() || raw.len() > 128 {
            return Err(invalid_data_namespace());
        }
        let mut segments = 0usize;
        for segment in raw.split('.') {
            segments += 1;
            if segments > 8 || !valid_namespace_segment(segment) {
                return Err(invalid_data_namespace());
            }
        }
        if segments == 0 {
            return Err(invalid_data_namespace());
        }
        Ok(Self(raw.to_string()))
    }

    /// Joins one valid owner segment with one to seven valid name segments.
    ///
    /// Spec: PROTO-API-15
    pub fn new(owner: &str, name: &str) -> CoreResult<Self> {
        if !valid_namespace_segment(owner) {
            return Err(invalid_data_namespace());
        }
        let mut name_segments = 0usize;
        for segment in name.split('.') {
            name_segments += 1;
            if name_segments > 7 || !valid_namespace_segment(segment) {
                return Err(invalid_data_namespace());
            }
        }
        if name_segments == 0 || owner.len() + 1 + name.len() > 128 {
            return Err(invalid_data_namespace());
        }
        Self::parse(&format!("{owner}.{name}"))
    }

    /// Returns the exact validated spelling.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DataNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for DataNamespace {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

fn invalid_data_namespace() -> CoreError {
    CoreError::Config("invalid data namespace".to_string())
}

fn valid_namespace_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes[1..].iter().all(|byte| {
        (*byte).is_ascii_lowercase()
            || (*byte).is_ascii_digit()
            || *byte == b'_'
            || *byte == b'-'
    })
}

/// Identifies session-wide or per-agent small data inside the bound session.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SessionDataOwner {
    Session,
    Agent(AgentId),
}

/// A present JSON value (including JSON `null`) and its nonzero revision.
#[derive(Clone, PartialEq)]
pub struct DataEntry {
    pub value: Value,
    pub revision: u64,
}

impl fmt::Debug for DataEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataEntry")
            .field("value", &"<redacted>")
            .field("revision", &self.revision)
            .finish()
    }
}

/// CAS precondition evaluated under the namespace commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataExpectation {
    Any,
    Absent,
    Revision(u64),
}

/// Actual committed mutation description.
#[derive(Debug, Clone, PartialEq)]
pub enum DataApplied {
    Set(DataEntry),
    Removed,
    Cleared { removed: usize },
}

/// Committed post-state description.
#[derive(Debug, Clone, PartialEq)]
pub struct DataCommit {
    pub applied: DataApplied,
}

/// Result of one conditional namespace mutation.
#[derive(Debug)]
pub enum DataMutationOutcome {
    Applied(DataCommit),
    Unchanged,
    Conflict { current: Option<DataEntry> },
    CommittedDurabilityFailure { commit: DataCommit, source: CoreError },
}

/// Root service contract for shared/local roots, extension directories and global namespaced
/// small data. Raw methods are object-safe and never accept callbacks. Global same-namespace
/// operations are serialized by in-process per-namespace gates within the single process holding
/// lifetime `DataRoot` ownership (never cross-process namespace locks), and readers in that
/// process observe complete committed snapshots (`PROTO-INV-06`).
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait DataStore: Send + Sync {
    /// Returns the activated immutable data root used to derive the fixed shared/local subtrees.
    ///
    /// Spec: PROTO-API-15
    fn data_root(&self) -> CoreResult<DataRoot>;

    async fn extension_dir(&self, scope: DataScope, extension: &str) -> CoreResult<PathBuf>;

    async fn get(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>>;

    async fn contains(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool>;

    async fn keys(&self, scope: DataScope, namespace: &DataNamespace)
        -> CoreResult<Vec<String>>;

    async fn set(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome>;

    async fn remove(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome>;

    async fn clear(
        &self,
        scope: DataScope,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome>;

    fn current_session_data(&self, scope: &Scope) -> CoreResult<Arc<dyn SessionDataCapability>>;

    async fn open_session_data(
        &self,
        scope: &Scope,
        session_id: &SessionId,
    ) -> CoreResult<Box<dyn SessionDataAccess>>;
}

/// Public committed-move result (`PROTO-API-15`).
///
/// `value` is the existing committed result (workspace entry, session metadata, or
/// daemon-projected DTO). `durability_warning` is `true` only when a real move committed its
/// authoritative rename/publication and a subsequent required directory sync failed; the
/// committed result remains authoritative and must not be rolled back, retried, or reported as an
/// error. It is `false` for full success and no-op moves; a pre-commit failure remains an error
/// with no mutation. No-op moves retain the current committed value with `false`.
///
/// Spec: PROTO-API-15
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveOutcome<T> {
    pub value: T,
    pub durability_warning: bool,
}

/// Closed metadata record persisted at
/// `<DataRoot>/workspaces/<uuid-v4>/metadata.json`.
///
/// `directory` is the bound canonical absolute workspace directory and the sole durable source of
/// loaded `SessionMeta.directory` for sessions under that workspace.
///
/// Spec: PROTO-API-15
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceStorageMetadata {
    pub directory: PathBuf,
}

/// Resolved workspace storage identity.
///
/// `id` is the lowercase hyphenated UUIDv4 directory name, `directory` is the canonical absolute
/// bound path from `metadata.json`, and `root` is the absolute
/// `<DataRoot>/workspaces/<id>` directory containing `metadata.json`,
/// `data_store/namespaces/` and direct session directories `sessions/<session_id>/` (with
/// `meta.json` directly inside). Plain Rust DTO, not wire; Protocol gains no `uuid` dependency.
///
/// Spec: PROTO-API-15
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceStorageEntry {
    pub id: String,
    pub directory: PathBuf,
    pub root: PathBuf,
}

/// Root service contract for UUID workspace storage (`PROTO-API-15`).
///
/// Implemented by the concrete `rcode-data-store` `DataStore` and registered on root `Services`
/// alongside `Arc<dyn DataStore>` during `init`, never shadowed on a child `Scope`. The store
/// owns all workspace-storage serialization; public `lookup`, `list` and `ensure` acquire the
/// workspace gate, and `relocate` is reachable only through a [`WorkspaceStorageTransaction`].
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait WorkspaceStorage: Send + Sync {
    /// Resolves the workspace bound to a nonempty canonical absolute directory, creating nothing.
    async fn lookup(&self, directory: &Path) -> CoreResult<Option<WorkspaceStorageEntry>>;

    /// Lists bound workspaces sorted ascending by `(directory, id)`.
    async fn list(&self) -> CoreResult<Vec<WorkspaceStorageEntry>>;

    /// Returns the workspace bound to a canonical absolute directory, lazily creating one. A
    /// committed publication whose required directory sync failed still returns the entry and
    /// logs one value-free warning; this public return type is unchanged.
    async fn ensure(&self, directory: &Path) -> CoreResult<WorkspaceStorageEntry>;

    /// Acquires and holds the workspace gate once, returning a single-owner transaction object.
    async fn transaction(&self) -> CoreResult<Box<dyn WorkspaceStorageTransaction>>;

    /// Returns a namespace handle bound to stable UUID `entry.root`
    /// (`<entry.root>/data_store/namespaces`); rejects foreign/mismatched entries and stays valid
    /// across path-only relocation. Project paths never select or invalidate namespace data; for
    /// MCP project records the UUID selects namespace placement only and `identity_digest` binds
    /// only `local_id` plus configured service fields (`CTR-INV-17`).
    fn workspace_namespaces(
        &self,
        entry: &WorkspaceStorageEntry,
    ) -> CoreResult<Arc<dyn WorkspaceNamespaces>>;
}

/// Workspace storage transaction holding one acquisition of the root store's workspace gate.
///
/// Every method operates under that single held gate and commits before returning; dropping the
/// transaction releases the gate. `relocate` exists only on the transaction; both `ensure` and
/// `relocate` return `MoveOutcome<WorkspaceStorageEntry>` while public `WorkspaceStorage::ensure`
/// retains its entry return and logs a value-free warning.
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait WorkspaceStorageTransaction: Send {
    async fn list(&mut self) -> CoreResult<Vec<WorkspaceStorageEntry>>;
    async fn ensure(
        &mut self,
        directory: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>>;
    /// Atomically rewrites only `metadata.json.directory` under the single held gate, preserving
    /// workspace UUID/root and leaving session files, `prompt-cache.json`, namespaces and MCP
    /// enable records byte-intact (`CTR-INV-17`). `from == to` returns the current entry with
    /// `durability_warning == false`; destination trust is rechecked at `to` and never copied.
    async fn relocate(
        &mut self,
        from: &Path,
        to: &Path,
    ) -> CoreResult<MoveOutcome<WorkspaceStorageEntry>>;
}

/// Workspace-bound namespaced small-data surface over `<entry.root>/data_store/namespaces`.
///
/// Applies exact `DataStore` CAS/revision/size-limit/fail-closed semantics (`PROTO-INV-06`) minus
/// `DataScope`; each operation revalidates the workspace binding under the workspace gate.
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait WorkspaceNamespaces: Send + Sync {
    async fn get(&self, namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>>;
    async fn contains(&self, namespace: &DataNamespace, key: &str) -> CoreResult<bool>;
    async fn keys(&self, namespace: &DataNamespace) -> CoreResult<Vec<String>>;
    async fn set(
        &self,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome>;
    async fn remove(
        &self,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome>;
    async fn clear(&self, namespace: &DataNamespace) -> CoreResult<DataMutationOutcome>;
}

/// Root move-ownership service for workspace and session moves (`PROTO-API-15`).
///
/// Owned and registered by `agent_runtime`, never shadowed on a child `Scope`. It is the single
/// owner operation for user-facing workspace and session moves: admission excludes every
/// live/loaded session in the affected workspace or target session, and it publishes at most one
/// root-scoped notification only after a committed real change (unchanged even when
/// `MoveOutcome.durability_warning` is true). User moves delegate to
/// `SessionStore::relocate_workspace` / `SessionStore::move_session`.
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait WorkspaceMoves: Send + Sync {
    async fn move_workspace(
        &self,
        operation: OperationContext,
        from: &Path,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<WorkspaceStorageEntry>>>;

    async fn move_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        to: &Path,
    ) -> CoreResult<OperationResult<MoveOutcome<SessionMeta>>>;
}

/// Revocable, data-only session capability bound into active runtime participant scopes.
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait SessionDataCapability: Send + Sync {
    fn session_id(&self) -> &SessionId;

    async fn data_get(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>>;

    async fn data_contains(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool>;

    async fn data_keys(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>>;

    async fn data_set(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome>;

    async fn data_remove(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome>;

    async fn data_clear(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome>;
}

/// Concrete revocable data-only capability wrapper; all clones share one revocation flag.
///
/// Spec: PROTO-API-15
pub struct SessionDataGrant {
    lease: Arc<dyn SessionLease>,
    revoked: Arc<AtomicBool>,
}

impl SessionDataGrant {
    /// Wraps a full session lease in a revocable data-only capability and returns its revoker.
    pub fn new(lease: Arc<dyn SessionLease>) -> (Arc<dyn SessionDataCapability>, SessionDataRevoker) {
        let revoked = Arc::new(AtomicBool::new(false));
        let grant = Arc::new(Self {
            lease,
            revoked: Arc::clone(&revoked),
        });
        let capability: Arc<dyn SessionDataCapability> = grant;
        (capability, SessionDataRevoker { revoked })
    }

    fn ensure_active(&self) -> CoreResult<()> {
        if self.revoked.load(Ordering::Acquire) {
            Err(CoreError::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// Idempotent revocation handle shared with a `SessionDataGrant`.
///
/// Spec: PROTO-API-15
pub struct SessionDataRevoker {
    revoked: Arc<AtomicBool>,
}

impl SessionDataRevoker {
    /// Revokes the capability; subsequent operations return `CoreError::Cancelled` without
    /// calling the underlying lease.
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
    }

    /// Reports whether the capability has been revoked.
    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }
}

#[async_trait::async_trait]
impl SessionDataCapability for SessionDataGrant {
    fn session_id(&self) -> &SessionId {
        self.lease.session_id()
    }

    async fn data_get(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>> {
        self.ensure_active()?;
        self.lease.data_get(owner, namespace, key).await
    }

    async fn data_contains(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool> {
        self.ensure_active()?;
        self.lease.data_contains(owner, namespace, key).await
    }

    async fn data_keys(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>> {
        self.ensure_active()?;
        self.lease.data_keys(owner, namespace).await
    }

    async fn data_set(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.ensure_active()?;
        self.lease
            .data_set(owner, namespace, key, expectation, value)
            .await
    }

    async fn data_remove(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.ensure_active()?;
        self.lease
            .data_remove(owner, namespace, key, expectation)
            .await
    }

    async fn data_clear(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome> {
        self.ensure_active()?;
        self.lease.data_clear(owner, namespace).await
    }
}

/// Owner/namespace-bound session-data mutation surface used by durable mailbox/artifact APIs.
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait SessionDataMutation: Send + Sync {
    fn session_id(&self) -> &SessionId;

    async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>>;

    async fn contains(&self, key: &str) -> CoreResult<bool>;

    async fn keys(&self) -> CoreResult<Vec<String>>;

    async fn set(
        &self,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome>;

    async fn remove(
        &self,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome>;

    async fn clear(&self) -> CoreResult<DataMutationOutcome>;
}

/// Concrete `SessionDataMutation` binding one revocable capability to an owner and namespace.
///
/// Spec: PROTO-API-15
pub struct SessionDataBinding {
    capability: Arc<dyn SessionDataCapability>,
    owner: SessionDataOwner,
    namespace: DataNamespace,
}

impl SessionDataBinding {
    pub fn new(
        capability: Arc<dyn SessionDataCapability>,
        owner: SessionDataOwner,
        namespace: DataNamespace,
    ) -> Self {
        Self {
            capability,
            owner,
            namespace,
        }
    }
}

#[async_trait::async_trait]
impl SessionDataMutation for SessionDataBinding {
    fn session_id(&self) -> &SessionId {
        self.capability.session_id()
    }

    async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>> {
        self.capability
            .data_get(&self.owner, &self.namespace, key)
            .await
    }

    async fn contains(&self, key: &str) -> CoreResult<bool> {
        self.capability
            .data_contains(&self.owner, &self.namespace, key)
            .await
    }

    async fn keys(&self) -> CoreResult<Vec<String>> {
        self.capability.data_keys(&self.owner, &self.namespace).await
    }

    async fn set(
        &self,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome> {
        self.capability
            .data_set(&self.owner, &self.namespace, key, expectation, value)
            .await
    }

    async fn remove(
        &self,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome> {
        self.capability
            .data_remove(&self.owner, &self.namespace, key, expectation)
            .await
    }

    async fn clear(&self) -> CoreResult<DataMutationOutcome> {
        self.capability
            .data_clear(&self.owner, &self.namespace)
            .await
    }
}

/// Raw session-data access bound to one exact session lease. Every operation delegates once to
/// the bound lease; borrowed handles never release the turn lease.
///
/// Spec: PROTO-API-15
#[async_trait::async_trait]
pub trait SessionDataAccess: Send + Sync {
    fn session_id(&self) -> &SessionId;

    async fn data_get(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<Option<DataEntry>>;

    async fn data_contains(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
    ) -> CoreResult<bool>;

    async fn data_keys(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<Vec<String>>;

    async fn data_set(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
        value: Value,
    ) -> CoreResult<DataMutationOutcome>;

    async fn data_remove(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
        key: &str,
        expectation: DataExpectation,
    ) -> CoreResult<DataMutationOutcome>;

    async fn data_clear(
        &self,
        owner: &SessionDataOwner,
        namespace: &DataNamespace,
    ) -> CoreResult<DataMutationOutcome>;

    async fn close(self: Box<Self>) -> CoreResult<()>;
}

fn data_encoding_error() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "failed to encode data value".to_string(),
    }
}

fn data_decoding_error() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "failed to decode data value".to_string(),
    }
}

fn encode_data_value<T: Serialize>(value: &T) -> CoreResult<Value> {
    serde_json::to_value(value).map_err(|_| data_encoding_error())
}

fn decode_data_value<T: DeserializeOwned>(value: Value) -> CoreResult<T> {
    serde_json::from_value(value).map_err(|_| data_decoding_error())
}

/// Typed convenience over a global `DataStore` binding.
///
/// Spec: PROTO-API-15
pub struct DataMap<T> {
    store: Arc<dyn DataStore>,
    scope: DataScope,
    namespace: DataNamespace,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Serialize + DeserializeOwned + Send + Sync> DataMap<T> {
    pub fn new(store: Arc<dyn DataStore>, scope: DataScope, namespace: DataNamespace) -> Self {
        Self {
            store,
            scope,
            namespace,
            _marker: PhantomData,
        }
    }

    pub async fn get(&self, key: &str) -> CoreResult<Option<T>> {
        let entry = self.store.get(self.scope, &self.namespace, key).await?;
        entry.map(|entry| decode_data_value(entry.value)).transpose()
    }

    pub async fn set(&self, key: &str, value: &T) -> CoreResult<DataMutationOutcome> {
        let value = encode_data_value(value)?;
        self.store
            .set(
                self.scope,
                &self.namespace,
                key,
                DataExpectation::Any,
                value,
            )
            .await
    }

    pub async fn remove(&self, key: &str) -> CoreResult<DataMutationOutcome> {
        self.store
            .remove(self.scope, &self.namespace, key, DataExpectation::Any)
            .await
    }

    pub async fn contains(&self, key: &str) -> CoreResult<bool> {
        self.store.contains(self.scope, &self.namespace, key).await
    }

    pub async fn keys(&self) -> CoreResult<Vec<String>> {
        self.store.keys(self.scope, &self.namespace).await
    }

    /// One optimistic CAS attempt. The callback runs once outside any storage lock and the
    /// operation is never retried automatically.
    ///
    /// Spec: PROTO-API-15
    pub async fn update(
        &self,
        key: &str,
        update: impl FnOnce(Option<T>) -> CoreResult<Option<T>> + Send,
    ) -> CoreResult<DataMutationOutcome> {
        let current = self.store.get(self.scope, &self.namespace, key).await?;
        match current {
            None => match update(None)? {
                None => Ok(DataMutationOutcome::Unchanged),
                Some(value) => {
                    let value = encode_data_value(&value)?;
                    self.store
                        .set(
                            self.scope,
                            &self.namespace,
                            key,
                            DataExpectation::Absent,
                            value,
                        )
                        .await
                }
            },
            Some(entry) => {
                let revision = entry.revision;
                let current_value = decode_data_value::<T>(entry.value)?;
                match update(Some(current_value))? {
                    None => {
                        self.store
                            .remove(
                                self.scope,
                                &self.namespace,
                                key,
                                DataExpectation::Revision(revision),
                            )
                            .await
                    }
                    Some(value) => {
                        let value = encode_data_value(&value)?;
                        self.store
                            .set(
                                self.scope,
                                &self.namespace,
                                key,
                                DataExpectation::Revision(revision),
                                value,
                            )
                            .await
                    }
                }
            }
        }
    }

    pub async fn clear(&self) -> CoreResult<DataMutationOutcome> {
        self.store.clear(self.scope, &self.namespace).await
    }
}

/// Typed convenience over one bound `SessionDataAccess` and owner/namespace pair.
///
/// Spec: PROTO-API-15
pub struct SessionDataMap<'a, T> {
    access: &'a dyn SessionDataAccess,
    owner: SessionDataOwner,
    namespace: DataNamespace,
    _marker: PhantomData<fn() -> T>,
}

impl<'a, T: Serialize + DeserializeOwned + Send + Sync> SessionDataMap<'a, T> {
    pub fn new(
        access: &'a dyn SessionDataAccess,
        owner: SessionDataOwner,
        namespace: DataNamespace,
    ) -> Self {
        Self {
            access,
            owner,
            namespace,
            _marker: PhantomData,
        }
    }

    pub async fn get(&self, key: &str) -> CoreResult<Option<T>> {
        let entry = self
            .access
            .data_get(&self.owner, &self.namespace, key)
            .await?;
        entry.map(|entry| decode_data_value(entry.value)).transpose()
    }

    pub async fn set(&self, key: &str, value: &T) -> CoreResult<DataMutationOutcome> {
        let value = encode_data_value(value)?;
        self.access
            .data_set(
                &self.owner,
                &self.namespace,
                key,
                DataExpectation::Any,
                value,
            )
            .await
    }

    pub async fn remove(&self, key: &str) -> CoreResult<DataMutationOutcome> {
        self.access
            .data_remove(&self.owner, &self.namespace, key, DataExpectation::Any)
            .await
    }

    pub async fn contains(&self, key: &str) -> CoreResult<bool> {
        self.access
            .data_contains(&self.owner, &self.namespace, key)
            .await
    }

    pub async fn keys(&self) -> CoreResult<Vec<String>> {
        self.access
            .data_keys(&self.owner, &self.namespace)
            .await
    }

    /// One optimistic CAS attempt. The callback runs once outside any storage lock and the
    /// operation is never retried automatically.
    ///
    /// Spec: PROTO-API-15
    pub async fn update(
        &self,
        key: &str,
        update: impl FnOnce(Option<T>) -> CoreResult<Option<T>> + Send,
    ) -> CoreResult<DataMutationOutcome> {
        let current = self
            .access
            .data_get(&self.owner, &self.namespace, key)
            .await?;
        match current {
            None => match update(None)? {
                None => Ok(DataMutationOutcome::Unchanged),
                Some(value) => {
                    let value = encode_data_value(&value)?;
                    self.access
                        .data_set(
                            &self.owner,
                            &self.namespace,
                            key,
                            DataExpectation::Absent,
                            value,
                        )
                        .await
                }
            },
            Some(entry) => {
                let revision = entry.revision;
                let current_value = decode_data_value::<T>(entry.value)?;
                match update(Some(current_value))? {
                    None => {
                        self.access
                            .data_remove(
                                &self.owner,
                                &self.namespace,
                                key,
                                DataExpectation::Revision(revision),
                            )
                            .await
                    }
                    Some(value) => {
                        let value = encode_data_value(&value)?;
                        self.access
                            .data_set(
                                &self.owner,
                                &self.namespace,
                                key,
                                DataExpectation::Revision(revision),
                                value,
                            )
                            .await
                    }
                }
            }
        }
    }

    pub async fn clear(&self) -> CoreResult<DataMutationOutcome> {
        self.access
            .data_clear(&self.owner, &self.namespace)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{keys, DialogMessage, SessionLease};
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::task::{Context, Poll, Wake, Waker};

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
            Poll::Pending => panic!("protocol data mock must complete on the first poll"),
        }
    }

    fn ns(raw: &str) -> DataNamespace {
        DataNamespace::parse(raw).unwrap()
    }

    fn test_root(name: &str) -> PathBuf {
        if cfg!(windows) {
            PathBuf::from(format!("C:\\rcode-test\\{name}"))
        } else {
            PathBuf::from(format!("/rcode-test/{name}"))
        }
    }

    fn assert_value_free_config<T>(result: CoreResult<T>, forbidden: &str) {
        let error = result.err().expect("expected value-free config error");
        assert!(matches!(error, CoreError::Config(_)));
        assert!(!error.to_string().contains(forbidden));
        assert!(!format!("{error:?}").contains(forbidden));
    }

    #[derive(Default)]
    struct MemoryData {
        entries: Mutex<HashMap<(String, String, String), DataEntry>>,
    }

    impl MemoryData {
        fn key(owner: &str, namespace: &DataNamespace, key: &str) -> (String, String, String) {
            (owner.to_string(), namespace.as_str().to_string(), key.to_string())
        }

        fn get(
            &self,
            owner: &str,
            namespace: &DataNamespace,
            key: &str,
        ) -> CoreResult<Option<DataEntry>> {
            Ok(self
                .entries
                .lock()
                .unwrap()
                .get(&Self::key(owner, namespace, key))
                .cloned())
        }

        fn contains(
            &self,
            owner: &str,
            namespace: &DataNamespace,
            key: &str,
        ) -> CoreResult<bool> {
            Ok(self
                .entries
                .lock()
                .unwrap()
                .contains_key(&Self::key(owner, namespace, key)))
        }

        fn keys(&self, owner: &str, namespace: &DataNamespace) -> CoreResult<Vec<String>> {
            let entries = self.entries.lock().unwrap();
            let mut keys = Vec::new();
            for entry in entries.keys() {
                if entry.0.as_str() == owner && entry.1.as_str() == namespace.as_str() {
                    keys.push(entry.2.clone());
                }
            }
            keys.sort();
            Ok(keys)
        }

        fn set(
            &self,
            owner: &str,
            namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
            value: Value,
        ) -> CoreResult<DataMutationOutcome> {
            let mut entries = self.entries.lock().unwrap();
            let entry_key = Self::key(owner, namespace, key);
            let current = entries.get(&entry_key).cloned();
            let allowed = match expectation {
                DataExpectation::Any => true,
                DataExpectation::Absent => current.is_none(),
                DataExpectation::Revision(revision) => {
                    current.as_ref().map(|entry| entry.revision) == Some(revision)
                }
            };
            if !allowed {
                return Ok(DataMutationOutcome::Conflict { current });
            }
            let revision = match current {
                Some(entry) => entry.revision.checked_add(1).ok_or_else(|| {
                    CoreError::LimitExceeded {
                        resource: "data revision".to_string(),
                        limit: usize::MAX,
                    }
                })?,
                None => 1,
            };
            let entry = DataEntry { value, revision };
            entries.insert(entry_key, entry.clone());
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }))
        }

        fn remove(
            &self,
            owner: &str,
            namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
        ) -> CoreResult<DataMutationOutcome> {
            let mut entries = self.entries.lock().unwrap();
            let entry_key = Self::key(owner, namespace, key);
            let current = entries.get(&entry_key).cloned();
            let allowed = match expectation {
                DataExpectation::Any => current.is_some(),
                DataExpectation::Absent => current.is_none(),
                DataExpectation::Revision(revision) => {
                    current.as_ref().map(|entry| entry.revision) == Some(revision)
                }
            };
            if !allowed {
                return Ok(if expectation == DataExpectation::Any && current.is_none() {
                    DataMutationOutcome::Unchanged
                } else {
                    DataMutationOutcome::Conflict { current }
                });
            }
            if current.is_none() {
                return Ok(DataMutationOutcome::Unchanged);
            }
            entries.remove(&entry_key);
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Removed,
            }))
        }

        fn clear(
            &self,
            owner: &str,
            namespace: &DataNamespace,
        ) -> CoreResult<DataMutationOutcome> {
            let mut entries = self.entries.lock().unwrap();
            let before = entries.len();
            entries.retain(|entry, _| {
                !(entry.0.as_str() == owner && entry.1.as_str() == namespace.as_str())
            });
            let removed = before - entries.len();
            if removed == 0 {
                Ok(DataMutationOutcome::Unchanged)
            } else {
                Ok(DataMutationOutcome::Applied(DataCommit {
                    applied: DataApplied::Cleared { removed },
                }))
            }
        }
    }

    fn scope_owner(scope: DataScope) -> &'static str {
        match scope {
            DataScope::Shared => "shared",
            DataScope::Local => "local",
        }
    }

    struct MockStore {
        data: MemoryData,
    }

    impl MockStore {
        fn new() -> Self {
            Self {
                data: MemoryData::default(),
            }
        }
    }

    #[async_trait::async_trait]
    impl DataStore for MockStore {
        fn data_root(&self) -> CoreResult<DataRoot> {
            DataRoot::new(test_root("data"))
        }

        async fn extension_dir(
            &self,
            _scope: DataScope,
            extension: &str,
        ) -> CoreResult<PathBuf> {
            Ok(PathBuf::from("/extensions").join(extension))
        }

        async fn get(
            &self,
            scope: DataScope,
            namespace: &DataNamespace,
            key: &str,
        ) -> CoreResult<Option<DataEntry>> {
            self.data.get(scope_owner(scope), namespace, key)
        }

        async fn contains(
            &self,
            scope: DataScope,
            namespace: &DataNamespace,
            key: &str,
        ) -> CoreResult<bool> {
            self.data.contains(scope_owner(scope), namespace, key)
        }

        async fn keys(
            &self,
            scope: DataScope,
            namespace: &DataNamespace,
        ) -> CoreResult<Vec<String>> {
            self.data.keys(scope_owner(scope), namespace)
        }

        async fn set(
            &self,
            scope: DataScope,
            namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
            value: Value,
        ) -> CoreResult<DataMutationOutcome> {
            self.data
                .set(scope_owner(scope), namespace, key, expectation, value)
        }

        async fn remove(
            &self,
            scope: DataScope,
            namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
        ) -> CoreResult<DataMutationOutcome> {
            self.data
                .remove(scope_owner(scope), namespace, key, expectation)
        }

        async fn clear(
            &self,
            scope: DataScope,
            namespace: &DataNamespace,
        ) -> CoreResult<DataMutationOutcome> {
            self.data.clear(scope_owner(scope), namespace)
        }

        fn current_session_data(&self, _scope: &Scope) -> CoreResult<Arc<dyn SessionDataCapability>> {
            Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "current session data is not supported by mock".to_string(),
            })
        }

        async fn open_session_data(
            &self,
            _scope: &Scope,
            _session_id: &SessionId,
        ) -> CoreResult<Box<dyn SessionDataAccess>> {
            Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: "standalone session data is not supported by mock".to_string(),
            })
        }
    }

    struct MockAccess {
        session_id: SessionId,
        data: MemoryData,
        closed: Arc<AtomicBool>,
    }

    impl MockAccess {
        fn new(session_id: SessionId) -> Self {
            Self {
                session_id,
                data: MemoryData::default(),
                closed: Arc::new(AtomicBool::new(false)),
            }
        }

        fn owner_key(owner: &SessionDataOwner) -> String {
            match owner {
                SessionDataOwner::Session => "session".to_string(),
                SessionDataOwner::Agent(agent) => format!("agent:{}", agent.0),
            }
        }
    }

    #[async_trait::async_trait]
    impl SessionDataAccess for MockAccess {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn data_get(
            &self,
            owner: &SessionDataOwner,
            namespace: &DataNamespace,
            key: &str,
        ) -> CoreResult<Option<DataEntry>> {
            self.data.get(&Self::owner_key(owner), namespace, key)
        }

        async fn data_contains(
            &self,
            owner: &SessionDataOwner,
            namespace: &DataNamespace,
            key: &str,
        ) -> CoreResult<bool> {
            self.data
                .contains(&Self::owner_key(owner), namespace, key)
        }

        async fn data_keys(
            &self,
            owner: &SessionDataOwner,
            namespace: &DataNamespace,
        ) -> CoreResult<Vec<String>> {
            self.data.keys(&Self::owner_key(owner), namespace)
        }

        async fn data_set(
            &self,
            owner: &SessionDataOwner,
            namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
            value: Value,
        ) -> CoreResult<DataMutationOutcome> {
            self.data.set(
                &Self::owner_key(owner),
                namespace,
                key,
                expectation,
                value,
            )
        }

        async fn data_remove(
            &self,
            owner: &SessionDataOwner,
            namespace: &DataNamespace,
            key: &str,
            expectation: DataExpectation,
        ) -> CoreResult<DataMutationOutcome> {
            self.data.remove(
                &Self::owner_key(owner),
                namespace,
                key,
                expectation,
            )
        }

        async fn data_clear(
            &self,
            owner: &SessionDataOwner,
            namespace: &DataNamespace,
        ) -> CoreResult<DataMutationOutcome> {
            self.data.clear(&Self::owner_key(owner), namespace)
        }

        async fn close(self: Box<Self>) -> CoreResult<()> {
            self.closed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    struct DefaultLease {
        session_id: SessionId,
    }

    #[async_trait::async_trait]
    impl SessionLease for DefaultLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            _message: DialogMessage,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(Vec::new())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    fn assert_unsupported<T>(result: CoreResult<T>) {
        match result {
            Err(CoreError::External {
                extension,
                message,
            }) => {
                assert_eq!(extension, "session_store");
                assert_eq!(message, "session namespace data is unsupported");
            }
            Err(other) => panic!("unexpected error: {other:?}"),
            Ok(_) => panic!("expected unsupported session data error"),
        }
    }

    fn assert_object_safe(
        _store: &dyn DataStore,
        _access: &dyn SessionDataAccess,
        _lease: &dyn SessionLease,
    ) {
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Sample {
        n: u32,
    }

    #[derive(Deserialize)]
    struct BadSerialize;

    impl Serialize for BadSerialize {
        fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(<S::Error as serde::ser::Error>::custom("secret-value"))
        }
    }

    #[test]
    fn data_root_new_validates_and_preserves_absolute_lexical_paths() {
        let raw = test_root("lexical").join("nested").join("..").join("leaf");
        let root = DataRoot::new(raw.clone()).unwrap();
        assert_eq!(root.path(), raw.as_path());

        for invalid in [
            PathBuf::new(),
            PathBuf::from("relative/data"),
            PathBuf::from("./relative"),
            PathBuf::from("~"),
            PathBuf::from("~/data"),
            PathBuf::from("~user/data"),
        ] {
            let forbidden = invalid.to_string_lossy().to_string();
            let result = DataRoot::new(invalid);
            if forbidden.is_empty() {
                assert!(matches!(result, Err(CoreError::Config(_))));
            } else {
                assert_value_free_config(result, &forbidden);
            }
        }
    }

    #[test]
    fn data_root_resolve_uses_pure_precedence_and_home_expansion() {
        let home = if cfg!(windows) {
            Path::new("C:\\home\\u")
        } else {
            Path::new("/home/u")
        };
        let argument = test_root("argument");
        let environment = test_root("environment");
        let injected = DataRoot::new(test_root("injected")).unwrap();

        assert_eq!(
            DataRoot::resolve(Some(&argument), Some(&environment), None, Some(home))
                .unwrap()
                .unwrap()
                .path(),
            argument.as_path()
        );
        assert_eq!(
            DataRoot::resolve(None, Some(&environment), None, Some(home))
                .unwrap()
                .unwrap()
                .path(),
            environment.as_path()
        );
        assert_eq!(
            DataRoot::resolve(None, None, Some(&injected), Some(home))
                .unwrap()
                .unwrap(),
            injected
        );
        assert_eq!(
            DataRoot::resolve(None, Some(Path::new("")), Some(&injected), Some(home))
                .unwrap()
                .unwrap(),
            injected
        );
        assert_eq!(
            DataRoot::resolve(None, None, Some(&injected), None)
                .unwrap()
                .unwrap(),
            injected
        );
        let default_root = DataRoot::resolve(None, None, None, Some(home))
            .unwrap()
            .unwrap();
        assert_eq!(default_root.path(), home.join(".rcode").as_path());
        assert!(DataRoot::resolve(None, Some(Path::new("")), None, Some(home))
            .unwrap()
            .is_some());
        assert!(DataRoot::resolve(None, None, None, None).unwrap().is_none());

        assert_eq!(
            DataRoot::resolve(Some(injected.path()), None, Some(&injected), Some(home))
                .unwrap()
                .unwrap(),
            injected
        );
        let conflict = DataRoot::resolve(Some(&argument), None, Some(&injected), Some(home));
        assert_value_free_config(conflict, argument.to_string_lossy().as_ref());

        assert_eq!(
            DataRoot::resolve(Some(Path::new("~/custom")), None, None, Some(home))
                .unwrap()
                .unwrap()
                .path(),
            home.join("custom").as_path()
        );
        assert_eq!(
            DataRoot::resolve(Some(Path::new("~")), None, None, Some(home))
                .unwrap()
                .unwrap()
                .path(),
            home
        );
        assert_eq!(
            DataRoot::resolve(None, Some(Path::new("~/env")), None, Some(home))
                .unwrap()
                .unwrap()
                .path(),
            home.join("env").as_path()
        );

        assert_value_free_config(
            DataRoot::resolve(Some(Path::new("~")), None, None, None),
            "~",
        );
        assert_value_free_config(
            DataRoot::resolve(Some(Path::new("~/x")), None, None, None),
            "~/x",
        );
        assert_value_free_config(
            DataRoot::resolve(Some(Path::new("~user/x")), None, None, Some(home)),
            "~user",
        );
        assert_value_free_config(
            DataRoot::resolve(Some(Path::new("")), None, None, Some(home)),
            "/",
        );
        assert_value_free_config(
            DataRoot::resolve(Some(Path::new("relative/x")), Some(&environment), None, Some(home)),
            "relative/x",
        );
        assert_value_free_config(
            DataRoot::resolve(None, Some(Path::new("relative/env")), Some(&injected), Some(home)),
            "relative/env",
        );
        assert_value_free_config(
            DataRoot::resolve(None, None, None, Some(Path::new("relative-home"))),
            "relative-home",
        );
    }

    #[test]
    fn data_store_exposes_activated_data_root() {
        let store = MockStore::new();
        assert_eq!(
            store.data_root().unwrap().path(),
            test_root("data").as_path()
        );
    }

    #[test]
    fn namespace_grammar_and_limits_are_exact() {
        assert_eq!(ns("observability.stats").as_str(), "observability.stats");
        assert_eq!(
            DataNamespace::new("agent_runtime", "state")
                .unwrap()
                .as_str(),
            "agent_runtime.state"
        );
        assert_eq!(
            DataNamespace::new("a", "b.c").unwrap().as_str(),
            "a.b.c"
        );
        assert_eq!(format!("{}", ns("a-b.c_d")), "a-b.c_d");
        let namespace = ns("a.b");
        let as_ref: &str = namespace.as_ref();
        assert_eq!(as_ref, "a.b");

        assert!(DataNamespace::parse("").is_err());
        assert!(DataNamespace::parse(".a").is_err());
        assert!(DataNamespace::parse("a.").is_err());
        assert!(DataNamespace::parse("a..b").is_err());
        assert!(DataNamespace::parse("A.b").is_err());
        assert!(DataNamespace::parse("a/b").is_err());
        assert!(DataNamespace::parse("_a.b").is_err());
        assert!(DataNamespace::parse("-a.b").is_err());
        assert!(DataNamespace::parse(&"a".repeat(65)).is_err());
        assert!(DataNamespace::parse(&"a".repeat(64)).is_ok());

        let eight_segments = vec!["a".repeat(15); 8].join(".");
        assert!(eight_segments.len() <= 128);
        assert!(DataNamespace::parse(&eight_segments).is_ok());
        let nine_segments = vec!["a"; 9].join(".");
        assert!(DataNamespace::parse(&nine_segments).is_err());
        let overlong = vec!["a".repeat(16); 8].join(".");
        assert!(overlong.len() > 128);
        assert!(DataNamespace::parse(&overlong).is_err());

        assert!(DataNamespace::new("a.b", "c").is_err());
        assert!(DataNamespace::new("a", "").is_err());
        assert!(DataNamespace::new("a", "b.c.d.e.f.g.h").is_ok());
        assert!(DataNamespace::new("a", "b.c.d.e.f.g.h.i").is_err());
        assert!(DataNamespace::new("a", "b.c.d.e.f.g").is_ok());
    }

    #[test]
    fn data_limits_and_key_constant_match_contract() {
        assert_eq!(DATA_KEY_MAX_BYTES, 512);
        assert_eq!(DATA_VALUE_MAX_BYTES, 1_048_576);
        assert_eq!(DATA_NAMESPACE_MAX_KEYS, 8_192);
        assert_eq!(DATA_NAMESPACE_MAX_BYTES, 16_777_216);
        assert_eq!(keys::SESSION_DATA.name(), "session.data");
    }

    #[test]
    fn typed_data_map_roundtrips_updates_removes_and_clears() {
        let raw: Arc<dyn DataStore> = Arc::new(MockStore::new());
        let map = DataMap::<Sample>::new(raw.clone(), DataScope::Shared, ns("tests.units"));
        assert_object_safe(&*raw, &MockAccess::new(SessionId::new("s")), &DefaultLease {
            session_id: SessionId::new("s"),
        });

        assert_eq!(poll_ready(map.get("a")).unwrap(), None);
        assert!(matches!(
            poll_ready(map.remove("a")).unwrap(),
            DataMutationOutcome::Unchanged
        ));
        assert!(matches!(
            poll_ready(map.update("a", |current| {
                assert!(current.is_none());
                Ok(None)
            }))
            .unwrap(),
            DataMutationOutcome::Unchanged
        ));

        let set = poll_ready(map.set("a", &Sample { n: 1 })).unwrap();
        match set {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }) => {
                assert_eq!(entry.value, serde_json::json!({"n": 1}));
                assert_eq!(entry.revision, 1);
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert_eq!(poll_ready(map.get("a")).unwrap(), Some(Sample { n: 1 }));
        assert!(poll_ready(map.contains("a")).unwrap());
        assert_eq!(poll_ready(map.keys()).unwrap(), vec!["a".to_string()]);
        assert_eq!(poll_ready(map.get("other")).unwrap(), None);

        let updated = poll_ready(map.update("a", |current| {
            assert_eq!(current, Some(Sample { n: 1 }));
            Ok(Some(Sample { n: 2 }))
        }))
        .unwrap();
        match updated {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }) => {
                assert_eq!(entry.value, serde_json::json!({"n": 2}));
                assert_eq!(entry.revision, 2);
            }
            other => panic!("unexpected outcome: {other:?}"),
        }

        let removed = poll_ready(map.update("a", |current| {
            assert_eq!(current, Some(Sample { n: 2 }));
            Ok(None)
        }))
        .unwrap();
        assert!(matches!(
            removed,
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Removed
            })
        ));
        assert_eq!(poll_ready(map.get("a")).unwrap(), None);
        assert!(matches!(
            poll_ready(map.remove("a")).unwrap(),
            DataMutationOutcome::Unchanged
        ));

        let created = poll_ready(map.update("a", |current| {
            assert!(current.is_none());
            Ok(Some(Sample { n: 3 }))
        }))
        .unwrap();
        assert!(matches!(
            created,
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(_)
            })
        ));
        poll_ready(map.set("b", &Sample { n: 4 })).unwrap();
        assert_eq!(
            poll_ready(map.keys()).unwrap(),
            vec!["a".to_string(), "b".to_string()]
        );
        match poll_ready(map.clear()).unwrap() {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Cleared { removed },
            }) => assert_eq!(removed, 2),
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(matches!(
            poll_ready(map.clear()).unwrap(),
            DataMutationOutcome::Unchanged
        ));

        // Scopes are isolated.
        let local = DataMap::<Sample>::new(raw.clone(), DataScope::Local, ns("tests.units"));
        assert_eq!(poll_ready(local.get("a")).unwrap(), None);
        poll_ready(local.set("a", &Sample { n: 9 })).unwrap();
        assert_eq!(poll_ready(map.get("a")).unwrap(), None);
    }

    #[test]
    fn typed_map_preserves_json_null_as_present() {
        let raw: Arc<dyn DataStore> = Arc::new(MockStore::new());
        let map = DataMap::<Value>::new(raw, DataScope::Local, ns("tests.null"));
        assert_eq!(poll_ready(map.get("n")).unwrap(), None);
        poll_ready(map.set("n", &Value::Null)).unwrap();
        assert!(poll_ready(map.contains("n")).unwrap());
        assert_eq!(poll_ready(map.get("n")).unwrap(), Some(Value::Null));
    }

    #[test]
    fn typed_update_is_one_cas_attempt_and_does_not_retry() {
        let raw: Arc<dyn DataStore> = Arc::new(MockStore::new());
        let map = DataMap::<Sample>::new(raw.clone(), DataScope::Shared, ns("tests.cas"));
        poll_ready(map.set("k", &Sample { n: 1 })).unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let closure_calls = calls.clone();
        let race = raw.clone();
        let outcome = poll_ready(map.update("k", move |current| {
            closure_calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(current, Some(Sample { n: 1 }));
            let raced = poll_ready(race.set(
                DataScope::Shared,
                &ns("tests.cas"),
                "k",
                DataExpectation::Any,
                serde_json::json!({"n": 9}),
            ))
            .unwrap();
            assert!(matches!(
                raced,
                DataMutationOutcome::Applied(DataCommit {
                    applied: DataApplied::Set(_)
                })
            ));
            Ok(Some(Sample { n: 2 }))
        }))
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        match outcome {
            DataMutationOutcome::Conflict { current } => {
                let current = current.expect("conflicting current value");
                assert_eq!(current.revision, 2);
                assert_eq!(current.value, serde_json::json!({"n": 9}));
            }
            other => panic!("expected conflict, got {other:?}"),
        }
        assert_eq!(poll_ready(map.get("k")).unwrap(), Some(Sample { n: 9 }));
    }

    #[test]
    fn typed_wrappers_report_value_free_decode_and_encode_errors() {
        let raw: Arc<dyn DataStore> = Arc::new(MockStore::new());
        let map = DataMap::<Sample>::new(raw.clone(), DataScope::Shared, ns("tests.decode"));
        poll_ready(raw.set(
            DataScope::Shared,
            &ns("tests.decode"),
            "bad",
            DataExpectation::Any,
            serde_json::json!({"wrong": "secret-value"}),
        ))
        .unwrap();
        let error = poll_ready(map.get("bad")).unwrap_err();
        assert!(matches!(
            &error,
            CoreError::External { extension, .. } if extension.as_str() == "rcode-protocol"
        ));
        assert!(!format!("{error:?}").contains("secret-value"));
        assert!(!format!("{error}").contains("secret-value"));

        let bad_map = DataMap::<BadSerialize>::new(raw.clone(), DataScope::Shared, ns("tests.encode"));
        let error = poll_ready(bad_map.set("bad", &BadSerialize)).unwrap_err();
        assert!(matches!(
            &error,
            CoreError::External { extension, .. } if extension.as_str() == "rcode-protocol"
        ));
        assert!(!format!("{error:?}").contains("secret-value"));
        assert_eq!(
            poll_ready(raw.get(
                DataScope::Shared,
                &ns("tests.encode"),
                "bad"
            ))
            .unwrap(),
            None
        );
    }

    #[test]
    fn session_data_map_roundtrips_and_isolates_owners() {
        let access = MockAccess::new(SessionId::new("session-1"));
        let map = SessionDataMap::<Sample>::new(&access, SessionDataOwner::Session, ns("runtime.state"));
        assert_eq!(access.session_id().0.as_str(), "session-1");

        let set = poll_ready(map.set("k", &Sample { n: 1 })).unwrap();
        match set {
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }) => {
                assert_eq!(entry.value, serde_json::json!({"n": 1}));
                assert_eq!(entry.revision, 1);
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert_eq!(poll_ready(map.get("k")).unwrap(), Some(Sample { n: 1 }));
        assert!(poll_ready(map.contains("k")).unwrap());
        assert_eq!(poll_ready(map.keys()).unwrap(), vec!["k".to_string()]);
        let updated = poll_ready(map.update("k", |current| {
            assert_eq!(current, Some(Sample { n: 1 }));
            Ok(Some(Sample { n: 2 }))
        }))
        .unwrap();
        assert!(matches!(
            updated,
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry)
            }) if entry.revision == 2
        ));

        let agent = SessionDataMap::<Sample>::new(
            &access,
            SessionDataOwner::Agent(AgentId::new("agent-1")),
            ns("runtime.state"),
        );
        assert_eq!(poll_ready(agent.get("k")).unwrap(), None);
        poll_ready(agent.set("k", &Sample { n: 7 })).unwrap();
        assert_eq!(poll_ready(agent.get("k")).unwrap(), Some(Sample { n: 7 }));
        assert_eq!(poll_ready(map.get("k")).unwrap(), Some(Sample { n: 2 }));

        assert!(matches!(
            poll_ready(map.remove("k")).unwrap(),
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Removed
            })
        ));
        assert!(matches!(
            poll_ready(map.clear()).unwrap(),
            DataMutationOutcome::Unchanged
        ));
        assert!(matches!(
            poll_ready(agent.clear()).unwrap(),
            DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Cleared { removed: 1 }
            })
        ));
    }

    #[test]
    fn standalone_session_access_close_sets_released_state() {
        let access = MockAccess::new(SessionId::new("session-2"));
        let closed = access.closed.clone();
        let boxed: Box<dyn SessionDataAccess> = Box::new(access);
        assert_eq!(boxed.session_id().0.as_str(), "session-2");
        assert!(!closed.load(Ordering::SeqCst));
        poll_ready(boxed.close()).unwrap();
        assert!(closed.load(Ordering::SeqCst));
    }

    #[test]
    fn session_data_grant_revokes_all_clones_before_store_access() {
        let lease: Arc<dyn SessionLease> = Arc::new(DefaultLease {
            session_id: SessionId::new("session-4"),
        });
        let (capability, revoker) = SessionDataGrant::new(lease);
        let cloned = capability.clone();
        let binding = SessionDataBinding::new(
            capability.clone(),
            SessionDataOwner::Session,
            ns("runtime.state"),
        );
        assert_eq!(capability.session_id().0.as_str(), "session-4");
        assert!(!revoker.is_revoked());
        assert_unsupported(poll_ready(
            cloned.data_get(&SessionDataOwner::Session, &ns("runtime.state"), "k"),
        ));
        assert_unsupported(poll_ready(binding.get("k")));

        revoker.revoke();
        revoker.revoke();
        assert!(revoker.is_revoked());
        for error in [
            poll_ready(cloned.data_get(&SessionDataOwner::Session, &ns("runtime.state"), "k"))
                .unwrap_err(),
            poll_ready(cloned.data_keys(&SessionDataOwner::Session, &ns("runtime.state")))
                .unwrap_err(),
            poll_ready(binding.get("k")).unwrap_err(),
        ] {
            assert!(matches!(error, CoreError::Cancelled));
        }
    }

    #[test]
    fn session_lease_data_defaults_are_unsupported_without_effects() {
        let lease = DefaultLease {
            session_id: SessionId::new("session-3"),
        };
        let namespace = ns("runtime.state");
        let owner = SessionDataOwner::Session;

        assert_unsupported(poll_ready(lease.data_get(&owner, &namespace, "k")));
        assert_unsupported(poll_ready(lease.data_contains(&owner, &namespace, "k")));
        assert_unsupported(poll_ready(lease.data_keys(&owner, &namespace)));
        assert_unsupported(poll_ready(lease.data_set(
            &owner,
            &namespace,
            "k",
            DataExpectation::Any,
            serde_json::Value::Null,
        )));
        assert_unsupported(poll_ready(lease.data_remove(
            &owner,
            &namespace,
            "k",
            DataExpectation::Any,
        )));
        assert_unsupported(poll_ready(lease.data_clear(&owner, &namespace)));
    }

    // Spec: PROTO-API-15, CTR-INV-18
    #[test]
    fn expand_tilde_handles_home_subpaths_repeated_slashes_other_users_and_missing_home() {
        let home = Path::new("/Users/tester");
        assert_eq!(expand_tilde_str("~", Some(home)).unwrap(), PathBuf::from("/Users/tester"));
        assert_eq!(expand_tilde_str("~/", Some(home)).unwrap(), PathBuf::from("/Users/tester"));
        assert_eq!(
            expand_tilde_str("~/Projects/rcode", Some(home)).unwrap(),
            PathBuf::from("/Users/tester/Projects/rcode")
        );
        assert_eq!(
            expand_tilde_str("~//Projects//rcode", Some(home)).unwrap(),
            PathBuf::from("/Users/tester/Projects/rcode")
        );
        assert_eq!(
            expand_tilde_str("~other/file", Some(home)).unwrap(),
            PathBuf::from("~other/file")
        );
        assert_eq!(
            expand_tilde_str("relative/path", None).unwrap(),
            PathBuf::from("relative/path")
        );
        assert_eq!(
            expand_tilde_str("/abs/path", None).unwrap(),
            PathBuf::from("/abs/path")
        );
        assert!(expand_tilde_str("~", None).is_err());
        assert!(expand_tilde_str("~/sub", None).is_err());
    }
}
