//! Virtual file provider contracts and instance-bound registry (PROTO-API-04).

use crate::{
    AgentContextState, FileAction, FileOperation, TurnState, VirtualReadApprovalPreview,
};
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

fn invalid(message: &'static str) -> CoreError {
    CoreError::External { extension: "virtual_files".into(), message: message.into() }
}

fn valid_prefix(prefix: &str) -> bool {
    let mut bytes = prefix.bytes();
    prefix.len() > 1 && bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        && !["file", "http", "https", "ftp", "ftps", "ws", "wss", "ssh", "sftp", "data", "mailto"]
            .iter().any(|reserved| prefix.eq_ignore_ascii_case(reserved))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VirtualFileTarget<'a> {
    pub prefix: &'a str,
    pub path: &'a str,
}

/// Classifies original targets before filesystem conversion, preserving opaque suffixes.
pub fn parse_virtual_target(target: &str) -> CoreResult<Option<VirtualFileTarget<'_>>> {
    let bytes = target.as_bytes();
    if bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && matches!(bytes[2], b'/' | b'\\') {
        return Ok(None);
    }
    let Some(colon) = target.find(':') else { return Ok(None); };
    let prefix = &target[..colon];
    if prefix.contains(['/', '\\']) {
        return Ok(None);
    }
    let remainder = &target[colon + 1..];
    if let Some(path) = remainder.strip_prefix("//") {
        if !valid_prefix(prefix) || path.is_empty() {
            return Err(invalid("invalid virtual file target"));
        }
        return Ok(Some(VirtualFileTarget { prefix, path }));
    }
    if remainder.starts_with(['/', '\\']) {
        return Err(invalid("invalid virtual file target"));
    }
    Ok(None)
}

/// Matches one parsed rule opaque suffix against a parsed target opaque suffix without allocation.
///
/// A terminal backslash-star (`\*`) matches exactly one trailing literal `*` with the escape
/// backslash removed from the match text. Otherwise a trailing `*` is a literal prefix match over
/// the text before that final `*`. Every other character, including non-terminal `*` and
/// backslashes, is literal and matched exactly.
fn rule_suffix_matches(rule: &str, target: &str) -> bool {
    if let Some(base) = rule.strip_suffix("\\*") {
        return target.strip_suffix('*') == Some(base);
    }
    if let Some(base) = rule.strip_suffix('*') {
        return target.starts_with(base);
    }
    rule == target
}

/// One ordered virtual file access rule (`PROTO-API-04`).
///
/// `path` is virtual URI match text whose scheme matches ASCII-case-insensitively. A trailing `*`
/// is a literal prefix match over the opaque suffix; a terminal `\*` matches one literal trailing
/// `*` exactly; all other characters, including internal `*`, match literally. Missing
/// `operation` matches every operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VirtualFileRule {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<FileOperation>,
    pub action: FileAction,
}

/// Ordered virtual file access rules (`PROTO-API-04`), empty by default.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct VirtualFilePolicy {
    pub rules: Vec<VirtualFileRule>,
}

impl VirtualFilePolicy {
    pub fn validate(&self) -> CoreResult<()> {
        for rule in &self.rules {
            if parse_virtual_target(&rule.path)?.is_none() {
                return Err(invalid("invalid virtual file rule"));
            }
        }
        Ok(())
    }

    /// Returns the first matching rule's action, or `None` when no rule matches.
    ///
    /// Explicit matches (`Some`) are never conflated with `Ask` or `Deny`, and only an unmatched
    /// endpoint (`None`) may consult a provider's `default_action`. Matching performs no allocation
    /// and never calls a provider. Invalid or non-virtual targets and malformed rules never match.
    pub fn action(&self, path: &str, operation: FileOperation) -> Option<FileAction> {
        let Ok(Some(target)) = parse_virtual_target(path) else { return None; };
        self.rules.iter().find_map(|rule| {
            let Ok(Some(candidate)) = parse_virtual_target(&rule.path) else { return None; };
            (candidate.prefix.eq_ignore_ascii_case(target.prefix)
                && rule.operation.is_none_or(|value| value == operation)
                && rule_suffix_matches(candidate.path, target.path))
                .then_some(rule.action)
        })
    }
}

/// Trusted caller context and target for one `VirtualFileProvider` read or commit.
///
/// Construct from the inherited `AgentContextState` and `TurnState`, never from tool arguments.
/// `intent` is the original user-facing `Read`, `Write`, or `Edit` operation and remains unchanged
/// across an edit preimage read and its conditional commit; there is no `operation` alias.
/// `path` is the exact nonempty opaque suffix after `://`.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualFileRequest {
    pub agent: AgentContextState,
    pub turn: TurnState,
    pub intent: FileOperation,
    pub path: String,
    /// Trusted provider detail budget supplied by the executor, never model arguments.
    pub detail_max_chars: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VirtualFileVersion(pub String);

/// Optional provider-supplied feedback attached to a snapshot or commit result.
///
/// The wire shape omits absent options and empty vectors; an entirely empty feedback is omitted
/// as a whole. Feedback is observational and never grants access or supplies file content.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct VirtualFileFeedback {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub suggestions: Vec<String>,
}

impl VirtualFileFeedback {
    /// Reports whether every field is absent or empty, so the object is omitted.
    pub fn is_empty(&self) -> bool {
        self.message.is_none()
            && self.data.is_none()
            && self.warnings.is_empty()
            && self.suggestions.is_empty()
    }
}

/// Complete provider text and its version, not a rendered edit or diff.
///
/// Feedback on a write or edit preimage is internal and never exposed.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualFileSnapshot {
    pub text: String,
    pub version: VirtualFileVersion,
    pub feedback: Option<VirtualFileFeedback>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VirtualFileExpected { Missing, Version(VirtualFileVersion) }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VirtualFileChange {
    Put { text: String },
    Delete,
    Move { destination: String, destination_expected: VirtualFileExpected, text: String },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualFileCommit { pub expected: VirtualFileExpected, pub change: VirtualFileChange }

/// Outcome of one conditional virtual commit.
///
/// `version` is the new version for a put or move and `None` for a delete. `actual_text`, when
/// present for a put or move, is the exact persisted text for that returned version; `None` means
/// unchanged from the submitted text unless `content_withheld` is true, and deletes have no
/// `actual_text`. `content_withheld` defaults `false` and may be true only for a confirmed
/// successful `Put` or `Move` whose committed text cannot safely be provided: `actual_text` is
/// then absent, the submitted text is not authoritative, and automatic raw write presentation,
/// edit diffs, snapshots, credit and byte claims are inhibited.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualFileCommitResult {
    pub version: Option<VirtualFileVersion>,
    pub actual_text: Option<String>,
    pub content_withheld: bool,
    pub feedback: Option<VirtualFileFeedback>,
}

/// One pinned virtual file provider's routing decision (`PROTO-API-04`).
///
/// `Local` (the default) means the pinned provider performs content read and commit itself.
/// `Forward` hands the operation to the target without fallback to the local provider, original
/// target, alias, or disk on any failure. A chain allows at most 8 forwards; cycles are rejected.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VirtualFileRoute {
    Local,
    Forward(VirtualFileForwardTarget),
}

/// Destination of one virtual file forwarding hop (`PROTO-API-04`).
///
/// `Disk.path` MUST be absolute; `within`, when present, is a nonempty list of absolute required
/// containment roots enforced at the actual opened regular-file handle. `Virtual.uri` is a
/// complete virtual URI with a valid non-reserved scheme and nonempty suffix resolved through
/// [`VirtualFileRegistry`] and authorized as its own hop.
///
/// Spec: PROTO-API-04
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VirtualFileForwardTarget {
    Disk { path: PathBuf, within: Option<Vec<PathBuf>> },
    Virtual { uri: String },
}

/// Dynamically registered virtual file provider for one URI prefix.
///
/// Spec: PROTO-API-04
#[async_trait::async_trait]
pub trait VirtualFileProvider: Send + Sync {
    /// Reads the complete current text and version for `request.path`; return `None` only for a
    /// missing path.
    ///
    /// `request.intent` is always the original user-facing `FileOperation`, never inferred from
    /// this provider method:
    /// - `Read`: an explicit read of the virtual target. A successful snapshot may expose its
    ///   `feedback` to the caller.
    /// - `Write`: the write tool's preimage read before its conditional `Put` commit. Snapshot
    ///   `feedback` is internal and never exposed.
    /// - `Edit`: the edit tool's preimage read before a conditional `Put`, `Delete`, or same-prefix
    ///   `Move` commit. The preimage read and its later `commit` both retain `Edit`, and snapshot
    ///   `feedback` is internal and never exposed.
    async fn read(&self, scope: &Scope, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>>;

    /// Approved final-hop read for a `Read` whose approval preview captured `expected` version.
    ///
    /// Default delegates to [`VirtualFileProvider::read`] with the identical result and contract
    /// and performs no extra provider-side version check. Called by tool runtime only on the
    /// approved final local virtual hop; overriding providers check version equality inside their
    /// own transaction before marking credit or returning content, and runtime still compares the
    /// returned snapshot `version` after this method returns. Never triggers an early `route` call.
    ///
    /// Spec: PROTO-API-04
    async fn read_approved(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        _expected: &VirtualFileVersion,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        self.read(scope, request).await
    }

    /// Atomically compares every expectation in `commit` and applies the final result, failing
    /// without mutation on mismatch. Never interprets edit instructions.
    ///
    /// `request.intent` retains the original `Write` or `Edit` operation used by its preimage
    /// read. For `Put` and `Move` results, `actual_text` when present is the exact persisted text
    /// for the returned version; nonempty `feedback` may be exposed for a confirmed commit.
    /// `content_withheld: true` on a confirmed `Put` or `Move` suppresses submitted and persisted
    /// text from presentation, diffs, snapshots, credit and byte claims.
    async fn commit(&self, scope: &Scope, request: &VirtualFileRequest, commit: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult>;

    /// Returns the action for an endpoint with no matching explicit policy rule (`None` from
    /// [`VirtualFilePolicy::action`]).
    ///
    /// Defaults to `Ask`. Called on the pinned provider handle before any approval with the
    /// trusted scope-derived request; performs no content read and no content side effect, and
    /// never overrides explicit rules, tool allowlists, disk rules, or provider business
    /// constraints.
    async fn default_action(&self, _request: &VirtualFileRequest) -> FileAction {
        FileAction::Ask
    }

    /// Returns the routing decision for this hop, defaulting to [`VirtualFileRoute::Local`].
    ///
    /// Called once on the pinned provider for each hop after that hop's authorization and before
    /// any content read, preimage read, or commit, using the same invocation scope and trusted
    /// request (identical agent, turn, session, `intent`, and exact opaque suffix). Performs no
    /// content I/O and no mutation; cancellation, trusted context and pinned instance are
    /// rechecked across awaits. A returned target is validated and authorized as a separate hop;
    /// routes are pinned for the whole operation. Provider failures and invalid routes fail closed
    /// without fallback.
    ///
    /// Spec: PROTO-API-04
    async fn route(&self, _scope: &Scope, _request: &VirtualFileRequest) -> CoreResult<VirtualFileRoute> {
        Ok(VirtualFileRoute::Local)
    }

    /// Returns the trusted provider detail budget for a single-target foreground `Read` source request.
    ///
    /// Synchronous, zero I/O, no `Tool` callbacks; defaults to `None`. Spec: PROTO-API-04
    fn detail_read_budget_chars(&self, _request: &VirtualFileRequest) -> Option<usize> {
        None
    }

    /// Optional reviewer-only content preview for a `Read` hop that resolved to `Ask`.
    ///
    /// Defaults to `None`. Called by tool runtime on the pinned hop provider with the trusted
    /// scope and request just before that hop's approval request; never for `Allow`, `Deny`,
    /// preimage or non-`Read` intents. Must not call `route` or ordinary `read`, forward to
    /// another target, mutate state, or grant access/read credit. Returned `version` stays
    /// process-local to runtime for stale detection; `content` alone becomes wire preview text
    /// after runtime applies the invocation's captured read selection.
    ///
    /// Spec: PROTO-API-04
    async fn read_approval_preview(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
    ) -> Option<VirtualReadApprovalPreview> {
        None
    }
}

// Allocation identity remains unique while any registration or handle exists; retained IDs also
// prevent allocator reuse from equating a new registration with an older one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VirtualFileInstanceId(Arc<InstanceIdentity>);
#[derive(Debug)]
struct InstanceIdentity;
impl PartialEq for InstanceIdentity { fn eq(&self, other: &Self) -> bool { std::ptr::eq(self, other) } }
impl Eq for InstanceIdentity {}
impl std::hash::Hash for InstanceIdentity { fn hash<H: std::hash::Hasher>(&self, state: &mut H) { std::ptr::hash(self, state); } }

#[derive(Clone)]
pub struct VirtualFileProviderHandle { provider: Arc<dyn VirtualFileProvider>, instance: VirtualFileInstanceId }
impl VirtualFileProviderHandle {
    pub fn provider(&self) -> &Arc<dyn VirtualFileProvider> { &self.provider }
    pub fn instance_id(&self) -> VirtualFileInstanceId { self.instance.clone() }
}
#[derive(Clone)]
pub struct VirtualFileRegistration { registry: Arc<()>, prefix: String, instance: VirtualFileInstanceId }
#[derive(Default)]
pub struct VirtualFileRegistry { identity: Arc<()>, entries: Mutex<HashMap<String, VirtualFileProviderHandle>> }
impl VirtualFileRegistry {
    pub fn new() -> Self { Self::default() }
    pub fn register(&self, prefix: &str, provider: Arc<dyn VirtualFileProvider>) -> CoreResult<VirtualFileRegistration> {
        if !valid_prefix(prefix) { return Err(invalid("invalid virtual file prefix")); }
        let prefix = prefix.to_ascii_lowercase();
        let mut entries = self.entries.lock().unwrap_or_else(|error| error.into_inner());
        if entries.contains_key(&prefix) { return Err(invalid("duplicate virtual file prefix")); }
        let instance = VirtualFileInstanceId(Arc::new(InstanceIdentity));
        entries.insert(prefix.clone(), VirtualFileProviderHandle { provider, instance: instance.clone() });
        Ok(VirtualFileRegistration { registry: self.identity.clone(), prefix, instance })
    }
    pub fn unregister(&self, registration: &VirtualFileRegistration) -> CoreResult<()> {
        let removed = {
            let mut entries = self.entries.lock().unwrap_or_else(|error| error.into_inner());
            if !Arc::ptr_eq(&self.identity, &registration.registry)
                || !entries.get(&registration.prefix).is_some_and(|handle| handle.instance == registration.instance) {
                return Err(invalid("invalid virtual file registration"));
            }
            entries.remove(&registration.prefix)
        };
        drop(removed);
        Ok(())
    }
    pub fn get(&self, prefix: &str) -> Option<VirtualFileProviderHandle> {
        self.entries.lock().unwrap_or_else(|error| error.into_inner()).get(&prefix.to_ascii_lowercase()).cloned()
    }
    /// Lists only currently registered public prefixes in deterministic ascending order without
    /// provider I/O or callbacks.
    pub fn prefixes(&self) -> Vec<String> {
        let entries = self.entries.lock().unwrap_or_else(|error| error.into_inner());
        let mut prefixes: Vec<String> = entries.keys().cloned().collect();
        drop(entries);
        prefixes.sort_unstable();
        prefixes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingProvider {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl VirtualFileProvider for CountingProvider {
        async fn read(
            &self,
            _scope: &Scope,
            _request: &VirtualFileRequest,
        ) -> CoreResult<Option<VirtualFileSnapshot>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }

        async fn commit(
            &self,
            _scope: &Scope,
            _request: &VirtualFileRequest,
            _commit: VirtualFileCommit,
        ) -> CoreResult<VirtualFileCommitResult> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(VirtualFileCommitResult {
                version: None,
                actual_text: None,
                content_withheld: false,
                feedback: None,
            })
        }

        async fn default_action(&self, _request: &VirtualFileRequest) -> FileAction {
            self.calls.fetch_add(1, Ordering::SeqCst);
            FileAction::Ask
        }

        async fn route(
            &self,
            _scope: &Scope,
            _request: &VirtualFileRequest,
        ) -> CoreResult<VirtualFileRoute> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(VirtualFileRoute::Local)
        }
    }

    #[test]
    fn prefixes_list_registered_public_prefixes_without_provider_calls() {
        let registry = VirtualFileRegistry::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let register = |prefix: &str| {
            registry
                .register(
                    prefix,
                    Arc::new(CountingProvider {
                        calls: Arc::clone(&calls),
                    }),
                )
                .unwrap()
        };
        let notes = register("Notes");
        register("config");
        register("alpha");

        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            registry.prefixes(),
            vec![
                "alpha".to_string(),
                "config".to_string(),
                "notes".to_string()
            ]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        registry.unregister(&notes).unwrap();
        assert_eq!(
            registry.prefixes(),
            vec!["alpha".to_string(), "config".to_string()]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
