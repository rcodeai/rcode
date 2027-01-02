//! Pinned virtual file routing chains (`PROTO-API-04`, `TOOL-API-06`, `PROTO-INV-05`).
//!
//! Every endpoint is authorized per hop, routed exactly once per hop on the pinned provider,
//! and pinned as one ordered chain before any content, preimage or commit I/O.

use super::{malformed_target_error, CanonicalRegistry};
use crate::tools::fs::FileApprovalPreviewSource;
use crate::{events, policy};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    parse_virtual_target, ApprovalBroker, ApprovalDecision, ApprovalOperation,
    ApprovalPreviewContent, ApprovalUnavailable, FileAction, FileApprovalPreview, FileOperation,
    VirtualFileCommit, VirtualFileCommitResult, VirtualFileForwardTarget, VirtualFileInstanceId,
    VirtualFileProvider, VirtualFileProviderHandle, VirtualFileRequest, VirtualFileRoute,
    VirtualFileSnapshot, VirtualFileVersion, WorkspacePolicy,
};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Maximum number of `Forward` hops allowed in one pinned chain.
///
/// Spec: PROTO-API-04, PROTO-INV-05
pub(crate) const MAX_FORWARDS: usize = 8;

/// Fixed value-free failure when the post-approval read no longer matches the reviewed version.
const STALE_PREVIEW_READ_ERROR: &str =
    "virtual file changed after the approval preview; retry the read";

/// One pinned virtual hop in a route chain.
///
/// Spec: PROTO-API-04, TOOL-API-06
pub(crate) struct RouteHop {
    pub(crate) handle: VirtualFileProviderHandle,
    /// ASCII-normalized (lowercase) prefix for this hop.
    pub(crate) prefix: String,
    /// Exact nonempty opaque suffix for this hop.
    pub(crate) suffix: String,
    /// Trusted request for this hop (same agent, turn and original intent; this hop's suffix).
    pub(crate) request: VirtualFileRequest,
    /// Runtime-private preview version from this hop's approved `Ask`; never on the wire or a grant.
    pub(crate) preview_version: Option<VirtualFileVersion>,
}

impl RouteHop {
    /// Pinned provider registration instance for this hop.
    pub(crate) fn instance_id(&self) -> VirtualFileInstanceId {
        self.handle.instance_id()
    }

    fn identity(&self) -> RouteHopIdentity {
        RouteHopIdentity {
            instance_id: self.instance_id(),
            prefix: self.prefix.clone(),
            suffix: self.suffix.clone(),
        }
    }
}

/// Credit identity of one ordered hop: pinned instance, normalized prefix and exact suffix.
///
/// Spec: TOOL-API-06, PROTO-INV-05, PROTO-ACC-25
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RouteHopIdentity {
    pub(crate) instance_id: VirtualFileInstanceId,
    pub(crate) prefix: String,
    pub(crate) suffix: String,
}

/// Final destination identity of a pinned chain.
///
/// Spec: TOOL-API-06, PROTO-INV-05, PROTO-ACC-25
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum FinalDestinationIdentity {
    /// Terminal virtual destination; its final hop is the last entry of `hops`.
    Virtual,
    /// Terminal disk destination; resolved canonical authorized path.
    Disk { resolved_path: PathBuf },
}

/// Full ordered route identity bound to read credits and hashline tags.
///
/// `hops` carries every hop in order (including the final local provider); callers append the
/// final observed version or checked disk path/preimage identity in their own credit type.
///
/// Spec: TOOL-API-06, PROTO-INV-05, PROTO-ACC-25
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RouteCreditIdentity {
    pub(crate) hops: Vec<RouteHopIdentity>,
    pub(crate) destination: FinalDestinationIdentity,
}

/// Pinned terminal virtual destination.
///
/// Spec: PROTO-API-04, TOOL-API-06
#[derive(Clone)]
pub(crate) struct VirtualAccess {
    pub(crate) handle: VirtualFileProviderHandle,
    /// ASCII-normalized (lowercase) prefix of the final virtual hop.
    pub(crate) prefix: String,
    /// Exact opaque suffix at the final virtual destination.
    pub(crate) suffix: String,
    /// Trusted final request (same agent, turn and original intent; final suffix).
    pub(crate) request: VirtualFileRequest,
}

impl VirtualAccess {
    /// Pinned provider registration instance for the final virtual destination.
    pub(crate) fn instance_id(&self) -> VirtualFileInstanceId {
        self.handle.instance_id()
    }
}

/// Pinned terminal disk destination authorized through FsRoute's ordinary file authorization.
///
/// The `within` roots are additional required containment roots, enforced by CheckedIo at the
/// actual opened regular-file and verification parent handles (never by a pre-open path check).
///
/// Spec: PROTO-API-04, TOOL-API-06, PROTO-INV-05
pub(crate) struct DiskAccess {
    pub(crate) authorization: crate::tools::fs::AuthorizedFile,
}

impl DiskAccess {
    /// Canonical authorized actual path for checked terminal access.
    pub(crate) fn resolved_path(&self) -> &Path {
        &self.authorization.resolved_path
    }

    /// FsRoute's independently pinned disk authorization for this terminal hop.
    pub(crate) fn authorization(&self) -> &crate::tools::fs::AuthorizedFile {
        &self.authorization
    }
}

/// Pinned final destination of a route chain.
///
/// Spec: PROTO-API-04, TOOL-API-06
pub(crate) enum FinalAccess {
    Virtual(VirtualAccess),
    Disk(DiskAccess),
}

/// One complete ordered, independently authorized, pinned routing chain.
///
/// Spec: PROTO-API-04, TOOL-API-06, PROTO-INV-05
pub(crate) struct RouteChain {
    original: String,
    origin: VirtualFileRequest,
    hops: Vec<RouteHop>,
    forwards: usize,
    final_access: FinalAccess,
    scope: Scope,
    redactor: Redactor,
    /// Read-chain decision applied only when routing/reading the canonical artifact provider.
    read_decision: Option<bool>,
}

impl RouteChain {
    /// Original requested virtual target used for titles, results and credit display.
    pub(crate) fn display_path(&self) -> &str {
        &self.original
    }

    /// Whether any hop forwarded this endpoint.
    pub(crate) fn is_forwarded(&self) -> bool {
        self.forwards > 0
    }

    /// Whether any hop forwarded this endpoint.
    pub(crate) fn forwarded(&self) -> bool {
        self.forwards > 0
    }

    /// Terminal virtual destination, when the final destination is virtual.
    pub(crate) fn virtual_final(&self) -> Option<&VirtualAccess> {
        match &self.final_access {
            FinalAccess::Virtual(access) => Some(access),
            FinalAccess::Disk(_) => None,
        }
    }

    /// Terminal virtual destination, when the final destination is virtual.
    pub(crate) fn virtual_target(&self) -> Option<&VirtualAccess> {
        self.virtual_final()
    }

    /// Terminal disk destination, when the final destination is disk.
    pub(crate) fn disk_final(&self) -> Option<&DiskAccess> {
        match &self.final_access {
            FinalAccess::Virtual(_) => None,
            FinalAccess::Disk(access) => Some(access),
        }
    }

    /// Terminal disk destination, when the final destination is disk.
    pub(crate) fn disk_target(&self) -> Option<&DiskAccess> {
        self.disk_final()
    }

    /// Ordered route credit identity: full pinned chain plus final destination identity.
    pub(crate) fn credit_identity(&self) -> RouteCreditIdentity {
        let destination = match &self.final_access {
            FinalAccess::Virtual(_) => FinalDestinationIdentity::Virtual,
            FinalAccess::Disk(access) => FinalDestinationIdentity::Disk {
                resolved_path: access.resolved_path().to_path_buf(),
            },
        };
        RouteCreditIdentity {
            hops: self.hops.iter().map(RouteHop::identity).collect(),
            destination,
        }
    }

    /// Revalidates cancellation and trusted caller identity against the pinned origin.
    pub(crate) fn revalidate(&self) -> CoreResult<()> {
        revalidate_identity(&self.scope, &self.origin)
    }

    /// Revalidates cancellation, trusted caller identity and any pinned disk authorization.
    pub(crate) async fn revalidate_async(&self) -> CoreResult<()> {
        self.revalidate()?;
        if let FinalAccess::Disk(access) = &self.final_access {
            access
                .authorization
                .revalidate()
                .await
                .map_err(|error| self.redactor.redact_disk_auth(error))?;
            self.revalidate()?;
        }
        Ok(())
    }

    /// Whether this chain is one non-forwarded local `Read` of exact `mcp://tools/<nonempty>`.
    ///
    /// Spec: TOOL-API-03, MCP-API-04
    pub(crate) fn is_direct_mcp_detail(&self) -> bool {
        let Some(access) = self.virtual_target() else {
            return false;
        };
        !self.forwarded()
            && self.hops.len() == 1
            && self.forwards == 0
            && access.prefix == "mcp"
            && access.suffix.strip_prefix("tools/").is_some_and(|r| !r.is_empty())
            && self.origin.intent == FileOperation::Read
            && self.original == format!("mcp://{}", access.suffix)
            && access.request.path == access.suffix
            && access.request.intent == FileOperation::Read
    }

    /// Redacts forwarded destinations from an error, replacing them with the original target.
    ///
    /// Direct local chains return the error unchanged.
    ///
    /// Spec: PROTO-API-04, TOOL-API-06, PROTO-ACC-25
    pub(crate) fn redact_error(&self, error: CoreError) -> CoreError {
        self.redactor.redact(error)
    }

    /// Reads the final virtual destination after revalidation.
    ///
    /// Intermediate hops never perform content I/O. Errors from a forwarded chain are redacted
    /// to hide forwarded destinations; direct local chain errors are unchanged.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04
    pub(crate) async fn read_final(
        &self,
        scope: &Scope,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        let FinalAccess::Virtual(access) = &self.final_access else {
            return Err(policy::tool_error(
                "virtual file operation resolved to a disk destination",
            ));
        };
        self.revalidate()?;
        // Only the final local hop's own approved preview version drives `read_approved`
        // (matched by instance, prefix and suffix); upstream tokens are never used.
        let expected = self
            .hops
            .last()
            .filter(|hop| {
                hop.prefix == access.prefix
                    && hop.suffix == access.suffix
                    && hop.instance_id() == access.instance_id()
            })
            .and_then(|hop| hop.preview_version.as_ref());
        let snapshot = match expected {
            Some(expected) => access
                .handle
                .provider()
                .read_approved(scope, &access.request, expected)
                .await
                .map_err(|error| {
                    if matches!(error, CoreError::Cancelled) {
                        self.redact_error(error)
                    } else {
                        // Provider-side stale refusal fails closed value-free as well.
                        self.redact_error(policy::tool_error(STALE_PREVIEW_READ_ERROR))
                    }
                })?,
            None => read_provider(
                scope,
                access.handle.provider(),
                &access.request,
                self.read_decision,
            )
            .await
            .map_err(|error| self.redact_error(error))?,
        };
        self.revalidate()?;
        if let (Some(snapshot), Some(expected)) = (snapshot.as_ref(), expected) {
            // Runtime post-read verification still applies even for overriding providers.
            if snapshot.version != *expected {
                return Err(self.redact_error(policy::tool_error(
                    STALE_PREVIEW_READ_ERROR,
                )));
            }
        }
        Ok(snapshot)
    }

    /// Conditionally commits at the final virtual destination after revalidation.
    ///
    /// Intermediate hops never perform commit I/O; only the final pinned destination receives the
    /// original intent and conditional expectation. Errors from a forwarded chain are redacted.
    ///
    /// Spec: TOOL-API-06, PROTO-API-04
    pub(crate) async fn commit_final(
        &self,
        scope: &Scope,
        commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        let FinalAccess::Virtual(access) = &self.final_access else {
            return Err(policy::tool_error(
                "virtual file operation resolved to a disk destination",
            ));
        };
        self.revalidate()?;
        access
            .handle
            .provider()
            .commit(scope, &access.request, commit)
            .await
            .map_err(|error| self.redact_error(error))
    }
}

/// Resolves, authorizes and pins the complete route for one virtual operation target.
///
/// Each hop is authorized with the captured policy and original intent, then its pinned provider
/// `route` is called exactly once before any content I/O. Forward targets are validated,
/// cycle-checked and independently authorized. At most eight forwards are allowed; the ninth,
/// any cycle and any invalid/reserved/unregistered/unresolvable target fails closed.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17, PROTO-ACC-25
#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize_route(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &str,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
) -> CoreResult<RouteChain> {
    authorize_route_with_decision(
        scope, policy, action, path, call_id, description, preview, None,
    )
    .await
}

/// Resolves, authorizes and pins a read route with the read chain's explicit artifact read
/// decision, applied only when routing and reading the canonical artifact provider.
///
/// Spec: TOOL-API-02, DIR-INV-09
#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize_read_route(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &str,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
    read_decision: bool,
) -> CoreResult<RouteChain> {
    authorize_route_with_decision(
        scope,
        policy,
        action,
        path,
        call_id,
        description,
        preview,
        Some(read_decision),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn authorize_route_with_decision(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    path: &str,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
    read_decision: Option<bool>,
) -> CoreResult<RouteChain> {
    let (raw_prefix, suffix) = parse_endpoint(scope, path, "invalid virtual file target")?;
    let (agent, turn) = trusted_identity(scope)?;
    let registry = scope.require_service::<CanonicalRegistry>()?;
    let prefix = raw_prefix.to_ascii_lowercase();
    let handle = registry
        .0
        .get(&raw_prefix)
        .ok_or_else(|| policy::tool_error("virtual file provider is not registered"))?;
    let mut source_request = VirtualFileRequest {
        agent,
        turn,
        intent: action,
        path: suffix.clone(),
        detail_max_chars: None,
    };
    if action == FileOperation::Read
        && prefix == "mcp"
        && suffix.strip_prefix("tools/").is_some_and(|r| !r.is_empty())
    {
        // TOOL-API-03: query the pinned source provider budget ONCE; forward hops copy it.
        source_request.detail_max_chars =
            handle.provider().detail_read_budget_chars(&source_request);
    }
    let canonical = format!("{prefix}://{suffix}");
    let mut redactor = Redactor::new(path);
    let mut seen_uris = HashSet::new();
    let mut seen_instance_paths = HashSet::new();
    let mut seen_disk_paths = HashSet::new();
    seen_uris.insert(canonical);
    seen_instance_paths.insert((handle.instance_id(), suffix.clone()));
    let mut current = CurrentHop {
        handle,
        prefix,
        suffix,
        uri: path.to_string(),
        request: source_request.clone(),
    };
    let mut hops = Vec::new();
    let mut forwards = 0usize;
    loop {
        let hop_preview_version = authorize_virtual_hop(
            scope,
            policy,
            action,
            &current.uri,
            &current.request,
            &current.handle,
            call_id,
            description,
            preview,
        )
        .await
        .map_err(|error| redactor.redact(error))?;
        revalidate_identity(scope, &source_request)?;

        let route = {
            let provider = current.handle.provider();
            tokio::select! {
                result = route_provider(scope, provider, &current.request, read_decision) => result,
                _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            }
        }
        .map_err(|error| redactor.redact(error))?;
        revalidate_identity(scope, &source_request)?;

        match route {
            VirtualFileRoute::Local => {
                hops.push(RouteHop {
                    handle: current.handle.clone(),
                    prefix: current.prefix.clone(),
                    suffix: current.suffix.clone(),
                    request: current.request.clone(),
                    preview_version: hop_preview_version,
                });
                let access = VirtualAccess {
                    handle: current.handle,
                    prefix: current.prefix,
                    suffix: current.suffix,
                    request: current.request,
                };
                return Ok(RouteChain {
                    original: path.to_string(),
                    origin: source_request,
                    hops,
                    forwards,
                    final_access: FinalAccess::Virtual(access),
                    scope: scope.clone(),
                    redactor,
                    read_decision,
                });
            }
            VirtualFileRoute::Forward(target) => {
                if forwards >= MAX_FORWARDS {
                    return Err(forward_failure(path, "virtual file forwarding limit exceeded"));
                }
                match target {
                    VirtualFileForwardTarget::Disk {
                        path: disk_path,
                        within,
                    } => {
                        validate_disk_target(path, &disk_path, within.as_deref())?;
                        redactor.add_path(&disk_path);
                        if let Some(roots) = &within {
                            for root in roots {
                                redactor.add_path(root);
                            }
                        }
                        let authorized = crate::tools::fs::authorize_disk_hop(
                            scope,
                            policy,
                            action,
                            &disk_path,
                            within.as_deref(),
                            call_id,
                            description,
                            preview,
                        )
                        .await
                        .map_err(|error| redactor.redact_disk_auth(error))?;
                        revalidate_identity(scope, &source_request)?;
                        let resolved = authorized.resolved_path.clone();
                        redactor.add_path(&resolved);
                        if !seen_disk_paths.insert(resolved) {
                            return Err(forward_failure(path, "virtual file forwarding cycle detected"));
                        }
                        if let Some(roots) = authorized.within() {
                            for root in roots {
                                redactor.add_path(root);
                            }
                        }
                        hops.push(RouteHop {
                            handle: current.handle.clone(),
                            prefix: current.prefix.clone(),
                            suffix: current.suffix.clone(),
                            request: current.request.clone(),
                            preview_version: None,
                        });
                        forwards += 1;
                        let access = DiskAccess { authorization: authorized };
                        return Ok(RouteChain {
                            original: path.to_string(),
                            origin: source_request,
                            hops,
                            forwards,
                            final_access: FinalAccess::Disk(access),
                            scope: scope.clone(),
                            redactor,
                            read_decision,
                        });
                    }
                    VirtualFileForwardTarget::Virtual { uri } => {
                        let (next_raw_prefix, next_suffix) =
                            match parse_virtual_target(&uri) {
                                Ok(Some(target)) => {
                                    (target.prefix.to_string(), target.path.to_string())
                                }
                                _ => {
                                    return Err(forward_failure(
                                        path,
                                        "invalid forwarded virtual target",
                                    ));
                                }
                            };
                        let next_prefix = next_raw_prefix.to_ascii_lowercase();
                        let next_canonical = format!("{next_prefix}://{next_suffix}");
                        let registry = scope.require_service::<CanonicalRegistry>()?;
                        let next_handle = registry.0.get(&next_prefix).ok_or_else(|| {
                            forward_failure(path, "virtual file provider is not registered")
                        })?;
                        let next_instance_path =
                            (next_handle.instance_id(), next_suffix.clone());
                        if seen_uris.contains(&next_canonical)
                            || seen_instance_paths.contains(&next_instance_path)
                        {
                            return Err(forward_failure(
                                path,
                                "virtual file forwarding cycle detected",
                            ));
                        }
                        redactor.add_target(&uri, &next_canonical, &next_suffix);
                        seen_uris.insert(next_canonical);
                        seen_instance_paths.insert(next_instance_path);
                        hops.push(RouteHop {
                            handle: current.handle.clone(),
                            prefix: current.prefix.clone(),
                            suffix: current.suffix.clone(),
                            request: current.request.clone(),
                            preview_version: None,
                        });
                        forwards += 1;
                        let next_request = VirtualFileRequest {
                            agent: source_request.agent.clone(),
                            turn: source_request.turn.clone(),
                            intent: action,
                            path: next_suffix.clone(),
                            detail_max_chars: source_request.detail_max_chars,
                        };
                        current = CurrentHop {
                            handle: next_handle,
                            prefix: next_prefix,
                            suffix: next_suffix,
                            uri,
                            request: next_request,
                        };
                    }
                }
            }
        }
    }
}

/// Direct same-prefix virtual move authorization without forwarding.
///
/// Independently authorizes the source and every destination endpoint under the same captured
/// policy and invocation identity: explicit denies are prechecked across all endpoints before
/// any provider default callback, defaults are resolved, and all remaining `Ask` endpoints are
/// combined into approval requests carrying the actual source and destination URIs. One provider
/// instance is pinned for all endpoints, `route` is called once per endpoint after authorization,
/// and any `Forward` rejects the move without effects.
///
/// Returns the pinned source chain plus one pinned chain per destination in input order.
///
/// Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, TOOL-ACC-17, PROTO-ACC-25
#[allow(clippy::too_many_arguments)]
pub(crate) async fn authorize_virtual_move(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    source: &str,
    destinations: &[&str],
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
) -> CoreResult<(RouteChain, Vec<RouteChain>)> {
    let (source_prefix, source_suffix) =
        parse_endpoint(scope, source, "invalid virtual file target")?;
    let mut parsed_destinations: Vec<(String, String)> = Vec::with_capacity(destinations.len());
    for &destination in destinations {
        let (destination_prefix, destination_suffix) =
            parse_endpoint(scope, destination, "invalid virtual file destination")?;
        if !source_prefix.eq_ignore_ascii_case(&destination_prefix) {
            return Err(policy::tool_error("virtual file moves require the same prefix"));
        }
        parsed_destinations.push((destination.to_string(), destination_suffix));
    }
    let (agent, turn) = trusted_identity(scope)?;
    let registry = scope.require_service::<CanonicalRegistry>()?;
    let handle = registry
        .0
        .get(&source_prefix)
        .ok_or_else(|| policy::tool_error("virtual file provider is not registered"))?;
    let source_request = VirtualFileRequest {
        agent,
        turn,
        intent: action,
        path: source_suffix.clone(),
        detail_max_chars: None,
    };
    let destination_requests: Vec<VirtualFileRequest> = parsed_destinations
        .iter()
        .map(|(_, suffix)| VirtualFileRequest {
            agent: source_request.agent.clone(),
            turn: source_request.turn.clone(),
            intent: action,
            path: suffix.clone(),
            detail_max_chars: None,
        })
        .collect();
    let source_uri = source.to_string();
    let destination_uris: Vec<String> = parsed_destinations
        .iter()
        .map(|(uri, _)| uri.clone())
        .collect();

    let source_explicit = policy.virtual_files.action(&source_uri, action);
    let destination_explicit: Vec<Option<FileAction>> = destination_uris
        .iter()
        .map(|uri| policy.virtual_files.action(uri, action))
        .collect();
    if source_explicit == Some(FileAction::Deny)
        || destination_explicit
            .iter()
            .any(|action| *action == Some(FileAction::Deny))
    {
        return Err(policy::tool_error(
            "virtual file operation denied by virtual file policy",
        ));
    }

    let source_decision = resolve_decision(
        scope,
        &source_request,
        &handle,
        &source_request,
        source_explicit,
    )
    .await?;
    if source_decision == FileAction::Deny {
        return Err(policy::tool_error(
            "virtual file operation denied by virtual file policy",
        ));
    }
    let mut destination_decisions = Vec::with_capacity(destination_requests.len());
    for (request, explicit) in destination_requests.iter().zip(destination_explicit) {
        let decision =
            resolve_decision(scope, &source_request, &handle, request, explicit).await?;
        if decision == FileAction::Deny {
            return Err(policy::tool_error(
                "virtual file operation denied by virtual file policy",
            ));
        }
        destination_decisions.push(decision);
    }

    let ask_destinations: Vec<&String> = destination_uris
        .iter()
        .zip(&destination_decisions)
        .filter_map(|(uri, decision)| (*decision == FileAction::Ask).then_some(uri))
        .collect();
    if destination_uris.is_empty() {
        if source_decision == FileAction::Ask {
            approve_virtual(
                scope,
                &handle,
                &source_request,
                action,
                &source_uri,
                None,
                call_id,
                description,
                preview,
            )
            .await?;
            revalidate_identity(scope, &source_request)?;
        }
    } else if destination_uris.len() == 1 {
        // One move has exactly two endpoints: combine source and destination Ask endpoints
        // into one approval request carrying the actual source and destination URIs.
        if source_decision == FileAction::Ask || !ask_destinations.is_empty() {
            approve_virtual(
                scope,
                &handle,
                &source_request,
                action,
                &source_uri,
                Some(destination_uris[0].as_str()),
                call_id,
                description,
                preview,
            )
            .await?;
            revalidate_identity(scope, &source_request)?;
        }
    } else if source_decision == FileAction::Ask {
        // ApprovalOperation::VirtualFile carries one destination path; when the source needs
        // approval, pair it with the single Ask destination if any, otherwise approve the
        // source alone rather than re-sending it for every allowed destination.
        if let Some(uri) = ask_destinations.first() {
            approve_virtual(
                scope,
                &handle,
                &source_request,
                action,
                &source_uri,
                Some(uri.as_str()),
                call_id,
                description,
                preview,
            )
            .await?;
            revalidate_identity(scope, &source_request)?;
        } else {
            approve_virtual(
                scope,
                &handle,
                &source_request,
                action,
                &source_uri,
                None,
                call_id,
                description,
                preview,
            )
            .await?;
            revalidate_identity(scope, &source_request)?;
        }
        for uri in ask_destinations.iter().skip(1) {
            approve_virtual(
                scope,
                &handle,
                &source_request,
                action,
                &source_uri,
                Some(uri.as_str()),
                call_id,
                description,
                preview,
            )
            .await?;
            revalidate_identity(scope, &source_request)?;
        }
    } else {
        for uri in &ask_destinations {
            approve_virtual(
                scope,
                &handle,
                &source_request,
                action,
                &source_uri,
                Some(uri.as_str()),
                call_id,
                description,
                preview,
            )
            .await?;
            revalidate_identity(scope, &source_request)?;
        }
    }
    revalidate_identity(scope, &source_request)?;

    route_move_endpoint(scope, &source_request, &handle, &source_request).await?;
    for request in &destination_requests {
        route_move_endpoint(scope, &source_request, &handle, request).await?;
    }

    let prefix = source_prefix.to_ascii_lowercase();
    let source_hop = RouteHop {
        handle: handle.clone(),
        prefix: prefix.clone(),
        suffix: source_suffix,
        request: source_request.clone(),
        preview_version: None,
    };
    let source_access = VirtualAccess {
        handle: handle.clone(),
        prefix: prefix.clone(),
        suffix: source_hop.suffix.clone(),
        request: source_hop.request.clone(),
    };
    let source_chain = RouteChain {
        original: source_uri,
        origin: source_request.clone(),
        hops: vec![source_hop],
        forwards: 0,
        final_access: FinalAccess::Virtual(source_access),
        scope: scope.clone(),
        redactor: Redactor::new(source),
        read_decision: None,
    };

    let mut destination_chains = Vec::with_capacity(parsed_destinations.len());
    for ((destination, suffix), request) in
        parsed_destinations.into_iter().zip(destination_requests)
    {
        let hop = RouteHop {
            handle: handle.clone(),
            prefix: prefix.clone(),
            suffix: suffix.clone(),
            request: request.clone(),
            preview_version: None,
        };
        let access = VirtualAccess {
            handle: handle.clone(),
            prefix: prefix.clone(),
            suffix,
            request: request.clone(),
        };
        destination_chains.push(RouteChain {
            original: destination.clone(),
            origin: request,
            hops: vec![hop],
            forwards: 0,
            final_access: FinalAccess::Virtual(access),
            scope: scope.clone(),
            redactor: Redactor::new(&destination),
            read_decision: None,
        });
    }
    Ok((source_chain, destination_chains))
}

struct CurrentHop {
    handle: VirtualFileProviderHandle,
    prefix: String,
    suffix: String,
    uri: String,
    request: VirtualFileRequest,
}

fn parse_endpoint(
    scope: &Scope,
    target: &str,
    ordinary_error: &'static str,
) -> CoreResult<(String, String)> {
    match parse_virtual_target(target) {
        Ok(Some(parsed)) => Ok((parsed.prefix.to_string(), parsed.path.to_string())),
        Ok(None) => Err(policy::tool_error(ordinary_error)),
        Err(_) => Err(malformed_target_error(scope, target)),
    }
}

fn trusted_identity(scope: &Scope) -> CoreResult<(rcode_protocol::AgentContextState, rcode_protocol::TurnState)> {
    let agent = events::require_agent_context(scope)?;
    let turn = events::require_turn_state(scope)?;
    if agent.session_id != turn.session_id || agent.agent_id != turn.agent_id {
        return Err(policy::tool_error(
            "virtual file operation caller identity is inconsistent",
        ));
    }
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    Ok((agent, turn))
}

fn revalidate_identity(scope: &Scope, origin: &VirtualFileRequest) -> CoreResult<()> {
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let agent = events::require_agent_context(scope)?;
    let turn = events::require_turn_state(scope)?;
    if agent.session_id != origin.agent.session_id
        || agent.agent_id != origin.agent.agent_id
        || turn.session_id != origin.turn.session_id
        || turn.agent_id != origin.turn.agent_id
        || turn.turn_id != origin.turn.turn_id
    {
        return Err(policy::tool_error(
            "virtual file operation caller identity changed",
        ));
    }
    Ok(())
}

async fn authorize_virtual_hop(
    scope: &Scope,
    policy: &WorkspacePolicy,
    action: FileOperation,
    uri: &str,
    request: &VirtualFileRequest,
    handle: &VirtualFileProviderHandle,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
) -> CoreResult<Option<VirtualFileVersion>> {
    let explicit = policy.virtual_files.action(uri, action);
    if explicit == Some(FileAction::Deny) {
        return Err(policy::tool_error(
            "virtual file operation denied by virtual file policy",
        ));
    }
    let decision = resolve_decision(scope, request, handle, request, explicit).await?;
    if decision == FileAction::Deny {
        return Err(policy::tool_error(
            "virtual file operation denied by virtual file policy",
        ));
    }
    let preview_version = if decision == FileAction::Ask {
        approve_virtual(
            scope,
            handle,
            request,
            action,
            uri,
            None,
            call_id,
            description,
            preview,
        )
        .await?
    } else {
        None
    };
    revalidate_identity(scope, request)?;
    Ok(preview_version)
}

async fn resolve_decision(
    scope: &Scope,
    origin: &VirtualFileRequest,
    handle: &VirtualFileProviderHandle,
    request: &VirtualFileRequest,
    explicit: Option<FileAction>,
) -> CoreResult<FileAction> {
    let decision = match explicit {
        Some(action) => action,
        None => {
            revalidate_identity(scope, origin)?;
            let provider = handle.provider();
            let decision = tokio::select! {
                decision = provider.default_action(request) => decision,
                _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            };
            revalidate_identity(scope, origin)?;
            decision
        }
    };
    revalidate_identity(scope, origin)?;
    Ok(decision)
}

#[allow(clippy::too_many_arguments)]
async fn approve_virtual(
    scope: &Scope,
    handle: &VirtualFileProviderHandle,
    origin: &VirtualFileRequest,
    action: FileOperation,
    uri: &str,
    destination: Option<&str>,
    call_id: &str,
    description: Option<&str>,
    preview: FileApprovalPreviewSource<'_>,
) -> CoreResult<Option<VirtualFileVersion>> {
    if scope.cancellation().is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let broker = scope.service::<ApprovalBroker>().ok_or_else(|| {
        policy::tool_error("virtual file operation approval unavailable: no approval broker is available")
    })?;
    let operation = ApprovalOperation::VirtualFile {
        action,
        path: uri.to_string(),
        destination: destination.map(str::to_string),
    };
    let description = description
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("Access virtual file");
    let mut materialized = preview.materialize()?;
    let mut preview_version = None;
    // Reviewer-only disclosure for this pinned Ask hop only, before route/read and before
    // this hop's broker request; only selected content reaches the wire preview.
    if action == FileOperation::Read
        && origin.intent == FileOperation::Read
        && destination.is_none()
    {
        if let FileApprovalPreviewSource::Read(selection, default_read_chars) = preview {
            let reviewed = tokio::select! {
                result = handle.provider().read_approval_preview(scope, origin) => result,
                _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
            };
            revalidate_identity(scope, origin)?;
            if let Some(reviewed) = reviewed {
                let selected = selection.select(&reviewed.content.text, default_read_chars);
                if let FileApprovalPreview::Read { content, .. } = &mut materialized {
                    *content = Some(ApprovalPreviewContent {
                        format: reviewed.content.format,
                        text: selected.text,
                    });
                }
                preview_version = reviewed.version;
            }
        }
    }
    let pending = broker.request_with_preview_scoped(
        scope,
        origin.agent.session_id.clone(),
        origin.agent.agent_id.clone(),
        origin.turn.turn_id.clone(),
        call_id.to_string(),
        description,
        operation,
        materialized,
    );
    let decision = tokio::select! {
        decision = pending => decision,
        _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
    };
    match decision {
        ApprovalDecision::Allow => Ok(preview_version),
        ApprovalDecision::Deny(advice) => {
            Err(policy::tool_error(match advice {
                Some(advice) => format!("User denied. What to do instead:\n{advice}"),
                None => "User explicitly denied this virtual file operation.".to_string(),
            }))
        }
        ApprovalDecision::Unavailable(cause) => {
            Err(policy::tool_error(format!(
                "virtual file operation approval unavailable: {}",
                unavailable_reason(cause)
            )))
        }
    }
}

async fn route_provider(
    scope: &Scope,
    provider: &Arc<dyn VirtualFileProvider>,
    request: &VirtualFileRequest,
    read_decision: Option<bool>,
) -> CoreResult<VirtualFileRoute> {
    if let Some(decision) = read_decision {
        if let Some(result) =
            crate::tools::fs::artifact::route_canonical(scope, provider, request, decision).await
        {
            return result;
        }
    }
    provider.route(scope, request).await
}

async fn read_provider(
    scope: &Scope,
    provider: &Arc<dyn VirtualFileProvider>,
    request: &VirtualFileRequest,
    read_decision: Option<bool>,
) -> CoreResult<Option<VirtualFileSnapshot>> {
    if let Some(decision) = read_decision {
        if let Some(result) =
            crate::tools::fs::artifact::read_canonical(scope, provider, request, decision).await
        {
            return result;
        }
    }
    provider.read(scope, request).await
}

async fn route_move_endpoint(
    scope: &Scope,
    origin: &VirtualFileRequest,
    handle: &VirtualFileProviderHandle,
    request: &VirtualFileRequest,
) -> CoreResult<()> {
    revalidate_identity(scope, origin)?;
    let provider = handle.provider();
    let route = tokio::select! {
        result = provider.route(scope, request) => result,
        _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
    }?;
    revalidate_identity(scope, origin)?;
    match route {
        VirtualFileRoute::Local => Ok(()),
        VirtualFileRoute::Forward(_) => Err(policy::tool_error(
            "virtual file moves cannot use a forwarded route",
        )),
    }
}

fn validate_disk_target(
    original: &str,
    path: &Path,
    within: Option<&[PathBuf]>,
) -> CoreResult<()> {
    if !path.is_absolute() {
        return Err(forward_failure(
            original,
            "forwarded disk target must be absolute",
        ));
    }
    if let Some(roots) = within {
        if roots.is_empty() || roots.iter().any(|root| !root.is_absolute()) {
            return Err(forward_failure(
                original,
                "forwarded disk containment roots must be nonempty absolute paths",
            ));
        }
    }
    Ok(())
}

fn forward_failure(original: &str, reason: &str) -> CoreError {
    policy::tool_error(format!(
        "virtual file operation failed for '{}': {reason}",
        super::escape_target(original)
    ))
}

fn unavailable_reason(cause: ApprovalUnavailable) -> &'static str {
    match cause {
        ApprovalUnavailable::NoResponder => "no approval responder is subscribed",
        ApprovalUnavailable::Disconnected => "the approval responder disconnected",
        ApprovalUnavailable::Unsubscribed => "the approval responder unsubscribed",
        ApprovalUnavailable::SessionClosed => "the approval session was closed",
        ApprovalUnavailable::Shutdown => "the approval broker shut down",
        ApprovalUnavailable::DeliveryFailed => "approval delivery failed",
    }
}

#[derive(Clone)]
struct Redactor {
    original: String,
    secrets: Vec<String>,
}

impl Redactor {
    fn new(original: &str) -> Self {
        Self {
            original: original.to_string(),
            secrets: Vec::new(),
        }
    }

    fn add_secret(&mut self, secret: String) {
        if secret.is_empty() || secret == self.original {
            return;
        }
        if !self.secrets.iter().any(|existing| existing == &secret) {
            self.secrets.push(secret);
        }
    }

    fn add_target(&mut self, uri: &str, normalized_uri: &str, suffix: &str) {
        self.add_secret(uri.to_string());
        self.add_secret(normalized_uri.to_string());
        self.add_secret(suffix.to_string());
    }

    fn add_path(&mut self, path: &Path) {
        self.add_secret(path.display().to_string());
    }

    fn scrub(&self, text: &str) -> Option<String> {
        if self.secrets.is_empty() {
            return None;
        }
        let mut secrets: Vec<&String> = self.secrets.iter().collect();
        secrets.sort_by(|left, right| right.len().cmp(&left.len()));
        let mut output = text.to_string();
        let mut changed = false;
        for secret in secrets {
            if output.contains(secret.as_str()) {
                output = output.replace(secret.as_str(), &self.original);
                changed = true;
            }
        }
        changed.then_some(output)
    }

    fn redact(&self, error: CoreError) -> CoreError {
        if self.secrets.is_empty() {
            return error;
        }
        if let CoreError::Cancelled = &error {
            return CoreError::Cancelled;
        }
        match error {
            CoreError::External { extension, message } => {
                let message = match self.scrub(&message) {
                    Some(sanitized) => sanitized,
                    None => message,
                };
                CoreError::External { extension, message }
            }
            CoreError::Io(error) => match self.scrub(&error.to_string()) {
                Some(message) => CoreError::Io(std::io::Error::new(error.kind(), message)),
                None => CoreError::Io(error),
            },
            other => match self.scrub(&other.to_string()) {
                Some(message) => policy::tool_error(message),
                None => other,
            },
        }
    }

    fn redact_disk_auth(&self, error: CoreError) -> CoreError {
        if let CoreError::Cancelled = &error {
            return CoreError::Cancelled;
        }
        let text = error.to_string();
        let safe_prefixes = [
            "User denied. What to do instead:",
            "User explicitly denied this file operation.",
            "file operation approval unavailable:",
            "file operation denied by file policy:",
        ];
        if safe_prefixes
            .iter()
            .any(|prefix| text.starts_with(prefix))
        {
            return self.redact(error);
        }
        policy::tool_error(format!(
            "virtual file operation failed for '{}'",
            super::escape_target(&self.original)
        ))
    }
}
