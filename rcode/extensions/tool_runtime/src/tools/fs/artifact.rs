//! Canonical read-only `artifact://ID` virtual provider for private tool results.
//!
//! Authorization is always evaluated at the tool boundary against the current virtual file
//! policy and the inherited `tool.private_results` grant. The provider itself owns only routing
//! syntax and trusted provenance projection.
//!
//! Spec: PROTO-API-16, PROTO-API-04, TOOL-API-06

use crate::policy;
use crate::ToolFlagSampler;
use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, FileAction, FileOperation, PrivateResultAccess, VirtualFileCommit,
    VirtualFileCommitResult, VirtualFileFeedback, VirtualFileProvider, VirtualFileRegistry,
    VirtualFileRequest, VirtualFileRoute, VirtualFileSnapshot, VirtualFileVersion,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const ARTIFACT_PREFIX: &str = "artifact";
const ARTIFACT_ID_MAX_BYTES: usize = 64;

/// Samples the current read switch from the canonical registered provider's config sampler.
pub(crate) fn current_read_enabled(scope: &Scope) -> bool {
    scope
        .service::<ArtifactProviderMarker>()
        .map(|marker| marker.artifact.tool_flags.sample().enable_result_read)
        .unwrap_or(true)
}

fn read_allowed(tool_flags: &ToolFlagSampler, pinned: Option<bool>) -> bool {
    pinned.unwrap_or_else(|| tool_flags.sample().enable_result_read)
}

/// Trusted provenance for one recall, projected using only the requested alias.
///
/// Spec: PROTO-API-16, TOOL-API-06
pub(crate) struct ArtifactProvenance {
    /// Requested alias displayed in the provenance body; never the forwarded destination.
    pub(crate) locator: String,
    /// Requested alias suffix exposed as the feedback identifier.
    pub(crate) id: String,
    pub(crate) tool: String,
    pub(crate) complete: bool,
}

impl ArtifactProvenance {
    fn reference_line(&self) -> String {
        reference_prefix(&self.locator, &self.tool, self.complete)
    }

    /// Prefix shown outside the selected artifact text, carrying provenance and completeness.
    ///
    /// Spec: PROTO-API-16, TOOL-API-04
    pub(crate) fn prefix_line(&self) -> String {
        format!("{}\n", self.reference_line())
    }

    /// Trusted feedback exposed in the result envelope without forwarded destination aliases.
    ///
    /// Spec: PROTO-API-16, TOOL-API-06
    pub(crate) fn feedback(&self) -> VirtualFileFeedback {
        let wire = ProvenanceWire {
            id: self.id.clone(),
            tool: self.tool.clone(),
            complete: self.complete,
        };
        let data = serde_json::to_value(&wire).expect("artifact provenance serialization");
        let mut feedback = VirtualFileFeedback::default();
        feedback.message = Some(self.reference_line());
        feedback.data = Some(data);
        feedback
    }
}

fn bounded_tool_label(tool: &str) -> String {
    let clean = tool
        .chars()
        .map(|character| if character.is_control() { ' ' } else { character })
        .take(64)
        .collect::<String>();
    let boundary = crate::output::floor_char_boundary(&clean, 64);
    clean[..boundary].to_string()
}

fn reference_prefix(locator: &str, tool: &str, complete: bool) -> String {
    let tool = bounded_tool_label(tool);
    if complete {
        format!("{locator} (tool: {tool}; completeness: complete)")
    } else {
        format!(
            "{locator} (tool: {tool}; completeness: incomplete; remaining output is not recoverable)"
        )
    }
}

fn display_locator(requested_path: &str) -> String {
    requested_path
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect()
}

fn requested_suffix(requested_path: &str) -> String {
    match rcode_protocol::parse_virtual_target(requested_path) {
        Ok(Some(target)) => target.path.to_string(),
        _ => requested_path.to_string(),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProvenanceWire {
    id: String,
    tool: String,
    complete: bool,
}

fn invalid_provenance_error() -> CoreError {
    policy::tool_error("artifact provenance is unavailable")
}

/// Error for an explicit artifact range that cannot fit the effective output budget exactly.
///
/// Spec: TOOL-API-04, PROTO-API-16
pub(crate) fn range_too_large_error() -> CoreError {
    policy::tool_error(
        "requested artifact range cannot fit within the output budget; request a smaller range",
    )
}

fn invalid_reference_error() -> CoreError {
    policy::tool_error("invalid artifact reference")
}

fn read_only_error() -> CoreError {
    policy::tool_error("artifact:// references are read-only")
}

fn read_disabled_error() -> CoreError {
    policy::tool_error("artifact:// reads are disabled")
}

fn missing_access_error() -> CoreError {
    policy::tool_error("private artifact access is unavailable")
}

fn unavailable_error() -> CoreError {
    policy::tool_error("private artifact is unavailable")
}

fn valid_artifact_id(id: &str) -> bool {
    if id.is_empty() || id.len() > ARTIFACT_ID_MAX_BYTES {
        return false;
    }
    let mut words = 0usize;
    for word in id.split('-') {
        words += 1;
        if words > 3 || word.is_empty() || !word.bytes().all(|byte| byte.is_ascii_lowercase()) {
            return false;
        }
    }
    words == 3
}

fn recall_error(id: &str, error: CoreError) -> CoreError {
    if matches!(error, CoreError::Cancelled) {
        return CoreError::Cancelled;
    }
    let detail = match error {
        CoreError::External { message, .. } => message,
        CoreError::Config(message) => message,
        CoreError::Io(_) => "the stored artifact is corrupt or unreadable".to_string(),
        CoreError::LimitExceeded { .. } => "the stored artifact is unavailable".to_string(),
        other => other.to_string(),
    };
    let detail = detail.trim();
    if detail.is_empty() {
        policy::tool_error(format!("artifact://{id} is unavailable"))
    } else {
        policy::tool_error(format!("artifact://{id} is unavailable: {detail}"))
    }
}

/// Validates trusted provenance from the canonical provider and projects only the requested
/// alias into the provenance body and feedback.
///
/// Missing, malformed or mismatched provenance fails closed without exposing content.
///
/// Spec: PROTO-API-16, TOOL-API-06
pub(crate) fn requested_provenance(
    requested_path: &str,
    feedback: Option<&VirtualFileFeedback>,
    expected_final_id: &str,
) -> CoreResult<ArtifactProvenance> {
    let feedback = feedback.ok_or_else(invalid_provenance_error)?;
    let data = feedback.data.as_ref().ok_or_else(invalid_provenance_error)?;
    let wire: ProvenanceWire =
        serde_json::from_value(data.clone()).map_err(|_| invalid_provenance_error())?;
    if wire.id != expected_final_id
        || !valid_artifact_id(&wire.id)
        || wire.tool.trim().is_empty()
    {
        return Err(invalid_provenance_error());
    }
    Ok(ArtifactProvenance {
        locator: display_locator(requested_path),
        id: requested_suffix(requested_path),
        tool: wire.tool,
        complete: wire.complete,
    })
}

/// Canonical read-only private artifact provider.
///
/// Spec: PROTO-API-16, PROTO-API-04
pub(crate) struct ArtifactFileProvider {
    tool_flags: Arc<ToolFlagSampler>,
}

impl ArtifactFileProvider {
    async fn route_with_decision(
        &self,
        request: &VirtualFileRequest,
        read_decision: Option<bool>,
    ) -> CoreResult<VirtualFileRoute> {
        if request.intent == FileOperation::Read
            && !read_allowed(&self.tool_flags, read_decision)
        {
            return Err(read_disabled_error());
        }
        Ok(VirtualFileRoute::Local)
    }

    async fn read_with_decision(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        read_decision: Option<bool>,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        if request.intent != FileOperation::Read {
            return Err(read_only_error());
        }
        if !read_allowed(&self.tool_flags, read_decision) {
            return Err(read_disabled_error());
        }
        if !valid_artifact_id(&request.path) {
            return Err(invalid_reference_error());
        }
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let access = scope
            .get_inherited::<Arc<dyn PrivateResultAccess>>(&keys::PRIVATE_RESULTS)?
            .ok_or_else(missing_access_error)?;
        let recalled = tokio::select! {
            result = access.recall(scope, &request.path) => result,
            _ = scope.cancellation().cancelled() => return Err(CoreError::Cancelled),
        };
        let result = match recalled {
            Ok(result) => result,
            Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
            Err(error) => return Err(recall_error(&request.path, error)),
        };
        if result.id != request.path || result.validate().is_err() {
            return Err(unavailable_error());
        }
        let provenance = ArtifactProvenance {
            locator: format!("artifact://{}", result.id),
            id: result.id.clone(),
            tool: result.tool.clone(),
            complete: result.complete,
        };
        let wire = ProvenanceWire {
            id: provenance.id.clone(),
            tool: provenance.tool.clone(),
            complete: provenance.complete,
        };
        let data = serde_json::to_value(&wire).map_err(|_| invalid_provenance_error())?;
        let mut feedback = VirtualFileFeedback::default();
        feedback.message = Some(
            provenance
                .prefix_line()
                .trim_end_matches('\n')
                .to_string(),
        );
        feedback.data = Some(data);
        Ok(Some(VirtualFileSnapshot {
            text: result.text,
            version: VirtualFileVersion(result.id),
            feedback: Some(feedback),
        }))
    }
}

#[async_trait]
impl VirtualFileProvider for ArtifactFileProvider {
    /// Denies artifact reads before lookup when the read facility is disabled.
    ///
    /// Every direct and forwarded read hop resolves through this gate before the pinned chain
    /// can retrieve stored content; data is retained and later reloads (or other unrelated
    /// capabilities) are unaffected.
    ///
    /// Spec: TOOL-API-02, DIR-INV-09
    async fn route(
        &self,
        _scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<VirtualFileRoute> {
        self.route_with_decision(request, None).await
    }

    async fn read(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        self.read_with_decision(scope, request, None).await
    }

    async fn commit(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        Err(read_only_error())
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        if request.intent == FileOperation::Read && valid_artifact_id(&request.path) {
            FileAction::Allow
        } else {
            FileAction::Deny
        }
    }
}

/// Root-scoped identity of the canonical provider registration, used to distinguish trusted
/// artifact reads from third-party virtual providers.
struct ArtifactProviderMarker {
    provider: Arc<dyn VirtualFileProvider>,
    artifact: Arc<ArtifactFileProvider>,
}

/// Registers the canonical `artifact://ID` provider and its trusted identity on `init`.
///
/// Spec: PROTO-API-16, TOOL-API-06
pub(crate) fn register(
    scope: &Scope,
    registry: &VirtualFileRegistry,
    tool_flags: Arc<ToolFlagSampler>,
) -> CoreResult<()> {
    let artifact = Arc::new(ArtifactFileProvider { tool_flags });
    let provider: Arc<dyn VirtualFileProvider> = artifact.clone();
    registry.register(ARTIFACT_PREFIX, Arc::clone(&provider))?;
    scope.register_service::<ArtifactProviderMarker>(Arc::new(ArtifactProviderMarker {
        provider,
        artifact,
    }))
}

/// Routes through the canonical artifact provider only when the pinned provider is that
/// registration, applying the read chain's explicit decision. Third-party providers are never
/// wrapped by this decision.
pub(crate) async fn route_canonical(
    scope: &Scope,
    provider: &Arc<dyn VirtualFileProvider>,
    request: &VirtualFileRequest,
    read_decision: bool,
) -> Option<CoreResult<VirtualFileRoute>> {
    let marker = scope.service::<ArtifactProviderMarker>()?;
    if !Arc::ptr_eq(provider, &marker.provider) {
        return None;
    }
    Some(
        marker
            .artifact
            .route_with_decision(request, Some(read_decision))
            .await,
    )
}

/// Reads through the canonical artifact provider only when the pinned provider is that
/// registration, applying the read chain's explicit decision. Third-party providers are never
/// wrapped by this decision.
pub(crate) async fn read_canonical(
    scope: &Scope,
    provider: &Arc<dyn VirtualFileProvider>,
    request: &VirtualFileRequest,
    read_decision: bool,
) -> Option<CoreResult<Option<VirtualFileSnapshot>>> {
    let marker = scope.service::<ArtifactProviderMarker>()?;
    if !Arc::ptr_eq(provider, &marker.provider) {
        return None;
    }
    Some(
        marker
            .artifact
            .read_with_decision(scope, request, Some(read_decision))
            .await,
    )
}

/// Whether this pinned route final destination is the canonical artifact provider registration.
///
/// Spec: PROTO-API-16, TOOL-API-06
pub(crate) fn is_trusted_route(
    scope: &Scope,
    chain: &crate::virtual_access::RouteChain,
) -> bool {
    let Some(marker) = scope.service::<ArtifactProviderMarker>() else {
        return false;
    };
    chain
        .virtual_target()
        .is_some_and(|access| Arc::ptr_eq(access.handle.provider(), &marker.provider))
}
