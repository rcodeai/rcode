//! `config_loader`-owned `config://` virtual file provider (`CFG-API-11`, `PROTO-API-04`).
//!
//! The provider owns only the `config://` suffix grammar, stable per-accepted-epoch opaque
//! tokens, and read/commit orchestration. Safe metadata, released CQC projections, and
//! persistence-sensitivity classification live in the `catalog` child module; temporary
//! overlay CAS and mutation live in the `transaction` child module. No value, token, or
//! configuration diagnostic is logged or placed in an error message.

mod catalog;
mod transaction;

use crate::editor::ProjectVfsStageError;
use crate::transaction::OverlayEdit;
use crate::workspace::editor::ProjectVfsBinding;
use crate::editor;
use crate::{lock, LoaderCore, ReloadPermit};
use rcode_config_contract::{
    BindingGraph, BindingRegistry, Disclosure, EditorError, EffectiveOrigin, GuideSource, ProjectFile,
    ProjectTarget,
};
use rcode_core::{ConfigPath, ConfigReloadStatus, CoreError, CoreResult, Scope};
use rcode_protocol::{
    keys, ApprovalPreviewContent, FileAction, FileOperation, StatusBarRegistry, TextFormat,
    ToolRegistry, VirtualFileChange, VirtualFileCommit, VirtualFileCommitResult, VirtualFileExpected,
    VirtualFileFeedback, VirtualFileProvider, VirtualFileRegistration, VirtualFileRegistry,
    VirtualFileRequest, VirtualFileRoute, VirtualFileSnapshot, VirtualFileVersion,
    VirtualReadApprovalPreview,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OwnedMutexGuard;

/// URI prefix registered by this extension (`CFG-API-11`).
const PREFIX: &str = "config";

/// Token cache key component for the keyless `batch` route (`CFG-API-11`).
pub(super) const BATCH_TOKEN_KEY: &str = "batch";

/// Fixed `(reason, remediation)` line pair for one provider failure category (`CFG-API-11`).
type ProviderDiagnostic = (&'static str, &'static str);

const ROUTE_UNKNOWN: ProviderDiagnostic = (
    "config virtual file route is not supported",
    "Use config://global/values/<key>, config://global/batch, config://groups/, config://definitions/<key>, or config://guides/<key>.",
);
const ROUTE_MISSING_KEY: ProviderDiagnostic = (
    "config virtual file route is missing a key",
    "Use config://global/values/<key>, config://project/shared/values/<key>, config://project/local/values/<key>, config://groups/, or config://definitions/<key>.",
);
const ROUTE_GROUPS_TRAILING_SLASH: ProviderDiagnostic = (
    "config groups route requires a trailing slash",
    "Use config://groups/.",
);
const ROUTE_INVALID: ProviderDiagnostic = (
    "config virtual file path is not canonical",
    "Use a canonical TOML dotted key or prefix with bare ASCII letters, digits, _ or -, or basic-quoted segments for other characters, without whitespace, alternate quote styles, or extra expressions.",
);
const ROUTE_READ_ONLY: ProviderDiagnostic = (
    "config metadata routes are read-only",
    "Use Read with config://groups/, config://definitions/<key>, or config://guides/<key>; change settings with config://global/values/<key>.",
);
const BATCH_WRITE_ONLY: ProviderDiagnostic = (
    "config batch is write-only",
    "Use Write with config://global/batch (or config://project/shared/batch or config://project/local/batch) and a TOML document of registered settings.",
);
const BATCH_INPUT_INVALID: ProviderDiagnostic = (
    "config batch must contain registered nonexecutable settings",
    "Submit a nonempty TOML document using exact keys from config://groups/ and no executable strings.",
);
const READ_WRITE_ONLY: ProviderDiagnostic = (
    "config value is write-only and cannot be read",
    "Use Write with config://global/values/<key> (or the matching project values route) to replace the value; Read and Edit are not allowed.",
);
const READ_UNAVAILABLE: ProviderDiagnostic = (
    "config value is unavailable",
    "Use config://groups/ to list public keys and config://definitions/<key> for metadata; only declared safely readable settings can be read.",
);
const COMMIT_CONFLICT: ProviderDiagnostic = (
    "config value version does not match the current state",
    "Re-read the target with the same intent to get its current version token, then retry; Missing expectations are not accepted.",
);
const COMMIT_CHANGE_UNSUPPORTED: ProviderDiagnostic = (
    "config values support only put changes",
    "Submit a Put to config://global/values/<key> (or a matching project values route); Delete and Move are not supported.",
);
const PROJECT_TARGET_UNAVAILABLE: ProviderDiagnostic = (
    "config project target is unavailable",
    "Use a live Session with an active workspace.",
);
const PROJECT_FIELD_GLOBAL_ONLY: ProviderDiagnostic = (
    "config field is global only",
    "Check the field scope at config://definitions/<key>.",
);
const PROJECT_PERMISSION_MISSING: ProviderDiagnostic = (
    "config project permission is missing",
    "Ask the user to manage workspace permissions with /trust.",
);
const COMMIT_INPUT_INVALID: ProviderDiagnostic = (
    "config value must be one valid nonexecutable TOML value",
    "Submit exactly one plain TOML value with no key assignment, table header, extra expression, or executable ! string; escape a literal leading ! as \\!.",
);
const PATH_FORBIDDEN: ProviderDiagnostic = (
    "config path is not accessible or changeable through the virtual file surface",
    "Use a concrete setting key; config_loader.path, config_loader.env_prefix, and their ancestors are managed through startup configuration sources.",
);
const COMMIT_REJECTED: ProviderDiagnostic = (
    "config value was rejected by configuration validation",
    "Match the owning setting's declared syntax and constraints, then retry; use /config set in the CLI for the owner diagnostic.",
);
const COMMIT_FAILED: ProviderDiagnostic = (
    "config value could not be committed",
    "Re-read the target and retry; if the failure persists, inspect the active configuration state before another change.",
);
const METADATA_UNAVAILABLE: ProviderDiagnostic = (
    "config metadata is unavailable",
    "Verify the registered public owner declarations and retry config://groups/, config://definitions/<key>, or config://guides/<key>.",
);
const PROVIDER_UNAVAILABLE: ProviderDiagnostic = (
    "config virtual file provider is unavailable",
    "Wait for config_loader startup or shutdown to finish and retry in an active session.",
);

fn provider_error(diagnostic: ProviderDiagnostic) -> CoreError {
    let (reason, remediation) = diagnostic;
    CoreError::External {
        extension: "config_loader".to_string(),
        message: format!("{reason}\n{remediation}"),
    }
}

fn map_catalog_error(error: catalog::CatalogError) -> CoreError {
    match error {
        catalog::CatalogError::Graph => provider_error(METADATA_UNAVAILABLE),
        catalog::CatalogError::Unavailable => provider_error(READ_UNAVAILABLE),
    }
}

fn map_editor_error(error: EditorError) -> CoreError {
    match error {
        EditorError::InvalidPath => provider_error(PATH_FORBIDDEN),
        EditorError::InvalidInput => provider_error(COMMIT_INPUT_INVALID),
        EditorError::Conflict | EditorError::InvalidConfirmation => provider_error(COMMIT_CONFLICT),
        EditorError::ValidationRejected(_) => provider_error(COMMIT_REJECTED),
        EditorError::SourceUnavailable => provider_error(PROVIDER_UNAVAILABLE),
        EditorError::SaveFailed => provider_error(COMMIT_FAILED),
        EditorError::Cancelled => CoreError::Cancelled,
        EditorError::TerminalObserverPanic {
            observer_id,
            effective_version,
        } => CoreError::ConfigObserverPanicked {
            observer_id,
            version: effective_version,
        },
    }
}

/// Project `Temp` side addressed by a `project/{shared,local}/...` route (`CFG-API-11`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum ProjectTempKind {
    Shared,
    Local,
}

impl ProjectTempKind {
    fn from_file(file: ProjectFile) -> Self {
        match file {
            ProjectFile::Shared => Self::Shared,
            ProjectFile::Local => Self::Local,
        }
    }

    fn file(self) -> ProjectFile {
        match self {
            Self::Shared => ProjectFile::Shared,
            Self::Local => ProjectFile::Local,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Shared => "project_shared",
            Self::Local => "project_local",
        }
    }
}

/// Token scope target: process-root Global or exact `(canonical_cwd, ProjectFile)` (`CFG-API-11`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) enum VirtualFileTargetKey {
    Global,
    Project(PathBuf, ProjectTempKind),
}

impl VirtualFileTargetKey {
    fn project(target: &ProjectTarget) -> Self {
        Self::Project(
            target.canonical_cwd.clone(),
            ProjectTempKind::from_file(target.file),
        )
    }
}

/// Route kind component of a stable opaque token key (`CFG-API-11`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum VirtualFileRouteKind {
    Batch,
    Values,
    Groups,
    Definitions,
}

/// Token intent kind component of a stable opaque token key (`CFG-API-11`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum VirtualFileTokenKind {
    Readable,
    BlindWrite,
    BlindBatch,
}

struct VirtualFileTokenEntry {
    version: VirtualFileVersion,
    readable_authorized: bool,
    binding: Option<ProjectVfsBinding>,
}

struct GuideTokenEntry {
    version: VirtualFileVersion,
    body: String,
}

/// Process-local, value-free token cache stable per accepted loader epoch (`CFG-API-11`).
#[derive(Default)]
pub(super) struct VirtualFileTokenCache {
    epoch: u64,
    next_id: u64,
    entries: HashMap<
        (
            VirtualFileTargetKey,
            VirtualFileRouteKind,
            VirtualFileTokenKind,
        ),
        HashMap<String, VirtualFileTokenEntry>,
    >,
    guides: HashMap<String, GuideTokenEntry>,
}

impl VirtualFileTokenCache {
    #[cfg(test)]
    pub(super) fn issue(
        &mut self,
        target: &VirtualFileTargetKey,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> VirtualFileVersion {
        self.issue_with_binding(target, route, canonical, kind, None)
    }

    pub(super) fn issue_with_binding(
        &mut self,
        target: &VirtualFileTargetKey,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
        binding: Option<ProjectVfsBinding>,
    ) -> VirtualFileVersion {
        if let Some(existing) = self
            .entries
            .get(&(target.clone(), route, kind))
            .and_then(|route_entries| route_entries.get(canonical))
        {
            if existing.binding == binding {
                return existing.version.clone();
            }
        }
        let token = self.next_token();
        self.entries
            .entry((target.clone(), route, kind))
            .or_default()
            .insert(
                canonical.to_string(),
                VirtualFileTokenEntry {
                    version: token.clone(),
                    readable_authorized: false,
                    binding,
                },
            );
        token
    }

    pub(super) fn issue_guide(&mut self, canonical: &str, body: &str) -> VirtualFileVersion {
        if let Some(existing) = self.guides.get(canonical) {
            if existing.body == body {
                return existing.version.clone();
            }
        }
        let token = self.next_token();
        self.guides.insert(
            canonical.to_string(),
            GuideTokenEntry {
                version: token.clone(),
                body: body.to_string(),
            },
        );
        token
    }

    pub(super) fn prune_guides(&mut self, active: &[String]) {
        let active: HashSet<&str> = active.iter().map(String::as_str).collect();
        self.guides.retain(|canonical, _| active.contains(canonical.as_str()));
    }

    fn next_token(&mut self) -> VirtualFileVersion {
        self.next_id = self.next_id.wrapping_add(1);
        VirtualFileVersion(format!("config-{}", self.next_id))
    }

    #[cfg(test)]
    pub(super) fn verify(
        &self,
        target: &VirtualFileTargetKey,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> bool {
        self.verify_with_binding(target, version, route, canonical, kind, None)
    }

    pub(super) fn verify_with_binding(
        &self,
        target: &VirtualFileTargetKey,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
        binding: Option<&ProjectVfsBinding>,
    ) -> bool {
        self.entries
            .get(&(target.clone(), route, kind))
            .and_then(|route_entries| route_entries.get(canonical))
            .is_some_and(|entry| {
                &entry.version == version && entry.binding.as_ref() == binding
            })
    }

    pub(super) fn verify_commit(
        &self,
        target: &VirtualFileTargetKey,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> bool {
        self.verify_commit_with_binding(target, version, route, canonical, kind, None)
    }

    pub(super) fn verify_commit_with_binding(
        &self,
        target: &VirtualFileTargetKey,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
        binding: Option<&ProjectVfsBinding>,
    ) -> bool {
        match kind {
            VirtualFileTokenKind::BlindWrite | VirtualFileTokenKind::BlindBatch => {
                self.verify_with_binding(target, version, route, canonical, kind, binding)
            }
            VirtualFileTokenKind::Readable => {
                route == VirtualFileRouteKind::Values
                    && self
                        .entries
                        .get(&(target.clone(), route, kind))
                        .and_then(|route_entries| route_entries.get(canonical))
                        .is_some_and(|entry| {
                            &entry.version == version
                                && entry.readable_authorized
                                && entry.binding.as_ref() == binding
                        })
            }
        }
    }

    pub(super) fn mark_readable_projection(
        &mut self,
        target: &VirtualFileTargetKey,
        epoch: u64,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
    ) -> bool {
        if route != VirtualFileRouteKind::Values || self.epoch != epoch {
            return false;
        }
        let Some(entry) = self
            .entries
            .get_mut(&(target.clone(), VirtualFileRouteKind::Values, VirtualFileTokenKind::Readable))
            .and_then(|route_entries| route_entries.get_mut(canonical))
        else {
            return false;
        };
        if &entry.version != version {
            return false;
        }
        entry.readable_authorized = true;
        true
    }

    pub(super) fn advance_epoch(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.entries.clear();
    }

    pub(super) fn epoch(&self) -> u64 {
        self.epoch
    }

    #[cfg(test)]
    pub(super) fn guide_entry_count(&self) -> usize {
        self.guides.len()
    }
}

/// One parsed `config://` suffix route (`CFG-API-11`).
#[derive(Clone, Debug)]
enum VirtualRoute {
    Batch(Option<ProjectTempKind>),
    Values(ConfigPath, Option<ProjectTempKind>),
    Groups(Vec<String>),
    Definitions(ConfigPath),
    Guides(ConfigPath),
}

impl VirtualRoute {
    fn project_kind(&self) -> Option<ProjectTempKind> {
        match self {
            Self::Batch(kind) => *kind,
            Self::Values(_, kind) => *kind,
            Self::Groups(_) | Self::Definitions(_) | Self::Guides(_) => None,
        }
    }
}

/// Parses the exact opaque suffix after `config://` into one canonical route (`CFG-API-11`).
/// Legacy unscoped `values...` and `batch` suffixes are unrecognized unknown routes.
fn parse_route(raw: &str) -> CoreResult<VirtualRoute> {
    match raw {
        "global/batch" => return Ok(VirtualRoute::Batch(None)),
        "project/shared/batch" => {
            return Ok(VirtualRoute::Batch(Some(ProjectTempKind::Shared)));
        }
        "project/local/batch" => return Ok(VirtualRoute::Batch(Some(ProjectTempKind::Local))),
        "global/values" | "project/shared/values" | "project/local/values" => {
            return Err(provider_error(ROUTE_MISSING_KEY));
        }
        _ => {}
    }
    for (prefix, project) in [
        ("global/values/", None),
        ("project/shared/values/", Some(ProjectTempKind::Shared)),
        ("project/local/values/", Some(ProjectTempKind::Local)),
    ] {
        if let Some(rest) = raw.strip_prefix(prefix) {
            if rest.is_empty() {
                return Err(provider_error(ROUTE_MISSING_KEY));
            }
            return catalog::parse_canonical_key(rest)
                .map(|path| VirtualRoute::Values(path, project))
                .ok_or_else(|| provider_error(ROUTE_INVALID));
        }
    }
    if raw == "groups" {
        return Err(provider_error(ROUTE_GROUPS_TRAILING_SLASH));
    }
    if let Some(rest) = raw.strip_prefix("groups/") {
        if rest.is_empty() {
            return Ok(VirtualRoute::Groups(Vec::new()));
        }
        return catalog::parse_canonical_prefix(rest)
            .map(VirtualRoute::Groups)
            .ok_or_else(|| provider_error(ROUTE_INVALID));
    }
    if let Some(rest) = raw.strip_prefix("definitions/") {
        if rest.is_empty() {
            return Err(provider_error(ROUTE_MISSING_KEY));
        }
        return catalog::parse_canonical_key(rest)
            .map(VirtualRoute::Definitions)
            .ok_or_else(|| provider_error(ROUTE_INVALID));
    }
    if raw == "definitions" {
        return Err(provider_error(ROUTE_MISSING_KEY));
    }
    if let Some(rest) = raw.strip_prefix("guides/") {
        if rest.is_empty() {
            return Err(provider_error(ROUTE_MISSING_KEY));
        }
        return catalog::parse_canonical_key(rest)
            .map(VirtualRoute::Guides)
            .ok_or_else(|| provider_error(ROUTE_INVALID));
    }
    if raw == "guides" {
        return Err(provider_error(ROUTE_MISSING_KEY));
    }
    Err(provider_error(ROUTE_UNKNOWN))
}

/// Registers the single `config://` provider on the canonical root registry (`CFG-API-11`).
pub(super) fn register_provider(scope: &Scope, core: &Arc<LoaderCore>) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(VirtualFileRegistry::new()));
    let provider = Arc::new(ConfigVirtualFileProvider {
        core: Arc::downgrade(core),
        registration: Mutex::new(None),
    });
    let handle: Arc<dyn VirtualFileProvider> = provider.clone();
    let registration = registry.register(PREFIX, handle)?;
    *lock(&provider.registration) = Some(registration);
    Ok(())
}

struct ConfigVirtualFileProvider {
    core: Weak<LoaderCore>,
    /// Retained provider registration; dropping it does not unregister (`PROTO-API-04`).
    registration: Mutex<Option<VirtualFileRegistration>>,
}

impl ConfigVirtualFileProvider {
    fn session(&self) -> CoreResult<(Arc<LoaderCore>, Scope)> {
        let core = self
            .core
            .upgrade()
            .ok_or_else(|| provider_error(PROVIDER_UNAVAILABLE))?;
        let (sealed, scope) = {
            let state = lock(&core.state);
            (state.reload_gate_closed, state.scope.clone())
        };
        if sealed {
            return Err(CoreError::Cancelled);
        }
        let scope = scope.ok_or_else(|| provider_error(PROVIDER_UNAVAILABLE))?;
        Ok((core, scope))
    }

    fn registry(scope: &Scope) -> Option<Arc<BindingRegistry>> {
        scope.service::<BindingRegistry>()
    }
}

/// Resolves only declared closed `GuideSource` variants from current public Protocol registry
/// metadata (`CFG-API-11`, `CFG-ACC-43`). Never invokes definition/presentation callbacks,
/// reads configuration values, or performs I/O.
fn resolve_public_guide_sources(
    scope: &Scope,
    sources: &[GuideSource],
) -> catalog::PublicGuideSources {
    let wants_status = sources
        .iter()
        .any(|source| matches!(*source, GuideSource::StatusVariables));
    let wants_tools = sources
        .iter()
        .any(|source| matches!(*source, GuideSource::ToolNames));
    let wants_prefixes = sources
        .iter()
        .any(|source| matches!(*source, GuideSource::VirtualPrefixes));
    catalog::PublicGuideSources {
        status_variables: if wants_status {
            scope
                .service::<StatusBarRegistry>()
                .map(|registry| registry.declarations())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        tool_names: if wants_tools {
            scope
                .service::<ToolRegistry>()
                .map(|registry| registry.public_names())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        virtual_prefixes: if wants_prefixes {
            scope
                .service::<VirtualFileRegistry>()
                .map(|registry| registry.prefixes())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
    }
}

#[async_trait::async_trait]
impl VirtualFileProvider for ConfigVirtualFileProvider {
    async fn read(&self, scope: &Scope, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        let (core, loader_scope) = self.session()?;
        let (permit, transaction) = editor::enter_locked_transaction(&core, &loader_scope)
            .await
            .map_err(map_editor_error)?;
        let route = parse_route(&request.path)?;
        let (project_target, token_target) =
            resolve_route_target(scope, &core, route.project_kind())?;
        let snapshot = match (route, request.intent) {
            (VirtualRoute::Batch(_), FileOperation::Write) => {
                // Blind metadata-only batch preimage: no document, value, or existence read.
                let binding = project_binding_for_token(&core, project_target.as_ref())?;
                let version = core.virtual_file_token_with_binding(
                    &token_target,
                    VirtualFileRouteKind::Batch,
                    BATCH_TOKEN_KEY,
                    VirtualFileTokenKind::BlindBatch,
                    binding,
                );
                drop(transaction);
                Some(VirtualFileSnapshot {
                    text: String::new(),
                    version,
                    feedback: None,
                })
            }
            (VirtualRoute::Batch(_), FileOperation::Read | FileOperation::Edit) => {
                return Err(provider_error(BATCH_WRITE_ONLY));
            }
            (VirtualRoute::Values(path, _), FileOperation::Write) => {
                if !crate::transaction::valid_overlay_path(path.segments()) {
                    return Err(provider_error(PATH_FORBIDDEN));
                }
                // Blind metadata-only write preimage: no value, existence, or sensitivity read.
                let canonical = catalog::render_canonical_segments(path.segments());
                let binding = project_binding_for_token(&core, project_target.as_ref())?;
                let version = core.virtual_file_token_with_binding(
                    &token_target,
                    VirtualFileRouteKind::Values,
                    &canonical,
                    VirtualFileTokenKind::BlindWrite,
                    binding,
                );
                drop(transaction);
                Some(VirtualFileSnapshot {
                    text: String::new(),
                    version,
                    feedback: None,
                })
            }
            (VirtualRoute::Values(path, _), FileOperation::Read | FileOperation::Edit) => {
                read_values(
                    &core,
                    &loader_scope,
                    scope,
                    &path,
                    project_target,
                    transaction,
                )
                .await?
            }
            (VirtualRoute::Groups(prefix), FileOperation::Read) => {
                let canonical = catalog::render_canonical_segments(&prefix);
                let registry = Self::registry(&loader_scope);
                let graph =
                    catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
                let version = core.virtual_file_token(
                    VirtualFileRouteKind::Groups,
                    &canonical,
                    VirtualFileTokenKind::Readable,
                );
                drop(transaction);
                let text = catalog::groups_json(&graph, &prefix);
                Some(VirtualFileSnapshot {
                    text,
                    version,
                    feedback: None,
                })
            }
            (VirtualRoute::Definitions(path), FileOperation::Read) => {
                let canonical = catalog::render_canonical_segments(path.segments());
                let registry = Self::registry(&loader_scope);
                let graph =
                    catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
                let text = catalog::definition_json(&graph, &path);
                match text {
                    Some(text) => {
                        let version = core.virtual_file_token(
                            VirtualFileRouteKind::Definitions,
                            &canonical,
                            VirtualFileTokenKind::Readable,
                        );
                        drop(transaction);
                        Some(VirtualFileSnapshot {
                            text,
                            version,
                            feedback: None,
                        })
                    }
                    None => {
                        drop(transaction);
                        None
                    }
                }
            }
            (VirtualRoute::Guides(path), FileOperation::Read) => {
                let canonical = catalog::render_canonical_segments(path.segments());
                let registry = Self::registry(&loader_scope);
                let graph =
                    catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
                let active_guides = catalog::guide_keys(&graph);
                core.prune_guide_tokens(&active_guides);
                let guide = catalog::guide_spec(&graph, &path).map(|spec| {
                    let public = resolve_public_guide_sources(&loader_scope, spec.sources);
                    catalog::compose_guide(&spec, &public)
                });
                match guide {
                    Some(text) => {
                        let version = core.virtual_file_guide_token(&canonical, &text);
                        drop(transaction);
                        Some(VirtualFileSnapshot {
                            text,
                            version,
                            feedback: None,
                        })
                    }
                    None => {
                        drop(transaction);
                        None
                    }
                }
            }
            (
                VirtualRoute::Groups(_)
                | VirtualRoute::Definitions(_)
                | VirtualRoute::Guides(_),
                _,
            ) => {
                return Err(provider_error(ROUTE_READ_ONLY));
            }
        };
        drop(permit);
        Ok(snapshot)
    }

    async fn commit(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        let (core, loader_scope) = self.session()?;
        let (permit, transaction) = editor::enter_locked_transaction(&core, &loader_scope)
            .await
            .map_err(map_editor_error)?;
        let route = parse_route(&request.path)?;
        let (project_target, token_target) =
            resolve_route_target(scope, &core, route.project_kind())?;
        match route {
            VirtualRoute::Batch(_) => {
                commit_batch(
                    &core,
                    &loader_scope,
                    scope,
                    request.intent,
                    commit,
                    project_target,
                    token_target,
                    permit,
                    transaction,
                )
                .await
            }
            VirtualRoute::Groups(_) | VirtualRoute::Definitions(_) | VirtualRoute::Guides(_) => {
                Err(provider_error(ROUTE_READ_ONLY))
            }
            VirtualRoute::Values(path, _) => {
                let intent = request.intent;
                let token_kind = match intent {
                    FileOperation::Write => VirtualFileTokenKind::BlindWrite,
                    FileOperation::Edit => VirtualFileTokenKind::Readable,
                    FileOperation::Read => {
                        return Err(provider_error(COMMIT_CHANGE_UNSUPPORTED));
                    }
                };
                let VirtualFileCommit { expected, change } = commit;
                let VirtualFileChange::Put { text } = change else {
                    return Err(provider_error(COMMIT_CHANGE_UNSUPPORTED));
                };
                let expected_version = match expected {
                    VirtualFileExpected::Version(version) => version,
                    VirtualFileExpected::Missing => {
                        return Err(provider_error(COMMIT_CONFLICT));
                    }
                };
                let canonical = catalog::render_canonical_segments(path.segments());
                let expected_binding = project_binding_for_token(&core, project_target.as_ref())?;
                if !commit_token_valid(
                    &core,
                    &token_target,
                    VirtualFileRouteKind::Values,
                    &canonical,
                    token_kind,
                    &expected_version,
                    expected_binding.as_ref(),
                ) {
                    return Err(provider_error(COMMIT_CONFLICT));
                }
                if !crate::transaction::valid_overlay_path(path.segments()) {
                    return Err(provider_error(PATH_FORBIDDEN));
                }
                let expected = VirtualFileExpected::Version(expected_version.clone());
                let value = editor::parse_toml_value(&text).map_err(|error| match error {
                    EditorError::InvalidPath | EditorError::InvalidInput => {
                        provider_error(COMMIT_INPUT_INVALID)
                    }
                    other => map_editor_error(other),
                })?;
                let conflicts = Arc::new(Mutex::new(Vec::new()));
                let worker_conflicts = Arc::clone(&conflicts);
                let worker_core = Arc::clone(&core);
                let worker_scope = loader_scope.clone();
                let worker_invocation_scope = scope.clone();
                let worker_render_scope = scope.clone();
                let worker_path = path;
                let worker_canonical = canonical;
                let work = move |guard: OwnedMutexGuard<()>| {
                    async move {
                        if let Err(error) = editor::preflight_terminal(&worker_scope) {
                            return Err(map_editor_error(error));
                        }
                        if let Some(target) = project_target {
                            if !invocation_session_is_live(&worker_invocation_scope) {
                                return Err(provider_error(PROJECT_TARGET_UNAVAILABLE));
                            }
                            if !commit_token_valid(
                                &worker_core,
                                &token_target,
                                VirtualFileRouteKind::Values,
                                &worker_canonical,
                                token_kind,
                                &expected_version,
                                expected_binding.as_ref(),
                            ) {
                                return Err(provider_error(COMMIT_CONFLICT));
                            }
                            let kind = ProjectTempKind::from_file(target.file);
                            let registry = ConfigVirtualFileProvider::registry(&worker_scope);
                            let graph = catalog::verify_bindings(registry.as_deref())
                                .map_err(map_catalog_error)?;
                            let metadata = catalog::metadata_at(&graph, &worker_path);
                            let edits = vec![OverlayEdit::set(worker_path.clone(), value)];
                            let binding_for_stage = expected_binding
                                .ok_or_else(|| provider_error(COMMIT_CONFLICT))?;
                            let revision = worker_core
                                .stage_project_vfs_edits(
                                    &worker_scope,
                                    &target,
                                    edits,
                                    &graph,
                                    &binding_for_stage,
                                )
                                .await
                                .map_err(map_stage_error)?;
                            let post_binding = worker_core.project_vfs_binding(&target);
                            let (accepted_epoch, version) = {
                                let mut state = lock(&worker_core.state);
                                state.virtual_files.advance_epoch();
                                let epoch = state.virtual_files.epoch();
                                let version = state.virtual_files.issue_with_binding(
                                    &token_target,
                                    VirtualFileRouteKind::Values,
                                    &worker_canonical,
                                    VirtualFileTokenKind::Readable,
                                    post_binding,
                                );
                                (epoch, version)
                            };
                            let cutoff = match metadata {
                                Some(metadata) => {
                                    let capture = worker_core
                                        .capture_project_vfs_cutoff(&target, &metadata)
                                        .await
                                        .map_err(map_editor_error)?;
                                    drop(guard);
                                    match capture {
                                        Some(capture) => {
                                            let shadowed = capture.shadowed_by_higher;
                                            let captured_revision = capture.revision;
                                            let view = catalog::ProjectCutoffView {
                                                metadata: metadata.clone(),
                                                snapshot: capture.selected,
                                                field_sources: capture.field_sources,
                                            };
                                            let rendered = view
                                                .render(
                                                    &worker_render_scope,
                                                    graph.clone(),
                                                    registry.as_deref(),
                                                )
                                                .await;
                                            (Some(rendered), shadowed, captured_revision)
                                        }
                                        None => (None, None, revision),
                                    }
                                }
                                None => {
                                    drop(guard);
                                    (None, None, revision)
                                }
                            };
                            let visible_projection = cutoff.0.as_ref().is_some_and(|rendered| {
                                rendered.sensitivity == catalog::SensitivityClass::Ordinary
                                    && rendered.value.is_some()
                            });
                            if visible_projection {
                                authorize_readable_projection(
                                    &worker_core,
                                    &token_target,
                                    accepted_epoch,
                                    &version,
                                    &worker_canonical,
                                );
                            }
                            return Ok(build_project_commit_result(
                                version,
                                kind.label(),
                                cutoff.2,
                                cutoff.1,
                                cutoff.0,
                            ));
                        }
                        let acceptance = match worker_core
                            .commit_virtual_file_put(
                                &worker_scope,
                                VirtualFileRouteKind::Values,
                                &worker_canonical,
                                worker_path.clone(),
                                intent,
                                expected,
                                value,
                                worker_conflicts,
                            )
                            .await
                        {
                            Ok(acceptance) => acceptance,
                            Err(error) => return Err(map_editor_error(error)),
                        };
                        let accepted_epoch =
                            lock(&worker_core.state).virtual_files.epoch();
                        // Capture the accepted proof identity and post-acceptance released
                        // projection while still holding the transaction guard, then drop every
                        // loader lock before running owner presentation/feedback work.
                        let registry = ConfigVirtualFileProvider::registry(&worker_scope);
                        let graph = catalog::verify_bindings(registry.as_deref());
                        let captured = match &graph {
                            Ok(graph) => worker_core
                                .capture_value(&worker_scope, graph, &worker_path)
                                .ok()
                                .flatten(),
                            Err(_) => None,
                        };
                        drop(guard);
                        let paths = std::mem::take(&mut *lock(conflicts.as_ref()));
                        crate::override_warning::publish(&worker_scope, paths).await;
                        let rendered = match (graph, captured) {
                            (Ok(graph), Some(captured)) => {
                                captured
                                    .render(&worker_scope, graph, registry.as_deref())
                                    .await
                            }
                            _ => catalog::RenderedValue {
                                value: None,
                                pending: None,
                                effective_origin: Disclosure::Withheld,
                                sensitivity: catalog::SensitivityClass::Unknown,
                            },
                        };
                        let visible_projection = rendered.sensitivity
                            == catalog::SensitivityClass::Ordinary
                            && rendered.value.is_some()
                            && rendered.pending.is_some();
                        if visible_projection {
                            authorize_readable_projection(
                                &worker_core,
                                &VirtualFileTargetKey::Global,
                                accepted_epoch,
                                &acceptance.version,
                                &worker_canonical,
                            );
                        }
                        Ok(build_commit_result(
                            acceptance.version,
                            acceptance.outcome,
                            rendered,
                        ))
                    }
                };
                match editor::detached_task(permit, transaction, work).await {
                    Ok(result) => result,
                    Err(error) => Err(map_editor_error(error)),
                }
            }
        }
    }

    async fn route(&self, scope: &Scope, request: &VirtualFileRequest) -> CoreResult<VirtualFileRoute> {
        let route = parse_route(&request.path)?;
        if let Some(kind) = route.project_kind() {
            let (core, _) = self.session()?;
            let _ = resolve_project_target(scope, &core, kind)?;
        }
        Ok(VirtualFileRoute::Local)
    }

    async fn read_approved(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        expected: &VirtualFileVersion,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        if request.intent != FileOperation::Read {
            return self.read(scope, request).await;
        }
        let (path, project_kind) = match parse_route(&request.path) {
            Ok(VirtualRoute::Values(path, project)) => (path, project),
            _ => return self.read(scope, request).await,
        };
        let (core, loader_scope) = self.session()?;
        let (permit, transaction) = editor::enter_locked_transaction(&core, &loader_scope)
            .await
            .map_err(map_editor_error)?;
        let (project_target, token_target) =
            resolve_route_target(scope, &core, project_kind)?;
        if !crate::transaction::valid_overlay_path(path.segments()) {
            return Err(provider_error(PATH_FORBIDDEN));
        }
        let canonical = catalog::render_canonical_segments(path.segments());
        let current_binding = project_binding_for_token(&core, project_target.as_ref())?;
        let matches_expected = lock(&core.state).virtual_files.verify_with_binding(
            &token_target,
            expected,
            VirtualFileRouteKind::Values,
            &canonical,
            VirtualFileTokenKind::Readable,
            current_binding.as_ref(),
        );
        if !matches_expected {
            return Err(provider_error(COMMIT_CONFLICT));
        }
        let snapshot = read_values(
            &core,
            &loader_scope,
            scope,
            &path,
            project_target,
            transaction,
        )
        .await?;
        drop(permit);
        Ok(snapshot)
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        if request.intent != FileOperation::Read {
            return FileAction::Ask;
        }
        match parse_route(&request.path) {
            Ok(
                VirtualRoute::Groups(_)
                | VirtualRoute::Definitions(_)
                | VirtualRoute::Guides(_),
            ) => FileAction::Allow,
            _ => FileAction::Ask,
        }
    }

    async fn read_approval_preview(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> Option<VirtualReadApprovalPreview> {
        if request.intent != FileOperation::Read {
            return None;
        }
        let Ok((core, loader_scope)) = self.session() else {
            return None;
        };
        let Ok((permit, transaction)) = editor::enter_locked_transaction(&core, &loader_scope).await else {
            return None;
        };
        let Ok(VirtualRoute::Values(path, project_kind)) = parse_route(&request.path) else {
            return None;
        };
        if !crate::transaction::valid_overlay_path(path.segments()) {
            return None;
        }
        let canonical = catalog::render_canonical_segments(path.segments());
        let registry = Self::registry(&loader_scope);
        let Ok(graph) = catalog::verify_bindings(registry.as_deref()) else {
            return None;
        };
        if let Some(kind) = project_kind {
            let Ok(target) = resolve_project_target(scope, &core, kind) else {
                return None;
            };
            let metadata = catalog::metadata_at(&graph, &path)?;
            let capture = core
                .capture_project_vfs_cutoff(&target, &metadata)
                .await
                .ok()
                .flatten()?;
            let (version, _) = capture_readable_token(
                &core,
                &VirtualFileTargetKey::project(&target),
                &canonical,
                Some(capture.binding),
            );
            drop(transaction);
            let view = catalog::ProjectCutoffView {
                metadata,
                snapshot: capture.selected,
                field_sources: capture.field_sources,
            };
            let rendered = view.render(scope, graph, registry.as_deref()).await;
            drop(permit);
            return match (rendered.sensitivity, rendered.value) {
                (catalog::SensitivityClass::Ordinary, Some(value)) => {
                    Some(VirtualReadApprovalPreview {
                        content: ApprovalPreviewContent {
                            format: TextFormat::Plain,
                            text: value.as_str().to_string(),
                        },
                        version: Some(version),
                    })
                }
                _ => None,
            };
        }
        let Ok(Some(captured)) = core.capture_value(&loader_scope, &graph, &path) else {
            return None;
        };
        let (version, _) =
            capture_readable_token(&core, &VirtualFileTargetKey::Global, &canonical, None);
        drop(transaction);
        let rendered = captured
            .render(&loader_scope, graph, registry.as_deref())
            .await;
        drop(permit);
        match (rendered.sensitivity, rendered.value) {
            (catalog::SensitivityClass::Ordinary, Some(value)) => {
                Some(VirtualReadApprovalPreview {
                    content: ApprovalPreviewContent {
                        format: TextFormat::Plain,
                        text: value.as_str().to_string(),
                    },
                    version: Some(version),
                })
            }
            _ => None,
        }
    }
}

/// Runs one global or project `batch` blind `Put` through the shared locked CAS and detached
/// settlement path (`CFG-API-11`). Success returns only the post-acceptance blind batch token.
async fn commit_batch(
    core: &Arc<LoaderCore>,
    scope: &Scope,
    invocation_scope: &Scope,
    intent: FileOperation,
    commit: VirtualFileCommit,
    project_target: Option<ProjectTarget>,
    token_target: VirtualFileTargetKey,
    permit: ReloadPermit,
    transaction: OwnedMutexGuard<()>,
) -> CoreResult<VirtualFileCommitResult> {
    if intent != FileOperation::Write {
        return Err(provider_error(BATCH_WRITE_ONLY));
    }
    let VirtualFileCommit { expected, change } = commit;
    let VirtualFileChange::Put { text } = change else {
        return Err(provider_error(BATCH_WRITE_ONLY));
    };
    let expected_version = match expected {
        VirtualFileExpected::Version(version) => version,
        VirtualFileExpected::Missing => return Err(provider_error(COMMIT_CONFLICT)),
    };
    let expected_binding = project_binding_for_token(core, project_target.as_ref())?;
    if !commit_token_valid(
        core,
        &token_target,
        VirtualFileRouteKind::Batch,
        BATCH_TOKEN_KEY,
        VirtualFileTokenKind::BlindBatch,
        &expected_version,
        expected_binding.as_ref(),
    ) {
        return Err(provider_error(COMMIT_CONFLICT));
    }
    let registry = ConfigVirtualFileProvider::registry(scope);
    let graph = catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
    let entries = parse_batch_document(&graph, &text)?;
    let expected_version_for_stage = expected_version.clone();
    let expected = VirtualFileExpected::Version(expected_version);
    let conflicts = Arc::new(Mutex::new(Vec::new()));
    let worker_conflicts = Arc::clone(&conflicts);
    let worker_core = Arc::clone(core);
    let worker_scope = scope.clone();
    let worker_invocation_scope = invocation_scope.clone();
    let work = move |guard: OwnedMutexGuard<()>| {
        async move {
            if let Err(error) = editor::preflight_terminal(&worker_scope) {
                return Err(map_editor_error(error));
            }
            if let Some(target) = project_target {
                if !invocation_session_is_live(&worker_invocation_scope) {
                    return Err(provider_error(PROJECT_TARGET_UNAVAILABLE));
                }
                if !commit_token_valid(
                    &worker_core,
                    &token_target,
                    VirtualFileRouteKind::Batch,
                    BATCH_TOKEN_KEY,
                    VirtualFileTokenKind::BlindBatch,
                    &expected_version_for_stage,
                    expected_binding.as_ref(),
                ) {
                    return Err(provider_error(COMMIT_CONFLICT));
                }
                let edits: Vec<OverlayEdit> = entries
                    .into_iter()
                    .map(|(path, value)| OverlayEdit::set(path, value))
                    .collect();
                let binding_for_stage = expected_binding
                    .ok_or_else(|| provider_error(COMMIT_CONFLICT))?;
                worker_core
                    .stage_project_vfs_edits(&worker_scope, &target, edits, &graph, &binding_for_stage)
                    .await
                    .map_err(map_stage_error)?;
                let post_binding = worker_core.project_vfs_binding(&target);
                let version = {
                    let mut state = lock(&worker_core.state);
                    state.virtual_files.advance_epoch();
                    state.virtual_files.issue_with_binding(
                        &token_target,
                        VirtualFileRouteKind::Batch,
                        BATCH_TOKEN_KEY,
                        VirtualFileTokenKind::BlindBatch,
                        post_binding,
                    )
                };
                drop(guard);
                return Ok(VirtualFileCommitResult {
                    version: Some(version),
                    actual_text: None,
                    content_withheld: true,
                    feedback: None,
                });
            }
            let result = worker_core
                .commit_virtual_file_batch(
                    &worker_scope,
                    BATCH_TOKEN_KEY,
                    intent,
                    expected,
                    entries,
                    worker_conflicts,
                )
                .await;
            drop(guard);
            let paths = std::mem::take(&mut *lock(conflicts.as_ref()));
            crate::override_warning::publish(&worker_scope, paths).await;
            let version = result.map_err(map_editor_error)?;
            Ok(VirtualFileCommitResult {
                version: Some(version),
                actual_text: None,
                content_withheld: true,
                feedback: None,
            })
        }
    };
    match editor::detached_task(permit, transaction, work).await {
        Ok(result) => result,
        Err(error) => Err(map_editor_error(error)),
    }
}

/// Parses one nonempty batch TOML document into exact registered public key replacements
/// (`CFG-API-11`). Tables descend only through unregistered grouping segments; an exact
/// registered key consumes its whole value, including tables and arrays.
fn parse_batch_document(
    graph: &BindingGraph,
    text: &str,
) -> CoreResult<Vec<(ConfigPath, toml::Value)>> {
    let document = toml::from_str::<toml::Value>(text)
        .map_err(|_| provider_error(BATCH_INPUT_INVALID))?;
    let toml::Value::Table(table) = &document else {
        return Err(provider_error(BATCH_INPUT_INVALID));
    };
    if table.is_empty() {
        return Err(provider_error(BATCH_INPUT_INVALID));
    }
    let mut entries = Vec::new();
    let mut path = Vec::new();
    for (segment, value) in table {
        path.push(segment.clone());
        let result = collect_batch_entry(graph, value, &mut path, &mut entries);
        path.pop();
        result?;
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(entries)
}

fn collect_batch_entry(
    graph: &BindingGraph,
    value: &toml::Value,
    path: &mut Vec<String>,
    entries: &mut Vec<(ConfigPath, toml::Value)>,
) -> CoreResult<()> {
    let Some(segment) = path.last() else {
        return Err(provider_error(BATCH_INPUT_INVALID));
    };
    if !catalog::valid_public_segment(segment) {
        return Err(provider_error(BATCH_INPUT_INVALID));
    }
    if catalog::has_exact_public_key(graph, path.as_slice()) {
        if !crate::transaction::valid_overlay_path(path.as_slice()) {
            return Err(provider_error(PATH_FORBIDDEN));
        }
        if editor::contains_executable_string(value) {
            return Err(provider_error(BATCH_INPUT_INVALID));
        }
        let config_path = ConfigPath::new(path.iter().map(String::as_str))
            .map_err(|_| provider_error(BATCH_INPUT_INVALID))?;
        entries.push((config_path, value.clone()));
        return Ok(());
    }
    match value {
        toml::Value::Table(children) if !children.is_empty() => {
            for (segment, child) in children {
                path.push(segment.clone());
                let result = collect_batch_entry(graph, child, path, entries);
                path.pop();
                result?;
            }
            Ok(())
        }
        _ => {
            if !crate::transaction::valid_overlay_path(path.as_slice()) {
                return Err(provider_error(PATH_FORBIDDEN));
            }
            Err(provider_error(BATCH_INPUT_INVALID))
        }
    }
}

/// Resolves `(Option<ProjectTarget>, VirtualFileTargetKey)` for a route under invocation `scope`
/// (`CFG-API-11`). Non-project routes always address Global state regardless of Session cwd.
fn resolve_route_target(
    invocation_scope: &Scope,
    core: &LoaderCore,
    project_kind: Option<ProjectTempKind>,
) -> CoreResult<(Option<ProjectTarget>, VirtualFileTargetKey)> {
    match project_kind {
        Some(kind) => {
            let target = resolve_project_target(invocation_scope, core, kind)?;
            let key = VirtualFileTargetKey::project(&target);
            Ok((Some(target), key))
        }
        None => Ok((None, VirtualFileTargetKey::Global)),
    }
}

/// Resolves the project route's exact target workspace solely from trusted invocation `scope`
/// inherited `SESSION_META.directory` (`CFG-API-11`, `CFG-ACC-47`).
fn resolve_project_target(
    invocation_scope: &Scope,
    core: &LoaderCore,
    kind: ProjectTempKind,
) -> CoreResult<ProjectTarget> {
    if !invocation_session_is_live(invocation_scope) {
        return Err(provider_error(PROJECT_TARGET_UNAVAILABLE));
    }
    let meta = invocation_scope
        .get_inherited(&keys::SESSION_META)
        .map_err(|_| provider_error(PROJECT_TARGET_UNAVAILABLE))?
        .ok_or_else(|| provider_error(PROJECT_TARGET_UNAVAILABLE))?;
    let canonical_cwd = meta
        .directory
        .ok_or_else(|| provider_error(PROJECT_TARGET_UNAVAILABLE))?;
    let target = ProjectTarget {
        canonical_cwd,
        file: kind.file(),
    };
    if !core.project_vfs_target_active(&target) {
        return Err(provider_error(PROJECT_TARGET_UNAVAILABLE));
    }
    Ok(target)
}

/// Checks live non-closed Session state: a closed Session cancels its exact Session Scope
/// (inherited by child invocation scopes), and when a `SessionController` is registered its
/// current live-incarnation `ScopeId` must belong to this scope's lineage.
fn invocation_session_is_live(invocation_scope: &Scope) -> bool {
    if invocation_scope.cancellation().is_cancelled() {
        return false;
    }
    let Ok(Some(meta)) = invocation_scope.get_inherited(&keys::SESSION_META) else {
        return false;
    };
    if let Some(controller) =
        invocation_scope.service::<dyn rcode_protocol::SessionController>()
    {
        let Some(paths) = controller.live_status_paths(&meta.session_id) else {
            return false;
        };
        return invocation_scope
            .lineage()
            .iter()
            .any(|id| *id == paths.scope_id);
    }
    true
}

fn project_binding_for_token(
    core: &LoaderCore,
    project_target: Option<&ProjectTarget>,
) -> CoreResult<Option<ProjectVfsBinding>> {
    match project_target {
        Some(target) => core
            .project_vfs_binding(target)
            .map(Some)
            .ok_or_else(|| provider_error(PROJECT_TARGET_UNAVAILABLE)),
        None => Ok(None),
    }
}

fn map_stage_error(error: ProjectVfsStageError) -> CoreError {
    match error {
        ProjectVfsStageError::Target => provider_error(PROJECT_TARGET_UNAVAILABLE),
        ProjectVfsStageError::FieldScope => provider_error(PROJECT_FIELD_GLOBAL_ONLY),
        ProjectVfsStageError::Permission => provider_error(PROJECT_PERMISSION_MISSING),
        ProjectVfsStageError::Validation => provider_error(COMMIT_REJECTED),
        ProjectVfsStageError::Editor(error) => map_editor_error(error),
    }
}

fn origin_name(origin: EffectiveOrigin) -> &'static str {
    match origin {
        EffectiveOrigin::Global => "global",
        EffectiveOrigin::Workspace => "workspace",
        EffectiveOrigin::Mixed => "mixed",
    }
}

/// Verifies the expected opaque token against the current accepted epoch under the held
/// transaction guard before decoding submitted input (`CFG-API-11`).
fn commit_token_valid(
    core: &LoaderCore,
    target: &VirtualFileTargetKey,
    route: VirtualFileRouteKind,
    canonical: &str,
    kind: VirtualFileTokenKind,
    expected: &VirtualFileVersion,
    binding: Option<&ProjectVfsBinding>,
) -> bool {
    let state = lock(&core.state);
    state
        .virtual_files
        .verify_commit_with_binding(target, expected, route, canonical, kind, binding)
}

/// Captures the stable readable token and its accepted epoch atomically under the held
/// transaction guard (`CFG-API-11`).
fn capture_readable_token(
    core: &LoaderCore,
    target: &VirtualFileTargetKey,
    canonical: &str,
    binding: Option<ProjectVfsBinding>,
) -> (VirtualFileVersion, u64) {
    let mut state = lock(&core.state);
    let version = state.virtual_files.issue_with_binding(
        target,
        VirtualFileRouteKind::Values,
        canonical,
        VirtualFileTokenKind::Readable,
        binding,
    );
    let epoch = state.virtual_files.epoch();
    (version, epoch)
}

/// Records a proven safe readable projection for the exact token only if that token still
/// belongs to the current accepted epoch, target scope, and canonical path (`CFG-API-11`).
fn authorize_readable_projection(
    core: &LoaderCore,
    target: &VirtualFileTargetKey,
    epoch: u64,
    version: &VirtualFileVersion,
    canonical: &str,
) {
    let mut state = lock(&core.state);
    let _ = state.virtual_files.mark_readable_projection(
        target,
        epoch,
        version,
        VirtualFileRouteKind::Values,
        canonical,
    );
}

/// Reads one safe released CQC `values` projection (`CFG-API-11`, `CQC-ACC-16`): global from
/// root `Effective` release and project from the through-target-project-`Temp` cutoff release.
async fn read_values(
    core: &LoaderCore,
    loader_scope: &Scope,
    render_scope: &Scope,
    path: &ConfigPath,
    project_target: Option<ProjectTarget>,
    transaction: OwnedMutexGuard<()>,
) -> CoreResult<Option<VirtualFileSnapshot>> {
    if !crate::transaction::valid_overlay_path(path.segments()) {
        return Err(provider_error(PATH_FORBIDDEN));
    }
    let registry = ConfigVirtualFileProvider::registry(loader_scope);
    let graph = catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
    let canonical = catalog::render_canonical_segments(path.segments());
    if let Some(target) = project_target {
        let kind = ProjectTempKind::from_file(target.file);
        let token_target = VirtualFileTargetKey::project(&target);
        let Some(metadata) = catalog::metadata_at(&graph, path) else {
            return Err(provider_error(READ_UNAVAILABLE));
        };
        let capture = core
            .capture_project_vfs_cutoff(&target, &metadata)
            .await
            .map_err(map_editor_error)?
            .ok_or_else(|| provider_error(PROJECT_TARGET_UNAVAILABLE))?;
        let (version, token_epoch) = capture_readable_token(
            core,
            &token_target,
            &canonical,
            Some(capture.binding),
        );
        let shadowed_by_higher = capture.shadowed_by_higher;
        drop(transaction);
        let view = catalog::ProjectCutoffView {
            metadata,
            snapshot: capture.selected,
            field_sources: capture.field_sources,
        };
        let rendered = view.render(render_scope, graph, registry.as_deref()).await;
        return match (rendered.sensitivity, rendered.value) {
            (catalog::SensitivityClass::WriteOnly, _) => Err(provider_error(READ_WRITE_ONLY)),
            (catalog::SensitivityClass::Ordinary, Some(value)) => {
                authorize_readable_projection(
                    core,
                    &token_target,
                    token_epoch,
                    &version,
                    &canonical,
                );
                let mut data = serde_json::Map::new();
                data.insert(
                    "target".to_string(),
                    serde_json::Value::String(kind.label().to_string()),
                );
                if let Some(shadowed) = shadowed_by_higher {
                    data.insert(
                        "shadowed_by_higher".to_string(),
                        serde_json::Value::Bool(shadowed),
                    );
                }
                if let Disclosure::Known(origin) = rendered.effective_origin {
                    data.insert(
                        "effective_origin".to_string(),
                        serde_json::Value::String(origin_name(origin).to_string()),
                    );
                }
                Ok(Some(VirtualFileSnapshot {
                    text: value.as_str().to_string(),
                    version,
                    feedback: Some(VirtualFileFeedback {
                        message: None,
                        data: Some(serde_json::Value::Object(data)),
                        warnings: Vec::new(),
                        suggestions: Vec::new(),
                    }),
                }))
            }
            _ => Err(provider_error(READ_UNAVAILABLE)),
        };
    }
    let captured = core
        .capture_value(loader_scope, &graph, path)
        .map_err(map_catalog_error)?
        .ok_or_else(|| provider_error(READ_UNAVAILABLE))?;
    let token_target = VirtualFileTargetKey::Global;
    let (version, token_epoch) =
        capture_readable_token(core, &token_target, &canonical, None);
    drop(transaction);
    let rendered = captured
        .render(loader_scope, graph, registry.as_deref())
        .await;
    let catalog::RenderedValue {
        value,
        sensitivity,
        effective_origin,
        ..
    } = rendered;
    match (sensitivity, value) {
        (catalog::SensitivityClass::WriteOnly, _) => Err(provider_error(READ_WRITE_ONLY)),
        (catalog::SensitivityClass::Ordinary, Some(value)) => {
            authorize_readable_projection(
                core,
                &token_target,
                token_epoch,
                &version,
                &canonical,
            );
            let feedback = match effective_origin {
                Disclosure::Known(origin) => Some(VirtualFileFeedback {
                    message: None,
                    data: Some(serde_json::json!({
                        "effective_origin": origin_name(origin),
                    })),
                    warnings: Vec::new(),
                    suggestions: Vec::new(),
                }),
                Disclosure::Withheld => None,
            };
            Ok(Some(VirtualFileSnapshot {
                text: value.as_str().to_string(),
                version,
                feedback,
            }))
        }
        _ => Err(provider_error(READ_UNAVAILABLE)),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        map_catalog_error, map_editor_error, map_stage_error, parse_route, provider_error,
        ProjectTempKind, ProviderDiagnostic, VirtualRoute, VirtualFileRouteKind::Values,
        VirtualFileTargetKey, VirtualFileTokenCache,
        VirtualFileTokenKind::BlindWrite, VirtualFileTokenKind::Readable, VirtualFileVersion,
        COMMIT_CONFLICT,
        COMMIT_CHANGE_UNSUPPORTED, COMMIT_FAILED, COMMIT_INPUT_INVALID, COMMIT_REJECTED,
        METADATA_UNAVAILABLE, PATH_FORBIDDEN, PROJECT_FIELD_GLOBAL_ONLY, PROJECT_PERMISSION_MISSING,
        PROJECT_TARGET_UNAVAILABLE, PROVIDER_UNAVAILABLE, READ_UNAVAILABLE,
        READ_WRITE_ONLY, ROUTE_GROUPS_TRAILING_SLASH, ROUTE_INVALID, ROUTE_MISSING_KEY,
        ROUTE_READ_ONLY, ROUTE_UNKNOWN,
    };
    use crate::editor::ProjectVfsStageError;
    use super::catalog::CatalogError;
    use rcode_config_contract::EditorError;
    use rcode_core::CoreError;
    use std::path::PathBuf;

    fn diagnostic_message(diagnostic: ProviderDiagnostic) -> String {
        format!("{}\n{}", diagnostic.0, diagnostic.1)
    }

    fn external_message(error: CoreError) -> String {
        match error {
            CoreError::External { extension, message } => {
                assert_eq!(extension, "config_loader");
                message
            }
            other => panic!("expected config_loader External error, got {other:?}"),
        }
    }

    fn assert_diagnostic(error: CoreError, diagnostic: ProviderDiagnostic) {
        let message = external_message(error);
        assert_eq!(message, diagnostic_message(diagnostic));
        assert_eq!(
            message.matches('\n').count(),
            1,
            "diagnostic is exactly two lines: {message:?}"
        );
        let (reason, remediation) = message.split_once('\n').expect("two diagnostic lines");
        assert!(!reason.is_empty() && !remediation.is_empty());
        assert!(reason.chars().all(|character| !character.is_control()));
        assert!(remediation.chars().all(|character| !character.is_control()));
    }

    #[test]
    fn route_grammar_uses_fixed_two_line_diagnostics() {
        assert_diagnostic(
            parse_route("groups").expect_err("groups without slash is rejected"),
            ROUTE_GROUPS_TRAILING_SLASH,
        );
        for missing in [
            "global/values",
            "global/values/",
            "project/shared/values",
            "project/shared/values/",
            "project/local/values",
            "project/local/values/",
            "definitions",
            "definitions/",
            "guides",
            "guides/",
        ] {
            assert_diagnostic(
                parse_route(missing).expect_err("missing route key is rejected"),
                ROUTE_MISSING_KEY,
            );
        }
        for unknown in [
            "values",
            "values/",
            "values/demo.value",
            "batch",
            "schemas/demo.value",
            "value/demo.value",
            "Values/demo.value",
            "groupsx/demo",
        ] {
            assert_diagnostic(
                parse_route(unknown).expect_err("unknown route is rejected"),
                ROUTE_UNKNOWN,
            );
        }
        for malformed in [
            "global/values/demo..value",
            "global/values/demo.\"\"",
            "global/values/ demo.value",
            "project/local/values/demo.'a.b'",
            "groups/demo.",
            "groups//",
            "definitions/demo.'a.b'",
            "definitions/demo.value ",
            "guides/demo.'a.b'",
            "guides/demo.",
            "guides/ demo.value",
        ] {
            assert_diagnostic(
                parse_route(malformed).expect_err("malformed route path is rejected"),
                ROUTE_INVALID,
            );
        }
        assert!(matches!(
            parse_route("groups/"),
            Ok(VirtualRoute::Groups(prefix)) if prefix.is_empty()
        ));
        match parse_route("global/values/demo.\"a.b\"") {
            Ok(VirtualRoute::Values(path, None)) => assert_eq!(
                path.segments(),
                &["demo".to_string(), "a.b".to_string()]
            ),
            other => panic!("expected canonical global values route, got {other:?}"),
        }
        match parse_route("project/shared/values/demo.\"a.b\"") {
            Ok(VirtualRoute::Values(path, Some(ProjectTempKind::Shared))) => assert_eq!(
                path.segments(),
                &["demo".to_string(), "a.b".to_string()]
            ),
            other => panic!("expected canonical project shared values route, got {other:?}"),
        }
        match parse_route("project/local/values/demo") {
            Ok(VirtualRoute::Values(path, Some(ProjectTempKind::Local))) => assert_eq!(
                path.segments(),
                &["demo".to_string()]
            ),
            other => panic!("expected canonical project local values route, got {other:?}"),
        }
        assert!(matches!(
            parse_route("global/batch"),
            Ok(VirtualRoute::Batch(None))
        ));
        assert!(matches!(
            parse_route("project/local/batch"),
            Ok(VirtualRoute::Batch(Some(ProjectTempKind::Local)))
        ));
        match parse_route("definitions/demo.value") {
            Ok(VirtualRoute::Definitions(path)) => assert_eq!(
                path.segments(),
                &["demo".to_string(), "value".to_string()]
            ),
            other => panic!("expected canonical definitions route, got {other:?}"),
        }
        match parse_route("guides/demo.\"a.b\"") {
            Ok(VirtualRoute::Guides(path)) => assert_eq!(
                path.segments(),
                &["demo".to_string(), "a.b".to_string()]
            ),
            other => panic!("expected canonical guides route, got {other:?}"),
        }
    }

    #[test]
    fn project_diagnostic_constants_and_stage_error_mapping_are_exact() {
        assert_eq!(
            diagnostic_message(PROJECT_TARGET_UNAVAILABLE),
            "config project target is unavailable\nUse a live Session with an active workspace."
        );
        assert_eq!(
            diagnostic_message(PROJECT_FIELD_GLOBAL_ONLY),
            "config field is global only\nCheck the field scope at config://definitions/<key>."
        );
        assert_eq!(
            diagnostic_message(PROJECT_PERMISSION_MISSING),
            "config project permission is missing\nAsk the user to manage workspace permissions with /trust."
        );
        assert_diagnostic(
            map_stage_error(ProjectVfsStageError::Target),
            PROJECT_TARGET_UNAVAILABLE,
        );
        assert_diagnostic(
            map_stage_error(ProjectVfsStageError::FieldScope),
            PROJECT_FIELD_GLOBAL_ONLY,
        );
        assert_diagnostic(
            map_stage_error(ProjectVfsStageError::Permission),
            PROJECT_PERMISSION_MISSING,
        );
        assert_diagnostic(map_stage_error(ProjectVfsStageError::Validation), COMMIT_REJECTED);
    }

    #[test]
    fn project_token_cache_isolates_workspace_and_project_file_targets() {
        let mut cache = VirtualFileTokenCache::default();
        let cwd_a = VirtualFileTargetKey::Project(PathBuf::from("/ws/a"), ProjectTempKind::Shared);
        let cwd_b = VirtualFileTargetKey::Project(PathBuf::from("/ws/b"), ProjectTempKind::Shared);
        let local_a = VirtualFileTargetKey::Project(PathBuf::from("/ws/a"), ProjectTempKind::Local);
        let global = VirtualFileTargetKey::Global;

        let a = cache.issue(&cwd_a, Values, "demo.value", Readable);
        let b = cache.issue(&cwd_b, Values, "demo.value", Readable);
        let la = cache.issue(&local_a, Values, "demo.value", Readable);
        let g = cache.issue(&global, Values, "demo.value", Readable);
        assert_ne!(a, b);
        assert_ne!(a, la);
        assert_ne!(a, g);
        assert!(cache.verify(&cwd_a, &a, Values, "demo.value", Readable));
        assert!(!cache.verify(&cwd_b, &a, Values, "demo.value", Readable));
        assert!(!cache.verify(&local_a, &a, Values, "demo.value", Readable));
        assert!(cache.mark_readable_projection(&cwd_a, 0, &a, Values, "demo.value"));
        assert!(!cache.verify_commit(&cwd_b, &a, Values, "demo.value", Readable));
        assert!(cache.verify_commit(&cwd_a, &a, Values, "demo.value", Readable));
    }

    #[test]
    fn gate3_project_token_cache_binds_instance_revision_and_temp_generation() {
        use super::ProjectVfsBinding;
        let mut cache = VirtualFileTokenCache::default();
        let target = VirtualFileTargetKey::Project(
            PathBuf::from("/ws/gate3"),
            ProjectTempKind::Local,
        );
        let base = ProjectVfsBinding {
            instance: 11,
            revision: 4,
            temp_generation: 2,
            trust_generation: Some(1),
        };
        let token = cache.issue_with_binding(
            &target,
            Values,
            "demo.value",
            Readable,
            Some(base),
        );
        assert!(cache.mark_readable_projection(&target, 0, &token, Values, "demo.value"));
        assert!(cache.verify_commit_with_binding(
            &target,
            &token,
            Values,
            "demo.value",
            Readable,
            Some(&base),
        ));
        for stale in [
            ProjectVfsBinding { instance: 12, ..base },
            ProjectVfsBinding { revision: 5, ..base },
            ProjectVfsBinding { temp_generation: 3, ..base },
            ProjectVfsBinding { trust_generation: Some(2), ..base },
        ] {
            assert!(!cache.verify_commit_with_binding(
                &target,
                &token,
                Values,
                "demo.value",
                Readable,
                Some(&stale),
            ));
        }
        // An unbound verification (e.g. an unbound caller) never matches a bound token.
        assert!(!cache.verify_commit(
            &target,
            &token,
            Values,
            "demo.value",
            Readable,
        ));
        let next_base = ProjectVfsBinding { revision: 5, ..base };
        let next = cache.issue_with_binding(
            &target,
            Values,
            "demo.value",
            Readable,
            Some(next_base),
        );
        assert_ne!(token, next);
        assert!(!cache.verify_commit_with_binding(
            &target,
            &token,
            Values,
            "demo.value",
            Readable,
            Some(&next_base),
        ));
    }

    #[test]
    fn diagnostic_categories_map_to_static_pairs_and_preserve_terminal_errors() {
        for diagnostic in [
            ROUTE_UNKNOWN,
            ROUTE_MISSING_KEY,
            ROUTE_GROUPS_TRAILING_SLASH,
            ROUTE_INVALID,
            ROUTE_READ_ONLY,
            READ_WRITE_ONLY,
            READ_UNAVAILABLE,
            COMMIT_CONFLICT,
            COMMIT_CHANGE_UNSUPPORTED,
            COMMIT_INPUT_INVALID,
            PATH_FORBIDDEN,
            COMMIT_REJECTED,
            COMMIT_FAILED,
            METADATA_UNAVAILABLE,
            PROVIDER_UNAVAILABLE,
            PROJECT_TARGET_UNAVAILABLE,
            PROJECT_FIELD_GLOBAL_ONLY,
            PROJECT_PERMISSION_MISSING,
        ] {
            let message = external_message(provider_error(diagnostic));
            assert_eq!(message, diagnostic_message(diagnostic));
            assert_eq!(message.matches('\n').count(), 1);
        }
        assert_diagnostic(
            map_catalog_error(CatalogError::Graph),
            METADATA_UNAVAILABLE,
        );
        assert_diagnostic(
            map_catalog_error(CatalogError::Unavailable),
            READ_UNAVAILABLE,
        );
        assert_diagnostic(map_editor_error(EditorError::InvalidPath), PATH_FORBIDDEN);
        assert_diagnostic(
            map_editor_error(EditorError::InvalidInput),
            COMMIT_INPUT_INVALID,
        );
        assert_diagnostic(map_editor_error(EditorError::Conflict), COMMIT_CONFLICT);
        assert_diagnostic(
            map_editor_error(EditorError::InvalidConfirmation),
            COMMIT_CONFLICT,
        );
        assert_diagnostic(
            map_editor_error(EditorError::ValidationRejected(
                rcode_core::ConfigDiagnostic::new("owner", "field", "rule", "hint"),
            )),
            COMMIT_REJECTED,
        );
        assert_diagnostic(
            map_editor_error(EditorError::SourceUnavailable),
            PROVIDER_UNAVAILABLE,
        );
        assert_diagnostic(map_editor_error(EditorError::SaveFailed), COMMIT_FAILED);
        assert!(matches!(
            map_editor_error(EditorError::Cancelled),
            CoreError::Cancelled
        ));
        match map_editor_error(EditorError::TerminalObserverPanic {
            observer_id: "observer",
            effective_version: 9,
        }) {
            CoreError::ConfigObserverPanicked {
                observer_id,
                version,
            } => {
                assert_eq!(observer_id, "observer");
                assert_eq!(version, 9);
            }
            other => panic!("expected ConfigObserverPanicked, got {other:?}"),
        }
    }

    #[test]
    fn token_cache_reuses_tokens_within_epoch_and_prunes_on_advance() {
        let mut cache = VirtualFileTokenCache::default();
        let target = VirtualFileTargetKey::Global;
        assert_eq!(cache.epoch(), 0);
        let first = cache.issue(&target, Values, "demo.value", Readable);
        let repeated = cache.issue(&target, Values, "demo.value", Readable);
        assert_eq!(first, repeated);
        let blind = cache.issue(&target, Values, "demo.value", BlindWrite);
        assert_ne!(first, blind);
        let other = cache.issue(&target, Values, "demo.other", Readable);
        assert_ne!(first, other);
        assert!(cache.verify(&target, &first, Values, "demo.value", Readable));
        assert!(!cache.verify(&target, &blind, Values, "demo.value", Readable));
        assert!(!cache.verify(&target, &first, Values, "demo.value", BlindWrite));
        assert!(cache.verify_commit(&target, &blind, Values, "demo.value", BlindWrite));
        assert!(!cache.verify_commit(&target, &first, Values, "demo.value", Readable));
        assert!(!cache.mark_readable_projection(&target, 0, &first, Values, "demo.other"));
        assert!(cache.mark_readable_projection(&target, 0, &first, Values, "demo.value"));
        assert!(cache.verify_commit(&target, &first, Values, "demo.value", Readable));
        assert!(!cache.verify_commit(&target, &first, Values, "demo.value", BlindWrite));
        assert!(!cache.verify_commit(&target, &other, Values, "demo.other", Readable));

        cache.advance_epoch();
        assert_eq!(cache.epoch(), 1);
        assert!(!cache.verify(&target, &first, Values, "demo.value", Readable));
        let refreshed = cache.issue(&target, Values, "demo.value", Readable);
        assert_ne!(refreshed, first);
        assert_eq!(refreshed, cache.issue(&target, Values, "demo.value", Readable));
        assert!(cache.verify(&target, &refreshed, Values, "demo.value", Readable));
        assert!(!cache.verify_commit(&target, &refreshed, Values, "demo.value", Readable));
        assert!(!cache.mark_readable_projection(&target, 0, &first, Values, "demo.value"));
        assert!(!cache.mark_readable_projection(&target, 1, &first, Values, "demo.value"));
        assert!(!cache.verify_commit(&target, &refreshed, Values, "demo.value", Readable));
        assert!(cache.mark_readable_projection(&target, 1, &refreshed, Values, "demo.value"));
        assert!(cache.verify_commit(&target, &refreshed, Values, "demo.value", Readable));
    }

    #[test]
    fn project_commit_result_never_fakes_reload_or_leaks_protected_origin() {
        use super::{build_project_commit_result, catalog};
        use catalog::SensitivityClass;
        use rcode_config_contract::{Disclosure, EffectiveOrigin, SafeDisplayValue};

        let ordinary = build_project_commit_result(
            VirtualFileVersion("config-9".to_string()),
            "project_shared",
            7,
            Some(true),
            Some(catalog::RenderedValue {
                value: Some(SafeDisplayValue::string("staged")),
                pending: None,
                effective_origin: Disclosure::Known(EffectiveOrigin::Workspace),
                sensitivity: SensitivityClass::Ordinary,
            }),
        );
        assert!(!ordinary.content_withheld);
        assert_eq!(ordinary.actual_text.as_deref(), Some("\"staged\""));
        let data = ordinary.feedback.as_ref().and_then(|f| f.data.as_ref()).expect("ordinary data");
        assert_eq!(data["status"], serde_json::json!("accepted"));
        assert_eq!(data["target"], serde_json::json!("project_shared"));
        assert_eq!(data["revision"], serde_json::json!(7));
        assert_eq!(data["shadowed_by_higher"], serde_json::json!(true));
        assert_eq!(data["effective_origin"], serde_json::json!("workspace"));
        assert_eq!(data["value"], serde_json::json!(ordinary.actual_text.as_deref().unwrap()));
        assert!(data.get("pending").is_none());

        for sensitivity in [SensitivityClass::WriteOnly, SensitivityClass::Unknown] {
            let withheld = build_project_commit_result(
                VirtualFileVersion("config-10".to_string()),
                "project_local",
                8,
                None,
                Some(catalog::RenderedValue {
                    value: None,
                    pending: None,
                    effective_origin: Disclosure::Known(EffectiveOrigin::Workspace),
                    sensitivity,
                }),
            );
            assert!(withheld.content_withheld);
            assert_eq!(withheld.actual_text, None);
            let data = withheld.feedback.as_ref().and_then(|f| f.data.as_ref()).expect("data");
            assert_eq!(data["status"], serde_json::json!("accepted"));
            assert_eq!(data["target"], serde_json::json!("project_local"));
            assert_eq!(data["revision"], serde_json::json!(8));
            for forbidden in ["value", "effective_origin", "shadowed_by_higher", "pending"] {
                assert!(data.get(forbidden).is_none(), "forbidden field {forbidden}");
            }
        }
    }

    #[test]
    fn repeated_issue_within_epoch_does_not_allocate_new_tokens() {
        let mut cache = VirtualFileTokenCache::default();
        let target = VirtualFileTargetKey::Global;
        let mut tokens = Vec::new();
        for _ in 0..64 {
            tokens.push(cache.issue(&target, Values, "demo.value", Readable));
        }
        assert!(tokens.windows(2).all(|pair| pair[0] == pair[1]));
        cache.advance_epoch();
        let after = cache.issue(&target, Values, "demo.value", Readable);
        assert_ne!(after, tokens[0]);
    }
}

fn build_commit_result(
    version: VirtualFileVersion,
    outcome: rcode_config_contract::EditOutcome,
    rendered: catalog::RenderedValue,
) -> VirtualFileCommitResult {
    let status = match outcome.reload.status {
        ConfigReloadStatus::Applied => "applied",
        ConfigReloadStatus::Partial => "partial",
        ConfigReloadStatus::Unchanged => "unchanged",
    };
    let catalog::RenderedValue {
        value,
        pending,
        effective_origin,
        sensitivity,
    } = rendered;
    match (sensitivity, value, pending) {
        (catalog::SensitivityClass::Ordinary, Some(value), Some(pending)) => {
            let literal = value.as_str().to_string();
            let pending_state = if pending {
                "restart pending"
            } else {
                "active"
            };
            let mut data = serde_json::json!({
                "status": status,
                "pending": pending,
                "value": literal.clone(),
            });
            if let (Some(map), Disclosure::Known(origin)) =
                (data.as_object_mut(), effective_origin)
            {
                map.insert(
                    "effective_origin".to_string(),
                    serde_json::Value::String(origin_name(origin).to_string()),
                );
            }
            let feedback = VirtualFileFeedback {
                message: Some(format!(
                    "Configuration value {status}; {pending_state}"
                )),
                data: Some(data),
                warnings: Vec::new(),
                suggestions: Vec::new(),
            };
            VirtualFileCommitResult {
                version: Some(version),
                actual_text: Some(literal),
                content_withheld: false,
                feedback: Some(feedback),
            }
        }
        (_, _, pending) => {
            let mut data = serde_json::Map::new();
            data.insert(
                "status".to_string(),
                serde_json::Value::String("accepted".to_string()),
            );
            if let Some(pending) = pending {
                data.insert("pending".to_string(), serde_json::Value::Bool(pending));
            }
            if let Disclosure::Known(origin) = effective_origin {
                data.insert(
                    "effective_origin".to_string(),
                    serde_json::Value::String(origin_name(origin).to_string()),
                );
            }
            let feedback = VirtualFileFeedback {
                message: Some("Configuration value accepted".to_string()),
                data: Some(serde_json::Value::Object(data)),
                warnings: Vec::new(),
                suggestions: Vec::new(),
            };
            VirtualFileCommitResult {
                version: Some(version),
                actual_text: None,
                content_withheld: true,
                feedback: Some(feedback),
            }
        }
    }
}

/// Builds `CFG-API-11` project `values` commit feedback from the post-acceptance cutoff row
/// without fabricating Core reload status, restart `pending`, or protected value/origin data.
fn build_project_commit_result(
    version: VirtualFileVersion,
    target_label: &str,
    revision: u64,
    shadowed_by_higher: Option<bool>,
    rendered: Option<catalog::RenderedValue>,
) -> VirtualFileCommitResult {
    let ordinary = rendered.as_ref().and_then(|rendered| {
        if rendered.sensitivity == catalog::SensitivityClass::Ordinary {
            rendered.value.as_ref().map(|value| (value.as_str().to_string(), rendered.effective_origin))
        } else {
            None
        }
    });
    match ordinary {
        Some((literal, effective_origin)) => {
            let message = if shadowed_by_higher == Some(true) {
                "Project value staged in the project temporary overlay; higher layers may shadow it in the live workspace"
            } else {
                "Project value staged in the project temporary overlay"
            };
            let mut data = serde_json::json!({
                "status": "accepted",
                "target": target_label,
                "revision": revision,
                "value": literal.clone(),
            });
            if let Some(map) = data.as_object_mut() {
                if let Some(shadowed) = shadowed_by_higher {
                    map.insert(
                        "shadowed_by_higher".to_string(),
                        serde_json::Value::Bool(shadowed),
                    );
                }
                if let Disclosure::Known(origin) = effective_origin {
                    map.insert(
                        "effective_origin".to_string(),
                        serde_json::Value::String(origin_name(origin).to_string()),
                    );
                }
            }
            VirtualFileCommitResult {
                version: Some(version),
                actual_text: Some(literal),
                content_withheld: false,
                feedback: Some(VirtualFileFeedback {
                    message: Some(message.to_string()),
                    data: Some(data),
                    warnings: Vec::new(),
                    suggestions: Vec::new(),
                }),
            }
        }
        None => {
            let mut data = serde_json::Map::new();
            data.insert(
                "status".to_string(),
                serde_json::Value::String("accepted".to_string()),
            );
            data.insert(
                "target".to_string(),
                serde_json::Value::String(target_label.to_string()),
            );
            data.insert("revision".to_string(), serde_json::Value::from(revision));
            VirtualFileCommitResult {
                version: Some(version),
                actual_text: None,
                content_withheld: true,
                feedback: Some(VirtualFileFeedback {
                    message: Some("Project value staged in the project temporary overlay".to_string()),
                    data: Some(serde_json::Value::Object(data)),
                    warnings: Vec::new(),
                    suggestions: Vec::new(),
                }),
            }
        }
    }
}
