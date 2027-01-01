//! `config_loader`-owned `config://` virtual file provider (`CFG-API-11`, `PROTO-API-04`).
//!
//! The provider owns only the `config://` suffix grammar, stable per-accepted-epoch opaque
//! tokens, and read/commit orchestration. Safe metadata, released CQC projections, and
//! persistence-sensitivity classification live in the `catalog` child module; temporary
//! overlay CAS and mutation live in the `transaction` child module. No value, token, or
//! configuration diagnostic is logged or placed in an error message.

mod catalog;
mod transaction;

use crate::editor;
use crate::{lock, LoaderCore, ReloadPermit};
use rcode_config_contract::{BindingGraph, BindingRegistry, EditorError, GuideSource};
use rcode_core::{ConfigPath, ConfigReloadStatus, CoreError, CoreResult, Scope};
use rcode_protocol::{
    ApprovalPreviewContent, FileAction, FileOperation, StatusBarRegistry, TextFormat, ToolRegistry,
    VirtualFileChange, VirtualFileCommit, VirtualFileCommitResult, VirtualFileExpected,
    VirtualFileFeedback, VirtualFileProvider, VirtualFileRegistration, VirtualFileRegistry,
    VirtualFileRequest, VirtualFileSnapshot, VirtualFileVersion, VirtualReadApprovalPreview,
};
use std::collections::{HashMap, HashSet};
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
    "Use config://values/<key>, config://groups/, config://definitions/<key>, or config://guides/<key>.",
);
const ROUTE_MISSING_KEY: ProviderDiagnostic = (
    "config virtual file route is missing a key",
    "Use config://values/<key>, config://groups/, config://definitions/<key>, or config://guides/<key>.",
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
    "Use Read with config://groups/, config://definitions/<key>, or config://guides/<key>; change settings with config://values/<key>.",
);
const BATCH_WRITE_ONLY: ProviderDiagnostic = (
    "config batch is write-only",
    "Use Write with config://batch and a TOML document of registered settings.",
);
const BATCH_INPUT_INVALID: ProviderDiagnostic = (
    "config batch must contain registered nonexecutable settings",
    "Submit a nonempty TOML document using exact keys from config://groups/ and no executable strings.",
);
const READ_WRITE_ONLY: ProviderDiagnostic = (
    "config value is write-only and cannot be read",
    "Use Write with config://values/<key> to replace the value; Read and Edit are not allowed.",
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
    "Submit a Put to config://values/<key>; Delete and Move are not supported.",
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
}

struct GuideTokenEntry {
    version: VirtualFileVersion,
    body: String,
}

/// Process-local, value-free token cache stable per accepted loader epoch (`CFG-API-11`).
///
/// Tokens are opaque allocation identities and never derive from configuration values,
/// secrets, or existence. Repeated calls in the same epoch reuse one token per
/// `(route, canonical key/prefix, kind)`; advancing the epoch clears the value/commit CAS
/// entries and assigns fresh monotonic ids so stale tokens can never validate again. Readable
/// tokens also track a separate proof flag, set only after a safe released projection is
/// observed for that exact token in the current epoch; Edit CAS requires it. Guide tokens live
/// in a separate cache keyed per canonical public key and change only when the exact composed
/// public body changes, surviving unrelated configuration epoch advances.
#[derive(Default)]
pub(super) struct VirtualFileTokenCache {
    epoch: u64,
    next_id: u64,
    entries: HashMap<
        (VirtualFileRouteKind, VirtualFileTokenKind),
        HashMap<String, VirtualFileTokenEntry>,
    >,
    guides: HashMap<String, GuideTokenEntry>,
}

impl VirtualFileTokenCache {
    pub(super) fn issue(
        &mut self,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> VirtualFileVersion {
        if let Some(existing) = self
            .entries
            .get(&(route, kind))
            .and_then(|route_entries| route_entries.get(canonical))
        {
            return existing.version.clone();
        }
        let token = self.next_token();
        self.entries.entry((route, kind)).or_default().insert(
            canonical.to_string(),
            VirtualFileTokenEntry {
                version: token.clone(),
                readable_authorized: false,
            },
        );
        token
    }

    /// Issues or reuses the one stable opaque token for a `guides` read bound to the exact
    /// composed public body (`CFG-API-11`). A changed body replaces the single per-key entry
    /// with a fresh token instead of accumulating entries per read; unrelated configuration
    /// epoch advances leave unchanged public guide bodies untouched.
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

    /// Prunes guide cache entries that no longer correspond to current verified public guide
    /// metadata (`CFG-API-11`), keeping one bounded entry per public key.
    pub(super) fn prune_guides(&mut self, active: &[String]) {
        let active: HashSet<&str> = active.iter().map(String::as_str).collect();
        self.guides.retain(|canonical, _| active.contains(canonical.as_str()));
    }

    fn next_token(&mut self) -> VirtualFileVersion {
        self.next_id = self.next_id.wrapping_add(1);
        VirtualFileVersion(format!("config-{}", self.next_id))
    }

    /// Stable token identity for the current epoch, independent of projection proof.
    pub(super) fn verify(
        &self,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> bool {
        self.entries
            .get(&(route, kind))
            .and_then(|route_entries| route_entries.get(canonical))
            .is_some_and(|entry| &entry.version == version)
    }

    /// Commit CAS check: blind Write tokens need only their stable preimage identity; Edit
    /// requires an authorized safe readable projection for the exact `values` token.
    pub(super) fn verify_commit(
        &self,
        version: &VirtualFileVersion,
        route: VirtualFileRouteKind,
        canonical: &str,
        kind: VirtualFileTokenKind,
    ) -> bool {
        match kind {
            VirtualFileTokenKind::BlindWrite | VirtualFileTokenKind::BlindBatch => {
                self.verify(version, route, canonical, kind)
            }
            VirtualFileTokenKind::Readable => {
                route == VirtualFileRouteKind::Values
                    && self
                        .entries
                        .get(&(route, kind))
                        .and_then(|route_entries| route_entries.get(canonical))
                        .is_some_and(|entry| {
                            &entry.version == version && entry.readable_authorized
                        })
            }
        }
    }

    /// Marks the exact readable token as proven safe for the current epoch and canonical path.
    /// An expired render (epoch advanced, or path entry replaced) never authorizes.
    pub(super) fn mark_readable_projection(
        &mut self,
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
            .get_mut(&(VirtualFileRouteKind::Values, VirtualFileTokenKind::Readable))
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
    Batch,
    Values(ConfigPath),
    Groups(Vec<String>),
    Definitions(ConfigPath),
    Guides(ConfigPath),
}

/// Parses the exact opaque suffix after `config://` into one canonical route.
fn parse_route(raw: &str) -> CoreResult<VirtualRoute> {
    if raw == "batch" {
        return Ok(VirtualRoute::Batch);
    }
    if raw == "groups" {
        return Err(provider_error(ROUTE_GROUPS_TRAILING_SLASH));
    }
    if let Some(rest) = raw.strip_prefix("values/") {
        if rest.is_empty() {
            return Err(provider_error(ROUTE_MISSING_KEY));
        }
        return catalog::parse_canonical_key(rest)
            .map(VirtualRoute::Values)
            .ok_or_else(|| provider_error(ROUTE_INVALID));
    }
    if raw == "values" {
        return Err(provider_error(ROUTE_MISSING_KEY));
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
    async fn read(&self, _scope: &Scope, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>> {
        let (core, scope) = self.session()?;
        let (permit, transaction) = editor::enter_locked_transaction(&core, &scope)
            .await
            .map_err(map_editor_error)?;
        let route = parse_route(&request.path)?;
        let snapshot = match (route, request.intent) {
            (VirtualRoute::Batch, FileOperation::Write) => {
                // Blind metadata-only batch preimage: no document, value, or existence read.
                let version = core.virtual_file_token(
                    VirtualFileRouteKind::Batch,
                    BATCH_TOKEN_KEY,
                    VirtualFileTokenKind::BlindBatch,
                );
                drop(transaction);
                Some(VirtualFileSnapshot {
                    text: String::new(),
                    version,
                    feedback: None,
                })
            }
            (VirtualRoute::Batch, FileOperation::Read | FileOperation::Edit) => {
                return Err(provider_error(BATCH_WRITE_ONLY));
            }
            (VirtualRoute::Values(path), FileOperation::Write) => {
                if !crate::transaction::valid_overlay_path(path.segments()) {
                    return Err(provider_error(PATH_FORBIDDEN));
                }
                // Blind metadata-only write preimage: no value, existence, or sensitivity read.
                let canonical = catalog::render_canonical_segments(path.segments());
                let version = core.virtual_file_token(
                    VirtualFileRouteKind::Values,
                    &canonical,
                    VirtualFileTokenKind::BlindWrite,
                );
                drop(transaction);
                Some(VirtualFileSnapshot {
                    text: String::new(),
                    version,
                    feedback: None,
                })
            }
            (VirtualRoute::Values(path), FileOperation::Read | FileOperation::Edit) => {
                read_values(&core, &scope, &path, transaction).await?
            }
            (VirtualRoute::Groups(prefix), FileOperation::Read) => {
                let canonical = catalog::render_canonical_segments(&prefix);
                let registry = Self::registry(&scope);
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
                let registry = Self::registry(&scope);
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
                let registry = Self::registry(&scope);
                let graph =
                    catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
                let active_guides = catalog::guide_keys(&graph);
                core.prune_guide_tokens(&active_guides);
                let guide = catalog::guide_spec(&graph, &path).map(|spec| {
                    let public = resolve_public_guide_sources(&scope, spec.sources);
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
        _scope: &Scope,
        request: &VirtualFileRequest,
        commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        let (core, scope) = self.session()?;
        let (permit, transaction) = editor::enter_locked_transaction(&core, &scope)
            .await
            .map_err(map_editor_error)?;
        let route = parse_route(&request.path)?;
        match route {
            VirtualRoute::Batch => {
                commit_batch(&core, &scope, request.intent, commit, permit, transaction).await
            }
            VirtualRoute::Groups(_) | VirtualRoute::Definitions(_) | VirtualRoute::Guides(_) => {
                Err(provider_error(ROUTE_READ_ONLY))
            }
            VirtualRoute::Values(path) => {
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
                if !commit_token_valid(
                    &core,
                    VirtualFileRouteKind::Values,
                    &canonical,
                    token_kind,
                    &expected_version,
                ) {
                    return Err(provider_error(COMMIT_CONFLICT));
                }
                let expected = VirtualFileExpected::Version(expected_version);
                let value = editor::parse_toml_value(&text).map_err(|error| match error {
                    EditorError::InvalidPath | EditorError::InvalidInput => {
                        provider_error(COMMIT_INPUT_INVALID)
                    }
                    other => map_editor_error(other),
                })?;
                let conflicts = Arc::new(Mutex::new(Vec::new()));
                let worker_conflicts = Arc::clone(&conflicts);
                let worker_core = Arc::clone(&core);
                let worker_scope = scope.clone();
                let worker_path = path;
                let worker_canonical = canonical;
                let work = move |guard: OwnedMutexGuard<()>| {
                    async move {
                        if let Err(error) = editor::preflight_terminal(&worker_scope) {
                            return Err(map_editor_error(error));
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

    async fn read_approved(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        expected: &VirtualFileVersion,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        if request.intent != FileOperation::Read {
            return self.read(scope, request).await;
        }
        let path = match parse_route(&request.path) {
            Ok(VirtualRoute::Values(path)) => path,
            _ => return self.read(scope, request).await,
        };
        let (core, session_scope) = self.session()?;
        let (permit, transaction) = editor::enter_locked_transaction(&core, &session_scope)
            .await
            .map_err(map_editor_error)?;
        if !crate::transaction::valid_overlay_path(path.segments()) {
            return Err(provider_error(PATH_FORBIDDEN));
        }
        let canonical = catalog::render_canonical_segments(path.segments());
        let matches_expected = lock(&core.state).virtual_files.verify(
            expected,
            VirtualFileRouteKind::Values,
            &canonical,
            VirtualFileTokenKind::Readable,
        );
        if !matches_expected {
            return Err(provider_error(COMMIT_CONFLICT));
        }
        let snapshot = read_values(&core, &session_scope, &path, transaction).await?;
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
        _scope: &Scope,
        request: &VirtualFileRequest,
    ) -> Option<VirtualReadApprovalPreview> {
        if request.intent != FileOperation::Read {
            return None;
        }
        let Ok((core, scope)) = self.session() else {
            return None;
        };
        let Ok((permit, transaction)) = editor::enter_locked_transaction(&core, &scope).await else {
            return None;
        };
        let Ok(VirtualRoute::Values(path)) = parse_route(&request.path) else {
            return None;
        };
        if !crate::transaction::valid_overlay_path(path.segments()) {
            return None;
        }
        let registry = Self::registry(&scope);
        let Ok(graph) = catalog::verify_bindings(registry.as_deref()) else {
            return None;
        };
        let Ok(Some(captured)) = core.capture_value(&scope, &graph, &path) else {
            return None;
        };
        let canonical = catalog::render_canonical_segments(path.segments());
        let (version, _) = capture_readable_token(&core, &canonical);
        drop(transaction);
        let rendered = captured
            .render(&scope, graph, registry.as_deref())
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

/// Runs one `config://batch` blind `Put` through the shared locked CAS and detached
/// settlement path (`CFG-API-11`). Success returns only the post-acceptance blind batch token.
async fn commit_batch(
    core: &Arc<LoaderCore>,
    scope: &Scope,
    intent: FileOperation,
    commit: VirtualFileCommit,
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
    if !commit_token_valid(
        core,
        VirtualFileRouteKind::Batch,
        BATCH_TOKEN_KEY,
        VirtualFileTokenKind::BlindBatch,
        &expected_version,
    ) {
        return Err(provider_error(COMMIT_CONFLICT));
    }
    let registry = ConfigVirtualFileProvider::registry(scope);
    let graph = catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
    let entries = parse_batch_document(&graph, &text)?;
    let expected = VirtualFileExpected::Version(expected_version);
    let conflicts = Arc::new(Mutex::new(Vec::new()));
    let worker_conflicts = Arc::clone(&conflicts);
    let worker_core = Arc::clone(core);
    let worker_scope = scope.clone();
    let work = move |guard: OwnedMutexGuard<()>| {
        async move {
            if let Err(error) = editor::preflight_terminal(&worker_scope) {
                return Err(map_editor_error(error));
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

/// Verifies the expected opaque token against the current accepted epoch under the held
/// transaction guard before decoding submitted input (`CFG-API-11`).
fn commit_token_valid(
    core: &LoaderCore,
    route: VirtualFileRouteKind,
    canonical: &str,
    kind: VirtualFileTokenKind,
    expected: &VirtualFileVersion,
) -> bool {
    let state = lock(&core.state);
    state
        .virtual_files
        .verify_commit(expected, route, canonical, kind)
}

/// Captures the stable readable token and its accepted epoch atomically under the held
/// transaction guard (`CFG-API-11`).
fn capture_readable_token(core: &LoaderCore, canonical: &str) -> (VirtualFileVersion, u64) {
    let mut state = lock(&core.state);
    let version = state.virtual_files.issue(
        VirtualFileRouteKind::Values,
        canonical,
        VirtualFileTokenKind::Readable,
    );
    let epoch = state.virtual_files.epoch();
    (version, epoch)
}

/// Records a proven safe readable projection for the exact token only if that token still
/// belongs to the current accepted epoch and canonical path (`CFG-API-11`).
fn authorize_readable_projection(
    core: &LoaderCore,
    epoch: u64,
    version: &VirtualFileVersion,
    canonical: &str,
) {
    let mut state = lock(&core.state);
    let _ = state.virtual_files.mark_readable_projection(
        epoch,
        version,
        VirtualFileRouteKind::Values,
        canonical,
    );
}

/// Reads one safe released CQC `values` projection (`CFG-API-11`, `CQC-ACC-16`).
async fn read_values(
    core: &LoaderCore,
    scope: &Scope,
    path: &ConfigPath,
    transaction: OwnedMutexGuard<()>,
) -> CoreResult<Option<VirtualFileSnapshot>> {
    if !crate::transaction::valid_overlay_path(path.segments()) {
        return Err(provider_error(PATH_FORBIDDEN));
    }
    let registry = ConfigVirtualFileProvider::registry(scope);
    let graph = catalog::verify_bindings(registry.as_deref()).map_err(map_catalog_error)?;
    let captured = core
        .capture_value(scope, &graph, path)
        .map_err(map_catalog_error)?
        .ok_or_else(|| provider_error(READ_UNAVAILABLE))?;
    let canonical = catalog::render_canonical_segments(path.segments());
    let (version, token_epoch) = capture_readable_token(core, &canonical);
    drop(transaction);
    let rendered = captured
        .render(scope, graph, registry.as_deref())
        .await;
    let catalog::RenderedValue {
        value,
        sensitivity,
        ..
    } = rendered;
    match (sensitivity, value) {
        (catalog::SensitivityClass::WriteOnly, _) => Err(provider_error(READ_WRITE_ONLY)),
        (catalog::SensitivityClass::Ordinary, Some(value)) => {
            authorize_readable_projection(core, token_epoch, &version, &canonical);
            Ok(Some(VirtualFileSnapshot {
                text: value.as_str().to_string(),
                version,
                feedback: None,
            }))
        }
        _ => Err(provider_error(READ_UNAVAILABLE)),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        map_catalog_error, map_editor_error, parse_route, provider_error, ProviderDiagnostic,
        VirtualRoute, VirtualFileRouteKind::Values, VirtualFileTokenCache,
        VirtualFileTokenKind::BlindWrite, VirtualFileTokenKind::Readable, COMMIT_CONFLICT,
        COMMIT_CHANGE_UNSUPPORTED, COMMIT_FAILED, COMMIT_INPUT_INVALID, COMMIT_REJECTED,
        METADATA_UNAVAILABLE, PATH_FORBIDDEN, PROVIDER_UNAVAILABLE, READ_UNAVAILABLE,
        READ_WRITE_ONLY, ROUTE_GROUPS_TRAILING_SLASH, ROUTE_INVALID, ROUTE_MISSING_KEY,
        ROUTE_READ_ONLY, ROUTE_UNKNOWN,
    };
    use super::catalog::CatalogError;
    use rcode_config_contract::EditorError;
    use rcode_core::CoreError;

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
            "values",
            "values/",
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
            "values/demo..value",
            "values/demo.\"\"",
            "values/ demo.value",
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
        match parse_route("values/demo.\"a.b\"") {
            Ok(VirtualRoute::Values(path)) => assert_eq!(
                path.segments(),
                &["demo".to_string(), "a.b".to_string()]
            ),
            other => panic!("expected canonical values route, got {other:?}"),
        }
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
        assert_eq!(cache.epoch(), 0);
        let first = cache.issue(Values, "demo.value", Readable);
        let repeated = cache.issue(Values, "demo.value", Readable);
        assert_eq!(first, repeated);
        let blind = cache.issue(Values, "demo.value", BlindWrite);
        assert_ne!(first, blind);
        let other = cache.issue(Values, "demo.other", Readable);
        assert_ne!(first, other);
        assert!(cache.verify(&first, Values, "demo.value", Readable));
        assert!(!cache.verify(&blind, Values, "demo.value", Readable));
        assert!(!cache.verify(&first, Values, "demo.value", BlindWrite));
        assert!(cache.verify_commit(&blind, Values, "demo.value", BlindWrite));
        assert!(!cache.verify_commit(&first, Values, "demo.value", Readable));
        assert!(!cache.mark_readable_projection(0, &first, Values, "demo.other"));
        assert!(cache.mark_readable_projection(0, &first, Values, "demo.value"));
        assert!(cache.verify_commit(&first, Values, "demo.value", Readable));
        assert!(!cache.verify_commit(&first, Values, "demo.value", BlindWrite));
        assert!(!cache.verify_commit(&other, Values, "demo.other", Readable));

        cache.advance_epoch();
        assert_eq!(cache.epoch(), 1);
        assert!(!cache.verify(&first, Values, "demo.value", Readable));
        let refreshed = cache.issue(Values, "demo.value", Readable);
        assert_ne!(refreshed, first);
        assert_eq!(refreshed, cache.issue(Values, "demo.value", Readable));
        assert!(cache.verify(&refreshed, Values, "demo.value", Readable));
        assert!(!cache.verify_commit(&refreshed, Values, "demo.value", Readable));
        assert!(!cache.mark_readable_projection(0, &first, Values, "demo.value"));
        assert!(!cache.mark_readable_projection(1, &first, Values, "demo.value"));
        assert!(!cache.verify_commit(&refreshed, Values, "demo.value", Readable));
        assert!(cache.mark_readable_projection(1, &refreshed, Values, "demo.value"));
        assert!(cache.verify_commit(&refreshed, Values, "demo.value", Readable));
    }

    #[test]
    fn repeated_issue_within_epoch_does_not_allocate_new_tokens() {
        let mut cache = VirtualFileTokenCache::default();
        let mut tokens = Vec::new();
        for _ in 0..64 {
            tokens.push(cache.issue(Values, "demo.value", Readable));
        }
        assert!(tokens.windows(2).all(|pair| pair[0] == pair[1]));
        cache.advance_epoch();
        let after = cache.issue(Values, "demo.value", Readable);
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
            let feedback = VirtualFileFeedback {
                message: Some(format!(
                    "Configuration value {status}; {pending_state}"
                )),
                data: Some(serde_json::json!({
                    "status": status,
                    "pending": pending,
                    "value": literal.clone(),
                })),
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
