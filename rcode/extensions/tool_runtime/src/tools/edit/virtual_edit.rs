//! Route-aware authorization, staging and conditional commit for one virtual edit unit.
//!
//! Endpoint chains are authorized and pinned by the mixed-edit preflight before any preimage
//! read. Final content I/O and conditional commits happen only at the final destination:
//! the terminal virtual provider or the checked platform-handle disk destination.
//!
//! Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25

use super::{apply, display::EditDisplay, policy, route, virtual_source::VirtualSource, EditState};
use crate::policy as tool_policy;
use crate::tools::checked_io::PreimageExpectation;
use crate::tools::fs::{self, AuthorizedFile, FileApprovalPreviewSource};
use crate::virtual_access::RouteChain;
use omp_edit::EditUnit;
use omp_edit::diff_string::{BlockContextSource, generate_diff_string};
use omp_edit::modes::hashline::input::{Patch, SplitOptions};
use omp_edit::path_policy::PathPolicy;
use omp_edit::store::file_hash;
use omp_edit::text::{normalize_to_lf, strip_bom};
use omp_edit::error::{EditError, EditResult, Rejection};
use omp_edit::files::{FileRead, FileSource};
use omp_edit::text::{detect_line_ending, LineEnding};
use omp_edit::{EditMode, FileOp, HeaderKind, Location, Resolved, StagedFile};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    parse_virtual_target, FileOperation, VirtualFileChange, VirtualFileCommit,
    VirtualFileCommitResult, VirtualFileExpected, VirtualFileSnapshot, VirtualFileVersion,
    WorkspacePolicy,
};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

fn expected(snapshot: &Option<VirtualFileSnapshot>) -> VirtualFileExpected {
    snapshot.as_ref().map_or(VirtualFileExpected::Missing, |snapshot| {
        VirtualFileExpected::Version(snapshot.version.clone())
    })
}

/// Applies the provider's persisted text as the authoritative committed content:
/// the editable view strips a leading BOM and normalizes CRLF to LF, matching how
/// reads and snapshots interpret text. A drift from the staged view rebuilds the
/// diff so display, snapshots, tags and credit never describe stale staged text.
fn apply_committed_text(file: &mut StagedFile, actual_text: Option<String>) {
    let Some(actual_text) = actual_text else { return; };
    let (_, body) = strip_bom(&actual_text);
    let view = normalize_to_lf(body).into_owned();
    file.persisted = Some(actual_text);
    if view != file.after {
        let diff = generate_diff_string(&file.before, &view, None, &BlockContextSource {
            path: Some(&file.display),
            lang: None,
            streaming: false,
        });
        file.after = view;
        file.diff = diff.diff;
        file.preview_diff = None;
        file.first_changed_line = diff.first_changed_line;
    }
}

struct DiskPreimage {
    path: PathBuf,
    identity_token: Vec<u8>,
    expectation: PreimageExpectation,
}

struct DestinationRoute {
    authored: String,
    prefix: String,
    path: String,
    route: RouteChain,
    snapshot: Option<VirtualFileSnapshot>,
    location: omp_edit::Location,
}

fn virtual_target_parts(path: &str) -> CoreResult<(String, String)> {
    let target = parse_virtual_target(path)?
        .ok_or_else(|| policy::tool_error("invalid virtual edit target"))?;
    Ok((target.prefix.to_string(), target.path.to_string()))
}

fn find_destination<'a>(
    destinations: &'a [DestinationRoute],
    authored: &str,
) -> Option<&'a DestinationRoute> {
    if let Some(exact) = destinations.iter().find(|entry| entry.authored == authored) {
        return Some(exact);
    }
    let target = parse_virtual_target(authored).ok().flatten()?;
    destinations.iter().find(|entry| {
        entry.prefix.eq_ignore_ascii_case(target.prefix) && entry.path == target.path
    })
}

fn map_disk_error(display: &str, operation: &str, error: rcode_core::CoreError) -> rcode_core::CoreError {
    match error {
        rcode_core::CoreError::Cancelled => rcode_core::CoreError::Cancelled,
        other => tool_policy::tool_error(format!(
            "edit target '{display}': {operation} failed: {other}"
        )),
    }
}

async fn read_disk_preimage(
    display: &str,
    route: &RouteChain,
) -> CoreResult<(Option<DiskPreimage>, Option<VirtualFileSnapshot>)> {

    let target = route
        .disk_target()
        .ok_or_else(|| policy::tool_error("edit target is not a disk route"))?;
    let authorization = target.authorization();
    route.revalidate_async().await?;
    let read = match authorization.read_checked().await {
        Ok(read) => read,
        Err(rcode_core::CoreError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound =>
        {
            return Ok((None, None))
        }
        Err(error) => return Err(map_disk_error(display, "read preimage", error)),
    };
    let identity_token = read.target.identity.encode().into_bytes();
    let text = String::from_utf8(read.bytes.clone()).map_err(|_| {
        tool_policy::tool_error(format!(
            "edit target '{display}': read preimage failed: file content is not valid UTF-8"
        ))
    })?;
    let snapshot = VirtualFileSnapshot {
        text: text.clone(),
        version: VirtualFileVersion(String::new()),
        feedback: None,
    };
    let preimage = DiskPreimage {
        path: read.target.path.clone(),
        identity_token,
        expectation: PreimageExpectation::Matches {
            identity: read.target.identity,
            bytes: read.bytes,
        },
    };
    Ok((Some(preimage), Some(snapshot)))
}

/// Final destination state confirmed by one shared content operation, projected into each
/// duplicate chain's own route-bound credit identity.
#[derive(Clone, Debug)]
pub(super) enum CommittedDestination {
    Virtual { version: VirtualFileVersion },
    Disk { path: PathBuf, identity: Vec<u8> },
    Deleted,
    Noop,
}

pub(super) struct EditUnitOutcome {
    pub(super) output: String,
    pub(super) committed: CommittedDestination,
    pub(super) duplicates: Vec<(usize, CoreResult<DuplicatePreview>)>,
}

struct SourcePreimage {
    snapshot: Option<VirtualFileSnapshot>,
    location: omp_edit::Location,
    disk_endpoint: bool,
    disk_preimage: Option<DiskPreimage>,
}

async fn read_source_preimage(
    state: &EditState,
    scope: &Scope,
    source_route: &RouteChain,
    display: &str,
) -> CoreResult<SourcePreimage> {
    let hops = route::credit_hops(source_route);
    if source_route.disk_target().is_some() {
        let (preimage, snapshot) = read_disk_preimage(display, source_route).await?;
        let (path, token) = match &preimage {
            Some(preimage) => (preimage.path.clone(), Some(preimage.identity_token.as_slice())),
            None => (
                source_route
                    .disk_target()
                    .expect("disk target")
                    .authorization()
                    .resolved_path
                    .clone(),
                None,
            ),
        };
        let location = state.disk_route_location(scope, &hops, &path, token);
        Ok(SourcePreimage {
            snapshot,
            location,
            disk_endpoint: true,
            disk_preimage: preimage,
        })
    } else {
        source_route.revalidate_async().await?;
        let snapshot = source_route.read_final(scope).await?;
        let location = state.virtual_route_location(
            scope,
            &hops,
            snapshot.as_ref().map(|snapshot| snapshot.version.clone()),
        );
        Ok(SourcePreimage {
            snapshot,
            location,
            disk_endpoint: false,
            disk_preimage: None,
        })
    }
}

struct DiskSnapshotSource {
    policy: PathPolicy,
    authored: String,
    location: Location,
    snapshot: Option<VirtualFileSnapshot>,
}

impl FileSource for DiskSnapshotSource {
    fn policy(&self) -> &PathPolicy {
        &self.policy
    }

    fn resolve(&mut self, authored: &str, _must_exist: bool) -> EditResult<Resolved> {
        if authored != self.authored {
            return Err(EditError::apply("edit target was not authorized"));
        }
        Ok(Resolved {
            location: self.location.clone(),
            display: authored.to_owned(),
        })
    }

    fn exists(&mut self, location: &Location) -> bool {
        location == &self.location && self.snapshot.is_some()
    }

    fn read(&mut self, authored: &str) -> EditResult<Arc<FileRead>> {
        let resolved = self.resolve(authored, true)?;
        self.try_read(&resolved)?.ok_or_else(|| {
            EditError::rejected(
                Rejection::FileNotFound,
                format!("File not found: {}", resolved.display),
            )
        })
    }

    fn try_read(&mut self, resolved: &Resolved) -> EditResult<Option<Arc<FileRead>>> {
        if resolved.location != self.location {
            return Ok(None);
        }
        let Some(snapshot) = self.snapshot.as_ref() else {
            return Ok(None);
        };
        let raw = snapshot.text.clone();
        let (bom, body) = strip_bom(&raw);
        let text = normalize_to_lf(body).into_owned();
        let ending: LineEnding = detect_line_ending(body);
        Ok(Some(Arc::new(FileRead {
            canonical: resolved.location.clone(),
            resolved: resolved.clone(),
            raw: raw.clone(),
            bom,
            ending,
            text,
            is_notebook: false,
        })))
    }

    fn clear(&mut self) {}
}

pub(super) enum DuplicateAuthorization {
    Route {
        source: RouteChain,
        destinations: Vec<(String, RouteChain)>,
    },
    Disk(Arc<crate::tools::fs::AuthorizedFile>),
}

pub(super) struct DuplicateRequest<'a, 'b> {
    pub(super) index: usize,
    pub(super) unit: &'a EditUnit<'b>,
    pub(super) path: &'a str,
    pub(super) destination: Option<&'a str>,
    pub(super) tag: Option<&'a str>,
    pub(super) authorization: DuplicateAuthorization,
}

/// One shared preimage read and identity/version captured from the primary endpoint; duplicate
/// aliases validate their own chain credit against this state without repeating content I/O.
struct SharedPreimage {
    snapshot: Option<VirtualFileSnapshot>,
    disk_path: Option<PathBuf>,
    disk_identity: Option<Vec<u8>>,
}

pub(super) struct DuplicatePreview {
    file: StagedFile,
    source_location: Location,
    destination_location: Option<Location>,
    had_snapshot: bool,
    hops: Vec<super::RouteHopIdentity>,
    disk_final: bool,
    direct_disk: Option<PathBuf>,
}

struct ValidatedDestination {
    authored: String,
    prefix: String,
    path: String,
    snapshot: Option<VirtualFileSnapshot>,
    location: Location,
    hops: Vec<super::RouteHopIdentity>,
}

fn hashline_tag_valid(
    store: &omp_edit::store::EditStore,
    location: &Location,
    snapshot: Option<&VirtualFileSnapshot>,
    path: &str,
    tag: Option<&str>,
) -> CoreResult<()> {
    let Some(tag) = tag.filter(|tag| !tag.is_empty()) else {
        return Ok(());
    };
    let matches_text = snapshot.is_some_and(|snapshot| {
        let (_, body) = strip_bom(&snapshot.text);
        file_hash(&normalize_to_lf(body)) == tag
    });
    if !store.has_hash(location, tag) || !matches_text {
        return Err(policy::tool_error(format!(
            "Edit rejected for {path}: hash #{tag} is not from this session and version."
        )));
    }
    Ok(())
}

/// Authorizes and reads one direct-disk duplicate target's preimage through an independent
/// `Read` authorization carrying the internal `EditPreimage` preview, bound to the duplicate's
/// edit authorization before any content I/O.
///
/// Spec: TOOL-API-04, TOOL-ACC-03, PROTO-API-04
async fn read_direct_duplicate_preimage(
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    call_id: &str,
    description: Option<&str>,
    edit_auth: &AuthorizedFile,
    path: &str,
) -> CoreResult<Option<VirtualFileSnapshot>> {
    edit_auth.revalidate().await?;
    let exists = match tokio::fs::metadata(&edit_auth.resolved_path).await {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(policy::io_error(
                "inspect edit target",
                &edit_auth.resolved_path,
                error,
            ))
        }
    };
    if !exists {
        return Ok(None);
    }
    let read_auth = fs::authorize(
        scope,
        workspace_policy,
        FileOperation::Read,
        edit_auth.requested_path(),
        None,
        call_id,
        description,
        FileApprovalPreviewSource::EditPreimage,
    )
    .await?;
    read_auth.revalidate().await?;
    if read_auth.resolved_path != edit_auth.resolved_path || !edit_auth.same_target(&read_auth) {
        return Err(policy::tool_error(format!(
            "file path identity is unstable: '{}' changed between edit and read authorization",
            edit_auth.requested_path().display()
        )));
    }
    let bytes = match read_auth.read_validated().await {
        Ok(bytes) => bytes,
        Err(CoreError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(None)
        }
        Err(error) => return Err(map_disk_error(path, "read preimage", error)),
    };
    let text = String::from_utf8(bytes).map_err(|_| {
        policy::tool_error(format!(
            "edit target '{path}': read preimage failed: file content is not valid UTF-8"
        ))
    })?;
    Ok(Some(VirtualFileSnapshot {
        text,
        version: VirtualFileVersion(String::new()),
        feedback: None,
    }))
}

/// Independently validates a duplicate unit's own chain preimage and hashline credit before any
/// shared content operation runs, and stages its own rendered view without committing.
pub(super) async fn validate_duplicate(
    state: &EditState,
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    path: &str,
    destination: Option<&str>,
    unit: &EditUnit<'_>,
    tag: Option<&str>,
    call_id: &str,
    description: Option<&str>,
    authorization: DuplicateAuthorization,
) -> CoreResult<DuplicatePreview> {
    let path_policy = PathPolicy {
        cwd: PathBuf::from("/"),
        home_dir: PathBuf::from("/"),
        url_schemes: Vec::new(),
        url_alias_schemes: Vec::new(),
        plan_writable_roots: Vec::new(),
        plan_active: false,
        block_auto_generated: false,
    };
    let store = state.store_for(scope);
    match authorization {
        DuplicateAuthorization::Route {
            source: source_route,
            destinations: destination_routes,
        } => {
            let target = parse_virtual_target(path)?
                .ok_or_else(|| policy::tool_error("invalid virtual edit target"))?;
            if source_route.is_forwarded()
                && (destination.is_some() || !unit.destinations.is_empty())
            {
                return Err(policy::tool_error(
                    "virtual edit moves cannot use forwarded routes",
                ));
            }
            source_route.revalidate_async().await?;
            for (_, route) in &destination_routes {
                route.revalidate_async().await?;
            }
            let source = read_source_preimage(state, scope, &source_route, path).await?;
            let mut destination_info = Vec::new();
            let mut seen_destinations = HashSet::new();
            for (authored, destination_route) in destination_routes {
                let (prefix, suffix) = virtual_target_parts(&authored)?;
                if !target.prefix.eq_ignore_ascii_case(&prefix) {
                    return Err(policy::tool_error(
                        "virtual edit moves require the same provider prefix",
                    ));
                }
                if !seen_destinations.insert((prefix.to_ascii_lowercase(), suffix.clone())) {
                    continue;
                }
                destination_route.revalidate_async().await?;
                destination_route.virtual_target().ok_or_else(|| {
                    policy::tool_error("virtual edit destination is not a virtual route")
                })?;
                if destination_route.is_forwarded() {
                    return Err(policy::tool_error(
                        "virtual edit moves cannot use forwarded routes",
                    ));
                }
                let snapshot = destination_route.read_final(scope).await?;
                let hops = route::credit_hops(&destination_route);
                let location = state.virtual_route_location(
                    scope,
                    &hops,
                    snapshot.as_ref().map(|snapshot| snapshot.version.clone()),
                );
                destination_info.push(ValidatedDestination {
                    authored,
                    prefix,
                    path: suffix,
                    snapshot,
                    location,
                    hops,
                });
            }
            hashline_tag_valid(
                &store,
                &source.location,
                source.snapshot.as_ref(),
                path,
                tag,
            )?;
            let mut files = VirtualSource::new(path_policy);
            files.insert(
                &target.prefix,
                &target.path,
                source.location.clone(),
                source.snapshot.clone(),
            );
            for entry in &destination_info {
                files.insert(
                    &entry.prefix,
                    &entry.path,
                    entry.location.clone(),
                    entry.snapshot.clone(),
                );
            }
            let probe = store.fork();
            let mut staged = unit
                .stage(&mut files, &probe)
                .map_err(|error| policy::tool_error(error.to_string()))?;
            if staged.len() != 1 {
                return Err(policy::tool_error(
                    "virtual edit unit did not stage exactly one target",
                ));
            }
            let file = staged.remove(0);
            let had_snapshot = store.has_hash(&source.location, &file_hash(&file.before));
            let matched_destination = file.move_to.as_ref().and_then(|move_to| {
                destination_info
                    .iter()
                    .find(|entry| entry.authored == move_to.display)
                    .or_else(|| {
                        destination_info.iter().find(|entry| {
                            entry.location == move_to.location
                        })
                    })
            });
            let (hops, destination_location) = match matched_destination {
                Some(entry) => (entry.hops.clone(), Some(entry.location.clone())),
                None => (route::credit_hops(&source_route), None),
            };
            Ok(DuplicatePreview {
                file,
                source_location: source.location,
                destination_location,
                had_snapshot,
                hops,
                disk_final: source_route.disk_target().is_some(),
                direct_disk: None,
            })
        }
        DuplicateAuthorization::Disk(authorization) => {
            let snapshot = read_direct_duplicate_preimage(
                scope,
                workspace_policy,
                call_id,
                description,
                &authorization,
                path,
            )
            .await?;
            let location = Location::Disk(authorization.resolved_path.clone());
            hashline_tag_valid(&store, &location, snapshot.as_ref(), path, tag)?;
            let mut files = DiskSnapshotSource {
                policy: path_policy,
                authored: path.to_owned(),
                location: location.clone(),
                snapshot: snapshot.clone(),
            };
            let probe = store.fork();
            let mut staged = unit
                .stage(&mut files, &probe)
                .map_err(|error| policy::tool_error(error.to_string()))?;
            if staged.len() != 1 {
                return Err(policy::tool_error(
                    "virtual edit unit did not stage exactly one target",
                ));
            }
            let file = staged.remove(0);
            let had_snapshot = store.has_hash(&location, &file_hash(&file.before));
            Ok(DuplicatePreview {
                file,
                source_location: location,
                destination_location: None,
                had_snapshot,
                hops: Vec::new(),
                disk_final: true,
                direct_disk: Some(authorization.resolved_path.clone()),
            })
        }
    }
}

/// Validates a duplicate unit's own route chain and route-bound credit against the primary
/// operation's single shared preimage, staging its own rendered view without content I/O.
async fn validate_duplicate_shared(
    state: &EditState,
    scope: &Scope,
    shared: &SharedPreimage,
    request: DuplicateRequest<'_, '_>,
) -> CoreResult<DuplicatePreview> {
    let path_policy = PathPolicy {
        cwd: PathBuf::from("/"),
        home_dir: PathBuf::from("/"),
        url_schemes: Vec::new(),
        url_alias_schemes: Vec::new(),
        plan_writable_roots: Vec::new(),
        plan_active: false,
        block_auto_generated: false,
    };
    let store = state.store_for(scope);
    let path = request.path;
    let unit = request.unit;
    let tag = request.tag;
    match request.authorization {
        DuplicateAuthorization::Route {
            source: source_route,
            destinations: destination_routes,
        } => {
            let target = parse_virtual_target(path)?
                .ok_or_else(|| policy::tool_error("invalid virtual edit target"))?;
            if source_route.is_forwarded()
                && (request.destination.is_some() || !unit.destinations.is_empty())
            {
                return Err(policy::tool_error(
                    "virtual edit moves cannot use forwarded routes",
                ));
            }
            source_route.revalidate_async().await?;
            for (_, route) in &destination_routes {
                route.revalidate_async().await?;
            }
            let snapshot = shared.snapshot.clone();
            let hops = route::credit_hops(&source_route);
            let location = if let Some(disk_target) = source_route.disk_target() {
                let disk_path = shared
                    .disk_path
                    .clone()
                    .unwrap_or_else(|| disk_target.authorization().resolved_path.clone());
                state.disk_route_location(
                    scope,
                    &hops,
                    &disk_path,
                    shared.disk_identity.as_deref(),
                )
            } else {
                state.virtual_route_location(
                    scope,
                    &hops,
                    snapshot.as_ref().map(|snapshot| snapshot.version.clone()),
                )
            };
            let mut destination_info = Vec::new();
            let mut seen_destinations = HashSet::new();
            for (authored, destination_route) in destination_routes {
                let (prefix, suffix) = virtual_target_parts(&authored)?;
                if !target.prefix.eq_ignore_ascii_case(&prefix) {
                    return Err(policy::tool_error(
                        "virtual edit moves require the same provider prefix",
                    ));
                }
                if !seen_destinations.insert((prefix.to_ascii_lowercase(), suffix.clone())) {
                    continue;
                }
                destination_route.revalidate_async().await?;
                destination_route.virtual_target().ok_or_else(|| {
                    policy::tool_error("virtual edit destination is not a virtual route")
                })?;
                if destination_route.is_forwarded() {
                    return Err(policy::tool_error(
                        "virtual edit moves cannot use forwarded routes",
                    ));
                }
                let snapshot = destination_route.read_final(scope).await?;
                let hops = route::credit_hops(&destination_route);
                let location = state.virtual_route_location(
                    scope,
                    &hops,
                    snapshot.as_ref().map(|snapshot| snapshot.version.clone()),
                );
                destination_info.push(ValidatedDestination {
                    authored,
                    prefix,
                    path: suffix,
                    snapshot,
                    location,
                    hops,
                });
            }
            hashline_tag_valid(&store, &location, snapshot.as_ref(), path, tag)?;
            let mut files = VirtualSource::new(path_policy);
            files.insert(
                &target.prefix,
                &target.path,
                location.clone(),
                snapshot.clone(),
            );
            for entry in &destination_info {
                files.insert(
                    &entry.prefix,
                    &entry.path,
                    entry.location.clone(),
                    entry.snapshot.clone(),
                );
            }
            let probe = store.fork();
            let mut staged = unit
                .stage(&mut files, &probe)
                .map_err(|error| policy::tool_error(error.to_string()))?;
            if staged.len() != 1 {
                return Err(policy::tool_error(
                    "virtual edit unit did not stage exactly one target",
                ));
            }
            let file = staged.remove(0);
            let had_snapshot = store.has_hash(&location, &file_hash(&file.before));
            let matched_destination = file.move_to.as_ref().and_then(|move_to| {
                destination_info
                    .iter()
                    .find(|entry| entry.authored == move_to.display)
                    .or_else(|| {
                        destination_info.iter().find(|entry| {
                            entry.location == move_to.location
                        })
                    })
            });
            let (hops, destination_location) = match matched_destination {
                Some(entry) => (entry.hops.clone(), Some(entry.location.clone())),
                None => (route::credit_hops(&source_route), None),
            };
            Ok(DuplicatePreview {
                file,
                source_location: location,
                destination_location,
                had_snapshot,
                hops,
                disk_final: source_route.disk_target().is_some(),
                direct_disk: None,
            })
        }
        DuplicateAuthorization::Disk(authorization) => {
            authorization.revalidate().await?;
            let snapshot = shared.snapshot.clone();
            let location = Location::Disk(authorization.resolved_path.clone());
            hashline_tag_valid(&store, &location, snapshot.as_ref(), path, tag)?;
            let mut files = DiskSnapshotSource {
                policy: path_policy,
                authored: path.to_owned(),
                location: location.clone(),
                snapshot: snapshot.clone(),
            };
            let probe = store.fork();
            let mut staged = unit
                .stage(&mut files, &probe)
                .map_err(|error| policy::tool_error(error.to_string()))?;
            if staged.len() != 1 {
                return Err(policy::tool_error(
                    "virtual edit unit did not stage exactly one target",
                ));
            }
            let file = staged.remove(0);
            let had_snapshot = store.has_hash(&location, &file_hash(&file.before));
            Ok(DuplicatePreview {
                file,
                source_location: location,
                destination_location: None,
                had_snapshot,
                hops: Vec::new(),
                disk_final: true,
                direct_disk: Some(authorization.resolved_path.clone()),
            })
        }
    }
}

/// Projects a duplicate alias's own rendered output and route-bound credit from the shared
/// confirmed content operation, without performing any additional commit.
pub(super) async fn finalize_duplicate(
    state: &EditState,
    scope: &Scope,
    execution_id: &str,
    credit_path: &str,
    preview: DuplicatePreview,
    committed: &CommittedDestination,
    content_withheld: bool,
    display: Option<&mut EditDisplay>,
) -> CoreResult<Option<String>> {
    let store = state.store_for(scope);
    if content_withheld {
        store.invalidate(&preview.source_location);
        if let Some(destination) = &preview.destination_location {
            store.invalidate(destination);
        }
        return Ok(None);
    }
    let file = preview.file;
    let file_op = file.op;
    let result_location = if file_op == FileOp::Noop {
        preview.source_location.clone()
    } else {
        let location = if file_op == FileOp::Delete {
            store.invalidate(&preview.source_location);
            if let Some(destination) = &preview.destination_location {
                store.invalidate(destination);
            }
            preview.source_location.clone()
        } else if let Some(path) = &preview.direct_disk {
            Location::Disk(path.clone())
        } else if preview.disk_final {
            let CommittedDestination::Disk { path, identity } = committed else {
                return Err(policy::tool_error(
                    "duplicate edit is missing the confirmed disk destination",
                ));
            };
            state.disk_route_location(
                scope,
                &preview.hops,
                path.as_path(),
                Some(identity.as_slice()),
            )
        } else {
            let CommittedDestination::Virtual { version } = committed else {
                return Err(policy::tool_error(
                    "duplicate edit is missing the confirmed virtual version",
                ));
            };
            state.virtual_route_location(scope, &preview.hops, Some(version.clone()))
        };
        if file_op != FileOp::Delete && preview.source_location != location {
            store.relocate(&preview.source_location, &location);
        }
        location
    };
    if let Some(display) = display {
        display.record(&file);
    }
    let mut tag = None;
    if file.record_snapshot && file_op != FileOp::Delete {
        tag = Some(if file_op == FileOp::Update
            && file.header == HeaderKind::HashlineTag
            && preview.had_snapshot
        {
            super::record_bounded_edit(&store, &result_location, &file.before, &file.after)
        } else {
            store.record_bounded(&result_location, &file.after)
        });
    }
    store.reset_noop(&preview.source_location);
    let header_path = file
        .move_to
        .as_ref()
        .map_or(file.display.as_str(), |to| to.display.as_str());
    let header = if file.header == HeaderKind::HashlineTag {
        format!(
            "[{header_path}#{}]",
            tag.as_deref().unwrap_or(&file_hash(&file.after))
        )
    } else {
        format!("[{header_path}]")
    };
    let output = apply::format_file_text(&file, &header);
    if let Some(tag) = tag {
        state.pending_virtual_edit(
            scope,
            execution_id,
            credit_path,
            result_location,
            tag,
            output.clone(),
        );
    }
    Ok(Some(output))
}

pub(super) async fn execute_unit(
    state: &EditState,
    scope: &Scope,
    workspace: &WorkspacePolicy,
    path: &str,
    destination: Option<&str>,
    mode: EditMode,
    input: &str,
    unit: &EditUnit<'_>,
    execution_id: &str,
    credit_path: &str,
    display: Option<&mut EditDisplay>,
    source_route: RouteChain,
    destination_routes: Vec<(String, RouteChain)>,
    duplicates: Vec<DuplicateRequest<'_, '_>>,
    effects: &mut apply::EndpointEffects,
) -> CoreResult<EditUnitOutcome> {
    let target = parse_virtual_target(path)?
        .ok_or_else(|| policy::tool_error("invalid virtual edit target"))?;
    let destination_target = destination
        .map(|value| {
            parse_virtual_target(value)?
                .ok_or_else(|| policy::tool_error("invalid virtual edit destination"))
        })
        .transpose()?;
    if destination_target
        .as_ref()
        .is_some_and(|other| !target.prefix.eq_ignore_ascii_case(other.prefix))
    {
        return Err(policy::tool_error("virtual edit moves require the same provider prefix"));
    }
    for value in &unit.destinations {
        let other = parse_virtual_target(value)?
            .ok_or_else(|| policy::tool_error("virtual edit moves require virtual destinations"))?;
        if !target.prefix.eq_ignore_ascii_case(other.prefix) {
            return Err(policy::tool_error("virtual edit moves require the same provider prefix"));
        }
        if workspace.virtual_files.action(value, FileOperation::Edit)
            == Some(rcode_protocol::FileAction::Deny)
        {
            return Err(policy::tool_error("virtual file operation denied by virtual file policy"));
        }
    }
    if source_route.is_forwarded()
        && (destination.is_some() || !unit.destinations.is_empty())
    {
        return Err(policy::tool_error(
            "virtual edit moves cannot use forwarded routes",
        ));
    }
    if destination_routes.iter().any(|(_, route)| route.is_forwarded())
        && (destination.is_some() || !unit.destinations.is_empty())
    {
        return Err(policy::tool_error(
            "virtual edit moves cannot use forwarded routes",
        ));
    }
    source_route.revalidate_async().await?;
    for (_, route) in &destination_routes {
        route.revalidate_async().await?;
    }

    let hops = route::credit_hops(&source_route);
    let SourcePreimage {
        snapshot: source_snapshot,
        location: source_location,
        disk_endpoint,
        disk_preimage: source_disk_preimage,
    } = read_source_preimage(state, scope, &source_route, path).await?;
    let shared_preimage = SharedPreimage {
        snapshot: source_snapshot.clone(),
        disk_path: source_disk_preimage
            .as_ref()
            .map(|preimage| preimage.path.clone())
            .or_else(|| {
                source_route
                    .disk_target()
                    .map(|target| target.authorization().resolved_path.clone())
            }),
        disk_identity: source_disk_preimage
            .as_ref()
            .map(|preimage| preimage.identity_token.clone()),
    };
    let mut duplicate_results = Vec::with_capacity(duplicates.len());
    for request in duplicates {
        let index = request.index;
        let result =
            validate_duplicate_shared(state, scope, &shared_preimage, request).await;
        duplicate_results.push((index, result));
    }

    let mut destination_info = Vec::new();
    let mut seen_destinations = HashSet::new();
    for (authored, destination_route) in destination_routes {
        let (prefix, suffix) = virtual_target_parts(&authored)?;
        if !target.prefix.eq_ignore_ascii_case(&prefix) {
            return Err(policy::tool_error(
                "virtual edit moves require the same provider prefix",
            ));
        }
        if !seen_destinations.insert((prefix.to_ascii_lowercase(), suffix.clone())) {
            continue;
        }
        destination_route.revalidate_async().await?;
        destination_route
            .virtual_target()
            .ok_or_else(|| policy::tool_error("virtual edit destination is not a virtual route"))?;
        let snapshot = destination_route.read_final(scope).await?;
        let dest_hops = route::credit_hops(&destination_route);
        let location = state.virtual_route_location(
            scope,
            &dest_hops,
            snapshot.as_ref().map(|snapshot| snapshot.version.clone()),
        );
        destination_info.push(DestinationRoute {
            authored,
            prefix,
            path: suffix,
            route: destination_route,
            snapshot,
            location,
        });
    }

    let path_policy = PathPolicy {
        cwd: PathBuf::from("/"),
        home_dir: PathBuf::from("/"),
        url_schemes: Vec::new(),
        url_alias_schemes: Vec::new(),
        plan_writable_roots: Vec::new(),
        plan_active: false,
        block_auto_generated: false,
    };
    let mut source = VirtualSource::new(path_policy);
    source.insert(
        &target.prefix,
        &target.path,
        source_location.clone(),
        source_snapshot.clone(),
    );
    for entry in &destination_info {
        source.insert(
            &entry.prefix,
            &entry.path,
            entry.location.clone(),
            entry.snapshot.clone(),
        );
    }
    let snapshot_text = source_snapshot
        .as_ref()
        .map(|snapshot| snapshot.text.clone());

    let store = state.store_for(scope);
    let _guard = state.lock_settlement(scope).await;
    if mode == EditMode::Hashline {
        if let Ok(patch) = Patch::parse(input, &SplitOptions { cwd: None, path: None }) {
            for section in patch.sections {
                if let Some(tag) = section.file_hash.as_deref().filter(|tag| !tag.is_empty()) {
                    if parse_virtual_target(&section.path)
                        .ok()
                        .flatten()
                        .is_some_and(|section_target| {
                            section_target.prefix.eq_ignore_ascii_case(&target.prefix)
                                && section_target.path == target.path
                        })
                        && (!store.has_hash(&source_location, tag)
                            || snapshot_text.as_deref().is_none_or(|text| {
                                let (_, body) = strip_bom(text);
                                file_hash(&normalize_to_lf(body)) != tag
                            }))
                    {
                        return Err(policy::tool_error(format!(
                            "Edit rejected for {}: hash #{} is not from this session and version.",
                            section.path, tag
                        )));
                    }
                }
            }
        }
    }
    let probe = store.fork();
    let mut staged = unit
        .stage(&mut source, &probe)
        .map_err(|error| policy::tool_error(error.to_string()))?;
    if staged.len() != 1 {
        return Err(policy::tool_error(
            "virtual edit unit did not stage exactly one target",
        ));
    }
    let mut file = staged.remove(0);
    let had_snapshot = store.has_hash(&source_location, &file_hash(&file.before));
    let confirmed = file.clone();
    source_route.revalidate_async().await?;
    for entry in &destination_info {
        entry.route.revalidate_async().await?;
    }
    let staged_destination = match file.move_to.as_ref() {
        Some(move_to) => Some(
            destination_info
                .iter()
                .find(|entry| entry.authored == move_to.display && entry.location == move_to.location)
                .or_else(|| {
                    destination_info
                        .iter()
                        .find(|entry| entry.authored == move_to.display)
                })
                .or_else(|| find_destination(&destination_info, &move_to.display))
                .ok_or_else(|| {
                    policy::tool_error("staged virtual destination was not authorized")
                })?,
        ),
        None => None,
    };
    let mut commit_feedback = None;
    let mut committed_destination = CommittedDestination::Noop;
    let result_location = if file.op == FileOp::Noop {
        source_location.clone()
    } else {
        source_route.revalidate_async().await?;
        effects.attempted.push(file.display.clone());
        if matches!(file.op, FileOp::Create | FileOp::Update) {
            if let Some(move_to) = &file.move_to {
                effects.attempted.push(move_to.display.clone());
            }
        }
        if disk_endpoint {
            let authorization = source_route
                .disk_target()
                .expect("disk target")
                .authorization();
            let display_path = file.display.clone();
            let target_result = match file.op {
                FileOp::Delete => {
                    let preimage = source_disk_preimage.ok_or_else(|| {
                        policy::tool_error(format!(
                            "edit target '{display_path}': delete failed: file not found"
                        ))
                    })?;
                    authorization
                        .delete_checked(preimage.expectation)
                        .await
                        .map_err(|error| map_disk_error(&display_path, "delete", error))?;
                    effects.committed.push(file.display.clone());
                    committed_destination = CommittedDestination::Deleted;
                    store.invalidate(&source_location);
                    source_location.clone()
                }
                FileOp::Create | FileOp::Update => {
                    let content = file
                        .persisted
                        .clone()
                        .ok_or_else(|| policy::tool_error("virtual edit staged no content"))?;
                    let expectation = match source_disk_preimage {
                        Some(preimage) => preimage.expectation,
                        None if file.op == FileOp::Create => PreimageExpectation::Missing,
                        None => {
                            return Err(policy::tool_error(format!(
                                "edit target '{display_path}': update failed: file not found"
                            )));
                        }
                    };
                    let committed = authorization
                        .write_checked(
                            content.as_bytes(),
                            file.op == FileOp::Create,
                            expectation,
                        )
                        .await
                        .map_err(|error| map_disk_error(&display_path, "write", error))?;
                    effects.committed.push(file.display.clone());
                    let identity_token = committed.identity.encode().into_bytes();
                    committed_destination = CommittedDestination::Disk {
                        path: committed.path.clone(),
                        identity: identity_token.clone(),
                    };
                    let result_location = state.disk_route_location(
                        scope,
                        &hops,
                        &committed.path,
                        Some(&identity_token),
                    );
                    if source_location != result_location {
                        store.relocate(&source_location, &result_location);
                    }
                    result_location
                }
                FileOp::Noop => unreachable!(),
            };
            target_result
        } else {
            let expectation = expected(&source_snapshot);
            let change = match file.op {
                FileOp::Delete => VirtualFileChange::Delete,
                FileOp::Create | FileOp::Update => {
                    let text = file
                        .persisted
                        .clone()
                        .ok_or_else(|| policy::tool_error("virtual edit staged no content"))?;
                    if let Some(destination) = staged_destination {
                        let destination_request = destination
                            .route
                            .virtual_target()
                            .ok_or_else(|| policy::tool_error("virtual destination was not authorized"))?
                            .request
                            .clone();
                        VirtualFileChange::Move {
                            destination: destination_request.path.clone(),
                            destination_expected: expected(&destination.snapshot),
                            text,
                        }
                    } else {
                        VirtualFileChange::Put { text }
                    }
                }
                FileOp::Noop => unreachable!(),
            };
            let VirtualFileCommitResult {
                version,
                actual_text,
                content_withheld,
                feedback,
            } = source_route
                .commit_final(
                    scope,
                    VirtualFileCommit {
                        expected: expectation,
                        change,
                    },
                )
                .await?;
            commit_feedback = feedback;
            if content_withheld {
                effects.content_withheld = true;
            }
            effects.committed.push(file.display.clone());
            if matches!(file.op, FileOp::Create | FileOp::Update) {
                if let Some(move_to) = &file.move_to {
                    effects.committed.push(move_to.display.clone());
                }
            }
            if file.op == FileOp::Delete {
                committed_destination = CommittedDestination::Deleted;
                store.invalidate(&source_location);
                source_location.clone()
            } else {
                let version = version
                    .ok_or_else(|| policy::tool_error("virtual provider returned no committed version"))?;
                committed_destination = CommittedDestination::Virtual {
                    version: version.clone(),
                };
                if !content_withheld {
                    apply_committed_text(&mut file, actual_text);
                }
                let result_hops = staged_destination
                    .map(|destination| route::credit_hops(&destination.route))
                    .unwrap_or_else(|| hops.clone());
                let location = state.virtual_route_location(scope, &result_hops, Some(version));
                if content_withheld {
                    store.invalidate(&source_location);
                    if let Some(destination) = &staged_destination {
                        store.invalidate(&destination.location);
                    }
                } else if source_location != location {
                    store.relocate(&source_location, &location);
                }
                location
            }
        }
    };
    if file.op == FileOp::Noop {
        effects.committed.push(file.display.clone());
    }
    let feedback_path = match file.op {
        FileOp::Create | FileOp::Update => file
            .move_to
            .as_ref()
            .map_or(file.display.as_str(), |move_to| move_to.display.as_str()),
        FileOp::Delete | FileOp::Noop => file.display.as_str(),
    };
    effects.feedback = Some(apply::FeedbackEffect {
        path: feedback_path.to_owned(),
        feedback: commit_feedback,
    });
    if effects.content_withheld {
        // The provider withheld the committed text: retain only the confirmed value-free status
        // (target success in the envelope) and permitted feedback. Never substitute staged text
        // for presentation, diffs, snapshots, tags, credit, or byte claims.
        unit.settle(&[confirmed]);
        if let Some(clipboard) = file.clipboard_after.take() {
            store.commit_clipboard(&clipboard);
        }
        store.reset_noop(&source_location);
        return Ok(EditUnitOutcome {
            output: String::new(),
            committed: committed_destination,
            duplicates: duplicate_results,
        });
    }
    if let Some(display) = display {
        display.record(&file);
    }
    unit.settle(&[confirmed]);
    let mut tag = None;
    if file.record_snapshot && file.op != FileOp::Delete {
        tag = Some(if file.op == FileOp::Update
            && file.header == HeaderKind::HashlineTag
            && had_snapshot
        {
            super::record_bounded_edit(&store, &result_location, &file.before, &file.after)
        } else {
            store.record_bounded(&result_location, &file.after)
        });
    }
    if let Some(clipboard) = file.clipboard_after.take() {
        store.commit_clipboard(&clipboard);
    }
    store.reset_noop(&source_location);
    let header_path = file
        .move_to
        .as_ref()
        .map_or(file.display.as_str(), |to| to.display.as_str());
    let header = if file.header == HeaderKind::HashlineTag {
        format!(
            "[{header_path}#{}]",
            tag.as_deref().unwrap_or(&file_hash(&file.after))
        )
    } else {
        format!("[{header_path}]")
    };
    let output = apply::format_file_text(&file, &header);
    if let Some(tag) = tag {
        state.pending_virtual_edit(
            scope,
            execution_id,
            credit_path,
            result_location,
            tag,
            output.clone(),
        );
    }
    Ok(EditUnitOutcome {
        output,
        committed: committed_destination,
        duplicates: duplicate_results,
    })
}
