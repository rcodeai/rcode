//! Authorization, staging and conditional commit for one virtual edit unit.

use super::{apply, display::EditDisplay, policy, virtual_source::VirtualSource, EditState};
use omp_edit::EditUnit;
use omp_edit::diff_string::{BlockContextSource, generate_diff_string};
use omp_edit::modes::hashline::input::{Patch, SplitOptions};
use omp_edit::path_policy::PathPolicy;
use omp_edit::store::file_hash;
use omp_edit::text::{normalize_to_lf, strip_bom};
use omp_edit::{EditMode, FileOp, HeaderKind, StagedFile};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    parse_virtual_target, FileOperation, VirtualFileChange, VirtualFileCommit,
    VirtualFileCommitResult, VirtualFileExpected, WorkspacePolicy,
};
use std::path::PathBuf;

fn expected(snapshot: &Option<rcode_protocol::VirtualFileSnapshot>) -> VirtualFileExpected {
    snapshot.as_ref().map_or(VirtualFileExpected::Missing, |snapshot| VirtualFileExpected::Version(snapshot.version.clone()))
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

pub(super) async fn execute_unit(
    state: &EditState,
    scope: &Scope,
    workspace: &WorkspacePolicy,
    path: &str,
    destination: Option<&str>,
    call_id: &str,
    description: Option<&str>,
    mode: EditMode,
    input: &str,
    unit: &EditUnit<'_>,
    execution_id: &str,
    credit_path: &str,
    display: Option<&mut EditDisplay>,
    pinned: Option<crate::virtual_access::AuthorizedVirtual>,
    effects: &mut apply::EndpointEffects,
) -> CoreResult<String> {
    let target = parse_virtual_target(path)?.ok_or_else(|| policy::tool_error("invalid virtual edit target"))?;
    let destination_target = destination.map(|value| parse_virtual_target(value)
        .and_then(|target| target.ok_or_else(|| policy::tool_error("invalid virtual edit destination")))).transpose()?;
    if destination_target.as_ref().is_some_and(|other| !target.prefix.eq_ignore_ascii_case(other.prefix)) {
        return Err(policy::tool_error("virtual edit moves require the same provider prefix"));
    }
    for value in &unit.destinations {
        let other = parse_virtual_target(value)?.ok_or_else(|| policy::tool_error("virtual edit moves require virtual destinations"))?;
        if !target.prefix.eq_ignore_ascii_case(other.prefix) {
            return Err(policy::tool_error("virtual edit moves require the same provider prefix"));
        }
        if workspace.virtual_files.action(value, FileOperation::Edit) == Some(rcode_protocol::FileAction::Deny) {
            return Err(policy::tool_error("virtual file operation denied by virtual file policy"));
        }
    }
    let authorized = match pinned {
        Some(authorized) => authorized,
        None => crate::virtual_access::authorize(scope, workspace, FileOperation::Edit, path, destination, call_id, description).await?,
    };
    let mut additional = Vec::new();
    let mut seen_destinations = std::collections::HashSet::new();
    for value in &unit.destinations {
        let other = parse_virtual_target(value)?.ok_or_else(|| policy::tool_error("virtual edit moves require virtual destinations"))?;
        if !target.prefix.eq_ignore_ascii_case(other.prefix) {
            return Err(policy::tool_error("virtual edit moves require the same provider prefix"));
        }
        if destination_target.as_ref().is_some_and(|last| last.prefix.eq_ignore_ascii_case(other.prefix) && last.path == other.path) {
            continue;
        }
        if !seen_destinations.insert(other.path.to_owned()) {
            continue;
        }
        let access = crate::virtual_access::authorize_with_handle(
            scope, workspace, FileOperation::Edit, path, Some(value), call_id, description,
            authorized.handle.clone(), target.prefix,
        ).await?;
        if access.handle.instance_id() != authorized.handle.instance_id() {
            return Err(policy::tool_error("virtual provider changed during edit authorization"));
        }
        additional.push((value, access));
    }
    authorized.revalidate()?;
    let provider = authorized.handle.provider();
    let snapshot = provider.read(scope, &authorized.request).await?;
    let destination_snapshot = if let Some(request) = &authorized.destination {
        authorized.revalidate()?;
        provider.read(scope, request).await?
    } else { None };
    let source_location = state.virtual_location(scope, authorized.handle.instance_id(), target.prefix, target.path, snapshot.as_ref().map(|s| s.version.clone()));
    let destination_location = destination_target.as_ref().map(|target| state.virtual_location(scope, authorized.handle.instance_id(), target.prefix, target.path, destination_snapshot.as_ref().map(|s| s.version.clone())));
    let path_policy = PathPolicy {
        cwd: PathBuf::from("/"), home_dir: PathBuf::from("/"), url_schemes: Vec::new(),
        url_alias_schemes: Vec::new(), plan_writable_roots: Vec::new(), plan_active: false,
        block_auto_generated: false,
    };
    let mut source = VirtualSource::new(path_policy);
    source.insert(target.prefix, target.path, source_location.clone(), snapshot.clone());
    if let (Some(target), Some(location)) = (&destination_target, &destination_location) {
        source.insert(target.prefix, target.path, location.clone(), destination_snapshot.clone());
    }
    let mut additional_snapshots = Vec::new();
    for (value, access) in &additional {
        access.revalidate()?;
        let request = access.destination.as_ref().ok_or_else(|| policy::tool_error("virtual destination was not authorized"))?;
        let snapshot = access.handle.provider().read(scope, request).await?;
        let other = parse_virtual_target(value)?.ok_or_else(|| policy::tool_error("invalid virtual edit destination"))?;
        let location = state.virtual_location(scope, access.handle.instance_id(), other.prefix, other.path, snapshot.as_ref().map(|s| s.version.clone()));
        source.insert(other.prefix, other.path, location.clone(), snapshot.clone());
        additional_snapshots.push((location, access, snapshot));
    }
    let store = state.store_for(scope);
    let _guard = state.lock_settlement(scope).await;
    if mode == EditMode::Hashline {
        if let Ok(patch) = Patch::parse(input, &SplitOptions { cwd: None, path: None }) {
            for section in patch.sections {
                if let Some(tag) = section.file_hash.as_deref().filter(|tag| !tag.is_empty()) {
                    if parse_virtual_target(&section.path).ok().flatten().is_some_and(|section_target|
                        section_target.prefix.eq_ignore_ascii_case(target.prefix) && section_target.path == target.path)
                        && (!store.has_hash(&source_location, tag) || snapshot.as_ref().is_none_or(|snapshot| {
                            let (_, body) = omp_edit::text::strip_bom(&snapshot.text);
                            file_hash(&omp_edit::text::normalize_to_lf(body)) != tag
                        })) {
                        return Err(policy::tool_error(format!("Edit rejected for {}: hash #{} is not from this session and version.", section.path, tag)));
                    }
                }
            }
        }
    }
    let probe = store.fork();
    let mut staged = unit.stage(&mut source, &probe).map_err(|error| policy::tool_error(error.to_string()))?;
    if staged.len() != 1 {
        return Err(policy::tool_error("virtual edit unit did not stage exactly one target"));
    }
    let mut file = staged.remove(0);
    let had_snapshot = store.has_hash(&source_location, &file_hash(&file.before));
    let confirmed = file.clone();
    authorized.revalidate()?;
    for (_, access) in &additional { access.revalidate()?; }
    let staged_destination = file.move_to.as_ref().map(|move_to| {
        if destination_location.as_ref() == Some(&move_to.location) {
            Ok((&authorized, &destination_snapshot))
        } else {
            additional_snapshots.iter().find(|(location, _, _)| location == &move_to.location)
                .map(|(_, access, snapshot)| (*access, snapshot))
                .ok_or_else(|| policy::tool_error("staged virtual destination was not authorized"))
        }
    }).transpose()?;
    let mut commit_feedback = None;
    let result_location = if file.op == FileOp::Noop {
        source_location.clone()
    } else {
        let change = match file.op {
            FileOp::Delete => VirtualFileChange::Delete,
            FileOp::Create | FileOp::Update => {
                let text = file.persisted.clone().ok_or_else(|| policy::tool_error("virtual edit staged no content"))?;
                if let Some((access, destination_snapshot)) = staged_destination {
                    let destination = access.destination.as_ref().ok_or_else(|| policy::tool_error("virtual destination was not authorized"))?;
                    VirtualFileChange::Move { destination: destination.path.clone(), destination_expected: expected(destination_snapshot), text }
                } else {
                    VirtualFileChange::Put { text }
                }
            }
            FileOp::Noop => unreachable!(),
        };
        authorized.revalidate()?;
        effects.attempted.push(file.display.clone());
        if matches!(file.op, FileOp::Create | FileOp::Update) {
            if let Some(move_to) = &file.move_to { effects.attempted.push(move_to.display.clone()); }
        }
        let VirtualFileCommitResult { version, actual_text, content_withheld, feedback } =
            provider.commit(scope, &authorized.request, VirtualFileCommit { expected: expected(&snapshot), change }).await?;
        commit_feedback = feedback;
        if content_withheld {
            effects.content_withheld = true;
        }
        effects.committed.push(file.display.clone());
        if matches!(file.op, FileOp::Create | FileOp::Update) {
            if let Some(move_to) = &file.move_to { effects.committed.push(move_to.display.clone()); }
        }
        if file.op == FileOp::Delete {
            store.invalidate(&source_location);
            source_location.clone()
        } else {
            let version = version.ok_or_else(|| policy::tool_error("virtual provider returned no committed version"))?;
            if !content_withheld {
                apply_committed_text(&mut file, actual_text);
            }
            let result_target = if let Some(move_to) = &file.move_to {
                parse_virtual_target(&move_to.display)?.ok_or_else(|| policy::tool_error("invalid staged virtual destination"))?
            } else { target.clone() };
            let location = state.virtual_location(scope, authorized.handle.instance_id(), result_target.prefix, result_target.path, Some(version));
            if content_withheld {
                store.invalidate(&source_location);
                if let Some(destination) = &destination_location {
                    store.invalidate(destination);
                }
            } else if source_location != location {
                store.relocate(&source_location, &location);
            }
            location
        }
    };
    if file.op == FileOp::Noop { effects.committed.push(file.display.clone()); }
    let feedback_path = match file.op {
        FileOp::Create | FileOp::Update => file.move_to.as_ref().map_or(file.display.as_str(), |move_to| move_to.display.as_str()),
        FileOp::Delete | FileOp::Noop => file.display.as_str(),
    };
    effects.feedback = Some(apply::FeedbackEffect { path: feedback_path.to_owned(), feedback: commit_feedback });
    if effects.content_withheld {
        // The provider withheld the committed text: retain only the confirmed value-free status
        // (target success in the envelope) and permitted feedback. Never substitute staged text
        // for presentation, diffs, snapshots, tags, credit, or byte claims.
        unit.settle(&[confirmed]);
        if let Some(clipboard) = file.clipboard_after.take() { store.commit_clipboard(&clipboard); }
        store.reset_noop(&source_location);
        return Ok(String::new());
    }
    if let Some(display) = display { display.record(&file); }
    unit.settle(&[confirmed]);
    let mut tag = None;
    if file.record_snapshot && file.op != FileOp::Delete {
        tag = Some(if file.op == FileOp::Update && file.header == HeaderKind::HashlineTag && had_snapshot {
            super::record_bounded_edit(&store, &result_location, &file.before, &file.after)
        } else { store.record_bounded(&result_location, &file.after) });
    }
    if let Some(clipboard) = file.clipboard_after.take() { store.commit_clipboard(&clipboard); }
    store.reset_noop(&source_location);
    let header_path = file.move_to.as_ref().map_or(file.display.as_str(), |to| to.display.as_str());
    let header = if file.header == HeaderKind::HashlineTag {
        format!("[{header_path}#{}]", tag.as_deref().unwrap_or(&file_hash(&file.after)))
    } else { format!("[{header_path}]") };
    let output = apply::format_file_text(&file, &header);
    if let Some(tag) = tag {
        state.pending_virtual_edit(scope, execution_id, credit_path, result_location, tag, output.clone());
    }
    Ok(output)
}
