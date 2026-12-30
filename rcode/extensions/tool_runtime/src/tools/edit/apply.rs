//! Pre-image verification, serialized writes, store settlement, and bounded result projection.

use super::display::EditDisplay;
use super::source::AuthorizedSet;
use crate::policy;
use crate::tools::fs;
use omp_edit::diff_string::{CompactDiffOptions, build_compact_diff_preview};
use omp_edit::session::EDIT_RESULT_SEPARATOR;
use omp_edit::store::{EditStore, file_hash, seen_lines_from_body};
use omp_edit::text::{normalize_to_lf, strip_bom};
use omp_edit::{FileOp, HeaderKind, Location, StagedFile};
use rcode_core::CoreResult;
use rcode_protocol::{ToolPresentationHandle, VirtualFileFeedback};
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const RESPONSE_ADDED_RUN_CONTEXT_LINES: usize = 20;

fn location_path(location: &Location) -> &Path {
    match location {
        Location::Disk(path) => path,
        Location::Virtual(_) => unreachable!("disk commit received a virtual location"),
    }
}

fn destination_before_text(raw: Option<&[u8]>) -> String {
    let Some(raw) = raw else {
        return String::new();
    };
    let text = String::from_utf8_lossy(raw);
    let (_, body) = strip_bom(&text);
    normalize_to_lf(body).into_owned()
}

fn stale_message(display: &str, appeared: bool) -> String {
    if appeared {
        format!("edit target '{display}' appeared before commit; re-read it and retry")
    } else {
        format!("edit target '{display}' changed before commit; re-read it and retry")
    }
}

fn operation_summary(file: &StagedFile) -> String {
    match file.op {
        FileOp::Create => format!("create '{}'", file.display),
        FileOp::Delete => format!("delete '{}'", file.display),
        FileOp::Noop => format!("no-op '{}'", file.display),
        FileOp::Update => match &file.move_to {
            Some(move_to) => format!("move '{}' to '{}'", file.display, move_to.display),
            None => format!("update '{}'", file.display),
        },
    }
}

fn preimage_stale_error(error: &rcode_core::CoreError) -> bool {
    match error {
        rcode_core::CoreError::Io(error) => error.kind() == ErrorKind::NotFound,
        rcode_core::CoreError::External { message, .. } => {
            message.starts_with("file path identity is unstable")
        }
        _ => false,
    }
}

fn commit_failure(
    failed: String,
    confirmed: &[String],
    unattempted: &[String],
) -> rcode_core::CoreError {
    let mut sections = vec![format!("Edit failed: {failed}")];
    if !unattempted.is_empty() {
        let mut list = String::from("Not attempted after the failure:");
        for operation in unattempted {
            list.push_str("\n- ");
            list.push_str(operation);
        }
        sections.push(list);
    }
    if !confirmed.is_empty() {
        let mut effects = String::from("Confirmed changes before the failure (not rolled back):");
        for effect in confirmed {
            effects.push_str(EDIT_RESULT_SEPARATOR);
            effects.push_str(effect);
        }
        sections.push(effects);
    }
    policy::tool_error(sections.join(EDIT_RESULT_SEPARATOR))
}
#[derive(Clone)]
pub(super) struct FeedbackEffect {
    pub path: String,
    pub feedback: Option<VirtualFileFeedback>,
}

#[derive(Clone, Default)]
pub(super) struct EndpointEffects {
    pub attempted: Vec<String>,
    pub committed: Vec<String>,
    pub feedback: Option<FeedbackEffect>,
    pub content_withheld: bool,
}


/// Verifies all pre-images and applies staged files in payload order under the shared writer
/// serialization guard. Earlier successful writes are never rolled back on a later failure; the
/// error reports the failed step, confirmed effects, and operations that were not attempted.
/// Confirmed effects, including deletion and a move whose destination was written, feed bounded
/// display data that is submitted once before returning success or a real partial failure.
pub(super) async fn commit_and_format(
    auth: &AuthorizedSet,
    staged: Vec<StagedFile>,
    store: Arc<EditStore>,
    presentation: Option<&ToolPresentationHandle>,
) -> CoreResult<String> {
    let mut display = presentation.map(|_| EditDisplay::default());
    let result = commit_effects(auth, staged, store, display.as_mut(), None, None).await;
    if let (Some(presentation), Some(display)) = (presentation, display) {
        if display.has_observation() {
            if let Some(extra) = display.into_extra() {
                let _ = presentation.submit_extra(extra);
            }
        }
    }
    result
}

pub(super) async fn commit_effects(
    auth: &AuthorizedSet,
    staged: Vec<StagedFile>,
    store: Arc<EditStore>,
    mut display: Option<&mut EditDisplay>,
    mut effects: Option<&mut EndpointEffects>,
    credit: Option<(&super::EditState, &rcode_core::Scope, &str, &str)>,
) -> CoreResult<String> {
    let summaries: Vec<String> = staged.iter().map(operation_summary).collect();
    let mut touched: BTreeMap<PathBuf, String> = BTreeMap::new();
    for file in &staged {
        let source = location_path(&file.location);
        let Some(target) = auth.lookup(source) else {
            return Err(commit_failure(
                format!(
                    "locate edit authorization for '{}': edit target was not authorized before commit",
                    file.display
                ),
                &[],
                &summaries,
            ));
        };
        touched
            .entry(target.resolved_path.clone())
            .or_insert_with(|| file.display.clone());
        if let Some(move_to) = &file.move_to {
            let destination = location_path(&move_to.location);
            let Some(target) = auth.lookup(destination) else {
                return Err(commit_failure(
                    format!(
                        "locate edit destination authorization for '{}': edit destination was not authorized before commit",
                        move_to.display
                    ),
                    &[],
                    &summaries,
                ));
            };
            touched
                .entry(target.resolved_path.clone())
                .or_insert_with(|| move_to.display.clone());
        }
    }

    let _guard = fs::commit_guard().await;
    if let Err(error) = auth.revalidate_edit_authorizations().await {
        return Err(commit_failure(
            format!("revalidate edit authorizations: {error}"),
            &[],
            &summaries,
        ));
    }

    for (path, display) in &touched {
        let Some(target) = auth.lookup(path) else {
            return Err(commit_failure(
                format!(
                    "verify pre-image for '{display}': edit target was not authorized before commit"
                ),
                &[],
                &summaries,
            ));
        };
        if target.exists {
            let Some(expected) = target.raw.as_deref() else {
                return Err(commit_failure(
                    format!(
                        "verify pre-image for '{display}': edit target has no authorized pre-edit snapshot"
                    ),
                    &[],
                    &summaries,
                ));
            };
            let Some(read_auth) = target.read_auth.as_ref() else {
                return Err(commit_failure(
                    format!(
                        "verify pre-image for '{display}': edit target has no validated read authorization"
                    ),
                    &[],
                    &summaries,
                ));
            };
            let current = match read_auth.read_validated().await {
                Ok(bytes) => bytes,
                Err(error) if preimage_stale_error(&error) => {
                    return Err(commit_failure(
                        format!("verify pre-image for '{display}': {}", stale_message(display, false)),
                        &[],
                        &summaries,
                    ));
                }
                Err(error) => {
                    return Err(commit_failure(
                        format!("verify pre-image for '{display}': {error}"),
                        &[],
                        &summaries,
                    ));
                }
            };
            if current.as_slice() != expected.as_slice() {
                return Err(commit_failure(
                    format!("verify pre-image for '{display}': {}", stale_message(display, false)),
                    &[],
                    &summaries,
                ));
            }
        } else {
            match tokio::fs::symlink_metadata(path).await {
                Ok(_) => {
                    return Err(commit_failure(
                        format!("verify pre-image for '{display}': {}", stale_message(display, true)),
                        &[],
                        &summaries,
                    ));
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(commit_failure(
                        format!(
                            "verify pre-image for '{display}': {}",
                            policy::io_error("inspect edit target", path, error)
                        ),
                        &[],
                        &summaries,
                    ));
                }
            }
        }
    }

    let mut texts = Vec::with_capacity(staged.len());
    let total = summaries.len();
    for (index, mut file) in staged.into_iter().enumerate() {
        let unattempted = if index + 1 < total {
            summaries[index + 1..].to_vec()
        } else {
            Vec::new()
        };
        let source_path = location_path(&file.location);
        let Some(source_target) = auth.lookup(source_path) else {
            return Err(commit_failure(
                format!(
                    "execute {}: edit target was not authorized before commit",
                    summaries[index]
                ),
                &texts,
                &unattempted,
            ));
        };
        let source = source_target.resolved_path.clone();
        let source_location = Location::Disk(source.clone());
        let (destination, destination_existed, destination_raw) = match &file.move_to {
            Some(move_to) => {
                let destination_path = location_path(&move_to.location);
                let Some(target) = auth.lookup(destination_path) else {
                    return Err(commit_failure(
                        format!(
                            "execute {}: edit destination '{}' was not authorized before commit",
                            summaries[index], move_to.display
                        ),
                        &texts,
                        &unattempted,
                    ));
                };
                (
                    Some(target.resolved_path.clone()),
                    target.exists,
                    target.raw.clone(),
                )
            }
            None => (None, false, None),
        };
        let destination_display = file
            .move_to
            .as_ref()
            .map(|move_to| move_to.display.clone());
        let header_path = file
            .move_to
            .as_ref()
            .map_or(file.display.as_str(), |move_to| move_to.display.as_str())
            .to_owned();

        let mut tag: Option<String> = None;
        let mut provenance: Option<Location> = None;
        match file.op {
            FileOp::Noop => {
                if file.record_snapshot {
                    tag = Some(if credit.is_some() {
                        store.record_bounded(&source_location, &file.after)
                    } else {
                        store.record(&source_location, &file.after, None)
                    });
                }
            }
            FileOp::Delete => {
                if let Err(error) = tokio::fs::remove_file(&source).await {
                    let failed = format!(
                        "delete '{}': removing the file failed: {}",
                        file.display,
                        policy::io_error("delete edit target", &source, error)
                    );
                    return Err(commit_failure(failed, &texts, &unattempted));
                }
                store.invalidate(&source_location);
            }
            FileOp::Create | FileOp::Update => {
                let Some(content) = file.persisted.as_deref() else {
                    let failed = format!(
                        "{}: edit staged no persisted content for '{}'",
                        summaries[index], file.display
                    );
                    return Err(commit_failure(failed, &texts, &unattempted));
                };
                let track_provenance = file.record_snapshot
                    && file.op == FileOp::Update
                    && file.header == HeaderKind::HashlineTag;
                let key = if let Some(destination) = destination.as_ref() {
                    let destination_display = destination_display.as_deref().unwrap_or("");
                    if let Err(error) = fs::atomic_write(destination, content.as_bytes(), true).await {
                        let failed = format!(
                            "move '{}' to '{}': writing the destination failed: {error}",
                            file.display, destination_display
                        );
                        return Err(commit_failure(failed, &texts, &unattempted));
                    }
                    if let Some(effects) = effects.as_deref_mut() {
                        effects.committed.push(destination_display.to_owned());
                    }
                    if let Err(error) = tokio::fs::remove_file(&source).await {
                        store.invalidate(&Location::Disk(destination.clone()));
                        let error = policy::io_error("remove moved edit source", &source, error);
                        let failed = format!(
                            "move '{}' to '{}': the destination was written, but removing the source failed: {error}; the source '{}' remains in place",
                            file.display,
                            destination_display,
                            source.display()
                        );
                        if let Some(display) = display.as_deref_mut() {
                            let destination_before = destination_before_text(
                                destination_raw.as_deref().map(Vec::as_slice),
                            );
                            display.record_destination(
                                &file,
                                destination_display,
                                destination_existed,
                                &destination_before,
                            );
                        }
                        let mut confirmed = texts.clone();
                        confirmed.push(format!(
                            "Wrote destination '{}' for the move from '{}' (source removal failed; source remains)",
                            destination_display, file.display
                        ));
                        return Err(commit_failure(failed, &confirmed, &unattempted));
                    }
                    let destination_location = Location::Disk(destination.clone());
                    store.relocate(&source_location, &destination_location);
                    destination_location
                } else {
                    let create_parents = file.op == FileOp::Create;
                    if let Err(error) = fs::atomic_write(&source, content.as_bytes(), create_parents).await {
                        let action = if create_parents { "create" } else { "update" };
                        let failed = format!(
                            "{action} '{}': writing the file failed: {error}",
                            file.display
                        );
                        return Err(commit_failure(failed, &texts, &unattempted));
                    }
                    source_location.clone()
                };
                if file.record_snapshot {
                    tag = Some(if track_provenance {
                        if credit.is_some() {
                            super::record_bounded_edit(&store, &key, &file.before, &file.after)
                        } else {
                            store.record_edit(&key, &file.before, &file.after)
                        }
                    } else if credit.is_some() {
                        store.record_bounded(&key, &file.after)
                    } else {
                        store.record(&key, &file.after, None)
                    });
                    if track_provenance || (credit.is_some() && file.header == HeaderKind::HashlineTag) {
                        provenance = Some(key);
                    }
                }
                store.reset_noop(&source_location);
            }
        }
        if let Some(effects) = effects.as_deref_mut() {
            effects.committed.push(file.display.clone());
        }
        if let Some(clipboard) = file.clipboard_after.take() {
            store.commit_clipboard(&clipboard);
        }
        if let Some(display) = display.as_deref_mut() {
            display.record(&file);
        }

        let response_tag = if file.header == HeaderKind::HashlineTag {
            Some(tag.clone().unwrap_or_else(|| file_hash(&file.after)))
        } else {
            None
        };
        let header = response_tag.as_ref().map_or_else(
            || format!("[{header_path}]"),
            |tag| format!("[{header_path}#{tag}]"),
        );
        let text = format_file_text(&file, &header);
        if let Some(key) = &provenance {
            if let Some(tag) = tag.as_deref() {
                if let Some((state, scope, execution_id, credit_path)) = credit {
                    state.pending_virtual_edit(scope, execution_id, credit_path, key.clone(), tag.to_owned(), text.clone());
                } else {
                    let seen_lines = seen_lines_from_body(&text);
                    if !seen_lines.is_empty() {
                        store.record_seen_lines(key, tag, &seen_lines);
                    }
                }
            }
        }
        if !text.is_empty() {
            texts.push(text);
        }
    }
    Ok(texts.join(EDIT_RESULT_SEPARATOR))
}

pub(super) fn format_file_text(file: &StagedFile, header: &str) -> String {
    if let Some(text) = &file.text_override {
        return text.clone();
    }
    let body = if file.op == FileOp::Delete {
        format!("Deleted {}", file.display)
    } else {
        let preview_source = file.preview_diff.as_deref().unwrap_or(&file.diff);
        let preview = build_compact_diff_preview(
            preview_source,
            &CompactDiffOptions {
                max_added_run_context: Some(RESPONSE_ADDED_RUN_CONTEXT_LINES),
                ..CompactDiffOptions::default()
            },
        )
        .preview;
        let mut lines: Vec<&str> = vec![header];
        lines.extend(file.before_preview.iter().map(String::as_str));
        let moved = file.move_to.as_ref().map(|move_to| {
            match (&file.location, &move_to.location) {
                (Location::Disk(source), Location::Disk(destination))
                    if source.parent() != destination.parent() =>
                {
                    format!("Moved to {}", move_to.location.display())
                }
                _ => format!("Moved to {}", move_to.display),
            }
        });
        if let Some(moved) = &moved {
            lines.push(moved);
        }
        if !preview.is_empty() {
            lines.push(&preview);
        }
        lines.extend(file.after_preview.iter().map(String::as_str));
        lines
            .into_iter()
            .filter(|line| !line.is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let warnings: Vec<&str> = file
        .warnings
        .iter()
        .map(String::as_str)
        .filter(|warning| !warning.is_empty())
        .collect();
    if warnings.is_empty() {
        body
    } else {
        format!("{body}\n\nWarnings:\n{}", warnings.join("\n"))
    }
}
