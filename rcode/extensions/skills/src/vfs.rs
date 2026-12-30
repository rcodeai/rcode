//! Read-only `skill://` virtual file provider (`SKL-API-04`, `PROTO-API-04`).

use crate::config::normalize_lexically;
use crate::errors::{
    limit_error, malformed_path_error, read_only_error, unavailable_error, unknown_route_error,
    LIMIT_REASON,
};
use crate::render::render_index;
use crate::state::{admit_direct, caller_identity, SkillsShared};
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    FileAction, FileOperation, VirtualFileCommit, VirtualFileCommitResult, VirtualFileForwardTarget,
    VirtualFileProvider, VirtualFileRequest, VirtualFileRoute, VirtualFileSnapshot,
    VirtualFileVersion,
};
use rcode_skills_contract::{SkillId, SkillMetadata, SkillResourceKind, SkillVersion};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) struct SkillVirtualFiles {
    shared: Arc<SkillsShared>,
}

impl SkillVirtualFiles {
    pub(crate) fn new(shared: Arc<SkillsShared>) -> Self {
        Self { shared }
    }
}

enum ParsedRoute<'a> {
    Index,
    Meta(&'a str),
    Body(&'a str),
    Files(&'a str, &'a str),
}

enum RouteProblem {
    Unknown,
    Malformed,
}

fn route_problem_error(problem: RouteProblem) -> CoreError {
    match problem {
        RouteProblem::Unknown => unknown_route_error(),
        RouteProblem::Malformed => malformed_path_error(),
    }
}

fn valid_skill_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    first_ok
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-'))
}

fn valid_relative_path(rel: &str) -> bool {
    if rel.is_empty() || rel.starts_with('/') || rel.ends_with('/') {
        return false;
    }
    if rel
        .chars()
        .any(|character| character.is_control() || matches!(character, '\\' | '%'))
    {
        return false;
    }
    rel.split('/').all(|segment| {
        !segment.is_empty() && segment != "." && segment != ".."
    })
}

fn parse_route(path: &str) -> Result<ParsedRoute<'_>, RouteProblem> {
    if path.is_empty() {
        return Err(RouteProblem::Malformed);
    }
    if path
        .chars()
        .any(|character| character.is_control() || matches!(character, '\\' | '%'))
        || path.split('/').any(|segment| segment.is_empty())
    {
        return Err(RouteProblem::Malformed);
    }
    if path.split('/').any(|segment| segment == "." || segment == "..") {
        return Err(RouteProblem::Malformed);
    }
    if path == "index" {
        return Ok(ParsedRoute::Index);
    }
    let Some(rest) = path.strip_prefix("skills/") else {
        return Err(RouteProblem::Unknown);
    };
    let Some((id, tail)) = rest.split_once('/') else {
        return if valid_skill_id(rest) {
            Err(RouteProblem::Unknown)
        } else {
            Err(RouteProblem::Malformed)
        };
    };
    if !valid_skill_id(id) {
        return Err(RouteProblem::Malformed);
    }
    match tail {
        "meta.json" => Ok(ParsedRoute::Meta(id)),
        "SKILL.md" => Ok(ParsedRoute::Body(id)),
        "files" => Err(RouteProblem::Malformed),
        _ => {
            if let Some(rel) = tail.strip_prefix("files/") {
                if valid_relative_path(rel) {
                    Ok(ParsedRoute::Files(id, rel))
                } else {
                    Err(RouteProblem::Malformed)
                }
            } else {
                Err(RouteProblem::Unknown)
            }
        }
    }
}

fn validate_caller(scope: &Scope, request: &VirtualFileRequest) -> CoreResult<()> {
    let Some((agent, turn)) = caller_identity(scope) else {
        return Err(unavailable_error());
    };
    if agent != request.agent || turn != request.turn {
        return Err(unavailable_error());
    }
    Ok(())
}

fn map_catalog_error(error: CoreError) -> CoreError {
    match error {
        CoreError::Cancelled => CoreError::Cancelled,
        CoreError::LimitExceeded { .. } => limit_error(),
        _ => unavailable_error(),
    }
}

fn map_load_error(error: CoreError) -> CoreError {
    match error {
        CoreError::Cancelled => CoreError::Cancelled,
        CoreError::External { extension, message }
            if extension == "skills" && message.starts_with(LIMIT_REASON) =>
        {
            limit_error()
        }
        _ => unavailable_error(),
    }
}

fn skill_version_token(
    generation: u64,
    source_id: &str,
    version: &SkillVersion,
) -> VirtualFileVersion {
    VirtualFileVersion(format!(
        "skill-{generation}-{source_id}-{}",
        version.as_str()
    ))
}

fn most_specific_root<'a>(roots: &'a [PathBuf], resources_dir: &Path) -> Option<&'a PathBuf> {
    if !resources_dir.is_absolute() {
        return None;
    }
    let mut best: Option<(&PathBuf, usize)> = None;
    for root in roots {
        if !root.is_absolute() || !resources_dir.starts_with(root) {
            continue;
        }
        let depth = root.components().count();
        if best.is_none_or(|(_, best_depth)| depth > best_depth) {
            best = Some((root, depth));
        }
    }
    best.map(|(root, _)| root)
}

impl SkillVirtualFiles {
    fn direct_metadata(
        &self,
        scope: &Scope,
        raw_id: &str,
    ) -> CoreResult<(u64, SkillMetadata)> {
        let id = SkillId::new(raw_id.to_owned()).map_err(|_| malformed_path_error())?;
        admit_direct(&self.shared, scope, &id)
    }

    fn forward_files(
        &self,
        scope: &Scope,
        raw_id: &str,
        rel: &str,
    ) -> CoreResult<VirtualFileForwardTarget> {
        let result = scope
            .config_store()
            .admit(|_| self.forward_files_admitted(scope, raw_id, rel))
            .map_err(|_| unavailable_error())?;
        result
    }

    fn forward_files_admitted(
        &self,
        scope: &Scope,
        raw_id: &str,
        rel: &str,
    ) -> CoreResult<VirtualFileForwardTarget> {
        let _publish = self.shared.lock_publish();
        let (generation, metadata) = self.direct_metadata(scope, raw_id)?;
        if metadata.source.source_id != self.shared.source_id {
            return Err(unavailable_error());
        }
        let state = self.shared.current().ok_or_else(unavailable_error)?;
        let Some(item) = state.config.item(&metadata.id) else {
            return Err(unavailable_error());
        };
        if item.metadata != metadata {
            return Err(unavailable_error());
        }
        let Some(resources_dir) = item.resources_dir.as_ref() else {
            return Err(unavailable_error());
        };
        if !resources_dir.is_absolute() || state.config.trusted_roots.is_empty() {
            return Err(unavailable_error());
        }
        let Some(trusted_root) = most_specific_root(&state.config.trusted_roots, resources_dir)
        else {
            return Err(unavailable_error());
        };
        let mut target = resources_dir.clone();
        for segment in rel.split('/') {
            target.push(segment);
        }
        let target = normalize_lexically(&target);
        if !target.is_absolute()
            || !target.starts_with(resources_dir)
            || !target.starts_with(trusted_root)
        {
            return Err(unavailable_error());
        }
        let (generation_after, metadata_after) = self.direct_metadata(scope, raw_id)?;
        if generation_after != generation || metadata_after != metadata {
            return Err(unavailable_error());
        }
        Ok(VirtualFileForwardTarget::Disk {
            path: target,
            within: Some(vec![
                resources_dir.to_path_buf(),
                trusted_root.to_path_buf(),
            ]),
        })
    }
}

#[async_trait::async_trait]
impl VirtualFileProvider for SkillVirtualFiles {
    async fn read(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_caller(scope, request)?;
        let route = parse_route(&request.path).map_err(route_problem_error)?;
        if request.intent != FileOperation::Read {
            return Err(read_only_error());
        }
        match route {
            ParsedRoute::Index => {
                let snapshot = self
                    .shared
                    .registry
                    .catalog(scope, None)
                    .map_err(map_catalog_error)?;
                let text = render_index(&snapshot);
                if text.len() > snapshot.configured_byte_budget {
                    return Err(limit_error());
                }
                let version = VirtualFileVersion(format!(
                    "skill-{}-{}-index",
                    snapshot.generation,
                    self.shared.source_id.as_str()
                ));
                Ok(Some(VirtualFileSnapshot {
                    text,
                    version,
                    feedback: None,
                }))
            }
            ParsedRoute::Meta(raw_id) => {
                let (generation, metadata) = self.direct_metadata(scope, raw_id)?;
                let content = self
                    .shared
                    .registry
                    .load_resource(scope, &metadata.id, &SkillResourceKind::Meta)
                    .await
                    .map_err(map_load_error)?;
                if scope.cancellation().is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                let Some(content) = content else {
                    return Err(unavailable_error());
                };
                let (generation_after, metadata_after) =
                    self.direct_metadata(scope, raw_id)?;
                if generation_after != generation
                    || metadata_after != metadata
                    || content.version != metadata.version
                {
                    return Err(unavailable_error());
                }
                let version = skill_version_token(
                    generation,
                    metadata.source.source_id.as_str(),
                    &content.version,
                );
                Ok(Some(VirtualFileSnapshot {
                    text: content.text,
                    version,
                    feedback: None,
                }))
            }
            ParsedRoute::Body(raw_id) => {
                let (generation, metadata) = self.direct_metadata(scope, raw_id)?;
                let content = self
                    .shared
                    .registry
                    .load_resource(scope, &metadata.id, &SkillResourceKind::Body)
                    .await
                    .map_err(map_load_error)?;
                if scope.cancellation().is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                let Some(content) = content else {
                    return Err(unavailable_error());
                };
                let (generation_after, metadata_after) =
                    self.direct_metadata(scope, raw_id)?;
                if generation_after != generation
                    || metadata_after != metadata
                    || content.version != metadata.version
                {
                    return Err(unavailable_error());
                }
                if metadata.source.source_id == self.shared.source_id {
                    if let Some(state) = self.shared.current() {
                        if content.text.len() > state.config.max_body_bytes {
                            return Err(limit_error());
                        }
                    }
                }
                let version = skill_version_token(
                    generation,
                    metadata.source.source_id.as_str(),
                    &content.version,
                );
                Ok(Some(VirtualFileSnapshot {
                    text: content.text,
                    version,
                    feedback: None,
                }))
            }
            ParsedRoute::Files(_, _) => Err(unavailable_error()),
        }
    }

    async fn commit(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_caller(scope, request)?;
        Err(read_only_error())
    }

    async fn default_action(&self, request: &VirtualFileRequest) -> FileAction {
        if request.intent != FileOperation::Read {
            return FileAction::Deny;
        }
        let Ok(route) = parse_route(&request.path) else {
            return FileAction::Deny;
        };
        if matches!(&route, ParsedRoute::Index) {
            return FileAction::Allow;
        }
        let Some(state) = self.shared.current() else {
            return FileAction::Deny;
        };
        match route {
            ParsedRoute::Index => FileAction::Allow,
            ParsedRoute::Meta(raw_id) | ParsedRoute::Body(raw_id) => {
                let Ok(id) = SkillId::new(raw_id.to_owned()) else {
                    return FileAction::Deny;
                };
                match state.config.item(&id) {
                    Some(item)
                        if item.metadata.enabled && item.metadata.source.trusted_origin =>
                    {
                        FileAction::Allow
                    }
                    _ => FileAction::Deny,
                }
            }
            ParsedRoute::Files(raw_id, _rel) => {
                let Ok(id) = SkillId::new(raw_id.to_owned()) else {
                    return FileAction::Deny;
                };
                let Some(item) = state.config.item(&id) else {
                    return FileAction::Deny;
                };
                if !item.metadata.enabled || !item.metadata.source.trusted_origin {
                    return FileAction::Deny;
                }
                let Some(resources_dir) = item.resources_dir.as_ref() else {
                    return FileAction::Deny;
                };
                if !resources_dir.is_absolute()
                    || state.config.trusted_roots.is_empty()
                    || most_specific_root(&state.config.trusted_roots, resources_dir).is_none()
                {
                    return FileAction::Deny;
                }
                FileAction::Allow
            }
        }
    }

    async fn route(
        &self,
        scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<VirtualFileRoute> {
        if scope.cancellation().is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_caller(scope, request)?;
        let route = parse_route(&request.path).map_err(route_problem_error)?;
        if request.intent != FileOperation::Read {
            return Err(read_only_error());
        }
        match route {
            ParsedRoute::Index => Ok(VirtualFileRoute::Local),
            ParsedRoute::Meta(raw_id) | ParsedRoute::Body(raw_id) => {
                let _ = self.direct_metadata(scope, raw_id)?;
                Ok(VirtualFileRoute::Local)
            }
            ParsedRoute::Files(raw_id, rel) => Ok(VirtualFileRoute::Forward(
                self.forward_files(scope, raw_id, rel)?,
            )),
        }
    }
}
