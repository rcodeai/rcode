//! Authorized, in-memory [`FileSource`] for omp-edit staging.
//!
//! Every target path and its contents are authorized before an engine may read them. The source
//! never falls back to filesystem reads for missing entries; missing or unauthorized targets are
//! recorded out-of-band so the caller can authorize them and rerun staging on a probe store.

use crate::policy;
use crate::tools::fs::{self, AuthorizedFile, FileApprovalPreviewSource};
use omp_edit::error::{EditError, EditResult, Rejection};
use omp_edit::files::{FileRead, FileSource};
use omp_edit::notebook;
use omp_edit::path_policy::{PathPolicy, UrlAnswer};
use omp_edit::text::{LineEnding, detect_line_ending, normalize_to_lf, strip_bom};
use omp_edit::{
    FileOpIntent, Inspection, Location, Resolved, StagedFile,
};
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{FileOperation, WorkspacePolicy};
use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(super) struct Target {
    /// Normalized absolute path handed to policy authorization (preserves symlink components).
    pub(super) requested: PathBuf,
    /// Authorized canonical actual path used for staging, reads and writes.
    pub(super) resolved_path: PathBuf,
    pub(super) exists: bool,
    pub(super) raw: Option<Arc<Vec<u8>>>,
    edit_auth: Arc<AuthorizedFile>,
    pub(super) read_auth: Option<Arc<AuthorizedFile>>,
}

pub(super) struct AuthorizedSet {
    pub(super) path_policy: PathPolicy,
    urls: HashMap<String, UrlAnswer>,
    targets: Vec<Target>,
    by_key: HashMap<PathBuf, usize>,
    edit_auths: Vec<Arc<AuthorizedFile>>,
    read_auths: HashMap<PathBuf, Arc<AuthorizedFile>>,
    description: Option<String>,
}

fn location_path(location: &Location) -> &Path {
    match location {
        Location::Disk(path) => path,
        Location::Virtual(_) => unreachable!("disk authorization received a virtual location"),
    }
}

fn lexical_path(
    policy: &PathPolicy,
    urls: &HashMap<String, UrlAnswer>,
    authored: &str,
) -> Option<PathBuf> {
    if !matches!(rcode_protocol::parse_virtual_target(authored), Ok(None)) {
        return None;
    }
    policy
        .resolve(authored, urls)
        .ok()
        .map(|resolved| match resolved.location {
            Location::Disk(path) => path,
            Location::Virtual(_) => unreachable!("disk path policy returned a virtual location"),
        })
}

impl AuthorizedSet {
    pub(super) fn new(path_policy: PathPolicy) -> Self {
        Self {
            path_policy,
            urls: HashMap::new(),
            targets: Vec::new(),
            by_key: HashMap::new(),
            edit_auths: Vec::new(),
            read_auths: HashMap::new(),
            description: None,
        }
    }

    pub(super) fn lookup(&self, path: &Path) -> Option<&Target> {
        self.by_key
            .get(path)
            .and_then(|index| self.targets.get(*index))
    }

    /// Resolves an authored path to the authorized location of an existing target, if any.
    pub(super) fn existing_location(&self, authored: &str) -> Option<Location> {
        if !matches!(rcode_protocol::parse_virtual_target(authored), Ok(None)) {
            return None;
        }
        let resolved = self.path_policy.resolve(authored, &self.urls).ok()?;
        let target = self.lookup(location_path(&resolved.location))?;
        target
            .exists
            .then(|| Location::Disk(target.resolved_path.clone()))
    }


    fn register_target(
        &mut self,
        requested: PathBuf,
        resolved_path: PathBuf,
        edit_auth: Arc<AuthorizedFile>,
    ) {
        let index = self.targets.len();
        self.targets.push(Target {
            requested: requested.clone(),
            resolved_path: resolved_path.clone(),
            exists: false,
            raw: None,
            edit_auth,
            read_auth: None,
        });
        self.by_key.entry(requested).or_insert(index);
        self.by_key.entry(resolved_path).or_insert(index);
    }

    pub(super) async fn load_pre_authorized(
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        path_policy: PathPolicy,
        path: &str,
        destination: Option<&str>,
        call_id: &str,
        description: Option<&str>,
        authorized: Arc<AuthorizedFile>,
        mixed: Option<(&HashSet<PathBuf>, &mut Vec<(PathBuf, PathBuf)>)>,
    ) -> CoreResult<Self> {
        let mut set = Self::new(path_policy);
        set.description = description.map(str::to_owned);
        let requested = lexical_path(&set.path_policy, &set.urls, path)
            .ok_or_else(|| policy::tool_error("invalid disk edit target"))?;
        set.edit_auths.push(Arc::clone(&authorized));
        set.register_target(requested, authorized.resolved_path.clone(), Arc::clone(&authorized));
        if let Some(destination) = destination {
            let requested = lexical_path(&set.path_policy, &set.urls, destination)
                .ok_or_else(|| policy::tool_error("invalid disk edit destination"))?;
            let resolved = authorized.resolved_destination.clone()
                .ok_or_else(|| policy::tool_error("disk edit destination was not authorized"))?;
            set.register_target(requested, resolved, Arc::clone(&authorized));
        }
        set.check_mixed_targets(0, mixed)?;
        set.load_targets(scope, workspace_policy, call_id, 0).await?;
        Ok(set)
    }

    /// Authorizes every edit-effect target (including both ends of moves) first, then authorizes
    /// reads for existing targets before any file contents are read.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn load_initial(
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        path_policy: PathPolicy,
        call_id: &str,
        description: Option<&str>,
        preview: FileApprovalPreviewSource<'_>,
        inspection: &Inspection,
        mut mixed: Option<(&HashSet<PathBuf>, &mut Vec<(PathBuf, PathBuf)>)>,
    ) -> CoreResult<Self> {
        let mut set = Self::new(path_policy);
        let description = description.map(str::to_string);
        set.description = description.clone();
        let mut moves: Vec<(PathBuf, PathBuf)> = Vec::new();
        let mut move_keys: HashSet<PathBuf> = HashSet::new();
        for intent in &inspection.file_ops {
            if let FileOpIntent::Move { from, to } = intent {
                if from.is_empty() || to.is_empty() {
                    continue;
                }
                let Some(from_lex) = lexical_path(&set.path_policy, &set.urls, from) else {
                    continue;
                };
                let Some(to_lex) = lexical_path(&set.path_policy, &set.urls, to) else {
                    continue;
                };
                if moves
                    .iter()
                    .any(|(existing_from, existing_to)| {
                        existing_from == &from_lex && existing_to == &to_lex
                    })
                {
                    continue;
                }
                move_keys.insert(from_lex.clone());
                move_keys.insert(to_lex.clone());
                moves.push((from_lex, to_lex));
            }
        }

        let mut standalone: Vec<PathBuf> = Vec::new();
        let mut standalone_seen: HashSet<PathBuf> = HashSet::new();
        {
            let mut add_standalone = |raw: &str| {
                if raw.is_empty() {
                    return;
                }
                let Some(lex) = lexical_path(&set.path_policy, &set.urls, raw) else {
                    return;
                };
                if move_keys.contains(&lex) || !standalone_seen.insert(lex.clone()) {
                    return;
                }
                standalone.push(lex);
            };
            for raw in &inspection.paths {
                add_standalone(raw);
            }
            for intent in &inspection.file_ops {
                if let FileOpIntent::Delete { path } = intent {
                    add_standalone(path);
                }
            }
        }

        for (from, to) in moves {
            let authorized = fs::authorize_with_resolved(
                scope,
                workspace_policy,
                FileOperation::Edit,
                &from,
                Some(&to),
                call_id,
                description.as_deref(),
                preview,
                mixed.as_mut().map(|(_, resolved)| &mut **resolved),
            )
            .await?;
            let authorized = Arc::new(authorized);
            set.edit_auths.push(Arc::clone(&authorized));
            let resolved_source = authorized.resolved_path.clone();
            let resolved_destination = authorized.resolved_destination.clone().ok_or_else(|| {
                policy::tool_error(format!(
                    "edit move authorization did not resolve destination '{}'",
                    to.display()
                ))
            })?;
            set.register_target(from, resolved_source, Arc::clone(&authorized));
            set.register_target(to, resolved_destination, Arc::clone(&authorized));
        }

        for path in standalone {
            let authorized = fs::authorize_with_resolved(
                scope,
                workspace_policy,
                FileOperation::Edit,
                &path,
                None,
                call_id,
                description.as_deref(),
                preview,
                mixed.as_mut().map(|(_, resolved)| &mut **resolved),
            )
            .await?;
            let authorized = Arc::new(authorized);
            set.edit_auths.push(Arc::clone(&authorized));
            let resolved = authorized.resolved_path.clone();
            set.register_target(path, resolved, Arc::clone(&authorized));
        }

        set.check_mixed_targets(0, mixed)?;
        let start = 0;
        set.load_targets(scope, workspace_policy, call_id, start)
            .await?;
        Ok(set)
    }

    /// Authorizes newly discovered target paths (for example hashline tag-recovered paths or
    /// staged move destinations), loading contents only after their authorization succeeds.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn authorize_pending(
        &mut self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        pending: Vec<PathBuf>,
        call_id: &str,
        preview: FileApprovalPreviewSource<'_>,
        mut mixed: Option<(&HashSet<PathBuf>, &mut Vec<(PathBuf, PathBuf)>)>,
    ) -> CoreResult<bool> {
        let start = self.targets.len();
        let description = self.description.clone();
        let mut seen: HashSet<PathBuf> = HashSet::new();
        for path in pending {
            if !seen.insert(path.clone()) {
                continue;
            }
            if self.by_key.contains_key(&path) {
                continue;
            }
            let raw = path.to_string_lossy();
            let Some(lex) = lexical_path(&self.path_policy, &self.urls, &raw) else {
                continue;
            };
            if self.by_key.contains_key(&lex) {
                continue;
            }
            let authorized = fs::authorize_with_resolved(
                scope,
                workspace_policy,
                FileOperation::Edit,
                &lex,
                None,
                call_id,
                description.as_deref(),
                preview,
                mixed.as_mut().map(|(_, resolved)| &mut **resolved),
            )
            .await?;
            let authorized = Arc::new(authorized);
            self.edit_auths.push(Arc::clone(&authorized));
            let resolved = authorized.resolved_path.clone();
            self.register_target(lex, resolved, Arc::clone(&authorized));
        }
        if self.targets.len() == start {
            return Ok(false);
        }
        self.check_mixed_targets(start, mixed)?;
        self.load_targets(scope, workspace_policy, call_id, start)
            .await?;
        Ok(true)
    }

    fn check_mixed_targets(
        &self,
        start: usize,
        mixed: Option<(&HashSet<PathBuf>, &mut Vec<(PathBuf, PathBuf)>)>,
    ) -> CoreResult<()> {
        if let Some((failed, resolved)) = mixed {
            for target in &self.targets[start..] {
                resolved.push((target.requested.clone(), target.resolved_path.clone()));
            }
            if self.targets[start..].iter().any(|target| failed.contains(&target.resolved_path)) {
                return Err(policy::tool_error("dependent edit target failed"));
            }
        }
        Ok(())
    }

    async fn load_targets(
        &mut self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        call_id: &str,
        start: usize,
    ) -> CoreResult<()> {
        let description = self.description.clone();
        // Existence metadata is inspected only after the edit effect was authorized.
        for index in start..self.targets.len() {
            let path = self.targets[index].resolved_path.clone();
            let exists = match tokio::fs::metadata(&path).await {
                Ok(_) => true,
                Err(error) if error.kind() == ErrorKind::NotFound => false,
                Err(error) => return Err(policy::io_error("inspect edit target", &path, error)),
            };
            self.targets[index].exists = exists;
        }

        // Authorize every content read before reading any file, and bind each read authorization
        // to the edit authorization it will satisfy. A path or file identity change between the
        // two authorizations rejects the operation before any contents are opened.
        for index in start..self.targets.len() {
            if !self.targets[index].exists {
                continue;
            }
            let requested = self.targets[index].requested.clone();
            let read_auth = if let Some(existing) = self.read_auths.get(&requested) {
                Arc::clone(existing)
            } else {
                let authorized = fs::authorize(
                    scope,
                    workspace_policy,
                    FileOperation::Read,
                    &requested,
                    None,
                    call_id,
                    description.as_deref(),
                    FileApprovalPreviewSource::EditPreimage,
                )
                .await?;
                let authorized = Arc::new(authorized);
                self.read_auths
                    .insert(requested.clone(), Arc::clone(&authorized));
                authorized
            };
            read_auth.revalidate().await?;
            let edit_auth = Arc::clone(&self.targets[index].edit_auth);
            let resolved_path = self.targets[index].resolved_path.clone();
            if read_auth.resolved_path != resolved_path || !edit_auth.same_target(&read_auth) {
                return Err(policy::tool_error(format!(
                    "file path identity is unstable: '{}' changed between edit and read authorization",
                    requested.display()
                )));
            }
            self.targets[index].read_auth = Some(read_auth);
        }

        // Read authorized contents once for all aliases sharing the resolved path, opening each
        // target through its revalidated read authorization handle.
        for index in start..self.targets.len() {
            if !self.targets[index].exists {
                continue;
            }
            let resolved = self.targets[index].resolved_path.clone();
            let cached = self.targets[..index]
                .iter()
                .find(|target| target.resolved_path == resolved && target.exists)
                .and_then(|target| target.raw.clone());
            if let Some(raw) = cached {
                self.targets[index].raw = Some(raw);
                continue;
            }
            let read_auth = self.targets[index].read_auth.clone().ok_or_else(|| {
                policy::tool_error(format!(
                    "edit target '{}' has no validated read authorization",
                    resolved.display()
                ))
            })?;
            let raw = read_auth.read_validated().await?;
            self.targets[index].raw = Some(Arc::new(raw));
        }
        Ok(())
    }

    pub(super) fn missing_staged_targets(&self, staged: &[StagedFile]) -> Vec<PathBuf> {
        let mut missing = Vec::new();
        let mut seen = HashSet::new();
        for file in staged {
            let source = location_path(&file.location);
            if self.lookup(source).is_none() && seen.insert(source.to_path_buf()) {
                missing.push(source.to_path_buf());
            }
            if let Some(move_to) = &file.move_to {
                let destination = location_path(&move_to.location);
                if self.lookup(destination).is_none() && seen.insert(destination.to_path_buf()) {
                    missing.push(destination.to_path_buf());
                }
            }
        }
        missing
    }

    pub(super) async fn revalidate_edit_authorizations(&self) -> CoreResult<()> {
        for authorized in &self.edit_auths {
            authorized.revalidate().await?;
        }
        Ok(())
    }

    pub(super) fn source(&self) -> AuthorizedSource<'_> {
        AuthorizedSource {
            set: self,
            reads: HashMap::new(),
            pending: Vec::new(),
            pending_seen: HashSet::new(),
        }
    }
}

pub(super) struct AuthorizedSource<'a> {
    set: &'a AuthorizedSet,
    reads: HashMap<(PathBuf, String), Arc<FileRead>>,
    pending: Vec<PathBuf>,
    pending_seen: HashSet<PathBuf>,
}

impl AuthorizedSource<'_> {
    fn record_pending(&mut self, path: PathBuf) {
        if self.pending_seen.insert(path.clone()) {
            self.pending.push(path);
        }
    }

    pub(super) fn take_pending(&mut self) -> Vec<PathBuf> {
        std::mem::take(&mut self.pending)
    }
}

impl FileSource for AuthorizedSource<'_> {
    fn policy(&self) -> &PathPolicy {
        &self.set.path_policy
    }

    fn resolve(&mut self, authored: &str, _must_exist: bool) -> EditResult<Resolved> {
        if !matches!(rcode_protocol::parse_virtual_target(authored), Ok(None)) {
            return Err(EditError::apply("invalid disk edit target"));
        }
        let resolved = self.set.path_policy.resolve(authored, &self.set.urls)?;
        let lexical = location_path(&resolved.location);
        if let Some(target) = self.set.lookup(lexical) {
            return Ok(Resolved {
                location: Location::Disk(target.resolved_path.clone()),
                display: resolved.display,
            });
        }
        Ok(resolved)
    }

    fn exists(&mut self, location: &Location) -> bool {
        let path = location_path(location);
        if let Some(target) = self.set.lookup(path) {
            return target.exists;
        }
        self.record_pending(path.to_path_buf());
        false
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
        let path = location_path(&resolved.location).to_path_buf();
        let Some((resolved_path, exists, raw)) = self
            .set
            .lookup(&path)
            .map(|target| (target.resolved_path.clone(), target.exists, target.raw.clone()))
        else {
            self.record_pending(path);
            return Err(EditError::apply(
                "edit target was not authorized for reading",
            ));
        };
        if !exists {
            return Ok(None);
        }
        let Some(raw_bytes) = raw else {
            self.record_pending(path);
            return Err(EditError::apply(
                "edit target contents were not authorized for reading",
            ));
        };
        let cache_key = (resolved_path.clone(), resolved.display.clone());
        if let Some(read) = self.reads.get(&cache_key) {
            return Ok(Some(Arc::clone(read)));
        }
        let raw_str =
            std::str::from_utf8(raw_bytes.as_slice()).map_err(|error| EditError::InvalidUtf8 {
                display: resolved.display.clone(),
                valid_up_to: error.valid_up_to(),
            })?;
        let raw = raw_str.to_owned();
        let is_notebook = notebook::is_notebook_path(&resolved_path);
        let (bom, text) = if is_notebook {
            let editable = notebook::notebook_to_editable_text(&raw, &resolved.display)
                .map_err(|error| EditError::apply(error.to_string()))?;
            ("", normalize_to_lf(&editable).into_owned())
        } else {
            let (bom, body) = strip_bom(&raw);
            (bom, normalize_to_lf(body).into_owned())
        };
        let ending = if is_notebook {
            LineEnding::Lf
        } else {
            detect_line_ending(strip_bom(&raw).1)
        };
        let read = Arc::new(FileRead {
            canonical: Location::Disk(resolved_path.clone()),
            resolved: Resolved {
                location: Location::Disk(resolved_path),
                display: resolved.display.clone(),
            },
            raw,
            bom,
            ending,
            text,
            is_notebook,
        });
        self.reads.insert(cache_key, Arc::clone(&read));
        Ok(Some(read))
    }

    fn clear(&mut self) {
        self.reads.clear();
    }
}
