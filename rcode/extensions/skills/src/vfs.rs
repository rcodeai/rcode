//! Read-only `skill://` virtual file provider (`SKL-API-04`, `PROTO-API-04`).

use crate::config::normalize_lexically;
use crate::errors::{
    limit_error, malformed_path_error, read_only_error, unavailable_error, unknown_route_error,
    LIMIT_REASON,
};
use crate::render::render_index;
use crate::state::{
    admit_direct, caller_identity, item_resources_dir, recheck_metadata_admission, SkillsShared,
};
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
        if metadata.source.source_id == self.shared.source_id {
            let state = self.shared.current().ok_or_else(unavailable_error)?;
            let Some(item) = state.config.item(&metadata.id) else {
                return Err(unavailable_error());
            };
            if item.metadata != metadata {
                return Err(unavailable_error());
            }
        }
        let resources_dir =
            item_resources_dir(&self.shared, &metadata).ok_or_else(unavailable_error)?;
        let state = self.shared.current().ok_or_else(unavailable_error)?;
        let trusted_roots = &state.config.trusted_roots;
        if !resources_dir.is_absolute() || trusted_roots.is_empty() {
            return Err(unavailable_error());
        }
        let Some(trusted_root) = most_specific_root(trusted_roots, &resources_dir) else {
            return Err(unavailable_error());
        };
        let mut target = resources_dir.clone();
        for segment in rel.split('/') {
            target.push(segment);
        }
        let target = normalize_lexically(&target);
        if !target.is_absolute()
            || !target.starts_with(&resources_dir)
            || !target.starts_with(trusted_root)
        {
            return Err(unavailable_error());
        }
        recheck_metadata_admission(&self.shared, scope, &metadata)
            .map_err(map_load_error)?;
        let (generation_after, metadata_after) = self.direct_metadata(scope, raw_id)?;
        if generation_after != generation || metadata_after != metadata {
            return Err(unavailable_error());
        }
        Ok(VirtualFileForwardTarget::Disk {
            path: target,
            within: Some(vec![resources_dir, trusted_root.to_path_buf()]),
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
                if text.chars().count() > snapshot.configured_char_budget {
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
                recheck_metadata_admission(&self.shared, scope, &metadata_after)
                    .map_err(map_load_error)?;
                if let Some(state) = self.shared.current() {
                    if content.text.chars().count() > state.config.max_body_chars {
                        return Err(limit_error());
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
        // Classification only: never consult catalog, config, scope, or filesystem. A valid
        // canonical read route passes preflight; route/read/commit still authorize live.
        if request.intent != FileOperation::Read {
            return FileAction::Deny;
        }
        match parse_route(&request.path) {
            Ok(_) => FileAction::Allow,
            Err(_) => FileAction::Deny,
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
                let (_, metadata) = self.direct_metadata(scope, raw_id)?;
                recheck_metadata_admission(&self.shared, scope, &metadata)
                    .map_err(map_load_error)?;
                Ok(VirtualFileRoute::Local)
            }
            ParsedRoute::Files(raw_id, rel) => Ok(VirtualFileRoute::Forward(
                self.forward_files(scope, raw_id, rel)?,
            )),
        }
    }
}

#[cfg(test)]
mod w07_tests {
    use super::*;
    use crate::activation::SkillsActivationService;
    use rcode_config_contract::{
        ConfigScope, Disclosure, SourcedConfigRead, SourcedConfigReadInput, SourcedConfigReader,
        WorkspaceLeaseFuture, WorkspaceProjectionSource, WorkspaceProjectionSubscription,
        WorkspaceRevisionFuture,
    };
    use rcode_core::{ConfigResolutionContext, ConfigSnapshot, HookOutcome};
    use rcode_protocol::{
        keys as protocol_keys, AgentContextState, AgentId, ContextMode, SessionId, SessionMeta,
        TurnId, TurnState,
    };
    use rcode_skills_contract::{
        hooks as skill_hooks, keys as skill_keys, SkillActivationOrigin, SkillActivationService,
        SkillRegistry, SkillSourceId, SkillSourceRef, SkillTrustGate, SkillTrustState,
    };
    use rcode_workspace_trust_contract::{
        WorkspaceTrustFuture, WorkspaceTrustGate, WorkspaceTrustSnapshot,
        PERMISSION_CONFIG_SHARED_SKILLS,
    };
    use serde_json::{json, Value};
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::RwLock;
    use tokio::sync::watch;

    struct StubProjection {
        cell: RwLock<(u64, Option<Arc<SourcedConfigRead>>)>,
    }

    impl WorkspaceProjectionSource for StubProjection {
        fn read(&self) -> Option<Arc<SourcedConfigRead>> {
            self.cell.read().unwrap().1.clone()
        }

        fn snapshot_read(&self) -> (u64, Option<Arc<SourcedConfigRead>>) {
            self.cell.read().unwrap().clone()
        }

        fn current_revision(&self) -> u64 {
            self.cell.read().unwrap().0
        }

        fn changed(&self) -> WorkspaceRevisionFuture<'_> {
            let revision = self.current_revision();
            Box::pin(async move { revision })
        }

        fn release_lease(&self) {}
    }

    struct StubReader {
        source: Arc<StubProjection>,
    }

    impl SourcedConfigReader for StubReader {
        fn read(&self, _scope: &ConfigScope) -> Option<Arc<SourcedConfigRead>> {
            None
        }

        fn acquire_workspace<'a>(&'a self, _cwd: &'a Path) -> WorkspaceLeaseFuture<'a> {
            Box::pin(async { None })
        }

        fn subscribe_workspace(
            &self,
            _cwd: &Path,
        ) -> Option<WorkspaceProjectionSubscription> {
            Some(WorkspaceProjectionSubscription::from_source(self.source.clone()))
        }
    }

    struct StubTrustGate {
        snapshot: RwLock<WorkspaceTrustSnapshot>,
    }

    impl WorkspaceTrustGate for StubTrustGate {
        fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
            self.snapshot.read().unwrap().clone()
        }

        fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            let snapshot = self.snapshot(w);
            Box::pin(async move { Ok(snapshot) })
        }
    }

    struct AlwaysTrusted;

    impl SkillTrustGate for AlwaysTrusted {
        fn check(&self, _scope: &Scope, _source: &SkillSourceRef) -> CoreResult<SkillTrustState> {
            Ok(SkillTrustState::Trusted)
        }
    }

    struct Fixture {
        root: Scope,
        caller_a: Scope,
        caller_b: Scope,
        ws_a: PathBuf,
        shared: Arc<SkillsShared>,
        projection: Arc<StubProjection>,
        gate: Arc<StubTrustGate>,
        layer: Arc<ConfigSnapshot>,
        initial_read: Arc<SourcedConfigRead>,
        ws_id: SkillId,
        global_id: SkillId,
    }

    fn make_caller(root: &Scope, cwd: &Path, suffix: &str) -> Scope {
        let scope = root.fork();
        let session_id = SessionId::new(format!("session-w07-{suffix}"));
        let agent_id = AgentId::new(format!("agent-w07-{suffix}"));
        scope.set_local(
            &protocol_keys::SESSION_META,
            SessionMeta {
                session_id: session_id.clone(),
                title: None,
                directory: Some(cwd.to_path_buf()),
                created_at_ms: 0,
                tags: Vec::new(),
                metadata: Default::default(),
                extra: serde_json::Map::new(),
            },
        );
        scope.set_local(
            &protocol_keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            },
        );
        scope.set_local(
            &protocol_keys::TURN_STATE,
            TurnState {
                session_id,
                agent_id,
                turn_id: TurnId::new(format!("turn-w07-{suffix}")),
                iteration: 0,
                provider: "test".to_string(),
                model: "test".to_string(),
                started_at_ms: 0,
            },
        );
        scope
    }

    fn make_read(
        cwd: &Path,
        layer: &Arc<ConfigSnapshot>,
        snapshot: &Arc<ConfigSnapshot>,
        trust_generation: u64,
        fallback: bool,
    ) -> Arc<SourcedConfigRead> {
        Arc::new(SourcedConfigRead::from_input(SourcedConfigReadInput {
            scope: ConfigScope::Workspace { canonical_cwd: cwd.to_path_buf() },
            snapshot: Arc::clone(snapshot),
            global_layer: None,
            project_shared: if fallback { None } else { Some(Arc::clone(layer)) },
            project_local: None,
            aggregate_source: Disclosure::Withheld,
            field_sources: Vec::new(),
            trust_generation: Some(trust_generation),
            global_fallback: fallback,
        }))
    }

    fn vf_request(scope: &Scope, path: &str) -> VirtualFileRequest {
        VirtualFileRequest {
            agent: scope
                .get_inherited(&protocol_keys::AGENT_CONTEXT)
                .unwrap()
                .unwrap(),
            turn: scope
                .get_inherited(&protocol_keys::TURN_STATE)
                .unwrap()
                .unwrap(),
            intent: FileOperation::Read,
            path: path.to_string(),
            detail_max_chars: None,
        }
    }

    fn setup() -> Fixture {
        let ws_a = PathBuf::from("/w07-trusted/ws-a");
        let ws_b = PathBuf::from("/w07-trusted/ws-b");
        let global_doc: Value = json!({
            "skills": {
                "trusted_roots": ["/w07-trusted"],
                "items": {
                    "global-skill": {
                        "name": "Global",
                        "description": "Global description",
                        "body": "global-body"
                    }
                }
            }
        });
        let (root, authority) = Scope::new_root_with_config_source(
            global_doc.as_object().unwrap().clone(),
        );
        drop(authority);
        root.register_service::<dyn SkillTrustGate>(Arc::new(AlwaysTrusted))
            .unwrap();

        let gate = Arc::new(StubTrustGate {
            snapshot: RwLock::new(WorkspaceTrustSnapshot {
                generation: 1,
                permission_version: 1,
                permissions: BTreeSet::from([PERMISSION_CONFIG_SHARED_SKILLS.to_string()]),
                revocation_generations: Default::default(),
                revocations_known: true,
            }),
        });
        let trust_service: Arc<dyn WorkspaceTrustGate> = gate.clone();
        root.register_service::<dyn WorkspaceTrustGate>(trust_service)
            .unwrap();

        let layer = ConfigSnapshot::detached(
            json!({
                "skills": {
                    "enabled": false,
                    "trusted_roots": ["/project-override-root"],
                    "items": {
                        "alpha": {
                            "name": "Project Alpha",
                            "description": "Project alpha description",
                            "body": "alpha-body",
                            "resources_dir": "res"
                        }
                    }
                }
            })
            .as_object()
            .unwrap()
            .clone(),
            1,
            0,
        );
        let initial_read = make_read(&ws_a, &layer, &layer, 1, false);
        let projection = Arc::new(StubProjection {
            cell: RwLock::new((1, Some(initial_read.clone()))),
        });
        let reader: Arc<dyn SourcedConfigReader> = Arc::new(StubReader {
            source: projection.clone(),
        });
        root.register_service::<dyn SourcedConfigReader>(reader)
            .unwrap();

        let registry = Arc::new(SkillRegistry::new());
        let (sealed_tx, _) = watch::channel(false);
        let shared = SkillsShared::new(
            Arc::clone(&registry),
            Arc::new(ConfigResolutionContext::new(None)),
            None,
            SkillSourceId::new("config").unwrap(),
            sealed_tx,
        )
        .unwrap();
        *shared.registration.lock().unwrap() =
            Some(registry.register_source(shared.source_id.clone()).unwrap());
        shared
            .reconcile(&root, root.config_store().current())
            .unwrap();

        let caller_a = make_caller(&root, &ws_a, "a");
        let caller_b = make_caller(&root, &ws_b, "b");
        let subscription = WorkspaceProjectionSubscription::from_source(projection.clone());
        shared
            .reconcile_workspace_with_cursor(&caller_a, &ws_a, subscription)
            .unwrap();

        let ws_id = SkillId::new("ws-alpha").unwrap();
        let global_id = SkillId::new("global-skill").unwrap();
        let metadata = registry
            .get_metadata(&caller_a, &ws_id)
            .unwrap()
            .expect("workspace entry visible before revocation")
            .1;
        assert_eq!(metadata.source.workspace.as_ref(), Some(&ws_a));
        assert!(metadata.enabled, "project enabled=false must not override global default_enabled");

        Fixture {
            root,
            caller_a,
            caller_b,
            ws_a,
            shared,
            projection,
            gate,
            layer,
            initial_read,
            ws_id,
            global_id,
        }
    }

    #[tokio::test]
    async fn w07_workspace_routes_forward_and_isolate_callers() {
        let f = setup();
        let provider = SkillVirtualFiles::new(Arc::clone(&f.shared));
        let body_path = "skills/ws-alpha/SKILL.md";
        let files_path = "skills/ws-alpha/files/doc.txt";

        let body = provider
            .read(&f.caller_a, &vf_request(&f.caller_a, body_path))
            .await
            .unwrap()
            .expect("workspace body readable");
        assert_eq!(body.text, "alpha-body");
        assert_eq!(
            provider
                .route(&f.caller_a, &vf_request(&f.caller_a, body_path))
                .await
                .unwrap(),
            VirtualFileRoute::Local
        );

        let forward = provider
            .route(&f.caller_a, &vf_request(&f.caller_a, files_path))
            .await
            .unwrap();
        let VirtualFileRoute::Forward(VirtualFileForwardTarget::Disk { path, within }) = &forward
        else {
            panic!("expected disk forward, got {forward:?}");
        };
        assert_eq!(path, &f.ws_a.join("res/doc.txt"));
        assert_eq!(
            within,
            &Some(vec![
                f.ws_a.join("res"),
                PathBuf::from("/w07-trusted"),
            ]),
            "global trusted_roots must bound project resources; project trusted_roots ignored"
        );

        for path in [body_path, files_path, "skills/ws-alpha/meta.json"] {
            assert!(
                provider
                    .route(&f.caller_b, &vf_request(&f.caller_b, path))
                    .await
                    .is_err(),
                "workspace B must not route workspace A entry {path}"
            );
            assert!(
                provider
                    .read(&f.caller_b, &vf_request(&f.caller_b, path))
                    .await
                    .is_err(),
                "workspace B must not read workspace A entry {path}"
            );
        }
        let catalog_b = f.shared.registry.catalog(&f.caller_b, None).unwrap();
        assert!(catalog_b.entries.iter().any(|entry| entry.id == f.global_id));
        assert!(catalog_b.entries.iter().all(|entry| entry.id != f.ws_id));
        assert!(catalog_b.omitted.iter().all(|o| o.id.as_ref() != Some(&f.ws_id)));
    }

    #[tokio::test]
    async fn w07_dropped_hint_fallback_and_revocation_fail_closed_while_global_stays_live() {
        let f = setup();
        let provider = SkillVirtualFiles::new(Arc::clone(&f.shared));
        let activation = SkillsActivationService::new(Arc::clone(&f.shared));
        let ws_id = f.ws_id.clone();
        let meta_path = "skills/ws-alpha/meta.json";
        let body_path = "skills/ws-alpha/SKILL.md";
        let files_path = "skills/ws-alpha/files/doc.txt";

        // Drop read to None at a bumped revision with NO hint and NO reconcile.
        *f.projection.cell.write().unwrap() = (2, None);
        for path in [meta_path, body_path, files_path] {
            assert!(provider.route(&f.caller_a, &vf_request(&f.caller_a, path)).await.is_err());
            assert!(provider.read(&f.caller_a, &vf_request(&f.caller_a, path)).await.is_err());
        }
        assert!(f.shared.registry.get_metadata(&f.caller_a, &ws_id).unwrap().is_none());
        let catalog = f.shared.registry.catalog(&f.caller_a, None).unwrap();
        assert!(catalog.entries.iter().any(|entry| entry.id == f.global_id));
        assert!(catalog.entries.iter().all(|entry| entry.id != ws_id));
        assert!(catalog.omitted.iter().all(|o| o.id.as_ref() != Some(&ws_id)));
        assert!(
            activation
                .activate(&f.caller_a, &ws_id, SkillActivationOrigin::ExplicitUser)
                .await
                .is_err()
        );
        let global_body = provider
            .read(
                &f.caller_a,
                &vf_request(&f.caller_a, "skills/global-skill/SKILL.md"),
            )
            .await
            .unwrap()
            .expect("global skill stays readable during project fallback");
        assert_eq!(global_body.text, "global-body");

        // Global-only fallback read with changed trust generation also fails without hints.
        let fallback_doc = ConfigSnapshot::detached(serde_json::Map::new(), 2, 0);
        let fallback_read = make_read(&f.ws_a, &f.layer, &fallback_doc, 2, true);
        *f.projection.cell.write().unwrap() = (3, Some(fallback_read));
        assert!(provider.route(&f.caller_a, &vf_request(&f.caller_a, files_path)).await.is_err());
        assert!(provider.read(&f.caller_a, &vf_request(&f.caller_a, body_path)).await.is_err());

        // Same pinned read returns, but live trust grant loss denies immediately.
        *f.projection.cell.write().unwrap() = (1, Some(f.initial_read.clone()));
        {
            let mut snap = f.gate.snapshot.write().unwrap();
            snap.permissions.clear();
        }
        assert!(provider.route(&f.caller_a, &vf_request(&f.caller_a, files_path)).await.is_err());
        assert!(provider.read(&f.caller_a, &vf_request(&f.caller_a, body_path)).await.is_err());
        assert!(f.shared.registry.get_metadata(&f.caller_a, &ws_id).unwrap().is_none());

        // Restore grant: original pin is live again and activation succeeds.
        f.gate
            .snapshot
            .write()
            .unwrap()
            .permissions
            .insert(PERMISSION_CONFIG_SHARED_SKILLS.to_string());
        assert!(provider.route(&f.caller_a, &vf_request(&f.caller_a, files_path)).await.is_ok());
        activation
            .activate(&f.caller_a, &ws_id, SkillActivationOrigin::ExplicitUser)
            .await
            .expect("restored workspace grant activates");
    }

    #[tokio::test]
    async fn w07_activation_post_hook_recheck_rejects_mid_hook_projection_drop() {
        let f = setup();
        let activation = SkillsActivationService::new(Arc::clone(&f.shared));
        let projection = Arc::clone(&f.projection);
        let hits = Arc::new(AtomicUsize::new(0));
        let hook_hits = Arc::clone(&hits);
        f.root
            .hooks()
            .register(&skill_hooks::SKILLS_BEFORE_ACTIVATE, 0, move |_scope, _payload| {
                let projection = Arc::clone(&projection);
                let count = hook_hits.fetch_add(1, Ordering::SeqCst);
                if count == 0 {
                    *projection.cell.write().unwrap() = (2, None);
                }
                Box::pin(async move { Ok(HookOutcome::Continue) })
            })
            .unwrap();

        assert!(
            activation
                .activate(&f.caller_a, &f.ws_id, SkillActivationOrigin::ExplicitUser)
                .await
                .is_err(),
            "projection drop during before_activate must deny activation"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(f
            .caller_a
            .get_local(&skill_keys::SKILLS_ACTIVATIONS)
            .unwrap()
            .is_none());

        // Restoring the pinned pair permits explicit activation (hook only drops once).
        *f.projection.cell.write().unwrap() = (1, Some(f.initial_read.clone()));
        activation
            .activate(&f.caller_a, &f.ws_id, SkillActivationOrigin::ExplicitUser)
            .await
            .expect("activation succeeds once pinned projection is live again");
        assert!(f
            .caller_a
            .get_local(&skill_keys::SKILLS_ACTIVATIONS)
            .unwrap()
            .is_some());
    }
}
