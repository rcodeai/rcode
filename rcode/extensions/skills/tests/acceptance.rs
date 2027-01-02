//! Acceptance coverage for `SKL-ACC-01..08` using standalone root scopes.

use rcode_core::{
    ConfigSourceAuthority, CoreError, Extension, QuiescePhase, Scope,
};
use rcode_protocol::{
    keys as protocol_keys, AgentContextState, AgentId, ContextMode, DataRoot, FileAction,
    FileOperation, SessionId, SessionMeta, TurnId, TurnState, VirtualFileChange, VirtualFileCommit,
    VirtualFileExpected, VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest,
    VirtualFileRoute,
};
use rcode_skills::{create_extension, SkillsExtension};
use rcode_skills_contract::{
    hooks as skill_hooks, keys as skill_keys, topics, SkillActivationOrigin, SkillActivationService,
    SkillContent, SkillContentProvider, SkillFuture, SkillId, SkillMetadata, SkillOmissionReason,
    SkillRegistry, SkillResourceKind, SkillScopePolicy, SkillSourceId, SkillSourceKind,
    SkillSourceRef, SkillTrustGate, SkillTrustState, SkillVersion, SkillVisibility,
};
use rcode_system_prompt_contract::{
    PromptContext, PromptPlacement, SystemPromptRegistry,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

struct Harness {
    scope: Scope,
    authority: ConfigSourceAuthority,
    extension: Arc<dyn Extension>,
    home: Option<PathBuf>,
    data_root: Option<PathBuf>,
    _home_dir: Option<TempDir>,
    _root_dir: Option<TempDir>,
}

async fn harness(initial: Value, with_home: bool, with_data_root: bool) -> Harness {
    let home_dir = with_home.then(|| TempDir::new().expect("home tempdir"));
    let root_dir = with_data_root.then(|| TempDir::new().expect("data root tempdir"));
    let home = home_dir.as_ref().map(|dir| dir.path().to_path_buf());
    let data_root = root_dir.as_ref().map(|dir| dir.path().to_path_buf());
    let document = initial
        .as_object()
        .expect("initial config object")
        .clone();
    let (scope, authority) = Scope::new_root_with_config_source(document);
    if let Some(path) = data_root.as_ref() {
        scope
            .register_service::<DataRoot>(Arc::new(DataRoot::new(path.clone()).expect("data root")))
            .expect("register data root");
    }
    let extension: Arc<dyn Extension> = Arc::new(SkillsExtension::with_home(home.clone()));
    extension.init(&scope).await.expect("init skills");
    extension.post_init(&scope).await.expect("post_init skills");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    Harness {
        scope,
        authority,
        extension,
        home,
        data_root,
        _home_dir: home_dir,
        _root_dir: root_dir,
    }
}

impl Harness {
    async fn reload_skills(&self, skills: Value) -> Result<(), CoreError> {
        let mut document = self.scope.config().document().clone();
        if skills.is_null() {
            document.remove("skills");
        } else {
            document.insert("skills".to_string(), skills);
        }
        self.authority
            .propose_reload(&self.scope, document)
            .await
            .map(|_| ())
    }
}

struct Caller {
    session_id: SessionId,
    session_meta: SessionMeta,
    agent: AgentContextState,
    turn: TurnState,
}

fn install_caller(scope: &Scope) -> Caller {
    let session_id = SessionId::new("session-1");
    let agent_id = AgentId::new("agent-1");
    let session_meta = SessionMeta {
        session_id: session_id.clone(),
        title: None,
        directory: None,
        created_at_ms: 0,
        tags: Vec::new(),
        metadata: Default::default(),
        extra: serde_json::Map::new(),
    };
    let agent = AgentContextState {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        parent_agent_id: None,
        depth: 0,
        context_mode: ContextMode::Isolated,
        allowed_tools: None,
        role: None,
    };
    let turn = TurnState {
        session_id: session_id.clone(),
        agent_id,
        turn_id: TurnId::new("turn-1"),
        iteration: 0,
        provider: "test".to_string(),
        model: "test".to_string(),
        started_at_ms: 0,
    };
    scope.set_local(&protocol_keys::SESSION_META, session_meta.clone());
    scope.set_local(&protocol_keys::AGENT_CONTEXT, agent.clone());
    scope.set_local(&protocol_keys::TURN_STATE, turn.clone());
    Caller {
        session_id,
        session_meta,
        agent,
        turn,
    }
}

fn vfs(scope: &Scope) -> Arc<dyn VirtualFileProvider> {
    scope
        .require_service::<VirtualFileRegistry>()
        .expect("virtual registry")
        .get("skill")
        .expect("skill provider")
        .provider()
        .clone()
}

fn request(caller: &Caller, path: &str, intent: FileOperation) -> VirtualFileRequest {
    VirtualFileRequest {
        agent: caller.agent.clone(),
        turn: caller.turn.clone(),
        intent,
        path: path.to_string(),
        detail_max_chars: None,
    }
}

fn skill_usage(scope: &Scope, caller: &Caller) -> Option<String> {
    let registry = scope
        .require_service::<SystemPromptRegistry>()
        .expect("prompt registry");
    let pinned = scope.config();
    let ctx = PromptContext {
        scope,
        session_id: Some(&caller.session_id),
        session_meta: Some(&caller.session_meta),
        agent: Some(&caller.agent),
        turn: Some(&caller.turn),
        primary_model: None,
        active_model: None,
        workspace_policy: None,
        pinned_config: &pinned,
        iteration: 0,
    };
    let sections = registry
        .collect(&ctx, PromptPlacement::StaticPrefix)
        .expect("collect prompt");
    sections
        .into_iter()
        .find(|section| section.id == "skills.usage")
        .map(|section| section.content)
}

const EXPECTED_USAGE_HINT: &str = "Read skill://index to find skills. Before use, read the entire skill://skills/<id>/SKILL.md, continuing if truncated. Resolve resources under skill://skills/<id>/files/<rel>. Reads do not activate skills or grant permissions.";

fn assert_fixed_hint(usage: Option<String>) -> String {
    let usage = usage.expect("SkillUsage hint when skills.enabled is true");
    assert_eq!(usage, EXPECTED_USAGE_HINT);
    assert!(usage.contains("skill://index"));
    assert!(usage.contains("skill://skills/<id>/SKILL.md"));
    assert!(usage.contains("skill://skills/<id>/files/<rel>"));
    assert!(!usage.contains("Omitted"));
    assert!(!usage.contains("omitted"));
    assert!(!usage.contains("BudgetExceeded"));
    usage
}

fn external_error(error: CoreError) -> String {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "skills");
            let lines: Vec<&str> = message.split('\n').collect();
            assert_eq!(lines.len(), 2, "diagnostic must have exactly two lines");
            message
        }
        other => panic!("expected skills external error, got {other:?}"),
    }
}

fn assert_unavailable(error: CoreError) {
    assert_eq!(
        external_error(error),
        "skill resource is unavailable\nCheck skill://index for trusted, enabled, in-scope skills; ensure ambiguous IDs, resources_dir, and trusted_roots rules are resolved."
    );
}

fn assert_malformed(error: CoreError) {
    assert_eq!(
        external_error(error),
        "skill virtual file path is invalid or escapes containment\nUse a lowercase skill id and relative slash-separated segments without .., backslashes, percent escapes, or control characters."
    );
}

fn assert_read_only(error: CoreError) {
    assert_eq!(
        external_error(error),
        "skill virtual file routes are read-only\nUse Read with skill://index or skill://skills/<id>/...; writes, edits, deletes, and moves are not supported."
    );
}

fn assert_limit(error: CoreError) {
    assert_eq!(
        external_error(error),
        "skill content exceeds configured size limit\nIncrease skills.max_body_chars or skills.max_description_chars, or reduce the content size."
    );
}

fn invalid_reason(error: CoreError) -> rcode_core::ConfigDiagnostic {
    match error {
        CoreError::ConfigReloadRejected { reason } => reason,
        other => panic!("expected ConfigReloadRejected, got {other:?}"),
    }
}

#[tokio::test]
async fn startup_empty_catalog_factory_and_fixed_prompt() {
    let factory = create_extension().expect("create_extension");
    assert_eq!(factory.name(), "skills");

    let h = harness(json!({}), true, false).await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    let index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("read index")
        .expect("index exists");
    assert_eq!(index.text, "{\"items\":[],\"omitted\":[]}");
    assert!(index.version.0.starts_with("skill-"));
    assert!(index.version.0.contains("-config-"));
    assert!(index.feedback.is_none());

    let usage = assert_fixed_hint(skill_usage(&h.scope, &caller));
    assert!(!usage.contains("Available skills:"));

    let missing = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/meta.json", FileOperation::Read),
        )
        .await
        .expect_err("missing metadata must fail");
    assert_unavailable(missing);

    let prompt_registry = h
        .scope
        .require_service::<SystemPromptRegistry>()
        .expect("prompt registry");
    assert_eq!(prompt_registry.provider_ids(), vec!["skills.usage"]);
}

#[tokio::test]
async fn skill_usage_hint_omitted_before_initial_admission() {
    let (scope, _authority) = Scope::new_root_with_config_source(serde_json::Map::new());
    let extension: Arc<dyn Extension> = Arc::new(SkillsExtension::with_home(None));
    extension.init(&scope).await.expect("init skills");
    let caller = install_caller(&scope);
    assert!(skill_usage(&scope, &caller).is_none());
}

#[tokio::test]
async fn config_validation_accepts_inline_skill_and_resolves_paths() {
    let h = harness(
        json!({
            "skills": {
                "max_description_chars": "4.096k",
                "max_body_chars": "131.072k",
                "trusted_roots": ["~", "trusted"],
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "First \"quoted\" skill",
                        "body": "# Alpha\n\nRead this body lazily.\n",
                        "resources_dir": "~/alpha-resources",
                        "when_to_use": "When testing config.",
                        "tags": ["test", "inline"],
                        "allowed_tools": ["read_file"],
                        "metadata": {"owner": "fixture"},
                        "visibility": "listed"
                    },
                    "beta": {
                        "name": "Beta",
                        "description": "Relative DataRoot skill",
                        "body": "Beta body",
                        "resources_dir": "trusted/beta-resources",
                        "enabled": true
                    }
                }
            }
        }),
        true,
        true,
    )
    .await;
    let home = h.home.clone().expect("home");
    let root = h.data_root.clone().expect("data root");
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    let index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("read index")
        .expect("index");
    let parsed: Value = serde_json::from_str(&index.text).expect("index json");
    let items = parsed["items"].as_array().expect("items array");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["id"], "alpha");
    assert_eq!(items[0]["description"], "First \"quoted\" skill");
    assert_eq!(items[0]["has_resources"], true);
    assert_eq!(items[1]["id"], "beta");

    let meta = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/meta.json", FileOperation::Read),
        )
        .await
        .expect("meta")
        .expect("meta exists");
    let meta_json: Value = serde_json::from_str(&meta.text).expect("meta json");
    assert_eq!(meta_json["id"], "alpha");
    assert_eq!(meta_json["has_resources"], true);
    assert_eq!(meta_json["version"], items[0]["version"]);
    let home_text = home.to_string_lossy().into_owned();
    assert!(!meta.text.contains(&home_text));

    let body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body exists");
    assert_eq!(body.text, "# Alpha\n\nRead this body lazily.\n");
    assert_eq!(body.version, meta.version);

    let route = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect("alpha route");
    match route {
        VirtualFileRoute::Forward(rcode_protocol::VirtualFileForwardTarget::Disk { path, within }) => {
            let resources = home.join("alpha-resources");
            assert_eq!(path, resources.join("doc.txt"));
            assert_eq!(within, Some(vec![resources, home.clone()]));
        }
        other => panic!("expected disk forward, got {other:?}"),
    }

    let route = provider
        .route(
            &h.scope,
            &request(&caller, "skills/beta/files/nested/doc.md", FileOperation::Read),
        )
        .await
        .expect("beta route");
    match route {
        VirtualFileRoute::Forward(rcode_protocol::VirtualFileForwardTarget::Disk { path, within }) => {
            let resources = root.join("trusted").join("beta-resources");
            assert_eq!(path, resources.join("nested").join("doc.md"));
            assert_eq!(
                within,
                Some(vec![resources, root.join("trusted")])
            );
        }
        other => panic!("expected disk forward, got {other:?}"),
    }

    assert_eq!(
        provider
            .default_action(&request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read))
            .await,
        FileAction::Allow
    );
    assert_eq!(
        provider
            .default_action(&request(&caller, "skills/alpha/files/doc.txt", FileOperation::Write))
            .await,
        FileAction::Deny
    );

    let usage = assert_fixed_hint(skill_usage(&h.scope, &caller));
    assert!(!usage.contains("alpha"));
    assert!(!usage.contains("beta"));
    assert!(!usage.contains("First \"quoted\" skill"));
    assert!(!usage.contains("Read this body lazily."));
}

struct ExtensionProvider;

impl SkillContentProvider for ExtensionProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, rcode_core::CoreResult<Option<SkillContent>>> {
        Box::pin(async move {
            let (text, media_type) = match resource {
                SkillResourceKind::Meta => (
                    format!(
                        "{{\"id\":\"{}\",\"source_id\":\"{}\"}}",
                        entry.id.as_str(),
                        entry.source.source_id.as_str()
                    ),
                    "application/json",
                ),
                SkillResourceKind::Body => (
                    "# Extension body\n\nServed lazily by the independent extension.\n".to_string(),
                    "text/markdown",
                ),
            };
            Ok(Some(SkillContent {
                text,
                version: entry.version.clone(),
                media_type,
            }))
        })
    }
}

fn extension_metadata(
    id: &str,
    source_id: &str,
    trusted_origin: bool,
    enabled: bool,
    has_resources: bool,
) -> SkillMetadata {
    SkillMetadata {
        id: SkillId::new(id).expect("skill id"),
        source: SkillSourceRef {
            source_id: SkillSourceId::new(source_id).expect("source id"),
            kind: SkillSourceKind::Extension,
            trusted_origin,
            origin_label: Some("test extension".to_string()),
            workspace: None,
        },
        version: SkillVersion::new("ext-v1").expect("version"),
        name: "Extension Skill".to_string(),
        description: "Independent extension skill".to_string(),
        tags: Vec::new(),
        when_to_use: None,
        allowed_tools: None,
        metadata: Default::default(),
        has_resources,
        enabled,
        visibility: SkillVisibility::Listed,
    }
}

#[tokio::test]
async fn default_action_is_canonical_and_reads_enforce_live_authorization() {
    let h = harness(
        json!({
            "skills": {
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Enabled config skill",
                        "body": "Alpha body"
                    },
                    "dupe": {
                        "name": "Dupe",
                        "description": "Ambiguous id",
                        "body": "Config dupe body"
                    },
                    "disabled": {
                        "name": "Disabled",
                        "description": "Disabled config skill",
                        "body": "Disabled body",
                        "enabled": false
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);
    let registry = h
        .scope
        .require_service::<SkillRegistry>()
        .expect("skill registry");
    let extension_registration = registry
        .register_source(SkillSourceId::new("extension").expect("source id"))
        .expect("register extension source");
    registry
        .replace_source(
            &extension_registration,
            1,
            vec![
                extension_metadata("extbody", "extension", true, true, true),
                extension_metadata("dupe", "extension", true, true, false),
            ],
            4096,
            Arc::new(ExtensionProvider),
        )
        .expect("publish extension source");
    let untrusted_registration = registry
        .register_source(SkillSourceId::new("untrustedext").expect("source id"))
        .expect("register untrusted source");
    registry
        .replace_source(
            &untrusted_registration,
            1,
            vec![extension_metadata(
                "untrustedext",
                "untrustedext",
                false,
                true,
                false,
            )],
            4096,
            Arc::new(ExtensionProvider),
        )
        .expect("publish untrusted source");

    // default_action classifies only canonical read route syntax and intent. Configured,
    // extension-owned, unknown, disabled, ambiguous, and untrusted skill paths all pass
    // preflight without consulting catalog, config, or scope.
    for path in [
        "index",
        "skills/alpha/meta.json",
        "skills/alpha/SKILL.md",
        "skills/alpha/files/doc.txt",
        "skills/disabled/SKILL.md",
        "skills/disabled/files/doc.txt",
        "skills/missing/meta.json",
        "skills/missing/SKILL.md",
        "skills/ghost/files/doc.txt",
        "skills/extbody/meta.json",
        "skills/extbody/SKILL.md",
        "skills/extbody/files/doc.txt",
        "skills/dupe/SKILL.md",
        "skills/untrustedext/SKILL.md",
    ] {
        assert_eq!(
            provider
                .default_action(&request(&caller, path, FileOperation::Read))
                .await,
            FileAction::Allow,
            "valid read path {path} should preflight Allow"
        );
    }

    for (path, intent) in [
        ("index", FileOperation::Write),
        ("index", FileOperation::Edit),
        ("skills/alpha/SKILL.md", FileOperation::Write),
        ("skills/alpha/SKILL.md", FileOperation::Edit),
        ("skills/alpha/files/doc.txt", FileOperation::Write),
        ("skills/missing/meta.json", FileOperation::Edit),
    ] {
        assert_eq!(
            provider
                .default_action(&request(&caller, path, intent))
                .await,
            FileAction::Deny,
            "mutation {intent:?} on {path} must Deny"
        );
    }

    for malformed in [
        "",
        "unknown/route",
        "skills",
        "skills/",
        "skills/alpha",
        "skills//meta.json",
        "skills/Alpha/meta.json",
        "skills/alpha/other.json",
        "skills/alpha/meta.json/extra",
        "skills/alpha/files",
        "skills/alpha/files/",
        "skills/alpha/files//b",
        "skills/alpha/files/../secret",
        "skills/alpha/files/a/./b",
        "skills/alpha/files/a/../b",
        "skills/alpha/files/a\\\\b",
        "skills/alpha/files/a%2Fb",
    ] {
        assert_eq!(
            provider
                .default_action(&request(&caller, malformed, FileOperation::Read))
                .await,
            FileAction::Deny,
            "malformed path {malformed:?} must Deny"
        );
    }

    // A trusted independent extension skill body and metadata are readable by default.
    let extension_route = provider
        .route(
            &h.scope,
            &request(&caller, "skills/extbody/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("extension body route");
    assert_eq!(extension_route, VirtualFileRoute::Local);
    let extension_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/extbody/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("extension body read")
        .expect("extension body exists");
    assert_eq!(
        extension_body.text,
        "# Extension body\n\nServed lazily by the independent extension.\n"
    );
    assert!(extension_body.version.0.contains("-extension-"));
    let extension_meta = provider
        .read(
            &h.scope,
            &request(&caller, "skills/extbody/meta.json", FileOperation::Read),
        )
        .await
        .expect("extension meta read")
        .expect("extension meta exists");
    assert!(extension_meta.text.contains("\"id\":\"extbody\""));
    assert!(extension_meta.text.contains("\"source_id\":\"extension\""));

    // Auxiliary resource forwarding remains config-only even for a trusted extension source.
    let extension_files = provider
        .route(
            &h.scope,
            &request(&caller, "skills/extbody/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect_err("extension-owned resources must not forward");
    assert_unavailable(extension_files);

    // Unknown, disabled, ambiguous, and untrusted entries fail closed in route/read/commit
    // even though default_action allowed their valid read route.
    for path in [
        "skills/missing/meta.json",
        "skills/missing/SKILL.md",
        "skills/disabled/meta.json",
        "skills/disabled/SKILL.md",
        "skills/disabled/files/doc.txt",
        "skills/dupe/meta.json",
        "skills/dupe/SKILL.md",
        "skills/untrustedext/meta.json",
        "skills/untrustedext/SKILL.md",
    ] {
        let route_error = provider
            .route(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("route must fail closed");
        assert_unavailable(route_error);
        let read_error = provider
            .read(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("read must fail closed");
        assert_unavailable(read_error);
    }
    let commit_error = provider
        .commit(
            &h.scope,
            &request(&caller, "skills/disabled/SKILL.md", FileOperation::Write),
            VirtualFileCommit {
                expected: VirtualFileExpected::Missing,
                change: VirtualFileChange::Put {
                    text: "blocked".to_string(),
                },
            },
        )
        .await
        .expect_err("commit must reject mutations");
    assert_read_only(commit_error);

    // Live scope policy denial blocks configured and extension-owned reads after Allow.
    let mut denied = BTreeSet::new();
    denied.insert(SkillId::new("alpha").expect("id"));
    denied.insert(SkillId::new("extbody").expect("id"));
    h.scope.set_local(
        &skill_keys::SKILLS_SCOPE_POLICY,
        SkillScopePolicy {
            allowed_ids: None,
            denied_ids: denied,
            allow_hidden_activation: false,
        },
    );
    for path in [
        "skills/alpha/meta.json",
        "skills/alpha/SKILL.md",
        "skills/extbody/meta.json",
        "skills/extbody/SKILL.md",
    ] {
        assert_eq!(
            provider
                .default_action(&request(&caller, path, FileOperation::Read))
                .await,
            FileAction::Allow
        );
        let route_error = provider
            .route(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("scope-denied route must fail");
        assert_unavailable(route_error);
        let read_error = provider
            .read(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("scope-denied read must fail");
        assert_unavailable(read_error);
    }
}

#[tokio::test]
async fn live_trust_gate_blocks_route_read_after_default_allow() {
    let h = harness(
        json!({
            "skills": {
                "trusted_roots": ["trusted"],
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Trust gated skill",
                        "body": "Alpha body",
                        "resources_dir": "trusted/alpha"
                    }
                }
            }
        }),
        false,
        true,
    )
    .await;
    h.scope
        .register_service::<dyn SkillTrustGate>(Arc::new(DenyTrustGate))
        .expect("register trust gate");
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    for path in [
        "index",
        "skills/alpha/meta.json",
        "skills/alpha/SKILL.md",
        "skills/alpha/files/doc.txt",
    ] {
        assert_eq!(
            provider
                .default_action(&request(&caller, path, FileOperation::Read))
                .await,
            FileAction::Allow
        );
    }
    for path in [
        "skills/alpha/meta.json",
        "skills/alpha/SKILL.md",
        "skills/alpha/files/doc.txt",
    ] {
        let route_error = provider
            .route(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("untrusted route must fail");
        assert_unavailable(route_error);
        let read_error = provider
            .read(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("untrusted read must fail");
        assert_unavailable(read_error);
    }
    let commit_error = provider
        .commit(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Write),
            VirtualFileCommit {
                expected: VirtualFileExpected::Missing,
                change: VirtualFileChange::Put {
                    text: "blocked".to_string(),
                },
            },
        )
        .await
        .expect_err("commit must reject mutations");
    assert_read_only(commit_error);
}

#[tokio::test]
async fn config_validation_rejects_invalid_reload_and_preserves_generation() {
    let h = harness(
        json!({
            "skills": {
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Stable",
                        "body": "Original body"
                    }
                }
            }
        }),
        false,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);
    let before = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index exists");
    let before_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body exists");

    let legacy = invalid_reason(
        h.reload_skills(json!({
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Changed",
                    "body": "Changed body",
                    "source": "legacy"
                }
            }
        }))
        .await
        .expect_err("legacy source must reject"),
    );
    assert_eq!(legacy.owner(), "skills");
    assert_eq!(legacy.code(), "unknown_field");

    let bad_id = invalid_reason(
        h.reload_skills(json!({
            "items": {
                "Bad Id": {
                    "name": "Bad",
                    "description": "Bad id",
                    "body": "Bad body"
                }
            }
        }))
        .await
        .expect_err("invalid id must reject"),
    );
    assert_eq!(bad_id.code(), "invalid_id");

    let duplicate_tags = invalid_reason(
        h.reload_skills(json!({
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Dup",
                    "body": "Body",
                    "tags": ["a", "a"]
                }
            }
        }))
        .await
        .expect_err("duplicate tags must reject"),
    );
    assert_eq!(duplicate_tags.code(), "duplicate_tag");

    let oversized = invalid_reason(
        h.reload_skills(json!({
            "max_body_chars": 256,
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Big",
                    "body": "x".repeat(257)
                }
            }
        }))
        .await
        .expect_err("oversized body must reject"),
    );
    assert_eq!(oversized.code(), "body_too_large");

    let bad_unit = invalid_reason(
        h.reload_skills(json!({
            "max_description_chars": "12XB",
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Unit",
                    "body": "Body"
                }
            }
        }))
        .await
        .expect_err("invalid unit must reject"),
    );
    assert_eq!(bad_unit.code(), "unsupported_unit");

    // SKL-ACC-02: legacy names and byte units are not aliases for character counts.
    for candidate in [
        json!({"max_description_bytes": 4096}),
        json!({"max_body_bytes": 131072}),
        json!({"max_description_chars": "4KiB"}),
        json!({"max_body_chars": "256B"}),
    ] {
        assert!(h.reload_skills(candidate).await.is_err());
    }

    let missing_home = invalid_reason(
        h.reload_skills(json!({
            "trusted_roots": ["~/approved"],
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Home",
                    "body": "Body"
                }
            }
        }))
        .await
        .expect_err("missing home must reject"),
    );
    assert_eq!(missing_home.code(), "missing_home");

    let missing_root = invalid_reason(
        h.reload_skills(json!({
            "trusted_roots": ["relative/root"],
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Root",
                    "body": "Body"
                }
            }
        }))
        .await
        .expect_err("relative path without DataRoot must reject"),
    );
    assert_eq!(missing_root.code(), "data_root_missing");

    let control_chars = invalid_reason(
        h.reload_skills(json!({
            "items": {
                "alpha": {
                    "name": "Alpha\u{0007}",
                    "description": "Control",
                    "body": "Body"
                }
            }
        }))
        .await
        .expect_err("control chars must reject"),
    );
    assert_eq!(control_chars.code(), "invalid_text");

    let after = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index exists");
    let after_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body exists");
    assert_eq!(after.text, before.text);
    assert_eq!(after.version, before.version);
    assert_eq!(after_body.text, before_body.text);
    assert_eq!(after_body.version, before_body.version);
}

#[tokio::test]
async fn inline_body_budget_counts_unicode_scalars() {
    let h = harness(json!({}), false, false).await;
    // SKL-ACC-02: exact scalar boundary, independent of UTF-8 byte length.
    let boundary = json!({
        "max_body_chars": 256,
        "items": {"alpha": {"name": "Alpha", "description": "Unicode", "body": "🦀".repeat(256)}}
    });
    h.reload_skills(boundary).await.expect("256 scalar values fit");
    let too_many = json!({
        "max_body_chars": 256,
        "items": {"alpha": {"name": "Alpha", "description": "Unicode", "body": "🦀".repeat(257)}}
    });
    assert!(h.reload_skills(too_many).await.is_err());

}

#[tokio::test]
async fn vfs_containment_and_read_only_diagnostics() {
    let root = TempDir::new().expect("root");
    let h = harness_with_root(
        json!({
            "skills": {
                "trusted_roots": ["trusted"],
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "With resources",
                        "body": "Alpha body",
                        "resources_dir": "trusted/alpha"
                    },
                    "beta": {
                        "name": "Beta",
                        "description": "No resources",
                        "body": "Beta body"
                    }
                }
            }
        }),
        root,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    let valid = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/a/b.txt", FileOperation::Read),
        )
        .await
        .expect("valid forward route");
    assert!(matches!(valid, VirtualFileRoute::Forward(_)));

    for malformed in [
        "skills/alpha/files/../secret",
        "skills/alpha/files/a/../b",
        "skills/alpha/files/a/./b",
        "skills/alpha/files/a\\b",
        "skills/alpha/files/a%2Fb",
        "skills/alpha/files//b",
        "skills/alpha/files/",
        "skills/Alpha/meta.json",
        "skills/alpha/files",
    ] {
        let error = provider
            .route(&h.scope, &request(&caller, malformed, FileOperation::Read))
            .await
            .expect_err("malformed path must reject");
        assert_malformed(error);
    }

    let unknown = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/other.json", FileOperation::Read),
        )
        .await
        .expect_err("unknown route must reject");
    assert_eq!(
        external_error(unknown),
        "skill virtual file route is not supported\nUse skill://index, skill://skills/<id>/meta.json, skill://skills/<id>/SKILL.md, or skill://skills/<id>/files/<rel>."
    );

    let no_resources = provider
        .route(
            &h.scope,
            &request(&caller, "skills/beta/files/a.txt", FileOperation::Read),
        )
        .await
        .expect_err("missing resources_dir must fail");
    assert_unavailable(no_resources);

    let direct = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/files/a.txt", FileOperation::Read),
        )
        .await
        .expect_err("direct read must fail closed");
    assert_unavailable(direct);

    let write = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Write),
        )
        .await
        .expect_err("writes must reject");
    assert_read_only(write);

    let commit = provider
        .commit(
            &h.scope,
            &request(&caller, "index", FileOperation::Write),
            VirtualFileCommit {
                expected: VirtualFileExpected::Missing,
                change: VirtualFileChange::Put {
                    text: "new".to_string(),
                },
            },
        )
        .await
        .expect_err("commit must reject");
    assert_read_only(commit);

    let wrong_caller = VirtualFileRequest {
        agent: AgentContextState {
            agent_id: AgentId::new("other-agent"),
            ..caller.agent.clone()
        },
        turn: caller.turn.clone(),
        intent: FileOperation::Read,
        path: "index".to_string(),
        detail_max_chars: None,
    };
    let mismatch = provider
        .read(&h.scope, &wrong_caller)
        .await
        .expect_err("caller mismatch must fail");
    assert_unavailable(mismatch);
}

async fn harness_with_root(initial: Value, root: TempDir) -> Harness {
    let document = initial
        .as_object()
        .expect("initial config object")
        .clone();
    let (scope, authority) = Scope::new_root_with_config_source(document);
    let path = root.path().to_path_buf();
    scope
        .register_service::<DataRoot>(Arc::new(DataRoot::new(path.clone()).expect("data root")))
        .expect("register data root");
    let extension: Arc<dyn Extension> = Arc::new(SkillsExtension::with_home(None));
    extension.init(&scope).await.expect("init skills");
    extension.post_init(&scope).await.expect("post_init skills");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze startup");
    Harness {
        scope,
        authority,
        extension,
        home: None,
        data_root: Some(path),
        _home_dir: None,
        _root_dir: Some(root),
    }
}

#[tokio::test]
async fn budgets_escape_and_prompt_bounds() {
    let h = harness(
        json!({
            "skills": {
                "max_description_chars": 512,
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Quote \" backslash \\ and non-ASCII café résumé 日本語",
                        "body": "a"
                    },
                    "beta": {
                        "name": "Beta",
                        "description": "Another description that consumes budget bytes for index accounting",
                        "body": "b"
                    },
                    "gamma": {
                        "name": "Gamma",
                        "description": "Third description that also consumes rendered bytes with escapes \"\" and \\\\",
                        "body": "c"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    let index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index exists");
    assert!(index.text.chars().count() <= 512);
    let parsed: Value = serde_json::from_str(&index.text).expect("index json");
    assert!(parsed["omitted"].as_array().expect("omitted").len() >= 1);
    for item in parsed["items"].as_array().expect("items") {
        assert!(item["description"].as_str().is_some());
    }

    let usage = assert_fixed_hint(skill_usage(&h.scope, &caller));

    let mut many_items = serde_json::Map::new();
    for index in 0..20 {
        many_items.insert(
            format!("s{index:02}"),
            json!({
                "name": "Skill",
                "description": "A reasonably long description that makes the rendered catalog exceed a tiny budget",
                "body": "Body"
            }),
        );
    }
    let limited = harness(
        json!({
            "skills": {
                "max_description_chars": 256,
                "items": Value::Object(many_items)
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&limited.scope);
    let error = vfs(&limited.scope)
        .read(
            &limited.scope,
            &request(&caller, "index", FileOperation::Read),
        )
    .await
    .expect_err("impossible index budget must fail");
    assert_limit(error);
    assert_eq!(
        assert_fixed_hint(skill_usage(&limited.scope, &caller)),
        usage
    );

    let meta = vfs(&limited.scope)
        .read(
            &limited.scope,
            &request(&caller, "skills/s00/meta.json", FileOperation::Read),
        )
        .await
        .expect("direct meta read")
        .expect("direct meta exists");
    let meta_json: Value = serde_json::from_str(&meta.text).expect("meta json");
    assert_eq!(meta_json["id"], "s00");
    let body = vfs(&limited.scope)
        .read(
            &limited.scope,
            &request(&caller, "skills/s00/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("direct body read")
        .expect("direct body exists");
    assert_eq!(body.text, "Body");
    let service = limited
        .scope
        .require_service::<dyn SkillActivationService>()
        .expect("activation service");
    let direct_id = SkillId::new("s00").expect("id");
    let activation = service
        .activate(
            &limited.scope,
            &direct_id,
            SkillActivationOrigin::ExplicitUser,
        )
        .await
        .expect("direct activation");
    assert_eq!(activation.generation, 1);

    let h = harness(
        json!({
            "skills": {
                "max_description_chars": "4.096k",
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Describe Alpha",
                        "body": "Secret Alpha body",
                        "when_to_use": "When alpha is requested",
                        "resources_dir": "~/alpha"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let usage = assert_fixed_hint(skill_usage(&h.scope, &caller));
    assert_eq!(usage, EXPECTED_USAGE_HINT);
    assert!(!usage.contains("alpha"));
    assert!(usage.contains("skill://skills/<id>/files/<rel>"));
    assert!(!usage.contains("Secret Alpha body"));
}

struct CountingTrustGate(Arc<std::sync::atomic::AtomicUsize>);

impl SkillTrustGate for CountingTrustGate {
    fn check(&self, _scope: &Scope, _source: &SkillSourceRef) -> rcode_core::CoreResult<SkillTrustState> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(SkillTrustState::Trusted)
    }
}

#[tokio::test]
async fn skill_usage_hint_skips_trust_gate_scan_and_catalog_budget() {
    let h = harness(
        json!({
            "skills": {
                "max_description_chars": 512,
                "items": {
                    "alpha": {
                        "name": "AlphaUniqueName",
                        "description": "Alpha unique description consuming rendered catalog budget with extra detail",
                        "body": "Alpha secret body"
                    },
                    "beta": {
                        "name": "BetaUniqueName",
                        "description": "Beta unique description consuming rendered catalog budget with extra detail",
                        "body": "Beta secret body"
                    },
                    "gamma": {
                        "name": "GammaUniqueName",
                        "description": "Gamma unique description consuming rendered catalog budget with extra detail",
                        "body": "Gamma secret body"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    h.scope
        .register_service::<dyn SkillTrustGate>(Arc::new(CountingTrustGate(Arc::clone(&checks))))
        .expect("register counting trust gate");

    let index = vfs(&h.scope)
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index");
    assert!(index.text.chars().count() <= 512);
    let parsed: Value = serde_json::from_str(&index.text).expect("index json");
    assert!(!parsed["omitted"].as_array().expect("omitted").is_empty());

    let before_render = checks.load(Ordering::SeqCst);
    let usage = assert_fixed_hint(skill_usage(&h.scope, &caller));
    assert!(!usage.contains("AlphaUniqueName"));
    assert!(!usage.contains("Alpha secret body"));
    assert_eq!(checks.load(Ordering::SeqCst), before_render);

    let service = h
        .scope
        .require_service::<dyn SkillActivationService>()
        .expect("activation service");
    service
        .activate(
            &h.scope,
            &SkillId::new("alpha").expect("id"),
            SkillActivationOrigin::ExplicitUser,
        )
        .await
        .expect("activate alpha");

    h.reload_skills(json!({
        "max_description_chars": 256,
        "items": {
            "delta": {
                "name": "DeltaUniqueName",
                "description": "Replaced catalog entry",
                "body": "Delta body"
            }
        }
    }))
    .await
    .expect("reload catalog");

    let before_render = checks.load(Ordering::SeqCst);
    assert_eq!(
        assert_fixed_hint(skill_usage(&h.scope, &caller)),
        usage
    );
    assert_eq!(checks.load(Ordering::SeqCst), before_render);
}

struct MutableTrustGate(Arc<AtomicBool>);

impl SkillTrustGate for MutableTrustGate {
    fn check(&self, _scope: &Scope, _source: &SkillSourceRef) -> rcode_core::CoreResult<SkillTrustState> {
        Ok(if self.0.load(Ordering::SeqCst) {
            SkillTrustState::Trusted
        } else {
            SkillTrustState::Revoked
        })
    }
}

#[tokio::test]
async fn activation_rechecks_policy_and_identity_after_hook() {
    let h = harness(
        json!({"skills": {"items": {"alpha": {
            "name": "Alpha", "description": "Visible", "body": "Body"
        }}}}),
        true,
        false,
    ).await;
    let caller = install_caller(&h.scope);
    let mode = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let trusted = Arc::new(AtomicBool::new(true));
    h.scope.register_service::<dyn SkillTrustGate>(Arc::new(MutableTrustGate(Arc::clone(&trusted))))
        .expect("register trust gate");
    let hook_trusted = Arc::clone(&trusted);
    let hook_mode = Arc::clone(&mode);
    h.scope.hooks().register(&skill_hooks::SKILLS_BEFORE_ACTIVATE, 0, move |scope, _payload| {
        let mode = hook_mode.load(Ordering::SeqCst);
        let trusted = Arc::clone(&hook_trusted);
        Box::pin(async move {
            if mode == 1 {
                let mut policy = SkillScopePolicy::default();
                policy.denied_ids.insert(SkillId::new("other").expect("id"));
                scope.set_local(&skill_keys::SKILLS_SCOPE_POLICY, policy);
            } else if mode == 2 {
                let mut agent = scope.get_inherited(&protocol_keys::AGENT_CONTEXT)
                    .expect("agent read").expect("agent");
                agent.agent_id = AgentId::new("agent-2");
                scope.set_local(&protocol_keys::AGENT_CONTEXT, agent);
            } else if mode == 3 {
                trusted.store(false, Ordering::SeqCst);
            }
            Ok(rcode_core::HookOutcome::Continue)
        })
    }).expect("register hook");
    let service = h.scope.require_service::<dyn SkillActivationService>().expect("service");
    let id = SkillId::new("alpha").expect("id");
    let mut events = h.scope.event_bus()
        .subscribe(&topics::SKILLS_ACTIVATED, rcode_core::ScopeFilter::All)
        .expect("subscribe");
    for value in [1, 2, 3] {
        h.scope.set_local(&skill_keys::SKILLS_SCOPE_POLICY, SkillScopePolicy::default());
        h.scope.set_local(&protocol_keys::AGENT_CONTEXT, caller.agent.clone());
        trusted.store(true, Ordering::SeqCst);
        mode.store(value, Ordering::SeqCst);
        service.activate(&h.scope, &id, SkillActivationOrigin::ExplicitUser)
            .await.expect_err("changed authorization must deny");
        assert!(h.scope.get_local(&skill_keys::SKILLS_ACTIVATIONS).expect("local read").is_none());
    }
    assert!(tokio::time::timeout(std::time::Duration::from_millis(20), events.recv()).await.is_err());
    h.scope.set_local(&protocol_keys::AGENT_CONTEXT, caller.agent);
    h.scope.set_local(&skill_keys::SKILLS_SCOPE_POLICY, SkillScopePolicy::default());
    trusted.store(true, Ordering::SeqCst);
    mode.store(0, Ordering::SeqCst);
    service.activate(&h.scope, &id, SkillActivationOrigin::ExplicitUser)
        .await.expect("unchanged authorization activates");
    assert_eq!(events.recv().await.expect("activation event").payload.activation.id, id);
}

#[tokio::test]
async fn revocation_requires_identity_and_preserves_other_agent_records() {
    let h = harness(
        json!({"skills": {"items": {"alpha": {
            "name": "Alpha", "description": "Visible", "body": "Body"
        }}}}),
        true,
        false,
    ).await;
    let caller = install_caller(&h.scope);
    let service = h.scope.require_service::<dyn SkillActivationService>().expect("service");
    let id = SkillId::new("alpha").expect("id");
    let parent_activation = service.activate(&h.scope, &id, SkillActivationOrigin::ExplicitUser)
        .await.expect("parent activation");
    let child = h.scope.fork();
    let mut child_agent = caller.agent.clone();
    child_agent.agent_id = AgentId::new("agent-2");
    child.set_local(&protocol_keys::AGENT_CONTEXT, child_agent.clone());
    assert!(service.revoke(&child, &id, SkillOmissionReason::Revoked)
        .await.expect("child revoke").is_none());
    assert_eq!(h.scope.get_local(&skill_keys::SKILLS_ACTIVATIONS).expect("read")
        .expect("parent map").get(&id), Some(&parent_activation));
    let child_activation = service.activate(&child, &id, SkillActivationOrigin::ExplicitUser)
        .await.expect("child activation");
    let mut invalid_agent = child_agent.clone();
    invalid_agent.session_id = SessionId::new("other-session");
    child.set_local(&protocol_keys::AGENT_CONTEXT, invalid_agent);
    service.revoke(&child, &id, SkillOmissionReason::Revoked)
        .await.expect_err("inconsistent identity denied");
    assert_eq!(child.get_local(&skill_keys::SKILLS_ACTIVATIONS).expect("read")
        .expect("child map").get(&id), Some(&child_activation));
    child.set_local(&protocol_keys::AGENT_CONTEXT, child_agent);
    assert_eq!(service.revoke(&child, &id, SkillOmissionReason::Revoked)
        .await.expect("child revoke"), Some(child_activation));
    assert_eq!(h.scope.get_local(&skill_keys::SKILLS_ACTIVATIONS).expect("read")
        .expect("parent map").get(&id), Some(&parent_activation));
    let unidentified = Scope::new_root(Default::default());
    service.revoke(&unidentified, &id, SkillOmissionReason::Revoked)
        .await.expect_err("missing identity denied");
}

#[tokio::test]
async fn scope_policy_trust_gate_activation_and_revocation() {
    let h = harness(
        json!({
            "skills": {
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Visible",
                        "body": "Alpha body"
                    },
                    "secret": {
                        "name": "Secret",
                        "description": "Hidden",
                        "body": "Hidden body",
                        "visibility": "hidden"
                    },
                    "denied": {
                        "name": "Denied",
                        "description": "Out of scope",
                        "body": "Denied body"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    let denied_id = SkillId::new("denied").expect("id");
    let mut denied = std::collections::BTreeSet::new();
    denied.insert(denied_id.clone());
    h.scope.set_local(
        &skill_keys::SKILLS_SCOPE_POLICY,
        SkillScopePolicy {
            allowed_ids: None,
            denied_ids: denied,
            allow_hidden_activation: false,
        },
    );

    let index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index");
    let parsed: Value = serde_json::from_str(&index.text).expect("index json");
    let ids: Vec<&str> = parsed["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["alpha"]);
    assert!(skill_usage(&h.scope, &caller).is_some());

    for path in ["skills/denied/meta.json", "skills/secret/meta.json", "skills/secret/SKILL.md"] {
        let error = provider
            .read(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("scope/hidden access must fail");
        assert_unavailable(error);
    }

    let service = h
        .scope
        .require_service::<dyn SkillActivationService>()
        .expect("activation service");
    let secret_id = SkillId::new("secret").expect("id");
    let activation_error = service
        .activate(&h.scope, &secret_id, SkillActivationOrigin::ExplicitUser)
        .await
        .expect_err("hidden activation denied by default");
    assert!(matches!(
        activation_error,
        CoreError::External { extension, .. } if extension == "skills"
    ));

    let deny_hook = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&deny_hook);
    h.scope
        .hooks()
        .register(&skill_hooks::SKILLS_BEFORE_ACTIVATE, 0, move |_scope, payload| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                if flag.load(Ordering::SeqCst) {
                    payload.deny_reason = Some("denied by test hook".to_string());
                    Ok(rcode_core::HookOutcome::ShortCircuit)
                } else {
                    Ok(rcode_core::HookOutcome::Continue)
                }
            })
        })
        .expect("register hook");

    let mut activated_events = h
        .scope
        .event_bus()
        .subscribe(&topics::SKILLS_ACTIVATED, rcode_core::ScopeFilter::All)
        .expect("subscribe activated");
    let alpha_id = SkillId::new("alpha").expect("id");
    let blocked = service
        .activate(&h.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
        .await
        .expect_err("hook must short-circuit activation");
    assert!(matches!(
        blocked,
        CoreError::External { extension, .. } if extension == "skills"
    ));
    assert!(
        h.scope
            .get_local(&skill_keys::SKILLS_ACTIVATIONS)
            .expect("local read")
            .is_none()
    );

    deny_hook.store(false, Ordering::SeqCst);
    let activation = service
        .activate(&h.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
        .await
        .expect("activation succeeds");
    assert_eq!(activation.id, alpha_id);
    assert_eq!(activation.generation, 1);
    let stored = h
        .scope
        .get_local(&skill_keys::SKILLS_ACTIVATIONS)
        .expect("local read")
        .expect("activation map initialized");
    assert_eq!(stored.get(&alpha_id), Some(&activation));
    let event = activated_events
        .recv()
        .await
        .expect("activation event present");
    assert_eq!(event.payload.activation.id, alpha_id);

    let mut revoked_events = h
        .scope
        .event_bus()
        .subscribe(&topics::SKILLS_REVOKED, rcode_core::ScopeFilter::All)
        .expect("subscribe revoked");
    let removed = service
        .revoke(
            &h.scope,
            &alpha_id,
            SkillOmissionReason::Revoked,
        )
        .await
        .expect("revoke succeeds")
        .expect("activation existed");
    assert_eq!(removed.id, alpha_id);
    let stored = h
        .scope
        .get_local(&skill_keys::SKILLS_ACTIVATIONS)
        .expect("local read")
        .expect("activation map present");
    assert!(stored.get(&alpha_id).is_none());
    let event = revoked_events
        .recv()
        .await
        .expect("revoked event present");
    assert_eq!(event.payload.skill_id, Some(alpha_id.clone()));
    assert_eq!(event.payload.reason, SkillOmissionReason::Revoked);

    let none = service
        .revoke(&h.scope, &alpha_id, SkillOmissionReason::Revoked)
        .await
        .expect("revoke absent is ok");
    assert!(none.is_none());

    // Trust gate denies everything regardless of local scope policy.
    let h = harness(
        json!({
            "skills": {
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Visible",
                        "body": "Alpha body"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    h.scope
        .register_service::<dyn SkillTrustGate>(Arc::new(DenyTrustGate))
        .expect("register trust gate");
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);
    let index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index");
    assert_eq!(index.text, "{\"items\":[],\"omitted\":[]}");
    assert_fixed_hint(skill_usage(&h.scope, &caller));
    let meta = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/meta.json", FileOperation::Read),
        )
        .await
        .expect_err("untrusted must fail");
    assert_unavailable(meta);
    let service = h
        .scope
        .require_service::<dyn SkillActivationService>()
        .expect("activation service");
    let alpha_id = SkillId::new("alpha").expect("id");
    assert!(
        service
            .activate(&h.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
            .await
            .is_err()
    );
}

struct DenyTrustGate;

impl SkillTrustGate for DenyTrustGate {
    fn check(
        &self,
        _scope: &Scope,
        _source: &SkillSourceRef,
    ) -> rcode_core::CoreResult<SkillTrustState> {
        Ok(SkillTrustState::Untrusted)
    }
}

#[tokio::test]
async fn accepted_reload_generation_hint_and_stale_provider_failure() {
    let h = harness(
        json!({
            "skills": {
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Version one",
                        "body": "Body one"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);
    let before = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index");
    let before_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body");

    let mut updates = h
        .scope
        .event_bus()
        .subscribe(&topics::SKILLS_CATALOG_UPDATED, rcode_core::ScopeFilter::All)
        .expect("subscribe catalog updated");
    let run_handle = tokio::spawn({
        let extension = Arc::clone(&h.extension);
        let scope = h.scope.clone();
        async move { extension.run(scope).await }
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    h.reload_skills(json!({
        "items": {
            "alpha": {
                "name": "Alpha",
                "description": "Version two",
                "body": "Body two"
            }
        }
    }))
    .await
    .expect("accepted reload");

    let after = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index");
    let after_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body");
    assert_ne!(before.version, after.version);
    assert_ne!(before_body.version, after_body.version);
    assert_eq!(after_body.text, "Body two");
    assert!(after.text.contains("Version two"));

    let event = updates.recv().await.expect("catalog update present");
    assert_eq!(event.payload.source_id.as_str(), "config");
    assert_eq!(event.payload.count, 1);
    assert!(event.payload.generation >= 2);

    // A rejected reload after the accepted one preserves the accepted generation and tokens.
    let rejected = invalid_reason(
        h.reload_skills(json!({
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Bad",
                    "body": "Bad",
                    "trusted": true
                }
            }
        }))
        .await
        .expect_err("legacy trusted field must reject"),
    );
    assert_eq!(rejected.code(), "unknown_field");
    let after_reject = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body");
    assert_eq!(after_reject.version, after_body.version);
    assert_eq!(after_reject.text, "Body two");

    h.scope.cancel();
    run_handle
        .await
        .expect("run task")
        .expect("run result okay");
}

#[tokio::test]
async fn forwarded_resource_routes_follow_the_accepted_generation_snapshot() {
    let h = harness(
        json!({
            "skills": {
                "trusted_roots": ["alpha-a", "alpha-b"],
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Same metadata",
                        "body": "Same body",
                        "resources_dir": "alpha-a/res"
                    }
                }
            }
        }),
        false,
        true,
    )
    .await;
    let root = h.data_root.clone().expect("data root");
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);

    let before_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("before body")
        .expect("before body exists");
    let before_route = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect("before route");
    match before_route {
        VirtualFileRoute::Forward(rcode_protocol::VirtualFileForwardTarget::Disk { path, within }) => {
            let resources = root.join("alpha-a").join("res");
            assert_eq!(path, resources.join("doc.txt"));
            assert_eq!(within, Some(vec![resources, root.join("alpha-a")]));
        }
        other => panic!("expected disk forward, got {other:?}"),
    }

    h.reload_skills(json!({
        "trusted_roots": ["alpha-a", "alpha-b"],
        "items": {
            "alpha": {
                "name": "Alpha",
                "description": "Same metadata",
                "body": "Same body",
                "resources_dir": "alpha-b/res"
            }
        }
    }))
    .await
    .expect("accepted resource reload");

    let after_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("after body")
        .expect("after body exists");
    let after_route = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect("after route");
    assert_ne!(before_body.version, after_body.version);
    match after_route {
        VirtualFileRoute::Forward(rcode_protocol::VirtualFileForwardTarget::Disk { path, within }) => {
            let resources = root.join("alpha-b").join("res");
            assert_eq!(path, resources.join("doc.txt"));
            assert_eq!(within, Some(vec![resources, root.join("alpha-b")]));
            assert!(!path.starts_with(root.join("alpha-a")));
        }
        other => panic!("expected disk forward, got {other:?}"),
    }
}

#[tokio::test]
async fn master_enabled_switch_disables_and_restores_without_restart() {
    let items = json!({
        "alpha": {
            "name": "Alpha",
            "description": "Master switch skill",
            "body": "Alpha body",
            "enabled": true,
            "resources_dir": "trusted/alpha",
        },
        "beta": {
            "name": "Beta",
            "description": "Explicitly enabled item",
            "body": "Beta body",
            "enabled": true,
        }
    });
    let h = harness(
        json!({
            "skills": {
                "default_enabled": false,
                "trusted_roots": ["trusted"],
                "items": items.clone()
            }
        }),
        true,
        true,
    )
    .await;
    let caller = install_caller(&h.scope);
    let provider = vfs(&h.scope);
    let service = h
        .scope
        .require_service::<dyn SkillActivationService>()
        .expect("activation service");
    let alpha_id = SkillId::new("alpha").expect("id");

    let before_index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("index")
        .expect("index exists");
    assert!(before_index.text.contains("\"alpha\""));
    let before_meta = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/meta.json", FileOperation::Read),
        )
        .await
        .expect("meta")
        .expect("meta exists");
    let before_meta_json: Value = serde_json::from_str(&before_meta.text).expect("meta json");
    let before_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body exists");
    assert!(!assert_fixed_hint(skill_usage(&h.scope, &caller)).contains("alpha"));
    provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect("resource route allowed while enabled");
    service
        .activate(&h.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
        .await
        .expect("activation allowed while enabled");

    let bad_enabled = invalid_reason(
        h.reload_skills(json!({"enabled": "off"}))
            .await
            .expect_err("enabled must be a boolean"),
    );
    assert_eq!(bad_enabled.owner(), "skills");
    assert_eq!(bad_enabled.code(), "type");

    h.reload_skills(json!({
        "enabled": false,
        "default_enabled": true,
        "trusted_roots": ["trusted"],
        "items": items.clone()
    }))
    .await
    .expect("disabled reload accepted");

    let disabled_index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("disabled index")
        .expect("disabled index exists");
    assert_eq!(disabled_index.text, "{\"items\":[],\"omitted\":[]}");
    assert_ne!(disabled_index.version, before_index.version);
    assert!(skill_usage(&h.scope, &caller).is_none());

    for path in [
        "skills/alpha/meta.json",
        "skills/alpha/SKILL.md",
        "skills/beta/meta.json",
        "skills/beta/SKILL.md",
    ] {
        let error = provider
            .read(&h.scope, &request(&caller, path, FileOperation::Read))
            .await
            .expect_err("disabled skill content must be denied");
        assert_unavailable(error);
    }
    let file_error = provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect_err("disabled resource route must be denied");
    assert_unavailable(file_error);
    let activation_error = service
        .activate(&h.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
        .await
        .expect_err("activation must be denied while disabled");
    assert!(matches!(
        activation_error,
        CoreError::External { extension, .. } if extension == "skills"
    ));
    assert!(
        h.scope
            .get_local(&skill_keys::SKILLS_ACTIVATIONS)
            .expect("local read")
            .is_some_and(|activations| activations.get(&alpha_id).is_some()),
        "disabling skills preserves existing activation records"
    );

    let disabled_invalid = invalid_reason(
        h.reload_skills(json!({
            "enabled": false,
            "max_body_chars": 256,
            "items": {
                "alpha": {
                    "name": "Alpha",
                    "description": "Too large while disabled",
                    "body": "x".repeat(257)
                }
            }
        }))
        .await
        .expect_err("disabled configuration still validates items"),
    );
    assert_eq!(disabled_invalid.code(), "body_too_large");
    let still_disabled = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("still disabled index")
        .expect("still disabled index exists");
    assert_eq!(still_disabled.text, "{\"items\":[],\"omitted\":[]}");

    h.reload_skills(json!({
        "enabled": true,
        "default_enabled": false,
        "trusted_roots": ["trusted"],
        "items": items
    }))
    .await
    .expect("re-enabled reload accepted");

    let after_index = provider
        .read(&h.scope, &request(&caller, "index", FileOperation::Read))
        .await
        .expect("re-enabled index")
        .expect("re-enabled index exists");
    assert_eq!(after_index.text, before_index.text);
    assert_ne!(after_index.version, disabled_index.version);
    let after_meta = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/meta.json", FileOperation::Read),
        )
        .await
        .expect("meta")
        .expect("meta exists");
    let after_meta_json: Value = serde_json::from_str(&after_meta.text).expect("meta json");
    assert_eq!(after_meta_json["version"], before_meta_json["version"]);
    let after_body = provider
        .read(
            &h.scope,
            &request(&caller, "skills/alpha/SKILL.md", FileOperation::Read),
        )
        .await
        .expect("body")
        .expect("body exists");
    assert_eq!(after_body.text, before_body.text);
    assert!(!assert_fixed_hint(skill_usage(&h.scope, &caller)).contains("alpha"));
    provider
        .route(
            &h.scope,
            &request(&caller, "skills/alpha/files/doc.txt", FileOperation::Read),
        )
        .await
        .expect("resource route restored after re-enable");
    service
        .activate(&h.scope, &alpha_id, SkillActivationOrigin::ExplicitUser)
        .await
        .expect("activation restored after re-enable");
}

#[tokio::test]
async fn quiesce_and_shutdown_retain_vfs_registration() {
    let h = harness(
        json!({
            "skills": {
                "items": {
                    "alpha": {
                        "name": "Alpha",
                        "description": "Alpha",
                        "body": "Body"
                    }
                }
            }
        }),
        true,
        false,
    )
    .await;
    let run_handle = tokio::spawn({
        let extension = Arc::clone(&h.extension);
        let scope = h.scope.clone();
        async move { extension.run(scope).await }
    });
    h.extension
        .quiesce(&h.scope, QuiescePhase::DrainObservers)
        .await
        .expect("quiesce drain observers");
    run_handle
        .await
        .expect("run task")
        .expect("run result");

    h.extension
        .shutdown(&h.scope)
        .await
        .expect("shutdown succeeds");
    let registry = h
        .scope
        .require_service::<VirtualFileRegistry>()
        .expect("virtual registry retained");
    assert!(registry.get("skill").is_some());
}
