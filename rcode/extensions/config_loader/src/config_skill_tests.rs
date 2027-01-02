//! Focused acceptance tests for `CFG-API-12` / `CFG-ACC-42`: built-in configuration skill
//! discovery, lazy guide loading, ambiguous-ID collision handling, and source teardown.

use super::*;
use async_trait::async_trait;
use rcode_protocol::{
    VirtualFileCommit, VirtualFileCommitResult, VirtualFileProvider, VirtualFileRegistry,
    VirtualFileRequest, VirtualFileSnapshot,
};
use rcode_skills_contract::{
    SkillContent, SkillContentProvider, SkillFuture, SkillId, SkillMetadata, SkillOmissionReason,
    SkillRegistry, SkillResourceKind, SkillSourceId, SkillSourceKind, SkillSourceRef,
    SkillVersion, SkillVisibility,
};
use std::collections::BTreeMap;

struct EmptySkillProvider;

impl SkillContentProvider for EmptySkillProvider {
    fn load<'a>(
        &'a self,
        _scope: &'a Scope,
        _entry: &'a SkillMetadata,
        _resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        Box::pin(async { Ok(None) })
    }
}

fn competitor_metadata() -> SkillMetadata {
    SkillMetadata {
        id: SkillId::new(crate::config_skill::SKILL_ID).expect("valid competing skill id"),
        source: SkillSourceRef {
            source_id: SkillSourceId::new("test_competitor").expect("valid competing source id"),
            kind: SkillSourceKind::Inline,
            trusted_origin: true,
            origin_label: None,
            workspace: None,
        },
        version: SkillVersion::new("1").expect("valid version"),
        name: "Competing config skill".to_string(),
        description: "Competing skill with the same identifier".to_string(),
        tags: Vec::new(),
        when_to_use: None,
        allowed_tools: None,
        metadata: BTreeMap::new(),
        has_resources: false,
        enabled: true,
        visibility: SkillVisibility::Listed,
    }
}

fn assert_skill_ambiguous(error: &CoreError) {
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension.as_str(), "skills");
            assert_eq!(message.as_str(), "skill identifier is ambiguous");
        }
        other => panic!("expected ambiguous skill error, got {other:?}"),
    }
}

fn no_config_preset() -> Value {
    json!({ "config_loader": { "watch_enabled": false } })
}

#[tokio::test]
async fn config_skill_is_discoverable_without_user_configuration_and_loads_lazily() {
    let harness = init_harness(MapEnvironment::new(), no_config_preset(), false).await;
    let scope = &harness.scope;
    let registry = scope
        .require_service::<SkillRegistry>()
        .expect("config_loader initializes the canonical root SkillRegistry");
    let catalog = registry.catalog(scope, None).expect("catalog");
    assert_eq!(
        catalog.configured_char_budget,
        usize::MAX,
        "built-in skill must not narrow the catalog budget"
    );
    assert_eq!(catalog.generation, 1);
    assert!(catalog.omitted.is_empty());
    assert_eq!(catalog.entries.len(), 1);
    let entry = &catalog.entries[0];
    assert_eq!(entry.id.as_str(), crate::config_skill::SKILL_ID);
    assert_eq!(entry.source.source_id.as_str(), crate::config_skill::SOURCE_ID);
    assert_eq!(entry.source.kind, SkillSourceKind::Extension);
    assert!(entry.source.trusted_origin);
    assert!(entry.enabled);
    assert_eq!(entry.visibility, SkillVisibility::Listed);
    assert!(entry.allowed_tools.is_none(), "built-in skill grants no tools");
    assert!(!entry.has_resources);
    assert!(!entry.description.contains("## Discover settings"));

    let id = SkillId::new(crate::config_skill::SKILL_ID).expect("valid built-in id");
    let meta = registry
        .load_resource(scope, &id, &SkillResourceKind::Meta)
        .await
        .expect("metadata load")
        .expect("metadata present");
    assert_eq!(meta.media_type, "application/json");
    assert_eq!(meta.version, entry.version);
    assert!(
        !meta.text.contains("## Discover settings"),
        "metadata must not embed the lazy guide"
    );
    let parsed: Value = serde_json::from_str(&meta.text).expect("standard metadata json");
    assert_eq!(parsed["id"].as_str(), Some(crate::config_skill::SKILL_ID));
    assert_eq!(
        parsed["source_id"].as_str(),
        Some(crate::config_skill::SOURCE_ID)
    );
    assert_eq!(parsed["source_kind"].as_str(), Some("extension"));
    assert_eq!(parsed["trusted_origin"].as_bool(), Some(true));
    assert_eq!(parsed["version"].as_str(), Some(entry.version.as_str()));
    assert_eq!(parsed["name"].as_str(), Some(entry.name.as_str()));
    assert_eq!(
        parsed["description"].as_str(),
        Some(entry.description.as_str())
    );
    assert_eq!(parsed["tags"], json!(["config", "settings"]));
    assert_eq!(
        parsed["when_to_use"].as_str(),
        entry.when_to_use.as_deref()
    );
    assert!(parsed.get("allowed_tools").is_none());
    assert!(parsed.get("origin_label").is_none());
    assert_eq!(parsed["metadata"], json!({}));
    assert_eq!(parsed["has_resources"].as_bool(), Some(false));
    assert_eq!(parsed["enabled"].as_bool(), Some(true));
    assert_eq!(parsed["visibility"].as_str(), Some("listed"));

    let body = registry
        .load_resource(scope, &id, &SkillResourceKind::Body)
        .await
        .expect("guide load")
        .expect("guide present");
    assert_eq!(body.media_type, "text/markdown");
    assert_eq!(body.version, entry.version);
    assert_eq!(body.text, crate::config_skill::GUIDE);
    assert!(body.text.contains("config://groups/"));
    assert!(body.text.contains("config://definitions/<key>"));
    assert!(body.text.contains("config://guides/<key>"));
    assert_eq!(entry.version.as_str(), "2");
    assert!(body.text.contains("config://global/batch"));
    assert!(body.text.contains("config://global/values/"));
    assert!(body.text.contains("config://project/shared/values/"));
    assert!(body.text.contains("config://project/local/values/"));
    assert!(body.text.contains("config://project/shared/batch"));
    assert!(body.text.contains("config://project/local/batch"));
    assert!(body.text.contains("shadowed_by_higher"));
    assert!(body.text.contains("effective_origin"));
    assert!(body.text.contains("\"scope\":\"global\"|\"workspace\"") || body.text.contains("FieldScope"));
    assert!(!body.text.contains("config://values/"));
    assert!(!body.text.contains("config://batch"));
    assert!(body.text.contains("guide_uri"));
    assert!(body.text.contains("public guide sources"));
    assert!(body.text.contains("appendices"));
    assert!(body.text.contains("frontend.status_bar"));
    assert!(body.text.contains("config://definitions/frontend.status_bar"));
    assert!(body.text.contains("config://guides/frontend.status_bar"));
    assert!(body.text.contains("/config save"));
    assert!(!meta.text.contains("Configuration Virtual Files"));

    harness
        .extension
        .shutdown(scope)
        .await
        .expect("shutdown config loader");
}

#[test]
fn w10_config_skill_guide_covers_scoped_command_and_vfs() {
    let guide = crate::config_skill::GUIDE;
    for required in [
        "/config show --scope workspace",
        "--scope global|workspace",
        "--target project-shared",
        "--target project-local",
        "/config save confirm --target project-shared",
        "--effective-origin",
        "project-shared-temporary-overlay",
        "project-local-temporary-overlay",
        "FieldScope::Workspace",
        "config://project/local/batch",
        "config://global/batch",
        "/trust grant <permission> [directory]",
        "/mcp enable ws-<id>",
        "ws-<raw_tool_name>",
    ] {
        assert!(guide.contains(required), "guide missing {required}");
    }
    assert!(guide.contains("WITHOUT consuming the token"));
    assert!(!guide.contains("config://values/"));
    assert!(!guide.contains("config://batch"));
}

#[tokio::test]
async fn config_skill_collision_respects_ambiguous_id_rejection() {
    let extension = test_extension(MapEnvironment::new(), None);
    let engine = engine_with(Arc::clone(&extension), no_config_preset());
    let scope = engine.root_scope();
    let registry = Arc::new(SkillRegistry::new());
    scope
        .register_service::<SkillRegistry>(Arc::clone(&registry))
        .expect("register root SkillRegistry");
    let competitor_source =
        SkillSourceId::new("test_competitor").expect("valid competitor source id");
    let competitor_registration = registry
        .register_source(competitor_source.clone())
        .expect("register competitor source");
    let provider: Arc<dyn SkillContentProvider> = Arc::new(EmptySkillProvider);
    registry
        .replace_source(
            &competitor_registration,
            1,
            vec![competitor_metadata()],
            usize::MAX,
            provider,
        )
        .expect("publish competitor");
    let before = registry.catalog(&scope, None).expect("pre-init catalog");
    assert_eq!(before.entries.len(), 1);
    assert_eq!(before.entries[0].source.source_id, competitor_source);

    engine
        .init()
        .await
        .expect("config_loader init succeeds with a skill-id collision");
    let catalog = registry.catalog(&scope, None).expect("colliding catalog");
    assert!(
        catalog.entries.is_empty(),
        "colliding config skill must not be listed"
    );
    assert_eq!(catalog.omitted.len(), 2);
    let mut omitted_sources: Vec<&str> = catalog
        .omitted
        .iter()
        .filter_map(|diagnostic| diagnostic.source_id.as_ref().map(|source| source.as_str()))
        .collect();
    omitted_sources.sort_unstable();
    assert_eq!(omitted_sources, vec!["config_loader", "test_competitor"]);
    assert!(catalog
        .omitted
        .iter()
        .all(|diagnostic| diagnostic.reason == SkillOmissionReason::AmbiguousId));

    let id = SkillId::new(crate::config_skill::SKILL_ID).expect("valid built-in id");
    let metadata_error = registry
        .get_metadata(&scope, &id)
        .expect_err("ambiguous metadata fails closed");
    assert_skill_ambiguous(&metadata_error);
    let load_error = registry
        .load_resource(&scope, &id, &SkillResourceKind::Body)
        .await
        .expect_err("ambiguous guide load fails closed");
    assert_skill_ambiguous(&load_error);
    assert!(
        !format!("{load_error:?}").contains("Configuring rcode"),
        "ambiguous error must not leak guide content"
    );
    let retained = registry
        .catalog(&scope, None)
        .expect("catalog after rejected ambiguous lookup");
    assert_eq!(
        retained.generation, catalog.generation,
        "rejected ambiguous lookup leaves registry state unchanged"
    );

    extension
        .shutdown(&scope)
        .await
        .expect("shutdown config loader");
    let after = registry
        .catalog(&scope, None)
        .expect("catalog after loader shutdown");
    assert_eq!(
        after.entries.len(),
        1,
        "competing source remains after config_loader retires"
    );
    assert_eq!(after.entries[0].source.source_id, competitor_source);
}

#[tokio::test]
async fn config_skill_retires_with_its_source_on_shutdown() {
    let harness = init_harness(MapEnvironment::new(), no_config_preset(), false).await;
    let scope = &harness.scope;
    let registry = scope
        .require_service::<SkillRegistry>()
        .expect("canonical root SkillRegistry");
    let catalog = registry.catalog(scope, None).expect("catalog before shutdown");
    assert!(catalog
        .entries
        .iter()
        .any(|entry| entry.id.as_str() == crate::config_skill::SKILL_ID));
    let generation_before = catalog.generation;

    harness
        .extension
        .shutdown(scope)
        .await
        .expect("shutdown config loader");
    let after = registry
        .catalog(scope, None)
        .expect("catalog after shutdown");
    assert!(after.entries.is_empty());
    assert_eq!(
        after.generation,
        generation_before + 1,
        "unregistering the published source advances the catalog generation"
    );
    let id = SkillId::new(crate::config_skill::SKILL_ID).expect("valid built-in id");
    assert!(registry
        .get_metadata(scope, &id)
        .expect("metadata after shutdown")
        .is_none());
    assert!(registry
        .load_resource(scope, &id, &SkillResourceKind::Body)
        .await
        .expect("guide load after shutdown")
        .is_none());
    harness
        .extension
        .shutdown(scope)
        .await
        .expect("second shutdown is idempotent");
}

struct DummyVirtualFileProvider;

#[async_trait]
impl VirtualFileProvider for DummyVirtualFileProvider {
    async fn read(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        Ok(None)
    }

    async fn commit(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        Err(CoreError::External {
            extension: "config_skill_test".to_string(),
            message: "dummy provider".to_string(),
        })
    }
}

#[tokio::test]
async fn config_skill_is_cleaned_up_when_init_fails_after_registration() {
    let extension = test_extension(MapEnvironment::new(), None);
    let engine = engine_with(Arc::clone(&extension), no_config_preset());
    let scope = engine.root_scope();
    let virtual_registry = Arc::new(VirtualFileRegistry::new());
    virtual_registry
        .register("config", Arc::new(DummyVirtualFileProvider))
        .expect("occupy config virtual file prefix");
    scope
        .register_service::<VirtualFileRegistry>(Arc::clone(&virtual_registry))
        .expect("register occupied root VirtualFileRegistry");

    let error = engine
        .init()
        .await
        .expect_err("duplicate config:// registration must fail init after skill publication");
    match error {
        CoreError::External { extension, .. } => assert_eq!(extension, "virtual_files"),
        other => panic!("expected VirtualFileRegistry External error, got {other:?}"),
    }
    let skill_registry = scope
        .require_service::<SkillRegistry>()
        .expect("canonical root SkillRegistry remains visible after failed init");
    let catalog = skill_registry
        .catalog(&scope, None)
        .expect("catalog after failed init");
    assert!(
        catalog.entries.is_empty(),
        "failed init must unregister the built-in skill source"
    );
    assert!(catalog.omitted.is_empty());
    let id = SkillId::new(crate::config_skill::SKILL_ID).expect("valid built-in id");
    assert!(skill_registry
        .get_metadata(&scope, &id)
        .expect("metadata after failed init")
        .is_none());
    assert!(skill_registry
        .load_resource(&scope, &id, &SkillResourceKind::Body)
        .await
        .expect("guide load after failed init")
        .is_none());
}
