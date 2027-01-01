//! Consumer-facing group declaration and reload tests (`BAL-API-01..02`, `BAL-ACC-01`).

use std::sync::Arc;

use rcode_core::{
    ConfigDocument, ConfigPath, ConfigReloadStatus, ConfigSourceAuthority, CoreError, CoreResult,
    Extension, Scope,
};
use rcode_protocol::{
    DynamicProviderOwner, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelSpec,
    ProviderDeclaration, ProviderOwner, ProviderRegistry, ProviderRouter, RoutePreference, RouteRequest, SessionId,
    AgentId, ThinkingLevel,
};
use serde_json::{json, Value};

struct TestProvider(&'static str);

#[async_trait::async_trait]
impl LlmProvider for TestProvider {
    fn id(&self) -> &str {
        self.0
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::Config("test provider does not perform inference".into()))
    }

    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::Config("test provider does not perform inference".into()))
    }
}

fn provider(id: &'static str) -> Arc<dyn LlmProvider> {
    Arc::new(TestProvider(id))
}

fn document(physical_ids: &[&str], groups: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert("test_physical_ids".into(), json!(physical_ids));
    document.insert("llm_balancer".into(), json!({ "providers": groups }));
    document
}

struct Harness {
    scope: Scope,
    authority: ConfigSourceAuthority,
    registry: Arc<ProviderRegistry>,
    physical_owner: ProviderOwner,
    dynamic_owner: DynamicProviderOwner,
    _disabled_virtual_owner: Option<ProviderOwner>,
    _extension: Arc<dyn Extension>,
}

impl Harness {
    async fn new(
        initial: ConfigDocument,
        disabled_virtual: bool,
        restart_required: Option<ConfigPath>,
    ) -> Self {
        let (scope, authority) = Scope::new_root_with_config_source(initial);
        let extension = crate::create_extension().expect("create balancer extension");
        extension.init(&scope).await.expect("initialize balancer");
        let registry = scope
            .service::<ProviderRegistry>()
            .expect("balancer provides the shared provider registry");
        let physical_owner = registry
            .claim_owner(
                "test-physical",
                ProviderDeclaration::physical(|snapshot| {
                    let ids: Vec<String> = snapshot
                        .section("test_physical_ids")?
                        .unwrap_or_default();
                    Ok(ids.into_iter().map(|id| (id.clone(), id)).collect())
                }),
            )
            .expect("declare physical provider owner");
        let disabled_virtual_owner = disabled_virtual.then(|| {
            registry
                .claim_owner(
                    "test-disabled-virtual",
                    ProviderDeclaration::virtual_groups(
                        |_| Ok(vec![("dormant-group".into(), "dormant".into())]),
                        |_, _| Ok(()),
                    ),
                )
                .expect("declare disabled virtual owner")
        });
        if let Some(path) = restart_required {
            scope
                .config_store()
                .declare_restart_required(path)
                .expect("declare restart-required test path");
        }
        let dynamic_owner = registry
            .claim_dynamic_owner("test-dynamic")
            .expect("claim dynamic provider owner");
        scope.config_store().freeze_startup().expect("freeze owner roster");
        extension.post_init(&scope).await.expect("publish initial declarations");
        Self {
            scope,
            authority,
            registry,
            physical_owner,
            dynamic_owner,
            _disabled_virtual_owner: disabled_virtual_owner,
            _extension: extension,
        }
    }

    fn activate(&self, providers: Vec<Arc<dyn LlmProvider>>) {
        self.physical_owner
            .replace_all(self.registry.generation(), providers)
            .expect("activate declared physical providers");
    }

    async fn publish_dynamic(
        &self,
        providers: Vec<Arc<dyn LlmProvider>>,
    ) -> CoreResult<u64> {
        self.dynamic_owner
            .replace_all(self.dynamic_owner.revision(), providers)
            .await
    }

    fn members(&self, group: &str) -> Vec<String> {
        self.registry
            .router(group)
            .expect("active group router")
            .catalog_members(group)
    }

    async fn routed_model(&self, group: &str, model: &str, member: &str) -> String {
        let request = RouteRequest {
            session_id: SessionId::new("config-test-session"),
            logical: ModelSpec {
                provider: group.into(),
                model: model.into(),
                thinking_level: Some(ThinkingLevel::High),
            },
            preferences: Vec::new(),
            excluded_members: Vec::new(),
            physical_candidates: vec![member.into()],
            session_incarnation: self.scope.id(),
            agent_id: AgentId::new("config-test-agent"),
            parent_agent_id: None,
            segment_epoch: 0,
            native_pinned: false,
        };
        let route = self
            .registry
            .resolve_route(&self.scope, &request)
            .await
            .expect("resolve configured group");
        assert_eq!(route.physical_provider, member);
        assert_eq!(route.thinking_level, Some(ThinkingLevel::High));
        let (router, selection) = route.routed.expect("group selected through router");
        router.settle(&selection, None);
        route.physical_model
    }
}

fn assert_rejected(error: CoreError) {
    assert!(
        matches!(error, CoreError::ConfigReloadRejected { .. }),
        "expected a rejected configuration reload, got {error:?}"
    );
}

#[tokio::test]
async fn group_add_and_remove_publish_without_disturbing_unchanged_providers() {
    let ids = ["node-a", "node-b"];
    let initial = document(&ids, json!({ "blue": { "members": ["node-a"] } }));
    let harness = Harness::new(initial, false, None).await;
    let a = provider("node-a");
    let b = provider("node-b");
    harness.activate(vec![a.clone(), b.clone()]);
    let blue_admission = harness.registry.capture_owners("blue", "node-a").unwrap();
    assert_eq!(harness.members("blue"), vec!["node-a".to_string()]);

    let add = document(
        &ids,
        json!({
            "blue": { "members": ["node-a"] },
            "red": { "members": ["node-b"] }
        }),
    );
    let outcome = harness.authority.propose_reload(&harness.scope, add).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(harness.registry.virtual_ids(), vec!["blue".to_string(), "red".to_string()]);
    assert_eq!(harness.members("blue"), vec!["node-a".to_string()]);
    assert_eq!(harness.members("red"), vec!["node-b".to_string()]);
    assert!(Arc::ptr_eq(&harness.registry.get("node-a").unwrap(), &a));
    assert!(Arc::ptr_eq(&harness.registry.get("node-b").unwrap(), &b));
    assert!(harness.registry.admit(&blue_admission).is_some());

    let remove = document(&ids, json!({ "red": { "members": ["node-b"] } }));
    harness.authority.propose_reload(&harness.scope, remove).await.unwrap();
    assert_eq!(harness.registry.virtual_ids(), vec!["red".to_string()]);
    assert!(harness.registry.router("blue").is_none());
    assert!(harness.registry.admit(&blue_admission).is_none());
    assert_eq!(harness.members("red"), vec!["node-b".to_string()]);
    assert!(Arc::ptr_eq(&harness.registry.get("node-a").unwrap(), &a));
    assert!(Arc::ptr_eq(&harness.registry.get("node-b").unwrap(), &b));
}

#[tokio::test]
async fn explicit_disabled_virtual_members_are_rejected_but_wildcards_stay_physical() {
    let ids = ["node-a", "node-secret", "node-disabled"];
    let initial = document(&ids, json!({ "pool": { "members": ["node-a"] } }));
    let harness = Harness::new(initial, true, None).await;
    let a = provider("node-a");
    let secret = provider("node-secret");
    let disabled = provider("node-disabled");
    harness.activate(vec![a.clone(), secret.clone()]);
    assert!(harness.registry.router("dormant-group").is_none());
    assert!(harness.registry.get("node-disabled").is_none());
    let before = harness.scope.config().document().clone();
    let version = harness.scope.config().version();
    let generation = harness.registry.generation();

    for member in ["dormant-group", "pool"] {
        let desired = document(&ids, json!({ "pool": { "members": [member] } }));
        assert_rejected(harness.authority.propose_reload(&harness.scope, desired).await.unwrap_err());
        assert_eq!(harness.scope.config().document(), &before);
        assert_eq!(harness.scope.config().version(), version);
        assert_eq!(harness.registry.generation(), generation);
        assert_eq!(harness.members("pool"), vec!["node-a".to_string()]);
    }

    let wildcard = document(
        &ids,
        json!({ "pool": { "members": ["node-*", "node-a", "*"], "exclude": ["node-secret"] } }),
    );
    harness.authority.propose_reload(&harness.scope, wildcard).await.unwrap();
    assert_eq!(harness.members("pool"), vec!["node-a".to_string()]);
    harness.activate(vec![a, secret, disabled]);
    assert_eq!(harness.members("pool"), vec!["node-a".to_string(), "node-disabled".to_string()]);
}

#[tokio::test]
async fn disabled_physical_alias_collision_rejects_the_whole_reload() {
    let initial = document(
        &["zone-ab", "zone-aa"],
        json!({ "pool": { "members": ["zone-*"], "models": { "route": { "zone-*": "prior" } } } }),
    );
    let harness = Harness::new(initial, false, None).await;
    let enabled = provider("zone-ab");
    harness.activate(vec![enabled.clone()]);
    assert!(harness.registry.get("zone-aa").is_none());
    assert_eq!(harness.routed_model("pool", "route", "zone-ab").await, "prior");
    let admission = harness.registry.capture_owners("pool", "zone-ab").unwrap();
    let before = harness.scope.config().document().clone();
    let generation = harness.registry.generation();
    let groups = json!({
        "pool": {
            "members": ["zone-*"],
            "models": { "route": { "zone-a*": "new-left", "zone-*a": "new-right" } }
        },
        "extra": { "members": ["zone-ab"] }
    });

    let conflict = document(&["zone-ab", "zone-aa"], groups.clone());
    assert_rejected(harness.authority.propose_reload(&harness.scope, conflict).await.unwrap_err());
    assert_eq!(harness.scope.config().document(), &before);
    assert_eq!(harness.registry.generation(), generation);
    assert!(harness.registry.router("extra").is_none());
    assert!(harness.registry.admit(&admission).is_some());
    assert!(Arc::ptr_eq(&harness.registry.get("zone-ab").unwrap(), &enabled));
    assert_eq!(harness.routed_model("pool", "route", "zone-ab").await, "prior");

    let without_disabled_member = document(&["zone-ab"], groups);
    let outcome = harness
        .authority
        .propose_reload(&harness.scope, without_disabled_member)
        .await
        .expect("the same mappings are unambiguous for the remaining member");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(harness.routed_model("pool", "route", "zone-ab").await, "new-left");
    assert_eq!(harness.members("extra"), vec!["zone-ab".to_string()]);
}

#[tokio::test]
async fn physical_and_virtual_owners_can_transfer_an_id_but_not_overlap() {
    let initial = document(
        &["node", "shared"],
        json!({ "pool": { "members": ["node"] } }),
    );
    let harness = Harness::new(initial, false, None).await;
    let node = provider("node");
    let old_shared = provider("shared");
    harness.activate(vec![node.clone(), old_shared.clone()]);
    let old_physical = harness.registry.capture_owners("shared", "shared").unwrap();
    let before = harness.scope.config().document().clone();
    let generation = harness.registry.generation();
    let groups = json!({
        "pool": { "members": ["node"] },
        "shared": { "members": ["node"] }
    });

    let overlap = document(&["node", "shared"], groups.clone());
    assert_rejected(harness.authority.propose_reload(&harness.scope, overlap).await.unwrap_err());
    assert_eq!(harness.scope.config().document(), &before);
    assert_eq!(harness.registry.generation(), generation);
    assert!(harness.registry.admit(&old_physical).is_some());
    assert!(Arc::ptr_eq(&harness.registry.get("shared").unwrap(), &old_shared));
    assert!(harness.registry.router("shared").is_none());

    let to_virtual = document(&["node"], groups);
    harness.authority.propose_reload(&harness.scope, to_virtual).await.unwrap();
    assert!(harness.registry.get("shared").is_none());
    assert_eq!(harness.members("shared"), vec!["node".to_string()]);
    assert!(harness.registry.admit(&old_physical).is_none());
    let old_virtual = harness.registry.capture_owners("shared", "node").unwrap();
    assert!(harness.registry.admit(&old_virtual).is_some());
    assert!(Arc::ptr_eq(&harness.registry.get("node").unwrap(), &node));

    let to_physical = document(
        &["node", "shared"],
        json!({ "pool": { "members": ["node"] } }),
    );
    harness.authority.propose_reload(&harness.scope, to_physical).await.unwrap();
    assert!(harness.registry.router("shared").is_none());
    assert!(harness.registry.get("shared").is_none());
    assert!(harness.registry.admit(&old_virtual).is_none());
    let new_shared = provider("shared");
    harness.activate(vec![node.clone(), new_shared.clone()]);
    assert!(Arc::ptr_eq(&harness.registry.get("node").unwrap(), &node));
    assert!(Arc::ptr_eq(&harness.registry.get("shared").unwrap(), &new_shared));
    assert!(harness.registry.admit(&old_physical).is_none());
    assert!(harness.registry.admit(&old_virtual).is_none());
}

#[tokio::test]
async fn dynamic_alias_collision_is_rejected_without_mutating_state() {
    let groups = json!({
        "pool": {
            "members": ["dyn-*"],
            "models": {
                "route": {
                    "dyn-a*": "left",
                    "dyn-*a": "right",
                    "dyn-b": "b-model"
                }
            }
        }
    });
    let harness = Harness::new(document(&[], groups), false, None).await;
    let revision = harness.dynamic_owner.revision();

    let colliding = provider("dyn-a");
    let error = harness
        .publish_dynamic(vec![Arc::clone(&colliding)])
        .await
        .expect_err("alias collision must reject dynamic publication");
    assert!(
        matches!(error, CoreError::Config(_)),
        "expected value-free configuration rejection, got {error:?}"
    );
    assert_eq!(harness.dynamic_owner.revision(), revision);
    assert!(harness.registry.get("dyn-a").is_none());
    assert!(harness.members("pool").is_empty());

    let allowed = provider("dyn-b");
    let next = harness
        .publish_dynamic(vec![Arc::clone(&allowed)])
        .await
        .expect("non-conflicting dynamic provider");
    assert_eq!(next, revision + 1);
    assert_eq!(harness.dynamic_owner.revision(), next);
    assert!(Arc::ptr_eq(&harness.registry.get("dyn-b").unwrap(), &allowed));
    assert_eq!(harness.members("pool"), vec!["dyn-b".to_string()]);
    assert_eq!(harness.routed_model("pool", "route", "dyn-b").await, "b-model");

    let before = harness.scope.config().document().clone();
    let generation = harness.registry.generation();
    let conflict = json!({
        "pool": {
            "members": ["dyn-*"],
            "models": {
                "route": {
                    "dyn-b*": "left",
                    "dyn-*b": "right"
                }
            }
        }
    });
    assert_rejected(
        harness
            .authority
            .propose_reload(&harness.scope, document(&[], conflict))
            .await
            .expect_err("alias collision with a dynamic member must reject the reload"),
    );
    assert_eq!(harness.scope.config().document(), &before);
    assert_eq!(harness.registry.generation(), generation);
    assert_eq!(harness.dynamic_owner.revision(), next);
    assert!(Arc::ptr_eq(&harness.registry.get("dyn-b").unwrap(), &allowed));
    assert_eq!(harness.routed_model("pool", "route", "dyn-b").await, "b-model");
}

#[tokio::test]
async fn pending_physical_removal_cannot_publish_an_effective_owner_collision() {
    let initial = document(
        &["node", "shared"],
        json!({ "pool": { "members": ["node"] } }),
    );
    let desired = document(
        &["node"],
        json!({
            "pool": { "members": ["node"] },
            "shared": { "members": ["node"] }
        }),
    );
    let path = ConfigPath::new(["test_physical_ids"]).unwrap();
    let pending = Harness::new(initial.clone(), false, Some(path)).await;
    let node = provider("node");
    let shared = provider("shared");
    pending.activate(vec![node.clone(), shared.clone()]);
    let admission = pending.registry.capture_owners("shared", "shared").unwrap();
    let before = pending.scope.config().document().clone();
    let version = pending.scope.config().version();
    let generation = pending.registry.generation();

    assert_rejected(
        pending
            .authority
            .propose_reload(&pending.scope, desired.clone())
            .await
            .unwrap_err(),
    );
    assert_eq!(pending.scope.config().document(), &before);
    assert_eq!(pending.scope.config().version(), version);
    assert_eq!(pending.registry.generation(), generation);
    assert!(pending.registry.admit(&admission).is_some());
    assert!(Arc::ptr_eq(&pending.registry.get("shared").unwrap(), &shared));
    assert!(pending.registry.router("shared").is_none());

    let immediate = Harness::new(initial, false, None).await;
    immediate.activate(vec![node, shared]);
    let outcome = immediate.authority.propose_reload(&immediate.scope, desired).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(immediate.registry.get("shared").is_none());
    assert_eq!(immediate.members("shared"), vec!["node".to_string()]);
}

// Spec: BAL-API-01, BAL-ACC-01 — committed strategy hot reload without restart and rejected reload retention.
#[tokio::test]
async fn strategy_hot_reload_and_rejected_reload_preserve_segment_state() {
    let ids = ["node-a", "node-b"];
    let harness = Harness::new(document(&ids, json!({ "pool": { "members": ["node-a", "node-b"] } })), false, None).await;
    harness.activate(vec![provider("node-a"), provider("node-b")]);
    let balancer = harness.scope.service::<crate::scheduler::Balancer>().expect("balancer service registered");
    let make_request = |candidates: &[&str], preferred: &str| RouteRequest {
        session_id: SessionId::new("seg-session"),
        logical: ModelSpec { provider: "pool".into(), model: "regular".into(), thinking_level: None },
        preferences: vec![RoutePreference { group: "pool".into(), model: None, member: preferred.into() }],
        excluded_members: Vec::new(),
        physical_candidates: candidates.iter().map(|s| (*s).into()).collect(),
        session_incarnation: harness.scope.id(), agent_id: AgentId::new("agent-1"),
        parent_agent_id: None, segment_epoch: 0, native_pinned: false,
    };
    let first = balancer.resolve(&harness.scope, &make_request(&["node-a"], "node-b")).await.unwrap();
    assert!(first.segment_scoped);
    assert_eq!(first.physical_provider, "node-a");
    balancer.settle(&first, Some(1));

    let version = harness.scope.config().version();
    let invalid = document(&ids, json!({ "pool": { "members": ["node-a", "node-b"], "strategy": "sticky" } }));
    assert_rejected(harness.authority.propose_reload(&harness.scope, invalid).await.unwrap_err());
    assert_eq!(harness.scope.config().version(), version);

    let least = document(&ids, json!({ "pool": { "members": ["node-a", "node-b"], "strategy": "least_sessions" } }));
    let outcome = harness.authority.propose_reload(&harness.scope, least).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let warm = balancer.resolve(&harness.scope, &make_request(&["node-a", "node-b"], "node-b")).await.unwrap();
    assert!(warm.segment_scoped, "reusable warm segment stays on segment settle commit path");
    assert_eq!(warm.physical_provider, "node-a", "remembered segment keeps affinity over session preference on warm reload");
    balancer.settle(&warm, Some(2));
    assert!(!balancer.has_allocation(&SessionId::new("seg-session"), &RoutePreference { group: "pool".into(), model: None, member: "node-a".into() }));

    let aware = document(&ids, json!({ "pool": { "members": ["node-a", "node-b"], "strategy": "cache_aware" } }));
    let outcome = harness.authority.propose_reload(&harness.scope, aware).await.unwrap();
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let back = balancer.resolve(&harness.scope, &make_request(&["node-a", "node-b"], "node-b")).await.unwrap();
    assert!(back.segment_scoped);
    assert_eq!(back.physical_provider, "node-a");
    balancer.settle(&back, None);
}
