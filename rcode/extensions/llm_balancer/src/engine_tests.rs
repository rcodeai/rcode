//! End-to-end initial provider activation (`BAL-ACC-01`).
use std::sync::Arc;
use rcode_core::{ConfigDocument, CoreError, CoreResult, Engine, EngineBuilder, Extension, Scope};
use rcode_config_contract::{ApplyTiming, BindingRegistry, DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, OwnerDeclaration, PartialSection, PersistenceSensitivity, SectionAbsent, SectionNull, UnknownFields};
use rcode_core::ConfigResolutionContext;
use rcode_protocol::{AgentId, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelSpec, ProviderDeclaration, ProviderOwner, ProviderRegistry, RouteRequest, SessionId};
use serde_json::json;

struct PhysicalOwner;
struct PhysicalProvider;
struct OtherConfigOwner;

#[async_trait::async_trait]
impl Extension for OtherConfigOwner {
    fn name(&self) -> &str { "other_config_fixture" }
    fn after(&self) -> &[&str] { &["llm_balancer"] }
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        const FIELD: FieldKey = FieldKey::new("enabled");
        const PATH: FieldPath = FieldPath::new(&["other_config_fixture", "enabled"]);
        const VALUE: FactKey<bool> = FactKey::new("other_config_fixture.enabled");
        let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let owner = registry.register_owner(OwnerDeclaration::new(
            "other_config_fixture", "other_config_fixture", "other_config_fixture.validate",
            SectionAbsent::Defaults, SectionNull::Reject, PartialSection::FillFieldDefaults, UnknownFields::Reject,
            vec![FieldDeclaration::new(FIELD, PATH, VALUE.id(), Some(VALUE.id()), FieldAbsent::DefaultFact, FieldNull::Reject, ApplyTiming::NextUse, None, DisclosurePolicy::OwnerSafeProjection, PersistenceSensitivity::Ordinary)],
        ));
        owner.register_fact(FactDeclaration::new(VALUE, ConfigResolutionContext::new(None), [], [], |_, _| Ok(false)))
    }
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        scope.require_service::<BindingRegistry>()?.verify()
            .map(|_| ())
            .map_err(|_| CoreError::Config("combined configuration graph is invalid".into()))
    }
}

#[async_trait::async_trait]
impl LlmProvider for PhysicalProvider {
    fn id(&self) -> &str { "physical" }
    async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::Config("test provider does not infer".into()))
    }
    async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::Config("test provider does not infer".into()))
    }
}

#[async_trait::async_trait]
impl Extension for PhysicalOwner {
    fn name(&self) -> &str { "llm_providers" }
    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
        let owner = registry.claim_owner("physical_fixture", ProviderDeclaration::fixed(vec!["physical".into()]))?;
        scope.register_service(Arc::new(owner))
    }
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        let registry = scope.require_service::<ProviderRegistry>()?;
        registry.publish_initial()?;
        scope.require_service::<ProviderOwner>()?.replace_all(registry.generation(), vec![Arc::new(PhysicalProvider)])
    }
}

fn engine(section: serde_json::Value) -> Engine {
    let mut config = ConfigDocument::new();
    config.insert("llm_balancer".into(), section);
    EngineBuilder::new()
        .with_initial_config(config)
        .register(PhysicalOwner).unwrap()
        .register_arc(crate::create_extension().unwrap()).unwrap()
        .register(OtherConfigOwner).unwrap()
        .build().unwrap()
}

fn request(scope: &Scope, group: &str, model: &str) -> RouteRequest {
    RouteRequest {
        session_id: SessionId::new("session"),
        logical: ModelSpec { provider: group.into(), model: model.into(), thinking_level: None },
        preferences: Vec::new(), excluded_members: Vec::new(), physical_candidates: vec!["physical".into()],
        session_incarnation: scope.id(),
        agent_id: AgentId::new("agent-1"),
        parent_agent_id: None,
        segment_epoch: 0,
        native_pinned: false,
    }
}

#[tokio::test]
async fn initial_activation_routes_alias_and_rejects_empty_membership() {
    let engine = engine(json!({"providers": {
        "virtual": {"members": ["physical"], "models": {"friendly": {"physical": "upstream"}}},
        "empty": {"members": ["missing*"]}
    }}));
    engine.init().await.unwrap();
    let scope = engine.root_scope();
    let registry = scope.require_service::<ProviderRegistry>().unwrap();
    let selected = registry.resolve_route(&scope, &request(&scope, "virtual", "friendly")).await.unwrap();
    assert_eq!(selected.physical_provider, "physical");
    assert_eq!(selected.physical_model, "upstream");
    assert!(registry.admit(&selected.admission).is_some());
    assert!(registry.resolve_route(&scope, &request(&scope, "empty", "friendly")).await.is_err());
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn initial_activation_rejects_alias_collision_for_declared_member() {
    let engine = engine(json!({"providers": {
        "virtual": {"members": ["physical"], "models": {"friendly": {"p*": "first", "*l": "second"}}}
    }}));
    assert!(engine.init().await.is_err());
}

#[tokio::test]
async fn dropping_engine_releases_registry_and_balancer() {
    let engine = engine(json!({"providers": {
        "virtual": {"members": ["physical"]}
    }}));
    engine.init().await.unwrap();
    let scope = engine.root_scope();
    let registry = scope.require_service::<ProviderRegistry>().unwrap();
    let balancer = scope.require_service::<crate::scheduler::Balancer>().unwrap();
    let weak_registry = Arc::downgrade(&registry);
    let weak_balancer = Arc::downgrade(&balancer);
    drop(registry);
    drop(balancer);
    drop(scope);
    drop(engine);
    assert!(weak_registry.upgrade().is_none());
    assert!(weak_balancer.upgrade().is_none());
}
