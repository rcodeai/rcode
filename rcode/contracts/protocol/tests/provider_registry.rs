//! Provider owner declaration and atomic publication tests (`PROTO-API-05`).
use async_trait::async_trait;
use futures_core::Stream;
use rcode_core::{ConfigDocument, CoreError, CoreResult, Scope};
use rcode_protocol::{DialogMessage, FinishReason, InvocationRetryPolicy, LlmEventStream, LlmProvider, LlmRequest, LlmResponse, LlmStreamEvent, ModelCatalogProducer, ModelCatalogSnapshot, ModelCatalogStatus, ModelSpec, ProviderAdmission, ProviderDeclaration, ProviderFailure, ProviderModelCatalog, ProviderRegistry, ProviderRouter, RouteFeedback, RouteOutcome, RoutePreference, RouteRequest, RouteSelection, SessionId, TokenUsage};
use serde_json::Map;
use std::{future::Future, pin::Pin, sync::{atomic::{AtomicUsize, Ordering}, mpsc, Arc, Mutex, Weak}, task::{Context, Poll, Wake, Waker}, time::Duration};

struct NoopWake;
impl Wake for NoopWake { fn wake(self: Arc<Self>) {} }
fn poll_ready<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(NoopWake));
    let mut context = Context::from_waker(&waker);
    match std::pin::pin!(future).as_mut().poll(&mut context) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("operation must complete immediately"),
    }
}

struct EmptyStream;
impl Stream for EmptyStream {
    type Item = CoreResult<LlmStreamEvent>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> { Poll::Ready(None) }
}
struct StubProvider { id: &'static str }
#[async_trait]
impl LlmProvider for StubProvider {
    fn id(&self) -> &str { self.id }
    async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> {
        Ok(LlmResponse { message: DialogMessage::assistant(self.id, Vec::new(), 1), finish_reason: FinishReason::Stop, usage: TokenUsage::default(), request_output_duration_ns: None, extra: Map::new() })
    }
    async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> { Ok(Box::pin(EmptyStream)) }
}
fn provider(id: &'static str) -> Arc<dyn LlmProvider> { Arc::new(StubProvider { id }) }

#[test]
fn replacement_is_atomic_and_stale_activation_is_rejected() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    let owner = registry.claim_owner("owner", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
    registry.publish_initial().unwrap();
    let generation = registry.generation();
    let first = provider("a");
    owner.replace_all(generation, vec![first.clone()]).unwrap();
    assert!(owner.replace_all(generation, vec![provider("a"), provider("foreign")]).is_err());
    assert!(Arc::ptr_eq(&first, &registry.get("a").unwrap()));
    assert!(owner.replace_all(generation + 1, vec![provider("b")]).is_err());
    assert_eq!(registry.list(), vec!["a"]);
    let admission = registry.capture_owners("a", "a").unwrap();
    let replacement = provider("a");
    owner.replace_all(generation, vec![replacement.clone()]).unwrap();
    assert!(registry.admit(&admission).is_none());
    assert!(Arc::ptr_eq(&registry.admit_pinned(&admission).unwrap(), &first));
    owner.replace_all(generation, vec![first.clone()]).unwrap();
    assert!(registry.admit(&admission).is_none());
    owner.replace_all(generation, vec![]).unwrap();
    assert!(registry.admit_pinned(&admission).is_none());
}

#[test]
fn duplicate_declarations_are_rejected_before_publication() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    registry.claim_owner("one", ProviderDeclaration::fixed(vec!["same".into()])).unwrap();
    registry.claim_owner("two", ProviderDeclaration::fixed(vec!["same".into()])).unwrap();
    assert!(registry.publish_initial().is_err());
    assert_eq!(registry.generation(), 0);
    assert!(registry.list().is_empty());
}

#[test]
fn reload_transfers_ownership_atomically_and_fences_old_admission() {
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    let first = registry.claim_owner("first", ProviderDeclaration::physical(|snapshot| {
        let transfer = snapshot.raw_section("transfer").and_then(|v| v.as_bool()).unwrap_or(false);
        Ok(if transfer { vec![] } else { vec![("shared".into(), "first".into())] })
    })).unwrap();
    let second = registry.claim_owner("second", ProviderDeclaration::physical(|snapshot| {
        let transfer = snapshot.raw_section("transfer").and_then(|v| v.as_bool()).unwrap_or(false);
        let conflict = snapshot.raw_section("conflict").and_then(|v| v.as_bool()).unwrap_or(false);
        Ok(if transfer || conflict { vec![("shared".into(), "second".into())] } else { vec![] })
    })).unwrap();
    registry.publish_initial().unwrap();
    first.replace_all(registry.generation(), vec![provider("shared")]).unwrap();
    let old = registry.capture_owners("shared", "shared").unwrap();
    root.config_store().freeze_startup().unwrap();

    let mut conflict = ConfigDocument::new();
    conflict.insert("conflict".into(), true.into());
    assert!(poll_ready(authority.propose_reload(&root, conflict)).is_err());
    assert!(registry.admit(&old).is_some());

    let mut transfer = ConfigDocument::new();
    transfer.insert("transfer".into(), true.into());
    poll_ready(authority.propose_reload(&root, transfer)).unwrap();
    assert!(registry.admit(&old).is_none());
    assert!(registry.get("shared").is_none());
    second.replace_all(registry.generation(), vec![provider("shared")]).unwrap();
    assert!(registry.admit(&old).is_none());
    assert!(registry.get("shared").is_some());
}

#[test]
fn direct_route_distinguishes_fresh_and_pinned_admission() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    let owner = registry.claim_owner("owner", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
    registry.publish_initial().unwrap();
    let original = provider("a");
    owner.replace_all(registry.generation(), vec![original.clone()]).unwrap();
    let request = RouteRequest {
        session_id: SessionId("session".into()),
        logical: ModelSpec { provider: "a".into(), model: "model".into(), thinking_level: None },
        preferences: Vec::new(),
        excluded_members: Vec::new(),
        physical_candidates: vec!["a".into()],
    };
    let route = poll_ready(registry.resolve_route(&root, &request)).unwrap();
    assert_eq!(route.physical_provider, "a");
    assert_eq!(route.physical_model, "model");
    assert!(route.routed.is_none());
    let replacement = provider("a");
    owner.replace_all(registry.generation(), vec![replacement.clone()]).unwrap();
    assert!(registry.admit(&route.admission).is_none());
    assert!(Arc::ptr_eq(&registry.admit_pinned(&route.admission).unwrap(), &original));
}

struct TestRouter;
#[async_trait]
impl ProviderRouter for TestRouter {
    async fn resolve(&self, _: &Scope, _: &RouteRequest) -> CoreResult<RouteSelection> {
        Err(CoreError::Config("not used".into()))
    }
    fn feedback(&self, _: &RouteSelection, _: &ProviderFailure, _: Option<&str>) -> RouteFeedback { RouteFeedback::OrdinaryRetry }
    fn settle(&self, _: &RouteSelection, _: Option<u64>) {}
    fn project_catalog(&self, _: &str, _: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog> { None }
    fn catalog_members(&self, _: &str) -> Vec<String> { vec!["a".into()] }
}

#[test]
fn group_revision_fences_fresh_but_preserves_pinned_admission() {
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    let physical = registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |snapshot| {
            let revision = snapshot.raw_section("revision").and_then(|v| v.as_str()).unwrap_or("one");
            Ok(vec![("group".into(), revision.into())])
        },
        |_, _| Ok(()),
    )).unwrap();
    group.install_router(Arc::new(TestRouter)).unwrap();
    registry.publish_initial().unwrap();
    physical.replace_all(registry.generation(), vec![provider("a")]).unwrap();
    let admission = registry.capture_owners("group", "a").unwrap();
    root.config_store().freeze_startup().unwrap();
    let mut changed = ConfigDocument::new();
    changed.insert("revision".into(), "two".into());
    poll_ready(authority.propose_reload(&root, changed)).unwrap();
    assert!(registry.admit(&admission).is_none());
    assert!(registry.admit_pinned(&admission).is_some());
    let mut restored = ConfigDocument::new();
    restored.insert("revision".into(), "one".into());
    poll_ready(authority.propose_reload(&root, restored)).unwrap();
    assert!(registry.admit(&admission).is_none());
    assert!(registry.admit_pinned(&admission).is_some());
}

struct ReentrantDrop {
    registry: Weak<ProviderRegistry>,
    dropped: mpsc::Sender<()>,
}
impl Drop for ReentrantDrop {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() { let _ = registry.list(); }
        let _ = self.dropped.send(());
    }
}
#[async_trait]
impl LlmProvider for ReentrantDrop {
    fn id(&self) -> &str { "a" }
    async fn complete(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::Config("not used".into()))
    }
    async fn stream(&self, _: &Scope, _: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::Config("not used".into()))
    }
}

#[test]
fn reload_retires_provider_after_commit_without_registry_lock() {
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let registry = Arc::new(ProviderRegistry::new(&root));
    let owner = registry.claim_owner("owner", ProviderDeclaration::physical(|snapshot| {
        let identity = snapshot.raw_section("revision").and_then(|v| v.as_str()).unwrap_or("one");
        Ok(vec![("a".into(), identity.into())])
    })).unwrap();
    registry.publish_initial().unwrap();
    let (sent, received) = mpsc::channel();
    owner.replace_all(registry.generation(), vec![Arc::new(ReentrantDrop {
        registry: Arc::downgrade(&registry), dropped: sent,
    })]).unwrap();
    let (wake_tx, wake_rx) = mpsc::channel();
    let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || { let _ = wake_tx.send(()); });
    registry.watch_model_catalog(&wake);
    root.config_store().freeze_startup().unwrap();
    let mut changed = ConfigDocument::new();
    changed.insert("revision".into(), "two".into());
    poll_ready(authority.propose_reload(&root, changed)).unwrap();
    wake_rx.recv_timeout(Duration::from_secs(2)).expect("commit signals before retired destruction");
    assert!(received.try_recv().is_err());
    registry.collect_retired();
    received.recv_timeout(Duration::from_secs(2)).expect("retired provider destructor can reenter registry");
    assert!(registry.get("a").is_none());
}

#[test]
fn admission_and_candidate_are_bound_to_their_root() {
    let first_root = Scope::new_root(ConfigDocument::new());
    let second_root = Scope::new_root(ConfigDocument::new());
    let first = ProviderRegistry::new(&first_root);
    let second = ProviderRegistry::new(&second_root);
    let first_owner = first.claim_owner("owner", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
    let second_owner = second.claim_owner("owner", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
    first.publish_initial().unwrap();
    second.publish_initial().unwrap();
    first_owner.replace_all(first.generation(), vec![provider("a")]).unwrap();
    second_owner.replace_all(second.generation(), vec![provider("a")]).unwrap();
    let candidates = first.capture_routes("a").unwrap();
    let admission = first.capture_route(&candidates, "a").unwrap();
    assert!(second.capture_route(&candidates, "a").is_none());
    assert!(second.admit(&admission).is_none());
    assert!(second.admit_pinned(&admission).is_none());
}

#[test]
fn same_owner_revision_keeps_pinned_handle_after_reactivation() {
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    let owner = registry.claim_owner("owner", ProviderDeclaration::physical(|snapshot| {
        let identity = snapshot.raw_section("revision").and_then(|v| v.as_str()).unwrap_or("one");
        Ok(vec![("a".into(), identity.into())])
    })).unwrap();
    registry.publish_initial().unwrap();
    let original = provider("a");
    owner.replace_all(registry.generation(), vec![original.clone()]).unwrap();
    let admission = registry.capture_owners("a", "a").unwrap();
    root.config_store().freeze_startup().unwrap();
    let mut changed = ConfigDocument::new();
    changed.insert("revision".into(), "two".into());
    poll_ready(authority.propose_reload(&root, changed)).unwrap();
    assert!(registry.admit_pinned(&admission).is_none());
    owner.replace_all(registry.generation(), vec![provider("a")]).unwrap();
    assert!(registry.admit(&admission).is_none());
    assert!(Arc::ptr_eq(&registry.admit_pinned(&admission).unwrap(), &original));
}

fn catalog_row(id: &str) -> ProviderModelCatalog {
    ProviderModelCatalog {
        provider_id: id.into(), status: ModelCatalogStatus::Unsupported,
        generation: None, models: Vec::new(), refreshed_at_ms: None,
    }
}

struct CatalogRouter {
    on_project: Option<Arc<dyn Fn() + Send + Sync>>,
    on_resolve: Option<Arc<dyn Fn() + Send + Sync>>,
    selected: &'static str,
    settled: Arc<AtomicUsize>,
}
#[async_trait]
impl ProviderRouter for CatalogRouter {
    async fn resolve(&self, _: &Scope, request: &RouteRequest) -> CoreResult<RouteSelection> {
        if let Some(callback) = &self.on_resolve { callback(); }
        Ok(RouteSelection {
            physical_provider: self.selected.into(), physical_model: "model".into(),
            thinking_level: request.logical.thinking_level.clone(),
            effective_window: None,
            outcome: RouteOutcome { group_id: "group".into(), member_id: self.selected.into(), model: "model".into(), generation: 1, activation_identity: "identity".into(), account_identity: None, revision: 1 },
            retry_policy: InvocationRetryPolicy::default(),
            cooldown_secs: 0,
            respect_retry_after: false,
            preference: RoutePreference { group: "group".into(), model: None, member: self.selected.into() },
            reservation: 1,
        })
    }
    fn feedback(&self, _: &RouteSelection, _: &ProviderFailure, _: Option<&str>) -> RouteFeedback { RouteFeedback::OrdinaryRetry }
    fn settle(&self, _: &RouteSelection, revision: Option<u64>) { if revision.is_none() { self.settled.fetch_add(1, Ordering::SeqCst); } }
    fn project_catalog(&self, id: &str, _: &ModelCatalogSnapshot) -> Option<ProviderModelCatalog> {
        if let Some(callback) = &self.on_project { callback(); }
        Some(catalog_row(id))
    }
    fn catalog_members(&self, _: &str) -> Vec<String> { vec!["b".into(), "a".into(), "a".into()] }
}

struct GuardedCatalog {
    registry: Arc<ProviderRegistry>,
    calls: Arc<Mutex<Vec<String>>>,
    on_refresh: Option<Arc<dyn Fn() + Send + Sync>>,
}
#[async_trait]
impl ModelCatalogProducer for GuardedCatalog {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        ModelCatalogSnapshot { providers: vec![catalog_row("a"), catalog_row("b")] }
    }
    async fn refresh(&self, _: &Scope, _: Option<&str>) -> CoreResult<ModelCatalogSnapshot> { Ok(self.snapshot()) }
    async fn refresh_current(&self, _: &Scope, id: &str, admission: &ProviderAdmission) -> CoreResult<ModelCatalogSnapshot> {
        if admission.physical_id() != id || self.registry.admit(admission).is_none() { return Ok(ModelCatalogSnapshot::default()); }
        self.calls.lock().unwrap().push(id.into());
        if let Some(callback) = &self.on_refresh { callback(); }
        Ok(ModelCatalogSnapshot { providers: vec![catalog_row(id)] })
    }
}

#[test]
fn projection_discards_a_view_replaced_during_router_callback() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = Arc::new(ProviderRegistry::new(&root));
    let physical = Arc::new(registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into()])).unwrap());
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |_| Ok(vec![("group".into(), "one".into())]), |_, _| Ok(())
    )).unwrap();
    registry.publish_initial().unwrap();
    physical.replace_all(registry.generation(), vec![provider("a")]).unwrap();
    let generation = registry.generation();
    let callback_owner = physical.clone();
    group.install_router(Arc::new(CatalogRouter {
        on_project: Some(Arc::new(move || { callback_owner.replace_all(generation, vec![provider("a")]).unwrap(); })),
        on_resolve: None, selected: "a", settled: Arc::new(AtomicUsize::new(0)),
    })).unwrap();
    assert!(registry.model_catalog_snapshot().providers.is_empty());
}

#[test]
fn targeted_group_refresh_deduplicates_and_fences_members() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = Arc::new(ProviderRegistry::new(&root));
    let physical = Arc::new(registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap());
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |_| Ok(vec![("group".into(), "one".into())]), |_, _| Ok(())
    )).unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let implementation = Arc::new(GuardedCatalog { registry: registry.clone(), calls: calls.clone(), on_refresh: None });
    let producer: Arc<dyn ModelCatalogProducer> = implementation;
    physical.install_catalog(Arc::downgrade(&producer)).unwrap();
    group.install_router(Arc::new(CatalogRouter { on_project: None, on_resolve: None, selected: "a", settled: Arc::new(AtomicUsize::new(0)) })).unwrap();
    registry.publish_initial().unwrap();
    physical.replace_all(registry.generation(), vec![provider("a"), provider("b")]).unwrap();
    let result = poll_ready(registry.refresh_model_catalog(&root, Some("group"))).unwrap();
    assert_eq!(*calls.lock().unwrap(), vec!["a", "b"]);
    assert_eq!(result.providers, vec![catalog_row("group")]);
}

#[test]
fn rejected_router_selections_settle_their_reservation() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = ProviderRegistry::new(&root);
    let physical = registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into()])).unwrap();
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |_| Ok(vec![("group".into(), "one".into())]), |_, _| Ok(())
    )).unwrap();
    let settled = Arc::new(AtomicUsize::new(0));
    group.install_router(Arc::new(CatalogRouter { on_project: None, on_resolve: None, selected: "foreign", settled: settled.clone() })).unwrap();
    registry.publish_initial().unwrap();
    physical.replace_all(registry.generation(), vec![provider("a")]).unwrap();
    let request = RouteRequest { session_id: SessionId("session".into()), logical: ModelSpec { provider: "group".into(), model: "model".into(), thinking_level: None }, preferences: Vec::new(), excluded_members: Vec::new(), physical_candidates: vec!["a".into()] };
    assert!(poll_ready(registry.resolve_route(&root, &request)).is_err());
    assert_eq!(settled.load(Ordering::SeqCst), 1);
}

#[test]
fn targeted_group_refresh_stops_when_group_revision_changes() {
    let (root, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let registry = Arc::new(ProviderRegistry::new(&root));
    let physical = registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap();
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |snapshot| {
            let revision = snapshot.raw_section("revision").and_then(|v| v.as_str()).unwrap_or("one");
            Ok(vec![("group".into(), revision.into())])
        }, |_, _| Ok(())
    )).unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let reload_root = root.clone();
    let implementation = Arc::new(GuardedCatalog {
        registry: registry.clone(), calls: calls.clone(),
        on_refresh: Some(Arc::new(move || {
            let mut changed = ConfigDocument::new();
            changed.insert("revision".into(), "two".into());
            poll_ready(authority.propose_reload(&reload_root, changed)).unwrap();
        })),
    });
    let producer: Arc<dyn ModelCatalogProducer> = implementation;
    physical.install_catalog(Arc::downgrade(&producer)).unwrap();
    group.install_router(Arc::new(CatalogRouter { on_project: None, on_resolve: None, selected: "a", settled: Arc::new(AtomicUsize::new(0)) })).unwrap();
    registry.publish_initial().unwrap();
    physical.replace_all(registry.generation(), vec![provider("a"), provider("b")]).unwrap();
    root.config_store().freeze_startup().unwrap();
    let result = poll_ready(registry.refresh_model_catalog(&root, Some("group"))).unwrap();
    assert_eq!(*calls.lock().unwrap(), vec!["a"]);
    assert!(result.providers.is_empty());
}

#[test]
fn stale_router_selection_settles_the_reservation() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = Arc::new(ProviderRegistry::new(&root));
    let physical = Arc::new(registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into()])).unwrap());
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |_| Ok(vec![("group".into(), "one".into())]), |_, _| Ok(())
    )).unwrap();
    registry.publish_initial().unwrap();
    let generation = registry.generation();
    physical.replace_all(generation, vec![provider("a")]).unwrap();
    let settled = Arc::new(AtomicUsize::new(0));
    let replace = physical.clone();
    group.install_router(Arc::new(CatalogRouter {
        on_project: None,
        on_resolve: Some(Arc::new(move || replace.replace_all(generation, vec![provider("a")]).unwrap())),
        selected: "a", settled: settled.clone(),
    })).unwrap();
    let request = RouteRequest { session_id: SessionId("session".into()), logical: ModelSpec { provider: "group".into(), model: "model".into(), thinking_level: None }, preferences: Vec::new(), excluded_members: Vec::new(), physical_candidates: vec!["a".into()] };
    assert!(poll_ready(registry.resolve_route(&root, &request)).is_err());
    assert_eq!(settled.load(Ordering::SeqCst), 1);
}

#[test]
fn targeted_group_refresh_does_not_refresh_replaced_later_member() {
    let root = Scope::new_root(ConfigDocument::new());
    let registry = Arc::new(ProviderRegistry::new(&root));
    let physical = Arc::new(registry.claim_owner("physical", ProviderDeclaration::fixed(vec!["a".into(), "b".into()])).unwrap());
    let group = registry.claim_owner("group-owner", ProviderDeclaration::virtual_groups(
        |_| Ok(vec![("group".into(), "one".into())]), |_, _| Ok(())
    )).unwrap();
    let a = provider("a");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let replace = physical.clone();
    let registry_for_refresh = registry.clone();
    let a_for_refresh = a.clone();
    let implementation = Arc::new(GuardedCatalog {
        registry: registry.clone(), calls: calls.clone(),
        on_refresh: Some(Arc::new(move || {
            replace.replace_all(registry_for_refresh.generation(), vec![a_for_refresh.clone(), provider("b")]).unwrap();
        })),
    });
    let producer: Arc<dyn ModelCatalogProducer> = implementation;
    physical.install_catalog(Arc::downgrade(&producer)).unwrap();
    group.install_router(Arc::new(CatalogRouter { on_project: None, on_resolve: None, selected: "a", settled: Arc::new(AtomicUsize::new(0)) })).unwrap();
    registry.publish_initial().unwrap();
    physical.replace_all(registry.generation(), vec![a, provider("b")]).unwrap();
    let result = poll_ready(registry.refresh_model_catalog(&root, Some("group"))).unwrap();
    assert_eq!(*calls.lock().unwrap(), vec!["a"]);
    assert!(result.providers.is_empty());
}

#[test]
fn model_discovery_capability_defaults_to_unsupported_and_round_trips() {
    use rcode_protocol::ModelDiscoveryCapability;

    assert_eq!(ModelDiscoveryCapability::default(), ModelDiscoveryCapability::Unsupported);
    assert_eq!(provider("legacy").model_discovery(), ModelDiscoveryCapability::Unsupported);

    for (capability, expected) in [
        (ModelDiscoveryCapability::Unsupported, "\"unsupported\""),
        (ModelDiscoveryCapability::ExplicitOnly, "\"explicit_only\""),
        (ModelDiscoveryCapability::AutoDiscover, "\"auto_discover\""),
    ] {
        let encoded = serde_json::to_string(&capability).unwrap();
        assert_eq!(encoded, expected);
        let decoded: ModelDiscoveryCapability = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, capability);
    }
}
