//! `PROTO-ACC-04`: root-bound provider ownership, reservations, and atomic replacement.
//! Spec: `PROTO-API-05`.
//!
//! CTR-INV-07: registries and provider stubs are per-test; no global state or I/O.

use async_trait::async_trait;
use futures_core::Stream;
use rcode_core::{ConfigDocument, CoreError, CoreResult, Scope};
use rcode_protocol::{
    DialogMessage, FinishReason, LlmEventStream, LlmProvider, LlmRequest, LlmResponse,
    LlmStreamEvent, ProviderRegistry, TokenUsage,
};
use serde_json::Map;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

struct EmptyStream;

impl Stream for EmptyStream {
    type Item = CoreResult<LlmStreamEvent>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

struct StubProvider {
    id: &'static str,
}

#[async_trait]
impl LlmProvider for StubProvider {
    fn id(&self) -> &str {
        self.id
    }

    async fn complete(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmResponse> {
        Ok(LlmResponse {
            message: DialogMessage::assistant(self.id, Vec::new(), 1),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
            request_output_duration_ns: None,
            extra: Map::new(),
        })
    }

    async fn stream(&self, _scope: &Scope, _req: &LlmRequest) -> CoreResult<LlmEventStream> {
        Ok(Box::pin(EmptyStream))
    }
}

fn provider(id: &'static str) -> Arc<dyn LlmProvider> {
    Arc::new(StubProvider { id })
}
fn root_scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn registry(root: &Scope) -> Arc<ProviderRegistry> {
    root.get_or_init_service(|| Arc::new(ProviderRegistry::new(root)))
}


#[test]
fn configured_and_plugin_providers_are_listed_deterministically() {
    let root = root_scope();
    let registry = registry(&root);
    let configured = registry
        .claim_configured_owner()
        .expect("configured owner");
    configured
        .validate_ids(&["openai".to_string()])
        .expect("valid configured ID");
    configured
        .replace_all(vec![provider("openai")])
        .expect("install configured provider");

    let anthropic = registry
        .declare_plugin("anthropic")
        .expect("declare plugin provider");
    anthropic
        .enable(provider("anthropic"))
        .expect("enable plugin provider");

    assert_eq!(
        registry.list(),
        vec!["anthropic".to_string(), "openai".to_string()]
    );
    assert_eq!(registry.get("openai").expect("configured provider").id(), "openai");
    assert_eq!(
        registry
            .get("anthropic")
            .expect("enabled plugin provider")
            .id(),
        "anthropic"
    );
}

#[test]
fn hidden_plugin_reservations_reject_duplicates_and_configured_collisions() {
    let root = root_scope();
    let registry = registry(&root);
    let owner = registry
        .declare_plugin("reserved")
        .expect("declare plugin provider");
    assert_eq!(owner.id(), "reserved");
    assert!(registry.get("reserved").is_none());
    assert!(registry.list().is_empty());

    owner.disable().expect("disabled reservation remains valid");
    drop(owner);
    assert!(matches!(
        registry.declare_plugin("reserved"),
        Err(CoreError::External { .. })
    ));

    let configured = registry
        .claim_configured_owner()
        .expect("claim configured owner");
    assert!(matches!(
        configured.validate_ids(&["reserved".to_string()]),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        configured.replace_all(vec![provider("reserved")]),
        Err(CoreError::External { .. })
    ));
    assert!(registry.get("reserved").is_none());
    assert!(registry.list().is_empty());
}

#[test]
fn late_plugin_declaration_and_configured_claim_are_rejected() {
    let root = root_scope();
    let registry = registry(&root);
    root.config_store()
        .freeze_startup()
        .expect("freeze startup");

    assert!(matches!(
        registry.declare_plugin("late"),
        Err(CoreError::ConfigStoreStartupClosed { .. })
    ));
    assert!(matches!(
        registry.claim_configured_owner(),
        Err(CoreError::ConfigStoreStartupClosed { .. })
    ));
    assert!(registry.list().is_empty());
}

#[test]
fn disabled_plugin_reads_are_hidden_and_reservations_can_be_reenabled() {
    let root = root_scope();
    let registry = registry(&root);
    let owner = registry
        .declare_plugin("local")
        .expect("declare plugin provider");
    assert!(registry.get("local").is_none());
    assert!(registry.list().is_empty());

    let first = provider("local");
    owner
        .enable(Arc::clone(&first))
        .expect("enable plugin provider");
    let retained = registry.get("local").expect("enabled provider");
    owner.disable().expect("disable plugin provider");
    assert!(registry.get("local").is_none());
    assert!(registry.list().is_empty());
    assert!(Arc::ptr_eq(&retained, &first));

    let reenabled = provider("local");
    owner
        .enable(Arc::clone(&reenabled))
        .expect("re-enable plugin provider");
    assert!(Arc::ptr_eq(
        &registry.get("local").expect("re-enabled provider"),
        &reenabled
    ));
    assert!(matches!(
        owner.enable(provider("local")),
        Err(CoreError::External { .. })
    ));
}

#[test]
fn plugin_owner_rejects_mismatched_provider_ids_without_changing_state() {
    let root = root_scope();
    let registry = registry(&root);
    let owner = registry
        .declare_plugin("owned")
        .expect("declare plugin provider");

    assert!(matches!(
        owner.enable(provider("other")),
        Err(CoreError::External { .. })
    ));
    assert!(registry.get("owned").is_none());

    let installed = provider("owned");
    owner
        .enable(Arc::clone(&installed))
        .expect("enable matching provider");
    assert!(matches!(
        owner.replace(provider("other")),
        Err(CoreError::External { .. })
    ));
    assert!(Arc::ptr_eq(
        &registry.get("owned").expect("matching provider remains"),
        &installed
    ));
}

#[test]
fn configured_ids_must_be_nonempty_and_unique() {
    let root = root_scope();
    let registry = registry(&root);
    let configured = registry
        .claim_configured_owner()
        .expect("configured owner");

    assert!(matches!(
        configured.validate_ids(&[String::new()]),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        configured.validate_ids(&["same".to_string(), "same".to_string()]),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        configured.replace_all(vec![provider("same"), provider("same")]),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        configured.replace_all(vec![provider("")]),
        Err(CoreError::External { .. })
    ));
    assert!(registry.list().is_empty());
}

#[test]
fn owner_handles_are_registry_bound_and_collision_reload_is_atomic() {
    let root_a = root_scope();
    let registry_a = registry(&root_a);
    let plugin_a = registry_a
        .declare_plugin("shared")
        .expect("declare plugin in registry A");
    let configured_a = registry_a
        .claim_configured_owner()
        .expect("claim configured owner in registry A");
    drop(configured_a);
    assert!(matches!(
        registry_a.claim_configured_owner(),
        Err(CoreError::External { .. })
    ));

    let root_b = root_scope();
    let registry_b = registry(&root_b);
    let plugin_b = registry_b
        .declare_plugin("shared")
        .expect("declare plugin in registry B");
    let configured_b = registry_b
        .claim_configured_owner()
        .expect("claim configured owner in registry B");

    let provider_a = provider("shared");
    let provider_b = provider("shared");
    plugin_a
        .enable(Arc::clone(&provider_a))
        .expect("enable registry A provider");
    plugin_b
        .enable(Arc::clone(&provider_b))
        .expect("enable registry B provider");
    configured_b
        .replace_all(vec![provider("configured-b")])
        .expect("install initial configured provider");
    let retained_configured = registry_b
        .get("configured-b")
        .expect("initial configured provider");

    root_a
        .config_store()
        .freeze_startup()
        .expect("freeze registry A startup");
    root_b
        .config_store()
        .freeze_startup()
        .expect("freeze registry B startup");

    plugin_a.disable().expect("disable registry A provider");
    assert!(registry_a.get("shared").is_none());
    assert!(Arc::ptr_eq(
        &registry_b.get("shared").expect("registry B provider"),
        &provider_b
    ));
    assert!(!Arc::ptr_eq(
        &registry_b.get("shared").expect("registry B provider"),
        &provider_a
    ));

    assert!(matches!(
        configured_b.replace_all(vec![provider("new"), provider("shared")]),
        Err(CoreError::External { .. })
    ));
    assert!(registry_b.get("new").is_none());
    assert!(Arc::ptr_eq(
        &registry_b
            .get("configured-b")
            .expect("old configured provider remains"),
        &retained_configured
    ));
    assert!(Arc::ptr_eq(
        &registry_b.get("shared").expect("plugin provider remains"),
        &provider_b
    ));
    assert_eq!(
        registry_b.list(),
        vec!["configured-b".to_string(), "shared".to_string()]
    );
}

#[test]
fn registry_service_is_inherited_from_root_and_bound_to_its_startup_state() {
    let root = root_scope();
    let registry = registry(&root);
    let child = root.fork();
    let inherited = child.get_or_init_service::<ProviderRegistry, _>(|| {
        panic!("child must inherit the root provider registry")
    });
    assert!(Arc::ptr_eq(&registry, &inherited));

    root.config_store()
        .freeze_startup()
        .expect("freeze root startup");
    assert!(matches!(
        inherited.declare_plugin("late"),
        Err(CoreError::ConfigStoreStartupClosed { .. })
    ));
}

#[test]
fn owner_handles_fail_after_the_registry_is_dropped() {
    let (plugin, configured) = {
        let root = root_scope();
        let registry = registry(&root);
        (
            registry
                .declare_plugin("orphan")
                .expect("declare plugin provider"),
            registry
                .claim_configured_owner()
                .expect("claim configured owner"),
        )
    };

    assert!(matches!(
        plugin.enable(provider("orphan")),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        plugin.replace(provider("orphan")),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        plugin.disable(),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        configured.validate_ids(&["orphan".to_string()]),
        Err(CoreError::External { .. })
    ));
    assert!(matches!(
        configured.replace_all(vec![provider("orphan")]),
        Err(CoreError::External { .. })
    ));
}
