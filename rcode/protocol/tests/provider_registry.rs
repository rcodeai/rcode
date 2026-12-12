//! `PROTO-ACC-04`: `ProviderRegistry` duplicate rejection, hot `upsert`, `remove`, and deterministic
//! listing (`PROTO-API-05`).
//!
//! CTR-INV-07: registries and provider stubs are per-test; no global state or I/O.

use async_trait::async_trait;
use futures_core::Stream;
use rcode_core::{CoreError, CoreResult, Scope};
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

#[test]
fn registration_lookup_and_listing_are_deterministic() {
    let registry = ProviderRegistry::new();
    assert!(registry.list().is_empty());
    assert!(registry.get("openai").is_none());

    registry.register(provider("openai")).expect("register");
    registry.register(provider("anthropic")).expect("register");

    assert_eq!(
        registry.list(),
        vec!["anthropic".to_string(), "openai".to_string()]
    );
    let registered = registry.get("openai").expect("registered");
    assert_eq!(registered.id(), "openai");
    assert!(registered.native_continuation().is_none());
}

#[test]
fn duplicate_ids_are_rejected_without_replacing() {
    let registry = ProviderRegistry::new();
    let original = provider("openai");
    registry.register(original.clone()).expect("first register");

    let duplicate = registry.register(provider("openai"));
    assert!(
        matches!(duplicate, Err(CoreError::External { .. })),
        "duplicate provider registration must fail with CoreError::External, got {duplicate:?}"
    );

    assert!(
        Arc::ptr_eq(&registry.get("openai").expect("original retained"), &original),
        "rejected duplicate must not replace the registered provider"
    );
    assert_eq!(registry.list(), vec!["openai".to_string()]);
}

#[test]
fn upsert_replaces_an_existing_provider() {
    let registry = ProviderRegistry::new();
    registry.register(provider("openai")).expect("register");

    let replacement = provider("openai");
    registry.upsert(replacement.clone());

    assert!(
        Arc::ptr_eq(
            &registry.get("openai").expect("replaced provider present"),
            &replacement
        ),
        "upsert must install the new handle"
    );
    assert_eq!(registry.list(), vec!["openai".to_string()]);
}

#[test]
fn upsert_adds_unknown_providers() {
    let registry = ProviderRegistry::new();
    registry.upsert(provider("local"));

    assert_eq!(registry.list(), vec!["local".to_string()]);
    assert_eq!(registry.get("local").expect("upserted").id(), "local");
}

#[test]
fn remove_returns_the_previous_handle_and_hides_it() {
    let registry = ProviderRegistry::new();
    let installed = provider("openai");
    registry.register(installed.clone()).expect("register");

    let removed = registry
        .remove("openai")
        .expect("removal returns the previous handle");
    assert!(Arc::ptr_eq(&removed, &installed));
    assert!(registry.get("openai").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.remove("openai").is_none());
}

#[test]
fn registry_can_be_shared_across_threads() {
    let registry = Arc::new(ProviderRegistry::new());
    let mut workers = Vec::new();

    for index in 0..4u32 {
        let registry = Arc::clone(&registry);
        workers.push(std::thread::spawn(move || {
            let id: &'static str = match index {
                0 => "alpha",
                1 => "beta",
                2 => "gamma",
                _ => "delta",
            };
            registry.register(provider(id)).expect("concurrent register");
        }));
    }

    for worker in workers {
        worker.join().expect("worker must not panic");
    }

    assert_eq!(
        registry.list(),
        vec![
            "alpha".to_string(),
            "beta".to_string(),
            "delta".to_string(),
            "gamma".to_string()
        ]
    );
}
