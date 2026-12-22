//! Shared provider-registration extension for chatbot preset integration tests.

use rcode_core::{BoxFuture, CheckpointParticipation, CoreResult, Extension, Scope};
use rcode_protocol::{LlmProvider, ProviderRegistry};
use std::sync::Arc;

pub struct ProviderPlugin {
    name: String,
    provider_id: String,
    provider: Arc<dyn LlmProvider>,
}

impl ProviderPlugin {
    pub fn new(provider: Arc<dyn LlmProvider>) -> Self {
        let provider_id = provider.id().to_string();
        Self {
            name: format!("chatbot_test_provider_{provider_id}"),
            provider_id,
            provider,
        }
    }
}

impl Extension for ProviderPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn init<'life0, 'life1, 'async_trait>(
        &'life0 self,
        scope: &'life1 Scope,
    ) -> BoxFuture<'async_trait, CoreResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let registry =
                scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
            registry
                .declare_plugin(&self.provider_id)?
                .enable(Arc::clone(&self.provider))?;
            Ok(())
        })
    }
}
