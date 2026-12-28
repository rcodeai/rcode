//! Session-affine virtual LLM providers.
//!
//! Spec: BAL-API-01..05, PROTO-API-05
#![forbid(unsafe_code)]

mod admin;
mod catalog;
mod commands;
mod config;
mod config_bindings;
mod scheduler;
#[cfg(test)]
mod config_tests;
#[cfg(test)]
mod engine_tests;

use std::sync::Arc;
use rcode_core::{CheckpointParticipation, CoreError, CoreResult, Extension, QuiescePhase, Scope};
use rcode_protocol::{BalanceService, ProviderDeclaration, ProviderRegistry, ProviderRouter};
use scheduler::Balancer;

const NAME: &str = "llm_balancer";

struct BalancerExtension;

/// Factory discovered by the extension composition system.
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(BalancerExtension))
}

#[async_trait::async_trait]
impl Extension for BalancerExtension {
    fn name(&self) -> &str { NAME }
    fn after(&self) -> &[&str] { &["llm_providers"] }
    fn checkpoint_participation(&self) -> CheckpointParticipation { CheckpointParticipation::Stateless }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        config_bindings::register(scope)?;
        let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
        let declaration = ProviderDeclaration::virtual_groups(
            |snapshot| {
                let config = config::parse(snapshot)?;
                config.providers.into_iter().map(|(id, group)| {
                    let identity = serde_json::to_string(&group).map_err(|_| CoreError::Config("llm_balancer: invalid group identity".into()))?;
                    Ok((id, identity))
                }).collect()
            },
            config::validate,
        );
        let owner = registry.claim_owner(NAME, declaration)?;
        let balancer = Arc::new(Balancer::new(scope.config_store().clone(), Arc::downgrade(&registry)));
        let router: Arc<dyn ProviderRouter> = balancer.clone();
        owner.install_router(router)?;
        let service: Arc<dyn BalanceService> = balancer.clone();
        scope.register_service::<dyn BalanceService>(service)?;
        scope.register_service(balancer)?;
        commands::register(scope)?;
        Ok(())
    }

    async fn post_init(&self, scope: &Scope) -> CoreResult<()> {
        scope.service::<ProviderRegistry>().ok_or_else(|| CoreError::Config("llm_balancer: provider registry unavailable".into()))?.publish_initial()
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        if let Some(balancer) = scope.service::<Balancer>() {
            match phase {
                QuiescePhase::StopIngress => balancer.stop_ingress(),
                QuiescePhase::DrainProducers => (),
                QuiescePhase::DrainObservers => balancer.seal_and_drain().await,
            }
        }
        Ok(())
    }

    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> {
        if let Some(balancer) = scope.service::<Balancer>() {
            balancer.stop_ingress();
            balancer.seal_and_drain().await;
        }
        Ok(())
    }
}
