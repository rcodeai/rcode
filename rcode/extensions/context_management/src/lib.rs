//! Scoped context management and bounded image normalization.
//!
//! Spec: CTX-API-01, CTX-API-06, PROTO-API-14
#![forbid(unsafe_code)]

mod config;
mod config_bindings;
mod images;
mod commands;
mod files;
mod planner;
mod state;
mod status;
mod manager;

use std::sync::Arc;
use rcode_core::{CoreResult, Extension, Scope};
use rcode_protocol::ContextManager;

pub(crate) struct Manager;

struct ContextManagementExtension;

/// Factory discovered by the extension composition system.
pub fn create_extension() -> CoreResult<Arc<dyn Extension>> {
    Ok(Arc::new(ContextManagementExtension))
}

#[async_trait::async_trait]
impl Extension for ContextManagementExtension {
    fn name(&self) -> &str { "context_management" }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        config_bindings::register(scope)?;
        commands::register(scope)?;
        files::register(scope)?;
        status::register(scope)?;
        let manager: Arc<dyn ContextManager> = Arc::new(Manager);
        scope.register_service::<dyn ContextManager>(manager)?;
        Ok(())
    }
}
