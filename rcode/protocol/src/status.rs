// Spec: PROTO-API-09

use crate::SessionId;
use rcode_core::{CoreError, CoreResult, Scope};
use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};

/// Provides the value for one status bar item.
pub trait StatusBarItemProvider: Send + Sync {
    fn key(&self) -> &'static str;
    fn value(&self, scope: &Scope, session_id: Option<&SessionId>) -> Option<String>;
}

/// Thread-safe registry of status bar item providers.
#[derive(Default)]
pub struct StatusBarRegistry {
    providers: RwLock<Arc<BTreeMap<&'static str, Arc<dyn StatusBarItemProvider>>>>,
}

impl StatusBarRegistry {
    /// Creates an empty status bar registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a provider, rejecting duplicate item keys.
    pub fn register(&self, provider: Arc<dyn StatusBarItemProvider>) -> CoreResult<()> {
        let key = provider.key();
        let mut providers = self
            .providers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if providers.contains_key(key) {
            return Err(CoreError::External {
                extension: "rcode-protocol".to_string(),
                message: format!("duplicate status bar item key: {key}"),
            });
        }
        Arc::make_mut(&mut providers).insert(key, provider);
        Ok(())
    }

    /// Returns available status bar item values in key order.
    pub fn items(&self, scope: &Scope, session_id: Option<&SessionId>) -> BTreeMap<String, String> {
        let providers = self
            .providers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut items = BTreeMap::new();
        for (key, provider) in providers.iter() {
            if let Some(value) = provider.value(scope, session_id) {
                items.insert((*key).to_string(), value);
            }
        }
        items
    }
}
