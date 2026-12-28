//! Provider account management contract and root registry.
//!
//! Spec: PAU-API-01..03

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Family {
    pub id: String,
    pub description: String,
    pub methods: Vec<Method>,
    pub accounts: Vec<Account>,
    pub status: String,
    pub challenge: Option<String>,
    pub can_reconcile: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Method {
    pub id: String,
    pub description: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Account {
    pub id: String,
    /// A concise distinguishing label suitable for completion descriptions.
    pub description: String,
    pub active: bool,
    /// Whether the account has pending registration recovery.
    pub pending_recovery: bool,
    /// Labeled details for active accounts in direct list results only.
    /// Completion snapshots must leave this empty.
    pub details: Vec<(String, String)>,
}

pub type AuthFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

/// Receives public instructions and exactly one terminal report for an admitted login.
pub trait AuthReporter: Send + Sync {
    fn challenge(&self, instructions: String);
    /// Reports success or failure; errors contain only public, sanitized content.
    fn finished(&self, result: Result<String, String>);
    /// Reports cancellation distinctly from failure.
    fn cancelled(&self);
}

/// An account family independent of physical provider activation.
pub trait ProviderAuth: Send + Sync {
    /// Returns the current nonblocking snapshot, including state loaded at startup.
    /// Account details are omitted from snapshots used for completion.
    fn snapshot(&self) -> Family;

    /// Refreshes family state on demand; only active accounts may contain details.
    fn list(&self) -> AuthFuture<'_, Family> {
        Box::pin(async move { Ok(self.snapshot()) })
    }

    /// Admits an attempt promptly; the reporter receives its eventual outcome.
    fn login(
        &self,
        account: Option<String>,
        method: Option<String>,
        reporter: Arc<dyn AuthReporter>,
    ) -> AuthFuture<'_, ()>;
    fn cancel(&self) -> AuthFuture<'_, ()>;
    fn logout(&self, account: String) -> AuthFuture<'_, String>;
    /// Returns whether this handler supports removing account registrations.
    fn can_remove(&self) -> bool { false }

    /// Removes exactly one registration, signing it out if active. Implementations
    /// revalidate the target and prevent delayed writers from restoring it. Outcomes
    /// distinguish unconfirmed remote revocation from local persistence failure.
    fn remove(&self, _account: String) -> AuthFuture<'_, String> {
        Box::pin(async { Err("Account removal is not supported".into()) })
    }
    fn reconcile(&self) -> AuthFuture<'_, ()>;
}

/// Root-scoped registry, stored via the root typed service API.
#[derive(Default)]
pub struct ProviderAuthRegistry {
    handlers: RwLock<BTreeMap<String, Arc<dyn ProviderAuth>>>,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(char::is_whitespace)
}

fn validate_family(family: &Family) -> Result<(), String> {
    if !valid_id(&family.id) || family.description.trim().is_empty() {
        return Err("Invalid family identifier or missing description".into());
    }
    let mut methods = HashSet::new();
    for method in &family.methods {
        if !valid_id(&method.id)
            || method.description.trim().is_empty()
            || !methods.insert(&method.id)
        {
            return Err("Invalid or duplicate method identifier or missing description".into());
        }
    }
    let mut accounts = HashSet::new();
    for account in &family.accounts {
        if !valid_id(&account.id)
            || account.description.trim().is_empty()
            || account.id == family.id
            || !accounts.insert(&account.id)
        {
            return Err("Invalid or ambiguous account identifier or missing description".into());
        }
    }
    Ok(())
}

/// Validates an optional method against the selected family.
pub fn validate_method(family: &Family, method: Option<&str>) -> Result<(), String> {
    match method {
        None => Ok(()),
        Some(id) if valid_id(id) && family.methods.iter().filter(|m| m.id == id).count() == 1 => {
            Ok(())
        }
        Some(_) => Err("Unknown or ambiguous authentication method".into()),
    }
}

impl ProviderAuthRegistry {
    /// Registers one handler under its stable family identifier.
    pub fn register(&self, handler: Arc<dyn ProviderAuth>) -> Result<(), String> {
        let family = handler.snapshot();
        validate_family(&family)?;
        loop {
            let existing: Vec<_> = self.handlers.read().expect("provider auth registry poisoned")
                .iter().map(|(id, handler)| (id.clone(), Arc::clone(handler))).collect();
            let mut identifiers: HashSet<&str> = HashSet::new();
            identifiers.insert(&family.id);
            identifiers.extend(family.accounts.iter().map(|account| account.id.as_str()));
            for (id, other) in &existing {
                let snapshot = other.snapshot();
                if snapshot.id != *id {
                    return Err("Provider family identifier changed".into());
                }
                validate_family(&snapshot)?;
                if identifiers.contains(snapshot.id.as_str())
                    || snapshot.accounts.iter().any(|account| identifiers.contains(account.id.as_str()))
                {
                    return Err("Duplicate or ambiguous provider identifier".into());
                }
            }
            let mut handlers = self.handlers.write().expect("provider auth registry poisoned");
            if handlers.len() != existing.len() {
                continue;
            }
            handlers.insert(family.id, handler);
            return Ok(());
        }
    }

    /// Returns handlers in stable family-ID order, without retaining the registry lock.
    pub fn handlers(&self) -> Vec<Arc<dyn ProviderAuth>> {
        self.handlers
            .read()
            .expect("provider auth registry poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// Resolves exactly one family or account, rejecting all ambiguous targets.
    pub fn resolve(&self, target: &str) -> Result<(Arc<dyn ProviderAuth>, Option<String>), String> {
        if !valid_id(target) {
            return Err("Invalid provider target".into());
        }
        let handlers: Vec<_> = self.handlers.read().expect("provider auth registry poisoned")
            .iter().map(|(id, handler)| (id.clone(), Arc::clone(handler))).collect();
        let mut found = None;
        for (registered_id, handler) in handlers {
            let family = handler.snapshot();
            if family.id != registered_id {
                return Err("Provider family identifier changed".into());
            }
            validate_family(&family)?;
            if family.id == target {
                if found.is_some() {
                    return Err("Ambiguous provider target".into());
                }
                found = Some((Arc::clone(&handler), None));
            }
            for account in &family.accounts {
                if account.id == target {
                    if found.is_some() {
                        return Err("Ambiguous provider target".into());
                    }
                    found = Some((Arc::clone(&handler), Some(account.id.clone())));
                }
            }
        }
        found.ok_or_else(|| "Unknown provider target".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Handler(RwLock<Family>);
    impl ProviderAuth for Handler {
        fn snapshot(&self) -> Family { self.0.read().unwrap().clone() }
        fn login(&self, _: Option<String>, _: Option<String>, _: Arc<dyn AuthReporter>) -> AuthFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }
        fn cancel(&self) -> AuthFuture<'_, ()> { Box::pin(async { Ok(()) }) }
        fn logout(&self, account: String) -> AuthFuture<'_, String> { Box::pin(async move { Ok(account) }) }
        fn reconcile(&self) -> AuthFuture<'_, ()> { Box::pin(async { Ok(()) }) }
    }

    fn family(id: &str, accounts: &[&str]) -> Family {
        Family {
            id: id.into(), description: format!("{id} family"),
            methods: vec![Method { id: "device".into(), description: "Device login".into() }],
            accounts: accounts.iter().map(|id| Account { id: (*id).into(), description: format!("{id} account"), ..Account::default() }).collect(),
            ..Family::default()
        }
    }
    fn handler(family: Family) -> Arc<Handler> { Arc::new(Handler(RwLock::new(family))) }

    #[test]
    fn rejects_duplicate_and_invalid_registration() {
        let registry = ProviderAuthRegistry::default();
        registry.register(handler(family("alpha", &["a"]))).unwrap();
        assert!(registry.register(handler(family("alpha", &[]))).is_err());
        assert!(registry.register(handler(family("", &[]))).is_err());
        assert!(registry.register(handler(family("beta", &["same", "same"]))).is_err());
        let mut invalid = family("beta", &[]);
        invalid.methods[0].description.clear();
        assert!(registry.register(handler(invalid)).is_err());
    }

    #[test]
    fn snapshots_are_owned_and_handlers_ordered() {
        let registry = ProviderAuthRegistry::default();
        let alpha = handler(family("alpha", &["a"]));
        registry.register(handler(family("beta", &[]))).unwrap();
        registry.register(alpha.clone()).unwrap();
        let handlers = registry.handlers();
        let before = handlers[0].snapshot();
        alpha.0.write().unwrap().status = "ready".into();
        assert_eq!(before.status, "");
        assert_eq!(handlers[0].snapshot().status, "ready");
        assert_eq!(handlers[1].snapshot().id, "beta");
    }

    #[test]
    fn validates_methods() {
        let mut family = family("alpha", &[]);
        assert!(validate_method(&family, None).is_ok());
        assert!(validate_method(&family, Some("device")).is_ok());
        assert!(validate_method(&family, Some("other")).is_err());
        family.methods.push(family.methods[0].clone());
        assert!(validate_method(&family, Some("device")).is_err());
    }

    #[test]
    fn resolves_only_unambiguous_current_targets() {
        let registry = ProviderAuthRegistry::default();
        let beta = handler(family("beta", &["b"]));
        registry.register(handler(family("alpha", &["a", "shared"]))).unwrap();
        assert!(registry.register(handler(family("gamma", &["shared"]))).is_err());
        registry.register(beta.clone()).unwrap();
        beta.0.write().unwrap().accounts.push(Account { id: "shared".into(), description: "Shared account".into(), ..Account::default() });
        assert_eq!(registry.resolve("alpha").unwrap().1, None);
        assert_eq!(registry.resolve("b").unwrap().1.as_deref(), Some("b"));
        assert!(registry.resolve("shared").is_err());
        assert!(registry.resolve("missing").is_err());
        beta.0.write().unwrap().accounts.push(Account { id: "alpha".into(), description: "Conflicting account".into(), ..Account::default() });
        assert!(registry.resolve("alpha").is_err());
    }
}
