use rcode_vault_contract::{Vault, VaultError, VaultFuture, VaultKey, VaultValue};
use std::sync::Arc;

struct PendingVault;

impl Vault for PendingVault {
    fn get<'a>(&'a self, _key: &'a VaultKey) -> VaultFuture<'a, Option<VaultValue>> {
        Box::pin(std::future::pending())
    }

    fn put<'a>(&'a self, _key: &'a VaultKey, _value: VaultValue) -> VaultFuture<'a, ()> {
        Box::pin(std::future::pending())
    }

    fn delete<'a>(&'a self, _key: &'a VaultKey) -> VaultFuture<'a, bool> {
        Box::pin(std::future::pending())
    }

    fn get_or_create<'a>(
        &'a self,
        _key: &'a VaultKey,
        _candidate: VaultValue,
    ) -> VaultFuture<'a, VaultValue> {
        Box::pin(std::future::pending())
    }
}

#[test]
fn vault_is_object_safe_and_all_operation_futures_are_send() {
    fn assert_send<T: Send>(value: T) {
        drop(value);
    }

    let vault: Arc<dyn Vault> = Arc::new(PendingVault);
    let key = VaultKey::new("contract-test", "entry").unwrap();

    assert_send(vault.get(&key));
    assert_send(vault.put(&key, VaultValue::new(vec![1]).unwrap()));
    assert_send(vault.delete(&key));
    assert_send(vault.get_or_create(&key, VaultValue::new(vec![2]).unwrap()));
}

#[test]
fn key_components_obey_their_validation_boundaries() {
    assert!(VaultKey::new("n", "x").is_ok());
    let max_component = "a".repeat(128);
    assert!(VaultKey::new(&max_component, &max_component).is_ok());

    let too_long = "a".repeat(129);
    let invalid = ["", "a/b", "a b", "a\\b", "a:b", "café", "🔑"];
    for component in invalid {
        assert!(matches!(VaultKey::new(component, "valid"), Err(VaultError::InvalidInput)));
        assert!(matches!(VaultKey::new("valid", component), Err(VaultError::InvalidInput)));
    }
    assert!(matches!(VaultKey::new(&too_long, "valid"), Err(VaultError::InvalidInput)));
    assert!(matches!(VaultKey::new("valid", &too_long), Err(VaultError::InvalidInput)));
}

#[test]
fn key_identity_preserves_namespace_and_case() {
    let namespaced = VaultKey::new("a", "bc").unwrap();
    let concatenation_collision = VaultKey::new("ab", "c").unwrap();
    let different_case = VaultKey::new("A", "bc").unwrap();

    assert_ne!(namespaced, concatenation_collision);
    assert_ne!(namespaced, different_case);
    assert_eq!(namespaced.namespace(), "a");
    assert_eq!(namespaced.name(), "bc");
}

#[test]
fn vault_values_enforce_bounds_and_expose_only_the_borrowed_bytes() {
    let value = VaultValue::new(b"contract-secret-payload".to_vec()).unwrap();
    assert_eq!(value.expose(), b"contract-secret-payload");

    assert!(matches!(VaultValue::new(Vec::new()), Err(VaultError::InvalidInput)));
    assert!(matches!(
        VaultValue::new(vec![0; 1024 * 1024 + 1]),
        Err(VaultError::InvalidInput)
    ));
    assert!(VaultValue::new(vec![0; 1024 * 1024]).is_ok());
}

#[test]
fn formatting_redacts_keys_values_and_errors() {
    let key = VaultKey::new("private-namespace", "private-name").unwrap();
    let value = VaultValue::new(b"private-value-bytes".to_vec()).unwrap();
    let key_debug = format!("{key:?}");
    let namespace_len = key.namespace().len().to_string();
    let name_len = key.name().len().to_string();
    assert!(!key_debug.contains(&namespace_len));
    assert!(!key_debug.contains(&name_len));
    let value_debug = format!("{value:?}");

    let value_len = value.expose().len().to_string();
    assert!(!value_debug.contains(&value_len));
    assert!(!key_debug.contains("private-name"));
    assert!(!value_debug.contains("private-value-bytes"));
    assert!(!value_debug.contains("20"));

    let error = VaultError::InvalidInput;
    let debug = format!("{error:?}");
    let display = error.to_string();
    assert_eq!(debug, "InvalidInput");
    assert_eq!(display, "invalid vault input");
    let errors = [
        VaultError::InvalidInput,
        VaultError::Unavailable,
        VaultError::Locked,
        VaultError::Denied,
        VaultError::UnsafeStorage,
        VaultError::Busy,
        VaultError::Corrupt,
        VaultError::UnsupportedVersion,
        VaultError::Io,
        VaultError::OutcomeUnknown,
    ];
    for error in errors {
        let debug = format!("{error:?}");
        let display = error.to_string();
        assert!(!debug.contains("private"));
        assert!(!display.contains("private"));
        assert!(std::error::Error::source(&error).is_none());
    }
    assert!(!debug.contains("private"));
    assert!(!display.contains("private"));
    assert!(std::error::Error::source(&error).is_none());
}
