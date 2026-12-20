use std::collections::HashMap;

use std::sync::Arc;

use keyring_core::{CredentialStore, Entry, Error as KeyringError};
use rcode_vault_contract::VaultError;
use windows_sys::Win32::Foundation::{
    GetLastError, ERROR_ACCESS_DENIED, ERROR_CALL_NOT_IMPLEMENTED, ERROR_NOT_SUPPORTED,
};
use windows_sys::Win32::Security::Credentials::{
    CredGetSessionTypes, CRED_PERSIST_ENTERPRISE, CRED_PERSIST_LOCAL_MACHINE,
    CRED_PERSIST_NONE, CRED_PERSIST_SESSION, CRED_TYPE_GENERIC, CRED_TYPE_MAXIMUM,
};

use zeroize::Zeroizing;

use windows_native_keyring_store::Store;

const APPLICATION: &str = "rcode-vault.master.v1";
const HEX: &[u8; 16] = b"0123456789abcdef";

impl super::SystemStore for super::Platform {
    fn available(&self) -> Result<bool, VaultError> {
        Ok(credential_persistence()?.is_some())
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        let store = store()?;

        let persistence = credential_persistence()?.ok_or(VaultError::Unavailable)?;
        let entry = entry_with_persistence(&store, id, persistence)?;
        match entry.get_secret() {
            Ok(existing) => {
                drop(Zeroizing::new(existing));
                return Err(VaultError::UnsafeStorage);
            }
            Err(KeyringError::NoEntry) => {}
            Err(error) => return Err(map_error(error)),
        }

        match entry.set_secret(key) {
            Ok(()) => confirm_created(&entry, key),
            Err(write_error) => match read_secret(&entry) {
                Ok(existing) if existing.as_slice() == key => Ok(()),
                Ok(_) => Err(VaultError::UnsafeStorage),
                Err(KeyringError::NoEntry) => Err(map_error(write_error)),
                Err(read_error) => {
                    let _ = map_error(read_error);
                    Err(VaultError::OutcomeUnknown)
                }
            },
        }
    }

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        let store = store()?;
        let entry = entry(&store, id)?;
        read_optional(&entry)?.ok_or(VaultError::Unavailable)
    }

    fn load_optional(
        &self,
        id: &[u8; 32],
    ) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        let store = store()?;
        let entry = entry(&store, id)?;
        read_optional(&entry)
    }

    fn delete_if_matches(
        &self,
        id: &[u8; 32],
        expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        let store = store()?;
        let entry = entry(&store, id)?;
        match read_secret(&entry) {
            Ok(secret) => {
                if secret.len() != 32 {
                    return Err(VaultError::Corrupt);
                }
                if secret.as_slice() != &expected[..] {
                    return Err(VaultError::UnsafeStorage);
                }
            }
            Err(KeyringError::NoEntry) => return Ok(()),
            Err(error) => return Err(map_error(error)),
        }

        match entry.delete_credential() {
            Ok(()) => verify_deleted(&entry, expected),
            Err(delete_error) => match read_secret(&entry) {
                Err(KeyringError::NoEntry) => Ok(()),
                Ok(secret) if secret.len() == 32 && secret.as_slice() == &expected[..] => {
                    match delete_error {
                        KeyringError::NoStorageAccess(_) => Err(VaultError::Denied),
                        KeyringError::NotSupportedByStore(_) => Err(VaultError::Unavailable),
                        KeyringError::TooLong(_, _) | KeyringError::Invalid(_, _) => {
                            Err(VaultError::InvalidInput)
                        }
                        _ => Err(VaultError::OutcomeUnknown),
                    }
                }
                Ok(_) => Err(VaultError::UnsafeStorage),
                Err(_) => Err(VaultError::OutcomeUnknown),
            },
        }
    }
}

fn read_optional(entry: &Entry) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
    match read_secret(entry) {
        Ok(secret) => {
            if secret.len() != 32 {
                return Err(VaultError::Corrupt);
            }
            let mut key = Zeroizing::new([0_u8; 32]);
            key.copy_from_slice(&secret);
            Ok(Some(key))
        }
        Err(KeyringError::NoEntry) => Ok(None),
        Err(error) => Err(map_error(error)),
    }
}

fn verify_deleted(entry: &Entry, expected: &[u8; 32]) -> Result<(), VaultError> {
    match read_secret(entry) {
        Err(KeyringError::NoEntry) => Ok(()),
        Ok(secret) if secret.len() == 32 && secret.as_slice() == &expected[..] => {
            Err(VaultError::OutcomeUnknown)
        }
        Ok(_) => Err(VaultError::UnsafeStorage),
        Err(_) => Err(VaultError::OutcomeUnknown),
    }
}

fn credential_persistence() -> Result<Option<&'static str>, VaultError> {
    let mut maximum = [0u32; CRED_TYPE_MAXIMUM as usize];
    if unsafe { CredGetSessionTypes(CRED_TYPE_MAXIMUM, maximum.as_mut_ptr()) } == 0 {
        return classify_api_error(unsafe { GetLastError() });
    }
    persistence_for(maximum[CRED_TYPE_GENERIC as usize])
}

fn persistence_for(maximum: u32) -> Result<Option<&'static str>, VaultError> {
    match maximum {
        CRED_PERSIST_NONE | CRED_PERSIST_SESSION => Err(VaultError::Denied),
        CRED_PERSIST_LOCAL_MACHINE | CRED_PERSIST_ENTERPRISE => Ok(Some("Local")),
        _ => Err(VaultError::Io),
    }
}

fn classify_api_error(code: u32) -> Result<Option<&'static str>, VaultError> {
    match code {
        ERROR_NOT_SUPPORTED | ERROR_CALL_NOT_IMPLEMENTED => Ok(None),
        ERROR_ACCESS_DENIED => Err(VaultError::Denied),
        _ => Err(VaultError::Io),
    }
}


fn store() -> Result<Arc<CredentialStore>, VaultError> {
    let store: Arc<CredentialStore> = Store::new().map_err(map_error)?;
    Ok(store)
}

fn entry(store: &Arc<CredentialStore>, id: &[u8; 32]) -> Result<Entry, VaultError> {
    let locator = locator(id);
    Entry::new_in_store(store, APPLICATION, &locator).map_err(map_error)
}
fn entry_with_persistence(
    store: &Arc<CredentialStore>,
    id: &[u8; 32],
    persistence: &str,
) -> Result<Entry, VaultError> {
    let target = locator(id);
    let modifiers = HashMap::from([("persistence", persistence)]);
    Entry::new_in_store_with_modifiers(store, APPLICATION, &target, &modifiers)
        .map_err(map_error)
}


fn locator(id: &[u8; 32]) -> String {
    let mut encoded = String::with_capacity(id.len() * 2);
    for byte in id {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn read_secret(entry: &Entry) -> Result<Zeroizing<Vec<u8>>, KeyringError> {
    entry.get_secret().map(Zeroizing::new)
}

fn confirm_created(entry: &Entry, key: &[u8; 32]) -> Result<(), VaultError> {
    match read_secret(entry) {
        Ok(secret) if secret.as_slice() == key => Ok(()),
        Ok(_) => Err(VaultError::UnsafeStorage),
        Err(error) => {
            let _ = map_error(error);
            Err(VaultError::OutcomeUnknown)
        }
    }
}

fn map_error(error: KeyringError) -> VaultError {
    match error {
        KeyringError::NoEntry | KeyringError::NotSupportedByStore(_) => VaultError::Unavailable,
        KeyringError::NoStorageAccess(_) => VaultError::Denied,
        KeyringError::PlatformFailure(_) | KeyringError::NoDefaultStore => VaultError::Io,
        KeyringError::BadEncoding(bytes) => {
            drop(Zeroizing::new(bytes));
            VaultError::Corrupt
        }
        KeyringError::BadDataFormat(bytes, _) => {
            drop(Zeroizing::new(bytes));
            VaultError::Corrupt
        }
        KeyringError::BadStoreFormat(_) | KeyringError::Ambiguous(_) => VaultError::Corrupt,
        KeyringError::TooLong(_, _) | KeyringError::Invalid(_, _) => VaultError::InvalidInput,
        _ => VaultError::Io,
    }
}

#[cfg(test)]
mod tests {
    use super::{classify_api_error, locator, map_error, persistence_for};
    use keyring_core::Error as KeyringError;
    use rcode_vault_contract::VaultError;
    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_CALL_NOT_IMPLEMENTED, ERROR_NOT_SUPPORTED,
    };
    use windows_sys::Win32::Security::Credentials::{
        CRED_PERSIST_ENTERPRISE, CRED_PERSIST_LOCAL_MACHINE, CRED_PERSIST_NONE,
        CRED_PERSIST_SESSION,
    };

    #[test]
    fn unsupported_credential_api_is_the_only_safe_fallback() {
        assert_eq!(classify_api_error(ERROR_NOT_SUPPORTED), Ok(None));
        assert_eq!(classify_api_error(ERROR_CALL_NOT_IMPLEMENTED), Ok(None));
        assert_eq!(
            classify_api_error(ERROR_ACCESS_DENIED),
            Err(VaultError::Denied)
        );
        assert_eq!(classify_api_error(u32::MAX), Err(VaultError::Io));
    }

    #[test]
    fn generic_credential_persistence_is_checked_without_fallback_on_policy_denial() {
        assert_eq!(
            persistence_for(CRED_PERSIST_NONE),
            Err(VaultError::Denied)
        );
        assert_eq!(
            persistence_for(CRED_PERSIST_SESSION),
            Err(VaultError::Denied)
        );
        assert_eq!(
            persistence_for(CRED_PERSIST_LOCAL_MACHINE),
            Ok(Some("Local"))
        );
        assert_eq!(
            persistence_for(CRED_PERSIST_ENTERPRISE),
            Ok(Some("Local"))
        );
        assert_eq!(persistence_for(u32::MAX), Err(VaultError::Io));
    }

    #[test]
    fn keyring_absence_is_distinct_from_unavailable_access() {
        assert_eq!(map_error(KeyringError::NoEntry), VaultError::Unavailable);
        assert_eq!(
            map_error(KeyringError::NoStorageAccess(Box::new(std::io::Error::other(
                "access denied",
            )))),
            VaultError::Denied,
        );
        assert_eq!(
            map_error(KeyringError::PlatformFailure(Box::new(std::io::Error::other(
                "platform error",
            )))),
            VaultError::Io,
        );
    }

    #[test]
    fn locator_is_fixed_width_and_uses_only_opaque_hex() {
        let encoded = locator(&[0xab; 32]);
        assert_eq!(encoded.len(), 64);
        assert!(encoded.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(encoded, "ab".repeat(32));
    }
}
