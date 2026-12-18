//! Master-key custody selection and provisioning.
//!
//! Spec: VEX-API-03

use rcode_vault_contract::VaultError;
use zeroize::Zeroizing;

use crate::files::Directory;
use crate::system::SystemStore;

/// The persisted master-key custody choice.
///
/// Spec: VEX-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Mode {
    System = 1,
    File = 2,
}

impl Mode {
    /// Select file custody only when the platform confirms that its credential
    /// service is absent or unsupported. Locked and failed services stay errors.
    pub(crate) fn select(system: &dyn SystemStore) -> Result<Self, VaultError> {
        match system.available()? {
            true => Ok(Self::System),
            false => Ok(Self::File),
        }
    }

    /// Create and verify fresh master material, or load the already-bound key.
    /// The persisted mode is authoritative; a later service failure never
    /// changes custody backends.
    pub(crate) fn master(
        &self,
        dir: &Directory,
        system: &dyn SystemStore,
        id: &[u8; 32],
        fresh: bool,
    ) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        match self {
            Self::System if fresh => {
                let key = generate_master()?;
                system.create(id, &key)?;
                let verified = system.load(id)?;
                verify_master(&key, &verified)?;
                Ok(key)
            }
            Self::System => system.load(id),
            Self::File if fresh => {
                let key = generate_master()?;
                dir.create_key(&key)?;
                let verified = dir.read_key()?;
                verify_master(&key, &verified)?;
                Ok(key)
            }
            Self::File => dir.read_key(),
        }
    }
}

fn generate_master() -> Result<Zeroizing<[u8; 32]>, VaultError> {
    let mut key = Zeroizing::new([0_u8; 32]);
    getrandom::fill(&mut *key).map_err(|_| VaultError::Unavailable)?;
    Ok(key)
}

fn verify_master(
    expected: &Zeroizing<[u8; 32]>,
    actual: &Zeroizing<[u8; 32]>,
) -> Result<(), VaultError> {
    if &expected[..] == &actual[..] {
        Ok(())
    } else {
        Err(VaultError::Corrupt)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };

    use tempfile::tempdir;

    use super::Mode;
    use crate::files::Directory;
    use crate::system::SystemStore;
    use rcode_vault_contract::VaultError;
    use zeroize::Zeroizing;

    struct TestSystemStore {
        availability: Result<bool, VaultError>,
        keys: Mutex<HashMap<[u8; 32], [u8; 32]>>,
        create_count: AtomicUsize,
        create_error: Option<VaultError>,
        corrupt_readback: bool,
    }

    impl Default for TestSystemStore {
        fn default() -> Self {
            Self {
                availability: Ok(false),
                keys: Mutex::new(HashMap::new()),
                create_count: AtomicUsize::new(0),
                create_error: None,
                corrupt_readback: false,
            }
        }
    }

    impl TestSystemStore {
        fn available_as(result: Result<bool, VaultError>) -> Self {
            Self {
                availability: result,
                ..Self::default()
            }
        }
    }

    impl SystemStore for TestSystemStore {
        fn available(&self) -> Result<bool, VaultError> {
            self.availability
        }

        fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
            self.create_count.fetch_add(1, Ordering::Relaxed);
            if let Some(error) = self.create_error {
                return Err(error);
            }

            let mut keys = self.keys.lock().expect("test key map is not poisoned");
            if keys.contains_key(id) {
                return Err(VaultError::UnsafeStorage);
            }
            keys.insert(*id, *key);
            Ok(())
        }

        fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
            let mut key = self
                .keys
                .lock()
                .expect("test key map is not poisoned")
                .get(id)
                .copied()
                .map(Zeroizing::new)
                .ok_or(VaultError::Corrupt)?;
            if self.corrupt_readback {
                key[0] ^= 1;
            }
            Ok(key)
        }
    }

    fn directory() -> (tempfile::TempDir, Directory) {
        let home = tempdir().expect("temporary home can be created");
        let dir = Directory::open(home.path()).expect("vault directory can be opened");
        (home, dir)
    }

    #[test]
    fn only_confirmed_absence_selects_file_custody() {
        assert_eq!(
            Mode::select(&TestSystemStore::available_as(Ok(true))).unwrap(),
            Mode::System
        );
        assert_eq!(
            Mode::select(&TestSystemStore::available_as(Ok(false))).unwrap(),
            Mode::File
        );
        assert_eq!(
            Mode::select(&TestSystemStore::available_as(Err(VaultError::Locked))),
            Err(VaultError::Locked)
        );
        assert_eq!(
            Mode::select(&TestSystemStore::available_as(Err(VaultError::Unavailable))),
            Err(VaultError::Unavailable)
        );
    }

    #[test]
    fn system_custody_provisions_once_and_reloads_the_bound_key() {
        let (_home, dir) = directory();
        let system = TestSystemStore::available_as(Ok(true));
        let id = [0x42; 32];
        let mode = Mode::System;

        let first = mode.master(&dir, &system, &id, true).unwrap();
        let reopened = mode.master(&dir, &system, &id, false).unwrap();

        assert_eq!(&first[..], &reopened[..]);
        assert_eq!(system.create_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_system_creation_failure_does_not_switch_to_file_custody() {
        let (_home, dir) = directory();
        let system = TestSystemStore {
            availability: Ok(true),
            create_error: Some(VaultError::Locked),
            ..TestSystemStore::default()
        };

        assert!(matches!(
            Mode::System.master(&dir, &system, &[0x24; 32], true),
            Err(VaultError::Locked)
        ));
        assert_eq!(system.create_count.load(Ordering::Relaxed), 1);
        assert!(dir.read_key().is_err());
    }

    #[test]
    fn system_custody_rejects_unverified_key_material() {
        let (_home, dir) = directory();
        let system = TestSystemStore {
            availability: Ok(true),
            corrupt_readback: true,
            ..TestSystemStore::default()
        };

        assert!(matches!(
            Mode::System.master(&dir, &system, &[0x73; 32], true),
            Err(VaultError::Corrupt)
        ));
        assert_eq!(system.create_count.load(Ordering::Relaxed), 1);
        assert!(dir.read_key().is_err());
    }

    #[test]
    fn file_custody_reopens_the_exclusively_provisioned_key() {
        let (_home, dir) = directory();
        let system = TestSystemStore::available_as(Ok(false));
        let id = [0x91; 32];
        let mode = Mode::File;

        let first = mode.master(&dir, &system, &id, true).unwrap();
        let reopened = mode.master(&dir, &system, &id, false).unwrap();

        assert_eq!(&first[..], &reopened[..]);
        assert_eq!(system.create_count.load(Ordering::Relaxed), 0);
    }
}
