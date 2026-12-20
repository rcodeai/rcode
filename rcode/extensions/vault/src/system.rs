//! Platform credential-store capability.
//!
//! Spec: VEX-API-03

use zeroize::Zeroizing;

use rcode_vault_contract::VaultError;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "windows")]
mod windows;

/// The OS-backed credential store used by this process.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Platform;

/// macOS keychain access explicitly permitted to present OS authorization UI.
#[cfg(target_os = "macos")]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct InteractivePlatform;

/// Synchronous access to a per-database master key in the platform credential store.
///
/// `available` returns `Ok(false)` only for confirmed backend absence or lack of
/// platform support. Authentication, lock, transport, and other failures are errors.
///
/// `load_optional` returns `Ok(None)` only for a confirmed absent exact slot. Locked,
/// denied, ambiguous, malformed, and unclassified failures stay errors. `load` keeps
/// its existing missing-material failure behavior.
///
/// `delete_if_matches` deletes only the exact slot when its current secret exactly
/// matches `expected`, re-verifies identity and expected bytes before deleting, and
/// confirms removal. A confirmed absent slot is idempotent success; a present,
/// non-matching slot is rejected without deletion. Uncertain mutation outcomes are
/// reported as `OutcomeUnknown`.
///
/// Defaults fail closed for custom or test adapters that do not implement verified
/// optional reads or deletion.
///
/// Spec: VEX-API-03, VEX-API-05
pub(crate) trait SystemStore: Send + Sync {
    fn available(&self) -> Result<bool, VaultError>;

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError>;

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError>;

    fn load_optional(
        &self,
        _id: &[u8; 32],
    ) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        Err(VaultError::Unavailable)
    }

    fn delete_if_matches(
        &self,
        _id: &[u8; 32],
        _expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        Err(VaultError::Unavailable)
    }
}
