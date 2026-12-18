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
/// Spec: VEX-API-03
pub(crate) trait SystemStore: Send + Sync {
    fn available(&self) -> Result<bool, VaultError>;

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError>;

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError>;
}
