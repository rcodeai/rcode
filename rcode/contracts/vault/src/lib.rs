//! Pure typed capability contract for an encrypted local key-value vault.
//!
//! This crate owns no storage, key custody, runtime integration, or service
//! registration. Consumers register and look up [`dyn Vault`] through the
//! root `rcode_core::Services` service map.
//!
//! Spec: VLT-API-01..02, VLT-ACC-01..03

use secrecy::{ExposeSecret, SecretBox};
use std::fmt;
use std::future::Future;
use std::pin::Pin;

/// An asynchronous result future returned by a [`Vault`] operation.
pub type VaultFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, VaultError>> + Send + 'a>>;

/// A validated, case-sensitive pair identifying a vault entry.
///
/// The namespace is for collision avoidance among trusted in-process callers,
/// not an access-control boundary. Neither component is a path or joined key,
/// and callers must not place credentials or other secret inputs in keys.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct VaultKey {
    namespace: String,
    name: String,
}

impl VaultKey {
    /// Creates a key from two nonempty ASCII components of at most 128 bytes.
    ///
    /// Components may contain only ASCII letters, digits, `.`, `_`, and `-`.
    pub fn new(namespace: &str, name: &str) -> Result<Self, VaultError> {
        if !valid_component(namespace) || !valid_component(name) {
            return Err(VaultError::InvalidInput);
        }

        Ok(Self {
            namespace: namespace.to_owned(),
            name: name.to_owned(),
        })
    }

    /// Returns the validated namespace component.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Returns the validated name component.
    pub fn name(&self) -> &str {
        &self.name
    }
}

fn valid_component(component: &str) -> bool {
    !component.is_empty()
        && component.len() <= 128
        && component.as_bytes().iter().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
        })
}

impl fmt::Debug for VaultKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("VaultKey([REDACTED])")
    }
}

/// An owned, opaque, zeroizing value accepted by and returned from [`Vault`].
///
/// Values must be nonempty and at most 1 MiB. The bytes are not implicitly
/// cloned, displayed, serialized, or deserialized. [`Self::expose`] is the
/// explicit read boundary; callers are responsible for copies they make.
pub struct VaultValue {
    bytes: SecretBox<Vec<u8>>,
}

impl VaultValue {
    /// Takes ownership of a nonempty byte sequence of at most 1 MiB.
    pub fn new(bytes: Vec<u8>) -> Result<Self, VaultError> {
        // Wrap before validation so rejected owned bytes are zeroized on drop.
        let bytes = SecretBox::new(Box::new(bytes));
        let len = bytes.expose_secret().len();
        if len == 0 || len > 1024 * 1024 {
            return Err(VaultError::InvalidInput);
        }

        Ok(Self { bytes })
    }

    /// Explicitly exposes the borrowed byte sequence.
    pub fn expose(&self) -> &[u8] {
        self.bytes.expose_secret().as_slice()
    }
}

impl fmt::Debug for VaultValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("VaultValue([REDACTED])")
    }
}

/// Value-free errors returned by the vault capability.
///
/// Variants intentionally carry no backend errors, paths, keys, identifiers,
/// or payload data. In particular, [`Self::OutcomeUnknown`] means a mutation
/// may have committed but its outcome could not be confirmed; callers must
/// read back before relying on its outcome or retrying it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VaultError {
    InvalidInput,
    Unavailable,
    Locked,
    Denied,
    UnsafeStorage,
    Busy,
    Corrupt,
    UnsupportedVersion,
    Io,
    OutcomeUnknown,
}

impl fmt::Display for VaultError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidInput => "invalid vault input",
            Self::Unavailable => "vault is unavailable",
            Self::Locked => "vault is locked",
            Self::Denied => "vault access denied",
            Self::UnsafeStorage => "vault storage is unsafe",
            Self::Busy => "vault is busy",
            Self::Corrupt => "vault data is corrupt",
            Self::UnsupportedVersion => "unsupported vault version",
            Self::Io => "vault I/O failed",
            Self::OutcomeUnknown => "vault mutation outcome is unknown",
        };
        f.write_str(message)
    }
}

impl std::error::Error for VaultError {}

/// Object-safe asynchronous access to one local encrypted key-value store.
///
/// Operations on the same store are linearizable. `get` returns `None` only
/// for a confirmed missing entry in a successfully opened and authenticated
/// store. `put` inserts or replaces one value; `delete` reports whether a
/// present entry was removed. Successful mutations acknowledge durable
/// commits. Deletion is logical, not secure physical erasure.
///
/// `get_or_create` atomically returns the existing value or inserts and
/// returns the supplied candidate. It never replaces an existing value,
/// including one a caller does not understand. Concurrent successful
/// creators observe one winner unless an intervening mutation occurs. No
/// user callback runs inside a storage transaction.
///
/// Implementations must not block the async executor on storage, credential
/// service calls, or lock acquisition. Cancellation or loss of an
/// acknowledgement does not prove that a mutation rolled back; after an
/// uncertain write callers must read back before relying on its outcome.
pub trait Vault: Send + Sync + 'static {
    /// Returns a value only when the entry is present in the authenticated store.
    fn get<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, Option<VaultValue>>;

    /// Inserts or replaces a value and acknowledges its durable commit.
    fn put<'a>(&'a self, key: &'a VaultKey, value: VaultValue) -> VaultFuture<'a, ()>;

    /// Removes an entry and reports whether it was previously present.
    fn delete<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, bool>;

    /// Atomically returns the existing value or inserts and returns `candidate`.
    fn get_or_create<'a>(
        &'a self,
        key: &'a VaultKey,
        candidate: VaultValue,
    ) -> VaultFuture<'a, VaultValue>;
}
