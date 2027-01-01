- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `VLT`

# Vault contract

## Purpose

`rcode-vault-contract` owns the optional `vault` feature's in-process capability for a small, local, encrypted key-value database. It has no runtime I/O. Callers own the meaning, lifetime and version of their entries. The implementation owns storage, cryptographic policy and key custody.

## Responsibilities and public contract

### `VLT-API-01` — Typed access

`dyn Vault` is the root service type under `../../contracts.spec.md` (`CTR-API-01`, `CTR-API-02`, `CTR-API-04`). A consumer obtains an `Arc<dyn Vault>` through typed service lookup. A missing service is a composition decision, not a missing entry. Consumers MUST NOT create a competing store or choose an implicit plaintext fallback.

```rust
pub type VaultFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, VaultError>> + Send + 'a>>;

pub trait Vault: Send + Sync + 'static {
    fn get<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, Option<VaultValue>>;
    fn put<'a>(&'a self, key: &'a VaultKey, value: VaultValue) -> VaultFuture<'a, ()>;
    fn delete<'a>(&'a self, key: &'a VaultKey) -> VaultFuture<'a, bool>;
    fn get_or_create<'a>(&'a self, key: &'a VaultKey, candidate: VaultValue) -> VaultFuture<'a, VaultValue>;
}
```

- `get` returns `None` only for a confirmed missing key in a successfully opened and authenticated store. `put` inserts or replaces one value. `delete` returns whether a previously present entry was removed. Deletion is logical, not secure physical erasure.
- `get_or_create` selects the existing value or atomically inserts and returns the supplied candidate. It MUST NOT replace an existing value, including when the caller does not understand that value. Concurrent successful creators observe one winner in the absence of an intervening mutation. No user callback runs inside a storage transaction.
- Operations on the same store are linearizable. A successful mutation acknowledges a durable commit. Cancellation or loss of an acknowledgement does not establish that a mutation was rolled back. Callers MUST read back before relying on the outcome of an uncertain write. Implementations MUST NOT block the async executor on storage, credential service calls or lock acquisition.
- Vault stores secret material only: provider/account tokens (including pending tokens), installation keys, and key material. Nonsecret metadata, account/session indexes, recovery markers, provider ownership/activation records, and configuration MUST NOT be stored in `VaultValue` or encoded into keys; keys are nonsecret addresses only.
- Vault and DataStore provide no cross-store atomicity. Callers binding Vault entries to durable nonsecret state MUST reserve fresh Vault slots and use CAS/journal bindings in the nonsecret store, then verify bindings by read-back before use; cancellation or an uncertain cross-store outcome never establishes a coherent rollback.
- `Unavailable`, `Locked`, and `Denied` are reversible availability states, not evidence of deletion, a missing record, or a user's explicit logout. While a required secret entry cannot be confirmed available and authenticated, consumers MUST present the affected account/provider as unavailable (logged out for secret-dependent dispatch) and MUST NOT dispatch operations needing it, perform destructive logout, delete nonsecret state, or fall back to plaintext. After availability returns, reconciliation revalidates bindings and recovers automatically, but MUST NOT resurrect an explicit logout recorded in nonsecret durable state.

### `VLT-API-02` — Keys, values and failures

- `VaultKey::new(namespace: &str, name: &str) -> Result<VaultKey, VaultError>` requires two case-sensitive, nonempty ASCII components of at most 128 bytes each, containing only letters, digits, `.`, `_` and `-`. The pair is the identity, not a path or a joined string. A namespace is for collision avoidance among trusted in-process callers, not an ACL. Keys MUST NOT contain credentials or secret inputs.
- `VaultValue` owns a nonempty opaque byte sequence up to 1 MiB. `VaultValue::new(bytes: Vec<u8>) -> Result<VaultValue, VaultError>` takes ownership; `expose(&self) -> &[u8]` is the explicit read boundary. Use a maintained secret container for zeroizing owned bytes on drop, including rejected and losing candidates. No implicit cloning, display, serialization or deserialization. Debug output MUST NOT reveal key parts, values, lengths or fingerprints. Callers are responsible for copies they explicitly make.
- `VaultError` is a value-free, non-exhaustive feature-local error enum: `InvalidInput`, `Unavailable`, `Locked`, `Denied`, `UnsafeStorage`, `Busy`, `Corrupt`, `UnsupportedVersion`, `Io`, `OutcomeUnknown`. Return `OutcomeUnknown` if a commit may have succeeded but cannot be confirmed; read back before retry. No raw backend error, path, key, user identifier or payload is exposed. Preserve distinctions even on first access; in particular, do not interpret missing master material as an absent record. At a Core boundary use the existing `CoreError` model (`../../contracts.spec.md`, `CTR-ERR-01`), never a new shared error variant.

## Exclusions

No `Extension`, discovery metadata, provider policy, key generation, filesystem, credential backend, environment reads, hooks, events or configuration registration. No raw database access, enumeration or bulk secret export. Ordinary KV reads and writes MUST NOT broadcast data. The capability grants access to trusted process code and is not a security boundary against it.

## Dependencies and configuration

`std` and the workspace's `secrecy` 0.10 for the opaque value wrapper, under the narrow exception in `../../contracts.spec.md` (`CTR-API-04`). No dependency on the implementing extension. Follow `../spec.md` (`CCT-INV-01..04`); membership comes from real path consumers, not a contract glob. No configuration surface.

## Acceptance / Verification

- `VLT-ACC-01`: An implementation can be registered and obtained as `Arc<dyn Vault>` and its returned futures are `Send`. Missing and duplicate registration retain Core behavior.
- `VLT-ACC-02`: Boundary tests cover key lengths, invalid bytes, namespace separation, value size limits and redaction of successes and errors. Verify zeroizing ownership across all exit paths by type and construction review.
- `VLT-ACC-03`: The contract remains a non-discovered, zero-I/O library. A consumer needs neither an implementation import nor a storage or cryptographic backend dependency.

## Decisions

|ID|Choice|Rejected alternatives|Rationale|
|:---|:---|:---|:---|
|`VLT-DEC-01`|Object-safe asynchronous KV capability|Direct implementation dependency; public raw database|Preserves optional composition and keeps key custody with the storage owner.|
|`VLT-DEC-02`|Atomic insert-if-absent with caller-owned candidate|Read followed by unconditional put|Concurrent in-process initializers cannot overwrite the identity another caller has committed or is provisioning.|
