# Vault Contract Tasks (`rcode-vault-contract`)

## Crate & Public API

- [ ] Create the pure `rcode-vault-contract` crate at `contracts/vault/` within the feature-contract dependency boundary; provide no I/O or runtime implementation and no extension-discovery metadata (`VLT-ACC-03`, `CTR-API-04`).
- [x] Define the asynchronous, linearizable, typed key-value service API with `get`, `put`, `delete`, and `get_or_create`; require object-safe `Send + Sync` service use and `Send` async operations, with registration and retrieval through root `rcode_core::Services` (`VLT-API-01`, `VLT-ACC-01`).
- [x] Define validated keys, zeroizing secret-byte values with redacted formatting, and value-free errors that never expose values or secret bytes (`VLT-API-02`, `VLT-ACC-02`).

## Acceptance Tests

- [x] Test object safety, `Send` bounds, and root `Services` registration/retrieval for the typed service (`VLT-ACC-01`).
- [x] Test key validation, secret-byte redaction and zeroization contract, and value-free errors (`VLT-ACC-02`).
- [ ] Verify the crate introduces no I/O or runtime implementation and stays within the permitted dependency boundary (`VLT-ACC-03`).
