# Data Store Extension Tasks (`rcode-data-store`)

- [x] Crate scaffolding at `rcode/extensions/data_store/` with `Cargo.toml`, `[package.metadata.rcode]` factory metadata, and `create_extension` (`DST-API-01`, `EXT-INV-01..02`)
- [x] Optional `DataStoreConfig` (`data_store.shared_dir`/`local_dir`) with injected-home defaults, strict value-free validation, and restart-required declarations (`DST-API-01..02`)
- [x] Canonical root `Arc<dyn DataStore>` registered in `init`; post-init activation creating/validating distinct canonical shared/local roots and DataStore layout without fallback or migration (`DST-API-01..02`)
- [x] Reliable `roots` and idempotent validated `extension_dir` helpers with shared/local isolation and pre-activation errors (`DST-API-02`)
- [x] Global namespace storage: strict versioned snapshot format, fail-closed decode, limits, sorted keys, revisions and CAS rules (`DST-API-03`, `PROTO-API-15`)
- [x] Atomic durable commit: in-process per-namespace gate serialization, same-directory create-new staging, file sync, atomic rename, Unix directory sync, cancellation before commit and explicit committed-durability failure after publication; cross-process exclusion comes solely from the host-held `DataRoot` lifetime lock, with no namespace lock files (`DST-API-03`, `DST-INV-02`)
- [x] Session access facade: `current_session_data` via `keys::SESSION_DATA` revocable capability and `try_lease_session` nonblocking lease without waiting or releasing; standalone `open_session_data` rejecting active scopes and acquiring via `SessionStore` with close/drop semantics (`DST-API-04`)
- [x] SessionStore/SessionLease integration contract consumption: `data_*` delegation, incremental JSONL journal in per-session `session_data.jsonl`, AgentBlob shared namespace machinery and atomic history fork; no session data under DataStore roots (`DST-API-04`)
- [x] Lifecycle duties: root-cancellation `run`, no-op `quiesce`, idempotent `shutdown`, no checkpoint/snapshot state (`DST-API-01`)
- [x] Tests covering `DST-ACC-01..05`, including multi-thread and multi-task in-process CAS serialization (two-process root exclusion covered separately by `DST-ACC-06` lifetime root-lock tests), post-rename durability fault injection, commit-point cancellation, active-turn no-deadlock access, corrupt-file fail-closed behavior, and AgentBlob fork atomicity
