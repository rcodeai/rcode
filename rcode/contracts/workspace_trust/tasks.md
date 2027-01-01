# Workspace Trust Contract Tasks (`rcode-workspace-trust-contract`)

## Crate and API
- [ ] Create `contracts/workspace_trust/` (`Cargo.toml`, `spec.md`, `tasks.md`, `src/lib.rs`) as package `rcode-workspace-trust-contract` (crate `rcode_workspace_trust_contract`) with only `rcode-core` + `std` dependencies (including dev), no `Extension`/discovery metadata, and no `contracts/*` workspace glob (`WTC-EXC-01/02`, `CTR-INV-05`).
- [ ] Implement the ten `PERMISSION_*` constants, `CURRENT_PERMISSIONS`, `WorkspaceTrustSnapshot` (`is_granted`, `summary`), `WorkspaceTrustFuture`, and read-only `WorkspaceTrustGate::{snapshot, load}` (`WTC-API-01`).
- [ ] Implement `WorkspaceTrustChangedEvent` and `topics::WORKSPACE_TRUST_CHANGED` (`workspace_trust.changed`, `Broadcast`) matching its `CTR-EVT-02` registration (`WTC-API-01`).
- [ ] Implement `expand_permission_pattern` and `permission_suggestions` with the three disjoint wildcard forms (standalone `*` = 10, literal-prefix trailing `.*` subtree including `P` itself with `config.*` = 8 and `config.local.*` = 4, interior whole-segment `*` with literal first/last segments at exact width such as `config.*.skills` = 2), `CoreError::Config` failures, and preset/granted-first ordering (`WTC-API-01`).
- [ ] Implement `PermissionDefinition`, `WorkspaceTrustRecord`, validated `PermissionCatalog`, `builtin_permission_catalog`, strict `grant_if` parser/evaluator, and pure `migrate_permissions` stepping against the immutable pre-step `S_v` (`None` never auto-grants, step-`v+1` grants cannot trigger sibling step-`v+1` rules, input never mutated on `Ok` or `Err`) with exact error/input-preservation semantics (`WTC-API-02`).

## Tests
- [ ] Cover trait bounds, root registration/lookup, membership independence, uncached snapshots, and summary outputs (`WTC-ACC-01`).
- [ ] Cover exact wildcard sets/counts (`*`, `config.*` = 8, `config.local.*` = 4, `instructions.*` = 2, `config.*.skills` = 2), invalid/zero-match tables (`*.skills`, `config.s*`, empty segments), and suggestion ordering/deduplication (`WTC-ACC-02`, `WTC-ACC-03`).
- [ ] Cover catalog validation, `active_ids` bounds, and pure migration matrices (quantifiers, groups, precedence, same-step `S_v` isolation, retirement, `None` non-grant, input immutability on `Ok`/`Err`, v0/future/bad-ID errors, non-replay of current revokes) (`WTC-ACC-04`, `WTC-ACC-05`).
- [ ] Verify zero-runtime/FS/env tests and clean dependency manifest; run targeted `cargo test -p rcode-workspace-trust-contract` and `cargo clippy -p rcode-workspace-trust-contract --all-targets -- -D warnings` (`WTC-ACC-06`).
