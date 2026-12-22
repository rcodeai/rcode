# Config Contract Tasks (`rcode-config-contract`)

## Crate & Public API

- [x] Create `contracts/config/Cargo.toml` and `src/lib.rs` for `rcode-config-contract` with `rcode-core`, Rust `std` and optional `rcode-protocol` only for the non-default `editor` feature; add no `[package.metadata.rcode]` marker. Native automatic workspace membership follows only when an existing workspace member uses this crate as a path dependency; add no membership wildcard, explicit root member/exclude entry, or placeholder (`CQC-API-01..03`, `CQC-EXC-01..05`).
- [ ] Implement owner declarations, exact static field identities/paths, stable IDs, owner-specific absent/null/partial/unknown policies, typed facts, apply/restart metadata, disclosure policy, and independent persistence sensitivity (`CQC-API-01`, `CQC-ACC-05`).
- [ ] Implement typed fact keys, required/optional inputs, producer-bound immutable `ConfigResolutionContext`, local candidate memoization, and `Candidate::with_raw_field` borrowing Core's `ConfigDocument` with an exact declared `FieldPath` for trusted owner closure reads; expose no raw-value type or resolver dispatch by user path (`CQC-API-01`, `CQC-ACC-03..04`).
- [ ] Implement one root `BindingRegistry`; registrations close by contract after all existing `init` callbacks return. Run full read-only graph verification inside each existing `HOOK_CONFIG_VALIDATE` callback before facts, with no Core lifecycle hook or registry mutation (`CQC-API-01`, `CQC-ACC-01..02`).
- [ ] Reject duplicates, missing required producers, type mismatches, and cycles throughout the graph, including unreached facts; map graph errors through the validation payload and `Ok(HookOutcome::ShortCircuit)` to `ConfigReloadRejected`, never hook `Err` or a promised `CoreError::Config` (`CQC-API-01`, `CQC-ACC-02`).
- [ ] Register only static safe presentation declarations and provide read-only exact-path/key metadata queries with complete transitive fact, raw-field, and restart closures before dispatch; return metadata only, never a resolver callback or dynamic schema (`CQC-API-01..02`, `CQC-ACC-08..09`).

## Candidate, Restart, & Lifecycle Boundaries

- [ ] Preserve exact startup/desired/effective candidates and pins, owner-bound contexts, Core raw snapshots, comparator registration/freeze, actual pending paths, outcomes/events, and pinned scopes. Require owner proof of operational comparator equivalence and reject config-loader file selectors with trailing separators or final `/.` or `/..` before lexical comparison, without changing other equivalence (`CQC-API-01`, `CQC-ACC-03..07`).
- [ ] Keep source selection, reads, merge precedence, and existing `!command` resolution in Loader `init`; keep owner declarations, validators, comparator declarations, and required early service identities in `init`; activate configuration-dependent external resources only in existing `post_init` after successful startup validation (`CQC-API-01`, `CQC-ACC-07`).

## Presentation & Editor Contract

- [ ] Implement `Disclosure::{Known, Withheld}`, `Inspection`, exact-key/path presentation metadata and a canonical static hook callback path; reject duplicate keys/paths/rows, discard partial output, and never dispatch a callback by arbitrary path (`CQC-API-02`, `CQC-ACC-08..09`).
- [ ] Bind safe evidence to the exact selected `Arc<ConfigSnapshot>` identity; capture Effective pending paths through Core admission and withhold pending for unprovable or pinned views. Require complete source/field/dependency/branch provenance, one private snapshot per request, no second Scope read, and fail-closed behavior without Loader (`CQC-API-02`, `CQC-ACC-08`).
- [ ] Provide one shared Plain/TUI projection path, exact selected safe-key mapping, `SafeDisplayValue::as_str()` rendering, and completion with safe static paths and owner descriptions; never expose values, source names, secrets, command output, or partial evidence (`CQC-API-02`, `CQC-ACC-09`).
- [x] Export the feature-gated object-safe `dyn ConfigEditor` with Loader-parsed raw `String` paths, value-free errors with actionable owner diagnostics, owner-reported admission identity, aggregate save status, and an opaque Loader-issued/consumed one-shot confirmation token (`CQC-API-03`, `CQC-ACC-10..11`).
- [ ] Before every editor operation, check Core's terminal latch. Update loader bookkeeping only after the exact proposal returns `Ok(ConfigReloadOutcome)`; treat `ConfigObserverPanicked` as unattributed to the current call, never infer success/rollback by version or event, preserve prior bookkeeping, latch terminal state, and disable editor/save (`CQC-API-03`, `CQC-ACC-11`).
- [ ] Require exact-plan plaintext warning/confirmation for sensitive or credential leaves, unknown leaves, and any submitted subtree not proven wholly Ordinary; a table-root Ordinary classification alone cannot cover nested fields. Save only explicitly submitted raw literals, never command/environment/source-derived values, and retain the optimistic last-check-to-rename limitation (`CQC-API-03`, `CQC-ACC-12`).
- [ ] Keep activity/effect reporting on authoritative owner events only; do not synthesize command-output receipts from editor outcomes, versions, or reload status (`CQC-API-03`, `CQC-ACC-14`).

## Acceptance Tests

- [ ] Add deterministic isolated tests for init-only registration, read-only whole-graph verification inside validation hooks, stable diagnostics, and ShortCircuit-to-`ConfigReloadRejected` mapping for duplicate/missing/cyclic/type-invalid unreachable facts (`CQC-ACC-01..02`).
- [ ] Add evaluation tests for exact trusted raw-field closures, producer-bound contexts, same-version candidate isolation, and desired/effective/pinned memo boundaries (`CQC-ACC-03..04`).
- [ ] Add owner acceptance for operational restart comparator equivalence, non-file-shaped selector rejection before equivalence, dependency closure, actual pending results, and activation timing (`CQC-ACC-06..07`).
- [ ] Add privacy acceptance for exact `Arc` evidence binding, Core-admitted Effective pending, withheld pinned/ambiguous/unknown evidence, no second Scope read, no-loader behavior, and literal-versus-`!command` equal output (`CQC-ACC-08`).
- [ ] Add presentation acceptance for exact metadata query before dispatch, complete closure, no path-based callback selection, projection-text-only rendering, duplicate rows, canonical Plain/TUI callbacks, and safe completion with exact owner descriptions (`CQC-ACC-09`).
- [ ] Add editor acceptance for Loader-owned path parsing, terminal-latch preflight, committed-outcome attribution, unattributed observer panic, terminal editor/save shutdown, transactional overlay updates, whole-subtree sensitivity warnings, one-shot save plans, detected conflicts, and the documented optimistic race boundary (`CQC-ACC-10..13`).
- [ ] Add acceptance that activity effects appear only via authoritative owner events, never fabricated command-output receipts (`CQC-ACC-14`).
