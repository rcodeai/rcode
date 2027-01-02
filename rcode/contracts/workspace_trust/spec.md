- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `WTC`

# Workspace trust contract (`rcode-workspace-trust-contract`)

## Purpose
Zero-I/O flat-permission, gate, hint, and `/trust` contract. Runtime owner is WTR (`WTR-API-01`); consumers never import WTR (`EXT-EXC-02`).

## Public Contract
### `WTC-API-01` — Permissions, gate, hint, helpers

`CURRENT_PERMISSIONS: [&str; 10]` lists values in order. DTOs derive `Clone, Debug, PartialEq, Eq` (`PermissionCommandAction` also `Copy`).

| Constant | Value (`&str`) |
| :--- | :--- |
| `PERMISSION_INSTRUCTIONS` | `"instructions"` |
| `PERMISSION_INSTRUCTIONS_REFERENCE` | `"instructions.reference"` |
| `PERMISSION_CONFIG_SHARED` | `"config.shared"` |
| `PERMISSION_CONFIG_SHARED_SKILLS` | `"config.shared.skills"` |
| `PERMISSION_CONFIG_SHARED_MCP` | `"config.shared.mcp"` |
| `PERMISSION_CONFIG_SHARED_EXECUTE` | `"config.shared.execute"` |
| `PERMISSION_CONFIG_LOCAL` | `"config.local"` |
| `PERMISSION_CONFIG_LOCAL_SKILLS` | `"config.local.skills"` |
| `PERMISSION_CONFIG_LOCAL_MCP` | `"config.local.mcp"` |
| `PERMISSION_CONFIG_LOCAL_EXECUTE` | `"config.local.execute"` |

Effects: `instructions` = bases; `instructions.reference` = refs in bases (alone loads none). Bare `config.shared`/`config.local` = ordinary fields only (excluding `skills.items`/`mcp.servers`); `.skills`/`.mcp` = those alone; `.execute` = `!command` only in fields already admitted by another grant. Dots never imply grants; grants cover project TOML and workspace overlays (`CQC-API-05`).

Skeleton (`CoreResult`, `EventTopic`, `DeliveryMode` from `rcode_core`; `Pin`, `Future`, `Path`, `BTreeSet`, `BTreeMap` from `std`; `PermissionCatalog` has private fields):

```rust
pub type WorkspaceTrustFuture<'a,T> = Pin<Box<dyn Future<Output=CoreResult<T>>+Send+'a>>;
pub struct WorkspaceTrustSnapshot { pub generation:u64, pub permission_version:u64, pub permissions:BTreeSet<String>, pub revocation_generations:BTreeMap<String,u64>, pub revocations_known:bool }
pub struct WorkspaceTrustChangedEvent { pub workspace:String, pub generation:u64, pub permission_version:u64 }
pub struct PermissionDefinition { pub id:String, pub introduced_in:u64, pub retired_in:Option<u64>, pub grant_if:Option<String> }
pub struct WorkspaceTrustRecord { pub permission_version:u64, pub permissions:BTreeSet<String> }
pub struct PermissionSuggestion { pub value:String, pub label:String, pub description:String }
pub enum PermissionCommandAction { Grant, Revoke }
pub struct PermissionCatalog { /* private */ }
pub trait WorkspaceTrustGate: Send+Sync+'static {
 fn snapshot(&self,w:&Path)->WorkspaceTrustSnapshot;
 fn load<'a>(&'a self,w:&'a Path)->WorkspaceTrustFuture<'a,WorkspaceTrustSnapshot>;
}
```

Signatures (names omitted): `Snapshot` `is_granted(&self,&str)->bool`, `summary(&self)->String`; `PermissionCatalog` `new(u64,Vec<PermissionDefinition>)->CoreResult<Self>`, `current_version(&self)->u64`, `definition(&self,&str)->Option<&PermissionDefinition>`, `active_ids(&self,u64)->BTreeSet<String>`. Free fns `expand_permission_pattern(&str)->CoreResult<BTreeSet<String>>`, `permission_suggestions(PermissionCommandAction,&BTreeSet<String>)->Vec<PermissionSuggestion>`, `builtin_permission_catalog()->PermissionCatalog`, `migrate_permissions(&WorkspaceTrustRecord,&PermissionCatalog)->CoreResult<WorkspaceTrustRecord>`. `topics::WORKSPACE_TRUST_CHANGED` = `EventTopic::new("workspace_trust.changed", DeliveryMode::Broadcast)`.

Rules for `WTC-API-01`:
- **Gate**: one root `Arc<dyn WorkspaceTrustGate>` (`CTR-API-02`), root lookup (`None` = deny). `w` = exact canonical cwd (no parent/Git/ambient). `snapshot` = zero-I/O cache (uncached `generation == 0` empty, `revocations_known == false`). `load` canonicalizes dir and returns stored or migrated state including the current `revocation_generations`/`revocations_known` stamps (absent = current empty, never a write; Historical migration CAS persistence, when performed by WTR, is governed solely by `WTR-API-01`) or value-free `Err` on storage/corrupt/future failure (no unverified caching). `revocation_generations` maps a permission ID to the latest process-local gate `generation` at which the authority recorded a revocation/denial transition of that ID for this workspace; it is monotonic non-decreasing per `(workspace, permission)` across re-grants and latch clearance, is never persisted, and is maintained by the gate runtime owner (`WTR-API-01`, `WTC-DEC-02`).
- **Snapshot**: concrete current IDs, exact `contains`; `permission_version` ≠ DataStore `revision`; `generation` nonzero once loaded and monotonic per effective change (`CTR-INV-15`); `permissions`/`summary()` empty on master off, storage loss, invalid record, or no load, while `revocation_generations` and `revocations_known` always report the gate's authoritative stamp state (never blanked just because `permissions` is emptied). When `revocations_known == true`, an absent key in `revocation_generations` means no revocation of that ID has been recorded since baseline stamp `0`; `revocations_known == false` means prior authorization continuity cannot be proven (uncached `generation == 0` before initial verified load, cache reset, or unverified/storage-loss continuity reset) and consumers MUST fail closed rather than trusting current `permissions` membership across time. `summary()` = `"none"`, `"all"` (10/10), or ASCII IDs joined `", "` (unchanged; ignores stamp fields). DTO `PartialEq`/`Eq` includes the new fields (WTC derives, no manual comparison change).
- **Hint**: `CTR-EVT-02` `Broadcast` metadata on root `Scope` after effective changes; consumers re-query gate/generation (and on `config.reloaded`).
- **Wildcards** (`/trust` only): three disjoint forms. (1) Standalone `*` expands to all `CURRENT_PERMISSIONS`. (2) Trailing subtree `<P>.*`, where `P` is a non-empty dotted prefix of literal `[a-z][a-z0-9_]*` segments, expands to `P` itself when `P` is a current ID plus every current ID starting with `P.`. (3) Interior single-segment `*`: a pattern of >= 2 dot segments whose first and last segments are literals and whose remaining segments are literals or whole `*`, matched at exact segment count. Expansion examples: `*` = 10; `instructions.*` = 2 (`instructions`, `instructions.reference`); `config.local.*` = `config.shared.*` = 4 (self + 3 children); `config.*` = 8 (`config.shared`, `config.local` and their 6 children; no bare `config` ID exists); `config.*.skills` = 2 (`config.shared.skills`, `config.local.skills`). Return `CoreError::Config` on empty segments (`config..skills`), leading-`*` or trailing-`*`-with-extra-segments forms outside (3) (`*.skills`), partial `*` (`config.s*`), `:`, space, control, `&|()`, or zero matches; output is sorted unique concrete current IDs.
- **Suggestions**: unique `value` = `label`, static descriptions. Grant presets: `instructions.*`, `instructions`, `instructions.reference`, `config.shared.*`, `config.local.*`, `config.*.skills`, `config.*.mcp`, `config.*.execute`, `config.*`, `*`, then other `CURRENT_PERMISSIONS`. Revoke prepends `granted` current IDs ASCII-sorted (`description = "Currently granted permission"`), deduplicated; execution re-expands.

### `WTC-API-02` — Catalog and migration
- **Catalog** (`CoreError::Config`): `current_version >= 1`; IDs unique forever, `[a-z][a-z0-9_]*` dot segments (no `*`, `:`, space, control); `1 <= introduced_in <= current_version`, `introduced_in < retired_in <= current_version` if `Some`. Active iff `introduced_in <= v < retired_in`; `active_ids(v)` = active for `1..=current_version` else ∅. `grant_if` default `None` (no grant), `Some` only if `introduced_in > 1`, eagerly validated. Built-in: v1, 10 IDs at 1, no retirement/`grant_if`.
- **`grant_if`**: `<id>` (in catalog), `<group>:any`, `<group>:all`, `:any`, `:all`, parens, `&` over `|` (left-assoc); no `*`, `!`, calls, or bad tokens. `<group>` = non-wildcard dotted prefix; `G_v` = `active_ids(v)` equal to `group` or starting `group.`. Each step reads one immutable `S_v` ⊆ `active_ids(v)`: `<id>` tests `S_v`; quantifiers test `active_ids(v)` or `G_v` (`:any` iff nonempty and intersects `S_v`; `:all` iff nonempty and subset of `S_v`).
- **Migration**: pure `migrate_permissions`. v0 or `> current_version` -> `CoreError::External { extension: "workspace_trust", message: "unsupported workspace trust permission version" }`. Any stored ID that is unknown, wildcard-bearing, or inactive at `p` -> `Err` leaving input unchanged; `p == current_version` returns input unchanged. For `1 <= p < current_version`, initialize `S_p = record.permissions` and step `v = p..current_version-1` from `v` to `v+1` against the single immutable pre-step snapshot `S_v`: `S_{v+1} = (S_v intersect active_ids(v+1)) union { d.id | d.active_at(v+1) && d.introduced_in == v+1 && d.grant_if.is_some() && eval(d.grant_if, S_v) }`. Thus IDs retired at `v+1` drop, surviving active IDs carry forward without re-evaluation, `None` `grant_if` never auto-grants, and a permission granted at step `v+1` cannot satisfy another rule's `grant_if` until step `v+2`. Returns `{ permission_version: current_version, permissions: S_current }` and never mutates `record` on `Ok` or `Err`. Only WTR migrates Historical records (New = current empty; once persisted at `cur`, later user revokes are never replayed).

## Invariants and Exclusions
- **`WTC-INV-01`** Read-only authority. **`WTC-INV-02`** Exact canonical cwd/flat IDs. **`WTC-INV-03`** Saved version+set blocks replay.
- **`WTC-EXC-01`** No `Extension`/discovery/I/O/env/clock. **`WTC-EXC-02`** Only `rcode-core`+`std` deps. **`WTC-EXC-03`** No wildcards in `permissions`/`grant_if`. **`WTC-EXC-04`** No silent drops, input mutation on `Err`, or new `CoreError` variants.

## Dependencies & Configuration
Package `rcode-workspace-trust-contract` (`rcode_workspace_trust_contract`) at `contracts/workspace_trust/`; member via consumer path dependency (`CTR-INV-05`); deps `rcode-core`+`std`.

## Acceptance / Verification
- **`WTC-ACC-01`**: Bounds, root uniqueness/`None`, exact membership, uncached state (`generation == 0`, empty `permissions`, `revocations_known == false`), summaries (`summary()` unchanged by stamp fields), and snapshot stamp semantics: `revocation_generations` is a plain `BTreeMap<String, u64>` of permission ID to gate generation, equal absent entries (when `revocations_known == true`) mean baseline stamp `0`, and test doubles implementing `WorkspaceTrustGate` can construct deterministic stamp maps and `revocations_known` values purely in memory with zero I/O.
- **`WTC-ACC-02`**: Exact expansion counts and sets: `*` = 10, `config.*` = 8, `config.local.*` = `config.shared.*` = 4, `instructions.*` = 2, `config.*.skills` = 2; invalid and zero-match cases above (`*.skills`, `config.s*`, `config..x`, `config:`) return `CoreError::Config` without partial output.
- **`WTC-ACC-03`**: Preset order, completeness, unique values, granted-first revoke dedup.
- **`WTC-ACC-04`**: Catalog bounds, ID uniqueness/reuse, grammar, `active_ids`.
- **`WTC-ACC-05`**: Quantifier non-vacuity, dot groups (self + descendants), precedence/parens, shuffled catalog/rule order, retirement at `v+1`, `None` never auto-granting, same-step `S_v` isolation (step-`v+1` additions never trigger sibling `v+1` rules), input immutability on `Ok` and `Err`, v0/future/bad-or-inactive-at-`p`-ID `Err` preserving input, unchanged current revokes, and non-replay after a persisted current-version revoke.
- **`WTC-ACC-06`**: No runtime/FS/env tests; manifest `rcode-core`+`std` only.

## Decisions
| ID | Decision |
| :--- | :--- |
| `WTC-DEC-01` | Flat IDs; command-only wildcards |
| `WTC-DEC-02` | Read-only gate with `generation`, plus process-local per-permission `revocation_generations` and `revocations_known` on `WorkspaceTrustSnapshot` so consumers can detect an intervening revoke+regrant even when hints were lost (stamps are authority-maintained in memory, never persisted, and monotonic across re-grant) |
| `WTC-DEC-03` | Stepwise `grant_if` on immutable `S_v` |
| `WTC-DEC-04` | Non-vacuous quantifiers; dot groups |
