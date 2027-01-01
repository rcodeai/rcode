- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `WTR`

# Workspace trust extension (rcode-workspace-trust)

## Purpose
User-controlled Local records, read-only gate, /trust, global settings, lazy rules (EXT-EXC-02, CTR-INV-15). cur = catalog current version; m = workspace_trust.enabled; I/R = instructions/instructions.reference.

## Public Contract
### WTR-API-01 — Gate, storage, /trust, seams
`pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>`
Package rcode-workspace-trust (extensions/workspace_trust/, entry "create_extension"); name workspace_trust, depends_on [], after ["config_loader", "data_store"]; optional.

`init` registers root gate, `/trust` (conflict fails cleanly), 6 CQC leaves, provider, one `SESSION_BEFORE_TURN` hook, and `tool.file_visited` event observation on Session Scopes (`CTR-EVT-02`, `PROTO-API-03`; no `TOOL_BEFORE_EXECUTE`/`TOOL_AFTER_EXECUTE` hooks). `post_init` enables DataStore iff `data_root()` ok, else fails closed. `run` awaits cancel (no watchers/timers). Quiesce: `StopIngress` seals new work (in-flight/draining work finishes); `DrainProducers` joins admitted work and DataStore handoffs (`DST-API-03`); `DrainObservers` detaches event subscriptions and drops transient state/caches; `shutdown` is memory-only.

Storage: DataScope::Local, namespace `workspace_trust.permissions` (`PROTO-API-15`). Key = `"ws-"` + lowercase-hex SHA-256(UTF-8 canonical path) (non-UTF8 error). `deny_unknown_fields` JSON `{path, permission_version, permissions}`: `path` matches canonical; writes use `cur` and unique sorted current-version IDs. Corrupt = bad JSON/schema/path/hash, duplicate strings, or wildcard/unknown/inactive-at-version IDs. Never `remove`/`clear`: last revoke writes `[]`. `permission_version` != DataStore `revision`; host DataRoot exclusive (`DIR-INV-11`). Fresh Session creation runs at most one bounded inline `load(cwd)` before creator notice, which may persist one Historical migration (`WTR-API-01`); attach, already-live no-op, and `/trust list` never persist migrations (no inheritance).

| Class | Gate / load | /trust grant / revoke |
|---|---|---|
| New (absent) | cur empty; load no write | Grant Absent at cur (no grant_if); revoke no write |
| Current (==cur) | Stored set | Union/subtract; skip no-op; last revoke [] |
| Historical (1..<cur) | Pure `migrate_permissions`; `load` CAS-persists migrated `cur` record (once per version, never regranting persisted revokes) or returns `Err` | One `Revision(r)` `cur` CAS for migration+edit; no replay; `/trust list` computes pure migrated view in memory with zero writes |
| Future (>cur) | Empty; load Err | Error, no write (revoke latches); list "unsupported version" |
| Corrupt | Empty; load Err; not New | Never overwritten (latches stay); list "invalid record" |

Per-workspace ordering and CAS/latch rules (`PROTO-API-15`, `WTC-API-01`):

- For each canonical workspace `w`, one serialized per-workspace operation sequence orders load, mutation CAS, revoke-latch installation/clearing, generation assignment, and cache publication. Every async load or CAS captures the workspace's current sequence/intent stamp; on completion, cache publication and latch clearing apply only if that stamp is still current and no newer revoke/mutation superseded it. A delayed older CAS result or load is discarded for memory purposes and never overwrites newer cached permissions, re-adds a revoked ID, or clears a newer latch. `snapshot` reads only the published cache.
- CAS uses `Absent` or `Revision(r)` only (never `Any`); `Conflict` retries recompute from latest persisted state with a bounded retry budget.
- Revoke latches install synchronously before any `.await` on DataStore I/O: mark each revoked ID latched, remove latched IDs from visible cached grants (effective reads = `verified_persisted - latches`), bump `generation`, and emit the root `Broadcast` hint. This pre-I/O publication is the revocation cutoff for subsequent `snapshot` admissions.
- Commit outcomes: `Applied`/`Unchanged` publish `committed - active_latches` when the sequence stamp is current (bumping `generation` iff effective permissions changed). `CommittedDurabilityFailure` applies the reported visible set minus active latches with `is_error = true` and `Failed` completion status (durability unconfirmed), clearing only latches proven absent by that commit. Pre-commit `Err` keeps prior persisted-backed grants minus active latches; failed revoke keeps its latches and reports a non-durable warning.
- Ambiguous `Err` (commit outcome unknown) never caches or retains unverified grants: re-read once; on verified read-back adopt `verified_committed - active_latches` and clear only latches whose IDs are absent in verified committed state; if read-back fails or state remains unverified, fail closed to empty cached permissions (all latches retained) and bump `generation` on effective loss. Storage loss or unverified state never falls back to prior grants (`WTC-API-01`).
- Latch clearing: a revoke latch clears only when confirmed committed state (verified CAS result or verified read-back) proves the ID absent, or a later confirmed committed explicit grant of that ID supersedes it. Clearance itself must pass the current sequence-stamp check so an older commit cannot clear a newer latch.
- `generation` is nonzero once loaded and strictly monotonic per effective per-workspace change. After effective cache publication, emit root `Broadcast` `WORKSPACE_TRUST_CHANGED` (`CTR-EVT-02`) with `{ workspace, generation, permission_version }`; hints are lossy, so consumers always re-query `snapshot` and compare `generation`.

`/trust` is an ordinary `SharedCommand` on root `CommandRegistry` (`PROTO-API-08`, `MCP-API-06` model; `CLI-API-03`, `DMN-API-03`). Its sole admission/trust boundary is ordinary trusted command ingress: local CLI command execution and daemon `command.execute` (`CTR-EVT-03`, `PROTO-API-12`). WTR adds no custom auth hook, ingress token, extra admission permit, model bridge, or `PROTO-API-08` change. Handler-private mutation logic; no tool, VFS, RPC, service, or `SkillTrustGate` grant surface, and ordinary model text can never grant or widen workspace permissions. `ctx.session_id`, `source_id`, and `extra` never prove authority; `session_id` is only a non-authoritative target-directory selector. Descriptor: `"/trust"`, no aliases, `Direct` feedback, `confirmation`/`terminal` `None`, `completion_sources = []`; per-row `CommandKind` (`Query` for rows 1–2, `Action` for rows 3–4) is classified by ingress before admission per `CTR-EVT-03`.

| # | Arguments (Literal/Token) | permission source |
|---|---|---|
| 1 | empty | — |
| 2 | Literal("list") | — |
| 3 | Literal("grant"), required permission Token, optional directory Token | Some(CommandCandidateSource::Context { key: "workspace_trust.permissions".into() }) |
| 4 | Literal("revoke"), same tokens | Same |

directory source None; parser decodes Token shape/quotes (* literal; no raw_span re-tokenizing). Omitted [directory]: only live ctx.session_id in lease-free list_active_sessions() SessionMeta.directory (never attach_session); non-live/None -> private error, no writes, NO cwd fallback. Explicit relative: live Session cwd (else captured seam) + async canonicalize existing UTF-8 dir (no Git/parents).

Run/output: `expand_permission_pattern` (invalid -> `is_error = true`, zero writes); `m = false` blocks grant, allows `list`/`revoke`. Private `CommandOutput::presented` (`Popup` for bare/`list`, `message` receipts via `push_literal` for dynamic text). Bare output shows path, version, `summary()`, sorted IDs, and diagnostics. `list` sorts all known records by path with version, status (`current`, `historical (migration pending)`, `unsupported version`, `invalid record`), and verified/pure-migrated summaries, performing no CAS write and applying no row cap. No `operation.message` or `frontend.output.display` broadcast is emitted by WTR. Permit handling is the ordinary `CTR-EVT-03` flow with no extra permits minted by WTR: `Query` rows have no completion permit; each admitted `Action` consumes only its ingress-supplied permit via `take_completion()` at most once and emits one `permit.into_event("workspace_trust.manage".into(), status, session_id)` (never `into_message_and_event`) on the matching live Session Scope or root (`session_id = None`). `contextual_candidates["workspace_trust.permissions"]` combines live `gate.snapshot` and `permission_suggestions` (works with `session_id = None`).

Creator trust summary notice (`CTR-INV-15`, `PROTO-API-12`, `DMN-API-03`): WTR emits no creation notice/broadcast, registers no `session.created` hook or observer, and never persists or writes the summary into `SessionMeta` or `SessionCreatedEvent.meta`. Fresh Session creation (explicit or implicit, never attach or already-live no-op) runs one inline `load(cwd).await` before creator announcement (admitting that single bounded Historical migration I/O above); `summary` = `Ok(s).summary()`, or `"none"` on `Err`, missing dir, absent gate, or `m = false`. The info text is `[workspace] Trust: {summary} · Manage with /trust`. CLI announces it to the creator exactly once upon correlated focus/incarnation from the direct creation summary, even if focus/subscription observation order varies (never on later focus or reattach). Daemon returns it inline in the direct fresh-creation result to the creator exactly once and emits no second `FRONTEND_PRESENTATION` or `operation.message` trust broadcast. It is separate from and never suppresses the single `SESSION_CREATE` `operation.message`; no `operation_message_kinds` entry or extra prompt is added.

Cross-owner (never imported):
- Loader (`CFG-API-13`, `CQC-API-05`, `CFG-ACC-45`, `CFG-ACC-48`, `CTR-INV-15`): `load(cwd)` + grants/`generation` before merge/`!command`/resolution and before publish. Bare group = ordinary fields; `.skills`/`.mcp` are standalone for their own subtrees; `.execute` admits `!command` only inside an already-authorized region. Shared covers Shared TOML + overlay; Local covers the Local pair. `layer_snapshot` = authorized subtrees of that layer. Ordinary scoped reads and command handoff must reject stale projection trust evidence (captured `generation` older than the live gate `generation`, or rebuild pending) even when a hint was lost, falling back to global-only config or reporting unavailable until rebuilt; last-good/restart retention never preserves values whose source, base grant, or `.execute` grant was revoked. Revocation fences every `!command` spawn handoff after the cutoff (already-spawned processes are not retroactively undone by cache cleanup). Missing gate/`Err`/`m = false` -> global-only.
- Skills (SKC-API-03, SKL-API-02) / MCP (MCP-API-01..06): use authorized layers with standalone grant/generation checks (ws- ≠ trust; manual MCP unchanged). No SkillTrustGate/sources.

### WTR-API-02 — Settings and project rules
Each leaf is FieldDeclaration with FieldScope::Global (default or with_scope, never FieldScope::Workspace) and config.validate. FieldScope (declaration) ≠ ConfigScope (lookup Global/Workspace, CQC-API-01/05); project layers excluded. Read root ConfigStore::current() (never pinned/project/!command). Invalid -> value-free ConfigDiagnostic, keep last-good (CTR-API-05).

| Path under workspace_trust. | Type | Default | Rule |
|---|---|---|---|
| enabled | bool | true | False empties gate/prompt, keeps records; list/revoke ok, grant blocked; re-enable without replay |
| instructions.enabled | bool | true | False stops loads and renders Ok(None) |
| instructions.filenames | string[] | ["AGENTS.md"] | Unique plain names (no /, backslash, control, edge space, ., ..); probe order |
| instructions.max_depth | int | 8 | Root 0; non-negative usize; prune on lower |
| instructions.max_reference_depth | int | 4 | Base 0, ref 1 (0 off); non-negative usize |
| instructions.max_chars | int | 32768 | Positive usize scalar budget of whole output incl. framing |

Provider: SystemPromptProvider(id="workspace_trust.instructions", ProjectRules, TurnVolatile, order 0); no exported ProjectRules type. render (sync, zero I/O) = Ok(None) if root missing, disabled, or untrusted; root = session_meta.directory (or matching SESSION_META, never cwd/Git); needs m, instructions.enabled, I in snapshot(root); refs only with live R; deterministic bytes. Output ONLY in per-turn VOLATILE_TAIL_KEY (SPM-API-04, AGT-API-11)—never history, system_prompt, proof/native continuation, TURN_INJECTION_SYSTEM_COMMITTED, or prefix churn.

Lazy triggers and observer authorization (never `ShortCircuit` or mutate inputs; no scans/watchers; authorization precedes all filesystem work):

- `SESSION_BEFORE_TURN` with live `SESSION_META`: first check `m`, `instructions.enabled`, and live `I` in `gate.snapshot(root)` (`root` = exact canonical `session_meta.directory`); if unauthorized, do zero probes/reads. When authorized (loading via `load` if needed), probe root filenames and re-read tracked files (edits/deletions visible next turn; reuse unchanged cached content).
- `tool.file_visited` observer (`CTR-EVT-02`, `PROTO-API-03`, Session Scope only, published by Tool Runtime after a successful visit with the executor's final checked canonical path): accept only envelopes on the exact target live Session Scope matching that session; ignore root or foreign-scope deliveries. As its first step—before any path derivation, canonicalization, probe, open, or cache insertion—verify live `SESSION_META` root, `m`, `instructions.enabled`, and live `I` in `gate.snapshot(root)`; unauthorized deliveries return immediately with zero filesystem I/O. No pre-execution hook or observer runs before tool execution or authorization.
- On an authorized `tool.file_visited`, use the payload's executor-checked canonical path (never a pre-hook sampled path), verify it lies inside `root` (or equals `root`), and derive directory = path if directory else `path.parent()`. Probe `root` (depth 0) through that directory to depth <= `max_depth` in root-to-deep/filenames order, skipping per-Session visited entries. Per-Session visited sets are separate from the shared content cache, bounded, and pruned on Session close/quiesce and on `filenames`/`max_depth` changes. No call-ID hook pairing state exists.
- Require canonical regular files inside `root`. Bounded async reads omit whole oversized files (`budget_exceeded`); strict UTF-8 with BOM strip (`invalid_utf8`). Re-check `generation`, `m`, `I`, and settings fingerprint after I/O (ignore unrelated grant changes); discard results computed under a stale generation or lost `I`/`m`. Losing `I`/`m` purges all caches and per-Session visited sets; losing only `R` purges ref caches only. Re-grant reloads cleanly.

References: standalone @rel or @"..." (backslash-quote sole escape), ≤3 leading/optional trailing spaces. Ignore ≥4-space indent, fences (≥3 backtick/tilde run after ≤3 spaces; matching close run ≥ open + spaces only, open or closed), prose/links/code. Bad standalone -> invalid_reference. Reject invalid_reference: empty, .. segment (before normalizing .), leading slash/backslash, drive/UNC, backslash, colon (URIs/drives), tilde, control/NUL, glob *?[]{}, dollar/backtick, leading !; never shell/env/glob/VFS. Resolve refs against Session root (never file dir) to regular files inside root; redact outside paths. Bases need I; refs need R and hop ≤ max_reference_depth: without R, zero ref opens/probes; R alone renders nothing.
DFS (bases root-to-deep/filenames, file before line-order refs); canonical dedup; iterative ancestor cycle check. Segment "--- <relative> ---\n<text>" joined "\n\n"; greedy whole-segment chars().count() packing (incl. framing) within max_chars, skipping oversized whole and trying later ones.
Closed codes: invalid_reference, reference_outside_workspace, reference_missing, reference_not_regular, invalid_utf8, reference_depth_exceeded, reference_cycle, budget_exceeded, limit_exceeded; coalesce sorted (reason, safe label) + count (absent optional base is not a diagnostic). /trust lists all; trailer adds whole lines fitting max_chars only with surviving segments (none -> Ok(None)).

## Invariants and Exclusions
- WTR-INV-01 Only ordinary trusted-ingress `/trust` `grant` actions widen trust (never model text, config, or overlays). WTR-INV-02 Exact canonical cwd. WTR-INV-03 Fail-closed CAS/latches and per-workspace ordering; unverified storage state yields empty grants; Future/corrupt immutable. WTR-INV-04 Live-checked TurnVolatile.
- WTR-EXC-01 No sibling impl/dev deps. WTR-EXC-02 No mutation side channels. WTR-EXC-03 No Shared/Any/remove/clear/grant replay. WTR-EXC-04 No metadata credentials, broadcast results, or creation hooks/observers. WTR-EXC-05 No above-root scans, nested ref base, pre-authorization probes/I/O, call-ID before/after pairing, or render I/O. WTR-EXC-06 No native extras, sync executor I/O, custom admission permits, or post-drain writes.

## Dependencies & Configuration
Deps: `rcode-core`, `rcode-protocol`, `rcode-config-contract`, `rcode-system-prompt-contract`, `rcode-workspace-trust-contract`; `serde`, `serde_json`, `toml`, `async-trait`, `tokio`, `sha2`, `tracing` (dev `tempfile`). Six global leaves. Events consumed/emitted: `tool.file_visited` consumed (`CTR-EVT-02`, `PROTO-API-03`), `WORKSPACE_TRUST_CHANGED` emitted (`CTR-EVT-02`), and standard `activity.completed` from the ingress permit.

## Acceptance / Verification
Mock/temp seams, no cwd/env mutation (CTR-INV-07); cross-crate tests in owner/host suites.
| ID | Verification focus |
|---|---|
| WTR-ACC-01 | Roots, absent storage, quiesce phases |
| WTR-ACC-02 | Host Local layout; five classes; non-overwrite |
| WTR-ACC-03 | CAS/durability outcomes; ambiguous `Err` read-back failure drops to empty grants (never prior unverified grants); delayed older CAS/load completion cannot overwrite a newer revoke or clear a newer latch; failed revoke latch retention; stale-generation and `.execute` admission fencing |
| WTR-ACC-04 | Grammar, dirs, ordinary CLI-local / daemon `command.execute` `SharedCommand` boundary (`session_id`/`source_id`/`extra` never authorize; no tool/VFS/model-text grant path, no custom permit or bridge), outputs, standard `CTR-EVT-03` permit counts (Query 0, Action <= 1 ingress permit) |
| WTR-ACC-05 | Context completion; missing WTR |
| WTR-ACC-06 | Creator summary on fresh create only (one inline migration allowed before summary; attach/no-op/list write-free); CLI once on correlated focus regardless of observation order; daemon inline direct fresh result once with no second trust broadcast; WTR non-emission and no persisted/`meta` summary |
| WTR-ACC-07 | FieldScope, defaults, validation, hot switches |
| WTR-ACC-08 | `SESSION_BEFORE_TURN` and Session-scoped `tool.file_visited` triggers using payload's final checked canonical path (not pre-hook args); zero filesystem I/O before `m`/`instructions.enabled`/`I` authorization; root/foreign-scope events ignored; depth, bounded per-Session visited pruning, mid-I/O generation/revocation discard; no call-ID pairing state |
| WTR-ACC-09 | Reference syntax, base, termination, grants, budget |
| WTR-ACC-10 | Zero-I/O render, TurnVolatile tail, owner revoke tests |
| WTR-ACC-11 | Targeted WTR and host cross-owner suites pass |

## Decisions
WTR-DEC-01 CAS-persisted `[]` (no replay); WTR-DEC-02 pre-I/O revoke latches ordered by per-workspace sequence stamps with fail-closed unverified state; WTR-DEC-03 ordinary trusted `SharedCommand` ingress boundary (CLI-local / daemon `command.execute`) with no custom admission permit or model bridge; WTR-DEC-04 direct creation summary delivered once per frontend path (CLI on focus, daemon inline) with WTR non-emission; WTR-DEC-05 TurnVolatile cache; WTR-DEC-06 (`DIR-INV-10`) consume executor-owned post-success Session-scoped `tool.file_visited` plus a bounded per-Session visited cache instead of `TOOL_BEFORE_EXECUTE`/`TOOL_AFTER_EXECUTE` pairing: before-hooks can rewrite paths and after-hooks lack the authoritative visited target, so hook pairing both tracks the wrong path and leaks unbounded correlation state, whereas the executor signal plus bounded visited cache solves only the concrete visited-directory discovery problem with bounded memory and zero pre-authorization I/O.
