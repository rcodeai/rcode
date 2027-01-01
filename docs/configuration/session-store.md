---
title: Session Store
description: Choose in-memory or JSONL session persistence.
---

# Session store

The `session_store` section chooses whether conversation history lives only in memory or is persisted as JSON Lines (JSONL), where files contain one JSON record per line.

The effective configuration must contain `backend` and `fsync_on_append`. The shipped `rcode-chatbot` and `rcode-daemon` presets seed `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true` through `PresetDefaults`.

In those presets, a partial `[session_store]` table can set only the optional `data_dir` field. A custom preset without those seeded values must provide both required fields; there is no whole-section built-in default.

## Fields

<ConfigSectionTable section="session_store" />

For JSONL, the default session directory is `<DataRoot>/local/sessions/<id>/data/` (`~/.rcode/local/sessions/<id>/data/` under the default data root `~/.rcode`), with `meta.json`, `turns.jsonl`, `children.jsonl`, `prompt-cache.json`, `session_data.jsonl`, a private-results collection, and an `agents/` directory with one history file per agent.

Bootstrap resolves the root before configuration sources; omitted `data_dir` follows that immutable root. With an explicit `data_dir`, those files sit directly under `<data_dir>/sessions/<id>/` without the extra `data/` directory.

Session leases exclude other holders of the same session inside the owning process without blocking distinct sessions. JSONL creates no per-session OS lock and no sibling `<id>.lock` file; namespace operations likewise use no namespace lock files. Cross-process session or namespace sharing is unsupported: default root-derived storage relies on the host-held `DataRoot` lifetime lock, and an outside `data_dir` is not protected by that lock. In-process synchronization, CAS checks, journal integrity, and recovery rules are unchanged.

Both official backends preserve complete per-agent histories and report no removals through the append receipt; no count-based pruning or compaction rewrites stored messages. A custom `SessionStore` implementation that removes history messages must report its exact removals through that receipt; see [Extensions](/developer/extensions#turn-injection-and-append-receipts) for the developer contract.

## Session settings

`SessionMeta.extra["session_settings_v1"]` is the reserved runtime-owned JSON object of qualified `NewSession` settings (`PROTO-API-01`, `CQC-INV-90`). Caller injection is rejected, and metadata and model edits preserve it. It contains no credentials, is not conversation content, and must not enter model requests.

The qualified setting `agent_runtime.roles` holds the frozen selected main role as its name and validated configuration, including prompt, or null when unroled. Roles are Ordinary metadata, so the stored selection and prompt are visible in full `SessionMeta` responses; never put secrets in role fields.

Both official backends persist metadata, including this object, losslessly (`PROTO-API-01`). Both implement `SessionStore::initialize_session_settings` under one exclusive lease (`PROTO-API-06`). It validates existing values, fills only missing setting paths and model metadata from the initializer, preserves unknown entries and concurrent winners, and skips unchanged writes; JSONL replaces metadata atomically.

Missing values on an older stored session are initialized only when that session is attached, and present values including empty ones are preserved exactly. Missing-only initialization never adds or replaces a role selection: an absent selection stays null and a present selection is never re-resolved. Malformed stored roles reject attach.

Captured settings include the `agent_runtime.model_presets` map so `@name` aliases resolve later against the session's own snapshot. Only resolved complete model targets (physical or virtual provider IDs, never aliases) persist in selections; reloads never reinterpret a captured alias map. Only validated owner projections of `NewSession` fields are stored, never a raw configuration document or extension internals.

Owner ordinary classification, including transitive sensitivity, decides capture safety independently of presentation visibility and input provenance; resolved `!command` values pass the same validation as literals (`CQC-INV-90`).

## Session data

Session-scoped small data is stored by `SessionStore`, separate from global namespaces owned by `rcode-data-store`. DataStore delegates session data only through the session capability and store boundary. JSONL keeps it in `session_data.jsonl` beside `meta.json` as an append-only v1 journal of `set`, `remove`, and `clear` operations scoped by owner and namespace.

Each record is applied in order under the session lease, with the completed newline as the visibility boundary. Reads ignore an incomplete final tail, which is truncated only before an exclusive write. Malformed complete records, identity mismatches, unknown versions, and over-limit data fail closed; a revision conflict or no-op writes nothing.

The journal survives restart independently of `fsync_on_append`, is never copied by history forks, and is deleted with its session. There is no legacy `session_data.json` lookup, fallback, or migration, and no global capture of session data.

Opaque per-agent blobs store owner-defined state such as context projections and notes under the session lease, using revision-checked conditional saves. JSONL persists blobs; memory-backed sessions lose them on process restart. Child history forks copy source blobs atomically with retained history, while generic session namespace data is never copied by forks.

## Private tool results

Private tool results (`PROTO-API-16`) use a dedicated immutable per-session collection, separate from `session_data.jsonl` namespace data and the shared collaborative artifact store. Each object stores a model-copyable random-word ID, owning agent, optional trusted supervised execution, canonical source tool, retained UTF-8 text, and completeness. No tool arguments or authorization credentials are persisted.

Insertion never overwrites an existing ID and returns `false` only on an ID collision; a missing or evicted ID returns none, and corruption or I/O failures are errors. Retained UTF-8 text is limited to 8 MiB per nonempty item and 64 MiB per session, with oldest entries evicted first on insertion. Operations require the existing bound session lease and never implicitly create a session; unsupported default lease methods return explicit errors without mutation.

With JSONL, private payloads are immutable files plus an atomic insertion-order manifest under the session root, with integrity validation and orphan cleanup under the same lease. Readers see only committed entries; corrupt objects and invalid paths are rejected. `Memory` and the runtime fallback are ephemeral, while JSONL reopen retains committed entries. Session deletion removes the collection, history forks never copy it, and it has no replay or recovery authority and no global registry. The store owns persistence only; Agent Runtime and Tool Runtime enforce live-session recall authority and current VFS policy, and an artifact ID is a locator, not a permission.

## Execution journal

Each session keeps an append-only execution journal separate from per-agent message history and forks. JSONL stores it in `turns.jsonl` beside `meta.json`, one record per line; memory keeps it in the live session. A store without a supported journal reports unsupported rather than zero recorded turns.

Each new execution stores one record with a unique `record_id`; `turn_id` remains the caller correlation label, including legacy and repeated values.

Modern records carry `response_ledger: true` and ordered display intervals, where each displayed turn is one accepted real provider response plus its settled tool batch. Legacy records keep their original fields, and reading either never rewrites journal bytes.

## Private configuration inspection

For private `/config show` inspection, the `session_store` owner's declared typed fields are public by default: `backend`, `data_dir`, and `fsync_on_append` are shown with their typed values.

Unrecognized keys are listed by name only from the admitted effective snapshot under `Protected settings` as `key = <hidden>` under their TOML parent section, without values or descendants. `data_dir` is shown as the configured path, preserving omitted/default-layout and `Memory`-ignore semantics rather than substituting a different layout.

Selected values whose evidence comes from `!command` or is otherwise unproven remain withheld, and inspection never executes commands or displays command text or results.

## Prompt cache metadata

Prompt-cache storage contains bounded cache metadata only; it does not store provider KV data or conversation history. The JSONL backend keeps this metadata in the optional `prompt-cache.json` sidecar, so it can remain available across process restarts.

The memory backend keeps it only in process-local memory.

Persisted metadata is only a hint for a future request. Provider, route, binding, prefix, and cache-policy differences can make it unusable, so persistence does not guarantee a cache hit.

When `fsync_on_append = true`, JSONL syncs the prompt-cache temporary file before rename and applies the journal parent-directory sync policy after rename; parent-directory sync is omitted on Windows.

Rename is the cache update's commit point: a failed Unix parent-directory sync logs a value-free durability warning, but the update remains successful.


## Platform durability

### Windows append behavior

For JSONL agent-history, execution-journal, and child-registration append transactions on Windows, parent-directory sync calls are not made. With `fsync_on_append = true`, required file-content syncs remain in force.

Directory entries are not guaranteed to persist or remain ordered across an OS crash or power loss. Possible outcomes include:

- a pending marker may be absent or lost
- a first-created or latest-replaced history file may not be reachable
- acknowledged execution-journal or child-registration data may not be reachable
- stale markers may remain

An absent marker after such an event cannot be relied on to establish the history outcome.

History appends establish the physical per-agent pending marker before mutation and inspect markers for affected history operations. If a history append fails, its marker is retained; on success, marker removal is the final fallible step.

A visible marker, including one left by an earlier failed write, blocks operations on that agent's history without affecting unrelated agents. Lease behavior, raw JSONL bytes, and record layout are unchanged. Unix directory-sync requirements and the shipped `fsync_on_append = true` preset values are unchanged.

Execution-journal and child-registration appends use their journal-specific rollback and error paths, including their rollback steps; Windows parent-directory sync calls are waived there as well. Their rollback and marker treatment differ from history appends.

## Recovery state and crash durability

Both backends store per-agent recovery state under the live session lease, separately from message histories and prompt-cache metadata. JSONL keeps it in `agents/<agent_id>.recovery.json` and replaces it atomically.

Recovery state is never forked, is removed with its session, and rejects malformed records, wrong identities, and unresolved history append markers.

Recovery records preserve the pinned streaming idle timeout and trusted input-free retry provenance across later requests; older records without `streaming_timeout_ms` inherit the recorded request timeout, and missing retry links are never invented.

Stored recovery state lets an explicit input-free retry continue the latest interrupted request, but it is not authority and never triggers work on its own. Missing records never make a request retryable, and a failed recovery write fails closed.

Retry after a process restart requires verified strong durability: JSONL must have `fsync_on_append = true` when the record is written and loaded, and the platform must durably order atomic replacement (Unix). A later switch to `fsync_on_append = true` does not upgrade an earlier weak or legacy record.

On Windows, ordinary-user APIs do not guarantee replacement ordering, so retry after restart remains disabled even with `fsync_on_append = true`.

After a restart, weak or unverified records preserve recoverable state for explicit resume where available but reject input-free retry as unverified freshness.

A retry in the same running process can still proceed for the latest proven interruption at a committed safe boundary, such as a settled cancellation or model request failure, provided recovery persisted a retryable interruption with remaining budget.

A timeout is not proof by itself when a model or tool effect remains in flight or unproven, and ambiguous or unsafe phases are rejected; the restart limitations above apply once the process has lost that in-memory record.

`memory` storage is process-local and does not survive restart. Startup never restores session state from a global snapshot; sessions load only when attached through their active store.

An unresolved `agents/<agent_id>.jsonl.pending` marker makes that agent's history and recovery operations fail closed; rcode does not remove the marker, repair raw history, or infer whether an append committed. See the Windows append limitations above for platform directory-sync limits.

Child registrations preserve their optional immutable display titles and creation/resume timestamps across both backends. Legacy unnamed records remain readable and resumable without a title; re-registration or resume never renames a child.

## TOML examples

### Explicit JSONL configuration

Use this complete form when configuring a custom preset or when you want the required values visible in the file. Omitting `data_dir` selects the default root layout.

```toml
[session_store]
backend = "jsonl"
fsync_on_append = true
```

### In-memory storage

This selects process-local storage, so session history does not survive restarting rcode. `fsync_on_append` is still a required field even though memory storage has no files to sync.

```toml
[session_store]
backend = "memory"
fsync_on_append = false
```

## Reload behavior

`backend` and `data_dir` are restart-required. A valid change can be accepted as pending, but the running process continues using its active store and active paths until restarted; a reload does not move existing sessions or switch storage implementations.

`fsync_on_append` is hot-reloadable. Its new value governs subsequent appends after the reload commits. Changing it does not by itself rewrite existing JSONL history.
