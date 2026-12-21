---
title: Session Store
description: Choose in-memory or JSONL session persistence and tune history retention.
---

# Session store

The `session_store` section chooses whether conversation history lives only in memory or is persisted as JSON Lines (JSONL), where files contain one JSON record per line.

The effective configuration must contain `backend` and `fsync_on_append`. The shipped `rcode-chatbot` and `rcode-daemon` presets seed `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true` through `PresetDefaults`.

In those presets, a partial `[session_store]` table can override only optional fields. A custom preset without those seeded values must provide both required fields; there is no whole-section built-in default.

## Fields

| Field | Type and default | Behavior and reload |
| --- | --- | --- |
| `backend` | Required: `"memory"` or `"jsonl"`; chatbot/daemon preset value is `"jsonl"`. | `memory` keeps session metadata and history in process memory and does not persist them across a process restart. `jsonl` stores them in per-session files. Changing the backend requires a process restart. |
| `data_dir` | Optional path; omitted by default. | Used only by `jsonl`. With no explicit base directory, each session uses `~/.rcode/local/sessions/<id>/data/`. With an explicit `data_dir`, each session uses `<data_dir>/sessions/<id>/`. Ignored by `memory`. Changing it requires a process restart. |
| `max_messages_per_context` | Optional non-negative integer; omitted (`None`) means unlimited. | Maximum retained messages for each agent's history. When trimming is needed, the oldest non-system messages are removed first; system messages are never pruned and can make the history exceed the limit. Hot-reloadable. |
| `fsync_on_append` | Required boolean; chatbot/daemon preset value is `true`. | For JSONL, `true` requires syncing file contents on every append and when replacing prompt-cache metadata, favoring durability over write speed. `false` skips those syncs and provides weaker protection against sudden system failure. See the Windows durability notes below. Hot-reloadable for later operations. It has no disk-sync effect with `memory`. |

For JSONL, the default session directory contains `meta.json` and an `agents/` directory with one history file per agent. With an explicit `data_dir`, those files are directly under `<data_dir>/sessions/<id>/`; the default home layout includes the extra `data/` directory shown above.

`max_messages_per_context` is per agent, not a single cap shared across all agents in a session. Pruning happens as messages are appended, not immediately just because the configured limit changed.

Lowering the limit therefore does not rewrite every stored history at reload time; a later append applies the new limit to that agent's history. System messages are retained even if they alone exceed the limit.

Both backends report actual retention removals through the append receipt; see [Extensions](/developer/extensions#turn-injection-and-append-receipts) for the developer contract.

## Private configuration inspection

For private `/config show` inspection, the `session_store` owner's declared typed fields are public by default: `backend`, `data_dir`, `max_messages_per_context`, and `fsync_on_append` are shown with their typed values.

Unrecognized keys are listed by name only from the admitted effective snapshot under `Protected settings` as `key = <hidden>` under their TOML parent section, without values or descendants. `data_dir` is shown as the configured path, preserving omitted/default-layout and `Memory`-ignore semantics rather than substituting a different layout.

Selected values whose evidence comes from `!command` or is otherwise unproven remain withheld, and inspection never executes commands or displays command text or results.

## Prompt cache metadata

Prompt-cache storage contains bounded cache metadata only; it does not store provider KV data or conversation history. The JSONL backend keeps this metadata in the optional `prompt-cache.json` sidecar, so it can remain available across process restarts.

The memory backend keeps it only in process-local memory, and it is not included in checkpoint state.

Persisted metadata is only a hint for a future request. Provider, route, binding, prefix, and cache-policy differences can make it unusable, so persistence does not guarantee a cache hit.

When `fsync_on_append = true`, JSONL syncs the prompt-cache temporary file before rename and applies the journal parent-directory sync policy after rename; parent-directory sync is omitted on Windows.

Rename is the cache update's commit point: a failed Unix parent-directory sync logs a value-free durability warning, but the update remains successful.


## Platform durability

### Windows append behavior

For JSONL agent-history, turn-metrics, and child-registration append transactions on Windows, parent-directory sync calls are not made. With `fsync_on_append = true`, required file-content syncs remain in force.

Directory entries are not guaranteed to persist or remain ordered across an OS crash or power loss. Possible outcomes include:

- a pending marker may be absent or lost
- a first-created or latest-replaced history file may not be reachable
- acknowledged turn-metrics or child-registration data may not be reachable
- stale markers may remain

An absent marker after such an event cannot be relied on to establish the history outcome.

History appends establish the physical per-agent pending marker before mutation and inspect markers for affected history operations. If a history append fails, its marker is retained; on success, marker removal is the final fallible step.

A visible marker, including one left by an earlier failed write, blocks operations on that agent's history without affecting unrelated agents. Lease behavior, raw JSONL bytes, and record layout are unchanged. Unix directory-sync requirements and the shipped `fsync_on_append = true` preset values are unchanged.

Turn-metrics and child-registration appends use their journal-specific rollback and error paths, including their rollback steps; Windows parent-directory sync calls are waived there as well. Their rollback and marker treatment differ from history appends.

## Recovery state and crash durability

Both backends store per-agent recovery state under the live session lease, separately from message histories and prompt-cache metadata. JSONL keeps it in `agents/<agent_id>.recovery.json` and replaces it atomically.

Recovery state is never forked, is removed with its session, and rejects malformed records, wrong identities, and unresolved history append markers.

Recovery records preserve the pinned streaming idle timeout and trusted input-free retry provenance across later requests and checkpoints; older records without `streaming_timeout_ms` inherit the recorded request timeout, and missing retry links are never invented.

Stored recovery state lets an explicit input-free retry continue the latest interrupted request, but it is not authority and never triggers work on its own. Missing records never make a request retryable, and a failed recovery write fails closed.

Retry after a process restart requires verified strong durability: JSONL must have `fsync_on_append = true` when the record is written and loaded, and the platform must durably order atomic replacement (Unix). A later switch to `fsync_on_append = true` does not upgrade an earlier weak or legacy record.

On Windows, ordinary-user APIs do not guarantee replacement ordering, so retry after restart remains disabled even with `fsync_on_append = true`.

After a restart, weak or unverified records preserve recoverable state for explicit resume where available but reject input-free retry as unverified freshness.

A retry in the same running process can still proceed for the latest proven interruption at a committed safe boundary, such as a settled cancellation or model request failure, provided recovery persisted a retryable interruption with remaining budget.

A timeout is not proof by itself when a model or tool effect remains in flight or unproven, and ambiguous or unsafe phases are rejected; the restart limitations above apply once the process has lost that in-memory record.

`memory` storage is process-local and does not survive restart; a restored Memory or fallback checkpoint record has retry freshness cleared, and older checkpoint generations carry no recovery evidence.

An unresolved `agents/<agent_id>.jsonl.pending` marker makes that agent's history and recovery operations fail closed; rcode does not remove the marker, repair raw history, or infer whether an append committed. See the Windows append limitations above for platform directory-sync limits.

## TOML examples

### Override retention in the chatbot or daemon preset

The preset already supplies the required backend and fsync values, so this partial table is enough in `rcode-chatbot` and `rcode-daemon`:

```toml
[session_store]
max_messages_per_context = 500
```

### Explicit JSONL configuration

Use this complete form when configuring a custom preset or when you want the required values visible in the file. Omitting `data_dir` selects the default home-directory layout.

```toml
[session_store]
backend = "jsonl"
fsync_on_append = true
max_messages_per_context = 500
```

### In-memory storage

This selects process-local storage, so session history does not survive restarting rcode. `fsync_on_append` is still a required field even though memory storage has no files to sync.

```toml
[session_store]
backend = "memory"
fsync_on_append = false
max_messages_per_context = 200
```

## Reload behavior

`backend` and `data_dir` are restart-required. A valid change can be accepted as pending, but the running process continues using its active store and active paths until restarted; a reload does not move existing sessions or switch storage implementations.

`max_messages_per_context` and `fsync_on_append` are hot-reloadable. Their new values govern subsequent appends and pruning after the reload commits. Changing either one does not by itself rewrite existing JSONL history.
