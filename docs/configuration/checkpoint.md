---
title: Checkpoint Configuration
description: Configure where runtime checkpoints are stored and how many generations are retained.
---

# Checkpoint configuration

A checkpoint saves supported runtime state during a graceful shutdown so it can be restored when the preset starts again. It is separate from `session_store`: the session store persists session data, while a checkpoint captures runtime state for startup restoration. A checkpoint does not replace the configuration loaded for the new process.

`checkpoint.directory` is the root directory; `rcode-checkpoint-support` appends the namespace supplied by the composition, not by TOML.

Chatbot and daemon auto-discover the extension and provide `chatbot` or `daemon` before initialization; minimal excludes the exact Cargo package name `rcode-checkpoint-support` from discovery and manually registers the extension with `minimal` (`CSP-API-01`, `PRE-INV-02`, `BLD-API-02`).

This keeps each preset's checkpoint generations separate. For example, the default chatbot location is `~/.rcode/local/checkpoints/chatbot`.

The `[checkpoint]` table supports partial TOML overrides. Omitted values keep their defaults:

| Setting | Type and default | Behavior and constraints | Reload |
| --- | --- | --- | --- |
| `directory` | Optional path; `~/.rcode/local/checkpoints` | Root for checkpoint data. Use an absolute path, `~`, or `~/...`. Relative paths, any `..` component, and `~user` paths are rejected. `~` is expanded using the current user's home directory. | **Restart required.** A running process keeps using its active checkpoint directory. |
| `retention` | Integer; `3` | Number of complete generations to keep for the preset namespace. Must be at least `1`. | Hot reload. The new value is used when a future checkpoint is written; changing it does not immediately prune existing generations. |

```toml
[checkpoint]
# The composition supplies its checkpoint namespace; it is not a TOML setting.
directory = "~/.rcode/local/checkpoints"
retention = 3
```

## Startup and clean restarts

On a graceful shutdown, rcode prepares and commits a checkpoint; the next startup restores the latest complete generation before accepting work. A process that has no checkpoint yet starts without restored state. Forced shutdowns can skip creating a new checkpoint; see the [lifecycle guide](/guide/lifecycle) for shutdown behavior.

Restore fails closed: if the latest complete checkpoint is corrupt or incompatible with the running preset, startup fails rather than silently starting with empty state or falling back to an older generation. For configuration discovery and precedence, see the [configuration overview](/configuration/).

## Recovery state and compatibility

New checkpoint generations include per-agent recovery state in addition to session metadata, histories, execution journals, and child registrations.

For JSONL sessions, restore validates the captured files and their recorded contents read-only under leases; disk remains authoritative, newer data is never overwritten, and unexplained drift or an unresolved history append marker fails startup.

See [session store recovery and crash durability](/configuration/session-store#recovery-state-and-crash-durability) for the durability limits that govern retry after restart.

Restore accepts compatible older checkpoint generations, but they carry no recovery records and cannot make an interrupted request retryable. Missing legacy fields are not inferred as zero measurements or registrations.

Checkpoint capture and restore preparation require both reserved model keys on every live handle. Incomplete or invalid live model metadata is rejected before apply, without changing checkpoint or session data, and startup performs no migration or deferred initialization for live sessions. Stored non-live sessions remain subject to the ordinary attach rules: missing settings and model keys are conditionally initialized on explicit attach, while present suffixless or invalid values are rejected.

Checkpoints preserve stored session metadata, including `SessionMeta.extra["session_settings_v1"]`, verbatim (`CQC-INV-90`). Restore never rewrites or resets captured settings; restored live handles keep stored settings unchanged (`PROTO-API-01`, `PROTO-API-06`).

Restored main-role selections are validated before apply. Malformed stored roles reject restore, and reconciliation never adopts a different frozen role; deferred missing initialization leaves an absent selection null (unroled). The stored role, including prompt, remains Ordinary metadata preserved verbatim.

Older recovery records without `streaming_timeout_ms` inherit the recorded request timeout; preserved retry links continue authenticating replay provenance, and missing links are not invented.

Memory and fallback checkpoint restore reconstructs stored conversation, child registrations, effective behavioral settings, inbox, and shared artifact state where captured, but cannot prove retry freshness across restart. Input-free retry is rejected as unverified until a new request supplies fresh evidence.

Child conversations with intact history can still be continued by an explicit task through `resume_subagent`, including legacy unnamed children whose absent title and registration remain readable. Restore never fabricates a title or renames a child.

A checkpoint restores data, not execution. It does not recreate active turns, live handles, worker queues, leases, or subagent quota permits, and it does not automatically resume or retry anything.

Transferred background tool tasks are not restored as running work. Their durable acknowledgements and reports remain in session history; unresolved acknowledgements become `outcome_unknown` reports on admission and are never re-executed.

After startup, no turn or child runs until new input or an explicit retry or resume request is admitted. A crash never creates a checkpoint generation; the next startup restores only the newest previously committed generation.
