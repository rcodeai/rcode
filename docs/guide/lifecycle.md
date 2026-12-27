---
title: Lifecycle & Signals
description: How rcode restores state, reloads configuration, and shuts down safely.
---

# Lifecycle & Signals

`rcode` keeps session data and checkpoints in separate locations. On startup, a preset restores its latest complete checkpoint before it accepts CLI input or daemon requests. A graceful exit can save a new checkpoint before the process stops.

## Default storage locations

- **Session data:** `rcode-chatbot` and `rcode-daemon` use JSONL session storage by default, under `~/.rcode/local/sessions/<session_id>/data/`. The `rcode-minimal` preset does not include a session store by default.
- **Checkpoints:** the default directory is `~/.rcode/local/checkpoints/<namespace>/`. The namespace is `chatbot`, `daemon`, or `minimal`, according to the preset.
- **Home directory:** rcode resolves `~` from `HOME` on Unix and `USERPROFILE` on Windows.

The session-data root can be changed with `session_store.data_dir`; the checkpoint root can be changed with `checkpoint.directory`. Both settings require a restart. See [session store configuration](/configuration/session-store) and [checkpoint configuration](/configuration/checkpoint) for details.

## Startup and restore

The chatbot and daemon presets load the selected TOML file and current environment overrides. When no explicit selector is set, the default file is `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix; `%USERPROFILE%\.rcode\shared\config.toml` on Windows).

If it is missing, startup creates its parent directories and writes a comment-only starter without overwriting an existing file. If home lookup or creation fails, they log a warning and continue without a configuration file, using preset/built-in defaults.

Selector precedence is `RCODE_CONFIG` (highest), `RCODE__CONFIG_LOADER__PATH`, then preset-supplied `config_loader.path`; missing files selected explicitly fail startup rather than being created. The built-in minimal preset has no configuration loader and does not read TOML or configuration environment overrides by default.

Before normal work begins, each preset initializes its `rcode-checkpoint-support` backend and restores the latest complete checkpoint. Chatbot and daemon discover the extension with the `chatbot` or `daemon` namespace supplied by the preset; minimal excludes the exact package from discovery and explicitly registers it with `minimal`.

If there is no checkpoint yet, the preset starts without restored state. Startup fails closed in these cases:

- A custom composition has no checkpoint backend registered. rcode does not silently skip restore.
- Another process holds the lock for the same checkpoint directory and preset namespace. The new process fails to start rather than using the same checkpoint store concurrently.
- The latest checkpoint is corrupt or incompatible with the running preset. Startup fails instead of silently starting with empty state or falling back to an older checkpoint.

Checkpoint generations preserve stored session metadata, including captured `NewSession` settings, verbatim; restore does not migrate or initialize live handles. Older stored sessions initialize missing settings and model selections only on explicit attach (`CQC-INV-90`, `PROTO-API-06`).

Stored main-role selections are validated before live handles are applied. Malformed stored roles fail restore, and reconciliation never adopts a different frozen role; legacy absent selections remain unroled (null). The stored role, including prompt, is Ordinary metadata visible in full `SessionMeta` responses, so never put secrets in roles.

## Recovery and explicit retry

Startup restore rebuilds persisted state; it never re-runs an interrupted turn or resumes a child conversation automatically. A crash that happens before a new checkpoint commit leaves the previous complete checkpoint authoritative, and a restart does not infer retry eligibility from stored metrics or history shape.

Transferred background tool calls are not ordinary turn retries. After handoff they are session-owned and survive ordinary turn completion or cancellation; explicit stop or session close cancels and drains them. Unresolved acknowledgements after a crash or restart become `outcome_unknown` reports on admission and are never re-executed.

Explicit retry is available only for the latest request of a live agent when the interruption is proven at a safe boundary, such as an observed cancellation, a settled model-request timeout or failure, or process loss after durable recovery state was saved at a safe boundary.

A timeout is not proof by itself if a model or tool effect remains in flight or unproven.

Completed or short-circuited turns, turns that reached the iteration ceiling, exhausted retry budgets, requests with unknown tool effects or uncertain descendant work, unsafe phases, mismatched history, and unverified state are rejected before any new work is dispatched.

A retry is input-free: it appends no duplicate user message, replays committed history without re-executing previously dispatched tool calls, never replays a dispatched call with unknown effects, preserves pending mailbox and shared artifact state, and starts a new execution with a fresh turn ID and journal record under the normal turn lifecycle, cancellation, and correlation.

Each execution has a unique journal `record_id`; `turn_id` is the caller correlation label, including legacy and repeated values. Each displayed turn keeps its own response anchor and interval metrics under its execution.

Each input-free retry retains trusted provenance to the original input anchor and its own attempt anchor and metric identity across later attempts, continuation tasks, checkpoints, and replay.

The streaming idle timeout pinned in recovery settings carries across retry and resume, and older records without it inherit the recorded request timeout.

The retry budget recorded for a request comes from `agent_runtime.max_retries`; each input-free retry consumes one attempt, and `0` disables explicit interrupted-request retry as well as provider request retries.

Use `/retry` in the chatbot CLI for the focused live session, or `turn.retry` on the daemon; both reject a missing, stored-only, or busy session without creating, attaching, or queueing work, and a rejected retry fabricates no prompt or turn events.

A child conversation is continued explicitly with `resume_subagent`: supplying a task continues the same registered child, including after a completed turn, while omitting the task requests the same safe retry of its latest interrupted request.

Newly spawned children receive a fresh canonical random-word ID (`agent-<word>-<word>-<word>`) unique within their session; stored or caller-supplied legacy child IDs remain valid unchanged. Fresh spawns also require a nonblank name, admitted uniquely per session after trimming.

Resume keeps the child's original identity, role, context mode, title, settings, ceilings, inbox, and shared artifact access, and never forks or recopies parent history. Legacy unnamed children keep an absent title and remain resumable; current authorization and parent/workspace restrictions can only narrow the original ceilings.

It is gated by the original launch kind's tool switch: a child launched by `spawn_subagent` needs `enable_builtin_subagent_tool`, and one launched by `spawn_custom_subagent` needs `enable_custom_subagent`. See [Agent runtime](/configuration/agent-runtime) and [Tool runtime](/configuration/tool-runtime) for details.

Retry freshness across a restart depends on verified durable recovery state.

JSONL crash retry requires `session_store.fsync_on_append = true` and a platform with durable replacement ordering (Unix); on Windows, retry after restart is disabled even with `fsync_on_append = true`.

Weaker or legacy records, older checkpoint generations without recovery evidence, and Memory or fallback checkpoint restores preserve applicable recoverable state where available but cannot authorize an input-free retry.

An explicit task continuation can still continue a registered child whose conversation history is intact. See [Session store](/configuration/session-store) and [Checkpoint configuration](/configuration/checkpoint) for the storage and restore rules.

## Signals and configuration reloads

The standard presets handle signals as follows:

| Signal | `rcode-chatbot` | `rcode-daemon` | `rcode-minimal` |
| :--- | :--- | :--- | :--- |
| `SIGINT` / `Ctrl+C` | Cancels an active turn; at an idle prompt, starts graceful shutdown. | An unhandled interrupt starts graceful shutdown. | An unhandled interrupt starts graceful shutdown. |
| `SIGTERM` (Unix) | Starts graceful shutdown. | Starts graceful shutdown. | Starts graceful shutdown. |
| `SIGHUP` (Unix) | Requests a configuration reload. | Requests a configuration reload. | No built-in configuration-reload handler. |

For chatbot and daemon, `SIGHUP` is a reload request, not the normal shutdown signal. You can also request an explicit reload with `/config reload` in the chatbot (or through daemon `command.execute`) or the daemon's direct `config.reload` JSON-RPC method; `/config reload` is the shared action and `/reload` is not an alias or command.

A reload with invalid TOML or invalid settings is rejected, leaving the active configuration in place. Some settings are restart-required and do not take effect until the next start; see the [configuration overview](/configuration/).

`NewSession` settings are captured when a session is created; hot reload changes future captures only. Explicit model resets use current global defaults for unroled sessions and frozen role-adjusted defaults for roled sessions, without changing captured settings (`CQC-INV-90`). A selected main role, including prompt, is frozen in that metadata as Ordinary values; never put secrets in roles.

The minimal preset does not include the configuration loader, so `SIGHUP` does not reload its configuration. See the [minimal template guide](/presets/minimal) for what the preset includes and how to compose additional functionality.

## Graceful shutdown

A graceful shutdown stops new external work and prepares a checkpoint before cancelling remaining work. The three standard presets allow up to **30,000 ms** for checkpoint preparation.

Background work does not bypass shutdown. Session closure cancels and drains transferred tasks; work left unresolved when a process stops is never replayed and appears as `outcome_unknown` on the next admission.

If preparation succeeds, rcode starts one atomic checkpoint commit; that commit is awaited to its actual result and is not cancelled once it begins.

Only after the commit returns does rcode cancel remaining work and allow up to a separate **5,000 ms** for background tasks to drain. Remaining tasks are aborted if they do not drain within that window.

If checkpoint preparation fails or its deadline expires before the atomic commit begins, no new checkpoint is committed and the previous complete checkpoint remains authoritative. The failure is reported rather than replaced with a successful-looking exit.

A forced shutdown is non-graceful and skips checkpoint preparation; a fatal runtime error or panic before the atomic commit begins also aborts preparation without committing a checkpoint.

If a forced shutdown, fatal error, or panic is observed after the atomic commit has begun, that commit is allowed to finish because an in-progress atomic publication is not rolled back.

For the first-run setup and preset commands, see [Getting Started](/guide/getting-started) and the [presets overview](/presets/).
