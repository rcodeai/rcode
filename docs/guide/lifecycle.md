---
title: Lifecycle & Signals
description: How rcode initializes, reloads configuration, recovers retries, and shuts down safely.
---

# Lifecycle & Signals

rcode has no global checkpoint or startup snapshot restore. Startup initializes validated extensions and the data root, then accepts work; sessions load only when attached through the active store. A graceful exit quiesces owners so each flushes its own state locally.

## Default storage locations

- **Data root:** Bootstrap selects one immutable `<DataRoot>` with `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`. Its fixed `shared` and `local` subtrees are `<DataRoot>/shared` and `<DataRoot>/local`, defaulting to `~/.rcode/shared` and `~/.rcode/local` under the default root. There is no `[data_store]` TOML section or `shared_dir`/`local_dir` key.
- **Session data:** `rcode-chatbot` and `rcode-daemon` use JSONL session storage by default, under `<DataRoot>/workspaces/<uuid-v4>/sessions/<session_id>/` (`~/.rcode/workspaces/<uuid-v4>/sessions/<session_id>/` under the default root). Each workspace UUID directory binds a canonical directory via `metadata.json`; legacy `<DataRoot>/local/sessions/` trees are never read, migrated, or deleted. The `rcode-minimal` preset includes no session store or data store.
- **Configuration:** chatbot and daemon use `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root) by default; minimal has no configuration loader.
- **Home directory:** rcode resolves default `~` paths and `~` bootstrap selections from `HOME` on Unix and `USERPROFILE` on Windows.

The data root is not a TOML field and requires a restart to change. Changing `--data-dir` or `RCODE_DATA_DIR` selects a new root; removed `data_store.shared_dir` and `data_store.local_dir` keys are rejected as unknown.

The session-data root can be changed with `session_store.data_dir`, which also requires a restart and uses `<data_dir>/sessions/<id>/` independently of workspace storage. Changing `DataRoot` or `data_dir` in configuration only selects a new location and moves nothing. To relocate stored default-workspace data itself, use the CLI or daemon move operations while sessions are unloaded, or manually move unleased session folders between workspace `sessions/` directories. Pending cross-device move journals recover under the workspace gate before workspace-mode session operations, including reads.

## Startup and initialization

Bootstrap resolves and registers the immutable `DataRoot` before configuration sources are prepared, and the host acquires exclusive lifetime ownership of that physical root before config or template access and holds its non-`Clone` guard past shutdown, all root I/O, and worker-thread joins. The chatbot and daemon presets then load the selected TOML file and current environment overrides. The default file is `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root) when no explicit selector is set.

If it is missing, startup creates its parent directories and writes a comment-only starter without overwriting an existing file. If no data root or home is available, or creation fails, they log a warning and continue without a configuration file, using preset/built-in defaults.

Selector precedence is `RCODE_CONFIG` (highest), `RCODE__CONFIG_LOADER__PATH`, then preset-supplied `config_loader.path`; missing files selected explicitly fail startup rather than being created. The built-in minimal preset has no configuration loader and does not read TOML or configuration environment overrides by default.

After configuration, startup validates and initializes discovered extensions in order. When present, `rcode-data-store` registers the `DataStore` service in `init` and activates the bootstrap-selected data root in `post_init`, creating and validating `<DataRoot>/shared` and `<DataRoot>/local` before normal work begins. Invalid configuration, extension initialization failure, or data-root failure aborts startup with no fallback.

Sessions are not loaded or restored globally at startup. Each session initializes missing `NewSession` settings only when attached, without re-resolving a selected role. Malformed stored roles reject attach, and missing role selections remain unroled. Stored metadata is never replaced by a global snapshot.

Model preset aliases are captured with each session. Stored resolved selections (physical or virtual provider targets, never aliases) remain unchanged on reload, and reloads never reinterpret a session's captured `agent_runtime.model_presets` map. See [session settings](/configuration/session-store#session-settings).

## Recovery and explicit retry

Startup never re-runs an interrupted turn or resumes a child conversation automatically. A restart does not infer retry eligibility from stored metrics or history shape.

Transferred background tool calls are not ordinary turn retries. After handoff they are session-owned and survive ordinary turn completion or cancellation; explicit stop or session close cancels and drains them. Unresolved acknowledgements after a crash or restart become `outcome_unknown` reports on admission and are never re-executed.

Explicit retry is available only for the latest request of a live agent when the interruption is proven at a safe boundary, such as an observed cancellation, a settled model-request timeout or failure, or process loss after durable recovery state was saved at a safe boundary.

A timeout is not proof by itself if a model or tool effect remains in flight or unproven.

Completed or short-circuited turns, turns that reached the iteration ceiling, exhausted retry budgets, requests with unknown tool effects or uncertain descendant work, unsafe phases, mismatched history, and unverified state are rejected before any new work is dispatched.

A retry is input-free: it appends no duplicate user message, replays committed history without re-executing previously dispatched tool calls, never replays a dispatched call with unknown effects, preserves pending mailbox and shared artifact state, and starts a new execution with a fresh turn ID and journal record under the normal turn lifecycle, cancellation, and correlation.

Each execution has a unique journal `record_id`; `turn_id` is the caller correlation label, including legacy and repeated values. Each displayed turn keeps its own response anchor and interval metrics under its execution.

Each input-free retry retains trusted provenance to the original input anchor and its own attempt anchor and metric identity across later attempts, continuation tasks, and replay.

The streaming idle timeout pinned in recovery settings carries across retry and resume, and older records without it inherit the recorded request timeout.

The retry budget recorded for a request comes from `agent_runtime.max_retries`; each input-free retry consumes one attempt, and `0` disables explicit interrupted-request retry as well as provider request retries.

For root retries only, an explicit session model change can renew an exhausted budget and adopt the new model candidates when both the explicit model snapshot and effective candidate list changed since the last execution and `max_retries > 0`. All non-budget safety gates still apply. Config-only reloads, unchanged or reverted `A → B → A` selections, repeated retries without a new model change, legacy snapshot-less records, and child retries never refill budget.

Use `/retry` in the chatbot CLI for the focused live session, or `turn.retry` on the daemon; both reject a missing, stored-only, or busy session without creating, attaching, or queueing work, and a rejected retry fabricates no prompt or turn events.

A child conversation is continued explicitly with `resume_subagent`: supplying a task continues the same registered child, including after a completed turn, while omitting the task requests the same safe retry of its latest interrupted request.

Newly spawned children receive a fresh canonical random-word ID (`agent-<word>-<word>-<word>`) unique within their session; stored or caller-supplied legacy child IDs remain valid unchanged. Fresh spawns also require a nonblank name, admitted uniquely per session after trimming.

Resume keeps the child's original identity, role, context mode, title, settings, ceilings, inbox, and shared artifact access, and never forks or recopies parent history. Legacy unnamed children keep an absent title and remain resumable; current authorization and parent/workspace restrictions can only narrow the original ceilings.

It is gated by the original launch kind's tool switch: a child launched by `spawn_subagent` needs `enable_builtin_subagent_tool`, and one launched by `spawn_custom_subagent` needs `enable_custom_subagent`. See [Agent runtime](/configuration/agent-runtime) and [Tool runtime](/configuration/tool-runtime) for details.

Retry freshness across a restart depends on verified durable recovery state.

JSONL crash retry requires `session_store.fsync_on_append = true` and a platform with durable replacement ordering (Unix); on Windows, retry after restart is disabled even with `fsync_on_append = true`.

Weaker or legacy records and memory-backed session state preserve applicable recoverable state where available but cannot authorize an input-free retry after restart. An explicit task continuation can still continue a registered child whose conversation history is intact.

See [Session store](/configuration/session-store) for storage and recovery rules.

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

Graceful shutdown stops new ingress, then drains producers and observers in order so owners can quiesce and flush their own state locally. Session and extension persistence happens during this drain. The standard presets allow **30,000 ms** for these drain phases.

After drain, core force-cancels remaining root work and allows a separate **5,000 ms** window for remaining run tasks to drain before running reverse-topological shutdown. Tasks still running when that window expires are aborted.

If graceful drain exceeds its 30,000 ms deadline, remaining drain phases are skipped and the run phase reports a timeout; the separate 5,000 ms post-cancel drain still applies. A fatal runtime error or forced work cancellation skips graceful drain entirely.

Background work does not bypass shutdown. Session closure cancels and drains transferred tasks; work left unresolved when a process stops is never replayed and appears as `outcome_unknown` on the next admission.

No global state is captured, committed, or restored during shutdown. Failures in drain or shutdown are reported; there is no older snapshot fallback.

For the first-run setup and preset commands, see [Getting Started](/guide/getting-started) and the [presets overview](/presets/).
