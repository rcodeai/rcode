---
title: Daemon Preset
description: Configure and call the rcode-daemon JSON-RPC service.
---

# `rcode-daemon`

`rcode-daemon` is a headless, multi-session service. Clients send JSON-RPC 2.0 messages over newline-delimited JSON (NDJSON), using loopback TCP by default or another supported transport.

The daemon binary accepts no subcommands and only the bootstrap `--data-dir <path>` option (also `--data-dir=<path>`). It reads the selected TOML file and environment variables. When turns use an LLM, declare a provider in `[llm_providers]`; setting an API key alone does not register one (see [LLM provider configuration](/configuration/llm-providers)).

The preset includes JSONL session storage, a bootstrap-selected data root with fixed shared/local storage, and context management. It has no global checkpoint or startup snapshot restore; sessions load when attached, and shutdown flushes owner-local state during graceful drain.

## Provider accounts

Chatbot and daemon include the shared `/provider` command, but the command itself supplies no account handler (`PCM-EXC-01`). Use `command.list`, `command.complete`, and `command.execute`; the [chatbot examples](/presets/chatbot#provider-accounts) cover account operations, including supported removal.

```json
{"jsonrpc":"2.0","id":70,"method":"events.subscribe","params":{"global":true,"events":["operation.message"]}}
{"jsonrpc":"2.0","id":71,"method":"command.execute","params":{"input":"/provider ls"}}
{"jsonrpc":"2.0","id":72,"method":"command.execute","params":{"input":"/provider login <family> <method>"}}
```

Replace placeholders with listed IDs. Subscribe before the action to receive eligible global `provider.auth.action`, `provider.auth.challenge`, and `provider.auth.result` messages; delivery is best-effort and not replayed. Query `/provider ls` for current status and outstanding instructions instead of relying on notifications (`PCM-API-02`, `PAU-API-03`).

Account-backed providers publish their complete active provider handle set live through the shared dynamic provider owner; login, logout, removal, and recovery take effect without restarting, and no provider-list configuration key is used. Unrelated configuration reloads preserve unchanged active provider handles and catalog identity.

The daemon does not authenticate peers. Authorization instructions can contain a URL and user code and are visible to global subscribers, so allow only trusted clients to access endpoints, streams, and subscriptions.

## Build and run

Run Cargo from the repository root using the root-only repository aliases (do not `cd rcode` first). `cargo rcode-preset` composes local `user_extensions/*` into a generated variant and forwards the invocation working directory and arguments.

Building requires initialized vendored submodules and a C compiler for the native grammar code; see [Getting Started](/guide/getting-started#source-checkout).

```sh
cargo rcode-preset run daemon
```

A direct stock build without local composition remains available:

```sh
cargo run --release --manifest-path rcode/presets/daemon/Cargo.toml
```

For `cargo rcode-preset build` and `run`, the default is `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored, and combining `--dev` with another profile is rejected. Arguments after `--` are never profile selectors. Direct stock commands do not inject a profile.

The data root precedence is `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`; it is not a TOML field, and the removed `[data_store]` section and `shared_dir`/`local_dir` keys are rejected as unknown.

The default configuration file is `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root `~/.rcode`; Unix home uses `$HOME`, Windows uses `%USERPROFILE%`). If it is missing and no explicit path selector is set, startup creates the parent directories and a comment-only starter without overwriting an existing file.

If no data root or home is available, or creation fails, startup logs a warning and continues without a config file using preset/built-in defaults.

`RCODE_CONFIG` is the highest-priority selector and overrides the default; a missing file selected explicitly (including via `RCODE__CONFIG_LOADER__PATH` or preset-supplied `config_loader.path`) fails startup rather than being created. See the [configuration overview](/configuration/) for the complete selector order.

## Vault and macOS Keychain

`rcode-daemon` composes `rcode-vault` and replaces its zero-argument factory before engine initialization with `VaultExtension::new(home)`, using the process home (`HOME` on Unix, `USERPROFILE` on Windows).

Startup registers the typed `Vault` service and captures the optional `[vault]` configuration without opening files, creating keys, or prompting the credential store.

Storage is created or opened only on the first vault operation; if no consumer uses the vault, no database is created. Provider reload does not reinitialize the vault. Existing provider `api_key` configuration is not imported or migrated.

All `[vault]` fields are optional, unknown fields and invalid types are rejected, and every field requires a process restart; a reload cannot change the active vault.

Explicit paths accept only absolute paths or `~/` paths resolved against the injected home; they are validated lexically before use, and `store_path` and `key_path` must differ. Omitted paths follow the bootstrap-selected data root. A path change selects a location; it never moves, searches for, or deletes files.

| Field | Type | Omitted | Meaning |
| --- | --- | --- | --- |
| `system_storage` | Boolean | Automatic | `true` requires system credential-store custody; `false` selects private file custody without probing the OS service; omitted selects automatic custody. |
| `store_path` | File path | `<DataRoot>/local/vault.db` (`~/.rcode/local/vault.db` under the default root) | Single `redb` database file, directly inside the `local` directory. |
| `key_path` | File path | `<DataRoot>/local/vault.key` (`~/.rcode/local/vault.key` under the default root) | Private master-key file used only in file custody. |

```toml
[vault]
system_storage = true
store_path = "~/.rcode/local/vault.db"
key_path = "~/.rcode/local/vault.key"
```

These explicit `~/` paths resolve from the home directory, not the data root. Omit either field to follow the selected data root instead.

In automatic custody (omit `system_storage`), first initialization prefers the noninteractive OS credential service and uses the private key file only when the OS credential backend is confirmed unavailable; locked, denied, cancelled, timed-out, or failed access does not trigger fallback.

Automatic custody pins the selected custody mode: later changes in system availability do not migrate it.

On the first use of file custody per vault per process, including reopen, automatic mode emits the best-effort `vault.key_file_fallback` global notification warning that copying both files defeats protection. It never exposes paths, credentials, or backend errors.

Explicit file custody (`system_storage = false`) is silent: it emits no `vault.key_file_fallback` notification or fallback diagnostic. Explicit system custody (`system_storage = true`) requires the OS credential service and fails closed when it is unavailable instead of falling back to a file.

Only an explicit `system_storage` value that conflicts with existing custody at first use starts a custody migration (`true` for a file-custody vault, or `false` for a system-custody vault). A process already activated in an explicit mode rejects a conflicting change instead of migrating again; restart to apply a changed setting.

Migration generates a fresh master key, salt, and destination locator, re-encrypts every record in one durable database commit, verifies destination custody, and then automatically deletes only the matching old OS credential or verified private key file, including directory synchronization.

Old data remains authoritative until that commit; an uncertain commit deletes neither key, and interrupted migration is recovered and reconciled before normal access without losing committed data, silently reversing direction, or deleting unrelated or replacement key material.

After each completed migration, the vault emits the best-effort `vault.key_migrated` global notification with the same routing and status; it never reports success while cleanup is unresolved.

The warning states the migration direction and backup impact:

- migration does not delete older backups;
- an earlier database backup can remain readable with a backup or copy of the previous key; and
- after migrating to file custody a backup containing both `vault.db` and `vault.key` defeats at-rest protection.

On macOS, the daemon enables GUI Keychain authorization independently of terminal attachment. Keychain Access may ask to authorize the executable accessing a vault item.

Review the named executable's identity and code signature, and authorize only that specific trusted executable; do not widen access to all applications or trust executables automatically. The daemon can display this prompt without an interactive terminal, so a pending authorization can block access in a headless deployment.

Denied or cancelled access, a locked keychain, or another access failure remains fail-closed: it does not widen the Keychain ACL or trigger file custody.

A private key file is permitted only when the OS credential backend is confirmed unavailable in automatic mode or when explicitly selected with `system_storage = false`; denial is not evidence of unavailability. Copying both `vault.db` and `vault.key` defeats protection.

## Transports

Choose the transport with `frontend.daemon.transport` as described in the [frontend daemon configuration](/configuration/frontend-daemon):

| Type | TOML value | Behavior |
| --- | --- | --- |
| `tcp_loopback` | `{ type = "tcp_loopback", port = 7878 }` | Default. Binds only to `127.0.0.1`. Set `port = 0` to ask the operating system for an ephemeral port. |
| `stdio_ndjson` | `{ type = "stdio_ndjson" }` | Reads and writes one JSON-RPC frame per line on standard input/output. **Standard output is reserved exclusively for protocol frames.** Logs go to stderr by default, or to the path set by `observability.log_file` (see [observability configuration](/configuration/observability)). |
| `unix_socket` | `{ type = "unix_socket", path = "/tmp/rcode-daemon.sock" }` | Available on Unix systems; a leading `~` or `~/` expands against the process home. The socket file is cleaned up when the daemon exits. |

### Live transport changes

The configured `transport` is the committed target; the active bound endpoint is the address or socket path actually accepting connections, including the resolved port for `port = 0` and the resolved path for `~/`.

A same-type TCP port or Unix socket path change is hot and reports no pending path. Only changing the connection type (`tcp_loopback`, `unix_socket`, `stdio_ndjson`) requires a restart; it reports `frontend.daemon.transport` pending until restart or until the configured type matches the active type again. The daemon prepares the new listener asynchronously and preserves existing connections, their state, and the shared connection limit.

On bind failure, the commit succeeds without a pending path, the old endpoint keeps serving existing and new clients, and the daemon logs and reports the error while retrying asynchronously. A newer committed target supersedes the retry, and startup bind failure aborts startup.

## `frontend.daemon` configuration

> **Defaults:** every field is optional. If `[frontend.daemon]` is absent, all built-in defaults apply. In a present table, omitted fields use their defaults—for example, omitting `max_connections` keeps `64`—and malformed explicit values are rejected.

This complete example uses the default transport and limits:

```toml
[frontend.daemon]
transport = { type = "tcp_loopback", port = 7878 }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
```

To choose another transport, replace the `transport` value with one of the values in the table above. These fields set the connection limit, maximum size of one incoming frame, per-connection request refill rate, and per-connection burst limit, respectively. `max_frame_bytes` also accepts strict size strings such as `1MiB`.

## Scheduled triggers

Add one `[[frontend.daemon.schedules]]` table for each periodic prompt. Each table requires `id` (string), `session_id` (string), `interval_secs` (integer of at least `1` or exact whole-second duration string such as `"1h"`), `prompt` (string), and `enabled` (boolean). Add the schedule after the complete `[frontend.daemon]` settings above:

```toml
[[frontend.daemon.schedules]]
id = "hourly-check-in"
session_id = "replace-with-an-existing-session-id"
interval_secs = 3600
prompt = "Review the latest activity and summarize anything that needs attention."
enabled = true
```

The first prompt is submitted after one full interval; it does not run immediately at startup. When the configured schedule list changes, the daemon stops the old timers and creates timers for the new list.

A scheduled prompt targeting an unknown session follows `agent_runtime.auto_create_session` (see [agent runtime configuration](/configuration/agent-runtime)): the default is `false`, so create the session first or explicitly enable automatic session creation.

## JSON-RPC 2.0 protocol

Every transport uses one JSON object per NDJSON line; batch arrays are unsupported. A request uses `jsonrpc: "2.0"`, a canonical, case-sensitive `method`, optional object `params`, and an optional `id`.

IDs may be strings, numbers, or `null`; `id: null` is an ID-bearing request, while an omitted ID is a notification and receives no response. A server notification has a `method` and `params` but no `id`. With `stdio_ndjson`, stdout is reserved exclusively for protocol frames.

Each ID-bearing request is dispatched independently. A pending `turn.submit` does not prevent another request on that connection, including `turn.cancel`; replies may complete out of order and retain their request IDs. The response writer prioritizes replies over best-effort notifications.

### Methods

Read methods return their listed result shape directly. Business actions return an `OperationResult<T>` as `{"operation_id":"<opaque-id>","outcome":<typed-result>}`. The daemon issues operation IDs; they are not the JSON-RPC ID and cannot be supplied in `params`. Control methods return acknowledgements without operation IDs.

| Method | Parameters | Result |
| --- | --- | --- |
| `health` | None; use `{}` or omit `params`. | `{ status: "ok", config_version, metrics }`; `metrics` is an `AgentMetrics` object or `null`. |
| `session.create` | Optional `title` (string), `metadata` (string-to-string object), `directory` (string), and `role` (string, a configured main-eligible role; unknown or subagent-only roles are rejected before creation). A supplied directory must exist; relative paths resolve against the daemon process working directory, and omission defaults to it. | `OperationResult<SessionCreateResult>`: `outcome.meta` is the created `SessionMeta` (with its canonical absolute `directory` and no summary field; full `extra[\"session_settings_v1\"]` includes captured `model_presets`, any selected role, and its prompt as Ordinary metadata) and sibling `outcome.workspace_trust_summary` is the fresh session's coarse summary string, delivered only inline in this response and never broadcast. Creation does not change the daemon process working directory; omitted `role` creates an unroled session. |
| `session.list` | None; use `{}` or omit `params`. | Existing `SessionMeta` array: active sessions from the controller, or stored sessions from the store when the controller is absent. Recorded directories, metadata, and `extra` are included when present, including any selected main role. |
| `session.stored.list` | Strict `{}`. | Array of `{ session_id: string, title: string \| null, directory: string \| null }` safe projections. `directory` comes from enclosing workspace `metadata.json` for default JSONL (or the stored directory for explicit/custom stores) and is `null` when absent; no `workspace_id` or physical root is exposed. |
| `workspace.list` | Strict `{}`. | Array of `{ workspace_id: string, directory: string }` from root `WorkspaceStorage::list()` in ascending `(directory, workspace_id)` order. Never exposes physical `root`, creates or writes nothing, and returns a fixed failure (not `[]`) when the service is absent or listing fails. |
| `workspace.move` | Strict `{ source_directory: string, destination_directory: string }`; canonical absolute path strings passed verbatim. | `OperationResult<MoveOutcome<{ workspace_id: string, directory: string }>>`, so `outcome` is `{ value: { workspace_id, directory }, durability_warning }`. Delegates only to root `WorkspaceMoves`. |
| `session.subagents.list` | Required `session_id` (string); strict parameter object. | `SubagentSummary[]` for the current live session, including nested children. Each summary has `child_agent_id`, `parent_agent_id`, `context_mode`, `running`, and optional `role`, `title`, `task_summary`, `created_at`, `resumed_at`, `failed`, `retryable`; absent optional fields are omitted. |
| `session.subagents.view` | Required `session_id` and `child_agent_id` (strings); strict parameter object. | Display-only `SubagentView` `{ summary, messages, live, metrics, truncated }` for that child in the current live session, including inherited context and in-flight output. Tool messages, live tool activities, and terminal background reports may carry optional typed `presentation` snapshots with `preview`, `result_segments` (an array of `{ format, text, max_lines? }` objects with `format` `"plain"` or `"markdown"`, omitted when empty), `result_header_suffix`, `hook_rewritten`, and ordered `consumed_report_execution_ids`; absent fields are omitted. |
| `session.tools.list` | Strict parameters: required `session_id` (string), optional `cursor` (string), and optional `limit` (integer, default `50`, range `1..=100`). | Private `ToolPresentationPage` `{ items, next_cursor }` of ordered root tool-invocation summaries for the current live session, including in-flight work, settled history, background acknowledgements, and independent terminal reports; summaries omit `content`, `preview`, and callback display fields (`result_segments`, `result_header_suffix`), retain `hook_rewritten` when true, and `next_cursor` is `null` when no more rows exist. |
| `session.tools.view` | Required `session_id` and `execution_id`; optional `offset_chars` (default `0`) and `limit` (default `16384`, range `1..=16384`). Both count Unicode scalar values. | Private `ToolPresentationDetail` `{ presentation, next_offset_chars }`; `content` is omitted when absent, for a `backgrounded` acknowledgement, or for a `reference` unless it is a confirmed failure. `result_segments` is omitted when empty or for `reference`; `next_offset_chars` is `null` when complete. |
| `session.attach` | Required `session_id` (string). | `OperationResult<{ session_id: string, title: string | null }>` for the attached session. |
| `session.close` | Required `session_id` (string); optional `reason` (string). | `OperationResult<{ closed: boolean }>`; closes live session state only and does not delete stored data. |
| `session.delete` | Required `session_id` (string) and `confirm: true` (JSON boolean). | `OperationResult<{ session_id, status: "deleted" \| "not_found" \| "closed_but_not_deleted", was_live: boolean }>`; deletion is a separate confirmed action from close. |
| `session.move` | Strict `{ session_id: string, destination_directory: string }`; exact full session ID and canonical absolute destination path passed verbatim. | `OperationResult<MoveOutcome<SessionMeta>>` with `outcome: { value: SessionMeta, durability_warning }` and `outcome.value.directory` projected to the destination workspace. Delegates only to root `WorkspaceMoves`. |
| `session.update_model` | Required `session_id`; optional `model` (complete `provider/model:level` target, `@preset` alias string, or `null`) and `fallbacks` (array of selection strings using the same syntax, `[]`, or `null`). | `OperationResult<SessionMeta>`. Omitted fields preserve their selections; explicit `null` resets that field to the session reset default: frozen role-adjusted defaults for a roled session, or the current global `agent_runtime` value for an unroled session. `[]` stores a present empty fallback list. Resets never change captured `NewSession` settings. `@name` aliases resolve against the session's captured `agent_runtime.model_presets` map, and stored selections contain only resolved complete targets with physical or virtual provider IDs, never aliases. Every non-alias non-null target requires its final `:level` and complete `provider/model:level` syntax. |
| `provider.list` | None; use `{}` or omit `params`. | `{ providers: [{ provider_id, state, model_count }] }`; one safe row for each enabled provider instance. |
| `provider.usage` | Optional `provider` (physical provider ID) and `refresh` (boolean, default `false`); omission selects all physical providers. | Quota reports with status, observation time, available limits and safe diagnostics; virtual groups are not quota sources. |
| `balance.show` | Optional `provider` (virtual group ID); omission selects all groups. | Group and member health, cooldown, known quota and live load. |
| `balance.rebalance` | Optional `provider` (virtual group ID); omission selects all groups. | `OperationResult` with disjoint `moved`, `pending` and `unchanged` counts. Under `least_sessions`, idle moves may apply immediately and busy moves defer to a safe boundary. Under `cache_aware`, moves queue as process-local intents that take effect only on each segment's next safe unpinned adopted request. |
| `model.list` | Optional `provider` (configured provider ID); omission selects all enabled providers. | `{ providers: [{ provider_id, state, models: [{ id, display_name?, context_window?, max_output_tokens?, thinking_levels?, vision?, tool_calling? }] }] }`; unknown model metadata is absent. |
| `model.refresh` | Optional `provider` (configured provider ID); omission requests refresh for all enabled providers. | `OperationResult<{ providers: [{ provider_id, state, model_count }] }>` with safe aggregate state and counts. |
| `turn.submit` | Required `session_id` and `input` (strings); optional `images` (array of `{ mime_type: string, data_base64: string }`). `mime_type` must be exactly `image/png`, `image/jpeg`, or `image/webp`; `data_base64` is standard padded base64, never paths or URLs. | `OperationResult<TurnSubmitResult>`: `outcome.turn` is the plain `TurnCompletedEvent` from the actual terminal execution (status, content/error, usage, optional metrics, operation correlation, never a summary field) and sibling `outcome.workspace_trust_summary` is present only when this call implicitly auto-created the session (omitted for pre-existing or attached sessions). The daemon transports images without decoding them; the runtime normalizes them and may reject the submission. |
| `turn.retry` | Strict `{ session_id: string }`; no other fields. | `OperationResult<TurnCompletedEvent>` directly (no `TurnSubmitResult` wrapper and no summary field) with a fresh turn ID and no new input. Only an idle live session whose latest request is a proven interrupted request is eligible; other requests are rejected without dispatch, and no session is created or attached. |
| `turn.cancel` | Required `session_id` (string); optional `turn_id` (string). | `OperationResult<{ accepted: boolean }>`; `accepted` reports cancellation request admission, not terminal completion. |
| `turn.injection.targets` | Strict `{ session_id: string }`. | Live `InjectionTarget[]` for the exact session; open targets only, with no implicit attach. |
| `turn.injection.list` | Strict flat target `{ session_id, agent_id, execution_id }`. | Pending `PendingInjection[]` in delivery order, system FIFO then user FIFO. |
| `turn.injection.enqueue` | Strict flat target plus `role` (`"user"` or `"system"`), `content` (string), and optional `timeout_ms` (unsigned integer or `null`). | `OperationResult<PendingInjection>`. Content must be nonblank; omitted or `null` timeout waits indefinitely and `0` interrupts immediately. |
| `turn.injection.enqueue_batch` | Strict flat target plus `requests: InjectionRequest[]`. | `OperationResult<PendingInjection[]>`; a nonempty batch is admitted atomically with receipts in request order and no partial admission. |
| `turn.injection.pop` | Strict flat target plus `role`. | `OperationResult<PendingInjection \| null>`; withdraws the newest pending entry of that role. |
| `turn.injection.remove` | Strict flat target plus `id`. | `OperationResult<PendingInjection \| null>`; withdraws only the matching pending entry; a claimed or unknown entry returns `null`. |
| `turn.metrics.list` | Required `session_id`; optional `after_record_id` (string) and `limit` (integer, default `32`). | Append-ordered `TurnMetricsPage`; `limit` must be in `1..=64`. Totals preserve the additive `cache_usage` field wherever exposed. |
| `status.turn.get` | Strict `{ session_id: string, record_id: string, interval_index?: integer }`; `interval_index` is zero-based and omitted selects the latest interval. | `{ template: string[], values: map<string, string> }` for the latest or selected interval of the exact execution; the template is unchanged, values are raw per base key (both duration keys in milliseconds), and legacy whole-execution projection applies only to legacy records without intervals when `interval_index` is omitted. `turn_cache_rate` is a raw decimal fraction string when available. |
| `status.top.get`, `status.bottom.get` | Required `session_id` (string). | `{ template: string[], values: map<string, string> }` for the selected bar; the template is unchanged and values are raw for selected registered declarations keyed once per resolved key, including extension keys and `cache_rate` as a raw decimal fraction string when available. |
| `status.top.watch`, `status.bottom.watch` | Required `session_id` (string). | `{ "watching": true }` after installing a connection-local watch; no snapshot is included. |
| `status.top.unwatch`, `status.bottom.unwatch` | Required `session_id` (string). | `{ "watching": false }` after removing that bar/session watch. |
| `config.reload` | None; use `{}` or omit `params`. | Direct reload RPC, unchanged: `OperationResult<{ status: "Applied" \| "Partial" \| "Unchanged", version, pending_paths }>` with the complete sorted pending restart-required paths. The shared `/config reload` command uses the same operation-aware reload facade; `/reload` is not an alias or command. |
| `command.list` | None; use `{}` or omit `params`. | Shared `CommandSpec` descriptors from the registry for every accepted stream, or `[]` if no registry is registered. Frontend-local commands are omitted. Descriptors carry the grammar and optional argument `syntax_label` fields, never a `usage` field. |
| `command.complete` | Required `input`; optional `cursor` (UTF-8 byte offset, default input byte length) and `session_id`. | `CompletionResult` or `null`, using the same registry view as listing and execution.<br>For `/config`, completion offers only verified static path metadata plus owner-approved `set` syntax hints (booleans, quotes, quoted enum choices, and array brackets/elements), never actual configured values or dynamically enumerated collection members; a candidate may carry `cursor_offset` to place the cursor inside its insertion.<br>`/model` uses the shared staged provider/model/level projection and cached catalog, without provider I/O.<br>Completion labels and hints use compact grammar-generated syntax with descriptor descriptions and no ANSI styling. |
| `command.execute` | Required `input`; optional `session_id`. | `Query` returns raw `CommandOutput`; `Action` returns `OperationResult<CommandOutput>`. Caller-bound `/config` reads and previews return raw output; an admitted mutation or `/config reload` returns an operation result with the exact Loader-issued ID. Confirmation is ordinary command input and uses no client-supplied proof. |
| `approval.subscribe` | Required `session_id` (string) for a live session. | `{}` acknowledgement. The calling connection becomes the sole approval owner for that session. |
| `approval.list` | Required `session_id` (string). | `ApprovalRequest[]` in arrival order for the owning connection; each has `request_id`, `session_id`, `agent_id`, `turn_id`, `call_id`, `description`, nested `operation`, and optional `preview`. When the full encoded reply including its ID and newline would exceed the outbound frame bound, present previews are omitted and sibling `preview_paged: true` is set on those requests only; all requests and operation fields remain. |
| `approval.preview.read` | `{ session_id, request_id, offset_chars?, limit? }` under the same live session and subscription ownership as `approval.list`. Offsets and limits count Unicode scalar values after JSON escaping; offset defaults to `0`, and limit defaults to `16384` with range `1`–`16384`. | `{ content, next_offset_chars? }` slices the complete serialized preview JSON for a pending request. The next offset is present only while more remains. Foreign, retired, unavailable, or preview-less requests fail without content. |
| `approval.respond` | `request_id` (string), `allow` (boolean), and optional nonblank `what_to_do_instead` (string, only with `allow: false`). | `{}` acknowledgement. Unknown, stale, and foreign responses fail without changing pending state. |
| `approval.unsubscribe` | Required `session_id` (string). | `{}` acknowledgement. Closes ownership and denies pending requests for that session. |
| `events.subscribe` | Strict event selector described below. | `{ scope, events, source_id? }` acknowledgement after installation; `source_id` is included only when a global selector requests `operation.message`, and identifies this connection. |
| `events.unsubscribe` | Same strict selector as `events.subscribe`. | `{ scope, events }` acknowledgement after removing the selected routes. |

Action outcomes and owner events are separate channels. A direct action result is returned only for an ID-bearing JSON-RPC request and is not a receipt that any notification was delivered.

Each admitted action has one actual owner that publishes one value-free `activity.completed` event at its terminal outcome. The event and any direct result correlate by `operation_id`; neither is synthesized from the other.

Ordinary `command.execute` actions without a JSON-RPC `id` still run as notifications, with no direct reply or result lookup. Caller-bound commands such as `/config` require an ID-bearing request; an ID-less caller-bound execution is ignored without editor effects. Read and control methods have no operation ID or activity event.


For covered admitted actions (session create/close/delete/model mutation and config reload/editor mutation), the outer owner also makes one safe global `operation.message` attempt, independent of `activity.completed`, the direct result, and business/state events. A failed config reload or editor validation carries the same actionable owner `ConfigDiagnostic` once to all subscribers.

An admitted `balance.rebalance` action likewise makes one global `balance.rebalance` message attempt, including no-op and failure outcomes. Later pending cutover does not produce another message. Usage and balance reads have no operation ID (`BAL-API-05`, `PROTO-API-12`).


The summary reports an outcome, not state; only actual owner-published events such as `session.created` or Core `config.*` events establish those facts.

The message content omits private input, titles, raw configuration paths/values, model output, raw errors, and credentials (`CTR-EVT-02/03`, `PROTO-API-03/08/12`, `DMN-API-03`).

`turn.submit` stays pending until the actual turn completes and returns that terminal result in its single JSON-RPC response. Do not wait for `session.turn.completed` to construct or confirm the response: event observation and client delivery are independent and best-effort.

When `images` is nonempty, the runtime validates and normalizes the batch before dispatch. Rejection fails the action without partial image acceptance; see [context images](/configuration/context-management#images).

If explicitly subscribed, a client may separately receive the actual `session.turn.completed` owner event.

`turn.submit` and `session.turn.completed` correlate by the caller `turn_id`; the execution journal assigns each execution its own unique `record_id`. One execution may contain multiple displayed turns, each represented by a response interval and footer.

`turn.retry` returns the same direct terminal result using a fresh turn ID and no new input, and rejects ineligible requests without creating, attaching, queueing, or dispatching work. It is never invoked automatically on startup, cancellation, or process loss.

Like `/retry` in the CLI, it appends no duplicate user input, replays committed history without re-executing previously dispatched tool calls, and preserves pending mailbox and shared artifact state. It also shares the root-only model-switch retarget rule: an explicit model change that alters both the explicit model snapshot and effective candidates can admit a retry with `max_retries > 0` despite prior budget exhaustion, spending one fresh budget and using the new candidates while keeping all non-budget safety gates unchanged.

Each input-free retry retains trusted provenance to the original input anchor and keeps its own display anchor and metric identity across later attempts, continuation tasks, and replay. Caller `turn_id` values, including legacy and repeated labels, remain valid; `record_id` identifies each new retry or resume execution, and each displayed turn keeps its own response interval and anchor.

Retries are rejected before dispatch with a normal action error and no fabricated `session.turn.started` or `session.turn.completed` events for any of these:

- completed or short-circuited turns;
- iteration-ceiling or retry-budget exhaustion (`agent_runtime.max_retries`);
- unknown tool outcomes;
- uncertain descendants;
- unsafe phases;
- history mismatches;
- busy or stored-only sessions; or
- unverified recovery state;

Child conversations, including legacy unnamed children, are not resumed by a daemon RPC; a turn can continue one with the model's `resume_subagent` tool under the switch rules in [Tool runtime](/configuration/tool-runtime#resuming-a-child). See [Agent runtime](/configuration/agent-runtime#recovery-and-explicit-retry) for the shared safe retry contract.

`turn.cancel` returns only whether cancellation was accepted; the original submit resolves to its own terminal result.

### Shell and file approvals

The `shell` tool and built-in file tools ask through one approval service. Shell asks come from `[shell]` policy; file asks come from `tool_runtime.file_policy` action `ask` or unmatched targets outside the effective workspace. Strictly narrowed child workspaces deny instead of asking.

A daemon connection must subscribe to a live session before it can receive or answer requests. Subscriptions use reliable RPC replies, not events or command confirmations, so approval remains serviceable while a turn is pending, including background and child work.

```json
{"jsonrpc":"2.0","id":1,"method":"approval.subscribe","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":2,"method":"approval.list","params":{"session_id":"sess-1"}}
```

`approval.list` returns pending requests owned by that connection. Each identifies the session, agent, turn, call, description, and nested `operation` tagged by `type`: `shell`, `file`, or `virtual_file`. File previews are display-only objects tagged by `kind` (`read`, `edit_preimage`, `write`, or `edit`). Optional `read.content` is `{ format, text }` (`"plain"` or `"markdown"`), omitted when absent; version tokens never serialize.

If the encoded reply including its ID and newline would exceed the outbound frame bound, each present preview is omitted and a sibling `preview_paged: true` is set on those requests only; every request and operation field is retained. Read serialized preview JSON through `approval.preview.read` with scalar `offset_chars` and `limit` (1–16384, default 16384) to receive `{content, next_offset_chars?}` slices. Ownership and live session state are rechecked on every page.

```json
[{"request_id":"req-1","session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","call_id":"call-1","description":"Push current branch","operation":{"type":"shell","kind":"external","target":"/usr/bin/git","args":["push"],"cwd":"/repo","command":"git push origin main","shell_type":"bash"}}]
```

```json
[{"request_id":"req-2","session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","call_id":"call-2","description":"Edit file","operation":{"type":"file","action":"edit","workspace_root":"/repo","path":"/repo/src/main.rs","resolved_path":"/repo/src/main.rs"}}]
```

File operations carry `action`, `workspace_root`, `path`, and `resolved_path`; moves add `destination` and `resolved_destination`, and absent destinations are omitted. Request construction never reads target content.

`command` is the complete original shell source before expansion, preserving whitespace and line breaks. `shell_type` is the executing dialect (`bash` for managed Rubash). `description` is the call's short single-line intent phrase. These fields and file targets are display context only, never substitute for the operation, and do not grant other operations in the same command.

Answer one pending request with `allow: true` or `allow: false`. Include `what_to_do_instead` only with a denial:

```json
{"jsonrpc":"2.0","id":3,"method":"approval.respond","params":{"request_id":"req-1","allow":false,"what_to_do_instead":"Use a dry run first"}}
```

`allow: true` grants only that one operation. Unknown, stale, duplicate, or foreign responses are rejected; another connection cannot answer for the owner. Clients must display request fields as inert data and ask the user for an explicit allow-once or deny decision.

An explicit responder denial with feedback becomes a canonical tool error labelled `User denied. What to do instead:` with the supplied text. The same result feeds background reports; the feedback is never executed, separately injected, or sent to the worker.

`approval.unsubscribe` or disconnect ends ownership and automatically refuses that session's pending requests as unavailable. A missing owner, closed session, shutdown, or delivery failure also refuses automatically with its actual cause, not as manual user denial. Approvals are not conversation messages, model input, or generic output. See [daemon frontend configuration](/configuration/frontend-daemon#shell-and-file-approvals) for the parameter rules.

#### Model catalog methods

`provider.list` and `model.list` are session-independent Reads of the committed process-local snapshot; neither triggers discovery. Omit `provider` to read all enabled provider instances, or supply one configured provider ID to select it.

Catalog states are exactly `loading`, `unsupported`, `failed`, `stale`, `empty`, `manual_only`, and `ready`. Model rows expose only `id` and known optional metadata (`display_name`, `context_window`, `max_output_tokens`, `thinking_levels`, `vision`, and `tool_calling`); absent metadata stays absent.

`model.refresh` is a session-independent Action. It explicitly refreshes the selected provider or all enabled providers when `provider` is omitted, using only adapters that support discovery. Its result contains safe aggregate state/counts, never raw provider errors.

Every admitted request has one activity completion and one aggregate `operation.message` with kind `model.catalog.refresh`, including partial or failed outcomes. A read or unsupported provider does not publish `models.updated`; a failed provider result does not publish that provider's update.

On successful discovery the producer commits the updated snapshot before attempting the global `models.updated` event. For an explicit refresh, that event attempt precedes the single aggregate `operation.message` after selected provider outcomes; failed, cancelled, stale, or superseded results publish no `models.updated`.

Clients must explicitly subscribe to either or both global topics, and should reread `model.list` after `models.updated`: notifications are best-effort, have no replay, and carry no model rows or endpoint/credential data.

See [LLM provider discovery configuration](/configuration/llm-providers#model-catalog-and-discovery) for automatic discovery and endpoint policy.

#### Session lifecycle

`session.create` returns the created `SessionMeta` inside its action result. It does not subscribe the connection or replay `session.created`; call `events.subscribe` with the returned `session_id` to receive eligible later events.

Full `SessionMeta` RPC results are unchanged (`DMN-API-03`): they include `metadata` and `extra`, so a selected main role at `extra["session_settings_v1"]` under `agent_runtime.roles`, including its prompt, is stored and visible. Never put secrets in roles. `session.stored.list` and `session.attach` keep their narrow safe projections.

Since session selectors require an already-live session and have no replay, subscribing after creation cannot recover the earlier `session.created` notification. `session.attach` explicitly reactivates stored data and also does not subscribe. `session.stored.list` is passive discovery; it does not attach or write data.

`session.close` closes only a currently live session and never deletes stored history. `session.delete` requires the JSON boolean `confirm: true` and performs confirmed durable deletion.

If a live close succeeds but deletion does not, the result is `closed_but_not_deleted`: the actual `session.closed` event may exist, but no `session.deleted` event is emitted. Deleting a stored-only session does not emit `session.closed`.

Only successful store deletion authorizes `session.deleted`; command output, a direct result, or an operation ID is not a substitute.

To observe deletion, install a session selector containing `session.deleted` while that session is live, before closing/deleting it. On close, only this explicitly selected deletion entitlement can remain for that exact session ID, and it can receive only a later actual deletion event.

A stored-only target cannot acquire a new live-session subscription; use the direct `session.delete` outcome and `session.stored.list` to resynchronize. `session.deleted` is never globally subscribable.

#### Workspace and session moves

`workspace.move` and `session.move` are direct Action RPCs routed solely to root `WorkspaceMoves` with one fresh daemon `OperationId`; a missing service rejects before admission with no operation ID and never falls back to `WorkspaceStorage` or `SessionStore`. The daemon passes path strings verbatim with no cwd resolution, canonicalization, existence, or liveness probing of its own. `/workspace` and `/session` (including `mv`) remain CLI-local and are absent from `command.list`, `command.complete`, and `command.execute`.

Moves apply only to default workspace-backed JSONL and only while affected sessions are unloaded and unleased: live (even idle), leased, or in-flight lifecycle sessions reject without mutation, as do conflicting targets, missing bindings, and invalid destinations. `source_directory` may already be absent on disk when its stored binding remains, while `destination_directory` must be an existing canonical directory. Project files are never moved, live sessions are never closed, and a target is never overwritten.

Whole-workspace moves change only `metadata.json.directory`, preserving UUID files, `prompt-cache.json`, and stored workspace MCP enable records, while trust is rechecked at the new canonical path and never copied. Cross-UUID `session.move` clears only that session's prompt cache and uses the target workspace's own MCP namespace. Explicit `data_dir` and `Memory` stores reject moves as unsupported.

Same-filesystem moves commit by atomic rename; cross-device session moves copy and byte-verify private staging, persist ID-only phase journals outside `sessions/`, and publish before source retirement. Journal recovery runs under the workspace gate before every workspace-mode session operation, including reads; corrupt committed journals fail closed and preserve all artifacts until externally resolved. Manually moving an unleased session folder between workspace `sessions/` directories offline is likewise recognized on the next passive discovery or attach.

A result with `durability_warning: true` is still a committed success: the post-commit directory sync failed, so power loss may lose the persisted move. Never roll back or retry it; pre-retirement durability failure instead fails and preserves source. Once publication wins the commit handoff, dropping or cancelling the RPC caller does not undo commit or cleanup.

#### Read-only subagent inspection

`session.subagents.list` and `session.subagents.view` are explicit `Read` methods for a live session. They do not use a daemon focus: each request names its `session_id`.

The list returns `SubagentSummary` rows, including nested children; summaries may carry the registered `title` and optional `created_at`, `resumed_at`, `failed`, and `retryable` values. Timestamps are Unix milliseconds, and absent optional values are omitted from wire JSON.

Fresh spawns require a nonblank name that becomes the registered title; legacy unnamed children keep an absent title and remain readable and resumable. Resume never accepts or changes a name.

Active execution takes precedence when projecting child status; for inactive children, `failed` comes from the latest authoritative terminal recovery outcome and input-free retry eligibility is reported independently from current recovery evidence. Unknown evidence is omitted rather than guessed, and retry admission always rechecks.

The view returns a display-only `SubagentView` as a direct read result (not an `OperationResult`). It contains `summary`, `messages`, `live`, `metrics` (an array of `TurnMetricsView`), and a boolean `truncated`.

`SubagentView` has these fields; optional fields are omitted from wire JSON when absent. This example shows a reference tool message with a live child preview:

```json
{
  "summary": {
    "child_agent_id": "agent-2",
    "parent_agent_id": "sess-1.agent-0",
    "role": "reviewer",
    "title": "Review notes",
    "context_mode": "isolated",
    "running": true,
    "task_summary": "Check the diff",
    "created_at": 1764806400000,
    "resumed_at": 1764806500000,
    "failed": false,
    "retryable": false
  },
  "messages": [
    {
      "role": "tool",
      "content": "",
      "presentation": {
        "session_id": "sess-1",
        "agent_id": "agent-2",
        "turn_id": "turn-123e4567-e89b-42d3-a456-426614174000",
        "execution_id": "tool:5:rec-1:0:0",
        "call_id": "call-1",
        "name": "spawn_subagent",
        "title": "Spawn subagent",
        "summary": "Child subagent execution",
        "is_root": false,
        "truncated": false,
        "revision": 3,
        "mode": "reference",
        "status": "running",
        "references": [{"kind": "subagent", "child_agent_id": "agent-3"}],
        "preview": {"title": "Tool", "message": "read", "max_lines": 1, "kind": "tool"}
      }
    }
  ],
  "live": [{"kind": "thinking", "data": "Checking the diff"}],
  "metrics": [],
  "truncated": false
}
```

`summary` always has `child_agent_id`, `parent_agent_id`, `context_mode` (`isolated`, `forked_snapshot`, or `shared_workspace`), and `running`. Optional `role`, `title`, `task_summary`, `created_at`, `resumed_at`, `failed`, and `retryable` are omitted when absent. List and view expose the same summary fields.

A `SubagentMessage` has `role` and `content`, with optional `tool_call_names` (omitted when empty), `thinking` (`{ turn_id, text }`), `anchor` (validated `TurnDisplayAnchor`), and `presentation`. `presentation` appears on tool messages and terminal background reports and is omitted when absent. Tool arguments, timestamps, and arbitrary metadata are excluded.

An `anchor` carries exact session, agent, turn, execution `record_id`, root `record_id`, and kind (`execution_input` or `final_reply`), plus direct child parent IDs and ordinal where applicable. New real accepted replies add zero-based `interval_index`; legacy anchors and inputs omit it.

A child's terminal background report appears as its own message row with a presentation; the original invocation row remains a `backgrounded` acknowledgement. Private report provenance is excluded from returned child data and size accounting.

Live `SubagentActivity` entries are `{"kind": ..., "data": ...}`. `message` carries a `SubagentMessage`; `thinking`, `answer`, and `error` carry a string. The three tool kinds carry these objects:

- `tool_started`: `{ call_id, name, presentation? }`.
- `tool_chunk`: `{ call_id, stream, text, presentation? }`.
- `tool_completed`: `{ call_id, name, is_error, content, truncated, duration_ms, delegated, presentation? }`.

Among live tool activity variants, only the three tool kinds carry top-level `presentation`, omitted when absent; a `message` entry may still carry a presentation inside its `SubagentMessage`. A presentation on a child tool message or live activity uses the same `ToolPresentation` shape as root data, including optional live `preview`, final `result_segments` array, `result_header_suffix`, and `hook_rewritten`. Reference presentations omit `content` and callback display fields, retaining typed links and any current preview.

`session.subagents.view` refreshes retained live tool presentations from the exact authoritative invocation before returning, without regressing revisions. Only a uniquely bound running direct child supplies current activity; nested history is never traversed, and a resumed generation is distinct from its predecessor.

A `reference` presentation in a child view keeps its typed `{"kind":"subagent","child_agent_id":"..."}` link and never includes a nested child's bridge body in `content`, `presentation.content`, or any chunk. Open that linked child only with its own authorized `session.subagents.view` request.

```json
{"jsonrpc":"2.0","id":40,"method":"session.subagents.list","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":41,"method":"session.subagents.view","params":{"session_id":"sess-1","child_agent_id":"agent-2"}}
```

Both methods are fenced to the same live session incarnation before and after each read. If that session closes or is replaced during the read, or the child is unknown, stale, or unsupported, the request fails with a fixed RPC error rather than attaching to or redirecting to another session.

A stored-only session must be explicitly attached with `session.attach` first. These reads do not execute a child, send child input, mutate session state, create an operation ID, or subscribe the connection.

The returned conversation uses the same user-visible content as the CLI inspector, including inherited parent context and in-flight output.

It is a snapshot: explicitly subscribe to `subagent.event` with `events.subscribe` for lifecycle hints, then call `session.subagents.list` or `session.subagents.view` again for a fresh view. Notifications are best-effort and are not a stream of ongoing transcript updates; the read methods do not subscribe or poll.

Any peer accepted by the daemon can call these methods and read this user-visible content. The daemon does not authenticate peers or vary access by transport; protect the endpoint as you would the conversations it serves.

#### Tool presentation

`session.tools.list` and `session.tools.view` are private, read-only methods for the exact live session and return direct read results (not `OperationResult`s) (`PROTO-API-13`, `DMN-API-06`). The CLI-local `/tools` command is not a shared daemon command; use these methods for remote reads.

The list returns ordered root tool-invocation summaries from live state plus settled history, including background acknowledgements and independent terminal reports as separate rows; the view returns one bounded detail. Both recheck the same live session incarnation before delivery.

Managed invocation execution IDs use `tool:<UTF-8 byte length>:<record_id>:<iteration>:<zero-based position>` with canonical unsigned decimal numbers. `record_id` is nonempty, may contain colons, and its byte length is UTF-8 bytes.

Daemon clients decode this codec and, within the same owner and execution, order an iteration's invocations by position before grouping reports and placing its batch footer. The decoder rejects malformed, overflowing, noncanonical, and unrelated IDs; preserve existing order for opaque IDs, and forward IDs unchanged.

Unknown fields, wrong types, or an out-of-range `limit` are rejected as invalid parameters. Any of these fails closed with a fixed RPC error:

- the session closes or is replaced during the read;
- a stored-only session has not been attached;
- `execution_id` is unknown or foreign;
- the cursor is stale or unknown;
- the offset is beyond the body.

A stored-only session must be explicitly attached with `session.attach` first.

These reads do not attach, create an operation ID, publish feedback, or subscribe the connection. Results omit tool arguments, arbitrary message metadata, private provider display objects, and callback storage metadata.

List summaries omit `content`, `preview`, and callback display fields (`result_segments`, `result_header_suffix`); `hook_rewritten` remains when true, and `next_cursor` is the previous page's final stable execution identity and is `null` when no more rows exist. Consumption links remain in live, list, detail, and child presentation snapshots; never infer them from delivery order.

Detail reads return only the requested Unicode scalar range in `presentation.content`, with `next_offset_chars` when more content remains (`null` when complete). They also expose the same live or final display fields as events: a running invocation may carry `preview`, and a confirmed finalized invocation may carry `result_segments` (each `text` at most 65,535 Unicode scalar values including `[truncated]`, per-segment `format` and `max_lines`) and `result_header_suffix`.

A `backgrounded` acknowledgement exposes no canonical content or `result_segments`. A terminal report uses its own stable execution identity, carries the true result content, and follows the same verified result-callback rules as other snapshots; unknown outcomes, invalid provenance, and unavailable providers produce no frame or synthesized Markdown.

A `reference` presentation omits canonical bridge body content and `result_segments`; its typed `child_agent_id` is resolved only through `session.subagents.view`. A live reference may still supply its current `preview`. A confirmed failed reference exposes its full stored error through the existing `content` paging contract, even if it failed before establishing a child link.

Historical tool messages without valid presentation metadata use the generic `collapsible` projection with a stable session-local `legacy-…` execution ID; result text is never parsed to infer a name, status, or reference. Legacy rows without the trusted reason marker use the shared generic failure projection instead of parsing result text.

Confirmed failures with a matching error result show a bounded, terminal-safe single-line reason in `summary` in list and terminal snapshots in every mode, including `reference` and failures before a child link was established. Cancellation, unknown outcomes, and missing results do not invent reasons. Full stored errors and any result frames are absent from lists and require an explicit `session.tools.view` read.

Tool presentation updates are published on three session-scoped topics: `tool.presentation.started`, `tool.presentation.updated`, and `tool.presentation.completed`. A notification's `params` is the `ToolPresentation` object itself (no wrapper).

Only snapshots verified as current root-agent invocations are forwarded: `is_root` is `true`, `parent_execution_id` is absent, `execution_id` is nonempty, the agent is the session's root agent, and the event is published under the live root-turn scope. This includes a root task's `backgrounded` acknowledgement and its independent terminal report. Child acknowledgements and reports stay with `session.subagents.view`.

These topics require explicit `events.subscribe` with a live-session selector and follow the same incarnation, lineage, cutoff, unsubscribe, bounded best-effort delivery, and no-replay rules as other session events. They are never globally subscribable.

A `ToolPresentation` has `session_id`, `agent_id`, `turn_id`, `execution_id`, `call_id`, `name`, `title`, `summary`, `is_root`, `truncated`, `revision`, `mode`, `status`, and `references`. Optional `parent_execution_id`, `target`, `content`, `duration_ms`, `preview`, `result_segments`, `result_header_suffix`, `hook_rewritten`, and live-only `turn_interval` are omitted when absent, empty (`result_segments`), or false.

`target` carries the compact requested target (`TOOL-API-04`) separately from `title`; missing targets are absent and never reconstructed from a legacy title. Preserve it through starts, updates, child and background reports, compact metadata, and replay, including when bodies are omitted.

`consumed_report_execution_ids` is an ordered list of report presentation identities from a successfully settled wait, including transferred waits; it is omitted when empty and missing defaults empty. Preserve it in compact presentation metadata on replay. Never accept provider-authored links or use it for model input or request identity.

`title` preserves the original invocation description or a meaningful provider title; for `read`, `write`, and `edit`, the requested target is the separate optional `target` field, never appended to the title. Disk paths keep the full basename and a short parent hint. Targets are terminal-safe single-line display text under the title budget, omitted when absent, and never reconstructed from a legacy title.

Syntactic `prefix://` targets (including reserved or unregistered schemes, with Windows drive precedence) keep the original `prefix://` and, when more than three suffix segments exist, the first two and last with `…`: `mem://project/docs/archive/notes/today.md` becomes `mem://project/docs/…/today.md`; at most three segments stay unchanged. For `read`, append requested bounds with `:` for lines and `@` for characters, such as `file.rs:10@301-600`, `file.rs:10-`, or `file.rs:-20`; equal endpoints collapse and omitted endpoints stay open.

Moves show `source → destination` and multiple targets show the first plus `+N` in request order, using parsed path fields only, never file contents, with the normal fallback when no target is available. Targets convey no execution or authorization authority.

When a tool declares no distinct provider title, `title` is the original invocation description; meaningful provider titles such as child names are retained, and the normal fallback applies without a target.

`mode` is `inline`, `collapsible`, `stream`, or `reference`; `status` is `running`, `succeeded`, `failed`, `cancelled`, `outcome_unknown`, or `backgrounded`; each reference is `{"kind":"subagent","child_agent_id":"..."}`. A `backgrounded` acknowledgement settles a transferred invocation without final content or callback.

`preview` is a live-only provider display object `{ "title": string, "message": string, "max_lines": integer, "kind": "status" | "thinking" | "answer" | "tool" }`. `max_lines` is 1–32 visual rows, and the title prefix plus message tail stay within 4096 Unicode scalar values. Revisions replace prior previews; unchanged or sealed updates are suppressed, and terminal snapshots omit `preview`.

`result_segments` is the ordered JSON array of `{ "format": "plain" | "markdown", "text": string, "max_lines": integer? }` objects from `Tool::render_result`, never emitting a per-segment `markdown` key. Clients render `format: "plain"` as inert text and `"markdown"` through sanitized Markdown. It is omitted when empty, defaults to empty when absent, and is omitted for `reference` and suppressed results. Legacy `result_markdown` and `result_max_lines` keys are never emitted or rebuilt. Never expose `provider_extra` or shell environment maps.

Each segment's complete `text` is capped independently at 65,535 Unicode scalar values including `[truncated]` and any fence framing, with no aggregate cap, identical for live events, restored sessions, and detail reads. Each `max_lines` is an advisory `brief` hint (default 4 when omitted) kept only with nonempty segment `text`, never a server-side cut. `result_header_suffix` is at most 256 terminal-safe single-line scalars and may stand alone with empty `result_segments`; `hook_rewritten` is retained for replay and background reports.

Revisions increase within one execution; merge by session and execution identity, ignore stale or duplicate revisions, never concatenate replacement snapshots, and treat a terminal snapshot as sealed.

Missing started notifications are valid, so call `session.tools.list` or `session.tools.view` to recover after connect, reconnect, or dropped updates. `outcome_unknown` is display-only terminal settlement for interrupted work whose outcome was not observed; it does not create a raw tool completion event or metric. `backgrounded` and terminal report snapshots are terminal and may arrive as `tool.presentation.completed` without a started update.

`turn_interval` is live-only: it appears only on the last ordered execution of a fully settled managed batch and carries that batch's frozen `TurnInterval` (`record_id`, zero-based `index`, optional last `tool_execution_id`, `duration_ms`, `completed_at_ms`, and exclusive `totals`).

It is absent on partial batches and never appears in message metadata or replayed history.

The durable journal's ordered `intervals` remain the source for replay and post-settlement status reads, while active frozen snapshots serve live `status.turn.get` reads until settlement retires them.

Raw `tool.event` notifications remain independent and unchanged. Subscribe explicitly to `tool.event` for actual `tool.call.started` and `tool.call.completed` events and separately to the presentation topics for display snapshots; neither subscription implies, suppresses, or replays the other, and list/view reads never subscribe.

**List and read tool presentations**

The list returns summary snapshots without `content`, `preview`, or `result_segments`. Send `next_cursor` as the exact `cursor` value for the next page.

```json
{"jsonrpc":"2.0","id":42,"method":"session.tools.list","params":{"session_id":"sess-1","limit":2}}
{"jsonrpc":"2.0","id":42,"result":{"items":[{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","execution_id":"tool:5:rec-1:0:0","call_id":"call-1","name":"shell","title":"Show example output","summary":"Command output stream","is_root":true,"truncated":false,"revision":2,"mode":"stream","status":"running","references":[]},{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","execution_id":"tool:5:rec-1:0:1","call_id":"call-2","name":"spawn_subagent","title":"Spawn subagent","summary":"Child subagent execution","is_root":true,"truncated":false,"revision":3,"mode":"reference","status":"succeeded","references":[{"kind":"subagent","child_agent_id":"agent-2"}],"duration_ms":42}],"next_cursor":"tool:5:rec-1:0:1"}}
```

The view returns the requested `content` slice, `next_offset_chars` when more content remains, and the applicable live `preview` or final `result_segments` array. A `reference` omits canonical bridge body content and `result_segments`, though a live `preview` may still appear and the child ID is read through `session.subagents.view`. A confirmed failed `reference` returns its full stored error through `content` paging, including when no child link was established.
```json
{"jsonrpc":"2.0","id":43,"method":"session.tools.view","params":{"session_id":"sess-1","execution_id":"tool:5:rec-1:0:0"}}
{"jsonrpc":"2.0","id":43,"result":{"presentation":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","execution_id":"tool:5:rec-1:0:0","call_id":"call-1","name":"shell","title":"Show example output","summary":"Command output stream","is_root":true,"truncated":false,"revision":3,"mode":"stream","status":"succeeded","references":[],"content":"example output\n","duration_ms":85,"result_segments":[{"format":"markdown","text":"**example output**","max_lines":8}]},"next_offset_chars":null}}
```

**Subscribe to live presentation updates**

Subscribe with a live-session selector for the presentation topics you need. The example below receives snapshots for one execution as it progresses. The raw `tool.event` subscription is separate and still emits its unchanged `{ topic, payload }` shape.

```json
{"jsonrpc":"2.0","id":44,"method":"events.subscribe","params":{"session_id":"sess-1","events":["tool.presentation.started","tool.presentation.updated","tool.presentation.completed"]}}
{"jsonrpc":"2.0","id":44,"result":{"scope":{"session_id":"sess-1"},"events":["tool.presentation.started","tool.presentation.updated","tool.presentation.completed"]}}
{"jsonrpc":"2.0","method":"tool.presentation.started","params":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","execution_id":"tool:5:rec-1:0:0","call_id":"call-1","name":"shell","title":"Show example output","summary":"Command output stream","is_root":true,"truncated":false,"revision":1,"mode":"stream","status":"running","references":[],"preview":{"title":"Shell","message":"example","max_lines":8,"kind":"tool"}}}
{"jsonrpc":"2.0","method":"tool.presentation.updated","params":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","execution_id":"tool:5:rec-1:0:0","call_id":"call-1","name":"shell","title":"Show example output","summary":"Command output stream","is_root":true,"truncated":false,"revision":2,"mode":"stream","status":"running","references":[],"preview":{"title":"Shell","message":"example output","max_lines":8,"kind":"tool"}}}
{"jsonrpc":"2.0","method":"tool.presentation.completed","params":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","execution_id":"tool:5:rec-1:0:0","call_id":"call-1","name":"shell","title":"Show example output","summary":"Command output stream","is_root":true,"truncated":false,"revision":3,"mode":"stream","status":"succeeded","references":[],"content":"example output\n","duration_ms":85,"result_segments":[{"format":"markdown","text":"**example output**","max_lines":8}]}}
```

**Rendering tool presentations in clients**

Daemon clients receive display-only presentation data and must render it using the shared `PROTO-API-13` rules at their own width. Clients never substitute canonical `content` for an absent callback result and never parse tool names or result text to infer identity, status, or references.

Clients render a `backgrounded` acknowledgement once without final result. A terminal background report renders separately as its own tool block using the same preview, frame, visibility, and sanitization rules; its `title` is the resolved background task description, and replay does not also emit a system notice for the report.

In live, replay, and child views, group matching reports immediately after their consuming wait in `consumed_report_execution_ids` order and before the batch footer. Reproject late arrivals without delaying the footer; keep one copy per exact report, preserve invocation order, leave unmatched reports independent, and never change history or transfer metrics.

Preview rendering uses distinct colors for the single-line title and message. Prioritize the title, truncating only its end with an ellipsis if necessary. Wrap the message and keep the latest visual rows within `max_lines` (1–32), marking a clipped beginning with an ellipsis.

Insert `: ` only between a visible title and actual visible message text. If no message text fits, show only the title. Apply these rules at the client's width, not at the producing terminal's width.

Clients sanitize previews and Markdown, clip only at UTF-8 code-point and display-width boundaries, and never emit or interpret terminal escape sequences. Honor local tool-output and thinking visibility: `show_tool_output = false` hides live previews and framed results, and `thinking` previews follow the client's thinking-visibility choice. The daemon does not apply these local display preferences.

Clients locally choose result-frame verbosity: `hidden` suppresses final frames, `brief` keeps leading wrapped visual rows of each segment within its `max_lines` (default 4 when omitted, with per-segment omission markers), and `full` shows all rows of every segment. Borders, headers, and separators do not count; hints are advisory, and each segment's Markdown keeps its independent 65,535-scalar cap including `[truncated]` with no aggregate cap.

Each nonempty segment in `result_segments` renders in order inside one four-sided transcript-width frame, with dividers strictly between adjacent rendered segments (never before the first, after the last, or for a single segment) and one space inside each vertical border where space permits. Embed the header in the top edge, with the corner replacing the status glyph and status colors on text only; corners and rules use the neutral frame color.

`result_header_suffix` is appended at the very end of the header as single-line plain text of at most 256 Unicode scalar values and may appear with empty `result_segments`.

When `hook_rewritten` is true, clients show a separate rewrite notice once even when frames are hidden, without replacing the confirmed failure reason. Confirmed failures still show their bounded reason once in the terminal header.

Do not frame a tool without a result. Wrap result bodies within the inset inside the frame (`PROTO-API-13`), and preserve the outer transcript inset for unframed rows. Frames are local paint only and never change execution identity, stored history, Plain output, or daemon events.

List summaries omit `content`, `preview`, and callback display fields (`result_segments`, `result_header_suffix`); `hook_rewritten` remains when true. Use the presentation events for live updates and `session.tools.view` or authorized `session.subagents.view` for details, previews, and final display results. Preview data is never replayed; recover after reconnect or dropped updates by reading the current state.

References remain typed links and are resolved only through `session.subagents.view`; never render inline child IDs from presentations or follow guessed IDs. Tool presentations, previews, and Markdown are inert display data, never executable markup or terminal commands.

#### Shared command RPC details

`command.list` returns grammar-bearing descriptors, not the former coarse `takes_argument` or `arg_kind` metadata. A `CommandSpec` has `name`, a required `summary`, `grammar`, optional `aliases`, and `input_policy` (omitted from JSON when default); it never has a `usage` field.

Protocol derives complete usage from the grammar for `/help` and diagnostics, and compact syntax for completion labels and hints; no hand-authored usage string is stored or returned.

For multi-alternative `/help` entries, the visible name, aliases when applicable, and summary share one group heading followed by indented full usage alternatives, while single-form commands retain one line. The nonblank summary describes the command name and aliases.

`grammar.alternatives` contains complete forms, each with an `arguments` array, optional `options`, and an optional `input_policy` override; absence means inheritance from the command.

An argument descriptor has `name`, optional `syntax_label` (a nonempty single-line display spelling for one non-fixed value such as `provider/model:level` or `raw TOML`, falling back to the argument name), `kind`, `cardinality`, and optional `candidate_source`.

A `literal` kind is `{"kind":"literal","value":"...","description":"..."}`; a `choice` kind is `{"kind":"choice","values":[{"value":"...","description":"..."}]}`. Each named option includes its canonical `name`, `long` spelling, optional `short` spelling, `description`, `arity`, and `repeatable` flag.

Optional `syntax_label` and other absent optional fields are omitted from the wire; RPC descriptors, completion labels, and descriptions contain no ANSI styling or terminal control bytes.

Every literal (including subcommands and confirmation tokens), individual choice value, named option, and fixed option value needs its own nonblank static description; short and long option spellings share one description.

Both command registration paths reject malformed descriptors, duplicate command names or aliases, aliases colliding with canonical command names, and missing, blank, or control-bearing summaries or static descriptions.

Contextual and segmented completion sources supply safe descriptions for candidates; undescribed dynamic suggestions are ignored before deduplication. Each intermediate navigation stop has its own navigation description, never an arbitrary descendant's description.

These descriptions are display-only and do not affect parsing, ordering, or insertion. For example, this descriptor declares a required session-ID argument with session suggestions:

`input_policy` contains a `history` string and an `echo` boolean; `history` serializes as `"none"`, `"process"`, or `"persistent"`. The default policy is persistent history with echo enabled, and default command policies are omitted from JSON.

An omitted alternative policy inherits its command policy; a present alternative policy overrides it.

`None` means neither recall nor durable history, `Process` permits volatile recall only, and `Persistent` permits both recall and durable history when available; echo is independent. These optional fields are exposed through the existing `command.list` descriptor, not a new daemon command or JSON-RPC method (`PROTO-API-08`).

When a recognized command has invalid arguments, policy resolution uses the most restrictive history and echo settings across that command and its alternatives.

An ambiguous command name combines every matching canonical name or alias; any suppressed echo wins. This metadata does not relax the strict parsing or execution rules of `command.execute`.

```json
{
  "name": "/example",
  "summary": "Example command",
  "grammar": {
    "alternatives": [
      {
        "arguments": [
          {
            "name": "session_id",
            "kind": {"kind": "session_id"},
            "cardinality": "required",
            "candidate_source": {"kind": "sessions"}
          }
        ]
      }
    ]
  }
}
```

Each completion candidate has `insert_text`, `label`, a required nonblank `description`, and `trailing_space`. The description is safe display metadata; completion sources must provide descriptions for their suggestions, and undescribed dynamic suggestions are ignored before deduplication.

Intermediate segmented stops use their own navigation descriptions rather than borrowing a descendant's description.

`insert_text` is the lexical text for the complete replacement range, including needed quoting or escaping. `replace_range`, when present, is a `[start, end]` pair of UTF-8 byte offsets into the original input, with `start` inclusive and `end` exclusive.

A selected completion replaces only its declared range, and an offset inside a UTF-8 character moves back to that character's start.

A candidate may instead include an optional `cursor_offset`, a relative UTF-8 byte offset into its `insert_text` on a valid character boundary, to place the cursor inside its insertion (for example inside empty quotes or brackets) with no trailing space; it is omitted for ordinary end placement.

For `/config set`, the static `config_values` source keyed by the decoded path argument supplies only owner-approved syntax hints (booleans, paired quotes, quoted enum choices, and matching array forms).

It preserves surrounding raw bytes outside the current atom including quotes, spaces, suffix text, and quoted commas, and never echoes input or discloses configured values.

`command.execute` parses the entire input with the same strict grammar used by completion. Unknown commands, unmatched forms, surplus arguments, incomplete quotes or escapes, and malformed command lines fail before a handler runs.

The shared lexer provides shell-like quoting only; it does not execute a shell, expand variables or globs, or interpret shell operators.

After parsing, the registered command classifies the invocation as `Query` or `Action`; classification is not a command-name whitelist and does not inspect `CommandOutput`. `Query` has no operation ID or activity event. `Action` has one operation ID and its output is nested under `outcome`.

`content`, `is_error`, and `extra` are informational only; they never cause lifecycle notifications or other business/UI effects. Plain text may be displayed inertly.

The shared Agent `/new` command is available through `command.execute` on every accepted stream, with its descriptor exposed by the shared command registry. Its descriptor declares an optional title, optional `--dir <directory>` (`-d`), and optional `--role <role>` (`-r`); each option may appear before or after the optional title.

`--role` must name a configured main-eligible role; unknown or ineligible roles are rejected without creating a session, and omission creates an unroled session. Role completion uses configured main-role names and descriptions independent of focus.

For example, `/new --dir ./work --role scout Sprint notes` creates a session titled `Sprint notes` in `./work` with the frozen `scout` role.

Quote paths containing whitespace. For `/new`, an unquoted standalone `--` ends option parsing, making following option-looking text part of the title.

A supplied path must name an existing directory; relative paths use the daemon process working directory, and omission defaults to it. The created `SessionMeta` records the canonical absolute directory and freezes any selected role as Ordinary metadata, including prompt; never put secrets in roles. This does not change the daemon's process working directory.

Failed session action `operation.message` wire `content` is unlabelled `<existing Failed-to headline>: <CoreError Display reason>` (`AGT-API-03`, `PROTO-API-12`), using `CoreError` Display, never `diagnostic()` (`DMN-API-03`). For invalid `--dir`, content is `Failed to create session: session directory '<resolved path>' cannot be accessed: <OS cause>`, creating no session or directory. Clients prepend display labels locally; labels never travel on the wire (`DMN-API-03`).

`/session` is CLI-local and is not a daemon shared command. Direct session JSON-RPC methods, including `session.close` and `session.delete`, remain the daemon lifecycle interface; slash-command changes do not replace them.

`session.list` retains its existing source selection and result shape. The removed `status.get` method has no replacement beyond the typed bar reads; migrate to `status.top.get`, `status.bottom.get`, or `status.turn.get`.

`session.stored.list` passively discovers stored sessions and returns only `session_id` and a safe `title` (`null` when absent). It does not acquire a session lease, attach a session, create lifecycle events, or write data.

Titles have control characters replaced, and a title exposing the full session ID is replaced with an ID-free generic label; tags, metadata, `extra`, and configuration are not returned.

`session.attach` is idempotent, reactivates an existing stored session in this daemon process, and returns a safe metadata projection in its action result. It does not create a session or turn, emit `session.created`, or subscribe the connection.

Each `status.<bar>.get` and `status.<bar>.watch` requires an explicit `session_id` for a live session; neither attaches it.

`get` returns the current effective `frontend.top_status_bar` or `frontend.status_bar` template unchanged, including format and zone directives. It returns raw values for selected registered declarations in `values`, including extension keys; unregistered or unknown expressions remain absent. Selection resolves a registered base key before `|format`, and repeated formats share one raw value (`PROTO-API-09`); directives are not applied and are not part of a key.

The daemon returns raw unformatted strings—Unix milliseconds for timestamps and elapsed milliseconds for durations—and all display formats and timezone choices belong to the receiving client. Unsupported or unavailable values are omitted rather than guessed as zero; measured zero remains present.

`cache_rate` is returned as a raw decimal fraction string such as `"0.125"` (paired cache-read tokens divided by paired input tokens from the focused session's committed `totals`, including nested children), never as a preformatted percentage.

Unpaired responses are excluded; missing pairs, zero paired input, invalid counts, or paired overflow omit the value; measured zero hits with positive paired input yield `"0"`. Eligibility, exclusions, and legacy fallback follow [registered top and bottom bar keys](/configuration/frontend#registered-top-and-bottom-bar-keys).

The default bottom bar renders `{background_busy_count|hide_zero} background busy` and ends with `cache rate {cache_rate|percent}`; a zero background count suppresses that placeholder, and an unavailable only placeholder hides its item entirely. For each item containing placeholders, the client hides the whole item when none resolves to nonempty text, including unknown names; literal-only items and items with any nonempty value, including zero, remain.

`role` is a registered bar key returning the frozen selected main role name; it is empty for an unroled session, so an item containing only it is hidden.

Within a retained item, the client omits parentheses directly enclosing one unavailable registered placeholder and at most one preceding ASCII space; the daemon returns the template unchanged and omits unavailable keys from `values`.

Data is requested on demand: `background_busy_count` is included only when selected, summary-backed values trigger a summary read only when selected (and that read may wait for the session journal lease), and `live_session_count` queries active sessions only when selected. Literal, escaped, and unknown tokens do not trigger summary reads. When selected declarations demand `paths`, the daemon reads `StatusPaths` once for the live session, fences it by scope, and applies home abbreviation to directory keys; names use original basenames.

These methods do not create turns, write configuration, or subscribe to conversation events.

A watch is connection-local, holds at most 64 distinct `(bar, session_id)` pairs across both bars, and a repeated watch for the same pair is idempotent; active pairs are not evicted. Its acknowledgement is not a snapshot, so call `get` separately.

`unwatch` removes only the specified pair and does not require a live target. Private session scope IDs are never included in results, hints, or errors.

Every accepted daemon stream has the same method access and semantics, regardless of whether it came from a configured listener or an injected stream. The configured transport controls which streams can be accepted; it is not peer authentication or an authorization check.

Any peer that can connect to a listener or drive an injected stream can use the available methods. Expose the daemon only to clients you trust.

`turn.metrics.list` reads an explicitly live session's committed execution journal in append order, including child records. Its strict parameters accept only `session_id`, optional exact `after_record_id`, and optional integer `limit` (default `32`, range `1..=64`).

An execution is one lease lifetime and may contain several displayed turns, where a displayed turn is one accepted real provider response plus its settled tool batch. `record_id` identifies the exact execution; `turn_id` remains the caller correlation label, preserving legacy and repeated values. Retries and resumes start a new execution with a fresh `turn_id` and journal record.

`next_cursor` is present only when more records exist; pass its exact value as `after_record_id` for the next page.

Fields are flattened into each record. `total_tokens` is present only when input and output measurements are fully covered and their sum does not overflow.

This standalone controller read never attaches or subscribes. These cases return a fixed value-free error; pages are never truncated:

- a serialized page over 128 KiB;
- unsupported paging;
- an unknown cursor;
- a non-live target;
- a changed scope; or
- a read failure.

Each record also preserves ordered optional `intervals` and the `response_ledger: bool` marker. `response_ledger` is true on new executions, even when `intervals` is empty; absence or false marks legacy data. Each `TurnInterval` carries its exact `record_id`, zero-based `index`, optional last-invocation `tool_execution_id` (absent for the final reply), `duration_ms`, `completed_at_ms`, and exclusive `totals`.

Intervals freeze one per accepted real provider response: once per fully settled tool batch attached to its last invocation, and once for each tool-free final reply, with the shared boundary and duration rules documented under [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders).

Each new interval carries exactly one accepted real provider response, including a real tool-free `MaxTokens` reply with persisted visible text; synthetic completions, injected messages, and failed attempts create no interval or usage. A completed response remains a completed displayed turn even if the execution later fails or is cancelled.

Whole-execution fields, `totals`, and `total_tokens` remain unchanged; intervals are additive and never summed into them. The durable execution journal is the only source for these intervals.

Each record's optional `totals.request_output` contains raw paired request-output totals: `output_tokens`, `duration_ns`, `reported_responses`, and `overflowed`; it is omitted when there are no pairs.

Historical `totals.stream_output` retains its existing shape and data, but new observations do not populate it and it is never converted or backfilled into `request_output`.

Each totals projection preserves the additive `cache_usage` field when available: `input_tokens`, `cache_read_input_tokens`, and `reported_responses` are paired `u64` sums with a common `overflowed` flag. It is omitted when absent and must not be interpreted as zero.

A response contributes a pair only when the same accepted response reports both normalized input and cache-read input tokens and cache reads do not exceed input; unpaired responses are excluded from both sums.

Legacy totals without pairs may use the provable-aggregate fallback documented under [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders); unverifiable records are skipped. Interval totals never fold into execution totals.

`status.turn.get` requires an explicit live `session_id` and exact `record_id`; its strict parameter object accepts only those fields plus optional zero-based `interval_index` and no others. Omitting `interval_index` selects the latest interval; supplying it selects that exact interval.

It uses the current effective `frontend.turn_footer` or the shared Protocol default when absent; the default cached item appends `({turn_cache_rate|percent})`. An explicit empty template disables values, but the requested record must still resolve.

It returns that template unchanged, including any format and zone directives, and raw unformatted projection strings in `values` keyed once per base placeholder key. Both `turn_duration_seconds` and `turn_duration_ms` project raw elapsed milliseconds, and `turn_completed_at_ms` remains raw Unix milliseconds. The daemon applies no display formats or timezones; the rendering client applies them per placeholder occurrence.

It reads one exact same-session interval, preferring a matching active frozen snapshot without lease reacquisition and otherwise the committed journal row, fenced by the same live scope before and after the controller read; it never attaches, reads history, borrows an in-flight lease, or watches.

For legacy records without intervals, an omitted `interval_index` projects the whole execution, while an explicit index is unavailable. Records with `response_ledger: true` never fall back to whole-execution totals, even when `intervals` is empty.

These conditions return a fixed value-free error:

- a missing, unsupported, duplicate/mismatched, or malformed-interval record;
- a stale-scope, invalid-template, or read-failed record; or
- a response over 128 KiB.

Only selected known values are returned as raw unformatted projection strings; `≥` marks a measured lower bound. Labels, units, display formats, and timezones belong in the template and the receiving client.

The shared default applies `|compact` to `turn_uncached_input_tokens` and the other token-count placeholders; `turn_input_tokens` remains an optional custom placeholder for the full input total. See [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders) for value availability, missing-data, legacy, duration, and rate rules.

`status.turn.get` returns raw projected values (for example, `3.1`, without `~`, for `turn_estimated_output_tokens_per_second`, and raw milliseconds for both duration keys); the shared default template contains `~{turn_estimated_output_tokens_per_second} tps` and `{turn_duration_seconds} s` for the rendering client.

`turn_cache_rate` is returned as a raw decimal fraction string such as `"0.125"` for the selected interval's paired cache-read tokens over paired input tokens, or legacy whole-execution totals only for legacy records when `interval_index` is omitted; the daemon never applies `percent` or `fixed.N`. Unpaired responses are excluded; missing pairs, zero paired input, invalid counts, or paired overflow omit the value; measured zero hits with positive paired input yield `"0"`. Eligibility, exclusions, and legacy fallback follow [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders).

`{turn_output_tokens_per_second}` is obsolete, is not an alias, and is omitted from `values`; custom templates must use `{turn_estimated_output_tokens_per_second}`.

Estimated rate, duration, and missing-data behavior follow the selected interval's exclusive totals and paired request timing, with whole-execution fallback only for legacy rows; see [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders).

#### Turn injection

`turn.injection.targets` reads live open injection targets for one explicit `session_id`; it never attaches a session. All other injection methods address an exact flat target: `{ "session_id": ..., "agent_id": ..., "execution_id": ... }`. Strict parameter objects reject missing or unknown fields, including any caller-supplied `source_id` or operation identity. All accepted streams have identical access and semantics, with no transport-specific privileges or ACL.

Background task reports are not pending injections: they are durable owner-context records, are never returned or removed by `turn.injection.*`, and can deliver without a live execution.

Every root or child execution owns a fresh target, including retries and resumes. `InjectionTarget` has `session_id`, `agent_id`, and opaque `execution_id`. `InjectionRole` is `"user"` or `"system"`. `InjectionRequest` has nonblank `content`, `role`, and optional `timeout_ms`; omitted or `null` adds no deadline, and `0` interrupts immediately. `PendingInjection` reports runtime-issued `id`, execution-local `sequence`, `role`, `content`, `timeout_ms` (number or `null`), `created_at_ms` (Unix milliseconds), and trusted `source_id`.

Enqueue admits one entry. Batch admission requires a nonempty `requests` array, admits atomically, and returns receipts in request order without partial admission or eviction on overflow. Pop withdraws the newest pending entry of the requested role. Remove withdraws only the matching pending entry by `id`; a claimed or unknown entry returns `null`. Enqueue, batch, pop, and remove are Actions with outer operation completion and no `operation.message`; queries return raw values without operation IDs.

The shared global `/inject` command uses these methods for the focused live session. Omitted `to` targets its root execution; `to <execution_id>` selects an exact live execution in that session. It never attaches or starts a session; enqueue, pop, and remove are Actions, and bare or `list` forms read pending entries.

Values below are illustrative; the server issues actual IDs, sequences, timestamps, and source identities.

```json
{"jsonrpc":"2.0","id":50,"method":"turn.injection.targets","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":50,"result":[{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123"}]}
{"jsonrpc":"2.0","id":51,"method":"turn.injection.enqueue","params":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123","role":"user","content":"Run the tests after this answer.","timeout_ms":5000}}
{"jsonrpc":"2.0","id":51,"result":{"operation_id":"op-inject-1","outcome":{"id":"injection-1","sequence":1,"role":"user","content":"Run the tests after this answer.","timeout_ms":5000,"created_at_ms":1764806400000,"source_id":"rpc:connection-51"}}}
{"jsonrpc":"2.0","id":52,"method":"turn.injection.enqueue_batch","params":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123","requests":[{"role":"system","content":"Keep the summary concise.","timeout_ms":0},{"role":"user","content":"Check the error path too.","timeout_ms":null}]}}
{"jsonrpc":"2.0","id":52,"result":{"operation_id":"op-inject-2","outcome":[{"id":"injection-2","sequence":2,"role":"system","content":"Keep the summary concise.","timeout_ms":0,"created_at_ms":1764806400001,"source_id":"rpc:connection-52"},{"id":"injection-3","sequence":3,"role":"user","content":"Check the error path too.","timeout_ms":null,"created_at_ms":1764806400001,"source_id":"rpc:connection-52"}]}}
{"jsonrpc":"2.0","id":53,"method":"turn.injection.list","params":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123"}}
{"jsonrpc":"2.0","id":53,"result":[{"id":"injection-2","sequence":2,"role":"system","content":"Keep the summary concise.","timeout_ms":0,"created_at_ms":1764806400001,"source_id":"rpc:connection-52"},{"id":"injection-3","sequence":3,"role":"user","content":"Check the error path too.","timeout_ms":null,"created_at_ms":1764806400001,"source_id":"rpc:connection-52"}]}
{"jsonrpc":"2.0","id":54,"method":"turn.injection.pop","params":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123","role":"user"}}
{"jsonrpc":"2.0","id":54,"result":{"operation_id":"op-inject-3","outcome":{"id":"injection-3","sequence":3,"role":"user","content":"Check the error path too.","timeout_ms":null,"created_at_ms":1764806400001,"source_id":"rpc:connection-52"}}}
{"jsonrpc":"2.0","id":55,"method":"turn.injection.remove","params":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123","id":"injection-2"}}
{"jsonrpc":"2.0","id":55,"result":{"operation_id":"op-inject-4","outcome":{"id":"injection-2","sequence":2,"role":"system","content":"Keep the summary concise.","timeout_ms":0,"created_at_ms":1764806400001,"source_id":"rpc:connection-52"}}}
{"jsonrpc":"2.0","id":56,"method":"command.execute","params":{"session_id":"sess-1","input":"/inject to exec-123 system --timeout 1500 \"Wrap up after this tool settles.\""}}
{"jsonrpc":"2.0","id":56,"result":{"operation_id":"op-inject-5","outcome":{"content":"queued injection injection-4 as system with timeout 1500 ms","is_error":false}}}
```

`turn.injection.updated` is a session-scoped `Broadcast` lifecycle hint, never a queue snapshot. Its payload is `{ target, id?, source_id?, status }`. Entry transitions include `id` and `source_id`; `opened` and `closed` omit them. `status` is `opened`, `queued`, `interrupting`, `inserting`, `inserted`, `removed`, `failed`, or `closed`. It never contains message text. Broadcast loss is possible, so refresh from `turn.injection.targets` and `turn.injection.list` after a missed invalidation.

`turn.injection.user_committed` is a session-scoped `Reliable` event published once after a successful user injection append, before the next model request. Its payload is `{ target, id, source_id, content }`. Only committed ordinary user input appears; pending, withdrawn, failed, system, and mandatory report content never do.

`turn.injection.system_committed` has the same payload and timing for ordinary committed system input. Only ordinary system injections appear; pending, withdrawn, failed, user, and mandatory background report entries never do. Deduplicate either committed event by exact target and `id`; subscribing only to `turn.injection.updated` never includes content.

None of these topics is globally subscribable. Install an explicit live-session selector with `events.subscribe`; no method call, command result, or queue event subscribes the connection. Delivery has no replay and is best-effort at the client boundary, so subscribe before work starts and recover state from reads after reconnect.

Client display shows each committed root user or system injection once with its original role and content in live and replay commit order, even while busy, and never exposes child injection content. Background reports keep their own tool projection rather than appearing as committed injection rows.

```json
{"jsonrpc":"2.0","id":60,"method":"events.subscribe","params":{"session_id":"sess-1","events":["turn.injection.updated","turn.injection.user_committed","turn.injection.system_committed"]}}
{"jsonrpc":"2.0","id":60,"result":{"scope":{"session_id":"sess-1"},"events":["turn.injection.updated","turn.injection.user_committed","turn.injection.system_committed"]}}
{"jsonrpc":"2.0","method":"turn.injection.updated","params":{"target":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123"},"status":"opened"}}
{"jsonrpc":"2.0","method":"turn.injection.updated","params":{"target":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123"},"id":"injection-1","source_id":"rpc:connection-51","status":"queued"}}
{"jsonrpc":"2.0","method":"turn.injection.user_committed","params":{"target":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123"},"id":"injection-1","source_id":"rpc:connection-51","content":"Run the tests after this answer."}}
{"jsonrpc":"2.0","method":"turn.injection.system_committed","params":{"target":{"session_id":"sess-1","agent_id":"sess-1.agent-0","execution_id":"exec-123"},"id":"injection-4","source_id":"rpc:connection-56","content":"Wrap up after this tool settles."}}
```

#### Shared `/config` command and private presentations

`/config` is registered by the optional, shared `rcode-config-command` extension, included in the standard daemon and chatbot presets. It is a caller-bound command, not a new `config.*` editor RPC: use `command.list`, `command.complete`, and `command.execute`.

Scoped and targeted forms use optional `session_id` in `command.execute` and `command.complete` params: `show` and `status` accept `--scope global|workspace`, and `set`, `unset`, and `save` accept `--target project-shared|project-local`. Pass `session_id` of the Session whose workspace you want; daemon ingress places it into the trusted `CommandContext`. It is a target selector only and never proves authority.

When `session_id` is absent, unresolvable, or lacks a canonical persisted directory or active workspace projection, `--scope workspace` and `--target` return fixed private unavailable feedback before editor admission with `operation_id` absent and no fallback to global rows. `--scope` selects only the read `ConfigScope` lookup and never changes write targets. Omitting `--target` keeps `set`/`unset`/`save` on process-root `GlobalTemp` and global save.

Put `--target` before `set`'s raw TOML value, for example `/config set --target project-local context_management.threshold 0.85`. Repeat the identical `--target` and same `session_id` on `/config save confirm` on the originating connection after `command.confirmation_ready`. A mismatch returns a private reply without consuming the token or disarming generation `g` (no second ready notification).

Project save replies name `project shared` or `project local` and present `ProjectSaveOutcome` with its `revision` on `Saved` (or report the durable-saved-but-unpublished outcome without a revision), never a `ConfigReloadOutcome` or fabricated global reload. `command.complete` path completion for workspace inputs uses the supplied `session_id` to select the workspace projection and still offers only static path/syntax hints and option choices, never configured values or unproven dynamic keys.

When WTR is composed, `/trust`, `/trust list`, `/trust grant <permission> [directory]`, and `/trust revoke <permission> [directory]` run through ordinary `command.execute` (listed and completed via `command.list`/`command.complete`) on every accepted stream type — no `trust.*` RPC exists and no daemon fallback exists when WTR is absent. `command.complete` supplies permission candidates in `contextual_candidates["workspace_trust.permissions"]`, and quoted directory tokens decode through Protocol grammar. Queries return raw `CommandOutput` with no `OperationId`; grants/revokes follow ordinary command `Action` admission. Model text, `turn.submit` strings, and `approval.respond` never invoke `/trust`.

When MCP is composed, `/mcp enable <id>` and `/mcp disable <id>` also use `command.execute`. For a project server ID `ws-<key>`, the daemon's optional `session_id` param (`ctx.session_id`) selects a currently live Session's canonical directory workspace; without a live `session_id`, `ws-` enable/disable fails with `is_error: true` and zero DataStore writes. Enablement is per workspace and off by default even after a `.mcp` trust grant.

Global editor mutations publish `operation.message` and paired `activity.completed` on root `Scope` (received only by `{"global": true}` subscribers). Project `set_project`/`unset_project`/`save_project` mutations publish them only on the exact bound Workspace Scope (received only by matching `{workspace_session_id}` routes, never global or plain-session selectors). Direct command replies and previews always return privately to the invoking connection only.

Fresh session creation returns `outcome.workspace_trust_summary` inline exactly once to the requesting caller in `session.create` (and `turn.submit` only when it implicitly auto-created the session), never on `session.attach` or `session.list` and never via `SessionMeta` or `session.turn.completed`. Installing a `{workspace_session_id}` selector (or any event subscription) concurrently during creation neither suppresses nor duplicates this inline summary: no extra `frontend.presentation` notification or trust `operation.message` is sent. Clients can re-check live permissions at any time with `/trust` or `/trust list` over `command.execute`.

These methods use the same shared registry view for every accepted connection, including configured and injected streams. ID-less caller-bound command requests are ignored without editor effects.

A custom composition without this extension has no `/config` command or daemon fallback. The shared command includes `/config reload`; `/reload` is not an alias or command, while the separate direct `config.reload` JSON-RPC method described above remains unchanged. Without the Loader, `/config reload` returns fixed private unavailable feedback.

All accepted streams have the same access; the daemon does not authenticate peers or use connection origin to grant command access. In the standard composition, any accepted caller can edit the process-wide overlay and save the complete accepted batch, including changes made by other callers.

Keep configured endpoints and injected streams available only to processes you trust.

`/config show [path]` selects verified registered keys by complete decoded path-segment prefix and accepts one optional trailing separator outside quotes for inspection only. Declared typed settings are public by default inside each owner's schema; an owner may explicitly hide a named field or an entire subtree.

Show output groups rows by TOML parent section with escaped keys and effective values on assignment lines, one blank line after each group heading and between protected TOML sections.

Tables and arrays of tables use unnumbered `<table>` and `<array of tables>` markers followed by nested Markdown blockquotes (one level per descent) with full escaped TOML section paths and one `[[path]]` section per table-array element in order, while scalar arrays stay inline and empty collections are preserved.

Annotations carry `default`, `apply`, and `source`, adding `pending` (the accepted desired value for an admitted restart difference) and `origin` (the next lower supplying layer's value, omitting implicit built-in defaults and absent layers) only in private inspection when applicable.

Declared hidden fields/subtrees and unrecognized paths are grouped under `Protected settings`. Leaf names are shown as `key = <hidden>` under their TOML parent section and an opaque hidden subtree as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

Unrecognized keys are listed by name only from the admitted effective snapshot without values or descendants.

Withheld or absent values stay withheld or absent, never synthesized.

Visibility is decided by the registering owner alone, never hardcoded by the shared configuration layer or a domain-specific rule.

For dynamic collections, the owner instantiates its schema under independently authorized public identifiers and shows typed members only at the static owner key, without revealing excluded members or letting them affect public values.

An excluded provider credential supplied through `!command` does not hide the public `llm_providers.providers` map, while selected public inputs whose own evidence is command-tainted or unproven remain withheld.

Secrets, provider headers, opaque subtrees, and unproven rows are withheld; prompt literals are public for private inspection even when personally sensitive, and inspection never executes `!command` or displays command text or results. Status is value-free.

`/config status` lists only authorized public names and visible counts for pending restart-required settings, unsaved overlay entries, and saved-but-masked entries, with a fixed notice independent of hidden membership and no expansion of hidden or dynamic names.

Its source-participation hint is generic (`none`, `present`, or `unknown`) with no source name, path, environment variable name, or value.

A confirmable save preview lists every staged path and identifies the masked subset. Private diagnostics may identify the affected field or rule, source category, and owner guidance, but never configuration values, `!command` output, or raw underlying errors. Validation failures preserve the owner's `ConfigDiagnostic` in both private text representations.

If `rcode-config-command` is present without the Loader, it can show only owner-attested built-in defaults; status, editing, saving, and reload are unavailable. There is no raw-snapshot fallback.

Completion does not disclose values. Exact eligible field leaves carry their owner's static purpose description, branch stops provide navigation help only, and dynamic collection members are not enumerated.

`/config set` offers only static syntax hints—booleans, paired quotes, explicitly allowed quoted enum choices, and matching array brackets with element suggestions—whose candidates may carry a relative `cursor_offset` to place the cursor inside the insertion (for example inside empty pairs) without a trailing space.

New executable `!command` values supplied to `/config set` are rejected. Existing executable sources may run again when a `set` or `unset` candidate is built, as well as during startup and reload.

Inspection and saving do not run the resolver. Saving writes the overlay to the active selected TOML file but does not reload the process.

Each daemon connection owns separate private command continuation state, which is not serialized. The server uses an internal one-shot generation, never a wire capability.

Only a successful confirmable preview can arm it, and only after the entire private preview response has been flushed. The server then sends the originating connection a private, reliable JSON-RPC notification `command.confirmation_ready` with `params.request_id` set to the original preview request's JSON-RPC ID.

This is delivery control, not an event or `operation.message`; no subscription is needed. The request ID is correlation only. The client waits for readiness before sending the ordinary confirmation input on that same connection.

An `operation_id` returned for an admitted mutation is correlation data, not confirmation authority.

A direct command reply may contain `CommandOutput.presentation` with `{ "target": "message" | "popup", "template": "...", "quote_blocks": true }`; `quote_blocks` is a boolean defaulting to false and is omitted from serialized JSON when false.

With `quote_blocks = true` on a popup, leading Markdown `> ` markers denote nested quotes, remain in plain `content` and RPC, and styled clients may render bars; no other Markdown interpretation is implied.

That `content` is the plain-text fallback. `presentation.template` may include inline `{ts:<unix_ms>[|<pattern>[|<zone>]]}` timestamp directives for rich clients to format in client local time, while `content` uses pure UTC (with `Z`) or fixed-offset formatting (`PROTO-API-09`). The presentation remains a private response to the invoking connection and is not an event or generic output hook.

For example, the following schematic `/config status` query response shows the shape with the default `quote_blocks` omitted; angle-bracket text is explanatory, not literal protocol content:

```json
{"jsonrpc":"2.0","id":20,"method":"command.execute","params":{"input":"/config status"}}
{"jsonrpc":"2.0","id":20,"result":{"content":"<plain-text status projection>","is_error":false,"presentation":{"target":"popup","template":"<same value-free status in status-style syntax>"}}}
```

If `/config save` produces a confirmable warning preview, it has no operation ID. A warning-free save is performed immediately and produces no readiness notification.

The example below shows the private exchange on one accepted connection. The content strings are illustrative; each response carries the actual value-free preview or receipt for the current state.

```json
{"jsonrpc":"2.0","id":21,"method":"command.execute","params":{"input":"/config save"}}
{"jsonrpc":"2.0","id":21,"result":{"content":"Save requires confirmation. Review the private preview before confirming.","is_error":false,"presentation":{"target":"popup","template":"Save requires confirmation."}}}
{"jsonrpc":"2.0","method":"command.confirmation_ready","params":{"request_id":21}}
{"jsonrpc":"2.0","id":22,"method":"command.execute","params":{"input":"/config save confirm"}}
{"jsonrpc":"2.0","id":22,"result":{"operation_id":"op-config-save-1","outcome":{"content":"Configuration saved.","is_error":false,"presentation":{"target":"message","template":"Configuration saved."}}}}
```

The client must wait for `command.confirmation_ready` before sending the confirm request; a confirmation received earlier cannot consume a preview that has not yet been armed. A new preview supersedes the caller's previous continuation.

Confirmation is bound to the same connection and canonical command, and can be consumed only once. `request_id` is not a secret or proof, and `command.execute` accepts no `preview_id` or other client-supplied confirmation token.

Failed preview delivery does not arm a confirmation; failed readiness delivery closes the connection and revokes pending confirmation state.

Private preview and status details are never forwarded through global notifications. Global operation messages remain separate, and a reload rejection reports the same actionable owner `ConfigDiagnostic` once to all subscribers through `operation.message.content` and private errors.

The Loader's `config.extension.conflict` and `config.extension.restart_rejected` extension warnings are global `operation.message` notifications; clients must subscribe explicitly to the global notification scope before publication, and warnings are not replayed to later connections.

See [operation-message notifications](/configuration/frontend#operation-message-notifications).



### Examples

The session ID and timestamps below are illustrative; the server supplies the actual values.

**Create a session**

```json
{"jsonrpc":"2.0","id":1,"method":"session.create","params":{"title":"Notes","metadata":{"client":"example"},"directory":"/workspace/notes"}}
{"jsonrpc":"2.0","id":1,"result":{"operation_id":"op-create-1","outcome":{"meta":{"session_id":"sess-1","title":"Notes","directory":"/workspace/notes","created_at_ms":1764806400000,"metadata":{"client":"example"}},"workspace_trust_summary":"none"}}}
```

The response returns `OperationResult<SessionCreateResult>` inline: `outcome.meta` is the plain `SessionMeta` and `outcome.workspace_trust_summary` is the fresh creation's coarse summary for this caller only. It does not implicitly subscribe the connection, alter `events.subscribe` state, or guarantee delivery of a `session.created` notification. Neither `session.list` nor `session.attach` adds a summary field.

Add `"role": "scout"` to select a configured main role; omit it for an unroled session. For example, `{"title":"Review","role":"scout"}` creates a session with that frozen role selection, and the result keeps the same `OperationResult<SessionCreateResult>` shape.

**Subscribe to a live session**

Install an explicit session selector to receive future events for that exact live session. A new selector has no replay and admits only events after its subscription cutoff.

```json
{"jsonrpc":"2.0","id":2,"method":"events.subscribe","params":{"session_id":"sess-1","events":["session.turn.started","session.turn.completed","turn.chunk","activity.completed","session.deleted"]}}
{"jsonrpc":"2.0","id":2,"result":{"scope":{"session_id":"sess-1"},"events":["session.turn.started","session.turn.completed","turn.chunk","activity.completed","session.deleted"]}}
```

Use `events.unsubscribe` with the same selector to remove these routes:

```json
{"jsonrpc":"2.0","id":3,"method":"events.unsubscribe","params":{"session_id":"sess-1","events":["session.turn.started","session.turn.completed","turn.chunk","activity.completed","session.deleted"]}}
{"jsonrpc":"2.0","id":3,"result":{"scope":{"session_id":"sess-1"},"events":["session.turn.started","session.turn.completed","turn.chunk","activity.completed","session.deleted"]}}
```

**Subscribe to global operation messages**

Request this topic explicitly with `global: true`. This example selects only `operation.message`, so the acknowledgement includes the requesting connection's own stable, opaque `source_id`; selectors that omit this topic omit that field.

```json
{"jsonrpc":"2.0","id":14,"method":"events.subscribe","params":{"global":true,"events":["operation.message"]}}
{"jsonrpc":"2.0","id":14,"result":{"scope":{"global":true},"events":["operation.message"],"source_id":"rpc:connection-14"}}
{"jsonrpc":"2.0","method":"operation.message","params":{"operation_id":"op-create-1","source_id":"rpc:connection-14","kind":"session.create","status":"succeeded","content":"Created session sess-1"}}
```

Each subscribed client receives the same event, including the originating `source_id`; it compares that value locally with its own acknowledgement value if it wants to label its UI. The server does not personalize the event, send an `is_self` field, or use source identity for authorization.

Subscription still requires an explicit selector. Delivery is best-effort and has no replay (`CTR-EVT-02/03`, `PROTO-API-03/12`, `DMN-API-03`).

Only in automatic custody, if the vault confirms that the OS credential service is unavailable and uses its private key file, it attempts a best-effort global `operation.message` with kind `vault.key_file_fallback`, status `partial`, source `internal`, and no operation ID.

The warning is safe and states that copying both vault files defeats protection. Explicit file custody is silent.

After each completed explicit custody migration, the vault attempts the same best-effort global `operation.message` with kind `vault.key_migrated`, status `partial`, source `internal`, and no operation ID. Its safe warning states migration direction and backup implications without paths or secrets.

Both notifications are queued until the vault's `run` boundary when produced early.

Subscribe explicitly before they occur; the daemon does not replay them to late subscribers.

**Submit a turn**

The single response contains the actual terminal result in `outcome.turn` (a plain `TurnCompletedEvent`). For a pre-existing session like `sess-1`, `outcome.workspace_trust_summary` is omitted; it appears alongside `outcome.turn` only when this `turn.submit` implicitly auto-created a fresh session, and `session.turn.completed` notifications never carry it. If the connection previously subscribed to `session.turn.completed`, the daemon may separately send the real owner-published event; the response is not a notification receipt.

```json
{"jsonrpc":"2.0","id":4,"method":"turn.submit","params":{"session_id":"sess-1","input":"Say hello."}}
{"jsonrpc":"2.0","id":4,"result":{"operation_id":"op-turn-1","outcome":{"turn":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","status":"completed","final_content":"Hello!","error":null,"total_usage":{"input_tokens":5,"output_tokens":2},"operation_id":"op-turn-1"}}}}
```

With an active matching subscription, the daemon may also send separate owner-published notifications, for example:

```json
{"jsonrpc":"2.0","method":"session.turn.completed","params":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","status":"completed","final_content":"Hello!","error":null,"total_usage":{"input_tokens":5,"output_tokens":2},"operation_id":"op-turn-1"}}
```

```json
{"jsonrpc":"2.0","method":"activity.completed","params":{"operation_id":"op-turn-1","kind":"turn.submit","status":"succeeded"}}
```

These notification frames are independent of the direct response and may be lost or observed in a different order.

**Retry an interrupted request**

`turn.retry` accepts only `session_id`. It returns the new turn's terminal result and does not append a user message. Ineligible sessions or requests return an action error without dispatching work or fabricating turn events.

```json
{"jsonrpc":"2.0","id":17,"method":"turn.retry","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":17,"result":{"operation_id":"op-turn-retry-1","outcome":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-223e4567-e89b-42d3-a456-426614174000","status":"completed","final_content":"Retried answer.","error":null,"total_usage":{"input_tokens":5,"output_tokens":3},"operation_id":"op-turn-retry-1"}}}
```


**Read the model catalog**

The provider IDs and rows below are illustrative. `model.list` returns only known optional metadata; fields not supplied by manual configuration or discovery are omitted.

```json
{"jsonrpc":"2.0","id":30,"method":"provider.list","params":{}}
{"jsonrpc":"2.0","id":30,"result":{"providers":[{"provider_id":"team-gateway","state":"manual_only","model_count":1}]}}
{"jsonrpc":"2.0","id":31,"method":"model.list","params":{"provider":"team-gateway"}}
{"jsonrpc":"2.0","id":31,"result":{"providers":[{"provider_id":"team-gateway","state":"manual_only","models":[{"id":"example-model","display_name":"Example Model","context_window":128000,"max_output_tokens":8192,"thinking_levels":["low","high"],"vision":true,"tool_calling":true}]}]}}
```

**Explicitly refresh the catalog**

`model.refresh` is an action and does not require a session. Omit `provider` to request all enabled providers; the response is a safe aggregate, not a model list.
The illustrative response assumes the selected provider's adapter supports discovery and returns successfully; unsupported and failed outcomes are reported with their corresponding catalog states.

```json
{"jsonrpc":"2.0","id":32,"method":"model.refresh","params":{"provider":"team-gateway"}}
{"jsonrpc":"2.0","id":32,"result":{"operation_id":"op-model-refresh-1","outcome":{"providers":[{"provider_id":"team-gateway","state":"ready","model_count":1}]}}}
```

To receive catalog and action notifications, explicitly subscribe to both global events before refreshing.

A successful provider snapshot is committed before `models.updated` is attempted, and the corresponding aggregate refresh `operation.message` follows the selected providers' successful update publications. These example notifications do not promise delivery or ordering relative to the direct response.

```json
{"jsonrpc":"2.0","id":33,"method":"events.subscribe","params":{"global":true,"events":["models.updated","operation.message"]}}
{"jsonrpc":"2.0","id":33,"result":{"scope":{"global":true},"events":["models.updated","operation.message"],"source_id":"rpc:connection-33"}}
{"jsonrpc":"2.0","method":"models.updated","params":{"provider_id":"team-gateway","generation":4,"count":1}}
{"jsonrpc":"2.0","method":"operation.message","params":{"operation_id":"op-model-refresh-1","source_id":"rpc:connection-33","kind":"model.catalog.refresh","status":"succeeded","content":"<safe aggregate refresh summary>"}}
```

**Update a session's model**

New sessions materialize `model` and `model_fallbacks` from one current configuration snapshot. A physical default uses `default_provider/default_model:default_thinking_level`; `default_model = "@name"` expands a preset, taking its first target as primary and its tail before explicit fallbacks, with stable deduplication excluding the effective primary. An empty fallback list is stored as the present empty string `""`.

A selected main role overlays role `model` and nonempty role `fallback_models` on those captured defaults. Creation also captures `NewSession` settings, including `model_presets` and the frozen role selection (name and validated configuration, including prompt), into `SessionMeta.extra[\"session_settings_v1\"]` (`CQC-INV-90`).

Existing sessions retain captured settings and stored selections across configuration reloads; attaching an older stored non-live session missing a reserved key or its session settings initializes only missing values, while present suffixless or invalid values are rejected without migration or rewriting (`PROTO-API-06`). Missing-only attach never adds or replaces a role selection, and malformed stored roles reject attach.

Every live handle requires both model keys with valid complete targets. Incomplete or invalid live model metadata is rejected, and startup performs no migration or deferred initialization. New sessions capture `model_presets`; `@name` selections in model updates or defaults resolve against that captured map and persist only resolved complete targets with physical or virtual provider IDs, never aliases.

Targets require complete `provider/model:level` syntax, or `@name` selecting an ordered preset from the session's captured `agent_runtime.model_presets`. Built-in levels are `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, and `max`; other valid tokens pass through verbatim as custom levels, and `auto` and `default` canonicalize to `:default` (unspecified upstream thinking, not `none`).

Omitted fields preserve selections. Explicit `null` copies the session reset default into the session: frozen role-adjusted defaults for a roled session, or the current global value for an unroled session. `[]` stores a present empty fallback list.

Resets never change captured `NewSession` settings. For an unroled session, `null` copies the value current at that moment rather than creating a live link to later reloads; for a roled session it copies the frozen role-adjusted default.

The reset result below is illustrative and assumes an unroled session and configured global defaults of `openai/gpt-4o-mini:default` with fallback `openai/gpt-4o:default`. A session with a main role resets to its frozen role-adjusted defaults instead.

```json
{"jsonrpc":"2.0","id":5,"method":"session.update_model","params":{"session_id":"sess-1","model":"openai/gpt-4o:xhigh","fallbacks":["openai/gpt-4o-mini:minimal"]}}
{"jsonrpc":"2.0","id":5,"result":{"operation_id":"op-model-1","outcome":{"session_id":"sess-1","title":"Notes","created_at_ms":1764806400000,"metadata":{"client":"example","model":"openai/gpt-4o:xhigh","model_fallbacks":"openai/gpt-4o-mini:minimal"}}}}
```

Reset both selections to the session reset defaults (current global defaults for an unroled session, frozen role-adjusted defaults for a roled session), or clear only the fallback list:

```json
{"jsonrpc":"2.0","id":6,"method":"session.update_model","params":{"session_id":"sess-1","model":null,"fallbacks":null}}
{"jsonrpc":"2.0","id":6,"result":{"operation_id":"op-model-2","outcome":{"session_id":"sess-1","title":"Notes","created_at_ms":1764806400000,"metadata":{"client":"example","model":"openai/gpt-4o-mini:default","model_fallbacks":"openai/gpt-4o:default"}}}}
{"jsonrpc":"2.0","id":7,"method":"session.update_model","params":{"session_id":"sess-1","fallbacks":[]}}
{"jsonrpc":"2.0","id":7,"result":{"operation_id":"op-model-3","outcome":{"session_id":"sess-1","title":"Notes","created_at_ms":1764806400000,"metadata":{"client":"example","model":"openai/gpt-4o-mini:default","model_fallbacks":""}}}}
```

**Delete a session**

`session.close` only closes live state. To delete stored data, call the separate confirmed method. Subscribe to `session.deleted` while the session is live if the client needs that later event; the action result remains authoritative even if best-effort notification delivery is lost.

```json
{"jsonrpc":"2.0","id":6,"method":"session.delete","params":{"session_id":"sess-1","confirm":true}}
{"jsonrpc":"2.0","id":6,"result":{"operation_id":"op-delete-1","outcome":{"session_id":"sess-1","status":"deleted","was_live":true}}}
```

**Get status for a session**

```json
{"jsonrpc":"2.0","id":7,"method":"status.bottom.get","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":7,"result":{"template":["{turn_status}","{background_busy_count|hide_zero} background busy","{model}","config v{config_version}","cache rate {cache_rate|percent}"],"values":{"background_busy_count":"1","cache_rate":"0.125","config_version":"7","model":"openai/gpt-4o:default","turn_status":""}}}
```

Values are illustrative raw projections; empty strings and measured zero remain in `values`, while unavailable or unregistered keys are omitted. The removed `status.get` method has no alias.

**Discover and refresh a bar status**

For a stored session that is not live in this daemon, explicitly attach it before watching. Then watch the selected bar, issue a separate `get`, and repeat that `get` when a matching bar hint arrives. This example uses the top bar; use the corresponding `bottom` methods for the bottom bar.

```json
{"jsonrpc":"2.0","id":8,"method":"session.stored.list","params":{}}
{"jsonrpc":"2.0","id":8,"result":[{"session_id":"sess-1","title":"Notes"}]}
{"jsonrpc":"2.0","id":9,"method":"session.attach","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":9,"result":{"operation_id":"op-attach-1","outcome":{"session_id":"sess-1","title":"Notes"}}}
{"jsonrpc":"2.0","id":10,"method":"status.top.watch","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":10,"result":{"watching":true}}
{"jsonrpc":"2.0","id":11,"method":"status.top.get","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":11,"result":{"template":["{session}"],"values":{"session":"Notes"}}}
```

`status.top.updated` hints contain no item values and are best-effort, not replayed; a watch acknowledgement is not a snapshot and does not subscribe to session events.

With a bar template containing `{cache_rate|percent}`, `status.top.get` returns the template unchanged and the raw fraction in `values`, for example `{"template":["{cache_rate|percent}"],"values":{"cache_rate":"0.125"}}`; the rendering client displays `12.5%`.

**List recorded turn metrics**

The default page size is 32. When `next_cursor` is present, send its exact value as `after_record_id` to continue; the limit range is `1..=64`.

```json
{"jsonrpc":"2.0","id":12,"method":"turn.metrics.list","params":{"session_id":"sess-1","limit":1}}
{"jsonrpc":"2.0","id":12,"result":{"records":[{"record_id":"record-1","parent_record_id":null,"agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","status":"completed","completed_at_ms":1764806400000,"duration_ms":1000,"response_ledger":true,"totals":{"completed_responses":1,"tool_successes":0,"tool_failures":0,"input_tokens":{"known_sum":5,"reported_responses":1,"overflowed":false},"output_tokens":{"known_sum":2,"reported_responses":1,"overflowed":false},"cache_read_input_tokens":{"known_sum":0,"reported_responses":1,"overflowed":false},"cache_write_input_tokens":{"known_sum":0,"reported_responses":0,"overflowed":false},"uncached_input_tokens":{"known_sum":5,"reported_responses":1,"overflowed":false},"cache_usage":{"input_tokens":5,"cache_read_input_tokens":0,"reported_responses":1,"overflowed":false},"request_output":{"output_tokens":2,"duration_ns":650000000,"reported_responses":1,"overflowed":false}},"total_tokens":7}],"next_cursor":"record-1"}}
```

**Get a turn footer**

The default `turn_footer` template is returned unchanged; it supplies labels, units, and `|compact` directives on its token counts, and its cached item appends `({turn_cache_rate|percent})`. Pass optional zero-based `interval_index` to select an earlier batch or final interval, or omit it for the latest interval (legacy rows allow only omission). A rendering client hides the cached item when both of its placeholders are unavailable.

`values` contains raw unformatted projection strings only, with `≥` for lower bounds; `turn_duration_seconds` and `turn_duration_ms` both carry raw elapsed milliseconds, and the daemon leaves format and timezone directives to the client.

The daemon omits unavailable recognized footer keys from `values` and keeps the template unchanged. A rendering client hides any item whose placeholders all resolve to unavailable or empty text, including unknown names; literal-only items and items with a value, including zero, remain.

Within a retained item, the client omits parentheses directly enclosing one unavailable recognized footer placeholder and at most one preceding ASCII space, including the default cached item's `({turn_cache_rate|percent})` when the rate is absent. For brevity the metrics example omits the additive `intervals` array; when present, an omitted `interval_index` selects its latest interval:

```json
{"jsonrpc":"2.0","id":13,"method":"status.turn.get","params":{"session_id":"sess-1","record_id":"record-1"}}
{"jsonrpc":"2.0","id":13,"result":{"template":["in {turn_uncached_input_tokens|compact}","out {turn_output_tokens|compact}","cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})","{turn_duration_seconds} s","~{turn_estimated_output_tokens_per_second} tps"],"values":{"turn_uncached_input_tokens":"5","turn_output_tokens":"2","turn_cache_read_input_tokens":"0","turn_cache_rate":"0","turn_duration_seconds":"1000","turn_estimated_output_tokens_per_second":"3.1"}}}
```

A rendering client applies the shared formats to these raw values, for example displaying the `1000` milliseconds above as `1.000 s` and the raw `0` cache rate as `0.0%`. With a custom footer containing `{turn_cache_rate|percent.2}`, the daemon returns the template unchanged and the selected interval's raw fraction in `values`:

```json
{"jsonrpc":"2.0","id":14,"method":"status.turn.get","params":{"session_id":"sess-1","record_id":"record-1","interval_index":0}}
{"jsonrpc":"2.0","id":14,"result":{"template":["{turn_cache_rate|percent.2}"],"values":{"turn_cache_rate":"0.125"}}}
```

The rendering client displays that raw `0.125` as `12.50%`.

### Explicit event subscriptions

`events.subscribe` is the only way to enroll a connection for event notifications; `events.unsubscribe` removes that enrollment. Creating or attaching a session, submitting a turn, receiving an operation ID, listing sessions, or installing a status-bar watch never subscribes a connection.

There is no creator exception, implicit global enrollment, wildcard, alias, replay, or retained history. Status-bar watch hints are a separate control plane.

Each selector is strict and has exactly one scope and a nonempty `events` array: `{ "session_id": "<live-id>", "events": [...] }`, `{ "global": true, "events": [...] }`, or `{ "workspace_session_id": "<live-id>", "events": [...] }`. Names are canonical and case-sensitive.

Duplicate or unknown names, unknown fields (including `cwd` on a workspace selector), malformed or empty `events` arrays, more than one or no scope selector, or `global` other than literal `true` fail with `-32602` (invalid parameters) and leave subscriptions unchanged.

For `events.subscribe`, a session selector requires the target to be live in this daemon; the workspace selector also requires a live anchor session (verified without attaching) and an active `Workspace` Scope resolved by root `WorkspaceScopes::workspace_for_session(session_id, session_scope)`. The daemon captures that exact live Session `ScopeId` and Workspace `Scope` `W` and records a private bus event-ID cutoff `F`.

If the workspace anchor session is not live, `WorkspaceScopes` is absent, or `workspace_for_session` returns `None` (unbound session), subscribe fails with `-32000` / `"Operation failed"` and installs nothing, leaving existing subscriptions unchanged with no global fallback. Before installing the route, the daemon re-checks liveness, the same `ScopeId`, and the same `W` after recording the cutoff on the event forwarder.

Only workspace-scoped envelopes with `EventEnvelope.id > F` and exact `envelope.scope_id == W` are eligible — Session lineage is neither required nor sufficient. Before enqueueing each notification, the daemon rechecks that the anchor session is still live with the same `ScopeId` and that `workspace_for_session` still resolves to the same `W`. If liveness, identity, or association fails (including Workspace Scope retirement on last release or re-binding), the candidate is dropped and routes for that old association retire without retargeting to a new `ScopeId`, another session, or global scope; regaining delivery requires a new explicit subscribe.

A `{ "workspace_session_id": ... }` selector's `events` allowlist is exactly `operation.message` and `activity.completed`. Other names (including `config.*`, `status.updated`, `session.created`, or tool topics) fail with `-32602` and leave subscriptions unchanged. Conversely, `operation.message` is valid on global selectors only for root/global messages and is not a `SessionEventName`; a plain `{ "session_id": ... }` selector never receives `operation.message` or workspace notices.

The global selector receives only root-scoped global `operation.message` and root `activity.completed` (`envelope.scope_id == root` with internal `session_id` absent), never workspace-scoped messages. Unbound or unassociated workspace work never downgrades to a root/global event. Overlapping workspace routes on one connection matching the same envelope enqueue at most one notification per `EventEnvelope.id`, and workspace wire payloads are unchanged (no `session_id`, `workspace_session_id`, `scope_id`, or `cwd` added).

`events.unsubscribe` accepts the same strict `{workspace_session_id, events}` selector and removes only those routes for that anchor ID without requiring liveness after close/unbind. Acknowledgements use `scope: { "workspace_session_id": "<id>" }` (and include connection `source_id` when `operation.message` is selected).

Example workspace subscription:

```json
{"jsonrpc":"2.0","id":16,"method":"events.subscribe","params":{"workspace_session_id":"sess-a1","events":["operation.message","activity.completed"]}}
{"jsonrpc":"2.0","id":16,"result":{"scope":{"workspace_session_id":"sess-a1"},"events":["operation.message","activity.completed"]}}
```

Selectors are per `(scope, event name)`. Repeating an identical active selector is idempotent and preserves its original cutoff. Workspace associations do not auto-enroll when a session is created or attached, and closing/replacing the anchor session retires its workspace routes with no deletion-only entitlement. `workspace_session_id` is a non-authoritative routing anchor, never proof of workspace trust, and `/trust` or configuration permissions are still required for project effects.

When it closes, ordinary session routes retire; only an explicitly installed `session.deleted` entitlement may remain, and only for that ID. A replacement incarnation requires a new live-scope subscription.

`events.unsubscribe` is idempotent and does not require the target to remain live. Payload IDs alone never route events.

The exact event names accepted by a session selector are:

`session.created`, `session.closed`, `session.deleted`, `session.metadata_updated`, `session.turn.started`, `session.turn.completed`, `turn.injection.updated`, `turn.injection.user_committed`, `turn.injection.system_committed`, `turn.chunk`, `turn.call.completed`, `tool.event`, `tool.presentation.started`, `tool.presentation.updated`, `tool.presentation.completed`, `subagent.event`, `status.updated`, `frontend.presentation`, `activity.completed`.

`turn.injection.updated` is a queue lifecycle hint, never a snapshot, and carries no message text. `turn.injection.user_committed` and `turn.injection.system_committed` carry ordinary committed user and system input respectively only on an explicit session subscription; subscribing only to `turn.injection.updated` never includes content.

Global event selectors do not accept `frontend.presentation` or the tool presentation topics; presentations and tool presentation snapshots are never routed to a global audience.

The exact names accepted by a global selector are:

`activity.completed`, `config.reloaded`, `config.reload.failed`, `config.restart_required`, `models.updated`, `operation.message`, `status.updated`, `workspace.moved`, `session.moved`.

`workspace.moved` and `session.moved` are root-scoped committed move facts valid only on global selectors. Selecting either under `{ "session_id": ... }` or `{ "workspace_session_id": ... }` fails with `-32602` and leaves subscriptions unchanged. Calling `workspace.move` or `session.move`, or receiving its `OperationResult` or operation ID, never enrolls a connection for either event.

For example, a client explicitly subscribes to presentations for one live session:

```json
{"jsonrpc":"2.0","id":15,"method":"events.subscribe","params":{"session_id":"sess-1","events":["frontend.presentation"]}}
{"jsonrpc":"2.0","id":15,"result":{"scope":{"session_id":"sess-1"},"events":["frontend.presentation"]}}
{"jsonrpc":"2.0","method":"frontend.presentation","params":{"session_id":"sess-1","presentation":{"target":"popup","template":"{bold}Progress{reset}\n{{ready}} {unknown}"},"content":"Progress\n{ready} {unknown}"}}
```

The notification is eligible only for that exact session-scoped subscription. It cannot be selected globally, and a direct `command.execute` reply is never republished as this event.

Global event routes receive only actual root-scoped, sessionless events. Session-targeted activity is never promoted to global activity, and `session.deleted`, lifecycle, turn, LLM, tool, and subagent notifications are never global. The wire `activity.completed` payload omits its internal session-routing key.

Each connection can hold at most 64 distinct session IDs across active event selectors and retained deletion entitlements. This is separate from the limit of 64 `(bar, session_id)` status-watch pairs.

A global selector can contain at most the nine listed names. Repeating a selector is idempotent; adding new event names establishes fresh cutoffs.

A newly installed selector's acknowledgement is enqueued before matching post-cutoff notifications.

Unsubscribe is serialized with the writer: any notification already being written finishes before its acknowledgement, and no notification authorized only by that selector is sent after the acknowledgement. Delivery remains best-effort, without replay or cross-topic total ordering.

### Server notifications

Every server notification is a JSON-RPC object without an `id`: `{"jsonrpc":"2.0","method":"<name>","params":{...}}`. Except for independent status-bar hints, event notifications are sent only on an explicitly selected, currently authorized route and are projections of actual typed owner events.

A direct result, command output, error, receipt, or another event never fabricates one. Operation IDs correlate events; they do not widen subscription access or prove delivery.

| Notification | `params` |
| --- | --- |
| `session.created` | `{ session_id, operation_id? }`; no `SessionMeta` or scope ID. |
| `session.closed` | `{ session_id, operation_id? }`; no close reason. |
| `session.deleted` | `{ session_id, operation_id? }`; only an explicitly retained exact-ID deletion route. |
| `session.metadata_updated` | `{ session_id, operation_id? }`; no metadata projection. |
| `session.turn.started` | `{ session_id, agent_id, turn_id, config_version, operation_id? }`. |
| `session.turn.completed` | The actual terminal event: `{ session_id, agent_id, turn_id, status: "completed" \| "short_circuited" \| "cancelled" \| "max_iterations_reached" \| "failed", final_content: string \| null, error: string \| null, total_usage, turn_metrics?, operation_id? }`. |
| `turn.injection.updated` | `{ target: { session_id, agent_id, execution_id }, id?, source_id?, status }`; entry transitions include `id` and `source_id`, `opened` and `closed` omit them; `status` is `opened`, `queued`, `interrupting`, `inserting`, `inserted`, `removed`, `failed`, or `closed`; no message text. |
| `turn.injection.user_committed` | `{ target: { session_id, agent_id, execution_id }, id, source_id, content }`; only committed ordinary user injection content, never pending, withdrawn, failed, system, or mandatory report content. |
| `turn.injection.system_committed` | `{ target: { session_id, agent_id, execution_id }, id, source_id, content }`; only committed ordinary system injection content, never pending, withdrawn, failed, user, or mandatory background report content. |
| `turn.chunk` | `{ session_id, agent_id, turn_id, delta, llm_call_id? }`; `llm_call_id` is a JSON integer when present. |
| `turn.call.completed` | `{ session_id, agent_id, turn_id, llm_call_id }` for an accepted real completion with a call ID; no message or usage data. |
| `tool.event` | `{ topic, payload }` for an actual `tool.call.started` or `tool.call.completed` event. |
| `tool.presentation.started`, `tool.presentation.updated`, `tool.presentation.completed` | The `ToolPresentation` object itself (no wrapper) for a verified current root-agent snapshot, including a root task's `backgrounded` acknowledgement and independent terminal report; optional fields are omitted when absent; session-scoped only. |
| `subagent.event` | `{ topic, payload }` for an actual `agent.subagent.spawned` or `agent.subagent.completed` event. |
| `status.updated` | Actual `{ session_id: string \| null, key: string \| null }` status event; scoped and global selectors receive only their respective scope. |
| `frontend.presentation` | Exactly `{ session_id, presentation: { target: "message" \| "popup", template, quote_blocks? }, content }`; `quote_blocks` defaults to false and is omitted when false. Session-scoped only; `template` may include inline `{ts:...}` directives for client-local formatting, and `content` is the pure plain-text fallback (UTC with `Z` for local/omitted zones). |
| `activity.completed` | `{ operation_id, kind, status }`; status is `succeeded`, `no_op`, `partial`, `failed`, or `cancelled`. `session_id` is never exposed. |
| `config.reloaded` | The unchanged Core `ConfigReloadedEvent` payload; global selector only. |
| `config.reload.failed` | The unchanged Core `ConfigReloadFailedEvent` payload; `reason` is the safe `Display` string of the actionable `ConfigDiagnostic`, never raw values; global selector only. |
| `config.restart_required` | The unchanged value-free Core `ConfigRestartRequiredEvent` payload; global selector only. |
| `models.updated` | Exactly `{ provider_id, generation, count }` from a committed catalog snapshot; global selector only. It is a wake-up hint and contains no model rows. |
| `workspace.moved` | `{ operation_id, source_directory, destination_directory, workspace_id }`; global selector only, forwarded unchanged after a committed path-changing workspace move even when `durability_warning` is true. |
| `session.moved` | `{ operation_id, source_directory, destination_directory, session_id }`; global selector only, forwarded unchanged after a committed path-changing cross-workspace session move even when `durability_warning` is true. |
| `operation.message` | Exactly `{ operation_id?, source_id, kind, status, content }`; global selector only. `kind` is required; see [operation-message kinds](/configuration/frontend#operation-message-notifications). |

Move notifications come only from the root move owner, whether the move originated from a daemon RPC, CLI-local move, or another trusted caller. A workspace move emits one `workspace.moved` and no per-session `session.moved` events; a cross-workspace session move emits one `session.moved`, while same-workspace no-ops emit none.

No move event fires for no-op, failure, or cancellation, and payloads carry no durability-warning field. Move notifications are best-effort hints without replay; resynchronize through `workspace.list` and `session.stored.list`.

`session.turn.completed` is the real runtime event, not a daemon completion substitute. `turn.call.completed` may arrive for a real accepted non-streaming LLM completion without a preceding `turn.chunk`; no notification is fabricated for a missing call ID or failed call.

Raw LLM completion/thinking/error, output-display, mailbox, and tool-batch events are not forwarded. `status.updated` is forwarded only from an actual owner-published status event, not synthesized from lifecycle, configuration, operation results, or command output.

`status.top.updated` and `status.bottom.updated` are separate watch-only hints. A scoped hint contains `{ session_id }` for the watched target; a global refresh hint is `{}`. They contain no values, are best-effort, and authorize no session-event access.

Refresh using the matching `status.<bar>.get`; a watch acknowledgement does not include a snapshot. Likewise, refresh stored sessions with `session.stored.list` if a deletion notification may have been missed.

### Errors and limits

Error responses use `{"error":{"code":...,"message":"..."}}`. Only a failed admitted business action includes `data: { "operation_id": "<same opaque ID>" }`; pre-admission errors and Query failures do not.

| Code | Meaning |
| ---: | --- |
| `-32700` | Parse error. |
| `-32600` | Invalid request, including an invalid JSON-RPC frame. |
| `-32601` | Method not found; method names have no aliases. |
| `-32602` | Invalid parameters. |
| `-32603` | Internal error. |
| `-32000` | Business failure: sanitized `CoreError` reason in `message`, or `"Operation failed"` for value-free guards and fallback. |
| `-32029` | Request rate limit exceeded. |
| `-32030` | Request capacity exceeded. |

For `-32000` failures backed by a `CoreError` from a business action or non-editor operation/query (such as correlated worker rejections, `provider.usage`, `balance.show`, or storage business errors), `message` is the public `CoreError` `Display` (`error.to_string()`, never `diagnostic()` or `Debug`) passed through `redact_upstream_diagnostic` with an 8,192-byte output bound (`DMN-API-03`, `PROTO-API-05`).

That `message` masks credentials and URL userinfo with `[REDACTED]` and escapes control or invisible characters into one line, while keeping paths, limits, model and request IDs, non-credential URLs, and ordinary echoes. When redaction returns `None` or whitespace—or for pure local value-free guards and local status/metrics read guards—`message` is exactly `"Operation failed"`.

Codes, `data` correlation (only failed admitted actions carry exactly `data: { "operation_id": … }`), fixed protocol error strings above, `operation.message` contents, and editor private-failure exceptions are unchanged. The daemon never forwards raw `Display` or raw bodies/headers for these errors.

Every received frame is charged against the per-connection rate limit. Each connection has 64 in-flight dispatch slots; capacity rejection happens before action admission and does not issue an operation ID.

A disconnected client does not cancel an admitted action, but its response is discarded with no replay or result lookup.

The hot-reloadable `max_frame_bytes` setting limits incoming frames. Outgoing frames have a fixed 1 MiB limit including the newline.

The pending response queue holds at most 64 frames / 8 MiB; the lossy notification queue holds at most 128 frames / 1 MiB. A writer has a one-second per-frame deadline.

Notification overflow may drop a notification; an oversized response, full response queue, or write timeout closes the connection without truncation. These delivery limits do not cancel or change the completed owner operation.

See the [presets overview](/presets/) and [lifecycle guide](/guide/lifecycle) for shared startup, graceful-drain, and retry behavior.

## Storage, context, and images

Daemon defaults to workspace-backed JSONL session storage under `<DataRoot>/workspaces/<uuid-v4>/sessions/<id>/` (`~/.rcode/workspaces/<uuid-v4>/sessions/<id>/` under the default data root), including `session_data.jsonl` for session-scoped small data. Each UUID workspace root binds a canonical directory in `metadata.json`; legacy `<DataRoot>/local/sessions/` trees and legacy global `"ws."` hash MCP records are never read, migrated, or deleted.

`rcode-data-store` provides the root `DataStore` service over that data root and its fixed `shared` and `local` subtrees; there is no `[data_store]` TOML section, global checkpoint, snapshot restore, or migration. Session data is deleted with its session and never copied by history forks.

Context management adds `/context` and `/compact` through `command.execute`, `context://` virtual files, image normalization, and automatic usage-threshold and provider-overflow compaction enabled by default. It registers five independent context status keys for bar reads; the removed `{context}` has no alias, and the default shared status bar does not include them. Each key is unavailable when its measurement is unknown, never zero.

`/context` is a query with no `operation.message`; `/compact` is an action whose owner emits one `CONTEXT_COMPACT` (`context.compact`) `operation.message` with unlabelled `content` (`CTX-API-05`, `PROTO-API-12`, `DMN-API-03`). On `/compact` failure, wire `content` and RPC direct error text carry the clean public summary `Failed to compact context: <public reason>` (or `PROTO-API-12` action variants), never `diagnostic()` wrappers, `context planner:` prefixes, or `strategy: unavailable (...)` debug details (`CTX-API-05`, `DMN-API-03`).

`turn.submit` accepts inline images:

```json
{"jsonrpc":"2.0","id":20,"method":"turn.submit","params":{"session_id":"sess-1","input":"Describe this image.","images":[{"mime_type":"image/png","data_base64":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="}]}}
```

The maximum frame size applies before JSON parsing, so large image payloads may require raising `frontend.daemon.max_frame_bytes`. Without `rcode-context-management`, `/context`, `/compact`, and `context://` are absent, text-only turns still work, and image submissions fail explicitly. See [context management](/configuration/context-management).