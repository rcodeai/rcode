---
title: Daemon Preset
description: Configure and call the rcode-daemon JSON-RPC service.
---

# `rcode-daemon`

`rcode-daemon` is a headless, multi-session service. Clients send JSON-RPC 2.0 messages over newline-delimited JSON (NDJSON), using loopback TCP by default or another supported transport. The daemon binary has no command-line flags or subcommands; it reads the selected TOML file and environment variables. When turns use an LLM, declare a provider in `[llm_providers]`; setting an API key alone does not register one (see [LLM provider configuration](/configuration/llm-providers)).

## Build and run

Run Cargo from `rcode/`:

```sh
cd rcode
cargo run --release --manifest-path presets/daemon/Cargo.toml
```

The default configuration file is `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix; `%USERPROFILE%\.rcode\shared\config.toml` on Windows). If it is missing and no explicit path selector is set, startup creates the parent directories and a comment-only starter without overwriting an existing file. If home lookup or creation fails, startup logs a warning and continues without a config file using preset/built-in defaults. `RCODE_CONFIG` is the highest-priority selector and overrides the default; a missing file selected explicitly (including via `RCODE__CONFIG_LOADER__PATH` or preset-supplied `config_loader.path`) fails startup rather than being created. See the [configuration overview](/configuration/) for the complete selector order.

## Transports

Choose the transport with `frontend.daemon.transport` as described in the [frontend daemon configuration](/configuration/frontend-daemon):

| Type | TOML value | Behavior |
| --- | --- | --- |
| `tcp_loopback` | `{ type = "tcp_loopback", port = 7878 }` | Default. Binds only to `127.0.0.1`. Set `port = 0` to ask the operating system for an ephemeral port. |
| `stdio_ndjson` | `{ type = "stdio_ndjson" }` | Reads and writes one JSON-RPC frame per line on standard input/output. **Standard output is reserved exclusively for protocol frames.** Logs go to stderr by default, or to the path set by `observability.log_file` (see [observability configuration](/configuration/observability)). |
| `unix_socket` | `{ type = "unix_socket", path = "/tmp/rcode-daemon.sock" }` | Available on Unix systems. The socket file is cleaned up when the daemon exits. |

## `frontend.daemon` configuration

> **Important:** if you define a `[frontend.daemon]` table, provide all five fields shown below. Only `schedules` is optional. Omitting a field such as `max_connections` from a present table makes that configuration invalid. If the whole `[frontend.daemon]` section is absent, the daemon uses its built-in defaults.

This complete example uses the default transport and limits:

```toml
[frontend.daemon]
transport = { type = "tcp_loopback", port = 7878 }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
```

To choose another transport, replace the `transport` value with one of the values in the table above. These fields set the connection limit, maximum size of one incoming frame, per-connection request refill rate, and per-connection burst limit, respectively.

## Scheduled triggers

Add one `[[frontend.daemon.schedules]]` table for each periodic prompt. Each table requires `id` (string), `session_id` (string), `interval_secs` (integer of at least `1`), `prompt` (string), and `enabled` (boolean). Add the schedule after the complete `[frontend.daemon]` settings above:

```toml
[[frontend.daemon.schedules]]
id = "hourly-check-in"
session_id = "replace-with-an-existing-session-id"
interval_secs = 3600
prompt = "Review the latest activity and summarize anything that needs attention."
enabled = true
```

The first prompt is submitted after one full interval; it does not run immediately at startup. When the configured schedule list changes, the daemon stops the old timers and creates timers for the new list. A scheduled prompt targeting an unknown session follows `agent_runtime.auto_create_session` (see [agent runtime configuration](/configuration/agent-runtime)): the default is `false`, so create the session first or explicitly enable automatic session creation.

## JSON-RPC 2.0 protocol

Every transport uses one JSON object per line. A client request has `jsonrpc: "2.0"`, a `method`, optional `params`, and an `id`. An ID may be a string, number, or `null`. If `id` is omitted, the frame is a notification and receives no response. A response echoes the request ID and contains either `result` or `error`:

```json
{"jsonrpc":"2.0","id":1,"result":{}}
```

A server notification has a `method` and `params` but no `id`. With `stdio_ndjson`, do not write anything other than protocol frames to stdout.

### Methods

| Method | Parameters | Result |
| --- | --- | --- |
| `health` | None; use `{}` or omit `params`. | Object with `status: "ok"`, `config_version` (integer), and `metrics` (`AgentMetrics` object or `null`). When present, metrics contain `total_turns`, `total_input_tokens`, `total_output_tokens`, `total_tool_calls`, `failed_tool_calls`, `total_subagents_spawned`, `config_reloads_succeeded`, and `config_reloads_failed`. |
| `status.get` | Optional `session_id` (string); omitted means providers receive `None`. | Object `{ items: map, rendered: string[] }`: `items` maps each provider that returns a value, including `""`, by key; `rendered` contains only non-empty values in key order. If no registry is registered, both are empty. See [status bar providers](/developer/extensions#status-bar-providers). |
| `session.create` | Optional `title` (string) and `metadata` (string-to-string object). | The created session metadata: `session_id`, `title`, and `created_at_ms`; empty `tags`, `metadata`, or `extra` fields may be omitted. The connection is subscribed to the new session. |
| `session.list` | None; use `{}` or omit `params`. | Array of session metadata objects. |
| `session.stored.list` | None; use `{}` or omit `params`. | Array of `{ session_id: string, title: string | null }` objects. |
| `session.attach` | Required `session_id` (string). | Object `{ session_id: string, title: string | null }` for the attached session. |
| `turn.metrics.list` | Required `session_id` (string); optional `after_record_id` (string) and `limit` (integer, defaults to 32). | Append-ordered `TurnMetricsPage` containing root and child records; `limit` must be in `1..=64`. |
| `status.turn.get` | Required strict object `{ session_id: string, record_id: string }`. | Object `{ template: string[], values: map<string, string> }` with selected per-turn values for the exact record. |
| `status.top.get`, `status.bottom.get` | Required `session_id` (string). | Object `{ template: string[], values: map<string, string> }` for the selected bar and its known safe values. |
| `status.top.watch`, `status.bottom.watch` | Required `session_id` (string). | `{ "watching": true }` after installing the connection-local watch; no snapshot is included. |
| `status.top.unwatch`, `status.bottom.unwatch` | Required `session_id` (string). | `{ "watching": false }` after removing that bar/session pair; the target need not still be live. |
| `session.close` | Required `session_id` (string); optional `reason` (string). | `{ "closed": true }`. |
| `session.update_model` | Required `session_id` (string); optional `model` (`provider/model[:thinking_level]` string or `null`) and `fallbacks` (array of strings in the same format or `null`). Omitted fields leave their overrides unchanged. `model: null` inherits the `agent_runtime` default; `fallbacks: null` or `[]` clears the session list, which then inherits `agent_runtime.fallback_models`. | Updated `SessionMeta` object (`DMN-API-03`, `DMN-ACC-13`). |
| `turn.submit` | Required `session_id` (string) and `input` (string). | Waits for the turn to finish and returns the full `TurnCompletedEvent`—not an immediate turn ID—including optional trusted root `turn_metrics`; legacy fields and `total_usage` are unchanged. The existing child completion payload may also include optional `turn_metrics`. |
| `turn.cancel` | Required `session_id` (string); optional `turn_id` (string). | Boolean indicating whether a turn was cancelled. |
| `config.reload` | None; use `{}` or omit `params`. | Configuration reload outcome with `status` (`Applied`, `Partial`, or `Unchanged`), `version`, and `pending_paths`. |
| `command.list` | None; use `{}` or omit `params`. | Array of `CommandSpec` objects registered in `CommandRegistry` (including `/help` and extension-registered shared commands). |
| `command.complete` | Required `input` (string); optional `cursor` (byte offset integer, defaults to `input.len()`) and `session_id` (string). | `CompletionResult` object (`candidates`, `hint`, `replace_range`) or `null` when no command completion applies. |
| `command.execute` | Required `input` (string); optional `session_id` (string). | `CommandOutput` object (`content`, optional `data`) from executing a registered shared command (`DMN-ACC-14`). |

The existing `session.list` source selection and result shape remain unchanged. Legacy `status.get` still queries registered status providers for its optional `session_id`; it is separate from the new bar methods.

`session.stored.list` passively discovers stored sessions and returns only `session_id` and a safe `title` (`null` when absent). It does not acquire a session lease, attach a session, create lifecycle events, or write data. Titles have control characters replaced, and a title exposing the full session ID is replaced with an ID-free generic label; tags, metadata, `extra`, and configuration are not returned. `session.attach` explicitly and idempotently reactivates an existing stored session in this daemon process; its controller metadata read may wait for the session lease. It never creates a session or turn, emits no `session.created`, and does not subscribe the connection to the ordinary session event stream. Only successful `session.create` and `turn.submit` establish that stream subscription.

Each `status.<bar>.get` and `status.<bar>.watch` requires an explicit `session_id` for a live session; neither attaches it. `get` selects the current effective `frontend.top_status_bar` or `frontend.status_bar` template and returns only recognized safe values selected by that template. Unsupported or unavailable values are omitted rather than guessed as zero. Data is requested on demand: `background_busy` is included in the live snapshot only when its token is selected, summary-backed values trigger a summary read only when selected (and that read may wait for the session journal lease), and `live_session_count` queries active sessions only when selected. Literal, escaped, and unknown tokens do not trigger a summary read. These methods do not create turns, write configuration, or subscribe to conversation events. A watch is connection-local, holds at most 64 distinct `(bar, session_id)` pairs across both bars, and a repeated watch for the same pair is idempotent; active pairs are not evicted. Its acknowledgment is not a snapshot, so call `get` separately. `unwatch` removes only the specified pair and does not require a live target. The daemon's private session scope IDs are never included in wire results, hints, or errors.

Only `session.stored.list`, `session.attach`, `turn.metrics.list`, `status.turn.get`, and the new `status.{top,bottom}.{get,watch,unwatch}` methods require server-assigned official local transport provenance: the daemon's `TcpLoopback` listener, its configured Unix-socket listener, or its own `StdioNdjson` streams. Client parameters cannot claim this provenance; generic/custom transports are denied before parameter parsing or service lookup. This is a transport gate, not authentication: loopback is not peer authentication, and these methods do not add broader authorization or change existing methods. Denied requests receive a fixed value-free error and denied ID-less notifications are dropped. Errors for these new methods do not reflect request values, titles, provider values, or underlying error text.

A `TurnCompletedEvent` result contains `session_id`, `agent_id`, `turn_id`, `status`, `final_content`, `error`, and `total_usage` (`input_tokens` and `output_tokens`), plus optional trusted root `turn_metrics`. Existing child completion notification payloads also retain their existing fields and may include optional child `turn_metrics`. `status` is one of `completed`, `short_circuited`, `cancelled`, `max_iterations_reached`, or `failed`. A `Partial` reload has at least one pending restart-required path; `Unchanged` means there are no pending paths and no effective configuration change.

`turn.metrics.list` reads an explicitly live session's committed journal in append order, including independent child records. Its strict parameter object accepts only `session_id`, optional exact `after_record_id`, and optional integer `limit` (default `32`, range `1..=64`). `next_cursor` is the last returned record ID only when more records exist; pass it unchanged as `after_record_id` for the next page. Each record's fields are flattened into its view. `total_tokens` is present only when input and output measurements are fully covered and their sum does not overflow. The page is a standalone controller read guarded by the same live `ScopeId` before and after the read; it never attaches or subscribes to conversation events. After reconnect, explicitly use `session.attach` before requesting metrics. Unsupported paging, unknown cursors, non-live targets, changed scopes, read failures, and pages exceeding 128 KiB return a fixed value-free error; pages are never truncated.

In each record, optional `totals.request_output` contains the raw paired request-output totals: `output_tokens`, `duration_ns`, `reported_responses`, and `overflowed`; it is omitted when there are no pairs. Historical `totals.stream_output` retains its existing raw shape and data, but new observations do not populate it, it is never projected into the rate, and it is not converted or backfilled into `request_output`.

`status.turn.get` requires an explicit live `session_id` and exact `record_id`; it uses the current effective `frontend.turn_footer` or the shared Protocol default when absent. Its strict parameter object accepts no other fields. It reads one exact committed record from the requested session, fenced by the same live `ScopeId` before and after the controller read, and never attaches or watches. An explicit empty template disables values, but the requested record must still resolve. Only selected known values are returned as raw numeric strings; `≥` marks a measured lower bound. Labels and units belong in the template. Unsupported or missing records, stale scopes, invalid templates, and responses over 128 KiB return a fixed value-free error. An official-local ID-less call is ignored after provenance checking, without parameter parsing or a controller read.

`turn_estimated_output_tokens_per_second` divides positive normalized provider-reported output tokens by the positive successful-request duration for those same accepted provider completions, rounded to one decimal place (ties upward). It is available only with one pair for every accepted provider completion in the turn, a nonzero nonsaturated completion count, positive sums, and no overflow. Accepted non-streaming completions and streamed completions missing either positive value remain in the coverage denominator without a pair, so the rate is absent; failed attempts and synthetic completions are excluded. Legacy raw `stream_output` is preserved in records but never used for this projection, so legacy records without `request_output` do not produce a rate.

The request duration starts immediately before dispatch of the successful HTTP attempt, after request preparation and any retry backoff, and ends at the body read that completes its accepted native terminal frame. It includes network delivery, provider queueing and prefill, hidden work, and proxy delivery; it excludes failed attempts and their backoff, runtime admission-queue waits, and tool execution between requests. A single buffered read may contain the terminal without collapsing the denominator: the measure is the entire dispatch-to-terminal request interval, not a sum of visible fragment gaps. For Responses, the clean-EOF/tail validation must still succeed before `Completed` is published, but its post-terminal time is excluded; invalid tail data produces no accepted pair. This is a client-side request-throughput approximation, not model decode speed or whole-execution time, and it never falls back to `duration_ms`.

`status.turn.get` returns the value as raw numeric text (for example, `3.1`, without `~`); the shared default template remains `~{turn_estimated_output_tokens_per_second} tps`, rendering `~3.1 tps`. Custom-footer owners must replace `{turn_output_tokens_per_second}` with `{turn_estimated_output_tokens_per_second}`; the old key is obsolete and is omitted from `values`. See [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders) for shared template details.

### Examples

The session ID and timestamp in the response below are illustrative; the server supplies the actual values.

**Create a session**

Request:

```json
{"jsonrpc":"2.0","id":1,"method":"session.create","params":{"title":"Notes","metadata":{"client":"example"}}}
```

Response:

```json
{"jsonrpc":"2.0","id":1,"result":{"session_id":"sess-1","title":"Notes","created_at_ms":1764806400000,"metadata":{"client":"example"}}}
```

**Update a session's model**

Request:

```json
{"jsonrpc":"2.0","id":2,"method":"session.update_model","params":{"session_id":"sess-1","model":"openai/gpt-4o","fallbacks":["openai/gpt-4o-mini"]}}
```

Response:

```json
{"jsonrpc":"2.0","id":2,"result":{"session_id":"sess-1","title":"Notes","created_at_ms":1764806400000,"metadata":{"client":"example","model":"openai/gpt-4o","model_fallbacks":"openai/gpt-4o-mini"}}}
```

**Get status for a session**

Request:

```json
{"jsonrpc":"2.0","id":4,"method":"status.get","params":{"session_id":"sess-1"}}
```

The sample provider values are illustrative; `items` includes empty values while `rendered` omits them:

```json
{"jsonrpc":"2.0","id":4,"result":{"items":{"background_busy":"1 background session(s) busy","config_version":"7","model":"openai/gpt-4o","session":"Notes","turn_status":""},"rendered":["1 background session(s) busy","7","openai/gpt-4o","Notes"]}}
```



**Discover and refresh a bar status**

For a stored session that is not already live in this daemon, explicitly attach it before watching. Then watch the selected bar, issue a separate `get`, and repeat that `get` when a matching bar hint arrives. This example uses the top bar; use the corresponding `bottom` methods for the bottom bar.

Discover stored sessions:

```json
{"jsonrpc":"2.0","id":5,"method":"session.stored.list","params":{}}
```

```json
{"jsonrpc":"2.0","id":5,"result":[{"session_id":"sess-1","title":"Notes"}]}
```

If `sess-1` is not live, attach it explicitly:

```json
{"jsonrpc":"2.0","id":6,"method":"session.attach","params":{"session_id":"sess-1"}}
```

```json
{"jsonrpc":"2.0","id":6,"result":{"session_id":"sess-1","title":"Notes"}}
```

Install a watch, then fetch the current snapshot separately:

```json
{"jsonrpc":"2.0","id":7,"method":"status.top.watch","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":7,"result":{"watching":true}}
{"jsonrpc":"2.0","id":8,"method":"status.top.get","params":{"session_id":"sess-1"}}
{"jsonrpc":"2.0","id":8,"result":{"template":["{session}"],"values":{"session":"Notes"}}}
```

On a matching `status.top.updated` hint, issue `status.top.get` again. Hints contain no item values and are best-effort, not replayed; the watch acknowledgment does not include past updates.

**Submit a turn**

Request:

```json
{"jsonrpc":"2.0","id":3,"method":"turn.submit","params":{"session_id":"sess-1","input":"Say hello."}}
```

The request stays pending until the turn completes. The response uses the same JSON-RPC ID and contains the complete turn result:

```json
{"jsonrpc":"2.0","id":3,"result":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","status":"completed","final_content":"Hello!","error":null,"total_usage":{"input_tokens":5,"output_tokens":2}}}
```

**List recorded turn metrics**

The default page size is 32. When `next_cursor` is present, send its exact value as `after_record_id` to continue:

Request:

```json
{"jsonrpc":"2.0","id":9,"method":"turn.metrics.list","params":{"session_id":"sess-1","limit":1}}
```

Response:

```json
{"jsonrpc":"2.0","id":9,"result":{"records":[{"record_id":"record-1","parent_record_id":null,"agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","status":"completed","completed_at_ms":1764806400000,"duration_ms":1000,"totals":{"completed_responses":1,"tool_successes":0,"tool_failures":0,"input_tokens":{"known_sum":5,"reported_responses":1,"overflowed":false},"output_tokens":{"known_sum":2,"reported_responses":1,"overflowed":false},"cache_read_input_tokens":{"known_sum":0,"reported_responses":0,"overflowed":false},"cache_write_input_tokens":{"known_sum":0,"reported_responses":0,"overflowed":false},"request_output":{"output_tokens":2,"duration_ns":650000000,"reported_responses":1,"overflowed":false}},"total_tokens":7}],"next_cursor":"record-1"}}
```

Continue from the returned cursor:

```json
{"jsonrpc":"2.0","id":10,"method":"turn.metrics.list","params":{"session_id":"sess-1","after_record_id":"record-1"}}
```

**Get a turn footer**

The default `turn_footer` supplies its own labels and units; `values` contains numeric strings only (with `≥` for lower bounds):

```json
{"jsonrpc":"2.0","id":11,"method":"status.turn.get","params":{"session_id":"sess-1","record_id":"record-1"}}
```

```json
{"jsonrpc":"2.0","id":11,"result":{"template":["in {turn_input_tokens}","out {turn_output_tokens}","cached {turn_cache_read_input_tokens}","{turn_duration_seconds} s","~{turn_estimated_output_tokens_per_second} tps"],"values":{"turn_duration_seconds":"1","turn_input_tokens":"5","turn_output_tokens":"2","turn_estimated_output_tokens_per_second":"3.1"}}}
```

### Server notifications

Ordinary conversation notifications (`turn.chunk`, `turn.call.completed`, `tool.event`, `subagent.event`, `session.created`, and `session.closed`) are sent only to connections subscribed to that session by a successful `session.create` or `turn.submit`; earlier events are never replayed. `session.attach` and bar watches do not create an ordinary session-event subscription. `turn.call.completed` is sent only for accepted real LLM completions with a present call ID and contains metadata only; accepted non-streaming calls may have no preceding chunk. The forwarder prioritizes ready chunks before call-completion notifications and both before the aggregate `turn.submit` response, but independent observer streams remain best-effort and this is not a total-order or delivery guarantee.

| Notification | `params` |
| --- | --- |
| `turn.chunk` | `{ session_id, agent_id, turn_id, delta }`, plus `llm_call_id` as an unsigned JSON integer only when present. |
| `turn.call.completed` | Exactly `{ session_id, agent_id, turn_id, llm_call_id }`, with `llm_call_id` as an unsigned JSON integer; no message, finish reason, or usage data. |
| `tool.event` | Object containing the event `topic` and `payload`. |
| `subagent.event` | Object containing the event `topic` and `payload`; child completion payloads may include optional `turn_metrics`. |
| `session.created` | `{ "session_id": "..." }`. |
| `session.closed` | `{ "session_id": "..." }`. |
| `status.updated` | Optional `session_id` and `key`; no `session_id` value means a global update, and no `key` value means all items. |
| `status.top.updated` | `{ "session_id": "..." }` for a watched target, or `{}` for a global top-bar refresh. |
| `status.bottom.updated` | `{ "session_id": "..." }` for a watched target, or `{}` for a global bottom-bar refresh. |

All status notifications are value-free invalidation hints; refresh through `status.get` or the matching `status.<bar>.get`. The daemon forwards `status_bar.updated` as canonical `status.updated` with its optional `session_id` and `key`, and retains the existing refresh bridges after `session.created`, `session.closed`, `session.metadata.updated`, `session.turn.started`, and `session.turn.completed` (affected `session_id`, no `key`) and `config.reloaded` (neither field).

Canonical scoped `status.updated` notifications for session-domain status are independent of the selected bar templates and bar watches; they go only to matching ordinary session subscribers. Global legacy invalidations go to every connected client once. In particular, the runtime's global `live_session_count` invalidation remains exactly one sessionless `status.updated` per connection, never one copy per watched pair. The separate `status.top.updated` and `status.bottom.updated` hints go only to their watched target pairs: scoped hints contain only that authorized target's `session_id`, while a global config/all-item refresh is one sessionless `{}` hint per watched bar per connection, not one per session pair. Clients refresh the relevant targets for that bar after a global hint. No raw scope IDs or item values are sent.

Observer lag or a slow client can lose notifications; they are not reliable or replayed. After installing a watch, fetch a fresh snapshot with `get`, and use later hints only to trigger another read.

For example, a provider update for a session-specific model item is:

```json
{"jsonrpc":"2.0","method":"status.updated","params":{"session_id":"sess-1","key":"model"}}
```


### JSON-RPC error codes

Error responses use `{"error":{"code":...,"message":"..."}}`:

| Code | Meaning |
| ---: | --- |
| `-32700` | Parse error: the frame is not valid JSON. |
| `-32600` | Invalid request, including an invalid JSON-RPC frame. |
| `-32601` | Method not found. |
| `-32602` | Invalid parameters. |
| `-32603` | Internal error. |
| `-32000` | Server error, including a required service or core operation failure. |
| `-32002` | Connection closed before a submitted turn completed. |
| `-32029` | Request rate limit exceeded. |

See the [presets overview](/presets/) and [lifecycle guide](/guide/lifecycle) for shared startup and checkpoint behavior.