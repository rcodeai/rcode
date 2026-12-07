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

Choose the transport with `frontend_daemon.transport` as described in the [frontend daemon configuration](/configuration/frontend-daemon):

| Type | TOML value | Behavior |
| --- | --- | --- |
| `tcp_loopback` | `{ type = "tcp_loopback", port = 7878 }` | Default. Binds only to `127.0.0.1`. Set `port = 0` to ask the operating system for an ephemeral port. |
| `stdio_ndjson` | `{ type = "stdio_ndjson" }` | Reads and writes one JSON-RPC frame per line on standard input/output. **Standard output is reserved exclusively for protocol frames.** Logs go to stderr by default, or to the path set by `observability.log_file` (see [observability configuration](/configuration/observability)). |
| `unix_socket` | `{ type = "unix_socket", path = "/tmp/rcode-daemon.sock" }` | Available on Unix systems. The socket file is cleaned up when the daemon exits. |

## `frontend_daemon` configuration

> **Important:** if you define a `[frontend_daemon]` table, provide all five fields shown below. Only `schedules` is optional. Omitting a field such as `max_connections` from a present table makes that configuration invalid. If the whole `[frontend_daemon]` section is absent, the daemon uses its built-in defaults.

This complete example uses the default transport and limits:

```toml
[frontend_daemon]
transport = { type = "tcp_loopback", port = 7878 }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
```

To choose another transport, replace the `transport` value with one of the values in the table above. These fields set the connection limit, maximum size of one incoming frame, per-connection request refill rate, and per-connection burst limit, respectively.

## Scheduled triggers

Add one `[[frontend_daemon.schedules]]` table for each periodic prompt. Each table requires `id` (string), `session_id` (string), `interval_secs` (integer of at least `1`), `prompt` (string), and `enabled` (boolean). Add the schedule after the complete `[frontend_daemon]` settings above:

```toml
[[frontend_daemon.schedules]]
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
| `status.get` | Optional `session_id` (string); omitted means providers receive `None`. | Object `{ items: map, rendered: string[] }`: `items` maps each provider that returns a value, including `""`, by key; `rendered` contains only non-empty values in key order. If no registry is registered, both are empty. See [TUI status-bar keys](/configuration/frontend-cli#tui-formatting-and-status-bar). |
| `session.create` | Optional `title` (string) and `metadata` (string-to-string object). | The created session metadata: `session_id`, `title`, and `created_at_ms`; empty `tags`, `metadata`, or `extra` fields may be omitted. The connection is subscribed to the new session. |
| `session.list` | None; use `{}` or omit `params`. | Array of session metadata objects. |
| `session.close` | Required `session_id` (string); optional `reason` (string). | `{ "closed": true }`. |
| `session.update_model` | Required `session_id` (string); optional `model` (`provider/model[:thinking_level]` string or `null`) and `fallbacks` (array of strings in the same format or `null`). Omitted fields leave their overrides unchanged. `model: null` inherits the `agent_runtime` default; `fallbacks: null` or `[]` clears the session list, which then inherits `agent_runtime.fallback_models`. | Updated `SessionMeta` object (`DMN-API-03`, `DMN-ACC-13`). |
| `turn.submit` | Required `session_id` (string) and `input` (string). | Waits for the turn to finish and returns the full `TurnCompletedEvent`—not an immediate turn ID. The connection is subscribed to that session for streamed events. |
| `turn.cancel` | Required `session_id` (string); optional `turn_id` (string). | Boolean indicating whether a turn was cancelled. |
| `config.reload` | None; use `{}` or omit `params`. | Configuration reload outcome with `status` (`Applied`, `Partial`, or `Unchanged`), `version`, and `pending_paths`. |
| `command.list` | None; use `{}` or omit `params`. | Array of `CommandSpec` objects registered in `CommandRegistry` (including `/help` and extension-registered shared commands). |
| `command.complete` | Required `input` (string); optional `cursor` (byte offset integer, defaults to `input.len()`) and `session_id` (string). | `CompletionResult` object (`candidates`, `hint`, `replace_range`) or `null` when no command completion applies. |
| `command.execute` | Required `input` (string); optional `session_id` (string). | `CommandOutput` object (`content`, optional `data`) from executing a registered shared command (`DMN-ACC-14`). |

A `TurnCompletedEvent` result contains `session_id`, `agent_id`, `turn_id`, `status`, `final_content`, `error`, and `total_usage` (`input_tokens` and `output_tokens`). `status` is one of `completed`, `short_circuited`, `cancelled`, `max_iterations_reached`, or `failed`. A `Partial` reload has at least one pending restart-required path; `Unchanged` means there are no pending paths and no effective configuration change.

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


**Submit a turn**

Request:

```json
{"jsonrpc":"2.0","id":3,"method":"turn.submit","params":{"session_id":"sess-1","input":"Say hello."}}
```

The request stays pending until the turn completes. The response uses the same JSON-RPC ID and contains the complete turn result:

```json
{"jsonrpc":"2.0","id":3,"result":{"session_id":"sess-1","agent_id":"agent-1","turn_id":"turn-123e4567-e89b-42d3-a456-426614174000","status":"completed","final_content":"Hello!","error":null,"total_usage":{"input_tokens":5,"output_tokens":2}}}
```

### Server notifications

The daemon forwards live events only for sessions to which that client connection is subscribed. A successful `session.create` or any `turn.submit` subscribes the connection; earlier events are not replayed.

| Notification | `params` |
| --- | --- |
| `turn.chunk` | The response-chunk event payload for the subscribed session. |
| `tool.event` | Object containing the event `topic` and `payload`. |
| `subagent.event` | Object containing the event `topic` and `payload`. |
| `session.created` | `{ "session_id": "..." }`. |
| `session.closed` | `{ "session_id": "..." }`. |
| `status.updated` | Optional `session_id` and `key`; no `session_id` value means a global update, and no `key` value means all items. |

These notifications carry no item values; clients refresh through `status.get`. The daemon forwards `status_bar.updated` events with their optional `session_id` and `key`. It also emits refresh notifications after `session.created`, `session.closed`, `session.metadata.updated`, `session.turn.started`, and `session.turn.completed` with the affected session ID and no key, and after `config.reloaded` with neither field. Session-scoped notifications go only to connections subscribed to that session by `session.create` or `turn.submit`; global notifications go to every connected client. Notifications are not replayed. Re-query `status.get` with the affected session ID after a session-scoped update; after a global update, re-query each status view your client displays.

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