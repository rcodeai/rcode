---
title: Daemon Frontend Configuration
description: Configure daemon transports, request limits, and scheduled prompts.
---

# Daemon frontend configuration

`[frontend.daemon]` controls the daemon's JSON-RPC transport, connection and request limits, and optional scheduled prompts. If the section is absent, the daemon uses its built-in defaults.

**If you include `[frontend.daemon]`, you must provide `transport` and all four limit fields below; only `schedules` is optional.** This is a whole-section rule, not a partial-table override.

Shared status-bar and turn-footer templates are configured in `[frontend]`; see [shared frontend configuration](/configuration/frontend). The daemon's shared-template status reads return those templates unchanged with raw unformatted projection values; display formats and timezone choices belong to the receiving client.

| Setting | Type and default | Behavior and constraints | Reload |
| --- | --- | --- | --- |
| `transport` | Transport value; TCP loopback at `127.0.0.1:7878` | Choose `tcp_loopback`, `stdio_ndjson`, or `unix_socket` as shown below. `tcp_loopback` binds only to `127.0.0.1`; `port = 0` asks the OS for an ephemeral port. `stdio_ndjson` reads and writes newline-delimited JSON-RPC frames, and stdout is reserved exclusively for those frames. `unix_socket` is available on Unix systems. | **Restart required.** |
| `max_connections` | Integer; `64` | Maximum number of simultaneous client connections. Must be at least `1`. | Hot reload. |
| `max_frame_bytes` | Integer; `1048576` (1 MiB) | Maximum size of one incoming JSON-RPC frame. Must be at least `1024` bytes. | Hot reload. |
| `max_requests_per_second` | Integer; `20` | Per-connection request-rate limit, in requests per second. Must be at least `1`. Updated for existing connections without disconnecting them. | Hot reload. |
| `max_request_burst` | Integer; `40` | Per-connection burst capacity. Must be at least `1`. Updated for existing connections without disconnecting them. | Hot reload. |
| `schedules` | Array of tables; empty by default | Optional repeated `[[frontend.daemon.schedules]]` entries for periodic prompts. All schedule fields are required; `interval_secs` must be at least `1`. | Hot reload; changed schedules recreate their timers. |

## Transport examples

Each example is a complete `[frontend.daemon]` section, including all required limits.

### Loopback TCP (default)

```toml
[frontend.daemon]
transport = { type = "tcp_loopback", port = 7878 }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
```

Use `port = 0` when the operating system should select an ephemeral loopback port:

```toml
transport = { type = "tcp_loopback", port = 0 }
```

Replace the `transport` line in the complete section above with this value; keep the four limit fields.

### Standard input/output (NDJSON)

```toml
[frontend.daemon]
transport = { type = "stdio_ndjson" }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
```

When using `stdio_ndjson`, do not write diagnostic text to stdout: the client expects one JSON-RPC frame per line there. Logs use stderr by default; see [observability configuration](/configuration/observability) to send them to a file.

### Unix domain socket

```toml
[frontend.daemon]
transport = { type = "unix_socket", path = "/tmp/rcode-daemon.sock" }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
```

This transport is supported on Unix systems only.

## Scheduled prompts

Add one `[[frontend.daemon.schedules]]` table per periodic prompt, after the complete `[frontend.daemon]` section. The first prompt is submitted after one full interval; it does not run immediately at startup. Reloading a changed schedule list stops the old timers and creates timers for the new list.

```toml
[frontend.daemon]
transport = { type = "tcp_loopback", port = 7878 }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40

[[frontend.daemon.schedules]]
id = "hourly-check-in"
session_id = "replace-with-an-existing-session-id"
interval_secs = 3600
prompt = "Review the latest activity and summarize anything that needs attention."
enabled = true
```

Each schedule requires `id` (string), `session_id` (string), `interval_secs` (integer of at least `1`), `prompt` (string), and `enabled` (boolean). A scheduled prompt normally targets an existing session.

If its `session_id` does not exist, behavior follows `agent_runtime.auto_create_session`, which defaults to `false`; create the session first or enable automatic session creation in the agent runtime configuration.

## Private configuration inspection

For private `/config show` inspection, the daemon owner's declared typed fields are public by default: the configured `transport` type with its applicable path or port (never a live resolved endpoint), `max_connections`, `max_frame_bytes`, `max_requests_per_second`, and `max_request_burst`.

Each `schedules` entry's known typed fields `id`, `session_id`, `interval_secs`, `prompt`, and `enabled` are also public.

Unrecognized schedule members are listed by name only from the admitted effective snapshot under `Protected settings` as `key = <hidden>` under their TOML parent section, without values or descendants.

An opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below the opaque node.

Schedule prompt literals are public even when personally sensitive. Selected values whose evidence comes from `!command` or is otherwise unproven remain withheld, and inspection never executes commands or displays command text or results.

Schedule entries and other dynamic members are not dynamically completed, and `/config status` expands no hidden or dynamic names.

For daemon startup instructions, JSON-RPC methods, and client examples, see the [daemon preset guide](/presets/daemon). The [configuration overview](/configuration/) explains environment overrides and reload behavior.

The standard daemon exposes `/config` through `command.list`, `command.complete`, and `command.execute` because it includes the optional `rcode-config-command` extension. Custom compositions must include that extension to register the command; the daemon does not synthesize a fallback.

It is caller-bound, not a separate editor RPC, and the daemon does not authenticate peers, so expose endpoints only to trusted processes.

The shared command includes `/config reload`; the daemon's direct `config.reload` JSON-RPC method remains unchanged, and `/reload` is not an alias or command.

A confirmable save preview becomes confirmable only after its full reply is flushed; the invoking connection then receives private `command.confirmation_ready` with the preview request ID. Clients wait for it, then send the ordinary confirmation input on that same connection.

No client token or event subscription is involved; see the [daemon preset guide](/presets/daemon) for the exchange.

The Loader's `config.extension.conflict` startup warning is a global `operation.message`. After a successful pass with rejected restart-violating extension contributions, the Loader also publishes one best-effort internal background `config.extension.restart_rejected` warning without an operation ID, paths, values, owner IDs, or raw errors.

Daemon clients must explicitly subscribe to the global notification scope before publication; warnings are not replayed to later connections. See [operation-message notifications](/configuration/frontend#operation-message-notifications) for the canonical kinds and delivery details.

## Shell and file approvals

Shell and file approvals are separate from command confirmations and daemon events. Shell asks come from `[shell]` policy; file asks come from `tool_runtime.file_policy` action `ask` or unmatched targets outside the effective workspace. Strictly narrowed child workspaces deny instead of asking.

A connection explicitly opts in for one live session with `approval.subscribe` and its `session_id`. Only the owning connection can read pending requests with `approval.list` and answer one with `approval.respond`. `approval.unsubscribe` or disconnect ends ownership.

`approval.list` requires `session_id` and returns the owning connection's outstanding `ApprovalRequest` objects in arrival order. Each carries `request_id`, `session_id`, `agent_id`, `turn_id`, `call_id`, `description`, and nested `operation`; the response is complete and is not truncated for display.

`operation` is tagged by `type`. A `shell` operation carries `kind`, `target`, `args`, `cwd`, `command`, and `shell_type`; a `file` operation carries `action`, `workspace_root`, `path`, and `resolved_path`, plus `destination` and `resolved_destination` for moves when present. Absent destinations are omitted.

`command` is the complete original shell source submitted before expansion, preserving whitespace and line breaks. `shell_type` is the executing dialect (`bash` for managed Rubash). `description` is the call's short single-line intent phrase. These fields and file targets are display context only, never substitute for the operation, and authorize nothing else. Clients render all request values as inert data and ask for an explicit allow-once or deny decision.

`approval.respond` requires `request_id` and boolean `allow`. It accepts an optional nonblank `what_to_do_instead` string only when `allow` is `false`; blank strings, `null`, and advice with an allow decision are rejected. Responses are single-use, and unknown, stale, or foreign responses fail without changing pending state.

Approval uses reliable RPC replies, independent of lossy events, so the owning connection can answer while its turn is pending, including background and child work. `approval.unsubscribe` or disconnect ends ownership and automatically refuses its pending requests as unavailable, preserving the specific cause rather than treating them as manual denials. Missing subscribers, closed sessions, shutdown, and delivery failures also refuse automatically; approvals never appear as conversation messages or model input.

When an explicit responder denial includes feedback, the canonical tool result is an error labelled `User denied. What to do instead:` with the supplied text, including in background reports. Automatic unavailability never carries advice. The feedback is never separately injected or sent to the worker.

## Model catalog RPC

Catalog access does not add any `[frontend.daemon]` settings. `provider.list` and `model.list` read the committed catalog without contacting providers; `model.refresh` is an explicit, session-independent action that may contact enabled providers whose adapters support discovery.

It can reach a configured custom endpoint, so expose the daemon only to trusted clients. Background discovery is controlled by each provider's `auto_discover` policy. See the [daemon JSON-RPC reference](/presets/daemon#model-catalog-methods) and [LLM provider discovery configuration](/configuration/llm-providers#model-catalog-and-discovery).

## Session roles and metadata

`session.create` accepts an optional main `role`; unknown or subagent-only roles are rejected before creation, and omission creates an unroled session. The selected role name and validated configuration, including prompt, are frozen as Ordinary metadata at `agent_runtime.roles` in `SessionMeta.extra["session_settings_v1"]` (null when unroled). Full `SessionMeta` RPC shapes are unchanged, so this metadata, including the prompt, is stored and visible in responses such as `session.create` and `session.list`; never put secrets in role fields.

`session.stored.list` and `session.attach` retain their narrow safe projections. `status.get` includes the runtime `role` provider, and typed bar reads support `{role}`, both reporting the frozen selected main role name or empty when unroled.

## Session model updates

Session model updates also add no `[frontend.daemon]` settings. New sessions materialize `model` and `model_fallbacks` from one current `agent_runtime` snapshot, overlaid by a selected main role's `model` and nonempty `fallback_models`, and capture `NewSession` settings and any selected role into `SessionMeta.extra["session_settings_v1"]`; existing sessions retain captured settings and stored selections across reloads (`CQC-INV-90`).

Attaching an older stored non-live session missing a reserved key or its session settings initializes only missing values, present values including an empty `model_fallbacks = ""` are preserved exactly, and present suffixless or invalid metadata is rejected without migration or rewriting (`PROTO-API-06`). Missing-only initialization never adds or replaces a role selection, and malformed stored roles reject attach.

Checkpoint capture and restore preparation require both model keys on every live handle; incomplete live model metadata is rejected before apply, and checkpoints preserve stored session settings verbatim with no startup migration or deferred initialization (`PROTO-API-06`). Restored main-role selections are validated before apply, and malformed stored roles reject restore.

`session.update_model` preserves omitted fields and stores `[]` as a present empty fallback list; `null` copies the session reset default: frozen role-adjusted defaults for a roled session, or current global defaults for an unroled session. Resets never change captured session settings. The shared `/model` command uses the same rules. See the [daemon JSON-RPC reference](/presets/daemon#methods) and [agent runtime](/configuration/agent-runtime#session-model-selections-and-defaults).

## Turn injection

Turn injection adds no `[frontend.daemon]` settings. Clients use the `turn.injection.*` methods and shared `/inject` command documented in the [daemon guide](/presets/daemon#turn-injection), with explicit live-session subscriptions for `turn.injection.updated`, `turn.injection.user_committed`, and `turn.injection.system_committed`.

`turn.injection.updated` carries no content. The two committed events carry ordinary committed root user or system input once after durable append and exclude mandatory background reports; deduplicate by exact target and ID.

Background task reports are not pending injections: they are durable owner-context records, are never affected by `turn.injection.*`, and can deliver without a live execution.
