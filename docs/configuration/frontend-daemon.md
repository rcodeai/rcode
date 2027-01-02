---
title: Daemon Frontend Configuration
description: Configure daemon transports, request limits, and scheduled prompts.
---

# Daemon frontend configuration

`[frontend.daemon]` controls the daemon's JSON-RPC transport, connection and request limits, and optional scheduled prompts. If the section is absent, the daemon uses its built-in defaults.

Every field is optional. In a present table, each omitted field uses its default and `schedules` defaults to empty; malformed explicit values are rejected. The default transport is loopback TCP port `7878`.

Shared status-bar and turn-footer templates are configured in `[frontend]`; see [shared frontend configuration](/configuration/frontend). The daemon's shared-template status reads return those templates unchanged with raw unformatted projection values; display formats and timezone choices belong to the receiving client.

<ConfigSectionTable section="frontend.daemon" />

## Transport examples

Each example is a valid `[frontend.daemon]` section; omitted fields use their defaults.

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

Replace the `transport` line in the section above with this value.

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

This transport is supported on Unix systems only. A leading `~` or `~/` expands against the process home; `~user` and relative paths remain literal. Empty paths, trailing separators, and final `.` or `..` components are rejected.

## Live transport changes

`transport` is the committed target; the active bound endpoint is the address or socket path actually accepting connections, including the resolved port for `port = 0` and the resolved path for `~/`.

Only changing the connection type (`tcp_loopback`, `unix_socket`, `stdio_ndjson`) requires a restart. It reports `frontend.daemon.transport` pending and leaves the active transport and clients unchanged until restart or until the configured type matches the active type again. Same-type TCP port or Unix socket path changes are hot and report no pending path.

A successful same-type commit applies without restart. The daemon prepares the new listener asynchronously while the old listener keeps accepting; on success it switches accepts atomically, stops old accepts, and preserves every established connection, its state, and the shared connection limit. It removes an old Unix socket only if the daemon still owns that exact socket.

On bind failure, the committed target remains recorded, the active endpoint and clients stay usable, and the daemon logs and reports the bind error while retrying asynchronously. Retries never block accepts, RPC, config reload, or shutdown, and a newer committed target supersedes them. Startup bind failure aborts startup.

## Limits and durations

`max_connections`, `max_requests_per_second`, and `max_request_burst` are integers of at least `1`; `max_frame_bytes` is an integer of at least `1024` or a strict size string such as `1024B`, `1KiB`, or `1MB`. Schedule `interval_secs` is a whole number of seconds or a strict duration string using `ms`, `s`, `m`, `h`, or `d` (for example `1h`); non-whole-second durations such as `500ms` are rejected. Malformed, signed, fractional, or out-of-range values are rejected.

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

Each schedule requires `id` (string), `session_id` (string), `interval_secs` (integer of at least `1` or exact whole-second duration string such as `"1h"`), `prompt` (string), and `enabled` (boolean). A scheduled prompt normally targets an existing session.

If its `session_id` does not exist, behavior follows `agent_runtime.auto_create_session`, which defaults to `false`; create the session first or enable automatic session creation in the agent runtime configuration.

## Private configuration inspection

For private `/config show` inspection, the daemon owner's declared typed fields are public by default: the configured `transport` target—its type with applicable path or port, never the live bound endpoint—and `max_connections`, `max_frame_bytes`, `max_requests_per_second`, and `max_request_burst`.

Each `schedules` entry's known typed fields `id`, `session_id`, `interval_secs`, `prompt`, and `enabled` are also public.

Unrecognized schedule members are listed by name only from the admitted effective snapshot under `Protected settings` as `key = <hidden>` under their TOML parent section, without values or descendants.

An opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below the opaque node.

Schedule prompt literals are public even when personally sensitive. Selected values whose evidence comes from `!command` or is otherwise unproven remain withheld, and inspection never executes commands or displays command text or results.

Schedule entries and other dynamic members are not dynamically completed, and `/config status` expands no hidden or dynamic names.

For daemon startup instructions, JSON-RPC methods, and client examples, see the [daemon preset guide](/presets/daemon). The [configuration overview](/configuration/) explains environment overrides and reload behavior.

The standard daemon exposes `/config` through `command.list`, `command.complete`, and `command.execute` because it includes the optional `rcode-config-command` extension. Custom compositions must include that extension to register the command; the daemon does not synthesize a fallback.

It is caller-bound, not a separate editor RPC, and the daemon does not authenticate peers, so expose endpoints only to trusted processes.

The shared command includes `/config reload`; the daemon's direct `config.reload` JSON-RPC method remains unchanged, and `/reload` is not an alias or command.

A confirmable save preview becomes confirmable only after its full reply is flushed; the invoking connection then receives private `command.confirmation_ready` with the preview request ID. Clients wait for it, then send the ordinary confirmation input on that same connection. No client token or event subscription is involved; see the [daemon preset guide](/presets/daemon) for the exchange.

For workspace `show`/`status` or project `--target` operations, pass `session_id` on `command.execute` (and `command.complete` for scoped path completion): the daemon binds that trusted ingress `session_id` into `CommandContext` for the caller-bound invocation. The handler resolves only that Session's canonical persisted working directory and fails with private unavailable feedback before editor admission when it is absent, unresolvable, or lacks an active projection. `session_id` is never a privilege claim and `/config` never takes a directory argument.

Repeat the identical `--target` and the same `session_id` on `/config save confirm`. Daemon ingress verifies a mismatched confirmation non-destructively: a wrong/omitted `--target` or different/absent `session_id` returns a private mismatch reply while keeping the connection's original generation `g`, published `preview.current`, and caller confirmation token armed, and sends NO second `command.confirmation_ready`. Only a consumed token claims the generation. Project save replies report target scope (`project shared`/`project local`) and `ProjectSaveOutcome` revision without a global reload; their `operation.message` notices appear only on matching `{ workspace_session_id, events }` subscriptions, while global saves stay root/global. See the [daemon workspace selector](/presets/daemon#explicit-event-subscriptions).

The Loader's `config.extension.conflict` startup warning is a global `operation.message`. After a successful pass with rejected restart-violating extension contributions, the Loader also publishes one best-effort internal background `config.extension.restart_rejected` warning without an operation ID, paths, values, owner IDs, or raw errors.

Daemon clients must explicitly subscribe to the global notification scope before publication; warnings are not replayed to later connections. See [operation-message notifications](/configuration/frontend#operation-message-notifications) for the canonical kinds and delivery details.

## Shell and file approvals

Shell and file approvals are separate from command confirmations and daemon events. Shell asks come from `[shell]` policy; file asks come from `tool_runtime.file_policy` action `ask` or unmatched targets outside the effective workspace. Strictly narrowed child workspaces deny instead of asking.

A connection explicitly opts in for one live session with `approval.subscribe` and its `session_id`. Only the owning connection can read pending requests with `approval.list` and answer one with `approval.respond`. `approval.unsubscribe` or disconnect ends ownership.

`approval.list` requires `session_id` and returns the owning connection's outstanding `ApprovalRequest` objects in arrival order. Each carries `request_id`, `session_id`, `agent_id`, `turn_id`, `call_id`, `description`, and nested `operation`, plus `preview` when a file preview is attached. If the encoded reply including its JSON-RPC ID and trailing newline would exceed the outbound frame bound, each present `preview` is omitted and sibling `preview_paged: true` is set on those requests only. Every request and all operation fields are retained; the existing oversized-reply rule still applies if the remainder alone exceeds the bound.

`preview` is a display-only object tagged by `kind`: `read` with optional positive inclusive `start_line`, `end_line`, `start_char`, and `end_char` plus `default_read_chars` (the captured budget, defaulting to `8000` for older senders; `0` disables the default cap when bounds are absent); `edit_preimage` for a full internal read; `write` with complete submitted `content`; or `edit` with `mode` and effective `changes`.

`read` previews also accept an optional object `content` of `{ format, text }` (distinct from `write`'s string `content`) with `format` equal to `"plain"` or `"markdown"`, omitted when absent and on older senders, ordinary disk previews, or unsupported providers. This reviewer-only selected text never replaces operation paths or changes authority. Preview version tokens stay process-local and never appear in `approval.list` or `approval.preview.read` JSON.

`approval.preview.read` takes `{session_id, request_id, offset_chars?, limit?}` under the same live session and subscription ownership as `approval.list`. Only a currently pending request with a preview is eligible. It returns `{content, next_offset_chars?}` slices of the complete serialized preview JSON string. Offsets and limits count Unicode scalar values after JSON escaping; the offset defaults to `0` and the limit to `16384`, with range `1`–`16384`.

`next_offset_chars` is included only while more content remains. Concatenating pages reconstructs the serialized preview exactly. Foreign, retired, unavailable, or preview-less requests are rejected without content, and live session ownership is revalidated for every page.

`operation` is tagged by `type`. A `shell` operation carries `kind`, `target`, `args`, `cwd`, `command`, and `shell_type`; a `file` operation carries `action`, `workspace_root`, `path`, and `resolved_path`, plus `destination` and `resolved_destination` for moves when present. Absent destinations are omitted.

`command` is the complete original shell source submitted before expansion, preserving whitespace and line breaks. `shell_type` is the executing dialect (`bash` for managed Rubash). `description` is the call's short single-line intent phrase. These fields and file targets are display context only, never substitute for the operation, and authorize nothing else. Clients render all request values as inert data and ask for an explicit allow-once or deny decision.

`approval.respond` requires `request_id` and boolean `allow`. It accepts an optional nonblank `what_to_do_instead` string only when `allow` is `false`; blank strings, `null`, and advice with an allow decision are rejected. Responses are single-use, and unknown, stale, or foreign requests fail without changing pending state.

Approval uses reliable RPC replies, independent of lossy events, so the owning connection can answer while its turn is pending, including background and child work. `approval.unsubscribe` or disconnect ends ownership and automatically refuses its pending requests as unavailable, preserving the specific cause rather than treating them as manual denials. Missing subscribers, closed sessions, shutdown, and delivery failures also refuse automatically; approvals never appear as conversation messages or model input.

When an explicit responder denial includes feedback, the canonical tool result is an error labelled `User denied. What to do instead:` with the supplied text, including in background reports. Automatic unavailability never carries advice. The feedback is never separately injected or sent to the worker.

## Model catalog RPC

Catalog access does not add any `[frontend.daemon]` settings. `provider.list` and `model.list` read the committed catalog without contacting providers; `model.refresh` is an explicit, session-independent action that may contact enabled providers whose adapters support discovery.

It can reach a configured custom endpoint, so expose the daemon only to trusted clients. Background discovery is controlled by each provider's `auto_discover` policy. See the [daemon JSON-RPC reference](/presets/daemon#model-catalog-methods) and [LLM provider discovery configuration](/configuration/llm-providers#model-catalog-and-discovery).

## Session roles and metadata

`session.create` accepts an optional main `role`; unknown or subagent-only roles are rejected before creation, and omission creates an unroled session. The selected role name and validated configuration, including prompt, are frozen as Ordinary metadata at `agent_runtime.roles` in `SessionMeta.extra["session_settings_v1"]` (null when unroled). Full `SessionMeta` RPC shapes are unchanged, so this metadata, including the prompt, is stored and visible in responses such as `session.create` and `session.list`; never put secrets in role fields.

`session.stored.list` and `session.attach` retain their narrow safe projections, with `session.stored.list` rows shaped `{ session_id, title, directory }`. For default workspace-backed JSONL, `directory` is the `SessionMeta.directory` projected from the containing workspace `metadata.json` (or `null` when absent); rows expose no `workspace_id`, physical storage root, or metadata `extra`. Typed bar reads support the registered `role` key, reporting the frozen selected main role name or empty when unroled.

Workspace and session relocation use dedicated RPCs: `workspace.list` returns sorted `{ workspace_id, directory }` rows (never physical `root`), and `workspace.move` / `session.move` delegate verbatim canonical paths to root `WorkspaceMoves` for unloaded, unleased sessions. Results preserve `MoveOutcome` `durability_warning`, where `true` is still committed success with no rollback or retry. Committed moves publish `workspace.moved` or `session.moved` only to explicit `{ "global": true, "events": [...] }` subscribers; see the [daemon guide](/presets/daemon#methods) for exact shapes and subscription rules.

## Session model updates

Session model updates also add no `[frontend.daemon]` settings. New sessions materialize `model` and `model_fallbacks` from one current `agent_runtime` snapshot, overlaid by a selected main role's `model` and nonempty `fallback_models`, and capture `NewSession` settings (including `model_presets`) and any selected role into `SessionMeta.extra[\"session_settings_v1\"]`; existing sessions retain captured settings and stored selections across reloads (`CQC-INV-90`). `@name` aliases resolve against the session's captured map, and stored selections contain only resolved complete targets with physical or virtual provider IDs, never aliases.

Attaching an older stored non-live session missing a reserved key or its session settings initializes only missing values, present values including an empty `model_fallbacks = ""` are preserved exactly, and present suffixless or invalid metadata is rejected without migration or rewriting (`PROTO-API-06`). Missing-only initialization never adds or replaces a role selection, and malformed stored roles reject attach.

Every live handle requires both reserved model keys with valid complete targets; incomplete or invalid live metadata is rejected. Malformed stored roles reject attach, and startup performs no migration, global restore, or deferred initialization (`PROTO-API-06`).

`session.update_model` preserves omitted fields and stores `[]` as a present empty fallback list; `null` copies the session reset default: frozen role-adjusted defaults for a roled session, or current global defaults for an unroled session. Resets never change captured session settings. The shared `/model` command uses the same rules. See the [daemon JSON-RPC reference](/presets/daemon#methods) and [agent runtime](/configuration/agent-runtime#session-model-selections-and-defaults).

## Images and context commands

`turn.submit` accepts an optional `images` array of `{ "mime_type", "data_base64" }` objects. `mime_type` must be exactly `image/png`, `image/jpeg`, or `image/webp`; `data_base64` must be standard padded base64. Paths and URLs are not accepted, and the daemon does not decode or resize images.

The connection's frame limit applies before JSON parsing, so large image submissions may require a larger `frontend.daemon.max_frame_bytes`. With `rcode-context-management`, the runtime validates real formats, rejects animation and malformed payloads atomically, and enforces submitted images' size, count, and pixel limits. Without it, image submissions fail explicitly.

With `rcode-context-management`, `/context` and `/compact` are available through the shared `command.execute`, and the five registered `context_*` keys participate in daemon status reads when their values are measured. Without the extension, those commands are absent and the context keys are unavailable.

## Turn injection

Turn injection adds no `[frontend.daemon]` settings. Clients use the `turn.injection.*` methods and shared `/inject` command documented in the [daemon guide](/presets/daemon#turn-injection), with explicit live-session subscriptions for `turn.injection.updated`, `turn.injection.user_committed`, and `turn.injection.system_committed`.

`turn.injection.updated` carries no content. The two committed events carry ordinary committed root user or system input once after durable append and exclude mandatory background reports; deduplicate by exact target and ID.

Background task reports are not pending injections: they are durable owner-context records, are never affected by `turn.injection.*`, and can deliver without a live execution.
