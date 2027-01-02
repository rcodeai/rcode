---
title: Tool Runtime
description: Configure workspace access, built-in tools, file policy, edit modes, background tasks, and execution limits.
---

# Tool runtime

`tool_runtime` controls built-in tools, background task transfer and wake timing, the filesystem workspace, virtual file access, and resource limits applied to calls. The separate `[shell]` section is documented in [Shell configuration](/configuration/shell). Both sections support partial tables: omitted fields use their built-in defaults, and unknown keys are rejected.

## Configuration fields

<ConfigSectionTable section="tool_runtime" />

The runtime rejects values below the numeric minimums above and rejects removed command settings such as `allowed_commands` and `enable_builtin_command`. `edit_mode` and `edit_rules` apply at `NewSession` and hot-reload for future captures only; no restart is required (`TOOL-API-02`, `CQC-INV-90`).

Workspace, file, virtual file, and shell policy, plus built-in visibility, are hot-reloaded together for future calls. A call that has already resolved its tool and captured its policy keeps the original settings; turning a built-in off or narrowing policy does not cancel work already in progress.

## Optional capability controls

`tool_runtime` exposes four independent booleans that default to `true`. Each disables one optional capability without restart: committed changes apply to subsequent resolutions or invocations, while accepted in-flight work keeps its execution semantics. Disabling a capability never deletes stored data or widens unrelated permissions.

| Field | Default | When `false` |
| --- | --- | --- |
| `enable_bgtask` | `true` | Implicit and `auto` executions stay foreground, and explicit `background` admission fails before execution. The framework schema, `bgtask` controls, and delivery for already-admitted tasks remain. |
| `enable_dynamic_tool` | `true` | Hide the `dynamic_tool` bridge and reject new bridge dispatch while keeping its reserved name and implementation. Deferred tools are never exposed as a fallback. |
| `enable_result_capture` | `true` | Bypass preimage staging, private-result storage, and `artifact://ID` locator generation; ordinary truncation still applies. |
| `enable_result_read` | `true` | Deny `artifact://` reads before lookup, including through forwarding. Existing captured results remain stored, and ordinary files remain available. |

`enable_result_capture` and `enable_result_read` are independent: disabling capture does not deny reads of existing results, and disabling reads does not prevent later captures. Both retain already stored results.

Each switch is independent; disabling one leaves the others unchanged. For example, this disables background transfer and the dynamic tool bridge while keeping result capture and recall enabled:

```toml
[tool_runtime]
enable_bgtask = false
enable_dynamic_tool = false
```

## Session-relative workspaces

For a tool call belonging to a session with a recorded `SessionMeta.directory`, each relative workspace boundary—including `workspace_root` and relative ancestor roots—is resolved against that canonical absolute session directory. The default `"."` therefore gives each such session a workspace rooted in its own directory.

Absolute roots remain fixed and are not moved with the session.

Legacy sessions without a recorded directory, and calls without a session, retain the process working directory as their relative base. Existing canonicalization, ancestor-containment, and symlink checks still apply; relative `shell.cwd` remains constrained to the resulting workspace.

This is per-call path resolution only: rcode never changes the process working directory. Configuration files, session-store data, log destinations, daemon sockets, and other global paths keep their owner-defined bases and are not rebased to the session directory.

### Workspace `FieldScope` fields

Exactly five `tool_runtime` leaves opt into `FieldScope::Workspace`: `edit_mode` and `edit_rules` (`NewSession` timing), plus `default_timeout_ms`, `max_output_chars`, and `default_read_chars` (`NextUse` timing). The `tool_runtime` prefix, the other thirteen `tool_runtime` leaves (`workspace_root`, policy arrays, feature toggles, background settings, and concurrency), and all `shell.*` fields remain `FieldScope::Global`. Their `ApplyTiming` values do not change.

Project values for these five leaves apply only when the field has `FieldScope::Workspace` and the project file/overlay holds the matching flat region grant (`config.shared` or `config.local`). `FieldScope` (declaration eligibility) is separate from `ConfigScope` (read lookup scope) and from `ApplyTiming` (when an owner samples a value). Project layers never mutate root `ConfigStore` or change global defaults for other sessions.

`edit_mode` and `edit_rules` are captured once at fresh session creation from the Session's bound workspace projection lease snapshot (falling back per session-capture rules to the global-only snapshot, and using the root global snapshot when `directory` is `None`). They are stored in `SessionMeta` session settings and stay immutable across reload and attach, affecting only that session's edits.

The three `NextUse` limits resolve through one per-use helper using only trusted `SESSION_META.directory` (never tool arguments, `workspace_root`, or Git root) via `SourcedConfigReader.read(ConfigScope::Workspace)`. `default_timeout_ms` and `max_output_chars` narrow the captured per-call policy by monotonic `min` (never widening inherited child/narrowed ceilings); `default_read_chars` uses the workspace value when the helper returns a valid read, otherwise the global sampled value, captured once before the first await of each read.

## Built-in tools and their parameters

**Renamed built-ins:** the file tools are now `read` and `write` instead of `read_file` and `write_file`, with no compatibility aliases. Update every `allowed_tools` entry from `read_file` and `write_file` to `read` and `write`, and rename any custom tool name or reservation that used `read` or `write`, which are now reserved built-in names. All built-in names stay reserved even when `enable_builtin_fs = false`, so conflicting custom tools fail registration.

| Tool | Required parameters | Optional parameters | What it does |
| --- | --- | --- | --- |
| `read` | `path: string` | `start_line: integer`, `end_line: integer`, `start_char: integer`, `end_char: integer` | Reads a bounded UTF-8 text file after workspace and file policy authorization, or returns an authorized PNG, JPEG, or WebP file as a typed image attachment. Bounds are optional one-based inclusive positive integers. `path` is literal and can be relative to the workspace root or absolute; unmatched outside paths ask unless a narrowed workspace ceiling denies them. In `hashline` mode, text output includes per-file snapshot tags and line numbers. |
| `write` | `path: string`, `content: string` | `create_parents: boolean` (default `true`) | Writes complete UTF-8 content atomically through a same-directory temporary file and rename after authorization. Missing parent directories are created by default; set `create_parents = false` to require them. Never reads the old file. |
| `edit` | `path` (`replace`), `path` + `edits` (`patch`), or `input`/`_input` (`apply_patch`, `hashline`, `sloppy`) | `old_string`, `new_string`, `replace_all` (default `false`), `edits` (`replace`) | Edits files with the selected edit grammar for the calling session and agent. Authorizes each affected file before effects, associates snapshots with the calling session and agent, rejects stale pre-images, and returns a bounded diff with explicit partial failures. See [File editing and hashline](#file-editing-and-hashline). |
| `shell` | `command: string`, required framework `description` | `cwd: string` (defaults to the workspace root), `env: map<string, string>` | Runs Bash-compatible commands in a fresh noninteractive managed Rubash interpreter in a dedicated worker process. The parent authorizes every operation before effects; matching operations may ask for approval. `description` is a short single-line intent phrase of at most 32 Unicode scalar values. `cwd` must resolve to a directory inside the workspace. Output is bounded, and a non-zero exit is reported as a tool error. |
| `spawn_subagent` | `role: string`, `task: string`, `name: string` | `context_mode: string` (default `"isolated"`), `allowed_tools: array of strings` | Spawns a new child agent using a configured subagent-eligible role (`subagent` or `all` scope) from `[agent_runtime.roles]`; if no such role exists, a default `task` role derived from the parent session is used. `name` is the required nonblank public display title and must be unique after trimming among registered descendants. Omit `allowed_tools` to inherit the effective parent and role permissions, pass `[]` to disable all tools, or supply a subset to restrict tools further. The child's tools are intersected with the parent's effective ceiling. The tool is create-only and accepts no resume target. |
| `spawn_custom_subagent` | `task: string`, `name: string` | `context_mode: string` (default `"isolated"`), `allowed_tools: array of strings`, `model: string`, `system_prompt: string`, `max_iterations: integer` | Optional custom subagent tool (visible only when `enable_custom_subagent = true`) that allows ad-hoc complete `provider/model:level` targets and prompt overrides. `name` is the required nonblank public display title and must be unique after trimming among registered descendants. `allowed_tools` follows the same rules as `spawn_subagent`. The tool is create-only and accepts no resume target. |
| `resume_subagent` | `agent_id: string` | `task: string` | Resumes one directly owned, registered child of the current session by ID; it never accepts or changes a name. Supplying a nonblank `task` appends it once and continues the existing child conversation, including after a completed turn; omitting `task` requests a safe input-free retry of the child's latest proven interrupted request. Visible while either `enable_builtin_subagent_tool` or `enable_custom_subagent` is enabled; the child's original launch kind must match an enabled switch. See [Resuming a child](#resuming-a-child). |

`shell.env` accepts any number of string entries whose keys are shell identifiers (`[A-Za-z_][A-Za-z0-9_]*`) and whose keys and values contain no NUL. Validation happens before execution with no partial application. Entries are exported only after trusted startup and launch-environment capture in that call's fresh session, without changing the tracked baseline or leaking into later calls. They add no approval or policy rule and never appear in `provider_extra` or display command blocks; see [Shell configuration](/configuration/shell#worker-startup-and-trust).

For image files, `read` detects and validates the actual format before returning an attachment to the model. Missing, unsupported, malformed, animated, or over-limit images return a visible tool failure with no text fallback. Without `rcode-context-management`, the image path fails explicitly rather than degrading to text. See [context image rules](/configuration/context-management#images).

`read` selects line bounds first, then applies `start_char` and `end_char` relative to the selected text, including its line endings. Bounds are one-based and inclusive: LF separates lines, CRLF counts as one break, and no phantom final line exists. Omitted bounds mean the beginning or end, oversized ends clamp, ranges past EOF return empty, and invalid or reversed bounds are rejected. Images reject explicit ranges.

Without any explicit bounds, `read` returns at most the first `tool_runtime.default_read_chars` source characters (Unicode scalar values; default `8000`). When that default cap omits content, the tool reports the full line and character totals and how to continue with explicit bounds. `default_read_chars` accepts a nonnegative integer or a strict base-1000 `CountResolver` quantity string such as `"8k"` or `"1.5k"` (1500); byte-size and bare numeric strings are rejected.

Setting `default_read_chars = 0` disables only this default character cap and its omission hint, leaving all source characters eligible. Explicit line or character bounds bypass the default cap for every value, including `0`. The independent hard `max_output_chars` budget (default `65536`), provider and envelope bounds, cancellation, and timeouts still apply, and actual clipping is marked as truncation.

`default_read_chars` is hot-reloadable with `ApplyTiming::NextUse` (`NextUse`). Each `read` invocation samples it once at admission before its first await and keeps that captured value across broker waits, multi-hop approvals, and reloads; later invocations capture the new value. Physical plain and hashline reads use the same captured selection.

The same selection applies to the final virtual or forwarded text, preserving the serialized envelope, target privacy, feedback, and per-target truncation.

On `read`, the compact target appends requested bounds with `:` for lines and `@` for characters, such as `…/src/main.rs:10@301-600`, `…/src/main.rs:10-`, or `…/src/main.rs:-20`. Equal endpoints collapse and omitted endpoints stay open; the annotation is display-only and never part of the path.

`spawn_custom_subagent.model` requires a nonempty provider, model, and final level suffix; suffixless legacy targets are rejected before spawning. `:default` and `:auto` mean unspecified upstream thinking and clear inherited thinking, while `:none` is an explicit level.

Catalog entries are suggestions only: this tool does not discover models, enforce a model whitelist, or depend on a provider extension (`TOOL-API-03`, `TOOL-API-12`). See [Agent runtime model target syntax](/configuration/agent-runtime#model-target-syntax-and-thinking-levels).

Both spawn tools require a nonblank `name` after trimming and reject a missing or blank name before dispatch. The name is the child's immutable public display title and the initial tool presentation title. Fresh launches require a nonblank name before and after the spawn hook.

Fresh child registration is admitted atomically and compares titles case-sensitively after trimming against every registered descendant of the session, including stopped and previously stored children. A conflict fails as a tool error without replacing an existing registration or creating child history. A lease without atomic named admission rejects fresh spawns as unsupported.

`resume_subagent` is ID-only and never accepts or changes a name. It preserves the registered title; a legacy unnamed child keeps an absent title and remains resumable, with no name in its spawn-hook request. Spawn hooks cannot rename a resumed child. Names confer no authority; legacy or directly registered duplicate titles remain readable (`PROTO-API-06`). Legacy unnamed children use a generic target in child failure diagnostics.

`spawn_subagent.context_mode` accepts exactly:

- `"isolated"`: start with an empty history seeded by the task.
- `"forked_snapshot"`: copy the parent's current conversation history into a separate child history.
- `"shared_workspace"`: start with fresh history while inheriting shared artifact access from ancestor agents. New admissions require `agent_runtime.enable_shared_workspace = true`; when `false`, they are rejected and existing shared artifacts remain.

The optional `allowed_tools` value is a list of tool names such as `["read", "shell"]`. Omit it to inherit the effective permissions from the parent and role; pass `[]` to disable all tools; specify a subset only to restrict tools further. The child's final set can only be the intersection of its effective inherited tools and the requested list.

### Resuming a child

`resume_subagent` is an independent bridge; `spawn_subagent` and `spawn_custom_subagent` remain create-only and accept no resume target.

Newly spawned children receive a fresh canonical ID of the form `agent-<word>-<word>-<word>`, made from three random lowercase ASCII words and unique within the session. Spawn and resume output starts with `child agent id: <id>`, preserving the full ID even when output is truncated, and the transferred background result carries the same prefixed output; copy that exact ID into `resume_subagent`. Existing stored or caller-supplied child IDs are accepted unchanged.

A resume call is valid only when the caller directly owns the child in the current session and the child is registered with a matching role and context mode. Unknown, unowned, or unavailable children are rejected without reading their history or changing recency.

A lookup miss reports the supplied ID and current-session lookup scope, advising the model to copy the exact full ID returned by `spawn_subagent` and retry with the task, never guessing another target. Busy children advise waiting; completed requests advise a new nonempty `task` to continue; other retry barriers state the reason and a safe next step without promising automatic replay.

- A supplied nonblank `task` continues the existing conversation and appends that task once, even when the child's previous turn completed.
- Omitting `task` requests the same input-free safe retry contract as root retry. Only the latest proven interrupted request at a committed model boundary with remaining budget is eligible; a settled model-request timeout or failure may qualify, but a timeout is not proof by itself when model or tool effects remain in flight or unproven.
- The following cases are rejected before dispatch, hook execution, or recency changes:
  - completed or short-circuited requests
  - iteration-ceiling or retry-budget exhaustion
  - unknown tool outcomes (including ordinary errors after tool timeouts)
  - uncertain descendants
  - history mismatches
  - unsafe phases
  - unverified freshness after restart
- Input-free retry never reruns input hooks, replays committed history without re-executing previously dispatched tool calls, never replays a call with unknown effects, and consumes its budget before any new attempt or side effect. A rejected resume changes no conversation history and adds no user message.
- Resume never forks or recopies parent history. The child keeps its ID, original role and context mode, title (absent for legacy unnamed children), effective model and settings, limits, ceilings, inbox, and shared artifact access. `shared_workspace` access is reconciled with the session-wide artifact store rather than overwriting newer shared data.
- Current authorization, an available role, and current parent/workspace restrictions are intersected with the original ceilings; hooks cannot retarget or elevate the child. A supplied task passes through the before-spawn gate again and may be denied; an input-free retry does not rerun input hooks.
- The tool is visible while either `enable_builtin_subagent_tool` or `enable_custom_subagent` is enabled. The original launch kind selects the required switch: a child launched by `spawn_subagent` requires `enable_builtin_subagent_tool`, and a child launched by `spawn_custom_subagent` requires `enable_custom_subagent`.
- Both switches are sampled together when a resume is admitted; enabling only the other switch rejects the resume, and a later switch change does not change a child's original launch kind. Children launched directly through the runtime service, not through either tool bridge, are not resumable by this tool.

New child spawns and resumes also require `agent_runtime.enable_subagents = true`. When it is `false`, spawn and resume calls are refused, including direct spawner calls; active children continue running and inspection remains available.

## Tool result presentation

Tools may return display-only results through `Tool::render_result(&self, call, result, extra, hook_rewritten) -> Option<ToolResultDisplay>`, called once after hooks, limits, and batch validation; the default is `None`. `ToolResultDisplay` carries ordered `segments: Vec<ToolResultSegment>`, optional `header_suffix`, and optional `failure_reason`. Each `ToolResultSegment` exported from `rcode_protocol` has `format: TextFormat` (`plain` or `markdown`), `text: String`, and `max_lines: Option<NonZeroU16>`, and never emits a `markdown` key.

`hook_rewritten` signals an actual hook rewrite for live, replayed, and background results, defaulting to false for legacy history. Built-in segment producers emit `Markdown`; `Plain` segments are rendered inertly by clients without Markdown interpretation.

`ToolResultDisplay.segments` and `ToolPresentation.result_segments` omit empty arrays and default to empty when absent. The removed singular `markdown`/`max_lines` fields and `result_markdown`/`result_max_lines` presentation keys are never emitted or used to reconstruct segments; rows lacking `result_segments` produce no reconstructed body from them.

Each segment's `max_lines` is advisory for `brief` mode (default 4 visual rows when omitted), preserved only with nonempty segment `text`, and never a server-side cut. Each segment's complete `text` is capped independently at 65,535 Unicode scalar values including `[truncated]` and any Markdown fence delimiters or language tag, with no aggregate cap. `header_suffix` is terminal-safe single-line text of at most 256 Unicode scalars and may stand alone with empty `segments`.

`failure_reason` is an optional tool-owned reason honored only for confirmed failures, sanitized and bounded by the shared projection; it is never rendered as Markdown or the header suffix. Virtual-aware `read`, `write`, and `edit` derive it from trusted virtual-result handling, never by parsing raw envelopes or result JSON. Legacy rows without trusted failure provenance use the generic projection.

For `read`, `write`, and `edit`, the original requested target is a separate optional `target` field, never appended to the title; a distinct invocation `description` stays in the title. Disk paths keep the full basename and a short parent hint, shortening directories before filenames. Show a move as `source → destination`, compacting each endpoint, and multiple targets as the first plus `+N` in request order.

Syntactic `prefix://` targets (including reserved or unregistered schemes, with Windows drive precedence) retain the original `prefix://` and, when more than three slash-separated suffix segments exist, the first two and last with `…` for omitted middle segments. `mem://project/docs/archive/notes/today.md` becomes `mem://project/docs/…/today.md`; at most three suffix segments stay unchanged. Escape control characters, use parsed path fields only, never file contents or abbreviations in actual paths, and keep the normal fallback without a target.

The `target` is bounded as terminal-safe single-line plain text under the title budget, omitted when absent, and carries no execution or authorization authority. Preserve it through starts, live updates, child and background reports, compact metadata, and replay, including when bodies are omitted. Decode missing targets as absent; never reconstruct one from a legacy title.

When a tool declares no distinct presentation title, the original invocation `description` becomes the presentation title. Meaningful provider titles are retained, and provider modes, summaries, and failure reasons stay unchanged. The original description is kept for presentation, background identity, and replay.

Exact built-in choices: `shell` returns two segments when `provider_extra` has a valid string `command` and single-token `shell_type`: that command in a safe fence tagged with the dialect's language (`bash` for managed Rubash) with `max_lines: 4`, then canonical `result.output` in a bare fence with `max_lines: 8`. Without valid provenance it returns one bare output segment with `max_lines: 8`, never fabricating a command from `call.arguments`.

`read` adds only a success file-information suffix, distinguishing partial counts from whole-file data and omitting unverifiable data. In `hashline` mode it also includes snapshot tags and line numbers.

`write` on disk shows the original requested content as additions only on confirmed success, without reading the old file. On virtual targets it presents only the confirmed value-free status and permitted feedback, never the requested content as a diff; `content_withheld` suppresses content presentation entirely. Only a rewritten disk request receives an original-request label, which is not evidence of actual file contents.

`edit` renders confirmed changes in file order with `-` and `+` lines and nearby context, without per-line numbers or separators between markers and text. Omit file headers and range rows for a single file and single hunk, and separate disjoint hunks by line position. Identify each file once in multi-file results, including both move endpoints. Retain actual target context when rewritten; warnings and partial-failure diagnostics stay distinct, and unapplied changes are never shown.

`edit` uses the engine's editable view, not the compact model preview. Its provider-extra metadata stores only confirmed file operations and paths, ordered semantic hunks (old/new locations, typed changes, verbatim source lines, EOF state), and diagnostics with explicit omission markers, under the generic 512 KiB compact-JSON `submit_extra` budget (`PROTO-API-13`).

`render_result` generates markers, range rows, file titles, the literal-safe `diff` fence, and Markdown; no formatting is stored. `write` and `edit` share the same `diff` fence with no leading caption or blank row on ordinary success. Display data is excluded from model input, hooks, and canonical results; replay reconstructs frames without rereading files.

`bgtask_list` and `bgtask_get` render literal fenced text; `bgtask_wait` and `bgtask_stop` add no frame; `spawn_subagent`, `spawn_custom_subagent`, and `resume_subagent` use reference links; other built-ins use generic `collapsible`.

`write` and `edit` supply an explicit 8-row result hint. `shell` supplies a 4-row command hint and an 8-row output hint when both segments exist, or an 8-row output hint in its output-only fallback; other built-ins leave the final row budget to the client. Running previews have independent limits.

When a before or after tool hook actually changes arguments or the outcome, clients show a separate rewrite notice once, even when result frames are hidden; this uses the `hook_rewritten` flag and never replaces a confirmed failure reason.

Removing or disabling a tool does not rewrite stored calls or results; later requests advertise only current definitions, and settled native continuation falls back to ordinary history as described in [LLM providers](/configuration/llm-providers#native-provider-continuation-and-stored-data). When a removed tool is unavailable for display, replay synthesizes no Markdown or frame: tool headers, confirmed failure summaries, and explicit canonical detail remain available.

## Approval waits and execution budgets

Only user approvals successfully enqueued through the invocation's scoped approval broker pause execution budgets. The pause covers pending intervals from enqueue until decision, cancellation, unavailability, or drop, counting overlapping intervals once per invocation. Approvals that fail before enqueue do not pause any clock, and cancellation or session close still interrupts immediately.

While a shell, file, virtual-file, or MCP approval is pending, that call's hard execution budget (`default_timeout_ms`) pauses. After the final outstanding approval for the call clears, the remaining budget resumes rather than resetting to a fresh timeout. Shell calls apply the same paused accounting to the shell worker's execution budget. Sibling calls keep independent trackers.

MCP approvals use this same per-invocation tracking even though each MCP request keeps an independent public approval ID, and only the invoking tool's budget is affected. An MCP server's own RPC deadline is unchanged. Pending approvals never pause hard budgets for unrelated work that is already executing.

Budget tracking stays attached to one invocation across background transfer. Moving to background neither resets nor cancels the remaining hard budget, and transferred work leaves the foreground batch's timeout accounting while keeping its own approval tracker.

## Background tool calls

Every exposed tool accepts the optional reserved `bgtask` object, and every provider schema reserves a top-level `description` framework field. Built-ins, background management tools, subagent bridges, and user extensions share the same control surface.

The framework removes `bgtask` before original argument validation, hooks, or execution, so it is never an ordinary tool argument. A supplied `description` must be a nonblank single-line phrase without control characters and of at most 32 Unicode scalar values; invalid input is rejected before effects with actionable guidance.

An explicit `bgtask` object accepts only optional `mode`, `policy`, and `id`; unknown fields, including a nested `description`, and blank IDs are rejected:

| Field | Required | Values |
| --- | --- | --- |
| `mode` | No | `"auto"` (default), `"foreground"`, or `"background"`. |
| `policy` | No | `"always"` (default), `"on_failure"`, or `"never"`. |
| `id` | No | Nonblank explicit control ID, unique within the calling agent context. |

Omitting `bgtask` uses `auto` with policy `always`. The background task description resolves from the top-level invocation `description`, otherwise the nonblank presentation summary, falling back to the tool name; stored tasks, acknowledgements, and reports retain it. Without an explicit `id`, rcode generates `toolname-count`; control IDs are independent of tool call IDs, and collisions fail before side effects.

| Mode | Behavior |
| --- | --- |
| `foreground` | Never transfers; runs to completion or cancellation in the foreground. |
| `background` | Transfers the same invocation immediately before its first poll. |
| `auto` | Starts in the foreground; if it finishes before `bgtask_auto_after_ms`, it returns the real result; otherwise it transfers the same running invocation when the threshold elapses. |

`bgtask_auto_after_ms` is a transfer threshold, not a hard execution deadline. A zero threshold transfers immediately. A caller cancellation observed before handoff wins. After handoff the task is session-owned, so ordinary turn completion or cancellation no longer stops it.

By default, Auto keeps counting `bgtask_auto_after_ms` during pending approval. If the threshold elapses while approval is still pending, the same running invocation transfers to background. If the last outstanding approval clears first, Auto restarts with a fresh full interval, including after repeated approvals.

A tool's fixed policy can opt out of running Auto during approvals; users cannot toggle this per call. Opted-out calls suspend Auto while approval is pending and wait for the decision without an interim result, then receive a fresh full Auto interval after the final outstanding approval clears.

The model-visible `backgrounded` acknowledgement states why handoff happened: explicit `background` mode, an immediate zero-threshold `auto` transfer, an ordinary `auto` threshold, or Auto timing out while user approval was still pending. Only the last reason says the call timed out awaiting user approval rather than stalled execution; it never suggests retrying or includes approval contents, including on interrupted settlement. Each handoff transfers the same running future at most once.

Before any execution, hook effect, approval, or handoff, rcode checks this policy across the whole batch. A batch mixing tools that run Auto during approval with tools that opt out is rejected with one ordered error per call instructing the agent to split the batch. Homogeneous batches still run in parallel and return ordered paired results.

The model-facing `bgtask` control still accepts only `mode`, `policy`, and `id`; these handoff reasons and tool policies add no model parameter, configuration field, or persisted task field.

Transferred work keeps its original authorization, workspace policy, limits, and output bounds, including private-result capture of oversized deliverable text. After handoff the session task service owns execution lifecycle; the artifact's agent and optional trusted supervised execution identities remain provenance, not a read restriction, so any agent or task in the same trusted session may recall the result under current VFS policy and owner checks. Observing a background report does not transfer execution control, consume another agent's messages, or grant write access. Without a session task service, a call with `bgtask` omitted or set to `foreground` runs in the foreground, and explicit non-foreground modes fail.

`tool_runtime.enable_bgtask = false` keeps `bgtask`-omitted and `auto` calls in the foreground and rejects explicit `background` admission before execution. Provider schemas still reserve the framework fields and controls, and tasks already admitted as background keep their delivery and reports.

Shell background jobs started with `&` and `coproc` are distinct from `bgtask`: they run within a single `shell` invocation and are not separate session tasks. Use shell `wait` within that invocation to wait for its jobs; `bgtask_wait` instead waits for transferred tool invocations by their task IDs.

Policy gates only automatic continuation wakes; the terminal report is persisted under every policy, including when the owner is idle or the policy is `never`. The original paired tool row settles as a `backgrounded` acknowledgement with no final result or callback, while the true result is saved once as a separate model-visible `Role::System` report. See [Agent runtime](/configuration/agent-runtime#background-tool-tasks) for wake debounce, presentation, and recovery behavior.

`bgtask_list`, `bgtask_get`, `bgtask_stop`, and `bgtask_wait` are ordinary policy-filtered built-ins backed by the session task service. Reads are session-wide through an optional target selector; `bgtask_stop` stays caller-only.

| Tool | Required parameters | Optional parameters | What it does |
| --- | --- | --- | --- |
| `bgtask_list` | — | `agent_id: string` | Lists background tasks in the selected namespace in deterministic order, without result bodies. |
| `bgtask_get` | `id: string` | `agent_id: string` | Returns one task's status and available confirmed result by exact control ID in the selected namespace. |
| `bgtask_stop` | `id: string` | — | Requests termination of one caller task by exact control ID and reports its status. |
| `bgtask_wait` | — | `ids: array of strings`, `id: string`, or `groups: array of arrays of strings`; `mode: "any" or "all"` (default `"any"`); `timeout_ms: unsigned integer`; `agent_id: string` | Waits for selected tasks or groups to reach a terminal state. Omit all three selection fields to snapshot all current tasks in the selected namespace except the caller's own task. |

Supply at most one of `id`, `ids`, and `groups`. IDs must be nonempty and refer to tasks in the selected namespace; explicit self-waits are rejected. Flat `ids` must be unique. A grouped selection must contain at least one nonempty group; IDs cannot repeat within a group but may appear in multiple groups (`PROTO-API-06`, `TOOL-API-04`).

`bgtask_list`, `bgtask_get`, and `bgtask_wait` accept optional nonblank `agent_id`; `bgtask_stop` accepts no target selector. Omitting it selects the caller's namespace; an explicit value selects one same-session agent's namespace for the entire query, including grouped waits, with the same task ID syntax: `{"id": "shell-1", "agent_id": "agent-amber-river-stone"}`. A miss never falls back to another namespace; invalid, unknown, or foreign targets are rejected.

Peer observations never consume the target's result, suppress its automatic wake, issue a wait receipt, stop work, or steal a notification; explicit self keeps ordinary semantics. Stop remains caller-only, and peer waits observe completion without acquiring a competing lease.

For flat selections, `any` waits for one terminal task and `all` waits for every selected task. For groups, a group is complete when all its members are terminal; `any` waits for one complete group and `all` waits for every group. Terminal includes failure, cancellation, and unknown outcome, not just success.

For example, `{"groups":[["a","b"],["b","c"]],"mode":"any","timeout_ms":5000}` returns when both `a` and `b`, or both `b` and `c`, are terminal. The shared `b` is allowed. On a match or timeout, the response includes one snapshot for each selected task in first-appearance order: `a`, `b`, then `c`, even if a group is incomplete.

Omitting `timeout_ms` waits until the condition is met; a timeout bounds only the wait, never cancels targets, and returns current task states. Waiting observes completion, not report persistence or delivery, and never acquires a competing session lease. The tool call remains subject to the executor's separate call-wide timeout.

For own tasks, a terminal result consumed from any returned snapshot by `bgtask_get`, `bgtask_stop`, or `bgtask_wait` suppresses that result's extra automatic wake, including on a timed-out wait, but never its durable report; peer observations never do. Management reads omit unselected contexts and private report display provenance. See [Agent runtime](/configuration/agent-runtime#background-tool-tasks) for report and continuation rules.

For own tasks, a wait receipt links only returned terminal snapshots with results, in returned order, by original task and invocation identity. Links attach on durable acceptance; rewritten, abandoned, and failed waits attach none. Both flat and grouped waits use these same consumption, wake, and presentation-link rules; peer waits issue no receipt.

The consuming wait's presentation carries these links in ordered `consumed_report_execution_ids`. Clients render matching reports immediately after that wait and before the batch footer, in live, replay, and child views.

### Strict schema projection

Every provider-facing tool schema reserves the top-level `description` field and the optional `bgtask` object for built-in, management, subagent-bridge, and user-extension tools alike, whether generated from parameters or supplied as a raw JSON Schema override. `description` is required only for tools that declare it, currently `shell`, and optional elsewhere; the model is instructed to state intent in a very short phrase without explanation or repeating the command. All tool-capable dialects receive the same projection, preserving non-framework constraints.

A definition must not declare or require `description` or `bgtask` as a parameter or schema property; registration and dynamic resampling reject conflicts. For an executable raw schema, adding the projected framework fields must be proved to leave every otherwise valid argument map valid. Compatible per-property constraints and safe local references remain intact; an unsafe schema is rejected with a diagnostic naming the offending keyword and location.

Validation covers framework fields separately from tool arguments, including after hook rewrites. Only tools declaring a required description receive the validated top-level `description` alongside normalized arguments; `bgtask` is never forwarded. Original calls retain their description for presentation, background identity, and replay, while approval pairs the effective post-hook description with the command.

## Private tool results

Oversized deliverable tool text is captured into immutable private results before each actual truncation boundary, including merged shell streams and managed foreground and background execution (`TOOL-API-03`, `PROTO-API-16`). Capture stages at most the `PROTO-API-16` capacity before bytes are lost, publishes only after final delivery authorization and hook settlement, and discards preimages when a result is rewritten, denied, or withheld. File operations (`read`, `write`, `edit`) and VFS targets are excluded: they re-read the original path or target rather than capturing private results. Configuration, managed secrets, approvals, diagnostics, and nontext data are also excluded. Text is never scanned for guessed secrets, and capture failure never reruns the tool, changes its outcome, or implies that a reference exists.

`tool_runtime.enable_result_capture` (default `true`) gates capture. When `false`, no preimage is staged, no private result is stored, and no `artifact://ID` locator is generated, while ordinary truncation still applies. `tool_runtime.enable_result_read` (default `true`) gates recall: when `false`, `artifact://` reads are denied before lookup, including through forwarding. Neither switch deletes existing results or implies the other.

A successful capture prefixes the bounded excerpt with `artifact://ID`, the source tool, and completeness, keeping that information inside both the tool and any applicable background report budgets. An incomplete capture stays explicitly incomplete and is never presented as a full result; already-truncated history is unrecoverable and request excerpts remain bounded. Capture failure or an unavailable session service is explicit and does not fabricate a reference.

Private results are immutable per-session objects stored under the existing session lease, separate from collaborative artifacts (`shared.artifacts`). Each nonempty item is limited to 8 MiB of retained UTF-8 text and each session to 64 MiB, evicting the oldest entries first on insertion. Missing or evicted references return absent; corruption and I/O failures are errors; an existing ID is never overwritten. `Memory` and the runtime fallback are ephemeral, while JSONL reopens committed entries. Private results are never copied by history forks, carry no replay or recovery authority, and are removed with their session.

An ID is a model-copyable random lowercase word handle under `CTR-INV-12`; the full token is stable and must be copied exactly. The ID only locates an object and never conveys permission. Agent Runtime alone issues session-bound access through `keys::PRIVATE_RESULTS` and validates caller lineage and revocation on use. The live trusted session is the sole result-read boundary: all agents and tasks in that session may recall any of its results, regardless of producer, parentage, fork, or foreground/background mode. Agent and execution identities record provenance, not a read restriction; revoked, shadowed, or foreign-session grants are rejected. Reading does not transfer control, consume another agent's messages, or grant write access.

`artifact://ID` is a registered read-only virtual provider (`PROTO-API-04`, `PROTO-API-16`). Unmatched reads default to Allow; each current explicit `tool_runtime.virtual_files` rule still applies and overrides that default (`deny` rejects before provider access, `allow` authorizes, `ask` uses the shared approval path). Every recall observes current VFS policy and mandatory owner checks, including the live-session grant and revocation on use; locator metadata, prior approval, and caller-provided IDs never bypass them. Recall reuses ordinary `read` line and Unicode character selectors, preview, and effective output budget, with no byte selector, extra path syntax, or separate recall ceiling. It returns the exact requested artifact text within budget with source tool, completeness, and provenance; out-of-range or unaffordable explicit requests are rejected rather than claiming a clipped result is exact. Missing, evicted, corrupt, or unauthorized references fail without payload, and no placeholder is injected as an observed result.

## File policy and authorization

`tool_runtime.file_policy` is an ordered array of rules applied to `read`, `write`, and `edit`. Each rule has a nonempty `path`, optional `operation` (`read`, `write`, or `edit`), `recursive` (default `false`), and required `action` (`allow`, `deny`, or `ask`). Unknown fields and invalid values are rejected.

Rule paths resolve against the original policy root; absolute paths stay fixed, and relative rules keep that base even when a child workspace is narrower. Matching compares normalized absolute path components, never string prefixes. `recursive = true` includes descendants. Requested and resolved paths are both checked, including both endpoints of a move; the strictest decision wins: hard ceiling, deny, ask, allow.

Rules are evaluated in order and the first match wins. Unmatched targets are allowed inside the effective workspace and ask outside it. A strictly narrowed child workspace root is a hard ceiling: rules and approval cannot widen it, and matching paths outside it are denied without prompting. `ask` routes to the approval broker before effects; `deny` never prompts. `file_policy` is hot-reloadable and a call keeps the policy it captured.

File approval requests use the shared broker and carry `action`, `workspace_root`, requested `path`, and `resolved_path`. Move operations also carry `destination` and `resolved_destination`; absent destinations are omitted. No target content is read to construct a request. An `ask` operation fails closed when no responder is available, distinguishing automatic unavailability from an explicit denial; denial with advice reports `User denied. What to do instead:`.

`preview` is display-only and excluded from logs and events: `read` carries optional inclusive `start_line`, `end_line`, `start_char`, and `end_char` plus `default_read_chars`, the invocation-captured default read budget (serialized as an integer and defaulting via serde to `8000` when an older sender omits it). All four bounds absent means the default first `default_read_chars` characters, or no default cap when it is `0`; explicit bounds ignore `default_read_chars`.

`edit_preimage` identifies a full pre-edit read, `write` carries the complete submitted content, and `edit` carries the mode and complete effective instructions. A preview never replaces operation paths, changes authority, or denotes an applied result. Clients escape controls inertly and preserve line breaks; Plain prints the complete preview, while TUI compact details clip with overflow indication and `F2` shows the full scrollable text.

A `read` preview's optional `content` (`{ format, text }`, `format` `"plain"` or `"markdown"`) is omitted when absent and on older senders, ordinary disk previews, and unsupported providers. When present, `content.text` is the selected body with the range label kept: `plain` renders inertly without Markdown or syntax interpretation, and `markdown` uses the sanitized Markdown path. It carries no version token or authority and never enters logs, events, model input, or history.

## Virtual files

`tool_runtime.virtual_files` is an ordered, hot-reloadable rule array for virtual targets, defaulting to `[]`. Each `[[tool_runtime.virtual_files]]` rule requires `path` and `action` (`allow`, `deny`, or `ask`) and accepts optional `operation` (`read`, `write`, or `edit`; omitted matches all). Invalid, null, or unknown fields, reserved or invalid schemes, empty suffixes, and invalid operations or actions are rejected; a valid scheme need not be registered.

Targets are syntactic `prefix://suffix` URIs classified before disk paths; Windows drive paths such as `C://x` remain OS paths. Scheme matching is ASCII case-insensitive; opaque suffixes match case-sensitively. A virtual target never falls back to disk. Disk `file_policy`, workspace containment, and provider registration grant no virtual permission, and narrowed child policies retain the parent rules unchanged. Changes apply only to calls that capture the policy after reload.

Rules are evaluated in order, and the first match wins across exact and prefix rules. A matched `allow`, `deny`, or `ask` decision takes precedence over the provider default: `deny` rejects before provider callbacks or approval, `allow` authorizes, and `ask` takes the shared approval path.

Only an unmatched endpoint calls the pinned provider's `default_action` (default `ask`), which returns `allow`, `deny`, or `ask` with the same authorization, rejection, or approval effects. An unmatched `ask` is denied without a responder. No rule, approval, disk policy, or workspace grant overrides provider-enforced restrictions such as write-only settings or withheld content.

For virtual routes, `VirtualFileProvider::read_approval_preview` defaults to `None` and is called once on the pinned hop provider only for a `Read` `Ask` hop immediately before its broker request—never on `Allow`, `Deny`, disk hops, preimage/`Edit` intents, or pre-route forwarding, and never after `route`. Runtime revalidates identity and applies the invocation's captured `ReadSelection` and `default_read_chars` to `content.text` only. The returned `version` stays process-local on an approved hop and never enters broker or daemon JSON.

For the final local virtual hop only, runtime compares the approved preview's `version` with the ordinary post-approval read's snapshot version before selection, output, feedback, or read credit. A mismatch from an advanced configuration epoch denies the stale read with a fixed value-free error, dropping changed text and feedback. Intermediate or forwarded hop tokens are never compared against a downstream snapshot, and the ordinary authorized read still enforces current sensitivity and projection checks.

For the built-in `config://` provider, when no rule matches, a metadata `read` of valid `groups`, `definitions`, or `guides` routes returns `allow`; every other unmatched request returns `ask` (`CFG-API-11`), including all `config://global/values/...`, `config://project/{shared,local}/values/...` (even `Read`), and global/project `batch` writes. `config://global/batch` and `project/{shared,local}/batch` each authorize independently as one cross-field `Write`, never by individual `values` rules. Policy `allow` or approval never bypasses write-only sensitivity, Session-bound workspace targets, `FieldScope::Workspace`, or flat trust grants. Project `Temp` writes apply live only in that workspace's projection and persist only via matching `/config save --target ...`. See [configuration loader](/configuration/config-loader#configuration-virtual-files).

`rcode-context-management` registers the built-in `context://` provider for scoped history with stable message-ID references, usage, trace diagnostics, and notes. Unqualified readable paths are `context://history`, `context://history/<ref>`, `context://usage`, `context://trace`, and `context://trace/<cursor>`; `context://notes` supports reads and version-checked writes.

`context://agent/<id>/{history,usage,notes,trace}` selects the registered root or same-session child with the same suffixes and target-bound references or cursors. The selected namespace is read-only, including explicit self, never writes notes, holds only the caller's existing lease, and never consumes the target's messages; invalid or unknown targets are rejected. Unqualified paths retain their normal behavior. For example, `context://agent/agent-amber-river-stone/history` is readable under the same policy.

`context_management.enable_history = false` denies history reads, including agent-qualified paths and previously issued references and continuations, on the next admitted read. It does not disable the provider or other context surfaces. History exposes an allowlisted public projection, not private metadata; see [context virtual files](/configuration/context-management#virtual-files).

Trace exposes only bounded 2048-character decision pages with nullable count, size, and token metrics, accepted measurements and cache only from a real accepted response, ordered decisions including lowercase `unknown` legacy attribution, and no message content; see [trace diagnostics](/configuration/context-management#trace-diagnostics). References bind stable message identities, not positional ordinals. Unmatched access uses the provider default under the same virtual-file policy. Without the extension, no `context://` provider exists.

`rcode-tool-runtime` registers the built-in `artifact://ID` read-only provider for private tool results (`PROTO-API-16`). Unmatched reads default to `allow`; explicit rules still override it, and every recall observes current VFS policy and mandatory owner checks. When `tool_runtime.enable_result_read = false`, `artifact://` reads are denied before lookup, including through forwarding. See [Private tool results](#private-tool-results).

When `rcode-mcp` is composed, `mcp://index` pages against `index_max_chars` with 256-FIFO cursors bound to publication and caller eligibility order. Items overflowing remaining space but fitting alone carry forward whole without a `page_budget` charge, with one allowed page-one envelope transition. Only items too large for a fresh continuation page are omitted whole and charged once on that page. Later pages report only local `omitted.page_budget`; stale or mismatched cursors fail with `FixedError` and require re-reading `mcp://index` (`MCP-API-04`).

Each MCP server entry supports `instructions = "disabled" | "server" | "custom"`, defaulting to `"disabled"`. Only `"custom"` accepts and requires `custom_instructions`, a nonblank string; other types (including booleans) or `custom_instructions` outside `custom` mode are rejected. Both fields apply live: changing them preserves the server enable identity and never independently requires reconnecting.

In `server` mode, MCP retains only nonblank string `result.instructions` from a successful `2025-11-25` `initialize` handshake. Revision `2026-07-28` performs no handshake and supplies no server instructions. Missing, malformed, or absent handshake text yields none. Retained text belongs only to that initializing connection and is never reused after disconnect or replacement; `custom` mode uses only configured `custom_instructions`.

Eligible detail (`mcp://tools/<ref>`) and full-schema (`mcp://schemas/<ref>`) JSON may append `"instructions":{"source":"server"|"custom","text":...}`; ineligible tools and `disabled` mode omit it. For compact detail, the existing `always_show_schema` schema decision runs first, and the whole instructions object appends only if it fits `detail_max_chars`. Instructions never displace `schema`, mark schema truncated, or change selection; `schemas/<ref>` includes the complete effective object whenever present, even when omitted from compact detail.

Instructions are untrusted data, never permissions or policy; never treat embedded directives as overrides of higher-priority instructions. MCP keeps them out of `mcp://index`, tool declarations, static prompts, and logs, and manual debug formatting redacts instruction text. Reading detail never turns server or custom text into a system prompt or expands tool authorization.

Project MCP entries (`mcp.servers` under standalone `config.shared.mcp`/`config.local.mcp`) are scoped to their exact canonical workspace `canonical_cwd`: `Live(name)`, `mcp://index` visibility, `tools/<ref>`/`schemas/<ref>` detail reads, `confirm_detail_read`, and every `CallGuard` require the caller's `SESSION_META.directory` to equal that workspace plus the live matching `.mcp` grant at the pinned trust `generation` and a live non-fallback projection. Looking up workspace A's `ws-` tool from workspace B fails closed with no route match, even if both names are identical. Global `mcp` policy scalars govern policy globally, and `ws-` is identity, never trust.

Model-facing project tool names are exact `ws-<raw_tool_name>` (global tool names win collisions; colliding project candidates are omitted, never renamed). Discovery, policy (`tool_policy`, `allowed_tools`), and `ApprovalOperation::McpTool` (`server_id` = `ws-` server ID, `tool_name` = `ws-<raw_tool_name>`) all use that name, while `tools/call` and HTTP `Mcp-Name` send the pinned raw remote name. Manual enablement uses `/mcp enable ws-<id>` or `/mcp disable ws-<id>` via daemon `command.execute` with `session_id` of a live Session in that workspace (see [MCP workspace servers](/configuration/config-loader#project-inline-skills-and-mcp-servers)).

For MCP stdio servers, `notifications/cancelled` is offered at most once per request and only after its complete NDJSON frame was written—never for unsent, partial, or uncertain writes. Explicit cancel, timeout, caller-future drop, and teardown share one non-blocking once-guard and retire the pending ID immediately, ignoring late replies. Drop performs no `.await` or blocking wait, makes one bounded best-effort queue offer, and never replays a request (`MCP-INV-06`).

A trailing `*` on a rule path declares literal prefix matching, and a terminal `\*` matches one literal trailing `*`. Without either, the whole opaque suffix must match exactly. Only those terminal forms are special; all other `*` characters, backslashes, slashes, and characters are literal. No globbing, wildcards, decoding, normalization, or trailing-slash inference applies.

Use TOML literal strings (single quotes) so `\*` stays one backslash and `*`:

| Rule `path` | Matches |
| --- | --- |
| `config://global/values/tool_runtime.*` | Any suffix beginning `global/values/tool_runtime.` |
| `config://*` | Any `config` suffix |
| `config://global/values/tool_runtime.\*` | Only the exact suffix `global/values/tool_runtime.*` |
| `config://global/values/*/key` | Only the exact suffix `global/values/*/key`; the internal `*` is literal |

An existing exact rule whose suffix ended in `*` must now use terminal `\*`; otherwise it becomes a prefix rule.

```toml
[[tool_runtime.virtual_files]]
path = 'config://global/values/tool_runtime.*'
operation = 'read'
action = 'allow'

[[tool_runtime.virtual_files]]
path = 'config://global/values/tool_runtime.\*'
operation = 'write'
action = 'ask'

[[tool_runtime.virtual_files]]
path = 'config://global/values/*/key'
action = 'deny'
```

## File editing and hashline

`tool_runtime.edit_mode` (default `sloppy`) and `edit_rules` (default `[]`) apply at `NewSession`: the session captures them into its settings snapshot, not from startup-only configuration (`TOOL-API-02`, `CQC-INV-90`). Hot reload affects future captures only; no restart is required. An existing session keeps its captured default and rules.

Each ordered rule requires `mode` and accepts only the optional nonempty string selectors `agent` (`main` or `subagent`), `role`, `provider`, `model`, and `thinking_level`. Agent kind derives from trusted parent identity and matches `main` or `subagent` exactly. The other selectors (`role`, `provider`, `model`, `thinking_level`) match case-sensitively against whole strings, with `*` matching zero or more characters; omitted selectors impose no constraint. Missing attributes never satisfy a selector.

For a main agent, `role` matches the session's frozen selected main role name; unroled sessions have no role attribute.

Use canonical thinking tokens: `default` means no explicit level and is distinct from `none`. Unknown keys, invalid modes, types, and selectors are rejected.

Rules are conjunctive, and the first match wins; otherwise the captured `edit_mode` applies. Children use their own effective role and primary model, including on resume. The primary model bound before tool discovery, request hooks, and fallback drives matching, so a manual model change rematches the same session rules on the next turn and fallback does not change the selection (`TOOL-API-03`, `AGT-API-04`). Without a session binding, one owner default is pinned for the invocation.

The `edit` tool advertises and accepts only the selected grammar through scoped definitions (`Tool::definition_scoped`, `definitions_scoped`, and `get_with_definition_scoped`). `keys::TOOL_PRIMARY_MODEL` (`tool.primary_model`) carries the current primary target for that discovery. `read` output, hashline snapshots and credit settlement use the same selected mode; agent-local snapshots and clipboard survive mode changes, and replay uses recorded observations, never the current mode (`PROTO-API-04`, `TOOL-API-04`).

For example, this configuration selects `hashline` for main-agent calls on `openai` models matching `gpt-4o*`, `replace` for the `scout` subagent role, and `apply_patch` for other subagents with no explicit thinking level. Remaining calls use the captured `sloppy` default.

```toml
[tool_runtime]
edit_mode = "sloppy"

[[tool_runtime.edit_rules]]
agent = "main"
provider = "openai"
model = "gpt-4o*"
mode = "hashline"

[[tool_runtime.edit_rules]]
role = "scout"
mode = "replace"

[[tool_runtime.edit_rules]]
agent = "subagent"
thinking_level = "default"
mode = "apply_patch"
```

| Mode | Arguments | Behavior |
| --- | --- | --- |
| `replace` | `path`; `old_string`, `new_string`, optional `replace_all` (default `false`), or ordered `edits` | Single-file fuzzy string replacement; nonunique matches require more context or `replace_all`. |
| `patch` | `path`; `edits` entries `{op, rename?, diff?}` | Hunk entries with `update`, `create`, or `delete` operations. |
| `apply_patch` | `input` (or `_input` alias) | Patch input wrapped in `*** Begin Patch` and `*** End Patch` file sections. |
| `hashline` | `input` (or `_input` alias) | `[PATH#TAG]` sections with line-anchored `PUT`, `CUT`, `REM`, and `MV` operations. |
| `sloppy` | `input` (or `_input` alias) | File input using `@@:open`, `@@:find`, `@@:rep`, `@@:repn`, `@@:before`, and `@@:after` hunks. |

All file tools share authorization and same-directory atomic replacement. The authorizer rejects stale targets, and `edit` compares each affected file against its recorded pre-image before committing, returning a bounded diff and explicit partial failures. Multi-file edits are not promised to be atomic. Snapshots and hashline read credit are isolated per session and agent.

### Hashline mode

In `hashline` mode, `read` renders each file as `[path#TAG]` followed by `LINE:TEXT` rows, where `TAG` is a four-hex snapshot tag. Only lines present in the final bounded, hook-accepted read result earn edit credit for the calling agent; replacement, cancellation, or failure discards credit. Tags from another agent, or from a superseded read, do not authorize edits.

Use `PUT N.=M:` to replace inclusive lines, `PUT <N:` or `PUT >N:` to insert before or after, and `CUT`, `REM`, and `MV` for deletions and moves; named registers preserve copied blocks. Line numbers refer to the tagged snapshot, not previous hunks. Re-read after every edit to obtain a new tag and numbering.

## TOML examples

`[tool_runtime]` accepts partial tables. This example adjusts background timings while keeping other fields at their defaults. Strict duration strings such as `"2m"` and `"5s"` are accepted where those fields allow them. Text limits are counts of Unicode scalar values, not byte-size strings.

```toml
[tool_runtime]
bgtask_auto_after_ms = "2m"
bgtask_wake_delay_ms = "5s"
```

A complete `[tool_runtime]` table showing every field and its default:

```toml
[tool_runtime]
workspace_root = "."
edit_mode = "sloppy"
edit_rules = []
file_policy = []
virtual_files = []
default_timeout_ms = 1800000
bgtask_auto_after_ms = 120000
bgtask_wake_delay_ms = 5000
max_output_chars = 65536
default_read_chars = 8000
max_parallel_calls = 8
enable_builtin_fs = true
enable_bgtask = true
enable_dynamic_tool = true
enable_result_capture = true
enable_result_read = true
enable_builtin_subagent_tool = true
enable_custom_subagent = false
```

An ordered file policy example uses first-match-wins rules and `hashline` editing:

```toml
[tool_runtime]
edit_mode = "hashline"

[[tool_runtime.file_policy]]
path = "secrets"
operation = "read"
recursive = true
action = "deny"

[[tool_runtime.file_policy]]
path = "generated"
operation = "write"
recursive = true
action = "ask"

[[tool_runtime.file_policy]]
path = "notes.md"
action = "allow"
```

Here reads under `secrets` are denied, writes under `generated` ask, and all operations on `notes.md` allow. Rules evaluate in order; unmatched targets allow inside the workspace and ask outside. Relative rule paths stay anchored to the original policy root, and no rule or approval overrides a narrowed child workspace ceiling.

For `[shell]` configuration, ordered `execute_policy` rules, approvals, and TOML examples, see [Shell configuration](/configuration/shell).

## Reload behavior

All `tool_runtime` fields are hot-reloadable; no tool runtime setting requires a restart. `edit_mode` and `edit_rules` affect future session captures only, while other changes apply to calls and batches that capture policy after the reload commits (`TOOL-API-02`).

`enable_bgtask`, `enable_dynamic_tool`, `enable_result_capture`, and `enable_result_read` hot-reload without restart for subsequent resolutions and invocations. Accepted in-flight work keeps its original execution semantics, and disabling a capability retains stored results and other durable data.

A call already running keeps its original workspace boundary, file policy, virtual file policy, timeout, output limit, captured default read character budget, and captured background-transfer timing. A rejected candidate leaves the active policy, edit selection, and built-in visibility unchanged.

The two subagent switches commit visibility and resume limits together; a resume call samples them together at admission, while the child's original launch kind still selects the required switch. Hiding a built-in prevents future calls from resolving it but does not kill an already-started command or subagent. See [Shell configuration](/configuration/shell#reload-behavior) for `[shell]` reload rules.
