---
title: Tool Runtime
description: Configure workspace access, built-in tools, file policy, edit modes, background tasks, shell execution policy, and execution limits.
---

# Tool runtime

`tool_runtime` controls built-in tools, background task transfer and wake timing, the filesystem workspace, and resource limits applied to calls. The separate `[shell]` section controls the `shell` tool and its ordered operation policy. Both sections support partial tables: omitted fields use their built-in defaults, and unknown keys are rejected.

## Configuration fields

| Field | Default | Behavior and constraints |
| --- | --- | --- |
| `workspace_root` | `"."` | Effective workspace boundary for file tools and the allowed working-directory boundary for commands. Only a leading `~` or `~/` (or `~\` on Windows) expands against the injected home directory; `~user` is not expanded. Relative roots use a session's recorded directory when available; legacy sessions and calls without a session use the process working directory. Absolute roots stay fixed. It must be a non-empty path without an interior NUL byte. |
| `edit_mode` | `"sloppy"` | Default `edit` grammar for new sessions: `replace`, `patch`, `apply_patch`, `hashline`, or `sloppy`. Unknown values are rejected. Applies at `NewSession`; `edit_rules` can select another mode per agent, role, or model. Hot-reloadable for future captures; no restart is required. |
| `edit_rules` | `[]` | Ordered role-based `edit` mode rules. Each rule requires `mode` and accepts optional `agent`, `role`, `provider`, `model`, and `thinking_level` selectors. Applies at `NewSession`; first conjunctive match wins, otherwise the captured `edit_mode` default applies. Hot-reloadable for future captures. |
| `file_policy` | `[]` | Ordered rules for `read`, `write`, and `edit`; first match wins. Each rule has nonempty `path`, optional `operation` (`read`, `write`, or `edit`), `recursive` (default `false`), and required `action` (`allow`, `deny`, or `ask`). Hot-reloadable; see [File policy and authorization](#file-policy-and-authorization). |
| `default_timeout_ms` | `1800000` | Maximum duration for a tool call, in milliseconds (30 minutes by default). Accepts an integer or a strict duration string (`ms`, `s`, `m`, `h`, `d`); the resulting duration must be at least 50 ms. A call already in progress keeps its captured timeout after a reload. |
| `bgtask_auto_after_ms` | `120000` | Threshold after which an `auto` background-capable call transfers the same running invocation, in milliseconds (120 seconds by default). Accepts an integer or a strict duration string (`ms`, `s`, `m`, `h`, `d`). This is a transfer threshold, not a hard execution deadline; each invocation captures it at admission. |
| `bgtask_wake_delay_ms` | `5000` | Trailing-edge quiet window for eligible background-completion wakes, in milliseconds (5 seconds by default). Accepts the same duration syntax. Each new eligible completion restarts the window; this is not a hard execution deadline. |
| `max_output_bytes` | `65536` | Maximum returned output for a tool call; excess output is truncated. Accepts an integer or a strict byte size string (`B`, `KB`, `MB`, `GB`, `TB`, `KiB`, `MiB`, `GiB`, `TiB`); the resulting size must be at least 256 bytes. For `shell`, stdout and stderr share the bounded capture. |
| `max_parallel_calls` | `8` | Maximum number of tool calls executed concurrently in a batch. Must be at least `1`. A batch already running retains the limit it captured. |
| `enable_builtin_fs` | `true` | Makes the `read`, `write`, and `edit` tools visible. Set false to hide all three for future calls. These names remain reserved while hidden. |
| `enable_builtin_subagent_tool` | `true` | Makes `spawn_subagent` visible and allows resuming children originally launched by `spawn_subagent` through `resume_subagent`. Subagent depth and per-session concurrency are configured separately in [Agent runtime](/configuration/agent-runtime). |
| `enable_custom_subagent` | `false` | Makes `spawn_custom_subagent` visible (allowing ad-hoc `model`, `system_prompt`, and `max_iterations` overrides) and allows resuming children originally launched by that tool. Keep `false` to restrict the model to configured roles via `spawn_subagent` and to reject custom-launched resume targets. |

The runtime rejects values below the numeric minimums above and rejects removed command settings such as `allowed_commands` and `enable_builtin_command`. `edit_mode` and `edit_rules` apply at `NewSession` and hot-reload for future captures only; no restart is required (`TOOL-API-02`, `CQC-INV-90`).

Workspace policy, file policy, shell policy, and built-in visibility are hot-reloaded together for future calls. A call that has already resolved its tool and captured its policy keeps the original settings; turning a built-in off or narrowing policy does not cancel work already in progress.

## Session-relative workspaces

For a tool call belonging to a session with a recorded `SessionMeta.directory`, each relative workspace boundary—including `workspace_root` and relative ancestor roots—is resolved against that canonical absolute session directory. The default `"."` therefore gives each such session a workspace rooted in its own directory.

Absolute roots remain fixed and are not moved with the session.

Legacy sessions without a recorded directory, and calls without a session, retain the process working directory as their relative base. Existing canonicalization, ancestor-containment, and symlink checks still apply; relative `shell.cwd` remains constrained to the resulting workspace.

This is per-call path resolution only: rcode never changes the process working directory. Configuration files, session-store data, log destinations, daemon sockets, and other global paths keep their owner-defined bases and are not rebased to the session directory.

## Built-in tools and their parameters

**Renamed built-ins:** the file tools are now `read` and `write` instead of `read_file` and `write_file`, with no compatibility aliases. Update every `allowed_tools` entry from `read_file` and `write_file` to `read` and `write`, and rename any custom tool name or reservation that used `read` or `write`, which are now reserved built-in names. All built-in names stay reserved even when `enable_builtin_fs = false`, so conflicting custom tools fail registration.

| Tool | Required parameters | Optional parameters | What it does |
| --- | --- | --- | --- |
| `read` | `path: string` | `offset: integer`, `limit: integer` | Reads a bounded UTF-8 text file after workspace and file policy authorization. `path` can be relative to the workspace root or absolute; unmatched outside paths ask unless a narrowed workspace ceiling denies them. Truncation is reported. In `hashline` mode, output includes per-file snapshot tags and line numbers. |
| `write` | `path: string`, `content: string` | `create_parents: boolean` (default `true`) | Writes complete UTF-8 content atomically through a same-directory temporary file and rename after authorization. Missing parent directories are created by default; set `create_parents = false` to require them. Never reads the old file. |
| `edit` | `path` (`replace`), `path` + `edits` (`patch`), or `input`/`_input` (`apply_patch`, `hashline`, `sloppy`) | `old_string`, `new_string`, `replace_all` (default `false`), `edits` (`replace`) | Edits files with the selected edit grammar for the calling session and agent. Authorizes each affected file before effects, associates snapshots with the calling session and agent, rejects stale pre-images, and returns a bounded diff with explicit partial failures. See [File editing and hashline](#file-editing-and-hashline). |
| `shell` | `command: string`, required framework `description` | `cwd: string` (defaults to the workspace root) | Runs Bash-compatible commands in a fresh noninteractive managed Rubash interpreter in a dedicated worker process. The parent authorizes every operation before effects; matching operations may ask for approval. `description` is a short single-line intent phrase of at most 32 Unicode scalar values. `cwd` must resolve to a directory inside the workspace. Output is bounded, and a non-zero exit is reported as a tool error. |
| `spawn_subagent` | `role: string`, `task: string`, `name: string` | `context_mode: string` (default `"isolated"`), `allowed_tools: array of strings` | Spawns a new child agent using a configured subagent-eligible role (`subagent` or `all` scope) from `[agent_runtime.roles]`; if no such role exists, a default `task` role derived from the parent session is used. `name` is the required nonblank public display title and must be unique after trimming among registered descendants. Omit `allowed_tools` to inherit the effective parent and role permissions, pass `[]` to disable all tools, or supply a subset to restrict tools further. The child's tools are intersected with the parent's effective ceiling. The tool is create-only and accepts no resume target. |
| `spawn_custom_subagent` | `task: string`, `name: string` | `context_mode: string` (default `"isolated"`), `allowed_tools: array of strings`, `model: string`, `system_prompt: string`, `max_iterations: integer` | Optional custom subagent tool (visible only when `enable_custom_subagent = true`) that allows ad-hoc complete `provider/model:level` targets and prompt overrides. `name` is the required nonblank public display title and must be unique after trimming among registered descendants. `allowed_tools` follows the same rules as `spawn_subagent`. The tool is create-only and accepts no resume target. |
| `resume_subagent` | `agent_id: string` | `task: string` | Resumes one directly owned, registered child of the current session by ID; it never accepts or changes a name. Supplying a nonblank `task` appends it once and continues the existing child conversation, including after a completed turn; omitting `task` requests a safe input-free retry of the child's latest proven interrupted request. Visible while either `enable_builtin_subagent_tool` or `enable_custom_subagent` is enabled; the child's original launch kind must match an enabled switch. See [Resuming a child](#resuming-a-child). |

`spawn_custom_subagent.model` requires a nonempty provider, model, and final level suffix; suffixless legacy targets are rejected before spawning. `:default` and `:auto` mean unspecified upstream thinking and clear inherited thinking, while `:none` is an explicit level.

Catalog entries are suggestions only: this tool does not discover models, enforce a model whitelist, or depend on a provider extension (`TOOL-API-03`, `TOOL-API-12`). See [Agent runtime model target syntax](/configuration/agent-runtime#model-target-syntax-and-thinking-levels).

Both spawn tools require a nonblank `name` after trimming and reject a missing or blank name before dispatch. The name is the child's immutable public display title and the initial tool presentation title. Fresh launches require a nonblank name before and after the spawn hook.

Fresh child registration is admitted atomically and compares titles case-sensitively after trimming against every registered descendant of the session, including stopped and restored children. A conflict fails as a tool error without replacing an existing registration or creating child history. A lease without atomic named admission rejects fresh spawns as unsupported.

`resume_subagent` is ID-only and never accepts or changes a name. It preserves the registered title; a legacy unnamed child keeps an absent title and remains resumable, with no name in its spawn-hook request. Spawn hooks cannot rename a resumed child. Names confer no authority; legacy or directly registered duplicate titles remain readable (`PROTO-API-06`). Legacy unnamed children use a generic target in child failure diagnostics.

`spawn_subagent.context_mode` accepts exactly:

- `"isolated"`: start with an empty history seeded by the task.
- `"forked_snapshot"`: copy the parent's current conversation history into a separate child history.
- `"shared_workspace"`: start with fresh history while inheriting shared artifact access from ancestor agents.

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
  - unverified freshness after restore
- Input-free retry never reruns input hooks, replays committed history without re-executing previously dispatched tool calls, never replays a call with unknown effects, and consumes its budget before any new attempt or side effect. A rejected resume changes no conversation history and adds no user message.
- Resume never forks or recopies parent history. The child keeps its ID, original role and context mode, title (absent for legacy unnamed children), effective model and settings, limits, ceilings, inbox, and shared artifact access. `shared_workspace` access is reconciled with the session-wide artifact store rather than overwriting newer shared data.
- Current authorization, an available role, and current parent/workspace restrictions are intersected with the original ceilings; hooks cannot retarget or elevate the child. A supplied task passes through the before-spawn gate again and may be denied; an input-free retry does not rerun input hooks.
- The tool is visible while either `enable_builtin_subagent_tool` or `enable_custom_subagent` is enabled. The original launch kind selects the required switch: a child launched by `spawn_subagent` requires `enable_builtin_subagent_tool`, and a child launched by `spawn_custom_subagent` requires `enable_custom_subagent`.
- Both switches are sampled together when a resume is admitted; enabling only the other switch rejects the resume, and a later switch change does not change a child's original launch kind. Children launched directly through the runtime service, not through either tool bridge, are not resumable by this tool.

## Tool result presentation

Tools may return display-only results through `Tool::render_result(&self, call, result, extra, hook_rewritten) -> Option<ToolResultDisplay>`, called once after hooks, limits, and batch validation; the default is `None`. The `hook_rewritten` flag signals an actual hook rewrite for live, replayed, and background results, defaulting to false for legacy history. `ToolResultDisplay` carries `markdown`, an optional `max_lines` visual-row hint, and an optional `header_suffix`; `ToolResultDisplay::markdown(text)` sets only Markdown.

`max_lines` is advisory for `brief` mode (default 4 visual rows) and is kept only with Markdown; it is never a server-side line cut. `header_suffix` is terminal-safe single-line plain text of at most 256 UTF-8 bytes, shown at the end of the header and allowed with empty Markdown. Rendered Markdown is capped at 64 KiB including `[truncated]` at a UTF-8 boundary.

For `read`, `write`, and `edit`, the compact target path is appended to a distinct invocation `description` in the title, separated by ` · `, such as `intent · …/src/main.rs`; without a description, the target path is the title. Keep the full basename and a short parent hint, shortening directories before filenames. Show a move as `source → destination` and multiple targets as the first plus `+N` in request order.

Use only parsed path fields, never file contents, and keep the normal fallback when no target is available. When a tool declares no distinct presentation title, the original invocation `description` becomes the presentation title. Meaningful provider titles are retained, and provider modes, summaries, and failure reasons stay unchanged. The original description is kept for presentation, background identity, and replay.

Exact built-in choices: `shell` renders canonical output as literal Markdown code; `read` adds only a success file-information suffix, distinguishing partial counts from whole-file data and omitting unverifiable data. In `hashline` mode it also includes snapshot tags and line numbers.

`write` shows the original requested content as additions only on confirmed success, without reading the old file. Only when hooks rewrite it does the fence receive an original-request label; the label is not evidence of actual file contents.

`edit` renders confirmed changes in file order with `-` and `+` lines and nearby context, without per-line numbers or separators between markers and text. Omit file headers and range rows for a single file and single hunk, and separate disjoint hunks by line position. Identify each file once in multi-file results, including both move endpoints. Retain actual target context when rewritten; warnings and partial-failure diagnostics stay distinct, and unapplied changes are never shown.

`edit` uses the engine's editable view, not the compact model preview. Its provider-extra metadata stores only confirmed file operations and paths, ordered semantic hunks (old/new locations, typed changes, verbatim source lines, EOF state), and diagnostics with explicit omission markers, bounded to 16 KiB compact JSON (`PROTO-API-13`).

`render_result` generates markers, range rows, file titles, the literal-safe `diff` fence, and Markdown; no formatting is stored. `write` and `edit` share the same `diff` fence with no leading caption or blank row on ordinary success. Display data is excluded from model input, hooks, and canonical results; replay reconstructs frames without rereading files.

`bgtask_list` and `bgtask_get` render literal fenced text; `bgtask_wait` and `bgtask_stop` add no frame; `spawn_subagent`, `spawn_custom_subagent`, and `resume_subagent` use reference links; other built-ins use generic `collapsible`.

Only `write`, `edit`, and `shell` supply an explicit 8-row result hint among the built-ins (`TOOL-API-04`); other built-ins leave the final row budget to the client. Running previews have independent limits.

When a before or after tool hook actually changes arguments or the outcome, clients show a separate rewrite notice once, even when result frames are hidden; this uses the `hook_rewritten` flag and never replaces a confirmed failure reason.

Removing or disabling a tool does not rewrite stored calls or results; later requests advertise only current definitions, and settled native continuation falls back to ordinary history as described in [LLM providers](/configuration/llm-providers#native-provider-continuation-and-stored-data). When a removed tool is unavailable for display, replay synthesizes no Markdown or frame: tool headers, confirmed failure summaries, and explicit canonical detail remain available.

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

Transferred work keeps its original authorization, workspace policy, limits, and output bounds. Explicit stop or session closure cancels and drains it. Without a session task service, a call with `bgtask` omitted or set to `foreground` runs in the foreground, and explicit non-foreground modes fail.

Shell background jobs started with `&` and `coproc` are distinct from `bgtask`: they run within a single `shell` invocation and are not separate session tasks. Use shell `wait` within that invocation to wait for its jobs; `bgtask_wait` instead waits for transferred tool invocations by their task IDs.

Policy gates only automatic continuation wakes; the terminal report is persisted under every policy, including when the owner is idle or the policy is `never`. The original paired tool row settles as a `backgrounded` acknowledgement with no final result or callback, while the true result is saved once as a separate model-visible `Role::System` report. See [Agent runtime](/configuration/agent-runtime#background-tool-tasks) for wake debounce, presentation, and recovery behavior.

`bgtask_list`, `bgtask_get`, `bgtask_stop`, and `bgtask_wait` are ordinary policy-filtered built-ins backed by the session task service and scoped to the calling agent context.

| Tool | Required parameters | Optional parameters | What it does |
| --- | --- | --- | --- |
| `bgtask_list` | — | — | Lists caller-owned background tasks in deterministic order, without result bodies. |
| `bgtask_get` | `id: string` | — | Returns one task's status and available confirmed result by exact control ID. |
| `bgtask_stop` | `id: string` | — | Requests termination of one task by exact control ID and reports its status. |
| `bgtask_wait` | — | `ids: array of strings`, `id: string`, or `groups: array of arrays of strings`; `mode: "any" or "all"` (default `"any"`); `timeout_ms: unsigned integer` | Waits for selected tasks or groups to reach a terminal state. Omit all three selection fields to snapshot all current caller tasks except the caller's own task. |

Supply at most one of `id`, `ids`, and `groups`. IDs must be nonempty and refer to caller-owned tasks; explicit self-waits are rejected. Flat `ids` must be unique. A grouped selection must contain at least one nonempty group; IDs cannot repeat within a group but may appear in multiple groups (`PROTO-API-06`, `TOOL-API-04`).

For flat selections, `any` waits for one terminal task and `all` waits for every selected task. For groups, a group is complete when all its members are terminal; `any` waits for one complete group and `all` waits for every group. Terminal includes failure, cancellation, and unknown outcome, not just success.

For example, `{"groups":[["a","b"],["b","c"]],"mode":"any","timeout_ms":5000}` returns when both `a` and `b`, or both `b` and `c`, are terminal. The shared `b` is allowed. On a match or timeout, the response includes one snapshot for each selected task in first-appearance order: `a`, `b`, then `c`, even if a group is incomplete.

Omitting `timeout_ms` waits until the condition is met; a timeout bounds only the wait, never cancels targets, and returns current task states. Waiting observes completion, not report persistence or delivery, and never acquires a competing session lease. The tool call remains subject to the executor's separate call-wide timeout.

A terminal result consumed from any returned snapshot by `bgtask_get`, `bgtask_stop`, or `bgtask_wait` suppresses that result's extra automatic wake, including on a timed-out wait, but never its durable report. Management reads omit other contexts and private report display provenance. See [Agent runtime](/configuration/agent-runtime#background-tool-tasks) for report and continuation rules.

A wait receipt links only returned terminal snapshots with results, in returned order, by original task and invocation identity. Links attach on durable acceptance; rewritten, abandoned, and failed waits attach none. Both flat and grouped waits use these same consumption, wake, and presentation-link rules.

The consuming wait's presentation carries these links in ordered `consumed_report_execution_ids`. Clients render matching reports immediately after that wait and before the batch footer, in live, replay, and child views.

### Strict schema projection

Every provider-facing tool schema reserves the top-level `description` field and the optional `bgtask` object for built-in, management, subagent-bridge, and user-extension tools alike, whether generated from parameters or supplied as a raw JSON Schema override. `description` is required only for tools that declare it, currently `shell`, and optional elsewhere; the model is instructed to state intent in a very short phrase without explanation or repeating the command. All tool-capable dialects receive the same projection, preserving non-framework constraints.

A definition must not declare or require `description` or `bgtask` as a parameter or schema property; registration and dynamic resampling reject conflicts. For an executable raw schema, adding the projected framework fields must be proved to leave every otherwise valid argument map valid. Compatible per-property constraints and safe local references remain intact; an unsafe schema is rejected with a diagnostic naming the offending keyword and location.

Validation covers framework fields separately from tool arguments, including after hook rewrites. Only tools declaring a required description receive the validated top-level `description` alongside normalized arguments; `bgtask` is never forwarded. Original calls retain their description for presentation, background identity, and replay, while approval pairs the effective post-hook description with the command.

## File policy and authorization

`tool_runtime.file_policy` is an ordered array of rules applied to `read`, `write`, and `edit`. Each rule has a nonempty `path`, optional `operation` (`read`, `write`, or `edit`), `recursive` (default `false`), and required `action` (`allow`, `deny`, or `ask`). Unknown fields and invalid values are rejected.

Rule paths resolve against the original policy root; absolute paths stay fixed, and relative rules keep that base even when a child workspace is narrower. Matching compares normalized absolute path components, never string prefixes. `recursive = true` includes descendants. Requested and resolved paths are both checked, including both endpoints of a move; the strictest decision wins: hard ceiling, deny, ask, allow.

Rules are evaluated in order and the first match wins. Unmatched targets are allowed inside the effective workspace and ask outside it. A strictly narrowed child workspace root is a hard ceiling: rules and approval cannot widen it, and matching paths outside it are denied without prompting. `ask` routes to the approval broker before effects; `deny` never prompts. `file_policy` is hot-reloadable and a call keeps the policy it captured.

File approval requests use the shared broker and carry `action`, `workspace_root`, requested `path`, and `resolved_path`. Move operations also carry `destination` and `resolved_destination`; absent destinations are omitted. No target content is read to construct a request. An `ask` operation fails closed when no responder is available, distinguishing automatic unavailability from an explicit denial; denial with advice reports `User denied. What to do instead:`.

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

## Shell configuration

`[shell]` is a separate validated, hot-reloadable section. Its fields control the `shell` built-in and worker startup. Unknown keys, null sections, invalid actions or kinds, and malformed rules are rejected during validation.

| Field | Default | Behavior and constraints |
| --- | --- | --- |
| `enabled` | `true` | Makes the `shell` tool visible. Setting it to `false` hides future calls and does not cancel work already in progress. |
| `backend` | `"managed"` | Selects the execution backend. Only `"managed"` is supported. `"native"` is reserved and rejected during validation; rcode never substitutes another backend. |
| `native_executable` | unset | Optional nonempty path reserved for the future native backend. It must be a nonempty string when set; it does not select a backend or alter managed execution. |
| `load_profile` | `true` | Loads trusted system and user login profiles in each worker before agent input. |
| `load_bashrc` | `true` | Loads the trusted user bashrc in each worker before agent input. |
| `default_action` | `"ask"` | Action for an operation that matches no user rule and no built-in allow: `"allow"`, `"deny"`, or `"ask"`. |
| `execute_policy` | `[]` | Ordered user rules evaluated before built-in allows. Each rule is a table with the fields below. |

### Ordered execute_policy rules

Each rule has `kind` (`external`, `builtin`, `function`, `source`, or `redirect`), `target` (expanded command name, resolved external path, or file target), optional `args`, `match`, and `action`. Omit `args` to match any arguments; use `args = []` to match only zero arguments.

`match` is `"exact"` (default) or `"glob"`; `action` is `"allow"`, `"deny"`, or `"ask"`. Matching is case-sensitive on whole tokens, never on concatenated shell source. Exact external targets must be absolute resolved paths. In glob mode, `*` and `?` match zero or more or one character within a token, and a final standalone `**` matches remaining arguments.

Rules stop at the first match. The complete user list is evaluated first, followed by built-in allows, and only unmatched operations use `default_action`. An explicit user deny therefore overrides a matching built-in allow. No rule bypasses workspace bounds, cancellation, scope limits, or output bounds.

Built-in allows cover simple `pwd`, `echo`, `true`, `false`, workspace-local `cd`, ordinary variable exports without options or loader-sensitive names, and no-argument `ls`, `uname`, or `whoami` at fixed trusted system locations (`/bin` or `/usr/bin`). `cd` is allowed only when its resolved target stays inside the workspace. Arbitrary PATH matches and same-named functions are never auto-allowed.

Every operation is evaluated independently, including nested commands, command substitutions, pipelines, background jobs started with `&`, and `coproc` bodies. A user rule may allow or deny an operation, but it never changes another operation's decision.

### Worker startup and trust

Each `shell` call starts a fresh noninteractive managed Rubash interpreter in a dedicated process of the same rcode executable. The pinned, statically linked fork has no loadable builtins, and there is no external interpreter fallback. Preset entry points dispatch the private worker before normal runtime initialization.

`rcode` authorizes each operation in the parent after expansion and before effects. Coverage includes builtins, functions, `source`, redirections, external launches, nested substitutions, and pipelines. An unguarded execution path fails closed; an operation without an approval responder is denied.

With `load_profile` or `load_bashrc` enabled, the worker loads trusted system and user login profiles and the user bashrc before any agent input. These startup scripts run as trusted user code without per-operation approval and use trusted home paths independent of the agent working directory. That exemption never extends to functions, aliases, traps, or sourced code invoked by agent input.

### Approvals, denials, and limitations

An `ask` decision sends one request through the shared approval broker; file requests use the same broker and decision semantics. Each request identifies the session, agent, turn, and call, carries a short `description`, and nests an `operation` object tagged by `type`. Shell operations include kind, expanded target, arguments, and working directory, plus the original command source and executing shell type (`bash` for managed Rubash).

The shell call's required `description` expresses intent only; approval pairs the effective post-hook description with the executed command. These fields are display context only and never substitute for the command source or expanded operation. File operations carry their own `type = "file"` fields described under [File policy and authorization](#file-policy-and-authorization).

The responder grants or denies that one operation only. An approval never covers a whole script or later operations, and the original command does not grant other operations in the same input. Missing responders, delivery failure, cancellation, timeout, disconnect, session close, unsubscribe, shutdown, and missing approval context all fail closed without claiming the user rejected anything.

Every refusal reports its provenance through a distinct canonical shell error:

| Cause | Canonical shell error |
| --- | --- |
| Explicit responder denial without feedback | `User explicitly denied this shell operation.` |
| Explicit responder denial with feedback | `User denied. What to do instead: <supplied text>` |
| Direct rule denial or `default_action = "deny"` | `Shell operation denied by execution policy.` |
| Working directory outside the workspace boundary | `workspace policy violation: ...` naming the target or directory and boundary, such as `workspace policy violation: execute shell target '...' is outside the workspace root '...'` for `shell.cwd` or `workspace policy violation: shell working directory '...' is outside the workspace root '...'` for an in-shell directory change |
| Missing approval context (no approval broker or caller identity) | `Shell approval unavailable: missing approval context.` |
| No eligible live responder | `Shell approval unavailable: no approval responder.` |
| Approval responder disconnected | `Shell approval unavailable: approval responder disconnected.` |
| Approval responder explicitly unsubscribed | `Shell approval unavailable: approval responder unsubscribed.` |
| Session closed while awaiting approval | `Shell approval unavailable: session closed.` |
| Approval broker shut down | `Shell approval unavailable: approval broker shut down.` |
| Approval request delivery failed | `Shell approval unavailable: approval delivery failed.` |

An explicit denial with feedback returns an error labelled `User denied. What to do instead:` followed by the supplied text. Only an explicit denial may carry nonblank `what_to_do_instead` text; an allow decision cannot carry advice. Feedback appears only in that canonical bounded tool result, including background reports, and is never separately injected or sent to the worker.

The refusal result takes precedence over any captured command output, and explicit feedback is retained over a concurrent automatic refusal. Direct policy and workspace denials never prompt. Each automatic refusal reports its concrete cause from the first terminal transition and is never attributed to user intent; caller cancellation and timeout remain distinct from approval decisions.

Shell policy authorizes operations, not everything an allowed program can do. An approved external program runs with the operating system permissions of the rcode process; its internal filesystem access, network activity, and child processes are not sandboxed. Workspace checks constrain `cwd` but do not restrict approved program internals.

The worker is a separate process with framed, bounded control IPC. Host services, approval handles, and secrets from application state or control channels are not forwarded to external commands. Cancellation, timeout, IPC loss, or protocol failure terminates the supervised worker and its processes; operating system process controls do not necessarily cover descendants that detach themselves. Streaming and background transfer reuse the original invocation and never rerun it for display.

`backend = "native"` is reserved and rejected by validation; no native backend is implemented in this release. There is no system-shell fallback when worker dispatch or execution fails.

### Removed command configuration

`execute_command`, `tool_runtime.allowed_commands`, and `tool_runtime.enable_builtin_command` are removed. There is no compatibility mapping, migration, or alias: supplying these keys fails validation, and no legacy command list grants or denies `shell` operations. Active policy comes only from `[shell]`.

Previously saved recovery ceilings may retain `allowed_commands` as an inert legacy wire field for round trips. It grants no authority.

## TOML examples

`[tool_runtime]` and `[shell]` accept partial tables. This example adjusts background timings while keeping other fields at their defaults. Strict duration strings such as `"2m"` and `"5s"` and byte-size strings are accepted where those fields allow them:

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
default_timeout_ms = 1800000
bgtask_auto_after_ms = 120000
bgtask_wake_delay_ms = 5000
max_output_bytes = 65536
max_parallel_calls = 8
enable_builtin_fs = true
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

A complete `[shell]` table showing the default fields (omit `native_executable`, which is reserved for the future native backend):

```toml
[shell]
enabled = true
backend = "managed"
load_profile = true
load_bashrc = true
default_action = "ask"
execute_policy = []
```

An ordered policy example combines exact and glob rules. Replace `/usr/bin/git` with the resolved path from `command -v git` on your system:

```toml
[shell]
default_action = "ask"

[[shell.execute_policy]]
kind = "external"
target = "/usr/bin/git"
args = ["status"]
action = "allow"

[[shell.execute_policy]]
kind = "external"
target = "*/git"
args = ["push", "--force", "**"]
match = "glob"
action = "deny"

[[shell.execute_policy]]
kind = "builtin"
target = "cd"
args = [".."]
action = "deny"

[[shell.execute_policy]]
kind = "source"
target = "*/secrets.sh"
match = "glob"
action = "deny"
```

In this example, `git status` matches the first exact rule and runs without a prompt. A forced push matches the glob rule and is denied. The `cd ..` rule overrides the workspace-local `cd` built-in allow, and sourcing any file ending in `/secrets.sh` is denied.

## Reload behavior

All `tool_runtime` and `shell` fields are hot-reloadable; no tool runtime setting requires a restart. `edit_mode` and `edit_rules` affect future session captures only, while other changes apply to calls and batches that capture policy after the reload commits (`TOOL-API-02`). A call already running keeps its original workspace boundary, file policy, shell policy, timeout, output limit, and captured background-transfer timing. A rejected candidate, including `backend = "native"`, leaves the active policy, edit selection, and built-in visibility unchanged.

The two subagent switches commit visibility and resume limits together; a resume call samples them together at admission, while the child's original launch kind still selects the required switch. Hiding a built-in prevents future calls from resolving it but does not kill an already-started command or subagent.
