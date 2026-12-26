---
title: Tool Runtime
description: Configure workspace access, built-in tools, background tasks, command allowlists, and execution limits.
---

# Tool runtime

`tool_runtime` controls built-in tools, background task transfer and wake timing, the filesystem workspace, and resource limits applied to calls. Omit `[tool_runtime]` entirely or include only the fields you want to change: omitted fields use their built-in defaults, and unknown keys are rejected.

## Configuration fields

| Field | Default | Behavior and constraints |
| --- | --- | --- |
| `workspace_root` | `"."` | Filesystem boundary for file tools and the allowed working-directory boundary for commands. Relative roots use a session's recorded directory when available; legacy sessions and calls without a session use the process working directory. Absolute roots stay fixed. Paths outside the root, including paths reached through symlinks, are rejected by the built-in file tools. It must be a non-empty path without an interior NUL byte. |
| `default_timeout_ms` | `1800000` | Maximum duration for a tool call, in milliseconds (30 minutes by default). Must be at least `50`. A call already in progress keeps its captured timeout after a reload. |
| `bgtask_auto_after_ms` | `120000` | Threshold after which an `auto` background-capable call transfers the same running invocation, in milliseconds (120 seconds by default). Accepts an integer or a strict duration string (`ms`, `s`, `m`, `h`, `d`). This is a transfer threshold, not a hard execution deadline; each invocation captures it at admission. |
| `bgtask_wake_delay_ms` | `5000` | Trailing-edge quiet window for eligible background-completion wakes, in milliseconds (5 seconds by default). Accepts the same duration syntax. Each new eligible completion restarts the window; this is not a hard execution deadline. |
| `max_output_bytes` | `65536` | Maximum returned output for a tool call; excess output is truncated. For `execute_command`, stdout and stderr share the bounded capture. Must be at least `256`. |
| `allowed_commands` | `[]` | Exact executable strings permitted for `execute_command`. An empty list denies every external command. Matching is verbatim against the tool's `program` argument; no wildcard, prefix, or basename matching is applied. |
| `max_parallel_calls` | `8` | Maximum number of tool calls executed concurrently in a batch. Must be at least `1`. A batch already running retains the limit it captured. |
| `enable_builtin_fs` | `true` | Makes the `read_file` and `write_file` tools visible. Set false to disable both for future calls. |
| `enable_builtin_command` | `true` | Makes `execute_command` visible. This does not add any executable to the allowlist; with `allowed_commands = []`, all command requests are still denied. |
| `enable_builtin_subagent_tool` | `true` | Makes `spawn_subagent` visible and allows resuming children originally launched by `spawn_subagent` through `resume_subagent`. Subagent depth and per-session concurrency are configured separately in [Agent runtime](/configuration/agent-runtime). |
| `enable_custom_subagent` | `false` | Makes `spawn_custom_subagent` visible (allowing ad-hoc `model`, `system_prompt`, and `max_iterations` overrides) and allows resuming children originally launched by that tool. Keep `false` to restrict the model to configured roles via `spawn_subagent` and to reject custom-launched resume targets. |

The runtime rejects values below the numeric minimums above. Workspace policy and built-in visibility are hot-reloaded together for future calls. A call that has already resolved its tool and captured its policy keeps the original settings; turning a built-in off or removing a command from the allowlist does not cancel work already in progress.

## Session-relative workspaces

For a tool call belonging to a session with a recorded `SessionMeta.directory`, each relative workspace boundary—including `workspace_root` and relative ancestor roots—is resolved against that canonical absolute session directory. The default `"."` therefore gives each such session a workspace rooted in its own directory.

Absolute roots remain fixed and are not moved with the session.

Legacy sessions without a recorded directory, and calls without a session, retain the process working directory as their relative base. Existing canonicalization, ancestor-containment, and symlink checks still apply; relative `execute_command.cwd` remains constrained to the resulting workspace.

This is per-call path resolution only: rcode never changes the process working directory. Configuration files, session-store data, log destinations, daemon sockets, and other global paths keep their owner-defined bases and are not rebased to the session directory.

## Built-in tools and their parameters

| Tool | Required parameters | Optional parameters | What it does |
| --- | --- | --- | --- |
| `read_file` | `path: string` | — | Reads a UTF-8 text file. `path` can be relative to `workspace_root` or absolute inside it. A path or symlink that escapes the workspace is rejected. |
| `write_file` | `path: string`, `content: string` | `create_parents: boolean` (default `true`) | Writes the complete UTF-8 content atomically to a file inside the workspace. Missing parent directories are created by default; set `create_parents = false` to require them to exist. |
| `execute_command` | `program: string` | `args: array of strings` (default `[]`), `cwd: string` (defaults to the workspace root) | Runs one allowlisted executable with arguments passed directly as an argv array. `cwd` must resolve to a directory inside the workspace. It does not run a shell or interpret shell syntax. Output is bounded and a non-zero exit is reported as a tool error. |
| `spawn_subagent` | `role: string`, `task: string` | `context_mode: string` (default `"isolated"`), `allowed_tools: array of strings`, `name: string` (public display title; must be unique after trimming among registered children) | Spawns a new child agent using a configured role from `[agent_runtime.subagent_roles]` (or the default `task` role when none are configured). Omit `allowed_tools` to inherit the effective parent and role permissions, pass `[]` to disable all tools, or supply a subset to restrict tools further. The tool is create-only and accepts no resume target. |
| `spawn_custom_subagent` | `task: string` | `context_mode: string` (default `"isolated"`), `allowed_tools: array of strings`, `name: string` (public display title; must be unique after trimming among registered children), `model: string`, `system_prompt: string`, `max_iterations: integer` | Optional custom subagent tool (visible only when `enable_custom_subagent = true`) that allows ad-hoc complete `provider/model:level` targets and prompt overrides. `allowed_tools` follows the same rules as `spawn_subagent`. The tool is create-only and accepts no resume target. |
| `resume_subagent` | `agent_id: string` | `task: string` | Resumes one directly owned, registered child of the current session. Supplying a nonblank `task` appends it once and continues the existing child conversation, including after a completed turn; omitting `task` requests a safe input-free retry of the child's latest proven interrupted request. Visible while either `enable_builtin_subagent_tool` or `enable_custom_subagent` is enabled; the child's original launch kind must match an enabled switch. See [Resuming a child](#resuming-a-child). |

`spawn_custom_subagent.model` requires a nonempty provider, model, and final level suffix; suffixless legacy targets are rejected before spawning. `:default` and `:auto` mean unspecified upstream thinking and clear inherited thinking, while `:none` is an explicit level.

Catalog entries are suggestions only: this tool does not discover models, enforce a model whitelist, or depend on a provider extension (`TOOL-API-03`, `TOOL-API-12`). See [Agent runtime model target syntax](/configuration/agent-runtime#model-target-syntax-and-thinking-levels).

A supplied nonblank `name` is the child's immutable public display title. A new child launch uses it as the initial tool presentation title; `resume_subagent` uses the registered name at admission and never accepts or changes it.

Fresh named spawns are admitted atomically and compared case-sensitively after trimming against every registered descendant of the session, including stopped and restored children; a conflict fails as a tool error without replacing an existing registration.

Names confer no authority, and legacy or directly registered duplicate titles remain readable (`PROTO-API-06`).

`spawn_subagent.context_mode` accepts exactly:

- `"isolated"`: start with an empty history seeded by the task.
- `"forked_snapshot"`: copy the parent's current conversation history into a separate child history.
- `"shared_workspace"`: start with fresh history while inheriting shared artifact access from ancestor agents.

The optional `allowed_tools` value is a list of tool names such as `["read_file", "execute_command"]`. Omit it to inherit the effective permissions from the parent and role; pass `[]` to disable all tools; specify a subset only to restrict tools further. The child's final set can only be the intersection of its effective inherited tools and the requested list.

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
- Resume never forks or recopies parent history. The child keeps its ID, original role and context mode, title, effective model and settings, limits, ceilings, inbox, and shared artifact access. `shared_workspace` access is reconciled with the session-wide artifact store rather than overwriting newer shared data.
- Current authorization, an available role, and current parent/workspace restrictions are intersected with the original ceilings; hooks cannot retarget or elevate the child. A supplied task passes through the before-spawn gate again and may be denied; an input-free retry does not rerun input hooks.
- The tool is visible while either `enable_builtin_subagent_tool` or `enable_custom_subagent` is enabled. The original launch kind selects the required switch: a child launched by `spawn_subagent` requires `enable_builtin_subagent_tool`, and a child launched by `spawn_custom_subagent` requires `enable_custom_subagent`.
- Both switches are sampled together when a resume is admitted; enabling only the other switch rejects the resume, and a later switch change does not change a child's original launch kind. Children launched directly through the runtime service, not through either tool bridge, are not resumable by this tool.

## Tool result presentation

Tools may return display-only results through `Tool::render_result(&self, call, result, extra) -> Option<ToolResultDisplay>`, called once after hooks, limits, and batch validation; the default is `None`. `ToolResultDisplay` carries `markdown`, an optional `max_lines` visual-row hint, and an optional `header_suffix`; `ToolResultDisplay::markdown(text)` sets only Markdown.

`max_lines` is advisory for `brief` mode (default 4 visual rows) and is kept only with Markdown; it is never a server-side line cut. `header_suffix` is terminal-safe single-line plain text of at most 256 UTF-8 bytes, shown at the end of the header and allowed with empty Markdown. Rendered Markdown is capped at 64 KiB including `[truncated]` at a UTF-8 boundary.

Exact built-in choices: `execute_command` renders canonical output as literal Markdown code; `read_file` adds only a success file-information suffix, distinguishing partial counts from whole-file data and omitting unverifiable data; `write_file` shows the original requested content as an additions-only fenced diff without reading the old file, labelled as the original request when rewritten. `bgtask_list` and `bgtask_get` render literal fenced text; `bgtask_wait` and `bgtask_stop` add no frame; `spawn_subagent`, `spawn_custom_subagent`, and `resume_subagent` use reference links; other built-ins use generic `collapsible`.

Only `write_file` and `execute_command` supply an explicit 8-row result hint among the built-ins (`TOOL-API-04`); other built-ins leave the final row budget to the client. Running previews have independent limits.

When a before or after tool hook actually changes arguments or the outcome, clients show a separate rewrite notice once, even when result frames are hidden; this uses the `hook_rewritten` flag and never replaces a confirmed failure reason.

Removing or disabling a tool does not rewrite stored calls or results; later requests advertise only current definitions, and settled native continuation falls back to ordinary history as described in [LLM providers](/configuration/llm-providers#native-provider-continuation-and-stored-data). When a removed tool is unavailable for display, replay synthesizes no Markdown or frame: tool headers, confirmed failure summaries, and explicit canonical detail remain available.

## Background tool calls

Every exposed tool accepts the optional reserved `bgtask` object: built-ins, background management tools, subagent bridges, and user extensions share the same control surface. The framework removes `bgtask` before original argument validation, hooks, or execution, so it is never an ordinary tool argument or a model-visible payload.

An explicit object requires a nonblank `description` and accepts optional `mode`, `policy`, and `id`; unknown fields and blank values are rejected:

| Field | Required | Values |
| --- | --- | --- |
| `description` | Yes | Nonblank string saved in the acknowledgement and report. |
| `mode` | No | `"auto"` (default), `"foreground"`, or `"background"`. |
| `policy` | No | `"always"` (default), `"on_failure"`, or `"never"`. |
| `id` | No | Nonblank explicit control ID, unique within the calling agent context. |

Omitting `bgtask` uses `auto` with policy `always` and a description from the tool presentation summary, falling back to the tool name. Without an explicit `id`, rcode generates `toolname-count`; control IDs are independent of tool call IDs, and collisions fail before side effects.

| Mode | Behavior |
| --- | --- |
| `foreground` | Never transfers; runs to completion or cancellation in the foreground. |
| `background` | Transfers the same invocation immediately before its first poll. |
| `auto` | Starts in the foreground; if it finishes before `bgtask_auto_after_ms`, it returns the real result; otherwise it transfers the same running invocation when the threshold elapses. |

`bgtask_auto_after_ms` is a transfer threshold, not a hard execution deadline. A zero threshold transfers immediately. A caller cancellation observed before handoff wins. After handoff the task is session-owned, so ordinary turn completion or cancellation no longer stops it.

Transferred work keeps its original authorization, workspace policy, limits, and output bounds. Explicit stop or session closure cancels and drains it. Without a session task service, a call with `bgtask` omitted or set to `foreground` runs in the foreground, and explicit non-foreground modes fail.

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

### Strict schema projection

Every provider-facing tool schema includes the optional `bgtask` object for built-in, management, subagent-bridge, and user-extension tools alike, whether generated from parameters or supplied as a raw JSON Schema override. All tool-capable provider dialects receive the same projected schema, and non-framework constraints are preserved.

A definition must not declare or require a reserved `bgtask` parameter or property; registration and dynamic resampling reject conflicts. For an executable raw schema, adding optional `bgtask` must be proved to leave every otherwise valid argument map valid. Compatible per-property constraints and safe local references remain intact; an unsafe schema is rejected with a diagnostic naming the offending keyword and location.

## Command allowlist safety

`allowed_commands` matches the `program` value exactly. For example, allowing `"git"` permits `program = "git"`, but does not permit `program = "/usr/bin/git"`; add the exact string you intend to allow.

The same applies to `rg` and any other executable. An empty array is deny-by-default.

The allowlist controls which executable can be launched, not every effect of that executable. Arguments are passed directly without shell expansion, and `cwd` is kept inside the workspace, but an allowed program still runs with the operating system permissions of the rcode process.

Only allow executables and arguments you trust. Allowing `"sh"` or another shell also lets the model ask that shell to interpret its own arguments, so do not add a shell unless that is intentional.

## TOML examples

`[tool_runtime]` accepts partial tables. This deny-by-default example keeps all other fields at their defaults; file tools and subagents remain enabled, but no external command is allowed until the allowlist changes:

```toml
[tool_runtime]
allowed_commands = []
```

To permit `git` and `rg` and adjust background timings, list only the changed fields. Duration strings such as `"2m"` and `"5s"` are accepted for the background timings:

```toml
[tool_runtime]
allowed_commands = ["git", "rg"]
bgtask_auto_after_ms = "2m"
bgtask_wake_delay_ms = "5s"
```

A complete table showing every field and its default:

```toml
[tool_runtime]
workspace_root = "."
default_timeout_ms = 1800000
bgtask_auto_after_ms = 120000
bgtask_wake_delay_ms = 5000
max_output_bytes = 65536
allowed_commands = []
max_parallel_calls = 8
enable_builtin_fs = true
enable_builtin_command = true
enable_builtin_subagent_tool = true
enable_custom_subagent = false
```

In the allowlist example the `program` arguments must be exactly `"git"` or `"rg"`; it does not implicitly allow `"/usr/bin/git"`, `"grep"`, or a shell command.

## Reload behavior

Every `tool_runtime` field is hot-reloadable; no process restart is required. Changes affect calls and batches that capture policy after the reload commits. A call already running keeps its original workspace boundary, allowlist, timeout, output limit, and captured background-transfer timing.

The two subagent switches commit visibility and resume limits together; a resume call samples them together at admission, while the child's original launch kind still selects the required switch. Hiding a built-in prevents future calls from resolving it but does not kill an already-started command or subagent.
