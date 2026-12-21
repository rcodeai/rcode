---
title: Tool Runtime
description: Configure workspace access, built-in tools, command allowlists, and execution limits.
---

# Tool runtime

`tool_runtime` controls the built-in tools available to the agent, the filesystem workspace they can use, and the resource limits applied to calls. Omit `[tool_runtime]` entirely to use built-in defaults. If you write the table, include **all 9 fields**; a partial table is not filled in from the defaults.

## Configuration fields

| Field | Default | Behavior and constraints |
| --- | --- | --- |
| `workspace_root` | `"."` | Filesystem boundary for file tools and the allowed working-directory boundary for commands. Relative roots use a session's recorded directory when available; legacy sessions and calls without a session use the process working directory. Absolute roots stay fixed. Paths outside the root, including paths reached through symlinks, are rejected by the built-in file tools. It must be a non-empty path without an interior NUL byte. |
| `default_timeout_ms` | `1800000` | Maximum duration for a tool call, in milliseconds (30 minutes by default). Must be at least `50`. A call already in progress keeps its captured timeout after a reload. |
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

## Command allowlist safety

`allowed_commands` matches the `program` value exactly. For example, allowing `"git"` permits `program = "git"`, but does not permit `program = "/usr/bin/git"`; add the exact string you intend to allow.

The same applies to `rg` and any other executable. An empty array is deny-by-default.

The allowlist controls which executable can be launched, not every effect of that executable. Arguments are passed directly without shell expansion, and `cwd` is kept inside the workspace, but an allowed program still runs with the operating system permissions of the rcode process.

Only allow executables and arguments you trust. Allowing `"sh"` or another shell also lets the model ask that shell to interpret its own arguments, so do not add a shell unless that is intentional.

## TOML examples

A safe deny-by-default command setup uses the built-in defaults. File tools and subagents remain enabled, but no external command is allowed until the allowlist is changed:

```toml
[tool_runtime]
workspace_root = "."
default_timeout_ms = 1800000
max_output_bytes = 65536
allowed_commands = []
max_parallel_calls = 4
enable_builtin_fs = true
enable_builtin_command = true
enable_builtin_subagent_tool = true
enable_custom_subagent = false
```

To permit `git` and `rg`, keep the complete table and change only the allowlist:

```toml
[tool_runtime]
workspace_root = "."
default_timeout_ms = 1800000
max_output_bytes = 65536
allowed_commands = ["git", "rg"]
max_parallel_calls = 4
enable_builtin_fs = true
enable_builtin_command = true
enable_builtin_subagent_tool = true
enable_custom_subagent = false
```

In the second example the `program` arguments must be exactly `"git"` or `"rg"`; it does not implicitly allow `"/usr/bin/git"`, `"grep"`, or a shell command.

## Reload behavior

Every `tool_runtime` field is hot-reloadable; no process restart is required. Changes affect calls and batches that capture policy after the reload commits. A call already running keeps its original workspace boundary, allowlist, timeout, and output limit.

The two subagent switches commit visibility and resume limits together; a resume call samples them together at admission, while the child's original launch kind still selects the required switch. Hiding a built-in prevents future calls from resolving it but does not kill an already-started command or subagent.
