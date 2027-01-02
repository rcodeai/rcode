---
title: Shell Configuration
description: Configure the managed shell tool, ordered execution policy, worker startup scripts, and approvals.
---

# Shell configuration

`[shell]` is a separate validated, hot-reloadable root configuration section. Its fields control the built-in `shell` tool, ordered operation policy, and worker startup.

Unknown keys, null sections, invalid actions or kinds, and malformed rules are rejected during validation. For workspace boundaries, file policy, and execution limits, see [Tool runtime](/configuration/tool-runtime).

## Configuration fields

<ConfigSectionTable section="shell" />

## Ordered execute_policy rules

Each rule has `kind` (`external`, `builtin`, `function`, `source`, or `redirect`), `target` (expanded command name, resolved external path, or file target), optional `args`, `match`, and `action`. Omit `args` to match any arguments; use `args = []` to match only zero arguments.

`match` is `"exact"` (default) or `"glob"`; `action` is `"allow"`, `"deny"`, or `"ask"`. Matching is case-sensitive on whole tokens, never on concatenated shell source. Exact external targets must be absolute resolved paths. In glob mode, `*` and `?` match zero or more or one character within a token, and a final standalone `**` matches remaining arguments.

Rules stop at the first match. The complete user list is evaluated first, followed by built-in allows, and only unmatched operations use `default_action`. An explicit user deny therefore overrides a matching built-in allow. No rule bypasses workspace bounds, cancellation, scope limits, or output bounds.

Built-in allows cover simple `pwd`, `echo`, `true`, `false`, workspace-local `cd`, ordinary variable exports without options or loader-sensitive names, and no-argument `ls`, `uname`, or `whoami` at fixed trusted system locations (`/bin` or `/usr/bin`). `cd` is allowed only when its resolved target stays inside the workspace. Arbitrary PATH matches and same-named functions are never auto-allowed.

Every operation is evaluated independently, including nested commands, command substitutions, pipelines, background jobs started with `&`, and `coproc` bodies. A user rule may allow or deny an operation, but it never changes another operation's decision.

## Worker startup and trust

Each `shell` call starts a fresh noninteractive managed Rubash interpreter in a dedicated process of the same rcode executable. The pinned, statically linked fork has no loadable builtins, and there is no external interpreter fallback. Preset entry points dispatch the private worker before normal runtime initialization.

`rcode` authorizes each operation in the parent after expansion and before effects. Coverage includes builtins, functions, `source`, redirections, external launches, nested substitutions, and pipelines. An unguarded execution path fails closed; an operation without an approval responder is denied.

With `load_profile` or `load_bashrc` enabled, the worker loads trusted system and user login profiles and the user bashrc before any agent input. These startup scripts run as trusted user code without per-operation approval and use trusted home paths independent of the agent working directory. That exemption never extends to functions, aliases, traps, or sourced code invoked by agent input.

The optional `shell` argument `env` accepts an arbitrary count of string entries, validated before worker execution: keys must match `[A-Za-z_][A-Za-z0-9_]*`, values must be strings, and neither may contain NUL. Invalid entries fail with zero partial application. Entries are exported in the fresh Rubash session only after trusted startup and the managed launch-environment capture, without changing that trusted tracked baseline; values never leak into later invocations.

Supplying `env` adds no approval prompt or shell-operation rule and does not broaden `TOOL-API-02` authorization or alter approval matching. Managed supervision, cwd bounds, timeouts, output caps, and the tracked-variable sticky guard remain active, so changing a tracked variable such as `PATH` still triggers that guard. Original arguments (including `env`), canonical history, hook behavior, and `ToolCallResult.output` formatting are unchanged; history that prints a value is not redacted.

For display provenance, `shell` submits only its post-hook, pre-expansion command and `shell_type`—never an `env` map—through `submit_extra` (512 KiB compact JSON). Fitting that budget may shorten only the stored display command with `[truncated]`; execution, history, and approval `command` text stay full. Valid provenance yields two segments: a dialect-tagged command fence (`max_lines: 4`) and a bare output fence (`max_lines: 8`). Without provenance, `shell` returns one bare output segment (`max_lines: 8`), never a command inferred from arguments.

## Approvals, denials, and limitations

An `ask` decision sends one request through the shared approval broker; file requests use the same broker and decision semantics. Each request identifies the session, agent, turn, and call, carries a short `description`, and nests an `operation` object tagged by `type`. Shell operations include kind, expanded target, arguments, and working directory, plus the original command source and executing shell type (`bash` for managed Rubash).

The shell call's required `description` expresses intent only; approval pairs the effective post-hook description with the executed command. These fields are display context only and never substitute for the command source or expanded operation. File operations carry their own `type = "file"` fields described under [File policy and authorization](/configuration/tool-runtime#file-policy-and-authorization).

The responder grants or denies that one operation only. An approval never covers a whole script or later operations, and the original command does not grant other operations in the same input. Missing responders, delivery failure, cancellation, timeout, disconnect, session close, unsubscribe, shutdown, and missing approval context all fail closed without claiming the user rejected anything.

While an enqueued shell approval is pending, both the outer tool hard budget and the shell worker's execution budget pause. Once the call's final outstanding approval clears, each budget resumes with its remaining time rather than restarting; overlapping requests for the same call are counted once. Approval waiting never disables explicit cancellation, and a handoff to background keeps the remaining budget and tracker.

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

## Removed command configuration

`execute_command`, `tool_runtime.allowed_commands`, and `tool_runtime.enable_builtin_command` are removed. There is no compatibility mapping, migration, or alias: supplying these keys fails validation, and no legacy command list grants or denies `shell` operations. Active policy comes only from `[shell]`.

Previously saved recovery ceilings may retain `allowed_commands` as an inert legacy wire field for round trips. It grants no authority.

## TOML examples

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

All `[shell]` fields are hot-reloadable; none require a process restart. Changes apply to calls that capture policy after the reload commits (`TOOL-API-02`).

A call already running keeps its original shell policy and workspace boundary. A rejected candidate, including `backend = "native"`, leaves the active policy and built-in visibility unchanged, and hiding `shell` prevents future calls from resolving it without killing an already-started command.
