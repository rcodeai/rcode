---
title: Chatbot Preset
description: Build and use rcode-chatbot in line-oriented CLI or full-screen TUI mode.
---

# `rcode-chatbot`

`rcode-chatbot` is the interactive preset for working with multiple sessions from a terminal. It starts in a plain, line-oriented CLI by default. The full-screen terminal UI (TUI) is opt-in at build time.

The preset includes JSONL session storage, a bootstrap-selected data root with fixed shared/local storage, and context management. It has no global checkpoint or startup snapshot restore; sessions load when attached, and shutdown flushes owner-local state during graceful drain.

## Provider accounts

The shared `/provider` command manages account handlers registered in the composition, even before an inference provider is active (`PCM-API-01`, `PAU-API-01`). The stock command does not itself supply an account handler. Use IDs and methods shown by the listing; the first listed method is the default.

```text
/provider
/provider ls
/provider ls <family>
/provider login <family> [method]
/provider login <account> [method]
/provider cancel <family>
/provider logout <account>
/provider rm <account>
/provider reconcile <family>
```

Login with a family creates or authorizes an account; login with an account reauthorizes that exact account. Cancel addresses the family's pending attempt. Logout signs out one account while retaining its registration for reauthorization. Reconcile is available when the handler supports registration recovery.

Account-backed providers publish their complete active provider handle set live through the shared dynamic provider owner; login, logout, removal, and recovery take effect without restarting, and no provider-list configuration key is used. Unrelated configuration reloads preserve unchanged active provider handles and catalog identity.

Where supported, `/provider rm` removes one active or signed-out local registration, signing it out as part of the same action. It does not delete the upstream account. Remote revocation may be unconfirmed even when local removal succeeds.

Listing distinguishes active, signed-out, and pending recovery states and shows outstanding instructions. Active entries may include optional profile details. Completion descriptions use concise identifying labels and insert only the account ID; logout completion offers active accounts, while removal offers supported unambiguous active or signed-out targets.

Authorization instructions may contain a URL and user code. Do not share them with untrusted observers. Global operation messages are best-effort; daemon connections must explicitly subscribe before publication (`PAU-API-03`, `PROTO-API-12`).

Because `/provider` accepts no credential arguments, it uses the default persistent input history and echo policy (`PCM-API-01`).

## Build and run

Run Cargo from the repository root using the root-only repository aliases (do not `cd rcode` first). `cargo rcode-preset` composes local `user_extensions/*` into a generated variant, forwards the invocation working directory and arguments, and uses an independent local lockfile.

Building requires initialized vendored submodules and a C compiler for the native grammar code; see [Getting Started](/guide/getting-started#source-checkout).

```sh
# Line-oriented CLI (default)
cargo rcode-preset run chatbot

# Optional TUI support
cargo rcode-preset run chatbot --features tui
```

Direct stock builds without local composition remain available:

```sh
cargo run --release --manifest-path rcode/presets/chatbot/Cargo.toml
cargo run --release --manifest-path rcode/presets/chatbot/Cargo.toml --features tui
```

For `cargo rcode-preset build` and `run`, the default is `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`). Explicit Cargo `--release`, `-r`, or `--profile` selections are honored, and combining `--dev` with another profile is rejected.

Arguments after `--` are never profile selectors. Direct stock commands do not inject a profile.

The binary accepts no subcommands and only the bootstrap `--data-dir <path>` option (also `--data-dir=<path>`). The data root precedence is `--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`; it is not a TOML field, and the removed `[data_store]` section and `shared_dir`/`local_dir` keys are rejected as unknown.

It reads the selected TOML file and structured environment variables. By default, the file is `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root `~/.rcode`; Unix home uses `$HOME`, Windows uses `%USERPROFILE%`).

If this default is missing and no higher-priority selector is set, startup creates its parent directories and a comment-only starter. If no data root or home is available, or creation fails, startup logs a warning and continues without a config file using preset/built-in defaults.

`RCODE_CONFIG` has highest selector priority, followed by `RCODE__CONFIG_LOADER__PATH` and preset-supplied `config_loader.path`. Explicit selections do not auto-create missing files and fail startup if absent.

See [LLM provider settings](/configuration/llm-providers) and [CLI frontend settings](/configuration/frontend-cli) for the settings used by this preset.

### Plain CLI and TUI selection

Without the `tui` Cargo feature, input is read one line at a time in the plain CLI. With `--features tui`, the full-screen TUI starts automatically only when **both** stdin and stdout are connected to interactive terminals (TTYs). If either stream is redirected or piped, the same build falls back to the plain line-oriented CLI.

An ordinary non-empty line submits a prompt to the focused session when idle. During a live root execution, it instead enqueues one user injection on that execution; stale or unavailable busy targets are rejected visibly and the draft is preserved. A recognized slash command is parsed and handled as a command instead; an unknown slash command is reported rather than sent as a prompt.

## Minimal provider configuration

Add an LLM provider to the default file `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root) or to the file selected by an explicit path selector. Setting an API key alone does not register a provider:

```toml
[llm_providers.providers.openai]
kind = "openai"
# api_key_env defaults to "OPENAI_API_KEY" for kind = "openai".
```

Set the key in the environment before starting the preset:

```sh
export OPENAI_API_KEY="your-api-key"
```

The chatbot preset already supplies the JSONL session-store defaults (`backend = "jsonl"` and `fsync_on_append = true`), so they do not need to be repeated in this minimal example.

## Local encrypted vault and macOS Keychain

`rcode-chatbot` composes `rcode-vault` and replaces its zero-argument factory before engine initialization with `VaultExtension::new(home)`, using the process home (`HOME` on Unix, `USERPROFILE` on Windows).

Startup registers the typed `Vault` service and captures the optional `[vault]` configuration without opening files, creating keys, or prompting the credential store. Storage is created or opened only on the first vault operation; if no consumer uses the vault, no database is created.

Provider reload does not reinitialize the vault. Existing provider `api_key` configuration is not imported or migrated.

All `[vault]` fields are optional, unknown fields and invalid types are rejected, and every field requires a process restart; a reload cannot change the active vault.

Explicit paths accept only absolute paths or `~/` paths resolved against the injected home. They are validated lexically before use, and `store_path` and `key_path` must differ. Omitted paths follow the bootstrap-selected data root. A path change selects a location; it never moves, searches for, or deletes files.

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

In automatic custody (omit `system_storage`), first initialization prefers the noninteractive OS credential service. It uses the private key file only when the OS credential backend is confirmed unavailable; locked, denied, cancelled, timed-out, or failed access does not trigger fallback.

Automatic custody pins the selected custody mode: later changes in system availability do not migrate it.

On the first use of file custody per vault per process, including reopen, automatic mode emits the best-effort `vault.key_file_fallback` warning through operation messages. It never exposes paths, credentials, or backend errors; copying both `vault.db` and `vault.key` defeats protection.

Explicit file custody (`system_storage = false`) is silent: it emits no `vault.key_file_fallback` warning or fallback diagnostic. Explicit system custody (`system_storage = true`) requires the OS credential service and fails closed when it is unavailable instead of falling back to a file.

Only an explicit `system_storage` value that conflicts with existing custody at first use starts a custody migration (`true` for a file-custody vault, or `false` for a system-custody vault). A process already activated in an explicit mode rejects a conflicting change instead of migrating again; restart to apply a changed setting.

Migration generates a fresh master key, salt, and destination locator. It re-encrypts every record in one durable database commit, verifies destination custody, and then automatically deletes only the matching old OS credential or verified private key file, including directory synchronization.

Old data remains authoritative until that commit; an uncertain commit deletes neither key. Interrupted migration is recovered and reconciled before normal access without losing committed data, silently reversing direction, or deleting unrelated or replacement key material.

After each completed migration, the vault emits the best-effort `vault.key_migrated` warning with the same routing and status; it never reports success while cleanup is unresolved.

The warning states the migration direction and backup impact: migration does not delete older backups, and an earlier database backup can remain readable with a backup or copy of the previous key. After migrating to file custody, a backup containing both `vault.db` and `vault.key` defeats at-rest protection.

`rcode-chatbot` enables interactive Keychain access only on macOS when both stdin and stdout are attached to terminals. This is independent from the daemon preset, which may allow a GUI authorization prompt without a terminal check.

If Keychain Access asks to authorize the executable accessing a vault item, review the named executable's identity and code signature, and authorize only that specific trusted executable; do not widen access to all applications or trust executables automatically.

Redirected or piped input/output does not enable prompts; if Keychain access requires interaction, the chatbot fails closed. An enabled prompt may wait for authorization.

Denied or cancelled access, a locked keychain, or another access failure does not widen the Keychain ACL or trigger file custody.

File custody is permitted only when the OS credential backend is confirmed unavailable in automatic mode or when explicitly selected with `system_storage = false`. Copying both `vault.db` and `vault.key` defeats protection.

## Slash commands

### Shared commands

The table below is generated directly from `CommandRegistry` via `cargo rcode-docs` and covers commands shared across frontends:

<CommandReferenceTable />

Because chatbot includes `rcode-context-management`, the shared command set includes `/context` and `/compact`. `/context` shows the latest accepted model and token measurement; `/compact` runs the configured compaction chain or one of `strategy`, `restore`, `prune`, `relevance`, `handoff`, or `rollover`. See [context management](/configuration/context-management#commands-and-status).

### CLI-local commands

These commands are handled locally by `rcode-frontend-cli` and are not registered in the shared `CommandRegistry`:

| Command | Action |
| --- | --- |
| `/session ls [current\|all]` | List sessions in the preferred directory by default (`current`), or list all known sessions grouped by recorded directory. In TUI mode the result opens in a scrollable popup; plain mode prints it. |
| `/session sw <id>` | Focus a known session by its exact ID; stored-only sessions are attached when selected. A successful switch updates the preferred directory. |
| `/session rm [id] confirm` | Delete the focused session with `/session rm confirm`, or the exact explicit ID with `/session rm <id> confirm`. The final `confirm` is required and case-sensitive; bare `/session rm` only prints a warning. |
| `/workspace mv <from> <to>` | Relocate default workspace-backed JSONL binding from `<from>` to an existing canonical directory `<to>`, moving only unloaded, unleased workspace data. |
| `/session mv <session-id> <to>` | Move a stored session by its exact full `SessionId` to the workspace at an existing canonical directory `<to>`, only while unloaded and unleased. |
| `/subagent [<child_agent_id>]` | Inspect children of the focused session without attaching or changing focus. In Plain mode, bare `/subagent` prints a one-shot list and `/subagent <child_agent_id>` prints one view. In TUI, use dynamic completion to select an exact child ID and open the inspector. |
| `/tools [<execution_id>]` | List root tool presentations of the focused session, or show one execution's private detail. In Plain mode, bare `/tools` prints a one-shot list and `/tools <execution_id>` prints one view. In TUI mode, the result opens locally with expandable entries and child references. |
| `/attach <path>` | Stage a local image file for the focused live session in Plain or TUI mode. The next prompt sends staged images in order; at most 32 images can be staged per session and each read accepts up to 32 MiB. |
| `/attach --clear` | Discard the focused live session's staged image batch without sending it. Unreadable paths or a missing focused live session leave the batch unchanged. |
| `/toolresult [hidden\|brief\|full]` | TUI-only local display command. Choose a result-frame mode or cycle hidden → brief → full → hidden; invalid arguments change nothing. Temporary for this TUI instance until a newer effective configuration version, never persisted. |
| `/retry` | CLI-local no-argument Action, with help in Plain and TUI and interactive completion in TUI only. Retry the latest interrupted request of the focused live session without adding a new user message. Requires an idle live session with an eligible proven interrupted request. |
| `/exit`, `/q` | Request a graceful exit; `/q` is an alias for `/exit`. |

`/session` and `/workspace` are CLI-local and are not part of daemon shared command APIs; daemon clients use the separate session and workspace JSON-RPC methods (`workspace.list`, `workspace.move`, `session.move`).

### Read-only subagent inspection

`/subagent` inspects only the currently focused session. In Plain mode, the bare command prints a one-shot list of its registered child agents; `/subagent <child_agent_id>` prints a one-shot view.

In TUI, type `/subagent ` and use the dynamic completion candidates for the focused session, then submit the full child ID. The candidates update as children appear or finish; there is no separate child picker.

The Query is available while the session is busy and does not attach a session, change focus, send child input, or run a child.

Inspection never resumes or executes a child; explicit continuation is available only through the model's `resume_subagent` tool under the switch rules in [Tool runtime](/configuration/tool-runtime#resuming-a-child). The `show_subagent_tree` setting controls spawn/completion notices, not inspection or completion.

Plain discovery and TUI completion candidates are stably sorted descending by the single key `resumed_at.or(created_at)`; summaries with neither timestamp sort last, and ties keep their input order.

A child view shows a display-only snapshot of that child, including inherited parent context. Plain prints a one-shot plain representation.

The TUI opens the view in the existing private scrollable result overlay and uses the main chat's transcript renderer and visibility rules: tasks, answers, errors, tool presentations and results, thinking according to the current TUI thinking-display setting, and anchored turn footers.

Tool arguments and arbitrary message metadata are not part of the display projection.

Child tool presentations retain typed child references without bridge text. Open a linked child only by explicit inspection.

The child view's pinned header shows the role, exact child and parent IDs, context mode, and observed status: `running` first, then `failed` for confirmed failure, otherwise `not running`. Confirmed input-free retry eligibility is shown separately when known. Historical status is a projection, and retry admission rechecks it.

Fresh spawns require a nonblank name, admitted uniquely per session after trimming; it becomes the child's immutable public title and survives resume and session reopen. Legacy unnamed children remain readable and keep an absent title. Global operation messages remain in the chat transcript only and never appear inside this child-view overlay.

While a view is loading or you are cycling children, the inspector remains modal and keeps input out of the prompt. While a child is running, the inspector follows new output until you scroll manually; refreshes preserve your reading position.

Use `Tab`/`Shift+Tab` to cycle to the next/previous child; scroll with `Up`/`Down`, `PageUp`/`PageDown`, or `Home`/`End`; press `Esc` to close the inspector.

This read-only output is not appended to the parent conversation or sent as model input. Large views may be marked as truncated. A tool presentation that references a child, including one inside another child view, points here: `/subagent <child_agent_id>` opens that child view and never exposes the bridge text.

### Tool presentation and `/tools`

Tool calls in the focused session's root transcript render from display-only `ToolPresentation` snapshots (`PROTO-API-13`, `CLI-API-10`), both live and when a stored session is reopened. Each execution has a stable `execution_id`; updates replace one TUI row or block in place, stale or duplicate revisions are ignored, and a terminal snapshot seals it. Presentation never changes execution, model-facing results, hooks, or feedback.

Backgrounded tool calls settle their original row as a `backgrounded` acknowledgement without final content or callback. The terminal report renders separately as its own tool block using the same callback and display metadata rules and the resolved background description as its title; replay shows it once without a duplicate `[system]` row. Authorized child inspection also includes a child's terminal background reports.

When a settled wait consumed background reports, render each matching report once immediately after that wait in persisted `consumed_report_execution_ids` order and before the batch footer, in live, replay, and child views. Late arrivals reproject into that group without delaying the footer; unmatched reports remain independent.

Raw canonical tool output is never inserted into the transcript by a presentation mode. It remains available only through explicit detail (`/tools <execution_id>` or daemon `session.tools.view`). Visible content comes from a live provider preview and an optional final Markdown frame.

The display modes are:

- `inline`: direct declared detail policy with no collapsible body; a nonempty callback result still renders as a framed Markdown result below the tool.
- `collapsible`: generic default; header and summary stay visible and canonical detail requires explicit inspection. Failed calls keep a bounded single-line failure reason in the summary without showing the full raw output automatically.
- `stream`: intended for live updates; a provider preview (bounded to 4096 Unicode scalar values) replaces prior content while running, and the final result is optional Markdown below the tool.
- `reference`: links to typed child detail without repeating any bridge body. A running reference may carry one latest visible child preview; child detail resolves only through `/subagent`, and a missing detail remains explicitly unavailable. A failed reference still shows its bounded failure reason even when no child link was established.

Statuses are `running`, `succeeded`, `failed`, `cancelled`, `outcome_unknown`, and `backgrounded`. `outcome_unknown` is a display-only terminal state for interrupted work whose outcome was not observed; it does not create a raw completion event or metric. `backgrounded` is the terminal acknowledgement for an invocation transferred to background execution.

Show distinct intent, tool name, status, and existing execution annotations first, then the separate optional compact `target`, and then any result suffix at the very end, omitting missing parts. Tool headers show the tool name once; a title equivalent to the name ignoring case is omitted. For example, `Inspect · read · succeeded · …/src/main.rs:10-` is a valid header.

A `read` target includes requested bounds using `:` for lines and `@` for characters, such as `…/src/main.rs:10@301-600`, `…/src/main.rs:10-`, or `…/src/main.rs:-20`; equal endpoints collapse and omitted endpoints stay open. Moves show `source → destination` and multiple targets show the first plus `+N` in request order, using parsed path fields only.

Syntactic `prefix://` targets keep the original `prefix://` and, when more than three suffix segments exist, the first two and last with `…`; `mem://project/docs/archive/notes/today.md` shows as `mem://project/docs/…/today.md`, while at most three segments stay unchanged. Preserve targets for running, failed, completed, and replayed tools even when bodies are hidden; targets are terminal-safe single-line text omitted when absent and never reconstructed from a legacy title or abbreviated in actual paths or contents.

Targets convey no execution or authorization authority and use safe plain display values.

When a tool declares no distinct provider title, the original invocation description becomes the presentation title; meaningful provider titles are retained, and failure reasons stay independent of the title. Without a target, keep the normal fallback.

Confirmed failures with a matching error result show a bounded, terminal-safe single-line reason in the summary in every mode, including `reference` and failed references that never established a child link. It appears once in the terminal header or Plain summary even when previews are collapsed or the start was missed; cancellation, unknown outcomes, and missing results do not invent reasons. The full stored error remains in explicit detail and is not duplicated in notifications.

`truncated` marks a bounded canonical detail. The TUI renders a known tool duration as seconds with three decimals and a ` s` suffix, with elapsed time subdued. Live running TUI headers show a one-cell Braille spinner at 100 ms intervals; its timer advances only while at least one running marker is visible, and replay and terminal rows are static.

A tool preview contains `title`, `message` (plain text), `max_lines` (1–32 visual rows), and `kind` (`status`, `thinking`, `answer`, or `tool`). The producer keeps the combined title prefix and message tail within 4096 Unicode scalar values. Previews are revisioned replacements, never synthetic raw chunks, and are cleared on settlement, cancellation, or ownership loss.

Clients use different colors for title and message, prioritize the single-line title, and truncate only its end with an ellipsis if necessary. The wrapped message keeps its latest rows within `max_lines`, marking a clipped beginning with an ellipsis. Insert `: ` only between a visible title and visible message text; if no message fits, show only the title. Apply this at the client's width.

A tool may implement the optional deterministic callback `Tool::render_result(&self, call, result, extra, hook_rewritten) -> Option<ToolResultDisplay>`, defaulting to `None`. It is called once after hooks, output limits, and validation with the original call, canonical result, optional accepted provider display object, and the framework's rewrite flag. The flag covers live, replay, and background reports; legacy history defaults it to false. Callback failure or panic never changes execution or re-executes tools.

Nonempty Markdown renders below the tool in a four-sided frame spanning the transcript width, with one space inside each vertical border where space permits. The header sits in the top edge: the corner replaces the status glyph, the title aligns with unframed titles after their glyph and space, and one space separates header text from each rule where width permits. Status colors apply to text only; corners and rules use the neutral frame color. Tools without a result are unframed.

Sanitize previews and Markdown, and wrap result bodies within the inset inside the frame (`PROTO-API-13`). Unframed transcript rows preserve the outer transcript inset. Each rendered segment is limited independently to 65,535 Unicode scalar values including its `[truncated]` marker and any fence framing, with no aggregate cap, identical live and restored. Frames are local paint only and never alter history, Plain output, or daemon events.

`ToolResultDisplay` carries ordered `segments: Vec<ToolResultSegment>` (`{ format, text, max_lines }` per block, where `format` is `"plain"` or `"markdown"`), optional `header_suffix`, and optional `failure_reason`; the singular `markdown`/`max_lines` fields and per-segment `markdown` key are removed. Each segment's `max_lines` applies only with nonempty `text` and is advisory, never a server-side cut. `result_header_suffix` is terminal-safe single-line text of at most 256 Unicode scalar values at the end of the header and may stand alone with empty `segments`. `failure_reason` is honored only for confirmed failures and never rendered as Markdown or the header suffix.

On `ToolPresentation`, the ordered array is `result_segments` (each segment `text` capped at 65,535 Unicode scalars, no aggregate cap), omitted when empty and defaulting to empty when absent. Removed `result_markdown` and `result_max_lines` keys are never emitted or reconstructed; rows lacking `result_segments` have no callback body. TUI frames render adjacent visible segments with dividers strictly between them.

`[frontend.cli].tool_result_mode` is TUI-only and hot-reloadable: `hidden` suppresses final result frames, `brief` (default) keeps leading wrapped visual rows within the provider hint (default 4, with a visible omission marker on overflow), and `full` shows all available rows. Borders and headers do not count. `show_tool_output` remains the master visibility switch.

`brief` counts visual wrapped rows per segment, not source lines or characters, applying each segment's `max_lines` independently (default 4 when omitted). Each segment keeps its 65,535-scalar cap with its `[truncated]` marker and no aggregate cap, identical live and restored. Changes reproject retained and live results across sessions and child inspectors, while explicit `/tools` detail remains available.

In the TUI, `/toolresult [hidden|brief|full]` chooses a mode or cycles hidden → brief → full → hidden until a newer effective configuration version; it is never persisted, and invalid arguments change nothing. Plain CLI and daemon do not use it.

Clients show a separate rewrite notice once when `hook_rewritten` is true, even when frames are hidden, without replacing failure reasons. Confirmed failures still show their bounded reason once in the terminal header, and `/tools` exposes the full stored error.

`ToolPresentationHandle::submit_extra` accepts one provider observation object per invocation, at most 512 KiB as compact serialized JSON for every provider (built-in or custom); duplicate, late, or oversized submissions are rejected without replacing accepted data. Only a confirmed result retains it, stored as optional `DialogMessage.extra.tool_presentation.provider_extra` beside the canonical result. It is excluded from LLM input, hooks, raw events, presentation DTOs, accounting, fingerprints, and cache identity; callback Markdown is never stored, and the 512 KiB limit is separate from per-segment scalar caps.

Optional stable `display_id` and display eligibility are recorded in compact metadata, never DTOs. Replay validates the ordered batch, position, session, call, and tool attribution, pairs the visible provider, and supplies saved extra only when `display_id` matches. Missing or ambiguous provenance, unknown outcomes, unavailable providers (including a removed or disabled tool), empty returns, and references produce no frame or synthesized Markdown; tools are never re-executed.

Tool headers, confirmed failure summaries, and authorized `/tools` detail remain available.

Only the focused session's root execution text, thinking, and root tool presentations enter the main transcript. Child chunks, child tool rows, and child answer bodies are never appended to the parent.

Built-in `shell` uses `stream` and pushes a bounded `tool` preview. With valid `command` and `shell_type` in accepted extra it renders a dialect-tagged command fence segment (`max_lines: 4`) then a bare output fence segment (`max_lines: 8`); otherwise only the output segment (`max_lines: 8`). Neither segment includes `env`, and stored display-command truncation never changes executed or approval command text. `spawn_subagent`, `spawn_custom_subagent`, and `resume_subagent` use `reference` with the launched or continued child's ID; other built-ins use generic `collapsible` unless noted below.

`read` adds only a success file-information suffix, distinguishing partial counts from whole-file data and omitting unverifiable data. In `hashline` mode it also includes snapshot tags and line numbers.

`write` on disk shows the original requested content as additions only on confirmed success, without reading the old file. On virtual targets it presents only the confirmed value-free status and permitted feedback, never the requested content as a diff; `content_withheld` suppresses content presentation entirely. Only a rewritten disk request receives an original-request label, which is not evidence of actual file contents.

`edit` renders confirmed changes in file order with `-` and `+` lines and nearby context, without per-line numbers or separators between markers and text. Omit file headers and range rows for a single file and single hunk, and separate disjoint hunks by line position. Identify each file once in multi-file results, including both move endpoints. Retain actual target context when rewritten; warnings and partial-failure diagnostics stay distinct, and unapplied changes are never shown.

`edit` uses the engine's editable view, not the compact model preview. Its provider extra stores only confirmed operations and paths, ordered semantic hunks (old/new locations, typed changes, verbatim lines, EOF state), and diagnostics or omission markers under the generic 512 KiB compact-JSON budget (`PROTO-API-13`); `render_result` generates markers, ranges, fences, and Markdown.

`write` and `edit` share a literal-safe `diff` fence with no leading caption or blank row on ordinary success. Display data is excluded from model input, hooks, and canonical output.

`bgtask_list` and `bgtask_get` render canonical output as literal fenced text; `bgtask_wait` and `bgtask_stop` add no frame.

`write` and `edit` supply an explicit 8-row result hint. `shell` supplies 4-row command and 8-row output hints when its command segment is present, or an 8-row output hint otherwise; other built-ins leave the row budget to the client.

Legacy stored tool messages without valid presentation metadata use the generic `collapsible` projection in message order with a stable session-local `legacy-…` execution ID. Result text is never parsed to infer a name, status, or reference; legacy rows without the trusted reason marker use the shared generic failure projection. See [CLI frontend configuration](/configuration/frontend-cli#tool-presentation) for the complete display and replay rules.

A running child reference's preview uses only one latest visible activity from the exact linked child's authoritative session and execution identity, never guessed history, arguments, or bridge text. It is live-only, retired on completion or ownership loss, and adds no parent messages, persistence, model input, or event payloads.

Previews and framed results honor `show_tool_output` and thinking visibility. `show_tool_output = false` hides live previews and framed results in live and replayed transcripts while keeping concise headers and summaries; explicit `/tools` and `/subagent` inspection remains available. `tool_result_mode` controls result-frame verbosity only while `show_tool_output` is true.

Plain prints at most one start and one terminal summary per execution. Failed calls show the confirmed failure reason once in that summary, while failed `collapsible` bodies require explicit inspection. A transferred call prints its acknowledgement as `backgrounded` and its terminal report as a separate execution.

In the TUI `/tools` result popup, `Tab`/`Shift+Tab` selects list entries and `Enter` inspects; in detail, `Space` toggles expansion, `Left` collapses, and `Right` expands. When child references exist, `Tab`/`Shift+Tab` selects a child and `Enter` follows it; otherwise `Enter` toggles expansion.

`Up`/`Down`, `PageUp`/`PageDown`, `Home`, and `End` scroll the popup, and `Esc` closes it. These actions remain local, do not submit input or change focus, and do not infer tool policy from a tool name.

`/tools` lists the focused session's root tool executions in invocation order, including current live work, settled history, and independent terminal background reports. `/tools <execution_id>` shows one private detail, including its canonical `content` body when present and the full stored error for a confirmed failure. In Plain mode the result is one-shot text; in the TUI it is shown locally in the result popup.

TUI `/tools ` completion offers the focused session's execution IDs with short-ID/title labels and status, mode, and optional-summary descriptions. `Tab` inserts the full exact ID.

`/inject to ` completion lists the focused session's exact live injection targets with short display labels; `Tab` inserts the full `execution_id`.

Both forms are available while the session is busy, do not attach a session or change focus, and do not write to the conversation, model input, or input history. Reference detail points to child inspection (`/subagent <child_agent_id>`) and never exposes canonical bridge body content; a failed reference still exposes its stored error. Previews and Markdown are sanitized inert data, never executed as markup or terminal commands.

```text
/tools
/tools tool:5:rec-1:0:0
```

### Shell and file approvals

When `[shell]` policy chooses `ask`, or `tool_runtime.file_policy` or the workspace default asks for a file operation, the chatbot prompts before effects. Shell prompts show original command, executing dialect, working directory, and expanded rule-blocked operation. File prompts show the action, effective workspace, requested path, resolved target, move destination, and any display-only preview. A narrowed child workspace denies before asking.

Prompts show enough source context to distinguish the session and agent without raw identifiers. All request values are inert text. Unmatched shell operations use `default_action`; conservative built-in allows and user `allow` rules run without prompting.

The request's required `description` expresses intent only and never substitutes for the original command or expanded operation; approval pairs the effective call's post-hook description with the effective operation.

Plain displays a fresh per-request short decimal code and requires `allow <code>` (for example `allow 4821`) to approve; bare `allow` or a stale code is rejected. Plain offers Deny and Deny with feedback (`What to do instead?`) and handles pending requests sequentially.

Plain displays the short description as an escaped `Description:` line. Approval grants only that operation once. Deny with feedback opens a separate prompt; editing feedback preserves the pending request identity. Approvals stay separate from command confirmations and input history, preserving the current draft and focus.

Previews are display-only submitted context, never an applied result. When a read preview has no explicit bounds, it labels the default first `default_read_chars` characters from the invocation-captured budget (`8000` by default). A value of `0` reports that the default character cap is disabled within the output budget rather than showing `First 0 characters`; explicit inclusive bounds list their ranges and ignore `default_read_chars`. Older previews lacking the field use `8000`.

Edit preimage previews identify the pre-edit read, write previews carry the complete content, and edit previews include the mode and effective instructions. A `read` preview may carry optional `content` (`{ format, text }`, `format` `"plain"` or `"markdown"`), omitted when absent or unsupported; it is reviewer-only display text and never carries a version token or authority.

When `read.content` is present, clients show `content.text` with the range label kept. Plain prints the complete escaped text; `plain` content renders inertly without Markdown or syntax interpretation, while `markdown` uses the sanitized Markdown path. TUI compact details wrap and clip with overflow indication to eight painted rows and half the screen, whereas `F2` preserves the full scrollable body.

The TUI draws a bordered approval panel above the status bar that sits above the prompt and input bar, leaving the conversation visible. It keeps that status bar and the configured prompt in place, and uses the real input bar for both the original draft and the feedback draft. Shell and file requests share this panel, focus flow, and navigation.

The panel's top border title shows the short invocation description, clipped with an ellipsis when the border cannot fit it. The inner header row carries the executing dialect and working directory for shell requests and the workspace with file targets for file requests; the framed choices sit above the status bar.

Inside, divider lines separate the header, primary request details, and secondary details, which appear as inert text; another divider precedes the choices. Shell requests show the original command and rule-blocked operation with source highlighting, falling back to the default shell grammar for unknown types. File requests show the action, path, resolved target, and move destination without shell syntax highlighting. Routine identifiers and debug fields are omitted.

Collapsed details are limited to eight wrapped rows and at most half the screen. `F2` opens the complete scrollable fullscreen popup, whose details begin with the full `Description:` line, and `Esc` returns to the same decision; reading to the end is not required before approval.

The TUI offers `Approve`, which grants only the displayed operation once, and `Reject & Send what to do instead`. Arrow keys and `Tab` select; `Enter` activates `Approve`. Selecting `Reject & Send what to do instead` immediately focuses an independent feedback draft in the real input bar, with no second `Enter`; the `Approve` label then reads `Esc to Approve`.

In the draft, empty `Enter` denies without advice and nonblank input submits rejection with that advice. `Esc` returns to the action selection with `Approve` selected, without making a decision, and restores the original draft. `Ctrl-C` rejects only the current request. The previous editor and focus are restored when the request ends.

The TUI queues concurrent shell and file approvals in arrival order and shows the active position and pending count (for example `1/3`) at the upper right when more than one is pending. `Ctrl+Left` and `Ctrl+Right` cycle through pending requests, including while editing feedback or viewing fullscreen details. Plain remains sequential.

Each request retains its own selection, feedback draft, cursor, detail expansion, and scroll state. The active request stays stable as others arrive or retire; retired state is removed immediately, and if the active request retires, the next remaining request is selected. Buffered input or a response never applies to a different request.

Interrupting input, exiting the client, closing the session, disconnecting, unsubscribing, shutdown, delivery failure, or a missing responder refuses outstanding requests automatically as unavailable, preserving the actual cause rather than reporting a manual denial. Noninteractive input never grants permission. An explicit denial with feedback returns a canonical tool error labelled `User denied. What to do instead:` with the supplied text; it is never shown as a separate conversation message or injected separately.

### Model catalog and target syntax

`/model ls` reads the committed catalog snapshot and shows enabled-provider counts; `/model ls <provider>` lists one configured provider, and `/model ls --all` lists all enabled providers. These queries do not need a focused session and do not start network discovery.

`/model refresh [<provider>]` is an explicit session-independent action that may contact an enabled provider whose adapter supports discovery. Automatic network discovery defaults are described in [LLM provider configuration](/configuration/llm-providers#model-catalog-and-discovery).

Complete primary and fallback targets require `provider/model:level` with an enabled physical provider or declared virtual group ID; a suffixless target is rejected. `@name` selects an ordered preset from the session's captured `agent_runtime.model_presets` map. Built-in levels are `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, and `max`; any other nonempty token without whitespace, control characters, `:`, or `,` is passed through verbatim as a custom level. `auto` and `default` canonicalize to `:default` (unspecified upstream thinking) and are not aliases for `none`.

New sessions capture `agent_runtime` defaults (`default_provider`, `default_model`, `default_thinking_level`, `model_presets`, and `fallback_models`) and other `NewSession` settings from one effective snapshot into immutable settings (`CQC-INV-90`). A selected main role overlays its `model` and nonempty `fallback_models` on those captured defaults and freezes its selection, including prompt, as Ordinary metadata; never put secrets in roles. Existing sessions keep captured settings and stored `model` and `model_fallbacks`; reloads affect only future sessions and resets.

When an older stored non-live session is missing either reserved key or its session settings, attach initializes only missing values from one current configuration snapshot; present values, including an empty `model_fallbacks = ""`, are preserved exactly. Present suffixless or invalid values are rejected without migration or rewriting (`PROTO-API-06`).

New sessions capture `model_presets` with the other `NewSession` settings. `@name` selections resolve against that captured map, and stored `model` and `model_fallbacks` contain only resolved complete targets with physical or virtual provider IDs, never aliases. Reloads never reinterpret the captured map or stored selections; incomplete live model metadata is rejected without migration or deferred initialization (`CQC-INV-90`).

`/model reset` copies both session reset defaults (default primary and fallback list) into session metadata atomically. For an unroled session they come from the current configuration snapshot; for a session with a main role they are the frozen role-adjusted defaults captured at creation.

`/model fallbacks reset` copies only the fallback reset default; `/model fallbacks clear` stores a present empty fallback list. `/model <provider/model:level>` with no fallback arguments also stores an empty fallback list. Resets never change captured session settings.

Reset copies the applicable values at that moment; for an unroled session a later reload affects only the next reset, while a roled session keeps its frozen role-adjusted defaults. Catalog rows help find model names but are not a whitelist.

```text
/model ls --all
/model refresh openai
/model openai/gpt-4o:xhigh openai/gpt-4o-mini:minimal
/model @fast
/model fallbacks @backup
/model fallbacks openai/gpt-4o-mini:none,openai/gpt-4o:default
/model fallbacks clear
/model fallbacks reset
/model reset
```

### Operation feedback

For covered actions, rcode CLI renders each safe `operation.message` as a global notice with an unlabelled wire `content` body and a source label computed locally by the client (`CLI-API-06`, `PROTO-API-12`):

```text
[you · tui] Created session sess-1
[rpc #2] Closed session sess-1
[file watcher] Configuration reloaded: Applied (version 8)
[you · tui] Failed to compact context: incremental summary needs more completed conversation history
```

The labels are client-side presentation; every subscriber receives the same event. The CLI compares `source_id` locally only to label its own source, never to authorize, filter, or deduplicate messages. Keep each message as a separate notice.

Global operation messages appear only in the chat transcript, never inside a result overlay or child inspector; TUI `hidden_notifications` hides their chat rows only and does not affect Plain output or delivery. A failed config reload or editor validation carries the same actionable owner `ConfigDiagnostic` once to all subscribers.

Summaries omit private input, configuration values, and raw errors (`CTR-EVT-02/03`, `PROTO-API-03/12`, `CLI-API-03`), except two narrow owner `content` exceptions: failed session summaries use `<existing Failed-to headline>: <CoreError Display reason>` (`AGT-API-03`), and `/compact` failures use `Failed to compact context: <public reason>` or `PROTO-API-12` action variants (`CTX-API-05`). Neither permits `diagnostic()`, `context planner:` debug strings, or wire labels (`PROTO-API-12`).

Only in automatic custody, when the vault confirms that the OS credential service is unavailable and uses its private key file, it attempts a best-effort global notice with kind `vault.key_file_fallback`, status `partial`, internal source, and no operation ID.

The notice warns that copying both `vault.db` and `vault.key` defeats protection. Explicit file custody is silent.

After each completed explicit custody migration, the vault attempts the same best-effort global notice with kind `vault.key_migrated`, status `partial`, internal source, and no operation ID, stating the migration direction and backup implications without paths or secrets.

Both notices are queued until the vault's `run` boundary when published early; TUI `hidden_notifications` can hide their display, but does not suppress Plain output or delivery.

An operation notice and `activity.completed` describe an outcome, not state. For example, `/new` does not establish session state or focus: the CLI updates those only after accepting the matching authoritative `session.created` event.

A direct operation result is independent and is not printed as a second action notice. Queries, previews, and pre-admission feedback remain private/direct (`CTR-EVT-03`, `PROTO-API-08/12`).


### Session selection and directories

The preferred directory is initialized from the first focused session's recorded directory; if there is no focused session or its directory is unknown (as with a legacy session), the CLI startup working directory is used.

A successful local `/session sw` changes the preference to the selected session's recorded directory, or back to the startup working directory when it has none. Automatic fallback focus after deletion does not change the preference.

`/session ls` and `/session ls current` show known live and stored sessions in the preferred directory; `/session ls all` shows all known live and stored sessions grouped by recorded directory, with unknown-directory sessions kept separate.

Both scopes show full session IDs in both Plain output and the TUI popup. Listing is passive and does not attach stored sessions. Only session-completion labels may abbreviate IDs; selecting a completion inserts the full session ID, which remains the exact identity to use.

### Moving workspaces and sessions

Use `/workspace mv <from> <to>` or `/session mv <session-id> <to>` to move default workspace-backed JSONL data, or move a session directory manually between `<DataRoot>/workspaces/<uuid>/sessions/` directories while it is unleased and unloaded. Manual offline moves are picked up on the next session load, list, or cold attach under the containing workspace's directory. Only default workspace JSONL supports moves; explicit `session_store.data_dir` and `Memory` do not.

For both commands, quoted paths resolve against the CLI process working directory. Existing sources are canonicalized, a missing `<from>` is lexically normalized from cwd (the stored binding may outlive the folder), and `<to>` must be an existing canonical directory. `/session mv` needs the full exact session ID. Path completion offers no filesystem suggestions and performs no filesystem I/O.

The owner moves only unloaded, unleased stored sessions: live (even idle), leased, or concurrently attaching/closing/deleting sessions cause rejection without mutation. Commands delegate to root `WorkspaceMoves` and touch neither project files nor session lifecycle; focus, transcripts, cached metadata, and preferred directory stay unchanged. Failure feedback is private, and later listings and switches show the projected destination directory.

Whole-workspace moves update only workspace `metadata.json.directory`, keeping UUID, prompt caches, histories, and stored MCP enable records byte-intact, but trust is never copied: grants are rechecked at the destination canonical path. Cross-UUID single-session moves clear only that session's `prompt-cache.json` and use the target workspace's own MCP opt-in records.

If a committed move reports `durability_warning = true`, Plain and TUI show one local warning that the move is committed, post-commit directory sync failed so power loss may lose it, and you must not retry (`do not retry`). Never retry or roll it back manually because of that warning. Same-path no-ops report no warning and emit no move event.

### Main roles

`/new --role <name>` (or `-r <name>`) selects a configured `main` or `all` role at creation; omission creates an unroled session. Unknown or ineligible roles are rejected before creation. The frozen name and validated role configuration, including prompt, are stored as Ordinary session metadata and are never re-resolved after reloads. Never put secrets in roles. The registered `{role}` status key reports the frozen name.

### Command input syntax

After any leading Unicode whitespace, a line starts a slash command only when its source begins with an unquoted, unescaped literal `/` (`PROTO-API-08`). Quoting or escaping the slash does not invoke a command. Commands accept one line.

Arguments are separated by Unicode whitespace outside quotes; adjacent unquoted, single-quoted, and double-quoted segments form one token. Single-quoted text is literal.

Outside quotes, a backslash escapes the next character. Inside double quotes, `\"` and `\\` escape a quote and a backslash; a backslash before another character is kept literally. Empty quotes make an empty argument, while an unfinished quote or trailing escape is an error.

The parser does not run a shell or perform variable, command, wildcard, pipe, redirect, or comment processing. For example, `$HOME` remains literal text. Extra arguments are rejected rather than ignored; a command accepts additional arguments only where its listed grammar allows them.

`/new` accepts a multiword title and at most one `--dir <directory>` (or `-d`) option and one `--role <role>` (or `-r`) option before or after the title. Quote or escape paths containing whitespace. An unquoted standalone `--` ends option parsing for `/new`, so following option-looking text is part of the title. `/model` accepts the optional fallback arguments shown above.

`--dir` must name an existing directory; relative paths resolve from the process working directory, and missing directories are not created. Failed session `operation.message` wire `content` is the unlabelled string `Failed to create session: <CoreError Display reason>` (`error.to_string()`, never `diagnostic()`), such as `Failed to create session: session directory '/abs/cwd/missing' cannot be accessed: No such file or directory (os error 2)` (`AGT-API-03`, `AGT-API-09`, `PROTO-API-12`).

In rcode CLI TUI, the client prepends its own label and displays that row as `[you · tui] Failed to create session: session directory '/abs/cwd/missing' cannot be accessed: No such file or directory (os error 2)`; Plain uses `[you · cli] ...`. The bracket label is never part of wire `content` (`CLI-API-06`).

`/new --role` completion lists configured main-eligible role names with descriptions from the controller, independent of focus. Unknown or ineligible roles are rejected before creating a session.

```text
/new Sprint notes
/new --dir ./work Sprint notes
/new Sprint notes --dir ./work
/new --role scout Sprint notes
/new -r scout --dir ./work Sprint notes
/new -d "./work notes" "Sprint notes"
/new -- --dir is part of the title
/session ls
/session ls current
/session ls all
/session sw sess-1
/session rm
/session rm confirm
/session rm sess-1 confirm
/session rm "confirm" confirm
/workspace mv "/old path" "/new path"
/session mv sess-1 "./target workspace"
```

`/session rm` without an argument only warns. `/session rm confirm` targets the focused session; with an explicit ID, the exact ID must precede the final case-sensitive `confirm`. `/session rm "confirm" confirm` therefore targets a session whose ID is `confirm`.

An invalid explicit target is never replaced with the focused session, and confirmation prefixes or alternate argument orders are not accepted.

When a live session is closed, `session.closed` reports only that live-state change; it does not confirm stored-data deletion. If deletion then fails, no `session.deleted` event is published. A stored-only session can be deleted without `session.closed`.

The CLI changes known-session state, cached metadata, transcript, and focus only from accepted owner-published lifecycle events. `/new` focuses only on the `session.created` event correlated to that invocation.

Returned IDs, `CommandOutput.content`, `is_error`, `extra`, direct results/errors, and publication receipts are inert informational data, not lifecycle evidence or triggers for follow-up actions. Plain text may still be displayed as inert output (`AGT-API-09`, `CLI-API-03`).

### Shared `/config` command

The standard chatbot and daemon include the optional `rcode-config-command` extension, which registers the same `/config` caller-bound command and grammar. The command is available in the chatbot and through daemon `command.list`, `command.complete`, and `command.execute` on every accepted connection. The daemon does not add a separate configuration-editor JSON-RPC method: use its shared command APIs.

The command inspects only owner-declared typed public values plus protected names under `Protected settings`, and reports value-free status. It manages a temporary overlay, saves that overlay to the selected TOML file, and requests a configuration reload; saving may require confirmation. Bare `/config` is shorthand for `/config show`.

See [CLI frontend configuration](/configuration/frontend-cli#tui-prompt-completion-and-history) for TUI feedback, path completion, and syntax hints, and the [daemon guide](/presets/daemon) for remote command access.

`/config reload` is the shared explicit reload action and transfers the caller's operation context to the Loader; `/reload` is not an alias or command. The daemon's direct `config.reload` JSON-RPC method remains unchanged.

Without Loader, `/config reload` returns fixed unavailable feedback. Status is value-free, and `/config show` is not a raw configuration dump.

`/config show [path] [options]` selects verified registered keys by complete decoded path-segment prefix, including the exact key and all registered descendants, and accepts one optional trailing separator outside quotes for inspection only. Optional `--source` (now including `project-shared`/`project-local`), `--apply`, `--pending`, `--origin`, `--default`, and `--effective-origin` filters combine with the path and each other using AND; see [configuration loader filtering](/configuration/config-loader#filtering-config-show) for accepted values, source flags, and pending versus restart. `show` and `status` also accept `--scope global|workspace` to select the read `ConfigScope` bound to the focused Session's canonical persisted directory.

`set`, `unset`, and `save` accept `--target project-shared|project-local` (put it before `set`'s raw TOML value) to stage into or persist that workspace's project `Temp` bucket; omitting it keeps Global `Temp` behavior and `--scope` never redirects writes. Project writes require `FieldScope::Workspace` and flat trust grants managed by user-only `/trust` (`/trust`, `/trust list`, `/trust grant <permission> [directory]`, `/trust revoke <permission> [directory]`, ordinary `SharedCommand` only when WTR is composed, never from model text). Project save confirmations repeat the exact `--target` on the same Session; mismatches keep the original preview and generation armed. Fresh session creation trust summaries appear once in the focused transcript (`[workspace] Trust: ... · Manage with /trust`), never from a broadcast. See [workspace `/config` and `/trust`](/configuration/frontend-cli#workspace-config-trust-and-notices).

Show output groups rows by TOML parent section with escaped keys and effective values on assignment lines, leaving one blank line after each group heading and between protected TOML sections; scalar assignments stay consecutive.

Tables and arrays of tables in an assignment or annotation become unnumbered `<table>` and `<array of tables>` markers followed by nested Markdown blockquotes (one level deeper per descent) with full escaped TOML section paths and one `[[path]]` section per table-array element in order.

Gray view/source labels use only independently proven flags; scalar arrays stay inline and empty collections are preserved.

In the TUI, headings are muted blue-gray, keys are bold lavender, strings green, numbers orange, booleans purple, values are subdued, and annotations are gray `(default: …; apply: …; source: …)`, distinguishing apply and source in blue tones.

`pending` (the accepted desired value for an admitted restart difference) and `origin` (the next lower supplying layer's value, omitting implicit built-in defaults and absent layers) are private inspection annotations shown only when applicable.

Private inspection opts into `Presentation.quote_blocks = true`; nested blocks keep leading Markdown `> ` markers in plain content and RPC, render with muted bars in the TUI, and the boolean is omitted from wire JSON when false. Withheld and absent states stay withheld or absent without inventing effective values.

Settings are public by default inside each owner's declared typed schema; an owner may explicitly hide a named field or an entire subtree. Declared hidden fields/subtrees and unrecognized paths are grouped under `Protected settings`.

Leaf names are displayed as `key = <hidden>` under their TOML parent section, while an opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node. Visibility is decided by the registering owner alone, never hardcoded by the shared configuration layer or a domain-specific rule.

For dynamic collections the owner instantiates its schema under independently authorized public identifiers and shows typed members only at the static owner key; excluded members are not revealed and do not affect public values.

An excluded provider credential supplied through `!command` does not hide the public `llm_providers.providers` map, while selected public inputs whose own evidence is command-tainted or unproven remain withheld.

Secrets, provider headers, opaque subtrees, and rows with hidden or unproven source evidence are withheld; prompt and template literals are public for private inspection even when personally sensitive; inspection never executes `!command` or displays command text or results. Unknown or unsafe paths produce fixed value-free feedback.

The same selector and protected policy apply with or without the Loader; without Loader, only owner-attested built-in defaults can be shown. Plain output carries the same content without color styling.

For example, where the selected composition declares these settings:

```text
/config show
/config show llm_providers.providers
/config show agent_runtime
/config show agent_runtime.
/config show 'providers."a.b"'
```

The prefix form `/config show agent_runtime.` matches the same verified segment prefix as `/config show agent_runtime`; trailing separators are accepted only by show and do not expand `/config set` or `/config unset`. Illustratively, output has TOML-style sections with annotations such as:

```text
[agent_runtime]
default_provider = "openai"  (default: "openai"; apply: new session; source: file)
default_model = "gpt-4o-mini"  (default: "gpt-4o-mini"; apply: new session; source: file)
default_thinking_level = "default"  (default: "default"; apply: new session; source: file)
max_retries = 3              (default: 2; apply: next turn; source: environment; origin: 2)
system_prompt = "Review the diff and summarize it."  (default: none; apply: next turn; source: file)

[llm_providers]
providers = <table>  (default: {}; apply: next use; source: file)
> [llm_providers.providers]  (effective: file)
> > openai = <table>
> > > [llm_providers.providers.openai]  (effective)
> > > kind = "openai"
> > > models = <array of tables>
> > > > [[llm_providers.providers.openai.models]]  (effective)
> > > > id = "gpt-4o-mini"
> > > > tool_calling = true

[frontend.daemon]
transport = <table>  (default: <table>; apply: restart; source: file)
> [frontend.daemon.transport]  (effective: file)
> type = "tcp_loopback"
> port = 7878
schedules = <array of tables>  (default: []; apply: immediate; source: file)
> [[frontend.daemon.schedules]]  (effective: file)
> id = "hourly-check-in"
> session_id = "replace-with-an-existing-session-id"
> interval_secs = 3600
> prompt = "Summarize recent activity."
> enabled = true

Protected settings:

[llm_providers.providers.openai]
api_key = <hidden>

[llm_providers.providers.openai.extra_headers]
<hidden>
```

`/config status` is value-free and lists only authorized public names and their visible counts for pending restart-required settings, unsaved overlay entries, and saved-but-masked entries, with a fixed notice independent of hidden membership and no expansion of hidden or dynamic names.

Its source-participation hint is generic (`none`, `present`, or `unknown`) and includes no source name, path, environment variable name, or value; unknown provenance is not treated as `none`.

A confirmable save preview lists all staged paths and the masked subset. Private diagnostics may identify the affected field or rule, source category, and owner guidance, but not configuration values, `!command` output, or raw underlying errors. Validation failures preserve the owner's `ConfigDiagnostic` in both private text representations.

These replies remain private to the invoking CLI or daemon connection and do not copy their paths, values, or previews into global notifications. A reload rejection instead reports the same actionable owner `ConfigDiagnostic` once to all subscribers through existing global and private feedback.

A custom composition without the extension has no `/config` command; with the extension but without Loader, only owner-attested built-in defaults can be shown and status, editing, saving, and reload are unavailable.

Accepted edits form one process-wide overlay above environment values, not a per-session or per-connection draft. Every accepted daemon connection, whether from a configured listener or an injected stream, can use the shared command and save the complete accepted batch, including changes made by other callers.

The daemon does not authenticate peers; expose its endpoints only to processes you trust.

`/config set` rejects newly supplied executable `!command` values. Existing executable string sources are still resolved during startup and reload, and may be resolved again while a `set` or `unset` candidate is built.

Inspection and saving do not run the resolver; saving writes the accepted overlay to the active selected TOML file but does not reload it.

For `set` completion, the static `config_values` syntax source keyed by the decoded path offers only owner-approved typed syntax: `true`/`false`, paired quotes with the cursor placed inside, explicitly allowed quoted enum choices, and paired brackets with matching array element suggestions.

Completion preserves surrounding quotes, spaces, suffix text, and quoted commas, places the cursor inside empty pairs using the candidate's relative `cursor_offset` when present, and never supplies actual configured values, dynamic state, inferred schemas, or dynamic collection members (provider IDs, role names, or schedule entries).

Path completion for show and unset advances one decoded dotted component at a time; exact eligible leaves carry their owner's static purpose description and branch stops carry navigation help only.

CLI save confirmation remains private to the invoking CLI instance. On the daemon, a confirmable `/config save` preview has no wire token: after its full response is flushed, the same connection receives a private reliable `command.confirmation_ready` notification whose `params.request_id` is the preview request's JSON-RPC ID.

Wait for that notification, then send `/config save confirm` as ordinary `command.execute` input on the same connection; no event subscription is required. The request ID is correlation only, and an admitted mutation's `operation_id` is not confirmation authority.

Without the configuration loader, `/config show` may display only built-in defaults explicitly attested by their owners. Status, editing, saving, and reload are unavailable; there is no raw-snapshot fallback.

This behavior applies only when `rcode-config-command` is included. A custom composition without that optional extension has no `/config` fallback; the command is absent rather than synthesized by the CLI or daemon (`CCM-API-01`).

In the CLI, `/config` input is never echoed. History policy is narrower than syntax validity: path-bearing `/config show` and `/config unset` forms are persistent only when the decoded path is an exact verified safe leaf; a show prefix selector or trailing separator is process-only unless it names an exact safe canonical leaf.

`/config set` and malformed or ambiguous editor input are process-only. `/config reload` is eligible for both histories without echo. See [CLI input history and privacy](/configuration/frontend-cli#cli-input-history-and-privacy).

The Loader's extension warnings are global `operation.message` notifications. `config.extension.conflict` reports conflicting extension fields with sorted public conflict paths only.

`config.extension.restart_rejected` is an internal background warning after a successful pass with rejected restart-violating extension contributions, with no operation ID, paths, values, owner IDs, or raw errors.

Startup conflict publication is deferred until `run`; later subscribers receive no replay. See [operation-message notifications](/configuration/frontend#operation-message-notifications).


### Turn injection

`/inject` is a global shared command registered by `agent_runtime`, not a CLI-local command. It targets the focused live session's root execution by default or an exact live execution with `to <execution_id>`. It never attaches or starts a session. TUI completion for `to ` uses the focused session's live injection targets and inserts full execution IDs.

Bare `/inject` (optionally with `to <execution_id>`) or `/inject list` reads pending entries. Enqueue, pop, and remove are actions with normal outer completion and no `operation.message`.

Text is one shell-like token: quote whitespace. Use `user` or `system` explicitly; ordinary input never implies a system role. `--timeout <ms>` is an unsigned decimal millisecond count accepted only when enqueuing. An omitted timeout adds no deadline and waits for the next claim boundary; `0` interrupts immediately. `pop` withdraws the newest pending entry of that role. `remove` withdraws one matching pending entry by ID; claimed entries cannot be withdrawn.

```text
/inject
/inject list
/inject user "Run the tests after this answer."
/inject system "Keep the final summary concise."
/inject user --timeout 5000 "Summarize only the changed files."
/inject system --timeout 0 "Stop before the next tool and report status."
/inject to exec-123
/inject to exec-123 list
/inject to exec-123 user "Check the error path too."
/inject to exec-123 system --timeout 1500 "Wrap up after this tool settles."
/inject pop user
/inject remove inj-123
```

Each live execution owns two independent FIFO queues, system before user, claimed together after the model response and all ordered tools settle, even after a final answer. Deadlines interrupt only the current iteration after retained work settles. Pending entries are process-local and never persisted; closure fails undelivered entries explicitly. See [agent runtime](/configuration/agent-runtime#turn-injection-queue) for ordering, timeouts, scope, and provider projection.

The TUI pins the latest three pending root user entries and total count to the bottom of the message area without moving the scroll anchor; it never shows system entries there. Pending entries are not echoed as committed messages.

Render each committed ordinary root user or system injection once with its original role and content in live and replay commit order, including daemon commits, deduplicated by exact target and injection identity. With an empty draft, `Ctrl+P` restores the latest pending root user entry into the editor; a non-empty draft is not overwritten.

Durable background task reports are not pending injections and are never listed, popped, or removed by `/inject`. They keep their own tool projection rather than appearing as committed injection rows.

## Storage, context, and images

Chatbot defaults to workspace-backed JSONL session storage under `<DataRoot>/workspaces/<uuid-v4>/sessions/<id>/` (`~/.rcode/workspaces/<uuid-v4>/sessions/<id>/` under the default data root), including `session_data.jsonl` for session-scoped small data. Each UUID root binds a canonical path in `metadata.json`; legacy `<DataRoot>/local/sessions/` trees are never read, migrated, or deleted.

`rcode-data-store` provides the root `DataStore` and fixed `shared`/`local` subtrees with no `[data_store]` TOML section, and there is no global checkpoint, snapshot restore, or migration. Session data is deleted with its session and never copied by history forks.

Context management adds `/context`, `/compact`, `context://` virtual files, image normalization, and automatic usage-threshold and provider-overflow compaction enabled by default. It registers five independent context status keys; the removed `{context}` has no alias, and the default status bar does not include them. Compose them in a custom template, for example `{context_used_tokens}/{context_window_tokens}`. Without this extension, text-only operation continues and image requests fail explicitly.

`/attach <path>` stages a local image for the focused live session; `/attach --clear` discards it. Staging is consumed only after matching session and turn acceptance, so a rejected submission keeps the batch. The runtime accepts single-frame PNG, JPEG, and WebP up to its limits and fails oversized or malformed batches atomically. See [context images](/configuration/context-management#images).

## Interrupts and shutdown

In the plain line-oriented CLI, `Ctrl+C` sends `SIGINT`: if a turn is running in the focused session, the CLI cancels that turn and stays open; if idle, the interrupt requests a graceful shutdown instead.

In TUI mode, the default `Ctrl+C` binding first clears a non-empty draft without interrupting. When the draft is empty, it cancels the focused session's active turn, or requests graceful shutdown if idle.

`/exit` (also available as `/q`), end-of-file (EOF) on stdin, and `SIGTERM` also request graceful shutdown. In TUI mode, the default `Ctrl+Q` binding requests the same graceful exit. Graceful shutdown drains owners within 30 seconds so they flush their own state, then allows five seconds for remaining run tasks after cancellation; there is no checkpoint commit.

After a cancelled turn settles, the session returns to idle. Nothing retries it automatically, at cancellation or after a restart; use `/retry` when its latest request is eligible.

## Recovery and explicit retry

Startup never automatically retries an interrupted turn, resumes a child, or replays dispatched work.

After a turn is cancelled or fails at a proven safe boundary (a timeout is not proof by itself while a model or tool effect remains in flight or unproven), `/retry` explicitly retries the latest interrupted request in the focused live session.

It succeeds only when the request is proven retryable. Each of the following is rejected before dispatch:

- completed or short-circuited turns;
- iteration-ceiling or retry-budget exhaustion (`agent_runtime.max_retries`);
- unknown tool effects or uncertain descendants;
- unsafe phases;
- history mismatches;
- busy or stored-only sessions;
- unverified recovery state.

`/retry` takes no input, appends no duplicate user message, never reruns previously dispatched tool calls, and starts a new execution with a fresh turn ID and journal record under normal turn lifecycle, cancellation, and source correlation.

Exception to retry-budget exhaustion: after an explicit session model change, `/retry` can still admit a root retry with `max_retries > 0` and remaining iterations when both the explicit model snapshot and effective candidate list differ from the last execution and all non-budget safety gates pass. It dispatches with the new candidates and sets remaining budget to `max_retries - 1`. Config-only reloads, candidate-only changes, `A → B → A` reversions, immediate repeat `/retry` calls, snapshot-less legacy records, and child retries never refill budget (`AGT-API-04/05`).

Each input-free retry retains trusted provenance to the original input anchor, keeps that attempt's own display anchor and metric identity, and is preserved across later attempts, continuation tasks, and replay. `turn_id` remains a caller correlation label, including legacy or repeated values; `record_id` identifies each execution.

Rejection is reported as private feedback without changing the conversation transcript; CLI input recall is separate from conversation history.

The CLI has no slash command for resuming subagents. The model continues a registered child through the `resume_subagent` tool: supplying `task` continues the child's conversation even after a completed turn, while omitting `task` requests the same safe interrupted-request retry. Legacy unnamed children remain resumable by ID and are never renamed.

The tool is available only while the matching subagent switch is enabled for the child's original launch kind. See [Agent runtime](/configuration/agent-runtime#recovery-and-explicit-retry) and [Tool runtime](/configuration/tool-runtime#resuming-a-child) for preserved child context and switch rules. `/subagent` inspection remains read-only.

## TUI keybindings

The default bindings are:

| Key | Action |
| --- | --- |
| `Enter` | Submit the current input. |
| `Shift+Enter` | Insert a newline (`newline`); defaults to `Enter` if `submit` is set to something other than `enter` or `return`. |
| `Ctrl+C` | `clear_input` clears a non-empty draft first. If the draft is empty, `cancel_turn` cancels the focused session's active turn or requests graceful shutdown when idle. |
| `Ctrl+P` | `pop_injection`: with an empty draft, withdraw the latest pending root user injection for the focused session into the editor; with a non-empty draft, prompt to clear it first without withdrawing. |
| `Ctrl+Q` | Request a graceful exit. |
| `Ctrl+N` | Focus the next known session. |
| `Up` / `Down` | Navigate input history; while the completion popup is open, move through candidates. |
| `PageUp` / `PageDown` | Scroll the transcript up or down. |

For a TUI-enabled build, customize these bindings in `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root, or the explicitly selected file) under `[frontend.cli.keybindings]`:

```toml
[frontend.cli]
enable_mouse_scroll = true

[frontend.cli.keybindings]
submit = "enter"
newline = "shift+enter"
clear_input = "ctrl+c"
cancel_turn = "ctrl+c"
pop_injection = "ctrl+p"
next_session = "ctrl+n"
scroll_up = "pageup"
scroll_down = "pagedown"
quit = "ctrl+q"
```

Key chords support single characters, `f1` through `f12`, arrow keys (`up`, `down`, `left`, `right`), and named keys such as `enter`, `esc`, `tab`, `backspace`, `delete`, `insert`, `home`, `end`, `pageup`, `pagedown`, and `space`.

Add `ctrl`, `alt`, or `shift` modifiers with `+`, for example `ctrl+s` or `alt+left`. The aliases `control`, `option`, and `opt` are also accepted for modifiers.

Keybindings run in two priority tiers: `clear_input` runs first and clears a non-empty draft; `cancel_turn`, `quit`, `submit`, `newline`, `pop_injection`, `next_session`, `scroll_up`, and `scroll_down` are in the second tier.

Actions in the same tier must use distinct chords; chords may be shared across tiers. By default, `clear_input` and `cancel_turn` both use `ctrl+c`.

The TUI keybindings are available only when the binary is built with `--features tui`. See the [presets overview](/presets/) and [lifecycle guide](/guide/lifecycle) for shared preset behavior.

### Prompt completion and history

The TUI provides floating slash-command completions and hints above the prompt, using compact grammar-generated syntax with descriptions from the shared descriptors.

`/help` shows complete alternatives: multi-alternative commands put the visible name, aliases when applicable, and summary on one group heading followed by indented full usage alternatives, while single-form commands retain one line. Plain mode has no interactive completion.

Type `/` to browse commands, then press `Tab` to complete the selected candidate; after `/session sw ` or `/session rm `, `Tab` can complete a known session ID, and `/session rm ` offers the focused-session `confirm` form.

After an explicit ID, completion can offer the required final `confirm`. Session IDs may be shortened in candidate labels, but the inserted ID is always complete.

`/session ls` opens its result in the scrollable popup. While the popup is open, `Up` / `Down` selects candidates and `Esc` dismisses it. Use `Shift+Enter` (`newline`) to enter multi-line prompts.

With the popup closed, `Up` / `Down` first move between input lines, then navigate input history and restore an unsent draft when moving past the newest entry. Each session has its own transcript, and focusing or switching sessions loads its persisted history; `PageUp` / `PageDown` browse the focused session's transcript.

Input history is separate from each session's stored conversation transcript. In both CLI modes, ordinary prompts and commands default to persistent history and submitted-input echo; `history_file` stores only inputs eligible for persistent history. `/config` inputs are never echoed.

Valid `/config`, `/config show` without a path, `/config status`, `/config reload`, and pathless `/config save` or `/config save confirm` forms may enter both histories.

A path-bearing `/config show <path>` or `/config unset <path>` form is persistent only when its decoded path is an exact verified safe leaf; a show prefix selector or trailing separator is process-only unless it names an exact safe canonical leaf. `/config set`, including its raw TOML value, and malformed or ambiguous editor input are process-only.

Process-only inputs remain recallable during the process but are excluded from history files and other persisted state, so a sensitive live or recalled draft may still be visible to someone viewing the terminal.

Terminal and operating-system echo, scrollback, and history are outside rcode's control. See [CLI input history and privacy](/configuration/frontend-cli#cli-input-history-and-privacy) for import, recovery, and `/config save` details.

On TUI startup, `rcode` enables Kitty keyboard disambiguation (`DISAMBIGUATE_ESCAPE_CODES`), so terminals supporting the Kitty keyboard protocol—such as Kitty, Ghostty, WezTerm, Alacritty, iTerm2 with CSI-u, and Windows Terminal—can distinguish `Shift+Enter` from `Enter`.

If your terminal or multiplexer does not forward modified `Enter` chords (for example, macOS Terminal.app or `tmux` without `extended-keys`), rebind `submit` (for example, `submit = "ctrl+s"`), which automatically defaults `newline` to `"enter"`, or set an explicit chord for `newline`.

Mouse-wheel transcript scrolling is optional and disabled by default. Set `enable_mouse_scroll = true` in `[frontend.cli]` to enable it; the setting hot-reloads.

Result-frame verbosity in the TUI is set with `tool_result_mode = "hidden" | "brief" | "full"` (default `"brief"`) in `[frontend.cli]`; it hot-reloads, and `show_tool_output` remains the master switch. Use `/toolresult` in the TUI to choose a mode or cycle; the override lasts until a newer effective configuration version.

For optional terminal-native mouse selection examples, see [Terminal-native mouse selection](/configuration/frontend-cli#terminal-native-mouse-selection).
