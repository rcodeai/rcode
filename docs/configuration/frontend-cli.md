---
title: CLI Frontend Configuration
description: Configure the interactive CLI, its history, terminal output, TUI behavior, and keybindings.
---

# CLI frontend configuration

Use `[frontend.cli]` to adjust the interactive chatbot prompt, local history, terminal output, and TUI behavior. The table supports partial TOML overrides, and **all settings in this section hot-reload**. Omitted values keep their defaults.
Shared TUI status-bar and turn-footer templates are configured in `[frontend]`; see [shared frontend configuration](/configuration/frontend).

<ConfigSectionTable section="frontend.cli" />

When omitted, `local_state_dir` defaults to `<DataRoot>/local` (`~/.rcode/local` under the default data root), while `history_file` is unset unless configured. Both fields use `ExpandHome` path resolution, expanding a leading `~/` from the process home, and are hot-reloadable.

## TUI keybindings

`[frontend.cli.keybindings]` is available only in builds compiled with `--features tui`. The table supports partial overrides; omitted actions retain these defaults:

| Setting | Default | Action |
| --- | --- | --- |
| `submit` | `"enter"` | Submit the current input. |
| `newline` | `"shift+enter"` (`"enter"` if `submit` is neither `"enter"` nor `"return"`) | Insert a newline in the prompt. |
| `clear_input` | `"ctrl+c"` | Clear a non-empty draft input without interrupting. |
| `cancel_turn` | `"ctrl+c"` | Cancel the focused session's active turn. |
| `pop_injection` | `"ctrl+p"` | With an empty draft, withdraw the latest pending root user injection for the focused session into the editor. With a non-empty draft, prompt to clear it first without withdrawing. |
| `next_session` | `"ctrl+n"` | Focus the next session. |
| `scroll_up` | `"pageup"` | Page the currently visible scrolling surface up. |
| `scroll_down` | `"pagedown"` | Page the currently visible scrolling surface down. |
| `quit` | `"ctrl+q"` | Request a graceful exit. |

Write each binding as optional modifiers followed by one key name, separated by `+` (for example, `ctrl+shift+x` or `alt+left`). Modifier names are case-insensitive:

- Control: `ctrl` or `control`
- Alt: `alt`, `option`, or `opt`
- Shift: `shift`

Supported key names are any single-character key; `space`; `enter` or `return`; `esc` or `escape`; `tab`; `backspace`; `delete` or `del`; `insert` or `ins`; `up`, `down`, `left`, or `right`; `home`; `end`; `pageup` or `page-up`; `pagedown` or `page-down`; and `f1` through `f12`.

Keybindings run in two priority tiers. `clear_input` has highest priority and clears the draft only when it is non-empty. The second tier contains `cancel_turn`, `quit`, `submit`, `newline`, `pop_injection`, `next_session`, `scroll_up`, and `scroll_down`.

Actions in the same tier must use distinct chords, but chords may be shared across tiers. By default, `clear_input` and `cancel_turn` both use `"ctrl+c"`: a non-empty draft is cleared first, while an empty draft lets `cancel_turn` run.

Empty, unsupported, or same-tier duplicate bindings make a configuration candidate invalid; on reload, rcode keeps the active bindings. The `newline` default is `"shift+enter"` unless `submit` is overridden to something other than `"enter"` or `"return"`, in which case it is `"enter"`.

For build instructions and the plain CLI/TUI distinction, see the [chatbot preset guide](/presets/chatbot).

```toml
[frontend.cli]
prompt = "rcode> "
history_file = "./.rcode-history"
enable_syntax_highlighting = true
show_subagent_tree = true
show_tool_output = true
tool_result_mode = "brief"
enable_mouse_scroll = false
show_thinking = false

hidden_notifications = []
notification_grouping = "all"
merge_notifications = true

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

## TUI notification grouping

`notification_grouping` affects spacing in the TUI transcript only. Visible `operation.message` rows are global notifications regardless of severity; other notice and error blocks, including replayed blocks, are normal notifications.

Visibility filtering happens first, including `hidden_notifications` for operation-message kinds. The four values group adjacent eligible notifications as follows:

- `global` (default): adjacent global notifications.
- `normal`: adjacent normal notifications.
- `all`: adjacent global and normal notifications, including mixed pairs.
- `none`: no adjacent notifications are grouped; each is a separate group.

Notifications outside the selected category remain individual groups. Group members have no generated blank between them. Add one generated blank where a group meets other visible content or another group; the final group has one trailing blank, with no synthetic leading blank at the start.

Grouping changes generated spacing only: it preserves authored blank rows, message content, order, colors, and the reading anchor. A hot-reload change immediately reprojects retained TUI rows while preserving the reading position. It does not alter filtering or retention, result-overlay layout, Plain output, or daemon delivery.

For example, set `notification_grouping = "all"` to group adjacent notifications across both categories. (`CLI-API-02`, `CLI-API-07`.)

## TUI notification merging

`merge_notifications` is a strict boolean defaulting to `true`. It affects TUI operation notices only and works independently of `notification_grouping`, including when grouping is `none`.

Each TUI operation notice captures its local receipt time once and prefixes its first line with a gray 24-hour `HH:mm:ss `, unchanged on redraw. After visibility filtering and before spacing and wrapping, each maximal sequence of visible notifications forms one region. Only visible non-notification content ends a region; normal notices and errors remain unchanged and neither create nor split a region.

When `merge_notifications = true`, operation notices with identical rendered label, complete body, kind, and status appear once per region in the first occurrence's position with the last occurrence's receipt time. Timestamps are excluded from equality. For more than one occurrence, a separate gray ` (Nx)` span is appended with the decimal total. When `false`, each original notice is displayed with its own time. Label and body styles, source notices, and folded members' anchors are preserved.

Both `merge_notifications` and `notification_grouping` are hot-reloadable and immediately reproject retained TUI rows while preserving the manual reading position. Changing `merge_notifications` does not alter filtering, grouping spacing, timestamps, or retention, and Plain output and daemon delivery are unchanged. (`CLI-API-02`, `CLI-API-06`, `CLI-API-07`.)

Transient session errors and turn notices render in TUI as `[session · <source>] <message>`, where `<source>` is `llm` or `turn`, using the global notification prefix/body palette and Markdown rules. The same projection applies to child LLM errors in subagent inspection (`CLI-API-06`).

Session labels are local TUI presentation only: they never publish a global message or make session content eligible for `hidden_notifications` or global kind filtering, and Plain text is unchanged. For global `operation.message` rows, wire `content` is an unlabelled owner summary and rcode CLI prepends its own local `<label>` followed by one ASCII space (`CLI-API-06`, `PROTO-API-12`).

CLI computes `<label>` from trusted `OperationSource`: self TUI `[you · tui]`, self Plain `[you · cli]`, other clients `[tui #<identity>]`, `[cli #<identity>]`, or `[rpc #<identity>]`, and automated/internal sources `[file watcher]`, `[signal]`, or `[internal]`. Failed and Cancelled rows use error styling and global notification grouping (`CLI-API-06`, `CLI-ACC-22`).

```text
[you · cli] Failed to compact context: incremental summary needs more completed conversation history
[you · tui] Failed to compact context: native compaction is unavailable for manual requests; incremental summary needs more completed conversation history
[you · tui] Failed to create session: session directory '/work/missing' cannot be accessed: No such file or directory (os error 2)
[session · llm] provider request failed
[session · turn] turn cancelled.
```

Choose an existing directory for `/new --dir`; missing directories are never created (`AGT-API-03`). In the examples above, the leading `[you · …]` label is rcode CLI's local rendering, never part of wire `OperationMessage.content` (`CLI-API-06`, `AGT-API-09`).

## Thinking display

Some providers can return readable reasoning text (thinking) separately from answer text. TUI builds retain that text in the per-session transcript, including for background sessions and turns that are still running, and they restore completed thinking when a stored session is reopened.

The plain line-oriented CLI does not display thinking.

With `show_thinking = false` (the default), each turn that produced thinking shows one `thinking` hint, no matter how many streamed fragments or model calls contributed.

With `show_thinking = true`, the TUI renders the retained text literally as it arrives. Changing the setting applies immediately to retained live and replayed content.

When a successful response includes completed readable thinking, rcode saves it with the assistant message as display-only history metadata: the reserved `thinking_display` field records the generating turn ID and the thinking text.

Because it belongs to the message, it is preserved by stored conversation history and visible to history readers and to subscribers of the completed-response event.

It is not a separate output or transcript record, and the completed-response event does not add a second copy to the live transcript.

When the TUI reopens a stored session, it seeds replayed thinking from valid `thinking_display` metadata before the associated answer and applies the current `show_thinking` value and any temporary `/thinking` choice.

Only completed responses that were stored can be restored; streamed fragments from unfinished, failed, or otherwise uncompleted attempts are not recoverable, and messages with missing, malformed, or empty metadata show nothing. Replay uses the stored turn ID to group thinking and does not reconstruct the original order of stream fragments.

Thinking is display-only. The runtime strips `thinking_display` from request-message copies before the `LLM_BEFORE_REQUEST` hook and the provider request, so it is never sent back to the provider or used as provider-native continuation state.

Provider-native signatures and `redacted_thinking` blocks are not rendered as readable thinking; when an adapter returns them in native continuation, they may be retained separately in the `provider_continuation` payload.

The setting does not change the model, the requested reasoning effort, request encoding, or conversation context. Neither the hint nor the thinking text enters the generic output hook or the daemon output relay. Live thinking retention remains subject to the normal transcript retention limit.

Native provider continuation is separate from thinking display: `show_thinking` never renders the opaque `provider_continuation` payload.

When a supported adapter returns native payload, it remains attached to the assistant message in history and completed-response events, and may contain sensitive provider-returned data.

It follows existing history persistence behavior. `LLM_BEFORE_REQUEST` receives message copies without `provider_continuation`, and `LLM_AFTER_RESPONSE` does not receive the native envelope.

### `/thinking` command

In TUI builds, `/thinking on` expands retained thinking and `/thinking off` collapses it back to the hint. Bare `/thinking` toggles the current display preference.

The command accepts no argument or exactly `on` or `off`; invalid or surplus arguments print usage without changing the preference. It works while a turn is active, affects only the current frontend instance, and never writes configuration; it is not available in the plain CLI.

The `/thinking` choice is temporary. Whenever rcode applies a newer effective configuration version, the configured `show_thinking` value replaces the temporary choice, even if `show_thinking` itself did not change.

Rejected reloads and reloads that apply no new effective version (an `Unchanged` result, or a pending-only `Partial` with no effective change) leave the temporary choice in place. Set `show_thinking` in configuration to persist a preference across such reloads and restarts.

## Tool presentation

Tool activity in the focused session is rendered from display-only `ToolPresentation` snapshots (`PROTO-API-13`), both while a turn runs and when a stored session is reopened (`CLI-API-10`).

Background tool calls produce two independent presentations. The original invocation row settles as a terminal `backgrounded` acknowledgement with no final result or callback. Its terminal report renders once as a separate tool block with its own execution identity, original call, true result, and callback frame, using the resolved background description as its title; replay does not add a duplicate `[system]` row.

When a settled wait consumes terminal background reports, render each matching report once immediately after that wait in persisted `consumed_report_execution_ids` order and before the batch footer, in live, replay, and child views. Late arrivals reproject into that group without delaying the footer; unmatched reports remain independent, and history and metrics stay unchanged.

Each invocation has a stable `execution_id`; updates replace its single TUI row or block in place by increasing `revision`, and a terminal snapshot seals it. Presentation state is display-only: it never changes tool execution, model-facing results, hooks, or feedback ownership.

Raw canonical tool output is never inserted into the transcript by a presentation mode. It remains available only through explicit inspection: `/tools <execution_id>` in the CLI or `session.tools.view` on the daemon. Visible content comes from a live provider preview and an optional final Markdown frame.

### Display modes

| Mode | Display |
| --- | --- |
| `inline` | The tool's declared detail policy is direct: the header and summary are shown without a collapsible body, and a nonempty callback result still renders as a framed Markdown result below the tool. |
| `collapsible` | Generic default when a tool declares no presentation hints. The header and summary stay visible, while canonical detail is available on demand through explicit inspection. Failed calls keep a bounded single-line failure reason in the summary without showing the full raw output automatically. |
| `stream` | Intended for live updates. A provider-pushed preview (bounded to 4096 Unicode scalar values) replaces prior preview content while running; the final result is optional Markdown below the tool. |
| `reference` | Links to typed child detail without repeating any bridge body. Child references resolve only through `/subagent` or daemon `session.subagents.view`; missing detail remains explicitly unavailable. A running reference may carry a live child preview. A failed reference still shows its bounded failure reason even when no child link was established. |

Statuses are `running`, `succeeded`, `failed`, `cancelled`, `outcome_unknown`, and `backgrounded`. `outcome_unknown` is a display-only terminal state for interrupted work whose outcome was not observed; it does not fabricate a raw completion event or metric. `backgrounded` is the terminal acknowledgement for an invocation transferred to background execution.

Confirmed failures with a matching error result show a bounded, terminal-safe single-line reason in the summary in every mode, including `reference` and failed references that never established a child link. It is shown once per block: the TUI omits the duplicate from the header only when the same reason is present in the rendered visible result body, while hidden or unavailable results, a clipped-away brief reason, and a missing start preserve the header reason.

Plain prints it once in the terminal summary; cancellation, unknown outcomes, and missing results do not invent reasons. The full stored error remains in explicit detail and is not duplicated in notifications.

Legacy rows without the trusted reason marker use the shared generic failure projection; never recover a direct or virtual failure reason by parsing result text.

`truncated` marks a bounded canonical detail. The TUI renders a known tool duration as seconds with three decimals and a ` s` suffix; elapsed time is subdued. In TUI headers, visible live `running` executions show a one-cell Braille spinner at 100 ms intervals. The animation timer advances only while at least one running marker is visible; replay and terminal rows are static.

Status markers are `✓` (succeeded), `✗` (failed), `⊘` (cancelled), `↪` (`backgrounded`), and `?` (`outcome_unknown`); non-success statuses retain explicit text.

Each header shows the tool name once: a missing title or one equivalent to the tool name ignoring case adds no separate title, while a distinct nonblank provider title appears immediately after the marker followed by the actual tool name separated by ` · `. Redundant summaries equal to the tool name, title, or status, or duplicating a visible failure reason, are omitted.

Show distinct intent, tool name, status, and existing execution annotations first, then the separate compact `target`, then any result suffix at the very end, omitting missing parts. For example, `Update docs · edit · succeeded · …/src/main.rs` is a valid header. A `read` target includes requested bounds, such as `…/src/main.rs:10@301-600`, `…/src/main.rs:10-`, or `…/src/main.rs:-20`; equal endpoints collapse and omitted endpoints stay open.

For `read`, `write`, and `edit`, the original requested target is separate from the title; a distinct provider title stays before the tool name, and a missing title or one equivalent to the tool name ignoring case adds none. When no distinct provider title exists, the original invocation description becomes the title. Preserve targets for running, failed, completed, and replayed tools even when bodies are hidden; child and background reports keep the same target.

Syntactic `prefix://` targets (including reserved or unregistered schemes, with Windows drive precedence) keep the original `prefix://` and, when more than three slash-separated suffix segments exist, the first two and last with `…` between them. `mem://project/docs/archive/notes/today.md` shows as `mem://project/docs/…/today.md`; at most three segments stay unchanged. Targets are terminal-safe single-line text under the title budget, omitted when absent, and never reconstructed from a legacy title or abbreviated in actual paths or contents.

Moves show `source → destination`, compacting each endpoint by these rules, and multiple targets show the first plus `+N` in request order. Use only parsed path fields, never file contents, and keep the normal fallback when no target is available. Targets convey no execution or authorization authority and use safe plain display values.

The marker, bold title and tool name, and bold status use state colors: accent for running, blue for `backgrounded`, green for success, red for failure, gray for cancellation, and yellow for unknown. Summaries stay neutral and elapsed time subdued.

Spinner frames are local paint only and do not change transcript identity, wrapping, history, Plain output, or daemon events.

### Live provider previews

A tool can push a transient preview for its invocation through `ToolPresentationHandle::set_preview`. `ToolPreview` contains `title`, `message` (plain text), `max_lines` (1–32 visual rows), and `kind` (`status`, `thinking`, `answer`, or `tool`).

The producer keeps the combined title prefix and message tail within 4096 Unicode scalar values and clamps `max_lines`. Unchanged or sealed updates are suppressed; previews are revisioned replacements, never synthetic raw chunks. The preview is cleared on settlement, cancellation, or ownership loss.

Clients use different colors for title and message. Prioritize the single-line title, truncating its end with an ellipsis only if necessary. Wrap the message and keep the latest rows within `max_lines`, marking a clipped beginning with an ellipsis.

Insert `: ` only between a visible title and actual visible message text. If no message text fits, show only the title. Apply these rules at the client's width, not at the producing terminal's width.

Live previews honor `show_tool_output` and thinking visibility. `kind` classifies the preview for visibility: `thinking` previews follow thinking display, while `show_tool_output = false` hides live previews and framed results. Explicit inspection remains available.

A running child reference's preview uses only one latest visible activity from the exact linked child's authoritative session and execution identity, never guessed history, arguments, or bridge text. It stays live-only and is retired when that execution completes or ownership is lost.

Built-in `shell` calls use `stream` and push a bounded `tool` preview. Through the callback they render a language-tagged command fence segment (`max_lines: 4`) followed by a bare output fence segment (`max_lines: 8`) when display provenance exists, or only the bare output segment (`max_lines: 8`) otherwise. `spawn_subagent`, `spawn_custom_subagent`, and `resume_subagent` use `reference` with the launched or continued child's ID.

Other built-ins use exact display choices: `read` adds only a success file-information suffix that distinguishes partial counts from whole-file data and omits unverifiable data. In `hashline` mode it also includes snapshot tags and line numbers.

`write` on disk shows the original requested content as additions only on confirmed success, without reading the old file. On virtual targets it presents only the confirmed value-free status and permitted feedback, never the requested content as a diff; `content_withheld` suppresses content presentation entirely. Only a rewritten disk request receives an original-request label, which is not evidence of actual file contents.

`edit` renders confirmed changes in file order with `-` and `+` lines and nearby context, without per-line numbers or separators between markers and text. Omit file headers and range rows for a single file and single hunk, and separate disjoint hunks by line position. Identify each file once in multi-file results, including both move endpoints. Retain actual target context when rewritten; warnings and partial-failure diagnostics stay distinct, and unapplied changes are never shown.

`edit` uses the engine's editable view, not the compact model preview. Its compact-JSON provider extra under the generic 512 KiB `submit_extra` budget (`PROTO-API-13`) stores only confirmed operations and paths, ordered semantic hunks (old/new locations, typed changes, verbatim lines, EOF state), and diagnostics or omission markers; `render_result` generates all markers, ranges, fences, and Markdown.

`write` and `edit` share a literal-safe `diff` fence with no leading caption or blank row on ordinary success.

`bgtask_list` and `bgtask_get` render canonical output as literal fenced text; `bgtask_wait` and `bgtask_stop` add no frame; remaining built-ins use generic `collapsible`. Display data is bounded provider-extra metadata, excluded from model input, hooks, and canonical output; no formatting is stored.

`write` and `edit` supply an explicit 8-row result hint among the built-ins (`TOOL-API-04`). `shell` supplies 4-row command and 8-row output hints for its two-segment display, or an 8-row output hint in its output-only fallback; other built-ins leave the row budget to the client. Running previews keep separate limits.

### Result Markdown frames

A tool may implement the deterministic display-only callback `Tool::render_result(&self, call, result, extra, hook_rewritten) -> Option<ToolResultDisplay>`; its default is `None`. The unique invocation owner calls it once after hooks, output limits, and batch validation, with the original assistant call, canonical result, optional accepted provider display object, and the framework's rewrite flag. The flag covers live, replay, and background reports; legacy history defaults it to false. Callback failure or panic never changes execution or re-executes tools.

Nonempty returned segments render directly below the tool inside a four-sided frame spanning the transcript width, separated from adjacent rendered segments by dividers, with one space inside each vertical border where space permits. The header sits in the top edge: the corner replaces the status glyph, the title aligns with unframed titles after their glyph and space, and one space separates header text from each horizontal rule where width permits. Status colors apply to text only; corners and rules use the neutral frame color.

Do not frame tools without a result. Apply terminal safety and visibility controls, sanitize Markdown and previews, and wrap result bodies within the inset inside the frame (`PROTO-API-13`). Unframed transcript rows preserve the transcript's outer inset. Frames are local paint only: they never alter identity, history, Plain output, or daemon events.

Each segment carries `format` (`plain` or `markdown`), `text`, and optional `max_lines`; segment objects never emit a legacy `markdown` key. Each `text` is capped independently at 65,535 Unicode scalar values including `[truncated]` and any Markdown fence framing, with no aggregate cap. TUI renders `Markdown` segments through sanitized Markdown and `Plain` segments as inert plain text without markup interpretation. Callback text is never stored; replay resolves the visible provider and recomputes segments through the validated provider callback.

### Result modes, suffixes, and `/toolresult`

`frontend.cli.tool_result_mode` is TUI-only and hot-reloadable: `hidden` suppresses final result frames, `brief` (default) keeps leading wrapped visual rows within the provider hint (default 4, with a visible omission marker on overflow), and `full` shows all available rows. Borders and headers do not count. `show_tool_output` remains the master visibility switch; explicit `/tools` detail stays available.

`brief` counts visual wrapped rows independently per segment, not source lines or characters; each segment's `max_lines` is advisory and never a server-side cut. Each segment keeps its 65,535-scalar cap including `[truncated]`, with no aggregate cap. Mode changes reproject retained and live results across focused and parked sessions plus child inspectors, with no stale caches.

In TUI builds, `/toolresult [hidden|brief|full]` selects a mode explicitly or cycles hidden → brief → full → hidden; completion and help describe each choice, and invalid arguments change nothing. The choice is temporary for this TUI instance until a newer effective configuration version and is never persisted; Plain CLI and daemon do not use it.

A provider returns `ToolResultDisplay { segments, header_suffix, failure_reason }`, where `segments` is an ordered `Vec<ToolResultSegment>` of `{ format, text, max_lines? }` blocks. `format` is the snake_case `TextFormat` (`"plain"` or `"markdown"`), each `text` holds at most 65,535 Unicode scalars, and `max_lines` is an optional advisory `NonZeroU16` hint kept only with nonempty `text`.

`ToolPresentation` exposes this array as `result_segments` (omitted when empty, defaulting to empty). There are no singular `markdown`/`max_lines` or `result_markdown`/`result_max_lines` fields; legacy rows without `result_segments` never reconstruct bodies from removed keys. `result_header_suffix` is terminal-safe single-line plain text of at most 256 Unicode scalar values, kept at the very end of the header and allowed with empty `segments`.

`failure_reason` is an optional tool-owned reason honored only for confirmed failures and never rendered as Markdown or the header suffix; affected tools include virtual-aware `read`, `write`, and `edit`.

Clients show a separate rewrite notice once when `hook_rewritten` is true, even when frames are hidden, without replacing failure reasons. Confirmed failures still show their bounded reason once in the block, in the header only when not visible in the rendered result body, and `/tools` detail exposes the full stored error. `hook_rewritten` is retained in compact metadata and background report provenance for replay without extra payload copies.

### Provider display extra, identity, and replay

`ToolPresentationHandle::submit_extra` accepts one provider observation object per invocation, at most 512 KiB as compact serialized JSON for every provider, built-in or custom. This storage limit is independent of per-segment Markdown caps. Duplicate, late, or oversized submissions are rejected without replacing accepted data. Submission closes at execution return or cancellation.

Only a confirmed result retains accepted extra; unobserved, malformed, rejected, or unknown outcomes discard it. It is stored as optional `DialogMessage.extra.tool_presentation.provider_extra` alongside the canonical tool result.

Provider extra is storage metadata, not conversation content. It is excluded from LLM input, hooks, raw events, presentation DTOs, token accounting, continuation fingerprints, and cache identity. Callback Markdown is never stored there; frontend replay copies are scrubbed of private extra after projection while stored messages remain intact.

Tools MUST NOT use extra, background report data, or other tool storage to persist presentation content—rendered Markdown, ANSI styling, preformatted diffs, labels, separators, or other layout fragments—even inside structured fields. Persist only bounded semantic observations needed for reconstruction and generate all formatting in `render_result`.

A tool's optional stable `display_id` and final display eligibility are recorded in compact presentation metadata, never in presentation DTOs. Only confirmed matching provider outcomes, including real errors, qualify. Replay checks the whole ordered assistant batch, position, session, call, and tool attribution before invoking any callback.

A valid unknown outcome suppresses only its own frame. Saved extra is never passed without a matching stable provider ID; unverifiable or mismatched frames are omitted, and malformed private fields must not disable reference redaction. Missing or ambiguous provenance, unavailable providers (including a removed or disabled tool), and empty returns produce no frame or synthesized Markdown; tool headers, confirmed failure summaries, and authorized `/tools` detail remain available.

A terminal background report uses the same verified provider callback rules with the original call's true result and accepted extra. Its presentation identity is independent of the acknowledgement row; unknown outcomes and invalid provenance produce no frame, and private task provenance is not exposed.

A stored tool message without valid presentation metadata uses the generic `collapsible` projection in message order with a stable session-local `legacy-…` execution ID; result text is never parsed to infer a name, status, or reference.

Only the focused session's root execution text, thinking, and root tool presentations enter the main transcript. Child chunks, child tool rows, and child answer bodies are never appended to the parent; inspect a child separately with `/subagent`.

A child view renders its own tool presentations from typed child metadata and keeps nested `reference` links for explicit follow-up without bridge text. It uses the same preview and Markdown frame rules, refreshed from the latest authoritative invocation without regressing revisions. It also includes the child's own terminal background reports as independent presentation rows.

Plain prints at most one start and one terminal summary per execution; failed calls show the confirmed failure reason once in that summary, while failed `collapsible` bodies require explicit inspection. Live and replayed transcripts use the same projection, ordering, and spacing, with no replay of live previews.

`show_tool_output = false` suppresses live previews and framed result Markdown in live and replayed transcripts while keeping concise tool headers and summaries and explicit `/tools` and `/subagent` inspection available. `tool_result_mode` controls result-frame verbosity only while `show_tool_output` is true.

In the TUI, `/tools` opens a local scrollable result popup: in the list, `Tab`/`Shift+Tab` selects entries and `Enter` inspects the selected execution; in detail, `Space` toggles expansion, `Left` collapses, and `Right` expands.

When references exist, `Tab`/`Shift+Tab` selects a child and `Enter` follows it; without a child reference, `Enter` toggles expansion. `Up`/`Down`, `PageUp`/`PageDown`, `Home`, and `End` scroll the popup; `Esc` closes it. Configured scroll actions take precedence over their corresponding default scroll keys.

These actions stay local, never submit input or change focus, and never infer tool policy from a tool name.

`/tools` lists the focused session's root tool executions in invocation order, including current live work, settled history, and independent terminal background reports; `/tools <execution_id>` shows one private detail, including its canonical `content` body when present and the full stored error for a confirmed failure.

Both are CLI-local reads available while the session is busy, do not attach a session or change focus, and are not written to the conversation, model input, or input history. Reference detail points to child inspection (`/subagent <child_agent_id>`) and never exposes canonical bridge body content; a failed reference still exposes its stored error.

Tool presentation titles, summaries, previews, references, and bodies are inert user-visible data. Previews and Markdown are sanitized and never interpreted or executed as markup or terminal commands.

## Shell and file approvals

When `[shell]` policy decides `ask`, or `tool_runtime.file_policy` or the workspace default asks for a file operation, TUI and Plain prompt before effects. Shell prompts show original command, executing dialect, working directory, and expanded rule-blocked operation. File prompts show action, effective workspace, requested path, resolved target, move destination, and any display-only preview. Default file policy allows unmatched workspace paths and asks outside; narrowed child workspaces deny before asking.

Prompts show enough source context to distinguish the session and agent without raw identifiers. All request values are inert text; terminal control sequences and markup are never evaluated. Unmatched shell operations use `default_action`; user `allow` rules and built-in allows skip the prompt.

The request's required `description` expresses intent only and never substitutes for the original command or expanded operation; approval pairs the effective call's post-hook description with the effective operation.

Previews are display-only submitted context, never an applied result. For a `read` preview with all four inclusive line and character bounds absent, Plain, TUI compact details, and `F2` details render the invocation-captured `default_read_chars` rather than a fixed constant. Values above zero state the default first character count (`8000` renders `First 8,000 characters`, and custom counts render their exact decimal value).

A `default_read_chars` of `0` states that the default character cap is disabled and the full default selection is bounded by the output budget, never `First 0 characters`. Explicit bounds list their inclusive ranges and ignore `default_read_chars`; legacy previews omitting the field default to `8000`.

Edit preimage previews identify the full pre-edit read, write previews carry the complete submitted content, and edit previews include the edit mode and complete effective instructions. A `read` preview also has optional `content` (`{ format, text }`, with snake_case `format` `"plain"` or `"markdown"`), omitted when absent and on older senders, ordinary disk reads, and unsupported providers. `content` is reviewer-only display text, never authority or a version token.

Only a virtual `Read` hop decided by `Ask` consults its pinned provider's reviewer-only preview hook; the runtime applies the invocation's captured selection and `default_read_chars` to the returned text. When `content` is present, clients render `content.text` as the preview body while keeping the range label. All preview text stays inert, with controls escaped and line breaks preserved.

For `format: Plain`, TUI uses inert plain lines without Markdown or syntax interpretation; for `Markdown`, it uses the sanitized Markdown path. Plain CLI prints the complete escaped body. TUI compact details wrap at actual inner width and clip with an overflow indicator to at most eight painted rows and half the screen, whereas `F2` keeps the complete body in the scrollable fullscreen popup.

Each prompt requires an explicit allow-once or deny choice. Plain displays a fresh per-request short decimal code and requires `allow <code>` (for example `allow 4821`) to approve; bare `allow` or a stale code is rejected. Plain handles pending requests sequentially.

Plain offers Deny and Deny with feedback (`What to do instead?`), displaying the short description as an escaped `Description:` line. Approval grants only the displayed operation once. Deny with feedback opens the separate feedback prompt; editing it preserves the pending request identity and the current draft and focus. The TUI keeps its framed choices.

The TUI draws a bordered approval panel above the status bar that sits above the prompt and input bar, leaving the conversation visible. It keeps that status bar and the configured prompt in place, and uses the real input bar for both the original draft and the feedback draft. Shell and file requests share this panel, focus flow, and navigation.

The panel's top border title shows the short invocation description, clipped with an ellipsis when the border cannot fit it. The inner header row carries the executing dialect and working directory for shell requests and the workspace with file targets for file requests; the framed choices sit above the status bar.

Inside, divider lines separate the header, primary request details, and secondary details, which appear as inert text; another divider precedes the choices. Shell requests show the original command and rule-blocked operation with source highlighting, falling back to the default shell grammar for unknown types. File requests show the action, path, resolved target, and move destination without shell syntax highlighting. Routine identifiers and debug fields are omitted.

Collapsed details are limited to eight wrapped rows and at most half the screen. `F2` opens the complete scrollable fullscreen popup, whose details begin with the full `Description:` line; `Esc` returns to the same decision. Reading to the end is not required before approval.

The TUI offers `Approve` (grants only the displayed operation once) and `Reject & Send what to do instead`. Arrow keys and `Tab` select; `Enter` activates `Approve`. Selecting `Reject & Send what to do instead` immediately focuses an independent feedback draft in the real input bar, with no second `Enter`; the `Approve` label then reads `Esc to Approve`.

In the draft, empty `Enter` denies without advice and nonblank input submits rejection with that advice. `Esc` returns to the action selection with `Approve` selected, without making a decision, and restores the original draft. `Ctrl-C` rejects only the current request. The previous editor and focus are restored when the request ends.

The TUI queues concurrent shell and file approvals in arrival order and shows the active position and pending count (for example `1/3`) at the upper right when more than one is pending. `Ctrl+Left` and `Ctrl+Right` cycle through pending requests, including while editing feedback or viewing fullscreen details. Plain remains sequential.

Each request retains its own selection, feedback draft, cursor, detail expansion, and scroll state. The active request stays stable as others arrive or retire; retired state is removed immediately, and if the active request retires, the next remaining request is selected. Buffered input or a response never applies to a different request.

Interrupting input, exiting the client, closing the session, disconnecting, unsubscribing, shutdown, delivery failure, or a missing responder refuses outstanding requests automatically as unavailable, preserving the actual cause rather than reporting a manual denial. Noninteractive input never grants permission and must not answer a pending request. Approvals stay separate from command confirmations and input history; they are not conversation messages, input history, model input, or generic output.

When an explicit responder denial carries feedback, the canonical tool result is an error labelled `User denied. What to do instead:` with the supplied text. That feedback appears only in the bounded tool result, including background reports, and is never separately injected or duplicated.

## TUI layout

TUI content—including bars, the editor, transcript, and private result popups—is inset by one cell on each side. The inset is applied once, and the remaining width is used for wrapping, scrolling, and cursor placement; padding is reduced when necessary on narrow screens. Tool result frames (`CLI-API-10`), divider rules, and all prompt-attached menus floating above the input—including command and argument completions, hints, and history—span the full surface width without side margins.

In live output, replay, and the subagent inspector, ordinary user messages render without a prompt on a full-width dark background that includes the side gutters and one extra empty row of that background above and below the message. Those rows belong to the message and are separate from inter-block spacing; Markdown foregrounds and modifiers are preserved. Command echoes retain their prompt and ordinary spacing. Plain output is unchanged.

## Busy input and pending injections

During a live root execution of the focused session, including one started by another frontend, ordinary Plain and TUI input enqueues one user injection on that execution. Idle input submits a normal turn. Stale or unavailable busy targets are rejected visibly without silently submitting another turn, and the draft is preserved.

The TUI pins a sticky block to the bottom of the message area showing the latest three pending root user entries and total count. It hides the block when empty and never shows system entries.

Plain and TUI never echo pending entries as committed messages. Render each committed ordinary root user or system injection once with its original role and content in live and replay commit order, including daemon commits, deduplicated by exact target and injection identity. Child injection content never leaks into the parent transcript.

Background reports retain their own tool projection rather than appearing as committed injection rows.

`turn.injection.updated` events are invalidations only. Refresh pending entries from the authoritative live target and pending list after a missed invalidation; committed user and system display uses their committed events in commit order.

With an empty editor draft, `pop_injection` (`Ctrl+P` by default) withdraws the latest pending root user entry into the editor. With a non-empty draft, it prompts you to clear it first without withdrawing. Modal input precedence is preserved, and a withdrawal never overwrites a draft or redirects after a focus change.

The shared global `/inject` command manages pending entries for the focused live session root or an exact live execution; see the [chatbot guide](/presets/chatbot#turn-injection) for grammar and examples. Delivery ordering, timeouts, scope, and provider projection are described under [agent runtime](/configuration/agent-runtime#turn-injection-queue).

## Image attachments

In Plain and TUI builds, `/attach <path>` reads a local file and stages it for the focused live session, up to 32 staged images per session and 32 MiB per read. `/attach --clear` discards the staged batch without sending it. An unreadable path or missing focused live session leaves the batch unchanged.

The next prompt sends the staged batch in order. Staging is consumed only after a matching session and turn acceptance; a rejected submission keeps the batch so it can be retried or cleared. Image acceptance and normalization limits are documented under [context images](/configuration/context-management#images).

## Context commands

With `rcode-context-management`, `/context` prints the latest accepted measurement for the focused session, and `/compact` runs the configured compaction chain. `/compact` also accepts `strategy <name>`, `restore <ref>`, `prune <ref>`, `relevance <query>`, `handoff`, and `rollover`.

Without the extension, these commands are absent and the five registered `context_*` status keys stay unavailable. See [context management](/configuration/context-management#commands-and-status) for output fields and completion rules.

## TUI prompt formatting

`prompt` uses the shared style tags and literal-brace escapes described in [shared frontend configuration](/configuration/frontend#template-syntax). TUI builds render that styling for the editor fallback and command echo prefix, never TUI layout decorations. Plain strips style tags and emits the resulting text. The unconfigured default retains bold and an implicit `{rust}` foreground, while an explicitly configured prompt never receives that implicit tag.

Prompt expressions have no variable registry or interpolation: `{model}`, `{session}`, `{x|compact}`, `{ts:...}`, `{input}`, `{fill}`, and unknown expressions remain literal with their braces. TUI prompt layout templates interpret the same style tags and brace escapes; their layout slots are described below.

The formatted prompt applies only to prompt rows, never to message text; continuation lines align with the input column.

Rendered output keeps the same spacing live and in replay: a submitted-input echo and each completed turn end with one generated trailing blank, while notice and error output follows [TUI notification grouping](#tui-notification-grouping). Adjacent generated spacing requests coalesce to one blank.

Replay does not add notices absent from the stored messages.

## TUI prompt layout templates

`[frontend.cli.tui_prompt]` is available only with `--features tui`. Its seven leaves are independent and hot-reloadable: `header` and `footer` are arrays of fixed row templates, and `line`, `single`, `first`, `middle`, and `last` are optional editor templates. Omitted arrays are empty and omitted or `null` editor leaves are absent.

Each row template starts with a fresh style. `header` and `footer` forbid `{input}` and allow at most one `{fill}` (spaces) or `{fill:c}` (one printable character of display width one), repeating with the active style to consume remaining columns.

Editor templates require exactly one unescaped `{input}` and forbid fill. Text before `{input}` is the prefix, text after it is a right-aligned suffix, and input occupies remaining columns. Malformed layout tags and embedded CR or LF reject startup and reload candidates.

Editor rows resolve by visual row of the full draft, including soft wraps: `single` → `first` → `line` → fallback for one row; `first` → `line` → fallback for the first row; `middle` → `line` → indent for middle rows; and `last` → `middle` → `line` → indent for the last row. The fallback is the formatted `prompt`, and indent aligns to the first input column.

Reload reflows the editor without changing the draft or cursor. Slots preserve the raw draft, completion offsets, history, and submission.

```toml
[frontend.cli]
prompt = "rcode> "
divider_color = "rust"

[frontend.cli.tui_prompt]
header = ["{bold}{rust}rcode{reset}"]
footer = ["{dim}{fill:─}{reset}"]
single = "{bold}{rust}> {reset}{input}"
first = "{bold}{rust}> {reset}{input}"
middle = "{dim}  {reset}{input}"
last = "{dim}  {reset}{input}"
```

`divider_color` sets both one-row separators: the top sits immediately below the shared `frontend.top_status_bar` and the bottom immediately above the shared `frontend.status_bar`. An empty `frontend.top_status_bar` hides only the top bar and its divider.

In compact layouts, the bottom divider is omitted first; in very short layouts, both dividers are omitted to preserve the status bars, input, and transcript. Both separators are shown when space permits.

## Migration and bulk edits

The former root-level `frontend_cli` table is not read. No alias, fallback, or migration warning is added; move those settings under `[frontend.cli]` and shared templates under `[frontend]`. Validation phases, reload outcomes, and runtime behavior are otherwise unchanged.

Use `config://global/batch` to apply several registered settings atomically in one write; batch is write-only and accepts one TOML document of exact registered keys. See [configuration loader](/configuration/config-loader) for batch and `config://global/values` rules.

## TUI code syntax highlighting

In builds compiled with `--features tui`, `enable_syntax_highlighting` defaults to `true` when omitted and is hot-reloadable. Set it to `false` to keep fenced code readable without language-token styling; a committed change reprojects retained transcript blocks on subsequent renders. This setting controls token styling only, not Markdown layout.

Fenced code is highlighted only when its language label is recognized; the renderer does not infer a language from the code. The JavaScript-family labels are:

| Language | Fence labels |
| --- | --- |
| JavaScript | `js`, `javascript`, `mjs`, `cjs` |
| TypeScript | `ts`, `mts`, `cts`, `typescript` |
| TSX | `tsx`, `typescriptreact` |
| JSX | `jsx`, `javascriptreact` |

Unknown or missing labels and indented code are not guessed or syntax-highlighted. Inline code appearance is unchanged by this setting.

Token styles use the existing foreground-only palette: keywords and storage are magenta; comments are dim dark gray; strings are green; numbers and constants are yellow; functions are bold cyan; types are light cyan; tags are blue; attributes are yellow; and variables are blue.

Markdown and code rendering add no background color or reverse video. Explicit formatting such as `{bg:#202020}` remains available for the prompt and shared status bars.

For the shared template grammar, registered bar keys, safe TUI display projection, and provider behavior, see [shared frontend configuration](/configuration/frontend). The TUI applies the shared [display formats](/configuration/frontend#display-formats) and local or named timezone choices per placeholder occurrence after raw projection. It passes the focused session in the shared `StatusDisplayInput` to selected registered providers without querying unselected keys.

The TUI refreshes both bars after `status_bar.updated` and relevant session, turn, metadata, or configuration changes without appending transcript content. Turn status is available in either bar, with no duplicate badge in the input bar. During a live focused root execution, ordinary input enqueues a user injection instead of blocking; see [Busy input and pending injections](#busy-input-and-pending-injections).

### Per-turn reply footer

`frontend.turn_footer` is independent of `frontend.top_status_bar` and `frontend.status_bar`; only TUI builds render it. The shared default arrays and complete placeholder semantics are in [shared frontend configuration](/configuration/frontend#per-turn-footer-placeholders).

Set it to `[]` to hide all per-turn footers. To restore the default, omit the field or set a non-empty custom template. The field remains hot-reloadable, and changes reproject retained live and replayed footers.

Use the common template grammar documented in [shared frontend configuration](/configuration/frontend#template-syntax), including the client-side [display formats](/configuration/frontend#display-formats). The TUI applies those formats and timezone choices per placeholder occurrence after the shared raw projection.

The shared default uses `turn_uncached_input_tokens|compact` for the input field, excluding cache-read tokens but retaining cache-write input; its output and cache-read token fields also use `|compact`, and the cached item appends `({turn_cache_rate|percent})`. When the cache rate is unavailable, the TUI omits those parentheses and at most one preceding ASCII space; a measured zero rate retains them.

An item containing placeholders is hidden when all of them resolve to empty or unavailable text, including unknown names. Literal-only items and items with any nonempty value, including zero, remain.

The full input total remains available as the optional custom placeholder `turn_input_tokens`, and `turn_total_tokens` remains the optional checked input-plus-output total; neither is in the default. For example:

```toml
[frontend]
turn_footer = ["in {turn_input_tokens}", "total {turn_total_tokens}"]
```

The footer is ordinary transcript text for each displayed turn: one accepted real provider response plus its settled tool batch. It appears beneath an accepted final root or registered child reply and once after each fully settled tool batch on the last invocation in request order, not completion order. There is exactly one blank line before and after a visible footer.

A final reply uses only its own final interval, and a batch footer uses only its matching settled-batch interval; render no duplicate when answer text precedes tool calls. A final-reply interval belongs to that exact accepted response even when a later injection continues the execution. When a settled wait consumed reports, its batch footer follows that wait and those reports in persisted order.

Error or cancelled replies, synthetic completions, injected messages, partial streams, partial batches, tool-call intermediates, and replies without an exact accepted anchor and matching execution/interval identity do not get a footer. A real tool-free `MaxTokens` reply with persisted visible text is accepted and gets its own indexed footer.

Correlate by exact execution identity, never by tool name, call ID, or display position alone. One execution (`record_id`) may contain several displayed turns; `turn_id` remains the caller correlation label, including legacy or repeated values.

A live batch interval is carried on the last ordered live `ToolPresentation` as the live-only `turn_interval`; replay and footer hydration use the ordered `intervals` from the durable execution journal record.

When a stored session is reopened, registered child final replies are replayed under their exact originating root input, before that root turn's final answer when one exists.

Each root retry starts a new execution with a fresh turn ID and journal record, keeps its own display anchor and metric identity, and is associated with the original input through trusted retry provenance rather than a duplicated user message.

A footer is restored only for the exact anchored reply or batch with its matching execution record and interval. Legacy records may use whole-execution fallback only when the interval selector is omitted; records with `response_ledger: true` never fall back, even when `intervals` is empty. Legacy or unanchored replies are never guessed into place.

If a metric record, interval, or identity match is missing, unsupported, or malformed, the answer remains and only its footer is omitted.

For the complete built-in footer placeholder list, value formats, availability rules, interval duration and estimated-throughput semantics, and missing-data/legacy rules, see [per-turn footer placeholders](/configuration/frontend#per-turn-footer-placeholders).



## Workspace `/config`, `/trust`, and notices

In Plain and TUI, `/config show [path] [options] [--scope global|workspace]` and `/config status [--scope global|workspace]` select the `ConfigScope` read view; `--scope` defaults to `global` and never changes write destinations. `set`, `unset`, and `save [confirm]` take optional `--target project-shared` or `--target project-local`. Without `--target`, they edit or save process-root Global `Temp` even after a workspace-scoped `show`. `/config` never accepts `--workspace` or a directory argument.

Workspace identity comes only from the CLI's focused/attached Session at trusted ingress (`CommandContext.session_id`) and that Session's canonical persisted `SessionMeta.directory` — never command arguments, `extra`, Git roots, or process cwd. If workspace scope or a `--target` is requested without a resolvable Session cwd or active workspace projection, the command returns fixed private unavailable feedback before editor admission (`operation_id` absent) with no fallback to global rows. Put `--target` before the raw TOML value in `set`.

Project writes require verified `FieldScope::Workspace` plus the flat `config.shared`/`config.local` region grant (standalone `config.<S>.skills` or `config.<S>.mcp` grants for `skills.items` and `mcp.servers`). See [the loader's scope and save reference](/configuration/config-loader#scoped-writes-project-saves-and-workspace-layers) for exact precedence, grants, and `FieldScope` versus `ConfigScope` versus `ApplyTiming`.

Completion for `show` and `status` uses `ConfigEditor::complete_path_scoped` when `--scope workspace` is active and still offers only static syntax plus safe path metadata, never configured values. `--source` completes `project-shared` and `project-local` (never removed `session-override`/`agent-override` values) and `--effective-origin` completes `global`, `workspace`, or `mixed` on `show`. `--target` completes only `project-shared` and `project-local`, with static option syntax kept separate from live values.

For a CLI `/config` save preview, the private armed confirmation is bound to this caller, the preview's `SessionId`, `ProjectFile`, and token. Confirming a project save requires repeating the identical `--target` on the same Session (plain `save confirm` confirms only a global preview). For an ingress-matched `Confirm`, CLI ingress does not pre-clear the confirmation slot or armed generation before handler execution.

A mismatch (for example, focusing Session B or changing/omitting `--target` before `save confirm`) returns a private mismatch result without calling `save_project`, keeps `command_caller.has_confirmation() == true` and the original armed generation `g`, and does not re-preview or emit a second ready signal. The original preview remains confirmable later with the matching Session and target. A project `Saved` receipt shows `project shared`/`project local` and its revision (an unpublished durable save shows no new revision) and never claims a global reload.

Global editor/reload `operation.message` notices stay root/global. Project editor `operation.message` notices publish only on the exact bound Workspace `Scope`, and CLI renders user-facing workspace notices only for the focused/selected bound workspace (never downgrading unbound workspace events to root/global). Workspace or session `activity.completed` events only retire matching operation correlation and never create a chat row, popup, or Plain line. Direct command replies and previews stay local and private.

`/trust` is available in Plain and TUI only when `rcode-workspace-trust` registers its root `SharedCommand` handler — the CLI installs no fallback and never routes `/trust` through `execute_caller` (`/trust` is an ordinary unknown command without WTR). Only direct interactive user terminal slash input invokes it: model prompts or text, tool calls, hooks, completions, notifications, tool results, and `CommandOutput` never grant or revoke trust.

```text
/trust
/trust list
/trust grant config.local.*
/trust grant instructions.reference "my workspace"
/trust revoke config.local "/absolute/project/path"
```

Protocol's normal `Token` decoding handles quoted directories. Omitting `[directory]` uses only the CLI's live session `ctx.session_id` `SessionMeta.directory` (never ambient cwd; a missing/non-live session gives a private error with zero writes). Bare `/trust` and `/trust list` are `Query` operations with no operation ID; `grant` and `revoke` are `Action`s dispatched via the ordinary `RegisteredCommand` `Shared` route (`SharedCommand::kind`/`execute`) with an ordinary root `OperationContext` — there is no extra WTR admission token or custom permit.

Plain and TUI completion supply `contextual_candidates["workspace_trust.permissions"]` for `/trust grant` and `/trust revoke` permission positions (wildcards expand only inside WTR at execution time; stored grants are concrete IDs). Returned `/trust` popups and receipts render inertly as private local results without extra local notices or config changes.

On a fresh session created by this CLI (explicit create, `/new`, or implicit auto-create), the CLI takes the trust summary solely from its own direct creation result and delivers `[workspace] Trust: {summary} · Manage with /trust` once as an inert local info line in that focused session's transcript. Delivery waits until both the correlated summary and the matching live session focus exist (in either arrival order), then marks it delivered atomically. It is never a popup, `operation.message`, `frontend.presentation`, or persisted field, and `session.attach`, later refocus, or session close never re-announces it.

## Local workspace and session moves

`/workspace mv <from> <to>` and `/session mv <session-id> <to>` move default workspace-backed JSONL storage and are available on Plain and TUI only from direct interactive terminal slash input. Both are CLI-local descriptors, never added to the shared `CommandRegistry`, and absent from daemon `command.list`, `command.complete`, and `command.execute`. They require root `WorkspaceMoves` and never fall back to calling `WorkspaceStorage` or `SessionStore` move primitives directly.

Quoted tokens decode with Protocol shell-like rules. Each path resolves against the process current directory: an existing path is canonicalized, a missing `<from>` is lexically normalized from cwd (the stored source binding may already be gone from disk), and `<to>` must be an existing canonical directory. `/session mv` requires the exact full `SessionId`. Path slots offer no filesystem completion candidates and perform zero I/O; the session-ID slot suggests only known session IDs.

Moves run only through the owner on unloaded, unleased sessions. Live sessions (even idle), leased sessions, conflicting targets, missing bindings, unsupported explicit `data_dir` or `Memory` stores, and non-canonical or missing destinations fail privately without mutation. The CLI never moves project files, closes or deletes sessions, or changes focus, transcripts, cached metadata, or the preferred directory; later `/session ls`, `/session sw`, and attach observe the projected destination directory.

A whole-workspace move changes only `metadata.json.directory` and preserves UUID data, `prompt-cache.json`, and stored workspace MCP enable records, while destination trust is rechecked fresh. Moving one session to another workspace UUID clears only that session's prompt cache and joins the target workspace's MCP namespace without carrying source opt-in.

When a committed move returns `durability_warning = true`, the CLI prints exactly one local Plain or TUI warning stating that the move is already committed, a post-commit directory sync failed so power loss may lose it, and instructing `do not retry`. It never rolls back or retries, and emits no warning when the flag is `false` (including no-ops). The move owner publishes at most one unchanged `workspace.moved` or `session.moved` event after commit even with a warning, and none for no-op, failure, or cancellation.

## TUI prompt completion and history

Command recognition and completion require an unquoted, unescaped literal `/` after any leading Unicode whitespace (`PROTO-API-08`). Typing `/` opens floating command completions and hints above the prompt, with compact labels generated from the active command grammar; a prefix such as `/session sw ` shows matching completions.

`/help` shows the complete grammar alternatives with the matched visible spelling; for multi-alternative commands it puts the visible name, aliases when applicable, and summary on one group heading followed by indented full usage alternatives, while single-form commands retain one line.

TUI semantic coloring applies only to rendered completion labels, hints, and `/help` and never adds terminal controls or ANSI styling to plain output or RPC.

Press `Tab` to insert a completion, including known session IDs for `/session sw` and the explicit-target form of `/session rm`. Candidate labels may abbreviate IDs, but insertion always uses the full ID.

`/session rm ` offers `confirm` for the focused-session form, and after an explicit ID it can offer the required final `confirm`. `/session ls` presents its result in the scrollable popup with full session IDs; Plain output also shows full IDs, for both `current` and `all` scopes.

While the completion popup is open, `Up` and `Down` select candidates; `Esc` dismisses it. Use the `newline` binding to enter multi-line input (`Shift+Enter` by default, or `Enter` if `submit` is set to something other than `enter` or `return`).

With the completion popup closed and no result overlay visible, `Up` and `Down` move between input lines before navigating input history; moving past the newest entry restores the unsent draft. While a result overlay is visible, its navigation keys do not navigate input history or move the transcript.

`/subagent ` completion lists only children of the focused session. Each label uses the shared completion-ID format: a safe short ID followed by an optional title in parentheses; a usable task summary supplies the title when the registered title is missing or unusable.

Candidates with identical display labels remain distinct, with no collision ordinals.

The description shows role and status joined by ` · `, separated from the label by ` — `, without repeating the ID. Status shows `running` first, then `failed` for a confirmed failure, otherwise `not running`; confirmed input-free retry eligibility is distinguished separately when known.

Missing title and summary text is omitted, and child-supplied display text is kept to one safe line.

Plain discovery uses the same title preference and retains full IDs. Candidates update as children change, and `Tab` inserts the full exact child ID. This completion is independent of `show_subagent_tree` notices and does not open a separate picker.

Candidates, Plain discovery, and inspector cycling use a stable descending sort by the single key `resumed_at.or(created_at)`; summaries with neither timestamp sort last, and ties keep their input order.

The child inspector leads its pinned header with the registered child title when present, followed by role and child ID; legacy unnamed children have no title.

Its observed status uses the same `running`, then `failed` for confirmed failure, otherwise `not running` projection, with confirmed input-free retry eligibility shown separately when known; historical projection is not retry authority and admission rechecks it.

Inside the inspector, `Tab` and `Shift+Tab` cycle forward and backward through running children only in the current order, skipping completed entries and wrapping; with no other running target, stay on the current view.

Direct `/subagent <child_agent_id>` selection still opens any child, including stopped children.

`/tools ` completion lists root tool execution IDs of the focused session with short descriptions; selecting a candidate inserts the full exact `execution_id`. Candidates stay within the focused session and reflect its current live and settled tool presentations.

`/inject to ` completion lists exact live injection targets for the focused session with short display labels; selecting a candidate inserts the full `execution_id`.

### Model catalog and model-target completion

`/model ls` shows enabled-provider model counts; `/model ls <provider>` lists one provider, and `/model ls --all` lists all enabled providers.

These are session-independent reads of the committed catalog snapshot, so listing does not start provider discovery or require a focused session. TUI displays the result in a scrollable popup; Plain prints text.

`/model refresh [<provider>]` explicitly refreshes one enabled provider or all enabled providers when omitted.

It is session-independent and may make authenticated network requests through providers that support model discovery; the automatic-discovery defaults are described in [LLM provider configuration](/configuration/llm-providers#model-catalog-and-discovery).

An admitted refresh has one global summary with kind `model.catalog.refresh`.

TUI `Tab` completion uses the same pure catalog projection as daemon `command.complete`: it advances through provider, model, and level, using `provider/` and `model:` as intermediate stops without inserting a premature space. Repeated fallback completion replaces only the comma-separated item under the cursor.

For a model, completion offers `auto`, `default`, and distinct valid advertised `thinking_levels`, including custom tokens. When no usable levels are advertised—including an empty list—it offers both aliases and all seven built-in levels, with support marked unknown for those built-ins; it never guesses support from a model name.

Completion reads the cached snapshot and performs no per-keystroke network request.

Catalog rows are suggestions, not a whitelist; a manually entered valid target need not appear in the catalog. Built-in levels are `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, and `max`; other valid tokens are custom levels, and `auto`/`default` canonicalize to `:default` (unspecified upstream thinking, not `none`).

`/model` also accepts `@name` preset aliases in primary and fallback selections. Aliases resolve through the session's captured `agent_runtime.model_presets` map and persist only as resolved complete targets with physical or virtual provider IDs, never aliases; catalog completion does not enumerate alias names.

`/model reset` copies both session reset defaults — the default primary and `fallback_models` — into the focused session atomically. For an unroled session these are the current `agent_runtime` defaults from one configuration snapshot; for a session with a main role they are frozen role-adjusted defaults captured at creation.

`/model fallbacks reset` copies only the fallback reset default, while `/model fallbacks clear` stores a present empty fallback list. Existing sessions keep their captured settings and stored selections across reloads, and resets never change captured settings. See [Agent runtime](/configuration/agent-runtime#session-model-selections-and-defaults) for target syntax, defaults, old sessions, and examples.

For `/config show [path]`, `/config set <path> <raw TOML>`, and `/config unset <path>`, `Tab` advances through one owner-provided dotted path component at a time, including the following `.` when another component exists. Press `Tab` again to continue; `Up` and `Down` select among sibling suggestions.

Completion uses the decoded path argument, so dots inside a quoted key are not component boundaries.

Exact eligible leaf suggestions carry their owner's static purpose description; branch stops carry navigation help only.

Descriptions are display metadata, not authorization, and completion never supplies actual configured values, invokes owner callbacks, or enumerates dynamic collection members (such as provider IDs, role names, or schedule entries).

`/new --role` and `-r` completion separately lists configured main-eligible role names with their descriptions from `SessionController::available_main_roles`, independent of focus.

`/config show` also accepts one optional trailing separator outside quotes as a prefix filter (for example `/config show llm_providers.`), matching verified registered keys by complete decoded path-segment prefix; `/config set` and `/config unset` do not expand prefixes.

Exact keys and their registered descendants are selected; unknown or unsafe paths never disclose values, and protected entries are never suggested.

Dynamic collection members are not registered paths and are never offered by completion; an owner may project approved members only at the collection's static key for `show`. Completion and `/config status` never expand hidden or dynamic child names.

For `/config set`, completion after the decoded path uses the static `config_values` syntax source: owner-approved booleans (`true`/`false`), paired quotes whose cursor is placed inside, explicitly allowed quoted enum choices, and paired brackets with matching array element suggestions.

A candidate may include a relative UTF-8 byte `cursor_offset` into its `insert_text` to place the cursor inside empty pairs or quoted choices; it is omitted for ordinary end placement.

Completion preserves surrounding quotes, spaces, suffix text, and quoted commas inside arrays, never shell-encodes inserted embedded syntax, and never reveals configured values, dynamic state, or inferred schemas. Without a hint, enter the raw TOML value after the path normally; the same grammar and sources apply in the daemon.

Quoting does not change decoded values: `/session rm \"confirm\" confirm` explicitly targets a session whose ID is `confirm`, while `/session rm confirm` targets the focused session (`AGT-API-09`).

On TUI startup, `rcode` enables Kitty keyboard disambiguation (`DISAMBIGUATE_ESCAPE_CODES`), so terminals supporting the Kitty keyboard protocol—such as Kitty, Ghostty, WezTerm, Alacritty, iTerm2 with CSI-u, and Windows Terminal—can distinguish `Shift+Enter` from `Enter`.

If your terminal or multiplexer does not forward modified `Enter` chords (for example, macOS Terminal.app or `tmux` without `extended-keys`), rebind `submit` (for example, `submit = "ctrl+s"`), which automatically defaults `newline` to `"enter"`, or set an explicit chord for `newline`.

Transcript scrolling uses `PageUp` and `PageDown` by default. When a result overlay is open, and no configured action takes precedence, unmodified `Up` and `Down` scroll it by one visual row, `PageUp` and `PageDown` page it, and `Home` and `End` jump to its first and last viewport. Repeated arrow-key events from a held key each scroll one row.

Configured `scroll_up` and `scroll_down` bindings page the currently visible surface with one row of overlap; while an overlay is open, they scroll only that result and leave the transcript position unchanged.

Mouse-wheel capture is disabled by default; set `enable_mouse_scroll = true` to enable it, and wheel events then scroll the open result or, if none is open, the transcript by one row. If your terminal sends arrow-key events rather than mouse-wheel events, use `Up` and `Down` to inspect an open result without enabling mouse capture.

Some terminal emulators, including xterm.js as used by Orca (Stably AI), may translate wheel or trackpad deltas (including momentum) into `Up`/`Down` events on the alternate screen even when `enable_mouse_scroll` is false; these are distinct from `MouseScroll` events.

Behavior varies by terminal/version: `/config` uses arrow keys to scroll, while bare chat does not. Outside history, `Down` does nothing; after popup/draft handling, `Up` may recall entries allowed by their input-history policy. See [Orca PR #19956](https://github.com/stablyai/orca/pull/19956).

### CLI input history and privacy

Input-history policy applies in both the plain CLI and TUI. With an active persistent history sink, rcode maintains two input histories: an in-process recall list and the persistent subset in `history_file`. The recall list includes eligible `Process` and `Persistent` submissions; only `Persistent` submissions are written to the file.

Ordinary prompts and commands default to persistent history and submitted-input echo. Process-only submissions remain recallable in memory but are excluded from the input-history file and other persisted state; private editor input is not echoed into the transcript or sent through generic output hooks or events.

`None` omits a submission from both histories, independently of its echo setting.

`/config` input is never echoed. Valid `/config` shorthand, `/config show` without a path, `/config status`, `/config reload`, and `/config save`/`/config save confirm` forms are eligible for both histories when a persistent sink is available.

A path-bearing `/config show <path>` or `/config unset <path>` form is persistent only when its decoded path is an exact verified safe leaf; a prefix selector or trailing separator for show is process-only unless it names an exact safe canonical leaf.

`/config set`, including its raw TOML value, and malformed or ambiguous editor submissions are process-only. The live draft and process-local recall can still expose sensitive text to anyone viewing or recalling the terminal session.

These rules govern rcode-managed input handling only: terminal and operating-system echo, scrollback, and history are outside the application's control. They do not change the explicit `/config save` operation or its normal confirmation rules.

Successful history loads, file switches, and recovery/retry replace the active histories rather than merging with old in-memory entries. Imported legacy entries are reclassified under current input policies; excluding an entry from current persistent history does not erase bytes already present in its source file or stored history.

At the bottom, the transcript follows new output. Scrolling up switches the focused session to manual reading: its position stays anchored through streamed output, turn completion, footer updates, session switches, and reflow when possible. Scroll back to the bottom or submit a new prompt to resume following.

Private `/config` inspection and status results, save-warning and confirmation previews, potentially sensitive, lengthy, or unclassified results, and fixed history I/O failure notices open the local scrollable viewer. It starts at the first wrapped row. Its contents are not transcript or input-history entries.

The first non-navigation key press, bracketed paste, or captured mouse-button press dismisses a `/config` viewer and continues through normal input handling exactly once; a paste remains one draft edit and never submits automatically. There is no public setting for `/config` dismissal behavior.

The viewer styles headings, paths, labels, values, warnings, and errors by role; displayed text remains literal and is never interpreted as markup.

`/config show` groups verified entries by TOML parent section, with escaped keys and effective values on assignment lines, leaving one blank line after each group heading and between protected TOML sections; scalar assignments stay consecutive.

Tables and arrays of tables in an assignment or annotation are replaced with unnumbered `<table>` and `<array of tables>` markers.

These markers are followed by nested Markdown blockquotes (one additional level per descent) with full escaped TOML section paths, one `[[path]]` section per table-array element in order, and gray view/source labels using only independently proven flags.

Scalar arrays stay inline and empty collections are preserved.

In the TUI, headings use muted blue-gray, keys are bold lavender, strings green, numbers orange, booleans purple, values subdued, and annotations use gray `(default: …; apply: …; source: …)` text, distinguishing apply and source in blue tones.

`pending` (the accepted desired value for an admitted restart difference) and `origin` (the next lower supplying layer's value, omitting implicit built-in defaults and absent layers) are private inspection annotations shown only when applicable.

The private inspection popup opts into `Presentation.quote_blocks = true`. Nested blocks use leading Markdown `> ` markers (with muted vertical bars in the TUI, repeated on visual wraps), and the same markers remain in plain content and RPC while the boolean is omitted from wire JSON when false.

Withheld and absent states remain withheld or absent rather than being replaced by an invented effective value.

Settings are public by default inside each owner's declared typed schema; an owner may explicitly hide a named field or an entire subtree.

Declared hidden names and unrecognized paths are grouped under `Protected settings`; leaf names are displayed as `key = <hidden>` under their TOML parent section, while an opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

Visibility is decided by the registering owner alone, never hardcoded by the shared configuration layer or a domain-specific frontend rule.

For dynamic collections the owner instantiates its schema under authorized public identifiers and may project typed members only at the static key; excluded members reveal no presence and do not affect public values.

Selected inputs whose own evidence is command-tainted or unproven, secrets, and rows with hidden or unproven provenance remain withheld; unknown or unsafe paths return fixed value-free feedback.

Prompt and template literals are public for private inspection even when personally sensitive; inspection never executes `!command` or displays command text or results.

The frontend owner's public fields are:

- the shared `frontend.top_status_bar`, `frontend.status_bar`, and `frontend.turn_footer` templates;
- the `frontend.cli` fields `prompt`, `history_file`, `local_state_dir`, `enable_syntax_highlighting`, `enable_mouse_scroll`, `show_subagent_tree`, `show_tool_output`, `tool_result_mode`, `show_thinking`, `divider_color`, `hidden_notifications`, `notification_grouping`, `merge_notifications`;
- the seven `frontend.cli.tui_prompt` layout leaves when built with TUI;
- TUI keybindings when built with TUI.

The same selector and protected policy apply with or without the Loader, and without the Loader only owner-attested source-independent built-in defaults can be shown.

`/config status` remains value-free and lists only authorized public names and visible counts for pending restart-required paths, unsaved overlay entries, and saved-but-masked entries, using a fixed notice independent of hidden membership.

Its source-participation hint is generic (`none`, `present`, or `unknown`) and contains no source name, path, environment variable name, or value; unknown provenance is reported as `unknown`, not `none`, and no reload hint is shown when none applies or provenance is unknown.

A confirmable save preview lists every staged path and identifies the masked subset. Private diagnostics may identify the affected field or rule, source category, and owner guidance, but never expose configuration values, `!command` output, or raw underlying errors. Validation failures preserve the owner's `ConfigDiagnostic` in both private text representations.

These preview and status details stay in the local viewer and are not sent through global notifications, generic output hooks, or logs; a reload rejection separately carries the same actionable owner `ConfigDiagnostic` once to all subscribers.


With no viewer open, reload notices and short, fixed private receipts for `/config set`, `/config unset`, and `/config save` appear as local system rows in the active TUI chat view. A failed reload or validation includes the owner's actionable `ConfigDiagnostic` without raw values.

Fixed syntax errors and safe failure or unavailable notices use the same rows. They contain no supplied names, values, paths, raw underlying errors, or capabilities.

These rows are visible only in the local TUI transcript, follow its per-session in-memory retention and manual-reading behavior, and remain available after switching away and back only while retained.

They are not dialog messages or model input, are not added to CLI input history, are not persisted or replayed after restart, and are not emitted through generic output hooks, events, or logs.

The CLI handles a direct command presentation only in the invoking frontend.

In TUI mode, shared `Presentation` messages and popups apply the `PROTO-API-09` style grammar and format inline `{ts:...}` timestamp directives in the client's local timezone (or explicit target zone). Plain mode writes `plain_text()`, which renders UTC with a trailing `Z` or fixed offsets without a timezone database.

A `frontend.presentation` event is separately targeted to its exact live session: a popup appears only while that session is focused and is cleared on a switch; a background-session message stays in that session's isolated transcript. Neither route mirrors private command output to generic hooks or other sessions.

Reload and history notices arriving while the viewer is open appear separately below its current result without replacing it or moving the reading position. Global operation messages remain in the chat transcript only and are never inserted into the viewer or another result overlay.

Repeated background notices are coalesced by kind in bounded space, with failures kept separate from successes.

### Terminal-native mouse selection

These optional snippets go in your terminal's configuration; rcode never applies them. They let the terminal handle a straight left-button drag for text selection rather than sending it to the TUI. They do not bind the wheel: to scroll the TUI with the mouse wheel, separately set `[frontend.cli] enable_mouse_scroll = true`.

After selecting text, use your terminal's normal copy shortcut (`Cmd+C` on macOS, typically `Ctrl+Shift+C` elsewhere). This does not change `Ctrl+C` or rcode clipboard behavior.

These mappings apply to mouse-grabbing apps generally, so they can also take these left-button gestures away from an app. Reconcile existing conflicting mouse or wheel mappings, and note that not every terminal supports the same mapping.

For Kitty, add this to `kitty.conf` ([mouse actions](https://sw.kovidgoyal.net/kitty/conf/#mouse-actions)):

```text
mouse_map left press grabbed mouse_selection normal
```

For WezTerm `20220807-113146-c2fee766+`, append the following after your `config.mouse_bindings` settings and before `return config`. It selects only on an unmodified single click and drag; it does not auto-copy. See [WezTerm mouse configuration](https://wezterm.org/config/mouse.html).

```lua
config.mouse_bindings = config.mouse_bindings or {}

table.insert(config.mouse_bindings, {
  event = { Down = { streak = 1, button = 'Left' } },
  mods = 'NONE',
  mouse_reporting = true,
  action = wezterm.action.SelectTextAtMouseCursor 'Cell',
})
table.insert(config.mouse_bindings, {
  event = { Drag = { streak = 1, button = 'Left' } },
  mods = 'NONE',
  mouse_reporting = true,
  action = wezterm.action.ExtendSelectionToMouseCursor 'Cell',
})
table.insert(config.mouse_bindings, {
  event = { Up = { streak = 1, button = 'Left' } },
  mods = 'NONE',
  mouse_reporting = true,
  action = wezterm.action.ExtendSelectionToMouseCursor 'Cell',
})
```


