---
title: CLI Frontend Configuration
description: Configure the interactive CLI, its history, terminal output, TUI turn footers, and keybindings.
---

# CLI frontend configuration

Use `[frontend_cli]` to adjust the interactive chatbot prompt, local history, terminal output, and TUI per-turn reply footer. The table supports partial TOML overrides, and **all settings in this section hot-reload**. Omitted values keep their defaults.

| Setting | Type and default | Behavior |
| --- | --- | --- |
| `prompt` | String; `"rcode> "` | Text displayed at the input prompt; its formatted prefix also appears on submitted echoes and replayed user messages. |
| `history_file` | Optional path; unset | File used to persist CLI input history. If set, it must be non-empty. Changing the path keeps histories separate: rcode uses the newly selected file rather than merging it with the previous file. |
| `enable_syntax_highlighting` | Boolean; `true` | Enables fenced-code syntax highlighting in the TUI. It is relevant to builds compiled with `--features tui`; it has no visible effect in the plain line-oriented CLI. |
| `show_subagent_tree` | Boolean; `true` | Shows subagent spawn and completion notices for the focused session. |
| `show_tool_output` | Boolean; `true` | Shows tool start/completion notices and raw tool output chunks. Set it to `false` to reduce terminal noise. |
| `enable_mouse_scroll` | Boolean; `false` | Enables mouse-wheel transcript scrolling in the TUI when true. Hot-reloadable. |
| `show_thinking` | Boolean; `false` | TUI-only display preference. When true, expands provider-supplied thinking text in the live and replayed transcript instead of one `thinking` hint per turn. Display-only and hot-reloadable; see [Thinking display](#thinking-display). |
| `top_status_bar` | Array of strings; `["{session}"]` | TUI top status-bar templates, replacing the former top session-list/header display. Uses the same template syntax as `status_bar`. An empty array hides only the top bar and its divider; the bottom bar remains visible, with its divider when space permits. |
| `status_bar` | Array of strings; `["{turn_status}", "{background_busy}", "{model}", "config v{config_version}"]` | TUI bottom status-bar templates; each string supports `{key}` substitutions and formatting tags. |
| `turn_footer` | Array of strings; `["in {turn_input_tokens}", "out {turn_output_tokens}", "cached {turn_cache_read_input_tokens}", "{turn_duration_seconds} s", "~{turn_estimated_output_tokens_per_second} tps"]` | Independent TUI per-turn reply footer templates. Omitted uses this shared default; `[]` disables the footer. |
| `divider_color` | String; `"dark_gray"` | TUI divider color used for both separators: one below the top status bar and one above the bottom status bar. |

## TUI keybindings

`[frontend_cli.keybindings]` is available only in builds compiled with `--features tui`. The table supports partial overrides; omitted actions retain these defaults:

| Setting | Default | Action |
| --- | --- | --- |
| `submit` | `"enter"` | Submit the current input. |
| `newline` | `"shift+enter"` (`"enter"` if `submit` is neither `"enter"` nor `"return"`) | Insert a newline in the prompt. |
| `clear_input` | `"ctrl+c"` | Clear a non-empty draft input without interrupting. |
| `cancel_turn` | `"ctrl+c"` | Cancel the focused session's active turn. |
| `next_session` | `"ctrl+n"` | Focus the next session. |
| `scroll_up` | `"pageup"` | Scroll the transcript up. |
| `scroll_down` | `"pagedown"` | Scroll the transcript down. |
| `quit` | `"ctrl+q"` | Request a graceful exit. |

Write each binding as optional modifiers followed by one key name, separated by `+` (for example, `ctrl+shift+x` or `alt+left`). Modifier names are case-insensitive:

- Control: `ctrl` or `control`
- Alt: `alt`, `option`, or `opt`
- Shift: `shift`

Supported key names are any single-character key; `space`; `enter` or `return`; `esc` or `escape`; `tab`; `backspace`; `delete` or `del`; `insert` or `ins`; `up`, `down`, `left`, or `right`; `home`; `end`; `pageup` or `page-up`; `pagedown` or `page-down`; and `f1` through `f12`.

Keybindings run in two priority tiers. `clear_input` has highest priority and clears the draft only when it is non-empty. The second tier contains `cancel_turn`, `quit`, `submit`, `newline`, `next_session`, `scroll_up`, and `scroll_down`. Actions in the same tier must use distinct chords, but chords may be shared across tiers. By default, `clear_input` and `cancel_turn` both use `"ctrl+c"`: a non-empty draft is cleared first, while an empty draft lets `cancel_turn` run.

Empty, unsupported, or same-tier duplicate bindings make a configuration candidate invalid; on reload, rcode keeps the active bindings. The `newline` default is `"shift+enter"` unless `submit` is overridden to something other than `"enter"` or `"return"`, in which case it is `"enter"`. For build instructions and the plain CLI/TUI distinction, see the [chatbot preset guide](/presets/chatbot).

```toml
[frontend_cli]
prompt = "rcode> "
history_file = "./.rcode-history"
enable_syntax_highlighting = true
show_subagent_tree = true
show_tool_output = true
enable_mouse_scroll = false
show_thinking = false

[frontend_cli.keybindings]
submit = "enter"
newline = "shift+enter"
clear_input = "ctrl+c"
cancel_turn = "ctrl+c"
next_session = "ctrl+n"
scroll_up = "pageup"
scroll_down = "pagedown"
quit = "ctrl+q"
```

## Thinking display

Some providers can return readable reasoning text (thinking) separately from answer text. TUI builds retain that text in the per-session transcript, including for background sessions and turns that are still running, and they restore completed thinking when a stored session is reopened. The plain line-oriented CLI does not display thinking.

With `show_thinking = false` (the default), each turn that produced thinking shows one `thinking` hint, no matter how many streamed fragments or model calls contributed. With `show_thinking = true`, the TUI renders the retained text literally as it arrives. Changing the setting applies immediately to retained live and replayed content.

When a successful response includes completed readable thinking, rcode saves it with the assistant message as display-only history metadata: the reserved `thinking_display` field records the generating turn ID and the thinking text. Because it belongs to the message, it is preserved by stored conversation history and by checkpoints that capture that history, and it is visible to history readers and to subscribers of the completed-response event. It is not a separate output or transcript record, and the completed-response event does not add a second copy to the live transcript.

When the TUI reopens a stored session, it seeds replayed thinking from valid `thinking_display` metadata before the associated answer and applies the current `show_thinking` value and any temporary `/thinking` choice. Only completed responses that were stored can be restored; streamed fragments from unfinished, failed, or otherwise uncompleted attempts are not recoverable, and messages with missing, malformed, or empty metadata show nothing. Replay uses the stored turn ID to group thinking and does not reconstruct the original order of stream fragments.

Thinking is display-only. The runtime strips `thinking_display` from request-message copies before the `LLM_BEFORE_REQUEST` hook and the provider request, so it is never sent back to the provider or used as provider-native continuation state. Provider-native signatures and `redacted_thinking` blocks are not rendered as readable thinking; when an adapter returns them in native continuation, they may be retained separately in the `provider_continuation` payload. The setting does not change the model, the requested reasoning effort, request encoding, or conversation context. Neither the hint nor the thinking text enters the generic output hook or the daemon output relay. Live thinking retention remains subject to the normal transcript retention limit.

Native provider continuation is separate from thinking display: `show_thinking` never renders the opaque `provider_continuation` payload. When a supported adapter returns native payload, it remains attached to the assistant message in history, checkpoints, and completed-response events, and may contain sensitive provider-returned data. It follows existing history and checkpoint retention behavior. `LLM_BEFORE_REQUEST` receives message copies without `provider_continuation`, and `LLM_AFTER_RESPONSE` does not receive the native envelope.

### `/thinking` command

In TUI builds, `/thinking on` expands retained thinking and `/thinking off` collapses it back to the hint. Bare `/thinking` toggles the current display preference. An invalid argument prints usage without changing the preference. The command works while a turn is active, affects only the current frontend instance, and never writes configuration; it is not available in the plain CLI.

The `/thinking` choice is temporary. Whenever rcode applies a newer effective configuration version, the configured `show_thinking` value replaces the temporary choice, even if `show_thinking` itself did not change. Rejected reloads and reloads that apply no new effective version (an `Unchanged` result, or a pending-only `Partial` with no effective change) leave the temporary choice in place. Set `show_thinking` in configuration to persist a preference across such reloads and restarts.

## TUI formatting and status bar

These settings apply to builds compiled with `--features tui`. The TUI prompt and both status-bar template fields, `top_status_bar` and `status_bar`, accept `{bold}`, `{italic}`, `{dim}`, `{underline}`, `{rust}` (foreground `#CE412B`), `{#RRGGBB}` (foreground), `{bg:#RRGGBB}` (background), and `{reset}`. Both fields use the same template syntax. <span v-pre>Use `{{` and `}}` for literal braces: `{{ready}}` renders as `{ready}`.</span> When `prompt` is omitted, the default `"rcode> "` receives an implicit `{rust}` tag; an explicitly configured prompt does not. The formatted prompt appears in the input bar, the submitted-input echo, and replayed user messages, but styling applies only to the prompt prefix, never to the message text; continuation lines align with the prefix's visible width. Rendered output keeps the same spacing live and in replay: a submitted-input echo, each completed turn output block, and each notice end with one trailing blank line, and adjacent block boundaries do not add a second. Replay does not add notices absent from the stored messages.

```toml
[frontend_cli]
prompt = "{bold}{rust}rcode> {reset}"
status_bar = [
  "{bold}{model}{reset}",
  "{#CE412B}{turn_status}{reset}",
  "{bg:#202020}config v{config_version}{reset}",
  "{{ready}}",
]
divider_color = "rust"
```

`divider_color` sets both one-row separators: the top sits immediately below the top status bar and the bottom immediately above the bottom status bar. An empty `top_status_bar` hides only the top bar and its divider. In compact layouts, the bottom divider is omitted first; in very short layouts, both dividers are omitted to preserve the status bars, input, and transcript. Both separators are shown when space permits.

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

Token styles use the existing foreground-only palette: keywords and storage are magenta; comments are dim dark gray; strings are green; numbers and constants are yellow; functions are bold cyan; types are light cyan; tags are blue; attributes are yellow; and variables are blue. Markdown and code rendering add no background color or reverse video. Explicit formatting such as `{bg:#202020}` remains available for the prompt and status bar.

Both templates use `{key}` substitutions: provider-backed values come from the root `StatusBarRegistry`, and the TUI also supplies the session and metrics placeholders below. The TUI passes the focused session ID to status-bar providers.

| Key | Source | Value |
| --- | --- | --- |
| `turn_status` | `rcode-agent-runtime` provider | Active-turn status for the focused session; empty when idle. |
| `model` | `rcode-agent-runtime` provider | Active model specification for the focused session; empty when unavailable. |
| `session` | `rcode-agent-runtime` provider | Focused session title, or its ID when untitled; empty when no session applies. |
| `background_busy` | `rcode-agent-runtime` provider | Busy background-session count; empty when none are busy. |
| `config_version` | `rcode-config-loader` provider | Effective configuration version as a decimal string. |
| `session_state` | CLI focused-session state | `busy`, `idle`, or `unknown`. |
| `session_created_at_ms` | Focused `SessionMeta` | `created_at_ms` in Unix milliseconds. |
| `last_root_turn_status` | `TurnMetricsSummary` | Last root turn's `TurnCompletionStatus` in snake_case. |
| `last_root_turn_completed_at_ms` | `TurnMetricsSummary` | Last root turn completion time in Unix milliseconds. |
| `last_root_turn_duration_ms` | `TurnMetricsSummary` | Last root turn duration in milliseconds. |
| `live_session_count` | `SessionController` | Active session count for this process; stored-only sessions are excluded. |
| `recorded_root_turns` | `TurnMetricsSummary` | Recorded root-turn count. |
| `recorded_subagent_turns` | `TurnMetricsSummary` | Recorded subagent-turn count. |
| `provider_completed_responses` | `TurnMetricsSummary` | Completed provider responses across root and subagent turns. |
| `tool_successes` | `TurnMetricsSummary` | Recorded tool successes across root and subagent turns. |
| `tool_failures` | `TurnMetricsSummary` | Recorded tool failures across root and subagent turns. |
| `input_tokens` | `TurnMetricsSummary` | Recorded input-token total across root and subagent turns. |
| `output_tokens` | `TurnMetricsSummary` | Recorded output-token total across root and subagent turns. |
| `cache_read_input_tokens` | `TurnMetricsSummary` | Recorded cache-read input-token total across root and subagent turns. |
| `cache_write_input_tokens` | `TurnMetricsSummary` | Recorded cache-write input-token total across root and subagent turns. |
| `subagent_provider_completed_responses` | `TurnMetricsSummary.subagent_totals` | Completed provider responses for subagent turns only. |
| `subagent_tool_successes` | `TurnMetricsSummary.subagent_totals` | Recorded tool successes for subagent turns only. |
| `subagent_tool_failures` | `TurnMetricsSummary.subagent_totals` | Recorded tool failures for subagent turns only. |
| `subagent_input_tokens` | `TurnMetricsSummary.subagent_totals` | Recorded input-token total for subagent turns only. |
| `subagent_output_tokens` | `TurnMetricsSummary.subagent_totals` | Recorded output-token total for subagent turns only. |
| `subagent_cache_read_input_tokens` | `TurnMetricsSummary.subagent_totals` | Recorded cache-read input-token total for subagent turns only. |
| `subagent_cache_write_input_tokens` | `TurnMetricsSummary.subagent_totals` | Recorded cache-write input-token total for subagent turns only. |

Missing providers, `None` results, or a missing registry substitute as empty; empty rendered items are filtered out, and the remaining items are joined with ` · `. Unavailable summaries or reads, absent last-root records, unsupported child-only totals, and unreported token dimensions are unknown and render empty, never as zero. Token sums are exact only when every completed response reported that dimension and no overflow occurred; otherwise they render as `≥<known_sum>`. Saturated `u64` counters render as `≥<value>`. These are recorded lower bounds, not billing totals.

Provider values and TUI display values are distinct. For TUI display, `{session}` uses the focused title only when it does not contain the full `SessionId`; otherwise it shows a generic ID-free label. `{turn_status}` shows only the focused session's active-turn status and never includes a full session ID. Both are empty without a focused session, and `{turn_status}` is empty when that session is idle. These display rules do not change provider return values, other substitutions (including `{background_busy}`), or the daemon's `status.get`.

User extensions can register additional keys. The TUI refreshes both bars after `status_bar.updated` and relevant session, turn, metadata, or configuration changes without appending transcript content. Turn status is available in either bar, with no duplicate badge in the input bar. A busy focused session still blocks normal turn submission until its active turn completes.

### Per-turn reply footer

`turn_footer` is independent of `top_status_bar` and `status_bar`; only TUI builds render it. Its shared default is `["in {turn_input_tokens}", "out {turn_output_tokens}", "cached {turn_cache_read_input_tokens}", "{turn_duration_seconds} s", "~{turn_estimated_output_tokens_per_second} tps"]`. Set it to `[]` to hide all per-turn footers. To re-enable them, remove the field to restore the shared default or set a non-empty custom template. The field remains hot-reloadable, and changes reproject retained live and replayed footers.

The footer uses the same style tags and literal-brace escapes as the status bars above. The default can be written explicitly as:

```toml
[frontend_cli]
turn_footer = [
  "in {turn_input_tokens}",
  "out {turn_output_tokens}",
  "cached {turn_cache_read_input_tokens}",
  "{turn_duration_seconds} s",
  "~{turn_estimated_output_tokens_per_second} tps",
]
```

The footer is ordinary transcript text beneath each accepted final root or registered child reply and wraps normally at the terminal width. There is exactly one blank line before and after a visible footer. Partial streams, tool-call intermediates, failed replies, and replies without an exact accepted answer anchor do not get a footer.

When a stored session is reopened, registered child final replies are replayed under their exact originating root input, before that root turn's final answer when one exists. A footer is restored only for the exact anchored reply with its matching execution record; legacy or unanchored replies are never guessed into place. If a metric record is missing or does not match, the answer remains and only its footer is omitted.

| Placeholder | Value |
| --- | --- |
| `turn_input_tokens` | Numeric input-token count; a truthful lower bound has a leading `≥`. |
| `turn_uncached_input_tokens` | Numeric input-minus-cache-read count only when both measurements are reported; missing pairs are unreported, and cache-write input remains included. This records completed-response measurements, not a count specific to the current prompt; a truthful lower bound has a leading `≥`. |
| `turn_output_tokens` | Numeric output-token count; a truthful lower bound has a leading `≥`. |
| `turn_cache_read_input_tokens` | Numeric cache-read input-token count only; a truthful lower bound has a leading `≥`. |
| `turn_cache_write_input_tokens` | Numeric cache-write input-token count only; a truthful lower bound has a leading `≥`. |
| `turn_total_tokens` | Numeric total-token count, available only when the exact total is recorded. |
| `turn_completed_at_ms` | Numeric completion timestamp in milliseconds since the Unix epoch. |
| `turn_duration_ms` | Numeric execution duration in milliseconds; a saturated duration has a leading `≥`. |
| `turn_duration_seconds` | Duration derived from `turn_duration_ms` in seconds, with up to three decimal places, trailing zeros trimmed, and `≥` for a saturated duration. |
| `turn_estimated_output_tokens_per_second` | Estimated request-throughput rate: matched normalized provider-reported output tokens divided by successful streamed HTTP request durations, rounded to one decimal place (ties upward). The value is numeric only; it is unavailable without complete, nonsaturated pair coverage and positive sums. |

To display the optional uncached-input metric, use a custom footer; the shared default remains unchanged:

```toml
[frontend_cli]
turn_footer = ["uncached {turn_uncached_input_tokens}"]
```

Built-in `{turn_*}` values contain only numbers (including a decimal point where needed) or a truthful numeric lower bound prefixed by `≥`; labels and units come from the template. The `~` in the default estimated-rate template is literal, not part of the placeholder value: a raw value of `12.3` renders as `~12.3 tps`. For example, the default labels cache-read input tokens only; cache-write input tokens remain available through `turn_cache_write_input_tokens`. Seconds are derived from the recorded millisecond duration, with at most three fractional digits and trailing zeros removed. A duration of `1,250` ms therefore renders as `1.25`, while `2,000` ms renders as `2`.

Token counts are unknown when no completed responses reported that dimension; unknown values render empty, never as zero. Counts with incomplete response coverage, overflow, or saturation are lower bounds and render with `≥`; a reported exact zero remains `0`. The total appears only when the exact total is available.

The estimated rate uses only accepted real provider completions. For each response, Runtime pairs its positive normalized provider-reported output-token count with that same response's positive successful-request duration before `LLM_AFTER_RESPONSE` can mutate it. A value is available only when there is a pair for every accepted provider completion in the turn, the nonzero completion count is nonsaturated, both paired sums are positive, and neither sum overflowed. Non-streaming completions and streamed completions without a positive output-and-duration pair remain in the coverage denominator, so they leave the rate unavailable; failed attempts and synthetic completions are excluded.

The request duration starts immediately before dispatch of the successful HTTP attempt, after request preparation and any retry backoff, and ends at the body read that completes its accepted native terminal frame. It includes network delivery, provider queueing and prefill, hidden work, and proxy delivery; it excludes prior failed attempts and their retry backoff, runtime admission-queue waits, and tool execution between requests. This is one request-level interval, not a sum of visible fragment gaps: one buffered read can contain the accepted terminal and still yields the full dispatch-to-terminal duration, so buffering does not collapse the denominator. For Responses, `Completed` still waits for successful clean-EOF/tail validation, but that post-terminal validation time is excluded; invalid tail data means no accepted response or pair. The estimate is a client-side request-throughput approximation, not model decode speed or whole-execution time, and never falls back to `turn_duration_ms`.

Legacy raw `stream_output` metrics remain preserved and readable in turn-metric records, but new observations do not populate that field and the footer never projects it. It is not converted or backfilled into `request_output`; legacy records without request-output pairs therefore have no estimated rate, and journals/checkpoints are not rewritten.

Custom-footer owners must replace `{turn_output_tokens_per_second}` with `{turn_estimated_output_tokens_per_second}`; the old key is obsolete, unrecognized, and substitutes nothing. Unknown placeholders are filtered out, and a footer with no known values is omitted.



## TUI prompt completion and history

Typing `/` opens floating command completions and usage hints above the prompt; a prefix such as `/switch ` shows matching completions. Press `Tab` to insert a completion into the input, including known session IDs for `/switch` and `/close`. While the popup is open, `Up` and `Down` select candidates; `Esc` dismisses it. Use the `newline` binding to enter multi-line input (`Shift+Enter` by default, or `Enter` if `submit` is set to something other than `enter` or `return`). With the popup closed, `Up` and `Down` move between input lines before navigating input history; moving past the newest entry restores the unsent draft.

On TUI startup, `rcode` enables Kitty keyboard disambiguation (`DISAMBIGUATE_ESCAPE_CODES`), so terminals supporting the Kitty keyboard protocol—such as Kitty, Ghostty, WezTerm, Alacritty, iTerm2 with CSI-u, and Windows Terminal—can distinguish `Shift+Enter` from `Enter`. If your terminal or multiplexer does not forward modified `Enter` chords (for example, macOS Terminal.app or `tmux` without `extended-keys`), rebind `submit` (for example, `submit = "ctrl+s"`), which automatically defaults `newline` to `"enter"`, or set an explicit chord for `newline`.

Transcript scrolling uses `PageUp` and `PageDown` by default. To scroll with the mouse wheel, set `enable_mouse_scroll = true` under `[frontend_cli]`; it is disabled by default and hot-reloadable.

### Terminal-native mouse selection

These optional snippets go in your terminal's configuration; rcode never applies them. They let the terminal handle a straight left-button drag for text selection rather than sending it to the TUI. They do not bind the wheel: to scroll the TUI with the mouse wheel, separately set `[frontend_cli] enable_mouse_scroll = true`.

After selecting text, use your terminal's normal copy shortcut (`Cmd+C` on macOS, typically `Ctrl+Shift+C` elsewhere). This does not change `Ctrl+C` or rcode clipboard behavior.

These mappings apply to mouse-grabbing apps generally, so they can also take these left-button gestures away from an app. Reconcile existing conflicting mouse or wheel mappings, and note that not every terminal supports the same mapping.

For Kitty, add this to `kitty.conf` ([mouse actions](https://sw.kovidgoyal.net/kitty/conf/#mouse-actions)):

```conf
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


