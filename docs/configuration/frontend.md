---
title: Frontend Configuration
description: Configure shared TUI status bars and per-turn footer templates.
---

# `[frontend]` configuration

`[frontend]` contains the templates shared by the CLI TUI and the daemon status APIs. The shared scanner, defaults, and safe placeholder projections are specified by `PROTO-API-09`. Its fields support partial TOML overrides: omitted fields use the defaults below, while an explicitly empty array stays empty. The component-specific settings are documented in [CLI frontend configuration](/configuration/frontend-cli) and [daemon frontend configuration](/configuration/frontend-daemon).

| Setting | Type and default | Behavior |
| --- | --- | --- |
| `top_status_bar` | Array of strings; `["{session}"]` | TUI top status-bar template items. |
| `status_bar` | Array of strings; `["{turn_status}", "{background_busy}", "{model}", "config v{config_version}"]` | TUI bottom status-bar template items. |
| `turn_footer` | Array of strings; `["in {turn_input_tokens}", "out {turn_output_tokens}", "cached {turn_cache_read_input_tokens}", "{turn_duration_seconds} s", "~{turn_estimated_output_tokens_per_second} tps"]` | TUI per-turn footer template items. |

The exact default arrays can also be written explicitly:

```toml
[frontend]
top_status_bar = ["{session}"]
status_bar = ["{turn_status}", "{background_busy}", "{model}", "config v{config_version}"]
turn_footer = [
  "in {turn_input_tokens}",
  "out {turn_output_tokens}",
  "cached {turn_cache_read_input_tokens}",
  "{turn_duration_seconds} s",
  "~{turn_estimated_output_tokens_per_second} tps",
]
```

## Template syntax

The status bars and footer use a shared, single-pass brace scanner:

- <span v-pre>`{{`</span> and <span v-pre>`}}`</span> each emit one literal brace. <span v-pre>`{{ready}}` renders as `{ready}`.</span>
- A lone `}` is literal. A `{` pairs with the next `}`; if there is no closing brace, the `{` is literal. Empty `{}` is literal.
- A nonempty `{name}` is a placeholder unless it is one of the recognized style tags below. The first following `}` closes the name; placeholders do not nest.
- Inserted values are inert and are not scanned again for placeholders or style tags.

Recognized style tags are:

| Tag | Effect |
| --- | --- |
| `{bold}` | Bold text. |
| `{italic}` | Italic text. |
| `{dim}` | Dim text. |
| `{underline}` | Underlined text. |
| `{rust}` | Rust foreground color `#CE412B`. |
| `{#RRGGBB}` | Foreground RGB color. The value must contain exactly six ASCII hexadecimal digits; hex letters are case-insensitive. |
| `{bg:#RRGGBB}` | Background RGB color, with the same six-digit requirement. |
| `{reset}` | Reset to the default style. |

A tag that looks like a style but is invalid (for example, `{#12}`) is treated as a placeholder. An unresolved placeholder disappears in a status bar or footer; in the prompt it remains literal. There is no percent or dollar interpolation or escape syntax: `%`, `$`, backslashes, and shell-looking characters are ordinary template text. There is no precision directive or configurable item-separator grammar: for example, `{value:.2}` is the placeholder named `value:.2`, not a request to format to two decimal places. TOML quoting and the configuration loader's separate leading-`!` command-string handling happen before template rendering; see [Command-based string values](/configuration/#command-based-string-values).

Status-bar items that render to empty text are omitted; remaining items are joined by ` · `. Text around an unavailable placeholder remains, so `model: {model}` can render as `model: `.

## Command presentation templates

Shared command presentations use the same recognized style tags and brace escapes as status templates; they are generated command output, not a `[frontend]` setting, and do not resolve status placeholders. A complete nonempty expression such as `{session}` or `{unknown}` remains literal, including its braces; <span v-pre>`{{`</span> and <span v-pre>`}}`</span> each produce one literal brace. `Presentation::plain_text()` removes recognized style tags, unescapes braces once, preserves line breaks, and neutralizes unsafe controls. Use `push_literal(&str)` when appending projected text so its braces and controls remain literal rather than becoming markup or terminal commands.

## Built-in top and bottom bar placeholders

Top and bottom bars resolve the built-in values below. The focused session means the TUI's focused session or the explicitly requested live session for a daemon bar read.

| Placeholder | Value |
| --- | --- |
| `session` | Safe focused-session title. A blank title or title exposing a known full session ID is rejected; control characters become spaces. If the focused session has no safe title, the value is the literal `session`; it is empty without a focused session. |
| `turn_status` | `turn running` when the focused session is busy or has an active turn; empty when it is known idle or there is no focus; unavailable when activity is unknown. |
| `background_busy` | Empty at zero; otherwise `<n> background session(s) busy`, excluding the focused session. |
| `model` | Focused session's model specification, when available. |
| `config_version` | Effective configuration version as a decimal string. |
| `session_state` | `busy`, `idle`, or `unknown`; no focused session is `unknown`. |
| `session_created_at_ms` | Focused session creation time in Unix milliseconds. |
| `live_session_count` | Process-local live-session count, excluding stored-only sessions; calculated only when requested. |
| `last_root_turn_status` | Last recorded root-turn status: `completed`, `short_circuited`, `cancelled`, `max_iterations_reached`, or `failed`. |
| `last_root_turn_completed_at_ms` | Last root-turn completion time in Unix milliseconds. |
| `last_root_turn_duration_ms` | Last root-turn duration in milliseconds. |
| `recorded_root_turns` | Number of recorded root turns. |
| `recorded_subagent_turns` | Number of recorded subagent turns. |
| `provider_completed_responses` | Completed provider responses across root and subagent turns. |
| `tool_successes` | Recorded successful tool results across root and subagent turns. |
| `tool_failures` | Recorded failed tool results across root and subagent turns. |
| `input_tokens` | Recorded input-token total across root and subagent turns. |
| `output_tokens` | Recorded output-token total across root and subagent turns. |
| `cache_read_input_tokens` | Recorded cache-read input-token total across root and subagent turns. |
| `cache_write_input_tokens` | Recorded cache-write input-token total across root and subagent turns. |
| `subagent_provider_completed_responses` | Completed provider responses for subagent turns only, read from `subagent_totals`. |
| `subagent_tool_successes` | Successful tool results for subagent turns only, read from `subagent_totals`. |
| `subagent_tool_failures` | Failed tool results for subagent turns only, read from `subagent_totals`. |
| `subagent_input_tokens` | Input-token total for subagent turns only, read from `subagent_totals`. |
| `subagent_output_tokens` | Output-token total for subagent turns only, read from `subagent_totals`. |
| `subagent_cache_read_input_tokens` | Cache-read input-token total for subagent turns only, read from `subagent_totals`. |
| `subagent_cache_write_input_tokens` | Cache-write input-token total for subagent turns only, read from `subagent_totals`. |

Summary-backed values require a focused session and an available summary. A missing summary, last record, child total, or unreported token dimension is unknown, not zero. Token totals with incomplete coverage or overflow render as `≥<known_sum>`; saturated counters render as `≥<value>`. An exactly reported zero remains `0`. These are recorded totals or lower bounds, not billing totals. Summary data is requested only when a selected bar template uses a summary-backed placeholder.

## Per-turn footer placeholders

Footer values refer to the exact accepted root or registered child reply's execution record, not to an aggregate session summary. They are numeric strings without labels or units; put labels and units in the template. `≥` marks a truthful lower bound.

| Placeholder | Value and availability |
| --- | --- |
| `turn_input_tokens` | Input-token count for the exact execution. |
| `turn_uncached_input_tokens` | Input minus cache-read tokens, only for reported pairs; cache-write input remains included. |
| `turn_output_tokens` | Output-token count. |
| `turn_cache_read_input_tokens` | Cache-read input-token count. |
| `turn_cache_write_input_tokens` | Cache-write input-token count. |
| `turn_total_tokens` | Checked sum of the exact input and output token totals; available only when both are exact and their sum does not overflow. |
| `turn_completed_at_ms` | Completion timestamp in Unix milliseconds. |
| `turn_duration_ms` | Execution duration in milliseconds; `≥` if saturated. |
| `turn_duration_seconds` | The same duration converted to seconds, with up to three fractional digits and trailing zeros removed; `≥` if saturated. |
| `turn_estimated_output_tokens_per_second` | Estimated request-throughput rate: paired normalized provider-reported output tokens divided by successful streamed request durations, rounded to one decimal place with ties upward. |

A token dimension with no reporting responses is unavailable. Incomplete coverage, overflow, or saturation produces a lower bound; an exact reported zero remains `0`. `turn_total_tokens` is unavailable if either dimension is not exact or their sum overflows. `turn_output_tokens_per_second` is obsolete, is not an alias, and is not a recognized placeholder.

The estimated rate uses positive normalized provider-reported output-token counts paired with positive successful-request durations for the same accepted provider completions. It is available only when every accepted provider completion has a pair, the completion count is nonzero and nonsaturated, both paired sums are positive, and neither sum overflowed. Accepted non-streaming completions and streamed completions without a positive output-and-duration pair remain in the coverage denominator and make the rate unavailable; failed attempts and synthetic completions are excluded. The duration runs from dispatch of the successful HTTP attempt (after request preparation and retry backoff) through the body read that completes its accepted native terminal frame. It includes network delivery, provider queueing and prefill, hidden work, and proxy delivery; it excludes failed attempts and their retry backoff, runtime admission-queue waits, and tool execution between requests. This is a request-level measure, not a sum of visible fragment gaps. For Responses, clean-EOF/tail validation must still succeed before completion is accepted, but its post-terminal time is excluded. The estimate approximates client-side request throughput, not model decode speed or whole-execution time, and it never falls back to `turn_duration_ms`. Historical raw `stream_output` metrics are not converted or backfilled into request-output pairs; records without those pairs have no estimated rate.

A footer item containing recognized turn-metric placeholders is omitted when none of those placeholders has a value. The whole footer is omitted unless at least one recognized turn metric is available; once one is available, literal-only items may appear. Unknown footer placeholders substitute nothing. Nonempty rendered footer items are joined by ` · `.

## Operation-message notifications

`operation.message` is a root/global event with a required, stable `kind`. It is separate from `activity.completed`, direct results, and the events that establish application state (`PROTO-API-03`, `PROTO-API-12`). The complete canonical kind list is:

| `kind` |
| --- |
| `session.create` |
| `session.close` |
| `session.delete` |
| `session.model.update` |
| `config.reload` |
| `config.set` |
| `config.unset` |
| `config.save` |
| `subagent.failed` |
| `subagent.cancelled` |
| `subagent.max_iterations` |
| `model.catalog.refresh` |
| `vault.key_file_fallback` |
| `config.extension.conflict` |

For each evaluation with conflicting extension fields, the Loader publishes one best-effort global warning with this kind. It lists sorted public conflict paths only, never values or owner IDs. Startup publication is deferred until `run` so the CLI subscription is ready; later subscribers receive no replay (`CFG-API-10`, [PROTO-API-12](https://github.com/rcodeai/rcode/blob/main/rcode/contracts/protocol/spec.md)). TUI builds can filter this kind with `hidden_notifications`; Plain output is unaffected.

In TUI builds, `[frontend.cli].hidden_notifications` filters these messages from the visible transcript and any open result overlay. Each entry is either an exact, case-sensitive kind ID or a single trailing `*` prefix; bare `*` matches every kind. Empty entries and embedded or repeated `*` are invalid. The setting defaults to `[]` and is hot-reloadable: changes reproject retained rows and messages under an open overlay without deleting or re-emitting them, or moving the manual reading position.

This filter changes only TUI presentation. It does not change event subscriptions or producer delivery. Plain CLI output is unaffected, and daemon delivery is unaffected; daemon clients receive global notifications only when they explicitly subscribe to the corresponding event.

For catalog discovery, a successful provider result is merged into and committed to the safe snapshot before `models.updated` is published. For an admitted explicit refresh, the single aggregate `operation.message` with kind `model.catalog.refresh` follows the selected providers' successful `models.updated` publication attempts. An automatic successful provider load likewise publishes its per-provider update before its summary. Failed, cancelled, stale, or superseded discovery does not publish `models.updated`; an admitted explicit refresh still has one terminal summary. These are publisher-attempt ordering rules, not a replay or cross-topic delivery guarantee. `models.updated` is only a wake-up hint; read the catalog again to get model rows.

## TUI providers, daemon status APIs, and prompt distinction

The top and bottom status bars are rendered in TUI builds. The plain line-oriented CLI does not render the status bars or per-turn footer. TUI bars can also use dynamic keys registered by extensions through the root `StatusBarRegistry`; callbacks are synchronous, receive the current `Scope` and optional focused `SessionId`, and must not perform I/O. Extensions publish `STATUS_BAR_UPDATED` when a provider value changes. See [Status bar providers](/developer/extensions#status-bar-providers).

TUI built-in display values are a safe projection and are not always identical to a provider's return value. In particular, TUI `{session}` uses an ID-free display title or generic label, and TUI `{turn_status}` never includes a session ID. Both are empty without a focused session, and `turn_status` is empty when the focused session is idle. The runtime `session` provider can return an untitled session's ID, and its `turn_status` provider can include a label; those provider values do not change the TUI display rules.

The daemon's `status.top.get` and `status.bottom.get` methods select these shared templates and return only recognized, safe built-in keys selected by the template in a `values` map. They do not return arbitrary `StatusBarRegistry` values or pre-rendered/style-applied text. Unknown, unsupported, or unavailable keys are omitted rather than guessed as zero. The daemon's separate legacy `status.get` method queries registered status providers; it is not the safe typed projection used by the bar methods. See the [daemon JSON-RPC reference](/presets/daemon#methods).

The CLI prompt is separate: configure it as `frontend.cli.prompt` in [CLI frontend configuration](/configuration/frontend-cli). In the TUI, the prompt shares style tags and literal-brace escapes, but it does **not** interpolate placeholders; an unknown `{name}` remains literal. The prompt starts bold, and the omitted default prompt `rcode> ` also receives an implicit rust foreground. An explicitly configured prompt does not receive that implicit color. Its formatted prefix appears in the input bar, submitted-input echoes, and replayed user messages; styling never extends into the message body.
