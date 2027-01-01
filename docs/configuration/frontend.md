---
title: Frontend Configuration
description: Configure shared TUI status bars and per-turn footer templates.
---

# `[frontend]` configuration

`[frontend]` contains the templates shared by the CLI TUI and daemon status APIs. Every top and bottom bar key is registered by an extension through the root `StatusBarRegistry`; Protocol defines no static bar key table or TUI override. Frontends select registered keys from these templates and project them from `StatusDisplayInput` (`PROTO-API-09`).

Its fields support partial TOML overrides: omitted fields use the defaults below, while an explicitly empty array stays empty. The shared `top_status_bar`, `status_bar`, and `turn_footer` templates are public typed settings declared by the frontend owner for private `/config show` inspection.

The component-specific settings are documented in [CLI frontend configuration](/configuration/frontend-cli) and [daemon frontend configuration](/configuration/frontend-daemon).

<ConfigSectionTable section="frontend" />

The exact default arrays can also be written explicitly:

```toml
[frontend]
top_status_bar = ["{session}"]
status_bar = ["{turn_status}", "{background_busy_count|hide_zero} background busy", "{model}", "config v{config_version}", "cache rate {cache_rate|percent}"]
turn_footer = [
  "in {turn_uncached_input_tokens|compact}",
  "out {turn_output_tokens|compact}",
  "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})",
  "{turn_duration_seconds} s",
  "~{turn_estimated_output_tokens_per_second} tps",
]
```

## Template syntax

The status bars and footer use a shared, single-pass brace scanner:

- <span v-pre>`{{`</span> and <span v-pre>`}}`</span> each emit one literal brace. <span v-pre>`{{ready}}` renders as `{ready}`.</span>
- A lone `}` is literal. A `{` pairs with the next `}`; if there is no closing brace, the `{` is literal. Empty `{}` is literal.
- A nonempty braced expression is a placeholder unless it is one of the recognized style tags below. The first following `}` closes the expression; placeholders do not nest.
- Status expressions use `{key}`, `{key|format}` or `{key|format|zone}`. Selection resolves a registered base key before the first `|`; otherwise it matches the exact expression. Unregistered or unknown expressions stay absent. All occurrences of one resolved key share a single raw projection value, regardless of their formats.
- Only rendering clients apply display formats and timezone choices to placeholder occurrences, after raw projection; the daemon returns the template unchanged in this syntax with raw values keyed once per resolved key. Formats and zones never apply to template literals or provider-supplied markup.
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

A tag that looks like a style but is invalid (for example, `{#12}`) is treated as a placeholder. An unresolved placeholder disappears in a status bar or footer; in the prompt, non-style expressions remain literal and are never resolved through the status registry.

There is no percent or dollar interpolation or escape syntax: `%`, `$`, backslashes, and shell-looking characters are ordinary template text. A colon does not introduce a precision directive: `{value:.2}` is the placeholder named `value:.2`, not a request to format to two decimal places; formats and zones use the pipe syntax above. There is no configurable item-separator grammar.

TOML quoting and the configuration loader's separate leading-`!` command-string handling happen before template rendering; see [Command-based string values](/configuration/#command-based-string-values).

For each top bar, bottom bar, or footer item containing placeholders, a rendering client hides the entire item if none of its placeholders resolves to nonempty text. This applies equally to registered keys and unknown names. Literal labels and style tokens do not count as values; zero is a value. For example, `model: {model}` is hidden when `model` is unavailable, while `model: 0` is kept.

A Count `hide_zero` format suppresses only a zero value for that occurrence. If no other placeholder in the item resolves, the item is hidden; other occurrences of the same raw zero value remain visible.

Keep literal-only items and items with at least one nonempty placeholder value. Filter hidden items before joining retained items by ` · `. Unknown placeholders provide no value; mixed items vanish only when every placeholder is absent or empty, because literal text alone does not keep them visible.

Within a retained item, when the template directly encloses a single unavailable registered placeholder in `(...)`, the client omits those parentheses and at most one immediately preceding ASCII space. It matches the original template, including formatted placeholders such as `({turn_cache_rate|percent})`, never substituted data. Parentheses containing other text stay.

Measured zero remains present, and unknown names keep surrounding literals. For example, `cached {turn_cache_read_input_tokens} ({turn_cache_rate})` renders as `cached 0` when only the rate is unavailable; a measured zero rate keeps `(0.0%)`.

### Display formats

Formats and zones are applied per placeholder occurrence by the rendering client after the shared raw projection (`PROTO-API-09`). Bar formatting follows each selected registered declaration's `StatusValueKind`; the independent per-turn footer keeps its own recognized metric formatting. Protocol and the daemon never resolve timezones or apply formats; unknown and unavailable values stay unavailable, and invalid or unsupported formats, dates, or zones fall back to the inert raw value. Keep units outside numbers in the template.

- **Counts** default to raw decimal and support `raw`, `grouped` (comma groups of three), `compact`, and `hide_zero`. `hide_zero` suppresses only a zero value for that occurrence; if no other placeholder resolves, the item is hidden. Compact leaves values below 1000 intact; otherwise it uses decimal `K`/`M`/`B`/`T`/`P`/`E` suffixes with one fractional digit, nearest rounding with ties up and carrying to the next suffix. A `≥` lower bound keeps its prefix and truncates rather than rounds up so it is never overstated. `raw` preserves the projected value.
- **Floating-point ratios** default to the raw decimal fraction and support `raw`, `fixed.N`, `percent`, and `percent.N`. `fixed.N` displays `N` fractional digits; `percent` and `percent.N` multiply by 100 and append `%`, with `percent` defaulting to one fractional digit. `N` is one digit from `0` through `6`. Round the projected decimal half up and retain trailing zeroes. Invalid directives fall back to the inert raw value; unknown or unavailable values stay unavailable and are never shown as zero.
- **Durations** default to seconds with three decimals and support `raw`, `seconds`, `seconds.0` through `seconds.3`, `ms`, `HH:mm:ss.SSS`, and `HH:mm:ss` (total hours, not wrapped at 24). `raw` preserves the projected value.
- **Timestamps** are raw Unix milliseconds and display by default as `yyyy-MM-dd HH:mm:ss` in the rendering client's local zone. They also support `raw`, or a pattern composed of `yyyy`, `MM`, `dd`, `HH`, `mm`, `ss`, `SSS`, and literal separators, optionally followed by a zone in the third field: `{key|pattern|zone}` where `zone` is `local`, `UTC`, a numeric `±HH:mm` offset, or an IANA zone name such as `Europe/Berlin`. Without a zone suffix, the pattern uses the local zone. The offset at the instant shown is used.
- **Text** values use raw text and reject numeric formatting with the inert raw fallback. Unknown and unavailable values stay unavailable.

Examples:

```text
{input_tokens}                  raw decimal
{input_tokens|compact}          1.2K
{input_tokens|grouped}          1,234
{cache_rate}                    0.125 (raw decimal fraction)
{cache_rate|fixed.2}            0.13 (half up: 0.125 rounded to two digits)
{cache_rate|fixed.3}            0.125
{turn_cache_rate|percent}       12.5% (default one fractional digit)
{turn_cache_rate|percent.0}     13%
{turn_cache_rate|percent.2}     12.50%
{turn_duration_seconds} s       1.200 s (default seconds with three decimals)
{turn_duration_ms|ms} ms        1200 ms
{turn_duration_seconds|HH:mm:ss.SSS}
{session_created_at_ms}         local yyyy-MM-dd HH:mm:ss
{session_created_at_ms|yyyy-MM-dd HH:mm:ss|UTC}
{session_created_at_ms|HH:mm:ss|+08:00}
{session_created_at_ms|HH:mm:ss|Europe/Berlin}
{session_created_at_ms|raw}
```

## Command presentation templates

Shared command presentations use the same recognized style tags and brace escapes as status templates; they are generated command output, not a `[frontend]` setting, and do not resolve status placeholders.

Ordinary expressions such as `{session}` or `{unknown}` remain literal, including braces; <span v-pre>`{{`</span> and <span v-pre>`}}`</span> each produce one literal brace.

Presentations also support explicit inline timestamp directives parsed by `parse_presentation_timestamp`: `{ts:<unix_ms>}`, `{ts:<unix_ms>|<pattern>}`, and `{ts:<unix_ms>|<pattern>|<zone>}` (`Presentation::push_timestamp`, `PROTO-API-09`).

`<pattern>` accepts `raw`, `short`, or any timestamp pattern from [Display formats](#display-formats). `<zone>` accepts `local`, `UTC`, a fixed `±HH:mm` offset, or an IANA zone name.

Timezone-aware clients such as the TUI format inline timestamps in the target zone (client local zone by default). `short` renders `HH:mm` on the same calendar date in that zone, `MM-dd HH:mm` within 180 days, and `yyyy-MM-dd HH:mm` otherwise.

`Presentation::plain_text()` remains pure with no clock or system-timezone lookup. `UTC` and valid fixed `±HH:mm` offsets render directly (`yyyy-MM-dd HH:mm` for `short`, `yyyy-MM-dd HH:mm:ss` by default), and omitted or `local` zones fall back to UTC with a trailing `Z`.

Invalid patterns, out-of-range dates, or named IANA zones fall back to the raw millisecond value in `plain_text()`.

Use `push_literal(&str)` when appending dynamic text so braces and controls stay literal rather than becoming style tags, terminal commands, or forged `{ts:...}` directives (for example, <span v-pre>`{{ts:123|short}}`</span> stays literal).

`Presentation.quote_blocks: bool` defaults to false and is omitted from wire JSON when false; when true on a popup, leading Markdown `> ` markers denote nested quotes, stay in plain content and RPC, and may render as bars in styled clients. No other Markdown interpretation is implied.

Structured command popups (such as `/config`, `/provider ls`, and `/usage`) apply the shared `PROTO-API-09` semantic foreground roles, separate peer sections with blank lines, and scope styles with `{reset}`. Every state remains distinguishable by text or labeled symbols without color.

## Registered top and bottom bar keys

Every top and bottom bar key is registered by an extension through the root `StatusBarRegistry`. Declarations expose a public key, description, `StatusValueKind`, and `StatusValueDemand`; no static Protocol key table exists. The focused session means the TUI's focused session or the explicitly requested live session for a daemon bar read. Values are raw projections; rendering clients apply formats per placeholder occurrence, and daemon bar reads return them unchanged.

| Key | Kind | Value |
| --- | --- | --- |
| `session` | Text | Safe focused-session title. A blank title or title exposing a known full session ID is rejected; control characters become spaces. Without a safe title, the registered provider returns the literal `session`; it is empty without focus and never substitutes a raw ID. |
| `role` | Text | Frozen selected main role name; empty without a focused session or selected main role. |
| `turn_status` | Text | `turn running` when the focused session is busy or has an active turn; empty when known idle or there is no focus; unavailable when activity is unknown. |
| `session_state` | Text | `busy`, `idle`, or `unknown`; no focused session is `unknown`. |
| `busy` | Text | `true` when the focused session is busy (queued or running), `false` when known idle; unavailable otherwise. |
| `model` | Text | Focused session's model specification, when available. |
| `session_created_at_ms` | Timestamp | Focused session creation time in raw Unix milliseconds. |
| `background_busy_count` | Count | Number of busy background sessions excluding the focused session, including raw `0`; unavailable when not requested. The default bottom template renders `{background_busy_count|hide_zero} background busy`. |
| `live_session_count` | Count | Process-local live-session count including `0`, excluding stored-only sessions; global and independent of focus. |
| `session_dir` | Text | Live session directory, with a captured home prefix abbreviated to `~`; unavailable when missing. Demands `paths`. |
| `session_dir_name` | Text | Original basename of the live session directory, using the root representation for a filesystem root; unavailable when missing. Demands `paths`. |
| `config_version` | Count | Effective configuration version as a raw decimal string. |
| `last_root_turn_status` | Text | Last recorded root-turn status: `completed`, `short_circuited`, `cancelled`, `max_iterations_reached`, or `failed`. |
| `last_root_turn_completed_at_ms` | Timestamp | Last root-turn completion time in raw Unix milliseconds. |
| `last_root_turn_duration_ms` | Duration | Last root-turn duration in raw milliseconds. |
| `recorded_root_turns` | Count | Number of recorded root turns. |
| `recorded_subagent_turns` | Count | Number of recorded subagent turns. |
| `provider_completed_responses` | Count | Completed provider responses across root and subagent turns. |
| `tool_successes` | Count | Recorded successful tool results across root and subagent turns. |
| `tool_failures` | Count | Recorded failed tool results across root and subagent turns. |
| `input_tokens` | Count | Recorded input-token total across root and subagent turns. |
| `output_tokens` | Count | Recorded output-token total across root and subagent turns. |
| `cache_read_input_tokens` | Count | Recorded cache-read input-token total across root and subagent turns. |
| `cache_write_input_tokens` | Count | Recorded cache-write input-token total across root and subagent turns. |
| `cache_rate` | Ratio | Focused session's paired cache-read ratio from committed `totals`, including nested children: paired cache-read input tokens divided by paired input tokens as a raw decimal fraction. Unpaired responses are excluded; missing pairs, zero paired input, invalid counts, or paired overflow make the value unavailable, while measured zero hits with positive paired input remain `0`. |
| `subagent_provider_completed_responses` | Count | Completed provider responses for subagent turns only, read from `subagent_totals`. |
| `subagent_tool_successes` | Count | Successful tool results for subagent turns only, read from `subagent_totals`. |
| `subagent_tool_failures` | Count | Failed tool results for subagent turns only, read from `subagent_totals`. |
| `subagent_input_tokens` | Count | Input-token total for subagent turns only, read from `subagent_totals`. |
| `subagent_output_tokens` | Count | Output-token total for subagent turns only, read from `subagent_totals`. |
| `subagent_cache_read_input_tokens` | Count | Cache-read input-token total for subagent turns only, read from `subagent_totals`. |
| `subagent_cache_write_input_tokens` | Count | Cache-write input-token total for subagent turns only, read from `subagent_totals`. |
| `context_used_tokens` | Count | Measured context usage for the focused session; unknown stays unavailable. |
| `context_window_tokens` | Count | Effective total context window for the focused session; unknown stays unavailable. |
| `context_input_tokens` | Count | Latest measured input tokens for the focused session; unknown stays unavailable. |
| `context_output_tokens` | Count | Latest measured output tokens for the focused session; unknown stays unavailable. |
| `context_input_budget_tokens` | Count | Effective context input budget for the focused session; unknown stays unavailable. |
| `tool_workspace_dir` | Text | Current session's inherited `WORKSPACE_POLICY.workspace_root` resolved lexically like tool execution (absolute, or relative to captured base then session directory then captured cwd), with a captured home prefix abbreviated to `~`; unavailable when missing. Demands `paths`. |
| `tool_workspace_dir_name` | Text | Original basename of the tool workspace directory, using the root representation for a filesystem root; unavailable when missing. Demands `paths`. |

Summary-backed values require a focused session and an available summary. A missing summary, last record, child total, or unreported token dimension is unknown, not zero. Token totals with incomplete coverage or overflow project as `≥<known_sum>`; saturated counters project as `≥<value>`. Numeric metrics are individual raw values; templates compose units and prose.

Path keys demand `paths`, so frontends capture `StatusPaths` once for the live session without I/O. Full directory values abbreviate the owning extension's captured home prefix by exact path components to `~`; names use the original basename, with the root representation for a filesystem root. `tool_workspace_dir` resolves absolute paths as-is or relative paths against the captured base, then session directory, then captured cwd, lexically without I/O. Missing paths stay unavailable, and projection never canonicalizes or touches the disk.

The five `context_*` keys are registered by `rcode-context-management` from `ContextStatus`. Each projects its own raw value; unknown stays unavailable, never zero. Active turns read live observations and idle reads use committed observations. Without the extension, every context key stays unavailable, and the default bottom template does not include them.

The removed `{background_busy}` name has no alias; replace it with `{background_busy_count|hide_zero} background busy` to preserve the former display. The removed `{context}` name also has no alias; use the five independent context keys, for example `{context_used_tokens}/{context_window_tokens}`.

Pairwise cache usage is additive on totals projections as `cache_usage`: `input_tokens`, `cache_read_input_tokens`, and `reported_responses` are `u64` sums with a common `overflowed` flag. `cache_rate` uses the focused session's committed `totals`, including nested children, while `turn_cache_rate` uses only the selected turn interval or legacy execution.

A response contributes one pair only when the same accepted response reports both normalized input and cache-read input tokens and cache reads do not exceed input; a response missing either dimension, or reporting cache reads greater than input, is excluded from both paired sums without changing acceptance or any other token dimension.

Measured zeroes are included, and paired sums and coverage merge together with saturating overflow propagation. Missing pairs, zero total paired input, invalid counts, or paired overflow make a cache ratio unavailable; measured zero cache reads with positive paired input yield `0`.

When a legacy record or interval has no paired `cache_usage`, its exact, fully covered input and cache-read aggregates are used only when individual validity is provable: one response, zero aggregate cache reads, or exact full `uncached_input_tokens` coverage with a consistent difference. This requires a positive nonsaturated response count and cache reads no greater than input, is applied before folding individual records, never guesses pairs from mixed summaries, and skips unverifiable records without rewriting history.

An exactly reported zero remains `0`. These are recorded totals or lower bounds, not billing totals. Summary data is requested only when a selected bar template uses a summary-backed placeholder.

## Per-turn footer placeholders

Footer values refer to one exact display interval of an accepted root or registered child execution, not to an aggregate session summary. Each execution freezes one ordered interval for each fully settled tool batch—attached to the last invocation in call order—and one final interval for the anchored final reply.

A displayed turn is one accepted real provider response plus its settled tool batch. An execution is the full lease lifetime and may contain several displayed turns; `turn_id` remains the caller correlation label, including legacy or repeated values, while `record_id` identifies the exact execution.

The first interval starts at the execution's metrics origin; each later interval starts at the previous boundary. Interval `duration_ms` is contiguous monotonic wall time from that boundary, including retries, waits, and tool work and counting parallel wall time once; `completed_at_ms` is the freeze timestamp.

Interval totals are exclusive and include only that agent's accepted measurements and tool outcomes; whole-execution totals and `total_tokens` remain unchanged alongside the intervals. A batch footer uses only that batch's interval, and a final reply uses only its own final interval.

A new `FinalReply` anchor records its zero-based response `interval_index`; legacy anchors and inputs omit it. Each new interval contains exactly one accepted real provider response, so synthetic completions, injected messages, failed attempts, and `Error`/`Cancelled` replies create no response interval or usage.

A real tool-free `MaxTokens` reply with persisted visible text gets its own indexed interval and remains completed even if the execution later ends another way.

When a settled wait consumes terminal background reports, those reports render immediately after that wait and before its batch footer in persisted order. Late arrivals reproject into that group without delaying the footer.

Raw projected values are numeric strings without labels or units; put labels, units, formats, and zones in the template. `≥` marks a truthful lower bound.

The daemon returns these raw projections untouched, keyed once per base placeholder key; the TUI applies display formats per placeholder occurrence.

The shared default applies `|compact` to its three token-count placeholders, appends `({turn_cache_rate|percent})` after the cached token count, and renders its duration placeholder as seconds with three decimals. When the default cached item's cache rate is unavailable, its parentheses and one preceding ASCII space are omitted; a measured zero rate remains available.

| Placeholder | Value and availability |
| --- | --- |
| `turn_input_tokens` | Total input-token count for the selected interval; available to custom templates and intentionally absent from the shared default. |
| `turn_uncached_input_tokens` | Input minus cache-read tokens, with cache-write input still included; the shared default input placeholder (formatted with `\|compact`). Available only for responses reporting both operands with cache-read not exceeding input. |
| `turn_output_tokens` | Output-token count for the selected interval. |
| `turn_cache_rate` | Paired cache-read input fraction for the selected interval (or legacy whole-execution totals): paired cache-read tokens divided by paired input tokens as a raw decimal fraction. Unpaired responses are excluded; missing pairs, zero paired input, invalid counts, or paired overflow make the value unavailable, while measured zero hits with positive paired input yield `0`. |
| `turn_cache_read_input_tokens` | Cache-read input-token count for the selected interval. |
| `turn_cache_write_input_tokens` | Cache-write input-token count for the selected interval. |
| `turn_total_tokens` | Checked sum of the exact input and output token totals for the selected interval; available only when both are exact and their sum does not overflow. |
| `turn_completed_at_ms` | Selected interval's completion timestamp in raw Unix milliseconds. |
| `turn_duration_ms` | Selected interval's elapsed duration in raw milliseconds, from execution origin or the previous interval boundary; `≥` if saturated. The TUI renders durations as seconds with three decimals by default. |
| `turn_duration_seconds` | Projects the same raw elapsed milliseconds as `turn_duration_ms`, not a pre-converted value; the rendering client converts to seconds with integer arithmetic using the shared duration formats. |
| `turn_estimated_output_tokens_per_second` | Estimated request-throughput rate for the selected interval: paired normalized provider-reported output tokens divided by successful streamed request durations, rounded to one decimal place with ties upward. |

The shared default intentionally uses `turn_uncached_input_tokens` (with `|compact`) for input and pairs `turn_cache_read_input_tokens` (`|compact`) with `turn_cache_rate` (`|percent`) in parentheses after the cached token count; `turn_input_tokens`, `turn_cache_write_input_tokens`, `turn_total_tokens`, and `turn_completed_at_ms` remain recognized placeholders for custom templates. A token dimension with no reporting responses is unavailable.

Incomplete coverage, overflow, or saturation produces a lower bound; an exact reported zero remains `0`. `turn_total_tokens` is unavailable if either dimension is not exact or their sum overflows.

A response missing either normalized input or cache-read tokens, or reporting cache-read greater than input, leaves uncached input unreported for that response without changing acceptance or any other dimension; legacy records are never backfilled by subtracting aggregate totals.

`turn_cache_rate` uses only the selected interval's exclusive paired `cache_usage`, or whole-execution totals only for a legacy record when the interval selector is omitted; it never uses session totals and interval totals are never added to execution totals.

Eligibility and exclusions follow the paired cache-usage rules under [registered top and bottom bar keys](#registered-top-and-bottom-bar-keys): unpaired responses are excluded from both sums, missing pairs, zero paired input, invalid counts, or paired overflow yield no value, and measured zero hits with positive paired input yield `0`.

An unpaired legacy interval may use the provable-aggregate fallback described there, and unverifiable records are skipped without rewriting history.

`turn_output_tokens_per_second` is obsolete, is not an alias, and is not a recognized placeholder.

Legacy records lack `response_ledger: true`; they may omit `intervals` or carry legacy intervals. If a legacy record has no intervals, an omitted interval selector may project whole-execution totals, while an explicit interval selector is unavailable.

Modern records carry `response_ledger: true`, even when `intervals` is empty, and never use whole-execution fallback. Missing new intervals, partial cumulative figures, and malformed or mismatched interval sequences are rejected rather than substituted.

The estimated rate uses positive normalized provider-reported output-token counts paired with positive successful-request durations for the same accepted provider completions.

It is available only when every accepted provider completion has a pair, the completion count is nonzero and nonsaturated, both paired sums are positive, and neither sum overflowed.

Accepted non-streaming completions and streamed completions without a positive output-and-duration pair remain in the coverage denominator and make the rate unavailable; failed attempts and synthetic completions are excluded.

The duration runs from dispatch of the successful HTTP attempt (after request preparation and retry backoff) through the body read that completes its accepted native terminal frame.

It includes network delivery, provider queueing and prefill, hidden work, and proxy delivery; it excludes failed attempts and their retry backoff, runtime admission-queue waits, and tool execution between requests.

This is a request-level measure, not a sum of visible fragment gaps. For Responses, clean-EOF/tail validation must still succeed before completion is accepted, but its post-terminal time is excluded.

The estimate approximates client-side request throughput, not model decode speed or whole-execution time, and it never falls back to `turn_duration_ms`.

For an interval projection, these pairs and completed-response counts come only from that interval's exclusive totals; for legacy whole-execution fallback, they come from the execution's totals.

Historical raw `stream_output` metrics are not converted or backfilled into request-output pairs; records without those pairs have no estimated rate.

The whole footer is omitted unless at least one recognized turn metric is available; once one is available, literal-only items may appear. For each footer item containing placeholders, the client hides the entire item when none resolves to nonempty text, applying the rule equally to recognized footer placeholders and unknown names. Literal labels and style tokens do not count as values; zero is a value.

Keep literal-only items and mixed items with at least one nonempty value. Unknown footer placeholders substitute nothing and do not keep an otherwise empty item visible. Filter hidden items before joining retained nonempty footer items by ` · `.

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
| `balance.rebalance` |
| `provider.auth.action` |
| `provider.auth.challenge` |
| `provider.auth.result` |
| `vault.key_file_fallback` |
| `vault.key_migrated` |
| `config.extension.conflict` |
| `config.extension.restart_rejected` |

An admitted `/balance rebalance` or `balance.rebalance` action makes one `balance.rebalance` message attempt, including no-op and failure outcomes. A pending move applied later does not emit a second message (`BAL-API-05`, `PROTO-API-12`).

Provider account actions attempt a `provider.auth.action` message for admission, cancellation, logout, removal, or reconciliation. An admitted login may emit `provider.auth.challenge` when instructions are ready and attempts `provider.auth.result` on termination (`PCM-API-02`, `PAU-API-03`). Instructions may contain an authorization URL and user code; treat global subscribers as trusted.

An explicit or automatic reload publishes one `operation.message` with kind `config.reload` and the terminal status; a rejection carries the same actionable owner `ConfigDiagnostic` as `config.reload.failed` and private feedback. Admitted editor mutations also report validation rejections with that same diagnostic; all subscribers receive it once, without raw values, dynamic paths, or underlying errors.

For each evaluation with conflicting extension fields, the Loader publishes one best-effort global warning with kind `config.extension.conflict`, listing sorted public conflict paths only, never values or owner IDs.

Startup publication is deferred until `run` so the CLI subscription is ready; later subscribers receive no replay (`CFG-API-10`, [PROTO-API-12](https://github.com/rcodeai/rcode/blob/main/rcode/contracts/protocol/spec.md)).

After a successful pass with rejected restart-violating extension contributions, the Loader publishes one best-effort internal background warning with kind `config.extension.restart_rejected`, without an operation ID, paths, values, owner IDs, or raw errors. TUI builds can filter both kinds with `hidden_notifications`; Plain output is unaffected.

The Vault extension emits `vault.key_file_fallback` only in automatic custody, on first use of its private key file per vault per process, including reopen; the warning states that copying both `vault.db` and `vault.key` defeats at-rest protection. Explicit file custody is silent.

After each completed explicit custody migration, the Vault emits `vault.key_migrated` with the same startup queue, internal background source, `partial` status, and no operation ID, stating the migration direction and backup implications, including the two-file risk when migrating to file.

Neither warning exposes paths, credentials, or backend errors, and neither waits for a receiver, retries, or replays to late subscribers. TUI builds can filter both kinds with `hidden_notifications`; Plain output is unaffected.

In TUI builds, `[frontend.cli].hidden_notifications` filters these messages from the chat transcript only. Global operation messages appear only in chat and never inside a result overlay or child-view overlay.

Each entry is either an exact, case-sensitive kind ID or a single trailing `*` prefix; bare `*` matches every kind. Empty entries and embedded or repeated `*` are invalid.

The setting defaults to `[]` and is hot-reloadable: changes reproject retained chat rows without deleting or re-emitting them, or moving the manual reading position, while overlay content and layout remain unaffected.

This filter changes only TUI presentation. It does not change event subscriptions or producer delivery. Plain CLI output is unaffected, and daemon delivery is unaffected; daemon clients receive global notifications only when they explicitly subscribe to the corresponding event.

Transient session errors and turn notices are separate local TUI notification rows, not `operation.message` events; they use a local session prefix and are not eligible for `hidden_notifications` or global kind filtering. See [TUI notification grouping](/configuration/frontend-cli#tui-notification-grouping).

For catalog discovery, a successful provider result is merged into and committed to the safe snapshot before `models.updated` is published. For an admitted explicit refresh, the single aggregate `operation.message` with kind `model.catalog.refresh` follows the selected providers' successful `models.updated` publication attempts.

Automatic discovery coalesces overlapping and nearby scheduling passes (startup, periodic, registry-change, and configuration-driven) into summary windows rather than one batch per pass. A window opens on its first admitted automatic provider load and seals intake at the earliest of 5 s from first admission, 500 ms of continuous quiet with no pending loads, or producer cancellation or drain sealing. Explicit refreshes never open, join, reset, or seal these windows.

After a window seals, its summary waits for all accepted loads to terminate and their `models.updated` attempts to finish; a window sealed at the 5 s deadline with loads still running does not add a 500 ms delay. The producer then attempts one `operation.message` with kind `model.catalog.refresh`, trusted source `internal`, and no operation ID, reporting successful and failed provider counts plus the summed model count of successful updates only. Cancelled, superseded, or skipped outcomes are not counted, and an empty or entirely cancelled/superseded window is silent.

Failed, cancelled, stale, or superseded discovery does not publish `models.updated`; an admitted explicit refresh still has one terminal summary. These are publisher-attempt ordering rules, not a replay or cross-topic delivery guarantee. `models.updated` is only a wake-up hint; read the catalog again to get model rows.

## TUI providers, daemon status APIs, and prompt distinction

The top and bottom status bars are rendered in TUI builds. The plain line-oriented CLI does not render the status bars or per-turn footer.

TUI bars render only keys selected from the shared templates and registered through the root `StatusBarRegistry`. Every key, including session, role, model, activity, summary, context, and path keys, comes from those declarations. Providers receive one shared `StatusDisplayInput`, are synchronous and I/O-free, and never receive a `Scope` or raw configuration. Frontends fetch only facts named by the selected declarations' demand union.

Extensions publish `STATUS_BAR_UPDATED` when a provider value changes. See [Status bar providers](/developer/extensions#status-bar-providers). The shared `session` provider returns an ID-free safe title or the generic `session` label, never a raw ID. `turn_status` never includes a session ID. Both are empty without focus, and `turn_status` is empty when idle.

The daemon's `status.top.get`, `status.bottom.get`, and `status.turn.get` methods return the selected template unchanged with raw values for selected registered declarations in a `values` map keyed once per resolved key. The removed `status.get` method has no replacement beyond these typed reads; migrate to `status.top.get`, `status.bottom.get`, or `status.turn.get`.

They never apply display formats or resolve timezones: timestamps remain Unix milliseconds and durations remain elapsed milliseconds, including for both `turn_duration_seconds` and `turn_duration_ms`. For cache ratios, the daemon returns `cache_rate` on selected bars and `turn_cache_rate` on the selected interval or legacy execution as raw decimal fraction strings such as `"0.125"`; clients apply floating-point formats such as `percent` or `fixed.N`.

The daemon preserves the additive `cache_usage` field wherever session or turn totals are exposed; it is omitted when absent and must not be interpreted as zero.

The daemon's bar methods return selected registered providers' raw values, including extension keys; unknown, unregistered, or unavailable keys are omitted rather than guessed as zero. Parentheses omission is a rendering-client rule: the daemon returns the template unchanged and omits an unavailable key from `values` even when that placeholder appears directly inside parentheses. When selected declarations demand `paths`, the daemon reads `StatusPaths` once and fences it by scope.

The runtime `role` key returns the frozen selected main role name or an empty string without a role or applicable session. See the [daemon JSON-RPC reference](/presets/daemon#methods).

The CLI prompt is separate: configure it as `frontend.cli.prompt` in [CLI frontend configuration](/configuration/frontend-cli). It uses the shared style tags and brace escapes without status substitutions or registry lookup. TUI builds render that styling for the editor fallback and command echo prefix; Plain strips styling and emits the resulting text, while non-style expressions stay literal. TUI-only layout templates under `[frontend.cli.tui_prompt]` interpret style tags and escapes; see [TUI prompt formatting](/configuration/frontend-cli#tui-prompt-formatting).

The unconfigured default `rcode> ` is the TUI editor fallback with bold and implicit rust foreground; an explicitly configured prompt never receives that implicit color. Editor templates replace that fallback and command echoes never use layout decorations; Plain strips prompt styling, and ordinary user messages render without a prompt or styling.

TUI content is inset by one cell on each side while tool result frames (`CLI-API-10`), dividers, and prompt-attached menus span the full surface width; ordinary user messages use a promptless full-width dark block with one extra background row above and below. See [TUI layout](/configuration/frontend-cli#tui-layout).
