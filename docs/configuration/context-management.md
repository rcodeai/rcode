---
title: Context Management
description: Inspect usage, compact requests, use context virtual files, and normalize images.
---

# Context management

`rcode-context-management` adds usage inspection, reversible request compaction, scoped context virtual files, and image normalization. Chatbot and daemon include it. Without this extension, text-only operation works, no `/context`, `/compact`, or `context://` provider exists, and image-bearing requests fail explicitly.

The optional `context_management` section supports partial fields. Its eight settings are registered independently beneath the `context_management` grouping prefix with next-use timing; the section itself is not a registered setting. `threshold_tokens` and `summary_target` have no built-in default and stay absent when omitted. Unknown keys, invalid ratios, malformed targets, and unknown or duplicate triggers are rejected. Use `/config show context_management.<field>` or `config://global/values/context_management.<field>` to inspect an individual setting.

<ConfigSectionTable section="context_management" />

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `enable_history` | `true` | Allow scoped history index, source, and continuation reads. |
| `triggers` | `["usage_threshold", "context_overflow"]` | Ordered automatic compaction triggers; `[]` disables all automatic compaction. |
| `strategy_order` | `["native", "incremental_summary"]` | Ordered compaction strategy names. |
| `threshold` | `0.90` | Usage-threshold trigger as a fraction of input budget. |
| `threshold_tokens` | omitted | Positive token count or base-1000 decimal string (`k`/`m`/`g`/`t`) for `usage_threshold`; overrides `threshold`. |
| `output_reserve_ratio` | `0.15` | Fraction of the current effective route window reserved for output. |
| `recovery_target_ratio` | `0.65` | Target fraction of input budget for subsequent observed usage after compaction or recovery. |
| `summary_target` | omitted | Complete physical target or `@preset` for summary calls. |

Ratios must be finite and strictly between zero and one, with `recovery_target_ratio` below `threshold`. `triggers` must be a unique array containing only `"usage_threshold"` and `"context_overflow"`; `[]` disables all automatic compaction, and both are enabled by default in that order.

`strategy_order` must be nonempty, and each name is lowercase ASCII letters, digits, or underscores; unknown names are skipped during automatic chains and rejected by explicit strategy selection.

When `summary_target` is omitted, summary calls use the current physical target. An explicit target is resolved against the session's captured model configuration and never silently falls back.

To disable all automatic compaction, set an empty trigger list. A committed change applies on the next use without restart; existing derived state and notes are retained, and manual `/compact` operations remain available.

```toml
[context_management]
triggers = []
```

### Workspace `FieldScope` and per-use targets

All eight `context_management` leaf fields individually declare `FieldScope::Workspace`; the `context_management` grouping prefix is not a declared field. Every leaf keeps `ApplyTiming::NextUse` (no restart, no change to defaults, whole-candidate validation, count resolution, or `threshold_tokens` precedence). Only project layers holding the matching flat grant (`config.shared` for Shared sources, `config.local` for Local sources) supply these fields; `FieldScope::Workspace` alone never overrides without a grant.

Stage project overrides with `/config set --target project-local context_management.threshold 0.85` (saved via `/config save --target project-local`) or `config://project/local/values/context_management.threshold`. Project `values` reads return that target's `Temp` cutoff and report `shadowed_by_higher` and `effective_origin` in `feedback.data`; use `/config show context_management.threshold --scope workspace` to view the live workspace effective row.

Consumers resolve one consistent effective `ContextConfig` per use/admission boundary rather than reading a turn-pinned snapshot or caching across `NextUse` boundaries: automatic planning/trigger/overflow paths, manual `/compact`, status/usage budget computation (`/context` and `context://usage`), and every history index/source/continuation read admission for `enable_history` (including previously issued references and cursors). Each use reads `SourcedConfigReader.read(ConfigScope::Workspace { canonical_cwd })` synchronously without creating a projection.

Workspace identity comes only from `SessionMeta.directory` in trusted `SESSION_META` matching the execution's session — never VFS path segments, command arguments, Git roots, or agent IDs; agents of one Session share its directory, while sibling/child sessions never borrow another cwd. When `directory` is `None`, the reader is absent, or `read` returns `None`, resolution falls back to global-only configuration (never project values from another snapshot). A published stale-trust rebuild already exposes only global-only fallback values (`is_global_fallback()`), which are consumed normally.

Per-use values never write into session-captured settings or root global policy and never alter an already completed read. Derived-blob configuration bindings fingerprint the exact per-use `ContextConfig`, following normal compatibility/invalidation rules without rewriting canonical history. `summary_target` uses the per-use workspace string, while `@preset` expansion still uses the session's captured `model_presets` map (captured at `NewSession`). `enable_history = false` in one workspace denies history reads on that workspace's next admission only, not the provider or non-history surfaces.

## Automatic compaction

Compaction differentiates request-only projections from canonical history. The stored conversation is never rewritten, and projections are validated against the current source before every provider dispatch.

All unsent or unconfirmed inputs are preserved verbatim and in order. Automatic and manual compaction may only replace a previously model-confirmed history prefix; unsent or unconfirmed input is never erased or reordered. When no eligible confirmed prefix exists, compaction reports that and leaves the input unchanged.

Derived state uses stable IDs. Source references bind each message's stable identity (`DialogMessage.id`) with a content-validation digest; content digests validate content only and are never the identity key. Generated markers, summaries, and replacements use stable scoped derived IDs. Conversation ordinals and character offsets are traversal cursors only.

Derived projections and notes persist in the session's opaque per-agent `context_management` blob. JSONL sessions reopen valid state after restart only when source message identities, scope, agent identity, and bindings match; stale or corrupt derived state is discarded or rejected without rewriting history, while valid notes stay independent. Memory-backed sessions lose derived state on process end and start clean.

Automatic triggering is controlled by `triggers`, which defaults to both `usage_threshold` and `context_overflow` in that order. `usage_threshold` uses only the latest accepted real root request's provider-reported input and output usage. Cached input is counted once. Unknown usage disables this trigger, not manual operations or `context_overflow`. An empty list disables all automatic attempts, including overflow recovery, while manual `/compact` operations remain available.

When `threshold_tokens` is set, `usage_threshold` triggers at or above that fixed token count, taking precedence over the ratio calculation even when the current effective route window is unknown. It accepts a positive integer or a base-1000 decimal string using `k`, `m`, `g`, or `t` (case-insensitive, e.g., `"120k"`, `"1.5m"`). `/context` and the context status keys continue displaying the real route window. When omitted, triggering uses `threshold` of the current effective route window's input budget; a prior observation's window is never used for ratios, and an unknown current effective window then disables only this trigger.

`context_overflow` is enabled by default alongside `usage_threshold`. It handles any provider-reported context-too-long response, including HTTP failures and structured mid-stream or progress errors, regardless of meter data, known window, or streaming progress. It runs before ordinary retry or failover and shares the at-most-one compaction and retry budget per logical request. When overflow recovery is disabled or inapplicable, it returns `None` without committing and leaves ordinary bounded routing intact (`PROTO-API-05`).

Setting `triggers = []` disables both automatic triggers, including overflow recovery. Removing only `context_overflow` leaves `usage_threshold` active; manual `/compact` operations are independent of `triggers` and remain available.

With `usage_threshold` enabled, a successful automatic compaction arms a single evaluation of the next accepted root observation. On the same physical target with a known current input budget, measured usage strictly above `recovery_target_ratio` of that input budget and newly eligible confirmed history permit one additional compaction on the next dispatch. Overlapping triggers are coalesced; this supplemental action does not rearm itself, reuse a consumed measurement, or carry feedback across a target change, invalidated projection, or fork, and it never extends the logical-call overflow budget. The target governs subsequent observed usage, not a projected request's size, and does not promise that a summary fits.

The default chain tries compatible provider-native compaction first, then incremental summary. An unavailable, inapplicable, or failed strategy is skipped without partial publication.

A hook-modified source prefix, model change, or incompatible native state invalidates bound projections. Complete tool-call/result groups and active unresolved work are never split or removed. Forked conversations copy the derived state atomically with history.

## Commands and status

`/context` reports the latest accepted root measurement: actual physical model, input tokens, output tokens, used tokens, context window, and input budget. Missing values display as `unknown`, never as zero. `/compact` is available in the chatbot CLI and daemon `command.execute`.

```text
/context
/compact
/compact strategy <name>
/compact restore <ref>
/compact prune <ref>
/compact relevance <query>
/compact handoff
/compact rollover
```

No-argument `/compact` runs the configured chain. `restore` removes valid derived replacements; `prune` selects eligible settled units; `relevance` ranks settled units from the query text. `handoff` commits a bounded summary for the current settled scope, and `rollover` advances the logical window using a handoff. Pruning, relevance, handoff, and rollover preserve stable source and derived IDs.

`/context` is a read-only `CommandFeedback::Direct` query and emits no `operation.message`; `/compact` uses `CommandFeedback::OperationMessage` and its outer command owner emits one `operation.message` of kind `context.compact` (`CONTEXT_COMPACT`) per admitted run (`CTX-API-05`, `PROTO-API-12`). Wire `content` is an unlabelled human summary: a short completion message on success, `Context operation cancelled` on cancellation, or a `Failed ...: <public reason>` body on failure (`CTX-API-05`).

In rcode CLI, the frontend prepends its own local label when displaying those messages; Plain uses `[you · cli]` and TUI uses `[you · tui]` (`CLI-API-06`).

```text
[you · cli] Compacted context using incremental summary
[you · cli] Failed to compact context: native compaction is unavailable for manual requests; incremental summary needs more completed conversation history
[you · cli] Failed to compact context: incremental summary needs more completed conversation history
```

Failure `<public reason>` values are closed human explanations, never internal enum names, `context planner:` prefixes, or `strategy: unavailable (...)` debug strings. Short settled history means incremental summary needs more completed conversation history, and manual native-only requests explain that native compaction is unavailable for manual requests; stale references fail without naming raw reference values (`CTX-API-05`, `PROTO-API-12`). For `/new --dir`, existing-directory failures name the resolved path (`AGT-API-03`).

References are opaque, scoped to the caller's session and addressed agent, and never positional. Source references bind stable message identities with content-validation digests; replacement references bind stable derived IDs. Legacy references and messages without stable IDs are unavailable, with no positional compatibility. A stale, foreign, or unavailable reference fails without mutation. Completion offers static actions and registered strategy names only; references and query text are never completed.

The extension registers five independent `[frontend]` bar keys: `context_used_tokens`, `context_window_tokens`, `context_input_tokens`, `context_output_tokens`, and `context_input_budget_tokens`. Each exposes a raw measured or effective value from `ContextStatus`; unknown stays unavailable, never zero. Active turns read the live observation and idle reads use the last committed observation.

The removed `{context}` name has no alias. Compose templates from the independent keys, for example `{context_used_tokens}/{context_window_tokens}`; the default shared status bar does not include them. Without `rcode-context-management`, all five keys remain unregistered and unavailable.

## Virtual files

The extension registers the `context://` virtual-file provider. Standard [virtual-file policy](/configuration/tool-runtime#virtual-files) governs access; unmatched requests use the provider default.

- `context://history` is a bounded index page of canonical history with stable message-ID source references and a `next` reference.
- `context://history/<ref>` resolves a stable message identity to its exact bounded source unit, including history omitted or replaced by a projection; follow `next` to continue paging.
- `context://usage` is read-only JSON status for the caller's context, or the addressed context under `context://agent/<id>/usage`.
- `context://trace` is a read-only JSON diagnostic of the selected context's most recent actual provider dispatch; `context://trace/<cursor>` continues through bounded pages using opaque scoped cursors.
- `context://notes` is scoped user-editable text with independent versioning, up to 65536 Unicode scalar values.

`context://agent/<id>/{history,usage,notes,trace}` selects the session root or a registered child of the caller's session; any session agent may read it using the same suffixes, paging, and target-bound references or cursors. Open the caller's execution, validate the target on that session, and keep policy checks on the requested path. Reject invalid or unknown targets. Unqualified paths retain their normal behavior.

The selected namespace is read-only, including explicit self: history, usage, notes, and trace refuse writes and edits. Each operation uses only the caller's existing lease, never acquires a second lease, and never consumes the target agent's messages. For example: `context://agent/agent-amber-river-stone/history`, `context://agent/<root-id>/usage`, `context://agent/<id>/notes`, and `context://agent/<id>/trace/<cursor>`.

`enable_history = false` denies unqualified and agent-qualified history index, source, and continuation reads, including references and cursors issued earlier. The change applies on the next admitted read without unregistering the provider. Re-enabling permits newly admitted reads under normal scope and policy checks. Canonical history, compaction, projections, usage, trace, and notes are unaffected.

History index and source content expose only `id`, `role`, `content`, `tool_calls`, `tool_call_id`, and `timestamp_ms`. Tool call IDs, names, arguments, and tool-result content are preserved; `extra` and other private metadata are excluded. This public projection does not change stored history or source validation.

Source parts use zero-based, half-open Unicode scalar offsets into compact serialized public JSON, including escaping, and contain at most 2048 scalar values. Stale or foreign references and continuations fail explicitly. Cursors using older incompatible units or offsets into the former canonical serialization are rejected rather than restarted or reinterpreted.

Unqualified history, usage, and trace are read-only. Notes accept normal virtual-file writes and edits with version checks; an oversized or stale write fails atomically. Notes survive projection invalidation.

## Trace diagnostics

`context://trace` and `context://trace/<cursor>` expose the most recent actual dispatch for the caller's scoped session and agent under the same admission and default read policy as history. Each compact JSON page is bounded to 2048 Unicode scalar values and carries an opaque `next` cursor (or `null`). Old byte-based cursors are incompatible.

Each snapshot identifies the physical target, effective route window, opaque snapshot generation and runtime call identity. Counts cover messages, tools, and images. Text including system instructions and compact serialized JSON tool definitions are measured in Unicode scalar values; encoded image attachment data is measured in bytes.

Separate nullable token fields `text_tokens`, `schema_tokens`, `media_tokens`, and `output_reserve_tokens` carry a value only with direct attribution or a computed policy value and are `null` when unknown; they are never estimated. Accepted measurements appear only for a real accepted response, and missing values stay `unknown`, never zero. Cache measurements belong to the accepted trace measurements, not the request counts.

Ordered projection decisions report scoped source references, action (`included`, `omitted`, `replaced`, or lowercase `unknown` for ambiguous legacy attribution), reason, and token deltas only when directly attributable; unattributable token costs remain unknown.

Large decision reference groups are split across pages. Every segment carries `decision_index`, `ref_offset`, and `ref_total`; only the first segment (`ref_offset` 0) carries `action`, `reason`, and `token_delta`, and later segments continue the same decision's references.

`context://agent/<id>/trace` and `context://agent/<id>/trace/<cursor>` expose a registered same-session peer's most recent dispatch with the same pages and target-bound cursors, read-only and non-consuming. Invalid or unknown targets and foreign cursors are rejected.

Trace never includes message text, prompts, tool arguments, schemas, native data, provider secrets, or internal error strings. Stale, invalid, and foreign cursors are rejected, and unavailable snapshots are reported explicitly. A trace is memory-only and diagnostic: it is not persisted, forked, or carried into a new live session, and it never alters requests, hooks, events, stored messages, or policy.

When `agent_runtime.enable_context_trace = false`, the runtime stops producing new dispatch traces. Already recorded snapshots are retained, not cleared, and context accounting is unchanged.

## Images

The runtime is the sole normalization boundary for submitted images and tool-result images. Frontends only transport image input. The `read` tool returns authorized PNG, JPEG, and WebP files as typed image attachments.

Supported inputs are single-frame PNG, JPEG, and WebP. The actual format must match any declared MIME type, and base64 must be standard padded encoding. Malformed, mismatched, unsupported, or animated/multi-frame images fail the whole operation without partial output.

Limits are 32 images per message, 32 MiB input bytes and 64 million pixels per image, and one frame per image. Normalized output is at most 4 MiB per image and 8 MiB aggregate. Larger images may be downsized while preserving aspect ratio; if no valid bounded result exists, all images fail.

Chatbot stages local files with `/attach <path>` and sends them with the next prompt. Daemon clients send inline `{ mime_type, data_base64 }` entries in the optional `images` array of `turn.submit`. Without `rcode-context-management`, text-only work still functions, but any image-bearing request fails because the `ContextManager` service is absent.
