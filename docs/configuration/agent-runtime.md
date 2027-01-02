---
title: Agent Runtime
description: Configure model requests, tool loops, sessions, and subagents.
---

# Agent runtime

`agent_runtime` controls how each conversation turn is routed and how the agent works with tools, sessions, and child agents. If the section is absent, rcode uses the built-in defaults below. A `[agent_runtime]` table may be partial: omitted fields use their built-in defaults. Unknown keys are rejected (`deny_unknown_fields`).

The default provider is an ID, not a protocol kind. It must match a configured provider such as `[llm_providers.providers.openai]`; see [LLM providers](/configuration/llm-providers).

`default_provider`, `default_model`, and `default_thinking_level` remain separate configuration fields: they are not parsed as a complete model target. Together they form the validated default primary target `default_provider/default_model:default_thinking_level`, unless `default_model` is `@name`, which selects that `model_presets` alias as a whole instead. Other complete model-target strings, including session selections, fallback values, and role values, use the strict `provider/model:level` syntax or `@name` alias selection described below.

## Fields and defaults

<ConfigSectionTable section="agent_runtime" />

Only `max_tool_iterations`, `max_concurrent_sessions`, `max_concurrent_subagents`, `request_timeout_ms`, `streaming_timeout_ms`, `tool_batch_timeout_ms`, and `mailbox_capacity` have additional numeric validation bounds listed above; a role's optional `max_iterations` must be at least `1`. `temperature` and `max_tokens` are optional; provider APIs may impose their own limits. With the built-in defaults, the combined default primary target is `openai/gpt-4o-mini:default` (unspecified upstream thinking, not `none`).

`tool_batch_timeout_ms` resumes its remaining budget after an approval pause instead of restarting. The batch clock pauses only while the set of active foreground calls is nonempty and every call in that set is waiting on a pending user approval. Completed calls and calls transferred to background leave this foreground set, and one running sibling keeps the batch clock running.

Cancellation is never paused by approval waits. In a homogeneous batch whose tools opt out of Auto during approval, a call still waiting on approval receives no interim background result; the batch keeps its ordered paired results until each call finishes or transfers. Per-call hard budgets pause individually as described under [Tool runtime](/configuration/tool-runtime#approval-waits-and-execution-budgets).

`default_provider`, `model_presets`, `default_model`, `default_thinking_level`, and `fallback_models` apply at `NewSession`: creation captures them into the session's immutable settings object. A selected main role overlays its own `model` and nonempty `fallback_models` onto those captured defaults for initialization and reset. Resets sample current global defaults for unroled sessions and frozen defaults for roled sessions without changing captured settings (`AGT-API-03`, `CQC-INV-90`).

### Workspace `FieldScope` fields and timings

Eighteen individual `agent_runtime` leaves opt into `FieldScope::Workspace`; the `agent_runtime` grouping prefix, all `enable_*` flags, `stream_responses`, `max_concurrent_sessions`, `auto_create_session`, and `mailbox_capacity` remain `FieldScope::Global`. Opt-in never changes `ApplyTiming`, and project values still require `FieldScope::Workspace` plus the matching flat `config.shared` or `config.local` grant on their source layer.

The five `NewSession` workspace leaves are `default_provider`, `default_model`, `default_thinking_level`, `fallback_models`, and `model_presets`: fresh creation captures them into immutable session settings from the bound workspace projection lease snapshot (global-only snapshot on unavailable lease read, or root global snapshot when `directory` is `None`). A selected main role and explicit `@preset` validation at creation evaluate against that same capture snapshot; explicit role freezes and session-captured `model_presets` keep their existing semantics.

The thirteen `NextTurn` workspace leaves are `roles`, `system_prompt`, `system_prompts`, `time_context`, `temperature`, `max_tokens`, `request_timeout_ms`, `streaming_timeout_ms`, `max_retries`, `max_tool_iterations`, `max_subagent_depth`, `max_concurrent_subagents`, and `tool_batch_timeout_ms`. Consumers read them through the session's bound workspace projection (`WorkspaceProjectionLease` snapshot, never `scope.config_store()` or root `ConfigStore` alone) and pin them for an in-flight turn per existing turn-pinning rules. The selected main role's frozen prompt/configuration remains captured in session settings at creation.

## Optional capability controls

`agent_runtime` exposes seven independent booleans that default to `true`. Each disables one optional capability without restart: a committed reload applies to new admissions and subsequent turns, while turns already in flight keep their pinned settings. Accepted work completes, mandatory reports still settle, and disabling a capability never deletes stored data or removes stable service registrations.

| Field | Default | When `false` |
| --- | --- | --- |
| `enable_mailbox` | `true` | Reject new routed mailbox deliveries and skip mailbox injection; queued messages stay preserved for later. `mailbox_capacity` still controls creation capacity only. |
| `enable_shared_workspace` | `true` | Reject new `shared_workspace` child admissions and suspend artifact sharing through that mode. Existing shared artifacts are retained, and `artifact://` private results are unaffected. |
| `enable_injection` | `true` | Refuse new ordinary turn-injection requests (`/inject`, `turn.injection.*`). Internal reporting and durable background task reports still deliver. |
| `enable_subagents` | `true` | Refuse new child spawns and resumes, including direct spawner calls. Active children continue running and remain inspectable. |
| `enable_model_info` | `true` | Omit the built-in model-info prompt contribution. |
| `enable_session_context` | `true` | Omit the built-in session-context prompt contribution. |
| `enable_context_trace` | `true` | Stop recording new `context://trace` dispatch snapshots. Existing snapshots are retained and context accounting is unchanged. |

### Prompt contributions and skills

`enable_model_info` and `enable_session_context` independently omit the built-in `agent_runtime.model_info` (active target and model capabilities) and `agent_runtime.session_context` (session and agent identity, directory, role, depth, context mode, allowed tools, and iteration limit) prompt contributions. They affect only prompt content; routing, metadata, and context accounting are unchanged.

`[skills]` supports partial tables; see the [configuration overview](/configuration/) for section discovery and reload behavior. Its `enabled` switch (default `true`) globally overrides item `enabled` and `default_enabled`: when `false`, no skills appear in `skill://index`, no `SkillUsage` prompt entry is contributed, activation is denied, `skill://` content reads are denied, and new source discovery is skipped.

Skill configuration remains validated, source data stays intact, and re-enabling restores a consistent catalog generation. `skills.enabled` is independent of the `agent_runtime` switches above and hot-reloads to apply on the next turn without restart.

When enabled, the `SkillUsage` prompt section is only a fixed, id-free hint instructing the model to read `skill://index` before choosing a skill and then lazily load its metadata, `SKILL.md`, and needed resources. It contains no skill IDs, names, descriptions, counts, bodies, or omission diagnostics, and it performs no catalog scan even for an empty catalog. `skills.max_description_chars` budgets `skill://index` JSON (including its `{items, omitted}` budget diagnostics, which remain subject to trust and scope checks), never this fixed prompt hint.

Agents in a trusted session inherit its effective skill permissions unchanged, including permission to activate hidden skills. Child agents and roles have no separate skill policy. Without an explicit session policy, only trusted, visible skills are permitted. Inheriting permissions does not activate or load skills or grant tool permissions.

Activation and revocation are explicit operations on an identified agent; their records are local to that agent and are not inherited by children. Discovery, the `SkillUsage` hint, and `skill://` reads do not activate skills. Activation does not grant tools.

Project `skills.items` come only from inline entries in authorized project layer snapshots (`ProjectShared` and `ProjectLocal`) for live Sessions' exact canonical `SessionMeta.directory` — never from Loader's collapsed effective snapshot and never by scanning workspace directories. They require standalone `config.shared.skills` or `config.local.skills` grants (base `config.shared`/`config.local` is neither required nor sufficient for them).

The Skills owner prefixes each project item key `k` with `ws-` (`ws-<k>`, validated `1..=64` bytes) before domain merge, with per-`(canonical_cwd, layer)` source IDs. Global literal skill IDs (including a global literal `ws-...` ID) take precedence in both publication orders; colliding project items are omitted rather than renamed. `ws-` is identity only, never trust (`skills.enabled = false` still disables everything globally).

Project skill `skill://` metadata/body/file reads and explicit activation (and post-hook rechecks) verify that the caller's `SESSION_META.directory` equals the entry's workspace and that the subscription's current projection is non-fallback, at the pinned revision, pinned `Arc` layer-snapshot identity, and pinned/live trust `generation` with the live `.skills` grant. Cross-workspace, stale, global-fallback, or revoked entries fail closed; losing a grant or master switch unpublishes project entries and invalidates old catalogs and caches. See [project inline skills](/configuration/config-loader#project-inline-skills-and-mcp-servers).

A skill's source, ID, and version identify it; the catalog generation tracks freshness. A newer generation can make an activation stale even when the skill version is unchanged. A changed version also invalidates prior activation.

Each switch is independent; disabling one leaves the others unchanged. This example disables mailbox delivery, ordinary injection, subagents, and all skills while keeping everything else at its default:

```toml
[agent_runtime]
enable_mailbox = false
enable_injection = false
enable_subagents = false

[skills]
enabled = false
```

## Complete TOML example

This complete example includes every field. Replace `default_provider`, `default_model`, and `default_thinking_level` with values supported by your configured provider, and ensure each fallback target names a configured provider and supported model.

```toml
[agent_runtime]
enable_mailbox = true
enable_shared_workspace = true
enable_injection = true
enable_subagents = true
enable_model_info = true
enable_session_context = true
enable_context_trace = true
default_provider = "openai"
default_model = "gpt-4o-mini"
default_thinking_level = "high"
model_presets = { fast = ["openai/gpt-4o-mini:high", "openai/gpt-4o:default"] }
fallback_models = ["openai/gpt-4o:default"]
system_prompt = "You are a helpful assistant. Ask for clarification when a request is ambiguous."
temperature = 0.2
max_tokens = 2048
request_timeout_ms = 120000
streaming_timeout_ms = 120000
max_retries = 2
stream_responses = true
max_tool_iterations = 128
max_concurrent_sessions = 8
max_subagent_depth = 3
max_concurrent_subagents = 4
tool_batch_timeout_ms = 3600000
auto_create_session = false
mailbox_capacity = 32

[agent_runtime.roles.scout]
scope = "subagent"
description = "Fast read-only codebase exploration"
model = "openai/gpt-4o-mini:low"
allowed_tools = ["read"]
max_iterations = 6

[agent_runtime.roles.reviewer]
scope = "main"
description = "Focused review sessions"
system_prompt = "Review the diff and report only actionable findings."
```

`agent_runtime.subagent_roles` is removed and is not an alias for `agent_runtime.roles`; a configuration that still uses it is rejected as an unknown key. Rename the table and set `scope = "subagent"` to preserve subagent-only behavior, because omitted `scope` defaults to `all` and makes the role main-eligible.

Existing role `allowed_tools` entries that use the former `read_file` or `write_file` names must be updated to `read` and `write`; the old names are not aliases, and built-in tool names stay reserved by `tool_runtime` even when built-in file tools are hidden.

## Roles and main selection

A role's `scope` is `main`, `subagent`, or `all` (default). Main-eligible roles (`main` or `all`) appear in `/new --role` completion and are accepted by daemon `session.create.role`. Subagent-eligible roles (`subagent` or `all`) are available to `spawn_subagent`; when none exists, `spawn_subagent` synthesizes `task` from the session's stored model and settings.

Selecting a main role freezes its name and validated configuration, including prompt, at creation. The frozen selection is stored as Ordinary metadata in `SessionMeta.extra["session_settings_v1"]` at `agent_runtime.roles`; it is null when unroled. Because this metadata is stored and visible in full `SessionMeta` responses, never put secrets in role descriptions, prompts, or other fields.

Unknown or ineligible selections are rejected before creation. Omission, auto-creation, and old sessions without a selection are unroled. Live catalog reloads affect future session creation and child discovery only; an existing selection is never re-resolved by name on attach.

Role `system_prompt`, `max_iterations`, `temperature`, and `max_tokens` override the corresponding root settings when present; omitted fields keep normal behavior. Role `allowed_tools` is a tool ceiling preserved through discovery, execution, recovery, and child derivation, including an empty allowlist. `max_concurrent_sessions` remains the current global limit.


## Private configuration inspection

For private `/config show` inspection, the `agent_runtime` owner's declared typed fields are public by default: `enable_mailbox`, `enable_shared_workspace`, `enable_injection`, `enable_subagents`, `enable_model_info`, `enable_session_context`, `enable_context_trace`, `default_provider`, `default_model`, `default_thinking_level`, `fallback_models`, `system_prompt`, `temperature`, `max_tokens`, `request_timeout_ms`, `streaming_timeout_ms`, `max_retries`, and `stream_responses`.

The declared typed fields also include `max_tool_iterations`, `max_concurrent_sessions`, `max_subagent_depth`, `max_concurrent_subagents`, `tool_batch_timeout_ms`, `auto_create_session`, `mailbox_capacity`, `model_presets`, and the `roles` map.

For each authorized role, the owner exposes the role identifier and known typed fields `scope`, `description`, `model`, `fallback_models`, `system_prompt`, `allowed_tools`, `max_iterations`, `temperature`, and `max_tokens`.

Unrecognized role members are listed by name only from the admitted effective snapshot under `Protected settings` as `key = <hidden>` under their TOML parent section, without values or descendants.

Prompt literals are public even when personally sensitive. Selected values whose evidence comes from `!command` or is otherwise unproven remain withheld, and inspection never executes commands or displays command text or results.

Role identifiers are not dynamically completed or expanded through `/config status`, and `/config status` never expands hidden or dynamic names. Configured main-eligible roles are offered by `/new --role` completion instead.

## Model target syntax and thinking levels

Every complete model target uses `provider/model:level`. The parser splits at the first `/` and the final `:`, and requires a nonempty provider, model, and level; a target without the final colon and level is invalid.

This applies to global and role fallback entries, role overrides, session model metadata, command and RPC inputs, and custom-subagent inputs.

The built-in levels are `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, and `max`. For example, `provider/model:minimal`, `provider/model:xhigh`, and `provider/model:max` select built-in levels; `provider/model:none` explicitly disables thinking.

A custom level is any other exact, case-sensitive token that is nonempty and contains no whitespace, control characters, `:`, or `,`; it is preserved verbatim, without normalization or name-based guessing. For example, `provider/model:reasoning_v2` is a custom level.

`auto` and `default` are reserved aliases for an unspecified upstream thinking level and are canonicalized as `:default`; for example, `provider/model:auto` and `provider/model:default` both display and persist as `provider/model:default`. They are not custom levels or aliases for `none`. An explicit `:default` on a subagent target clears inherited thinking instead of inheriting the parent's level.

The typed request field remains `Option<ThinkingLevel>`: unspecified/default and explicit `none` stay distinct.

Custom tokens pass through provider-native request fields unchanged where the selected adapter supports thinking levels; see [LLM providers](/configuration/llm-providers#readable-thinking-output).

The split `default_provider`, `default_model`, and `default_thinking_level` fields form one validated default primary target; `default_thinking_level` uses this same level syntax and defaults to `"default"`. They remain separate configuration fields, not a single target string.

Model catalog rows can help discover names but do not authorize or reject targets. Suffixless legacy values in stored session metadata are rejected; rcode does not migrate them or infer a model whitelist (`PROTO-API-01`, `AGT-API-02`).

## Model preset aliases

`agent_runtime.model_presets` is a map of alias names to ordered nonempty lists of complete `provider/model:level` targets naming a physical provider or declared virtual group ID. Alias names must be nonempty and contain no `@` or whitespace. Targets cannot be nested aliases, and duplicate targets within one list deduplicate stably.

`default` and `auto` display and persist as `:default`; they are not preset aliases. The `@` prefix is reserved for selecting a configured preset.

```toml
[agent_runtime]
default_model = "@fast"
fallback_models = ["@backup"]

[agent_runtime.model_presets]
fast = ["openai/gpt-4o-mini:high", "openai/gpt-4o:default"]
backup = ["anthropic/claude-sonnet-4:default"]
```

`@name` is accepted wherever a model selection is accepted: `default_model`, `fallback_models`, role `model` and `fallback_models`, `/model`, RPC and metadata model inputs, and custom subagent models. Unknown or malformed aliases fail before mutation or dispatch.

Expansion puts the first resolved target first as primary. The primary preset's remaining targets precede explicit fallback expansions in their configured order. Stable first-occurrence deduplication applies to the fallback list and excludes the effective primary. Each outer candidate naming a virtual group performs its own group-member failover before the loop advances to the next candidate, with fresh member exclusions for that outer candidate.

Sessions capture the `model_presets` map in `session_settings_v1`. Selection metadata stores only resolved complete targets with physical or virtual provider IDs, never `@name` aliases; later reloads never reinterpret the captured map or stored selections. Workspace or client-supplied metadata cannot add, remove, or redefine aliases.

## Session model selections and defaults

Some configuration fields use `NewSession` timing: `agent_runtime` contributes `default_provider`, `model_presets`, `default_model`, `default_thinking_level`, `fallback_models`, and the frozen main role selection (`CQC-INV-90`). At session creation, including auto-creation, rcode captures all registered `NewSession` settings from one effective snapshot before persistence (`AGT-API-03`). Captured defaults and a selected role object live in `SessionMeta.extra["session_settings_v1"]`; current model selections stay in `model` and `model_fallbacks`.

The settings object holds qualified, validated values only. It contains no credentials, is not conversation content, and never enters model requests. Caller injection is rejected, and metadata or model edits preserve it. Session-bound readers use these immutable settings, not current root defaults (`PROTO-API-01`, `CQC-INV-90`). Capture safety comes only from owner ordinary classification and safe transitive dependencies, independently of presentation visibility; resolved `!command` inputs follow literal rules.

The selected main role is stored at qualified path `agent_runtime.roles` as its frozen name and validated configuration, including prompt, or null when unroled. Roles are Ordinary metadata, so the selection is stored and visible in full `SessionMeta` responses; never put secrets in role fields.

Each session stores its current selections in the reserved `model` and `model_fallbacks` metadata keys as canonical complete targets. An empty fallback list is stored as the present empty string `""`; absence is not used to mean no fallbacks. Sessions carry current values, not a live defaults layer, so normal turns do not re-merge global defaults.

Creation materializes both keys from the same effective snapshot. Without a role, a non-alias `default_model` combines with the split fields to form the primary target, which may name a physical provider or virtual group ID; `default_model = "@name"` expands the preset instead. With a main role, role `model` and nonempty role `fallback_models` overlay those captured defaults.

Alias expansion takes the first target as primary and places the primary preset's tail before explicit fallback expansions. The fallback list uses stable first-occurrence deduplication and excludes the effective primary. Valid present selections supplied on creation are kept exactly.

Configuration reloads do not rewrite existing selections or captured settings; they affect only future session captures and explicit resets of unroled sessions.

For stored non-live sessions missing either reserved key or missing session settings, attaching atomically initializes only missing values from one current effective configuration snapshot before admitting work (`PROTO-API-06`). Missing-only initialization never adds or replaces a role selection: an absent selection remains null (unroled), and an existing selection is never re-resolved. Present valid values are preserved exactly, including a present empty `model_fallbacks = ""`.

A malformed stored role selection is rejected on attach rather than dropped or replaced.

Present suffixless or otherwise invalid model metadata is rejected on attach without changing stored data or the live set; rcode does not treat it as absent, replace it with defaults, migrate it, or infer a model whitelist (`PROTO-API-01`, `AGT-API-02`).

Every live handle requires both reserved keys with valid complete targets. Incomplete or invalid live model metadata is rejected, and startup performs no global restore, migration, or deferred initialization for live sessions.

`/model reset` copies both session reset defaults — the default primary and `fallback_models` — into session metadata atomically. For an unroled session, these are the current global values from one configuration snapshot. For a session with a main role, they are the frozen role-adjusted defaults captured at creation: role `model` and nonempty role `fallback_models` overlaid on the captured session defaults. Resets never change captured session settings.

`/model fallbacks reset` copies only the fallback reset default and preserves the primary. `/model fallbacks clear` stores a present empty fallback list and preserves the primary.

`/model <provider/model:level>` without fallback arguments sets the primary and stores a present empty fallback list; supplying fallbacks sets both. Reset copies the applicable reset defaults at that moment: for an unroled session a later configuration reload affects the next reset, while a roled session keeps its frozen role-adjusted defaults. For example:

```text
/model openai/gpt-4o:max openai/gpt-4o-mini:minimal
/model fallbacks openai/gpt-4o-mini:none
/model fallbacks clear
/model fallbacks reset
/model reset
```

On the daemon, `session.update_model` follows the same rules: omitted fields preserve their selections, `null` resets a named field to its session reset default, and `[]` stores a present empty fallback list (`AGT-API-03`, `PROTO-API-06`). The session reset default is the frozen role-adjusted default for a roled session and the current global value for an unroled session.

Each execution binds `keys::TOOL_PRIMARY_MODEL` to the first ordered candidate before tool discovery, request hooks, retries, and fallback (`PROTO-API-04`). Scoped tool definitions and role-based edit rules follow manual model changes on the next turn; fallback does not change the binding.

## Reload behavior

All `agent_runtime` fields are hot-reloadable; none require a process restart. A turn uses one pinned configuration snapshot, so a reload affects subsequent turns rather than changing a request or tool loop already in progress.

`default_provider`, `default_model`, `default_thinking_level`, and `fallback_models` are hot-reloadable, but apply at `NewSession`: reloads affect future session captures and samples taken by explicit resets of unroled sessions. Existing and reattached sessions keep their captured settings and stored `model` and `model_fallbacks` selections; resets update current selections only.

`roles` is also hot-reloadable; changes affect future session creation and child role discovery, never a frozen main-role selection or a selected role's model defaults.

New session creation and subagent work use the newly effective limits. Existing live sessions are not terminated just because a limit is lowered.

`mailbox_capacity` is also hot-reloadable, but it is a creation-time setting: active agents' mailboxes are not resized. New main-agent contexts and subagents created after the reload use the new capacity; a subagent spawned by an already-running turn uses that turn's pinned value.

`enable_mailbox`, `enable_shared_workspace`, `enable_injection`, `enable_subagents`, `enable_model_info`, `enable_session_context`, and `enable_context_trace` are independent and hot-reloadable without restart. A committed change applies to new admissions and subsequent turns; accepted work completes under its original settings, mandatory reports still settle, and stored data stays intact.

## Turn injection queue

Every live root or child execution owns a fresh injection target: `session_id`, `agent_id`, and an opaque `execution_id`. Retries and resumes use new targets. Each target has two independent bounded FIFO queues, one for `user` and one for `system`; ordinary input always uses `user`. Overflow and invalid admission reject atomically without eviction or partial admission, and stale or closed targets fail explicitly without redirecting to another execution.

After the model response and all its ordered tools settle, the runtime claims both queues together, system FIFO before user FIFO, and continues even when the response was a final answer. Claimed messages are appended under the execution's original lease with their requested role and provenance. Insertion is reported only after the commit. A final tool-free response with no pending entries completes the execution. Messages are never inserted mid-tool-batch.

After an ordinary durable append, before the next model request, the runtime publishes `turn.injection.user_committed` or `turn.injection.system_committed` once for the committed role. Pending, withdrawn, failed, and mandatory background report entries never publish; deduplicate by exact target and injection ID.

Each entry may carry an unsigned millisecond `timeout_ms`, measured monotonically from admission. An omitted timeout adds no deadline; `0` interrupts immediately. The earliest pending deadline across both roles interrupts only the current iteration, including provider waits, tools, and descendants, never siblings or the enclosing execution. Explicit cancellation wins.

The runtime drops incomplete output, settles retained writes, tool batches, and descendants, and preserves unknown outcomes before continuing; it never rewrites history or replays side effects. An interrupted iteration consumes the iteration budget.

Pending entries are process-local and never persisted; only committed messages enter history. `pop` withdraws the newest pending entry of a role and `remove` withdraws one matching pending ID; claimed entries cannot be withdrawn. On iteration exhaustion the runtime does not claim remaining work. On any closure, undelivered entries fail explicitly and are never redirected to a later execution. Manage entries with the shared `/inject` command or daemon `turn.injection.*` methods.

Background task reports use the same owner-context delivery path but are distinct from these process-local pending entries. They are durable, are never listed, popped, or removed by `/inject` or `turn.injection.*`, and delivery does not require a live execution. With `enable_injection = false`, new ordinary injection requests are refused, while accepted entries and background task reports still settle.

Canonical committed messages retain the requested role and carry `extra.turn_injection = {"id", "source_id"}` provenance. Chat Completions and Responses preserve injected system messages in place. Anthropic Messages and adapters that do not preserve positional system messages receive a provider-facing copy that projects each marked system injection as a labelled user notice at the same position. The canonical history, native continuation prefix, and system prompt are unchanged, and the marker is not sent to the model. See [LLM providers](/configuration/llm-providers#turn-injection-projection).

## Background tool tasks

Background task execution is session-owned; each agent context owns its task namespace. Each task keeps a control ID unique within that context, independent of tool call IDs. An omitted ID becomes `toolname-count`; explicit collisions fail before side effects. Child tasks retain their own context and never route reports to a parent agent. Background-capable calls use the reserved `bgtask` control described under [Tool runtime](/configuration/tool-runtime#background-tool-calls).

Background transfer is gated by `tool_runtime.enable_bgtask`. When it is `false`, new implicit and `auto` calls stay foreground and explicit `background` admission is rejected; tasks already admitted as background keep their delivery and reports.

Background task reads are session-wide. `bgtask_list`, `bgtask_get`, and `bgtask_wait` accept an optional nonblank `agent_id`; omitting it uses the caller, while an explicit value targets one same-session agent's namespace for the whole query, including grouped waits. The control ID is unchanged: `{"id": "shell-1", "agent_id": "agent-amber-river-stone"}` reads that agent's `shell-1`. A miss never falls back to another namespace, invalid or unknown targets are rejected, and `bgtask_stop` has no target selector and remains caller-only.

Peer observations are observational only: they never consume the target's result, suppress its automatic wake, issue a wait receipt, stop work, or steal a notification. Explicit self preserves ordinary consumption semantics, and reports remain normal. A peer wait observes completion without acquiring a competing lease. For example, `bgtask_wait {"ids": ["read-2"], "agent_id": "agent-amber-river-stone", "timeout_ms": 5000}` observes a peer task without consuming it.

Background task descriptions resolve from the original top-level invocation `description`, otherwise the invocation's nonblank presentation summary, otherwise the tool name. Stored tasks, acknowledgements, and durable reports retain that resolved description, and a background report uses it as its presentation title. The model-facing `bgtask` control accepts only `mode`, `policy`, and optional `id`; nested `description` is rejected.

After handoff, transferred work survives ordinary turn completion and cancellation. Explicit stop or session closure cancels and drains it, and a crash or restart never re-runs it. Unresolved acknowledgements become `outcome_unknown` on admission, persist once as a report without a result, and do not re-execute tools.

Every terminal outcome saves one distinct `Role::System` report in the owning agent context under every policy. The original paired tool row settles as a `backgrounded` acknowledgement with no final result or callback. Private task provenance and display metadata never enter model input, hooks, cache identity, or public wire fields. Rendered Markdown is never persisted.

Background reports preserve `result_header_suffix` and the `hook_rewritten` flag in compact metadata and report provenance, and rebuild ordered `result_segments` through the same verified result callback; the runtime copies no extra raw content. Clients apply the same result modes and rewrite notices to reports as to ordinary results, preserving byte budgets, and the runtime applies no line-based shortening.

Reports deliver through the shared owner-context injection path and are not pending user injections: `/inject` list, pop, and remove never touch them, and delivery does not require a live execution. Frontends show a report independently from the acknowledgement using the original call, true result, accepted display extra, and result callback rules; replay shows it once without a duplicate system row.

`always` wakes on any terminal outcome, `on_failure` only on unsuccessful outcomes, and `never` never wakes. Policy gates wake only; reports persist under all policies. `bgtask_wait` observes completion, not persistence or delivery, and never acquires a competing session lease.

Eligible completions for one agent context share a trailing-edge quiet window set by `tool_runtime.bgtask_wake_delay_ms` (default 5 seconds). Each new eligible completion restarts the window; after quiet, one continuation processes the group. Busy agents consume reports at their next settled boundary without a duplicate wake, while idle root agents and completed children continue in their original context.

The quiet window does not hold the session lease or block later turns or closure. For own tasks, a terminal result observed through `bgtask_get`, `bgtask_stop`, or `bgtask_wait` suppresses that result's extra automatic wake, but never its report. For own tasks, a wait consumes terminal results in its returned snapshots even on timeout, including snapshots from incomplete groups; peer observations consume nothing. An in-flight wait does not cause duplicate continuations for the same eligible completion. See [grouped waits](/configuration/tool-runtime#background-tool-calls).

A wait result records ordered report presentation identities only on durable acceptance, for returned terminal snapshots with results in returned order. Within the same session and agent, the earliest committed matching wait owns each report's display once; missing or ambiguous identity never establishes ownership.

A wait transferred to background retains its receipt and ordering across transfer; later batch cleanup never releases or duplicates those links.

## Recovery and explicit retry

Each root and child agent keeps per-agent recovery state under its session lease. It holds the typed state needed to rebuild the agent without credentials, raw configuration, or persisted permission grants, including:

- effective behavioral settings (models and fallbacks, thinking levels, prompts, temperature, max tokens, request, streaming-idle, and tool-batch timeouts, `max_retries`, iteration ceiling)
- original role, context mode, launch kind, title, inbox contents and capacity, shared artifact state
- enough recorded request identity, committed-history binding, and retry budget to decide whether an explicit retry is safe

The effective `streaming_timeout_ms` is pinned across retry and resume; older recovery records without it inherit the recorded request timeout.

Current authorization is re-checked whenever state is restored or resumed; hooks cannot retarget or elevate a child, and current parent, role, and workspace restrictions are intersected with the recorded original ceilings.

Root and child share the same safe retry contract. An input-free retry is admitted only for the latest proven interrupted request at a committed model boundary with remaining budget, such as an observed cancellation, a settled model-request timeout or failure, or process loss at a safe boundary.

A timeout is not proof by itself when a model or tool effect remains in flight or unproven: recovery fails closed when the persisted phase or effect outcome is ambiguous, including an abandoned model wait left in an in-flight phase.

Requests in the following cases are rejected before dispatch, hook execution, or recency changes:

- completed or short-circuited requests
- requests that reached the iteration ceiling or exhausted budgets
- requests with unknown tool outcomes (including ordinary errors after tool timeouts) or uncertain descendants
- unsafe phases
- history mismatches
- unverified freshness after restart

The retry consumes its budget and clears old eligibility before any new attempt or side effect. It never reruns input hooks, replays committed history without re-executing previously dispatched tool calls, appends no duplicate user input, and fails closed if recovery state cannot be persisted.

One narrow exception refreshes budget and replaces candidates: a manual root retry (`/retry` or `turn.retry`) after an explicit session model change. Both the recorded explicit model snapshot and the resolved effective candidate list (`primary` then `fallbacks`) must differ from the last execution, and `max_retries` must be greater than `0`. All non-budget safety gates must still pass: safe boundary or retryable terminal phase, intact history and provenance bindings, remaining iterations, and no block reason other than budget exhaustion.

On an admitted retarget, the attempt runs with the new candidates and a budget of `max_retries - 1` (so `max_retries = 1` leaves budget immediately exhausted). Other settings, the `max_retries` setting itself, and the iteration ceiling stay frozen. Retargeting does not bypass provider availability, native continuation or pin compatibility, or prompt-cache binding, and never falls back to the old target if the new one is unavailable or incompatible.

Budget is not refilled by pure configuration reloads, candidate-only drift without an explicit model change, switching `A → B → A` back to the last executed model, or repeating `/retry` without another explicit model change. Legacy records without a snapshot, zero-`max_retries` requests, sticky non-budget blocks, and all child retries keep ordinary consume/reject behavior.

Pending inbox messages and the one session-wide artifact store are preserved; live claims, quota permits, active turns, and leases are not restored.

No retry runs automatically on startup, cancellation, or process loss. Each input-free retry records trusted provenance linking the attempt to the original input anchor and its own parent lineage.

Those links are retained across later attempts, continuation tasks, and replay without duplicating user input, and each attempt keeps its own display anchors and metric identity.

Retries and resumes start a new execution with a fresh `turn_id` and journal record; every execution has a unique `record_id`, while legacy or repeated caller turn IDs remain valid. Each displayed turn keeps its own response anchors and interval metrics.

Replay authenticates retried attempts and their descendants from those links or a validated current provenance; missing, ambiguous, or untrusted provenance is rejected.

Root retry is explicit through `/retry` in the CLI or `turn.retry` on the daemon and requires an idle live session; it never creates or attaches a session, queues behind active work, or fabricates a prompt or turn event on rejection.

Child retry or continuation is explicit through `resume_subagent`: omitting `task` requests the input-free retry contract, while supplying a nonblank `task` appends that task once and continues the same registered child conversation even after a completed turn.

Each newly spawned child receives a fresh canonical random-word ID (`agent-<word>-<word>-<word>`) unique within its session; legacy stored and explicit caller-supplied child IDs remain valid unchanged. Resume keeps the child's identity, original role and context mode, effective settings, ceilings, inbox, title (absent for legacy unnamed children), and shared artifact access, and never forks or recopies parent history. Current authorization, an available role, and current parent/workspace constraints still apply and can only narrow the original ceilings.

The `resume_subagent` tool is visible while either `tool_runtime.enable_builtin_subagent_tool` or `tool_runtime.enable_custom_subagent` is enabled.

The original launch kind selects the required switch: a child launched by `spawn_subagent` requires `enable_builtin_subagent_tool`, and one launched by `spawn_custom_subagent` requires `enable_custom_subagent`.

Both switches are sampled together at resume admission, and the original launch kind is kept from the first launch. `spawn_subagent` and `spawn_custom_subagent` are create-only and accept no resume target.

Each fresh spawn requires a nonblank `name`, validated before admission and again after the spawn hook. The name becomes the child's immutable public title; missing, blank, or conflicting names fail without registering a child or writing child history.

Fresh registration is atomic and compares titles after trimming, case-sensitively, across all registered descendants of the session, including stopped and restored children. A conflict never replaces an existing registration, and a lease without atomic named admission rejects fresh spawns as unsupported.

Resume preserves the registered title and never accepts a replacement; a hook cannot rename the child. Legacy unnamed children keep an absent title and remain resumable, with no name in their spawn-hook request, and use a generic target in failure diagnostics. Legacy or directly registered duplicate titles remain readable; names confer no authority (`PROTO-API-06`).

For restart behavior, see the durability limits in [Session store](/configuration/session-store#recovery-state-and-crash-durability) and the lifecycle rules in [Lifecycle & Signals](/guide/lifecycle).
