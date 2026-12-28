---
title: LLM Providers
description: Configure provider IDs, credentials, endpoints, and request defaults.
---

# LLM providers

An LLM provider is the connector that sends a model request to an API. Each configured provider has an **ID** that rcode uses for routing and a **kind** that selects the wire protocol. The ID and kind are different things: for example, `ollama` can be the ID while `openai_compat` is the kind.

Having `OPENAI_API_KEY` in the process environment does **not** automatically register an OpenAI provider.

Add an entry under `llm_providers.providers`, then set `default_provider` in `[agent_runtime]` to that entry's ID (for example, `default_provider = "openai"`). The default primary target combines `default_provider`, `default_model`, and `default_thinking_level`; see [Agent runtime](/configuration/agent-runtime) for the available fields and built-in defaults.

For `rcode-chatbot` and `rcode-daemon`, add provider entries to the default `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix; `%USERPROFILE%\.rcode\shared\config.toml` on Windows). If this file is missing and no higher-priority selector is set, startup creates parent directories and a comment-only starter.

If home lookup or creation fails, startup warns and continues without a config file using preset/built-in defaults.

`RCODE_CONFIG` is the highest-priority selector and overrides the default; an explicitly selected missing file fails startup rather than being created. See the [configuration overview](/configuration/) for the complete path-selector order.

## Provider fields

`[llm_providers]` is a partial table. If `providers` is omitted or empty, this extension registers no providers; it does not create an implicit OpenAI or Anthropic entry.

| Field | Type and default | Behavior and constraints |
| --- | --- | --- |
| `providers` | Map of provider ID to entry; defaults to `{}`. | Each key is the ID used by `agent_runtime.default_provider`. IDs must not be blank. Only entries in this map are registered by this extension. |
| `usage_cache_secs` | Unsigned integer; `60`. | Maximum reuse age for provider quota observations; `0` disables reuse. A known reset may expire an observation earlier. |
| `kind` | Required string in each entry; no default. | Selects the adapter: `"openai"` (OpenAI Responses), `"anthropic"` (Anthropic Messages), `"openai_compat"` (OpenAI-compatible Chat Completions), or `"deepseek_responses"` (DeepSeek Responses). The kind must be enabled in the build. |
| `base_url` | Optional string. | Defaults to `https://api.openai.com/v1` for `openai`, `https://api.anthropic.com/v1` for `anthropic`, and `https://api.deepseek.com` for `deepseek_responses`. `openai_compat` has no built-in URL, so it must be set explicitly. The URL must be absolute, use `http` or `https`, and include a host. The adapter appends its API endpoint to this base URL. |
| `auto_discover` | Optional Boolean; omitted by default. | Controls automatic startup and periodic discovery. Omission uses the safe built-in endpoint rule described below; `true` opts in on a discovery-capable provider, and `false` disables automatic discovery without disabling an explicit refresh. |
| `models` | Array of model metadata objects; `[]`. | Manually supplied safe catalog rows. Each requires an exact `id`; optional fields are `display_name`, `context_window`, `max_output_tokens`, `thinking_levels` (valid built-in or custom effort tokens), `vision`, and `tool_calling`. |
| `api_key` | Optional string. | Literal API key or command-backed value; used as a fallback when no applicable environment variable supplies a non-empty key. A leading `!` follows the [string command rules](/configuration/). |
| `api_key_env` | Optional string. | Names the environment variable containing the API key. A non-empty value in that variable always overrides `api_key`. When omitted, `openai` reads `OPENAI_API_KEY`, `anthropic` reads `ANTHROPIC_API_KEY`, and `deepseek_responses` reads `DEEPSEEK_API_KEY`; `openai_compat` has no default key variable. A custom name must not be blank. |
| `chat_protocol` | Optional string; valid only for `openai_compat`; defaults to `"generic"`. | Selects the Chat Completions dialect: `"generic"`, `"deepseek"`, or `"kimi"`. DeepSeek and Kimi Chat must be opted into explicitly; rcode does not infer them from provider ID, model, or URL. |
| `thinking_source` | Optional string; omission or null defaults to `"live_first"`. | Valid only for `kind = "openai"`; accepted values are `"live_first"` and `"prefer_summary"`. Selects which readable source is displayed per Responses reasoning item. A non-null value on another kind or any other value is rejected. This display policy is not sent upstream. |
| `native_context_scope` | Optional nonsecret string; unset by default. | An explicit stable label for the endpoint, upstream account, or routing identity; it must be nonempty after trimming and rotated whenever that identity changes. When omitted, supported native dialects use an automatically managed identity. Do not put credentials or raw secret routing material in an explicit label. |
| `prompt_cache` | Optional strict object; no default. | Requires a nonempty, nonsecret `scope` label for the upstream account and route authority. `explicit_writes` is optional and defaults to `false`. See [Prompt caching](#prompt-caching). |
| `default_timeout_ms` | Optional positive integer in milliseconds; no provider-level deadline if omitted. | Fallback deadline only when a request does not provide its own timeout. `0` is invalid here. |
| `default_max_retries` | Optional unsigned integer; no retries if omitted. | Fallback retry count only when a request does not provide its own count. The value counts retries after the first attempt; `0` disables retries. The adapter retries eligible transient failures, not every API error. |
| `extra_headers` | Map of header names to string values; defaults to `{}`. | Adds static HTTP request headers for this provider. Header names and values must be valid HTTP headers. Values are literal configuration text, so do not put secrets in a committed TOML file. |

A provider entry with `kind = "openai_compat"` must specify its own `base_url`; the other three kinds can use their built-in endpoint and environment-variable defaults.

Configuration is rejected for any of the following:

- a missing or unsupported `kind` or `chat_protocol`
- a kind disabled in the binary
- an invalid URL
- a zero provider timeout
- an empty `api_key_env` or explicitly empty `native_context_scope`
- an invalid header

`kind = "openai"` selects OpenAI Responses, not Chat Completions. If an existing `openai` entry targeted a Chat Completions endpoint, change its kind to `openai_compat`, set that endpoint's `base_url`, and set `chat_protocol` only when selecting a DeepSeek or Kimi Chat dialect. Omitting `chat_protocol` selects generic Chat Completions.

## Usage limits and virtual providers

`/usage` shows physical provider quota reports, including known limits, remaining capacity, reset times and freshness. Supported inference response headers can supply limits even when the provider has no quota-query endpoint. Unsupported, failed and stale reports are not zero balances. Token consumption is not a quota estimate; availability depends on what the provider actually reports (`LLM-API-01`, `PROTO-API-05`).

The `llm_providers.usage_cache_secs` setting defaults to 60 seconds; setting it to `0` disables reuse. Observations are tied to the physical activation and account identity and expire no later than a known reset. Changing credentials invalidates old evidence. Reports never count virtual groups as additional upstream quota sources.

Chatbot and daemon include `llm_balancer`; minimal does not. A group is selected like a provider using `provider/model:level`. For example, configure physical providers separately, then add:

```toml
[llm_balancer.providers.pool]
members = ["region-*"]
exclude = ["region-test"]
strategy = "least_sessions"

[llm_balancer.providers.pool.models.assistant]
"region-east" = "model-east"
"region-*" = "model-west"

[llm_balancer.providers.pool.failover]
http_status = [429]
cooldown_secs = 60
respect_retry_after = true
network_error = false
timeout = false

[[llm_balancer.providers.pool.failover.usage]]
limit = "requests*"
remaining_ratio_below = 0.1
```

Select `pool/assistant:default` to use the alias. Patterns match complete case-sensitive IDs: `*` matches any sequence and `?` one character. Exclusions win. For an alias, exact IDs win over patterns, then more literal characters and fewer wildcards; conflicting equal-ranked mappings are rejected. Unmapped model names pass through. Virtual providers cannot be members.

Usage rules require a limit ID pattern and exactly one of `remaining_ratio_below` (0–1) or `remaining_below` (nonnegative, in the limit's unit). Thresholds are strict. Missing, unsupported, expired or failed observations do not imply exhaustion; model-scoped limits affect only applicable models (`BAL-API-04`).

The group prefers each session's existing eligible member, shared by its child conversations, otherwise chooses a least-loaded member. Direct physical selections bypass the group. Empty groups are unavailable. Committed reloads reconcile membership and retain valid assignments; rejected reloads leave the previous group active.

By default, HTTP 429 before progress triggers failover and a 60-second cooldown; network and timeout failover are opt-in. A valid longer `Retry-After` is honored by default. The request does not wait for cooldowns; exhaustion follows the ordered model fallback path. Cancellation is not failover.

Failover never moves an active stream after visible answer or thinking output, reruns tools, or redirects a native continuation. The physical route stays pinned through the active suffix; if required availability is lost, the request fails instead. A later safe dispatch rebuilds from authoritative history without carrying foreign native state (`BAL-API-04`).

Use `/balance` or `/balance show [provider]` to inspect groups, member health, cooldowns, known quota and live load. `/balance rebalance [provider]` redistributes open assignments, maximizing safe moves before minimizing imbalance. Busy moves wait for a safe boundary and are revalidated; the result reports moved, pending and unchanged counts once. Closed sessions and direct provider selections are not changed (`BAL-API-05`).

Routing preferences are nonsecret. With a session store they persist with the session and are revalidated on reopen; without a store they remain in memory and are never checkpointed. Cooldowns, eligibility and live load are not restored from preferences.

## Private configuration inspection

For private `/config show` inspection, the `llm_providers` owner's declared typed settings are public by default.

At the static `llm_providers.providers` key the owner projects provider identifiers and known typed members:

- `kind`, `chat_protocol`, `thinking_source`, `auto_discover`, `default_timeout_ms`, `default_max_retries`, and `prompt_cache.explicit_writes`
- the known typed manual `models` metadata: `id`, `display_name`, `context_window`, `max_output_tokens`, `thinking_levels`, `vision`, and `tool_calling`

`api_key`, `api_key_env`, `base_url`, `native_context_scope`, `prompt_cache.scope`, and the opaque `extra_headers` subtree are explicitly hidden under every authorized provider ID regardless of presence.

Under `Protected settings`, hidden leaf names are shown as `key = <hidden>` under their TOML parent section and an opaque hidden subtree appears as its own `[path]` section followed by `<hidden>`. Never show credential values, environment-variable names or values, URLs, scope labels, provider header names or keys, header values, or any child name below `extra_headers`.

Unrecognized provider members are listed by name only from the admitted effective snapshot under `Protected settings` as `key = <hidden>` under their TOML parent section, without values or descendants.

An excluded credential supplied through `!command` does not hide the public provider map. Selected public members whose own evidence is command-tainted or unproven remain withheld, and excluded members never affect public values or reveal their presence.

Inspection does not resolve credentials or environment, access Vault, construct clients, or perform discovery, and `!command` is never executed or displayed.

Provider and model IDs are shown only at the static key and are not dynamically completed or expanded through `/config status`. Persistence sensitivity and save confirmation rules are unchanged.

## Model catalog and discovery

Each provider can supply manual `models` metadata. The `id` is the exact provider model identifier, not a complete model target. Optional metadata is limited to plain inert `display_name`, positive `context_window` and `max_output_tokens`, valid built-in or custom `thinking_levels`, and the `vision` and `tool_calling` flags.

IDs must be nonempty, unique within that provider, and contain no control characters; `display_name` also rejects control characters, and unknown fields are rejected. For a matching ID, manual values take precedence over remote metadata, and successful discovery may fill only missing known fields.

Manual-only rows remain available when discovery is disabled or unsupported. Catalog presence is never a model whitelist.

Built-in discovery adapters read an explicit `thinking_levels` array and preserve distinct valid tokens in its order, including unfamiliar custom spellings. Invalid entries and the reserved `auto` and `default` aliases are ignored; missing, null, or malformed fields convey no level information. Do not infer capabilities from model names.

When no usable levels remain—including when the array is empty—model-target completion offers `auto` and `default` plus all seven built-in levels, and describes the built-in levels as having unknown support.

For a matching ID, any manually supplied value, including `thinking_levels = []`, overrides remote metadata; an explicit empty list therefore also uses the unknown-support completion fallback. See [Agent runtime](/configuration/agent-runtime#model-target-syntax-and-thinking-levels) for the exact custom-token rules.

For example, a custom gateway can publish known metadata without enabling background network discovery:

```toml
[llm_providers.providers.team-gateway]
kind = "openai_compat"
base_url = "https://llm.example.internal/v1"
auto_discover = false
models = [
  { id = "example-model", display_name = "Example Model", context_window = 128000, max_output_tokens = 8192, thinking_levels = ["low", "high"], vision = true, tool_calling = true },
]
```

Automatic discovery is enabled by default only for a discovery-capable built-in provider using its unmodified built-in official endpoint.

Writing `base_url` explicitly makes it a custom route even when its text matches the built-in URL; `openai_compat` and third-party providers do not discover automatically by default.

Set `auto_discover = true` to opt that provider into automatic startup and periodic discovery when its adapter supports listing. `false` disables that background work but still permits an explicit refresh.

Automatic discovery starts asynchronously after restore, not during initialization, configuration validation, or provider construction, and the runtime refreshes its 30-minute catalog cache periodically. `/model ls`, `provider.list`, `model.list`, and completion read the committed snapshot and do not make provider requests.

`/model refresh [<provider>]` and daemon `model.refresh` are explicit session-independent actions; they may query any enabled discovery-capable provider, including one with a custom endpoint, regardless of `auto_discover`.

Built-in discovery uses an authenticated relative `GET models` request under the configured provider base path and follows Anthropic pagination.

Catalog snapshots and notifications contain only safe known model metadata; they never expose credentials, headers, endpoint URLs, raw provider responses, or arbitrary remote fields. The catalog is process-local and is not checkpointed.

## How provider routing and credentials work

The runtime looks up `agent_runtime.default_provider` as a provider **ID** in the registered provider set. The `kind` value chooses how that entry speaks to the service; it does not set the runtime's provider ID. If you name an entry `local-ollama`, set `default_provider = "local-ollama"` in `[agent_runtime]`.

For unroled new sessions (captured at `NewSession`) and their explicit resets, `default_model` and `default_thinking_level` complete that provider ID into the default `provider/model:level` target. A selected main role can override the model defaults with its frozen role configuration.

HTTP failures show the provider ID, API operation, and HTTP status with its standard reason when available. For `401` or `403`, a recognized, status-compatible JSON `error.code` or `error.type` can add a fixed local hint; unrecognized or incompatible values are not copied.

For final HTTP `4xx` and `5xx` failures of model calls, the existing public error text includes the first nonblank string, in order, from `error.message`, `message`, `detail`, then `error`, when it is available and safe after bounded redaction. This applies on every supported adapter and dialect, for both complete and stream acquisition, but not for model discovery or discarded retry responses.

Diagnostic inspection is limited to a complete, valid UTF-8 JSON error body available within 8 KiB and 100 ms; it does not extend the operation deadline or change retry or cancellation behavior.

An unavailable, incomplete, undecodable, malformed, oversized, unreadable, or over-budget body falls back to the status alone and is never partially parsed or echoed.

Redaction replaces confidently identified sensitive values with the literal `[REDACTED]`, including:

- resolved credentials and their common reversible encodings
- sensitive request and response header values
- identifiable request IDs
- configured endpoint values and their identifiable components
- identifiable echoes of prompts, messages, tool definitions, native continuation payloads, or their proof

When the complete message and redaction finish within the budget, the entire message is included without truncation or dropping its nonsensitive portions, and terminal control characters are rendered as visible inert text so the detail stays on one line.

If redaction cannot be completed confidently within the budget, the upstream message is omitted and only the existing status and fixed-hint diagnostic remains.

This safeguard does not attempt to detect arbitrary unknown secrets or arbitrary short coincidences. Diagnostics never copy raw response bodies or raw header values, configured URLs, credentials, request contents, native continuation payloads, or their proof.

`api_key_env` names an environment variable; it is not the key itself. You can also set `api_key` to a literal key such as `"sk-..."` or a command such as `"!op read ..."` or `"!pass show ..."`. The environment variable named by `api_key_env` always takes precedence when it is set and non-empty.

If `api_key_env` is omitted, `openai` uses `OPENAI_API_KEY`, `anthropic` uses `ANTHROPIC_API_KEY`, and `deepseek_responses` uses `DEEPSEEK_API_KEY`; a non-empty value in the applicable built-in variable has the same precedence.

If the selected environment variable is unset or empty, or if no environment variable is configured, rcode uses `api_key` as the fallback.

`openai_compat` has no built-in environment variable, so set `api_key_env` to use an environment-supplied key.

For security, prefer `api_key_env` or a command that retrieves a key from a secret manager over hardcoding a raw key in `config.toml`, especially in a committed file. `!command` values are resolved during configuration loading; see the [configuration overview](/configuration/) for details.

The provider timeout and retry fields are fallbacks. During normal agent turns, `agent_runtime` sends `request_timeout_ms`, `streaming_timeout_ms`, and `max_retries` as explicit per-request values, so those settings normally take precedence over the provider's `default_timeout_ms` and `default_max_retries` for requests that use them.

Provider defaults remain useful to other callers that leave the corresponding request field unset. See [Agent runtime](/configuration/agent-runtime) for the turn-level settings.

For streaming providers, one request deadline covers connection, retry, and response-header acquisition through the first nonempty body bytes.

Each later nonempty read—including partial frames and heartbeats—resets the separate streaming idle timeout. Inter-frame gaps individually below that idle limit may accumulate beyond it and still deliver, while one idle gap exceeding it fails the attempt with a timeout.

For direct `LlmRequest` callers, an absent `streaming_timeout_ms` inherits the effective request timeout and a zero value disables the idle deadline; non-streaming `complete` calls apply the request deadline to the whole response, and a zero request timeout disables that deadline.

The agent runtime's `streaming_timeout_ms` is validated to be at least `100` ms.

## Readable thinking output

Some endpoints return readable reasoning or thinking text separately from the answer. The adapters pass that text through for display when the provider supplies it:

- **Responses (`openai` and `deepseek_responses`)**: an adapter may expose a provider-documented plaintext summary or reasoning-text field when present; raw native items, encrypted fields, signatures, and `redacted_thinking` blocks are not converted to readable thinking.

  For `kind = "openai"`, explicitly selecting a thinking level other than none requests a readable summary; whether the upstream returns one is provider-dependent and independent of opaque native continuation.

  Per-provider `thinking_source` chooses at most one source per reasoning item: `live_first` (default) streams the first nonempty summary or typed reasoning-text source as it arrives and never switches to a later source; `prefer_summary` streams nonempty summaries and defers reasoning text until the item closes, releasing it only if no nonempty summary arrived.

  With `prefer_summary`, later visible deltas may be held behind an unresolved item to preserve wire order, adding interleaving latency; `live_first` avoids waiting for item closure when reasoning text is the first nonempty source.

  With no streamed selection, including complete responses, a nonempty item summary takes precedence over typed reasoning text.

  For a valid completed response, a nonempty top-level `response.reasoning.summary` is used as a readable-summary fallback when the output-level summary projection is empty, without duplicate text or exposing native/encrypted continuation; failed or incomplete responses are unaffected.
- **Chat Completions (`openai_compat`)**: the adapter reads optional `delta.reasoning_content` while streaming and `message.reasoning_content` on a complete response only when the explicitly selected `chat_protocol` supplies those fields.
- **Anthropic**: the adapter reads readable `thinking` blocks and streamed `thinking_delta` fragments, including non-empty initial block text.

The adapters do not infer thinking from ordinary answer text or synthesize it when it is absent. Availability is provider-, endpoint-, and model-specific: a Chat Completions gateway may omit `reasoning_content` even when its model reasons internally.

Only readable thinking text is carried for display; provider-native signatures and `redacted_thinking` blocks are not displayed as readable thinking. A supported adapter may retain provider-native values separately in its `provider_continuation` payload, described below.

When present, non-empty thinking is forwarded separately from answer text during streaming, and the assembled text is available in the completed response data.

When a response completes successfully, the agent runtime saves that thinking as display-only metadata on the appended assistant message with the generating turn ID.

The metadata is stored with conversation history, preserved by checkpoints that capture that history, visible to history readers and to subscribers of the completed-response event, and stripped from request-message copies before `LLM_BEFORE_REQUEST` and the provider request.

Unfinished streamed fragments and failed or incomplete attempts are not stored.

This display pass-through does not change request encoding. Readable text stored under `thinking_display` is display-only: it is not sent back to the provider or treated as provider-native continuation. Native provider continuation is separate opaque state described below.

Whether reasoning is requested and how much effort it uses are governed separately by the model specification's optional `thinking_level` (including the default primary formed from `agent_runtime.default_thinking_level`) and the provider request settings, not by whether a frontend displays the thinking.

For OpenAI, a non-none `thinking_level` controls effort and requests a readable summary; `thinking_source` only selects among readable sources the response provides and does not request reasoning or alter effort or summary controls.

For the TUI display setting, `/thinking`, and replay behavior, see [CLI frontend configuration](/configuration/frontend-cli#thinking-display).

Custom thinking-level tokens are passed to provider-native request fields without built-in remapping:

- Responses adapters send the exact token as `reasoning.effort` (OpenAI also requests `reasoning.summary = "auto"`; DeepSeek does not).
- Chat Completions sends it as `reasoning_effort` only for a selected dialect that supports that field.
- Anthropic sends it as `output_config.effort` with adaptive thinking.

The upstream provider decides whether it accepts an unfamiliar token; rcode does not infer support from a model name or catalog entry.

## Tool schema projection

Every tool-capable provider dialect receives the shared Protocol-projected tool schema. It keeps each tool's non-framework constraints and reserves the top-level `description` field (required only for tools that declare it, currently `shell`) and the optional `bgtask` object. Adapters preserve framework fields during complete and streamed decoding; only the executor strips and interprets them. Provider instructions ask the model for a very short intent phrase without explanation or command repetition.

## Turn injection projection

Live turn injections are stored in canonical history with their requested `user` or `system` role and `extra.turn_injection = {"id", "source_id"}` provenance. User injections keep the `user` role for every adapter. Chat Completions (`openai_compat`) and Responses (`openai`, `deepseek_responses`) preserve injected system messages in place.

Anthropic Messages receives a provider-facing copy because it does not accept positional system messages mid-conversation. Each marked system injection becomes a labelled user notice at the same position, prefixed `[Turn injection <id> from <source_id>]` followed by its content. The same projection applies to any adapter reporting that it cannot preserve positional system injections.

Projection changes only the outgoing request copy. Canonical history, message order, count, native continuation prefixes, and the system prompt remain unchanged; notices are never hoisted into the system prompt. The canonical `turn_injection` marker is never exposed to the model wire.

Background task reports are also model-visible system records in the owner's context. Private report provenance is stripped from provider requests, and adapters that cannot preserve positional system messages project the visible report at its original position instead of hoisting it into the system prompt.

## Native provider continuation and stored data

Supported adapters may return native provider state as an opaque `provider_continuation` envelope on assistant messages. Native continuation is separate from `thinking_display` and is not rendered by the thinking UI.

For OpenAI Responses (`kind = "openai"`), the retained native response items include reasoning and tool state that cannot be reconstructed from visible text and tool-call fields; rcode replays those items with the local conversation.

`native_context_scope` is an optional operator override, not a prerequisite for native continuation.

When omitted, supported native dialects use an automatically managed identity: OpenAI Responses, Anthropic Messages, DeepSeek Responses, and DeepSeek or Kimi Chat when explicitly selected. Generic Chat Completions does not support native continuation.

The automatic scope is an opaque keyed identity based on provider, route, and credential identity rcode can observe; it is not a raw credential or a direct credential hash. The requested model is bound separately in the continuation.

When the optional Vault service is composed, the random installation key used for automatic identity is kept in Vault and remains stable across restarts.

Vault registers at startup without storage I/O and opens only on first use. Its single `redb` database defaults to `~/.rcode/local/vault.db` (configured by `vault.store_path`), and its master key is kept in the OS credential service or, in file custody, the private key file at `~/.rcode/local/vault.key` (`vault.key_path`).

All `[vault]` settings require restart.

`vault.system_storage` selects automatic, explicit system, or explicit file custody. An explicit custody mismatch at first use migrates the vault and emits `vault.key_migrated`.

See the [chatbot preset](/presets/chatbot#local-encrypted-vault-and-macos-keychain) and [daemon preset](/presets/daemon#vault-and-macos-keychain) vault sections for defaults, warning behavior, and migration details.

If no Vault service is composed, the key is process-only, so automatic identity does not persist across restarts.

If a composed Vault is inaccessible or its stored key is invalid, rcode does not fall back to a process-only key; activation that requires automatic identity remains pending.

After restoring Vault access, run an unfiltered `/model refresh` to retry activation from the latest configuration without restarting. Providers that do not need Vault, such as entries with an explicit scope or generic Chat Completions, can still activate.

Automatic identity detects only provider and routing changes visible to rcode. Proxy- or DNS-based upstream rerouting is outside rcode's control; if it changes the effective authority, rotate an explicit nonsecret scope label.

Automatically scoped native requests do not follow HTTP redirects; a redirect fails rather than silently changing the route.

Before committing a native continuation, rcode rejects a response whose retained native payload literally echoes the dispatch credential or a known Authorization value, without echoing the value in the error. This is a literal-echo safeguard, not detection of arbitrary encodings, and it cannot retract text already streamed to the user.

Before a provider request, rcode validates the full stored history, including settled entries: `provider_continuation` is assistant-only, and every present envelope must have a valid shape, version, and payload.

Message roles must be valid, and every assistant tool call must have exactly one matching tool result. Unknown or malformed envelope fields and missing, duplicate, orphaned, or otherwise malformed tool pairs fail closed.

The active tool history is the suffix after the latest user message or final assistant message without tool calls; if neither boundary exists, trailing tool history is active.

Active continuation remains strictly pinned to the provider, model, dialect, capability, effective scope, and required request prefix. Missing or mismatched active continuation, malformed envelopes, invalid tool pairing, or prefix computation errors fail rather than downgrading to ordinary history; hooks cannot bypass an active binding.

For settled history, a change in provider, model, dialect, effective scope, native-continuation capability, or a well-formed nonmatching request prefix may be sent as ordinary history. rcode omits only incompatible native envelopes from the outgoing copy, leaves stored history unchanged, never reruns tools, and synthesizes no reasoning.

This permits a provider/model switch from A to B and back to A, or continued chat after a system prompt, tools, or prefix change. Historical tool calls and results remain ordinary paired messages even when a tool is removed or no longer registered; only current definitions are advertised.

Fallback neither authorizes execution nor changes response verification. For display, unavailable or removed tools produce no fabricated frame or synthesized Markdown; tool headers, confirmed failure summaries, and authorized canonical detail remain available.

The continuation envelope remains version 1, but its request-prefix fingerprint uses the clean-cutover v2 domain. It covers the effective provider, model, system prompt, message prefix, tools, and request extras; it excludes `temperature`, `thinking_level`, `max_tokens`, `timeout_ms`, and `max_retries`.

Changes to those excluded controls alone do not invalidate the proof. Previous prefix proofs are not migrated or accepted.

Hooks and fallback candidates cannot bypass structural or active-binding checks: before-request hooks receive copies without native envelopes, hook-supplied values are discarded, and each fallback candidate is validated independently.

Direct adapters still reject foreign or invalid envelopes; ordinary projection is the runtime's responsibility.

The complete native payload remains attached to the assistant message and is retained by session history, checkpoints, and completed-response events. Provider-returned payloads may contain sensitive data, so treat those stores and event consumers accordingly.

Native continuation does not change existing history storage or checkpoint retention behavior.

`LLM_BEFORE_REQUEST` receives request-message copies with `provider_continuation`, `thinking_display`, and `tool_presentation` removed; `LLM_AFTER_RESPONSE` does not receive the native envelope.

Unrelated message and response data remains available to the hooks. See `LLM-API-02`, `LLM-API-03`, `PROTO-API-05`, `AGT-API-04`, and `AGT-ACC-21..23`.

## Prompt caching

Prompt caching is optional and separate from `native_context_scope`.

A `prompt_cache.scope` label must be nonsecret and stable for one upstream account and route authority; rotate it whenever that identity changes. It is used only in an opaque local binding and is never sent as a raw routing label.

New cache controls are limited to the exact first-party endpoints:

- **OpenAI Responses (`kind = "openai"`)** uses only an opaque `prompt_cache_key` for affinity when the exact `https://api.openai.com/v1/responses` HTTPS URL, default port, canonical path, and configured scope are verified. Affinity is independent of model names and does not rely on a model allowlist.

  OpenAI caching remains implicit; rcode does not add explicit breakpoints, TTL options, or paid-write overrides. `explicit_writes` does not add an OpenAI write directive.
- **Anthropic Messages (`kind = "anthropic"`)** is eligible only at the exact `https://api.anthropic.com/v1/messages` URL, with the default HTTPS port and no userinfo, query, or fragment. `explicit_writes = true` opts into the provider's default ephemeral marker and five-minute lifetime.

Configured headers that could alter authority, authentication, account selection, routing, or protocol suppress cache controls when their effective values cannot be verified.

A recognized proxy environment setting also suppresses them; ordinary headers and reqwest's proxy behavior are preserved. Other dialects and custom or compatible endpoints receive no inferred cache controls.

Anthropic's explicit prompt-cache writes may incur additional token charges and follow the provider's stated retention policy.

Leaving `explicit_writes` off suppresses rcode's explicit write directives, but does not disable implicit caching or implicit writes the upstream performs by default. Requests that include new cache controls do not follow redirects.

## Examples

### OpenAI

The `openai` kind uses OpenAI Responses, not Chat Completions. Requests set `store: false`; continuation replays the full local conversation and never chains through a server-side `response_id`. For Chat Completions, migrate to `openai_compat` as described above.

The built-in URL and `OPENAI_API_KEY` name are used when omitted:

```toml
[llm_providers.providers.openai]
kind = "openai"
```

You can also set `api_key` in the provider entry, either to a literal key or a command. For example, `api_key = "!op read op://Personal/OpenAI/api-key"`; a `pass` command can be written as `api_key = "!pass show openai/api-key"`. If you use a literal key instead, such as `api_key = "sk-..."`, prefer not to commit it.

Provide the key through the process environment:

```sh
export OPENAI_API_KEY="your-openai-key"
```

Then choose `default_provider = "openai"` in `[agent_runtime]`.

### Anthropic

The built-in Anthropic URL and `ANTHROPIC_API_KEY` name are used when omitted:

```toml
[llm_providers.providers.anthropic]
kind = "anthropic"
```

```sh
export ANTHROPIC_API_KEY="your-anthropic-key"
```

Choose `default_provider = "anthropic"` in `[agent_runtime]` to route turns to this entry.

For `kind = "anthropic"`, ordered `Role::System` mailbox notices with valid `mailbox_from` metadata are rendered as labeled user-text blocks in the Anthropic Messages conversation, not hoisted into system instructions. Their role remains `Role::System` in local history (`LLM-API-03`).

### Local OpenAI-compatible service (Ollama)

A local Ollama server normally needs no API key. This example uses a custom provider ID, an explicit local URL, and an additional request header:

```toml
[llm_providers.providers.ollama]
kind = "openai_compat"
base_url = "http://127.0.0.1:11434/v1"
extra_headers = { "X-Client-Name" = "rcode" }
```

Use `default_provider = "ollama"` in `[agent_runtime]`. If your OpenAI-compatible gateway requires a key, point `api_key_env` at your own variable name instead of putting the value in TOML:

```toml
[llm_providers.providers.team-gateway]
kind = "openai_compat"
base_url = "https://llm.example.internal/v1"
api_key_env = "TEAM_LLM_TOKEN"
extra_headers = { "X-Client-Name" = "rcode" }
```

```sh
export TEAM_LLM_TOKEN="your-gateway-token"
```

### DeepSeek Responses

`deepseek_responses` targets the DeepSeek Responses API. When omitted, `base_url` defaults to `https://api.deepseek.com` and `api_key_env` defaults to `DEEPSEEK_API_KEY`:

```toml
[llm_providers.providers.deepseek]
kind = "deepseek_responses"
```

To use a proxy or another credential variable, override the defaults explicitly:

```toml
[llm_providers.providers.deepseek-proxy]
kind = "deepseek_responses"
base_url = "https://deepseek.example.internal"
api_key_env = "TEAM_DEEPSEEK_TOKEN"
```

### DeepSeek and Kimi Chat Completions

DeepSeek and Kimi Chat are explicit `openai_compat` dialects; they are distinct from the `deepseek_responses` kind. Replace these example base URLs with the Chat Completions base URL for each service:

```toml
[llm_providers.providers.deepseek-chat]
kind = "openai_compat"
base_url = "https://deepseek-gateway.example/v1"
chat_protocol = "deepseek"

[llm_providers.providers.kimi-chat]
kind = "openai_compat"
base_url = "https://kimi-gateway.example/v1"
chat_protocol = "kimi"
```

`openai_compat` has no built-in API-key environment variable; set `api_key_env` explicitly if the selected service requires a key.

## Reload behavior

`llm_providers` settings are hot-reloadable. A valid reload updates configured provider registrations for future requests; it does not terminate an in-flight request.

The configured `api_key_env` name is also read from the running process environment when credentials are needed, so make the variable available to the process that runs rcode.
