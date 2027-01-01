---
title: LLM Balancer
description: Configure virtual provider groups, model aliases, routing affinity, and failover rules.
---

# LLM balancer

`[llm_balancer]` configures virtual provider groups with `cache_aware` or `least_sessions` affinity, model alias mappings, and bounded failover rules (`BAL-API-01..05`).

Chatbot and daemon include `rcode-llm-balancer`; minimal does not. A group is selected like a physical provider using `provider/model:level`.

## Configuration fields

<ConfigSectionTable section="llm_balancer" />

## Example

Configure physical providers separately in [LLM providers](/configuration/llm-providers), then add virtual groups under `[llm_balancer.providers.<id>]`:

```toml
[llm_balancer.providers.pool]
members = ["region-*"]
exclude = ["region-test"]
strategy = "cache_aware"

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

Select `pool/assistant:default` to use the alias.

## Membership, aliases, and failover

Patterns match complete case-sensitive IDs: `*` matches any sequence and `?` one character. Exclusions win.

For an alias, exact IDs win over patterns, then more literal characters and fewer wildcards; conflicting equal-ranked mappings are rejected. Unmapped model names pass through. Virtual providers cannot be members.

Group validation runs against the complete declared provider graph, including disabled or unavailable static declarations and committed dynamically registered provider IDs. A configuration reload or dynamic provider publication that creates an alias collision for any candidate member is rejected without changing existing providers, groups, assignments, or cooldowns. Dynamically registered providers participate in wildcard membership, alias routing, and catalog projection, and adding or removing them reconciles membership without restarting.

Usage rules require a limit ID pattern and exactly one of `remaining_ratio_below` (0–1) or `remaining_below` (nonnegative, in the limit's unit). Thresholds are strict.

Missing, unsupported, expired, or failed observations do not imply exhaustion; model-scoped limits affect only applicable models (`BAL-API-04`). See [Usage limits](/configuration/llm-providers#usage-limits) for physical quota reporting.

By default, `cache_aware` binds each independent agent cache segment (`agent_id` plus `segment_epoch`) to a sticky eligible member ranked by in-flight work plus reservations, active segments, and account-bucket penalties; new or forked child agents do not inherit parent bindings. Explicit `strategy = "least_sessions"` instead binds by session and group, shared with child conversations, and chooses a least-loaded member for new bindings. Direct physical selections bypass both strategies. Empty groups are unavailable.

By default, HTTP 429 before progress triggers failover and a 60-second cooldown; network and timeout failover are opt-in. A valid longer `Retry-After` is honored by default. The request does not wait for cooldowns; exhaustion follows the ordered model fallback path. Cancellation is not failover.

Failover never moves an active stream after visible answer or thinking output, reruns tools, or redirects a native continuation. The physical route stays pinned through the active suffix; if required availability is lost, the request fails instead. A later safe dispatch rebuilds from authoritative history without carrying foreign native state (`BAL-API-04`).

## Inspecting and rebalancing

Use `/balance` or `/balance show [provider]` to inspect groups, member health, cooldowns, known quota, and live load. Focused session bindings shown by `/balance` omit members that have been removed from the group's current active membership.

`/balance rebalance [provider]` plans a batch that satisfies eligibility and safety, maximizes changed bindings, then minimizes load imbalance. It never moves native-pinned assignments, active native suffixes, admitted streams, or non-replayable tool effects (`BAL-API-05`). Under `least_sessions`, idle moves may apply immediately under the session lease, while busy moves defer to a safe boundary.

Under default `cache_aware`, manual moves never apply immediately in the admin call or inside `resolve`: every feasible move is queued once as a process-local `pending` intent, even when idle. An intent takes effect only on that segment's next successful safe unpinned adopted request, after final admission and the safe-cutover check; rejected provisional resolutions leave it queued. Intents are discarded on close, incarnation mismatch, generation invalidation, or `segment_epoch` advance, and never survive restart.

Results report disjoint `moved` (applied before the response), `pending` (queued or deferred), and `unchanged` counts using shared `RebalanceOutcome::message()` wording. Later adoption of a queued move emits no second message. Only `least_sessions` routing preferences persist with a session store and revalidate on reopen; `cache_aware` bindings and intents are live-only, and cooldowns, eligibility, and live load are never restored from preferences.

## Reload behavior

All `[llm_balancer]` settings are hot-reloadable; none require a process restart. Committed reloads reconcile membership and retain valid assignments, while rejected reloads leave the previous group configuration active.

Strategy changes reload warm: a currently reusable segment keeps its remembered eligible member affinity across a committed strategy change, while a new independent agent segment or advanced `segment_epoch` uses the current effective strategy immediately. Segment bindings are never converted to or from `provider_routes_v1` session preferences.
