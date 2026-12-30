---
title: LLM Balancer
description: Configure virtual provider groups, model aliases, session affinity, and failover rules.
---

# LLM balancer

`[llm_balancer]` configures session-affine virtual provider groups, model alias mappings, and bounded failover rules (`BAL-API-01..05`).

Chatbot and daemon include `rcode-llm-balancer`; minimal does not. A group is selected like a physical provider using `provider/model:level`.

## Configuration fields

<ConfigSectionTable section="llm_balancer" />

## Example

Configure physical providers separately in [LLM providers](/configuration/llm-providers), then add virtual groups under `[llm_balancer.providers.<id>]`:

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

Select `pool/assistant:default` to use the alias.

## Membership, aliases, and failover

Patterns match complete case-sensitive IDs: `*` matches any sequence and `?` one character. Exclusions win.

For an alias, exact IDs win over patterns, then more literal characters and fewer wildcards; conflicting equal-ranked mappings are rejected. Unmapped model names pass through. Virtual providers cannot be members.

Group validation runs against the complete declared provider graph, including disabled or unavailable static declarations and committed dynamically registered provider IDs. A configuration reload or dynamic provider publication that creates an alias collision for any candidate member is rejected without changing existing providers, groups, assignments, or cooldowns. Dynamically registered providers participate in wildcard membership, alias routing, and catalog projection, and adding or removing them reconciles membership without restarting.

Usage rules require a limit ID pattern and exactly one of `remaining_ratio_below` (0–1) or `remaining_below` (nonnegative, in the limit's unit). Thresholds are strict.

Missing, unsupported, expired, or failed observations do not imply exhaustion; model-scoped limits affect only applicable models (`BAL-API-04`). See [Usage limits](/configuration/llm-providers#usage-limits) for physical quota reporting.

The group prefers each session's existing eligible member, shared by its child conversations, otherwise chooses a least-loaded member. Direct physical selections bypass the group. Empty groups are unavailable.

By default, HTTP 429 before progress triggers failover and a 60-second cooldown; network and timeout failover are opt-in. A valid longer `Retry-After` is honored by default. The request does not wait for cooldowns; exhaustion follows the ordered model fallback path. Cancellation is not failover.

Failover never moves an active stream after visible answer or thinking output, reruns tools, or redirects a native continuation. The physical route stays pinned through the active suffix; if required availability is lost, the request fails instead. A later safe dispatch rebuilds from authoritative history without carrying foreign native state (`BAL-API-04`).

## Inspecting and rebalancing

Use `/balance` or `/balance show [provider]` to inspect groups, member health, cooldowns, known quota, and live load. Focused session bindings shown by `/balance` omit members that have been removed from the group's current active membership.

`/balance rebalance [provider]` redistributes open assignments, maximizing safe moves before minimizing imbalance. Busy moves wait for a safe boundary and are revalidated; the result reports moved, pending, and unchanged counts once. Closed sessions and direct provider selections are not changed (`BAL-API-05`).

Routing preferences are nonsecret. With a session store they persist with the session and are revalidated on reopen; without a store they remain in process memory and are never persisted. Cooldowns, eligibility, and live load are not restored from preferences.

## Reload behavior

All `[llm_balancer]` settings are hot-reloadable; none require a process restart. Committed reloads reconcile membership and retain valid assignments, while rejected reloads leave the previous group configuration active.
