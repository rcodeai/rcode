- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `BAL`

# LLM balancer

## Purpose

Expose named virtual model providers with session affinity, explicit model translation and bounded failover. A logical model remains a normal `ModelSpec`. Only a physical member performs inference.

## Responsibilities

Own the `llm_balancer` configuration, group membership, assignment state, member cooldowns, derived model listings and shared `/balance` handler. Follow `EXT-INV-01` through `EXT-INV-07`. Consume provider, quota, session and command contracts without depending on other extensions.

## Public contract

### `BAL-API-01` Group configuration and reload

`llm_balancer.providers.<id>` defines one virtual provider. The default map is empty. Register one owner during initialization under `PROTO-API-05`. Add, replace and remove group IDs on committed reload without restarting. Validate desired and effective candidates as complete owner sets. Reject conflicts without partial activation. A rejected reload retains assignments, catalog and cooldowns.

| Field | Type | Meaning |
|---|---|---|
| `members` | nonempty string array | Include enabled physical provider IDs by pattern |
| `exclude` | string array, default empty | Exclusion wins over every inclusion |
| `strategy` | string, default `least_sessions` | Only supported strategy |
| `models.<alias>` | nonempty map of pattern to model name | Physical model by matching member |
| `failover.http_status` | array of HTTP error codes, default `[429]` | Fail over on these upstream responses |
| `failover.network_error`, `failover.timeout` | boolean, default `false` | Independent typed failure triggers |
| `failover.cooldown_secs` | nonnegative integer, default `60` | Minimum exclusion interval after a matching failure |
| `failover.respect_retry_after` | boolean, default `true` | Honor a longer valid upstream retry delay |
| `failover.usage` | array of rules, default empty | Proactive quota exclusions per `BAL-API-04` |

All fields take effect on the next unpinned resolution, except strategy changes affect new allocations only. Reconcile membership when enabled providers change, including changes from user extensions. Retain valid bindings. An empty resolved set is unavailable, not a reason to route outside the group. Removing a group prevents new admissions; already admitted calls may finish.

### `BAL-API-02` Matching, aliases and catalog

Match the complete case-sensitive ID. `*` consumes zero or more characters and `?` one character. Other characters are literal. Deduplicate by provider ID. Never include virtual providers, including the group itself. Reject explicit virtual members. Reject invalid patterns, IDs, model names or empty aliases.

For a declared alias, only matching mapped members qualify. An exact ID wins, then the most literal characters, then the fewest wildcards. Reject conflicting equal-ranked winners for any candidate member before publication. Unmapped model names pass through unchanged; preserve the thinking level. Never infer an alias from a catalog display name.

Project aliases and discoverable pass-through names into the existing catalog. Aliases shadow same-named physical listings. Advertise only capabilities common to every eligible target when known. Recompute on membership, mapping or catalog changes, suppress stale generations and avoid recursive discovery. The catalog is not an inference allowlist.

Run group validation against all declarations, including disabled IDs, through `PROTO-API-05`. Resolve aliases at dispatch, never by mutating a catalog entry.

### `BAL-API-03` Affinity and lifecycle

Bind by session and group, shared across main and child conversations. Direct physical targets bypass the group. Prefer the existing eligible binding. If only a model mapping prevents reuse, bind that model separately without overwriting the primary binding. Count distinct open sessions per member in this group, not calls or agents. Choose a least-loaded eligible member, breaking ties randomly. Concurrent first selections must reserve atomically. A stale attempt must not overwrite a newer assignment.

Persist nonsecret routing preferences through the runtime's existing session lease when a store is present. Otherwise retain them in memory only. Closing releases live load; reopening revalidates persisted preferences against current membership before using them. Never restore eligibility, cooldowns or live counts from saved preferences. Checkpoint durable preferences with the session, not a second balancer-owned copy. Quiesce routing mutations and drain admitted administrative operations before checkpoint capture or shutdown.

Runtime owns authoritative preferences, lease writes and safe cutover. The balancer retains only the live allocation index, reservations and pending plans. Register as `llm_balancer` ordered softly after `llm_providers`, before Runtime and frontends. Declare `Stateless` checkpoint participation. Stop external ingress at `StopIngress`, let outer owners join admitted actions during `DrainProducers`, then seal internal calls and drain at `DrainObservers`. Never call Runtime from a drain callback.

### `BAL-API-04` Failure and quota policy

Each usage rule requires `limit` (pattern over stable limit IDs) and exactly one of `remaining_ratio_below` (finite value in `[0,1]`) or `remaining_below` (finite nonnegative amount in the limit's unit). Exclude on any strict match against fresh applicable account, project, organization, model or other provider-scoped data. Missing, expired, unsupported and failed observations never imply exhaustion. A model-specific exclusion must not penalize unrelated models.

A matching typed failure before progress excludes the failed member for the configured cooldown and selects another eligible, untried member. Apply `Retry-After` per configuration. Do not suspend the request waiting for cooldowns. Hand exhaustion to the existing ordered fallback path with a useful cause. Failover must not multiply transport and runtime retries for the same matching failure. Nonmatching errors keep their ordinary retry policy. Cancellation is never a failover signal.

Cooldown applies to the offending physical activation and account identity in this group, limited to the affected model when known. Discard stale identity evidence per `PROTO-API-05`.

Resolve the physical target after request hooks and before constructing native history and prompt cache identity (`AGT-API-04`). Never move an admitted stream, retry after visible output, rerun tools, or redirect an active native continuation. Keep the physical provider, model, account scope and capability pinned through the active suffix. Abort on loss of required availability. A later safe dispatch rebuilds from authoritative history; no foreign native state crosses routes.

### `BAL-API-05` Administration

Register `/balance` and `/balance show [<provider>]` as shared queries and `/balance rebalance [<provider>]` as a shared action. Omission selects all groups. Provide described completions from local group snapshots only. Return structured group/member health, cooldown, known quota, live load and optional focused binding through the shared service. Render queries with the shared private popup and plain fallback.

Rebalance open assignments as a batch. First satisfy eligibility and safety, then maximize changed members, then minimize load imbalance. Include fixed loads. Do not implement this by clearing affinities. Stage busy moves until a safe dispatch boundary, revalidate before applying and discard stale plans on close or incompatible reload. Report moved, pending and unchanged counts once through the originating operation. Never alter closed sessions or direct provider selections.

One primary or exceptional binding is one move. Include fixed bindings in the distinct-session load of each member. Among maximum-change plans minimize the sum of squared member loads. The outer administrative owner asks Runtime to apply the resulting plan; a delayed application emits no second operation message.

## What it MUST NOT do

- `BAL-EXC-01`: No sibling implementation imports, direct transport, credentials, independent session writer or global process singleton.
- `BAL-EXC-02`: Do not rewrite logical session models, role settings, tool identity, native envelopes or token accounting. Do not count virtual groups again as upstream quota sources.

## Dependencies and configuration

Use workspace Core and shared contracts only for domain integration. Own validation, descriptions, completion metadata and apply timing for `BAL-API-01`. No extra configuration source. Compose in chatbot and daemon, not minimal.

## Acceptance / Verification

- `BAL-ACC-01`: Exercise add, remove, cross-owner ID exchange, rejected conflicts, empty membership, exclusion, alias precedence, collisions and catalog invalidation.
- `BAL-ACC-02`: Concurrent starts distribute evenly across equal members; children reuse the session, model exceptions preserve primary affinity, close releases load and restore revalidates preferences.
- `BAL-ACC-03`: Exercise default 429, optional failures, scoped quota thresholds, stale data, cooldown expiry, exhaustion, cancellation, progress and pinned continuation barriers.
- `BAL-ACC-04`: A feasible redistribution moves every session; constrained groups retain only necessary assignments. Verify pending moves, concurrent reload and equivalent command/RPC outcomes.
- `BAL-ACC-05`: Rotate credentials without replacing the handle; neither old quota nor cooldown may exclude the new account. Test disabled member activation, concurrent close and stale plan rejection.

## Decisions

| ID | Choice | Rejected alternatives | Rationale |
|---|---|---|---|
| `BAL-DEC-01` | Resolve before native request construction | Forward an already built request | Preserves physical cache and continuation identity. |
| `BAL-DEC-02` | Dynamically replace owner sets | Reserve group names at startup | Allows group creation and deletion without restarting. |
