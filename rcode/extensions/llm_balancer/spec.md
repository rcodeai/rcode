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
| `context_window` | optional positive `u64` or `CountResolver` string | User-supplied context window in tokens for every model exposed by this group (positive integer or base-1000 decimal `k|m|g|t` string) |
| `failover.http_status` | array of HTTP error codes, default `[429]` | Fail over on these upstream responses |
| `failover.network_error`, `failover.timeout` | boolean, default `false` | Independent typed failure triggers |
| `failover.cooldown_secs` | nonnegative integer, default `60` | Minimum exclusion interval after a matching failure |
| `failover.respect_retry_after` | boolean, default `true` | Honor a longer valid upstream retry delay |
| `failover.usage` | array of rules, default empty | Proactive quota exclusions per `BAL-API-04` |

All fields take effect on the next unpinned resolution, except strategy changes affect new allocations only. Reconcile membership when enabled providers change, including changes from user extensions. Retain valid bindings. An empty resolved set is unavailable, not a reason to route outside the group. Removing a group prevents new admissions; already admitted calls may finish.

`llm_balancer.providers` registers one safe presentation declaration (`CQC-API-02`) with a static recursive `InputSyntax` (`with_syntax`). Its root is a `Map` requiring nonempty exact group IDs (`MapKeySyntax { non_empty: true, rule: "nonempty group ID without control characters or wildcard characters; existing ID validation" }`) and opting into configured map-key completion with `MapKeyCompletion::ConfiguredIds`. The `Map` value is an `Object` (`unknown_fields: Reject`) whose fields are: required nonempty `members` `Array` of `String` patterns (`min_items: 1`, rule text for control-free patterns of enabled physical provider IDs); optional `exclude` `String` `Array` (default empty, same pattern rule); optional `strategy` `Enum` (`least_sessions`); optional `models` `Map` with `MapKeyCompletion::None`, nonempty user-supplied alias keys, and a `Map` value with `MapKeyCompletion::None` keyed by member patterns to nonempty physical model-name `String` values, with static rule text for nonempty aliases and model names (alias keys are never completed from configured IDs); optional `failover` `Object` (`unknown_fields: Reject`) with optional `http_status` `Array` of `Integer` HTTP error codes (`min = 400`, `max = 599`, default `[429]`), `network_error` `Bool`, `timeout` `Bool`, `cooldown_secs` `Integer` (`min = 0`, default 60), `respect_retry_after` `Bool` (default true), and `usage` `Array` (default empty) of rule objects (`unknown_fields: Reject`) each requiring `limit` `String` and exactly one of `remaining_ratio_below` `Float` (`min = 0.0`, `max = 1.0`, `finite = true`) or `remaining_below` `Float` (`min = 0.0`, `finite = true`), with static rule text enforcing that exclusive-one-of constraint. Static `rule` text carries the owner pattern, alias, ID, and validation constraints; `models` aliases and other user-supplied keys remain valid without completion evidence. Configured group-ID suggestions for `llm_balancer.providers` map keys come only from released exact effective presentation (`ConfigEditor::inspect` with `Disclosure::Known` rows, read through `SafeDisplayValue::table_entries()`) when relevant; no raw snapshot or private configuration is read, configured IDs are never part of the definition, and user-supplied group IDs remain valid without completion evidence.
The static group object also exposes optional `context_window` as `OneOf` positive `Integer` (`min = 1`) or strict base-1000 decimal `CountResolver` string (`k|m|g|t`, case-insensitive, resolving to a positive integer, `CTR-API-05`); safe presentation includes its resolved positive value. Validate it on both candidates and apply it to subsequent catalog generations on committed reload.

### `BAL-API-02` Matching, aliases and catalog

Match the complete case-sensitive ID. `*` consumes zero or more characters and `?` one character. Other characters are literal. Deduplicate by provider ID. Never include virtual providers, including the group itself. Reject explicit virtual members. Reject invalid patterns, IDs, model names or empty aliases.

For a declared alias, only matching mapped members qualify. An exact ID wins, then the most literal characters, then the fewest wildcards. Reject conflicting equal-ranked winners for any candidate member before publication. Unmapped model names pass through unchanged; preserve the thinking level. Never infer an alias from a catalog display name.

Project aliases and discoverable pass-through names into the existing catalog. Aliases shadow same-named physical listings. Advertise only capabilities common to every eligible target when known. Recompute on membership, mapping or catalog changes, suppress stale generations and avoid recursive discovery. The catalog is not an inference allowlist.
For each alias or pass-through model, a configured group `context_window` overrides derived catalog limits. Otherwise advertise the minimum `context_window` of all eligible mapped physical targets only when every target has a known positive value; if any target is unknown, or no target is eligible, the group value is unknown. This is metadata, not a dispatch allowlist; routing and per-physical metadata remain unchanged.
For a group-routed attempt, the effective window used for context observation and budgeting is this logical model's window, including its explicit override; never replace it with the selected member's window. The observation still identifies the selected physical provider and model. Direct physical selections use their physical catalog window. Resolve the logical window for each routed attempt from its admitted catalog generation; unknown stays unknown.
The router captures this effective window on `RouteSelection`, including the explicit override for a routable pass-through model absent from the presentation catalog. Without an override it uses the all-eligible-members minimum only when every mapped physical window is known; otherwise it returns unknown. The catalog remains presentation data, not a routing allowlist.

Run group validation against all static declarations, including disabled and unavailable IDs, and committed dynamic-owner IDs through `PROTO-API-05`. Resolve aliases at dispatch, never by mutating a catalog entry.

### `BAL-API-03` Affinity and lifecycle

Bind by session and group, shared across main and child conversations. Direct physical targets bypass the group. Prefer the existing eligible binding. If only a model mapping prevents reuse, bind that model separately without overwriting the primary binding. Count distinct open sessions per member in this group, not calls or agents. Choose a least-loaded eligible member, breaking ties randomly. Concurrent first selections must reserve atomically. A stale attempt must not overwrite a newer assignment.

Persist nonsecret routing preferences through `SessionLease` session-namespace data when a store is present. Otherwise retain them in memory only. Closing releases live load; reopening revalidates persisted preferences against current membership before using them. Never restore eligibility, cooldowns or live counts from saved preferences. Persist durable preferences as session data through `SessionLease`/`SessionStore`, not a second balancer-owned copy or a DataStore global namespace. Quiesce routing mutations and drain admitted administrative operations before shutdown.

Runtime owns authoritative preferences, lease writes and safe cutover. The balancer retains only the live allocation index, reservations and pending plans; it owns no global snapshot or durable cross-process state, and durable preferences live in session data through `SessionLease`/`SessionStore`. Register as `llm_balancer` ordered softly after `llm_providers`, before Runtime and frontends. Stop external ingress at `StopIngress`, let outer owners join admitted actions during `DrainProducers`, then seal internal calls and drain at `DrainObservers`. Never call Runtime from a drain callback.

### `BAL-API-04` Failure and quota policy

Each usage rule requires `limit` (pattern over stable limit IDs) and exactly one of `remaining_ratio_below` (finite value in `[0,1]`) or `remaining_below` (finite nonnegative amount in the limit's unit). Exclude on any strict match against fresh applicable account, project, organization, model or other provider-scoped data. Missing, expired, unsupported and failed observations never imply exhaustion. A model-specific exclusion must not penalize unrelated models.

A matching typed failure before progress excludes the failed member for the configured cooldown and selects another eligible, untried member. Apply `Retry-After` per configuration. Do not suspend the request waiting for cooldowns. Hand exhaustion to the existing ordered fallback path with a useful cause. Failover must not multiply transport and runtime retries for the same matching failure. Nonmatching errors keep their ordinary retry policy. Cancellation is never a failover signal.
An explicitly classified context overflow is returned to Runtime for the bounded recovery path before any group failover or cooldown, even if its HTTP status matches a failover rule. If recovery is unavailable or fails, apply the ordinary terminal handling specified by `PROTO-API-05`; never classify by message text.

Cooldown applies to the offending physical activation and account identity in this group, limited to the affected model when known. Discard stale identity evidence per `PROTO-API-05`.

Resolve the physical target after request hooks and before constructing native history and prompt cache identity (`AGT-API-04`). Never move an admitted stream, retry after visible output, rerun tools, or redirect an active native continuation. Keep the physical provider, model, account scope and capability pinned through the active suffix. Abort on loss of required availability. A later safe dispatch rebuilds from authoritative history; no foreign native state crosses routes.

### `BAL-API-05` Administration

Register `/balance` and `/balance show [<provider>]` as shared queries and `/balance rebalance [<provider>]` as a shared action. Omission selects all groups. For `/balance` command arguments, provide described completions from local group snapshots only; this command-completion source is independent of the `/config` configured-ID map-key completion in `BAL-API-01`. Return structured group/member health, cooldown, known quota, live load and optional focused binding through the shared service. Render queries with the shared private popup and plain fallback.

Rebalance open assignments as a batch. First satisfy eligibility and safety, then maximize changed members, then minimize load imbalance. Include fixed loads. Do not implement this by clearing affinities. Stage busy moves until a safe dispatch boundary, revalidate before applying and discard stale plans on close or incompatible reload. Report moved, pending and unchanged counts once through the originating operation. Never alter closed sessions or direct provider selections.

One primary or exceptional binding is one move. Include fixed bindings in the distinct-session load of each member. Among maximum-change plans minimize the sum of squared member loads. The outer administrative owner asks Runtime to apply the resulting plan; a delayed application emits no second operation message.

## What it MUST NOT do

- `BAL-EXC-01`: No sibling implementation imports, direct transport, credentials, independent session writer or global process singleton.
- `BAL-EXC-02`: Do not rewrite logical session models, role settings, tool identity, native envelopes or token accounting. Do not count virtual groups again as upstream quota sources.

## Dependencies and configuration

Use workspace Core and shared contracts only for domain integration. Own validation, static descriptions and recursive input definitions, completion metadata and apply timing for `BAL-API-01`. No extra configuration source. Compose in chatbot and daemon, not minimal.

## Acceptance / Verification

- `BAL-ACC-01`: Exercise add, remove, cross-owner ID exchange, rejected conflicts, empty membership, exclusion, alias precedence, collisions and catalog invalidation. Verify the recursive static `InputSyntax` definition and constraints and `MapKeyCompletion::ConfiguredIds` on `llm_balancer.providers`, with IDs sourced only from released effective `Disclosure::Known` table entries; `models` alias keys remain non-completed and user-supplied keys work without completion evidence.
- `BAL-ACC-02`: Concurrent starts distribute evenly across equal members; children reuse the session, model exceptions preserve primary affinity, close releases load and reopening revalidates persisted preferences.
- `BAL-ACC-03`: Exercise default 429, optional failures, scoped quota thresholds, stale data, cooldown expiry, exhaustion, cancellation, progress and pinned continuation barriers.
- `BAL-ACC-04`: A feasible redistribution moves every session; constrained groups retain only necessary assignments. Verify pending moves, concurrent reload and equivalent command/RPC outcomes.
- `BAL-ACC-05`: Rotate credentials without replacing the handle; neither old quota nor cooldown may exclude the new account. Test disabled member activation, concurrent close and stale plan rejection.
- `BAL-ACC-06`: Verify group override validation, presentation, reload and removal; for aliases and pass-through models verify all-known minimum, an unknown member, changed eligibility and physical metadata overrides without stale catalog results.
- `BAL-ACC-07`: Verify routed attempts use the logical override or all-known minimum while retaining the physical identity, including unknown windows and direct routes. A classified context overflow does not cool down or immediately fail over its member.

## Decisions

| ID | Choice | Rejected alternatives | Rationale |
|---|---|---|---|
| `BAL-DEC-01` | Resolve before native request construction | Forward an already built request | Preserves physical cache and continuation identity. |
| `BAL-DEC-02` | Dynamically replace owner sets | Reserve group names at startup | Allows group creation and deletion without restarting. |
