# LLM balancer

- [x] Register the extension, owner, validated hot configuration and model projection (`BAL-API-01..02`, `BAL-ACC-01`).
- [x] Implement concurrent session affinity, preference persistence and lifecycle reconciliation (`BAL-API-03`, `BAL-ACC-02`).
- [x] Implement typed failover, cooldown and quota rules with physical-route admission (`BAL-API-04`, `BAL-ACC-03`).
- [x] Provide shared administration, constrained redistribution, RPC and popup output (`BAL-API-05`, `BAL-ACC-04`).
- [x] Add default `cache_aware` strategy configuration, hot reload, validation and static `InputSyntax` enum while preserving explicit `least_sessions` (`BAL-API-01`, `BAL-ACC-01`).
- [x] Implement per-agent segment stickiness, account-bucket lexicographic ranking, `retain_load` guard accounting, segment-aware `settle`/release and `native_pinned` handling (`BAL-API-03`, `BAL-ACC-02`, `BAL-ACC-05`).
- [x] Preserve group-member failover before ordered model fallback including virtual-group preset targets and segment-safe rebuild boundaries (`BAL-API-04`, `BAL-ACC-03`, `BAL-ACC-07`).
- [x] Extend balance snapshots, batch segment rebalance staging and offline acceptance coverage without changing public DTO shapes (`BAL-API-05`, `BAL-ACC-04`).
- [x] Add optional `preference` group configuration, owner validation, defaults, static `InputSyntax` and warm no-restart hot reload while keeping absent `preference` unchanged (`BAL-API-01`, `BAL-ACC-01`).
- [x] Implement ordered `preference` comparison on new/reselected bindings under both strategies with per-member fresh `evidence` min ratio (unknown last), original strategy plus random tie fallback, and strict pin/intent/sticky/session-preference/shared-reservation precedence (`BAL-API-03`, `BAL-ACC-08`).
- [x] Implement the single concurrent foreground `query(scope, Some(member), true)` wave for missing ratio evidence on new selections outside the router `state` lock, with cancellation propagation, nonfatal failure as unknown, no spawned/background tasks or new dependencies, and full post-await eligibility/quota/cooldown/bucket/incarnation/generation/sticky revalidation before atomic reservation (`BAL-API-03`, `BAL-API-04`, `BAL-ACC-03`, `BAL-ACC-08`).
- [x] Document `preference` and its on-demand quota query behavior in `docs/configuration/llm-balancer.md` and add offline `BAL-ACC-08` coverage (`BAL-API-01`, `BAL-API-03`, `BAL-ACC-08`).
