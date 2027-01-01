# LLM balancer

- [x] Register the extension, owner, validated hot configuration and model projection (`BAL-API-01..02`, `BAL-ACC-01`).
- [x] Implement concurrent session affinity, preference persistence and lifecycle reconciliation (`BAL-API-03`, `BAL-ACC-02`).
- [x] Implement typed failover, cooldown and quota rules with physical-route admission (`BAL-API-04`, `BAL-ACC-03`).
- [x] Provide shared administration, constrained redistribution, RPC and popup output (`BAL-API-05`, `BAL-ACC-04`).
- [x] Add default `cache_aware` strategy configuration, hot reload, validation and static `InputSyntax` enum while preserving explicit `least_sessions` (`BAL-API-01`, `BAL-ACC-01`).
- [x] Implement per-agent segment stickiness, account-bucket lexicographic ranking, `retain_load` guard accounting, segment-aware `settle`/release and `native_pinned` handling (`BAL-API-03`, `BAL-ACC-02`, `BAL-ACC-05`).
- [x] Preserve group-member failover before ordered model fallback including virtual-group preset targets and segment-safe rebuild boundaries (`BAL-API-04`, `BAL-ACC-03`, `BAL-ACC-07`).
- [x] Extend balance snapshots, batch segment rebalance staging and offline acceptance coverage without changing public DTO shapes (`BAL-API-05`, `BAL-ACC-04`).
