# Observability Tasks (`rcode-observability`)

- [x] Crate scaffolding at `extensions/observability/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`OBS-API-01`, `OBS-EXC-01..04`)
- [x] `ObservabilityConfig`, `EnvFilter` validation in `HOOK_CONFIG_VALIDATE`, and live `tracing_subscriber::reload::Handle` update on `TOPIC_CONFIG_RELOADED` (`OBS-API-02`, `OBS-ACC-02`)
- [x] `stderr` / `log_file` subscriber setup with `try_init()` safety (`OBS-EXC-02`, `OBS-ACC-03`, `OBS-ACC-04`)
- [x] Non-blocking `EventBus::subscribe_observer` collector implementing and registering `dyn rcode_protocol::MetricsReader` (global and per-session `AgentMetrics`: turns, tokens, tool latency/failures, subagents, config reloads) (`OBS-API-03`, `OBS-ACC-01`)
- [x] Unit tests covering `OBS-ACC-01..04`
- [x] `Participant` checkpoint participation with observer-drain fencing before capture, full stateful metrics capture/wholesale restore (global/per-session `AgentMetrics`, all latency buckets, agent tree, `TurnUsage` reconciliation) without event replay, and fail-closed payload validation (`OBS-API-05`, `OBS-ACC-09`)
