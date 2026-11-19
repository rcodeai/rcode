# Observability Tasks (`rcode-observability`)

- [ ] Crate scaffolding at `extensions/observability/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`OBS-API-01`, `OBS-EXC-01..04`)
- [ ] `ObservabilityConfig`, `EnvFilter` validation in `HOOK_CONFIG_VALIDATE`, and live `tracing_subscriber::reload::Handle` update on `TOPIC_CONFIG_RELOADED` (`OBS-API-02`, `OBS-ACC-02`)
- [ ] `stderr` / `log_file` subscriber setup with `try_init()` safety (`OBS-EXC-02`, `OBS-ACC-03`, `OBS-ACC-04`)
- [ ] Non-blocking `EventBus::subscribe_observer` collector implementing and registering `dyn rcode_protocol::MetricsReader` (global and per-session `AgentMetrics`: turns, tokens, tool latency/failures, subagents, config reloads) (`OBS-API-03`, `OBS-ACC-01`)
- [ ] Unit tests covering `OBS-ACC-01..04`
