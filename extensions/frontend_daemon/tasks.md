# Daemon Frontend Tasks (`rcode-frontend-daemon`)

- [ ] Crate scaffolding at `extensions/frontend_daemon/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`DMN-API-01`, `DMN-EXC-01..04`)
- [ ] `DaemonConfig`, `DaemonTransport` (default `TcpLoopback { port: 7878 }`, supporting ephemeral `port: 0` + `bound_endpoint()`), `ScheduledTrigger`, and `HOOK_CONFIG_VALIDATE` / hot-reload support (`DMN-API-02`)
- [ ] Bounded-frame NDJSON/JSON-RPC codec enforcing `max_frame_bytes` (`DMN-API-03`, `DMN-EXC-03`, `DMN-ACC-02`)
- [ ] Multi-client concurrent transport listeners (`StdioNdjson` over injectable `AsyncBufRead`/`AsyncWrite`, `TcpLoopback` pre-bound in `init`, Unix `UnixSocket`) with per-session event isolation (`DMN-API-01`, `DMN-ACC-01`, `DMN-ACC-04`, `CTR-INV-07`)
- [ ] Hot-reloadable periodic `ScheduledTrigger` runner (`DMN-API-02`, `DMN-ACC-03`)
- [ ] Unit and loopback integration tests covering `DMN-ACC-01..04`
