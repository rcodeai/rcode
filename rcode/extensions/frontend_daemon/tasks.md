# Daemon Frontend Tasks (`rcode-frontend-daemon`)

- [x] Crate scaffolding at `extensions/frontend_daemon/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`DMN-API-01`, `DMN-EXC-01..04`)
- [x] `DaemonConfig`, `DaemonTransport` (default `TcpLoopback { port: 7878 }`, supporting ephemeral `port: 0` + `bound_endpoint()`), per-connection token-bucket fields (`max_requests_per_second`, `max_request_burst`), `ScheduledTrigger`, and `HOOK_CONFIG_VALIDATE` / hot-reload support (`DMN-API-02`)
- [x] Bounded-frame NDJSON/JSON-RPC codec enforcing `max_frame_bytes` (`DMN-API-03`, `DMN-EXC-03`, `DMN-ACC-02`)
- [x] Multi-client concurrent transport listeners (`StdioNdjson` over injectable `AsyncBufRead`/`AsyncWrite`, `TcpLoopback` pre-bound in `init`, Unix `UnixSocket`) with per-session event isolation (`DMN-API-01`, `DMN-ACC-01`, `DMN-ACC-04`, `CTR-INV-07`)
- [x] Per-connection token-bucket admission control (error `-32029`, notification dropping) and non-blocking `session.created` / `session.closed` JSON-RPC notification forwarding (`DMN-API-03`, `DMN-ACC-05`, `DMN-ACC-06`)
- [x] Hot-reloadable periodic `ScheduledTrigger` runner (`DMN-API-02`, `DMN-ACC-03`)
- [x] Unit and loopback integration tests covering `DMN-ACC-01..06`
- [x] Commit-linearized rate accounting, receipt-attributed creator notification, and normalized `frontend_daemon.transport` restart-marker integration (`DMN-API-03`, `DMN-API-04`, `DMN-ACC-05..08`, `DMN-ACC-10`); focused `cargo test -p rcode-frontend-daemon --lib` passed 30/30
- [x] `max_connections` grandfathering after a lower-limit reload and refusal of new connections until the active count drops below the limit (`DMN-ACC-09`); verified by `cargo test -p rcode-frontend-daemon --lib tests::max_connections_shrink_grandfathers_existing_connections_and_recovers` (1/1)
- [x] `DMN-API-05` ingress/producer drain: `StopIngress` seals admission on an established connection (a post-seal request is never read or answered) while the admitted gated `turn.submit` completes normally and its response is flushed during `DrainProducers` without cancellation
- [x] `DMN-API-05` scheduler fencing: `StopIngress` stops scheduled triggers, and a post-seal `schedules` reload cannot reopen admission
- [x] End-to-end wire/root cross-composition against the composed daemon preset's real runtime/store services: RPC methods, subscription delivery, and root-cancellation drain (`DMN-API-01`, `DMN-API-03`, `DMN-ACC-01`, `DMN-ACC-04`; verified by `presets/daemon/tests/composition.rs`)
- [x] Checkpoint participation: confirm transient connection/RPC state and declare `Stateless` (`EXT-INV-07`, `CORE-API-09`, `DMN-API-01..04`; `frontend_daemon/spec.md` `DMN-API-05` approved and `quiesce` + `Stateless` implemented)
- [x] Registry-only Protocol command integration with command-scoped completion inputs and per-connection one-shot confirmations: issue a fresh daemon `preview_id` only for a confirmable raw preview, require it for the matching canonical confirmation on the same connection after successful full response flush, and reject transfer, replay, and non-confirmation use (`DMN-ACC-14`, `PROTO-API-08`)
