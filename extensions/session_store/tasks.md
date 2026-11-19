# Session Store Tasks (`rcode-session-store`)

- [ ] Crate scaffolding at `extensions/session_store/Cargo.toml` (with `[package.metadata.rcode]`) and `src/lib.rs` (`STR-API-01`, `STR-EXC-01..04`)
- [ ] `SessionStoreConfig` and `HOOK_CONFIG_VALIDATE` / `TOPIC_CONFIG_RELOADED` hot-reload handling (`STR-API-02`)
- [ ] Safe ID path sanitizer (`[A-Za-z0-9._-]`) rejecting traversal (`STR-API-03`, `STR-EXC-03`)
- [ ] In-memory `SessionStore` backend with per-context isolation and `fork_messages` (`STR-API-01`, `STR-API-03`)
- [ ] Pure-Rust JSONL `SessionStore` backend with per-`(SessionId, AgentId)` locking, lossless `SessionMeta` (`metadata`/`extra`) and `DialogMessage::extra` round-trip, and flush on shutdown (`STR-API-02`, `STR-API-03`)
- [ ] Unit and concurrency tests covering `STR-ACC-01..04`
