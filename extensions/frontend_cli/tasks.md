# CLI / TUI Frontend Tasks (`rcode-frontend-cli`)

- [x] Crate scaffolding at `extensions/frontend_cli/Cargo.toml` (with `[package.metadata.rcode]` and opt-in `tui` feature, `default = []`) (`CLI-API-01`, `CLI-EXC-03`)
- [x] `CliConfig` (plus `#[cfg(feature = "tui")] TuiKeybindings`), `HOOK_CONFIG_VALIDATE`, and hot-reload support (`CLI-API-02`, `CLI-ACC-03`)
- [x] Multi-session state tracker (`focused_session_id`, `/new`, `/sessions`, `/switch`, `/close`, `/reload`, `/config`, `/help`, `/exit`) (`CLI-API-03`, `CLI-ACC-01`)
- [x] Scoped event renderer for `llm.response.chunk`, tool events, subagent tree events, and `frontend.on_output_display` hook (`CLI-API-03`, `CLI-ACC-02`)
- [x] Cooperative two-tier `Ctrl+C` via `rcode_core::HOOK_SIGNAL_INTERRUPT` (`ShortCircuit` cancels active turn vs. `Continue` falls through to preset shutdown) and history persistence on shutdown (`CLI-API-01`, `CLI-EXC-04`, `CORE-API-08`)
- [x] Optional `tui` feature implementation (`CLI-ACC-04`)
- [x] Unit tests over injectable in-memory `AsyncBufRead`/`AsyncWrite` streams covering `CLI-ACC-01..04` (`CTR-INV-07`)
