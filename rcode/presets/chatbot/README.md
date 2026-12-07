# Chatbot preset (`rcode-chatbot`)

`presets/chatbot/` is a standalone binary crate that composes the interactive CLI agent runtime. Build-time discovery registers `rcode-agent-runtime`, `rcode-session-store`, `rcode-llm-providers`, `rcode-tool-runtime`, `rcode-config-loader`, `rcode-frontend-cli`, and `rcode-observability`; the preset explicitly registers the shared checkpoint support extension.

The plain line-oriented CLI is enabled by default. TUI support is opt-in with `--features tui`, which forwards the feature to `rcode-frontend-cli`.

## Configuration and checkpoints

Before initialization, the preset registers one `PresetDefaults` service containing only `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true`. It omits `data_dir`, allowing user TOML and `RCODE__*` environment overrides to take precedence.

`CheckpointSupport` is registered once with the `chatbot` namespace. Its file backend uses `checkpoint.directory` when configured, or defaults to `~/.rcode/local/checkpoints/chatbot` with retention of three generations. The root declares `CheckpointParticipation::Stateless`; engine startup restores the newest complete generation before the CLI admits input. A missing checkpoint backend is a startup error (`CoreError::ServiceMissing`).

Checkpoint preparation has a 30,000 ms timeout, separate from the 5,000 ms ordinary run-task drain timeout. Graceful `/exit`, EOF, `SIGTERM`, or an unhandled `SIGINT` completes checkpoint preparation and commit before ordinary shutdown.

## Build

From this directory, build the default binary with:

```sh
cargo build --release
```

To build with the full-screen TUI feature, add `--features tui`.
