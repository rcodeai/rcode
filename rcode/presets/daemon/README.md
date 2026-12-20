# rcode-daemon

`rcode-daemon` is a standalone, headless multi-session agent service. Its build script auto-discovers the configured extensions: `agent_runtime`, `session_store`, `vault`, `llm_providers`, `tool_runtime`, `config_loader`, `config_command`, `frontend_daemon`, `observability`, and `checkpoint_support`. It has no CLI or TUI dependency.

`/config` is registered by the separately discovered `rcode-config-command` extension and is the same shared caller-bound command used by the chatbot. It is exposed through `command.list`, `command.complete`, and `command.execute` on every accepted daemon stream, whether configured or injected; it is not a separate configuration-editor RPC. The daemon does not authenticate peers or grant access by connection origin. Every accepted caller can edit the process-wide overlay and save the complete accepted batch, including other callers' changes, so expose configured endpoints and injected streams only to processes you trust.

`/config status` privately lists canonical paths for pending restart-required settings, unsaved overlay entries, and saved-but-masked entries. A confirmable save preview lists all staged paths and its masked subset. Private diagnostics may identify a field path, source category, and actionable reason when known, but never expose configuration values, `!command` output, or raw underlying errors. These details are returned only to the invoking connection and are not broadcast in global notifications.

Save confirmation uses no client-supplied token. After a confirmable preview's full response has been flushed, the daemon sends the invoking connection a private reliable `command.confirmation_ready` notification with the preview request ID in `params.request_id`. Wait for that notification, then send the ordinary `/config save confirm` input via `command.execute` on the same stream. No event subscription is needed. With the command extension but no Loader, only owner-attested built-in defaults can be shown; status, editing, and saving are unavailable. A custom composition without the command extension has no `/config` command.

The daemon frontend defaults to `TcpLoopback { port: 7878 }`. Configure another transport in `~/.rcode/shared/config.toml` (or select a file explicitly with `RCODE_CONFIG`) when needed:

```toml
[frontend.daemon]
transport = { type = "stdio_ndjson" }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40
# Or: transport = { type = "unix_socket", path = "/tmp/rcode-daemon.sock" }
# Or: transport = { type = "tcp_loopback", port = 7878 }
```

With `StdioNdjson`, stdout is reserved exclusively for newline-delimited JSON-RPC frames. Keep application and tracing logs on stderr (the default) or configure `observability.log_file`; never write logs to stdout.

Before lifecycle initialization, the preset registers `PresetDefaults` with only `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true`. It leaves `data_dir` unset, so TOML and environment overrides remain authoritative. The preset auto-discovers `rcode-checkpoint-support` and supplies `CheckpointNamespace::new("daemon")` before initialization. Its default checkpoint root is `~/.rcode/local/checkpoints/daemon`.

Checkpoint preparation has a 30,000 ms deadline, separate from the 5,000 ms ordinary run-task shutdown timeout. A missing checkpoint backend fails startup with `CoreError::ServiceMissing`; initialization restores the newest complete generation before the daemon admits requests.

Restoring a checkpoint never automatically retries interrupted turns or resumes children. Clients trigger explicit retry with `turn.retry` for an idle live session whose latest request is a proven interrupted request; it appends no duplicate user input and rejects ineligible targets without dispatch. Child conversations continue only through the model's `resume_subagent` tool under its original launch-kind switch. See the [lifecycle guide](../../../docs/guide/lifecycle.md), [daemon preset guide](../../../docs/presets/daemon.md), and [agent runtime documentation](../../../docs/configuration/agent-runtime.md#recovery-and-explicit-retry).

## Local encrypted vault

The preset replaces the discovered zero-argument `rcode-vault` factory with `VaultExtension::new(home)` before engine initialization, using the process home (`HOME` on Unix, `USERPROFILE` on Windows). Startup registers the typed service without opening storage; the first vault operation uses one `redb` database at `~/.rcode/local/vault.db`. Existing provider `api_key` configuration is not imported or migrated.

Master-key custody prefers the noninteractive OS credential service. A private `~/.rcode/local/vault.key` is permitted only when the OS credential backend is confirmed unavailable; locked, denied, cancelled, timed-out, or failed access does not trigger fallback. File custody emits a best-effort `operation.message` with kind `vault.key_file_fallback` and a value-free diagnostic warning. Copying both `vault.db` and `vault.key` defeats the file-custody protection.

The encrypted database protects a database copy that is separated from its key. It does not hide record counts, approximate sizes, or update patterns, and does not provide rollback detection, whole-record deletion detection, or secure deletion. It does not protect against a compromised process or local account.

## Operation message IDs

Daemon clients receive the `operation.message` notification only after explicitly subscribing to the global event; there is no implicit enrollment or replay. Its required, case-sensitive `params.kind` is one of the Protocol `PROTO-API-12` IDs:

```text
session.create
session.close
session.delete
session.model.update
config.reload
config.set
config.unset
config.save
subagent.failed
subagent.cancelled
subagent.max_iterations
model.catalog.refresh
vault.key_file_fallback
```

From the repository root, build a local composition variant or the direct stock preset:

```sh
cargo rcode-preset build daemon
cargo build --release --manifest-path rcode/presets/daemon/Cargo.toml
```

`cargo rcode-preset build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`). Explicit Cargo `--release`, `-r`, or `--profile` selections are honored (do not combine `--dev` with another profile), and arguments after `--` are never profile selectors. Direct stock commands do not inject a profile.
