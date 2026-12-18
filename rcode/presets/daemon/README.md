# rcode-daemon

`rcode-daemon` is a standalone, headless multi-session agent service. Its build script auto-discovers the configured extensions: `agent_runtime`, `session_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_daemon`, and `observability`. It has no CLI or TUI dependency.

`/config` is the same shared caller-bound command used by the chatbot, exposed through `command.list`, `command.complete`, and `command.execute` on every accepted daemon stream, whether configured or injected; it is not a separate configuration-editor RPC. The daemon does not authenticate peers or grant access by connection origin. Every accepted caller can edit the process-wide overlay and save the complete accepted batch, including other callers' changes, so expose configured endpoints and injected streams only to processes you trust. Save confirmation remains bound to the invoking connection and uses the existing `/config save confirm` flow after its preview response has been written. If a composition omits the loader, only owner-attested built-in defaults can be shown; status, editing, and saving are unavailable.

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

Before lifecycle initialization, the preset registers `PresetDefaults` with only `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true`. It leaves `data_dir` unset, so TOML and environment overrides remain authoritative. `CheckpointSupport` is explicitly registered with the `daemon` namespace. Its default checkpoint root is `~/.rcode/local/checkpoints/daemon`.

Checkpoint preparation has a 30,000 ms deadline, separate from the 5,000 ms ordinary run-task shutdown timeout. A missing checkpoint backend fails startup with `CoreError::ServiceMissing`; initialization restores the newest complete generation before the daemon admits requests.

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

From the repository root, run the standalone binary build in `rcode/presets/daemon/`:

```sh
cargo build --release
```
