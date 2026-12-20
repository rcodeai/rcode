# Chatbot preset (`rcode-chatbot`)

`presets/chatbot/` is a standalone binary crate that composes the interactive CLI agent runtime. Build-time discovery registers `rcode-agent-runtime`, `rcode-session-store`, `rcode-vault`, `rcode-llm-providers`, `rcode-tool-runtime`, `rcode-config-loader`, `rcode-config-command`, `rcode-frontend-cli`, `rcode-observability`, and `rcode-checkpoint-support`.

The plain line-oriented CLI is enabled by default. TUI support is opt-in with `--features tui`, which forwards the feature to `rcode-frontend-cli`.

## Local encrypted vault

The preset discovers `rcode-vault` and replaces its zero-argument factory instance before engine initialization with `VaultExtension::new(home)`, using the process home (`HOME` on Unix, `USERPROFILE` on Windows). Startup registers the typed service and captures the optional `[vault]` configuration without opening storage, creating keys, or prompting the credential store. Storage is created or opened only on the first vault operation; no consumer means no database bootstrap, and provider reload does not reinitialize the vault. Existing provider `api_key` configuration is not imported or migrated.

`[vault]` is optional; unknown fields and invalid types are rejected, and all fields require restart. Paths accept only absolute paths or injected-home `~/` paths, are validated lexically before use, and must not be identical.

| Field | Type | Omitted |
| --- | --- | --- |
| `system_storage` | Boolean | Automatic; `true` requires system custody, `false` selects file custody without a system probe |
| `store_path` | File path | `~/.rcode/local/vault.db` |
| `key_path` | File path | `~/.rcode/local/vault.key` |

A path change selects a location; it never moves, searches for, or deletes files. Existing databases and records remain readable.

In automatic custody (omitted `system_storage`), first initialization prefers the noninteractive OS credential service and permits the private key file only when the OS credential backend is confirmed unavailable; locked, denied, cancelled, timed-out, or failed access does not trigger fallback. Automatic custody pins existing custody even when system availability later changes. On the first use of file custody per vault per process, including reopen, automatic mode emits the best-effort `vault.key_file_fallback` operation message and a value-free diagnostic warning. Explicit file custody (`false`) is silent, emitting no fallback diagnostic or notification. Copying both `vault.db` and `vault.key` defeats the file-custody protection.

Only an explicit `system_storage` value that conflicts with existing custody at first use starts a custody migration; a process already activated in an explicit mode rejects a conflicting change instead of repeatedly migrating. Migration generates a fresh master key, salt, and destination locator, re-encrypts every record in one durable database commit, verifies destination custody, and then deletes only the matching old OS credential or verified private key file, including directory synchronization. Old data stays authoritative until the commit; an uncertain commit deletes neither key, and interrupted migration is recovered and reconciled before normal access without losing committed data, silently reversing direction, or deleting unrelated or replacement key material. After each completed migration the vault emits a best-effort `operation.message` with kind `vault.key_migrated` (same startup queue, internal source, `partial` status, no operation ID, and value-free diagnostic) stating the migration direction and backup implications, including that older backups are not deleted, an earlier database backup may remain readable with a backup or copy of the previous key, and a file-custody backup containing both `vault.db` and `vault.key` defeats protection. It never reports success while cleanup is unresolved.

The encrypted database protects a database copy that is separated from its key. It does not hide record counts, approximate sizes, or update patterns, and does not provide rollback detection, whole-record deletion detection, or secure deletion. It does not protect against a compromised process or local account.

## Configuration and checkpoints

Before initialization, the preset registers one `PresetDefaults` service containing only `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true`. It omits `data_dir`, allowing user TOML and `RCODE__*` environment overrides to take precedence.

`rcode-checkpoint-support` is auto-discovered. Before engine initialization, the preset provides `CheckpointNamespace::new("chatbot")`; the extension activates its file backend with that namespace. It uses `checkpoint.directory` when configured, or defaults to `~/.rcode/local/checkpoints/chatbot` with retention of three generations. The root declares `CheckpointParticipation::Stateless`; startup restores the newest complete generation before the CLI admits input. A missing checkpoint backend is a startup error (`CoreError::ServiceMissing`).

Checkpoint preparation has a 30,000 ms timeout, separate from the 5,000 ms ordinary run-task drain timeout. Graceful `/exit`, EOF, `SIGTERM`, or an unhandled `SIGINT` completes checkpoint preparation and commit before ordinary shutdown.

Restoring a checkpoint never automatically retries interrupted turns or resumes children. In both CLI modes, `/retry` explicitly retries the latest eligible interrupted request of the focused live session when it is live and idle, without adding a new user message or creating, attaching, or queueing work. Child conversations continue only through the model's `resume_subagent` tool under its original launch-kind switch. See the [lifecycle guide](../../../docs/guide/lifecycle.md), [chatbot preset guide](../../../docs/presets/chatbot.md), and [tool runtime documentation](../../../docs/configuration/tool-runtime.md#resuming-a-child).

## Interactive Configuration

The chatbot's interactive CLI accepts these commands in both Plain and optional TUI mode:

```text
/config
/config show [path]
/config status
/config set <path> <raw TOML>
/config unset <path>
/config save [confirm]
```

`/config` is shorthand for `/config show`. For example, where the selected composition accepts the setting:

```text
/config show llm_providers.providers.openai.kind
/config set llm_providers.providers.openai.kind "openai"
/config unset llm_providers.providers.openai.kind
```

Each path is one shell-like argument. The loader parses it as one complete TOML dotted-key expression; quote keys containing dots or spaces using TOML key syntax, and preserve those quotes inside the argument. For example, the outer single quotes keep the inner TOML quotes in this path:

```text
/config show 'providers."a.b"'
```

That path has two segments, `providers` and `a.b`. A shown value is returned only when an owner has explicitly approved that exact path for safe presentation; `/config show` is not a raw configuration dump. `/config status` reports value-free source, pending-restart, and save-state information.

For `set`, everything after the path is one raw TOML value expression, passed through unchanged. String literals need TOML quotes, as in the example above; numbers, arrays, and inline tables can also be supplied. The loader parses the expression and rejects newly supplied executable `!command` values. Accepted edits form a process-wide temporary overlay above environment values. It survives reloads until explicitly unset or the process exits. `unset` removes only the selected overlay entry and reveals the current lower-priority source; it does not delete a TOML key.

`/config save` writes the complete accepted overlay batch to the active selected TOML file only. It does not create a missing file, choose a fallback destination, or reload the running configuration. A warning-free plan saves immediately. If the plan needs confirmation, the first command shows a fixed, value-free warning and retains that exact plan; `/config save confirm` consumes the one-shot confirmation for that plan without replanning. Warnings can cover a value masked by a higher-priority source, possible loss of comments/formatting inside a replaced value, target-file metadata changes, a sensitive or credential value that would be written as plaintext, or a value whose setting is unknown. The preview does not reveal values or paths. Confirmation authorizes persistence of the explicitly entered raw values only. A masked saved entry remains in the live overlay and is counted as saved-but-masked in status.

Save conflicts if the active file's bytes have changed since the loader accepted them, even after confirmation. The save uses optimistic checks rather than cross-process compare-and-swap: another writer can still change the file after the final check and before atomic replacement. Saving does not change the effective configuration; use normal reload behavior to apply file edits.

When available, reload notices may include a generic, value-free hint only when status proves an applicable preset-initial override, environment override, or temporary overlay is active. The hint includes no source name, path, or value; no hint is shown when there is no override or provenance is unavailable or unknown.

With `rcode-config-command` present but no configuration loader, `/config show` can display only built-in defaults explicitly attested by their owners. Status, editing, and saving are unavailable; there is no raw-snapshot fallback. If a custom composition omits `rcode-config-command`, `/config` is absent rather than synthesized by the CLI or daemon. The standard chatbot and daemon include both the command extension and Loader; `/config` is their shared command, not a CLI-only facility.

The CLI keeps submitted `/config` input—including malformed or ambiguous command prefixes—out of its own echo, history, logs, generic output hooks, and events. This boundary does not hide the live draft while it is being typed and does not protect terminal-emulator, shell, or operating-system input/history.

## Operation message IDs

The TUI's `[frontend.cli].hidden_notifications` setting filters only displayed operation messages: entries are case-sensitive exact IDs or a single terminal `*` prefix, and filtering does not affect Plain output or delivery. The stable `operation.message.kind` IDs (`PROTO-API-12`) are:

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
vault.key_migrated
config.extension.conflict
```

## Build

From the repository root, build a local composition variant (includes local `user_extensions/*`):

```sh
cargo rcode-preset build chatbot
cargo rcode-preset build chatbot --features tui
```

Direct stock builds without local composition remain available:

```sh
cargo build --release --manifest-path rcode/presets/chatbot/Cargo.toml
cargo build --release --manifest-path rcode/presets/chatbot/Cargo.toml --features tui
```

`cargo rcode-preset build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`). Explicit Cargo `--release`, `-r`, or `--profile` selections are honored (do not combine `--dev` with another profile), and arguments after `--` are never profile selectors. Direct stock commands do not inject a profile.
