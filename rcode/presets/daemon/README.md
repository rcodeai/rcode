# rcode-daemon

`rcode-daemon` is a standalone, headless multi-session agent service. Its build script auto-discovers the configured extensions: `agent_runtime`, `session_store`, `data_store`, `vault`, `llm_providers`, `llm_balancer`, `tool_runtime`, `config_loader`, `config_command`, `provider_command`, `frontend_daemon`, and `observability`. It has no CLI or TUI dependency.

`/config` is registered by the separately discovered `rcode-config-command` extension and is the same shared caller-bound command used by the chatbot. It is exposed through `command.list`, `command.complete`, and `command.execute` on every accepted daemon stream, whether configured or injected; it is not a separate configuration-editor RPC.

The shared command includes `/config reload`; `/reload` is not an alias or command, while the direct `config.reload` JSON-RPC method remains unchanged.

The daemon does not authenticate peers or grant access by connection origin. Every accepted caller can edit the process-wide overlay and save the complete accepted batch, including other callers' changes, so expose configured endpoints and injected streams only to processes you trust.

The shared `/provider` command manages accounts from registered handlers through `command.list`, `command.complete`, and `command.execute` (`PCM-API-01`). The command itself does not add a handler. Authorization instructions may contain a URL and user code; expose endpoints and global notifications only to trusted clients. See the [daemon guide](../../../docs/presets/daemon.md#provider-accounts).

All configured providers, including custom and account-backed providers, support live declaration changes and hot reload; no provider configuration is restart-only and there are no pending provider reservations. External runtime owners publish their complete active provider handle set through `DynamicProviderOwner` (`PROTO-API-05`). Unrelated configuration reloads preserve unchanged provider instances, activation, and model-catalog identity. A publication is revision-fenced, rejects stale revisions and collisions with any static declaration (including disabled entries) or other dynamic owner without mutation, and first committed ownership wins. There is no legacy provider-list configuration: `openai_codex.active_providers` is retired and `[openai_codex]` accepts only `device_client_id`.

Daemon clients can call `provider.usage`, `balance.show`, and `balance.rebalance` directly; see the [daemon methods reference](../../../docs/presets/daemon.md#methods), [usage limits](../../../docs/configuration/llm-providers.md#usage-limits), and [LLM balancer](../../../docs/configuration/llm-balancer.md).

`Presentation` templates returned by `command.execute` or `frontend.presentation` may contain inline `{ts:<unix_ms>[|<pattern>[|<zone>]]}` directives for client-local formatting, while `content` provides the plain UTC (with `Z`) or fixed-offset fallback (`PROTO-API-09`).

`/config show [path]` filters verified registered keys by complete decoded path-segment prefix and accepts one optional trailing separator outside quotes for inspection only. Declared typed settings are public by default inside each owner's schema; an owner may explicitly hide a named field or an entire subtree.

Show output groups rows by TOML parent section with escaped keys and effective values on assignment lines, one blank line after each group heading and between protected TOML sections.

Tables and arrays of tables use unnumbered `<table>` and `<array of tables>` markers followed by nested Markdown blockquotes with full escaped TOML section paths. Each table-array element gets one `[[path]]` section, while scalar arrays stay inline.

Annotations carry `default`, `apply`, and `source`, adding `pending` (the accepted desired value for an admitted restart difference) and `origin` (the next lower supplying layer's value, omitting implicit built-in defaults and absent layers) only in private inspection when applicable.

Declared hidden fields/subtrees and unrecognized paths are grouped under `Protected settings`. Leaf names are shown as `key = <hidden>` under their TOML parent section and an opaque hidden subtree as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

Unrecognized keys are listed by name only from the admitted effective snapshot without values or descendants.

Withheld or absent values stay withheld or absent rather than being synthesized. Visibility is decided by the registering owner alone, never hardcoded by the shared configuration layer or a domain-specific rule.

For dynamic collections the owner instantiates its schema under independently authorized public identifiers and shows typed members only at the static owner key, without revealing excluded members or letting them affect public values.

An excluded provider credential supplied through `!command` does not hide the public `llm_providers.providers` map, while selected public inputs whose own evidence is command-tainted or unproven remain withheld.

Secrets, provider headers, opaque subtrees, and unproven rows are withheld. Prompt literals are public for private inspection even when personally sensitive, and inspection never executes `!command` or displays command text or results.

`/config status` is value-free and privately lists only authorized public names and visible counts for pending restart-required settings, unsaved overlay entries, and saved-but-masked entries.

Its notice is fixed and independent of hidden membership, with no hidden or dynamic expansion. Its source-participation hint is generic (`none`, `present`, or `unknown`) with no source name, path, environment variable name, or value.

A confirmable save preview lists all staged paths and its masked subset.

Private diagnostics may identify the affected field or rule, source category, and owner guidance, but never expose configuration values, `!command` output, or raw underlying errors. Validation failures preserve the owner's `ConfigDiagnostic` in both private text representations. These details are returned only to the invoking connection; a reload rejection reports the same diagnostic once to all subscribers through existing global and private feedback.

Save confirmation uses no client-supplied token. After a confirmable preview's full response has been flushed, the daemon sends the invoking connection a private reliable `command.confirmation_ready` notification with the preview request ID in `params.request_id`.

Wait for that notification, then send the ordinary `/config save confirm` input via `command.execute` on the same stream. No event subscription is needed. For a project save preview (`/config save --target project-shared` or `project-local`), repeat the identical `--target` and the same `session_id` in `command.execute` params: a wrong/omitted `--target` or changed/absent `session_id` returns a private mismatch reply while keeping the connection's original preview generation and token armed (no second `command.confirmation_ready`). Plain `save confirm` (no `--target`) confirms only a global preview, and global `/config save` persists only Global `Temp`.

With the command extension but no Loader, only owner-attested built-in defaults can be shown; status, editing, saving, and reload are unavailable. A custom composition without the command extension has no `/config` command.

`command.complete` for `/config` returns only verified static path metadata and owner-approved `set` syntax hints:

- booleans (`true`/`false`)
- paired quotes whose cursor is placed inside
- explicitly allowed quoted enum choices
- paired brackets with matching array element suggestions

A candidate may include a relative UTF-8 `cursor_offset` into `insert_text` for cursor placement inside the insertion with no trailing space, preserving surrounding quotes, spaces, suffix text, and quoted commas.

It never returns actual configured values, dynamic state, inferred schemas, or dynamically enumerated collection members (provider IDs, role names, or schedule entries).

`/config status` output stays value-free. Global `config.extension.conflict` and `config.extension.restart_rejected` Loader warnings require an explicit global `events.subscribe` before publication and are not replayed to later connections (see [operation-message notifications](/configuration/frontend#operation-message-notifications)).

The daemon frontend defaults to loopback TCP port `7878`. Every `[frontend.daemon]` field is optional, and omitted fields use built-in defaults. Configure another transport in `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root; or select a file explicitly with `RCODE_CONFIG`) when needed:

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

Same-type TCP port or Unix socket path changes are hot and preserve existing connections; a Unix path may start with `~` or `~/`, expanded against the process home. Only changing the connection type requires a restart. A failed live bind keeps the current endpoint serving existing and new clients and retries asynchronously, exposing the committed target, bound endpoint, and error.

Before lifecycle initialization, the preset resolves one immutable `DataRoot` and registers it on root services: `--data-dir <path>` (also `--data-dir=<path>`) > `RCODE_DATA_DIR` (an empty value is treated as absent) > an injected `DataRoot` service > `<home>/.rcode` (`HOME` on Unix, `USERPROFILE` on Windows). A leading `~` expands only from the actual home; `~user`, relative paths, an unresolved `~`, or an empty `--data-dir` value fail startup value-free. An explicit root that resolves differently from an already injected `DataRoot` fails startup. Without a root or home, `DataRoot::resolve` yields no root and consumers keep their missing-home behavior; there is no working-directory fallback.

There is no `[data_store]` configuration section and no data-root TOML field; the removed `data_store.shared_dir` and `data_store.local_dir` keys are rejected as unknown. The root is restart-only and selects a location: nothing is moved, copied, migrated, or deleted from an older location, and there is no legacy directory compatibility layer. The default configuration file is `<DataRoot>/shared/config.toml`.

The preset registers `PresetDefaults` with only `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true`. It leaves `session_store.data_dir` unset, so TOML and environment overrides remain authoritative.

The preset explicitly selects the discovered `config_loader` instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")`. Only that instance receives the private store-bound source authority for startup replacement and full source-mode reloads.

All public whole-document `ConfigStore` write entry points are removed, even for hot settings, with no compatibility shim or hot-only fallback. Extension contributions also cannot change restart-required configuration.

The preset auto-discovers `rcode-data-store`, which owns the root `DataStore` service over the bootstrap-selected `DataRoot`, plus fixed `<DataRoot>/shared` and `<DataRoot>/local` subtrees for global namespaced small data and owner-managed extension directories. It has no configuration section or restart-required path declarations; the preset adds no storage override and does not reuse, migrate, or search legacy `shared_dir`/`local_dir` directories. Session small data belongs exclusively to `rcode-session-store` and its `SessionLease`.

Default JSONL sessions live under `<DataRoot>/workspaces/<uuid-v4>/sessions/<id>/`, with the canonical workspace path bound in `metadata.json`; legacy `<DataRoot>/local/sessions/` trees and legacy global `"ws."` hash MCP records are never read, migrated, or deleted. `workspace.list` and `session.stored.list` (with a `directory` field) expose safe projections. `workspace.move` and `session.move` delegate to root `WorkspaceMoves` for unloaded, unleased sessions; committed `durability_warning = true` remains successful without retry, and destination trust is rechecked rather than copied.

Moves emit `workspace.moved` or `session.moved` only to connections that explicitly subscribe with `{"global":true,"events":[...]}`; calling the move RPCs never enrolls a connection. A workspace move emits one `workspace.moved` and no per-session events, and no-op, failed, or cancelled moves emit none. See the [daemon guide](../../../docs/presets/daemon.md#explicit-event-subscriptions) for payloads.

The preset configures a 30,000 ms dedicated graceful-drain deadline, separate from the 5,000 ms ordinary run-task shutdown timeout. No global snapshot/capture/restore exists; extensions perform owner-local persistence in `quiesce`, and interrupted turns or children are never automatically replayed. Clients trigger explicit retry with `turn.retry` for an idle live session whose latest request is a proven interrupted request; it appends no duplicate user input and rejects ineligible targets without dispatch.

Model defaults, edit mode/rules, and any selected main role use `NewSession` timing (`CQC-INV-90`). Sessions capture them and other registered `NewSession` fields into immutable `SessionMeta.extra["session_settings_v1"]` settings; caller injection is rejected and hot reload affects future captures only.

Creation accepts a main role via `/new --role` or `session.create.role`. It freezes the role name and validated configuration, including prompt, at `agent_runtime.roles` (null when unroled). Roles are Ordinary metadata visible in full `SessionMeta` responses, so never put secrets in them.

`/model reset` never changes captured settings; it uses current global defaults for unroled sessions and frozen role-adjusted defaults for roled sessions.

Older stored sessions initialize missing settings on attach without adding or re-resolving a role selection, and stored metadata is preserved verbatim (`PROTO-API-06`).

The settings object contains no credentials, is not conversation content, and never enters model requests.

Child conversations, including legacy unnamed children, continue only through the model's `resume_subagent` tool under its original launch-kind switch; fresh spawns require a nonblank unique name and resume never renames a child. See the [lifecycle guide](../../../docs/guide/lifecycle.md), [daemon preset guide](../../../docs/presets/daemon.md), and [agent runtime documentation](../../../docs/configuration/agent-runtime.md#recovery-and-explicit-retry).

## Background tool tasks

The agent runtime provides session-owned background tool tasks over the daemon's live sessions. `[tool_runtime]` accepts partial tables; omitted fields use defaults, unknown keys are rejected, and `bgtask_auto_after_ms` (default `120000`) and `bgtask_wake_delay_ms` (default `5000`) accept integer milliseconds or strict duration strings. See [Tool runtime](../../../docs/configuration/tool-runtime.md#background-tool-calls) and [Agent runtime](../../../docs/configuration/agent-runtime.md#background-tool-tasks).

The model-facing `bgtask` control accepts only optional `mode`, `policy`, and `id`; nested `description` is rejected. Background descriptions resolve from the original top-level description, otherwise the invocation summary or tool name, and persist in stored tasks, acknowledgements, and reports.

Transferred tasks survive ordinary turn completion and cancellation; explicit stop or session close cancels and drains them. Unresolved work after restart becomes `outcome_unknown` and is never re-run. Daemon clients receive independent `tool.presentation.completed` snapshots for terminal reports and `backgrounded` acknowledgements without private provenance.

## Tool presentation

Daemon clients receive `ToolPresentation` snapshots with optional `result_max_lines` (advisory visual-row hint for `brief`), `result_header_suffix` (single-line plain text of at most 256 Unicode scalar values at the header end), and `hook_rewritten`. Clients show one separate rewrite notice when `hook_rewritten` is true, even when frames are hidden, and apply the same framing rules as the CLI.

Managed execution IDs encode `tool:<UTF-8 byte length>:<record_id>:<iteration>:<zero-based position>` with canonical decimal numbers; `record_id` may contain colons. Decode them to order each iteration's invocations by position before grouping reports and placing the batch footer. Reject malformed, overflowing, noncanonical, or unrelated IDs, preserve existing order for opaque IDs, and forward IDs unchanged.

List summaries omit body and callback display fields; `session.tools.view` exposes `result_markdown`, `result_max_lines`, and `result_header_suffix`; rendered Markdown is capped at 65536 Unicode scalar values including `[truncated]`.

A settled wait's presentation carries ordered `consumed_report_execution_ids` links from durable receipt acceptance. Clients group matching reports immediately after that wait in persisted order and before the batch footer, reprojecting late arrivals; unmatched reports remain independent.

When a tool declares no distinct provider title, `title` is the original invocation description; meaningful provider titles are retained. A terminal background report uses the resolved background description as its title.

## Local encrypted vault

The preset replaces the discovered zero-argument `rcode-vault` factory with `VaultExtension::new(home)` before engine initialization, using the process home (`HOME` on Unix, `USERPROFILE` on Windows).

Startup registers the typed service and captures the optional `[vault]` configuration without opening storage, creating keys, or prompting the credential store.

Storage is created or opened only on the first vault operation; no consumer means no database bootstrap, and provider reload does not reinitialize the vault. Existing provider `api_key` configuration is not imported or migrated.

`[vault]` is optional; unknown fields and invalid types are rejected, and all fields require restart. Explicit paths accept only absolute paths or injected-home `~/` paths, are validated lexically before use, and must not be identical. Omitted paths follow the bootstrap-selected data root; explicit `~/` paths resolve from the home directory, not the data root.

| Field | Type | Omitted |
| --- | --- | --- |
| `system_storage` | Boolean | Automatic; `true` requires system custody, `false` selects file custody without a system probe |
| `store_path` | File path | `<DataRoot>/local/vault.db` (`~/.rcode/local/vault.db` under the default root) |
| `key_path` | File path | `<DataRoot>/local/vault.key` (`~/.rcode/local/vault.key` under the default root) |

A path change selects a location; it never moves, searches for, or deletes files. Existing databases and records remain readable.

In automatic custody (omitted `system_storage`), first initialization prefers the noninteractive OS credential service and permits the private key file only when the OS credential backend is confirmed unavailable; locked, denied, cancelled, timed-out, or failed access does not trigger fallback.

Automatic custody pins existing custody even when system availability later changes.

On the first use of file custody per vault per process, including reopen, automatic mode emits the best-effort `vault.key_file_fallback` operation message and a value-free diagnostic warning. Explicit file custody (`false`) is silent, emitting no fallback diagnostic or notification.

Copying both `vault.db` and `vault.key` defeats the file-custody protection.

Only an explicit `system_storage` value that conflicts with existing custody at first use starts a custody migration; a process already activated in an explicit mode rejects a conflicting change instead of repeatedly migrating.

Migration proceeds in order:

1. Generates a fresh master key, salt, and destination locator.
2. Re-encrypts every record in one durable database commit and verifies destination custody.
3. Deletes only the matching old OS credential or verified private key file, including directory synchronization.

Old data stays authoritative until the commit; an uncertain commit deletes neither key. Interrupted migration is recovered and reconciled before normal access without losing committed data, silently reversing direction, or deleting unrelated or replacement key material.

After each completed migration the vault emits a best-effort `operation.message` with kind `vault.key_migrated` (same startup queue, internal source, `partial` status, no operation ID, and value-free diagnostic). The message states the migration direction and backup implications:

- Older backups are not deleted.
- An earlier database backup may remain readable with a backup or copy of the previous key.
- A file-custody backup containing both `vault.db` and `vault.key` defeats protection.

It never reports success while cleanup is unresolved.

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
balance.rebalance
provider.auth.action
provider.auth.challenge
provider.auth.result
vault.key_file_fallback
vault.key_migrated
config.extension.conflict
config.extension.restart_rejected
```

Building requires initialized vendored submodules and a C compiler for the native grammar code; see [Getting Started](../../../docs/guide/getting-started.md#source-checkout).

From the repository root, build a local composition variant or the direct stock preset:

```sh
cargo rcode-preset build daemon
cargo build --release --manifest-path rcode/presets/daemon/Cargo.toml
```

`cargo rcode-preset build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored (do not combine `--dev` with another profile), and arguments after `--` are never profile selectors. Direct stock commands do not inject a profile.
