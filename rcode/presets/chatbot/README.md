# Chatbot preset (`rcode-chatbot`)

`presets/chatbot/` is a standalone binary crate that composes the interactive CLI agent runtime. Build-time discovery registers:

- `rcode-agent-runtime`
- `rcode-session-store`
- `rcode-data-store`
- `rcode-vault`
- `rcode-llm-providers`
- `rcode-llm-balancer`
- `rcode-tool-runtime`
- `rcode-config-loader`
- `rcode-config-command`
- `rcode-provider-command`
- `rcode-frontend-cli`
- `rcode-observability`

The plain line-oriented CLI is enabled by default. TUI support is opt-in with `--features tui`, which forwards the feature to `rcode-frontend-cli`.

## Data root

Bootstrap resolves one immutable `DataRoot` before configuration sources are prepared, in this order: `--data-dir <path>` (also `--data-dir=<path>`) > `RCODE_DATA_DIR` (an empty value is treated as absent) > an injected `DataRoot` service > `<home>/.rcode` (`HOME` on Unix, `USERPROFILE` on Windows). A leading `~` expands only from the actual home; `~user`, relative paths, an unresolved `~`, or an empty `--data-dir` value fail startup value-free. An explicit root that resolves differently from an already injected `DataRoot` fails startup. Without a root or home, `DataRoot::resolve` yields no root and consumers keep their missing-home behavior; there is no working-directory fallback.

There is no `[data_store]` configuration section and no data-root TOML field; the removed `data_store.shared_dir` and `data_store.local_dir` keys are rejected as unknown. The root is restart-only and selects a location: nothing is moved, copied, migrated, or deleted from an older location, and there is no legacy directory compatibility layer. The default configuration file is `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root).

## Local encrypted vault

The preset discovers `rcode-vault` and replaces its zero-argument factory instance before engine initialization with `VaultExtension::new(home)`, using the process home (`HOME` on Unix, `USERPROFILE` on Windows).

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

## Configuration, data storage, and graceful drain

Before initialization, the preset registers one `PresetDefaults` service containing only `session_store.backend = "jsonl"` and `session_store.fsync_on_append = true`. It leaves `session_store.data_dir` unset, allowing user TOML and `RCODE__*` environment overrides to take precedence.

The preset also explicitly selects the discovered `config_loader` instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")`. Only that instance receives the private store-bound source authority for startup replacement and full source-mode reloads.

All public whole-document `ConfigStore` write entry points are removed, even for hot settings, with no compatibility shim or hot-only fallback. Extension contributions also cannot change restart-required configuration.

`rcode-data-store` is auto-discovered and owns the root `DataStore` service over the bootstrap-selected `DataRoot`, plus fixed `<DataRoot>/shared` and `<DataRoot>/local` subtrees for global namespaced small data and owner-managed extension directories. It has no configuration section or restart-required path declarations; the preset adds no storage override and does not reuse, migrate, or search legacy `shared_dir`/`local_dir` directories. Session small data belongs exclusively to `rcode-session-store` and its `SessionLease`.

Default JSONL sessions live under `<DataRoot>/workspaces/<uuid-v4>/sessions/<id>/`, with the canonical workspace path bound in `metadata.json`; legacy `<DataRoot>/local/sessions/` trees are never read, migrated, or deleted. The CLI-local `/workspace mv <from> <to>` and `/session mv <session-id> <to>` commands delegate to root `WorkspaceMoves` for unloaded, unleased sessions only.

Workspace relocation preserves UUID data, prompt caches, and MCP enable records while destination trust is rechecked; cross-UUID session moves clear only that session's prompt cache. A committed `durability_warning = true` result shows one `do not retry` warning and never rolls back.

The preset configures a 30,000 ms dedicated graceful-drain timeout, separate from the 5,000 ms ordinary run-task shutdown timeout. Graceful `/exit`, EOF, `SIGTERM`, or an unhandled `SIGINT` requests graceful shutdown intent; extensions perform owner-local persistence in `quiesce`, and no global snapshot/capture/restore exists. Interrupted turns and children are never automatically replayed. In both CLI modes, `/retry` explicitly retries the latest eligible interrupted request of the focused live session when it is live and idle, without adding a new user message or creating, attaching, or queueing work.

Model defaults, edit mode/rules, and any selected main role use `NewSession` timing (`CQC-INV-90`). Sessions capture them and other registered `NewSession` fields from one effective snapshot into immutable `SessionMeta.extra["session_settings_v1"]` settings; caller injection is rejected and reloads affect future captures only.

A selected main role freezes its name and validated configuration, including prompt, at `agent_runtime.roles` (null when unroled). Roles are Ordinary metadata visible in full `SessionMeta` responses, so never put secrets in them.

`/model reset` never changes captured settings; it uses current global defaults for unroled sessions and frozen role-adjusted defaults for roled sessions.

Older stored sessions initialize missing settings on attach without adding or re-resolving a role selection, and stored metadata is preserved verbatim (`PROTO-API-06`).

The settings object contains no credentials, is not conversation content, and never enters model requests.

Child conversations, including legacy unnamed children, continue only through the model's `resume_subagent` tool under its original launch-kind switch; fresh spawns require a nonblank unique name and resume never renames a child. See the [lifecycle guide](../../../docs/guide/lifecycle.md), [chatbot preset guide](../../../docs/presets/chatbot.md), and [tool runtime documentation](../../../docs/configuration/tool-runtime.md#resuming-a-child).

## Background tool tasks

The agent runtime provides session-owned background tool tasks. `[tool_runtime]` accepts partial tables; omitted fields use defaults, unknown keys are rejected, and `bgtask_auto_after_ms` (default `120000`) and `bgtask_wake_delay_ms` (default `5000`) accept integer milliseconds or strict duration strings. See [Tool runtime](../../../docs/configuration/tool-runtime.md#background-tool-calls) and [Agent runtime](../../../docs/configuration/agent-runtime.md#background-tool-tasks).

The model-facing `bgtask` control accepts only optional `mode`, `policy`, and `id`; nested `description` is rejected. Background descriptions resolve from the original top-level description, otherwise the invocation summary or tool name, and persist in stored tasks, acknowledgements, and reports.

Transferred tasks survive ordinary turn completion and cancellation; explicit stop or session close cancels and drains them. Unresolved work after restart becomes `outcome_unknown` and is never re-run. Terminal reports render separately from `backgrounded` acknowledgements, including on replay.

When a settled wait consumed reports, render them once immediately after that wait in persisted `consumed_report_execution_ids` order and before the batch footer; late arrivals reproject into that group, and unmatched reports remain independent.

## TUI tool result modes

`[frontend.cli].tool_result_mode` is TUI-only and hot-reloadable: `hidden`, `brief` (default), or `full`. `show_tool_output` remains the master visibility switch. In the TUI, `/toolresult [hidden|brief|full]` chooses a mode or cycles hidden → brief → full → hidden until a newer effective configuration version; the override is never persisted.

See the [chatbot guide](../../../docs/presets/chatbot.md#tool-presentation-and-tools) and [CLI frontend configuration](../../../docs/configuration/frontend-cli.md#tool-presentation) for result suffixes, rewrite notices, and built-in choices.

## Interactive Configuration

The chatbot's interactive CLI accepts these commands in both Plain and optional TUI mode:

```text
/config
/config show [path] [options] [--scope global|workspace]
/config status [--scope global|workspace]
/config set [--target project-shared|project-local] <path> <raw TOML>
/config unset <path> [--target project-shared|project-local]
/config save [confirm] [--target project-shared|project-local]
/config reload
```

`--scope` selects only the inspection `ConfigScope` lookup (default `global`); without `--target`, `set`/`unset`/`save` always edit or save process-root Global `Temp`. With `--target`, writes stage in the attached Session's Shared or Local project `Temp` bucket under `FieldScope::Workspace` plus flat trust grants, and `/config save --target ...` writes only that target's `.rcode/config.toml` or `.rcode/config.local.toml`. Put `--target` before the raw TOML value. Workspace identity comes solely from the Session's canonical persisted directory — never a directory argument, `--workspace` flag, Git root, or cwd fallback. Repeat the exact `--target` on `save confirm`: a mismatched target or changed Session leaves the original confirmation and armed generation intact. See [configuration loader scoped writes](../../../docs/configuration/config-loader.md#scoped-writes-project-saves-and-workspace-layers).

When `rcode-workspace-trust` is composed, `/trust`, `/trust list`, `/trust grant <permission> [directory]`, and `/trust revoke <permission> [directory]` are available as an ordinary user slash `SharedCommand` (quoted directories supported; only interactive user input invokes it). See [workspace trust grants](../../../docs/configuration/config-loader.md#workspace-trust-grants-and-rules).

`/config` is shorthand for `/config show`. `/config reload` is the shared explicit reload action (the daemon's direct `config.reload` RPC remains separate and unchanged); `/reload` is not an alias or command. For example, where the selected composition accepts the setting:

```text
/config show llm_providers.providers
/config show agent_runtime
/config show agent_runtime.
/config set llm_providers.providers.openai.kind "openai"
/config unset llm_providers.providers.openai.kind
/config reload
```

Each path is one shell-like argument. The loader parses it as one complete TOML dotted-key expression; quote keys containing dots or spaces using TOML key syntax, and preserve those quotes inside the argument. For example, the outer single quotes keep the inner TOML quotes in this path:

```text
/config show 'providers."a.b"'
```

That path has two segments, `providers` and `a.b`.

`/config show [path] [options]` filters verified registered keys by complete decoded path-segment prefix, including the exact key and all registered descendants, and accepts one optional trailing separator outside quotes for inspection only. Optional `--source`, `--apply`, `--pending`, `--origin`, and `--default` filters combine with the path and each other using AND; see [configuration loader filtering](../../../docs/configuration/config-loader.md#filtering-config-show) for accepted values, boolean presence semantics, and pending versus restart.

`/config show agent_runtime.` therefore selects the same prefix as `/config show agent_runtime`, while `set` and `unset` never expand prefixes.

Show output groups rows by TOML parent section with escaped keys and effective values on assignment lines, one blank line after each group heading and between protected TOML sections, and consecutive scalar assignments.

Tables and arrays of tables in an assignment or annotation become unnumbered `<table>` and `<array of tables>` markers followed by nested Markdown blockquotes (one level deeper per descent) with full escaped TOML section paths.

Each table-array element gets one `[[path]]` section in order, and gray view/source labels use only independently proven flags. Scalar arrays stay inline and empty collections are preserved.

In the TUI, headings use muted blue-gray, keys are bold lavender, strings green, numbers orange, booleans purple, and values are subdued. Annotations use gray `(default: …; apply: …; source: …)`, distinguishing apply and source in blue tones.

`pending` (the accepted desired value for an admitted restart difference) and `origin` (the next lower supplying layer's value, omitting implicit built-in defaults and absent layers) are private inspection annotations shown only when applicable.

Private inspection opts into `Presentation.quote_blocks = true`; nested blocks keep leading Markdown `> ` markers in plain content and RPC, render with muted bars in the TUI, and the boolean is omitted from wire JSON when false. Withheld and absent states stay withheld or absent rather than being replaced by an invented effective value.

Settings are public by default inside each owner's declared typed schema; an owner may explicitly hide a named field or an entire subtree.

Declared hidden fields/subtrees and unrecognized paths are grouped under `Protected settings`. Leaf names are displayed as `key = <hidden>` under their TOML parent section, while an opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

Visibility is decided by owners alone, never hardcoded by the shared configuration layer or a domain-specific rule, and `/config show` is not a raw configuration dump.

For dynamic collections the owner instantiates its schema under independently authorized public identifiers and shows typed members only at the static owner key; excluded members are not revealed and never affect public values.

An excluded provider credential supplied through `!command` does not hide the public `llm_providers.providers` map, while selected public inputs whose own evidence is command-tainted or unproven remain withheld.

Secrets, provider headers, opaque subtrees, and rows with hidden or unproven source evidence are withheld; unknown or unsafe paths return fixed value-free feedback.

Prompt and template literals are public for private inspection even when personally sensitive; inspection never executes `!command` or displays command text or results.

`/config status` is value-free: it lists only authorized public names and their visible counts for pending restart-required settings, unsaved overlay entries, and saved-but-masked entries. Its notice is fixed and independent of hidden membership, and it performs no hidden or dynamic expansion.

Its source-participation hint is generic (`none`, `present`, or `unknown`) and includes no source name, path, environment variable name, or value; unknown provenance is reported as `unknown`, not `none`.

For example, an illustrative sectioned show result with annotations is:

```text
[agent_runtime]
default_provider = "openai"  (default: "openai"; apply: new session; source: file)
default_model = "gpt-4o-mini"  (default: "gpt-4o-mini"; apply: new session; source: file)
default_thinking_level = "default"  (default: "default"; apply: new session; source: file)
max_retries = 3              (default: 2; apply: next turn; source: environment; origin: 2)
system_prompt = "Review the diff and summarize it."  (default: none; apply: next turn; source: file)

[llm_providers]
providers = <table>  (default: {}; apply: next use; source: file)
> [llm_providers.providers]  (effective: file)
> > openai = <table>
> > > [llm_providers.providers.openai]  (effective)
> > > kind = "openai"
> > > models = <array of tables>
> > > > [[llm_providers.providers.openai.models]]  (effective)
> > > > id = "gpt-4o-mini"
> > > > tool_calling = true

[frontend.daemon]
transport = <table>  (default: <table>; apply: restart; source: file)
> [frontend.daemon.transport]  (effective: file)
> type = "tcp_loopback"
> port = 7878
schedules = <array of tables>  (default: []; apply: immediate; source: file)
> [[frontend.daemon.schedules]]  (effective: file)
> id = "hourly-check-in"
> session_id = "replace-with-an-existing-session-id"
> interval_secs = 3600
> prompt = "Summarize recent activity."
> enabled = true

Protected settings:

[llm_providers.providers.openai]
api_key = <hidden>

[llm_providers.providers.openai.extra_headers]
<hidden>
```

For `set`, everything after the path is one raw TOML value expression, passed through unchanged. String literals need TOML quotes, as in the example above; numbers, arrays, and inline tables can also be supplied. The loader parses the expression and rejects newly supplied executable `!command` values.

`set` completion offers only owner-approved static syntax hints for the decoded path:

- `true`/`false`
- paired quotes with the cursor placed inside
- explicitly allowed quoted enum choices
- paired brackets with matching array element suggestions

Candidates may set a relative `cursor_offset` to place the cursor inside empty pairs, preserve surrounding quotes, spaces, suffix text, and quoted commas. They never disclose actual configured values, dynamic state, inferred schemas, or dynamic collection members (provider IDs, role names, or schedule entries).

Accepted edits form a process-wide temporary overlay above environment values. It survives reloads until explicitly unset or the process exits. `unset` removes only the selected overlay entry and reveals the current lower-priority source; it does not delete a TOML key.

`/config save` writes the complete accepted overlay batch to the active selected TOML file only. It does not create a missing file, choose a fallback destination, or reload the running configuration. A warning-free plan saves immediately.

If the plan needs confirmation, the first command shows a fixed, value-free warning and retains that exact plan; `/config save confirm` consumes the one-shot confirmation for that plan without replanning. Warnings can cover:

- a value masked by a higher-priority source
- possible loss of comments/formatting inside a replaced value
- target-file metadata changes
- a sensitive or credential value that would be written as plaintext
- a value whose setting is unknown

The preview lists every staged field path and identifies the masked subset, but never reveals configuration values, raw errors, or capability tokens. Confirmation authorizes persistence of the explicitly entered raw values only. A masked saved entry remains in the live overlay and is counted as saved-but-masked in status.

Save conflicts if the active file's bytes have changed since the loader accepted them, even after confirmation. The save uses optimistic checks rather than cross-process compare-and-swap: another writer can still change the file after the final check and before atomic replacement.

Saving does not change the effective configuration; use normal reload behavior to apply file edits.

When available, reload notices may include a generic, value-free hint only when status proves an applicable preset-initial override, environment override, extension override, or temporary overlay is active. The hint includes no source name, path, or value; no hint is shown when there is no override or provenance is unavailable or unknown.

With `rcode-config-command` present but no configuration loader, `/config show` can display only built-in defaults explicitly attested by their owners. Status, editing, saving, and reload are unavailable; there is no raw-snapshot fallback.

If a custom composition omits `rcode-config-command`, `/config` is absent rather than synthesized by the CLI or daemon. The standard chatbot and daemon include both the command extension and Loader; `/config` is their shared command, not a CLI-only facility.

The CLI keeps submitted `/config` input—including malformed or ambiguous command prefixes—out of its own echo, history, logs, generic output hooks, and events. This boundary does not hide the live draft while it is being typed and does not protect terminal-emulator, shell, or operating-system input/history.

`/config reload` is eligible for persistent history without echo, matching the shared input policy.

The Loader's extension warnings are global `operation.message` notifications: `config.extension.conflict` reports conflicting extension fields with sorted public conflict paths only.

`config.extension.restart_rejected` is an internal background warning after a successful pass with rejected restart-violating extension contributions, with no operation ID, paths, values, owner IDs, or raw errors.

Startup conflict publication is deferred until `run`; later subscribers receive no replay.

The Loader also ignores extension contributions that attempt to change restart-required configuration: runtime batches are rejected, and repeat preparation discards only the violating owner's contribution for that pass while retaining its prior accepted contribution.

## Provider accounts

The shared `/provider` command manages accounts supplied by registered handlers, independently of inference routes (`PCM-API-01`, `PAU-API-01`). See the [chatbot guide](../../../docs/presets/chatbot.md#provider-accounts) for commands and examples. The stock command does not itself add a provider account handler.

## Provider lifecycle and reload

All configured providers, including custom and account-backed providers, support live declaration changes and hot reload; no provider configuration is restart-only and there are no pending provider reservations. External runtime owners publish their complete active provider handle set through `DynamicProviderOwner` (`PROTO-API-05`). Unrelated configuration reloads preserve unchanged provider instances, activation, and model-catalog identity. A publication is revision-fenced, rejects stale revisions and collisions with any static declaration (including disabled entries) or other dynamic owner without mutation, and first committed ownership wins. There is no legacy provider-list configuration: `openai_codex.active_providers` is retired and `[openai_codex]` accepts only `device_client_id`.

## Usage and virtual providers

Use `/usage [provider] [--refresh]` to inspect physical provider quota reports, with client-local reset times in TUI mode and unsupported providers grouped compactly at the bottom.

Use `/balance [show [provider]]` to inspect virtual provider groups and `/balance rebalance [provider]` to plan safe redistribution. See [LLM balancer](../../../docs/configuration/llm-balancer.md).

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
balance.rebalance
provider.auth.action
provider.auth.challenge
provider.auth.result
vault.key_file_fallback
vault.key_migrated
config.extension.conflict
config.extension.restart_rejected
```

## Build

Building requires initialized vendored submodules and a C compiler for the native grammar code; see [Getting Started](../../../docs/guide/getting-started.md#source-checkout).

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

`cargo rcode-preset build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored (do not combine `--dev` with another profile), and arguments after `--` are never profile selectors. Direct stock commands do not inject a profile.
