---
title: Configuration Overview
description: How rcode finds, merges, and reloads configuration.
---

# Configuration overview

`rcode-chatbot` and `rcode-daemon` load the default `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root `~/.rcode`) or a higher-priority selected file, together with structured `RCODE__*` environment overrides and owner-scoped extension overrides through `rcode-config-loader`.

`rcode-minimal` does not include the config loader, so it does not read a TOML file or these rcode configuration overrides.

The `/config` command comes from the separate optional `rcode-config-command` extension, not from the Loader.

The standard chatbot and daemon include both; without the command extension a custom composition has no `/config` command, while with the extension but without Loader only owner-attested built-in defaults can be shown and status, editing, saving, and reload are unavailable.

`/config` supports inspection, value-free status, temporary edits, save confirmation, and `/config reload`; `/reload` is not an alias or command. See the [preset comparison](/presets/) for composition details (`CCM-API-01`).

This page explains where configuration comes from and how changes take effect. Each configuration section is documented below on its own page or linked section.

## Config file discovery

At startup, rcode selects a single TOML path using these sources in priority order:

1. `RCODE_CONFIG`, when set to a non-empty path.
2. `RCODE__CONFIG_LOADER__PATH`, when set to a non-empty path.
3. The preset's explicit `config_loader.path` override.
4. The preset's default `config_loader.path`.
5. The default data-root path: `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root `~/.rcode`; Unix home uses `$HOME`, Windows uses `%USERPROFILE%`). If missing at startup and no explicit selector was chosen, the loader creates a comment-only starter.
6. No TOML file, if no data root or home is available or fallback-file creation fails.

The data root is selected before configuration sources are prepared by bootstrap: `--data-dir` > `RCODE_DATA_DIR` > an injected `DataRoot` > `<home>/.rcode`. It is not a TOML field or configuration selector; explicit selectors (items 1–4) remain authoritative regardless of the selected root. Changing the root requires a restart.

The default path is a startup fallback: when its file is missing, startup creates parent directories and a comment-only template without overwriting an existing file.

If no data root or home is available, or file creation fails, rcode logs a warning and continues without a config file using preset/built-in defaults. By contrast, an explicit selector (items 1–4) is tried as-is; a missing explicitly selected file fails startup and is never auto-created.

The chosen path is fixed for the lifetime of the process. A reload rereads that same file and does not create a missing one or search for a different path.

The selected TOML file cannot set its own `config_loader.path`: rcode has to know which file to open before it can read TOML. Choose the path with one of the earlier sources instead. Not finding a TOML file does not disable preset defaults or environment overrides.

## How configuration layers combine

From lowest to highest priority, the process-root global layers are:

**Built-in defaults < `PresetDefaults` < selected global TOML file < preset initial overrides < `RCODE__*` environment variables < global extension/user-extension overrides < process-root Global `Temp` overlay.**

For the same global setting, a higher-priority layer wins. Nested tables merge by key, so overriding one nested value does not discard its sibling values. Arrays and scalar values are replaced as a whole. Generic per-session or per-agent configuration override layers do not exist, and neither `session-override` nor `agent-override` is a source flag; typed roles, model choices, and `NewSession` captures use immutable session settings instead.

Workspace project files, workspace extension overlays, and project `Temp` buckets never merge into that root `ConfigStore`. Each active canonical Session working directory has its own isolated Loader projection whose highest-to-lowest eligible order is `Global Temp > Local Temp > Local extension > .rcode/config.local.toml > Shared Temp > Shared extension > .rcode/config.toml > global extension > lower global layers`. Project layers are admitted only for `FieldScope::Workspace` subtrees holding current flat trust grants. See [scoped writes and workspace layers](/configuration/config-loader#scoped-writes-project-saves-and-workspace-layers).

Within the combined extension layer, identical leaves coalesce and arrays are atomic. Disagreeing contributions omit only the conflicting field, allowing lower layers to supply that field while nonconflicting siblings remain eligible; the Loader reports conflicts with one `config.extension.conflict` kind.

Extension contributions cannot change restart-required configuration. A runtime batch that would change such a field is rejected without partial installation.

Repeat preparation discards only the offending owner's contribution for that pass (retaining its prior accepted contribution) and reports one internal background `config.extension.restart_rejected` warning.

Only the explicitly selected configuration source coordinator (the Loader in the standard presets) can write configuration, using its privately bound authority for startup replacement and full source-mode proposals that recompute pending restart paths.

All public whole-document `ConfigStore` write entry points are removed, including for hot settings and startup; there is no direct write path, compatibility shim, or hot-only fallback.

See [extension override behavior](/configuration/config-loader#extension-provided-configuration) and the [operation-message report](/configuration/frontend#operation-message-notifications).

The `rcode-chatbot` and `rcode-daemon` presets seed these values through `PresetDefaults`:

<ConfigOverviewTables kind="preset-defaults" />

The TOML file or environment can replace these values. Other settings use built-in defaults unless another layer sets them.

## Structured environment overrides

The structured form is `RCODE__<SECTION>__<KEY>`. Use a double underscore (`__`) between each level of a nested setting. Names are matched case-insensitively and normalized to lowercase, including provider IDs written in the variable name.

Each value is parsed as JSON first. If it is not valid JSON, it is used as a plain string. This lets you express booleans, numbers, arrays, and strings without treating everything as text:

```sh
export RCODE__LLM_PROVIDERS__PROVIDERS__OPENAI__KIND=openai
export RCODE__AGENT_RUNTIME__MAX_RETRIES=0
export RCODE__FRONTEND__TOP_STATUS_BAR='["{session}"]'
export RCODE__FRONTEND__CLI__SHOW_TOOL_OUTPUT=false
export RCODE__SHELL__DEFAULT_ACTION=deny
```

The `RCODE__FRONTEND__TOP_STATUS_BAR` variable targets `frontend.top_status_bar`; its JSON array sets the template to `["{session}"]`. `false` becomes a boolean, `0` an integer, and `RCODE__SHELL__DEFAULT_ACTION=deny` sets a string. Structured rcode overrides are read only by presets that include `rcode-config-loader`. The data root is not a configuration key: `--data-dir` and `RCODE_DATA_DIR` are bootstrap-only and are not parsed as `RCODE__*` overrides.

## Command-based string values

In `config.toml` and structured `RCODE__*` overrides, any string field whose value starts with `!` is resolved by running the text after `!` through the platform shell (`sh -c` on Unix, `cmd /C` on Windows).

The command runs when startup configuration is loaded, for each reload candidate, and when an ordinary `/config set` or `/config unset` builds a candidate; it does not run each time the setting is used.

Inspection and saving do not run this resolver. The loader trims trailing `\r` and `\n` characters from the output and keeps the result in the accepted configuration snapshot.

Commands have a 10-second timeout. An empty command, spawn failure, non-zero exit status, or timeout rejects startup or the reload candidate; a failed reload leaves the active configuration unchanged.

To use a literal leading `!` without running a command, prefix it with `\!`: write `"\\!..."` in a TOML basic string or `'\!...'` in a TOML literal string. The same `\!` escape works for string values supplied through `RCODE__*` overrides.

`config_loader.path` and `config_loader.env_prefix` are resolved before normal configuration merging and do not run `!command`. See the [config loader page](/configuration/config-loader) for details.

## TOML section rules

These sections support partial TOML tables: include only the values you want to change.

- `[llm_providers]`
- `[llm_balancer]`
- `[agent_runtime]`
- `[tool_runtime]`
- `[shell]`
- `[context_management]`
- `[skills]`
- `[config_loader]`
- `[frontend]` for shared status-bar and turn-footer templates
- `[frontend.cli]`
- `[vault]`
- `[observability]`

`[tool_runtime]` and `[shell]` use built-in defaults when omitted and support partial tables; omitted fields use defaults, and unknown keys and null sections are rejected. Ordered file rules use `[[tool_runtime.file_policy]]` tables, and ordered virtual-target rules use `[[tool_runtime.virtual_files]]` tables. `[frontend.daemon]` uses built-in defaults when omitted; in a present table, omitted fields use defaults, and malformed explicit values are rejected. See the individual pages for copyable examples.

`[session_store]` has a different rule: the effective configuration must contain both `backend` and `fsync_on_append`. The chatbot and daemon `PresetDefaults` provide `backend = \"jsonl\"` and `fsync_on_append = true`, so a table in either preset can change only `data_dir`.

A custom preset without those preset values must provide both fields itself; this section does not have a whole-section built-in default.

`[context_management]` is an optional partial section whose eight settings are independently registered under that grouping prefix with next-use timing. `enable_history` defaults to `true`; `triggers`, `strategy_order`, `threshold`, `output_reserve_ratio`, and `recovery_target_ratio` also have built-in defaults. `threshold_tokens` and `summary_target` stay absent unless set. See [context management](/configuration/context-management).

Data storage has no `[data_store]` configuration section: the data root is bootstrap-only, and removed `data_store.shared_dir` and `data_store.local_dir` keys are rejected as unknown. See [data store](/configuration/data-store).

`[skills]` is an optional partial section; see [Agent runtime](/configuration/agent-runtime#prompt-contributions-and-skills) for its global `enabled` switch.

## Workspace settings, targets, and trust grants

Three independent concepts govern workspace settings: `FieldScope` (static declaration eligibility: `FieldScope::Global` default or `FieldScope::Workspace` opt-in), `ConfigScope` (`/config show|status --scope global|workspace` read lookup), and `ApplyTiming` (when a consumer samples a value: `immediate`, `next-use`, `next-turn`, `new-session`, `restart`, or owner-defined). Declaring `FieldScope::Workspace` never changes `ApplyTiming`, and `ConfigScope::Workspace` inspection never redirects global writes.

Workspace identity is always the exact canonical persisted `SessionMeta.directory` of the bound Session (`ctx.session_id` from trusted command ingress), never a directory argument to `/config`, Git root, parent search, or ambient process cwd. `/config set|unset|save` use `--target project-shared|project-local` to address the corresponding project `Temp` bucket and TOML file; omitting `--target` targets process-root Global `Temp` and global save. Save confirmations must repeat the same `--target` on the same attached Session.

Project configuration values apply only when a field opts into `FieldScope::Workspace` AND its source region holds the flat `/trust` grant: `config.shared`/`config.local` for ordinary fields, standalone `.skills` or `.mcp` children for `skills.items`/`mcp.servers`, and `.execute` only for pre-existing TOML `!command` inside an already-granted region. Only user `/trust` (CLI interactive slash input or daemon `command.execute`) grants or revokes these permissions — never model text, tools, VFS, or settings. Full grant IDs, wildcard expansion, `workspace_trust` timings (`FieldScope::Global`, `Immediate`), instruction reference syntax, `ws-` skills/MCP identity, and project save receipts are documented in the [configuration loader workspace guide](/configuration/config-loader#scoped-writes-project-saves-and-workspace-layers).

## NewSession settings

Some settings apply at `NewSession`: the session captures them once into an immutable settings snapshot when created, including auto-creation (`CQC-INV-90`, `AGT-API-03`). Session-bound readers use those captured values rather than current root defaults.

The snapshot is stored as the reserved `SessionMeta.extra["session_settings_v1"]` JSON object (`PROTO-API-01`). It contains no credentials, is not conversation content, and never enters model requests; caller injection is rejected and metadata or model edits preserve it. Only owner-classified ordinary fields with safe declared dependencies, including transitive sensitivity, are captured; presentation visibility and input provenance do not change classification, and resolved `!command` values follow literal rules.

A selected main role is frozen at `agent_runtime.roles` as its name and validated configuration, including prompt, or null when unroled. Roles are Ordinary metadata visible in full `SessionMeta` responses, so never put secrets in roles.

Hot reload affects future session captures only. Explicit model resets sample current global defaults for unroled sessions and frozen role-adjusted defaults for sessions with a main role, without changing captured settings.

Older stored sessions missing settings are initialized missing-only on attach from one current effective snapshot without re-resolving a selected role (`PROTO-API-06`). Metadata is persisted only by the session store. See [Agent runtime](/configuration/agent-runtime#session-model-selections-and-defaults), [Tool runtime](/configuration/tool-runtime#file-editing-and-hashline), and [Session store](/configuration/session-store#session-settings).

## Reloading and restart requirements

When file watching is enabled, changes to the selected TOML file can reload automatically. You can also request a reload with `SIGHUP` on supported Unix systems, `/config reload` in the chatbot CLI, or the daemon's direct `config.reload` JSON-RPC request.

`/config reload` is the shared explicit reload action; `/reload` is not an alias or command, and the daemon's direct `config.reload` RPC remains unchanged.

Disabling file watching does not remove these manual reload options.

A reload candidate that fails to parse or validate is rejected, leaving the last valid configuration active. Reloadable settings generally affect new work; an in-progress turn or operation may finish with the settings it already captured. Settings with `NewSession` timing affect only future session captures.

These settings require a process restart to take effect:

<ConfigOverviewTables kind="restart" />

`[vault]` settings are captured at startup without storage I/O; the vault opens lazily on its first operation after startup validation, so no database is created and no credential prompt occurs while nothing uses it.

An explicit `system_storage` mismatch with stored custody is resolved only at that first use after restart, by migrating the vault automatically.

See the [chatbot vault section](/presets/chatbot#local-encrypted-vault-and-macos-keychain) and [daemon vault section](/presets/daemon#vault-and-macos-keychain) for paths, defaults, tri-state custody, warnings, and migration behavior.

Other settings documented on the configuration pages are hot-reloadable. Some have creation-time or in-flight semantics: for example, an active agent turn keeps its existing settings, `mailbox_capacity` applies to newly created agent contexts, and daemon rate-limit changes also update existing connections.

## Configuration sections

The table below is generated from runtime introspection via `cargo rcode-docs` and links to each configuration section's page:

<ConfigOverviewTables kind="sections" />
