---
title: Configuration Loader
description: Choose the TOML file and control automatic and manual configuration reloads.
---

# Configuration loader

The loader selects the TOML file at startup, merges it with preset and environment settings, and can reload the selected file while rcode is running. The chatbot and daemon presets include the loader; the minimal preset does not read TOML or rcode configuration environment overrides by default.

The shared `/config` command is registered separately by the optional `rcode-config-command` extension; the Loader does not register it, and frontends do not synthesize it. The standard chatbot and daemon include both components. With the command extension but no Loader, `/config show` can display only owner-attested built-in defaults; status, editing, and saving are unavailable. A custom composition without the command extension has no `/config` command (`CCM-API-01`).

With no explicit selector, the default path is `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix; `%USERPROFILE%\.rcode\shared\config.toml` on Windows). On chatbot/daemon startup, if that file is missing, the loader creates its parent directories and writes a comment-only starter without overwriting existing files. If home lookup or creation fails, it logs a warning and continues without a config file using preset/built-in defaults. A missing explicitly selected file is not auto-created and fails startup; reload never creates a missing file. `RCODE_CONFIG` has the highest selector priority, ahead of `RCODE__CONFIG_LOADER__PATH` and preset-supplied `config_loader.path`.

The `[config_loader]` table supports partial TOML overrides. Omitted values keep their defaults.

| Setting | Type and default | Behavior and constraints | Reload |
| --- | --- | --- | --- |
| `path` | Optional path override; unset by default (then uses the default home path) | Selects the TOML file before the loader reads it. Set it with `RCODE_CONFIG` or `RCODE__CONFIG_LOADER__PATH`; **do not put `path` in the selected TOML file**, because the loader must know the file location before reading that file. | **Restart required.** The selected path and watcher target are fixed for the process lifetime. |
| `watch_enabled` | Boolean; `true` | Watches the selected file for changes and reloads it automatically. Set to `false` to disable automatic watching; manual reload triggers remain available. | Hot reload. |
| `debounce_ms` | Integer; `200` | Coalesces bursts of file-system change events. Must be at least `20` milliseconds. | Hot reload. |
| `env_prefix` | String; `"RCODE__"` | Prefix for ordinary structured environment overrides such as `RCODE__FRONTEND__CLI__SHOW_TOOL_OUTPUT`. An empty string disables those overrides. The fixed path selectors `RCODE_CONFIG` and `RCODE__CONFIG_LOADER__PATH` remain available. | Hot reload. It cannot itself be changed with a structured environment override. |

For example, configure watching and debounce behavior in TOML, and choose the file separately in the shell:

```toml
[config_loader]
watch_enabled = true
debounce_ms = 200
env_prefix = "RCODE__"
```

```sh
export RCODE_CONFIG="/path/to/custom-config.toml"
export RCODE__FRONTEND__TOP_STATUS_BAR='["{session}"]'
export RCODE__FRONTEND__CLI__SHOW_TOOL_OUTPUT=false
```

`RCODE__CONFIG_LOADER__PATH` is an alternative file selector if you do not set `RCODE_CONFIG`:

```sh
export RCODE__CONFIG_LOADER__PATH="/path/to/custom-config.toml"
```

The selected TOML file must not contain a `config_loader.path` value. Attempts to set `config_loader.env_prefix` through a normal structured environment override (for example `RCODE__CONFIG_LOADER__ENV_PREFIX`) are rejected; set the prefix in TOML or through preset configuration instead.

## Resolving string values with commands

Any string field in the selected TOML file or a structured `RCODE__*` override that starts with `!` runs the text after `!` as a command through the platform shell: `sh -c` on Unix or `cmd /C` on Windows. This applies to string values after environment override parsing; other value types are not commands. The command runs when startup configuration is loaded, for each reload candidate, and when an ordinary `/config set` or `/config unset` builds a candidate; it does not run each time the setting is used. Inspection and saving do not run this resolver. The loader trims trailing `\r`/`\n` characters from command output and stores the result in the accepted configuration snapshot.

Commands have a 10-second timeout. `!` with no command, a spawn failure, a non-zero exit status, or a timeout rejects startup or the reload candidate. A rejected reload leaves the active configuration unchanged.

To use a literal string beginning with `!`, prefix it with `\!`. TOML basic strings need an escaped backslash, while TOML literal strings preserve it:

```toml
some_string = "\\!literal"
another_string = '\!literal'
```

Both values resolve to `!literal` without executing a command. The same `\!` escape applies to string values from structured `RCODE__*` overrides. `config_loader.path` and `config_loader.env_prefix` are resolved before normal configuration merging, so they do not run `!command`.

## Reloading safely

A reload can be triggered by a watched file change when `watch_enabled = true`, `SIGHUP` on supported Unix systems, the chatbot's `/reload` command, or the daemon's `config.reload` JSON-RPC method. Disabling the watcher does not disable these explicit triggers. See the [chatbot commands](/presets/chatbot) and [daemon JSON-RPC reference](/presets/daemon) for their reload interfaces.

Each reload reads the selected file and current environment overrides again. If the TOML cannot be read or parsed, or a candidate fails configuration validation, rcode rejects that candidate and keeps the last valid active configuration. The watcher continues running. A valid change to `path` is restart-pending: it does not switch the file being read or watched until the process restarts.

For the complete file discovery order, environment override syntax, and configuration-layer precedence, see the [configuration overview](/configuration/).
