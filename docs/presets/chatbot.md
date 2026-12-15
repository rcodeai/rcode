---
title: Chatbot Preset
description: Build and use rcode-chatbot in line-oriented CLI or full-screen TUI mode.
---

# `rcode-chatbot`

`rcode-chatbot` is the interactive preset for working with multiple sessions from a terminal. It starts in a plain, line-oriented CLI by default. The full-screen terminal UI (TUI) is opt-in at build time.

## Build and run

Run Cargo from `rcode/`. The default command builds and starts the line-oriented CLI:

```sh
cd rcode
cargo run --release --manifest-path presets/chatbot/Cargo.toml
```

To compile with the optional TUI support:

```sh
cargo run --release --manifest-path presets/chatbot/Cargo.toml --features tui
```

The binary does not accept runtime flags or subcommands. It reads the selected TOML file and structured environment variables; by default, the file is `~/.rcode/shared/config.toml` (`$HOME/.rcode/shared/config.toml` on Unix; `%USERPROFILE%\.rcode\shared\config.toml` on Windows). If this default is missing and no higher-priority selector is set, startup creates its parent directories and a comment-only starter. If home lookup or creation fails, startup logs a warning and continues without a config file using preset/built-in defaults. `RCODE_CONFIG` has highest selector priority, followed by `RCODE__CONFIG_LOADER__PATH` and preset-supplied `config_loader.path`; explicit selections do not auto-create missing files and fail startup if absent. See [LLM provider settings](/configuration/llm-providers) and [CLI frontend settings](/configuration/frontend-cli) for the settings used by this preset.

### Plain CLI and TUI selection

Without the `tui` Cargo feature, input is read one line at a time in the plain CLI. With `--features tui`, the full-screen TUI starts automatically only when **both** stdin and stdout are connected to interactive terminals (TTYs). If either stream is redirected or piped, the same build falls back to the plain line-oriented CLI.

An ordinary non-empty line is sent as a prompt to the focused session. A recognized slash command is parsed and handled as a command instead; an unknown slash command is reported rather than sent as a prompt.

## Minimal provider configuration

Add an LLM provider to the default file `~/.rcode/shared/config.toml` or to the file selected by an explicit path selector. Setting an API key alone does not register a provider:

```toml
[llm_providers.providers.openai]
kind = "openai"
# api_key_env defaults to "OPENAI_API_KEY" for kind = "openai".
```

Set the key in the environment before starting the preset:

```sh
export OPENAI_API_KEY="your-api-key"
```

The chatbot preset already supplies the JSONL session-store defaults (`backend = "jsonl"` and `fsync_on_append = true`), so they do not need to be repeated in this minimal example.

## Slash commands

| Command | Action |
| --- | --- |
| `/help` | Show the command list. |
| `/config`<br>`/config show [path]`<br>`/config status`<br>`/config set <path> <raw TOML>`<br>`/config unset <path>`<br>`/config save [confirm]` | Shared caller-bound command available in the Plain/TUI chatbot and, on authorized daemon connections, through `command.list`, `command.complete`, and `command.execute`. Inspects only owner-approved values, reports value-free status, manages a temporary overlay, and saves that overlay to the selected TOML file; saving may require confirmation. Bare `/config` is shorthand for `/config show`. See [CLI frontend configuration](/configuration/frontend-cli#tui-prompt-completion-and-history) for TUI feedback and path completion, and the [daemon guide](/presets/daemon) for remote command access. |
| `/new [title]` | Create a session with an optional title and focus it. |
| `/sessions` | List known sessions and show which one is focused. |
| `/switch <id>` | Focus a known session by its ID. |
| `/close`<br>`/close confirm`<br>`/close <id> confirm` | Bare `/close` prints a warning. `/close confirm` deletes the focused session; `/close <id> confirm` deletes exactly the session with that ID. The `confirm` literal is case-sensitive. Quoting does not change the decoded value: `/close "confirm"` is still the focused-session form; `/close "confirm" confirm` targets the session whose ID is `confirm`. |
| `/model`<br>`/model <provider/model[:level]> [fallbacks...]`<br>`/model fallbacks <list\|clear>`<br>`/model reset` | Show the focused session's model overrides; set its primary model with optional ordered fallbacks (omitting them uses configured fallbacks); change or clear only its fallback list; or reset both overrides to inherit `agent_runtime` defaults (`CLI-API-06`). |
| `/reload` | Reload configuration from disk and environment variables. |
| `/exit`, `/q` | Request a graceful exit; `/q` is an alias for `/exit`. |

### Command input syntax

After any leading Unicode whitespace, a line starts a slash command only when its source begins with an unquoted, unescaped literal `/` (`PROTO-API-08`). Quoting or escaping the slash does not invoke a command. Commands accept one line. Arguments are separated by Unicode whitespace outside quotes; adjacent unquoted, single-quoted, and double-quoted segments form one token. Single-quoted text is literal. Outside quotes, a backslash escapes the next character. Inside double quotes, `\"` and `\\` escape a quote and a backslash; a backslash before another character is kept literally. Empty quotes make an empty argument, while an unfinished quote or trailing escape is an error.

The parser does not run a shell or perform variable, command, wildcard, pipe, redirect, or comment processing. For example, `$HOME` remains literal text. Extra arguments are rejected rather than ignored; a command accepts additional arguments only where its listed grammar allows them. `/new` treats the remaining text as one title, including unquoted multiword titles, and `/model` accepts the optional fallback arguments shown above.

```text
/new Sprint notes
/new "Sprint notes"
/new 'Sprint $HOME'
/new "Sprint \"notes\""
  /close confirm
/close "confirm"
/close confirm
/close sess-1 confirm
/close "confirm" confirm
```

For `/close`, the explicit session ID must be followed by `confirm`; an invalid explicit target is never replaced with the focused session. The older `/close confirm <id>` order is not accepted.
When a live session is closed, `session.closed` reports only that live-state change; it does not confirm stored-data deletion. If deletion then fails, no `session.deleted` event is published. A stored-only session can be deleted without `session.closed`. The CLI changes known-session state, cached metadata, transcript, and focus only from accepted owner-published lifecycle events; `/new` focuses only on the `session.created` event correlated to that invocation. Returned IDs, `CommandOutput.content`, `is_error`, `extra`, direct results/errors, and publication receipts are inert informational data, not lifecycle evidence or triggers for follow-up actions. Plain text may still be displayed as inert output (`AGT-API-09`, `CLI-API-03`).

### Shared `/config` command

The chatbot and daemon use the same `/config` command and grammar. The daemon does not add a separate configuration-editor JSON-RPC method: use its shared command APIs. A displayed value is available only when its owner has approved that exact path for safe presentation; status is value-free, and `/config show` is not a raw configuration dump.

Accepted edits form one process-wide overlay above environment values, not a per-session or per-connection draft. A daemon caller with access to an official loopback-TCP listener, Unix socket, or stdio connection can edit this overlay and save the whole accepted batch, including changes made by other callers. These transport checks establish server-side transport provenance, not peer authentication; any process able to connect to the endpoint or drive the streams has that access.

`/config set` rejects newly supplied executable `!command` values. Existing executable string sources are still resolved during startup and reload, and may be resolved again while a `set` or `unset` candidate is built. Inspection and saving do not run the resolver; saving writes the accepted overlay to the active selected TOML file but does not reload it.

When a save preview requires confirmation, the confirmation belongs to the invoking CLI instance or daemon connection. A daemon client sends `/config save confirm` on the same connection after its warning response has been written; it sends no confirmation token. An admitted mutation's `operation_id`, if returned, is correlation data and is not a confirmation credential.

If a composition omits the configuration loader, `/config show` may display only built-in defaults explicitly attested by their owners. Status, editing, and saving are unavailable; there is no raw-snapshot fallback.

In the CLI, `/config` input is never echoed. History policy is narrower than syntax validity: path-bearing `/config show` and `/config unset` forms are persistent only when the decoded path is an exact verified safe field; otherwise they are process-only. `/config set` and malformed or ambiguous editor input are process-only. See [CLI input history and privacy](/configuration/frontend-cli#cli-input-history-and-privacy).


## Interrupts and shutdown

In the plain line-oriented CLI, `Ctrl+C` sends `SIGINT`: if a turn is running in the focused session, the CLI cancels that turn and stays open; if idle, the interrupt requests a graceful shutdown instead. In TUI mode, the default `Ctrl+C` binding first clears a non-empty draft without interrupting. When the draft is empty, it cancels the focused session's active turn, or requests graceful shutdown if idle. The preset completes checkpoint preparation and commits the checkpoint before exiting.

`/exit` (also available as `/q`), end-of-file (EOF) on stdin, and `SIGTERM` also request graceful shutdown and checkpointing. In TUI mode, the default `Ctrl+Q` binding requests the same graceful exit.

## TUI keybindings

The default bindings are:

| Key | Action |
| --- | --- |
| `Enter` | Submit the current input. |
| `Shift+Enter` | Insert a newline (`newline`); defaults to `Enter` if `submit` is set to something other than `enter` or `return`. |
| `Ctrl+C` | `clear_input` clears a non-empty draft first. If the draft is empty, `cancel_turn` cancels the focused session's active turn or requests graceful shutdown when idle. |
| `Ctrl+Q` | Request a graceful exit. |
| `Ctrl+N` | Focus the next known session. |
| `Up` / `Down` | Navigate input history; while the completion popup is open, move through candidates. |
| `PageUp` / `PageDown` | Scroll the transcript up or down. |

For a TUI-enabled build, customize these bindings in `~/.rcode/shared/config.toml` (or the explicitly selected file) under `[frontend.cli.keybindings]`:

```toml
[frontend.cli]
enable_mouse_scroll = true

[frontend.cli.keybindings]
submit = "enter"
newline = "shift+enter"
clear_input = "ctrl+c"
cancel_turn = "ctrl+c"
next_session = "ctrl+n"
scroll_up = "pageup"
scroll_down = "pagedown"
quit = "ctrl+q"
```

Key chords support single characters, `f1` through `f12`, arrow keys (`up`, `down`, `left`, `right`), and named keys such as `enter`, `esc`, `tab`, `backspace`, `delete`, `insert`, `home`, `end`, `pageup`, `pagedown`, and `space`. Add `ctrl`, `alt`, or `shift` modifiers with `+`, for example `ctrl+s` or `alt+left`. The aliases `control`, `option`, and `opt` are also accepted for modifiers. Keybindings run in two priority tiers: `clear_input` runs first and clears a non-empty draft; `cancel_turn`, `quit`, `submit`, `newline`, `next_session`, `scroll_up`, and `scroll_down` are in the second tier. Actions in the same tier must use distinct chords; chords may be shared across tiers. By default, `clear_input` and `cancel_turn` both use `ctrl+c`.

The TUI keybindings are available only when the binary is built with `--features tui`. See the [presets overview](/presets/) and [lifecycle guide](/guide/lifecycle) for shared preset behavior.

### Prompt completion and history

The TUI provides floating slash-command completions and usage hints above the prompt. Type `/` to browse commands, then press `Tab` to complete the selected candidate; after `/switch ` or `/close `, `Tab` can complete a known session ID. `/close ` also offers `confirm` for the focused-session form, and after an explicit ID it can complete the required `confirm` literal. While the popup is open, `Up` / `Down` selects candidates and `Esc` dismisses it. Use `Shift+Enter` (`newline`) to enter multi-line prompts. With the popup closed, `Up` / `Down` first move between input lines, then navigate input history and restore an unsent draft when moving past the newest entry. Each session has its own transcript, and focusing or switching sessions loads its persisted history; `PageUp` / `PageDown` browse the focused session's transcript.

Input history is separate from each session's stored conversation transcript. In both CLI modes, ordinary prompts and commands default to persistent history and submitted-input echo; `history_file` stores only inputs eligible for persistent history. `/config` inputs are never echoed. Valid `/config`, `/config show` without a path, `/config status`, and pathless `/config save` or `/config save confirm` forms may enter both histories. A path-bearing `/config show <path>` or `/config unset <path>` form is persistent only when its decoded path is an exact verified safe field; otherwise it is process-only. `/config set`, including its raw TOML value, and malformed or ambiguous editor input are process-only. Process-only inputs remain recallable during the process but are excluded from history files and checkpoints, so a sensitive live or recalled draft may still be visible to someone viewing the terminal. Terminal and operating-system echo, scrollback, and history are outside rcode's control. See [CLI input history and privacy](/configuration/frontend-cli#cli-input-history-and-privacy) for import, recovery, and `/config save` details.

On TUI startup, `rcode` enables Kitty keyboard disambiguation (`DISAMBIGUATE_ESCAPE_CODES`), so terminals supporting the Kitty keyboard protocol—such as Kitty, Ghostty, WezTerm, Alacritty, iTerm2 with CSI-u, and Windows Terminal—can distinguish `Shift+Enter` from `Enter`. If your terminal or multiplexer does not forward modified `Enter` chords (for example, macOS Terminal.app or `tmux` without `extended-keys`), rebind `submit` (for example, `submit = "ctrl+s"`), which automatically defaults `newline` to `"enter"`, or set an explicit chord for `newline`.

Mouse-wheel transcript scrolling is optional and disabled by default. Set `enable_mouse_scroll = true` in `[frontend.cli]` to enable it; the setting hot-reloads.

For optional terminal-native mouse selection examples, see [Terminal-native mouse selection](/configuration/frontend-cli#terminal-native-mouse-selection).
