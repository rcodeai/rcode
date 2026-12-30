# Configuration Virtual Files (`config://`)

Use these tools against `config://`; follow each tool's advertised schema, including required fields such as `description` when listed.

Discover matching keys and their definitions, then read an attached usage guide before composing unfamiliar domain syntax:

```text
read({"path":"config://groups/"})
read({"path":"config://groups/config_loader"})
read({"path":"config://definitions/frontend.status_bar"})
read({"path":"config://guides/frontend.status_bar"})
read({"path":"config://values/frontend.status_bar"})
read({"path":"config://values/config_loader.watch_enabled"})
```

`config://definitions/<key>` returns `key`, `path`, `description`, `syntax`, and `guide_uri` when the owner attached static guidance or declared public guide sources. When `guide_uri` is present, follow it (for example `config://guides/frontend.status_bar`) before editing settings whose grammar, precedence, interactions, or lifecycle are not clear from the definition and syntax alone. `frontend.status_bar` is an array of status template strings, such as `["{turn_status}", "config v{config_version}"]`.

Use `config://values/<key>` for one setting and `config://batch` to write several registered settings atomically in one call. Batch is write-only; use `Read` on `values`, `groups`, `definitions`, or `guides` to inspect settings.

Only if the user asks to enable watching and the current literal is `false`, choose ONE of the following, not both.

Replace-mode edit:

```text
edit({"path":"config://values/config_loader.watch_enabled","old_string":"false","new_string":"true"})
```

Full-value write (mode-independent):

```text
write({"path":"config://values/config_loader.watch_enabled","content":"true"})
```

Only if the user explicitly asks to set BOTH `config_loader.watch_enabled` and `config_loader.debounce_ms` in one call, use one grouped write:

```text
write({"path":"config://batch","content":"[config_loader]\nwatch_enabled = true\ndebounce_ms = 200\n"})
```

- Routes are lowercase and case-sensitive. Keys are exact canonical TOML dotted keys; quote segments with double quotes unless ASCII alphanumeric, `_`, or `-` (e.g. `providers."a.b"`). No whitespace, single quotes, percent-decoding, or trailing dots.
- `config://groups/` (trailing slash required) returns sorted public `{key,path,description}`. `config://groups/<prefix>` matches whole decoded segments; unknown prefix returns `[]`.
- `config://definitions/<key>` returns `key`, `path`, `description`, `syntax` (`null` if none), and optional `guide_uri`; unregistered keys return no entry. `config://guides/<key>` returns the owner Markdown usage guide, or no entry when absent or unregistered. When the owner declares public guide sources, deterministic Markdown/terminal-escaped appendices of public registry metadata follow the static guide: registered status variable keys, kinds, demands, and descriptions; visible registered tool names; and registered public virtual-file prefixes. Appendices are complete, separate from the static guide length limit, public metadata only, and never authorize or close open selectors. `groups` and `definitions` omit values, defaults, examples, and configured dynamic members; guide bodies are pure documentation with clearly labeled synthetic examples and never live settings, secrets, or current session, role, model, provider, or preset identifiers. `key_completion: "configured_ids"` is only an opt-in, not a list.
- Inspect `InputSyntax` live: for loaded `tool_runtime.virtual_files`, follow `config://definitions/tool_runtime.virtual_files`, then `syntax.items` (`object`) → `syntax.items.fields` → the `action` field's `enum` values. Syntax is only a shape hint.
- `config://values/<key>` reads one declared safely readable setting as a released canonical TOML literal and stable version, possibly a default or pending value. Unknown, withheld, unproven, or command-derived values are unavailable to `Read` and `Edit`. Blind `write` accepts any valid canonical key path, including ordinary, write-only, unknown, or unregistered keys, subject to validation; its preimage is empty text plus a metadata-only token.
- `Sensitive`, `Credential`, and enclosing aggregates are write-only: `Read` and `Edit` are rejected even with approval. Blind `write` withholds content and returns generic status; submitted text can remain in tool-call history, so use `/config set` when confidentiality matters.
- `edit` requires a safely readable declared key and its current literal. Edit fields follow the active `tool_runtime.edit_mode` and schema: `replace` uses `path` with `old_string`/`new_string` (or `edits`); `patch` uses `path` + `edits`; `apply_patch`, `hashline`, and `sloppy` use `input` or `_input`. `write` uses `path` + `content`, is blind, and replaces the whole value. Strings include TOML quotes. Submit one nonexecutable TOML value—not an assignment, table header, or `!command`; escaped `\\!` remains literal.
- Replacement is `set` semantics, not a deep merge: writing an aggregate, table, or array replaces its entire value and subtree in the shared temporary overlay. Target exact keys when changing one setting. Overlapping ancestor and descendant overlay entries are resolved on save, and save covers every accepted overlay entry.
- `config://batch` is Write only; `Read`, `Edit`, `Delete`, and `Move` are rejected. It is authorized independently as one cross-field Write (default `Ask`); individual `values` rules are not evaluated. It accepts one nonempty TOML document using exact registered keys from `config://groups/`.
- In a batch document, table segments group keys; each registered key is stopped at and its whole value, including arrays or tables, is replaced as one entry. Unknown branches, unregistered leaves, empty grouping tables, selector targets, and executable `!` strings are rejected.
- Batch stages all entries on one overlay copy, proposes the final candidate once, accepts nothing on rejection, and succeeds blindly with only a new batch token.
- `config://values/<key>` supports whole-value replacement only; `Delete`, `Move`, and metadata writes are rejected. `config_loader.path`, `config_loader.env_prefix`, and their ancestors are rejected on every virtual route; use startup configuration sources. Do not edit TOML via disk tools or shell.
- Validation failures keep the active configuration unchanged. Re-read the definition (and its guide) and match the declared syntax and constraints before retrying; for the owner's actionable diagnostic, use `/config set` in the CLI.
- Unmatched metadata reads for valid `groups`/`definitions`/`guides` routes default `Allow`; all `values` and `batch` access and all writes/edits default `Ask`. Explicit rules match first; `Deny` stops before the provider. Approval never bypasses provider restrictions.
- Version tokens are managed internally by tools and may not be shown to the model. On stale-version errors, re-read the target with the same intent and retry through the normal tool flow; never force-overwrite or read a write-only secret.
- Writes/edits/batch affect the shared temporary overlay, not TOML. Restart-required settings may be writable and report pending until restart. Persistence requires explicit `/config save`, which covers all accepted overlay entries as one all-or-nothing plan with warnings and confirmation; otherwise changes disappear on restart. `watch_enabled` is hot; edits missed while disabled are not replayed.
