# Configuration Virtual Files (`config://`)

Use these tools against `config://`; follow each tool's advertised schema, including required fields such as `description` when listed.

```text
read({"path":"config://groups/"})
read({"path":"config://groups/config_loader"})
read({"path":"config://definitions/config_loader.watch_enabled"})
read({"path":"config://values/config_loader.watch_enabled"})
```

Only if the user asks to enable watching and the current literal is `false`, choose ONE of the following, not both.

Replace-mode edit:

```text
edit({"path":"config://values/config_loader.watch_enabled","old_string":"false","new_string":"true"})
```

Full-value write (mode-independent):

```text
write({"path":"config://values/config_loader.watch_enabled","content":"true"})
```

- Routes are lowercase and case-sensitive. Keys are exact canonical TOML dotted keys; quote segments with double quotes unless ASCII alphanumeric, `_`, or `-` (e.g. `providers."a.b"`). No whitespace, single quotes, percent-decoding, or trailing dots.
- `config://groups/` (trailing slash required) returns sorted public `{key,path,description}`. `config://groups/<prefix>` matches whole decoded segments; unknown prefix returns `[]`.
- `config://definitions/<key>` returns `key`, `path`, `description`, and `syntax` (`null` if none); unregistered keys return no entry. Metadata omits values, defaults, examples, and configured dynamic members; `key_completion: "configured_ids"` is only an opt-in, not a list.
- Inspect `InputSyntax` live: for loaded `tool_runtime.virtual_files`, follow `config://definitions/tool_runtime.virtual_files`, then `syntax.items` (`object`) → `syntax.items.fields` → the `action` field's `enum` values. Syntax is only a shape hint.
- `config://values/<key>` returns one released canonical TOML literal and stable version, possibly a default or pending value. Only exact declared keys have `config://values/<key>` routes; unknown, withheld, unproven, or command-derived values are unavailable.

Edit fields follow the active `tool_runtime.edit_mode` and schema: `replace` uses `path` with `old_string`/`new_string` (or `edits`); `patch` uses `path` + `edits`; `apply_patch`, `hashline`, and `sloppy` use `input` or `_input`. `write` uses `path` + `content` and replaces the whole value. Strings include TOML quotes. Submit one nonexecutable TOML value—not an assignment, table header, or `!command`; read first so `old_string` matches the current literal.

- `Sensitive`, `Credential`, and enclosing aggregates are write-only: no read/edit, even with approval. Blind `write` withholds content and gives generic status; secrets still enter tool-call history, so use `/config set` when confidentiality matters.
- `config://values/<key>` supports whole-value replacement only; `Delete`, `Move`, and metadata writes are rejected. Do not edit TOML via disk tools or shell.
- Unmatched metadata reads default `Allow`; values and writes/edits default `Ask`. Explicit rules match first; `Deny` stops before the provider. Approval never bypasses provider restrictions.
- Version tokens are managed internally by tools and may not be shown to the model. On stale-version errors, retry through the normal tool flow; never force-overwrite or read a write-only secret.
- Writes/edits affect the shared temporary overlay, not TOML. Restart-required settings may be writable and report pending until restart. Only selector-managed keys (`config_loader.path`, `config_loader.env_prefix`, and ancestors) have no `config://values/<key>` route. Persistence requires explicit `/config save`; otherwise changes disappear on restart. `watch_enabled` is hot; edits missed while disabled are not replayed.
