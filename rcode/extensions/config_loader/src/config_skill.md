# Configuration Virtual Files (`config://`)

Use these tools against `config://`; follow each tool's advertised schema, including required fields such as `description` when listed. Never edit `.rcode/config.toml`, `.rcode/config.local.toml`, or the global TOML file with disk tools or shell, and never pass a directory path inside a `config://` URI.

## 1. Discover keys, static scope, syntax, and owner guides

```text
read({"path":"config://groups/"})
read({"path":"config://groups/config_loader"})
read({"path":"config://definitions/frontend.status_bar"})
read({"path":"config://guides/frontend.status_bar"})
```

- `config://groups/` (trailing slash required) returns a deterministic JSON array of `{key,path,description}` sorted by canonical path and key name. `config://groups/<prefix>` matches whole decoded path segments (the exact prefix and its descendants); an unmatched prefix returns `[]`. `groups` items never carry `scope`.
- `config://definitions/<key>` returns `key`, `path`, `description`, `scope`, and `syntax` (`null` when no hint is declared), plus `guide_uri` when the owner attached a static guide or declared public guide sources; unregistered keys return no entry. It is pure static verified metadata: it never returns configured values, defaults, examples, or source flags.
- `"scope":"global"|"workspace"` is the field's static `FieldScope` declaration opt-in, NOT a workspace trust grant and NOT a lookup target or current value scope. `"scope":"workspace"` means the owner declared that field eligible to receive workspace project layers; it does not mean the field is currently granted, overridden, or trusted.
- `syntax` is a static `InputSyntax` shape hint (inspect live `config://definitions/tool_runtime.virtual_files` fields such as `action` for enum values). It never closes open selectors or replaces owner validation.
- When `guide_uri` (`config://guides/<key>`) is present, follow it before composing unfamiliar domain syntax. Guides append deterministic, escaped public guide sources appendices from public Protocol metadata (status variables, visible tool names, and registered virtual-file prefixes). Appendices are public discovery metadata only: they never authorize, close selectors, or embed configured values.

## 2. Global temporary reads and writes (`GlobalTemp`)

Global value and batch routes are `config://global/values/<key>` and `config://global/batch`. The retired legacy unscoped value and batch routes no longer exist and are unrecognized unknown routes; never retry them, and never rely on an alias or redirect.

```text
read({"path":"config://global/values/config_loader.watch_enabled"})
edit({"path":"config://global/values/config_loader.watch_enabled","old_string":"false","new_string":"true"})
write({"path":"config://global/values/config_loader.watch_enabled","content":"true"})
write({"path":"config://global/batch","content":"[config_loader]\nwatch_enabled = true\ndebounce_ms = 200\n"})
```

- Only if the user asks to enable watching and the current literal is `false`, choose ONE of edit or write above, not both. Only use one global batch write when the user explicitly asks to set both settings together.
- `config://global/values/<key>` reads the released root `Effective` safe projection (released pending value when disclosed, otherwise released effective/default, rendered as one canonical TOML literal). Read `feedback.data.effective_origin` (`"global"`, `"workspace"`, or `"mixed"`) when present as observational provenance only.
- Global `Write` and `Edit` stage `set` replacement semantics into process-root `GlobalTemp` (the single shared temporary overlay at the top of the root global merge), never into TOML directly and never into project overlays. `GlobalTemp` is process-local and survives reloads until restart or explicit save.
- Persistence of `GlobalTemp` is ONLY explicit global save (`/config save`), which covers all accepted global overlay entries as one all-or-nothing plan with warnings/confirmation and writes only the active global TOML file (it never creates a missing global file). Restart-required settings report restart pending until restart. `watch_enabled` is hot; edits missed while disabled are not replayed.

## 3. Workspace project reads and writes (project `Temp`)

Project routes are `config://project/shared/values/<key>`, `config://project/local/values/<key>`, `config://project/shared/batch`, and `config://project/local/batch`.

```text
read({"path":"config://project/shared/values/<key>"})
read({"path":"config://project/local/values/<key>"})
write({"path":"config://project/local/values/<key>","content":"\"value\""})
write({"path":"config://project/shared/batch","content":"[section]\nkey = \"value\"\n"})
```

- Target workspace resolution: project routes bind exclusively to the trusted caller invocation's bound live Session canonical persisted working directory. Never pass a directory in the URI or tool arguments; never assume parent-directory, Git-root, or ambient process cwd inheritance. If the Session has no canonical cwd or no exact active workspace projection, project routes fail closed.
- Project `values` Read and `Edit` preimage return the merged value THROUGH that route's project `Temp` cutoff, excluding higher layers — not the unrestricted workspace winner and never root global state:
  - `local` cutoff merges Local project `Temp` and every lower eligible layer (Local extension, local TOML file, Shared project `Temp`, Shared extension, shared TOML file, global extension, and prior global lower layers), excluding only higher Global `Temp`.
  - `shared` cutoff merges Shared project `Temp` and lower layers (Shared extension, shared TOML file, global extension, and prior global lower layers), excluding higher Global `Temp` and higher Local `Temp`/Local extension/local TOML file.
  - Consequently a project `values` literal can differ from the live full-workspace winner. Read `feedback.data` on every project `values` Read:
    - `target` (`"project_shared"` or `"project_local"`) always names the exact addressed project `Temp` bucket.
    - `shadowed_by_higher` (`true`/`false`, omitted only when provenance is unproven) warns when excluded higher layers (Global `Temp`, plus for a `shared` target also Local `Temp`/Local extension/local TOML file) override or mask the cutoff value in the live workspace. Warn the user when `shadowed_by_higher` is `true`: the live workspace winner is governed by those higher layers even though the target `Temp` literal was read or written.
    - `effective_origin` (`"global"`, `"workspace"`, or `"mixed"`) is included when the released cutoff row's origin is known and omitted when withheld. Origin never grants access or bypasses restrictions.

## 4. Value grammar, sensitivity, authorization, and tokens

- `values` `Put` text is exactly ONE nonexecutable TOML value expression — not `key = value`, a table header, or multiple statements. Executable `!` strings are rejected (escaped `\!` stays literal); escape a literal leading `!` as `\!`. Strings include TOML quotes. Replacement is `set` semantics, not deep merge: replacing an aggregate replaces its whole subtree.
- `batch` is Write/`Put` only (`Read`, `Edit`, `Delete`, and `Move` are rejected). It accepts one nonempty TOML document of exact registered public keys from `config://groups/`: table segments group keys, each registered key consumes its whole value, and unknown branches, unregistered leaves, empty grouping tables, selector targets (`config_loader.path`, `config_loader.env_prefix`, and their ancestors are rejected everywhere on `config://`), and executable `!` strings are rejected. Batch stages every entry on ONE copy of the addressed bucket, validates once, accepts nothing on failure, and returns blind `content_withheld: true` with `feedback: None`.
- `Sensitive`, `Credential`, and their enclosing/containing aggregates are write-only: `Read` and `Edit` are rejected even under explicit Allow or approval. Blind `Write` preimage returns empty text plus a metadata-only token without reading or revealing existence or value; `Missing` expectations are never accepted. Blind write results withhold values and return generic status; submitted text can remain in tool-call history, so prefer `/config set` for confidential global values. For project writes, prefer trusted targeted project editor entry points when history confidentiality matters. `Delete` and `Move` are unsupported on `values`; metadata routes are read-only.
- Default authorization (`default_action`): `Allow` only for valid canonical `groups`/`definitions`/`guides` `Read` requests; `Ask` for every `global/values`, project `values` (INCLUDING project `values` `Read`), global/project `batch`, every Write/Edit, and every malformed or unknown route. Batch is authorized independently as one cross-field Write; individual `values` rules are never evaluated for a `batch` write. Explicit user `Allow`/`Deny`/`Ask` policy rules always take precedence over defaults, and approval never bypasses provider content, write-only, target, or grant checks.
- Version tokens are opaque, epoch-scoped, and bound to the exact route, target workspace and project file (`Global` vs exact `canonical_cwd` plus `Shared`/`Local`), key, and intent kind (shared `Read`/`Edit` readable token vs distinct blind `Write` token; `Edit` also requires a proven readable projection). Cross-workspace, cross-route, or cross-intent token reuse fails as a conflict without mutation. On stale-version or conflict errors, re-read the exact same route with the same intent and invocation scope to obtain a fresh token and retry; never force-overwrite or read a write-only secret.

## 5. Flat project permission matrix and `FieldScope`

Project load, stage, read, and save apply one FLAT matrix — never base-plus-child stacking — AND require verified `FieldScope::Workspace` declaration opt-in on the target field (or its declared enclosing field; undeclared paths and default `FieldScope::Global` fields are never project-writable even for `values`):

- Ordinary fields outside `skills.items` and `mcp.servers` require `config.shared` (Shared target) or `config.local` (Local target).
- Paths inside `skills.items` require `config.shared.skills` or `config.local.skills` standalone — base `config.<S>` is NOT required.
- Paths inside `mcp.servers` require `config.shared.mcp` or `config.local.mcp` standalone — base `config.<S>` is NOT required.
- A mixed multi-subtree `batch` or save plan requires ONLY the union of row grants for the gated subtrees actually written (e.g. ordinary + `skills.items` needs `config.<S>` plus `config.<S>.skills`, without `.mcp`).
- `config.shared.execute` / `config.local.execute` governs ONLY resolving pre-existing TOML `!command` expressions inside already-authorized regions. It never grants load/read/stage/write/save by itself, and project `Temp`/`config://` inputs can NEVER introduce executable `!` strings.
- Configuration edits, overlays, virtual-file writes, and model text can NEVER grant, create, or elevate `/trust` permissions. Only the trusted user `/trust` flow changes trust grants.

## 6. Project `Temp` buckets vs `GlobalTemp` and targeted persistence

Each workspace owns TWO separate in-memory project `Temp` buckets (`Shared` and `Local`), completely separate from `GlobalTemp` and from every other workspace and each other:

- Accepted project `values`/`batch` writes stage immediately and take effect LIVE in that workspace's isolated projection (never root global config or sibling workspaces, and never root `propose_reload`). Project commit feedback uses `"status":"accepted"`, `"target"`, and workspace `"revision"` (plus cutoff `"value"`, `"effective_origin"`, and `"shadowed_by_higher"` only for proven ordinary readable values) — never a fake global reload or restart `"pending"` claim.
- Project `Temp` entries survive external create/modify/replace/delete of the project TOML files and are merged above those file layers. Revoking a region's trust grant promptly excludes AND drops the revoked project `Temp` entries from the live projection, so re-granting never silently revives them.
- Project `Temp` entries persist ONLY through targeted project save (`save_project`, or `/config save --target project-shared` / `project-local`). That save plans over the whole selected bucket and writes ONLY that workspace's `.rcode/config.toml` or `.rcode/config.local.toml` (creating the file/`.rcode` directory when needed). It enforces plaintext/mask, one-shot confirmation, and external byte-conflict checks, never touching GlobalTemp or sibling files. Global `/config save` (no `--target`) persists only GlobalTemp and never creates a missing global file.

## 7. Scoped `/config` commands, trust, and domain `ws-` sources

Prefer `/config` over VFS writes for user-directed command edits or when confidential text should stay out of tool-call history. Put `--target` before the raw TOML value in `set`:

```text
/config show --scope workspace [path] [options]
/config status --scope workspace
/config set --target project-shared <path> <raw TOML>
/config set --target project-local <path> <raw TOML>
/config unset <path> --target project-local
/config save --target project-shared
/config save confirm --target project-shared
```

- `--target` accepts only `project-shared` or `project-local`; bare `shared`/`local` are invalid. There is no `--workspace` option and no directory argument on `/config`. Place `--target` before the raw TOML value in `set` so raw remainder text stays exact.
- Workspace identity for `--scope workspace` and every `--target` comes solely from trusted `ctx.session_id` and that Session's canonical persisted `cwd` — never command paths, Git roots, or process cwd. Missing/unresolvable Session cwd or no active projection returns private unavailable feedback before editor admission (no `operation_id`, no global fallback).
- `--scope global|workspace` is valid only on `show` and `status` and selects the read `ConfigScope` (`global` default). It never redirects writes: omitting `--target` always edits/saves GlobalTemp. Project mutations additionally require `FieldScope::Workspace` and the matching flat region grant.
- `show` `--source project-shared` / `project-local` match their three project `SourceFlags` (file, extension, temporary overlay), never global `temporary-overlay`. `--effective-origin global|workspace|mixed` filters `row.effective_origin` independently of `--origin true|false`. Row labels include all six exact `project-shared-file`, `project-shared-extension`, `project-shared-temporary-overlay`, `project-local-file`, `project-local-extension`, and `project-local-temporary-overlay` names.
- `save confirm` binds the exact caller, attached `SessionId`, `ProjectFile`, and token. Repeat the identical `--target` on the same Session; omitted/wrong `--target` or changed/absent Session returns private mismatch feedback WITHOUT consuming the token or clearing the armed generation. Never rebuild or re-preview on mismatch. Plain `save confirm` (no `--target`) confirms only a global preview.
- Project save receipts name `project shared` or `project local` and report `ProjectSaveOutcome` revision on `Saved`; a durable-saved-but-unpublished outcome has no new revision. Neither claims a global reload. Project mutation notices publish only on the exact Workspace Scope (CLI focus-scoped; daemon `{workspace_session_id, events}` selector); global notices stay root/global.
- `/trust` is a user-only ordinary `SharedCommand` (CLI interactive slash input, daemon `command.execute`), never callable by model text, tools, VFS, or config. Syntax: `/trust`, `/trust list`, `/trust grant <permission> [directory]`, `/trust revoke <permission> [directory]`. Wildcards expand ONLY at `/trust` grant/revoke time; stored grants are concrete IDs. Project settings and overlays never grant or elevate `/trust` permissions.
- Project `skills.items` and `mcp.servers` are NOT in Loader's collapsed effective snapshot: their owners read authorized project layer snapshots, require standalone `.skills` or `.mcp` grants (`config.shared.skills`/`config.local.skills` or `config.shared.mcp`/`config.local.mcp`), and apply `ws-` IDs before domain merge. `ws-` is identity only, never proof of trust.
- Project inline skills become `ws-<key>` skill IDs (no workspace directory scanning); global literal IDs always win collisions and project `ws-` skills never shadow globals. Lazy `skill://` reads and activation re-check Session cwd, projection revision, layer snapshot identity, and live `.skills` grant.
- Project MCP servers become `ws-<key>` server IDs (total ≤64 bytes) and start OFF per workspace and identity digest. Enable/disable ONLY via user `/mcp enable ws-<id>` or `/mcp disable ws-<id>` with a live attached Session selecting the workspace; loading/trust grants never auto-enable. Model-facing project tool names are exact `ws-<raw_tool_name>` (discovery, policy, approvals; global names win collisions), while wire `tools/call` and HTTP `Mcp-Name` send the pinned raw remote name.
