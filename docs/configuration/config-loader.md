---
title: Configuration Loader
description: Choose the TOML file and control automatic and manual configuration reloads.
---

# Configuration loader

The loader selects the TOML file at startup, merges it with preset, environment, and owner-scoped extension settings, and can reload the selected file while rcode is running. The chatbot and daemon presets include the loader; the minimal preset does not read TOML or rcode configuration environment overrides by default.

The shared `/config` command is registered separately by the optional `rcode-config-command` extension; the Loader does not register it, and frontends do not synthesize it. The standard chatbot and daemon include both components.

With the command extension but no Loader, `/config show` can display only owner-attested built-in defaults; status, editing, saving, and reload are unavailable. A custom composition without the command extension has no `/config` command (`CCM-API-01`).

With no path selector, the default is `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default data root `~/.rcode`). On Unix the default root uses `$HOME`; on Windows it uses `%USERPROFILE%`.

Selection happens before TOML is read, in this order:

1. `RCODE_CONFIG`
2. fixed bootstrap `RCODE__CONFIG_LOADER__PATH`
3. `config_loader.path` in preset-initial overrides
4. `config_loader.path` in `PresetDefaults`
5. the default `<DataRoot>/shared/config.toml`

Empty values for the first two environment selectors count as unset and fall through; an empty preset-supplied path is invalid rather than a fallback.

The data root is selected by bootstrap before configuration sources are prepared: `--data-dir` > `RCODE_DATA_DIR` > an injected `DataRoot` > `<home>/.rcode`. It is not a configuration field or path selector. `RCODE_CONFIG`, `RCODE__CONFIG_LOADER__PATH`, and preset paths remain authoritative regardless of the selected root. An explicit root that conflicts with an injected root fails startup.

On chatbot/daemon startup, the loader creates the default file's parent directories and writes a comment-only starter only when using that default and the file is missing. If no root or home is available, or creation fails, it warns and continues without TOML. The loader is restart-only for root changes and reloads the same active file.

Explicitly selected files are never auto-created and fail startup if missing or unreadable. Reload never creates a missing file and keeps reading the active file; a changed selected path remains restart-pending until restart.

The `[config_loader]` table supports partial TOML overrides. Omitted values keep their defaults.

<ConfigSectionTable section="config_loader" />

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

The selected TOML file must not contain a `config_loader.path` value. Attempts to set `config_loader.env_prefix` through a normal structured environment override (for example `RCODE__CONFIG_LOADER__ENV_PREFIX`) are rejected.

Because `env_prefix` controls bootstrap environment parsing, it may be supplied only by TOML or preset configuration (`PresetDefaults` or preset initial overrides), not by an environment or extension override. See [extension-provided configuration](#extension-provided-configuration) for the protected bootstrap fields.

## Resolving string values with commands

`LowerConfig::layer` and `LowerConfig::merged` expose original raw source values. Reading them never executes `!command` or unescapes `\!`, even when the inspected string is masked in the completed candidate. They are not a resolved configuration view.

When the Loader builds a candidate, it merges its applicable sources—preset defaults, TOML, preset-initial overrides, structured `RCODE__*` overrides, accepted extension contributions, and the process-root temporary overlay—then resolves winning string leaves beginning with `!` through the platform shell (`sh -c` on Unix or `cmd /C` on Windows).

This includes strings nested in objects or arrays. A leading `\!` is unescaped to a literal `!`.

`config_loader.path` and `config_loader.env_prefix` are bootstrap settings and are not command-resolved.

Resolution runs during startup and full reloads, and when ordinary `/config set` or `/config unset` builds a candidate. Runtime extension batches do not re-run `prepare_sources` or re-execute unchanged active command expressions; newly exposed source expressions use the Loader's normal resolution policy.

Resolved output is kept in the accepted configuration snapshot and is never written back to raw source layers. Inspection, saving, and lower-source reads never run this resolver. Extension contributions must be plain configuration data: newly supplied executable `!` expressions are rejected recursively rather than executed.

Commands have a 10-second timeout and no stdin. An empty command (`!` or `!   `), spawn failure, non-zero exit status, timeout, or invalid UTF-8 stdout rejects startup or the candidate. Rejected reloads keep the last accepted configuration and lower-source view. Errors and logs must not include command text, stdout, stderr, or raw values.

To use a literal string beginning with `!`, prefix it with `\!`. TOML basic strings need an escaped backslash, while TOML literal strings preserve it:

```toml
some_string = "\\!literal"
another_string = '\!literal'
```

Both values are read raw as `\!literal`; the Loader unescapes them to `!literal` when it builds a candidate, without executing a command. The same `\!` escape applies to structured `RCODE__*` overrides. `config_loader.path` and `config_loader.env_prefix` are resolved before normal configuration merging, so they do not run `!command`.

## Reloading safely

A reload can be triggered by a watched file change when `watch_enabled = true`, `SIGHUP` on supported Unix systems, the chatbot's `/config reload` command, or the daemon's `config.reload` JSON-RPC method.

`/config reload` is the shared explicit reload action and `/reload` is not an alias or command; the daemon's direct `config.reload` RPC remains unchanged.

Disabling the watcher does not disable these explicit triggers. See the [chatbot commands](/presets/chatbot) and [daemon JSON-RPC reference](/presets/daemon) for their reload interfaces.

Each reload reads the selected file and current environment overrides again. If the TOML cannot be read or parsed, or a candidate fails configuration validation, rcode rejects that candidate and keeps the last valid active configuration. The watcher continues running. A rejected candidate reports the owner's actionable `ConfigDiagnostic` (field or rule label and fix, never raw values) once to all subscribers in `config.reload.failed`, `operation.message`, and private feedback.

A valid change to `path` is restart-pending: it does not switch the file being read or watched until the process restarts.

For `/config show [path] [options]`, the optional path selector filters verified registered keys by complete decoded path-segment prefix, includes the exact key and all registered descendants, and accepts one optional trailing separator outside quotes for inspection only.

Show output groups rows by TOML parent section with escaped keys and effective values on assignment lines, leaving one blank line after each group heading and between protected TOML sections; scalar assignments stay consecutive.

Tables and arrays of tables in an assignment or annotation are replaced with unnumbered `<table>` and `<array of tables>` markers.

They are followed by nested Markdown blockquotes (one additional level per descent) containing full escaped TOML section paths and one `[[path]]` section per table-array element in order, labeled with the view (`effective`, `default`, `pending`, or `origin`) and only independently proven source flags.

Scalar arrays stay inline and empty collections are preserved.

Private inspection opts into `Presentation.quote_blocks = true`: leading `> ` markers stay in plain content and RPC, styled clients may render bars, and the boolean is omitted from wire JSON when false.

Styling uses muted blue-gray headings, bold lavender keys, green strings, orange numbers, purple booleans, subdued values, and gray `(default: …; apply: …; source: …)` annotations, distinguishing apply and source in blue tones.

`pending` (the accepted desired value for an admitted restart difference) and `origin` (the next lower supplying layer's value, omitting implicit built-in defaults and absent layers) are private inspection annotations shown only when applicable.

Withheld and absent values stay withheld or absent rather than being replaced by synthesized defaults.

Settings are public by default inside each owner's declared typed schema; an explicit hide masks a named field or an entire subtree.

Declared hidden names and unrecognized paths are grouped under `Protected settings`. Leaf names are shown as `key = <hidden>` under their TOML parent section, while an opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

`/config status` is value-free: it lists only authorized public names and their visible counts for pending restart-required paths, unsaved overlay entries, and saved-but-masked entries, with a fixed notice independent of hidden membership and no expansion of hidden or dynamic names.

Its source-participation hint is generic (`none`, `present`, or `unknown`) and includes no source name, path, or value. Unknown provenance is reported as `unknown`, not `none`.

For `/config set`, completion offers only owner-approved static syntax hints—booleans, paired quotes, explicitly allowed quoted enum choices, and matching array brackets with element suggestions—placing the cursor inside empty pairs; it never returns actual configured values or invokes callbacks.

See the [CLI frontend configuration](/configuration/frontend-cli#tui-prompt-completion-and-history) and [daemon guide](/presets/daemon) for details.

### Filtering `/config show`

`/config show` accepts six independent, non-repeatable classification options with single-token values, in any order alongside the optional path: `--source`, `--apply`, `--pending`, `--origin`, `--default`, and `--effective-origin`. Separately, `show` and `status` accept non-repeatable `--scope global|workspace` (default `global`). Missing values, unknown or duplicate options, and invalid values are rejected.

| Option | Accepted values |
| --- | --- |
| `--source` | `built-in-default`, `preset-default`, `file`, `preset-override`, `environment-override`, `extension-override`, `temporary-overlay`, `project-shared`, `project-local` |
| `--apply` | `immediate`, `next-use`, `next-turn`, `new-session`, `restart`, `owner-defined` |
| `--pending`, `--origin`, `--default` | `true`, `false` |
| `--effective-origin` | `global`, `workspace`, `mixed` |
| `--scope` (`show`/`status` only) | `global`, `workspace` |

The optional path filters verified registered keys by complete decoded segment prefix, including the exact key and registered descendants, with one optional trailing separator outside quotes. The path and every specified option combine with AND over one authorized presentation batch before grouping. `--apply` matches the timing variant, with `owner-defined` matching every owner-defined timing.

`--source` matches only effective `row.source` flags, never auxiliary pending/origin source flags. The seven global values test their matching global boolean: `file`, `extension-override`, and `temporary-overlay` are global-only, and `temporary-overlay` tests only process-root Global `Temp`. `project-shared` matches any of `project_shared_file`, `project_shared_extension`, or `project_shared_temporary_overlay`; `project-local` matches the three `project_local_*` booleans.

Row source labels include the six exact project labels `project-shared-file`, `project-shared-extension`, `project-shared-temporary-overlay`, `project-local-file`, `project-local-extension`, and `project-local-temporary-overlay` alongside the existing global labels. Removed `session-override` and `agent-override` values are invalid.

`--effective-origin global|workspace|mixed` matches only rows whose `row.effective_origin` is disclosed and equal to that value; withheld origins match neither. It intersects independently with `--source` and all other filters. Per-row annotations show the fixed `effective_origin` label `global`, `workspace`, or `mixed` when disclosed (omitted when withheld, never defaulted). Boolean `--origin true|false` still tests presence of the next-lower `origin` value.

For `--pending`, `--origin`, and `--default`, `true` matches known disclosed presence, including a displayed `false` value; `false` matches known absence. A withheld classification matches neither. `--apply restart` filters restart timing, whereas `--pending true` filters only rows with an admitted, disclosed pending restart value. `pending` is an accepted desired value, not the timing policy.

`--scope workspace` selects `ConfigScope::Workspace` for `show`/`status` inspection or completion, bound exclusively to the attached Session's canonical persisted working directory from trusted ingress `ctx.session_id`. It never changes global write targets. Without a resolvable Session directory or active workspace projection, it returns fixed private unavailable feedback before editor admission with no global fallback.

Only released presentation rows are matched; filters never inspect raw values, displayed text, or ancestors. Filtered output excludes protected entries and unclassified nested-member results, omits empty sections, and returns one value-free no-match message without hidden counts or reasons. Unfiltered output keeps `<hidden>` and `<withheld>` markers.

Examples of combined filters:

```text
/config show llm_providers.providers --source file --apply next-use
/config show --source environment-override --origin true --default true agent_runtime
/config show --scope workspace --source project-local --effective-origin workspace context_management
/config show agent_runtime.temperature --source project-shared
```

## Scoped writes, project saves, and workspace layers

`/config set`, `unset`, and `save` accept non-repeatable `--target project-shared` or `--target project-local`. Without `--target`, they call the global editor on process-root Global `Temp` and save the active global TOML, even when `--scope workspace` was used earlier. `--scope` never redirects writes, and `/config` never accepts `--workspace` or a directory argument. Put `--target` before the raw TOML value in `set` so the raw remainder starts cleanly.

With `--target`, writes stage in the bound workspace's separate Shared or Local project `Temp` bucket and take effect live only in that exact workspace projection. Target directory resolution uses only `ctx.session_id` from trusted ingress and the Session's canonical persisted working directory — never command paths, Git roots, parent directories, or process cwd. Missing/unresolvable Session directories or inactive projections fail before editor admission with private unavailable feedback (`operation_id` absent).

```text
/config set --target project-local context_management.threshold 0.85
/config unset context_management.threshold --target project-local
/config save --target project-local
/config save confirm --target project-local
```

Project writes require both verified `FieldScope::Workspace` declaration opt-in (on the exact or nearest enclosing declared field) and the matching flat region grant. Ordinary fields need `config.shared` or `config.local`; `skills.items` needs standalone `config.shared.skills` or `config.local.skills`; `mcp.servers` needs standalone `config.shared.mcp` or `config.local.mcp`. `config.<S>.execute` governs only pre-existing TOML `!command` resolution inside an already-granted region; new editor and VFS inputs never admit executable `!` values.

`FieldScope` (static declaration opt-in: `global` default or `workspace`), `ConfigScope` (`--scope` read lookup), and `ApplyTiming` (`immediate`, `next-use`, `next-turn`, `new-session`, `restart`, or owner-defined) are orthogonal. Declaring `FieldScope::Workspace` never changes an owner's `ApplyTiming`: `NewSession` fields still capture once into `SessionMeta` session settings at creation from the workspace lease snapshot, `NextTurn` fields pin per turn, and `NextUse` fields read per use. Process-global fields such as `config_loader.path` and `workspace_trust.*` stay `FieldScope::Global`.

Project `Temp` entries survive external project TOML create/modify/delete events and sit above project file and workspace extension layers. Revoking a region's grant promptly excludes and drops that region's project `Temp` entries from the live projection, so re-granting never silently revives them. Accepted project writes report `"status":"accepted"`, the target, and the workspace publication `revision`, never a root `propose_reload` or a fake global restart-pending claim.

For a workspace with canonical cwd `W`, the exact highest-to-lowest eligible precedence is:

`Global Temp > Local Temp > Local extension > .rcode/config.local.toml > Shared Temp > Shared extension > .rcode/config.toml > global extension > environment > preset initial > global TOML > PresetDefaults > built-in defaults`

Every project file, workspace extension, and project `Temp` layer is filtered by `FieldScope::Workspace` and current flat grants. The process-root global merge keeps `Global Temp > global extension > environment > preset initial > global TOML > PresetDefaults > built-in defaults`. Root `ConfigStore` never absorbs workspace layers, and workspace projections never emit root `config.reloaded` or advance root version/pending state.

A project `save --target ...` plans over the entire selected project `Temp` bucket and writes only `<canonical_cwd>/.rcode/config.toml` (`project-shared`) or `.rcode/config.local.toml` (`project-local`), creating the file and `.rcode` directory if needed. It never touches Global `Temp`, the other project file, or sibling workspaces. Global `/config save` writes only Global `Temp` to the active global TOML (never creating a missing global file).

Project save previews and receipts label the target `project shared` or `project local`. A `Saved` outcome reports its workspace publication `revision`; `SavedUnpublished` reports a durable file commit whose post-save rebuild did not publish a new revision, carries no revision, and never claims a global reload. External byte-conflict checks reject overwrites of concurrently changed files.

A project confirmation binds `(caller identity, attached SessionId, ProjectFile, confirmation token)`. `save confirm` succeeds only when it repeats the identical `--target` and the attached Session is unchanged; plain `save confirm` confirms only a global preview. Omitted/different `--target` or changed/absent Session returns private mismatch feedback without consuming the token or disarming the original generation, and emits no confirmation-ready re-arm. In the daemon, only the original connection after `command.confirmation_ready` can confirm its own preview.

Global editor mutations publish `operation.message` and paired `activity.completed` on the root `Scope`. Project `set_project`/`unset_project`/`save_project` notices publish only on the exact bound Workspace `Scope`: CLI renders them focus-scoped, and daemon forwards them only via the explicit `{ workspace_session_id, events }` selector. Private command replies and previews always stay with the invoking caller or connection.

## Workspace trust grants and rules

Standard chatbot and daemon presets include the optional `rcode-workspace-trust` extension (`WTR`), which solely owns the root `WorkspaceTrustGate` service, `/trust`, project instruction rules, and six `[workspace_trust]` settings. Omitting WTR (as in `minimal` or custom compositions) leaves project trust disabled with zero project file, extension, `Temp`, skill, or MCP effects. WTR stores one `DataStore` `Local` record per exact canonical workspace directory; `permission_version` is the permission catalog version, not the DataStore record `revision`.

`/trust` is an ordinary registered `SharedCommand` (like `/mcp`), never a built-in fallback: without WTR it is an unknown command. CLI reaches it only through direct interactive user slash input in Plain or TUI; daemon clients use `command.execute` (and `command.list`/`command.complete`). Model prompts or text, tool calls, hooks, VFS writes, approvals, and configuration values can never invoke `/trust` or grant trust. `session_id`, `source_id`, and `extra` provide targeting or provenance, never authority.

Trust grants remain stored in root DataStore `Local` by exact canonical path, never inside movable `<DataRoot>/workspaces/<uuid>/` storage, and are never copied, moved, or inherited by workspace or session moves. After a move to `to`, checks consult only `to`'s own grants and recheck destination trust and layer grants before any project effect; `from`'s grants stay attached to `from`. Trust revocation, `workspace_trust.enabled = false`, or losing an `.mcp` grant disables project MCP servers without deleting their stored enable records.

```text
/trust
/trust list
/trust grant <permission> [directory]
/trust revoke <permission> [directory]
```

Bare `/trust` and `/trust list` are read-only `Query` actions with no operation ID; `list` returns an in-memory pure-migrated view and performs no CAS write. Grant and revoke are `Action`s using ordinary command ingress (at most one standard ingress permit, no custom WTR permit or admission hook). Private replies and popups go only to the invoking user or connection; WTR emits no trust-result broadcast or extra `operation.message`.

`[directory]` is a Protocol `Token` parsed with normal shell-like quote decoding, so `/trust grant config.local "my workspace"` works. When omitted, it selects only the live `ctx.session_id` Session's persisted `SessionMeta.directory` — never ambient cwd, and an absent/non-live Session fails with a private error and zero writes. An explicit relative path resolves against that live Session cwd and must canonicalize to an existing UTF-8 directory; there is no parent-directory or Git-root inheritance. `m = workspace_trust.enabled = false` blocks `grant` but still allows `list` and `revoke`.

The ten flat permission IDs are `instructions`, `instructions.reference`, and `config.shared` / `config.local` each with independent `.skills`, `.mcp`, and `.execute` children. Dots never imply inheritance: bare `config.shared`/`config.local` cover ordinary project fields only, `.skills` covers `skills.items`, `.mcp` covers `mcp.servers`, and `.execute` admits `!command` only inside a region admitted by its corresponding grant. Both project TOML files and matching workspace extension overlays obey these grants.

Wildcards are accepted only on `/trust grant` and `/trust revoke` and expand at command time to concrete current IDs: standalone `*` (all ten), trailing `<prefix>.*` (prefix itself when a current ID, plus descendants, such as `config.local.*` = four IDs), and interior whole-segment `*` (such as `config.*.skills` = two IDs). Persisted records hold only sorted concrete current IDs, never wildcards, and `migrate_permissions` never re-grants IDs revoked at a prior catalog version.

`/trust` argument completion offers static permission patterns and current grant/revoke suggestions through `contextual_candidates["workspace_trust.permissions"]` in both frontends and daemon `command.complete`. Storage records that are corrupt or newer than the supported catalog version fail closed (empty effective permissions) and are never overwritten; last revoke persists `[]` rather than deleting the key. Revoke latches hide revoked IDs synchronously before storage I/O, and consumers re-check live trust `generation` so stale projections or caches cannot serve revoked values.

All six `[workspace_trust]` leaves are `FieldScope::Global` and `ApplyTiming::Immediate` (hot-reloadable from the root global configuration only; project layers can never override them):

| Path under `workspace_trust.` | Default | Rule and effect |
| --- | --- | --- |
| `enabled` | `true` | Master switch; `false` empties effective gate/prompt permissions and stamps revocations for all ten IDs while keeping stored records, blocks `grant`, and allows `list`/`revoke`; re-enable never replays revoked grants |
| `instructions.enabled` | `true` | `false` stops project rule loads and prompt rendering |
| `instructions.filenames` | `["AGENTS.md"]` | Unique plain filenames (no slashes, backslashes, controls, edge spaces, `.` or `..`); probe order |
| `instructions.max_depth` | `8` | Non-negative integer; Session root is depth 0, deeper directories prune beyond this |
| `instructions.max_reference_depth` | `4` | Non-negative integer; base file is depth 0, first reference hop depth 1, `0` disables references |
| `instructions.max_chars` | `32768` | Positive integer character budget for the whole rendered project-rules block including framing |

Project base instruction files load only with `workspace_trust.enabled`, `instructions.enabled`, and the `instructions` grant for the exact canonical `SessionMeta.directory` root. Loading is lazy: before-turn checks and post-success Session-scoped `tool.file_visited` events probe `filenames` from root depth 0 down to the visited file's directory (bounded by `max_depth`, never above root and never by a whole-project scan). Only canonical regular UTF-8 files inside root are read; losing `instructions` or disabling the switch purges caches and visited sets.

Reference syntax expands only when `instructions.reference` is also granted (`instructions.reference` alone renders nothing). A reference must stand alone on its line with at most three leading spaces and optional trailing spaces, written as `@relative/path` or `@"relative path"` (backslash-quote is the sole escape inside quotes). Four-space indented code, fenced code blocks, inline code, links, and ordinary prose mentions are ignored.

References resolve only against the Session workspace root, never the referencing file's directory, to canonical regular files inside root. Empty targets, `..` segments, absolute/drive/UNC paths, leading or embedded backslashes, colons (URIs/drives), leading `~`, controls/NUL, glob characters (`*?[]{}`), `$`, backticks, or a leading `!` are rejected — never expanded by shell, environment, glob, or VFS rules. Relative-path symlink escapes outside root are rejected or redacted.

Eligible references hop at most `max_reference_depth` (`0` disables them) and are read lazily with zero reference probes or opens when unauthorized. Resolution is depth-first (bases root-to-deep in `filenames` order, then each file's references in line order) with canonical deduplication and ancestor cycle checks. Output is `--- <relative> ---\n<text>` segments joined by blank lines and greedily packed whole within `max_chars`; oversized segments are skipped while later ones still fit.

Project rules render into the per-turn volatile prompt tail only — never canonical history, base `system_prompt`, or native continuation prefixes. Closed, coalesced diagnostics (`invalid_reference`, `reference_outside_workspace`, `reference_missing`, `reference_not_regular`, `invalid_utf8`, `reference_depth_exceeded`, `reference_cycle`, `budget_exceeded`, `limit_exceeded`) appear with safe labels only when space allows. Revocation or master disable removes future injection and invalidates stale caches; already-sent model history is not rewritten.

## Project inline skills and MCP servers

Project `skills.items` and `mcp.servers` are not collapsed into the workspace effective `snapshot()` and Loader never adds `ws-` prefixes. Their owners read authorized `ProjectShared` and `ProjectLocal` layer snapshots via `SourcedConfigReader` (never root or sibling layers) and apply namespacing and domain merges themselves. Ordinary workspace `FieldScope::Workspace` fields still merge into that workspace's isolated effective snapshot only when their region grant holds.

Project inline skills come only from inline `skills.items` under standalone `config.shared.skills` or `config.local.skills` — there is no workspace skill-directory scanning and no global `trusted_roots` override. Each project item key `k` becomes skill ID `ws-<k>` before domain merge; global literal skill IDs (including a literal global `ws-...` ID) always win over project IDs in either registration order, and conflicting project IDs are omitted explicitly.

The `ws-` prefix is identity only, never proof of trust (`ws-` on any ID never authorizes access). Project skill catalog entries, lazy `skill://` metadata/body/forwarded-file reads, and explicit activation re-check the caller Session's exact canonical directory, non-fallback current projection revision, pinned `Arc` layer-snapshot identity, live trust `generation`, and live layer `.skills` grant. Cross-workspace, stale-revision, fallback, or revoked entries fail closed; revocation unpublishes catalog entries and blocks stale cached bodies.

Project MCP servers from authorized `mcp.servers` become server IDs `ws-<key>` (total `McpServerId` length `1..=64` bytes; invalid or overlong derived IDs are omitted, never truncated). A global server with literal ID `ws-<key>` wins in both registration orders, so project servers never shadow global servers. Local project servers override Shared project servers on the same non-global-colliding `ws-` ID.

Loading authorization (`.mcp` grant) never enables a project MCP server. Every project server starts off and persists manual enablement in its owning workspace UUID namespace: `WorkspaceNamespaces` `mcp.servers` at `<DataRoot>/workspaces/<uuid>/data_store/namespaces/mcp.servers.json`, keyed by plain `<local_id>` and shared by the Shared and Local layers for the effective server. Global MCP enable records stay in global DataStore `Local` under `mcp.servers`. Legacy global `"ws."` plus `<64hex>` keys are inert and never read, matched, migrated, or deleted.

A project `identity_digest` covers `<local_id>` and configured service fields only: transport plus stdio command, args, raw configured `cwd` option (verbatim relative string or omission tag, never resolved canonical cwd), and sorted env, or HTTP URL, lower headers, and auth identity without Vault bytes. Workspace UUID, canonical path, and `ws-` prefix are excluded, so workspace relocation changes no digest. Changing configured transport, command, args, configured `cwd`, env, URL, headers, or auth source changes the digest; policy or timeout-only changes do not.

`instructions` and `custom_instructions` edits also keep enablement and apply live without resetting enable identity or independently requiring reconnect.

Only explicit `/mcp enable ws-<id>` writes or replaces `<local_id>` (lazily creating workspace storage via `ensure`), and only explicit `/mcp disable ws-<id>` deletes it. A passive digest mismatch disables the server in memory (`Live` false, fenced, unpublished, without an explicit-disable latch) with zero record `set`/`remove`/CAS writes, and a later matching observation re-verifies normally. Passive observation uses read-only `lookup` and creates no workspace directories or files.

Enable or disable a project server only with user `/mcp enable ws-<id>` or `/mcp disable ws-<id>` (an ordinary `SharedCommand` in CLI interactive input or daemon `command.execute`). `ctx.session_id` selects the target workspace among currently live Sessions and never proves trust; a `ws-` target without a live Session fails with `is_error: true` and zero writes. `/mcp disable` synchronously fences connections and unpublishes tools before storage I/O, and grant revocation or identity mismatch fences live instances separately without deleting project records.

Revoking trust or `.mcp` grant disconnects and unpublishes the project server while retaining its enable record; restoring trust at that exact canonical path with a matching digest resumes connection without a new `/mcp enable`, whereas explicit `/mcp disable` survives trust restoration.

Whole-workspace relocation preserves the UUID, stored `<local_id>` record, and digest byte-for-byte: reconnect requires destination `.mcp` trust and a live projection at the new path, never source trust. Moving one session to another workspace UUID does not carry MCP enablement; the session uses only the target workspace's own namespace and opt-ins.

A project MCP remote tool's exact model-facing name is `ws-<raw_tool_name>` — no hash, server name, or 64-byte server-ID cap, and never renamed to avoid collisions (colliding project candidates are omitted, with global tool names winning). Discovery (`mcp://index`), `mcp://tools/<ref>`, approvals (`ApprovalOperation::McpTool` carrying `ws-` server ID and `ws-<raw>` tool name), `tool_policy`, and `allowed_tools` all use that same model-facing name. The pinned handle sends the original `raw_tool_name` in `tools/call` `params.name` and HTTP `Mcp-Name` metadata. A tool approval permits only that single bound call, never `/mcp enable` or a trust grant.

## NewSession capture

`NewSession` fields are captured from the admitted effective snapshot after normal resolution, including preset, TOML, environment, extension, temporary-overlay, and resolved `!command` inputs (`CQC-INV-90`, `CFG-API-02`). Owner ordinary classification, including transitive sensitivity, alone decides capture safety independently of presentation visibility; resolved `!command` values follow the same validation rules as literals. Capture never inspects provenance, persists a raw configuration document, or enumerates extension internals.

A selected main role is captured at `agent_runtime.roles` as its frozen name and validated configuration, including prompt, or null when unroled. This Ordinary metadata is stored in the same settings object and visible in full `SessionMeta` responses; never put secrets in role fields. Missing-only attach supplies no selection and never re-resolves one.

No restart is required to change these fields for future sessions. Reloads and runtime overrides do not rewrite settings already captured by a session; explicit model resets sample current global defaults for unroled sessions and frozen role-adjusted defaults for roled sessions. See [Agent runtime](/configuration/agent-runtime#session-model-selections-and-defaults) and [Tool runtime](/configuration/tool-runtime#file-editing-and-hashline).

For the complete file discovery order, environment override syntax, and configuration-layer precedence, see the [configuration overview](/configuration/).

## Private configuration inspection

Settings are public by default through each registering owner's declared typed schema, and an owner explicitly marks any hidden field or opaque subtree; hide takes precedence over value disclosure. Shared configuration code and frontends do not hardcode visibility by field, path, owner, or domain.

Declared hidden names and unrecognized paths are grouped under `Protected settings`. Leaf names are shown as `key = <hidden>` under their TOML parent section, while an opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

Unrecognized keys are listed by name only from the admitted effective snapshot, never their values.

For dynamic collections the owner instantiates its schema under independently authorized public identifiers; excluded members do not reveal their presence or affect public values, and no dynamic child is enumerated for completion or callback lookup.

For this loader owner, the public fields are `path`, `watch_enabled`, `debounce_ms`, and `env_prefix` (the configured prefix string only; environment variable names and values are never enumerated). Each linked section page describes its owner's typed public and explicitly protected fields.

`/config show` never executes `!command` or displays command text or results, and `/config set` still rejects newly supplied executable `!command` values.

Save protections are unchanged: only explicitly submitted raw overlay literals are written to the active selected TOML file, with sensitive/credential/unknown warnings and confirmation; `!command`, environment-derived, default/source/effective-derived values are never serialized.

## Configuration virtual files

When `config_loader` is composed, it registers one `config://` provider on the canonical root `VirtualFileRegistry` during `init` (`CFG-API-11`, `PROTO-API-04`). It recognizes the lowercase, case-sensitive routes `global/batch`, `global/values/<canonical TOML dotted key>`, `project/shared/values/<canonical TOML dotted key>`, `project/local/values/<canonical TOML dotted key>`, `project/shared/batch`, `project/local/batch`, `groups/` or `groups/<canonical dotted prefix>`, `definitions/<canonical key>`, and `guides/<canonical key>`. The retired unscoped value and batch routes are unrecognized.

Dotted keys and prefixes use exact canonical TOML dotted-key syntax. A segment is bare only when every byte is ASCII alphanumeric, `_`, or `-`; other segments use one TOML basic-quoted key, such as `providers."a.b"`. Input must match that canonical rendering exactly, with no whitespace, quote aliases, trailing dots, percent or URI decoding, normalization, query, or fragment.

`config://global/values/<key>` reads one declared safely readable setting as a single canonical TOML literal with a stable opaque version. Declared keys remain readable from released owner defaults even when unset. Unknown, withheld, unproven, or command-derived values fail closed and are unavailable to `Read` and `Edit`.

On a `global/values/<key>` `Read` `Ask` approval only, the provider's reviewer-only `read_approval_preview` returns canonical TOML literal text with `format: Plain` (`"plain"`) for the exact released ordinary CQC safe projection under the loader transaction gate. Other routes, non-`Read` intents, sensitive, credential, write-only, unknown, unproven, or command-derived values return `None`. It never calls `read`/`read_values`, resolves commands, or exposes feedback or partial values.

The preview sets no `readable_authorized` proof and grants no read credit or write authority. Its epoch token stays runtime-internal and never enters preview JSON. If the accepted configuration epoch advances after approval, the post-approval `read` token mismatch denies the stale read without exposing changed content; an unchanged epoch proceeds through the normal authorized read.

For `config://global/values/<key>`, `write` accepts any valid canonical key path, including ordinary, write-only, unknown, or unregistered keys. Its blind metadata-only preimage returns empty text and an opaque token without revealing existence or value. Ordinary `edit` requires a safely readable declared key and its current literal.

All `values` `write` and `edit` inputs are one nonexecutable TOML value expression using replacement `set` semantics — never deep merge, `key = value`, or a table header. They reject `Delete`, `Move`, executable `!command` values (escaped `\\!` stays literal), and overrides of `config_loader.path`, `config_loader.env_prefix`, or their ancestors. Target exact leaves when changing one setting inside an aggregate.

Global `values` writes stage into process-root `GlobalTemp` through the root reload proposal path. Project `values` writes (`config://project/shared/values/<key>` and `config://project/local/values/<key>`) stage into only the matching workspace's Shared or Local project `Temp` bucket and rebuild/publish that detached workspace projection, never root `propose_reload`. Every project `values` commit (including a blind `write`) requires verified `FieldScope::Workspace` and the flat region grant for that target's subtree; unregistered or `FieldScope::Global` project targets fail with `config field is global only`.

The four project value routes are `config://project/{shared,local}/values/<key>`. They bind exclusively to the requesting invocation's live bound Session canonical persisted directory (`SESSION_META.directory`, checked against current live-session state), never a URI directory, tool argument, process cwd, or Git root. A closed/detached Session scope, missing canonical cwd, or inactive projection fails closed. Never pass a directory in the URI or tool arguments.

Project `values` `Read` and `Edit` preimage return the merged value through that target's project `Temp` cutoff, excluding higher layers — not the full workspace winner and never root global state. The `local` cutoff includes Local `Temp` and lower layers (Local extension/file, Shared `Temp`/extension/file, global extension, and lower global layers), excluding only Global `Temp`. The `shared` cutoff also excludes Local `Temp`/extension/file.

On project `values` `Read` feedback (`feedback.data`), `target` is always `"project_shared"` or `"project_local"`. `shadowed_by_higher` (`true`/`false`, omitted only when unproven) warns that excluded higher layers (Global `Temp`, plus Local layers for a `shared` target) override the cutoff value in the live workspace; warn the user when it is `true`. `effective_origin` (`"global"`, `"workspace"`, or `"mixed"`) is included when the released cutoff row's origin is proven and omitted when withheld. Origin is observational only and grants no access.

`config://global/batch` is write-only and accepts one nonempty TOML document of exact registered public settings discoverable via `config://groups/`. Tables group keys; each registered key is stopped at and its whole value, including arrays or tables, is replaced as one entry. Unknown branches, unregistered leaves, empty grouping tables, selector targets, and recursively executable strings are rejected.

Project `config://project/shared/batch` and `config://project/local/batch` use the same document grammar and blind `Put` semantics, staging onto a copy of that project's matching `Temp` bucket. Every batch key must be registered, `FieldScope::Workspace`, and covered by the union of flat row grants for the subtrees actually written. Project `batch` commits rebuild and publish only that workspace projection with strict validation (no last-good substitution), never root `propose_reload`.

Batch accepts `Put` only; `Read`, `Edit`, `Delete`, and `Move` are rejected. Global `batch` uses root `values` path, selector, literal, CAS, and validation rules; project `batch` adds `FieldScope` and flat-grant checks. It stages all entries on one overlay copy, preserving unrelated entries, and validates once. Rejection accepts nothing; success is blind (`content_withheld: true`), with no submitted content or per-key feedback.

Use `config://global/values/<key>` for one setting and `config://global/batch` to apply several registered settings atomically in one write. Batch cannot read or edit. Global and project `batch` are each authorized independently as one cross-field `Write` (default `Ask`); individual `values` policy rules are never evaluated for a `batch` write, explicit rules still take precedence, and approval never bypasses provider restrictions.

Project `Temp` writes commit through a detached Loader settlement task once admitted so caller cancellation cannot drop bookkeeping mid-commit. They never write TOML files, create files, call save, mutate preset/environment/extension sources, or publish an editor `operation.message`/`activity.completed` (VFS mutations have no command operation ID).

The `groups`, `definitions`, and `guides` routes are read-only public metadata. `groups/` returns a sorted JSON array of public `key`, `path`, and `description` objects; `groups/<prefix>` limits it to keys whose decoded path segments start with that prefix. `groups` items never carry `scope`.

`definitions/<key>` returns `key`, `path`, `description`, `scope` (`"global"` or `"workspace"`), `syntax` (or `null`), and `guide_uri` when verified owner metadata has a static guide or nonempty `guide_sources`, or no entry for a well-formed unregistered key. `scope` is the exact static `FieldScope` declaration on the verified `BindingGraph` — never a trust grant or `ConfigScope` lookup target. `guide_uri` points to `config://guides/<canonical dotted path>` for that exact key; definitions never resolve guide sources.

`guides/<key>` returns the static owner-authored Markdown usage guide (at most 8,000 Unicode scalar values, only LF and tab controls) followed by deterministic escaped appendices for declared closed `GuideSource` variants. `StatusVariables` appends every current `StatusBarRegistry` declaration with key, kind, demand, and description; `ToolNames` appends visible `ToolRegistry::public_names()`; `VirtualPrefixes` appends registered `VirtualFileRegistry::prefixes()`. Appendices also apply when static guide text is absent.

Each guide source appendix is sorted and separate from the 8,000-scalar static limit. It includes only current public registration metadata, never configured values, role/model/provider/preset identifiers, observed metrics, environment details, filesystem or network access, or definition callbacks. Newly registered public items appear on subsequent reads. The route returns no entry when absent, unregistered, nonpublic, or without a guide or guide source, and never falls back to an ancestor.

The `groups` and `definitions` routes never return values, defaults, examples, source flags, closures, or schemas; `guides` returns only static owner-authored Markdown with clearly labeled synthetic examples plus public metadata appendices, never configured values or defaults. None of these routes accepts `Write`, `Edit`, `Delete`, or `Move`.

`Sensitive` and `Credential` settings are hard-coded write-only, even when policy allows or an approval authorizes `Read` or `Edit`. Any enclosing aggregate or subtree containing such a path is also write-only for reads and edits. `Missing` commits, `Delete`, `Move`, and unknown, withheld, unproven, or command-derived reads fail closed.

A blind `Write` preimage returns empty text and a metadata-only opaque token without leaking existence or value. Successful protected, unknown, or unproven writes set `content_withheld = true` and return only value-free feedback such as `accepted` and any authorized `pending` flag. Runtime then suppresses diffs, snapshots, and read credit.

Blind writes still carry submitted text in the tool call, so secrets may remain in tool-call history. Prefer `/config set` (or `/config set --target ...` for project settings) when confidentiality matters; for project VFS edits, prefer trusted targeted editor entry points. Provider feedback and errors remain value-free and never include submitted text, values, tokens, or owner diagnostics.

A virtual `Write`, `batch`, or ordinary `Edit` changes only its addressed `Temp` bucket — process-root `GlobalTemp` for `global/*`, or the one workspace's `Shared`/`Local` project `Temp` for project routes — and never writes TOML, creates files, or calls save. Global `Temp` persists only through explicit `/config save` (no `--target`). Project `Temp` persists only through explicit matching `/config save --target project-shared` or `project-local`.

Each save covers every accepted entry in its target bucket, not only the latest write, and writes nothing without required confirmation. For proven ordinary global `values` settings, commit success returns the released canonical TOML literal and applied or pending status. Project commit feedback uses `"status":"accepted"`, `"target"`, workspace `"revision"`, plus cutoff value/origin/shadowing fields only for proven ordinary readable values — never root restart `"pending"` or a fake global reload.

When no `tool_runtime.virtual_files` rule matches, the provider's `default_action` returns `allow` only for metadata `Read` of valid `groups`, `definitions`, and `guides` routes. It returns `ask` for every other request, including all global and project `values` reads and writes and every `batch` or malformed route. Explicit user rules always take precedence over defaults, and approvals never bypass write-only sensitivity, `FieldScope::Workspace`, flat-grant, or Session target checks.

## Extension-provided configuration

The Loader collects extension overrides through Core's asynchronous `prepare_sources` pass, before any extension's `init` and once on every full reload.

An extension acquires its owner-bound `ConfigOverrides` handle with `ConfigOverrides::for_source` and stages typed batches with `ConfigOverrides::stage`. Multiple staged batches preserve their order and share one validation and commit; use staging during preparation rather than awaiting a re-entrant runtime write.

A composition that includes the Loader explicitly selects that one trusted registered instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")` before building the engine.

Core privately binds the store's opaque `ConfigSourceAuthority` to that instance exactly once before `init`; the authority is not a service, is not published through `Scope`, services, source passes, or discovery metadata, cannot be minted from an existing scope, and no other extension receives it.

Loader uses the authority for startup replacement and full source-mode reload proposals so transactions can recompute pending restart-required paths. All public whole-document `ConfigStore` write entry points are removed, including for hot settings and startup; there is no direct write path, compatibility shim, or hot-only fallback.

The authority provides `replace_initial(&self, scope, merged)` during startup and `propose_reload(scope, desired)` or `propose_reload_with_snapshot(scope, desired)` for reload proposals.

Every full reload starts with each owner's last accepted contribution. If an extension stages no operations, its contribution is retained; `Remove` and `Clear` withdraw only that owner's fields.

Source-preparation errors abort startup or reject a reload, and a rejected reload leaves the active configuration unchanged.

At runtime, `apply_batch` applies a non-empty ordered batch atomically; `set`, `remove`, and `clear` are convenience operations through the same Loader path. Runtime writes do not rerun `prepare_sources`, reread TOML or environment, or re-resolve unchanged command expressions.

Extension contributions cannot change restart-required configuration. A runtime batch that would change a restart-required raw subtree is rejected without partial installation.

On a repeat preparation pass only the violating owner's contribution for that pass is discarded while its prior accepted contribution is retained and other owners and user inputs continue. Other preparation and validation errors remain atomic.

After a successful pass with restart violations, the Loader publishes one best-effort internal background `config.extension.restart_rejected` warning with no operation ID, paths, values, owner IDs, or raw errors.

Extension contributions cannot set `config_loader.path` or `config_loader.env_prefix`, including by replacing an ancestor with a scalar; such a contribution is rejected, while unrelated fields in the same contribution remain eligible.

The Loader uses these values during source selection and environment parsing, before owner-scoped extension overrides are merged.

### Reading raw lower configuration

The Loader captures raw source documents before Core starts the first `prepare_sources` call. `LowerConfig::for_source(ctx)` returns `Some(Arc<LowerConfig>)` for that immutable preparation-pass view, or `None` when no Loader is composed. Every extension in the pass sees the same view regardless of hook order.

During `init`, and later at runtime, `LowerConfig::current(scope)` selects the startup view or the latest accepted lower sources. An earlier `Arc` remains an immutable view; obtain `current` again to see later accepted sources.

`LowerConfig` contains only these lower source layers; its merge precedence is shown from lowest to highest:

| Layer / source | Meaning |
| --- | --- |
| `ConfigLayer::PresetDefaults` | Optional preset defaults document. |
| `ConfigLayer::Toml` | Raw parsed contents of the selected TOML file. |
| `ConfigLayer::PresetInitial` | Preset-initial `ConfigDocument` overrides. |
| `ConfigLayer::Environment` | Structured environment overrides selected by `env_prefix`. |
| `LowerSource::Bootstrap` | The selected `config_loader.path`; it is supplied by path selection, not an ordinary source layer. |

The merged lower view uses `PresetDefaults < Toml < PresetInitial < Environment`: objects merge recursively, while a higher-priority scalar or array replaces the lower value.

`layer(layer, path)` returns that one layer's original parsed value without merging; `merged(path)` returns the merged raw value and its `LowerSource`. A single-source value reports `Layer(layer)`, an object assembled from multiple layers reports `Mixed`, and the selected path reports `Bootstrap`.

A missing path returns `None`; an explicitly present TOML `null` returns `Some(&ConfigValue::Null)`.

This API deliberately excludes each extension's Rust defaults, extension/user-extension contributions, and the Loader's temporary overlay. It performs no source selection, I/O, defaulting, type conversion, presentation, or command resolution.

The selected TOML file follows the selector order above; it cannot set its own `config_loader.path`, and normal structured environment overrides cannot set that bootstrap field.

For example, suppose `PresetDefaults` supplies `{"example":{"enabled":false,"label":"preset"}}`, TOML supplies `{"example":{"label":"file"}}`, preset-initial overrides supply `{"example":{"enabled":true}}`, and environment supplies `{"example":{"label":"env"}}`.

Then a `merged` lookup for `ConfigPath::new(["example", "enabled"])` returns `true` with `Layer(PresetInitial)`.

A lookup for `ConfigPath::new(["example"])` returns an object assembled from multiple layers with source `Mixed`.

A key explicitly set to `null` is present; an absent key is not.

Raw values may contain credentials, command expressions, unknown keys, or other private data. Do not format or emit them in logs, errors, command output, events, diagnostics, or serialized data. The `LowerConfig` handle is not a secret-safe presentation API.

Plaintext environment secrets such as `OPENAI_API_KEY` are not imported into the configuration document; only applicable structured configuration overrides are lower sources.


Extension contributions contain plain configuration data and are never persisted by the Loader to TOML. `/config save` writes the process-root temporary overlay, not extension contributions.

Because extension contributions have higher priority than TOML, they can mask overlay entries when those entries are saved to TOML: an ordinary save warns and writes nothing; a confirmed save may write the raw overlay value but retains the masked live overlay entry.

See [configuration precedence](/configuration/#how-configuration-layers-combine).

Saving covers all accepted process-root overlay entries as one all-or-nothing operation and writes only the active selected TOML file.

It does not create a missing file, write to a pending desired path, or choose a fallback destination. If no active file is selected, the file is unavailable, TOML equivalence cannot be proven, or a safety check/publication fails, the save fails without partially publishing the plan, clearing overlay entries, or changing the effective snapshot.

Save does not run validation or `!command` resolution and emits no reload event. A confirmation is bound to the exact save plan; a stale or reused confirmation cannot authorize a changed plan.

Disagreeing extension contributions omit only the incompatible fields; nonconflicting contributions remain eligible and arrays are atomic.

For each evaluation with conflicts, the Loader publishes one best-effort global `operation.message` with kind `config.extension.conflict`, listing sorted public conflict paths only—not values or owner IDs. The startup warning is deferred until `run` so the CLI subscription is ready; later subscribers receive no replay.

After a successful pass with rejected restart-violating contributions, the Loader publishes one best-effort internal background warning with kind `config.extension.restart_rejected`, without an operation ID, paths, values, owner IDs, or raw errors.

See the [operation-message report](/configuration/frontend#operation-message-notifications).

These rules are defined by the public [CQC-API-04](https://github.com/rcodeai/rcode/blob/main/rcode/contracts/config/spec.md), [CORE-API-01/02](https://github.com/rcodeai/rcode/blob/main/rcode/core.spec.md), and [CFG-API-10](https://github.com/rcodeai/rcode/blob/main/rcode/extensions/config_loader/spec.md) contracts.

Warning kind and delivery follow [PROTO-API-12](https://github.com/rcodeai/rcode/blob/main/rcode/contracts/protocol/spec.md).
