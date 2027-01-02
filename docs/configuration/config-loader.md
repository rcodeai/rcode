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

`/config show` accepts five independent, non-repeatable options with single-token values, in any order alongside the optional path: `--source <value>`, `--apply <value>`, `--pending <value>`, `--origin <value>`, and `--default <value>`. Missing option values, unknown options, duplicate options, and invalid option values are rejected.

| Option | Accepted values |
| --- | --- |
| `--source` | `built-in-default`, `preset-default`, `file`, `preset-override`, `environment-override`, `extension-override`, `temporary-overlay` |
| `--apply` | `immediate`, `next-use`, `next-turn`, `new-session`, `restart`, `owner-defined` |
| `--pending`, `--origin`, `--default` | `true`, `false` |

The optional path keeps its usual complete segment-prefix selection. The path and every specified option combine with AND over one authorized presentation batch before grouping. `--source` matches membership in effective source flags, never an auxiliary source flag such as one shown only on a pending or origin annotation; a multi-source row matches any flag it carries. `--apply` matches the timing variant; `owner-defined` matches every owner-defined timing.

For `--pending`, `--origin`, and `--default`, `true` matches known disclosed presence, including a displayed `false` value; `false` matches known absence (no `pending:` or `origin:` annotation, or `default: none`). A withheld or otherwise unknown classification matches neither `true` nor `false`. For example, `--default true` matches `default: false`, while `--default false` matches `default: none`. Apply the same rules to authorized default-only results without Loader.

`--apply restart` filters the restart timing policy; `--pending true` filters only rows with an admitted, disclosed pending restart value. A restart-timed field with no pending difference matches `--apply restart` and `--pending false`, not `--pending true`. `pending` is an accepted desired value for a restart difference, not the timing itself.

Only released presentation rows are matched; filters never inspect raw values, displayed text, or ancestors. Filtered output excludes protected entries and unclassified nested-member results, omits empty sections, and returns one value-free no-match message without hidden counts or reasons. Unfiltered output keeps its `<hidden>` and `<withheld>` markers; malformed, unknown, or unsafe paths still return fixed value-free feedback.

Examples of combined filters:

```text
/config show llm_providers.providers --source file --apply next-use
/config show --source environment-override --origin true --default true agent_runtime
/config show frontend.daemon --apply restart --pending true
```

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

`write` accepts any valid canonical key path, including ordinary, write-only, unknown, or unregistered keys. Its blind metadata-only preimage returns empty text and an opaque token without revealing existence or value. Ordinary `edit` requires a safely readable declared key and its current literal.

`values` `write` and `edit` accept one nonexecutable TOML value expression, apply replacement `set` semantics to the shared temporary overlay, and reject `Delete`, `Move`, executable `!command` values, and overrides of `config_loader.path`, `config_loader.env_prefix`, or their ancestors. Escaped `\\!` remains literal. Replacement is not a deep merge: writing an aggregate, table, or array replaces its whole value and subtree, so target exact leaves when changing one setting.

`config://global/batch` is write-only and accepts one nonempty TOML document of exact registered public settings discoverable via `config://groups/`. Tables group keys; each registered key is stopped at and its whole value, including arrays or tables, is replaced as one entry. Unknown branches, unregistered leaves, empty grouping tables, selector targets, and recursively executable strings are rejected.

Batch accepts `Put` only; `Read`, `Edit`, `Delete`, and `Move` are rejected. It uses the same path, selector, literal, CAS, and validation rules as `values`. It stages all entries on one overlay copy, preserving unrelated entries, and proposes the final candidate once. Rejection accepts nothing; success is blind, with no submitted content or per-key feedback, and returns only the post-acceptance batch token.

Use `config://global/values/<key>` for one setting and `config://global/batch` to apply several registered settings atomically in one write. Batch cannot read or edit.

`config://global/batch` is authorized independently as a cross-field Write, defaulting to Ask; individual `values` rules are not evaluated for it, explicit user rules still take precedence, and approval never bypasses provider restrictions.

The `groups`, `definitions`, and `guides` routes are read-only public metadata. `groups/` returns a sorted JSON array of public `key`, `path`, and `description` objects; `groups/<prefix>` limits it to keys whose decoded path segments start with that prefix.

`definitions/<key>` returns `key`, `path`, `description`, `syntax` (or `null`), and `guide_uri` when verified owner metadata has a static guide or nonempty `guide_sources`, or no entry for a well-formed unregistered key. `guide_uri` points to `config://guides/<canonical dotted path>` for that exact key. Definitions never resolve guide sources.

`guides/<key>` returns the static owner-authored Markdown usage guide (at most 8,000 Unicode scalar values, only LF and tab controls) followed by deterministic escaped appendices for declared closed `GuideSource` variants. `StatusVariables` appends every current `StatusBarRegistry` declaration with key, kind, demand, and description; `ToolNames` appends visible `ToolRegistry::public_names()`; `VirtualPrefixes` appends registered `VirtualFileRegistry::prefixes()`. Appendices also apply when static guide text is absent.

Each guide source appendix is sorted and separate from the 8,000-scalar static limit. It includes only current public registration metadata, never configured values, role/model/provider/preset identifiers, observed metrics, environment details, filesystem or network access, or definition callbacks. Newly registered public items appear on subsequent reads. The route returns no entry when absent, unregistered, nonpublic, or without a guide or guide source, and never falls back to an ancestor.

The `groups` and `definitions` routes never return values, defaults, examples, source flags, closures, or schemas; `guides` returns only static owner-authored Markdown with clearly labeled synthetic examples plus public metadata appendices, never configured values or defaults. None of these routes accepts `Write`, `Edit`, `Delete`, or `Move`.

`Sensitive` and `Credential` settings are hard-coded write-only, even when policy allows or an approval authorizes `Read` or `Edit`. Any enclosing aggregate or subtree containing such a path is also write-only for reads and edits. `Missing` commits, `Delete`, `Move`, and unknown, withheld, unproven, or command-derived reads fail closed.

A blind `Write` preimage returns empty text and a metadata-only opaque token without leaking existence or value. Successful protected, unknown, or unproven writes set `content_withheld = true` and return only value-free feedback such as `accepted` and any authorized `pending` flag. Runtime then suppresses diffs, snapshots, and read credit.

Blind writes still receive submitted text through the tool call, so secrets may remain in tool-call history. Use `/config set` when confidentiality matters. Provider feedback and errors remain value-free and never include submitted text, values, tokens, or owner diagnostics.

A virtual `Write`, `batch`, or ordinary `Edit` changes only the shared temporary overlay and never writes TOML, creates files, or calls save. Accepted entries join ordinary overlay state with no special save exclusion and are saved only by explicit `/config save`, using its all-entry plan, plaintext warnings, and one-shot confirmation.

Save covers every accepted overlay entry, not only the latest write, and writes nothing when masking or another safety check requires confirmation. For proven ordinary `values` settings, commit success returns the released canonical TOML literal and applied or pending status.

When no `tool_runtime.virtual_files` rule matches, the provider's `default_action` returns `allow` only for metadata `Read` of valid `groups`, `definitions`, and `guides` routes. It returns `ask` for every other request, including all `values` and `batch` access, malformed or unknown routes, and every write or edit. Explicit user rules always take precedence over this default.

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
