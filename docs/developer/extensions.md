---
title: Extensions
description: Official extension crates and the custom extension workflow.
---

# Extending rcode

`rcode` supports custom tools, hooks, providers, and configuration namespaces without modifying `rcode/core/`, `rcode/contracts/protocol/`, or `rcode/extensions/`. Official extensions live under `rcode/extensions/` and export `create_extension` through `[package.metadata.rcode]`; user-authored and external extensions follow the same rules.

An extension's directory, package prefix, and authorship grant no runtime authority or priority (`CTR-INV-11`).

`rcode-build` inspects active direct normal Cargo dependencies that declare `[package.metadata.rcode]` and generates deterministic static registration code at build time. Dev and build dependencies are not discovered; optional and feature/target selection are honored.

`BuildOptions.excluded_packages` omits packages by exact Cargo package name, not by dependency alias or Rust crate identifier (`BLD-API-02`).

Extensions are linked at compile time; discovery uses neither `dlopen` nor a scripting runtime. Discovery is build-time registration only: it does not select extensions for roles or grant runtime privileges.

## Official extensions

The inventory below is generated from `rcode/extensions/*/Cargo.toml` by `cargo rcode-docs`:

<ExtensionInventoryTable />

A composition includes only its declared extensions; there is no global lifecycle backend requirement. Optional extensions may be present or absent with their documented degradation.

`rcode-data-store` provides the root `DataStore` service over the bootstrap-selected `DataRoot` (`--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > `<home>/.rcode`). It owns fixed `<DataRoot>/shared` and `<DataRoot>/local` subtrees for extension directories and global small JSON data with revisions and atomic replacement. There is no `[data_store]` configuration section, and removed `shared_dir`/`local_dir` keys are rejected.

A custom host that resolves or uses a `DataRoot` must acquire exclusive lifetime ownership through `rcode_data_store::bootstrap_data_root` (or `DataRootOwnership::acquire` for an already-injected root) before `Engine::init` and any root-backed I/O. Hold the non-`Clone` guard outside the Tokio runtime until after shutdown, all root I/O, and runtime worker joins. Extensions never acquire or release this root lock and never create fallback or namespace locks (`PROTO-API-15`).

Extensions read the root `Arc<DataRoot>` service and use `DataStore::data_root()` or `DataStore::extension_dir(DataScope, extension)` rather than assuming a layout. Global namespaces use typed `DataMap<T>` or raw `get`/`contains`/`keys`/`set`/`remove`/`clear` with in-process serialization and CAS, never cross-process file locks.

Session small data is owned exclusively by `rcode-session-store` under the session lease. DataStore delegates it through `current_session_data` and `open_session_data` and never stores session data beneath the data root. Extensions must use these provided services rather than writing session data globally.

`rcode-context-management` owns request compaction, five independent context status keys, the `context://` virtual-file provider, and image normalization. Chatbot and daemon include both `rcode-data-store` and `rcode-context-management`; minimal includes neither. Optional context features and image-bearing requests fail explicitly when the extension is absent.

`rcode-config-command` is optional and does not depend on a frontend or configuration loader. The standard chatbot and daemon include it. The CLI, daemon, and Loader do not link its implementation crate; they use the shared root `CommandRegistry` and caller route.

Without this extension, a custom composition has no `/config` handler or frontend fallback. With the extension but no Loader, `/config show` can return only owner-attested built-in defaults; status, editing, saving, and reload are unavailable (`CCM-API-01`, `PROTO-API-08`).

`rcode-provider-command` consumes the independent `rcode-provider-auth-contract`, not a sibling provider implementation. Handlers register stable family IDs, public method and account metadata, and lifecycle operations in the root registry (`PAU-API-01..03`). Chatbot and daemon include the command; minimal does not. Registration and login do not require an existing inference route.

Handlers own authorization workers and cancellation. Report only public instructions and sanitized outcomes; challenges may contain a URL and user code. Notifications are best-effort, and clients can query snapshots when delivery is missed. Daemon global delivery requires explicit subscription and trusted observers (`PCM-API-02`, `PROTO-API-12`).

## Author a user extension

1. Read the [User Extension Authoring Guide](https://github.com/rcodeai/rcode/blob/main/rcode/user_extensions/README.md), including its `UEXT-INV-01..06` invariants.
2. Copy [`rcode/user_extensions/starter-template/`](https://github.com/rcodeai/rcode/tree/main/rcode/user_extensions/starter-template/) (see its [README](https://github.com/rcodeai/rcode/blob/main/rcode/user_extensions/starter-template/README.md)):

   ```sh
   cp -R rcode/user_extensions/starter-template rcode/user_extensions/my-extension
   ```

   Rename the package and its identities, update the copied lockfile, and adjust project path dependencies if moving the crate elsewhere. Test the standalone crate independently:

   ```sh
   cargo test --locked --manifest-path rcode/user_extensions/my-extension/Cargo.toml
   ```

3. In `rcode/user_extensions/my-extension/Cargo.toml`, keep `[package.metadata.rcode] entry = "create_extension"` and export:

   ```rust
   pub fn create_extension() -> CoreResult<Arc<dyn Extension>>
   ```

4. From the repository root, copy a standalone preset, such as `rcode/presets/minimal/` (see the [minimal template guide](/presets/minimal)) or `rcode/presets/chatbot/`, to `rcode/presets/my_preset/`.
   - Add the extension crate as a normal dependency under `[dependencies]` in `rcode/presets/my_preset/Cargo.toml`.
   - `rcode-build` discovers and links it automatically; discovery registers it in the generated extension set.

## Local composition with `cargo rcode-preset`

From the repository root, `cargo rcode-preset <command> <preset> [Cargo options] [-- arguments]` supports `build`, `run`, `check`, `test`, `clippy`, `doc`, `tree`, and `clean` (`BLD-API-03`).

For `build` and `run` only, the helper defaults to `--release`. Pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored without injecting a second profile, and `--dev` combined with another profile is rejected. Arguments after `--` are never profile selectors.

Other `cargo rcode-preset` commands, direct stock Cargo commands, and `cargo rcode-<command>` workspace aliases do not inject a profile and remain unchanged. The aliases are root-only and must be invoked from the repository root; the command forwards the working directory, arguments, diagnostics, and child exit status.

Repository-root `cargo rcode-<command>` aliases target the source workspace (`rcode/Cargo.toml`) instead of generating a composition: `build`, `check`, `test`, `fmt`, `clippy`, `doc`, `tree`, and `clean`. They preserve Cargo options.

Each `cargo rcode-preset` invocation deterministically enumerates direct `user_extensions/` child crates that declare `[package.metadata.rcode]`, excluding the copyable `starter-template`, and adds them as normal direct path dependencies by package name (`BLD-INV-05`).

Existing equivalent dependencies and options are preserved; ambiguous names, collisions, malformed metadata, and unsupported layouts produce actionable diagnostics and never silently replace a provider. A removed local extension disappears on the next invocation.

Inclusion is discovery only, and the generated manifest is fixed (`--manifest-path` cannot be overridden before the `--` program separator).

Local extensions are trusted native code compiled into the binary. The generated project is written under `rcode/presets/.local/<preset>/` with an independent Cargo lockfile; authored presets and their lockfiles remain unchanged (`PRE-INV-06`).

A missing local lock is initialized from the source preset lock when present, and an existing local lock is never refreshed from the source preset lock.

Cargo options after the preset (`--offline`, `--locked`, `--frozen`, features, target) constrain only the inner Cargo invocation and its local lockfile. The outer workspace alias bootstrap always uses `--locked` and fails if `rcode/Cargo.lock` needs updating.

Each user extension has its own standalone lockfile, separate from the root workspace, authored presets, and generated variants. A consuming preset resolves its path dependencies under its own lockfile; workspace aliases do not test standalone extensions.

Stock `cargo build`, `cargo run`, and `cargo test` commands with `--manifest-path rcode/presets/<preset>/Cargo.toml` are unchanged: a direct stock preset build discovers only the dependencies declared in its own manifest, and the stock preset guarantees (including `minimal`'s empty discovery set) apply to those direct builds.

Local-variant tests (`cargo rcode-preset test <preset>`) run against the actual local composition, preserve explicit and automatically discovered integration test targets and their options, and never silently skip stock-only assertions; for example, `minimal`'s empty-registry test can fail when local user extensions are present.

Custom presets passed to `cargo rcode-preset` must be compatible with the standalone single-entry layout (`PRE-INV-01`, `PRE-INV-03`): a standalone binary crate with `[workspace]`, `src/main.rs`, and `build.rs`, not an arbitrary Cargo workspace, and must tolerate relocation.

Cargo evaluates the build script working directory and `CARGO_MANIFEST_DIR` against the generated project; source-relative Rust paths remain relative to the original source files, and the command does not mirror package assets.

## Extension-provided configuration overrides

With `rcode-config-loader` in the composition, an extension can contribute a configuration layer without adding a callback or resolver to the Loader.

A composition using the Loader explicitly selects that trusted registered instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")` before `build()`.

Core privately binds the store's opaque `ConfigSourceAuthority` to that one instance exactly once before `init`; it is not a service, is not published through `Scope`, services, source passes, or discovery metadata, cannot be minted from an existing scope, and no other extension receives it.

Authority provides `replace_initial(&self, scope, merged)` for startup replacement and `propose_reload(scope, desired)` / `propose_reload_with_snapshot(scope, desired)` for source-mode reload proposals that recompute pending restart-required paths.

All public whole-document `ConfigStore` write entry points are removed, including for hot settings and startup; there is no direct write path, compatibility shim, hot-only fallback, or sandbox bypass.

Core completes all `prepare_source_inputs` hooks before starting the asynchronous `prepare_sources` pass; Loader captures its raw lower source documents during that input phase. Each extension can therefore read the same immutable lower view from its first `prepare_sources` call and again on each full reload.

Use `ConfigOverrides::for_source` to acquire an owner-bound runtime handle and `ConfigOverrides::stage` to add typed operations to the current preparation pass:

```rust
use rcode_config_contract::{ConfigOverrides, OverrideOp};
use rcode_core::{ConfigPath, CoreResult, SourceContext};
use serde_json::json;
use std::sync::Mutex;

struct ExampleExtension {
    config_overrides: Mutex<Option<ConfigOverrides>>,
}

async fn prepare_sources(
    &self,
    ctx: &mut SourceContext<'_>,
) -> CoreResult<()> {
    let handle = ConfigOverrides::for_source(ctx)?;
    ConfigOverrides::stage(
        ctx,
        vec![OverrideOp::Set(
            ConfigPath::new(["example", "enabled"])?,
            json!(true),
        )],
    );
    *self.config_overrides.lock().expect("override handle lock") = Some(handle);
    Ok(())
}
```

Retain the handle in extension-owned state for runtime changes. `handle.apply_batch(...)` submits one ordered atomic batch; for one-operation writes use `handle.set(path, value).await?`, `handle.remove(path).await?`, or `handle.clear().await?`.

Each operation affects only this extension's contribution, so removing a value reveals the next lower-priority source and `clear` cannot erase another extension's data.

Extension contributions accept plain configuration data; executable `!command` expressions are rejected recursively, not run. Runtime writes do not invoke `prepare_sources`; empty runtime batches and invalid batches are rejected without partial changes.

Extension contributions cannot change restart-required configuration. A runtime batch that would change a restart-required raw subtree is rejected without partial installation.

On a repeat preparation pass, only the violating owner's contribution for that pass is discarded while its prior accepted contribution is retained and other owners and user inputs continue.

Other preparation and validation errors remain atomic.

Every configuration owner validator on `HOOK_CONFIG_VALIDATE` must reject expected failures by setting `ConfigValidationPayload.rejection_reason` to `Some(ConfigDiagnostic::new(owner, field, code, guidance))` and returning `HookOutcome::ShortCircuit`. The diagnostic identifies the owner, the narrowest static public field or rule label, a stable `code`, and actionable `guidance`; it never contains raw values, dynamic keys, or arbitrary error strings.

The same diagnostic is reported once to all subscribers: `CoreError::ConfigReloadRejected` carries `reason: ConfigDiagnostic`, `ConfigReloadFailedEvent.reason` is its safe `Display` string, and existing `operation.message.content` and private command errors carry the same diagnostic. `BindingGraphError::diagnostic(owner)` supplies a `ConfigDiagnostic` for graph verification failures on that same rejection path.

After a successful pass with restart violations, the Loader publishes one best-effort internal background `config.extension.restart_rejected` warning with no operation ID, paths, values, owner IDs, or raw errors.

```rust
async fn update_config(&self) -> CoreResult<()> {
    let handle = self
        .config_overrides
        .lock()
        .expect("override handle lock")
        .as_ref()
        .expect("source preparation runs before runtime admission")
        .clone();

    handle
        .apply_batch(vec![
            OverrideOp::Set(
                ConfigPath::new(["example", "enabled"])?,
                json!(false),
            ),
            OverrideOp::Remove(ConfigPath::new(["example", "legacy"])?),
        ])
        .await?;
    Ok(())
}
```

On full reload, the previous accepted contribution is the starting point for each owner. Staging no operations keeps that contribution; stage `Remove` or `Clear` to withdraw owned values. Contributions are not persisted to TOML.

The Loader's temporary overlay is a separate, higher-priority layer; when an extension value would mask an overlay entry in the TOML save target, ordinary `/config save` warns and writes nothing, while a confirmed save retains the masked live overlay entry.

Conflicting extension contributions omit only the conflicting fields and produce one `config.extension.conflict` warning listing sorted public conflict paths only.

See [configuration precedence](/configuration/#how-configuration-layers-combine) and the [Loader's save and override behavior](/configuration/config-loader#extension-provided-configuration).

The public [CQC-API-04](https://github.com/rcodeai/rcode/blob/main/rcode/contracts/config/spec.md) owner-scoped override contract and [CORE-API-01/02](https://github.com/rcodeai/rcode/blob/main/rcode/core.spec.md) source-preparation contract define this API.

Loader behavior is specified by [CFG-API-10](https://github.com/rcodeai/rcode/blob/main/rcode/extensions/config_loader/spec.md).

### Reading raw lower configuration

`LowerConfig::for_source(ctx)` returns `Option<Arc<LowerConfig>>`: `None` means no Loader is composed. Within a preparation pass, every call selects the same immutable raw view regardless of extension order.

During `init`, and later at runtime, `LowerConfig::current(scope)` selects the startup view or the latest accepted lower sources. A held `Arc` does not refresh; call `current` again to read a later accepted view.

The lower view consists only of `ConfigLayer::{PresetDefaults, Toml, PresetInitial, Environment}`, merged in that low-to-high order. Objects merge recursively; higher-priority scalars and arrays replace lower values.

`layer(layer, path)` returns the original structured value from one source, including a value hidden by a higher source.

`merged(path)` returns the merged raw value and provenance: `LowerSource::Layer(layer)` for one source, `Mixed` for an object assembled from multiple sources, or `Bootstrap` for the selected `config_loader.path`. `None` means the path is absent; `Some(&ConfigValue::Null)` means it is explicitly null.

This is not the full runtime configuration: built-in extension defaults, extension/user-extension contributions, the process-root temporary overlay, and session/agent overrides are excluded.

The Loader selects the TOML source before reading it, in order `RCODE_CONFIG`, `RCODE__CONFIG_LOADER__PATH`, preset-initial `config_loader.path`, `PresetDefaults.config_loader.path`, then the default home path.

Empty values in the first two environment selectors fall through; an empty preset-supplied path is invalid rather than a fallback. A TOML file cannot select itself. See the [Loader guide](/configuration/config-loader#reading-raw-lower-configuration) for source details.

Read raw values only inside trusted extension logic. The API does not execute or unescape `!command` strings, even when reading a value that will later be masked; it performs no defaulting, presentation, or secret-safe filtering. Raw values can contain credentials, command expressions, or unknown entries.

Never format or emit them in logs, errors, command output, events, diagnostics, or serialized data. Plaintext secret environment variables are not imported into the configuration document; only matching `RCODE__*` variables are merged as configuration. Fixed path selectors are used only for bootstrap path selection.

For example, inside `prepare_sources`, query one layer and the merged view without exposing either value:

```rust
use rcode_config_contract::{ConfigLayer, LowerConfig, LowerSource};
use rcode_core::{ConfigPath, CoreResult, Scope, SourceContext};

async fn inspect_sources(ctx: &mut SourceContext<'_>) -> CoreResult<()> {
    let path = ConfigPath::new(["example", "endpoint"])?;
    if let Some(view) = LowerConfig::for_source(ctx) {
        match view.layer(ConfigLayer::Toml, &path) {
            None => {} // Absent from this TOML file.
            Some(value) if value.is_null() => {} // Explicit TOML null.
            Some(_value) => {} // Inspect locally; do not emit the raw value.
        }

        if let Some((value, source)) = view.merged(&path) {
            let source_kind = match source {
                LowerSource::Layer(layer) => Some(layer),
                LowerSource::Mixed | LowerSource::Bootstrap => None,
            };
            let _ = (value.is_null(), source_kind);
        }
    }
    Ok(())
}
```

At runtime, use `current` to query the latest accepted lower view:

```rust
fn inspect_current_sources(scope: &Scope) -> CoreResult<()> {
    let path = ConfigPath::new(["example", "endpoint"])?;
    if let Some(view) = LowerConfig::current(scope) {
        if let Some((value, source)) = view.merged(&path) {
            let _ = (value.is_null(), source);
        }
    }
    Ok(())
}
```

Each full reload refreshes lower sources once before `prepare_sources`. The view changes only when the source transaction is accepted, including an accepted unchanged or pending-only reload; source-read, preparation, command-resolution, or validation failures retain the previously accepted view.

A preparation failure aborts startup or rejects the reload.

Runtime `ConfigOverrides` writes do not rerun preparation or alter what `LowerConfig` reads; they update only that owner's higher-priority contribution. See [configuration precedence](/configuration/#how-configuration-layers-combine).

`LowerConfig` is not a persistence API. Extension contributions are never saved to TOML.

`/config save` writes the temporary overlay only, covering all accepted overlay entries as one all-or-nothing plan and targeting only the active selected TOML file; it does not create a missing file, use a pending desired path, or choose a fallback.

If the file is unavailable or a safety/equivalence/publication check fails, save leaves the overlay and effective snapshot unchanged.

An extension contribution that masks an overlay entry causes ordinary save to warn and write nothing; a confirmed save may persist the raw overlay value but leaves that masked live entry in place. Save does not resolve commands or emit reload events.

### Safe configuration presentation

Owners register static `PresentationDeclaration`s and fixed `CONFIG_CONTRACT_PRESENTATION` callbacks during `init` (`CQC-API-02`). Declared typed settings are public by default through owner-projected typed values; owners explicitly hide a named field or an opaque subtree, and hide takes precedence over disclosure.

Owner metadata may attach immutable static Markdown with `with_guide` and closed public-metadata appendices with `with_guide_sources`. Declarations store only the `Copy` variants `GuideSource::StatusVariables`, `GuideSource::ToolNames`, and `GuideSource::VirtualPrefixes`, never callbacks. Definitions include `guide_uri` when a static guide or nonempty guide sources exist. Guide reads resolve appendices sorted and escaped from current public registries only.

Shared configuration code and frontends do not hardcode visibility by field, path, owner, or domain.

Unrecognized keys are listed by name only from the admitted effective snapshot.

Protected and unrecognized leaf names are grouped under `Protected settings` as `key = <hidden>` under their TOML parent section. An opaque hidden subtree is shown as its own `[path]` section followed by `<hidden>`, with no hidden counts and no child names below an opaque node.

For an ordinary pre-existing typed owner composite fact, `PresentationDeclaration::with_member_schema(MemberSelection)` classifies known versus unknown members; `MemberSelection::Hidden` is rejected on this ordinary path.

Member-selected views use their own tree and may use `MemberSelection::Hidden` as a static terminal that masks an arbitrary value or subtree without reads or taint contribution.

`SafeDisplayValue` preserves `as_str()` and `spans()` and also exposes `table_entries() -> Option<&[(String, SafeDisplayValue)]>` (raw key names) and `array_items() -> Option<&[SafeDisplayValue]>` for typed traversal; never parse rendered text to infer types.

`PresentationRow` carries independently disclosed `pending` and `origin` values with their `pending_source` and `origin_source` `Disclosure<SourceFlags>`, shown only in private inspection when applicable.

Private `/config show` renders tables and arrays of tables as unnumbered `<table>` and `<array of tables>` markers followed by nested Markdown blockquotes with full escaped TOML section paths and one `[[path]]` section per table-array element; use `Presentation.quote_blocks = true` for this private inspection popup.

`Presentation.quote_blocks: bool` defaults to false and is omitted from wire JSON when false. Dynamic collection members are never enumerated for completion or callback lookup, and `/config status` expands no hidden or dynamic names.

## Session settings and scoped tools

Owners can declare configuration fields with `ApplyTiming::NewSession`. `OwnerRegistration::register_session_field` binds a declared final fact to a safe encoder and stored-value validator. `BindingGraph::capture_session_settings(Arc<ConfigSnapshot>) -> CoreResult<ConfigDocument>` captures one effective snapshot, and `BindingGraph::validate_session_settings(&ConfigDocument) -> CoreResult<()>` checks registered stored values while preserving unknown paths. `session_setting(&ConfigDocument, FieldPath) -> Option<&ConfigValue>` reads a qualified path and distinguishes absence from null. Segment encoding is collision-free; no Protocol or editor dependency is required (`CQC-API-01`, `CQC-INV-90`).

`OwnerRegistration::register_session_selection` registers a selection projection on a live field at one exact qualified path. `BindingGraph::capture_session_settings_with_selection` passes a selected string to that encoder only; normal capture and missing-only initialization supply no selection (explicit absence). Unknown paths, conflicting registrations, and invalid selections fail atomically.

Only ordinary fields with safe declared dependencies, including transitive sensitivity, may participate. Trust the owner's persistence classification independently of presentation visibility; resolved `!command` inputs follow the same rules as literals without source inspection. Reject unclassified, sensitive, credential-bearing, incomplete, or conflicting registrations and malformed stored values without disclosing contents.

Distinguish missing keys from present empty or null values. Capture failure must not publish partial settings. Project only validated domain values; never persist a raw configuration document, credentials, or extension internals. Capture uses the admitted effective snapshot after normal resolution (`CQC-INV-90`, `CFG-API-02`, `CTR-INV-06`).

Sessions store captured settings in the reserved `SessionMeta.extra["session_settings_v1"]` JSON object (`PROTO-API-01`). Caller injection is rejected, and metadata and model edits preserve the object. It contains no credentials, is not conversation content, and must not enter model requests.

Sessions store a selected main role at `agent_runtime.roles` as its frozen name and validated configuration, including prompt, or null when unroled. Roles are Ordinary metadata, so this value is stored and visible in full `SessionMeta` responses; never put secrets in roles.

Session-bound readers use immutable captured settings rather than current root defaults; reloads affect only future captures. Explicit model resets update current selections without mutating captured settings, using current global defaults when unroled and frozen role-adjusted defaults when roled.

Store implementations implement `SessionStore::initialize_session_settings` (`PROTO-API-06`). Under one exclusive lease they invoke the synchronous `SessionSettingsInitializer::initialize` on a private candidate of the latest metadata, without I/O or reentry. It may supply only missing settings and missing model selections. Stores validate before committing, merge only absent paths, preserve unknown entries and unrelated metadata, skip unchanged writes, and reject invalid input without changes. Missing sessions fail, and the default implementation is unsupported for stores without atomic initialization.

Older stored sessions initialize missing settings and model keys atomically when attached; present values win. Missing-only initialization supplies no role selection, so an absent selection stays null and an existing frozen role is never re-resolved. Startup performs no migration or deferred initialization for live handles (`PROTO-API-06`).

Tools may vary definitions by caller context with `Tool::definition_scoped`, which defaults to `definition()` and never retains the caller scope. `ToolRegistry::definitions_scoped` and `get_with_definition_scoped` sample it once and omit invalid definitions (`PROTO-API-04`). Discovery does not pin a definition, and unscoped registration and lookup remain available (`PROTO-INV-03`).

`keys::TOOL_PRIMARY_MODEL` (`tool.primary_model`, type `ModelSpec`) carries the first ordered candidate before request hooks, retries, and fallback. Use it with inherited agent identity and session settings for scoped discovery and execution; never retain the caller scope or mutate shared definitions.

The built-in `edit` tool uses `TOOL_PRIMARY_MODEL`, agent identity, and captured `NewSession` edit settings to select one grammar per call and advertise only that definition (`TOOL-API-02`, `TOOL-API-03`).

## Status bar providers

In `init`, a custom extension obtains the shared root `StatusBarRegistry` through `scope.get_or_init_service` and registers an `Arc<dyn StatusBarItemProvider>` under a unique key. Duplicate keys fail registration. `declaration()` returns public key, description, `StatusValueKind`, and `StatusValueDemand` metadata; `value(&StatusDisplayInput<'_>)` is a synchronous, zero-I/O pure projection and never receives a `Scope`, services, raw configuration, or disk/network access.

Selections resolve registered base keys before `|format`; unregistered expressions remain absent. Demand unions only selected declarations, and rendering clients apply formats according to the declared kind, including Count `hide_zero`, never to literals or provider markup. Path keys declare `paths` demand from captured `StatusPaths`.

Publish `topics::STATUS_BAR_UPDATED` when a value changes: set `session_id` and `key` for a session/item update, or leave them `None` for a global/all-item refresh.

See [shared frontend templates and daemon projections](/configuration/frontend#tui-providers-daemon-status-apis-and-prompt-distinction) and [daemon status RPC](/presets/daemon#methods).

## Tool definitions and schema projection

Every exposed tool receives the reserved top-level `description` field and optional `bgtask` object in its provider schema, including built-ins, management tools, subagent bridges, and user-extension tools. `Tool::requires_description(&self) -> bool` defaults to `false`; only `shell` returns `true`. A supplied description is a nonblank single-line phrase without control characters of at most 32 Unicode scalar values. Model instructions request a very short intent phrase without explanation or command repetition.

Generated schemas and raw JSON Schema overrides are projected consistently, preserving non-framework constraints, and every tool-capable provider dialect receives the same projection. A definition must not declare or require `description` or `bgtask` as a parameter or schema property; registration and dynamic resampling reject conflicts.

For an executable raw schema, adding the projected framework fields must be proved to leave every otherwise valid argument map valid. Registration and dynamic resampling reject unsafe schemas with a diagnostic naming the offending keyword and location. Compatible local references and per-property constraints remain supported.

The framework removes `bgtask` before original argument validation, hooks, and execution; it is never forwarded to tools. Validation covers framework fields separately from tool arguments, including after hook rewrites. Only tools declaring a required description receive the validated top-level `description` alongside normalized arguments. Original calls retain their description for presentation, background identity, and replay; approval uses the post-hook description paired with the effective command.

Custom tool names must not collide with reserved built-in names (`read`, `write`, `edit`, `shell`, spawn, and background-management tools). Reservations are unconditional from `init`, even when a built-in is disabled. Rename any custom tool that used `read` or `write`, and update `allowed_tools` references from the old `read_file`/`write_file` names to `read`/`write`.

## Tool presentation providers

Tools control only display hints and display projections for their invocations; they never change canonical results, hooks, model input, or feedback. `Tool::presentation(&self, call)` returns `ToolPresentationHints { mode, title?, target?, summary? }`, defaulting to the generic `collapsible` mode with no live body.

When a tool declares no distinct provider title, the original invocation `description` becomes the presentation title. Meaningful provider titles such as subagent names are retained. Provider mode, target, and summary hints keep their declared values, and failure reasons remain independent of the title.

For `read`, `write`, and `edit`, the original requested target is the separate optional `target` hint, using parsed path fields only, never file contents. Disk paths keep the full basename with shortened parents (`…/src/main.rs`). Targets are terminal-safe single-line text under the title budget and use safe plain display values.

Syntactic `prefix://` targets (including reserved/unregistered, Windows drive precedence) retain the original `prefix://` and, when more than three suffix segments exist, the first two and last with `…`: `mem://project/docs/archive/notes/today.md` → `mem://project/docs/…/today.md`; at most three segments stay unchanged. Escape control characters and never abbreviate actual paths or contents.

For `read`, append requested bounds to the target with `:` for lines and `@` for characters, such as `file.rs:10@301-600`, `file.rs:10-`, or `file.rs:-20`; equal endpoints collapse and omitted endpoints stay open. The annotation is display-only and not part of the path. Moves compact each endpoint (`source → destination`); multiple targets show the first plus `+N` in request order, with the normal fallback when no target is available.

Preserve the target through starts, live updates, child and background reports, compact metadata, and replay, including when bodies are omitted; decode missing targets as absent and never parse a legacy title to reconstruct one. Targets convey no execution or authorization authority.

A tool that needs live updates overrides `Tool::execute_presented` and uses the supplied `ToolPresentationHandle`; the default delegates unchanged to `Tool::execute`. `ToolPresentationHandle::set_preview(Option<ToolPreview>)` replaces or clears a transient preview with a revisioned snapshot, never a synthetic raw chunk.

`ToolPreview` is plain display text with this shape:

```json
{"title":"string","message":"string","max_lines":8,"kind":"status"}
```

`kind` is `status`, `thinking`, `answer`, or `tool`. Producers supply `max_lines` 1–32 (normalized) and keep the combined title prefix and message tail within 4096 Unicode scalar values. Unchanged or sealed updates are suppressed, and terminal snapshots omit `preview`. Revisioned preview replacements are published for the invoking tool, including parent-agent tools, and are cleared on settlement, cancellation, or ownership loss.

`Tool::render_result(&self, call: &ToolCallRequest, result: &ToolCallResult, extra: Option<&serde_json::Map<String, serde_json::Value>>, hook_rewritten: bool) -> Option<ToolResultDisplay>` is an optional deterministic display-only callback defaulting to `None`. The unique invocation owner calls it once after hooks, output limits, and batch validation, passing the original assistant call, canonical `ToolCallResult`, optional accepted provider extra, and the framework's rewrite flag. The flag applies to live, replayed, and background results; legacy history defaults it to false. Reference bridges are excluded; panics or failures never alter execution or re-execute tools.

`ToolResultDisplay` contains `segments: Vec<ToolResultSegment>`, `header_suffix: Option<String>`, and `failure_reason: Option<String>`. Each `ToolResultSegment`, exported from `rcode_protocol` alongside `ToolResultDisplay`, groups `format: TextFormat` (`"plain"` or `"markdown"`), `text: String`, and `max_lines: Option<NonZeroU16>`; segment objects never emit a `markdown` key. `segments` is omitted when empty and defaults to empty on decode; there are no singular `markdown` or `max_lines` fields on `ToolResultDisplay`.

Each segment's `max_lines` is an advisory visual-row hint for brief clients (default 4 when omitted), preserved only with nonempty segment `text` and never a server-side cut.

`header_suffix` is terminal-safe single-line plain text of at most 256 Unicode scalar values, shown at the end of the header, and may stand alone with empty `segments`. `failure_reason` is an optional direct tool-owned reason honored only for confirmed failures, sanitized and bounded by the shared projection; it is never rendered as Markdown or as the header suffix.

Each segment's complete `text` is independently capped at 65,535 Unicode scalar values including `[truncated]` and any Markdown fence delimiters and language tag, with no aggregate cap. Clients render `Markdown` through sanitized Markdown and `Plain` as inert text without markup interpretation. Callback text is never stored: replay recomputes segments through the validated provider callback. Clients render framed segments below the tool with separators between adjacent rendered segments.

When a before or after tool hook actually changes arguments or the outcome, the executor sets `hook_rewritten` (not on hook presence alone) by comparing with the hook input, excluding ordinary normalization, bounding, and framework options. The flag reaches live, replayed, and background callbacks, with legacy records defaulting to false. Clients show a separate rewrite notice once even when result frames are hidden; never store extra raw data for this.

For trusted virtual or mixed results, `read`, `write`, and `edit` supply `failure_reason` from their owned provider extra and typed per-target output; legacy rows without trusted metadata use the shared generic projection and never parse result text.

`ToolPresentationHandle::submit_extra(Map<String, Value>)` accepts one provider observation object per invocation, at most 512 KiB as compact serialized JSON for every provider, built-in or custom. Duplicate, late, or oversized submissions are rejected without replacing accepted data, and submission closes at execution return or cancellation. Only a confirmed result retains it; unobserved, malformed, rejected, or unknown outcomes discard it. This storage limit is separate from per-segment Markdown scalar caps.

Accepted extra persists only as optional `DialogMessage.extra.tool_presentation.provider_extra` beside the canonical tool result. It is storage metadata, not conversation content: exclude it from model input, hooks, raw events, presentation DTOs, token accounting, continuation fingerprints, and cache identity. Callback Markdown is never stored there.

Tools MUST NOT use extra, background report data, or other tool storage to persist presentation content—rendered Markdown, ANSI styling, preformatted diffs, labels, separators, or other layout fragments—even inside structured fields. Persist only bounded semantic observations needed for reconstruction and generate all formatting in `render_result`.

Bounded execution provenance qualifies: `shell` may store its effective post-hook, pre-expansion `command` and `shell_type` in `provider_extra`, never result output and never an `env` map. If that stored command must be shortened to fit 512 KiB, it ends with an explicit omission marker and remains display-only; executed commands, canonical history, and full approval `command` text never change.

Optionally return a stable nonempty `Tool::display_id(&self)` to verify replay ownership. Display eligibility and that ID are recorded in compact private metadata, never emitted in presentation DTOs. Replay validates the ordered assistant batch, position, session, call, and tool attribution, then pairs the current provider and passes saved extra only when the stable ID matches.

Missing or ambiguous provenance, unknown outcomes, unavailable providers (including removed or disabled tools), or empty callbacks produce no frame or synthesized Markdown; a valid `outcome_unknown` suppresses only its own frame. Malformed private fields must not disable reference redaction. Legacy tool messages without valid presentation metadata project as generic `collapsible` rows without inferring presentation from result text.

Background task reports use the same verified result callback and display metadata rules with the original invocation's true result. A transferred call's acknowledgement row is `backgrounded` and never receives the final body or callback.

A settled wait's presentation carries ordered `consumed_report_execution_ids` from durable receipt links. Clients group matching reports after that wait before the batch footer; never accept provider-authored links or use them for model input or request identity.

Background task descriptions resolve from the original top-level description, otherwise the invocation summary, otherwise the tool name. Stored tasks, acknowledgements, and reports retain the resolved description, and the report presentation uses it as its title.

Built-in display choices include `shell` (`stream` and a bounded `tool` preview) and subagent launch/resume tools (`reference` links). With valid `command` and `shell_type` provenance, `shell` returns a dialect-tagged literal command fence segment (`max_lines: 4`) and a bare literal output fence segment (`max_lines: 8`); otherwise it returns only the output segment (`max_lines: 8`), never synthesizing a command.

`read` adds only a success file-information suffix, distinguishing partial counts from whole-file data and omitting unverifiable data. In `hashline` mode it also includes snapshot tags and line numbers.

`write` on disk shows the original requested content as additions only on confirmed success, without reading the old file. On virtual targets it presents only the confirmed value-free status and permitted feedback, never the requested content as a diff; `content_withheld` suppresses content presentation entirely. Only a rewritten disk request receives an original-request label, which is not evidence of actual file contents.

`edit` renders confirmed changes in file order with `-` and `+` lines and nearby context, without per-line numbers or separators between markers and text. Omit file headers and range rows for a single file and single hunk, and separate disjoint hunks by line position. Identify each file once in multi-file results, including both move endpoints. Retain actual target context when rewritten; warnings and partial-failure diagnostics stay distinct, and unapplied changes are never shown.

`edit` stores only confirmed file operations and paths, ordered semantic hunks (old/new locations, typed changes, verbatim source lines, EOF state), and individual diagnostics or omission markers, submitted under the generic 512 KiB compact-JSON extra budget (`PROTO-API-13`). Markers, range rows, file titles, fences, and Markdown are generated only by `render_result`.

`write` and `edit` share a literal-safe `diff` fence with no leading caption or blank row on ordinary success. Their display data is bounded provider-extra metadata excluded from model input, hooks, and canonical output and uses the engine's editable view rather than the compact model preview.

`bgtask_list` and `bgtask_get` render literal fenced text; `bgtask_wait` and `bgtask_stop` add no frame; other built-ins use generic `collapsible` without a frame. No built-in performs a server-side line cut.

`write` and `edit` supply an explicit 8-row result hint. `shell` supplies 4-row command and 8-row output hints when its command segment is present, and an 8-row hint in its output-only fallback; other built-ins leave the row budget to the client, and running previews keep independent limits.

See [CLI frontend configuration](/configuration/frontend-cli#tool-presentation) for renderer rules and [daemon tool presentation RPC](/presets/daemon#tool-presentation) for wire fields, reads, and client clipping behavior.

## Turn injection and append receipts

`SessionLease::append_message_with_receipt(&self, agent_id, message) -> CoreResult<MessageAppendReceipt>` performs the same serialized commit as `append_message`. `MessageAppendReceipt.removed_positions` is a sorted, unique list of zero-based removals from the pre-append history plus the appended entry. The default delegates once to `append_message` and reports no removals; stores that remove history messages must override it and report exact removals. The official memory and JSONL stores preserve complete history and report no removals. Never infer success after an ambiguous write.

A committed live-injected message keeps its requested role and carries `extra.turn_injection = {"id": <string>, "source_id": <string>}`. This reserved marker is canonical provenance, not model content, and must not be serialized to a provider wire. Provider-facing copies may add the internal projection key, which is never persisted or sent on any wire.

After an ordinary durable append, the runtime publishes `TURN_INJECTION_USER_COMMITTED` or `TURN_INJECTION_SYSTEM_COMMITTED` once for the committed role, before the next model request. Pending, withdrawn, failed, and mandatory background reports never publish; deduplicate by exact target and injection ID.

Runtime injection writes retain the append receipt with the lease-owned write even when the waiter drops. Reconciliation applies each received removal position, in order, to the exact pre-append history plus the injected message. Reject invalid, duplicate, unsorted, or out-of-range positions, ambiguous outcomes, and unexplained drift; do not infer removals from another extension's configuration or bypass tool-history validation.

## Shared slash commands

In `init`, obtain the root registry with `scope.get_or_init_service(CommandRegistry::default)` and register a `SharedCommand`. A command's `spec()` declares its canonical `name`, optional `aliases`, required `summary`, `grammar`, and `input_policy` (omitted from JSON at its default). The nonblank `summary` describes the command name and aliases.

The grammar is a list of complete `alternatives`; each alternative contains an `arguments` list and may override the command's input policy. Each argument descriptor has a `name`, optional `syntax_label`, `kind`, `cardinality`, and optional `candidate_source`.

`syntax_label` is a nonempty single-line display spelling for one non-fixed value (for example `provider/model:level`), omitted from JSON when absent and falling back to the argument name.

Protocol derives complete usage and compact completion syntax from the grammar; neither `CommandSpec` nor its wire form contains a `usage` field, and no command-specific usage string is supplied.

The serializable `CommandSpec` is exposed directly by the daemon's `command.list` method.

Argument kinds are `token`, `session_id`, `literal`, `choice`, `free_text_remainder`, and `raw_remainder`. `literal` serializes as `{"kind":"literal","value":"...","description":"..."}` and `choice` serializes as `{"kind":"choice","values":[{"value":"...","description":"..."}]}`.

Cardinalities are `required`, `optional`, `zero_or_more`, and `one_or_more`.

Candidate sources are either `sessions` or a caller-supplied `context` key. Each alternative may also declare named `options`; every option has a canonical `name`, `long` spelling, optional `short` spelling, `description`, `arity`, and `repeatable` flag. An argument's `syntax_label` is likewise omitted from serialized JSON when absent.

The command summary describes its name and aliases; each literal (including subcommands and confirmations), each choice value, each named option, and each fixed option value has its own static description. The short and long spellings of an option share that description.

Both shared-command and caller-command registration reject malformed descriptors, duplicate command names or aliases, aliases colliding with canonical command names, and missing, blank, or control-bearing summaries or static descriptions.

Contextual and segmented candidate sources must provide nonblank safe descriptions; undescribed dynamic candidates are ignored before deduplication.

Every intermediate navigation stop needs its own navigation description, never one borrowed from a descendant. Descriptions are display metadata and do not change parsing or insertion. There is no legacy `takes_argument`/`arg_kind` descriptor or unparsed-argument execution path.

`CommandSpec.input_policy` is a `CommandInputPolicy` whose default is persistent history with echo enabled; it is omitted from serialized JSON when default. `CommandAlternative.input_policy` is an optional override, omitted when absent and otherwise overriding the command policy.

The policy object has `history` and `echo` fields, and `history` serializes as `"none"`, `"process"`, or `"persistent"`. `None` excludes a submission from both recall and durable history, `Process` permits volatile recall only, and `Persistent` permits both recall and durable history when available; echo is independent.

Policy resolution is a pure, nonexecuting Protocol operation. It uses the shared command recognition, aliases, and grammar: the first complete alternative selected by strict parsing supplies its override or inherits the command policy, even if later domain validation or execution fails.

For recognized commands with invalid arguments it selects the most restrictive history and echo settings across the command and its alternatives; ambiguous command names include every matching canonical name or alias. `None` is more restrictive than `Process`, which is more restrictive than `Persistent`, and any suppressed echo wins.

Ordinary prompts and unmatched input use the default. Policy resolution neither runs a handler nor makes malformed input executable (`PROTO-API-08`, `PROTO-API-10`).

These fields are part of the existing `CommandSpec` returned by daemon `command.list`; they add no daemon command or JSON-RPC method. CLI-local commands remain outside the shared registry and are not returned by `command.list`.

Implement `SharedCommand::kind` as a pure classification of each complete parsed invocation: `CommandKind::Query` for reads, previews, and confirmation prompts; `CommandKind::Action` for mutations. The registry classifies after strict parsing and before execution.

A standalone Query receives no `OperationContext`; a Query nested in an outer operation receives only a nested context, without completion authority. An Action receives the operation context for its one owner to complete. Its owner should delegate with nested contexts rather than create duplicate completion authority.

`SharedCommand::execute` receives the parsed `CommandInvocation`, optional `OperationContext`, command context, and invocation; it does not receive raw unparsed arguments. Its `command_name` is canonical; each argument carries its descriptor `name`, decoded `value` (or exact source text for `raw_remainder`), and `raw_span` in the original line.

Span offsets are UTF-8 bytes, start-inclusive and end-exclusive. Return a `CommandOutput` with `content`, `is_error`, and optional non-empty `extra`. These output fields are informational only: they are not event receipts and must not be used to synthesize lifecycle events or other business/UI effects.

The shared parser accepts one command line and requires the entire input to match a declared alternative before invoking a handler. It rejects unknown commands, unmatched forms, surplus arguments, and unfinished quotes or escapes.

Command recognition requires the source, after leading Unicode whitespace, to begin with an unquoted and unescaped literal `/` (`PROTO-API-08`). Unicode whitespace outside quotes separates tokens; adjacent unquoted, single-quoted, and double-quoted segments join one token.

Single quotes are literal, an unquoted backslash escapes the next character, and inside double quotes only `\"` and `\\` are decoded (other backslashes are retained). Empty quoted segments form empty tokens.

This is shell-like quoting only: there is no shell execution, variable or command expansion, operator processing, comment syntax, or wildcard matching.

For ordinary shared commands, daemon `command.execute` returns raw `CommandOutput` for a `Query` and `OperationResult<CommandOutput>` for an `Action`; classification is by the parsed command's `kind`, never a command-name whitelist or output inspection. The caller-bound `/config` route returns raw output for reads and previews.

After a confirmable preview reply has fully flushed, the originating connection receives a private `command.confirmation_ready` notification carrying the original preview request ID; the client waits for it, then sends ordinary confirmation input on that connection. No confirmation token is sent over RPC and no subscription is needed.

An admitted mutation returns an operation result with the Loader-issued identity.

`/config reload` is the shared explicit reload action and declares the Protocol reload terminal; the calling ingress transfers its original root operation context unchanged to Loader, which alone publishes reload feedback and completion. `/reload` is not an alias or registered command.

The daemon's separate direct `config.reload` JSON-RPC method remains unchanged. Neither reply enrolls the caller in event subscriptions or proves notification delivery. See the [daemon JSON-RPC reference](/presets/daemon#methods).

Completion is generated from the same grammar and optional candidate sources; no command-specific completer is required.

Completion labels and hints use compact Protocol-generated syntax derived from the active grammar, while `/help` expands the complete alternatives with the matched visible spelling.

Multi-alternative entries put the visible name, aliases when applicable, and summary on one group heading followed by indented full usage alternatives, while single-form commands retain one line.

Syntax roles are local presentation metadata and are never serialized as styling or ANSI control bytes in RPC or plain output. `CompletionCandidate::insert_text` is the encoded lexical insertion for its complete token replacement, and `replace_range` uses UTF-8 byte offsets.

A candidate may include an optional `cursor_offset`, a relative UTF-8 byte offset into `insert_text` on a valid character boundary, to place the cursor inside its insertion (for example inside empty quotes or brackets) with no trailing space; it is omitted for ordinary end placement.

A descriptor may opt into syntax-only raw-remainder completion from a caller-scoped static source keyed by a preceding decoded token: `config_values` for `/config set` keyed by the decoded `path` argument, and `config_paths` for `/config` paths.

The static source preserves surrounding raw bytes outside the current atom—quotes, spaces, suffix text, and quoted commas in arrays—never shell-encodes inserted embedded syntax, completes only unambiguous positions, and returns no input echo or actual configured values.

Completion does not run handlers or infer candidates from hidden state. TUI-local commands are not registered shared commands and do not appear in daemon `command.list`.

## Command presentations and caller-bound routes

`Presentation` has a `target: PresentationTarget` (`Message` or `Popup`), a static `template: String`, and `quote_blocks: bool`, which defaults to false and is omitted from wire JSON when false.

Use `Presentation::message(template)` or `Presentation::popup(template)` to choose the route, `.plain_text()` for an unstyled fallback, `.push_literal(&str)` to append projected data as inert text, and `.push_timestamp(unix_ms, pattern)` to append an inline timestamp directive.

`CommandOutput.presentation` is `Option<Presentation>`; `CommandOutput::presented(presentation: Presentation, is_error: bool) -> Self` derives plain `content` from the presentation. When the field is `None`, serialization omits it and the existing output shape is unchanged.

Presentation templates use the shared status-style tags and brace escapes, with no variable environment: ordinary `{names}` remain literal including braces, except explicit inline timestamp directives parsed by `parse_presentation_timestamp(expression) -> Option<PresentationTimestamp<'_>>` (`{ts:<unix_ms>[|<pattern>[|<zone>]]}`, `PROTO-API-09`).

`<pattern>` accepts `raw`, `short`, or any timestamp pattern from [Display formats](/configuration/frontend#display-formats); `<zone>` accepts `local`, `UTC`, `±HH:mm`, or an IANA zone name. In timezone-aware clients, `short` adapts to the target zone (`HH:mm` today, `MM-dd HH:mm` within 180 days, `yyyy-MM-dd HH:mm` otherwise).

`Presentation::plain_text()` stays pure without clock or system-timezone lookup: `UTC` and fixed `±HH:mm` offsets render directly (`yyyy-MM-dd HH:mm` for `short`, `yyyy-MM-dd HH:mm:ss` by default), omitted or `local` falls back to UTC with a trailing `Z`, and invalid patterns, out-of-range dates, or IANA names fall back to raw milliseconds.

Inserted data must use `push_literal(&str)` so braces and controls cannot forge style tags or `{ts:...}` directives (for example, <span v-pre>`{{ts:123|short}}`</span> remains literal).

Structured popups (such as `/config`, `/provider ls`, and `/usage`) MUST use the shared `PROTO-API-09` semantic foreground roles, separate peer sections with blank lines, scope styles with `{reset}`, and keep every state distinguishable by text or labeled symbols without color.

With `quote_blocks = true` on a popup, a sequence of leading Markdown `> ` markers denotes nested quotes; keep the markers in plain content and RPC, and styled clients may render bars. No other Markdown interpretation is implied.

A direct command presentation is returned only to its invoking frontend or daemon connection; it is not a public event, generic output hook, session message, or effect receipt.

`FrontendPresentationEvent { session_id: SessionId, presentation: Presentation }` is published on `topics::FRONTEND_PRESENTATION` (`frontend.presentation`) for one exact live session scope. The event carries no `content` field and has no global audience.

A daemon notification subscription is session-only; its `params` additionally contain `content`, the style-free fallback from `presentation.plain_text()`. Command replies are not forwarded on this topic.

Caller-bound handlers use the separate `CommandKind::Caller` route and `CommandRegistry::execute_caller`; ordinary `execute` does not invoke them. A trusted ingress supplies each origin's non-serializable `CommandCaller`; request JSON does not supply identity or continuation state.

Apply one `CommandRegistry::view(include_callers: bool)` consistently to help, listing, completion, and preparation. A view that excludes callers also hides their command names and aliases.

For `/config` completion, only exact eligible leaves have static owner-provided purpose descriptions; branch stops carry navigation help, and descriptions neither authorize access nor reveal values.

For `/config set`, owner-approved static syntax hints supply booleans, paired quotes, explicitly allowed quoted enum choices, and matching array brackets/elements, placing the cursor inside empty pairs via `cursor_offset`; no actual values, callbacks, dynamic schema, dynamically enumerated collection members, or protected entries are suggested.

`/config show [path]` accepts one optional trailing separator outside quotes for inspection only, selects verified registered keys by complete decoded path-segment prefix (exact key and all registered descendants), and groups output by TOML parent section.

Tables and arrays of tables use unnumbered `<table>` and `<array of tables>` markers followed by nested Markdown blockquotes with full escaped TOML section paths and one `[[path]]` section per table-array element; annotations carry `default`/`apply`/`source` plus `pending` and `origin` when applicable.

Declared settings are public by default inside each owner's typed schema.

Explicit hidden fields/subtrees and unrecognized paths are grouped under `Protected settings` with leaf names as `key = <hidden>` under their TOML parent section. Opaque subtrees are shown as their own `[path]` section followed by `<hidden>`, with no hidden counts or child names below an opaque node.

Selected command-tainted or unproven inputs and `!command` output are withheld rather than substituted by a default.

Visibility is decided solely by the registering owner, never hardcoded by shared code or domain; excluded members never hide public values or reveal their presence, and dynamic members are not enumerated.

`/config status` is value-free: only authorized public names and visible counts are listed for pending restart paths, unsaved overlay entries, and saved-but-masked entries, with a generic source-participation hint (`none`, `present`, or `unknown`) and no source name, path, or value.

The `topics::SESSION_DELETED` event carries `SessionDeletedEvent { session_id }` on a Reliable root topic and is published only after confirmed stored-data deletion succeeds (`CTR-EVT-02`, `PROTO-API-03`, `AGT-API-09`). It is the deletion signal; a successful command's `extra.deleted_session_id` is informational only.

A live `session.closed` reports live closure, not stored deletion: if deletion fails after close, no `session.deleted` follows, while deleting a stored-only session emits no `session.closed`. Consumers must use explicit daemon subscriptions where applicable and must not assume an order across event topics or command replies.

See the [architecture guide](/developer/architecture) for extension and protocol boundaries and the [configuration overview](/configuration/) for user-editable settings and reload behavior.
