# Authoring User Extensions

`user_extensions/` is the home for independently authored Rust extensions. A runnable extension implements `rcode_core::Extension`, exports a static factory, and is compiled into a preset or standalone program through `rcode-build` metadata discovery.

The intended boundary is zero modification to `core/`, `contracts/protocol/`, and unrelated official extensions: follow the core North Star's `DIR-INV-04` guarantee (the directory invariant is stated in [`core.spec.md`](../core.spec.md); core APIs are described in [`core/spec.md`](../core/spec.md)).

The normative directory contract is [`spec.md`](spec.md): `UEXT-INV-01..06` and `UEXT-EXC-01..03`. The starter crate at [`starter-template/`](starter-template/README.md) demonstrates a tool, a reloadable config namespace, hooks, and isolated tests.

## Choose a Crate Shape

### Runnable extension

Use a runnable crate when the code owns behavior or runtime resources. In this repository, keep its component specification at the crate root, not under `src/`:

```text
user_extensions/my-guard/
├── Cargo.toml
├── Cargo.lock
├── spec.md
├── tasks.md
├── README.md
└── src/
    └── lib.rs
```

`Cargo.toml` declares a factory entry for static discovery:

```toml
[package.metadata.rcode]
entry = "create_extension"
```

Export a public factory with the required signature and implement `Extension` with a unique name and an explicit `checkpoint_participation()` result.

Return `CheckpointParticipation::Stateless` when the extension owns no checkpointed runtime state. If it owns such state, implement a core-owned `CheckpointParticipant` and document its schema version, payload, redaction, compatibility, and fail-closed restore behavior.

Config, service registrations, and hooks are rebuilt at startup; do not persist them as checkpoint payloads.

### Optional `*-contract` crate

For a new feature domain that needs stable types shared by multiple extensions, publish a thin crate such as `my_feature-contract`. `CTR-API-04` in [`contracts.spec.md`](../contracts.spec.md) allows this decentralized contract pattern.

The contract crate has no `Extension` implementation, runtime I/O, or `[package.metadata.rcode]`; it exports only zero-I/O DTOs, traits, and typed keys/hooks/topics. It may depend on `rcode-core` and optionally `rcode-protocol`.

Give every contract item a feature-owned namespace such as `my_feature.*`; do not claim the core namespaces (`config.*`, `signal.*`, `session.*`, `agent.*`, `llm.*`, `tool.*`, or `frontend.*`).

Put the contract in one crate and let both the feature implementation and sibling hooks depend on it. This provides one shared type definition without changing `contracts/protocol/`, `contracts.spec.md`, or unrelated extensions. A contract crate is not a substitute for the runnable extension crate.

## Authoring Rules

The requirements below summarize [`UEXT-INV-01..06`](spec.md#child-entry-requirements):

1. **`UEXT-INV-01` — layout:** keep each in-repository extension under `user_extensions/<name>/` with a kebab-case child directory, `Cargo.toml`, `Cargo.lock`, root-level `spec.md`, `tasks.md`, `README.md`, and `src/lib.rs`. Each crate is a standalone workspace with explicit dependency versions and path dependencies to project crates.
2. **`UEXT-INV-02` — discovery and ownership:** implement `rcode_core::Extension`, choose a unique extension name, declare the metadata entry, export the factory, and explicitly choose `Stateless` or a checkpoint participant. Participant IDs must be path-safe and must not collide with the root participant ID.
3. **`UEXT-INV-03` — typed collaboration:** depend on `rcode-core`, `rcode-protocol`, and thin `*-contract` crates. Integrate with public registries, service traits, typed hooks, and topics instead of reaching into sibling implementation modules.
4. **`UEXT-INV-04` — scope and reload safety:**
   - Read owned settings from `Scope::config()`.
   - Register side-effect-free `HOOK_CONFIG_VALIDATE` callbacks for reloadable config.
   - Honor `HookOutcome::Continue` versus `ShortCircuit`.
   - Do not mutate sibling state.
   - Activate config-dependent resources in `post_init`, after successful startup validation and the restart-required registry freeze.
5. **`UEXT-INV-05` — component specification:** document these in root `spec.md`:
   - the purpose and public hooks/events/services,
   - the config namespace and checkpoint participation,
   - quiesce/drain behavior and producer and publisher ownership,
   - restore compatibility and external-state verification,
   - acceptance criteria.
6. **`UEXT-INV-06` — isolation:**
   - Use `Scope::new_root` for pure unit tests.
   - Ordinary extensions keep isolated `Engine` tests in memory: register one in-memory `dyn CheckpointBackend` (`InMemoryCheckpointBackend`) and explicitly declare root participation, without importing sibling `rcode-checkpoint-support`.
   - Test backend implementations themselves in isolation (`CTR-INV-11`).
   - Do not mutate process environment, current directory, or ports, and do not use a real home directory or production checkpoint path in tests.

The exclusions in [`spec.md`](spec.md#exclusions-must-not) are equally binding:

- **`UEXT-EXC-01`:** a component `spec.md` never lives under `src/` or another internal subdirectory.
- **`UEXT-EXC-02`:** implementing or integrating a user extension never requires source edits to `core/`, `contracts/protocol/`, or `extensions/*`.
- **`UEXT-EXC-03`:** follow `CTR-INV-11` and `ARCH-INV-02`:
  - a user extension never depends on `presets/*`, `build_support/`, official extension internals, `rcode-checkpoint-support`, or another shared runtime component, and never uses dynamic library loading.
  - implementing a backend does not permit importing sibling implementations such as `rcode-checkpoint-support` or registering an unselected backend.
  - only a provider explicitly selected by the composition may register the checkpoint backend on its behalf (`CTR-INV-08`, `CTR-INV-11`).

## Configuration, Hooks, and Tools

Give each extension its own stable top-level config namespace. Deserialize its section into a typed config owned by that extension, with explicit defaults and unknown-field handling. Read the committed snapshot on each operation rather than keeping an untracked copy.

Register a side-effect-free `HOOK_CONFIG_VALIDATE` callback during `init`; validation must not activate or mutate runtime resources. Core runs it during startup and atomic reload. On every expected rejection, set `ConfigValidationPayload.rejection_reason` to `Some(ConfigDiagnostic::new(owner, field, code, guidance))` and return `HookOutcome::ShortCircuit`.

Every owner must supply an actionable diagnostic: the owner name, the narrowest static field or rule label, a stable `code`, and `guidance` stating the violated constraint or corrective action. Never derive public text from raw values, dynamic keys, or arbitrary error strings. The same diagnostic is reported once to all subscribers through `CoreError::ConfigReloadRejected`, the rendered `ConfigReloadFailedEvent.reason`, `operation.message.content`, and private errors.

The existing `post_init` callback runs after successful startup validation and restart-required registry freeze, so activate resources derived from startup config there. Apply committed reloads from `run`.

For owner-scoped typed config, register declarations and facts through `rcode-config-contract`'s `OwnerRegistration` during `init`; the existing validation callback calls `BindingRegistry::verify()` before evaluating its candidate. `BindingGraphError::diagnostic(owner)` supplies a `ConfigDiagnostic` for a graph failure, which sets `rejection_reason` and returns `HookOutcome::ShortCircuit` like any validator rejection. This uses the existing lifecycle and does not add a Core phase.

### Session settings and scoped tools

Fields declared with `ApplyTiming::NewSession` are captured into a session's immutable settings when it is created (`CQC-INV-90`). Your owner registration binds them with `register_session_field`, and session-bound code reads validated values with `session_setting`. Only ordinary fields with safe declared dependencies, including transitive sensitivity, may participate: never capture credentials, raw configuration documents, or extension internals. Presentation visibility does not change classification, and resolved `!command` inputs follow the same rules as literals (`PROTO-API-01`).

Captured settings live in reserved `SessionMeta.extra["session_settings_v1"]`, reject caller injection, and never enter model requests (`PROTO-API-01`).

`SessionStore::initialize_session_settings` and `SessionSettingsInitializer` fill only missing settings and model selections under one lease (`PROTO-API-06`). For context-dependent tools, override `Tool::definition_scoped`; `definitions_scoped` and `get_with_definition_scoped` sample it once, and `keys::TOOL_PRIMARY_MODEL` carries the current primary target (`PROTO-API-04`). See the [extension guide](../../docs/developer/extensions.md#session-settings-and-scoped-tools).

Extension configuration contributions through `ConfigOverrides` are plain data merged by `rcode-config-loader`; they are never persisted to TOML or checkpoints and cannot change restart-required configuration.

A runtime batch that would alter a restart-required raw subtree is rejected without partial installation. On a repeat preparation pass, only the offending owner's contribution for that pass is discarded while its prior accepted contribution is kept and other owners continue.

After a successful pass with restart violations, the Loader emits a best-effort internal `config.extension.restart_rejected` warning without an operation ID, paths, values, owner IDs, or raw errors.

A composition that includes `rcode-config-loader` must explicitly select that trusted registered instance as the configuration source coordinator. Configure it with `EngineBuilder::with_config_source_coordinator("config_loader")` before building the engine.

Only that instance privately receives the store-bound configuration source authority. That authority covers startup replacement (`replace_initial`) and full source-mode reload proposals (`propose_reload` / `propose_reload_with_snapshot`).

All public whole-document `ConfigStore` write entry points are removed, including startup and hot settings. There is no direct write path, compatibility shim, or hot-only fallback.

No extension may mint authority from an existing scope or obtain or publish the configuration source authority through services, scopes, source passes, or discovery metadata. No sandbox bypass exists.

Use the public typed hook constants in `rcode-protocol` for core protocol hooks (for example, `rcode_protocol::hooks::SESSION_BEFORE_TURN`). Hook callbacks must return the correct `HookOutcome`; a `ShortCircuit` is control flow, not an error.

For tools and other shared capabilities, use the public protocol registry/service and preserve caller-supplied snapshots such as `&WorkspacePolicy`. Keep operations within the requested capabilities and output limits.

Reserved tool names cannot be registered as custom tools, even when the corresponding built-in is disabled: `read`, `write`, `edit`, `shell`, the subagent tools, and the `bgtask_*` tools reserve their names at startup. Rename a custom tool that used `read` or `write`, and update any `allowed_tools` entries from the old `read_file`/`write_file` names to `read`/`write`.

### Tool presentation

Tool providers control only display hints and projections, never execution, model input, hooks, or feedback. Override `Tool::presentation` to return `ToolPresentationHints` (`mode`, optional `title` and `summary`); the default is the generic `collapsible` mode with no live body. Network and streaming tools should declare `stream`, and subagent bridge tools should declare `reference` with typed child links. When no distinct `title` is declared, the original invocation description becomes the presentation title.

Built-in titles for `read`, `write`, and `edit` append a compact target path (`…/src/main.rs`) after a distinct invocation description, separated by ` · `; moves show `source → destination` and multiple targets show the first plus `+N` in request order, using parsed path fields only.

For live updates, override `Tool::execute_presented` and use the supplied `ToolPresentationHandle::set_preview(Some(ToolPreview))` (or `None` to clear). `ToolPreview` carries plain-text `title` and `message`, `kind` (`status`, `thinking`, `answer`, or `tool`), and `max_lines` (normalized to 1–32 visual rows); title plus message tail stay within 4096 UTF-8 bytes. Previews are revisioned replacements, cleared on settlement, cancellation, or ownership loss, and never stored or replayed.

Optionally override `Tool::render_result(&self, call, result, extra, hook_rewritten) -> Option<ToolResultDisplay>` from the original assistant call, final `ToolCallResult`, accepted provider extra, and the framework's rewrite flag; the default returns `None`. The flag reaches live, replay, and background callbacks, with legacy history defaulting to false. It runs once after hooks, output limits, and validation, must never re-execute the tool or perform I/O, and is capped at 64 KiB with an explicit `[truncated]` omission marker.

Returned `ToolResultDisplay` carries Markdown, an optional `max_lines` visual-row hint, an optional `header_suffix`, and an optional direct tool-owned `failure_reason`. `max_lines` is advisory for brief clients (default 4), preserved only with Markdown; `header_suffix` is single-line plain text of at most 256 UTF-8 bytes at the very end of the header and may stand alone with empty Markdown. `failure_reason` is honored only for confirmed failures and is sanitized and bounded by the shared projection; it is never rendered as Markdown or as the header suffix. Never store extra raw content for display.

When a before or after tool hook actually changes arguments or outcome, clients show a separate rewrite notice once from the `hook_rewritten` flag, even when result frames are hidden. Callback Markdown is never stored; replay recomputes it.

Built-ins include literal code for `shell`, reference links for subagent tools, and a file-information suffix for `read` (with `hashline` snapshot tags and line numbers). `write` renders the original requested content as additions only on confirmed success, labelled as the original request only when rewritten. `edit` renders confirmed changes in file order with `-` and `+` lines and nearby context, without per-line numbers or separators between markers and text.

Omit file headers and range rows for a single file and single hunk, and separate disjoint hunks by line position. Identify each file once in multi-file results, including both move endpoints. Retain actual target context when rewritten; warnings and partial-failure diagnostics stay distinct, and unapplied changes are never shown.

`edit` uses the engine's editable view, not the compact model preview, and stores only confirmed operations and paths, ordered semantic hunks (old/new locations, typed changes, verbatim lines, EOF state), and diagnostics or omission markers within 16 KiB compact JSON under `PROTO-API-13`. `render_result` generates all markers, ranges, fences, and Markdown; no formatting is stored.

`write` and `edit` share a literal-safe `diff` fence with no leading caption or blank row on ordinary success. Display data is bounded provider-extra metadata, excluded from model input, hooks, and canonical output.

`bgtask_get`/`bgtask_list` render literal fenced text; `bgtask_wait`/`bgtask_stop` add no frame. Only `write`, `edit`, and `shell` supply an explicit 8-row result hint; other built-ins leave the row budget to the client.

Use `ToolPresentationHandle::submit_extra` to supply one provider display object per invocation, at most 16 KiB as compact JSON; duplicate, late, or oversized submissions are rejected. Only a confirmed result retains it, stored under `DialogMessage.extra.tool_presentation.provider_extra` and excluded from model input, hooks, raw events, DTOs, token accounting, fingerprints, and cache identity. Return a stable `Tool::display_id` so replay can verify the provider before passing saved extra; unmatched or unknown cases produce no frame. See the [provider guide](../../docs/developer/extensions.md#tool-presentation-providers) and [CLI renderer rules](../../docs/configuration/frontend-cli.md#tool-presentation).

Tools MUST NOT use extra, background report data, checkpoints, or other tool storage to persist presentation content—rendered Markdown, ANSI styling, preformatted diffs, labels, separators, or other layout fragments—even inside structured fields. Persist only bounded semantic observations needed for reconstruction and generate all formatting in `render_result`.

Every exposed tool, including user extensions, receives the reserved top-level `description` field (required only when `Tool::requires_description` returns true; default false) and the optional reserved `bgtask` object in its provider schema. A supplied description is a nonblank single-line phrase without control characters of at most 32 Unicode scalar values.

A definition must not declare or require `description` or `bgtask`, and executable raw schemas must be provably safe to extend with both. The framework strips `bgtask` before original validation and execution, forwards the validated `description` only to tools requiring it, and revalidates hook rewrites. Background task descriptions resolve from the top-level description, otherwise the invocation summary or tool name, and persist in stored tasks, acknowledgements, and reports.

Background task report results use the same display callback rules as ordinary results, with the resolved background description as the report title.

### Provider Ownership

`ProviderRegistry` is one root-scoped service. Reuse it rather than creating or shadowing it in a child scope. During `init`, claim a unique owner with a pure declaration before the root config store freezes (`PROTO-API-05`):

```rust
use rcode_protocol::{ProviderDeclaration, ProviderRegistry};
use std::sync::Arc;

let registry = scope.get_or_init_service(|| Arc::new(ProviderRegistry::new(scope)));
let owner = registry.claim_owner(
    "my_extension",
    ProviderDeclaration::fixed(vec!["local_provider".to_owned()]),
)?;
// Retain owner for activation after startup validation.
```

After the initial declaration map is published and validation succeeds, activate the extension's complete physical provider set with `owner.replace_all(registry.generation(), providers)`, where `providers` contains `Arc<dyn LlmProvider>` values. An empty set disables its providers. Retain the owner and apply committed changes using the current generation; stale generations are rejected.

For configuration-dependent IDs, use `ProviderDeclaration::physical` with a pure callback returning the complete `(ID, identity)` set for the supplied snapshot. Declare disabled IDs too. Duplicate IDs and cross-owner conflicts reject the candidate without partial publication. Committed reloads can add, transfer, or remove IDs; removed or reassigned activations retire before new work is admitted.

Migrate old `declare_plugin`, `PluginProviderOwner`, and `ConfiguredProviderOwner` integrations to `claim_owner` and `ProviderOwner::replace_all`. There are no `enable`, `replace`, `disable`, unrestricted `register`, `upsert`, or `remove` compatibility methods. Already admitted calls may finish with their captured provider; new dispatches recheck ownership and availability.

Virtual providers use `ProviderDeclaration::virtual_groups(callback, validator)` and an owner-installed router. Its pure validator sees the complete declaration graph, including disabled IDs. Resolve quota through `registry.usage()` and shared protocol services, not sibling extension internals.


## Integrate a Runnable Extension

1. Copy the starter crate or create a new crate under `user_extensions/<name>/`.
2. Rename the package, extension identity, config namespace, public types, and any tool/provider names that must be unique. Keep `entry = "create_extension"` unless you deliberately change the factory and metadata together.
3. To keep upstream preset files untouched, copy `presets/minimal/` or `presets/chatbot/` to a user-owned preset such as `presets/my_preset/`, or use your own custom composition. See [User Presets](../presets/spec.md#user-presets) (`DIR-INV-04`). If the copy is in another location, adjust its existing relative dependencies as needed.
4. Add the extension as a path dependency under `[dependencies]` in your copied preset's or custom composition's `Cargo.toml` (adjust the package/key to the renamed crate). The examples below assume a preset at `presets/my_preset/`; adjust the paths for other locations:

   ```toml
   my-guard = { path = "../../user_extensions/my-guard" }
   ```

   For the unrenamed starter crate, the path dependency is:

   ```toml
   rcode-user-starter-template = { path = "../../user_extensions/starter-template" }
   ```

5. Let `rcode-build` discover the dependency's `[package.metadata.rcode]` factory during the normal preset build. Do not add a manual factory call or source registration to `core/`, `contracts/protocol/`, or official extension crates.

   The starter is already standalone. When copying it elsewhere, adjust its project path dependencies to point to the corresponding crates.

6. Update the copied crate's own root `spec.md`, `README.md`, and `tasks.md` to describe the actual extension. Update its independent lockfile after renaming or changing dependencies, then test it directly from the repository root:

   ```sh
   cargo test --locked --manifest-path rcode/user_extensions/my-guard/Cargo.toml
   ```

Adding the dependency to your own composition is the integration boundary described by `DIR-INV-04`; copying a preset keeps upstream preset manifests and source untouched.

Alternatively, from the repository root, `cargo rcode-preset build <preset>`, `cargo rcode-preset run <preset>`, and `cargo rcode-preset test <preset>` compose an immediate authored preset without editing the preset manifest (`BLD-API-03`, `BLD-INV-05`).

The composition includes every direct `user_extensions/` child crate declaring `[package.metadata.rcode]`, excluding `starter-template`. The aliases are root-only and must be invoked from the repository root; the command forwards the working directory, arguments, diagnostics, and child exit status.

Supported commands are `build`, `run`, `check`, `test`, `clippy`, `doc`, `tree`, and `clean`. `build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored without injecting a second profile, and combining `--dev` with another profile is rejected. Arguments after `--` are never profile selectors.

Other `cargo rcode-preset` commands, direct stock Cargo commands, and `cargo rcode-<command>` workspace aliases do not inject a profile and remain unchanged.

The command adds discovered crates as normal direct path dependencies by package name. It preserves existing equivalent dependencies and their options, and drops removed extensions on the next invocation.

The command rejects ambiguous names, collisions, malformed metadata, and unsupported layouts with actionable diagnostics rather than silently replacing a provider.

Local extensions are trusted Rust code compiled into the binary; inclusion discovers the crate but does not authorize replacing the composition-selected checkpoint backend (`CTR-INV-11`).

The generated project lives under `rcode/presets/.local/<preset>/` and has an independent Cargo lockfile, so authored presets and their lockfiles stay unchanged (`PRE-INV-06`). A missing local lock is initialized from the source preset lock when present; an existing local lock is never refreshed from the source preset lock.

Cargo options after `<preset>` (`--offline`, `--locked`, `--frozen`, features, target) constrain only the inner Cargo invocation and apply to that local copy. The outer workspace alias bootstrap always uses `--locked` and fails rather than updating `rcode/Cargo.lock`. Each standalone extension and authored preset has its own lockfile; a consuming preset resolves the extension under the preset's lockfile.

Tests run against the actual local composition and preserve explicit and automatically discovered integration test targets and their options; stock-only assumptions may fail and are never silently skipped (for example, `minimal`'s stock empty-registry test can fail when local user extensions are present).

Custom presets used this way must follow the standalone single-entry `PRE-INV-01`/`PRE-INV-03` layout (a standalone binary crate with `[workspace]`, `src/main.rs`, and `build.rs`, not an arbitrary Cargo workspace) and tolerate relocation.

Cargo evaluates the build script working directory and `CARGO_MANIFEST_DIR` against the generated project, source-relative Rust paths remain relative to the original source files, and package assets are not mirrored.

Ordinary preset `cargo build`, `cargo run`, and `cargo test` commands with `--manifest-path rcode/presets/<preset>/Cargo.toml` are unchanged; local composition happens only through explicit `cargo rcode-preset` invocation.

## Checkpoint Ownership and Composition Setup

An extension declares whether *its own state* participates in checkpointing. Backend selection is independent of participation: a user extension may implement a `dyn CheckpointBackend`, but only a provider explicitly selected by the composition may register it.

Discovery alone is not authorization, and ordinary extensions never install or replace the backend (`CTR-INV-08`, `CTR-INV-11`). A composition owns exactly one root `dyn CheckpointBackend`, restore ordering, and the checkpoint namespace.

Production presets and custom programs using the standard file backend must explicitly register `CheckpointSupport` before `Engine::build()` (see [`checkpoint_support/spec.md`, “Preset and Custom-Program Integration”](../checkpoint_support/spec.md#preset-and-custom-program-integration)).

Choose one stable, unique, path-safe namespace per independent composition, such as `my_app`. It is passed to `CheckpointNamespace::new`, never loaded from the extension's configuration. `CheckpointSupport` creates the effective namespace directory under the configured root.

With the optional `checkpoint.directory` omitted, the root defaults to `~/.rcode/local/checkpoints`; with the namespace `my_app`, the effective directory is `~/.rcode/local/checkpoints/my_app`. The default retention is **3 complete generations**.

The composition may override the directory or retention through the `checkpoint` config section; those settings belong to the selected backend provider (`rcode-checkpoint-support` with the standard file backend), not to an unrelated extension that merely participates in checkpointing.

A composition must set checkpoint preparation and ordinary run-task drain timeouts independently. The standard values are **30,000 ms** for checkpoint preparation and **5,000 ms** for the post-checkpoint run-task drain; the latter is not a substitute for the preparation deadline. A typical builder setup is:

```rust
use rcode_checkpoint_support::{CheckpointNamespace, CheckpointSupport};
use rcode_core::{CheckpointParticipation, EngineBuilder};
use std::time::Duration;

let builder = EngineBuilder::new()
    .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
    .with_checkpoint_preparation_timeout(Duration::from_millis(30_000))
    .with_shutdown_timeout(Duration::from_millis(5_000))
    .register(CheckpointSupport::new(CheckpointNamespace::new("my_app")?)?)?;
let engine = builder.build()?;
```

In an actual preset, compose this with its generated extension registry and other builder configuration. If the root scope owns persistent application state, replace root `Stateless` participation with the root participant instead of silently omitting it.

When `CheckpointSupport` is the composition-selected provider, do not register a second backend: it activates the backend and registers the single backend service from its `post_init`, after startup validation and the restart-required registry freeze and before restore.

Even when the root or an extension is `Stateless`, every extension that owns event or data producers must implement the three `quiesce` phases (`StopIngress` → `DrainProducers` → `DrainObservers`):

- Stop external ingress.
- Keep trusted internal admission open through producer drain, and join the extension's producer and publication futures before returning from `DrainProducers`.
- Seal internal admission at the start of `DrainObservers` and drain observers.

A root-owned publisher outside a registered `Extension` must be stopped and joined before calling `request_shutdown()` or encapsulated in an ordered registered extension; the root has no `quiesce` hook (`CTR-INV-02`, `PRE-INV-03`, `UEXT-INV-05`).

The engine does not auto-install a backend. If no `dyn CheckpointBackend` service is available when `Engine::init` reaches restore, startup fails with `CoreError::ServiceMissing`; tests should match the variant rather than its type-name diagnostic.

For isolated `Engine` tests of an ordinary extension, explicitly register `Arc::new(InMemoryCheckpointBackend::new())` as the single `Arc<dyn CheckpointBackend>` and declare root participation with `with_root_checkpoint_participation`; never import sibling `rcode-checkpoint-support` (`CTR-INV-11`).

A backend implementation's own tests follow `CTR-INV-11` and test it in isolation. Never use `CheckpointSupport`, the production file backend, a real home directory, or a shared checkpoint path in isolated tests.
