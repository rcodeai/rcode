# User Extension Starter Template

This crate is a copy-ready example of a statically discovered `rcode_core::Extension`. It includes a `starter_template` config namespace, config validation and turn-input hooks, a no-I/O `echo_note` tool, explicit `CheckpointParticipation::Stateless`, and isolated unit tests.

See the parent [user extension authoring guide](../README.md) for the full `UEXT-INV-01..06` and `UEXT-EXC-01..03` contract.

## Copy and Rename

From the workspace root (`rcode/`), copy the directory into a new extension crate:

```sh
cp -R user_extensions/starter-template user_extensions/my-guard
```

Update `Cargo.toml`'s package name and description. Keep the static factory metadata, changing `entry` only if the factory function is renamed:

```toml
[package.metadata.rcode]
entry = "create_extension"
```

Rename the extension identity (`StarterTemplateExtension::name()` and `EXTENSION_NAME`), `NAMESPACE`, the public config type, and the tool name if `echo_note` is not the right unique name. Keep the config namespace, validator, and every config read consistent.

Replace the copied root `spec.md`, `tasks.md`, and README with documents for the behavior you actually ship. The copied crate must continue to export `create_extension() -> CoreResult<Arc<dyn Extension>>` and to declare checkpoint participation explicitly.

This is a standalone workspace with explicit dependency versions and its own `Cargo.lock`. Its project dependencies use relative paths to `rcode-core` and `rcode-protocol`; adjust those paths if moving the crate elsewhere.

After renaming the package or changing dependencies, update the copied crate's lockfile. From the repository root, test it independently:

```sh
cargo test --locked --manifest-path rcode/user_extensions/my-guard/Cargo.toml
```

Workspace aliases do not test user extensions. A consuming preset resolves the path dependency using its own lockfile, independently of the extension lockfile.

Keep runtime dependencies limited to public `rcode-core`, `rcode-protocol`, and any thin feature `*-contract` crates.

## Add It to a Preset

From the workspace root (`rcode/`), include the original template without editing upstream preset files by copying `presets/minimal/` or `presets/chatbot/` to your own standalone preset (for example, `presets/my_preset/`) as described in [User Presets](../../presets/spec.md#user-presets), or use your own custom composition (`DIR-INV-04`).

Add a path dependency under `[dependencies]` in the copied preset's or custom composition's `Cargo.toml`. The examples below assume a preset at `presets/my_preset/`; adjust relative paths for other locations, including the preset's existing dependencies if needed:

```toml
rcode-user-starter-template = { path = "../../user_extensions/starter-template" }
```

For a renamed copy, use its package name and path, for example:

```toml
my-guard = { path = "../../user_extensions/my-guard" }
```

`rcode-build` discovers the dependency's `[package.metadata.rcode]` factory and links the extension into the preset. No manual factory call or edits to `core/`, `contracts/protocol/`, or official extension source are needed.

The preset composition already owns checkpoint-backend setup; a user extension must not register or replace that backend. For a custom binary, explicitly register one checkpoint backend and choose root participation as described in the [authoring guide](../README.md#checkpoint-ownership-and-composition-setup).

## What to Customize

- **Configuration:** default values are in `StarterTemplateConfig`; keep deserialization strict and validate every candidate through `HOOK_CONFIG_VALIDATE`, rejecting with an actionable `ConfigDiagnostic` and `HookOutcome::ShortCircuit`. Reads use the current `Scope::config()` snapshot, so committed reloads apply immediately.
- **Hooks:** the template demonstrates `rcode_protocol::hooks::SESSION_BEFORE_TURN`; preserve `HookOutcome::Continue` and `ShortCircuit` semantics and only mutate the hook payload.
- **Tool:** `EchoNoteTool` implements the current `Tool::execute(&Scope, &WorkspacePolicy, Map<String, Value>)` contract. It validates its input, performs no I/O, and truncates to the caller's `max_output_bytes` on a UTF-8 boundary. For richer display, optionally override `Tool::presentation`, `Tool::execute_presented` with `ToolPresentationHandle::set_preview` / `submit_extra`, and pure `Tool::render_result` returning `Option<ToolResultDisplay>` (Markdown plus optional `max_lines` visual-row hint, `header_suffix`, and confirmed-failure `failure_reason`); see the [provider guide](../../../docs/developer/extensions.md#tool-presentation-providers).
- **Tool description:** override `Tool::requires_description` when the tool requires a short single-line invocation `description` (at most 32 Unicode scalar values); the default is `false` and the field is optional in the provider schema.
- **Checkpointing:** keep `Stateless` if the extension owns no checkpointed runtime state. If it gains persistent runtime state, supply its own `CheckpointParticipant` and document payload ownership, schema version, redaction, and fail-closed restore behavior. Do not checkpoint config, hooks, or tool registrations.

The implementation requirements and acceptance criteria for this example are in the crate-root [`spec.md`](spec.md); the verification checklist is in [`tasks.md`](tasks.md).
