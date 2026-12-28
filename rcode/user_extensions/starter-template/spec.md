# User Extension Starter Template Specification (`rcode-user-starter-template`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `USTR`

## Purpose

Reference, copy-ready user extension crate under `user_extensions/starter-template/` that demonstrates the complete zero-modification integration surface of `user_extensions/` (`UEXT-INV-01..06`): `[package.metadata.rcode]` discovery with a `rcode-build` factory (`BLD-API-01`), a hot-reloadable configuration namespace validated through `HOOK_CONFIG_VALIDATE` (`UEXT-INV-04`), a `session.before_turn` guard hook honoring `HookOutcome` without sibling mutation, a custom `Tool` registered into `ToolRegistry` during `post_init`, explicit `CheckpointParticipation::Stateless`, and fully isolated unit tests including one `Engine` lifecycle with the core-owned in-memory backend (`CTR-INV-07`).

The crate is a template: copying its layout, renaming the crate/extension/namespace, and adding it as a dependency of a preset or standalone binary integrates it with zero edits to `core/`, `contracts/protocol/`, `extensions/*`, or any upstream preset (`DIR-INV-04`, `UEXT-EXC-02`).

## Responsibilities

- Export the static factory `create_extension()` consumed by `rcode-build` discovery; implement `rcode_core::Extension` with unique name `starter_template`, soft ordering `after() -> &["config_loader", "tool_runtime"]`, and explicit `CheckpointParticipation::Stateless` (`UEXT-INV-02`, `CORE-API-01`, `CORE-API-09`).
- Own the hot-reloadable `"starter_template"` configuration namespace (`echo_prefix`, `max_note_chars`, `block_empty_turns`); register a side-effect-free `HOOK_CONFIG_VALIDATE` validator during `init` that rejects malformed sections or invalid field combinations value-free via `HookOutcome::ShortCircuit` plus `rejection_reason`, and read the committed snapshot per call so committed reloads apply without extension state (`CORE-API-07`, `UEXT-INV-04`).
- Register a `session.before_turn` guard hook that returns `HookOutcome::Continue` for acceptable input and `HookOutcome::ShortCircuit` with `short_circuit_reply` when `block_empty_turns` is enabled and the turn input is blank; it never mutates sibling extension state or services (`UEXT-INV-04`, `DIR-INV-02`).
- Register the custom `echo_note` tool in the shared `ToolRegistry` obtained through `Scope::get_or_init_service` during `post_init`, so a composition that also runs `tool_runtime` shares one registry and one tool surface; execution honors the caller-supplied `WorkspacePolicy` snapshot (`PROTO-API-04`, `TOOL-API-01`, `CTR-API-02`).
- Wait for root cancellation in `run` so a composed binary stays alive without owning ingress, producers, or observers.
- Verify all acceptance criteria with `Scope::new_root` unit tests that never mutate process env/cwd/ports, plus one `Engine` lifecycle test that explicitly registers `rcode_core::InMemoryCheckpointBackend` as the single `dyn CheckpointBackend` and declares `Stateless` root participation (`UEXT-INV-06`, `CTR-INV-07`, `CORE-API-10`).

## Public Contract

### `USTR-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: USTR-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`StarterTemplateExtension` implements `rcode_core::Extension`:

- `name() -> "starter_template"`
- `depends_on() -> &[]`
- `after() -> &["config_loader", "tool_runtime"]` (soft ordering; both may be absent)
- `checkpoint_participation() -> CheckpointParticipation::Stateless` (`CORE-API-09`): the extension owns no checkpointed runtime state; configuration is startup/reload input and never a checkpoint payload.
- `init(&self, scope: &Scope)`: validates the current `"starter_template"` section (failing startup on an invalid initial document), registers the `HOOK_CONFIG_VALIDATE` validator and the `session.before_turn` guard hook, and stores no mutable extension state.
- `post_init(&self, scope: &Scope)`: obtains `Arc<ToolRegistry>` through `scope.get_or_init_service` and registers `echo_note` when that name is not already registered; a composition running `tool_runtime` therefore shares its registry.
- `run(&self, scope: Scope)`: awaits root cancellation and returns `Ok(())`; the extension owns no ingress, producer, or observer loop.
- `shutdown`, `quiesce`: default no-ops (no owned state, no external resources).

### `USTR-API-02`: Hot-Reloadable Configuration (`"starter_template"`)

```rust
// Spec: USTR-API-02
pub const NAMESPACE: &str = "starter_template";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StarterTemplateConfig {
    /// Default `"[echo] "`; at most 64 characters and never contains `\n`/`\r`.
    pub echo_prefix: String,
    /// Default `500`; must be at least `1`.
    pub max_note_chars: usize,
    /// Default `true`; when true, a blank `session.before_turn` input is short-circuited.
    pub block_empty_turns: bool,
}
```

- An absent `"starter_template"` section is valid and equivalent to `StarterTemplateConfig::default()`; unknown keys are rejected.
- `init` and every tool/hook call read the committed snapshot from `Scope::config()`; there is no cached extension state, so a committed reload applies immediately (`CORE-API-07`, `UEXT-INV-04`).
- The `HOOK_CONFIG_VALIDATE` callback validates `payload.candidate`, treats an absent section as valid, and rejects malformed or out-of-range values with `HookOutcome::ShortCircuit` and a value-free `rejection_reason` (it never echoes configuration values or secrets, `CTR-INV-06`).
- Validation rules: `max_note_chars >= 1`; `echo_prefix` at most 64 characters and free of `\n`/`\r`.

### `USTR-API-03`: `echo_note` Tool

```rust
// Spec: USTR-API-03
pub const ECHO_NOTE_TOOL: &str = "echo_note";
```

`EchoNoteTool` implements `rcode_protocol::Tool` with the current signature:

```rust
async fn execute(
    &self,
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    args: serde_json::Map<String, serde_json::Value>,
) -> CoreResult<String>;
```

- `definition()` exposes a required string parameter `note` and an optional boolean `uppercase` (default `false`).
- Execution reads the live `"starter_template"` section, rejects a missing/non-string `note` or non-boolean `uppercase` with `CoreError::External`, rejects a `note` longer than `max_note_chars` (message never echoes the note), and returns `echo_prefix` followed by the note (uppercased when requested).
- The tool performs no filesystem, process, or network I/O. It honors the `workspace_policy` snapshot by truncating its output to `workspace_policy.max_output_bytes` on a UTF-8 character boundary; because it never touches paths, `workspace_root`/`ancestor_roots` constrain nothing it does and cannot be widened by it. `scope` is used only to read the committed configuration and turn cancellation is implicitly honored by the awaited call.

### `USTR-API-04`: `session.before_turn` Guard Hook

- The hook is registered at priority `0` during `init`.
- `block_empty_turns = true` and `input.trim().is_empty()`: set `short_circuit_reply` to a fixed message and return `HookOutcome::ShortCircuit`; the agent loop must not start the turn.
- Otherwise: return `HookOutcome::Continue` and leave `short_circuit_reply` untouched.
- The hook mutates only the hook payload; it never writes `Scope` state, registers services, publishes events, or calls sibling extensions (`DIR-INV-02`, `UEXT-INV-04`).

## What It MUST NOT Do

- **`USTR-EXC-01`**: MUST NOT depend on `presets/*`, `build_support/`, any official `extensions/*` crate, `rcode-checkpoint-support`, or any other shared runtime component (`UEXT-EXC-03`, `ARCH-INV-02`).
- **`USTR-EXC-02`**: MUST NOT register, replace, or provide the root `dyn CheckpointBackend` service; the composition owns exactly one backend (`CORE-API-02`, `CORE-API-10`).
- **`USTR-EXC-03`**: MUST NOT require edits to `core/`, `contracts/protocol/`, or `extensions/*` and MUST NOT use dynamic library loading (`UEXT-EXC-02`, `DIR-EXC-03`).
- **`USTR-EXC-04`**: MUST NOT persist or checkpoint configuration, tool registrations, or hook state across restarts; all are rebuilt from current configuration and composition wiring.

## Dependencies & Configuration

- Dependencies: `rcode-core`, `rcode-protocol`, `async-trait`, `serde`, `serde_json`, `tracing`; dev-only `tokio` (`macros`, `rt`) for `#[tokio::test]`.
- The template is a standalone workspace under `UEXT-INV-01`. Copies must update their own lockfile after renaming the package.
- Configuration namespace: `"starter_template"` (see `USTR-API-02`). No environment variables, files, or global state are read.
- Checkpoint participation: `Stateless`; no participant ID, no backend dependency, no retention or directory settings owned here.

## Acceptance / Verification

- **`USTR-ACC-01`**: `create_extension()` returns an extension named `starter_template` with the declared soft ordering and explicit `Stateless` participation; `init` registers both hooks and `post_init` registers a visible `echo_note` in `ToolRegistry`.
- **`USTR-ACC-02`**: `echo_note` produces `echo_prefix + note` (uppercased when requested), enforces `max_note_chars`, truncates to `workspace_policy.max_output_bytes` on a UTF-8 boundary, and performs no I/O; an invalid candidate section is rejected value-free by `HOOK_CONFIG_VALIDATE`, and a valid committed reload changes subsequent tool and hook behavior.
- **`USTR-ACC-03`**: Isolated tests use `Scope::new_root` and never mutate env/cwd/ports; the `Engine` lifecycle test explicitly registers `InMemoryCheckpointBackend` plus `with_root_checkpoint_participation(CheckpointParticipation::Stateless)`, initializes, observes the registered tool, and shuts down cleanly with no committed generation.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `USTR-DEC-01` | Read the committed config snapshot per hook/tool call instead of caching it in extension state | Subscribe to `config.reloaded` and maintain a cached copy | Removes cross-call state, makes hot reload trivially correct, and keeps `Stateless` participation honest (`CORE-API-07`, `UEXT-INV-04`). |
| `USTR-DEC-02` | Register `echo_note` through `get_or_init_service::<ToolRegistry>` in `post_init` | Create a private registry; require `tool_runtime` via `depends_on` | A private registry would be invisible to the executor; a hard dependency would make the template unusable without `tool_runtime` (`TOOL-API-01`, `CTR-API-02`). |
