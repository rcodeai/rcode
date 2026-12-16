# Shared Command Contract Specification (`rcode-command-contract`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CMD`

## Purpose

Define the canonical, pure descriptors for shared slash commands consumed by their owning extensions and by CLI fallback parsing. The contract owns command metadata and grammar only; `rcode-protocol` owns the descriptor types, parser, lexer, registry, and completion semantics (`PROTO-API-08`).

## Responsibilities

- Provide canonical constructors for the shared `/new`, `/model`, Loader-owned `/reload`, and shared `/config` descriptors.
- Keep their names, aliases, usage, summaries, argument names, and grammar as one source of truth for registered commands and CLI fallback descriptors.
- Leave registration, handlers, command effects, permissions, and lifecycle events with their existing owners.

## Public Contract

### `CMD-API-01`: Canonical Command Descriptor Constructors

```rust
// Spec: CMD-API-01
use rcode_protocol::CommandSpec;

pub fn new_command_spec() -> CommandSpec;
pub fn model_command_spec() -> CommandSpec;
pub fn reload_command_spec() -> CommandSpec;
pub fn config_command_spec() -> CommandSpec;
```

Each function returns a fresh `rcode_protocol::CommandSpec`, built only from Protocol-owned command types. The constructors are synchronous, pure, and perform no I/O. The returned descriptors are exactly:

`new_session_arguments(&CommandInvocation) -> (Option<String>, Option<PathBuf>)` is a pure projection of the decoded title and directory from a strictly parsed `/new` invocation. It never validates a filesystem path or chooses the default cwd.

| Constructor | `name` | `aliases` | `usage` | `summary` | Ordered grammar alternatives |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `new_command_spec` | `/new` | `[]` | `/new [--dir <directory>] [title]` | `create a new session` | Optional `title: FreeTextRemainder`; one optional non-repeatable `directory` option with long name `dir`, short name `d` and one required token value. |
| `model_command_spec` | `/model` | `[]` | `/model [<provider/model[:level]> [fallback1 ...] \| fallbacks <spec1,spec2,...\|clear> \| reset]` | `inspect or update session model overrides` | 1. Empty `arguments`; 2. `action: Literal("reset") (Required)`; 3. `action: Literal("fallbacks") (Required)`, then `fallback_specs: Token (Required)`; 4. `model: Token (Required)`, then `fallback: Token (ZeroOrMore)` |
| `reload_command_spec` | `/reload` | `[]` | `/reload` | `reload configuration from disk/environment` | One alternative with an empty `arguments` sequence |
| `config_command_spec` | `/config` | `[]` | `/config [show [path] \| status \| set <path> <raw TOML> \| unset <path> \| save [confirm]]` | `inspect or edit configuration` | 1. Empty; 2. literal `action=show` and optional `path: Token`; 3. literal `action=status`; 4. literal `action=set`, `path: Token` and `value: RawRemainder`; 5. literal `action=unset` and `path: Token`; 6. literal `action=save` and optional literal `confirm=confirm`. |

The alternative order and argument names are canonical. `/new` accepts `--dir <directory>` or `-d <directory>` before or after the title. Only declared options are collected by `PROTO-API-08`. An omitted directory is not a title or a synthesized value. `/model` uses `action` and `fallback_specs`. Descriptors other than `/new` declare no options.

`/config` path tokens use the `config_paths` contextual source. The descriptor suppresses echo and defaults to process-only recall, including malformed and ambiguous input. Path-free alternatives except `set` are persistently eligible with echo still suppressed. The `show` and `unset` path forms only permit durable history when the exact path matches verified safe owner metadata (`CLI-API-04`, `CCM-API-04`); otherwise they stay process-only. The shared caller-bound handler is specified by `CCM-API-01`, not implemented here.

`agent_runtime` registers the `/new` and `/model` descriptors through its existing registry (`AGT-API-09`); `config_loader` registers `/reload` and the `CCM-API-01` handler. CLI fallback descriptors reuse these constructors. `/session` is a CLI-owned command, and none of `/switch`, `/sessions`, and `/close` are names or aliases in any composition.

`CommandSpec` is descriptive and does not register or execute a command. Registered shared handlers remain authoritative. Minimal frontends may use the `CCM-API-01` shared fallback if `/config` is unclaimed. Other shared fallback descriptors support only existing CLI behavior. A descriptor alone never creates a handler.

Daemon command access follows the same registry for every connection under `DMN-API-03`. Execution and lifecycle/state events remain governed by the actual operation owner and existing contracts (`CTR-EVT-03`, `PROTO-API-12`); `CommandOutput` may be displayed as inert text but is not evidence of an effect or an event.

For ordinary shared commands, activity classification is Protocol-owned: `SharedCommand::kind` classifies each invocation as `CommandKind::{Query, Action}`; descriptors do not classify by name or define a command-name whitelist. Queries, previews, and confirmation prompts do not cause activities. The designated action owner is responsible for exactly one completion permit and completion attempt. Agent handlers delegate controller calls with nested context, while `/reload` transfers the root context to the Loader owner (`AGT-API-09`, `CFG-API-01`, `PROTO-API-12`). Descriptors remain grammar-only: they neither grant permission nor create, authorize, publish, or serve as receipts for command effects or events.

## What It MUST NOT Do

- **`CMD-EXC-01`**: MUST NOT define command parsing, completion, descriptor base types, registry storage, or aliases for Protocol-owned command names; these remain owned by `rcode-protocol` (`PROTO-API-08`).
- **`CMD-EXC-02`**: MUST NOT implement `SharedCommand`, runtime handlers, command dispatch, or `rcode_core::Extension`, and MUST NOT register commands automatically.
- **`CMD-EXC-03`**: MUST NOT define `/session`, `/exit`, `/q`, `/thinking`, or other frontend-local commands. Protocol's `/help` remains its sole pre-registered command; the feature contract does not add a registry.
- **`CMD-EXC-04`**: MUST NOT encode Agent or Loader business behavior, change remote permissions or event lifecycle, or duplicate their handler contracts (`AGT-API-09`, `CFG-API-01`, `DMN-API-03`).
- **`CMD-EXC-05`**: MUST NOT perform I/O or add third-party dependencies.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-protocol` and `std` only.
- **Consumers**: `agent_runtime`, `config_loader`, `rcode-config-command`, and `frontend_cli` use the contract through approved Cargo path dependencies from real in-workspace consumers; Cargo's native dependency reachability makes this crate a workspace member. No root workspace member entry or `contracts/*` glob is added. The contract adds no dependency edge for the daemon merely because daemon command RPCs consume the Protocol registry.
- **Configuration**: None.
- This is a pure feature contract, not an extension: it has no `[package.metadata.rcode]`, runtime discovery, or registration lifecycle.

## Acceptance / Verification

- **`CMD-ACC-01`**: Each public constructor returns the exact `name`, empty aliases, `usage`, `summary`, ordered alternatives, argument names, kinds, cardinalities, candidate source, and named options specified by `CMD-API-01`.
- **`CMD-ACC-02`**: Tests use the shared parser to verify `/new` multiword titles and both directory option positions and spellings, missing/duplicate value denial, no-argument `/reload`, exact `/model` and `/config` alternatives and their policy. Legacy slash names are absent and rejected.
  - Verify `/config` action grammar, trailing confirmation, raw-value preservation, description inputs, and per-alternative history and echo.
- **`CMD-ACC-03`**: Agent and Loader register the canonical shared descriptors. CLI fallback reuses them and supplies the local `/session` grammar under `CLI-API-03`. The daemon never lists or executes the CLI-local grammar. No descriptor confers mutation or event authority.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CMD-DEC-01` | Return Protocol's `CommandSpec` directly from pure constructor functions | Define command-contract wrapper DTOs, parser types, or a second registry | Keeps the Protocol grammar and serialized descriptor as the single shared base surface (`PROTO-API-08`). |
| `CMD-DEC-02` | Preserve Agent's canonical metadata and ordered grammar for `/new` (including its directory option) and `/model`, and Loader's no-argument `/reload` descriptor; all aliases remain empty | Adopt divergent CLI fallback metadata or put business command names/grammars in Protocol | Prevents registered and fallback descriptors from drifting while preserving existing owner grammar. |
| `CMD-DEC-03` | Keep descriptors separate from handlers, registration, remote authorization, and event effects | Move runtime behavior or access policy into a generic command contract | Preserves existing command-registry authority and owner-specific lifecycle boundaries. |