# Shared Command Contract Specification (`rcode-command-contract`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CMD`

## Purpose

Define the canonical, pure descriptors for shared slash commands consumed by their owning extensions and by CLI fallback parsing. The contract owns command metadata and grammar only; `rcode-protocol` owns the descriptor types, parser, lexer, registry, and completion semantics (`PROTO-API-08`).

## Responsibilities

- Provide canonical constructors for the shared `/new`, `/sessions`, `/close`, `/model`, Loader-owned `/reload`, and shared `/config` descriptors.
- Keep their names, aliases, usage, summaries, argument names, and grammar as one source of truth for registered commands and CLI fallback descriptors.
- Leave registration, handlers, command effects, permissions, and lifecycle events with their existing owners.

## Public Contract

### `CMD-API-01`: Canonical Command Descriptor Constructors

```rust
// Spec: CMD-API-01
use rcode_protocol::CommandSpec;

pub fn new_command_spec() -> CommandSpec;
pub fn sessions_command_spec() -> CommandSpec;
pub fn close_command_spec() -> CommandSpec;
pub fn model_command_spec() -> CommandSpec;
pub fn reload_command_spec() -> CommandSpec;
pub fn config_command_spec() -> CommandSpec;
```

Each function returns a fresh `rcode_protocol::CommandSpec`, built only from Protocol-owned command types. The constructors are synchronous, pure, and perform no I/O. The returned descriptors are exactly:

| Constructor | `name` | `aliases` | `usage` | `summary` | Ordered grammar alternatives |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `new_command_spec` | `/new` | `[]` | `/new [title]` | `create a new session` | `title: FreeTextRemainder (Optional)` |
| `sessions_command_spec` | `/sessions` | `[]` | `/sessions` | `list active sessions` | One alternative with an empty `arguments` sequence |
| `close_command_spec` | `/close` | `[]` | `/close [<id>] confirm` | `close a session and delete its data` | 1. `session_id: SessionId (Required, candidate_source = Sessions)`, then `confirm: Literal("confirm") (Required)`; 2. `confirm: Literal("confirm") (Required)`; 3. One alternative with an empty `arguments` sequence |
| `model_command_spec` | `/model` | `[]` | `/model [<provider/model[:level]> [fallback1 ...] \| fallbacks <spec1,spec2,...\|clear> \| reset]` | `inspect or update session model overrides` | 1. Empty `arguments`; 2. `action: Literal("reset") (Required)`; 3. `action: Literal("fallbacks") (Required)`, then `fallback_specs: Token (Required)`; 4. `model: Token (Required)`, then `fallback: Token (ZeroOrMore)` |
| `reload_command_spec` | `/reload` | `[]` | `/reload` | `reload configuration from disk/environment` | One alternative with an empty `arguments` sequence |
| `config_command_spec` | `/config` | `[]` | `/config [show [path] \| status \| set <path> <raw TOML> \| unset <path> \| save [confirm]]` | `inspect or edit configuration` | 1. Empty; 2. literal `action=show` and optional `path: Token`; 3. literal `action=status`; 4. literal `action=set`, `path: Token` and `value: RawRemainder`; 5. literal `action=unset` and `path: Token`; 6. literal `action=save` and optional literal `confirm=confirm`. |

The alternative order and every argument name above are part of the descriptor contract. In particular, `/close` uses `session_id` for its explicit session target even though its usage text says `<id>`, and `/model` uses `action` and `fallback_specs`. The explicit `/close` target uses Protocol's `CommandCandidateSource::Sessions`. Every descriptor has no aliases; `/q` remains a CLI-local alias for `/exit`, not an alias of a shared command.

`/config` path tokens use the `config_paths` contextual source. The descriptor suppresses echo and defaults to process-only recall, including malformed and ambiguous input. Path-free alternatives except `set` are persistently eligible with echo still suppressed. The `show` and `unset` path forms only permit durable history when the exact path matches verified safe owner metadata (`CLI-API-04`, `CCM-API-04`); otherwise they stay process-only. The shared caller-bound handler is specified by `CCM-API-01`, not implemented here.

`agent_runtime` registers the four Agent-owned descriptors through its existing `CommandRegistry` integration (`AGT-API-09`); `config_loader` registers `/reload` through its existing integration (`CFG-API-01`). The CLI's no-registry fallback descriptors use these same constructors. Its older `/model` fallback labels (`operation` and `fallbacks`) MUST be adapted to the canonical invocation names (`action` and `fallback_specs`); they MUST NOT remain a second public grammar. `/new`, `/sessions`, and `/close` fallback argument names MUST likewise come from these descriptors.

`CommandSpec` is descriptive and does not register or execute a command. When a `CommandRegistry` is present, its shared descriptors and handlers remain authoritative. Minimal CLI and authorized daemon compositions may use the shared `/config` fallback from `CCM-API-01`, only when its name is unclaimed. Other fallback descriptors only support the existing CLI behavior. A descriptor alone MUST NOT create a handler. In particular, `/close` remains unavailable without its registered handler, including when a registry exists but does not provide `/close`.

The command contract does not change remote command access or transport/provenance checks under the daemon method surface (`DMN-API-03`). Execution and lifecycle/state events remain governed by the actual operation owner and existing contracts (`CTR-EVT-03`, `PROTO-API-12`); `CommandOutput` may be displayed as inert text but is not evidence of an effect or an event.

For ordinary shared commands, activity classification is Protocol-owned: `SharedCommand::kind` classifies each invocation as `CommandKind::{Query, Action}`; descriptors do not classify by name or define a command-name whitelist. Queries, previews, and confirmation prompts do not cause activities. The designated action owner is responsible for exactly one completion permit and completion attempt. Agent handlers delegate controller calls with nested context, while `/reload` transfers the root context to the Loader owner (`AGT-API-09`, `CFG-API-01`, `PROTO-API-12`). Descriptors remain grammar-only: they neither grant permission nor create, authorize, publish, or serve as receipts for command effects or events.

## What It MUST NOT Do

- **`CMD-EXC-01`**: MUST NOT define command parsing, completion, descriptor base types, registry storage, or aliases for Protocol-owned command names; these remain owned by `rcode-protocol` (`PROTO-API-08`).
- **`CMD-EXC-02`**: MUST NOT implement `SharedCommand`, runtime handlers, command dispatch, or `rcode_core::Extension`, and MUST NOT register commands automatically.
- **`CMD-EXC-03`**: MUST NOT define `/switch`, `/exit`, `/q`, `/thinking`, or other frontend-local commands. Protocol's `/help` remains its sole pre-registered command; the feature contract does not add a registry.
- **`CMD-EXC-04`**: MUST NOT encode Agent or Loader business behavior, change remote permissions or event lifecycle, or duplicate their handler contracts (`AGT-API-09`, `CFG-API-01`, `DMN-API-03`).
- **`CMD-EXC-05`**: MUST NOT perform I/O or add third-party dependencies.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-protocol` and `std` only.
- **Consumers**: `agent_runtime`, `config_loader`, `rcode-config-command`, and `frontend_cli` use the contract through approved Cargo path dependencies from real in-workspace consumers; Cargo's native dependency reachability makes this crate a workspace member. No root workspace member entry or `contracts/*` glob is added. The contract adds no dependency edge for the daemon merely because daemon command RPCs consume the Protocol registry.
- **Configuration**: None.
- This is a pure feature contract, not an extension: it has no `[package.metadata.rcode]`, runtime discovery, or registration lifecycle.

## Acceptance / Verification

- **`CMD-ACC-01`**: Each public constructor returns the exact `name`, empty aliases, `usage`, `summary`, ordered alternatives, argument names, kinds, cardinalities, and candidate source specified by `CMD-API-01`.
- **`CMD-ACC-02`**: Using `rcode_protocol::parse_command` with each returned descriptor accepts only its declared forms and yields the exact canonical argument names. Coverage includes an optional multiword `/new` title, no-argument `/sessions` and `/reload`, all three `/close` forms with the explicit target exposed as `session_id`, and each `/model` form with `action`, `fallback_specs`, `model`, and repeated `fallback` names; invalid order or surplus arguments are rejected by Protocol parsing.
  - Verify `/config` action grammar, trailing confirmation, raw-value preservation, description inputs, and per-alternative history and echo.
- **`CMD-ACC-03`**: Agent and Loader register descriptors from the corresponding constructors, and CLI fallback parsing uses the same constructors without changing its existing missing-registry behavior, registry authority, `/close` unavailability without a handler, daemon access checks, or event-driven lifecycle behavior. No local-only command appears in this contract's constructor set.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CMD-DEC-01` | Return Protocol's `CommandSpec` directly from pure constructor functions | Define command-contract wrapper DTOs, parser types, or a second registry | Keeps the Protocol grammar and serialized descriptor as the single shared base surface (`PROTO-API-08`). |
| `CMD-DEC-02` | Preserve Agent's canonical metadata and ordered grammar for `/new`, `/sessions`, `/close`, and `/model`, and Loader's no-argument `/reload` descriptor; all aliases remain empty | Adopt divergent CLI fallback metadata or put business command names/grammars in Protocol | Prevents registered and fallback descriptors from drifting while preserving existing owner grammar. |
| `CMD-DEC-03` | Keep descriptors separate from handlers, registration, remote authorization, and event effects | Move runtime behavior or access policy into a generic command contract | Preserves existing command-registry authority and owner-specific lifecycle boundaries. |