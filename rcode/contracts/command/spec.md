# Shared Command Contract Specification (`rcode-command-contract`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CMD`

## Purpose

Define the canonical, pure descriptors for shared slash commands consumed by their owning extensions and by CLI fallback parsing. The contract owns command metadata and grammar only; `rcode-protocol` owns the descriptor types, parser, lexer, registry, and completion semantics (`PROTO-API-08`).

## Responsibilities

- Provide canonical constructors for the shared `/new`, `/model`, and shared `/config` descriptors.
- Keep their names, aliases, summaries, argument names, and grammar as one source of truth for registered commands and CLI fallback descriptors.
- Leave registration, handlers, command effects, permissions, and lifecycle events with their existing owners.

## Public Contract

The optional account-management command owns its descriptor in `extensions/provider_command/spec.md` (`PCM-API-01`), including dynamic sources supplied by `PAU-API-01`.
### `CMD-API-01`: Canonical Command Descriptor Constructors

```rust
// Spec: CMD-API-01
use rcode_protocol::CommandSpec;

pub fn new_command_spec() -> CommandSpec;
pub fn model_command_spec() -> CommandSpec;
pub fn config_command_spec() -> CommandSpec;
pub fn inject_command_spec() -> CommandSpec;
pub fn context_command_spec() -> CommandSpec;
pub fn compact_command_spec() -> CommandSpec;
```

Each function returns a fresh `rcode_protocol::CommandSpec`, built only from Protocol-owned command types. The constructors are synchronous, pure, and perform no I/O. The returned descriptors are exactly:

`new_session_arguments(&CommandInvocation) -> (Option<String>, Option<PathBuf>, Option<String>)` is a pure projection of the decoded title, directory and main role from a strictly parsed `/new` invocation. It never validates a filesystem path or chooses the default cwd.

| Constructor | `name` | `aliases` | `summary` | Ordered grammar alternatives |
| :--- | :--- | :--- | :--- | :--- |
| `new_command_spec` | `/new` | `[]` | `create a new session` | Optional `title: FreeTextRemainder`; one optional non-repeatable `directory` option with long name `dir`, short name `d` and one required token value; optional non-repeatable `role` (`--role`, `-r`) with one required token value. |
| `model_command_spec` | `/model` | `[]` | inspect/update session overrides or browse/refresh the catalog | 1. Empty `arguments`; 2. `action: Literal("ls")` (Required), `all: Literal("--all")` (Required); 3. `action: Literal("ls")` (Required), optional `provider: Token` with `Context { key: "model.providers" }`; 4. `action: Literal("refresh")` (Required), optional `provider: Token` with the same provider source; 5. `action: Literal("reset")` (Required); 6. `action: Literal("fallbacks")` (Required), `fallback_specs: Literal("clear")` (Required); 7. `action: Literal("fallbacks")` (Required), `fallback_specs: Literal("reset")` (Required); 8. `action: Literal("fallbacks")` (Required), `fallback_specs: Token` (Required) with `Context { key: "model.specs.csv" }`; 9. `model: Token` (Required) with `Context { key: "model.specs" }`, then `fallback: Token` (ZeroOrMore) with the same source. |
| `usage_command_spec` | `/usage` | `[]` | inspect provider quotas | Optional provider ID and optional `--refresh`, independently or together. Complete enabled physical IDs only. |
| `balance_command_spec` | `/balance` | `[]` | inspect or redistribute balanced sessions | Empty or `show` or `rebalance`, each literal accepting one optional group ID. Complete virtual IDs only. |
| `config_command_spec` | `/config` | `[]` | `inspect or edit configuration` | 1. Empty; 2. literal `action=show` with optional `path: Token`, classification options below, and optional non-repeatable `scope` option (long name `scope`, `Choice` values `global` or `workspace`); 3. literal `action=status` with optional non-repeatable `scope` option (`global` or `workspace`); 4. literal `action=set`, `path: Token`, `value: RawRemainder`, and optional non-repeatable `target` option (long name `target`, `Choice` values `project-shared` or `project-local`); 5. literal `action=unset`, `path: Token`, and optional `target` option; 6. literal `action=save`, optional literal `confirm=confirm`, and optional `target` option; 7. literal `action=reload`, no further arguments. `/config` declares no `--workspace` option and no directory argument or directory-valued option of any kind. |
| `inject_command_spec` | `/inject` | `[]` | `manage pending turn injections` | Optional `to <execution_id>` then empty, `list`, `pop {user|system}`, `remove <id>` or `{user|system} [--timeout <ms>] <text>`. |
| `context_command_spec` | `/context` | `[]` | `inspect context usage` | Empty `arguments`. |
| `compact_command_spec` | `/compact` | `[]` | `compact session context` | Empty; literal `strategy` and required `name: Token` with `Context { key: "context.strategies" }`; literal `restore` and required `ref: Token`; literal `prune` and required `ref: Token`; literal `relevance` and required nonempty `query: FreeTextRemainder`; literal `handoff`; literal `rollover`. |

The alternative order and argument names are canonical. `/new` accepts `--dir <directory>` or `-d <directory>` and `--role <role>` or `-r <role>` before or after the title. `/model` uses the `action` field for reserved `ls`, `refresh`, `reset`, and `fallbacks` branches; provider suggestions use `Context { key: "model.providers" }`, complete primary and repeated fallback specifications use `Context { key: "model.specs" }`, and the CSV fallback token uses `Context { key: "model.specs.csv" }` while reserving standalone literals `clear` and `reset`. Each selection token is either a complete `provider/model:level` with a required final colon and level, or an `@name` preset resolved by Protocol against the captured agent-runtime configuration. Only declared options are collected by `PROTO-API-08`. An omitted `/new` directory is not a title or a synthesized value.
`/compact` with no arguments runs the configured chain. Describe each fixed action and complete strategy names only from currently available registered strategies. Never complete other sessions' references or query text. Restore and prune each accept one opaque scoped reference; handoff and rollover operate on the current settled scope. Handler semantics belong to `CTX-API-05`.

The `role` option uses `Context { key: "session.roles" }`, and `--dir`/`-d` uses `Context { key: "fs.dirs" }`. CLI and daemon supply `SessionController::available_main_roles()` names with descriptions, independent of focus, and bounded single-directory filesystem suggestions for `fs.dirs`. `/model` `model.specs` and `model.specs.csv` additionally include `@<preset>` candidates appended from `SessionController::available_model_presets()`.

`/inject` takes a single shell-like text token (quote whitespace) and permits a non-repeating unsigned millisecond timeout only for enqueue. Describe literals and options. Complete `execution_id` from `injection.targets` and `remove <id>` from `injection.ids` in the focused session, inserting exact IDs. Reject malformed, missing and excess arguments. See `AGT-API-09` for execution.
The descriptor declares only the context keys. Protocol owns candidate projection, list separators and staged replacement (`../protocol/spec.md`, `PROTO-API-08`). Both CLI and daemon use that projection directly, without a command-contract adapter, command-name branches or provider I/O on keypress.
The shared descriptor owns the purpose of every fixed suggestion under `PROTO-API-08`, including both directory option spellings, all model actions, `--all`, `clear`, fallback `reset`, all configuration actions and the save confirmation. Repeated alternatives for the same action must agree. Callers do not patch descriptions by matching rendered text. Protocol derives syntax under `PROTO-API-08`; the shared descriptors label individual model specifications `provider/model:level` and the unparsed configuration value `raw TOML` without supplying full usage text.

Catalog consumers share the pure `model_catalog_output(snapshot, provider, all)` projection of a safe catalog to a plain-backed popup. This helper does not perform registry lookup, refresh, authorization, dispatch or event publication. The literal `ls --all` precedes the free provider token because the first complete parse wins.

`/config` path tokens use the `config_paths` contextual source. The descriptor suppresses echo and defaults to process-only recall, including malformed and ambiguous input. Path-free alternatives except `set` are persistently eligible with echo still suppressed. The `show` and `unset` path forms only permit durable history when the exact path matches verified safe owner metadata (`CLI-API-04`, `CCM-API-04`); otherwise they stay process-only. The shared caller-bound handler is specified by `CCM-API-01`, not implemented here. Only `set` opts into owner syntax hints for its raw value (`CCM-API-04`). Show selectors may end in one path separator; only exact safe canonical leaves qualify for durable path history. The `value` raw remainder opts into the descriptor-scoped `config_values` syntax source keyed by the decoded `path` argument.

Only explicit `/config show` accepts these independent non-repeatable single-token options, in any order alongside the optional path. Use described `Choice` values for parsing and completion. Reject missing, unknown or duplicate options/values under normal Protocol option rules. Keep path recall, echo suppression and the option terminator unchanged. Until the `show` subcommand has been selected, neither the option candidates nor their syntax appear on the `show [<path>]` branch label (`PROTO-API-08`).

- `--source`: `built-in-default`, `preset-default`, `file`, `preset-override`, `environment-override`, `extension-override`, `temporary-overlay`, `project-shared`, `project-local`.
- `--apply`: `immediate`, `next-use`, `next-turn`, `new-session`, `restart`, `owner-defined`.
- `--pending`, `--origin`, `--default`: each requires `true` or `false`. Matching belongs to `CCM-API-02`.
- `--effective-origin`: `global`, `workspace`, `mixed` (distinct from boolean `--origin` below; `--origin`, `--pending`, and `--default` keep `true`/`false`).
`--scope` is a non-repeatable `Choice` option (`global` or `workspace`, default `global` when omitted) on `show` and `status` (not part of the show-only classification options above) and selects `ConfigScope::Global` or `ConfigScope::Workspace` for the invoking attached Session. Workspace scope and `--target` resolve the workspace directory exclusively from the attached Session's canonical persisted `cwd` (`ctx.session_id` from trusted ingress resolved through Session metadata); `/config` never accepts a directory path argument and only `/trust` management accepts another directory. If a workspace-scoped `show`/`status` or any `--target` call has no attached Session (`ctx.session_id` absent or unresolvable), the handler returns fixed private unavailable feedback before editor admission with no identity, I/O, or global fallback. `--target` is accepted only with `project-shared` or `project-local` (`ProjectFile::Shared` or `ProjectFile::Local`): on `set`/`unset`/`save` without `--target` it is omitted and the ordinary global editor `set`/`unset`/`save` methods are used (process-root temporary overlay and active global TOML behavior, regardless of `--scope`); with `--target`, `set`/`unset` and `save` use `ProjectTarget { canonical_cwd, file: ProjectFile::Shared | ProjectFile::Local }` and `save` plans/publishes only that explicit project target for the attached Session's workspace. `--source` choices `project-shared` and `project-local` filter effective `SourceFlags` by `(project_shared_file || project_shared_extension || project_shared_temporary_overlay)` and `(project_local_file || project_local_extension || project_local_temporary_overlay)` respectively; the seven other `--source` choices test their single corresponding global flag (`file` and `extension_override` are global-only and `temporary_overlay` tests only process-root Global Temp). `--effective-origin` is a show-only classification option matching rows whose `PresentationRow.effective_origin` is `Known` and equal to `global`/`workspace`/`mixed` (`Withheld` matches neither), while `--origin` remains the boolean next-lower value presence filter. Option terminators, value-free echo suppression, and `set` raw-value completion remain unchanged; forms carrying `--target` stay process-only for history, and `show` path durability remains governed solely by the existing exact verified static `path` rule. Unknown, duplicate, or obsolete options/values (`--workspace`, `session-override`, `agent-override`, bare `shared`/`local` target values) are rejected by the parser and absent from completion.

`agent_runtime` registers the `/new` and `/model` descriptors through its existing registry (`AGT-API-09`); `config_command` registers `/config` (`CCM-API-01`). CLI fallback descriptors never provide `/config`. `/session` and `/workspace` are CLI-owned commands (including the CLI-local `/session mv` and `/workspace mv` actions; no shared constructor, registry entry, or daemon slash route exists for them), and none of `/switch`, `/sessions`, and `/close` are names or aliases in any composition.
The optional `context_management` extension registers `/context` as a query and `/compact` as an action using these constructors. Neither descriptor creates a handler or frontend fallback; daemon and CLI discover only registered handlers.

`CommandSpec` is descriptive and does not register or execute a command. Registered shared handlers remain authoritative. Only compositions that include the command extension provide the official `/config` command. The CLI may provide a `/model` fallback when no registered handler claims the name, preserving existing bare focused-session inspection and primary, `fallbacks`, and `reset` mutations under their existing service-availability rules; it additionally provides session-independent `ls` and `refresh` when the root `ProviderRegistry` is available. This does not provide a daemon fallback or require a sibling-extension dependency. A descriptor alone never creates a handler.

Daemon command access follows the same registry for every connection under `DMN-API-03`. Execution and lifecycle/state events remain governed by the actual operation owner and existing contracts (`CTR-EVT-03`, `PROTO-API-12`); `CommandOutput` may be displayed as inert text but is not evidence of an effect or an event.

For ordinary shared commands, activity classification is Protocol-owned: `SharedCommand::kind` classifies each invocation as `CommandKind::{Query, Action}`; descriptors do not classify by name or define a command-name whitelist. Queries, previews, and confirmation prompts do not cause activities. The designated action owner is responsible for exactly one completion permit and completion attempt. Agent handlers delegate controller calls with nested context, while `/config reload` transfers the root context to the Loader owner (`AGT-API-09`, `CFG-API-01`, `PROTO-API-12`). Descriptors remain grammar-only: they neither grant permission nor create, authorize, publish, or serve as receipts for command effects or events.

## What It MUST NOT Do

- **`CMD-EXC-01`**: MUST NOT define command parsing, completion, descriptor base types, registry storage, or aliases for Protocol-owned command names; these remain owned by `rcode-protocol` (`PROTO-API-08`).
- **`CMD-EXC-02`**: MUST NOT implement `SharedCommand`, runtime handlers, command dispatch, or `rcode_core::Extension`, and MUST NOT register commands automatically.
- **`CMD-EXC-03`**: MUST NOT define `/session`, `/workspace`, `/exit`, `/q`, `/thinking`, or other frontend-local commands. Protocol's `/help` remains its sole pre-registered command; the feature contract does not add a registry.
- **`CMD-EXC-04`**: MUST NOT encode Agent or Loader business behavior, change remote permissions or event lifecycle, or duplicate their handler contracts (`AGT-API-09`, `CFG-API-01`, `DMN-API-03`).
- **`CMD-EXC-05`**: MUST NOT perform I/O or add third-party dependencies.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-protocol` and `std` only.
- **Consumers**: `agent_runtime`, `config_loader`, `rcode-config-command`, and `frontend_cli` use the contract through approved Cargo path dependencies from real in-workspace consumers; Cargo's native dependency reachability makes this crate a workspace member. No root workspace member entry or `contracts/*` glob is added. The contract adds no dependency edge for the daemon merely because daemon command RPCs consume the Protocol registry.
- **Configuration**: None.
- This is a pure feature contract, not an extension: it has no `[package.metadata.rcode]`, runtime discovery, or registration lifecycle.

## Acceptance / Verification

- **`CMD-ACC-01`**: Each public constructor returns the exact `name`, empty aliases, `summary`, ordered alternatives, argument names, kinds, cardinalities, candidate sources, and named options specified by `CMD-API-01`, including `/model`'s `model.providers`, `model.specs`, and `model.specs.csv` sources and session-independent catalog forms. Protocol maps these sources without frontend-specific `/model` branches.
  - Complete every fixed action, choice, confirmation and option spelling from the production descriptors and verify a meaningful, nonblank description at each grammar position, even with no services or session.
- **`CMD-ACC-02`**: Tests use the shared parser to verify `/new` multiword titles and both directory and role option positions and spellings, missing/duplicate value denial, no-argument `/config reload`, all `/model` query, catalog, refresh, reset, primary, and fallback forms, mandatory final model-level syntax for physical selections, exact `/config` alternatives and policy, and rejected malformed/excess arguments. Legacy slash names are absent and rejected.
- `/config` descriptor tests also assert exact ordered alternatives and option cardinalities: `scope` (`Choice` `global`/`workspace`) only on `show`/`status`, `target` (`Choice` `project-shared`/`project-local`) on `set`/`unset`/`save`, `effective-origin` (`Choice` `global`/`workspace`/`mixed`) and `project-shared`/`project-local` `source` choices only on `show`, parser rejection of `--workspace` or any directory option, bare `shared`/`local` targets, `session-override`/`agent-override` source values, and duplicate/unknown options, show-only classification option gating until `action=show` is selected, and unchanged echo/history metadata (`CMD-API-01`, `CMD-ACC-02`).
  - Verify `/config` action grammar, trailing confirmation, raw-value preservation, description inputs, and per-alternative history and echo.
  - Verify `/context` rejects arguments, each `/compact` form accepts exactly its specified operands, and neither command appears without its handler. Verify preset selections in primary and CSV fallback positions preserve ordered expansion and reject unknown or recursive aliases.
- **`CMD-ACC-03`**: Agent and Config Command register their canonical descriptors; CLI fallback reuses Agent constructors and supplies `/session` and `/workspace` locally (including CLI-local `mv` forms with no shared constructors or daemon exposure). With no registered `/model` handler, the CLI fallback preserves its existing bare inspection and primary/fallback/reset mutation forms under their existing service-availability rules, and adds catalog forms when `ProviderRegistry` is available; it reuses `model_command_spec`. A descriptor alone never establishes a handler. The daemon lists and executes only the shared registry, never CLI-local grammar. No descriptor confers mutation or event authority.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CMD-DEC-01` | Return Protocol's `CommandSpec` directly from pure constructor functions | Define command-contract wrapper DTOs, parser types, or a second registry | Keeps the Protocol grammar and serialized descriptor as the single shared base surface (`PROTO-API-08`). |
| `CMD-DEC-02` | Preserve Agent's canonical metadata for `/new` and `/model`, extending the latter with catalog list/refresh forms while keeping all descriptors pure and ordered | Divergent CLI grammar or putting business behavior in Protocol | Keeps registered commands and CLI fallback descriptors aligned without moving handlers or effects into the contract. |
| `CMD-DEC-03` | Keep descriptors separate from handlers, registration, remote authorization, and event effects | Move runtime behavior or access policy into a generic command contract | Preserves existing command-registry authority and owner-specific lifecycle boundaries. |