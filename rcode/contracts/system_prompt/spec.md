# System Prompt Contract Specification (`rcode-system-prompt-contract`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `SPM`

## Purpose

Define the pure, zero-I/O feature contract (`rcode-system-prompt-contract` at `rcode/contracts/system_prompt/`) for extension-contributed system prompt sections, deterministic prompt composition, cache-safe placement tiers, character budgeting, and safe mid-turn volatile prompt notices (`CTR-API-04`, `CCT-INV-01..04`, `ARCH-DEC-09`, `DIR-INV-02`, `DIR-INV-04`).

Extensions register read-only providers and mid-turn hooks without depending on `rcode-agent-runtime` or sibling implementation extensions, and without editing `rcode-core` or foundational `rcode-protocol` (`ARCH-INV-02`, `ARCH-INV-04`).

## Responsibilities

- Define the canonical root `SystemPromptRegistry` service (`Scope::get_or_init_service`), never shadowed on child scopes.
- Define the synchronous, zero-I/O `SystemPromptProvider` trait, section taxonomy (`PromptSectionKind`), cache-stability placement tiers (`PromptPlacement`), borrowed read-only `PromptContext`, and budget/omission output types (`ComposedPrompt`).
- Define deterministic composition and Unicode scalar value budget enforcement shared by runtime prompt assembly and config-defined prompt sections.
- Define the namespaced `system_prompt.before_iteration` hook for safe mid-turn ephemeral `TurnVolatile` system notices.
- Enforce user trust visibility (`DIR-INV-07`), credential safety (`CTR-INV-06`), and prompt-cache / native-continuation isolation (`SPM-INV-02`).

## Public Contract

### `SPM-API-01`: Prompt Taxonomy, Placement, Context, & Composition Types

All types are exported from `rcode_system_prompt_contract` with no third-party serialization dependency (`CTR-API-04`). Configuration-layer DTOs owned by consuming extensions map into these types using their canonical string names.

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `PromptSectionKind` (enum) | `GenericRules`; `ProjectRules`; `Role`; `SkillUsage`; `Context`; `Custom(String)` | Priority order (`priority(&self) -> u8`): `GenericRules = 10`, `ProjectRules = 20`, `Role = 30`, `SkillUsage = 40`, `Context = 50`, `Custom(_) = 60`. Canonical `as_str()` names: `generic_rules`, `project_rules`, `role`, `skill_usage`, `context`, or the validated custom name. `Custom(name)` requires ASCII `[a-z0-9][a-z0-9_-]*`, length `1..=64`, and must not collide with built-in variant names. |
| `PromptPlacement` (enum) | `StaticPrefix`; `TurnVolatile` | Priority order (`priority(&self) -> u8`): `StaticPrefix = 0`, `TurnVolatile = 1`. Canonical `as_str()` names: `static_prefix`, `turn_volatile`. `StaticPrefix` targets `LlmRequest.system_prompt`; `TurnVolatile` targets only the non-canonical volatile message tail (`rcode/contracts/protocol/spec.md`, `PROTO-API-01`, `PROTO-API-05`). |
| `PromptSection` | `id: String`; `kind: PromptSectionKind`; `order: i32`; `placement: PromptPlacement`; `content: String`; `source: String` | `id` and `source` are non-empty safe labels matching `[a-z0-9][a-z0-9._-]*` (`1..=64` bytes). `content` is non-blank UTF-8 text. |
| `PromptBudget` | `max_static_chars: Option<usize>`; `max_volatile_chars: Option<usize>` | Composition API input, not a configuration schema. `Default` sets both to `None` (no contract-level cap; owners may pass tighter limits). Measured in Unicode scalar values of rendered section content and join separators. |
| `PromptOmissionReason` (enum) | `BudgetExceeded` | Closed reason enum; carries no secret or prompt text. |
| `PromptOmission` | `id: String`; `kind: PromptSectionKind`; `placement: PromptPlacement`; `char_len: usize`; `reason: PromptOmissionReason` | Value-free audit record for every section omitted during `compose`. |
| `ComposedPrompt` | `static_prefix: Option<String>`; `volatile_tail: Vec<PromptSection>`; `omissions: Vec<PromptOmission>` | Deterministic output of `compose`. `static_prefix` is `None` when no `StaticPrefix` section survives composition. |
| `PromptContext<'a>` | `scope: &'a Scope`; `session_id: Option<&'a SessionId>`; `session_meta: Option<&'a SessionMeta>`; `agent: Option<&'a AgentContextState>`; `turn: Option<&'a TurnState>`; `primary_model: Option<&'a ModelSpec>`; `active_model: Option<&'a ModelSpec>`; `workspace_policy: Option<&'a WorkspacePolicy>`; `pinned_config: &'a ConfigSnapshot`; `iteration: u32` | Borrowed, read-only invocation snapshot. `iteration == 0` denotes turn-entry composition; `iteration >= 1` denotes per-iteration volatile evaluation. No `SessionLease`, mutable handle, or feature-specific crate dependency is exposed. |

Key pure helpers:

```rust
// Spec: SPM-API-01
pub fn validate_identifier(id: &str) -> CoreResult<()>;
pub fn validate_custom_kind(name: &str) -> CoreResult<()>;
pub fn render_static_prefix(sections: &[PromptSection]) -> Option<String>;
```

- `validate_identifier` accepts only ASCII `[a-z0-9][a-z0-9._-]*` of length `1..=64`, rejecting empty strings, whitespace, control characters, slashes, and overly long IDs with `CoreError::Config`.
- `validate_custom_kind` accepts only ASCII `[a-z0-9][a-z0-9_-]*` of length `1..=64` excluding the five built-in variant names, returning `CoreError::Config` on violation.
- `render_static_prefix` joins `StaticPrefix` sections in their sorted slice order with `"\n\n"`, returning `None` when the slice has no `StaticPrefix` entries.
- **Section validation**: Every section that enters `compose` or `render_static_prefix` (provider `collect` output, config-defined rules, and hook-mutated `volatile_sections` after the accepting runtime validates them) MUST satisfy the `SPM-API-01` table rules: `id` and `source` pass `validate_identifier` (`1..=64`, ASCII `[a-z0-9][a-z0-9._-]*`), `Custom(kind)` passes `validate_custom_kind`, `content` is non-blank UTF-8 (not empty or whitespace-only), and `placement` is a valid enum value. Invalid sections fail closed at the accepting runtime with `CoreError::Config`; they are never dropped or truncated. Callers MUST supply unique section `id`s; duplicate IDs within a placement tier or across providers/config/hook contributions are rejected fail-closed rather than merged or shadowed. Provider sections are tagged `source = provider.id()` after registration validated the ID.
- **Deterministic order**: `compose` sorts each placement tier independently in ascending `(kind.priority(), order, id)` order (`id` ascending ASCII bytes, signed `order` ascending, `kind.priority()` values from `SPM-API-01`) and returns only `StaticPrefix` survivors in `static_prefix` and only `TurnVolatile` survivors in `volatile_tail`; `render_static_prefix` preserves the supplied already-sorted slice order. Identical validated inputs produce identical bytes regardless of registration or hash order.
- **Rendered character limits**: Each placement tier is measured and budgeted independently in its sorted survivor list. Rendered tier size is the sum of Unicode scalar value counts of each surviving section's `content` plus `2 * (survivors - 1)` Unicode scalar values for the `"\n\n"` join separators between adjacent survivors (zero for zero or one survivor). `max_static_chars` bounds the final `static_prefix` joined string characters; `max_volatile_chars` bounds the same joined-content measure for `volatile_tail` regardless of later wire projection. `None` means no contract cap; owners/runtime may pass tighter budgets. Under a cap, `compose` removes one whole lowest-priority section at a time (last in `(kind.priority(), order, id)` order, recomputing the rendered size after each removal), records a `PromptOmission` with the removed section's `id`, `kind`, `placement`, `char_len` equal to its `content` Unicode scalar value count, and reason `BudgetExceeded`, and stops when the tier fits or is empty; it never splits UTF-8 code points or rule text.
- **Context fact roles**: `PromptContext::primary_model` is the logical first ordered candidate (`keys::TOOL_PRIMARY_MODEL`) before request hooks/fallback; `active_model` is the exact target currently governing composition (the execution-bound target when reused, the provisional logical target for the pre-hook static-prefix baseline before physical routing, or the final resolved physical target for post-hook static-prefix substitution) and is `None` when unresolved. Target-dependent sections and predicates for `StaticPrefix` use `active_model` when present, otherwise the provisional logical target being composed for; once-per-iteration `TurnVolatile` evaluation uses only the execution-bound target when present, otherwise `primary_model` (`keys::TOOL_PRIMARY_MODEL`), never a fallback candidate's target or eventual fallback selection. `iteration == 0` denotes turn-entry/static-baseline composition and `iteration >= 1` denotes one per-iteration volatile evaluation. Other facts derive strictly from the supplied read-only `PromptContext`/scope snapshots, never ambient state.

### `SPM-API-02`: `SystemPromptProvider` Trait & Root `SystemPromptRegistry`

`SystemPromptRegistry` is an opaque, thread-safe root service (`Default`, `Arc`-shared) initialized via `Scope::get_or_init_service(SystemPromptRegistry::default)` during `init`, matching the root-registry pattern of `CTR-API-02` (`StatusBarRegistry` / `VirtualFileRegistry`). It MUST NOT be shadowed on a child `Scope`.

```rust
// Spec: SPM-API-02
pub trait SystemPromptProvider: Send + Sync + 'static {
    fn id(&self) -> &'static str;
    fn kind(&self) -> PromptSectionKind;
    fn order(&self) -> i32 { 0 }
    fn placement(&self) -> PromptPlacement;
    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>>;
}

impl SystemPromptRegistry {
    pub fn new() -> Self;
    pub fn register(&self, provider: Arc<dyn SystemPromptProvider>) -> CoreResult<()>;
    pub fn provider_ids(&self) -> Vec<&'static str>;
    pub fn collect(
        &self,
        ctx: &PromptContext<'_>,
        placement: PromptPlacement,
    ) -> CoreResult<Vec<PromptSection>>;
    pub fn compose(sections: Vec<PromptSection>, budget: &PromptBudget) -> ComposedPrompt;
}
```

Observable guarantees:
- `register` validates `provider.id()` with `validate_identifier`, validates `PromptSectionKind::Custom` with `validate_custom_kind`, and rejects duplicate IDs with `CoreError::Config` without mutating existing registrations.
- `provider_ids` returns registered provider IDs in ascending ASCII byte order.
- `collect` snapshots registered providers matching `placement` (releasing internal locks before invoking provider code), invokes each `render(ctx)` synchronously, drops `Ok(None)` and whitespace-only outputs, propagates the first `Err` fail-closed with no partial silent drop, tags each surviving section with `source = provider.id()`, and sorts deterministically (`SPM-INV-01`).
- `compose` combines provider sections and caller-supplied sections (e.g., config-defined rules), assumes callers supply unique section `id`s, sorts deterministically by `(placement.priority(), kind.priority(), order, id)`, and enforces `budget` independently for `StaticPrefix` and `TurnVolatile` (`SPM-INV-01`, `SPM-INV-03`).
- Under a character budget, `compose` omits whole lowest-priority sections first (descending `(kind.priority(), order, id)`), never splits UTF-8 code points or partial rule text, and records every omitted entry in `ComposedPrompt::omissions`. A runtime consumer MAY append a bounded omission notice listing omitted `id`s when space permits, without altering `PromptOmission` records.

### `SPM-API-03`: Mid-Turn Hook (`system_prompt.before_iteration`)

All hooks in this crate live under the `system_prompt.*` namespace (`CTR-API-04`), distinct from core `config.*`, `signal.*`, `session.*`, `agent.*`, `llm.*`, `tool.*`, and `frontend.*` namespaces.

| `hooks` constant | Name | Payload type | Error policy |
| :--- | :--- | :--- | :--- |
| `BEFORE_ITERATION` | `system_prompt.before_iteration` | `BeforeIterationPromptPayload` | `HookErrorPolicy::FailFast` |

| `BeforeIterationPromptPayload` field | Type | Rules |
| :--- | :--- | :--- |
| `session_id` | `SessionId` | Originating session identity. |
| `agent_id` | `AgentId` | Originating root or child agent identity. |
| `turn_id` | `TurnId` | Current execution turn identity. |
| `iteration` | `u32` | 1-based loop iteration index; triggered once per iteration before candidate fallback attempts, never once per fallback candidate. |
| `primary_model` | `ModelSpec` | Active logical primary model binding (`keys::TOOL_PRIMARY_MODEL`). |
| `volatile_sections` | `Vec<PromptSection>` | Mutable slot initialized with the iteration's frozen collected/configured `TurnVolatile` base sections (collected once before candidate fallback). Handlers may append, edit, reorder, or remove entries; Runtime validates, rejects duplicate `id`s fail-closed (no deduplication), and budgets the final slot after hooks. |

Observable guarantees:
- Handlers returning `HookOutcome::ShortCircuit` halt remaining `system_prompt.before_iteration` handlers without aborting the turn; accumulated `volatile_sections` remain subject to placement validation and budgeting.
- Any entry inserted into `volatile_sections` whose `placement` is `PromptPlacement::StaticPrefix` MUST be rejected with `CoreError::Config` by the invoking runtime (never silently promoted into `LlmRequest.system_prompt`).
- `system_prompt.before_iteration` does not replace `hooks::LLM_BEFORE_REQUEST` or operator-initiated `SessionController::enqueue_injection` (`rcode/contracts/protocol/spec.md`, `PROTO-API-03`, `PROTO-API-06`).
- **Runtime acceptance & trusted tail timing**: The invoking runtime owns acceptance of `volatile_sections` after hooks (`ShortCircuit` included), including section validation, placement (reject `StaticPrefix`), unique IDs (duplicate IDs rejected fail-closed, never deduplicated), and pinned-budget omission; invalid entries fail the turn with `CoreError::Config` before any provider dispatch. The collected `TurnVolatile` base is frozen once per iteration before candidate fallback and admits entries using only the execution-bound target when present, otherwise the fixed primary logical target (`keys::TOOL_PRIMARY_MODEL`), never a fallback candidate or eventual fallback selection; handlers mutate only the hook slot, never the canonical request/static baseline. Runtime appends accepted `TurnVolatile` sections to the provider-bound request only after all `LLM_BEFORE_REQUEST` hooks, native-continuation binding checks, and runtime projection complete, and before provider adapter wire projection and dispatch, strictly after the last canonical message; hooks never see or alter the trusted tail, and hook-supplied `VOLATILE_TAIL_KEY` is stripped. The tail remains outside canonical history, `SessionMeta`, `session_settings_v1`, `accepted_reply_proof`, `TurnDisplayAnchor`, `TURN_INJECTION_SYSTEM_COMMITTED`, and native-continuation prefix/replay binding (`PROTO-API-01`, `PROTO-API-05`).

### `SPM-API-04`: Placement Semantics & Cross-Contract References

- `PromptPlacement::StaticPrefix` sections assemble into the pre-hook `LlmRequest.system_prompt` baseline for one agent execution and its target. Before physical routing, the hook receives the baseline for the execution-bound target when present, otherwise for the provisional logical target; after the hook returns, Runtime resolves the final physical target (provider/model/thinking/dialect) and substitutes that final target's static prefix only into a `system_prompt` field the hook left unedited (preserving invocation-local hook edits for that single attempt). Within an active execution-bound epoch and unchanged target the baseline is byte-identical across iterations and retries; only a successfully accepted candidate's exact final resolved target binds it (failed, rejected, short-circuited, or synthetic attempts bind nothing), and a target change is a cold-cache boundary that recomposes it. Invocation-local `LLM_BEFORE_REQUEST` wire edits to `system_prompt` are preserved for that single attempt and never mutate the baseline or carry to another candidate/iteration/persisted state.
- `PromptPlacement::TurnVolatile` sections (provider-rendered, configured, and `system_prompt.before_iteration` contributions) are frozen once per iteration before candidate fallback using only the execution-bound target when present, otherwise `keys::TOOL_PRIMARY_MODEL` (never fallback selection), and travel exclusively through the Protocol-owned non-canonical volatile message tail defined in `rcode/contracts/protocol/spec.md` (`PROTO-API-01`, `PROTO-API-05`). Runtime appends the validated/budgeted trusted tail only after all request hooks, native-continuation binding checks, and runtime projection complete, and before provider adapter wire projection and dispatch, after cached canonical messages and outside persisted history; hook wire edits are invocation-local and hooks never supply, remove, or alter trusted tail entries.
- Concrete wire-projection rules, `accepted_reply_proof` exclusion, `native_continuation_prefix_bytes` isolation, and `TURN_INJECTION_SYSTEM_COMMITTED` separation are owned by `rcode/contracts/protocol/spec.md` (`PROTO-API-01`, `PROTO-API-03`, `PROTO-API-05`) and are not duplicated here.
- **Skills interop (`SKC-API-02..05`)**: `PromptSectionKind::SkillUsage` (`StaticPrefix`) is contributed only by an independently registered provider (for example `rcode-skills`, `SKL-API-05`) as a fixed, id-free `skill://index` read hint emitted when global `skills.enabled` is true and omitted when disabled. The hint contains no skill IDs, names, descriptions, counts, or omission diagnostics and performs no catalog scan; it is not budgeted by the catalog's configured character budget (`max_description_chars` bounds `skill://index` and its `{items, omitted}` diagnostics, not this fixed hint) and is independent of activation (`keys::SKILLS_ACTIVATIONS`) and per-item scope filtering. Trust and inherited `SkillScopePolicy` (`keys::SKILLS_SCOPE_POLICY`; an absent policy permits trusted visible entries only) are enforced when the model reads `skill://index` (`SKC-API-02..04`). Explicit activation stays owned by the activation handler through `skills.before_activate`/`skills.activated`/`skills.revoked` (`SKC-API-05`) and never changes tool permissions (`SPM-INV-05`). `agent_runtime` narrows child `keys::SKILLS_SCOPE_POLICY` only via `SkillScopePolicy::narrow` (`SKC-API-04`). This contract performs no skill lookup, trust/config check, or activation and has no dependency on a skills extension.
- **Runtime acceptance ownership**: The invoking runtime owns acceptance of section validation, duplicate-ID rejection (no deduplication), sorting, rendered-character budgeting, static-prefix baseline binding, frozen once-per-iteration inputs (excluding candidate-specific baselines), trusted-tail timing/ordering, and hook-edit isolation; this contract provides only pure types, ordering/budgeting, and rendering helpers.

## Invariants

- **`SPM-INV-01` (Deterministic Ordering)**: `collect` and `compose` sort strictly by `(placement.priority(), kind.priority(), order, id)` (ascending ASCII byte order for `id`). Identical inputs produce byte-identical `static_prefix` and `volatile_tail` regardless of registration order, host OS, or hash-map iteration order.
- **`SPM-INV-02` (Cache & Native-Continuation Safety)**: `TurnVolatile` sections and `system_prompt.before_iteration` hooks MUST NEVER mutate `LlmRequest.system_prompt`, enter canonical conversation history, affect `accepted_reply_proof`, alter settled-history `native_continuation_prefix_bytes`, or emit `topics::TURN_INJECTION_SYSTEM_COMMITTED`.
- **`SPM-INV-03` (Synchronous, Side-Effect-Free Rendering)**: `SystemPromptProvider::render` MUST be synchronous, deterministic, zero-I/O, non-blocking, and free of shell/process/network/filesystem access, state mutation, or lease acquisition (`CTR-INV-06`, `DIR-INV-06`).
- **`SPM-INV-04` (User Trust & Visibility)**: In compliance with `DIR-INV-07`, neither this contract nor any registered provider may inject hidden anti-user secrecy instructions (such as directing the model to conceal prompt sections, rules, or capabilities from the user). Privacy/credential redaction (`CTR-INV-06`) and scope isolation remain enforced.
- **`SPM-INV-05` (Zero Privilege Escalation)**: Prompt sections, rule text, and skill usage summaries confer zero tool, file, shell, or virtual-file permissions and MUST NOT widen `AgentContextState::allowed_tools` or `WorkspacePolicy` (`PROTO-INV-02`).
- **`SPM-INV-06` (No Cross-Session Mutable State)**: `SystemPromptRegistry` stores only stateless/immutable provider handles; per-session, per-agent, and per-turn outputs derive strictly from the supplied `PromptContext` (`ARCH-INV-05`, `CTR-INV-11`).

## What It MUST NOT Do

- **`SPM-EXC-01`**: MUST NOT perform I/O, async execution, shell/command invocation, ambient clock/env/filesystem lookups, implement `rcode_core::Extension`, declare `[package.metadata.rcode]`, or depend on any crate other than `rcode-core`, `rcode-protocol`, and `std` (`CCT-INV-03`, `CTR-API-04`).
- **`SPM-EXC-02`**: MUST NOT allow `TurnVolatile` sections or `system_prompt.before_iteration` to mutate `LlmRequest.system_prompt`, persist into canonical history, `SessionMeta`, or `session_settings_v1`, or emit `TURN_INJECTION_SYSTEM_COMMITTED`.
- **`SPM-EXC-03`**: MUST NOT auto-inject `context://notes` (`rcode/extensions/context_management/spec.md`, `CTX-API-02`), plaintext credentials, raw `ConfigDocument`s, or secret values (`CTR-INV-06`).
- **`SPM-EXC-04`**: MUST NOT embed hidden anti-user secrecy directives (`DIR-INV-07`) or authorize privileged operations through prompt content.
- **`SPM-EXC-05`**: MUST NOT duplicate concrete Protocol wire DTOs, extension config schemas, or sibling extension APIs owned elsewhere (SSOT, `AGENTS.md` §2).

## Dependencies & Configuration

- **Package & Path**: `rcode-system-prompt-contract` at `rcode/contracts/system_prompt/`.
- **Allowed Dependencies**: `rcode-core`, `rcode-protocol`, and `std` only (no `serde`, no `tokio`, no I/O crates, no `[package.metadata.rcode]`). Workspace membership attaches automatically once an in-workspace consumer adds a path dependency (`CTR-INV-05`).
- **Configuration**: None owned by this contract crate. Dynamic prompt configuration schema (`[[agent_runtime.system_prompts]]`, `time_context`) is owned by `rcode/extensions/agent_runtime/spec.md`; `PromptBudget` is a composition API input, not a configuration key.

## Acceptance / Verification

- **`SPM-ACC-01`**: Isolated unit tests verify `SystemPromptRegistry::register` accepts valid unique IDs/kinds, rejects empty/invalid IDs, invalid/colliding `Custom` names, and duplicate IDs with `CoreError::Config`, and leaves existing registrations unchanged on failure.
- **`SPM-ACC-02`**: Determinism test registers providers across multiple permutations of `PromptSectionKind`, `order`, `placement`, and `id`, asserting byte-identical `collect`, `compose`, and `render_static_prefix` outputs, ascending `(kind.priority(), order, id)` order within each placement tier, and that duplicate/invalid section IDs are rejected fail-closed before composition.
- **`SPM-ACC-03`**: Character-budget test verifies `max_static_chars` and `max_volatile_chars` independently measure rendered content Unicode scalar values plus two scalar values for each `"\n\n"` separator between adjacent survivors, including non-ASCII content; omit whole lowest-priority sections one at a time (never splitting UTF-8 code points or partial rules); record every omitted ID plus `char_len` content scalar values in `ComposedPrompt::omissions`; and leave `static_prefix == None`/`volatile_tail` empty when the cap admits no section.
- **`SPM-ACC-04`**: Provider isolation test verifies `collect` drops `Ok(None)` and whitespace-only strings, invokes only providers matching the requested `PromptPlacement`, releases internal registry locks before calling `render`, and propagates `Err` fail-closed.
- **`SPM-ACC-05`**: Isolated pure-contract tests verify `hooks::BEFORE_ITERATION` carries name `"system_prompt.before_iteration"` and policy `HookErrorPolicy::FailFast`, `BeforeIterationPromptPayload` exposes the documented fields including the mutable `volatile_sections` slot, and contract validation helpers (`validate_identifier`, `validate_custom_kind`) reject invalid payload section IDs/custom kinds with `CoreError::Config`. Runtime dispatch chronology, rejection of `StaticPrefix` insertions and invalid/duplicate sections inside hook-mutated `volatile_sections`, pinned-budget omission, and accepted-tail exclusion from canonical history/native binding are integration-owned and verified by `AGT-ACC-42` (`rcode/extensions/agent_runtime/spec.md`).
- **`SPM-ACC-06`**: Static boundary verification confirms zero `[package.metadata.rcode]`, zero `Extension` impl, zero I/O, and dependencies limited strictly to `rcode-core`, `rcode-protocol`, and `std`.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `SPM-DEC-01` | Standalone zero-I/O feature contract `rcode-system-prompt-contract` under `rcode/contracts/system_prompt/` | Adding `SystemPromptRegistry` to foundational `rcode-protocol`; hook-only design with no registry | Preserves `ARCH-DEC-09` and `DIR-INV-04` (zero edits to `rcode-core` or `rcode-protocol`), keeps SSOT for prompt composition, and gives deterministic ordering/budgeting across extensions. |
| `SPM-DEC-02` | Explicit two-tier placement (`StaticPrefix` vs `TurnVolatile`) plus per-iteration `system_prompt.before_iteration` hook | Single mutable `system_prompt` string; reusing `llm.before_request` per candidate | Protects provider KV prefix caches, `native_continuation_prefix_bytes`, and `accepted_reply_proof` while enabling safe mid-turn updates once per iteration. |
| `SPM-DEC-03` | Whole-section omission in reverse priority order with `PromptOmission` audit records | Mid-rule character truncation; silent drops | Preserves rule coherence and UTF-8 validity, avoids cutting off safety/usage clauses mid-sentence, and reports omitted IDs deterministically (`tasks.md` C59). |
| `SPM-DEC-04` | Borrowed `PromptContext<'a>` carrying `&'a Scope` plus core protocol snapshots, with no `serde` dependency | Feature-specific fields inside `PromptContext`; adding `serde` to contract crate | Keeps `rcode-system-prompt-contract` strictly within `CTR-API-04` dependency bounds and lets independent extensions read their own typed `StateKey`/`Services` without coupling this contract to sibling feature crates. |
