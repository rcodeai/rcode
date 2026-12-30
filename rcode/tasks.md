# Root Implementation Tasks

## Component Task Trackers

- [Core Engine (`rcode-core`)](core/tasks.md)
- [Build-Time Codegen (`rcode-build`)](build_support/tasks.md)
- [Shared Protocol (`rcode-protocol`)](contracts/protocol/tasks.md)
- [Shared Configuration Contract (`rcode-config-contract`)](contracts/config/tasks.md)
- [Shared Command Contract (`rcode-command-contract`)](contracts/command/tasks.md)
- [Vault Contract (`rcode-vault-contract`)](contracts/vault/tasks.md)
- [Provider Auth Contract (`rcode-provider-auth-contract`)](contracts/provider_auth/tasks.md)
- [Skills Contract (`rcode-skills-contract`)](contracts/skills/tasks.md)
- [System Prompt Contract (`rcode-system-prompt-contract`)](contracts/system_prompt/tasks.md)
- [Configuration Command (`rcode-config-command`)](extensions/config_command/tasks.md)
- [Agent Runtime (`rcode-agent-runtime`)](extensions/agent_runtime/tasks.md)
- [Session Store (`rcode-session-store`)](extensions/session_store/tasks.md)
- [LLM Providers (`rcode-llm-providers`)](extensions/llm_providers/tasks.md)
- [LLM Balancer (`rcode-llm-balancer`)](extensions/llm_balancer/tasks.md)
- [Provider Command (`rcode-provider-command`)](extensions/provider_command/tasks.md)
- [Tool Runtime (`rcode-tool-runtime`)](extensions/tool_runtime/tasks.md)
- [Config Loader (`rcode-config-loader`)](extensions/config_loader/tasks.md)
- [Context Management (`rcode-context-management`)](extensions/context_management/tasks.md)
- [Skills (`rcode-skills`)](extensions/skills/tasks.md)
- [Data Store (`rcode-data-store`)](extensions/data_store/tasks.md)
- [CLI / TUI Frontend (`rcode-frontend-cli`)](extensions/frontend_cli/tasks.md)
- [Daemon Frontend (`rcode-frontend-daemon`)](extensions/frontend_daemon/tasks.md)
- [Observability (`rcode-observability`)](extensions/observability/tasks.md)
- [Local Vault (`rcode-vault`)](extensions/vault/tasks.md)
- User extension trackers: [Starter Template](user_extensions/starter-template/tasks.md), [Kimi](user_extensions/rcode-kimi/tasks.md), [OpenAI Codex](user_extensions/rcode-openai-codex/tasks.md)

## Workspace & Architecture

- [x] Workspace manifest `rcode/Cargo.toml` (workspace root; `[workspace]` members: `core`, `build_support`, `docs_support`, `extensions/*`; `exclude = ["presets", "user_extensions", "vendor"]`; shared `[workspace.dependencies]`, `resolver = "2"`)
- [x] `rcode/rust-toolchain.toml` (`stable` channel) and workspace minimum `rust-version = "1.99"` (edition 2021; standalone presets and user extensions declare their own `rust-version`)
- [x] Workspace dependency audit (historical evidence from an earlier workspace state, not a current-build result: `cargo tree`, run from `rcode/`, confirmed pure-Rust `rustls` TLS and zero `openssl-sys` / `native-tls`; rerun for current source)
- [x] Workspace test hygiene verified against `CTR-INV-07` (historical evidence from an earlier workspace state, not current-build verification: `cargo test --workspace`, run from `rcode/`, passed in parallel offline with zero `std::env::set_var` races, zero hardcoded test ports, and isolated temp dirs)
- [x] Global checkpoint removed from core, extensions, workspace manifests, and standard preset compositions; local user extensions and generated compositions use ordinary graceful drain

## Presets (`presets/spec.md`)

- [x] Chatbot preset scaffolding (`presets/chatbot/`, `presets/chatbot/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring, `tui` feature option, and explicit `rcode-data-store` composition)
- [x] Daemon preset scaffolding (`presets/daemon/`, `presets/daemon/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring, and explicit `rcode-data-store` composition)
- [x] Minimal template scaffolding (`presets/minimal/`, `presets/minimal/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, core-only direct composition, and no global checkpoint state)
- [x] Single-binary static release verification (historical evidence from an earlier workspace state, not a current-build result: `cargo build --release` and `cargo rcode-preset build` passed for chatbot default/TUI, daemon and minimal; all six release binaries existed and linked no external OpenSSL)

## User Extensions (`user_extensions/spec.md`)

- [x] `user_extensions/` directory structure & zero-modification onboarding verified (historical check from an earlier workspace state; not re-run for the current tree)
- [x] Reference starter template for a custom user extension (with `[package.metadata.rcode]`, custom tool/hook, optional `*-contract` crate example, and hot-reloadable config namespace)
- [x] User authoring guide referencing `core.spec.md` (`DIR-INV-04`), `contracts.spec.md` (`CTR-API-04`), and `user_extensions/spec.md`

## Verified Session Milestones

> Verified in this conversation with targeted tests and library builds; not a full workspace test run, release build, or audit.

- [x] Branch-specific `/config show` completion: show options and syntax appear only after the `show` selector is matched, sharing path/option completion (`CMD-API-01`, `PROTO-API-08`, `CCM-API-04`; `contracts/command/src/lib.rs`, `extensions/config_command/src/completion.rs`).
- [x] `config://batch` atomic registered-field overlay and the built-in configuration skill (`CFG-API-11`, `CFG-API-12`, `CFG-ACC-38`, `CFG-ACC-42`; `extensions/config_loader/src/virtual_files.rs`, `extensions/config_loader/src/config_skill.rs`, `extensions/config_loader/src/config_skill.md`).
- [x] Multi-field TUI prompt configuration: seven independently declared `[frontend.cli.tui_prompt]` leaves with layout, validation, and hot reload (`CLI-API-02`, `CLI-API-07`, `CLI-ACC-03`; `extensions/frontend_cli/src/config.rs`, `extensions/frontend_cli/src/tui.rs`, `extensions/frontend_cli/src/tui/prompt_tests.rs`).
- [x] Proposed file approval previews and daemon paging: display-only `FileApprovalPreview` on requests, CLI approval display/details, and daemon `approval.list` inline previews with `preview_paged` plus bounded `approval.preview.read` pages (`PROTO-API-04`, `TOOL-API-04`, `CLI-API-03`, `DMN-API-03`; `contracts/protocol/src/approval.rs`, `extensions/frontend_cli/src/tui/approval_panel.rs`, `extensions/frontend_daemon/src/rpc.rs`).
- [x] Typed extension status registry and providers: registered declarations/demand (`PROTO-API-09`, `PROTO-API-11`), runtime session/dir and summary keys (`AGT-API-10`), config version (`CFG-API-08`), context token/window keys (`CTX-API-02`), workspace dir keys (`TOOL-API-07`), and daemon `status.get` removal (`DMN-ACC-15`; `contracts/protocol/src/status.rs`, `extensions/agent_runtime/src/status.rs`, `extensions/context_management/src/status.rs`, `extensions/frontend_daemon/src/status_api.rs`).
- [x] Guides from public declarations and docs introspection: `config://guides` appendices from closed `GuideSource` public metadata (`CFG-API-11`, `CFG-ACC-43`, `CQC-ACC-20`) and `docs_support` reference generation introspecting registered status/guide declarations (`DOC-API-01`, `DOC-ACC-01`; `extensions/config_loader/src/virtual_files.rs`, `docs_support/src/runtime.rs`).

## Proposed Roadmap

> Proposal only; unchecked items are not authorized, approved, or committed. Existing `[x]` items above describe implemented capabilities; the unchecked items below describe proposed additions and do not alter current contracts or scope.
>
> **Progress sync (evidence, not closure):** No C/S/M checkbox meets ALL recorded dependencies and done criteria per investigation; every roadmap checkbox remains unchecked and confers no implementation authorization. Shipped work overlaps proposals as follows, but closes none:
> - **Context management:** `CTX-API-02..05` ships measured provider-reported context/status keys, post-hook per-physical-attempt reversible projection (`CTX-API-03`, `CTX-ACC-03`), persisted prune/restore, automatic strategies, and manual operations with verified bounded overflow (`CTX-API-04..05`, `CTX-ACC-04`); C70 still depends on unmet C69. C08–C11 local estimates, C24 pre-hook placement, manual-only C30/C40, and image compaction differ from or are superseded by the approved design (`CTX-DEC-02`, `CTX-DEC-04`, `CTX-EXC-03`). C47–C52 and C68–C104 are partial, not blanket closure.
> - **Skills:** `SKC`/`SKL` are Approved; shared catalog, built-in config skill (`CFG-API-12`), scoped `skill://` VFS forwarding and activation exist with chatbot/daemon registration, but full C53–C55 trust prerequisites, C06, S07, and tracker acceptance remain missing.
> - **MCP:** still proposal only; no approval or implementation exists for M01–M08.

### P0

- [ ] Input token accounting with output token reservation — detailed checklist: C01–C23
- [ ] Request projection — detailed checklist: C24–C29
- [ ] Context compaction (pruning, deduplication, masking, incremental summaries) — detailed checklist: C30–C40, C68–C104, C123–C124
- [ ] Large tool-result offload and recall — detailed checklist: C41–C52
- [ ] Scoped project instructions — detailed checklist: C53–C60

### P1

- [ ] Persistent task state (goals, constraints, decisions, artifacts, and todo list)
- [ ] Planning with dependencies and replanning
- [ ] Acceptance and evidence verification with a review/repair loop
- [ ] Skill discovery, lazy resource loading, and skill permissions — detailed checklist: S01–S07, C53–C60
- [ ] Indexed context retrieval — detailed checklist: C61–C67

### P2

- [ ] MCP client lifecycle, transports, auth, capabilities, tools, resources, prompts, and dynamic registry synchronization — detailed checklist: M01–M08
- [ ] Tool search and deferred tool schemas — detailed checklist: M07
- [ ] Long-term memory governance — detailed checklist: C105–C122
- [ ] Subagent routing, handoff, DAG execution, ownership, conflict handling, result collection, deadlock handling, and budgets

### P3

- [ ] Durable background scheduler
- [ ] Safe autonomous recovery
- [ ] Unattended authorization and process isolation
- [ ] Cumulative time, token, and cost tracking with model routing

## Context Management Roadmap (Incremental Proposal)

> Proposal only: every item is unchecked, not authorized, approved, or committed. `Cxx` labels are local to this checklist and commit to no component, package, or API names. Each task is a small independently landable increment with a concrete done signal; missing owner approval and infrastructure are separate tasks. Simple manual wins do not wait on optional memory, indexing, semantic retrieval, or advanced strategies. All work preserves `AGT-API-04`, `AGT-API-07`, `STR-API-01`, `PROTO-API-05`, and `PROTO-API-06`; canonical stored messages are never rewritten by compaction.
>
> **Progress note:** The approved `context_management` extension ships overlap described in the progress sync above (`CTX-API-02..05`), but no C item below meets all dependencies and done criteria; C47–C52 and C68–C104 are partial, and C70 still depends on unmet C69.

### Foundation and Accounting

- [ ] C01 (after: none) Add the smallest reproducible single-text-request fixture under `extensions/agent_runtime/src/turn.rs` from lease acquisition through provider dispatch; done: focused fixture deterministically performs one dispatch and leaves canonical history unchanged.
- [ ] C02 (after: C01) Record baseline provider-facing request and reported usage from the fixture; done: snapshot proves request unchanged and unknown usage remains unknown.
- [ ] C03 (after: C02) Distinguish absent usage from measured zero in fixture observations; done: fixture passes only when absence and zero differ and fails on conflation.
- [ ] C04 (after: C03) Observe each candidate attempt copy-only after any enabled projection, request hooks, native continuation binding and provider-specific request shaping, immediately before provider dispatch (`AGT-API-04`, `AGT-API-07`); done: each fallback candidate is observed independently, exact dispatched requests match observations, and no store write or extra dispatch occurs. This observer precedes introducing projection in C24.
- [ ] C05 (after: C04) Compare observed and baseline requests around the observation point; done: enabling observation produces zero diff and zero extra provider calls.
- [ ] C06 (after: C05) Add final shaped candidate accounting structure for system and message text, with source, attempt identity and separate unknown slots for schemas, media, cache and output reserve (`PROTO-API-05`); done: hook mutations and fallback attempts are attributed independently and unknown is distinct from measured zero; C13, C20 and C21 fill their respective slots.
- [ ] C07 (after: C06) Add candidate accounting hook consuming accepted provider-reported input, output, and cached usage; done: counts update once per accepted completion and never for failed, synthetic, or incomplete attempts.
- [ ] C08 (after: C06) Add fallback counting when provider usage is absent; done: fallback activates only on missing provider count and marks the result estimated.
- [ ] C09 (after: C08) Add deterministic local tokenizer or approximate text count; done: identical text yields a repeatable estimate labeled local and separate from provider counts.
- [ ] C10 (after: C09) Calibrate local estimates from paired accepted provider and local observations; done: calibration changes only on valid same-request pairs and is scoped by model.
- [ ] C11 (after: C10) Require minimum calibration samples and bounded expiry; done: sparse or stale calibration is ignored with visible uncalibrated status.
- [ ] C12 (after: C07) Read model-catalog context and output limits without inventing missing fields (`PROTO-API-05`); done: known limits are used and unknown limits remain unknown.
- [ ] C13 (after: C12) Compute output reserve from catalog limit and request settings; done: reserve is bounded by known limit and omitted when limit is unknown.
- [ ] C14 (after: C13) Compute compaction margin above output reserve; done: margin is reported separately and never weakens reserve or hard limit.
- [ ] C15 (after: C14) Obtain explicit owner approval for configuration integration of accounting overrides, compaction settings, and strategy options; done: approval recorded with owner and scope, or item remains blocked without behavior change.
- [ ] C16 (after: C15) Add per-model override for token estimate, threshold, and compaction margin; done: override applies only to matching model and rejects out-of-range values.
- [ ] C17 (after: C16) Add per-agent override over model values; done: agent override applies within safe bounds and is visible in trace.
- [ ] C18 (after: C17) Add per-task override for child or delegated scope; done: override applies only inside that task scope and restores on exit.
- [ ] C19 (after: C18) Enforce safe floors and ceilings for overrides; done: rejected override leaves prior effective values unchanged with explicit diagnostic.
- [ ] C20 (after: C06) Include tool definitions and schemas in candidate input accounting; done: schema delta is measured separately and attributed to tools.
- [ ] C21 (after: C20) Include text and image/media attachments using model-specific or unknown units; done: unknown media cost remains unknown and is not silently dropped.
- [ ] C22 (after: C03, C07, C08, C21) Keep accounting metadata private to execution; done: enabling accounting leaves provider request, hooks, persisted messages, and public events byte-identical.
- [ ] C23 (after: C19, C22) Verify accounting enabled vs disabled preserves baseline when no capability is active; done: fixture sees identical request and no fabricated usage.

### Request Projection

- [ ] C24 (after: C05, C22) Add copy-only identity projection of each candidate from lease-loaded canonical history before request hooks, native continuation binding and provider-specific shaping; C04 observes the resulting final request after those steps immediately before dispatch. Done: fixture request and canonical store are byte-identical with projection enabled, including fallback candidates.
- [ ] C25 (after: C24) Map canonical source references to projected positions and define settled units including complete tool-call/result groups (`AGT-API-04`); done: mapping remains correct after omission and incomplete or unknown-outcome groups cannot be split or projected away.
- [ ] C26 (after: C25) Validate provider, model, dialect, scope and effective prefix fingerprint against canonical-to-projected mapping for native continuation (`PROTO-API-05`); done: active prefix is unchanged and incompatible routes or altered fingerprints fail before dispatch; settled incompatible extras follow existing withholding rules.
- [ ] C27 (after: C26) Keep projection copy-only and canonical session history immutable (`STR-API-01`, `AGT-API-07`); done: stored messages and metadata compare exactly before and after turn.
- [ ] C28 (after: C27) Add deterministic projection decision trace for included, omitted, and replaced units; done: trace reports unit refs, reasons, and token deltas without private payloads.
- [ ] C29 (after: C28) Validate projected role order and tool pairing before dispatch; done: malformed or incomplete projection fails closed with zero dispatch.

### Reversible Compaction Primitives

- [ ] C30 (after: C29) Add explicit manual reversible projection of stale settled tool results, retaining complete call/result groups and canonical references; include a minimal in-memory undo that discards the projection before any persistence or automation. Done: request shrinks, unknown outcomes and unique evidence remain, and undo reproduces the identical request without automatic triggering or waiting for C31–C39.
- [ ] C31 (after: C30) Add deduplication of identical settled tool results with canonical reference; done: only exact duplicates collapse and source remains resolvable.
- [ ] C32 (after: C31) Add superseded-read pruning keyed by target, scope, and write ordering; done: earlier read is removed only when later read fully supersedes it.
- [ ] C33 (after: C32) Add useless-result pruning for empty, no-op, and error-equal results with criterion log; done: unknown outcomes and unique evidence are never pruned and each removal is traceable.
- [ ] C34 (after: C33) Add reversible removal of old reasoning or display-only text; done: visible answer, tool calls/results, and required native continuation remain intact.
- [ ] C35 (after: C34) Add reversible image/media compaction with omission or derived marker and original ref; done: inline payload is bounded without pretending original was absent.
- [ ] C36 (after: C35) Evaluate reversible removal of replay-only payloads without treating provider prompt-cache hits as removable content; done: replay semantics remain valid, cache invalidation is reported, and unsafe candidates remain intact.
- [ ] C37 (after: C36) Add derived replacement unit keyed to exact source ranges and strategy/config generation; done: replacement is rebuildable and reversible.
- [ ] C38 (after: C37) Add materialize and restore for pruned and derived units; done: restore succeeds only on matching source generation and fails closed on drift.
- [ ] C39 (after: C38) Verify removing all derived state reproduces baseline request; done: fixture with derived state deleted equals original no-op request, including after model/provider change or explicit rejection of incompatible native state.
- [ ] C40 (after: C30) Add manual single-strategy invocation gate with explicit selection only; done: exactly one available requested strategy runs, C30 undo works, and no automatic trigger occurs; unavailable strategies are rejected without waiting for C31–C39.

### Scoped Artifacts and Derived State

- [ ] C41 (after: C28) Obtain explicit owner approval for tool-runtime integration of oversized result capture, offload refs, and recall; done: integration boundary recorded without API commitment, or item remains blocked.
- [ ] C42 (after: C41) Capture oversized tool output into separate scoped artifacts before each actual truncation boundary, including shell's streaming limit; done: complete captured output is preserved when the process completes within capture constraints, otherwise incompleteness is explicit and never presented as a full result; already-truncated history is unrecoverable and request excerpts remain bounded.
- [ ] C43 (after: C42) Add stable artifact ref and byte/line range addressing; done: exact range resolves and out-of-range requests are rejected explicitly.
- [ ] C44 (after: C43) Add bounded recall action injecting an artifact range with provenance; done: recall returns the exact requested range within budget.
- [ ] C45 (after: C44) Handle missing, expired, or corrupt artifacts explicitly; done: recall reports missing state and never injects a placeholder as observed result.
- [ ] C46 (after: C45) Enforce artifact scope isolation across root, child, and task; done: children see only contracted shared artifacts and cannot read sibling or private data.
- [ ] C47 (after: C46) Obtain explicit owner approval for session-store integration of rebuildable derived state and checkpoints under the turn lease (`STR-API-01`, `PROTO-API-06`); done: approval recorded, or persistence tasks remain blocked.
- [ ] C48 (after: C47) Stage derived-state checkpoints under the existing turn session lease without rewriting canonical messages (`AGT-API-07`); done: checkpoint data remains unavailable for restore or serving until C49 and C50 complete.
- [ ] C49 (after: C48) Add atomic checkpoint commit and partial-write cleanup; done: interrupted writes never publish partial data, canonical history stays untouched, and restore remains disabled until C50.
- [ ] C50 (after: C49) Enable checkpoint restore only with atomic validation of source generation, scope, strategy/config/model identity and native prefix fingerprint at commit and restore; done: restart reproduces the matching request, while drift, concurrent append or incompatible model causes discard or explicit rebuild, never stale reuse.
- [ ] C51 (after: C50) Add lease ownership and child isolation for checkpointed derived state; done: only the owner mutates parent state and child scope stays isolated.
- [ ] C52 (after: C51) Add recovery on lease loss or child reattach; done: invalid lease or ownership paths perform no derived-state writes and isolated state is preserved.

### Scoped Instructions and Trust

- [ ] C53 (after: C28, C15) Obtain explicit owner approval for workspace trust/config integration and scoped instruction discovery; done: approved boundary recorded, or dependent items remain blocked.
- [ ] C54 (after: C53) Add explicit workspace trust state with grant and revoke controls per workspace; done: grant enables trusted loading and revoke disables it and clears current effect.
- [ ] C55 (after: C54) Add trust gate before loading any project instruction content; done: untrusted or revoked workspace injects no project instructions.
- [ ] C56 (after: C55) Add exact scoped instruction file read for trusted workspace without indexing or auto discovery; done: explicit path returns exact content and not-found distinctly.
- [ ] C57 (after: C56) Auto-reload trusted scoped `AGENTS.md` on file changes; done: next request reflects create/modify/delete without restart and revoke stops reload.
- [ ] C58 (after: C57) Add priority and inheritance ordering for nested project instruction scopes; done: deterministic merge, allowed child override, and cycle rejection.
- [ ] C59 (after: C58) Add instruction size budget with deterministic omission markers; done: injected bytes are bounded and omitted scopes are named.
- [ ] C60 (after: C59) Integrate existing skills through scoped references only; done: only trusted scoped skill resources load lazily and no untrusted or eager expansion occurs.

### Scoped and Indexed Retrieval

- [ ] C61 (after: C28, C22) Add exact scoped retrieval over allowed workspace paths without index or model; done: exact path, literal search, and line range are deterministic and unauthorized paths denied.
- [ ] C62 (after: C61) Add source provenance and truncation metadata to retrieval results; done: every injected chunk cites path, range, hash, and exact omitted bounds.
- [ ] C63 (after: C61) Add indexed metadata filters and term search for scope, path/glob, type, and time; done: filtered and term-search results match exact scan oracle in fixture.
- [ ] C64 (after: C63) Add indexed line/symbol range lookup with bounded context; done: requested range returns exact bounded content with staleness check.
- [ ] C65 (after: C64) Add index refresh and invalidation on create/modify/delete; done: stale edited or deleted content is never returned.
- [ ] C66 (after: C65) Add optional opt-in semantic retrieval with model choice recorded; done: default remains exact-only and enabled results carry score plus exact source.
- [ ] C67 (after: C66) Add retrieval token budget, deterministic ranking, and scoped projection inclusion; done: injected chunks are bounded, provenance preserved, and no private metadata leaks.

### Strategy Orchestration

- [ ] C68 (after: C40, C39, C19) Add configurable strategy order and fallback after manual restore and derived-state checks; done: first applicable strategy wins and fallback only follows explicit no-op or error with reason.
- [ ] C69 (after: C68) Add threshold trigger from measured input tokens against catalog usable window and margin; done: crosses trigger once per threshold and records measurement source.
- [ ] C70 (after: C69) Add provider overflow trigger on recognized context-length failure; done: compacts and retries at most once at a safe boundary without replaying side effects or unknown outcomes; cancellation or lease loss commits nothing.
- [ ] C71 (after: C70) Add turn-end trigger after terminal settlement; done: compaction runs after committed turn boundary only.
- [ ] C72 (after: C71) Add mid-turn trigger between settled iterations; done: trigger preserves active native prefix and tool pairs and records exact boundary.
- [ ] C73 (after: C72) Add idle trigger for inactive sessions; done: skips if lease unavailable or busy, records skip reason, and never blocks active turn.
- [ ] C74 (after: C73) Add speculative compaction while capacity remains; done: speculative result is discarded if source generation changes before commit.
- [ ] C75 (after: C74) Add cancellation and progress reporting for strategy work; done: cancel yields atomic no-partial commit and progress reports pinned units.
- [ ] C76 (after: C75) Add strategy result cache keyed by source generation, strategy, config, and model; done: reuse only on exact key match and invalidation on any dependency change.
- [ ] C77 (after: C76) Add prompt-cache compatibility guard for projected requests; done: stable prefix preserved where possible or cache invalidation recorded rather than assumed.

### OMP-Inspired Strategies

- [ ] C78 (after: C04) Obtain explicit owner approval for agent-runtime integration of side-turn execution and async snapshot lifecycle; done: approved boundary recorded, or soft/handoff/smolscan remain blocked.
- [ ] C79 (after: C40) Confirm missing infrastructure for shake: reusable settled-unit pruning and deterministic token sizing; done: prerequisite is available, or gap is recorded as its own task before shake.
- [ ] C80 (after: C79, C38) Add shake strategy manually compacting settled units to a target budget; done: request shrinks measurably, selected units are logged, and undo reproduces original.
- [ ] C81 (after: C61) Confirm missing infrastructure for spotlight: deterministic full-text index and ranking over settled text units; done: index and ranking are available and rebuildable, or gap is recorded.
- [ ] C82 (after: C81, C80) Evaluate Spotlight-style relevance and active-state continuity ranking feeding the reversible shake planner; done: reproducible ranking, selected and retained units and measured savings are traced with pairs valid, or evaluation records why unavailable.
- [ ] C83 (after: C82) Add spotlight fallback when full-text index is unavailable or stale; done: falls back to exact scan or no-op with explicit reason.
- [ ] C84 (after: C78) Confirm missing infrastructure for soft: side-turn execution path running an auxiliary model call without mutating main history; done: path respects lease and cancellation and is available, or blocked.
- [ ] C85 (after: C84, C40) Add soft side-turn summarization strategy that is manually invocable; done: summary replaces a bounded settled range, source refs are recorded, and cancel leaves history intact.
- [ ] C86 (after: C85) Add incremental window summary updating only newly settled units; done: unchanged summary prefix is reused and each update maps the exact source window or falls back.
- [ ] C87 (after: C78) Confirm missing infrastructure for handoff: async snapshot and detached lifecycle with lease ownership; done: approved lifecycle path is available, or handoff is blocked.
- [ ] C88 (after: C87, C37) Add handoff async snapshot strategy; done: snapshot is built off critical path, validated against source generation before commit, and stale snapshot discarded.
- [ ] C89 (after: C88) Add cancellation and lease-release cleanup for in-flight handoff snapshots; done: no write occurs after lease loss or cancel and no dangling snapshot is served.
- [ ] C90 (after: C15, C78) Obtain explicit owner approval for light-model routing integration; done: approved selection boundary recorded without API commitment, or smolscan remains blocked.
- [ ] C91 (after: C90) Confirm missing infrastructure for smolscan: light-model selection route with explicit fallback; done: route resolves configured light model only and never silently substitutes main model on failure.
- [ ] C92 (after: C90) Confirm missing infrastructure for smolscan: turn index mapping settled units to turn IDs, roles, sizes, and refs; done: deterministic rebuild from canonical history.
- [ ] C93 (after: C91, C92) Generate smolscan compaction candidates through light model over turn index without applying them; done: candidate set records model identity and token cost, and request and canonical history stay unchanged.
- [ ] C94 (after: C93, C38, C40) Verify retained content and evidence verbatim against source before first application of any smolscan result; done: verified candidate reduces measured input with reversible source mapping, while mismatch or unknown rejects it and leaves request unchanged.
- [ ] C95 (after: C15) Obtain explicit owner approval for any new bitmap-rendering dependency and image-pricing integration; done: approved choice recorded, or snapcompact remains blocked.
- [ ] C96 (after: C95) Confirm missing infrastructure for snapcompact: deterministic bitmap renderer from settled text with source-range manifest; done: render digest is stable and readable output verified, or blocked.
- [ ] C97 (after: C96) Confirm missing infrastructure for snapcompact: page index mapping page number to source range; done: exact page lookup and rebuild from manifest.
- [ ] C98 (after: C96) Confirm missing infrastructure for snapcompact: image token pricing from model catalog with unknown-safe fallback; done: page cost measured or marked unknown under conservative budget.
- [ ] C99 (after: C97, C98, C46) Prepare snapcompact rendered page candidates and separate scoped source artifacts without applying them; done: image capability and bounded pricing are checked, full available source is independently recoverable, and unavailable or incomplete artifacts leave text intact.
- [ ] C100 (after: C99, C38, C40) Verify snapcompact pages, page index and source artifacts against source before first application; done: verified pages replace settled text reversibly only on compatible image-capable models, while missing, corrupt, incomplete or mismatched inputs reject compaction and preserve original.
- [ ] C101 (after: C15) Obtain explicit owner approval for provider native-compaction capability integration and compatible replay; done: approved provider boundary recorded, or remote remains blocked.
- [ ] C102 (after: C101) Confirm missing infrastructure for remote: provider native-compaction capability probe and selection; done: unsupported or unknown providers fall back or no-op without fabricating native state.
- [ ] C103 (after: C102, C26) Add remote strategy invoking provider native compaction and replaying only compatible native state (`PROTO-API-05`); done: compatible replay validates and mismatch falls back or fails closed before dispatch.
- [ ] C104 (after: C103) Verify remote replay preserves active native prefix, tool pairs, canonical store, and metadata privacy (`AGT-API-04`, `STR-API-01`); done: fixture proves each constraint.

### Independent Durable Memory

- [ ] C105 (after: C03, C15) Obtain explicit owner approval for memory configuration, durable backend/path, and approval-flow integration; done: approved boundary recorded, or memory tasks remain blocked without behavior change.
- [ ] C106 (after: C105) Add opt-in memory enablement with default off; done: disabled state leaves baseline request and store byte-identical.
- [ ] C107 (after: C106) Define memory scopes (global/workspace/session/agent/task) and record types with explicit validation; done: unsupported combinations are rejected without backend side effects.
- [ ] C108 (after: C107) Add configured durable memory backend/path with atomic writes and corruption handling; done: restart preserves committed records and corrupt or partial files fail closed.
- [ ] C109 (after: C108) Add explicit memory write, update, list, and forget operations with scope checks; done: operations affect only permitted scope and report exact record identity.
- [ ] C110 (after: C109) Add explicit recall and ranking baseline plus configurable model-assisted ranking off by default; done: lexical baseline is deterministic without model and model choice/score is labeled when enabled.
- [ ] C111 (after: C108) Add extraction proposal from settled interactions without persistence; done: proposal contains source refs and writes no memory until decision.
- [ ] C112 (after: C111) Add user approve, deny, edit, and expire flow for memory proposals; done: denied or expired proposals write nothing and approved edits persist exactly.
- [ ] C113 (after: C112) Add configurable automatic extraction gated by approval policy; done: automatic mode never bypasses required approval and records policy decision.
- [ ] C114 (after: C109, C112) Attach provenance and confidence to every record; done: source refs, author, extraction mode, and confidence/unknown are visible at recall and legacy records marked unknown.
- [ ] C115 (after: C114) Add redaction before memory persistence and recall; done: secret or private fields never enter durable records or injected context.
- [ ] C116 (after: C114) Add exact and near-duplicate detection with merge policy; done: duplicates collapse only with provenance retained and no source ref lost.
- [ ] C117 (after: C116) Add conflict detection preserving competing records; done: conflicts surface with competing refs and explicit resolution status, never silent overwrite.
- [ ] C118 (after: C117) Add TTL and capacity limits with deterministic eviction; done: expired or evicted records are never recalled and eviction is reported.
- [ ] C119 (after: C118) Add scoped forget with deletion verification and derived cleanup; done: forgotten record and derived entries are absent after restart and recall.
- [ ] C120 (after: C119) Add versioned import/export with validation, dry-run, and provenance preservation; done: invalid import rejected atomically and valid round-trip equivalent.
- [ ] C121 (after: C114, C119) Enforce memory scope isolation for parent, child, task, and session; done: child recalls or mutates only allowed scope and private parent/sibling records stay inaccessible.
- [ ] C122 (after: C56, C67, C121) Integrate opt-in memory recall into projected request with scope and budget; done: disabled path stays baseline-identical and enabled path cites records with provenance and no canonical store change.

### Cross-Cutting Verification

- [ ] C123 (after: C30) Verify no-op parity and isolation for the manual stale-result projection; done: baseline request, usage, canonical store, hooks and public events remain unchanged except the explicitly selected capability; optional memory and advanced strategies are not prerequisites.
- [ ] C124 (after: C123) Collect focused conformance evidence for `AGT-API-04`, `AGT-API-07`, `STR-API-01`, `PROTO-API-05`, and `PROTO-API-06` for the delivered manual capability; done: each constraint has a focused assertion and unresolved owner approval or infrastructure is listed. Repeat relevant evidence when each optional strategy or memory integration is delivered, without gating the manual capability on them.

### Upstream Comparison and Concrete Adaptation

Reference: [pinned upstream commit 33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a](https://github.com/can1357/oh-my-pi/commit/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a). This is a comparison, not authorization or a source of rcode defaults.

- The actual [registry order](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/compaction/registry.ts#L127-L143) is **remote → handoff → snapcompact → spotlight → shake → smolscan → soft**; default idle order is spotlight → shake, both prefix-free and deferred to cold resumption, while warm-prefix idle methods use a timer. Manual remote explicitly permits soft fallback; other explicit selections specify their own method, unlike automatic applicability/fallback. Both remote and soft map to engine `context-full`, distinguished by `remoteEnabled`; these are not separate extra algorithms. Adapt C40 and C68–C77 only after reversible manual restore; reject copying this order, numeric thresholds, or idle policy without rcode-specific evidence and approval.
- **remote** uses provider-native compaction and compatible replay, including snapshot-through boundaries; C101–C104 must test portability and fail closed on active prefix mismatch, not assume opaque state works on another model. [Native failure and payloads](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/agent/src/compaction/compaction.ts#L2617-L2753).
- **handoff** makes a shaped side request from a snapshot, validates its document, and commits at a safe boundary; C78, C87–C89 evaluate lease, cancellation and concurrent append rather than assuming a detached session. [Side request](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/compaction/handoff.ts#L109-L211).
- **snapcompact** renders text into image archives without a summarizer but truncates some source material and has image costs; C95–C100 require independent full artifacts, image capability and known-safe pricing or preserve text. [Archive and frames](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/snapcompact/src/snapcompact.ts#L2257-L2366).
- **spotlight** ranks relevance and continuity before shake; C81–C83 evaluate a reproducible ranking and explicit fallback rather than claiming full-text ranking alone is the upstream algorithm. **shake** progressively prunes and folds settled content; C30–C40 and C79–C80 adapt reversible, source-mapped units, not destructive edits or upstream size defaults. [Spotlight](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/compaction/spotlight.ts#L1-L41), [shake](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/agent/src/compaction/shake.ts#L1-L35).
- **smolscan** uses a light model to select verbatim cells or generated notes plus a deterministic ledger and artifact; C90–C94 must record cost and verify retained content, never treat generated notes as verbatim. **soft** is side-turn summarization; C84–C86 require source ranges, no canonical rewrite and cancellation-safe commit. [Smolscan](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/compaction/smolscan.ts#L1-L42).
- Stale-result pruning is a separate maintenance pass, not an eighth registry method; aliases and explicit mode selection must not be conflated with automatic choice. Experimental notes-backed rollover is also separate, bypasses the normal automatic method pipeline and cannot recover already destructively pruned data. Evaluate a scoped notes-backed derived projection only after C38 and C50, preserving current request and complete tool groups; otherwise retain canonical text. [Stale pass](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/session-maintenance.ts#L1124-L1185), [rollover](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/session-maintenance.ts#L2421-L2507).
- Upstream separates provider usage, local history estimates and request budgeting; rcode C01–C23 must measure the final candidate, not infer usage from zero-valued compatibility fields or copy upstream reserve formulas. [Budget calculation](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/agent/src/output-budget.ts#L8-L109). Model switches can expand history when a native boundary is unreadable; remeasure after reconstruction and never reuse an old model's occupancy. [Boundary selection](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/session/session-context.ts#L431-L447).

### Scoped Skill Catalog

Upstream scans multiple providers and package skills, deduplicates real paths and identical content, namespaces differing same-name skills, and filters visibility; its full descriptions consume prompt space while bodies load lazily or via explicit command. Child autoload can expose a hidden skill outside its displayed allowlist. Adapt the shared catalog and lazy reads, but reject implicit privilege elevation and unbounded metadata. [Resolution](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/extensibility/skills.ts#L448-L692), [description cost](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/extensibility/skill-descriptions.ts#L554-L561), [child behavior](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/task/executor.ts#L5521-L5557).

> **Progress note:** `SKC`/`SKL` are Approved and the shared catalog, built-in config skill, scoped VFS forwarding, activation, and chatbot/daemon registration exist (progress sync above), but full C53–C55 trust prerequisites, C06, S07, and tracker acceptance remain missing. S01–S07 stay unchecked.

- [ ] S01 (after: C53) Obtain owner approval for skill catalog, extension declarations, config-defined declarations and VFS integration; done: boundary and scope recorded, otherwise all dependent integration remains blocked.
- [ ] S02 (after: S01) Feed extension and validated owner-config declarations into one scoped catalog with stable source identity and version; done: same identity/version deduplicates, changed version invalidates, and ambiguous names produce deterministic qualified identities or explicit rejection.
- [ ] S03 (after: S02, C54–C55) Enforce source trust, grant/revoke and scope before discovery or activation; done: untrusted, revoked or cross-scope entries expose no content and cannot override trusted identities.
- [ ] S04 (after: S03, C59) Publish bounded deterministic metadata with omission diagnostics and accounting via C06; done: descriptions cannot silently exceed budget, bodies are not eagerly loaded, and unknown cost stays unknown.
- [ ] S05 (after: S03) Serve exact read-only `skill://` resources through existing VFS authorization and canonical containment; done: traversal, symlink escape, missing or replaced source fail closed, with no write or script execution.
- [ ] S06 (after: S04, S05) Add explicit scoped activation with provenance and effective tool permissions unchanged; done: hidden or merely discovered skills never activate or elevate permission and revoked activation cannot inject content.
- [ ] S07 (after: S06) Intersect child skill access with parent, role and requested scope; done: empty intersection grants nothing, sibling/private skills remain inaccessible, and autoload cannot widen the ceiling.

### Optional MCP Extension and Deferred Schemas

Upstream separates session configuration/tool views from a host owning connections, leases and catalog cache: known catalogs can appear stale before revalidation, unknown servers require a probe; large servers use namespaces and schemas/instructions still cost context. Adapt scoped lazy discovery, not unrestricted namespace dispatch or copied thresholds. [Host lifecycle](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/docs/mcp-runtime-lifecycle.md#host-side), [catalog and startup](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/docs/mcp-runtime-lifecycle.md#session-side), [namespace behavior](https://github.com/can1357/oh-my-pi/blob/33ee0cb3c94fe5e0ed623d199b7e2e6ec551b90a/packages/coding-agent/src/mcp/namespaces.ts#L14-L151).

> **Progress note:** MCP remains proposal only; approval gates and implementation are unmet for M01–M08, which stay unchecked.

- [ ] M01 (after: none) Obtain explicit owner approval for optional MCP extension, config ownership, protocol/registry changes and transport/auth boundaries; done: approved scope recorded or dependent work remains blocked.
- [ ] M02 (after: M01) Define validated owner configuration, stable server identities, secret handling and scoped capability grants; done: duplicate or invalid identities fail atomically, secrets are not displayed, and disabled servers do not connect.
- [ ] M03 (after: M02) Implement lifecycle-managed stdio and remote transports with authentication and capability negotiation; done: startup failure isolates the server, shutdown releases owned processes/connections, and cancellation never silently replays an unknown remote outcome.
- [ ] M04 (after: M02) Propose and approve an atomic owner-scoped registry snapshot replacing that owner's definitions by generation, since current registry cannot unregister or replace; done: collisions or stale generation reject the whole update without affecting other owners or in-flight handles.
- [ ] M05 (after: M03, M04) Synchronize per-server scoped catalog snapshots on discovery, change, disconnect and reconnect; done: stale updates cannot resurrect removed tools, unavailable catalogs are labeled, and reconnect cannot cross server identity or scope.
- [ ] M06 (after: M05) Adapt each remote tool as a named `Tool` executed through `ToolExecutor`, with execution-time agent allowlist, scope, current generation and policy checks; done: revoked or stale resolved handles cannot dispatch, child ceilings hold, and no generic unrestricted dispatcher bypasses enforcement.
- [ ] M07 (after: M05, C06) Add scoped search and lazy schema publication under a measured metadata/schema budget; done: stable ordering and cache impact are visible, missing or stale schema cannot execute, and unauthorized tools are neither advertised nor callable.
- [ ] M08 (after: M03, M05) Add separately authorized resources and prompts with lazy scoped reads, argument validation and provenance; done: denied or revoked access fails, binary results use scoped artifacts where approved, and prompt content does not grant tool permissions.
