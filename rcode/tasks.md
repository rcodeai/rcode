# Root Implementation Tasks

## Component Task Trackers

- [Core Engine (`rcode-core`)](core/tasks.md)
- [Build-Time Codegen (`rcode-build`)](build_support/tasks.md)
- [Shared Protocol (`rcode-protocol`)](contracts/protocol/tasks.md)
- [Shared Configuration Contract (`rcode-config-contract`)](contracts/config/tasks.md)
- [Shared Command Contract (`rcode-command-contract`)](contracts/command/tasks.md)
- [Vault Contract (`rcode-vault-contract`)](contracts/vault/tasks.md)
- [Checkpoint Support (`rcode-checkpoint-support`)](extensions/checkpoint_support/tasks.md)
- [Configuration Command (`rcode-config-command`)](extensions/config_command/tasks.md)
- [Agent Runtime (`rcode-agent-runtime`)](extensions/agent_runtime/tasks.md)
- [Session Store (`rcode-session-store`)](extensions/session_store/tasks.md)
- [LLM Providers (`rcode-llm-providers`)](extensions/llm_providers/tasks.md)
- [Tool Runtime (`rcode-tool-runtime`)](extensions/tool_runtime/tasks.md)
- [Config Loader (`rcode-config-loader`)](extensions/config_loader/tasks.md)
- [CLI / TUI Frontend (`rcode-frontend-cli`)](extensions/frontend_cli/tasks.md)
- [Daemon Frontend (`rcode-frontend-daemon`)](extensions/frontend_daemon/tasks.md)
- [Observability (`rcode-observability`)](extensions/observability/tasks.md)
- [Local Vault (`rcode-vault`)](extensions/vault/tasks.md)

## Workspace & Architecture

- [x] Workspace manifest `rcode/Cargo.toml` (workspace root; `[workspace]` members: `core`, `build_support`, `extensions/*`; contract packages join automatically through path dependencies from real in-workspace consumers, with no `contracts/*` glob, explicit contract-member list, contract-specific exclusion, or placeholder/spec-only packages; `exclude = ["presets", "user_extensions", "vendor"]`; shared `[workspace.dependencies]`, `resolver = "2"`; user extensions are standalone projects with independent lockfiles)
- [x] `rcode/rust-toolchain.toml` (`stable` channel) and workspace minimum `rust-version = "1.99"` (edition 2021; standalone presets and user extensions declare their own `rust-version`)
- [x] Workspace dependency audit (`cargo tree`, run from `rcode/`, confirms pure-Rust `rustls` TLS and zero `openssl-sys` / `native-tls`)
- [x] Workspace test hygiene verified against `CTR-INV-07` (`cargo test --workspace`, run from `rcode/`, passes in parallel offline with zero `std::env::set_var` races, zero hardcoded test ports, and isolated temp dirs)
- [x] Shared checkpoint component (`extensions/checkpoint_support/` → `rcode-checkpoint-support` workspace member; the file-backed `CheckpointBackend` is registered exactly once per composition; chatbot and daemon discover `rcode-checkpoint-support`, while minimal excludes it and explicitly registers `CheckpointSupport`; only the `presets/*` → `extensions/checkpoint_support/` → `core/` dependency edge) (`ARCH-INV-02`, `CSP-API-01`)

## Presets (`presets/spec.md`)

- [x] Chatbot preset scaffolding (`presets/chatbot/`, `presets/chatbot/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring); discovers `rcode-config-command` and `rcode-checkpoint-support` and seeds the chatbot checkpoint namespace on the built root scope
- [x] Daemon preset scaffolding (`presets/daemon/`, `presets/daemon/spec.md`, `build.rs` calling `rcode_build::generate_registry()`, cooperative `SIGINT`/`SIGTERM` wiring); discovers `rcode-config-command` and `rcode-checkpoint-support` and seeds the daemon checkpoint namespace on the built root scope
- [x] Minimal template scaffolding (`presets/minimal/`, `presets/minimal/spec.md`, `build.rs` excluding `rcode-checkpoint-support` through `generate_registry_with`); explicitly registers the checkpoint support with the minimal namespace
- [x] Single-binary static release verification (`cargo build --release` per preset, zero OpenSSL/native-tls)

## User Extensions (`user_extensions/spec.md`)

- [x] `user_extensions/` directory structure & zero-modification onboarding verified
- [x] Reference starter template for a custom user extension (with `[package.metadata.rcode]`, custom tool/hook, optional `*-contract` crate example, and hot-reloadable config namespace)
- [x] User authoring guide referencing `core.spec.md` (`DIR-INV-04`), `contracts.spec.md` (`CTR-API-04`), and `user_extensions/spec.md`

## Proposed Roadmap

> Proposal only; unchecked items are not authorized, approved, or committed. Existing `[x]` items above describe implemented capabilities; the unchecked items below describe proposed additions and do not alter current contracts or scope.

### P0

- [ ] Input token accounting with output token reservation — detailed checklist: C01–C23
- [ ] Request projection — detailed checklist: C24–C29
- [ ] Context compaction (pruning, deduplication, masking, incremental summaries) — detailed checklist: C30–C40 and C68–C104
- [ ] Large tool-result offload and recall — detailed checklist: C41–C52
- [ ] Scoped project instructions — detailed checklist: C53–C60

### P1

- [ ] Persistent task state (goals, constraints, decisions, artifacts, and todo list)
- [ ] Planning with dependencies and replanning
- [ ] Acceptance and evidence verification with a review/repair loop
- [ ] Skill discovery, lazy resource loading, and skill permissions
- [ ] Indexed context retrieval — detailed checklist: C61–C67

### P2

- [ ] MCP client lifecycle, transports, auth, capabilities, tools, resources, prompts, and dynamic registry synchronization
- [ ] Tool search and deferred tool schemas
- [ ] Long-term memory governance — detailed checklist: C105–C122
- [ ] Subagent routing, handoff, DAG execution, ownership, conflict handling, result collection, deadlock handling, and budgets

### P3

- [ ] Durable background scheduler
- [ ] Safe autonomous recovery
- [ ] Unattended authorization and process isolation
- [ ] Cumulative time, token, and cost tracking with model routing

## Context Management Roadmap (Incremental Proposal)

> Proposal only: every item is unchecked, not authorized, approved, or committed. `Cxx` labels are local to this checklist and commit to no component, package, or API names. Each task is a small independently landable increment with a concrete done signal; missing owner approval and infrastructure are separate tasks. Simple manual wins do not wait on optional memory, indexing, semantic retrieval, or advanced strategies. All work preserves `AGT-API-04`, `AGT-API-07`, `STR-API-01`, `PROTO-API-05`, and `PROTO-API-06`; canonical stored messages are never rewritten by compaction.

### Foundation and Accounting

- [ ] C01 (after: none) Add the smallest reproducible single-text-request fixture under `extensions/agent_runtime/src/turn.rs` from lease acquisition through provider dispatch; done: focused fixture deterministically performs one dispatch and leaves canonical history unchanged.
- [ ] C02 (after: C01) Record baseline provider-facing request and reported usage from the fixture; done: snapshot proves request unchanged and unknown usage remains unknown.
- [ ] C03 (after: C02) Distinguish absent usage from measured zero in fixture observations; done: fixture passes only when absence and zero differ and fails on conflation.
- [ ] C04 (after: C03) Add copy-only request observation after lease acquisition and before dispatch (`AGT-API-04`, `AGT-API-07`); done: fixture observes exact request with no store write or extra dispatch.
- [ ] C05 (after: C04) Compare observed and baseline requests around the observation point; done: enabling observation produces zero diff and zero extra provider calls.
- [ ] C06 (after: C05) Collect candidate request inputs separately for messages, tool definitions, text, and media (`PROTO-API-05`); done: fixture reports each component independently with unknown distinct from zero.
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

- [ ] C24 (after: C05, C22) Add identity request projection between lease load and dispatch; done: fixture request and canonical store are byte-identical with projection enabled.
- [ ] C25 (after: C24) Define safe settled units at whole turns/messages and complete tool-call/result pairs (`AGT-API-04`); done: units splitting a tool pair are rejected.
- [ ] C26 (after: C25) Preserve active provider-native continuation prefix untouched during projection (`PROTO-API-05`); done: fixture sees zero edits inside pinned prefix and incompatible route fails closed.
- [ ] C27 (after: C26) Keep projection copy-only and canonical session history immutable (`STR-API-01`, `AGT-API-07`); done: stored messages and metadata compare exactly before and after turn.
- [ ] C28 (after: C27) Add deterministic projection decision trace for included, omitted, and replaced units; done: trace reports unit refs, reasons, and token deltas without private payloads.
- [ ] C29 (after: C28) Validate projected role order and tool pairing before dispatch; done: malformed or incomplete projection fails closed with zero dispatch.

### Reversible Compaction Primitives

- [ ] C30 (after: C27) Add explicit manual reversible pruning of oldest settled units; done: request shrinks, tool pairs stay valid, and undo reproduces identical request.
- [ ] C31 (after: C30) Add deduplication of identical settled tool results with canonical reference; done: only exact duplicates collapse and source remains resolvable.
- [ ] C32 (after: C31) Add superseded-read pruning keyed by target, scope, and write ordering; done: earlier read is removed only when later read fully supersedes it.
- [ ] C33 (after: C32) Add useless-result pruning for empty, no-op, and error-equal results with criterion log; done: unknown outcomes and unique evidence are never pruned and each removal is traceable.
- [ ] C34 (after: C33) Add reversible removal of old reasoning or display-only text; done: visible answer, tool calls/results, and required native continuation remain intact.
- [ ] C35 (after: C34) Add reversible image/media compaction with omission or derived marker and original ref; done: inline payload is bounded without pretending original was absent.
- [ ] C36 (after: C35) Add reversible pruning of cached or replay-only payloads while retaining canonical messages; done: replay and tool semantics stay valid and canonical store unchanged.
- [ ] C37 (after: C36) Add derived replacement unit keyed to exact source ranges and strategy/config generation; done: replacement is rebuildable and reversible.
- [ ] C38 (after: C37) Add materialize and restore for pruned and derived units; done: restore succeeds only on matching source generation and fails closed on drift.
- [ ] C39 (after: C38) Verify removing all derived state reproduces baseline request; done: fixture with derived state deleted equals original no-op request.
- [ ] C40 (after: C39) Add manual single-strategy invocation gate with explicit selection only; done: exactly one requested strategy runs and no automatic trigger occurs.

### Scoped Artifacts and Derived State

- [ ] C41 (after: C28) Obtain explicit owner approval for tool-runtime integration of oversized result capture, offload refs, and recall; done: integration boundary recorded without API commitment, or item remains blocked.
- [ ] C42 (after: C41) Capture oversized settled tool results as scoped artifacts before truncation; done: full result is preserved and a bounded reference excerpt enters the request.
- [ ] C43 (after: C42) Add stable artifact ref and byte/line range addressing; done: exact range resolves and out-of-range requests are rejected explicitly.
- [ ] C44 (after: C43) Add bounded recall action injecting an artifact range with provenance; done: recall returns the exact requested range within budget.
- [ ] C45 (after: C44) Handle missing, expired, or corrupt artifacts explicitly; done: recall reports missing state and never injects a placeholder as observed result.
- [ ] C46 (after: C45) Enforce artifact scope isolation across root, child, and task; done: children see only contracted shared artifacts and cannot read sibling or private data.
- [ ] C47 (after: C46) Obtain explicit owner approval for session-store integration of rebuildable derived state and checkpoints under the turn lease (`STR-API-01`, `PROTO-API-06`); done: approval recorded, or persistence tasks remain blocked.
- [ ] C48 (after: C47) Add derived-state checkpoint using the existing turn session lease without rewriting canonical messages (`AGT-API-07`); done: restart reproduces identical projected request.
- [ ] C49 (after: C48) Add atomic checkpoint commit and partial-write cleanup; done: interrupted writes never serve partial derived state and canonical history stays untouched.
- [ ] C50 (after: C49) Add staleness check against source history and config/strategy generation; done: stale state is ignored or rebuilt with diagnostic and never silently reused.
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

- [ ] C68 (after: C40, C19) Add configurable strategy order and fallback after manual gate; done: first applicable strategy wins and fallback only follows explicit no-op or error with reason.
- [ ] C69 (after: C68) Add threshold trigger from measured input tokens against catalog usable window and margin; done: crosses trigger once per threshold and records measurement source.
- [ ] C70 (after: C69) Add provider overflow trigger on recognized context-length failure; done: compacts and retries once without replaying side effects or exceeding fallback bound.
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
- [ ] C82 (after: C81, C40) Add spotlight strategy compacting lowest-relevance settled units by full-text ranking; done: ranking is reproducible, chosen and retained units traced, and request shrinks with pairs valid.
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
- [ ] C93 (after: C91, C92) Add smolscan strategy selecting compaction candidates through light model over turn index; done: candidate set records model identity and token cost and main input measurement shrinks.
- [ ] C94 (after: C93) Add verbatim verification of retained content and evidence against source before applying smolscan result; done: any mismatch or unknown rejects result and leaves request unchanged.
- [ ] C95 (after: C15) Obtain explicit owner approval for any new bitmap-rendering dependency and image-pricing integration; done: approved choice recorded, or snapcompact remains blocked.
- [ ] C96 (after: C95) Confirm missing infrastructure for snapcompact: deterministic bitmap renderer from settled text with source-range manifest; done: render digest is stable and readable output verified, or blocked.
- [ ] C97 (after: C96) Confirm missing infrastructure for snapcompact: page index mapping page number to source range; done: exact page lookup and rebuild from manifest.
- [ ] C98 (after: C96) Confirm missing infrastructure for snapcompact: image token pricing from model catalog with unknown-safe fallback; done: page cost measured or marked unknown under conservative budget.
- [ ] C99 (after: C97, C98) Add snapcompact strategy replacing settled text with rendered page refs only for image-capable models; done: capability checked, pricing bounded, and fallback keeps text intact.
- [ ] C100 (after: C99) Verify snapcompact pages and page index against source before commit; done: missing, corrupt, or mismatched page rejects compaction and preserves original.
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

- [ ] C123 (after: C77, C104, C122) Verify end-to-end no-op parity and feature isolation with optional features disabled and one strategy enabled at a time; done: baseline request, usage, canonical store, hooks, and public events remain unchanged except selected capability.
- [ ] C124 (after: C123) Collect focused conformance evidence for `AGT-API-04`, `AGT-API-07`, `STR-API-01`, `PROTO-API-05`, and `PROTO-API-06`; done: each constraint has a focused assertion and unresolved owner-approval or infrastructure tasks are listed explicitly.
