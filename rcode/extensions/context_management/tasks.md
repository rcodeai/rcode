# Context management implementation

- [x] Align the Protocol bridge, opaque agent blob and runtime contracts (`CTX-API-01`, `PROTO-API-06`, `PROTO-API-14`).
- [ ] Phase 2: register the real `ContextManager` and bounded image normalization at the single runtime submitted-image ingress and read-tool result boundary without double normalization, official preset composition, and text-only/image-bearing absent-service behavior; no image-rendering compaction (`CTX-API-01`, `CTX-API-06`, `CTX-ACC-05`, `CTX-EXC-03`).
- [x] Before Phase 3: implement lease-bound opaque blob persistence and observation write/read in official and fallback stores, with active/idle demand-driven status (`CTX-API-02`, `CTX-API-03`, `CTX-ACC-02`).
- [x] Implement shared command/VFS registrations with scoped access, independent versioned notes, bounded history references, turn-bound VFS and the runtime/store quiescence contract (`CTX-API-01..02`, `CTX-ACC-01`).
- [x] Phase 4: implement private per-replacement source mappings, atomic fork/rebind and reversible projection at the post-hook physical-dispatch boundary; reject stale layers after prefix changes (`CTX-API-03`, `CTX-ACC-03`).
- [x] Implement owner configuration and pluggable native-to-incremental-summary chain, explicit physical or preset routing and safe measured triggers (`CTX-API-04`, `CTX-ACC-02..03`).
- [x] Implement restore, prune, relevance, handoff and same-session rollover with atomic stale/cancellation handling (`CTX-API-05`, `CTX-ACC-04`).
- [x] Implement and verify typed bounded overflow recovery before ordinary retry/failover without replaying side effects (`CTX-API-04`, `CTX-ACC-04`).
- [ ] Verify focused composition, scope, fork, restart, frame-limit, failure, one-shot logical-call overflow recovery budget, pre-admission cancellation vs post-admission settlement (controlled context save; `/compact` command feedback ownership separately) and publication cases (`CTX-ACC-01..05`, `CTX-ACC-02..04`, `PBOT-API-01`, `PDMN-API-01`, `PROTO-API-14`, `PROTO-API-12`, `CTX-API-05`).
- [x] Support optional positive `[context_management].threshold_tokens` (including `CountResolver` base-1000 decimal strings) taking precedence over ratio threshold for `usage_threshold` (`CTX-API-04`, `CTX-ACC-02`, `CTR-API-05`).
- [x] Verified subset: `context_jsonl_wire` real adapter exercising JSONL reopen, fork and stale-lease behavior, and controlled-save cancellation and overflow outcomes (`CTX-API-03..04`, `CTX-ACC-03..04`, `PROTO-API-06`, `PROTO-API-14`).
