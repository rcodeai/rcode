# Context management implementation

- [x] Align the Protocol bridge, opaque agent blob and runtime contracts (`CTX-API-01`, `PROTO-API-06`, `PROTO-API-14`).
- [ ] Phase 2: register the real `ContextManager` and image normalization, submitted-image ingress and read-tool execution boundaries without double normalization, and official preset composition (`CTX-API-01`, `CTX-API-06`, `CTX-ACC-05`).
- [x] Before Phase 3: implement lease-bound opaque blob persistence and observation write/read in official and fallback stores, with active/idle demand-driven status (`CTX-API-02`, `CTX-API-03`, `CTX-ACC-02`).
- [x] Implement shared command/VFS registrations with scoped access, independent versioned notes, bounded history references, turn-bound VFS and the runtime/store quiescence contract (`CTX-API-01..02`, `CTX-ACC-01`).
- [x] Phase 4: implement private per-replacement source mappings, atomic fork/rebind and reversible projection at the post-hook physical-dispatch boundary; reject stale layers after prefix changes (`CTX-API-03`, `CTX-ACC-03`).
- [x] Implement owner configuration and pluggable native-to-incremental-summary chain, explicit physical or preset routing and safe measured triggers (`CTX-API-04`, `CTX-ACC-02..03`).
- [x] Implement restore, prune, relevance, handoff and same-session rollover with atomic stale/cancellation handling (`CTX-API-05`, `CTX-ACC-04`).
- [x] Implement and verify typed bounded overflow recovery before ordinary retry/failover without replaying side effects (`CTX-API-04`, `CTX-ACC-04`).
- [ ] Verify focused composition, scope, fork, restart, frame-limit and failure cases (`CTX-ACC-01..05`, `PBOT-API-01`, `PDMN-API-01`).
- [x] Support optional positive `[context_management].threshold_tokens` (including `CountResolver` base-1000 decimal strings) taking precedence over ratio threshold for `usage_threshold` (`CTX-API-04`, `CTX-ACC-02`, `CTR-API-05`).
