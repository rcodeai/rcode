# Skills Contract Tasks (`rcode-skills-contract`)

> Blocked until `rcode/contracts/skills/spec.md` transitions from `Draft` to `Approved` (`AGENTS.md` §3).

- [ ] Implement `rcode/contracts/skills/Cargo.toml` (`rcode-core`, `rcode-protocol`, `std` only; no `[package.metadata.rcode]`) and `src/lib.rs` (`SKC-EXC-01..03`, `SKC-ACC-06`).
- [ ] Implement identifiers, source descriptors, `SkillMetadata`, `SkillResourceKind`, `SkillOmissionDiagnostic`, `SkillCatalogSnapshot`, and `SkillContent` (`SKC-API-01`, `SKC-ACC-01`).
- [ ] Implement canonical root `SkillRegistry`, generation-fenced `SkillRegistration`, `SkillContentProvider` (`SkillFuture<'a, T>`), conflict detection (`AmbiguousId`), and deterministic byte-budgeted catalog projection (`SKC-API-02`, `SKC-ACC-02`, `SKC-ACC-04`).
- [ ] Implement `SkillTrustGate` trait and fail-closed default trust policy (`SKC-API-03`, `SKC-ACC-03`).
- [ ] Implement `SkillScopePolicy::narrow`, `SkillActivation`, `SkillActivations`, `keys::SKILLS_SCOPE_POLICY`, and `keys::SKILLS_ACTIVATIONS` (`SKC-API-04`, `SKC-ACC-05`).
- [ ] Implement `skills.*` event topics and `hooks::SKILLS_BEFORE_ACTIVATE` (`SKC-API-05`, `SKC-ACC-05`).
- [ ] Run isolated unit tests verifying `SKC-ACC-01..06` under `CTR-INV-07` and `CTR-INV-10`.
