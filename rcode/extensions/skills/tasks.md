# Skills Extension Tasks (`rcode-skills`)

> Blocked until `rcode/contracts/skills/spec.md`, `rcode/contracts/system_prompt/spec.md`, and `rcode/extensions/skills/spec.md` transition from `Draft` to `Approved` (`AGENTS.md` §3).

- [ ] Implement `rcode/extensions/skills/Cargo.toml` (`[package.metadata.rcode] entry = "create_extension"`, approved deps only) and `src/lib.rs` (`SKL-API-01`, `SKL-INV-01`).
- [ ] Implement `[skills]` config structs, `CQC-API-01..02` declarations, `CTR-API-05` resolvers, validation diagnostics, and full recursive `InputSyntax` (`SKL-API-02`, `SKL-ACC-01..02`).
- [ ] Implement `"config"` `SkillSourceId` registration, `SkillContentProvider`, hot-reload synchronization, generation pinning, and safe descriptor-relative file reads (`rustix` / `winapi-util`) (`SKL-API-03`, `SKL-ACC-03`, `SKL-ACC-05`).
- [ ] Implement read-only `skill://` `VirtualFileProvider` (`index`, `skills/<id>/meta.json`, `skills/<id>/SKILL.md`, `skills/<id>/files/<rel>`), `default_action`, internal `SKILLS_SCOPE_POLICY` enforcement, and fixed two-line diagnostics (`SKL-API-04`, `SKL-ACC-04..07`).
- [ ] Implement `SkillUsage` `SystemPromptProvider` (`PromptSectionKind::SkillUsage`, `PromptPlacement::StaticPrefix`, bounded metadata, no eager bodies) (`SKL-API-05`, `SKL-ACC-08`).
- [ ] Implement `quiesce` reload seal in `DrainObservers` and clean shutdown (`SKL-API-06`, `SKL-ACC-08`).
- [ ] Run isolated unit/integration tests verifying `SKL-ACC-01..08` under `CTR-INV-07` and `CTR-INV-10`.
