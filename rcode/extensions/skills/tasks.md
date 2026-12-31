# Skills Extension Tasks (`rcode-skills`)

> Owner contracts `rcode/contracts/skills/spec.md`, `rcode/contracts/system_prompt/spec.md`, and `rcode/extensions/skills/spec.md` are `Approved` (`AGENTS.md` §3).
>
> Factual implementation status: the items below are implemented in `Cargo.toml`, `src/`, and `tests/acceptance.rs`; their checkboxes remain open until matching acceptance evidence is verified.

## Implementation

- [ ] Implement `rcode/extensions/skills/Cargo.toml` (`[package.metadata.rcode] entry = "create_extension"`, approved deps only) and `src/lib.rs` (`SKL-API-01`, `SKL-INV-01`).
- [ ] Implement `[skills]` config structs including independently configurable `skills.enabled`, `CQC-API-01..02` declarations, `CTR-API-05` resolvers, validation diagnostics, and full recursive `InputSyntax` (`SKL-API-02`, `SKL-ACC-01..02`).
- [ ] Implement `"config"` `SkillSourceId` registration, generation-matched `SkillContentProvider`, admission/hint reconciliation, generation pinning, root `SkillActivationService`, and no direct disk reads (`SKL-API-03`, `SKC-API-04`, `SKL-ACC-03`, `SKL-ACC-05`, `SKL-ACC-07`).
- [ ] Implement read-only `skill://` `VirtualFileProvider` (`index`, `skills/<id>/meta.json`, `skills/<id>/SKILL.md`, `skills/<id>/files/<rel>`), `default_action`, internal `SKILLS_SCOPE_POLICY` enforcement, fixed two-line diagnostics, and `files/<rel>` forwarding under both `resources_dir`/`trusted_roots` containment (`SKL-API-04`, `SKL-ACC-04..07`).
- [ ] Implement `SkillUsage` `SystemPromptProvider` (`PromptSectionKind::SkillUsage`, `PromptPlacement::StaticPrefix`, bounded metadata, no eager bodies) (`SKL-API-05`, `SKL-ACC-08`).
- [ ] Implement `quiesce` reload seal in `DrainObservers` and clean shutdown (`SKL-API-06`, `SKL-ACC-08`).

## Verification

- [x] Focused verification passed: `master_enabled_switch_disables_and_restores_without_restart` verifies independent `skills.enabled` disable/re-enable without restart; `skills_contract` availability tests `config_availability_gates_callbacks_and_preserves_sources_across_reenable`, `load_resource_rechecks_availability_after_async_load`, and `disabled_catalog_enforces_effective_empty_envelope_budget` passed.
- [x] Focused evidence passed for existing approved sources: eight skills acceptance cases, `skills_contract` configuration, master switch, VFS containment and forwarded-resource cases, real chatbot `skills_usage_wire_is_bounded_deterministic_and_keeps_usage_unknown`, and three `skills_approval` disk broker cases for unchanged, replaced and removed sources. `trusted_session_skill_policy_is_inherited_by_nested_and_resumed_children` verifies unchanged trusted session permissions including hidden skills; explicit activations remain agent-local.
- [ ] Run isolated unit/integration tests covering full `SKL-ACC-01..08` evidence under `CTR-INV-07` and `CTR-INV-10`; remaining evidence includes CQC-ACC-18 `InputSyntax`/root-registration assertions, `\!` escaping, hint idempotence/sealing, Tool Runtime two-`within` canonical-handle forwarding/approval pinning, post-hook reauthorization, and `StopIngress`/`DrainProducers` behavior. Scoped workspace sources remain gated by C54–C55.
