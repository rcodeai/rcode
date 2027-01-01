# Skills Contract Tasks (`rcode-skills-contract`)

Focused `skills_contract` evidence passed for registry replacement, idempotence and conflicts; scope policies, activation rechecks and revocation; and prompt budgets. Full `SKC-ACC-01..06` owner acceptance remains to be verified.

- [ ] Verify the existing `rcode/contracts/skills/Cargo.toml` and `src/lib.rs` against `SKC-EXC-01..03` and `SKC-ACC-06`.
- [ ] Verify the existing identifiers, source descriptors, metadata DTOs, and content types against `SKC-API-01` and `SKC-ACC-01`.
- [ ] Verify the existing canonical registry, generation fencing, provider, conflict detection, and character-budgeted projection against `SKC-API-02`, `SKC-ACC-02`, and `SKC-ACC-04`.
- [ ] Verify the existing `SkillTrustGate` and fail-closed default against `SKC-API-03` and `SKC-ACC-03`.
- [ ] Verify the existing scope policy, activation types and service boundary, and scoped keys against `SKC-API-04` and `SKC-ACC-05`. Once the `SKC-API-04` amendment is applied, also verify the non-enumerating `SkillUsage` hint never activates while metadata `skill://index` reads keep scope/trust checks; no checks for that amendment have been run yet.
- [ ] Verify the existing `skills.*` topics and activation hook against `SKC-API-05` and `SKC-ACC-05`.
- [ ] Run isolated unit tests verifying `SKC-ACC-01..06` under `CTR-INV-07` and `CTR-INV-10`.
