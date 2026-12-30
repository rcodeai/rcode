# `rcode-system-prompt-contract` Implementation Checklist

> Prerequisite: `rcode/contracts/system_prompt/spec.md` must transition from `Draft` to `Approved` before any implementation work begins.

- [ ] Create `rcode/contracts/system_prompt/Cargo.toml` (`rcode-system-prompt-contract`, deps: `rcode-core`, `rcode-protocol` only; no `[package.metadata.rcode]`).
- [ ] Implement `SPM-API-01`: `PromptSectionKind`, `PromptPlacement`, `PromptSection`, `PromptBudget`, `PromptOmissionReason`, `PromptOmission`, `ComposedPrompt`, `PromptContext<'a>`, and validation/rendering helpers.
- [ ] Implement `SPM-API-02`: `SystemPromptProvider` trait and root `SystemPromptRegistry` (`new`, `register`, `provider_ids`, `collect`, `compose`).
- [ ] Implement `SPM-API-03`: `hooks::BEFORE_ITERATION` (`system_prompt.before_iteration`, `FailFast`) and `BeforeIterationPromptPayload`.
- [ ] Add isolated unit tests covering `SPM-ACC-01` through `SPM-ACC-06`.
- [ ] Verify warning-free compilation (`CTR-INV-10`) under mandatory Cargo artifact limits (`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, `CARGO_INCREMENTAL=0`).
