# Contracts Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `CCT`

## Purpose

Defines the grouping, naming, and child-entry rules for shared contract crates under `rcode/contracts/`. This container is not itself a crate and does not own a shared API. The root `rcode/contracts.spec.md` remains the Tier 1 cross-cutting contract specification.

## Structure & Naming Conventions

```text
contracts/
├── spec.md                         # This Tier 2 container specification
├── provider_auth/                  # Package: rcode-provider-auth-contract
├── workspace_trust/                  # Package: rcode-workspace-trust-contract (`WTC-API-01..02`)
├── skills/                         # Package: rcode-skills-contract (`SKC-API-01..05`)
├── system_prompt/                  # Package: rcode-system-prompt-contract (`SPM-API-01..04`)
├── vault/                          # Package: rcode-vault-contract
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── protocol/                       # Package: rcode-protocol
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   ├── src/lib.rs
│   └── tests/                      # Optional crate-local integration tests
├── config/                         # Package: rcode-config-contract
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   ├── src/lib.rs
│   └── tests/                      # Optional crate-local integration tests
└── command/                        # Package: rcode-command-contract
    ├── Cargo.toml
    ├── spec.md
    ├── tasks.md
    ├── src/lib.rs
    └── tests/                      # Optional crate-local integration tests
```

- **`CCT-INV-01` (Distinct Contract Roles)**: `protocol/` is the frozen shared base contract crate, retaining package name `rcode-protocol`. The authorized relocation from `rcode/protocol/` to `rcode/contracts/protocol/` preserves its existing public contract and permitted dependencies unchanged; that preservation promise applies to the relocation only. The relocation itself does not authorize API or dependency changes, compatibility shims, or arbitrary feature growth in the base role. Independent public amendments require their own approval and MUST follow Tier 1 and component-spec governance (including `CTR-EVT-03` and `PROTO-API-12`); they are not authorized by the relocation. `config/` and `command/` are separate, owner-specific contract crates; they are not replacements for, interchangeable with, or presumed to share the API or dependency policy of `protocol/`. Their package names are `rcode-config-contract` and `rcode-command-contract`, respectively.

This explicitly approved amendment adds shared context capability contracts in `PROTO-API-14` and the shared `DataStore` service contract in `PROTO-API-15` to the foundational Protocol. It does not authorize implementation, storage policy, directory configuration, codec dependencies, or runtime discovery inside Protocol; those belong to the implementing extensions (`rcode-context-management`, `rcode-data-store`).

- Directory names use `snake_case`; Cargo package names use the established `rcode-<kebab-case-name>` form, subject to the explicit package mappings above and `CTR-INV-06`. Any additional feature contract crate and its package name require an owning component specification and follow `CTR-API-04`; this rule does not make every crate in this container a generic `*-contract` crate.

## Child Entry Requirements

- **`CCT-INV-02` (Crate-Root Entries)**: Each child crate MUST have `Cargo.toml`, `spec.md`, `tasks.md`, and `src/lib.rs` at its direct crate root. The component spec MUST identify that crate's responsibilities, public contract, and component-specific boundaries. Internal directories such as `src/` MUST NOT contain a `spec.md`.
- **`CCT-INV-03` (Pure, Explicitly Composed Contracts)**: A child in this container MUST define contract surfaces only: it MUST perform no I/O and MUST NOT provide a runtime feature implementation, implement `rcode_core::Extension`, or participate in runtime extension discovery. Pure contract functions may be called by a consumer where the owning component specification permits. Workspace inclusion follows `CTR-INV-05`: Cargo includes a child package when an actual in-workspace consumer adds a path dependency; a directory or spec alone does not create a package or workspace member, and the root manifest uses no `contracts/*` member glob or contract-specific exclusion. Once included, these crates are linked through explicit Cargo dependencies, not discovered or registered by `rcode-build`; they MUST NOT declare the extension-discovery `[package.metadata.rcode]` marker. This boundary does not impose a common API or a common dependency list: `rcode/contracts/{protocol,config,command}/spec.md` owns each child's public surface and allowed dependencies.
- **`CCT-INV-04` (Local Contract Tests)**: Each child crate MUST test its own published behavior in isolation. Tests may use unit tests in `src/` and/or crate-root integration tests in `tests/`; they MUST follow `CTR-INV-07` and MUST NOT require booting sibling implementation extensions. Each component specification owns its behavioral acceptance criteria and any required test cases.

## Exclusions (`MUST NOT`)

- **`CCT-EXC-01`**: This container specification MUST NOT duplicate public API definitions or dependency lists owned by the Tier 1 specifications or child component specifications. It delegates cross-cutting contract rules to `rcode/contracts.spec.md` (`CTR-API-04`, `CTR-INV-05`, `CTR-INV-06`, `CTR-INV-15`), dependency direction to `rcode/architecture.spec.md` (`ARCH-INV-02`), and crate-specific APIs, dependency boundaries, and frozen protocol obligations to the respective component owners (`PROTO-API-01/04/05/08/09`, `PROTO-EXC-01..06`, `CQC-API-*`, `CMD-API-*`, `SKC-API-*`, `SPM-API-*`, and `WTC-API-*`).
- **`CCT-EXC-02`**: No child may use this container placement as authority to alter the shared contract boundaries, dependency rules, discovery model, or workspace policy set by `rcode/core.spec.md`, `rcode/architecture.spec.md`, or `rcode/contracts.spec.md`.

## Specification Precedence

- `rcode/core.spec.md` is Tier 0 and has absolute precedence (`DIR-INV-05`).
- `rcode/architecture.spec.md` and `rcode/contracts.spec.md` remain Tier 1. In particular, `rcode/contracts.spec.md` is distinct from this file: it continues to own cross-cutting contracts and policies under `CTR-API-04`, `CTR-INV-05`, and `CTR-INV-06`; this Tier 2 file does not replace or supersede it.
- `rcode/contracts/spec.md` governs only container layout and child-entry rules. The Tier 3 specifications in `protocol/`, `config/`, `command/`, `provider_auth/`, `skills/`, `system_prompt/`, `vault/`, and `workspace_trust/` own their respective component contracts and details. `workspace_trust/` (`WTC-API-01..02`) is a pure `CCT-INV-03` feature contract governed by `CTR-API-04` and `CTR-INV-15`.
- All specs MUST align with higher-level direction. Any conflict MUST follow repository-root `AGENTS.md` §2: the core direction prevails, and any other spec-to-spec conflict MUST be reported and resolved rather than silently choosing a conflicting rule.
