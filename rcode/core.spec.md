# Project Core Direction Specification

- **Status**: `Approved`
- **Tier**: `Core Direction`
- **ID Prefix**: `DIR`

## Purpose

Define the immutable core direction (North Star) for this project:

> Build an **extensible agent** where adding features or hooks causes **zero mutual interference**, that compiles into **cross-platform static binaries**, and that allows **users to add custom code hooks and extensions without modifying any existing project source code**.

All lower-tier specifications (`architecture.spec.md`, `contracts.spec.md`, container specs, and component specs), task checklists, and implementations MUST align with this document and MUST NEVER violate any invariant or exclusion defined here.

## Core Direction Invariants

- **`DIR-INV-01` (Extensible Agent Architecture)**: The agent's capabilities (conversation flow, LLM providers, tool execution, user interfaces, automation, and future domains) MUST be structured as composable extensions around a minimal, domain-free runtime core rather than hardcoded into a monolithic binary.
- **`DIR-INV-02` (Zero Mutual Interference for Features & Hooks)**: Adding, removing, or modifying a feature, extension, or hook MUST NOT require editing, break, or interfere with unrelated features or hooks. Cross-feature interaction MUST occur exclusively through explicit, typed, isolated contracts with deterministic ordering and clear failure boundaries.
- **`DIR-INV-03` (Cross-Platform Static Compilation)**: The system MUST compile into a self-contained static native binary across Linux, macOS, and Windows without external runtime interpreters or separately installed native shared-library dependencies (such as system OpenSSL). Statically compiled code MAY use APIs provided by the target operating system, including their standard system frameworks and import libraries, and MAY communicate with optional platform services. This allowance does not permit dynamic library loading or runtime plugins (`DIR-EXC-03`). Where a mature, maintained library provides a suitable abstraction compatible with these constraints, implementations MUST use it instead of hand-writing platform API calls or FFI bindings.
- **`DIR-INV-04` (Zero-Modification User Extensibility)**: Users MUST be able to author and integrate custom code — both hooks and full extensions — without modifying any existing project source code (including `core/`, `contracts/protocol/`, official `extensions/`, or upstream core files). Integration MUST be achievable solely by adding user crates/modules and declaring composition dependencies or configuration.
- **`DIR-INV-05` (Governance Precedence)**: `rcode/core.spec.md` is the highest-authority project direction document. Every architectural choice, contract, extension design, and implementation MUST be validated against `DIR-INV-01..04`. Any conflict between a lower-tier spec or code change and `rcode/core.spec.md` MUST trigger the STOP Protocol in repository-root `AGENTS.md` and MUST NOT compromise this direction.
- **`DIR-INV-06` (Domain-Free, Owner-Declared Configuration Values)**: Shared configuration value typing and resolution MUST be a domain-free, synchronous, side-effect-free core capability with immutable caller-injected context and explicit owner-static opt-in. It MUST preserve raw configuration documents, restart comparators, and value-free error and notification behavior, and MUST NOT introduce automatic type detection, a loader schema registry, domain-specific behavior, or ambient I/O into the core.

`CTR-API-05` is the normative public API for this capability. Each owner statically binds a field label to one built-in or custom resolver, constructs and reuses an immutable `ConfigResolutionContext`, and owns the resulting typed value. During the existing startup and desired/effective `HOOK_CONFIG_VALIDATE` passes, the owner validator reads the raw candidate and calls that resolver; `rcode-core` only dispatches the existing hook and never discovers a resolver, invokes a registry, or normalizes a raw document. Resolver failures map through the existing value-free hook rejection and `CoreError` paths. Resolved values never enter `ConfigDocument`, snapshots, comparators, events, or pending-path state.

- **`DIR-INV-07` (User Trust and Visibility)**: Users MUST be fully trusted. The system MUST NOT hide anything from users except privacy-sensitive information that needs protection and deeply internal implementation details. This governs visibility; it does not turn untrusted content into instructions, authenticate a connection, or remove scope isolation.
- **`DIR-INV-08` (Avoid Unnecessary Restarts)**: All behavior, including configuration changes, data updates, and resource or account lifecycle changes, MUST take effect without restarting the application whenever safely possible. Apply changes live or at the earliest safe boundary. Requiring a restart is strictly prohibited when a safe in-process alternative exists. Any necessary exception MUST be narrowly scoped and justified in its owning contract by a concrete constraint, with the affected operation and activation boundary made clear to users. Implementation convenience alone is never sufficient.
- **`DIR-INV-09` (Optional Capabilities Can Be Disabled)**: Every capability not required for basic agent work MUST have a supported configuration choice that fully disables that capability independently of unrelated work. Optional features MAY default to enabled when appropriate. Document the control, default and effect boundary. Hiding an entry point alone is insufficient. Apply `DIR-INV-08`; disabling a capability MUST NOT erase retained data, abandon accepted work or weaken mandatory correctness, authorization or recovery guarantees.
- **`DIR-INV-10` (Justify Added Complexity)**: Introduce a new abstraction, configuration layer, cache, index, background task, separate store or comparable mechanism only to solve a concrete problem. Use the owning specification's existing decision record to explain the problem, why reusing or extending existing mechanisms is insufficient, and why the chosen design justifies its costs over simpler alternatives. Speculative future needs, theoretical extensibility and feature completeness alone are insufficient. Prefer the simplest design that satisfies the required behavior and guarantees.

## Non-Negotiable Exclusions (`MUST NOT`)

- **`DIR-EXC-01`**: MUST NOT require users to fork, patch, or edit existing core or official extension source files in order to register custom hooks, tools, providers, or extensions.
- **`DIR-EXC-02`**: MUST NOT allow a newly added feature or hook to silently mutate, depend on, or break the internal implementation details of unrelated features.
- **`DIR-EXC-03`**: MUST NOT rely on dynamic library loading (`dlopen` / `.so` / `.dylib` / `.dll`), external scripting runtimes, or native C TLS dependencies that compromise cross-platform static single-binary compilation.
- **`DIR-EXC-04`**: MUST NOT duplicate concrete crate APIs, dependency lists, or internal mechanics in `core.spec.md`; concrete architecture and contracts belong strictly in `architecture.spec.md`, `contracts.spec.md`, and component specs (SSOT).
- **`DIR-EXC-05`**: MUST NOT implement configuration value resolution with I/O, async execution, network or shell access, or dependencies on protocol/extension crates, and MUST NOT grow the core beyond its existing non-test LOC invariant.

## Relationship to Lower-Tier Specifications

- The workspace-root `rcode/core.spec.md` (Tier 0 — Core Direction) governs **what must always remain true** about the project's identity and extensibility model.
- `architecture.spec.md` and `contracts.spec.md` (Tier 1) translate this direction into concrete layers, execution models, and cross-cutting protocols.
- `core/spec.md` (Tier 3) specifies the `rcode-core` engine crate; it is distinct from the workspace-root `rcode/core.spec.md` direction contract. Specification governance rules are in repository-root `AGENTS.md`.
