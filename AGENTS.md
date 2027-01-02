# Agent Development Guidelines (AGENTS.md)

## 1. Overview & Separation of Concerns

This project follows **spec-driven development**:

- **Workspace-root `rcode/core.spec.md` is the binding project core direction (North Star)**: All lower-tier specs, architectural decisions, contracts, and implementations MUST align with `rcode/core.spec.md` and MUST NEVER violate its invariants (`DIR-INV-*`) or exclusions (`DIR-EXC-*`).
- **`*.spec.md` / `spec.md` are strictly read-only design contracts** owned by the user. Agents MUST NEVER auto-modify, create, or delete any spec file without explicit user instruction.
- **`tasks.md` tracks living execution progress** (`- [ ]` / `- [x]`), completely separated from spec files. Agents MAY update checkboxes in `tasks.md` after completing and verifying the corresponding work.
- **Project-agnostic governance**: `AGENTS.md` defines only the specification governance rules. Project-specific architecture, components, domain rules, and contracts live solely in the project's spec files.

---

## 2. Spec Hierarchy, Granularity & Single Source of Truth (SSOT)

### Directory Tiers & Five Spec Roles

Specs exist across four authority levels (Tier 0–Tier 3) and three directory tiers. Internal subdirectories (such as `src/`, `tests/`, or private helper modules) MUST NOT have `spec.md`.

```text
<repo-root>/
├── AGENTS.md                    # Repository-level specification governance
├── README.md
├── .gitignore
└── rcode/                        # Rust workspace & specification root
    ├── Cargo.toml                # Rust workspace manifest
    ├── rust-toolchain.toml
    ├── core.spec.md              # Tier 0: Project core direction (immutable North Star)
    ├── architecture.spec.md     # Tier 1: Global architecture
    ├── contracts.spec.md        # Tier 1: Cross-cutting contracts
    ├── tasks.md                 # Workspace-root implementation checklist (optional)
    ├── <container>/
    │   ├── spec.md              # Tier 2: Container rules
    │   └── <component>/
    │       ├── spec.md          # Tier 3: Component contract
    │       ├── tasks.md         # Component implementation checklist
    │       └── src/             # No spec.md inside internal dirs
    └── <standalone-component>/
        ├── spec.md              # Tier 3: Component contract
        ├── tasks.md
        └── src/
```
All Rust code, Cargo manifests, task checklists, and `*.spec.md` files live under `rcode/`; `AGENTS.md`, `README.md`, and `.gitignore` remain at the repository root.

1. **Workspace-root `rcode/core.spec.md` (Tier 0)** — Project core direction (North Star): immutable goals, invariants (`DIR-INV-*`), and non-negotiable exclusions (`DIR-EXC-*`) that no lower-tier spec or implementation may violate.
2. **Workspace-root `rcode/architecture.spec.md` (Tier 1)** — Global architecture: layers, boundaries, dependency direction, and composition/extension model.
3. **Workspace-root `rcode/contracts.spec.md` (Tier 1)** — Cross-cutting contracts shared across components: error model, shared state/context keys, event & hook naming/payload conventions, execution model (sync/async, lifecycle, ordering), and workspace dependency/versioning policy.
4. **Container `rcode/<container>/spec.md` (Tier 2)** — Grouping directory rules: directory/naming conventions, entry requirements for child components, and container-level exclusions.
5. **Component `rcode/<component>/spec.md` (Tier 3)** — Component-level contract at the crate/module/package root (e.g., `rcode/<container>/<component>/spec.md` or `rcode/<component>/spec.md`).
Companion `tasks.md` files (at the workspace root (`rcode/`) and/or component root) hold implementation checklists.

### Single Source of Truth (SSOT) Rules

- Every contract has **exactly one owner** (architecture vs. cross-cutting contracts vs. owning component).
- Higher-level specs MUST NOT duplicate concrete API signatures or dependency lists owned by lower-level specs; reference them by file path and Stable ID instead.
- Component specs MUST NOT invent unregistered shared keys, events, hook conventions, or error models; cross-cutting additions MUST land in `rcode/contracts.spec.md` first.
- Main-project specs (all specs outside `rcode/user_extensions/`) MUST NOT mention any specific user extension, even as an example, by name, alias, path, configuration key, or Stable ID. Never prescribe its behavior, capabilities, or acceptance criteria. Those belong exclusively to its own spec. Generic extension contracts and the directory and template rules required for build discovery remain in scope.

### Conflict Resolution

- **Any Spec / Proposal vs. `rcode/core.spec.md` conflict** → `rcode/core.spec.md` takes absolute precedence; STOP immediately, report the conflicting file, Stable IDs, and `DIR-*` rule, and NEVER propose or implement changes that violate `rcode/core.spec.md`.
- **Spec vs. Spec conflict** → STOP immediately, report both files and exact Stable IDs/sections, propose options, and wait for user decision. Never silently choose a winner.
- **Spec vs. Code conflict** → Follow the Change Classification & STOP Protocol (Section 7).

---

## 3. Spec Lifecycle & Definition of Ready (Hard Gate)

### Required Metadata Block

Every spec MUST begin with a concise metadata block:

```markdown
- **Status**: `Draft` | `Approved` | `Implemented` | `Deprecated`
- **Tier**: `Core Direction` | `Architecture` | `Contracts` | `Container` | `Component`
- **ID Prefix**: `<PREFIX>`  <!-- Short uppercase token, e.g. ARCH, CTR, COMP -->
```

### Implementation Gate

- Agents MUST ONLY implement against **`Approved`** (or **`Implemented`** for maintenance) specs.
- Agents MUST NEVER implement `Draft` or `Deprecated` specs without explicit user approval.

### Definition of Ready (`Draft` → `Approved`)

Before a spec transitions from `Draft` to `Approved`, all of the following MUST hold:

- [ ] Clear single purpose and explicit `MUST NOT` exclusions.
- [ ] Every referenced type, error, shared key, event, or hook is defined in this spec or in `rcode/contracts.spec.md`.
- [ ] Every claimed mechanism (discovery, registration, build integration, runtime bridge, etc.) has a technically feasible implementation path compatible with the target language and toolchain.
- [ ] Cross-checked against `rcode/core.spec.md`, `rcode/architecture.spec.md`, `rcode/contracts.spec.md`, and sibling specs with zero contradictions or violations of core direction.
- [ ] Dependencies, configuration sources, and ownership are explicit.
- [ ] Concrete, verifiable `Acceptance / Verification` criteria exist (required for Component specs).

---

## 4. Tiered Spec Templates

### 0. `core.spec.md`

- **Metadata** (`Status`, `Tier: Core Direction`, `ID Prefix: DIR`)
- **Purpose**
- **Core Direction Invariants** (`DIR-INV-*`)
- **Non-Negotiable Exclusions (`MUST NOT`)** (`DIR-EXC-*`)
- **Relationship to Lower-Tier Specifications**

### 1. `architecture.spec.md`

- **Metadata** (`Status`, `Tier: Architecture`, `ID Prefix`)
- **Purpose**
- **Layers & Boundaries**
- **Dependency Rules**
- **Composition / Extension Model**
- **Decisions** (Mini-ADR)

### 2. `contracts.spec.md`

- **Metadata** (`Status`, `Tier: Contracts`, `ID Prefix`)
- **Error Model**
- **Shared State / Context Keys**
- **Event & Hook Conventions**
- **Execution Model** (sync/async, lifecycle, ordering)
- **Workspace & Dependency Policy**
- **Decisions** (Mini-ADR)

### 3. `<container>/spec.md`

- **Metadata** (`Status`, `Tier: Container`, `ID Prefix`)
- **Purpose**
- **Structure & Naming Conventions**
- **Child Entry Requirements**
- **Exclusions (`MUST NOT`)**
- **Decisions** (optional, Mini-ADR)

### 4. `<component>/spec.md`

- **Metadata** (`Status`, `Tier: Component`, `ID Prefix`)
- **Purpose**
- **Responsibilities**
- **Public Contract** (with Stable IDs)
- **What It MUST NOT Do**
- **Extension Points** *(optional)*
- **Dependencies & Configuration**
- **Acceptance / Verification**
- **Decisions** (Mini-ADR)

### Mini-ADR (`Decisions`) Format

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `<PREFIX>-DEC-01` | Chosen design | Alternative A; Alternative B | Why chosen and tradeoffs accepted |

---

## 5. Public API Authority & Anti-Drift Policy (Contract-First)

- Specs define the **contract**: responsibilities, invariants, state transitions, protocols, and key public signature skeletons.
- After implementation, **source code is authoritative for internal details and concrete boilerplate**. Do NOT mirror private types, internal helper signatures, or full implementation bodies in specs.
- Use compact field tables for DTOs and wire schemas. Preserve contractually significant names, types, requiredness, tags, defaults, omission rules, compatibility and validation. Do not copy derives or serialization attributes when the table states their effect.
- For behavior, keep only key public signatures and describe observable guarantees, including default trait behavior, errors, ordering, atomicity and cancellation. Keep opaque handles opaque: omit private fields, lock/container choices and method bodies. Include code only when it expresses a contract more precisely than prose.
- State each guarantee once under its owning Stable ID. Reference that ID from consumers and acceptance criteria instead of reproducing the API or test setup. During editorial cleanup, preserve existing IDs and audit references and wire semantics before removing duplicate text.
- Any change to public signatures, observable semantics, invariants, dependencies, configuration schemas, or shared contracts MUST update the owning spec first (with explicit user approval) before modifying code.

### User-Facing Documentation

Each prose paragraph in `docs/` and every `README.md` MUST contain at most **80 words**. Split longer paragraphs at topic or sentence boundaries, separating them with a blank line. Wrapping lines alone does not split a paragraph. This limit excludes code blocks, tables, and specification files.

---

## 6. Traceability (Stable IDs)

- **Format**: `<PREFIX>-<KIND>-<NN>` (e.g., `COMP-API-01`, `COMP-INV-01`, `CTR-ERR-01`, `COMP-EXC-01`, `COMP-ACC-01`, `COMP-DEC-01`).
- **Standard kinds**:
  - `API` — Public API / contract surface
  - `INV` — Invariant / state guarantee
  - `HOOK` — Hook / extension point
  - `EVT` — Event / message contract
  - `EXC` — Exclusion (`MUST NOT`)
  - `ACC` — Acceptance / verification criterion
  - `DEC` — Decision (Mini-ADR)
  - `ERR` — Error model contract
- **Immutability**: Never reuse retired IDs.
- **Code references**: Cite Stable IDs in source comments rather than fragile markdown heading titles:

```text
// Spec: <PREFIX>-API-01
```

---

## 7. Change Classification & STOP Protocol

### Change Tiers

- **L1 — Autonomous Implementation** *(no stop, no spec change)*:
  Private modules, internal helpers/data structures, internal refactors, and tests that preserve all Public Contracts, invariants, `MUST NOT` boundaries, dependencies, and shared contracts.
- **L2 — Contract Change** *(STOP & ask before editing spec or code)*:
  Changing or adding public API signatures or observable semantics, adding/changing external dependencies or configuration schemas, adding/changing shared contracts (`rcode/contracts.spec.md`), or amending `MUST NOT` rules.
- **L3 — Architectural Change** *(STOP & require explicit architectural approval)*:
  Changing the execution model (e.g., sync ↔ async), discovery/composition mechanism, workspace topology, or cross-layer dependency direction. Any change that conflicts with `rcode/core.spec.md` is strictly prohibited unless the user explicitly amends `rcode/core.spec.md`.

### STOP Protocol

When encountering an L2/L3 requirement, a Spec vs. Spec conflict, or a Spec vs. Code mismatch:

1. **Stop immediately** — never silently work around spec gaps or invent unapproved contracts.
2. **Report** the exact files, Stable IDs, and conflict or gap.
3. **Propose** 2–3 concrete options with tradeoffs.
4. **Wait** for explicit user decision.
5. **Update spec only after user approval**, then proceed with implementation.

---

### Mandatory Build Artifact Limits

These rules apply to every agent, subprocess, wrapper, and delegated job, including explicitly requested full test runs.

- **NEVER start a build, test, check, benchmark, or other compilation that could cause unbounded artifact growth.** Before compiling, resolve the actual output and cache locations, check current usage and free space, and establish a conservative disk budget. If the growth cannot be bounded safely, STOP and ask the user. Monitor aggregate usage during execution and stop before exhausting the budget.
- For Cargo verification, set `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, and `CARGO_INCREMENTAL=0` for the command and its children. Never enable debug symbols or incremental compilation for verification. Do not change persistent project or user settings to enforce this.
- Run only the smallest applicable targets. Never expand a request for all tests into a matrix of profiles, feature combinations, platforms, or preset compositions. Never run overlapping builds concurrently or accumulate duplicate variants across retries.
- Never redirect independent presets into the workspace `target/`, change target directories to evade limits, or silently rebuild a deleted cache. If multiple variants or large builds are necessary, STOP and obtain explicit approval for the scope, disk budget, and cleanup plan first. Approval to run tests alone is insufficient.
- Never delete or clean user-owned artifacts without explicit permission. Account for temporary directories and external caches as well as `target/`; moving artifacts elsewhere does not reduce total disk use.

## 8. Workflow & Subagent Delegation

### Starting a Task

1. Locate the relevant specs: `rcode/core.spec.md`, `rcode/architecture.spec.md`, `rcode/contracts.spec.md`, applicable `rcode/<container>/spec.md`, and target `rcode/<component>/spec.md`.
2. Verify the target spec's `Status` is `Approved` (or `Implemented` for maintenance). If `Draft` or `Deprecated`, stop and ask.
3. Read the companion `tasks.md` to identify pending items (`- [ ]`) and confirm scope falls within L1.

### Implementing

1. Implement strictly within the spec's Public Contract, invariants, dependencies, and `MUST NOT` boundaries.
2. Annotate key public surfaces and invariant enforcement with Stable ID comments (`// Spec: <PREFIX>-<KIND>-<NN>`).
3. If an L2/L3 change or spec conflict is discovered, execute the STOP Protocol immediately.

### Finishing

1. Run minimal, targeted verification against the component's `Acceptance / Verification` (`ACC`) criteria.
2. Update completed checkboxes (`- [ ]` → `- [x]`) in `tasks.md` only after verification passes. Never edit any `*.spec.md` / `spec.md` file.
3. Report what was implemented, what `ACC` criteria were verified, and which `tasks.md` items were marked complete.

### Adding a New Component

1. Confirm target `rcode/<container>/spec.md` entry requirements and `rcode/architecture.spec.md` placement rules.
2. Draft `<component>/spec.md` (with `Status: Draft`) and companion `tasks.md` **only when instructed by the user**.
3. Verify the draft against the Definition of Ready checklist (Section 3) and obtain explicit user approval (`Draft` → `Approved`) before writing implementation code.

### Delegation to Subagents

When delegating work to subagents:

1. **Provide spec context**: Pass relevant spec files (`rcode/core.spec.md`, `rcode/architecture.spec.md`, `rcode/contracts.spec.md`, target `rcode/<component>/spec.md`) and `rcode/tasks.md` context.
2. **Declare change tier**: Explicitly state the allowed change tier (default: **L1 only**).
3. **Enforce governance rules**: Instruct subagents to cite Stable IDs, stop and report on any L2/L3 need or spec conflict, and **NEVER modify any `*.spec.md` / `spec.md` file**.
4. **Verify**: Confirm subagent changes respect spec boundaries and that no spec files were altered.

---

## 9. CI/CD Workflows

- Every external GitHub Action or tool referenced through a `uses:` entry in `.github/workflows/*.yml` MUST be pinned to a full 40-character commit SHA in the form `owner/repo@<40-character-SHA>`; NEVER use a mutable branch or a major/semver tag alone.
- Every pin MUST include a trailing comment with the exact resolved version (for example, `# vX.Y.Z`), and pinned versions MUST be kept as up-to-date as practical.
