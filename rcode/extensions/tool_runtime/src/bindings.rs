use crate::config::{self, EditMode, EditRule, ToolRuntimeConfig, NAMESPACE};
use rcode_config_contract::{
    ApplyTiming, ArraySyntax, BindingGraph, BindingGraphError, BindingRegistry, Candidate, Compute,
    ConfigPresentationPayload, DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration,
    FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, FieldScope, GuideSource, InputSyntax,
    ValueCompletion,
    InputDeclaration, IntegerSyntax, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax, OwnerDeclaration,
    OwnerRegistration, PartialSection, PersistenceSensitivity, PresentationBatch,
    PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent,
    SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_protocol::{FileRule, VirtualFileRule};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigSnapshot, CoreError,
    CoreResult, HookOutcome, Scope,
};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;

const WORKSPACE_ROOT_FIELD: FieldKey = FieldKey::new("workspace_root");
const DEFAULT_TIMEOUT_MS_FIELD: FieldKey = FieldKey::new("default_timeout_ms");
const BGTASK_AUTO_AFTER_MS_FIELD: FieldKey = FieldKey::new("bgtask_auto_after_ms");
const BGTASK_WAKE_DELAY_MS_FIELD: FieldKey = FieldKey::new("bgtask_wake_delay_ms");
const MAX_OUTPUT_CHARS_FIELD: FieldKey = FieldKey::new("max_output_chars");
const DEFAULT_READ_CHARS_FIELD: FieldKey = FieldKey::new("default_read_chars");
const MAX_PARALLEL_CALLS_FIELD: FieldKey = FieldKey::new("max_parallel_calls");
const ENABLE_BUILTIN_FS_FIELD: FieldKey = FieldKey::new("enable_builtin_fs");
const ENABLE_BGTASK_FIELD: FieldKey = FieldKey::new("enable_bgtask");
const ENABLE_DYNAMIC_TOOL_FIELD: FieldKey = FieldKey::new("enable_dynamic_tool");
const DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD: FieldKey =
    FieldKey::new("disable_dynamic_tool_when_native_available");
const ENABLE_RESULT_CAPTURE_FIELD: FieldKey = FieldKey::new("enable_result_capture");
const ENABLE_RESULT_READ_FIELD: FieldKey = FieldKey::new("enable_result_read");
const EDIT_MODE_FIELD: FieldKey = FieldKey::new("edit_mode");
const EDIT_RULES_FIELD: FieldKey = FieldKey::new("edit_rules");
const FILE_POLICY_FIELD: FieldKey = FieldKey::new("file_policy");
const VIRTUAL_FILES_FIELD: FieldKey = FieldKey::new("virtual_files");
const ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD: FieldKey =
    FieldKey::new("enable_builtin_subagent_tool");
const ENABLE_CUSTOM_SUBAGENT_FIELD: FieldKey = FieldKey::new("enable_custom_subagent");

const DECLARED_FIELDS: [FieldKey; 19] = [
    WORKSPACE_ROOT_FIELD,
    DEFAULT_TIMEOUT_MS_FIELD,
    BGTASK_AUTO_AFTER_MS_FIELD,
    BGTASK_WAKE_DELAY_MS_FIELD,
    MAX_OUTPUT_CHARS_FIELD,
    DEFAULT_READ_CHARS_FIELD,
    MAX_PARALLEL_CALLS_FIELD,
    ENABLE_BUILTIN_FS_FIELD,
    ENABLE_BGTASK_FIELD,
    ENABLE_DYNAMIC_TOOL_FIELD,
    DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD,
    ENABLE_RESULT_CAPTURE_FIELD,
    ENABLE_RESULT_READ_FIELD,
    EDIT_MODE_FIELD,
    EDIT_RULES_FIELD,
    FILE_POLICY_FIELD,
    VIRTUAL_FILES_FIELD,
    ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
    ENABLE_CUSTOM_SUBAGENT_FIELD,
];

const WORKSPACE_ROOT_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "workspace_root"]);
const DEFAULT_TIMEOUT_MS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "default_timeout_ms"]);
const BGTASK_AUTO_AFTER_MS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "bgtask_auto_after_ms"]);
const BGTASK_WAKE_DELAY_MS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "bgtask_wake_delay_ms"]);
const MAX_OUTPUT_CHARS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "max_output_chars"]);
const DEFAULT_READ_CHARS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "default_read_chars"]);
const MAX_PARALLEL_CALLS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "max_parallel_calls"]);
const ENABLE_BUILTIN_FS_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_builtin_fs"]);
const ENABLE_BGTASK_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_bgtask"]);
const ENABLE_DYNAMIC_TOOL_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_dynamic_tool"]);
const DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PATH: FieldPath = FieldPath::new(&[
    "tool_runtime",
    "disable_dynamic_tool_when_native_available",
]);
const ENABLE_RESULT_CAPTURE_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_result_capture"]);
const ENABLE_RESULT_READ_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_result_read"]);
const EDIT_MODE_PATH: FieldPath = FieldPath::new(&["tool_runtime", "edit_mode"]);
const EDIT_RULES_PATH: FieldPath = FieldPath::new(&["tool_runtime", "edit_rules"]);
const FILE_POLICY_PATH: FieldPath = FieldPath::new(&["tool_runtime", "file_policy"]);
const VIRTUAL_FILES_PATH: FieldPath = FieldPath::new(&["tool_runtime", "virtual_files"]);
const ENABLE_BUILTIN_SUBAGENT_TOOL_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_builtin_subagent_tool"]);
const ENABLE_CUSTOM_SUBAGENT_PATH: FieldPath =
    FieldPath::new(&["tool_runtime", "enable_custom_subagent"]);

const WORKSPACE_ROOT_DEFAULT: FactKey<PathBuf> =
    FactKey::new("tool_runtime.owner_default.workspace_root");
const DEFAULT_TIMEOUT_MS_DEFAULT: FactKey<u64> =
    FactKey::new("tool_runtime.owner_default.default_timeout_ms");
const BGTASK_AUTO_AFTER_MS_DEFAULT: FactKey<u64> =
    FactKey::new("tool_runtime.owner_default.bgtask_auto_after_ms");
const BGTASK_WAKE_DELAY_MS_DEFAULT: FactKey<u64> =
    FactKey::new("tool_runtime.owner_default.bgtask_wake_delay_ms");
const MAX_OUTPUT_CHARS_DEFAULT: FactKey<usize> =
    FactKey::new("tool_runtime.owner_default.max_output_chars");
const DEFAULT_READ_CHARS_DEFAULT: FactKey<usize> =
    FactKey::new("tool_runtime.owner_default.default_read_chars");
const MAX_PARALLEL_CALLS_DEFAULT: FactKey<usize> =
    FactKey::new("tool_runtime.owner_default.max_parallel_calls");
const ENABLE_BUILTIN_FS_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_builtin_fs");
const ENABLE_BGTASK_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_bgtask");
const ENABLE_DYNAMIC_TOOL_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_dynamic_tool");
const DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.disable_dynamic_tool_when_native_available");
const ENABLE_RESULT_CAPTURE_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_result_capture");
const ENABLE_RESULT_READ_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_result_read");
const EDIT_MODE_DEFAULT: FactKey<EditMode> =
    FactKey::new("tool_runtime.owner_default.edit_mode");
const EDIT_RULES_DEFAULT: FactKey<Vec<EditRule>> =
    FactKey::new("tool_runtime.owner_default.edit_rules");
const FILE_POLICY_DEFAULT: FactKey<Vec<FileRule>> =
    FactKey::new("tool_runtime.owner_default.file_policy");
const VIRTUAL_FILES_DEFAULT: FactKey<Vec<VirtualFileRule>> =
    FactKey::new("tool_runtime.owner_default.virtual_files");
const ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_builtin_subagent_tool");
const ENABLE_CUSTOM_SUBAGENT_DEFAULT: FactKey<bool> =
    FactKey::new("tool_runtime.owner_default.enable_custom_subagent");

const WORKSPACE_ROOT_FINAL: FactKey<PathBuf> =
    FactKey::new("tool_runtime.owner_value.workspace_root");
const DEFAULT_TIMEOUT_MS_FINAL: FactKey<u64> =
    FactKey::new("tool_runtime.owner_value.default_timeout_ms");
const BGTASK_AUTO_AFTER_MS_FINAL: FactKey<u64> =
    FactKey::new("tool_runtime.owner_value.bgtask_auto_after_ms");
const BGTASK_WAKE_DELAY_MS_FINAL: FactKey<u64> =
    FactKey::new("tool_runtime.owner_value.bgtask_wake_delay_ms");
const MAX_OUTPUT_CHARS_FINAL: FactKey<usize> =
    FactKey::new("tool_runtime.owner_value.max_output_chars");
const DEFAULT_READ_CHARS_FINAL: FactKey<usize> =
    FactKey::new("tool_runtime.owner_value.default_read_chars");
const MAX_PARALLEL_CALLS_FINAL: FactKey<usize> =
    FactKey::new("tool_runtime.owner_value.max_parallel_calls");
const ENABLE_BUILTIN_FS_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_builtin_fs");
const ENABLE_BGTASK_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_bgtask");
const ENABLE_DYNAMIC_TOOL_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_dynamic_tool");
const DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.disable_dynamic_tool_when_native_available");
const ENABLE_RESULT_CAPTURE_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_result_capture");
const ENABLE_RESULT_READ_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_result_read");
const EDIT_MODE_FINAL: FactKey<EditMode> =
    FactKey::new("tool_runtime.owner_value.edit_mode");
const EDIT_RULES_FINAL: FactKey<Vec<EditRule>> =
    FactKey::new("tool_runtime.owner_value.edit_rules");
const FILE_POLICY_FINAL: FactKey<Vec<FileRule>> =
    FactKey::new("tool_runtime.owner_value.file_policy");
const VIRTUAL_FILES_FINAL: FactKey<Vec<VirtualFileRule>> =
    FactKey::new("tool_runtime.owner_value.virtual_files");
const ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_builtin_subagent_tool");
const ENABLE_CUSTOM_SUBAGENT_FINAL: FactKey<bool> =
    FactKey::new("tool_runtime.owner_value.enable_custom_subagent");

const WORKSPACE_ROOT_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.workspace_root", WORKSPACE_ROOT_PATH);
const DEFAULT_TIMEOUT_MS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.default_timeout_ms", DEFAULT_TIMEOUT_MS_PATH);
const BGTASK_AUTO_AFTER_MS_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.bgtask_auto_after_ms",
    BGTASK_AUTO_AFTER_MS_PATH,
);
const BGTASK_WAKE_DELAY_MS_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.bgtask_wake_delay_ms",
    BGTASK_WAKE_DELAY_MS_PATH,
);
const MAX_OUTPUT_CHARS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.max_output_chars", MAX_OUTPUT_CHARS_PATH);
const DEFAULT_READ_CHARS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.default_read_chars", DEFAULT_READ_CHARS_PATH);
const MAX_PARALLEL_CALLS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.max_parallel_calls", MAX_PARALLEL_CALLS_PATH);
const ENABLE_BUILTIN_FS_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_builtin_fs", ENABLE_BUILTIN_FS_PATH);
const ENABLE_BGTASK_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_bgtask", ENABLE_BGTASK_PATH);
const ENABLE_DYNAMIC_TOOL_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_dynamic_tool", ENABLE_DYNAMIC_TOOL_PATH);
const DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PRESENTATION: PresentationKey =
    PresentationKey::new(
        "tool_runtime.disable_dynamic_tool_when_native_available",
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PATH,
    );
const ENABLE_RESULT_CAPTURE_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.enable_result_capture",
    ENABLE_RESULT_CAPTURE_PATH,
);
const ENABLE_RESULT_READ_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_result_read", ENABLE_RESULT_READ_PATH);
const EDIT_MODE_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.edit_mode", EDIT_MODE_PATH);
const EDIT_RULES_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.edit_rules", EDIT_RULES_PATH);
const FILE_POLICY_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.file_policy", FILE_POLICY_PATH);
const VIRTUAL_FILES_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.virtual_files", VIRTUAL_FILES_PATH);
const ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION: PresentationKey = PresentationKey::new(
    "tool_runtime.enable_builtin_subagent_tool",
    ENABLE_BUILTIN_SUBAGENT_TOOL_PATH,
);
const ENABLE_CUSTOM_SUBAGENT_PRESENTATION: PresentationKey =
    PresentationKey::new("tool_runtime.enable_custom_subagent", ENABLE_CUSTOM_SUBAGENT_PATH);

const EDIT_MODE_SYNTAX: &[&str] = &["replace", "patch", "apply_patch", "hashline", "sloppy"];

// Spec: TOOL-API-02, TOOL-API-06, CQC-API-02
const NONNEGATIVE: InputSyntax = InputSyntax::Integer(&IntegerSyntax { min: Some(0), max: None, rule: None });
const DURATION: InputSyntax = InputSyntax::ConstrainedString("ASCII decimal integer followed by ms, s, m, h, or d; conversion must be exact and fit milliseconds");
const DURATION_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[NONNEGATIVE, DURATION], rule: None,
});
const TIMEOUT_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[InputSyntax::Integer(&IntegerSyntax { min: Some(50), max: None, rule: None }), DURATION],
    rule: Some("converted duration must be at least 50 milliseconds"),
});
const OUTPUT_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Integer(&IntegerSyntax { min: Some(256), max: None, rule: None }),
        InputSyntax::ConstrainedString("exact base-1000 decimal count with k, m, g, or t unit, case-insensitive"),
    ],
    rule: Some("converted count must be at least 256 Unicode scalar values"),
});
const DEFAULT_READ_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Integer(&IntegerSyntax { min: Some(0), max: None, rule: None }),
        InputSyntax::ConstrainedString("exact base-1000 decimal count with k, m, g, or t unit, case-insensitive"),
    ],
    rule: Some("default 8000; applies at NextUse with per-invocation capture; 0 disables only the default whole-file read character cap and its omission hint, while explicit selectors and max_output_chars/timeout/cancellation bounds stay unchanged"),
});
const FILE_OPERATIONS: &[&str] = &["read", "write", "edit"];
const ACTIONS: &[&str] = &["allow", "deny", "ask"];
const EDIT_RULES_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Object(&ObjectSyntax {
        fields: &[
            ObjectFieldSyntax { name: "mode", required: true, syntax: InputSyntax::Enum(EDIT_MODE_SYNTAX) },
            ObjectFieldSyntax { name: "agent", required: false, syntax: InputSyntax::Enum(&["main", "subagent"]) },
            ObjectFieldSyntax { name: "role", required: false, syntax: InputSyntax::SuggestedString { rule: "nonempty case-sensitive selector; * matches zero or more characters", completion: ValueCompletion::Roles } },
            ObjectFieldSyntax { name: "provider", required: false, syntax: InputSyntax::SuggestedString { rule: "nonempty case-sensitive selector; * matches zero or more characters", completion: ValueCompletion::Providers } },
            ObjectFieldSyntax { name: "model", required: false, syntax: InputSyntax::SuggestedString { rule: "nonempty case-sensitive selector; * matches zero or more characters", completion: ValueCompletion::Models } },
            ObjectFieldSyntax { name: "thinking_level", required: false, syntax: InputSyntax::SuggestedString { rule: "nonempty canonical thinking token or wildcard selector; default denotes no explicit level", completion: ValueCompletion::ThinkingLevels } },
        ],
        unknown_fields: UnknownFields::Reject,
        rule: Some("first conjunctive match wins; missing attributes do not match selectors"),
    }),
    min_items: None, max_items: None, unique: false, rule: None,
});
const FILE_POLICY_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Object(&ObjectSyntax {
        fields: &[
            ObjectFieldSyntax { name: "path", required: true, syntax: InputSyntax::ConstrainedString("nonempty path without NUL, absolute or relative to the original policy root") },
            ObjectFieldSyntax { name: "operation", required: false, syntax: InputSyntax::Enum(FILE_OPERATIONS) },
            ObjectFieldSyntax { name: "recursive", required: false, syntax: InputSyntax::Bool },
            ObjectFieldSyntax { name: "action", required: true, syntax: InputSyntax::Enum(ACTIONS) },
        ],
        unknown_fields: UnknownFields::Reject,
        rule: Some("first matching rule wins; omitted operation matches all operations"),
    }),
    min_items: None, max_items: None, unique: false, rule: None,
});
const VIRTUAL_FILES_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Object(&ObjectSyntax {
        fields: &[
            ObjectFieldSyntax { name: "path", required: true, syntax: InputSyntax::ConstrainedString("valid unreserved virtual URI scheme and nonempty suffix; trailing * matches a prefix and trailing backslash-star matches a literal star") },
            ObjectFieldSyntax { name: "operation", required: false, syntax: InputSyntax::Enum(FILE_OPERATIONS) },
            ObjectFieldSyntax { name: "action", required: true, syntax: InputSyntax::Enum(ACTIONS) },
        ],
        unknown_fields: UnknownFields::Reject,
        rule: Some("first matching rule wins; omitted operation matches all operations"),
    }),
    min_items: None, max_items: None, unique: false, rule: None,
});
static VIRTUAL_FILES_GUIDE_SOURCES: &[GuideSource] = &[GuideSource::VirtualPrefixes];

const WORKSPACE_ROOT_GUIDE: &str = r#"`workspace_root` sets the boundary for built-in file tools and shell working directories.

- A leading `~` or `~/...` expands against the configured home directory; `~name` stays literal.
- An absolute path is fixed. A relative path (including `.`) is kept lexical: session-bound calls resolve it against that session's directory, and unbound or legacy calls use the process working directory.
- A narrowed child workspace remains a hard ceiling that rules and approval cannot widen.

Calls already running keep the policy and limits captured when they started; a committed reload affects only later captures.

Synthetic example (illustrative only):

```toml
[tool_runtime]
workspace_root = "~/projects/example"
```"#;

const DURATION_GUIDE: &str = r#"`default_timeout_ms`, `bgtask_auto_after_ms`, and `bgtask_wake_delay_ms` accept a nonnegative integer number of milliseconds or a duration string: ASCII decimal digits followed by exactly one case-sensitive unit `ms`, `s`, `m`, `h`, or `d`. Signs, fractions, whitespace, bare numeric strings, compound expressions, unknown units, rounding, and overflow are rejected.

- `default_timeout_ms` bounds each tool call and must be at least 50 ms.
- `bgtask_auto_after_ms` is the threshold for moving a long-running call to background execution; it is a transfer threshold, not an execution deadline.
- `bgtask_wake_delay_ms` debounces waking the owner after background completion; it is not an execution deadline.

`default_timeout_ms` is captured per call, and both background timing values are captured per invocation. A committed reload changes future captures only; running calls retain their captured values.

Synthetic example (illustrative only):

```toml
[tool_runtime]
default_timeout_ms = "2m"
bgtask_auto_after_ms = 30000
bgtask_wake_delay_ms = "5s"
```"#;

const MAX_OUTPUT_CHARS_GUIDE: &str = r#"`max_output_chars` caps returned output for each tool call.

Use a nonnegative integer or an exact base-1000 decimal count string with a case-insensitive `k`, `m`, `g`, or `t` unit. The value must be at least 256 Unicode scalar values.

Output beyond the cap is truncated by Unicode scalar count and marked truncated. The limit is captured per call, so a reload affects only calls that start later.

Synthetic example (illustrative only):

```toml
[tool_runtime]
max_output_chars = "32k"
```"#;

const DEFAULT_READ_CHARS_GUIDE: &str = r#"`default_read_chars` sets the default whole-file read character budget for `read` when the call supplies no explicit `start_line`, `end_line`, `start_char`, or `end_char` selector.

Use a nonnegative JSON integer (default `8000`) or an exact base-1000 decimal count string with a case-insensitive `k`, `m`, `g`, or `t` unit (for example `"8k"` = 8000 or `"1.5k"` = 1500 Unicode scalar values). Byte-size strings, bare numeric strings, signs, whitespace, exponents, inexact fractions, and overflowing values are rejected.

`default_read_chars` applies at `NextUse` and is captured once per invocation (`DIR-INV-09`): foreground, queued, background/managed-transferred, and direct reads pin the value when execution starts, so a committed reload changes future calls only and in-flight calls (including calls waiting on approval or multi-hop virtual routes) keep their captured value.

Setting `default_read_chars = 0` disables only this default whole-file read character cap and its default-omission hint. Any explicit selector bypasses only this default cap; the hard `max_output_chars` output limit, timeout, and cancellation bounds stay unchanged, and this value is never injected into tool schemas or model arguments. It is not stored in `WorkspacePolicy`.

Synthetic example (illustrative only):

```toml
[tool_runtime]
default_read_chars = "8k"
```"#;

const EDIT_SELECTION_GUIDE: &str = r#"`edit_mode` selects the default edit grammar; `edit_rules` can override it by ordered rules. Both are captured into a session when it starts: a reload changes future sessions and the default `edit_mode` for unbound invocations, but not an existing bound session's captured mode and rules. An unbound or legacy invocation without captured settings uses the current owner default `edit_mode` and no rules.

- `edit_mode` is one of `replace`, `patch`, `apply_patch`, `hashline`, or `sloppy`.
- Each `edit_rules` entry requires `mode` and accepts only optional, nonempty string selectors `agent`, `role`, `provider`, `model`, and `thinking_level`.
- `agent` must be exactly `main` or `subagent`. For the other selectors, `*` matches zero or more characters; matching is case-sensitive against the whole value.
- A missing attribute never satisfies a selector. The first rule whose present selectors all match wins; otherwise `edit_mode` applies.
- `thinking_level` uses canonical thinking tokens; `default` means no explicit level and is distinct from `none`.
- Selector values are open, not a closed inventory. `role` matches role names configured under `agent_runtime.roles`; discover the configured roles and their scopes through the public definition and guide at `config://definitions/agent_runtime.roles` and `config://guides/agent_runtime.roles`. `provider`, `model`, and `thinking_level` match the execution's reported provider and model identifiers and advertised thinking levels from the live model catalog (`/model ls` and `/model` completion). A rule may name any syntactically valid selector value even when it is currently unknown, and it matches only when an execution reports that exact value; no fixed built-in list is authoritative.

Synthetic example (illustrative only):

```toml
[tool_runtime]
edit_mode = "patch"

[[tool_runtime.edit_rules]]
mode = "hashline"
agent = "subagent"
model = "example-*"
```"#;

const FILE_POLICY_GUIDE: &str = r#"`file_policy` is an ordered list of first-match rules for built-in `read`, `write`, and `edit` operations on disk targets.

Each rule accepts only `path` (required nonempty string without NUL), optional `operation` (`read`, `write`, or `edit`; omitted matches all), optional `recursive` (default `false`), and required `action` (`allow`, `deny`, or `ask`). A relative `path` is anchored at the original workspace root, and both paths normalize lexically before comparison. `recursive = true` matches the path and its descendants; `recursive = false` matches only that normalized path.

Both the requested path and the symlink-resolved path (and both endpoints of a move) are evaluated, and the strictest result wins: narrowed-child ceiling, then explicit deny, then ask, then allow. When no rule matches, a target inside the effective workspace allows and a target outside it asks. A strictly narrowed child workspace is a hard ceiling that no rule or approval can override. Virtual targets use `virtual_files` instead.

Synthetic example (illustrative only):

```toml
[tool_runtime]

[[tool_runtime.file_policy]]
path = "internal"
operation = "read"
recursive = true
action = "deny"

[[tool_runtime.file_policy]]
path = "generated"
action = "ask"
```"#;

const VIRTUAL_FILES_GUIDE: &str = r#"`virtual_files` is an ordered list of first-match rules for virtual `prefix://suffix` targets used by `read`, `write`, and `edit`. Disk targets are governed by `file_policy`.

Each rule accepts only `path` (required virtual target match text), optional `operation` (`read`, `write`, or `edit`; omitted matches all), and required `action` (`allow`, `deny`, or `ask`). Schemes must be valid and unreserved, and suffixes nonempty. Matching is exact and case-sensitive except for one trailing `*`, which matches any suffix prefix; a trailing `\*` (backslash then star) matches one literal trailing `*`. All other characters are literal, with no extra wildcards, decoding, normalization, or filesystem resolution.

The first matching rule wins over a provider's default action. A matched `deny` rejects before provider callbacks or approval; a matched `ask` requests approval; a matched `allow` authorizes only what the provider still permits, so read-only providers cannot be made writable and explicit rules or approval never bypass trust, scope, or generation checks.

Registered virtual-file prefixes may be listed in the public appendix of this guide from current public registry metadata when available. That list is discovery information only and never closes the selector: any valid unreserved scheme is accepted in a rule whether or not a provider is registered for it, rules for currently unregistered or later-registered prefixes remain valid, and registration changes do not require a configuration reload.

Synthetic example (illustrative only):

```toml
[tool_runtime]

[[tool_runtime.virtual_files]]
path = "docs://notes/*"
operation = "read"
action = "allow"
```"#;

const ENABLE_BUILTIN_FS_GUIDE: &str = r#"`enable_builtin_fs` controls visibility of the built-in `read`, `write`, and `edit` tools. A committed change applies to future tool lookups; an already-resolved call keeps its handle and finishes under the policy it captured. Disabling does not remove the reserved names or bypass file and workspace policy.

Synthetic example (illustrative only):

```toml
[tool_runtime]
enable_builtin_fs = false
```"#;

const ENABLE_BGTASK_GUIDE: &str = r#"`enable_bgtask` allows moving long-running tool calls to background execution. It defaults to `true`; disable it to keep all tool calls in the foreground.

- While disabled, implicit and automatic background execution stay foreground, and explicit background requests are rejected before the tool runs.
- The framework argument schema, controls, management tools, and delivery for tasks admitted earlier remain available.
- A committed change applies to future invocations without a restart; calls already admitted keep their execution semantics.

Synthetic example (illustrative only):

```toml
[tool_runtime]
enable_bgtask = false
```"#;

const ENABLE_DYNAMIC_TOOL_GUIDE: &str = r#"`enable_dynamic_tool` exposes the `dynamic_tool` bridge for invoking tools added through the inherited tool overlay. It defaults to `true`; disable it to hide the bridge and reject new bridge dispatch.

The reserved `dynamic_tool` name and implementation are kept so the bridge can be enabled again without a restart. Disabling never exposes deferred tools as a fallback. A committed change applies to future tool resolutions without a restart; calls already admitted keep their execution semantics.

Synthetic example (illustrative only):

```toml
[tool_runtime]
enable_dynamic_tool = false
```"#;

const DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_GUIDE: &str = r#"`disable_dynamic_tool_when_native_available` controls whether `dynamic_tool` rejects calls targeting a tool that is already injected natively into context. It defaults to `true`.

This setting does not change `dynamic_tool` visibility in the tool registry or tool epoch. When enabled, calling `dynamic_tool` for a tool already present in the bound tool epoch or projected native tool set is rejected with a direct instruction to call the native tool instead; MCP tools explicitly configured with `tool_mode = "dynamic"` are never injected natively and remain callable via `dynamic_tool`. A committed change applies to future invocations without a restart.

Synthetic example (illustrative only):

```toml
[tool_runtime]
disable_dynamic_tool_when_native_available = false
```"#;

const ENABLE_RESULT_CAPTURE_GUIDE: &str = r#"`enable_result_capture` captures oversized deliverable tool results as `artifact://ID` references. It defaults to `true`; disable it to bypass all capture staging, storage, and locator generation while retaining ordinary output truncation.

Disabling capture does not delete stored artifacts, does not disable `enable_result_read` (reads of artifacts stored earlier can still be enabled), and never blocks ordinary files. A committed change applies to future invocations without a restart; accepted work and stored data are preserved.

Synthetic example (illustrative only):

```toml
[tool_runtime]
enable_result_capture = false
```"#;

const ENABLE_RESULT_READ_GUIDE: &str = r#"`enable_result_read` allows reading stored results through the read-only `artifact://` virtual provider. It defaults to `true`; disable it to deny `artifact://` reads before lookup, including through forwarding.

Disabling reads does not delete stored artifacts and does not imply disabling `enable_result_capture`; newly captured results may still be stored and remain readable after the switch is re-enabled. Ordinary files remain available. A committed change applies to future reads without a restart; reads already accepted keep their execution semantics.

Synthetic example (illustrative only):

```toml
[tool_runtime]
enable_result_read = false
```"#;

const SUBAGENT_TOOLS_GUIDE: &str = r#"`enable_builtin_subagent_tool` exposes `spawn_subagent` and lets that child be resumed; `enable_custom_subagent` exposes `spawn_custom_subagent` for custom model, prompt, or iteration overrides and lets that child be resumed. `resume_subagent` is exposed while either switch is enabled.

The bridges are bound once after startup validation only when a subagent spawner service is present. If no spawner was available then, later enabling these switches cannot create the missing bridge. Changes affect future tool lookups; a call that already resolved its tool keeps it. Both spawn tools describe `allowed_tools` as optional: omit it to inherit parent and role permissions, pass a subset to narrow them, or pass `[]` to disable all tools.

Configured role names and descriptions are open configuration data, not a closed inventory: discover them through the public definition and guide at `config://definitions/agent_runtime.roles` and `config://guides/agent_runtime.roles`, or the runtime's current role discovery, and remember that an existing session keeps its frozen main role after later role edits.

Synthetic example (illustrative only):

```toml
[tool_runtime]
enable_builtin_subagent_tool = true
enable_custom_subagent = true
```"#;

#[derive(Clone)]
pub(crate) struct OwnerBindings {
    registry: Arc<BindingRegistry>,
    registration: OwnerRegistration,
    context: Arc<ConfigResolutionContext>,
}

impl OwnerBindings {
    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn evaluate(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ToolRuntimeConfig> {
        check_section_shape(&snapshot)?;
        let evaluation = self.registration.evaluation(graph, snapshot)?;
        Ok(ToolRuntimeConfig {
            workspace_root: (*evaluation.get(&WORKSPACE_ROOT_FINAL)?).clone(),
            default_timeout_ms: *evaluation.get(&DEFAULT_TIMEOUT_MS_FINAL)?,
            bgtask_auto_after_ms: *evaluation.get(&BGTASK_AUTO_AFTER_MS_FINAL)?,
            bgtask_wake_delay_ms: *evaluation.get(&BGTASK_WAKE_DELAY_MS_FINAL)?,
            max_output_chars: *evaluation.get(&MAX_OUTPUT_CHARS_FINAL)?,
            default_read_chars: *evaluation.get(&DEFAULT_READ_CHARS_FINAL)?,
            max_parallel_calls: *evaluation.get(&MAX_PARALLEL_CALLS_FINAL)?,
            enable_builtin_fs: *evaluation.get(&ENABLE_BUILTIN_FS_FINAL)?,
            enable_bgtask: *evaluation.get(&ENABLE_BGTASK_FINAL)?,
            enable_dynamic_tool: *evaluation.get(&ENABLE_DYNAMIC_TOOL_FINAL)?,
            disable_dynamic_tool_when_native_available: *evaluation
                .get(&DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FINAL)?,
            enable_result_capture: *evaluation.get(&ENABLE_RESULT_CAPTURE_FINAL)?,
            enable_result_read: *evaluation.get(&ENABLE_RESULT_READ_FINAL)?,
            edit_mode: *evaluation.get(&EDIT_MODE_FINAL)?,
            edit_rules: (*evaluation.get(&EDIT_RULES_FINAL)?).clone(),
            file_policy: (*evaluation.get(&FILE_POLICY_FINAL)?).clone(),
            virtual_files: (*evaluation.get(&VIRTUAL_FILES_FINAL)?).clone(),
            enable_builtin_subagent_tool: *evaluation.get(&ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL)?,
            enable_custom_subagent: *evaluation.get(&ENABLE_CUSTOM_SUBAGENT_FINAL)?,
        })
    }

    /// Resolves the raw candidate into typed configuration using the same field parsers as
    /// evaluation, reporting the first independently actionable field diagnostic.
    pub(crate) fn diagnose(
        &self,
        snapshot: &ConfigSnapshot,
    ) -> Result<ToolRuntimeConfig, ConfigDiagnostic> {
        check_section_shape_diagnostic(snapshot)?;
        let Some(section) = snapshot.raw_section(NAMESPACE) else {
            return Ok(ToolRuntimeConfig::default());
        };
        let object = section
            .as_object()
            .ok_or_else(section_type_diagnostic)?;
        let context = self.context.as_ref();
        let mut configuration = ToolRuntimeConfig::default();
        if let Some(value) = object.get(WORKSPACE_ROOT_FIELD.name()) {
            configuration.workspace_root =
                resolve_workspace_root(value, context, WORKSPACE_ROOT_FIELD.name())?;
        }
        if let Some(value) = object.get(DEFAULT_TIMEOUT_MS_FIELD.name()) {
            configuration.default_timeout_ms =
                resolve_default_timeout_ms(value, context, DEFAULT_TIMEOUT_MS_FIELD.name())?;
        }
        if let Some(value) = object.get(BGTASK_AUTO_AFTER_MS_FIELD.name()) {
            configuration.bgtask_auto_after_ms =
                resolve_bgtask_auto_after_ms(value, context, BGTASK_AUTO_AFTER_MS_FIELD.name())?;
        }
        if let Some(value) = object.get(BGTASK_WAKE_DELAY_MS_FIELD.name()) {
            configuration.bgtask_wake_delay_ms =
                resolve_bgtask_wake_delay_ms(value, context, BGTASK_WAKE_DELAY_MS_FIELD.name())?;
        }
        if let Some(value) = object.get(MAX_OUTPUT_CHARS_FIELD.name()) {
            configuration.max_output_chars =
                resolve_max_output_chars(value, context, MAX_OUTPUT_CHARS_FIELD.name())?;
        }
        if let Some(value) = object.get(DEFAULT_READ_CHARS_FIELD.name()) {
            configuration.default_read_chars =
                resolve_default_read_chars(value, context, DEFAULT_READ_CHARS_FIELD.name())?;
        }
        if let Some(value) = object.get(MAX_PARALLEL_CALLS_FIELD.name()) {
            configuration.max_parallel_calls =
                parse_usize(value, context, MAX_PARALLEL_CALLS_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_BUILTIN_FS_FIELD.name()) {
            configuration.enable_builtin_fs =
                parse_bool(value, context, ENABLE_BUILTIN_FS_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_BGTASK_FIELD.name()) {
            configuration.enable_bgtask =
                parse_bool(value, context, ENABLE_BGTASK_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_DYNAMIC_TOOL_FIELD.name()) {
            configuration.enable_dynamic_tool =
                parse_bool(value, context, ENABLE_DYNAMIC_TOOL_FIELD.name())?;
        }
        if let Some(value) = object.get(DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD.name()) {
            configuration.disable_dynamic_tool_when_native_available = parse_bool(
                value,
                context,
                DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD.name(),
            )?;
        }
        if let Some(value) = object.get(ENABLE_RESULT_CAPTURE_FIELD.name()) {
            configuration.enable_result_capture =
                parse_bool(value, context, ENABLE_RESULT_CAPTURE_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_RESULT_READ_FIELD.name()) {
            configuration.enable_result_read =
                parse_bool(value, context, ENABLE_RESULT_READ_FIELD.name())?;
        }
        if let Some(value) = object.get(EDIT_MODE_FIELD.name()) {
            configuration.edit_mode =
                config::parse_edit_mode(value, context, EDIT_MODE_FIELD.name())?;
        }
        if let Some(value) = object.get(EDIT_RULES_FIELD.name()) {
            configuration.edit_rules =
                config::parse_edit_rules(value, context, EDIT_RULES_FIELD.name())?;
        }
        if let Some(value) = object.get(FILE_POLICY_FIELD.name()) {
            configuration.file_policy =
                config::parse_file_policy(value, context, FILE_POLICY_FIELD.name())?;
        }
        if let Some(value) = object.get(VIRTUAL_FILES_FIELD.name()) {
            configuration.virtual_files =
                config::parse_virtual_files(value, context, VIRTUAL_FILES_FIELD.name())?;
        }
        if let Some(value) = object.get(ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD.name()) {
            configuration.enable_builtin_subagent_tool = parse_bool(
                value,
                context,
                ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD.name(),
            )?;
        }
        if let Some(value) = object.get(ENABLE_CUSTOM_SUBAGENT_FIELD.name()) {
            configuration.enable_custom_subagent =
                parse_bool(value, context, ENABLE_CUSTOM_SUBAGENT_FIELD.name())?;
        }
        Ok(configuration)
    }

    pub(crate) fn evaluate_snapshot(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ToolRuntimeConfig> {
        let graph = self.verify().map_err(|error| {
            let diagnostic = error.diagnostic(NAMESPACE);
            CoreError::Config(format!("{diagnostic} ({})", diagnostic.code()))
        })?;
        self.evaluate(&graph, snapshot)
    }
}

pub(crate) fn register(
    scope: &Scope,
    context: &ConfigResolutionContext,
) -> CoreResult<OwnerBindings> {
    let registry = scope
        .get_or_init_service::<BindingRegistry, _>(|| Arc::new(BindingRegistry::new()));
    let registration = registry.register_owner(declaration());

    register_field(
        &registration,
        context,
        WORKSPACE_ROOT_FIELD,
        WORKSPACE_ROOT_DEFAULT,
        WORKSPACE_ROOT_FINAL,
        default_workspace_root,
        workspace_root,
    )?;
    register_field(
        &registration,
        context,
        DEFAULT_TIMEOUT_MS_FIELD,
        DEFAULT_TIMEOUT_MS_DEFAULT,
        DEFAULT_TIMEOUT_MS_FINAL,
        compute_default_timeout_ms,
        default_timeout_ms,
    )?;
    register_field(
        &registration,
        context,
        BGTASK_AUTO_AFTER_MS_FIELD,
        BGTASK_AUTO_AFTER_MS_DEFAULT,
        BGTASK_AUTO_AFTER_MS_FINAL,
        compute_default_bgtask_auto_after_ms,
        bgtask_auto_after_ms,
    )?;
    register_field(
        &registration,
        context,
        BGTASK_WAKE_DELAY_MS_FIELD,
        BGTASK_WAKE_DELAY_MS_DEFAULT,
        BGTASK_WAKE_DELAY_MS_FINAL,
        compute_default_bgtask_wake_delay_ms,
        bgtask_wake_delay_ms,
    )?;
    register_field(
        &registration,
        context,
        MAX_OUTPUT_CHARS_FIELD,
        MAX_OUTPUT_CHARS_DEFAULT,
        MAX_OUTPUT_CHARS_FINAL,
        default_max_output_chars,
        max_output_chars,
    )?;
    register_field(
        &registration,
        context,
        DEFAULT_READ_CHARS_FIELD,
        DEFAULT_READ_CHARS_DEFAULT,
        DEFAULT_READ_CHARS_FINAL,
        default_default_read_chars,
        default_read_chars,
    )?;
    register_field(
        &registration,
        context,
        MAX_PARALLEL_CALLS_FIELD,
        MAX_PARALLEL_CALLS_DEFAULT,
        MAX_PARALLEL_CALLS_FINAL,
        default_max_parallel_calls,
        max_parallel_calls,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_BUILTIN_FS_FIELD,
        ENABLE_BUILTIN_FS_DEFAULT,
        ENABLE_BUILTIN_FS_FINAL,
        default_enable_builtin_fs,
        enable_builtin_fs,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_BGTASK_FIELD,
        ENABLE_BGTASK_DEFAULT,
        ENABLE_BGTASK_FINAL,
        default_enable_bgtask,
        enable_bgtask,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_DYNAMIC_TOOL_FIELD,
        ENABLE_DYNAMIC_TOOL_DEFAULT,
        ENABLE_DYNAMIC_TOOL_FINAL,
        default_enable_dynamic_tool,
        enable_dynamic_tool,
    )?;
    register_field(
        &registration,
        context,
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD,
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_DEFAULT,
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FINAL,
        default_disable_dynamic_tool_when_native_available,
        disable_dynamic_tool_when_native_available,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_RESULT_CAPTURE_FIELD,
        ENABLE_RESULT_CAPTURE_DEFAULT,
        ENABLE_RESULT_CAPTURE_FINAL,
        default_enable_result_capture,
        enable_result_capture,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_RESULT_READ_FIELD,
        ENABLE_RESULT_READ_DEFAULT,
        ENABLE_RESULT_READ_FINAL,
        default_enable_result_read,
        enable_result_read,
    )?;
    register_field(
        &registration,
        context,
        EDIT_MODE_FIELD,
        EDIT_MODE_DEFAULT,
        EDIT_MODE_FINAL,
        default_edit_mode,
        edit_mode,
    )?;
    register_field(
        &registration,
        context,
        EDIT_RULES_FIELD,
        EDIT_RULES_DEFAULT,
        EDIT_RULES_FINAL,
        default_edit_rules,
        edit_rules,
    )?;
    registration.register_session_field::<EditMode>(
        EDIT_MODE_FIELD,
        config::encode_edit_mode,
        config::validate_stored_edit_mode,
    )?;
    registration.register_session_field::<Vec<EditRule>>(
        EDIT_RULES_FIELD,
        config::encode_edit_rules,
        config::validate_stored_edit_rules,
    )?;
    register_field(
        &registration,
        context,
        FILE_POLICY_FIELD,
        FILE_POLICY_DEFAULT,
        FILE_POLICY_FINAL,
        default_file_policy,
        file_policy,
    )?;
    register_field(
        &registration, context, VIRTUAL_FILES_FIELD, VIRTUAL_FILES_DEFAULT,
        VIRTUAL_FILES_FINAL, default_virtual_files, virtual_files,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
        ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
        ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
        default_enable_builtin_subagent_tool,
        enable_builtin_subagent_tool,
    )?;
    register_field(
        &registration,
        context,
        ENABLE_CUSTOM_SUBAGENT_FIELD,
        ENABLE_CUSTOM_SUBAGENT_DEFAULT,
        ENABLE_CUSTOM_SUBAGENT_FINAL,
        default_enable_custom_subagent,
        enable_custom_subagent,
    )?;

    register_presentations(&registration)?;
    register_presentation_hook(
        scope,
        Arc::clone(&registry),
        registration.clone(),
    )?;

    Ok(OwnerBindings {
        registry,
        registration,
        context: Arc::new(copy_context(context)),
    })
}

fn declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        "tool_runtime",
        NAMESPACE,
        "tool_runtime.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            field_declaration(
                WORKSPACE_ROOT_FIELD,
                WORKSPACE_ROOT_PATH,
                WORKSPACE_ROOT_FINAL,
                WORKSPACE_ROOT_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                DEFAULT_TIMEOUT_MS_FIELD,
                DEFAULT_TIMEOUT_MS_PATH,
                DEFAULT_TIMEOUT_MS_FINAL,
                DEFAULT_TIMEOUT_MS_DEFAULT,
                FieldAbsent::DefaultFact,
            )
            .with_scope(FieldScope::Workspace),
            field_declaration(
                BGTASK_AUTO_AFTER_MS_FIELD,
                BGTASK_AUTO_AFTER_MS_PATH,
                BGTASK_AUTO_AFTER_MS_FINAL,
                BGTASK_AUTO_AFTER_MS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                BGTASK_WAKE_DELAY_MS_FIELD,
                BGTASK_WAKE_DELAY_MS_PATH,
                BGTASK_WAKE_DELAY_MS_FINAL,
                BGTASK_WAKE_DELAY_MS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                MAX_OUTPUT_CHARS_FIELD,
                MAX_OUTPUT_CHARS_PATH,
                MAX_OUTPUT_CHARS_FINAL,
                MAX_OUTPUT_CHARS_DEFAULT,
                FieldAbsent::DefaultFact,
            )
            .with_scope(FieldScope::Workspace),
            field_declaration(
                DEFAULT_READ_CHARS_FIELD,
                DEFAULT_READ_CHARS_PATH,
                DEFAULT_READ_CHARS_FINAL,
                DEFAULT_READ_CHARS_DEFAULT,
                FieldAbsent::DefaultFact,
            )
            .with_scope(FieldScope::Workspace),
            field_declaration(
                MAX_PARALLEL_CALLS_FIELD,
                MAX_PARALLEL_CALLS_PATH,
                MAX_PARALLEL_CALLS_FINAL,
                MAX_PARALLEL_CALLS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_BUILTIN_FS_FIELD,
                ENABLE_BUILTIN_FS_PATH,
                ENABLE_BUILTIN_FS_FINAL,
                ENABLE_BUILTIN_FS_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_BGTASK_FIELD,
                ENABLE_BGTASK_PATH,
                ENABLE_BGTASK_FINAL,
                ENABLE_BGTASK_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_DYNAMIC_TOOL_FIELD,
                ENABLE_DYNAMIC_TOOL_PATH,
                ENABLE_DYNAMIC_TOOL_FINAL,
                ENABLE_DYNAMIC_TOOL_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD,
                DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PATH,
                DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FINAL,
                DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_RESULT_CAPTURE_FIELD,
                ENABLE_RESULT_CAPTURE_PATH,
                ENABLE_RESULT_CAPTURE_FINAL,
                ENABLE_RESULT_CAPTURE_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_RESULT_READ_FIELD,
                ENABLE_RESULT_READ_PATH,
                ENABLE_RESULT_READ_FINAL,
                ENABLE_RESULT_READ_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            FieldDeclaration::new(
                EDIT_MODE_FIELD,
                EDIT_MODE_PATH,
                EDIT_MODE_FINAL.id(),
                Some(EDIT_MODE_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NewSession,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_scope(FieldScope::Workspace),
            FieldDeclaration::new(
                EDIT_RULES_FIELD,
                EDIT_RULES_PATH,
                EDIT_RULES_FINAL.id(),
                Some(EDIT_RULES_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NewSession,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_scope(FieldScope::Workspace),
            field_declaration(
                FILE_POLICY_FIELD,
                FILE_POLICY_PATH,
                FILE_POLICY_FINAL,
                FILE_POLICY_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                VIRTUAL_FILES_FIELD, VIRTUAL_FILES_PATH, VIRTUAL_FILES_FINAL,
                VIRTUAL_FILES_DEFAULT, FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
                ENABLE_BUILTIN_SUBAGENT_TOOL_PATH,
                ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
                ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
            field_declaration(
                ENABLE_CUSTOM_SUBAGENT_FIELD,
                ENABLE_CUSTOM_SUBAGENT_PATH,
                ENABLE_CUSTOM_SUBAGENT_FINAL,
                ENABLE_CUSTOM_SUBAGENT_DEFAULT,
                FieldAbsent::DefaultFact,
            ),
        ],
    )
}

pub(crate) fn field_declaration<T>(
    key: FieldKey,
    path: FieldPath,
    final_fact: FactKey<T>,
    default_fact: FactKey<T>,
    absent: FieldAbsent,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_fact.id(),
        Some(default_fact.id()),
        absent,
        FieldNull::Reject,
        ApplyTiming::NextUse,
        None,
        DisclosurePolicy::OwnerSafeProjection,
        PersistenceSensitivity::Ordinary,
    )
}

pub(crate) fn register_field<T: Send + Sync + 'static>(
    registration: &OwnerRegistration,
    context: &ConfigResolutionContext,
    field: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
    default_compute: Compute<T>,
    final_compute: Compute<T>,
) -> CoreResult<()> {
    registration.register_fact(FactDeclaration::new(
        default_fact,
        copy_context(context),
        [],
        [],
        default_compute,
    ))?;
    registration.register_fact(FactDeclaration::new(
        final_fact,
        copy_context(context),
        [field],
        [InputDeclaration::required(default_fact)],
        final_compute,
    ))
}

pub(crate) fn copy_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(PathBuf::from))
}

fn register_presentations(registration: &OwnerRegistration) -> CoreResult<()> {
    register_presentation(
        registration,
        WORKSPACE_ROOT_PRESENTATION,
        "set the workspace boundary for file and command access",
        Some(WORKSPACE_ROOT_GUIDE),
        Some(InputSyntax::SuggestedString {
            rule: "nonempty path without NUL; leading ~ expands using the configured home",
            completion: ValueCompletion::DirectoryPaths,
        }),
        WORKSPACE_ROOT_FIELD,
        WORKSPACE_ROOT_DEFAULT,
        WORKSPACE_ROOT_FINAL,
    )?;
    register_presentation(
        registration,
        DEFAULT_TIMEOUT_MS_PRESENTATION,
        "limit the duration of each tool call",
        Some(DURATION_GUIDE),
        Some(TIMEOUT_SYNTAX),
        DEFAULT_TIMEOUT_MS_FIELD,
        DEFAULT_TIMEOUT_MS_DEFAULT,
        DEFAULT_TIMEOUT_MS_FINAL,
    )?;
    register_presentation(
        registration,
        BGTASK_AUTO_AFTER_MS_PRESENTATION,
        "move long-running tool calls to background execution after this delay",
        Some(DURATION_GUIDE),
        Some(DURATION_SYNTAX),
        BGTASK_AUTO_AFTER_MS_FIELD,
        BGTASK_AUTO_AFTER_MS_DEFAULT,
        BGTASK_AUTO_AFTER_MS_FINAL,
    )?;
    register_presentation(
        registration,
        BGTASK_WAKE_DELAY_MS_PRESENTATION,
        "wait for quiet before waking an owner for background task completion",
        Some(DURATION_GUIDE),
        Some(DURATION_SYNTAX),
        BGTASK_WAKE_DELAY_MS_FIELD,
        BGTASK_WAKE_DELAY_MS_DEFAULT,
        BGTASK_WAKE_DELAY_MS_FINAL,
    )?;
    register_presentation(
        registration,
        MAX_OUTPUT_CHARS_PRESENTATION,
        "limit returned output characters for each tool call",
        Some(MAX_OUTPUT_CHARS_GUIDE),
        Some(OUTPUT_SYNTAX),
        MAX_OUTPUT_CHARS_FIELD,
        MAX_OUTPUT_CHARS_DEFAULT,
        MAX_OUTPUT_CHARS_FINAL,
    )?;
    register_presentation(
        registration,
        DEFAULT_READ_CHARS_PRESENTATION,
        "set the default whole-file read character budget when no explicit selector is given",
        Some(DEFAULT_READ_CHARS_GUIDE),
        Some(DEFAULT_READ_SYNTAX),
        DEFAULT_READ_CHARS_FIELD,
        DEFAULT_READ_CHARS_DEFAULT,
        DEFAULT_READ_CHARS_FINAL,
    )?;
    register_presentation(
        registration,
        MAX_PARALLEL_CALLS_PRESENTATION,
        "limit concurrent tool calls in a batch",
        None,
        Some(InputSyntax::Integer(&IntegerSyntax { min: Some(1), max: None, rule: None })),
        MAX_PARALLEL_CALLS_FIELD,
        MAX_PARALLEL_CALLS_DEFAULT,
        MAX_PARALLEL_CALLS_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_BUILTIN_FS_PRESENTATION,
        "enable built-in file reading, writing, and editing",
        Some(ENABLE_BUILTIN_FS_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_BUILTIN_FS_FIELD,
        ENABLE_BUILTIN_FS_DEFAULT,
        ENABLE_BUILTIN_FS_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_BGTASK_PRESENTATION,
        "allow moving long-running tool calls to background execution",
        Some(ENABLE_BGTASK_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_BGTASK_FIELD,
        ENABLE_BGTASK_DEFAULT,
        ENABLE_BGTASK_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_DYNAMIC_TOOL_PRESENTATION,
        "enable the dynamic_tool bridge for overlay-added tools",
        Some(ENABLE_DYNAMIC_TOOL_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_DYNAMIC_TOOL_FIELD,
        ENABLE_DYNAMIC_TOOL_DEFAULT,
        ENABLE_DYNAMIC_TOOL_FINAL,
    )?;
    register_presentation(
        registration,
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PRESENTATION,
        "reject dynamic_tool calls when the target tool is already available natively",
        Some(DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_GUIDE),
        Some(InputSyntax::Bool),
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD,
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_DEFAULT,
        DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_RESULT_CAPTURE_PRESENTATION,
        "capture oversized tool results as artifact references",
        Some(ENABLE_RESULT_CAPTURE_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_RESULT_CAPTURE_FIELD,
        ENABLE_RESULT_CAPTURE_DEFAULT,
        ENABLE_RESULT_CAPTURE_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_RESULT_READ_PRESENTATION,
        "allow reading captured artifact results",
        Some(ENABLE_RESULT_READ_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_RESULT_READ_FIELD,
        ENABLE_RESULT_READ_DEFAULT,
        ENABLE_RESULT_READ_FINAL,
    )?;
    register_presentation(
        registration,
        EDIT_MODE_PRESENTATION,
        "select the default edit tool grammar captured for new sessions",
        Some(EDIT_SELECTION_GUIDE),
        Some(InputSyntax::Enum(EDIT_MODE_SYNTAX)),
        EDIT_MODE_FIELD,
        EDIT_MODE_DEFAULT,
        EDIT_MODE_FINAL,
    )?;
    register_presentation(
        registration,
        EDIT_RULES_PRESENTATION,
        "override the edit tool grammar by ordered selector rules",
        Some(EDIT_SELECTION_GUIDE),
        Some(EDIT_RULES_SYNTAX),
        EDIT_RULES_FIELD,
        EDIT_RULES_DEFAULT,
        EDIT_RULES_FINAL,
    )?;
    register_presentation(
        registration,
        FILE_POLICY_PRESENTATION,
        "allow, deny, or ask file operations by ordered rule",
        Some(FILE_POLICY_GUIDE),
        Some(FILE_POLICY_SYNTAX),
        FILE_POLICY_FIELD,
        FILE_POLICY_DEFAULT,
        FILE_POLICY_FINAL,
    )?;
    register_presentation_with_guide_sources(
        registration,
        VIRTUAL_FILES_PRESENTATION,
        "allow, deny, or ask virtual file operations by ordered rule",
        Some(VIRTUAL_FILES_GUIDE),
        VIRTUAL_FILES_GUIDE_SOURCES,
        Some(VIRTUAL_FILES_SYNTAX),
        VIRTUAL_FILES_FIELD,
        VIRTUAL_FILES_DEFAULT,
        VIRTUAL_FILES_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION,
        "enable spawning configured subagents",
        Some(SUBAGENT_TOOLS_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
        ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
        ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
    )?;
    register_presentation(
        registration,
        ENABLE_CUSTOM_SUBAGENT_PRESENTATION,
        "enable custom subagent model and prompt overrides",
        Some(SUBAGENT_TOOLS_GUIDE),
        Some(InputSyntax::Bool),
        ENABLE_CUSTOM_SUBAGENT_FIELD,
        ENABLE_CUSTOM_SUBAGENT_DEFAULT,
        ENABLE_CUSTOM_SUBAGENT_FINAL,
    )
}

pub(crate) fn register_presentation<T>(
    registration: &OwnerRegistration,
    key: PresentationKey,
    description: &'static str,
    guide: Option<&'static str>,
    syntax: Option<InputSyntax>,
    field: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
) -> CoreResult<()> {
    register_presentation_with_guide_sources(
        registration,
        key,
        description,
        guide,
        &[],
        syntax,
        field,
        default_fact,
        final_fact,
    )
}

fn register_presentation_with_guide_sources<T>(
    registration: &OwnerRegistration,
    key: PresentationKey,
    description: &'static str,
    guide: Option<&'static str>,
    guide_sources: &'static [GuideSource],
    syntax: Option<InputSyntax>,
    field: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
) -> CoreResult<()> {
    let declaration = PresentationDeclaration::new(
        key,
        description,
        [default_fact.id(), final_fact.id()],
        [field],
    );
    let declaration = match guide {
        Some(guide) => declaration.with_guide(guide),
        None => declaration,
    };
    let declaration = if guide_sources.is_empty() {
        declaration
    } else {
        declaration.with_guide_sources(guide_sources)
    };
    let declaration = match syntax {
        Some(syntax) => declaration.with_syntax(syntax),
        None => declaration,
    };
    registration.register_presentation(declaration)
}

fn register_presentation_hook(
    scope: &Scope,
    registry: Arc<BindingRegistry>,
    owner: OwnerRegistration,
) -> CoreResult<()> {
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
        move |_scope, batch: &mut PresentationBatch| {
            let registry = Arc::clone(&registry);
            let owner = owner.clone();
            Box::pin(async move {
                registry
                    .verify()
                    .map_err(|error| CoreError::Config(error.diagnostic(NAMESPACE).to_string()))?;
                batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                    present(payload, &owner)
                })?;
                Ok(HookOutcome::Continue)
            })
        },
    )
}

fn present(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let selected = *payload.request().metadata.key();
    if selected == WORKSPACE_ROOT_PRESENTATION {
        return project_field(
            payload,
            owner,
            WORKSPACE_ROOT_PRESENTATION,
            WORKSPACE_ROOT_FIELD,
            WORKSPACE_ROOT_DEFAULT,
            WORKSPACE_ROOT_FINAL,
            project_path,
        );
    }
    if selected == DEFAULT_TIMEOUT_MS_PRESENTATION {
        return project_field(
            payload,
            owner,
            DEFAULT_TIMEOUT_MS_PRESENTATION,
            DEFAULT_TIMEOUT_MS_FIELD,
            DEFAULT_TIMEOUT_MS_DEFAULT,
            DEFAULT_TIMEOUT_MS_FINAL,
            project_u64,
        );
    }
    if selected == BGTASK_AUTO_AFTER_MS_PRESENTATION {
        return project_field(
            payload,
            owner,
            BGTASK_AUTO_AFTER_MS_PRESENTATION,
            BGTASK_AUTO_AFTER_MS_FIELD,
            BGTASK_AUTO_AFTER_MS_DEFAULT,
            BGTASK_AUTO_AFTER_MS_FINAL,
            project_u64,
        );
    }
    if selected == BGTASK_WAKE_DELAY_MS_PRESENTATION {
        return project_field(
            payload,
            owner,
            BGTASK_WAKE_DELAY_MS_PRESENTATION,
            BGTASK_WAKE_DELAY_MS_FIELD,
            BGTASK_WAKE_DELAY_MS_DEFAULT,
            BGTASK_WAKE_DELAY_MS_FINAL,
            project_u64,
        );
    }
    if selected == MAX_OUTPUT_CHARS_PRESENTATION {
        return project_field(
            payload,
            owner,
            MAX_OUTPUT_CHARS_PRESENTATION,
            MAX_OUTPUT_CHARS_FIELD,
            MAX_OUTPUT_CHARS_DEFAULT,
            MAX_OUTPUT_CHARS_FINAL,
            project_usize,
        );
    }
    if selected == DEFAULT_READ_CHARS_PRESENTATION {
        return project_field(
            payload,
            owner,
            DEFAULT_READ_CHARS_PRESENTATION,
            DEFAULT_READ_CHARS_FIELD,
            DEFAULT_READ_CHARS_DEFAULT,
            DEFAULT_READ_CHARS_FINAL,
            project_usize,
        );
    }
    if selected == MAX_PARALLEL_CALLS_PRESENTATION {
        return project_field(
            payload,
            owner,
            MAX_PARALLEL_CALLS_PRESENTATION,
            MAX_PARALLEL_CALLS_FIELD,
            MAX_PARALLEL_CALLS_DEFAULT,
            MAX_PARALLEL_CALLS_FINAL,
            project_usize,
        );
    }
    if selected == ENABLE_BUILTIN_FS_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_BUILTIN_FS_PRESENTATION,
            ENABLE_BUILTIN_FS_FIELD,
            ENABLE_BUILTIN_FS_DEFAULT,
            ENABLE_BUILTIN_FS_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_BGTASK_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_BGTASK_PRESENTATION,
            ENABLE_BGTASK_FIELD,
            ENABLE_BGTASK_DEFAULT,
            ENABLE_BGTASK_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_DYNAMIC_TOOL_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_DYNAMIC_TOOL_PRESENTATION,
            ENABLE_DYNAMIC_TOOL_FIELD,
            ENABLE_DYNAMIC_TOOL_DEFAULT,
            ENABLE_DYNAMIC_TOOL_FINAL,
            project_bool,
        );
    }
    if selected == DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PRESENTATION {
        return project_field(
            payload,
            owner,
            DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_PRESENTATION,
            DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD,
            DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_DEFAULT,
            DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_RESULT_CAPTURE_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_RESULT_CAPTURE_PRESENTATION,
            ENABLE_RESULT_CAPTURE_FIELD,
            ENABLE_RESULT_CAPTURE_DEFAULT,
            ENABLE_RESULT_CAPTURE_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_RESULT_READ_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_RESULT_READ_PRESENTATION,
            ENABLE_RESULT_READ_FIELD,
            ENABLE_RESULT_READ_DEFAULT,
            ENABLE_RESULT_READ_FINAL,
            project_bool,
        );
    }
    if selected == EDIT_MODE_PRESENTATION {
        return project_field_with_apply(
            payload,
            owner,
            EDIT_MODE_PRESENTATION,
            EDIT_MODE_FIELD,
            EDIT_MODE_DEFAULT,
            EDIT_MODE_FINAL,
            project_edit_mode,
            ApplyTiming::NewSession,
        );
    }
    if selected == EDIT_RULES_PRESENTATION {
        return project_field_with_apply(
            payload,
            owner,
            EDIT_RULES_PRESENTATION,
            EDIT_RULES_FIELD,
            EDIT_RULES_DEFAULT,
            EDIT_RULES_FINAL,
            project_edit_rules,
            ApplyTiming::NewSession,
        );
    }
    if selected == FILE_POLICY_PRESENTATION {
        return project_field(
            payload,
            owner,
            FILE_POLICY_PRESENTATION,
            FILE_POLICY_FIELD,
            FILE_POLICY_DEFAULT,
            FILE_POLICY_FINAL,
            project_file_rules,
        );
    }
    if selected == VIRTUAL_FILES_PRESENTATION {
        return project_field(
            payload, owner, VIRTUAL_FILES_PRESENTATION, VIRTUAL_FILES_FIELD,
            VIRTUAL_FILES_DEFAULT, VIRTUAL_FILES_FINAL, project_virtual_rules,
        );
    }
    if selected == ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_BUILTIN_SUBAGENT_TOOL_PRESENTATION,
            ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
            ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
            ENABLE_BUILTIN_SUBAGENT_TOOL_FINAL,
            project_bool,
        );
    }
    if selected == ENABLE_CUSTOM_SUBAGENT_PRESENTATION {
        return project_field(
            payload,
            owner,
            ENABLE_CUSTOM_SUBAGENT_PRESENTATION,
            ENABLE_CUSTOM_SUBAGENT_FIELD,
            ENABLE_CUSTOM_SUBAGENT_DEFAULT,
            ENABLE_CUSTOM_SUBAGENT_FINAL,
            project_bool,
        );
    }
    Ok(())
}

pub(crate) fn project_field<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    field_key: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
    project: fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    let apply = if payload.request().metadata.restart_paths().is_empty() {
        ApplyTiming::NextUse
    } else {
        ApplyTiming::Restart
    };
    project_field_with_apply(
        payload,
        owner,
        key,
        field_key,
        default_fact,
        final_fact,
        project,
        apply,
    )
}

pub(crate) fn project_field_with_apply<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    field_key: FieldKey,
    default_fact: FactKey<T>,
    final_fact: FactKey<T>,
    project: fn(&T) -> SafeDisplayValue,
    apply: ApplyTiming,
) -> CoreResult<()> {
    if payload.is_default_only() {
        if let Some(default) = payload.evaluation(owner, &key, &default_fact)? {
            payload.push(
                owner,
                PresentationRow::default_only(key, Some(project(default.as_ref()))),
            )?;
        }
        return Ok(());
    }
    let Some(effective) = payload.evaluation(owner, &key, &final_fact)? else {
        return Ok(());
    };
    let Some(default) = payload.evaluation(owner, &key, &default_fact)? else {
        return Ok(());
    };
    let source = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| *field.key() == field_key)
        .map_or(Disclosure::Withheld, |field| payload.evidence().source(field));
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(Some(project(default.as_ref()))),
            Disclosure::Known(project(effective.as_ref())),
            Disclosure::Known(apply),
            source,
        ),
    )?;
    Ok(())
}

fn project_path(value: &PathBuf) -> SafeDisplayValue {
    SafeDisplayValue::string(value.to_string_lossy().into_owned())
}

fn project_u64(value: &u64) -> SafeDisplayValue {
    SafeDisplayValue::integer(*value)
}

fn project_usize(value: &usize) -> SafeDisplayValue {
    SafeDisplayValue::integer(*value as u64)
}

fn project_bool(value: &bool) -> SafeDisplayValue {
    SafeDisplayValue::boolean(*value)
}

fn project_edit_mode(value: &EditMode) -> SafeDisplayValue {
    SafeDisplayValue::string(value.as_str())
}

fn project_edit_rules(value: &Vec<EditRule>) -> SafeDisplayValue {
    SafeDisplayValue::array(value.iter().map(project_edit_rule).collect())
}

fn project_edit_rule(rule: &EditRule) -> SafeDisplayValue {
    let selector = |selector: &Option<String>| match selector {
        Some(value) => SafeDisplayValue::string(value.clone()),
        None => SafeDisplayValue::absent(),
    };
    SafeDisplayValue::inline_table(vec![
        (
            "mode".to_string(),
            SafeDisplayValue::string(rule.mode.as_str()),
        ),
        ("agent".to_string(), selector(&rule.agent)),
        ("role".to_string(), selector(&rule.role)),
        ("provider".to_string(), selector(&rule.provider)),
        ("model".to_string(), selector(&rule.model)),
        ("thinking_level".to_string(), selector(&rule.thinking_level)),
    ])
}

fn project_file_rules(value: &Vec<FileRule>) -> SafeDisplayValue {
    SafeDisplayValue::array(value.iter().map(project_file_rule).collect())
}

fn project_file_rule(rule: &FileRule) -> SafeDisplayValue {
    let operation = match &rule.operation {
        Some(operation) => SafeDisplayValue::string(config::file_operation_name(operation)),
        None => SafeDisplayValue::absent(),
    };
    SafeDisplayValue::inline_table(vec![
        (
            "path".to_string(),
            SafeDisplayValue::string(rule.path.to_string_lossy().into_owned()),
        ),
        ("operation".to_string(), operation),
        (
            "recursive".to_string(),
            SafeDisplayValue::boolean(rule.recursive),
        ),
        (
            "action".to_string(),
            SafeDisplayValue::string(config::file_action_name(&rule.action)),
        ),
    ])
}

fn project_virtual_rules(value: &Vec<VirtualFileRule>) -> SafeDisplayValue {
    SafeDisplayValue::array(value.iter().map(|rule| {
        let operation = match &rule.operation {
            Some(operation) => SafeDisplayValue::string(config::file_operation_name(operation)),
            None => SafeDisplayValue::absent(),
        };
        SafeDisplayValue::inline_table(vec![
            ("path".to_string(), SafeDisplayValue::string(rule.path.clone())),
            ("operation".to_string(), operation),
            ("action".to_string(), SafeDisplayValue::string(config::file_action_name(&rule.action))),
        ])
    }).collect())
}

fn default_workspace_root(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<PathBuf> {
    Ok(ToolRuntimeConfig::default().workspace_root)
}


fn compute_default_timeout_ms(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<u64> {
    Ok(ToolRuntimeConfig::default().default_timeout_ms)
}

fn compute_default_bgtask_auto_after_ms(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    Ok(ToolRuntimeConfig::default().bgtask_auto_after_ms)
}

fn compute_default_bgtask_wake_delay_ms(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    Ok(ToolRuntimeConfig::default().bgtask_wake_delay_ms)
}

fn default_max_output_chars(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
    Ok(ToolRuntimeConfig::default().max_output_chars)
}

fn default_default_read_chars(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
    Ok(ToolRuntimeConfig::default().default_read_chars)
}

fn default_max_parallel_calls(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
    Ok(ToolRuntimeConfig::default().max_parallel_calls)
}

fn default_enable_builtin_fs(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_builtin_fs)
}

fn default_enable_bgtask(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_bgtask)
}

fn default_enable_dynamic_tool(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_dynamic_tool)
}

fn default_disable_dynamic_tool_when_native_available(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().disable_dynamic_tool_when_native_available)
}

fn default_enable_result_capture(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_result_capture)
}

fn default_enable_result_read(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_result_read)
}

fn default_edit_mode(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<EditMode> {
    Ok(ToolRuntimeConfig::default().edit_mode)
}

fn default_edit_rules(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<EditRule>> {
    Ok(ToolRuntimeConfig::default().edit_rules)
}

fn default_file_policy(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<FileRule>> {
    Ok(ToolRuntimeConfig::default().file_policy)
}

fn default_virtual_files(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<VirtualFileRule>> {
    Ok(ToolRuntimeConfig::default().virtual_files)
}

fn default_enable_builtin_subagent_tool(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_builtin_subagent_tool)
}

fn default_enable_custom_subagent(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
    Ok(ToolRuntimeConfig::default().enable_custom_subagent)
}

fn workspace_root(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    resolve_field(
        candidate,
        inputs,
        &WORKSPACE_ROOT_FIELD,
        &WORKSPACE_ROOT_DEFAULT,
        resolve_workspace_root,
    )
}

fn default_timeout_ms(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    resolve_field(
        candidate,
        inputs,
        &DEFAULT_TIMEOUT_MS_FIELD,
        &DEFAULT_TIMEOUT_MS_DEFAULT,
        resolve_default_timeout_ms,
    )
}

fn bgtask_auto_after_ms(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    resolve_field(
        candidate,
        inputs,
        &BGTASK_AUTO_AFTER_MS_FIELD,
        &BGTASK_AUTO_AFTER_MS_DEFAULT,
        resolve_bgtask_auto_after_ms,
    )
}

fn bgtask_wake_delay_ms(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<u64> {
    resolve_field(
        candidate,
        inputs,
        &BGTASK_WAKE_DELAY_MS_FIELD,
        &BGTASK_WAKE_DELAY_MS_DEFAULT,
        resolve_bgtask_wake_delay_ms,
    )
}

fn max_output_chars(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    resolve_field(
        candidate,
        inputs,
        &MAX_OUTPUT_CHARS_FIELD,
        &MAX_OUTPUT_CHARS_DEFAULT,
        resolve_max_output_chars,
    )
}

fn default_read_chars(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    resolve_field(
        candidate,
        inputs,
        &DEFAULT_READ_CHARS_FIELD,
        &DEFAULT_READ_CHARS_DEFAULT,
        resolve_default_read_chars,
    )
}

fn max_parallel_calls(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<usize> {
    resolve_field(
        candidate,
        inputs,
        &MAX_PARALLEL_CALLS_FIELD,
        &MAX_PARALLEL_CALLS_DEFAULT,
        parse_usize,
    )
}

fn enable_builtin_fs(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_BUILTIN_FS_FIELD,
        &ENABLE_BUILTIN_FS_DEFAULT,
        parse_bool,
    )
}

fn enable_bgtask(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_BGTASK_FIELD,
        &ENABLE_BGTASK_DEFAULT,
        parse_bool,
    )
}

fn enable_dynamic_tool(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_DYNAMIC_TOOL_FIELD,
        &ENABLE_DYNAMIC_TOOL_DEFAULT,
        parse_bool,
    )
}

fn disable_dynamic_tool_when_native_available(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_FIELD,
        &DISABLE_DYNAMIC_TOOL_WHEN_NATIVE_AVAILABLE_DEFAULT,
        parse_bool,
    )
}

fn enable_result_capture(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_RESULT_CAPTURE_FIELD,
        &ENABLE_RESULT_CAPTURE_DEFAULT,
        parse_bool,
    )
}

fn enable_result_read(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_RESULT_READ_FIELD,
        &ENABLE_RESULT_READ_DEFAULT,
        parse_bool,
    )
}

fn edit_mode(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<EditMode> {
    resolve_field(
        candidate,
        inputs,
        &EDIT_MODE_FIELD,
        &EDIT_MODE_DEFAULT,
        config::parse_edit_mode,
    )
}

fn edit_rules(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<EditRule>> {
    resolve_field(
        candidate,
        inputs,
        &EDIT_RULES_FIELD,
        &EDIT_RULES_DEFAULT,
        config::parse_edit_rules,
    )
}

fn file_policy(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<FileRule>> {
    resolve_field(
        candidate,
        inputs,
        &FILE_POLICY_FIELD,
        &FILE_POLICY_DEFAULT,
        config::parse_file_policy,
    )
}

fn virtual_files(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<Vec<VirtualFileRule>> {
    resolve_field(candidate, inputs, &VIRTUAL_FILES_FIELD, &VIRTUAL_FILES_DEFAULT, config::parse_virtual_files)
}

fn enable_builtin_subagent_tool(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_BUILTIN_SUBAGENT_TOOL_FIELD,
        &ENABLE_BUILTIN_SUBAGENT_TOOL_DEFAULT,
        parse_bool,
    )
}

fn enable_custom_subagent(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<bool> {
    resolve_field(
        candidate,
        inputs,
        &ENABLE_CUSTOM_SUBAGENT_FIELD,
        &ENABLE_CUSTOM_SUBAGENT_DEFAULT,
        parse_bool,
    )
}

enum RawField<'a> {
    SectionAbsent,
    Missing,
    Value(&'a Value),
}

enum ResolvedField<T> {
    SectionAbsent,
    Missing,
    Value(T),
}

pub(crate) fn resolve_field<T: Clone + Send + Sync + 'static>(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default_fact: &FactKey<T>,
    parse: fn(&Value, &ConfigResolutionContext, &'static str) -> Result<T, ConfigDiagnostic>,
) -> CoreResult<T> {
    let context = candidate.context();
    let value = candidate.with_raw_field(field, |document, path| {
        match raw_field(document, path)? {
            RawField::SectionAbsent => Ok(ResolvedField::SectionAbsent),
            RawField::Missing => Ok(ResolvedField::Missing),
            RawField::Value(value) => parse(value, context, field.name())
                .map(ResolvedField::Value)
                .map_err(|diagnostic| {
                    CoreError::Config(format!("{diagnostic} ({})", diagnostic.code()))
                }),
        }
    })?;
    match value {
        ResolvedField::SectionAbsent | ResolvedField::Missing => {
            inputs.get(default_fact).map(|value| value.as_ref().clone())
        }
        ResolvedField::Value(value) => Ok(value),
    }
}

const WORKSPACE_ROOT_GUIDANCE: &str =
    "use a path string; a leading '~' expands only when a home directory is configured";
const DURATION_GUIDANCE: &str =
    "use whole milliseconds or a duration string ending in 'ms', 's', 'm', 'h', or 'd'";

fn section_type_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "invalid_type",
        "configure the tool_runtime section as a table",
    )
}

fn unknown_field_diagnostic() -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        NAMESPACE,
        "",
        "unknown_field",
        "remove unknown keys from the tool_runtime section",
    )
}

fn field_type_diagnostic(field: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, "invalid_type", guidance)
}

fn check_section_shape_diagnostic(snapshot: &ConfigSnapshot) -> Result<(), ConfigDiagnostic> {
    let Some(section) = snapshot.raw_section(NAMESPACE) else {
        return Ok(());
    };
    let object = section.as_object().ok_or_else(section_type_diagnostic)?;
    if object
        .keys()
        .any(|key| !DECLARED_FIELDS.iter().any(|field| (*field).name() == key.as_str()))
    {
        return Err(unknown_field_diagnostic());
    }
    Ok(())
}

fn check_section_shape(snapshot: &ConfigSnapshot) -> CoreResult<()> {
    check_section_shape_diagnostic(snapshot)
        .map_err(|diagnostic| CoreError::Config(format!("{diagnostic} ({})", diagnostic.code())))
}

fn raw_field<'a>(document: &'a ConfigDocument, path: &FieldPath) -> CoreResult<RawField<'a>> {
    let mut segments = path.segments().iter();
    let Some(first) = segments.next() else {
        return Err(invalid_section());
    };
    let Some(mut value) = document.get(*first) else {
        return Ok(RawField::SectionAbsent);
    };
    for segment in segments {
        let Some(object) = value.as_object() else {
            return Err(invalid_section());
        };
        let Some(next) = object.get(*segment) else {
            return Ok(RawField::Missing);
        };
        value = next;
    }
    Ok(RawField::Value(value))
}

fn resolve_workspace_root(
    value: &Value,
    context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<PathBuf, ConfigDiagnostic> {
    config::resolve_workspace_root(value, context).map_err(|error| {
        ConfigDiagnostic::new(
            NAMESPACE,
            field,
            error.kind().code(),
            WORKSPACE_ROOT_GUIDANCE,
        )
    })
}

fn resolve_default_timeout_ms(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    config::resolve_default_timeout_ms(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), DURATION_GUIDANCE)
    })
}

fn resolve_bgtask_auto_after_ms(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    config::resolve_bgtask_auto_after_ms(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), DURATION_GUIDANCE)
    })
}

fn resolve_bgtask_wake_delay_ms(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<u64, ConfigDiagnostic> {
    config::resolve_bgtask_wake_delay_ms(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), DURATION_GUIDANCE)
    })
}

fn resolve_max_output_chars(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<usize, ConfigDiagnostic> {
    config::resolve_max_output_chars(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), "use a nonnegative integer or exact base-1000 count string")
    })
}

fn resolve_default_read_chars(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<usize, ConfigDiagnostic> {
    config::resolve_default_read_chars(value).map_err(|error| {
        ConfigDiagnostic::new(NAMESPACE, field, error.kind().code(), "use a nonnegative integer or exact base-1000 count string (default 8000; 0 disables the default cap)")
    })
}

fn parse_usize(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<usize, ConfigDiagnostic> {
    value
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| field_type_diagnostic(field, "use a non-negative integer"))
}

fn parse_bool(
    value: &Value,
    _context: &ConfigResolutionContext,
    field: &'static str,
) -> Result<bool, ConfigDiagnostic> {
    value
        .as_bool()
        .ok_or_else(|| field_type_diagnostic(field, "use true or false"))
}

fn invalid_section() -> CoreError {
    CoreError::Config(format!("invalid '{NAMESPACE}' configuration section"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::Scope;
    use serde_json::json;

    fn scope(section: Option<Value>) -> Scope {
        let mut document = ConfigDocument::new();
        if let Some(section) = section {
            document.insert(NAMESPACE.to_string(), section);
        }
        Scope::new_root(document)
    }

    fn owner(scope: &Scope) -> OwnerBindings {
        register(
            scope,
            &ConfigResolutionContext::new(Some(PathBuf::from("/home/user"))),
        )
        .expect("owner bindings register")
    }

    fn complete_section() -> Value {
        json!({
            "workspace_root": ".",
            "default_timeout_ms": 5_000,
            "bgtask_auto_after_ms": 120_000,
            "bgtask_wake_delay_ms": 5_000,
            "max_output_chars": 4_096,
            "max_parallel_calls": 4,
            "enable_builtin_fs": true,
            "enable_bgtask": true,
            "enable_dynamic_tool": true,
            "disable_dynamic_tool_when_native_available": true,
            "enable_result_capture": true,
            "enable_result_read": true,
            "edit_mode": "sloppy",
            "edit_rules": [],
            "file_policy": [],
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": false,
        })
    }

    #[test]
    fn owner_facts_preserve_absent_and_present_partial_defaults() {
        let absent_scope = scope(None);
        let owner = owner(&absent_scope);
        let defaults = owner
            .evaluate_snapshot(absent_scope.config())
            .expect("absent section resolves owner defaults");
        assert_eq!(defaults.workspace_root, PathBuf::from("."));
        assert_eq!(defaults.default_timeout_ms, 1_800_000);
        assert_eq!(defaults.bgtask_auto_after_ms, 120_000);
        assert_eq!(defaults.bgtask_wake_delay_ms, 5_000);
        assert_eq!(defaults.max_output_chars, 64 * 1024);
        assert_eq!(defaults.default_read_chars, 8_000);
        assert!(defaults.enable_builtin_fs);
        assert!(defaults.enable_bgtask);
        assert!(defaults.enable_dynamic_tool);
        assert!(defaults.enable_result_capture);
        assert!(defaults.enable_result_read);
        assert_eq!(defaults.edit_mode, EditMode::Sloppy);
        assert!(defaults.edit_rules.is_empty());
        assert!(defaults.file_policy.is_empty());
        assert!(!defaults.enable_custom_subagent);

        let partial_scope = scope(Some(complete_section()));
        let partial = owner
            .evaluate_snapshot(partial_scope.config())
            .expect("omitted fields fill defaults");
        assert!(!partial.enable_custom_subagent);

        let minimal_scope = scope(Some(json!({
            "bgtask_auto_after_ms": "2s",
            "enable_builtin_fs": false,
        })));
        let minimal = owner
            .evaluate_snapshot(minimal_scope.config())
            .expect("partial section fills every omitted default");
        assert_eq!(minimal.workspace_root, PathBuf::from("."));
        assert_eq!(minimal.default_timeout_ms, 1_800_000);
        assert_eq!(minimal.bgtask_auto_after_ms, 2_000);
        assert_eq!(minimal.bgtask_wake_delay_ms, 5_000);
        assert_eq!(minimal.max_output_chars, 64 * 1024);
        assert_eq!(minimal.default_read_chars, 8_000);
        assert_eq!(minimal.max_parallel_calls, 8);
        assert!(!minimal.enable_builtin_fs);
        assert!(minimal.enable_bgtask);
        assert!(minimal.enable_dynamic_tool);
        assert!(minimal.enable_result_capture);
        assert!(minimal.enable_result_read);
        assert_eq!(minimal.edit_mode, EditMode::Sloppy);
        assert!(minimal.edit_rules.is_empty());
        assert!(minimal.file_policy.is_empty());
        assert!(minimal.enable_builtin_subagent_tool);
        assert!(!minimal.enable_custom_subagent);

        for unknown in [
            json!({ "enable_builtin_fs": false, "unexpected": 1 }),
            json!({ "unexpected": 1 }),
        ] {
            let unknown_scope = scope(Some(unknown));
            assert!(owner.evaluate_snapshot(unknown_scope.config()).is_err());
        }

        let null_scope = scope(Some(Value::Null));
        assert!(owner.evaluate_snapshot(null_scope.config()).is_err());
    }

    #[test]
    fn owner_facts_reject_invalid_field_types_and_keep_existing_bounds() {
        let root_scope = scope(None);
        let owner = owner(&root_scope);
        for (field, invalid) in [
            ("workspace_root", json!(false)),
            ("default_timeout_ms", json!(-1)),
            ("bgtask_auto_after_ms", json!("1.5s")),
            ("bgtask_wake_delay_ms", json!(false)),
            ("max_output_chars", json!("not-a-size")),
            ("default_read_chars", json!(null)),
            ("default_read_chars", json!("8KiB")),
            ("default_read_chars", json!("8000")),
            ("max_parallel_calls", json!(1.5)),
            ("enable_builtin_fs", json!(1)),
            ("enable_bgtask", json!("true")),
            ("enable_dynamic_tool", json!(null)),
            ("enable_result_capture", json!(1)),
            ("enable_result_read", json!([])),
            ("enable_builtin_subagent_tool", json!("true")),
            ("enable_custom_subagent", json!(null)),
            ("edit_mode", json!(1)),
            ("edit_mode", json!("fuzzy")),
            ("edit_mode", json!(null)),
            ("edit_rules", json!({})),
            ("edit_rules", json!([1])),
            ("edit_rules", json!([{}])),
            ("edit_rules", json!([{ "mode": "fuzzy" }])),
            ("edit_rules", json!([{ "mode": "sloppy", "agent": "other" }])),
            ("edit_rules", json!([{ "mode": "sloppy", "agent": "*" }])),
            ("edit_rules", json!([{ "mode": "sloppy", "role": "" }])),
            ("edit_rules", json!([{ "mode": "sloppy", "thinking_level": "auto" }])),
            ("edit_rules", json!([{ "mode": "sloppy", "extra": 1 }])),
            ("file_policy", json!({})),
            ("file_policy", json!([1])),
            ("file_policy", json!([{ "path": "", "action": "allow" }])),
            ("file_policy", json!([{ "path": "a", "action": "permit" }])),
            ("file_policy", json!([{ "path": "a", "action": "allow", "extra": 1 }])),
        ] {
            let mut section = complete_section();
            section
                .as_object_mut()
                .expect("section object")
                .insert(field.to_string(), invalid);
            let candidate = scope(Some(section));
            assert!(
                owner.evaluate_snapshot(candidate.config()).is_err(),
                "invalid field type must reject: {field}"
            );
        }

        for (field, invalid) in [
            ("default_timeout_ms", json!("49ms")),
            ("max_output_chars", json!(255)),
            ("max_parallel_calls", json!(0)),
            ("workspace_root", json!("")),
        ] {
            let mut section = complete_section();
            section
                .as_object_mut()
                .expect("section object")
                .insert(field.to_string(), invalid);
            let candidate = scope(Some(section));
            let configuration = owner
                .evaluate_snapshot(candidate.config())
                .expect("typed conversion succeeds before owner bounds");
            assert!(
                configuration.validate().is_err(),
                "existing bounds must reject: {field}"
            );
        }
    }

    #[test]
    fn owner_facts_evaluate_optional_capability_flags() {
        let root_scope = scope(None);
        let owner = owner(&root_scope);
        let mut section = complete_section();
        let object = section.as_object_mut().expect("section object");
        object.insert("enable_bgtask".to_string(), json!(false));
        object.insert("enable_result_read".to_string(), json!(false));
        let candidate = scope(Some(section));
        let configuration = owner
            .evaluate_snapshot(candidate.config())
            .expect("flags evaluate");
        assert!(!configuration.enable_bgtask);
        assert!(configuration.enable_dynamic_tool);
        assert!(configuration.enable_result_capture);
        assert!(!configuration.enable_result_read);
        assert!(configuration.validate().is_ok());

        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        for name in [
            "tool_runtime.enable_bgtask",
            "tool_runtime.enable_dynamic_tool",
            "tool_runtime.disable_dynamic_tool_when_native_available",
            "tool_runtime.enable_result_capture",
            "tool_runtime.enable_result_read",
        ] {
            let item = metadata
                .iter()
                .find(|item| item.key().name() == name)
                .expect("flag metadata");
            assert!(!item.description().is_empty());
            assert!(item.guide().is_some_and(|guide| guide.contains("defaults to `true`")));
        }
    }

    #[test]
    fn owner_facts_convert_bgtask_durations_from_strings() {
        let root_scope = scope(None);
        let owner = owner(&root_scope);
        let mut section = complete_section();
        let object = section.as_object_mut().expect("section object");
        object.insert("bgtask_auto_after_ms".to_string(), json!("2s"));
        object.insert("bgtask_wake_delay_ms".to_string(), json!("250ms"));
        let candidate = scope(Some(section));
        let configuration = owner
            .evaluate_snapshot(candidate.config())
            .expect("duration strings resolve");
        assert_eq!(configuration.bgtask_auto_after_ms, 2_000);
        assert_eq!(configuration.bgtask_wake_delay_ms, 250);
        assert!(configuration.validate().is_ok());

        let mut invalid = complete_section();
        invalid
            .as_object_mut()
            .expect("section object")
            .insert("bgtask_wake_delay_ms".to_string(), json!("1ms2s"));
        let candidate = scope(Some(invalid));
        assert!(owner.evaluate_snapshot(candidate.config()).is_err());
    }

    #[test]
    fn policy_syntax_exposes_required_members_and_numeric_bounds() {
        // Spec: TOOL-API-02, TOOL-API-06, CQC-API-02
        let scope = scope(None);
        let owner = owner(&scope);
        let metadata = owner.registry.presentation_metadata().expect("verified metadata");
        for (name, required) in [
            ("tool_runtime.edit_rules", &["mode"][..]),
            ("tool_runtime.file_policy", &["path", "action"][..]),
            ("tool_runtime.virtual_files", &["path", "action"][..]),
        ] {
            let syntax = metadata.iter().find(|item| item.key().name() == name).unwrap().syntax();
            let Some(InputSyntax::Array(array)) = syntax else { panic!("expected array"); };
            let InputSyntax::Object(object) = array.items else { panic!("expected object"); };
            assert_eq!(object.unknown_fields, UnknownFields::Reject);
            assert_eq!(object.fields.iter().filter(|field| field.required).map(|field| field.name).collect::<Vec<_>>(), required);
        }
        let syntax = metadata.iter().find(|item| item.key().name() == "tool_runtime.default_timeout_ms").unwrap().syntax();
        let Some(InputSyntax::OneOf(one_of)) = syntax else { panic!("expected alternatives"); };
        assert!(matches!(one_of.alternatives[0], InputSyntax::Integer(IntegerSyntax { min: Some(50), .. })));
        assert!(matches!(one_of.alternatives[1], InputSyntax::ConstrainedString(_)));
    }

    #[test]
    fn dynamic_guides_declare_public_metadata_and_open_selectors() {
        // Spec: TOOL-API-06, CQC-API-02
        let scope = scope(None);
        let owner = owner(&scope);
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified metadata");
        let virtual_files = metadata
            .iter()
            .find(|item| item.key().name() == "tool_runtime.virtual_files")
            .expect("virtual files metadata");
        assert_eq!(
            virtual_files.guide_sources(),
            VIRTUAL_FILES_GUIDE_SOURCES
        );
        static EXPECTED: &[GuideSource] = &[GuideSource::VirtualPrefixes];
        assert_eq!(VIRTUAL_FILES_GUIDE_SOURCES, EXPECTED);
        assert!(virtual_files
            .guide()
            .is_some_and(|guide| guide.contains("public appendix")));
        let edit_rules = metadata
            .iter()
            .find(|item| item.key().name() == "tool_runtime.edit_rules")
            .expect("edit rules metadata");
        assert!(edit_rules.guide_sources().is_empty());
        let guide = edit_rules.guide().expect("edit rules guide");
        assert!(guide.contains("agent_runtime.roles"));
        assert!(guide.contains("/model ls"));
        assert!(guide.contains("open"));
    }

    #[test]
    fn w09_field_scope_declarations_opt_in_only_five_leaves() {
        use rcode_config_contract::FieldScope;
        use rcode_core::ConfigPath;

        let declaration = declaration();
        assert_eq!(declaration.fields.len(), 19);
        for field in &declaration.fields {
            let expected_workspace = matches!(
                field.key,
                DEFAULT_TIMEOUT_MS_FIELD
                    | MAX_OUTPUT_CHARS_FIELD
                    | DEFAULT_READ_CHARS_FIELD
                    | EDIT_MODE_FIELD
                    | EDIT_RULES_FIELD
            );
            assert_eq!(
                field.scope(),
                if expected_workspace {
                    FieldScope::Workspace
                } else {
                    FieldScope::Global
                },
                "{} scope",
                field.key.name()
            );
            assert_eq!(
                field.apply,
                if matches!(field.key, EDIT_MODE_FIELD | EDIT_RULES_FIELD) {
                    ApplyTiming::NewSession
                } else {
                    ApplyTiming::NextUse
                }
            );
        }
        assert_eq!(
            field_declaration::<usize>(
                MAX_PARALLEL_CALLS_FIELD,
                MAX_PARALLEL_CALLS_PATH,
                MAX_PARALLEL_CALLS_DEFAULT,
                MAX_PARALLEL_CALLS_DEFAULT,
                FieldAbsent::DefaultFact,
            )
            .scope(),
            FieldScope::Global
        );

        let scope = scope(None);
        let owner = owner(&scope);
        let graph = owner.verify().expect("verified binding graph");
        let workspace_paths: Vec<ConfigPath> = [
            "edit_mode",
            "edit_rules",
            "default_timeout_ms",
            "max_output_chars",
            "default_read_chars",
        ]
        .into_iter()
        .map(|leaf| ConfigPath::new(["tool_runtime", leaf]).expect("valid path"))
        .collect();
        for field in &declaration.fields {
            let path = ConfigPath::new(["tool_runtime", field.key.name()]).expect("valid path");
            let expected = if workspace_paths.contains(&path) {
                Some(FieldScope::Workspace)
            } else {
                Some(FieldScope::Global)
            };
            assert_eq!(graph.field_scope(&path), expected, "{}", field.key.name());
        }
        assert_eq!(
            graph.field_scope(&ConfigPath::new(["tool_runtime"]).expect("prefix")),
            None
        );
    }

    #[test]
    fn edit_session_fields_are_new_session_and_other_fields_are_next_use() {
        let declaration = declaration();
        assert_eq!(declaration.fields.len(), 19);
        assert_eq!(declaration.partial_section, PartialSection::FillFieldDefaults);
        assert_eq!(declaration.unknown_fields, UnknownFields::Reject);
        assert!(declaration.fields.iter().all(|field| {
            let expected_apply = if field.key == EDIT_MODE_FIELD || field.key == EDIT_RULES_FIELD {
                ApplyTiming::NewSession
            } else {
                ApplyTiming::NextUse
            };
            let expected_scope = if matches!(
                field.key,
                DEFAULT_TIMEOUT_MS_FIELD
                    | MAX_OUTPUT_CHARS_FIELD
                    | DEFAULT_READ_CHARS_FIELD
                    | EDIT_MODE_FIELD
                    | EDIT_RULES_FIELD
            ) {
                FieldScope::Workspace
            } else {
                FieldScope::Global
            };
            field.absent == FieldAbsent::DefaultFact
                && field.scope() == expected_scope
                && field.disclosure == DisclosurePolicy::OwnerSafeProjection
                && field.persistence_sensitivity == PersistenceSensitivity::Ordinary
                && field.apply == expected_apply
                && field.restart.is_none()
        }));

        let scope = scope(None);
        let owner = owner(&scope);
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified safe presentation metadata");
        assert_eq!(metadata.len(), declaration.fields.len());
        for item in &metadata {
            assert!(
                item.restart_paths().is_empty(),
                "{} must not carry a restart path",
                item.key().name()
            );
        }
        let syntax = |name: &str| {
            metadata
                .iter()
                .find(|item| item.key().name() == name)
                .expect("presentation metadata")
                .syntax()
        };
        assert!(matches!(
            syntax("tool_runtime.workspace_root"),
            Some(InputSyntax::SuggestedString {
                completion: ValueCompletion::DirectoryPaths,
                ..
            })
        ));
        for name in [
            "tool_runtime.enable_builtin_fs",
            "tool_runtime.enable_bgtask",
            "tool_runtime.enable_dynamic_tool",
            "tool_runtime.disable_dynamic_tool_when_native_available",
            "tool_runtime.enable_result_capture",
            "tool_runtime.enable_result_read",
            "tool_runtime.enable_builtin_subagent_tool",
            "tool_runtime.enable_custom_subagent",
        ] {
            assert!(matches!(syntax(name), Some(InputSyntax::Bool)));
        }
        assert!(matches!(
            syntax("tool_runtime.edit_mode"),
            Some(InputSyntax::Enum(values)) if values == EDIT_MODE_SYNTAX
        ));
        assert_eq!(syntax("tool_runtime.edit_rules"), Some(EDIT_RULES_SYNTAX));
        assert_eq!(syntax("tool_runtime.file_policy"), Some(FILE_POLICY_SYNTAX));
        assert_eq!(syntax("tool_runtime.virtual_files"), Some(VIRTUAL_FILES_SYNTAX));
        assert_eq!(syntax("tool_runtime.default_timeout_ms"), Some(TIMEOUT_SYNTAX));
        assert_eq!(syntax("tool_runtime.bgtask_auto_after_ms"), Some(DURATION_SYNTAX));
        assert_eq!(syntax("tool_runtime.bgtask_wake_delay_ms"), Some(DURATION_SYNTAX));
        assert_eq!(syntax("tool_runtime.max_output_chars"), Some(OUTPUT_SYNTAX));
        assert_eq!(syntax("tool_runtime.default_read_chars"), Some(DEFAULT_READ_SYNTAX));
        assert!(matches!(syntax("tool_runtime.max_parallel_calls"), Some(InputSyntax::Integer(IntegerSyntax { min: Some(1), .. }))));
    }

    #[tokio::test]
    async fn default_only_presentation_uses_typed_source_free_defaults() {
        use rcode_config_contract::{
            PresentationEvidence, PresentationInput, PresentationRequest, PresentationView,
        };

        let root_scope = scope(None);
        let owner = owner(&root_scope);
        let snapshot = root_scope.config();
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let entries = [
            "tool_runtime.workspace_root",
            "tool_runtime.default_timeout_ms",
            "tool_runtime.bgtask_auto_after_ms",
            "tool_runtime.bgtask_wake_delay_ms",
            "tool_runtime.default_read_chars",
            "tool_runtime.enable_builtin_fs",
            "tool_runtime.enable_bgtask",
            "tool_runtime.enable_dynamic_tool",
            "tool_runtime.disable_dynamic_tool_when_native_available",
            "tool_runtime.enable_result_capture",
            "tool_runtime.enable_result_read",
            "tool_runtime.edit_mode",
            "tool_runtime.edit_rules",
            "tool_runtime.file_policy",
        ]
        .into_iter()
        .map(|name| {
            let metadata = metadata
                .iter()
                .find(|metadata| metadata.key().name() == name)
                .expect("selected metadata")
                .clone();
            (
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata,
                },
                PresentationInput::from_selected_view(
                    PresentationView::Effective,
                    snapshot.clone(),
                    PresentationEvidence::unknown(),
                ),
            )
        })
        .collect();
        let rows = PresentationBatch::new(entries, owner.registry.verify().unwrap())
            .expect("default-only batch")
            .dispatch(&root_scope)
            .await
            .expect("default-only dispatch");
        assert_eq!(rows.len(), 14);
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("default-only row")
        };
        assert_eq!(
            row("tool_runtime.workspace_root").default,
            Disclosure::Known(Some(SafeDisplayValue::string(".")))
        );
        assert_eq!(
            row("tool_runtime.default_timeout_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(1_800_000)))
        );
        assert_eq!(
            row("tool_runtime.bgtask_auto_after_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(120_000)))
        );
        assert_eq!(
            row("tool_runtime.bgtask_wake_delay_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(5_000)))
        );
        assert_eq!(
            row("tool_runtime.default_read_chars").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(8_000)))
        );
        assert_eq!(
            row("tool_runtime.enable_builtin_fs").default,
            Disclosure::Known(Some(SafeDisplayValue::boolean(true)))
        );
        for name in [
            "tool_runtime.enable_bgtask",
            "tool_runtime.enable_dynamic_tool",
            "tool_runtime.disable_dynamic_tool_when_native_available",
            "tool_runtime.enable_result_capture",
            "tool_runtime.enable_result_read",
        ] {
            assert_eq!(
                row(name).default,
                Disclosure::Known(Some(SafeDisplayValue::boolean(true))),
                "{name} must default to true"
            );
        }
        assert_eq!(
            row("tool_runtime.edit_mode").default,
            Disclosure::Known(Some(SafeDisplayValue::string("sloppy")))
        );
        assert_eq!(
            row("tool_runtime.edit_rules").default,
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())))
        );
        assert_eq!(
            row("tool_runtime.file_policy").default,
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())))
        );
        for row in &rows {
            assert_eq!(row.effective, Disclosure::Withheld);
            assert_eq!(row.apply, Disclosure::Withheld);
            assert_eq!(row.pending, Disclosure::Withheld);
            assert_eq!(row.origin, Disclosure::Withheld);
            assert_eq!(row.source, Disclosure::Withheld);
        }
    }

    #[test]
    fn default_read_chars_declaration_facts_syntax_rule_and_guide() {
        let declaration = declaration();
        let field = declaration
            .fields
            .iter()
            .find(|field| field.key == DEFAULT_READ_CHARS_FIELD)
            .expect("default_read_chars declared");
        assert_eq!(field.absent, FieldAbsent::DefaultFact);
        assert_eq!(field.null, FieldNull::Reject);
        assert_eq!(field.apply, ApplyTiming::NextUse);
        assert!(field.restart.is_none());

        let default_scope = scope(None);
        let owner = owner(&default_scope);
        let metadata = owner
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let item = metadata
            .iter()
            .find(|item| item.key().name() == "tool_runtime.default_read_chars")
            .expect("default_read_chars presentation");
        assert_eq!(item.syntax(), Some(DEFAULT_READ_SYNTAX));
        let Some(InputSyntax::OneOf(one_of)) = item.syntax() else {
            panic!("expected OneOf syntax");
        };
        assert!(matches!(
            one_of.alternatives[0],
            InputSyntax::Integer(IntegerSyntax { min: Some(0), .. })
        ));
        assert!(matches!(
            one_of.alternatives[1],
            InputSyntax::ConstrainedString(_)
        ));
        let rule = one_of.rule.expect("static rule text");
        assert!(rule.contains("8000") && rule.contains("0") && rule.contains("NextUse"));
        let guide = item.guide().expect("usage guide");
        assert!(guide.contains("8000") && guide.contains("NextUse") && guide.contains("0"));

        for (raw, expected) in [
            (json!(0), 0usize),
            (json!(12_000), 12_000),
            (json!("8k"), 8_000),
            (json!("1.5k"), 1_500),
        ] {
            let candidate = scope(Some(json!({ "default_read_chars": raw })));
            let resolved = owner
                .evaluate_snapshot(candidate.config())
                .expect("default_read_chars evaluates");
            assert_eq!(resolved.default_read_chars, expected, "{raw}");
            assert!(resolved.validate().is_ok());
        }
        for invalid in [json!(-1), json!(null), json!("8KiB"), json!("8000"), json!("1e3k")] {
            let candidate = scope(Some(json!({ "default_read_chars": invalid })));
            assert!(owner.evaluate_snapshot(candidate.config()).is_err(), "{invalid}");
        }
    }

    #[test]
    fn owner_facts_parse_edit_mode_and_ordered_file_rules() {
        use rcode_protocol::{FileAction, FileOperation, FileRule};

        let configured_scope = scope(Some(json!({
            "edit_mode": "hashline",
            "file_policy": [
                { "path": "src/main.rs", "operation": "edit", "action": "allow" },
                { "path": "secrets", "recursive": true, "action": "deny" },
                { "path": "/tmp/scratch", "operation": "write", "recursive": false, "action": "ask" }
            ]
        })));
        let root_owner = owner(&configured_scope);
        let configuration = root_owner
            .evaluate_snapshot(configured_scope.config())
            .expect("configured edit fields resolve");
        assert_eq!(configuration.edit_mode, EditMode::Hashline);
        assert_eq!(
            configuration.file_policy,
            vec![
                FileRule {
                    path: PathBuf::from("src/main.rs"),
                    operation: Some(FileOperation::Edit),
                    recursive: false,
                    action: FileAction::Allow,
                },
                FileRule {
                    path: PathBuf::from("secrets"),
                    operation: None,
                    recursive: true,
                    action: FileAction::Deny,
                },
                FileRule {
                    path: PathBuf::from("/tmp/scratch"),
                    operation: Some(FileOperation::Write),
                    recursive: false,
                    action: FileAction::Ask,
                },
            ]
        );
        assert!(configuration.validate().is_ok());

        for spelling in [
            ("replace", EditMode::Replace),
            ("patch", EditMode::Patch),
            ("apply_patch", EditMode::ApplyPatch),
            ("hashline", EditMode::Hashline),
            ("sloppy", EditMode::Sloppy),
        ] {
            let candidate = scope(Some(json!({ "edit_mode": spelling.0 })));
            let candidate_owner = owner(&candidate);
            assert_eq!(
                candidate_owner
                    .evaluate_snapshot(candidate.config())
                    .expect("edit mode resolves")
                    .edit_mode,
                spelling.1
            );
        }
    }

    #[test]
    fn file_rule_presentation_keeps_optional_operation_marker_and_fields() {
        use rcode_protocol::{FileAction, FileOperation, FileRule};

        let rule = FileRule {
            path: PathBuf::from("src/lib.rs"),
            operation: None,
            recursive: true,
            action: FileAction::Deny,
        };
        let rendered = project_file_rule(&rule);
        let entries = rendered.table_entries().expect("inline table");
        let entry = |key: &str| {
            entries
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.as_str().to_string())
                .expect("rule field")
        };
        assert_eq!(entry("path"), "\"src/lib.rs\"");
        assert_eq!(entry("operation"), "absent");
        assert_eq!(entry("recursive"), "true");
        assert_eq!(entry("action"), "\"deny\"");

        let with_operation = project_file_rule(&FileRule {
            operation: Some(FileOperation::Read),
            ..rule
        });
        let operation = with_operation
            .table_entries()
            .expect("inline table")
            .iter()
            .find(|(name, _)| name == "operation")
            .map(|(_, value)| value.as_str().to_string())
            .expect("operation field");
        assert_eq!(operation, "\"read\"");
    }

    #[test]
    fn owner_facts_parse_edit_rules_and_validate_selectors() {
        let configured_scope = scope(Some(json!({
            "edit_mode": "hashline",
            "edit_rules": [
                {
                    "mode": "replace",
                    "agent": "main",
                    "provider": "mock",
                    "model": "m*",
                    "thinking_level": "high"
                },
                {
                    "mode": "patch",
                    "agent": "subagent",
                    "role": "review*",
                    "thinking_level": "default"
                },
                { "mode": "sloppy", "thinking_level": "*" }
            ]
        })));
        let root_owner = owner(&configured_scope);
        let configuration = root_owner
            .evaluate_snapshot(configured_scope.config())
            .expect("configured edit rules resolve");
        assert_eq!(configuration.edit_mode, EditMode::Hashline);
        assert_eq!(
            configuration.edit_rules,
            vec![
                EditRule {
                    mode: EditMode::Replace,
                    agent: Some("main".to_string()),
                    role: None,
                    provider: Some("mock".to_string()),
                    model: Some("m*".to_string()),
                    thinking_level: Some("high".to_string()),
                },
                EditRule {
                    mode: EditMode::Patch,
                    agent: Some("subagent".to_string()),
                    role: Some("review*".to_string()),
                    provider: None,
                    model: None,
                    thinking_level: Some("default".to_string()),
                },
                EditRule {
                    mode: EditMode::Sloppy,
                    agent: None,
                    role: None,
                    provider: None,
                    model: None,
                    thinking_level: Some("*".to_string()),
                },
            ]
        );
        assert!(configuration.validate().is_ok());
    }

    #[test]
    fn session_settings_capture_projects_edit_fields_and_validates_stored_values() {
        use rcode_config_contract::session_setting;

        let configured_scope = scope(Some(json!({
            "edit_mode": "hashline",
            "edit_rules": [{ "mode": "replace", "agent": "main" }]
        })));
        let root_owner = owner(&configured_scope);
        let graph = root_owner.verify().expect("verified graph");
        let document = graph
            .capture_session_settings(configured_scope.config())
            .expect("capture session settings");
        assert_eq!(
            session_setting(&document, EDIT_MODE_PATH),
            Some(&json!("hashline"))
        );
        assert_eq!(
            session_setting(&document, EDIT_RULES_PATH),
            Some(&json!([{ "mode": "replace", "agent": "main" }]))
        );
        graph
            .validate_session_settings(&document)
            .expect("captured settings validate");

        let default_scope = scope(None);
        let default_owner = owner(&default_scope);
        let default_graph = default_owner.verify().expect("verified default graph");
        let defaults = default_graph
            .capture_session_settings(default_scope.config())
            .expect("capture default session settings");
        assert_eq!(
            session_setting(&defaults, EDIT_MODE_PATH),
            Some(&json!("sloppy"))
        );
        assert_eq!(session_setting(&defaults, EDIT_RULES_PATH), Some(&json!([])));

        for invalid in [
            json!({ "tool_runtime.edit_mode": 1 }),
            json!({ "tool_runtime.edit_mode": "fuzzy" }),
            json!({ "tool_runtime.edit_mode": null }),
            json!({ "tool_runtime.edit_rules": {} }),
            json!({ "tool_runtime.edit_rules": [{ "mode": "fuzzy" }] }),
            json!({ "tool_runtime.edit_rules": [{ "mode": "sloppy", "agent": "other" }] }),
        ] {
            let mut document = ConfigDocument::new();
            for (key, value) in invalid.as_object().expect("invalid settings object") {
                document.insert(key.clone(), value.clone());
            }
            assert!(
                graph.validate_session_settings(&document).is_err(),
                "{invalid} must reject"
            );
        }

        let mut unknown = ConfigDocument::new();
        unknown.insert("other.unknown".to_string(), json!({ "nested": true }));
        graph
            .validate_session_settings(&unknown)
            .expect("unknown stored settings are preserved");
    }

    #[test]
    fn edit_rule_presentation_keeps_optional_selector_markers() {
        let rule = EditRule {
            mode: EditMode::Replace,
            agent: Some("main".to_string()),
            role: None,
            provider: None,
            model: None,
            thinking_level: Some("default".to_string()),
        };
        let rendered = project_edit_rule(&rule);
        let entries = rendered.table_entries().expect("inline table");
        let entry = |key: &str| {
            entries
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.as_str().to_string())
                .expect("rule field")
        };
        assert_eq!(entry("mode"), "\"replace\"");
        assert_eq!(entry("agent"), "\"main\"");
        assert_eq!(entry("role"), "absent");
        assert_eq!(entry("provider"), "absent");
        assert_eq!(entry("model"), "absent");
        assert_eq!(entry("thinking_level"), "\"default\"");
    }
}
