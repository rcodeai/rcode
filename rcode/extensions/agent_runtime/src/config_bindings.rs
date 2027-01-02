//! Owner-local CQC declarations and typed configuration facts for `agent_runtime`.
//!
//! Spec: AGT-API-02, CQC-API-01..02

use crate::config::{
    role_validation_problem, AgentKind, AgentRoleConfig, AgentRuntimeConfig, PromptCondition,
    SelectedRole, SystemPromptRuleConfig, TimeContextMode, SECTION,
};
use rcode_config_contract::{
    session_setting, ApplyTiming, BindingGraph, BindingGraphError, BindingRegistry,
    ConfigPresentationPayload, Disclosure, DisclosurePolicy, FactDeclaration, FactKey,
    ArraySyntax, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath, FloatSyntax,
    GuideSource, InputSyntax, IntegerSyntax, MapKeyCompletion, MapKeySyntax, MapSyntax,
    ValueCompletion,
    MemberSelection,
    FieldScope, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax, OwnerDeclaration, OwnerRegistration,
    PartialSection, PersistenceSensitivity, PresentationBatch, PresentationDeclaration,
    PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, UnknownFields,
    CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    BoxFuture, ConfigDocument, ConfigResolutionContext, ConfigSnapshot, ConfigValue, CoreError,
    CoreResult, DurationResolver, DurationUnit, HookOutcome, Scope,
};
use rcode_protocol::{
    session_metadata_keys, ModelPresets, ModelSpec, SessionMeta, SessionModelConfig,
    SessionSettingsInitializer, ThinkingLevel,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Defaults shared by the public config type and its typed CQC default facts.
pub(crate) mod defaults {
    pub(crate) const ENABLE_MAILBOX: bool = true;
    pub(crate) const ENABLE_SHARED_WORKSPACE: bool = true;
    pub(crate) const ENABLE_INJECTION: bool = true;
    pub(crate) const ENABLE_SUBAGENTS: bool = true;
    pub(crate) const ENABLE_MODEL_INFO: bool = true;
    pub(crate) const ENABLE_SESSION_CONTEXT: bool = true;
    pub(crate) const ENABLE_CONTEXT_TRACE: bool = true;
    pub(crate) const DEFAULT_PROVIDER: &str = "openai";
    pub(crate) const DEFAULT_MODEL: &str = "gpt-4o-mini";
    pub(crate) const DEFAULT_THINKING_LEVEL: &str = "default";
    pub(crate) const REQUEST_TIMEOUT_MS: u64 = 120_000;
    pub(crate) const STREAMING_TIMEOUT_MS: u64 = 120_000;
    pub(crate) const MAX_RETRIES: u32 = 2;
    pub(crate) const STREAM_RESPONSES: bool = true;
    pub(crate) const MAX_TOOL_ITERATIONS: u32 = 128;
    pub(crate) const MAX_CONCURRENT_SESSIONS: usize = 8;
    pub(crate) const MAX_SUBAGENT_DEPTH: u32 = 3;
    pub(crate) const MAX_CONCURRENT_SUBAGENTS: usize = 4;
    pub(crate) const TOOL_BATCH_TIMEOUT_MS: u64 = 3_600_000;
    pub(crate) const AUTO_CREATE_SESSION: bool = false;
    pub(crate) const MAILBOX_CAPACITY: usize = 32;
}

macro_rules! define_field_presentation {
    ($field:ident, $description:literal) => {
        pub(super) const DESCRIPTION: &'static str = $description;
        pub(super) const PRESENTATION: PresentationKey = PresentationKey::new(
            concat!("agent_runtime.", stringify!($field)),
            FieldPath::new(&[SECTION, stringify!($field)]),
        );
    };
    ($field:ident, omit) => {};
}

macro_rules! define_field {
    (
        $module:ident, $field:ident, $type:ty, $default:expr,
        $null:expr, $apply:expr, $disclosure:expr, $sensitivity:expr, $decoder:ident $(, $description:literal)? $(, $presentation:ident)?
    ) => {
        mod $module {
            use super::*;

            pub(super) const KEY: FieldKey = FieldKey::new(stringify!($field));
            pub(super) const PATH: FieldPath = FieldPath::new(&[SECTION, stringify!($field)]);
            pub(super) const DEFAULT: FactKey<$type> = FactKey::new(concat!(
                "agent_runtime.",
                stringify!($field),
                ".default"
            ));
            pub(super) const FINAL: FactKey<$type> = FactKey::new(concat!(
                "agent_runtime.",
                stringify!($field),
                ".final"
            ));
            define_field_presentation!($field $(, $description)? $(, $presentation)?);
            pub(super) fn default_value(
                _candidate: &Candidate<'_>,
                _inputs: &DeclaredInputs<'_>,
            ) -> CoreResult<$type> {
                Ok($default)
            }

            pub(super) fn final_value(
                candidate: &Candidate<'_>,
                inputs: &DeclaredInputs<'_>,
            ) -> CoreResult<$type> {
                candidate.with_raw_field(&KEY, |document, path| {
                    match raw_value(document, path)? {
                        Some(value) => $decoder(value, stringify!($field)),
                        None => Ok(inputs.get(&DEFAULT)?.as_ref().clone()),
                    }
                })
            }

            pub(super) const NULL: FieldNull = $null;
            pub(super) const APPLY: ApplyTiming = $apply;
            pub(super) const DISCLOSURE: DisclosurePolicy = $disclosure;
            pub(super) const SENSITIVITY: PersistenceSensitivity = $sensitivity;
        }
    };
}

use rcode_config_contract::{Candidate, DeclaredInputs, FactId, InputDeclaration};

define_field!(
    enable_mailbox,
    enable_mailbox,
    bool,
    defaults::ENABLE_MAILBOX,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "enable or disable new mailbox deliveries and injection"
);
define_field!(
    enable_shared_workspace,
    enable_shared_workspace,
    bool,
    defaults::ENABLE_SHARED_WORKSPACE,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "enable or disable new SharedWorkspace subagent admissions"
);
define_field!(
    enable_injection,
    enable_injection,
    bool,
    defaults::ENABLE_INJECTION,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "enable or disable ordinary new injection requests"
);
define_field!(
    enable_subagents,
    enable_subagents,
    bool,
    defaults::ENABLE_SUBAGENTS,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "enable or disable new child subagent spawn and resume"
);
define_field!(
    enable_model_info,
    enable_model_info,
    bool,
    defaults::ENABLE_MODEL_INFO,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "include or omit the built-in model information prompt contribution"
);
define_field!(
    enable_session_context,
    enable_session_context,
    bool,
    defaults::ENABLE_SESSION_CONTEXT,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "include or omit the built-in session context prompt contribution"
);
define_field!(
    enable_context_trace,
    enable_context_trace,
    bool,
    defaults::ENABLE_CONTEXT_TRACE,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "enable or disable new context dispatch traces"
);
define_field!(
    default_provider,
    default_provider,
    String,
    defaults::DEFAULT_PROVIDER.to_string(),
    FieldNull::Reject,
    ApplyTiming::NewSession,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "select the default provider for model requests"
);
define_field!(
    default_model,
    default_model,
    String,
    defaults::DEFAULT_MODEL.to_string(),
    FieldNull::Reject,
    ApplyTiming::NewSession,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "select the default model for requests"
);
define_field!(
    default_thinking_level,
    default_thinking_level,
    String,
    defaults::DEFAULT_THINKING_LEVEL.to_string(),
    FieldNull::Reject,
    ApplyTiming::NewSession,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "set the default thinking level for model requests"
);
define_field!(
    model_presets,
    model_presets,
    BTreeMap<String, Vec<String>>,
    BTreeMap::new(),
    FieldNull::Reject,
    ApplyTiming::NewSession,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "define ordered model presets"
);
define_field!(
    fallback_models,
    fallback_models,
    Vec<String>,
    Vec::new(),
    FieldNull::Reject,
    ApplyTiming::NewSession,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "set ordered fallback targets for model requests"
);
define_field!(
    roles,
    roles,
    BTreeMap<String, AgentRoleConfig>,
    BTreeMap::new(),
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "configure named agent roles and their prompts"
);
define_field!(
    system_prompt,
    system_prompt,
    Option<String>,
    None,
    FieldNull::ExplicitNone,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Sensitive,
    decode_json, "set the system instruction sent with model requests"
);
define_field!(
    temperature,
    temperature,
    Option<f32>,
    None,
    FieldNull::ExplicitNone,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "set the sampling temperature for model requests"
);
define_field!(
    max_tokens,
    max_tokens,
    Option<u32>,
    None,
    FieldNull::ExplicitNone,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "limit generated response tokens"
);
define_field!(
    request_timeout_ms,
    request_timeout_ms,
    u64,
    defaults::REQUEST_TIMEOUT_MS,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_duration, "set the timeout for each model request"
);
define_field!(
    streaming_timeout_ms,
    streaming_timeout_ms,
    u64,
    defaults::STREAMING_TIMEOUT_MS,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_duration, "set the idle timeout between streamed response chunks"
);
define_field!(
    max_retries,
    max_retries,
    u32,
    defaults::MAX_RETRIES,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "set the retry limit for model requests"
);
define_field!(
    stream_responses,
    stream_responses,
    bool,
    defaults::STREAM_RESPONSES,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "stream response text as it is generated"
);
define_field!(
    max_tool_iterations,
    max_tool_iterations,
    u32,
    defaults::MAX_TOOL_ITERATIONS,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "limit model and tool iterations per turn"
);
define_field!(
    max_concurrent_sessions,
    max_concurrent_sessions,
    usize,
    defaults::MAX_CONCURRENT_SESSIONS,
    FieldNull::Reject,
    ApplyTiming::NextUse,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "limit live sessions admitted by the runtime"
);
define_field!(
    max_subagent_depth,
    max_subagent_depth,
    u32,
    defaults::MAX_SUBAGENT_DEPTH,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "limit nested subagent levels"
);
define_field!(
    max_concurrent_subagents,
    max_concurrent_subagents,
    usize,
    defaults::MAX_CONCURRENT_SUBAGENTS,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "limit simultaneous subagents per session"
);
define_field!(
    tool_batch_timeout_ms,
    tool_batch_timeout_ms,
    u64,
    defaults::TOOL_BATCH_TIMEOUT_MS,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_duration, "set the timeout for each tool-call batch"
);
define_field!(
    auto_create_session,
    auto_create_session,
    bool,
    defaults::AUTO_CREATE_SESSION,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "create sessions for unknown submitted identifiers"
);
define_field!(
    mailbox_capacity,
    mailbox_capacity,
    usize,
    defaults::MAILBOX_CAPACITY,
    FieldNull::Reject,
    ApplyTiming::OwnerDefined("agent_context_creation"),
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "limit unread messages buffered for each agent"
);
define_field!(
    system_prompts,
    system_prompts,
    Vec<SystemPromptRuleConfig>,
    Vec::new(),
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "define conditional system prompt rules"
);
define_field!(
    time_context,
    time_context,
    TimeContextMode,
    TimeContextMode::Date,
    FieldNull::Reject,
    ApplyTiming::NextTurn,
    DisclosurePolicy::OwnerSafeProjection,
    PersistenceSensitivity::Ordinary,
    decode_json, "select whether the current date or turn time is added to prompts"
);

// Static input hints describe AGT-API-02 validation without changing it.
const MODEL_TARGET: InputSyntax = InputSyntax::SuggestedString {
    rule: "Use a complete provider/model:level model target or @preset.",
    completion: ValueCompletion::ModelSpecs,
};
const MODEL_TARGETS: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: MODEL_TARGET, min_items: None, max_items: None, unique: false, rule: None,
});
const PRESET_SYNTAX: InputSyntax = InputSyntax::Map(&MapSyntax {
    key: MapKeySyntax {
        non_empty: true,
        rule: Some("Use lowercase ASCII letters, digits, underscore, or hyphen."),
    },
    value: InputSyntax::Array(&ArraySyntax {
        items: InputSyntax::SuggestedString {
            rule: "Use a complete physical provider/model:level target.",
            completion: ValueCompletion::ModelSpecs,
        },
        min_items: Some(1), max_items: None, unique: false, rule: None,
    }),
    key_completion: MapKeyCompletion::ConfiguredIds,
    rule: None,
});
const PRESET_MEMBER_SCHEMA: MemberSelection =
    MemberSelection::Map(&MemberSelection::Array(&MemberSelection::Scalar));
const POSITIVE: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(1), max: None, rule: None,
});
const U32_NONNEGATIVE: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(0), max: Some(u32::MAX as i64), rule: None,
});
const U32_POSITIVE: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(1), max: Some(u32::MAX as i64), rule: None,
});
const TEMPERATURE: InputSyntax = InputSyntax::Float(&FloatSyntax {
    min: None, max: None, finite: true, rule: None,
});
const DURATION: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Integer(&IntegerSyntax { min: Some(100), max: None, rule: None }),
        InputSyntax::ConstrainedString("Use ASCII digits followed by ms, s, m, h, or d; the converted value must be at least 100 milliseconds and fit in u64."),
    ],
    rule: None,
});
const ROLE_SYNTAX: InputSyntax = InputSyntax::Map(&MapSyntax {
    key: MapKeySyntax {
        non_empty: true,
        rule: Some("Use lowercase ASCII letters, digits, underscore, or hyphen."),
    },
    value: InputSyntax::Object(&ObjectSyntax {
        fields: &[
            ObjectFieldSyntax { name: "scope", required: false, syntax: InputSyntax::Enum(&["main", "subagent", "all"]) },
            ObjectFieldSyntax { name: "description", required: true, syntax: InputSyntax::ConstrainedString("Use a nonblank description.") },
            ObjectFieldSyntax { name: "model", required: false, syntax: MODEL_TARGET },
            ObjectFieldSyntax { name: "fallback_models", required: false, syntax: MODEL_TARGETS },
            ObjectFieldSyntax { name: "system_prompt", required: false, syntax: InputSyntax::String },
            ObjectFieldSyntax {
                name: "allowed_tools",
                required: false,
                syntax: InputSyntax::Array(&ArraySyntax {
                    items: PROMPT_TOOL_SYNTAX,
                    min_items: None,
                    max_items: None,
                    unique: false,
                    rule: None,
                }),
            },
            ObjectFieldSyntax { name: "max_iterations", required: false, syntax: U32_POSITIVE },
            ObjectFieldSyntax { name: "temperature", required: false, syntax: TEMPERATURE },
            ObjectFieldSyntax { name: "max_tokens", required: false, syntax: U32_NONNEGATIVE },
        ],
        unknown_fields: UnknownFields::Reject,
        rule: None,
    }),
    key_completion: MapKeyCompletion::ConfiguredIds,
    rule: None,
});

const ROLES_MEMBER_SCHEMA: MemberSelection =
    MemberSelection::Map(&MemberSelection::Fields(&[
        ("scope", MemberSelection::Scalar),
        ("description", MemberSelection::Scalar),
        ("model", MemberSelection::Scalar),
        (
            "fallback_models",
            MemberSelection::Array(&MemberSelection::Scalar),
        ),
        ("system_prompt", MemberSelection::Scalar),
        (
            "allowed_tools",
            MemberSelection::Array(&MemberSelection::Scalar),
        ),
        ("max_iterations", MemberSelection::Scalar),
        ("temperature", MemberSelection::Scalar),
        ("max_tokens", MemberSelection::Scalar),
    ]));

const PROMPT_ID_SYNTAX: InputSyntax = InputSyntax::ConstrainedString(
    "Use 1..=64 ASCII lowercase letters, digits, '.', '_' or '-' starting with a lowercase letter or digit.",
);
const PROMPT_KIND_SYNTAX: InputSyntax = InputSyntax::ConstrainedString(
    "Use generic_rules, project_rules, role, skill_usage, context, or a custom kind matching [a-z0-9][a-z0-9_-]* (1..=64 bytes).",
);
const PROMPT_TEXT_SYNTAX: InputSyntax = InputSyntax::ConstrainedString(
    "Use nonblank UTF-8 prompt text without hidden anti-user secrecy instructions.",
);
const PROMPT_TOOL_SYNTAX: InputSyntax = InputSyntax::SuggestedString {
    rule: "Use a nonblank tool name.",
    completion: ValueCompletion::Tools,
};
const PROMPT_ORDER_SYNTAX: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(i32::MIN as i64),
    max: Some(i32::MAX as i64),
    rule: Some("Default 0; deterministic tie-breaker within a placement and kind."),
});
const PROMPT_ENABLED_IF_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &[
        InputSyntax::Bool,
        InputSyntax::Integer(&IntegerSyntax {
            min: Some(i64::MIN),
            max: Some(i64::MAX),
            rule: None,
        }),
        InputSyntax::ConstrainedString(
            "Use 'true', 'false', or a signed decimal integer; !command runs at load/reload time via config_loader rather than per turn.",
        ),
    ],
    rule: Some("Absent or null is unconstrained; validated values are evaluated locally."),
});

static PROMPT_CONDITION_LEAF_SYNTAX_FIELDS: [ObjectFieldSyntax; 7] = [
    ObjectFieldSyntax {
        name: "role",
        required: false,
        syntax: InputSyntax::SuggestedString {
            rule: "Use a configured role name.",
            completion: ValueCompletion::Roles,
        },
    },
    ObjectFieldSyntax {
        name: "agent_kind",
        required: false,
        syntax: InputSyntax::Enum(&["main", "subagent"]),
    },
    ObjectFieldSyntax {
        name: "provider",
        required: false,
        syntax: InputSyntax::SuggestedString {
            rule: "Use a configured provider name.",
            completion: ValueCompletion::Providers,
        },
    },
    ObjectFieldSyntax {
        name: "model",
        required: false,
        syntax: InputSyntax::SuggestedString {
            rule: "Use a model name.",
            completion: ValueCompletion::Models,
        },
    },
    ObjectFieldSyntax {
        name: "thinking_level",
        required: false,
        syntax: InputSyntax::SuggestedString {
            rule: "Use a thinking level token.",
            completion: ValueCompletion::ThinkingLevels,
        },
    },
    ObjectFieldSyntax { name: "tool_enabled", required: false, syntax: PROMPT_TOOL_SYNTAX },
    ObjectFieldSyntax { name: "has_directory", required: false, syntax: InputSyntax::Bool },
];
const WHEN_SYNTAX_0: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &PROMPT_CONDITION_LEAF_SYNTAX_FIELDS,
    unknown_fields: UnknownFields::Reject,
    rule: Some("Omit fields to impose no constraint."),
});
static PROMPT_CONDITION_SYNTAX_FIELDS_1: [ObjectFieldSyntax; 10] = [
    ObjectFieldSyntax { name: "role", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax {
        name: "agent_kind",
        required: false,
        syntax: InputSyntax::Enum(&["main", "subagent"]),
    },
    ObjectFieldSyntax { name: "provider", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "model", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "thinking_level", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "tool_enabled", required: false, syntax: PROMPT_TOOL_SYNTAX },
    ObjectFieldSyntax { name: "has_directory", required: false, syntax: InputSyntax::Bool },
    ObjectFieldSyntax {
        name: "all",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_0,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax {
        name: "any",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_0,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax { name: "not", required: false, syntax: WHEN_SYNTAX_0 },
];
const WHEN_SYNTAX_1: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &PROMPT_CONDITION_SYNTAX_FIELDS_1,
    unknown_fields: UnknownFields::Reject,
    rule: Some("Omit fields to impose no constraint."),
});
static PROMPT_CONDITION_SYNTAX_FIELDS_2: [ObjectFieldSyntax; 10] = [
    ObjectFieldSyntax { name: "role", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax {
        name: "agent_kind",
        required: false,
        syntax: InputSyntax::Enum(&["main", "subagent"]),
    },
    ObjectFieldSyntax { name: "provider", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "model", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "thinking_level", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "tool_enabled", required: false, syntax: PROMPT_TOOL_SYNTAX },
    ObjectFieldSyntax { name: "has_directory", required: false, syntax: InputSyntax::Bool },
    ObjectFieldSyntax {
        name: "all",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_1,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax {
        name: "any",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_1,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax { name: "not", required: false, syntax: WHEN_SYNTAX_1 },
];
const WHEN_SYNTAX_2: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &PROMPT_CONDITION_SYNTAX_FIELDS_2,
    unknown_fields: UnknownFields::Reject,
    rule: Some("Omit fields to impose no constraint."),
});
static PROMPT_CONDITION_SYNTAX_FIELDS_3: [ObjectFieldSyntax; 10] = [
    ObjectFieldSyntax { name: "role", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax {
        name: "agent_kind",
        required: false,
        syntax: InputSyntax::Enum(&["main", "subagent"]),
    },
    ObjectFieldSyntax { name: "provider", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "model", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "thinking_level", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "tool_enabled", required: false, syntax: PROMPT_TOOL_SYNTAX },
    ObjectFieldSyntax { name: "has_directory", required: false, syntax: InputSyntax::Bool },
    ObjectFieldSyntax {
        name: "all",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_2,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax {
        name: "any",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_2,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax { name: "not", required: false, syntax: WHEN_SYNTAX_2 },
];
const WHEN_SYNTAX_3: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &PROMPT_CONDITION_SYNTAX_FIELDS_3,
    unknown_fields: UnknownFields::Reject,
    rule: Some("Omit fields to impose no constraint."),
});
static PROMPT_CONDITION_SYNTAX_FIELDS_4: [ObjectFieldSyntax; 10] = [
    ObjectFieldSyntax { name: "role", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax {
        name: "agent_kind",
        required: false,
        syntax: InputSyntax::Enum(&["main", "subagent"]),
    },
    ObjectFieldSyntax { name: "provider", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "model", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "thinking_level", required: false, syntax: InputSyntax::String },
    ObjectFieldSyntax { name: "tool_enabled", required: false, syntax: PROMPT_TOOL_SYNTAX },
    ObjectFieldSyntax { name: "has_directory", required: false, syntax: InputSyntax::Bool },
    ObjectFieldSyntax {
        name: "all",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_3,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax {
        name: "any",
        required: false,
        syntax: InputSyntax::Array(&ArraySyntax {
            items: WHEN_SYNTAX_3,
            min_items: Some(1),
            max_items: None,
            unique: false,
            rule: None,
        }),
    },
    ObjectFieldSyntax { name: "not", required: false, syntax: WHEN_SYNTAX_3 },
];
const WHEN_SYNTAX_4: InputSyntax = InputSyntax::Object(&ObjectSyntax {
    fields: &PROMPT_CONDITION_SYNTAX_FIELDS_4,
    unknown_fields: UnknownFields::Reject,
    rule: Some("Omit fields to impose no constraint; combinators nest at most 4 levels."),
});

static SYSTEM_PROMPT_RULE_FIELDS_SYNTAX: [ObjectFieldSyntax; 8] = [
    ObjectFieldSyntax { name: "id", required: true, syntax: PROMPT_ID_SYNTAX },
    ObjectFieldSyntax { name: "kind", required: true, syntax: PROMPT_KIND_SYNTAX },
    ObjectFieldSyntax { name: "order", required: false, syntax: PROMPT_ORDER_SYNTAX },
    ObjectFieldSyntax {
        name: "placement",
        required: false,
        syntax: InputSyntax::Enum(&["static_prefix", "turn_volatile"]),
    },
    ObjectFieldSyntax { name: "enabled", required: false, syntax: InputSyntax::Bool },
    ObjectFieldSyntax { name: "text", required: true, syntax: PROMPT_TEXT_SYNTAX },
    ObjectFieldSyntax { name: "when", required: false, syntax: WHEN_SYNTAX_4 },
    ObjectFieldSyntax { name: "enabled_if", required: false, syntax: PROMPT_ENABLED_IF_SYNTAX },
];
const SYSTEM_PROMPTS_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::Object(&ObjectSyntax {
        fields: &SYSTEM_PROMPT_RULE_FIELDS_SYNTAX,
        unknown_fields: UnknownFields::Reject,
        rule: Some(
            "Give every rule a unique id; order defaults to 0, placement to static_prefix, enabled to true.",
        ),
    }),
    min_items: None,
    max_items: None,
    unique: false,
    rule: Some("Use unique rule identifiers; disabled rules are skipped."),
});
const TIME_CONTEXT_SYNTAX: InputSyntax = InputSyntax::Enum(&["date", "turn", "off"]);

static PROMPT_CONDITION_MEMBER_0: [(&str, MemberSelection); 7] = [
    ("role", MemberSelection::Scalar),
    ("agent_kind", MemberSelection::Scalar),
    ("provider", MemberSelection::Scalar),
    ("model", MemberSelection::Scalar),
    ("thinking_level", MemberSelection::Scalar),
    ("tool_enabled", MemberSelection::Scalar),
    ("has_directory", MemberSelection::Scalar),
];
static PROMPT_CONDITION_MEMBER_1: [(&str, MemberSelection); 10] = [
    ("role", MemberSelection::Scalar),
    ("agent_kind", MemberSelection::Scalar),
    ("provider", MemberSelection::Scalar),
    ("model", MemberSelection::Scalar),
    ("thinking_level", MemberSelection::Scalar),
    ("tool_enabled", MemberSelection::Scalar),
    ("has_directory", MemberSelection::Scalar),
    (
        "all",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_0)),
    ),
    (
        "any",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_0)),
    ),
    (
        "not",
        MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_0),
    ),
];
static PROMPT_CONDITION_MEMBER_2: [(&str, MemberSelection); 10] = [
    ("role", MemberSelection::Scalar),
    ("agent_kind", MemberSelection::Scalar),
    ("provider", MemberSelection::Scalar),
    ("model", MemberSelection::Scalar),
    ("thinking_level", MemberSelection::Scalar),
    ("tool_enabled", MemberSelection::Scalar),
    ("has_directory", MemberSelection::Scalar),
    (
        "all",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_1)),
    ),
    (
        "any",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_1)),
    ),
    (
        "not",
        MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_1),
    ),
];
static PROMPT_CONDITION_MEMBER_3: [(&str, MemberSelection); 10] = [
    ("role", MemberSelection::Scalar),
    ("agent_kind", MemberSelection::Scalar),
    ("provider", MemberSelection::Scalar),
    ("model", MemberSelection::Scalar),
    ("thinking_level", MemberSelection::Scalar),
    ("tool_enabled", MemberSelection::Scalar),
    ("has_directory", MemberSelection::Scalar),
    (
        "all",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_2)),
    ),
    (
        "any",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_2)),
    ),
    (
        "not",
        MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_2),
    ),
];
static PROMPT_CONDITION_MEMBER_4: [(&str, MemberSelection); 10] = [
    ("role", MemberSelection::Scalar),
    ("agent_kind", MemberSelection::Scalar),
    ("provider", MemberSelection::Scalar),
    ("model", MemberSelection::Scalar),
    ("thinking_level", MemberSelection::Scalar),
    ("tool_enabled", MemberSelection::Scalar),
    ("has_directory", MemberSelection::Scalar),
    (
        "all",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_3)),
    ),
    (
        "any",
        MemberSelection::Array(&MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_3)),
    ),
    (
        "not",
        MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_3),
    ),
];
static SYSTEM_PROMPT_RULE_MEMBER_FIELDS: [(&str, MemberSelection); 8] = [
    ("id", MemberSelection::Scalar),
    ("kind", MemberSelection::Scalar),
    ("order", MemberSelection::Scalar),
    ("placement", MemberSelection::Scalar),
    ("enabled", MemberSelection::Scalar),
    ("text", MemberSelection::Scalar),
    ("when", MemberSelection::Fields(&PROMPT_CONDITION_MEMBER_4)),
    ("enabled_if", MemberSelection::Scalar),
];
const SYSTEM_PROMPTS_MEMBER_SCHEMA: MemberSelection = MemberSelection::Array(
    &MemberSelection::Fields(&SYSTEM_PROMPT_RULE_MEMBER_FIELDS),
);

const ENABLE_MAILBOX_GUIDE: &str = r#"# Mailbox delivery and injection

`enable_mailbox` controls whether new mailbox work is accepted and injected. It defaults to `true`.

When `true`, new routed mailbox deliveries are accepted, unread messages are injected into turns, and routing proceeds normally. When `false`, new routed deliveries are rejected, mailbox injection is skipped, and queued messages are preserved for later instead of being dropped. Already accepted work completes and mandatory reports still settle.

`mailbox_capacity` continues to control the creation capacity of agent mailboxes regardless of this switch; disabling the capability never erases retained durable messages, resizes existing mailboxes, or removes stable service registrations.

Source and timing: `NextTurn` with hot accepted snapshots for new admissions outside turns; each turn uses the value pinned in its configuration snapshot, so reloads affect later admissions and turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_mailbox = false
```
"#;

const ENABLE_SHARED_WORKSPACE_GUIDE: &str = r#"# Shared workspace subagents

`enable_shared_workspace` controls whether new `SharedWorkspace` subagent admissions are allowed. It defaults to `true`.

When `true`, new `SharedWorkspace` subagent sessions are admitted and workspace sharing through that mode is active. When `false`, new `SharedWorkspace` admissions are rejected and sharing through that mode is suspended without removing previously stored artifacts. `artifact://` results are unaffected, already accepted work completes, retained data remains available, and other context modes are unaffected.

Source and timing: `NextTurn` with hot accepted snapshots for new admissions outside turns; each turn uses the value pinned in its configuration snapshot, so reloads affect later admissions and turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_shared_workspace = false
```
"#;

const ENABLE_INJECTION_GUIDE: &str = r#"# Ordinary injection requests

`enable_injection` controls whether ordinary new injection requests are accepted. It defaults to `true`.

When `false`, ordinary new injection requests are refused without disabling internal reporting; mandatory reports still settle. Existing accepted work and queued or retained data are not discarded, and unrelated runtime behavior is unaffected.

Source and timing: `NextTurn` with hot accepted snapshots for new admissions outside turns; each turn uses the value pinned in its configuration snapshot, so reloads affect later admissions and turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_injection = false
```
"#;

const ENABLE_SUBAGENTS_GUIDE: &str = r#"# Child subagent admission

`enable_subagents` controls whether new child subagents may start. It defaults to `true`.

When `false`, new child spawn and resume requests are refused, including direct spawner calls, without terminating active children or preventing inspection of existing children. Existing children continue to run to completion, retained data is preserved, and depth and concurrency limits remain unchanged.

Source and timing: `NextTurn` with hot accepted snapshots for new admissions outside turns; each turn uses the value pinned in its configuration snapshot, so reloads affect later admissions and turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_subagents = false
```
"#;

const ENABLE_MODEL_INFO_GUIDE: &str = r#"# Model information prompt contribution

`enable_model_info` controls whether the built-in model information prompt contribution is included. It defaults to `true`.

When `false`, the built-in model information contribution is omitted from prompts; other built-in and configured prompt sections are unaffected. Existing accepted work completes and retained data is preserved.

Source and timing: `NextTurn`; each turn uses the value pinned in its configuration snapshot, so reloads affect subsequent turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_model_info = false
```
"#;

const ENABLE_SESSION_CONTEXT_GUIDE: &str = r#"# Session context prompt contribution

`enable_session_context` controls whether the built-in session context prompt contribution is included. It defaults to `true`.

When `false`, the built-in session context contribution is omitted from prompts independently of other prompt contributions. Existing accepted work completes and retained data is preserved.

Source and timing: `NextTurn`; each turn uses the value pinned in its configuration snapshot, so reloads affect subsequent turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_session_context = false
```
"#;

const ENABLE_CONTEXT_TRACE_GUIDE: &str = r#"# Context dispatch traces

`enable_context_trace` controls whether new context dispatch traces are produced. It defaults to `true`.

When `false`, new dispatch traces stop being produced. Already recorded trace snapshots are not cleared, context accounting is unchanged, and restoring the switch resumes trace production for later dispatches without rewriting prior records.

Source and timing: `NextTurn`; each turn uses the value pinned in its configuration snapshot, so reloads affect subsequent dispatches and turns only.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
enable_context_trace = false
```
"#;

const DEFAULT_MODEL_SPLIT_GUIDE: &str = r#"# Default model selection

`default_provider`, `default_model`, and `default_thinking_level` jointly define the primary model target used when a new session is created without an explicit model selection. The provider and model must be non-empty and contain no whitespace; the provider must not contain `/`, and the thinking-level token must not contain whitespace, `:`, or `,`.

`default` and `auto` select the provider's default thinking behavior (displayed as `:default`) and explicitly clear inherited thinking; `none` and custom effort suffixes remain explicit and are preserved verbatim.

If `default_model` starts with `@`, it selects an entry from `model_presets` as a whole. In that case `default_provider` and `default_thinking_level` are not used to construct the target, and the selected preset must resolve to an ordered list of complete physical targets. A physical target has the form `provider/model:level`; the colon and level suffix are required.

Source and timing: the effective values are sampled from the layered configuration at session creation (`NewSession`). Later configuration reloads do not change an existing session's captured defaults, and an explicit session model choice wins. A selected main role may override the model and fallbacks for that session.

Configured provider ids, model names, preset aliases, and role names are not listed in this guide. Discover configured providers and cached model rows with the read-only `/model ls` command (use `/model ls --all` for all cached model rows), and inspect configured `model_presets` and configured role names through the configuration presentation (`/config show agent_runtime.model_presets`, `/config show agent_runtime.roles`) or the role discovery APIs (`SessionController::available_main_roles`, `SubagentSpawner::available_roles`).

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
default_provider = "provider_a"
default_model = "model_a"
default_thinking_level = "high"
```
To select a preset as the primary instead, an illustrative synthetic example is:
```toml
[agent_runtime]
default_model = "@example_chain"
```
"#;

const FALLBACK_MODELS_GUIDE: &str = r#"# Fallback model list

`fallback_models` is an ordered list of pre-stream fallback selections used when no session-specific fallback list is configured. Each entry is either a complete physical target (`provider/model:level`) or `@preset` referencing `model_presets`; invalid or nested preset targets are rejected during validation.

Expansion order: if `default_model` itself selects a preset, the resolved primary is the first target and the remaining targets of that preset are prepended before entries from `fallback_models`. Each preset expands to its ordered targets. Duplicate physical targets are removed when the primary or any fallback uses a preset; otherwise the configured order is retained.

Source and timing: sampled from the layered configuration at session creation (`NewSession`); reloads do not alter an existing session's captured fallbacks. A role's non-empty `fallback_models` replaces the session-captured fallback list; an omitted or empty role fallback list keeps the captured defaults. Fallback routing applies only to failures before visible progress; once visible output or non-empty thinking progress exists, fallback switching stops. Retries are governed separately by `max_retries`.

Configured physical model targets, preset aliases, and role names are not listed in this guide. Discover cached model rows with `/model ls --all`, configured presets with `/config show agent_runtime.model_presets`, and configured role names with `/config show agent_runtime.roles` or the role discovery APIs (`SessionController::available_main_roles`, `SubagentSpawner::available_roles`).

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
default_model = "@example_primary"
model_presets = { example_primary = ["provider_a/model_a:high"], example_backup = ["provider_b/model_b:default"] }
fallback_models = ["@example_backup", "provider_c/model_c:none"]
```
"#;

const MODEL_PRESETS_GUIDE: &str = r#"# Model presets

`model_presets` maps a non-empty alias to a non-empty ordered list of complete physical model targets (`provider/model:level`). Alias names must not contain whitespace or `@`; each list entry must be a physical target, not another alias, so presets cannot nest. Duplicate targets within one preset are collapsed while preserving order.

Select a preset with `@alias` in `default_model`, `fallback_models`, role `model` or `fallback_models`, or `context_management.summary_target`. When `default_model` selects a preset, its first target is the session primary and its remaining targets form the initial fallback tail. `default` and `auto` suffixes mean unspecified provider thinking; `none` is explicit.

Source and timing: the map is captured at session creation (`NewSession`) for new sessions; reloads affect future sessions and do not rewrite already captured session presets. Malformed aliases, empty lists, malformed targets, and unknown preset references are rejected rather than treated as literal model names.

Configured preset aliases and physical model names are not listed in this guide. Discover currently configured aliases through the configuration presentation (`/config show agent_runtime.model_presets`) and cached model rows with `/model ls --all`. The owning field for `context_management.summary_target` documents its own selector rules.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
default_model = "@example_chain"
fallback_models = ["provider_c/model_c:none"]
model_presets = { example_chain = ["provider_a/model_a:high", "provider_b/model_b:default"] }
```
"#;

const ROLES_GUIDE: &str = r#"# Agent roles

`roles` maps a role name to a role table. Names are non-empty ASCII lowercase letters, digits, `_`, or `-`. `description` is required and must be non-blank.

Optional fields: `scope` limits who may select the role (`main`, `subagent`, or `all`); `model` and `fallback_models` select a complete physical target or `@preset`; `system_prompt` supplies the role prompt; `allowed_tools` is an allowlist ceiling intersected with effective permissions (it cannot widen access); `max_iterations` must be at least 1; `temperature` is a sampling temperature override for that role; `max_tokens` is an output-token limit. A non-empty role `fallback_models` replaces captured session fallbacks; an omitted or empty list keeps them.

Source and timing: roles are validated as configuration metadata. When a main role is selected for a session, that exact validated role (including its prompt and tool ceiling) is frozen into session metadata; later role edits affect only future creation and child discovery, and an existing selection is never re-resolved by name. Role data is ordinary persisted metadata and must never contain secrets.

Configured role names, configured model targets, and configured tool names are not listed in this guide. Discover configured role names through the configuration presentation (`/config show agent_runtime.roles`) and the role discovery APIs (`SessionController::available_main_roles` for main-eligible roles, `SubagentSpawner::available_roles` for subagent-eligible roles). Discover configured model targets with `/model ls --all` and preset aliases with `/config show agent_runtime.model_presets`. Public visible tool names are listed in the appended tool-name appendix when the tool registry is composed.

Illustrative synthetic example (not a default):
```toml
[agent_runtime.roles.example_role]
scope = "main"
description = "Illustrative role for the synthetic example."
model = "provider_a/model_a:high"
fallback_models = ["provider_b/model_b:default"]
system_prompt = "Follow the synthetic example conventions."
allowed_tools = ["example_tool"]
max_iterations = 4
temperature = 0.4
max_tokens = 2048
```
"#;

const SYSTEM_PROMPT_GUIDE: &str = r#"# Agent system prompt

`system_prompt` is an optional agent-level instruction composed as a role section in the static prefix when non-blank. It is a prompt, not a secret store: private configuration inspection may display it, but it is classified sensitive for persistence, so saving it as plaintext requires the sensitivity warning and confirmation and config virtual-file reads are write-only. Never place credentials in prompt text.

Precedence: a selected role's `system_prompt` overrides this default for that session, and a subagent override applies to its own execution. Config-defined `[[agent_runtime.system_prompts]]` rules are composed by placement and kind alongside built-in providers; this legacy field does not participate in rule predicates.

Source and timing: `NextTurn`; the effective value is sampled from each turn's pinned snapshot, so an in-flight turn keeps its pinned prompt and reloads affect subsequent turns. Omit the key or set `null` to clear the configured prompt. Prompt text must not contain hidden anti-user secrecy instructions.

Configured role names and configured prompt rule identifiers are not listed in this guide. Discover configured role names through the configuration presentation (`/config show agent_runtime.roles`) or the role discovery APIs (`SessionController::available_main_roles`, `SubagentSpawner::available_roles`), and configured rule identifiers with `/config show agent_runtime.system_prompts`. Public visible tool names are listed in the appended tool-name appendix when the tool registry is composed.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
system_prompt = "Follow the project conventions for this session."
```
"#;

const SYSTEM_PROMPTS_GUIDE: &str = r#"# Conditional system prompt rules

`system_prompts` is an array of prompt rule tables composed with the built-in system prompt providers on each turn. Each rule requires `id`, `kind`, and `text`; optional fields are `order` (signed 32-bit tie-breaker within placement and kind), `placement` (`static_prefix` or `turn_volatile`), `enabled` (false skips the rule without error), `when` (predicate table), and `enabled_if` (activation gate).

IDs must be unique across config rules and must not collide with built-in provider IDs; they match `[a-z0-9][a-z0-9._-]*` (1..=64 bytes). `kind` is `generic_rules`, `project_rules`, `role`, `skill_usage`, `context`, or a custom lowercase `[a-z0-9][a-z0-9_-]*` kind (1..=64 bytes). `text` must be non-blank UTF-8 and must not contain hidden anti-user secrecy instructions; prompt data is ordinary metadata and must never hold credentials. `placement = "static_prefix"` is part of the stable cached prefix; `placement = "turn_volatile"` is delivered once per iteration in the non-canonical volatile tail, never in `system_prompt` or canonical history.

`when` is a table whose present fields must all match: `role`, `agent_kind` (`main` or `subagent`), `provider`, `model`, `thinking_level`, `tool_enabled`, `has_directory` (boolean), and the combinators `all`, `any` (non-empty arrays) and `not` (table). Combinator nesting is limited to depth 4; unknown keys, empty combinators, or invalid agent kinds fail validation. An omitted `when` matches always. `enabled_if` accepts a boolean, a signed 64-bit integer (`0` is false, non-zero is true), or a strict string `"true"`, `"false"`, or signed decimal integer; absent or `null` means true. A leading `!` command is resolved by the configuration loader at load or reload time, never per turn, and validation never executes a shell.

Source and timing: `NextTurn`; rules are evaluated from each turn's pinned snapshot, so reloads affect subsequent turns and in-flight turns keep their pinned rules. Invalid rules fail candidate validation atomically with the active snapshot unchanged.

Configured rule identifiers, configured role names, configured provider or model names, and configured tool names are not listed in this guide. Discover configured rule identifiers with `/config show agent_runtime.system_prompts`, configured role names with `/config show agent_runtime.roles` or the role discovery APIs (`SessionController::available_main_roles`, `SubagentSpawner::available_roles`), and cached model rows with `/model ls --all`. Registered prompt provider identifiers are exposed by `SystemPromptRegistry::provider_ids()`, and public visible tool names are listed in the appended tool-name appendix when the tool registry is composed.

Illustrative synthetic example (not a default):
```toml
[[agent_runtime.system_prompts]]
id = "example_rule"
kind = "context"
placement = "static_prefix"
enabled = true
text = "Use the synthetic example conventions."
when = { all = [{ agent_kind = "subagent" }, { not = { tool_enabled = "example_tool" } }] }
enabled_if = true
```
"#;

const TIME_CONTEXT_GUIDE: &str = r#"# Time context mode

`time_context` selects whether and where the current date or turn timestamp is added to prompts:

- `date`: adds the current date (`YYYY-MM-DD`) with a timezone label to the stable static prefix. Within a day the prefix stays byte-identical, preserving provider KV prefix caches.
- `turn`: adds a turn-pinned timestamp to the volatile tail once per iteration. It is excluded from `system_prompt`, canonical history, and the cache-stable prefix, so each turn differs without churning prefix caches.
- `off`: disables both built-in time providers.

Timestamps are derived strictly from the turn's pinned start time and captured timezone offset; no ambient clock or timezone lookup occurs while rendering.

Source and timing: `NextTurn`; a turn uses the value from its pinned configuration snapshot, so reloads affect subsequent turns only. Unknown or invalid values fail validation.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
time_context = "turn"
```
"#;

const REQUEST_TIMEOUT_GUIDE: &str = r#"# Model request timeout

`request_timeout_ms` sets the deadline for one model request call. It accepts either a non-negative whole-millisecond integer or a strict duration string: ASCII digits followed by exactly one case-sensitive unit `ms`, `s`, `m`, `h`, or `d`. Whitespace, signs, fractions, exponents, bare numeric strings, compound expressions, unknown units, and overflow are rejected. The converted value must be at least 100 milliseconds.

When set, this runtime deadline takes precedence over a provider's fallback timeout for the request. It is distinct from `streaming_timeout_ms` (idle gap between streamed chunks) and `tool_batch_timeout_ms` (tool batch deadline).

Source and timing: `NextTurn`; each turn pins the converted millisecond value from its snapshot, so in-flight work keeps its pinned deadline and reloads affect later turns.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
request_timeout_ms = "90s"
```
"#;

const STREAMING_TIMEOUT_GUIDE: &str = r#"# Streaming idle timeout

`streaming_timeout_ms` bounds the idle gap between streamed response chunks, not the total duration of the whole stream. It accepts a non-negative whole-millisecond integer or a strict duration string of ASCII digits plus exactly one case-sensitive `ms`, `s`, `m`, `h`, or `d` unit; the converted value must be at least 100 milliseconds. Whitespace, signs, fractions, exponents, bare numeric strings, compound expressions, unknown units, and overflow are rejected.

A timeout is retried automatically only before visible text or non-empty thinking progress exists; cancellation and retry budgets are preserved after progress becomes visible. The stream itself has no whole-stream deadline.

Source and timing: `NextTurn`; each turn pins the converted value from its snapshot, so in-flight work keeps its pinned value and reloads affect later turns.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
streaming_timeout_ms = "45s"
```
"#;

const TOOL_BATCH_TIMEOUT_GUIDE: &str = r#"# Tool batch timeout

`tool_batch_timeout_ms` bounds one tool-call batch for an iteration, together with turn cancellation. It is not a per-tool execution timeout and does not cover model-request or streaming waits. It accepts a non-negative whole-millisecond integer or a strict duration string of ASCII digits plus exactly one case-sensitive `ms`, `s`, `m`, `h`, or `d` unit; the converted value must be at least 100 milliseconds. Whitespace, signs, fractions, exponents, bare numeric strings, compound expressions, unknown units, and overflow are rejected.

Expiry keeps the runtime's existing batch continuation or error strategy and does not re-execute tools or repeat side effects. `tool_runtime.default_timeout_ms` separately bounds individual tool calls.

Source and timing: `NextTurn`; a turn pins the converted batch deadline from its snapshot, so reloads affect subsequent turns.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
tool_batch_timeout_ms = "10m"
```
"#;

const MAX_RETRIES_GUIDE: &str = r#"# Model request retry budget

`max_retries` is a non-negative integer retry budget after the initial model request attempt. Zero disables retries, including retry after a proven interrupted latest request; the initial attempt still runs.

The budget is distinct from ordered fallback candidates and from context-overflow recovery (which permits at most one compaction and retry). Timeout retries occur automatically only before visible text or non-empty thinking progress; after that, retries do not repeat visible output or executed tools. Retry behavior preserves cancellation and settlement barriers.

Source and timing: `NextTurn`; each turn pins the value from its configuration snapshot, so in-flight turns keep their pinned budget and reloads affect subsequent turns.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
max_retries = 1
```
"#;

const MAX_SUBAGENT_DEPTH_GUIDE: &str = r#"# Subagent nesting depth

`max_subagent_depth` is a non-negative integer limiting child subagent nesting below a session's root agent (root depth 0). Spawning a child whose depth would exceed the limit returns a limit-exceeded error. Zero disables child creation entirely; it does not affect existing sessions' ability to run their root turns.

Concurrency is limited separately by `max_concurrent_subagents`; depth and concurrency are independent quotas.

Source and timing: `NextTurn`; the spawning turn uses the limit from its pinned snapshot. In-flight turns keep their pinned limit, while reloads affect later turns and new spawns; existing subagents are not torn down.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
max_subagent_depth = 1
```
"#;

const MAILBOX_CAPACITY_GUIDE: &str = r#"# Agent mailbox capacity

`mailbox_capacity` is a positive integer (`>= 1`) limiting how many unread messages one agent's mailbox buffers before its overflow policy drops the oldest message.

Source and timing: the value is sampled when an agent context is created (a new session's main agent and a subagent spawned by a turn that pins the new value). Reloading this setting never resizes, drains, or replaces existing mailboxes: an existing session's main agent and active subagents keep the capacity they were created with. A subagent spawned by an in-flight turn uses that turn's pinned capacity; agents created after the reload use the new effective value. A durable mailbox capacity loaded with a session keeps its recorded creation capacity.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
mailbox_capacity = 16
```
"#;

const AUTO_CREATE_SESSION_GUIDE: &str = r#"# Auto-create sessions for unknown IDs

When `auto_create_session = true`, a `session.turn.submitted` event naming an unknown session ID creates a new session instead of failing the turn. When false, the turn fails with an unknown-session outcome. A stored but unattached session is never implicitly attached: it follows the same unknown-session rule, and an auto-create for an already stored ID fails as a duplicate rather than attaching.

Caller-supplied session IDs are used unchanged when auto-created; a generated ID is used only when none was requested. Creation still captures `NewSession` defaults and frozen model or role settings.

Source and timing: `NextTurn`; the submission uses the effective value at admission, while an already admitted turn keeps its pinned configuration.

Illustrative synthetic example (not a default):
```toml
[agent_runtime]
auto_create_session = true
```
"#;

fn raw_value<'a>(document: &'a ConfigDocument, path: &FieldPath) -> CoreResult<Option<&'a Value>> {
    let [section, field] = path.segments() else {
        return Err(CoreError::Config("agent_runtime field path is invalid".to_string()));
    };
    Ok(document
        .get(*section)
        .and_then(Value::as_object)
        .and_then(|object| object.get(*field)))
}

fn decode_json<T: DeserializeOwned>(value: &Value, field: &'static str) -> CoreResult<T> {
    serde_json::from_value(value.clone())
        .map_err(|_| CoreError::Config(format!("invalid agent_runtime field '{field}'")))
}

fn decode_duration(value: &Value, field: &'static str) -> CoreResult<u64> {
    DurationResolver::new(DurationUnit::Milliseconds)
        .resolve(value, field)
        .map_err(CoreError::from)
}

fn session_setting_error(field: &'static str) -> CoreError {
    CoreError::Config(format!("invalid stored session setting '{field}'"))
}

fn encode_session_string(value: &String) -> CoreResult<ConfigValue> {
    Ok(ConfigValue::String(value.clone()))
}

fn encode_session_string_list(value: &Vec<String>) -> CoreResult<ConfigValue> {
    Ok(ConfigValue::Array(
        value
            .iter()
            .map(|item| ConfigValue::String(item.clone()))
            .collect(),
    ))
}

fn validate_session_provider(value: &ConfigValue) -> CoreResult<()> {
    if !matches!(value, ConfigValue::String(_)) {
        return Err(session_setting_error("default_provider"));
    }
    Ok(())
}

fn validate_session_model(value: &ConfigValue) -> CoreResult<()> {
    let ConfigValue::String(raw) = value else {
        return Err(session_setting_error("default_model"));
    };
    if raw.is_empty() || raw.trim() != raw || raw.chars().any(char::is_whitespace) {
        return Err(session_setting_error("default_model"));
    }
    Ok(())
}

fn validate_session_thinking_level(value: &ConfigValue) -> CoreResult<()> {
    if !matches!(value, ConfigValue::String(_)) {
        return Err(session_setting_error("default_thinking_level"));
    }
    Ok(())
}

fn validate_session_fallback_models(value: &ConfigValue) -> CoreResult<()> {
    let ConfigValue::Array(items) = value else {
        return Err(session_setting_error("fallback_models"));
    };
    for item in items {
        let ConfigValue::String(raw) = item else {
            return Err(session_setting_error("fallback_models"));
        };
        if !raw.starts_with('@') && ModelSpec::parse(raw).is_err() {
            return Err(session_setting_error("fallback_models"));
        }
    }
    Ok(())
}

fn encode_session_presets(value: &BTreeMap<String, Vec<String>>) -> CoreResult<ConfigValue> {
    serde_json::to_value(value).map_err(|_| session_setting_error("model_presets"))
}

fn validate_session_presets(value: &ConfigValue) -> CoreResult<()> {
    let map = serde_json::from_value(value.clone()).map_err(|_| session_setting_error("model_presets"))?;
    ModelPresets::new(map).map_err(|_| session_setting_error("model_presets"))?;
    Ok(())
}

fn presets_from_session_settings(document: &ConfigDocument) -> CoreResult<ModelPresets> {
    let value = session_setting(document, model_presets::PATH)
        .ok_or_else(|| session_setting_error("model_presets"))?;
    let map = serde_json::from_value(value.clone()).map_err(|_| session_setting_error("model_presets"))?;
    ModelPresets::new(map).map_err(|_| session_setting_error("model_presets"))
}

const ROLE_CONFIG_KEYS: [&str; 9] = [
    "scope",
    "description",
    "model",
    "fallback_models",
    "system_prompt",
    "allowed_tools",
    "max_iterations",
    "temperature",
    "max_tokens",
];

fn validate_selected_role(value: &ConfigValue) -> CoreResult<SelectedRole> {
    let ConfigValue::Object(object) = value else {
        return Err(session_setting_error("roles"));
    };
    if object.len() != 2
        || !object.contains_key("name")
        || !object.contains_key("config")
    {
        return Err(session_setting_error("roles"));
    }
    let Some(ConfigValue::Object(config_object)) = object.get("config") else {
        return Err(session_setting_error("roles"));
    };
    if config_object.len() != ROLE_CONFIG_KEYS.len()
        || ROLE_CONFIG_KEYS
            .iter()
            .any(|key| !config_object.contains_key(*key))
    {
        return Err(session_setting_error("roles"));
    }
    let selected: SelectedRole =
        serde_json::from_value(value.clone()).map_err(|_| session_setting_error("roles"))?;
    if !selected.config.scope.allows_main()
        || role_validation_problem(&selected.name, &selected.config).is_some()
    {
        return Err(session_setting_error("roles"));
    }
    Ok(selected)
}

fn validate_session_roles(value: &ConfigValue) -> CoreResult<()> {
    match value {
        ConfigValue::Null => Ok(()),
        ConfigValue::Object(_) => validate_selected_role(value).map(|_| ()),
        _ => Err(session_setting_error("roles")),
    }
}

/// Encodes the frozen main role selection (`AGT-API-03`, `CQC-INV-90`).
///
/// `None` records explicit absence as `null`; only a selection-projection capture supplies
/// `Some(name)` and freezes the live configured role value at `agent_runtime.roles`.
fn encode_session_roles(
    roles: &BTreeMap<String, AgentRoleConfig>,
    selection: Option<&str>,
) -> CoreResult<ConfigValue> {
    let Some(name) = selection else {
        return Ok(ConfigValue::Null);
    };
    let Some(config) = roles.get(name) else {
        return Err(CoreError::Config(format!("unknown main role '{name}'")));
    };
    if !config.scope.allows_main() {
        return Err(CoreError::Config(format!(
            "role '{name}' is not eligible for main sessions"
        )));
    }
    if role_validation_problem(name, config).is_some() {
        return Err(session_setting_error("roles"));
    }
    serde_json::to_value(SelectedRole {
        name: name.to_string(),
        config: config.clone(),
    })
    .map_err(|_| session_setting_error("roles"))
}

fn session_setting_string(
    document: &ConfigDocument,
    path: FieldPath,
    field: &'static str,
) -> CoreResult<String> {
    match session_setting(document, path) {
        Some(ConfigValue::String(value)) => Ok(value.clone()),
        _ => Err(session_setting_error(field)),
    }
}

/// Derives the default primary model target from captured session settings (`AGT-API-03`).
pub(crate) fn primary_from_session_settings(document: &ConfigDocument) -> CoreResult<ModelSpec> {
    let provider = session_setting_string(document, default_provider::PATH, "default_provider")?;
    let model = session_setting_string(document, default_model::PATH, "default_model")?;
    let level = session_setting_string(
        document,
        default_thinking_level::PATH,
        "default_thinking_level",
    )?;
    if model.starts_with('@') {
        return Ok(presets_from_session_settings(document)?.resolve(&model)?.remove(0));
    }
    let thinking_level = match level.as_str() {
        "default" | "auto" => None,
        _ => Some(
            ThinkingLevel::parse(&level)
                .ok_or_else(|| session_setting_error("default_thinking_level"))?,
        ),
    };
    let spec = ModelSpec::parse(&format!("{provider}/{model}:{level}"))
        .map_err(|_| CoreError::Config("invalid default session model target".to_string()))?;
    if spec.provider != provider || spec.model != model || spec.thinking_level != thinking_level {
        return Err(CoreError::Config(
            "default session model settings must form one complete model target".to_string(),
        ));
    }
    Ok(spec)
}

/// Derives the default fallback model list from captured session settings (`AGT-API-03`).
pub(crate) fn fallbacks_from_session_settings(
    document: &ConfigDocument,
) -> CoreResult<Vec<ModelSpec>> {
    let Some(ConfigValue::Array(items)) = session_setting(document, fallback_models::PATH) else {
        return Err(session_setting_error("fallback_models"));
    };
    let presets = presets_from_session_settings(document)?;
    let mut result = Vec::new();
    for item in items {
        let ConfigValue::String(raw) = item else {
            return Err(session_setting_error("fallback_models"));
        };
        result.extend(presets.resolve(raw)?);
    }
    Ok(result)
}

/// Applies frozen role model overrides over captured session defaults (`AGT-API-03`).
///
/// A role model replaces the captured primary target; a nonempty role fallback list replaces
/// the captured fallbacks. Omitted or empty role values keep the captured session defaults.
pub(crate) fn model_defaults_from_settings(
    document: &ConfigDocument,
    selected: Option<&SelectedRole>,
) -> CoreResult<(ModelSpec, Vec<ModelSpec>)> {
    let presets = presets_from_session_settings(document)?;
    let model = session_setting_string(document, default_model::PATH, "default_model")?;
    let selected_model = selected.and_then(|role| role.config.model.as_deref());
    let primary_selection = selected_model.unwrap_or(&model);
    let mut primary_expansion = if primary_selection.starts_with('@') {
        presets.resolve(primary_selection)?
    } else if selected_model.is_some() {
        presets.resolve(primary_selection)?
    } else {
        vec![primary_from_session_settings(document)?]
    };
    let primary = primary_expansion.remove(0);
    let mut fallbacks = primary_expansion;
    let role_fallbacks = selected.filter(|role| !role.config.fallback_models.is_empty());
    if let Some(role) = role_fallbacks {
        for selection in &role.config.fallback_models {
            fallbacks.extend(presets.resolve(selection)?);
        }
    } else {
        fallbacks.extend(fallbacks_from_session_settings(document)?);
    }
    let has_alias = primary_selection.starts_with('@')
        || role_fallbacks.map_or_else(
            || session_setting(document, fallback_models::PATH).and_then(ConfigValue::as_array)
                .is_some_and(|items| items.iter().any(|item| item.as_str().is_some_and(|s| s.starts_with('@')))),
            |role| role.config.fallback_models.iter().any(|s| s.starts_with('@')),
        );
    if has_alias {
        let mut unique = Vec::new();
        for model in fallbacks {
            if !unique.contains(&model) { unique.push(model); }
        }
        fallbacks = unique;
    }
    Ok((primary, fallbacks))
}

fn selected_role_in_document(document: &ConfigDocument) -> CoreResult<Option<SelectedRole>> {
    let Some(value) = session_setting(document, roles::PATH) else {
        return Ok(None);
    };
    match value {
        ConfigValue::Null => Ok(None),
        ConfigValue::Object(_) => validate_selected_role(value).map(Some),
        _ => Err(session_setting_error("roles")),
    }
}

/// Reads and validates the frozen main role selection independently of the live role catalog
/// (`AGT-API-03`). Absent settings, an absent key, and an explicit `null` all mean unroled.
pub(crate) fn selected_role(meta: &SessionMeta) -> CoreResult<Option<SelectedRole>> {
    let Some(document) = stored_session_settings(meta)? else {
        return Ok(None);
    };
    selected_role_in_document(&document)
}

/// Returns the frozen role-adjusted model defaults for a session with a selected main role, or
/// `None` for an unroled session (which resets from the current config snapshot, `AGT-API-03`).
pub(crate) fn selected_role_model_defaults(
    meta: &SessionMeta,
) -> CoreResult<Option<(ModelSpec, Vec<ModelSpec>)>> {
    let Some(selected) = selected_role(meta)? else {
        return Ok(None);
    };
    let document = stored_session_settings(meta)?
        .ok_or_else(|| session_setting_error("roles"))?;
    model_defaults_from_settings(&document, Some(&selected)).map(Some)
}

/// Parses the runtime-owned settings object from `SessionMeta.extra`, preserving unknown keys.
pub(crate) fn stored_session_settings(meta: &SessionMeta) -> CoreResult<Option<ConfigDocument>> {
    match meta.extra.get(session_metadata_keys::SESSION_SETTINGS) {
        None => Ok(None),
        Some(ConfigValue::Object(object)) => Ok(Some(object.clone())),
        Some(_) => Err(CoreError::Config(
            "reserved session settings must be a JSON object".to_string(),
        )),
    }
}

/// Reads the session's captured preset catalog (`AGT-API-03`, `PROTO-API-01`).
/// Legacy sessions without the field have no captured aliases.
pub(crate) fn session_model_presets(meta: &SessionMeta) -> CoreResult<ModelPresets> {
    match stored_session_settings(meta)? {
        Some(settings) if session_setting(&settings, model_presets::PATH).is_some() => {
            presets_from_session_settings(&settings)
        }
        _ => ModelPresets::new(BTreeMap::new()),
    }
}

/// Synchronous missing-only session settings and model initializer for atomic store transactions
/// (`PROTO-API-06`, `CQC-INV-90`). Current defaults are evaluated only for absent projections.
pub(crate) struct SessionSettingsInit {
    graph: BindingGraph,
    snapshot: Arc<ConfigSnapshot>,
    selection: Option<String>,
}

impl SessionSettingsInit {
    pub(crate) fn new(
        bindings: &AgentRuntimeBindings,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<Self> {
        Ok(Self {
            graph: bindings.graph()?,
            snapshot,
            selection: None,
        })
    }

    /// Supplies the creation-time main role selection for the frozen `agent_runtime.roles`
    /// projection (`AGT-API-03`, `CQC-INV-90`). Missing-only initialization never re-resolves a
    /// present selection, and instances without a selection record explicit absence as `null`.
    pub(crate) fn with_role(mut self, role: Option<&str>) -> Self {
        self.selection = role.map(str::to_string);
        self
    }

    pub(crate) fn validate_stored_settings(
        &self,
        meta: &SessionMeta,
    ) -> CoreResult<Option<ConfigDocument>> {
        let existing = stored_session_settings(meta)?;
        if let Some(settings) = existing.as_ref() {
            self.graph.validate_session_settings(settings)?;
        }
        Ok(existing)
    }

    pub(crate) fn validate_models(&self, meta: &SessionMeta) -> CoreResult<()> {
        SessionModelConfig::from_metadata(&meta.metadata).map(|_| ())
    }

    pub(crate) fn needs_initialization(
        &self,
        meta: &SessionMeta,
        existing: Option<&ConfigDocument>,
    ) -> bool {
        let settings_complete = match existing {
            Some(settings) => self.graph.session_settings_complete(settings),
            None => self.graph.session_settings_complete(&ConfigDocument::new()),
        };
        !settings_complete
            || !meta.metadata.contains_key(session_metadata_keys::MODEL)
            || !meta
                .metadata
                .contains_key(session_metadata_keys::MODEL_FALLBACKS)
    }
}

impl SessionSettingsInitializer for SessionSettingsInit {
    fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()> {
        let existing = stored_session_settings(meta)?;
        if let Some(settings) = existing.as_ref() {
            self.graph.validate_session_settings(settings)?;
        }
        let existing = existing.unwrap_or_default();
        // Only an absent selection path may be captured with the creation-time role; a present
        // value (including explicit null) is preserved and never re-resolved.
        let captured = match self.selection.as_deref() {
            Some(role) if session_setting(&existing, roles::PATH).is_none() => self
                .graph
                .capture_session_settings_with_selection(
                    Arc::clone(&self.snapshot),
                    roles::PATH,
                    role,
                )?,
            _ => self.graph.capture_missing_session_settings(
                Arc::clone(&self.snapshot),
                &existing,
            )?,
        };
        let mut merged = existing;
        for (path, value) in captured {
            merged.entry(path).or_insert(value);
        }
        self.graph.validate_session_settings(&merged)?;
        let selected = selected_role_in_document(&merged)?;
        SessionModelConfig::from_metadata(&meta.metadata)?;
        let (primary, fallbacks) = model_defaults_from_settings(&merged, selected.as_ref())?;
        if !meta.metadata.contains_key(session_metadata_keys::MODEL) {
            meta.metadata.insert(
                session_metadata_keys::MODEL.to_string(),
                primary.to_string(),
            );
        }
        if !meta
            .metadata
            .contains_key(session_metadata_keys::MODEL_FALLBACKS)
        {
            meta.metadata.insert(
                session_metadata_keys::MODEL_FALLBACKS.to_string(),
                ModelSpec::format_list(&fallbacks),
            );
        }
        SessionModelConfig::from_metadata(&meta.metadata)?;
        meta.extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            ConfigValue::Object(merged),
        );
        Ok(())
    }
}

fn field_declaration(
    key: FieldKey,
    path: FieldPath,
    final_value: FactId,
    default_value: FactId,
    null: FieldNull,
    apply: ApplyTiming,
    disclosure: DisclosurePolicy,
    persistence_sensitivity: PersistenceSensitivity,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_value,
        Some(default_value),
        FieldAbsent::DefaultFact,
        null,
        apply,
        None,
        disclosure,
        persistence_sensitivity,
    )
}

macro_rules! declare_field {
    ($field:ident) => {
        field_declaration(
            $field::KEY,
            $field::PATH,
            $field::FINAL.id(),
            $field::DEFAULT.id(),
            $field::NULL,
            $field::APPLY,
            $field::DISCLOSURE,
            $field::SENSITIVITY,
        )
    };
}

fn owner_declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        "agent_runtime",
        SECTION,
        "agent_runtime.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            declare_field!(enable_mailbox),
            declare_field!(enable_shared_workspace),
            declare_field!(enable_injection),
            declare_field!(enable_subagents),
            declare_field!(enable_model_info),
            declare_field!(enable_session_context),
            declare_field!(enable_context_trace),
            declare_field!(default_provider).with_scope(FieldScope::Workspace),
            declare_field!(default_model).with_scope(FieldScope::Workspace),
            declare_field!(default_thinking_level).with_scope(FieldScope::Workspace),
            declare_field!(fallback_models).with_scope(FieldScope::Workspace),
            declare_field!(model_presets).with_scope(FieldScope::Workspace),
            declare_field!(roles).with_scope(FieldScope::Workspace),
            declare_field!(system_prompt).with_scope(FieldScope::Workspace),
            declare_field!(temperature).with_scope(FieldScope::Workspace),
            declare_field!(max_tokens).with_scope(FieldScope::Workspace),
            declare_field!(request_timeout_ms).with_scope(FieldScope::Workspace),
            declare_field!(streaming_timeout_ms).with_scope(FieldScope::Workspace),
            declare_field!(max_retries).with_scope(FieldScope::Workspace),
            declare_field!(stream_responses),
            declare_field!(max_tool_iterations).with_scope(FieldScope::Workspace),
            declare_field!(max_concurrent_sessions),
            declare_field!(max_subagent_depth).with_scope(FieldScope::Workspace),
            declare_field!(max_concurrent_subagents).with_scope(FieldScope::Workspace),
            declare_field!(tool_batch_timeout_ms).with_scope(FieldScope::Workspace),
            declare_field!(auto_create_session),
            declare_field!(mailbox_capacity),
            declare_field!(system_prompts).with_scope(FieldScope::Workspace),
            declare_field!(time_context).with_scope(FieldScope::Workspace),
        ],
    )
}

macro_rules! register_field {
    ($owner:expr, $field:ident) => {{
        $owner.register_fact(FactDeclaration::new(
            $field::DEFAULT,
            ConfigResolutionContext::new(None),
            [],
            [],
            $field::default_value,
        ))?;
        $owner.register_fact(FactDeclaration::new(
            $field::FINAL,
            ConfigResolutionContext::new(None),
            [$field::KEY],
            [InputDeclaration::required($field::DEFAULT)],
            $field::final_value,
        ))?;
        Ok::<(), CoreError>(())
    }};
}

macro_rules! register_presentation {
    ($owner:expr, $field:ident) => {
        $owner.register_presentation(PresentationDeclaration::new(
            $field::PRESENTATION,
            $field::DESCRIPTION,
            [$field::FINAL.id(), $field::DEFAULT.id()],
            [$field::KEY],
        ))?
    };
    ($owner:expr, $field:ident, guide: $guide:expr, sources: $sources:expr, member_schema: $schema:expr, $syntax:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_member_schema($schema)
            .with_syntax($syntax)
            .with_guide($guide)
            .with_guide_sources($sources),
        )?
    };
    ($owner:expr, $field:ident, guide: $guide:expr, sources: $sources:expr, $syntax:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_syntax($syntax)
            .with_guide($guide)
            .with_guide_sources($sources),
        )?
    };
    ($owner:expr, $field:ident, guide: $guide:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_guide($guide),
        )?
    };
    ($owner:expr, $field:ident, guide: $guide:expr, member_schema: $schema:expr, $syntax:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_member_schema($schema)
            .with_syntax($syntax)
            .with_guide($guide),
        )?
    };
    ($owner:expr, $field:ident, guide: $guide:expr, $syntax:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_syntax($syntax)
            .with_guide($guide),
        )?
    };
    ($owner:expr, $field:ident, member_schema: $schema:expr, $syntax:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_member_schema($schema)
            .with_syntax($syntax),
        )?
    };
    ($owner:expr, $field:ident, $syntax:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $field::PRESENTATION,
                $field::DESCRIPTION,
                [$field::FINAL.id(), $field::DEFAULT.id()],
                [$field::KEY],
            )
            .with_syntax($syntax),
        )?
    };
}

/// Composition-bound owner bindings. The runtime retains this alongside its root scope.
pub(crate) struct AgentRuntimeBindings {
    registry: Arc<BindingRegistry>,
    owner: OwnerRegistration,
}

impl AgentRuntimeBindings {
    pub(crate) fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn graph(&self) -> CoreResult<BindingGraph> {
        self.verify()
            .map_err(|error| CoreError::Config(error.diagnostic(SECTION).to_string()))
    }

    pub(crate) fn evaluate(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<AgentRuntimeConfig> {
        let graph = self
            .verify()
            .map_err(|error| CoreError::Config(error.diagnostic(SECTION).to_string()))?;
        self.evaluate_with_graph(snapshot, &graph)
    }

    /// Evaluates one borrowed pinned snapshot without requiring an owned `Arc` from the caller.
    pub(crate) fn evaluate_snapshot(
        &self,
        snapshot: &ConfigSnapshot,
    ) -> CoreResult<AgentRuntimeConfig> {
        self.evaluate(Arc::new(snapshot.clone()))
    }

    pub(crate) fn evaluate_with_graph(
        &self,
        snapshot: Arc<ConfigSnapshot>,
        graph: &BindingGraph,
    ) -> CoreResult<AgentRuntimeConfig> {
        let evaluation = self.owner.evaluation(graph, snapshot)?;
        Ok(AgentRuntimeConfig {
            enable_mailbox: *evaluation.get(&enable_mailbox::FINAL)?,
            enable_shared_workspace: *evaluation.get(&enable_shared_workspace::FINAL)?,
            enable_injection: *evaluation.get(&enable_injection::FINAL)?,
            enable_subagents: *evaluation.get(&enable_subagents::FINAL)?,
            enable_model_info: *evaluation.get(&enable_model_info::FINAL)?,
            enable_session_context: *evaluation.get(&enable_session_context::FINAL)?,
            enable_context_trace: *evaluation.get(&enable_context_trace::FINAL)?,
            default_provider: evaluation.get(&default_provider::FINAL)?.as_ref().clone(),
            default_model: evaluation.get(&default_model::FINAL)?.as_ref().clone(),
            default_thinking_level: evaluation
                .get(&default_thinking_level::FINAL)?
                .as_ref()
                .clone(),
            fallback_models: evaluation.get(&fallback_models::FINAL)?.as_ref().clone(),
            model_presets: evaluation.get(&model_presets::FINAL)?.as_ref().clone(),
            roles: evaluation.get(&roles::FINAL)?.as_ref().clone(),
            system_prompt: evaluation.get(&system_prompt::FINAL)?.as_ref().clone(),
            temperature: *evaluation.get(&temperature::FINAL)?,
            max_tokens: *evaluation.get(&max_tokens::FINAL)?,
            request_timeout_ms: *evaluation.get(&request_timeout_ms::FINAL)?,
            streaming_timeout_ms: *evaluation.get(&streaming_timeout_ms::FINAL)?,
            max_retries: *evaluation.get(&max_retries::FINAL)?,
            stream_responses: *evaluation.get(&stream_responses::FINAL)?,
            max_tool_iterations: *evaluation.get(&max_tool_iterations::FINAL)?,
            max_concurrent_sessions: *evaluation.get(&max_concurrent_sessions::FINAL)?,
            max_subagent_depth: *evaluation.get(&max_subagent_depth::FINAL)?,
            max_concurrent_subagents: *evaluation.get(&max_concurrent_subagents::FINAL)?,
            tool_batch_timeout_ms: *evaluation.get(&tool_batch_timeout_ms::FINAL)?,
            auto_create_session: *evaluation.get(&auto_create_session::FINAL)?,
            mailbox_capacity: *evaluation.get(&mailbox_capacity::FINAL)?,
            system_prompts: evaluation.get(&system_prompts::FINAL)?.as_ref().clone(),
            time_context: *evaluation.get(&time_context::FINAL)?,
        })
    }
}

/// Registers the exact static owner fields, typed producers, safe rows, and canonical hook.
pub(crate) fn register(scope: &Scope) -> CoreResult<Arc<AgentRuntimeBindings>> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let owner = registry.register_owner(owner_declaration());

    register_field!(owner, enable_mailbox)?;
    register_field!(owner, enable_shared_workspace)?;
    register_field!(owner, enable_injection)?;
    register_field!(owner, enable_subagents)?;
    register_field!(owner, enable_model_info)?;
    register_field!(owner, enable_session_context)?;
    register_field!(owner, enable_context_trace)?;
    register_field!(owner, default_provider)?;
    register_field!(owner, default_model)?;
    register_field!(owner, default_thinking_level)?;
    register_field!(owner, fallback_models)?;
    register_field!(owner, model_presets)?;
    register_field!(owner, roles)?;
    register_field!(owner, system_prompt)?;
    register_field!(owner, temperature)?;
    register_field!(owner, max_tokens)?;
    register_field!(owner, request_timeout_ms)?;
    register_field!(owner, streaming_timeout_ms)?;
    register_field!(owner, max_retries)?;
    register_field!(owner, stream_responses)?;
    register_field!(owner, max_tool_iterations)?;
    register_field!(owner, max_concurrent_sessions)?;
    register_field!(owner, max_subagent_depth)?;
    register_field!(owner, max_concurrent_subagents)?;
    register_field!(owner, tool_batch_timeout_ms)?;
    register_field!(owner, auto_create_session)?;
    register_field!(owner, mailbox_capacity)?;
    register_field!(owner, system_prompts)?;
    register_field!(owner, time_context)?;

    owner.register_session_field(
        default_provider::KEY,
        encode_session_string,
        validate_session_provider,
    )?;
    owner.register_session_field(
        default_model::KEY,
        encode_session_string,
        validate_session_model,
    )?;
    owner.register_session_field(
        default_thinking_level::KEY,
        encode_session_string,
        validate_session_thinking_level,
    )?;
    owner.register_session_field(
        fallback_models::KEY,
        encode_session_string_list,
        validate_session_fallback_models,
    )?;
    owner.register_session_field(
        model_presets::KEY,
        encode_session_presets,
        validate_session_presets,
    )?;
    owner.register_session_selection(
        roles::KEY,
        encode_session_roles,
        validate_session_roles,
    )?;

    register_presentation!(owner, enable_mailbox, guide: ENABLE_MAILBOX_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, enable_shared_workspace, guide: ENABLE_SHARED_WORKSPACE_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, enable_injection, guide: ENABLE_INJECTION_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, enable_subagents, guide: ENABLE_SUBAGENTS_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, enable_model_info, guide: ENABLE_MODEL_INFO_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, enable_session_context, guide: ENABLE_SESSION_CONTEXT_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, enable_context_trace, guide: ENABLE_CONTEXT_TRACE_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, default_provider, guide: DEFAULT_MODEL_SPLIT_GUIDE, InputSyntax::SuggestedString { rule: "Use a nonempty provider name without whitespace or slash.", completion: ValueCompletion::Providers });
    register_presentation!(owner, default_model, guide: DEFAULT_MODEL_SPLIT_GUIDE, InputSyntax::SuggestedString { rule: "Use a nonempty model name without whitespace that forms a valid target with the provider and thinking level.", completion: ValueCompletion::Models });
    register_presentation!(owner, default_thinking_level, guide: DEFAULT_MODEL_SPLIT_GUIDE, InputSyntax::SuggestedString { rule: "Use default, auto, none, or a thinking level token without whitespace, colon, or comma.", completion: ValueCompletion::ThinkingLevels });
    register_presentation!(owner, fallback_models, guide: FALLBACK_MODELS_GUIDE, MODEL_TARGETS);
    register_presentation!(owner, model_presets, guide: MODEL_PRESETS_GUIDE, member_schema: PRESET_MEMBER_SCHEMA, PRESET_SYNTAX);
    register_presentation!(owner, roles, guide: ROLES_GUIDE, sources: &[GuideSource::ToolNames], member_schema: ROLES_MEMBER_SCHEMA, ROLE_SYNTAX);
    register_presentation!(owner, system_prompt, guide: SYSTEM_PROMPT_GUIDE, sources: &[GuideSource::ToolNames], InputSyntax::String);
    register_presentation!(owner, temperature, TEMPERATURE);
    register_presentation!(owner, max_tokens, U32_NONNEGATIVE);
    register_presentation!(owner, request_timeout_ms, guide: REQUEST_TIMEOUT_GUIDE, DURATION);
    register_presentation!(owner, streaming_timeout_ms, guide: STREAMING_TIMEOUT_GUIDE, DURATION);
    register_presentation!(owner, max_retries, guide: MAX_RETRIES_GUIDE, U32_NONNEGATIVE);
    register_presentation!(owner, stream_responses, InputSyntax::Bool);
    register_presentation!(owner, max_tool_iterations, U32_POSITIVE);
    register_presentation!(owner, max_concurrent_sessions, POSITIVE);
    register_presentation!(owner, max_subagent_depth, guide: MAX_SUBAGENT_DEPTH_GUIDE, U32_NONNEGATIVE);
    register_presentation!(owner, max_concurrent_subagents, POSITIVE);
    register_presentation!(owner, tool_batch_timeout_ms, guide: TOOL_BATCH_TIMEOUT_GUIDE, DURATION);
    register_presentation!(owner, auto_create_session, guide: AUTO_CREATE_SESSION_GUIDE, InputSyntax::Bool);
    register_presentation!(owner, mailbox_capacity, guide: MAILBOX_CAPACITY_GUIDE, POSITIVE);
    register_presentation!(owner, system_prompts, guide: SYSTEM_PROMPTS_GUIDE, sources: &[GuideSource::ToolNames], member_schema: SYSTEM_PROMPTS_MEMBER_SCHEMA, SYSTEM_PROMPTS_SYNTAX);
    register_presentation!(owner, time_context, guide: TIME_CONTEXT_GUIDE, TIME_CONTEXT_SYNTAX);

    let presentation_owner = owner.clone();
    scope
        .hooks()
        .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |scope, batch| {
            present(scope, batch, presentation_owner.clone())
        })?;

    Ok(Arc::new(AgentRuntimeBindings { registry, owner }))
}

macro_rules! project_if_requested {
    ($payload:expr, $owner:expr, $key:expr, $field:ident) => {
        if $key == $field::PRESENTATION {
            push_row(
                $payload,
                $owner,
                $field::PRESENTATION,
                $field::FINAL,
                $field::DEFAULT,
                $field::APPLY,
            )?;
        }
    };
}

macro_rules! project_default_if_requested {
    ($payload:expr, $owner:expr, $key:expr, $field:ident) => {
        if $key == $field::PRESENTATION {
            push_default_only(
                $payload,
                $owner,
                $field::PRESENTATION,
                $field::DEFAULT,
            )?;
        }
    };
}
fn present<'a>(
    _scope: &'a Scope,
    batch: &'a mut PresentationBatch,
    owner: OwnerRegistration,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
            project_owner_payload(payload, &owner)
        })?;
        Ok(HookOutcome::Continue)
    })
}

fn project_owner_payload(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if payload.is_default_only() {
        project_default_if_requested!(payload, owner, key, enable_mailbox);
        project_default_if_requested!(payload, owner, key, enable_shared_workspace);
        project_default_if_requested!(payload, owner, key, enable_injection);
        project_default_if_requested!(payload, owner, key, enable_subagents);
        project_default_if_requested!(payload, owner, key, enable_model_info);
        project_default_if_requested!(payload, owner, key, enable_session_context);
        project_default_if_requested!(payload, owner, key, enable_context_trace);
        project_default_if_requested!(payload, owner, key, default_provider);
        project_default_if_requested!(payload, owner, key, default_model);
        project_default_if_requested!(payload, owner, key, default_thinking_level);
        project_default_if_requested!(payload, owner, key, fallback_models);
        project_default_if_requested!(payload, owner, key, model_presets);
        project_default_if_requested!(payload, owner, key, roles);
        project_default_if_requested!(payload, owner, key, system_prompt);
        project_default_if_requested!(payload, owner, key, temperature);
        project_default_if_requested!(payload, owner, key, max_tokens);
        project_default_if_requested!(payload, owner, key, request_timeout_ms);
        project_default_if_requested!(payload, owner, key, streaming_timeout_ms);
        project_default_if_requested!(payload, owner, key, max_retries);
        project_default_if_requested!(payload, owner, key, stream_responses);
        project_default_if_requested!(payload, owner, key, max_tool_iterations);
        project_default_if_requested!(payload, owner, key, max_concurrent_sessions);
        project_default_if_requested!(payload, owner, key, max_subagent_depth);
        project_default_if_requested!(payload, owner, key, max_concurrent_subagents);
        project_default_if_requested!(payload, owner, key, tool_batch_timeout_ms);
        project_default_if_requested!(payload, owner, key, auto_create_session);
        project_default_if_requested!(payload, owner, key, mailbox_capacity);
        project_default_if_requested!(payload, owner, key, system_prompts);
        project_default_if_requested!(payload, owner, key, time_context);
        return Ok(());
    }
    project_if_requested!(payload, owner, key, enable_mailbox);
    project_if_requested!(payload, owner, key, enable_shared_workspace);
    project_if_requested!(payload, owner, key, enable_injection);
    project_if_requested!(payload, owner, key, enable_subagents);
    project_if_requested!(payload, owner, key, enable_model_info);
    project_if_requested!(payload, owner, key, enable_session_context);
    project_if_requested!(payload, owner, key, enable_context_trace);
    project_if_requested!(payload, owner, key, default_provider);
    project_if_requested!(payload, owner, key, default_model);
    project_if_requested!(payload, owner, key, default_thinking_level);
    project_if_requested!(payload, owner, key, fallback_models);
    project_if_requested!(payload, owner, key, model_presets);
    project_if_requested!(payload, owner, key, roles);
    project_if_requested!(payload, owner, key, system_prompt);
    project_if_requested!(payload, owner, key, temperature);
    project_if_requested!(payload, owner, key, max_tokens);
    project_if_requested!(payload, owner, key, request_timeout_ms);
    project_if_requested!(payload, owner, key, streaming_timeout_ms);
    project_if_requested!(payload, owner, key, max_retries);
    project_if_requested!(payload, owner, key, stream_responses);
    project_if_requested!(payload, owner, key, max_tool_iterations);
    project_if_requested!(payload, owner, key, max_concurrent_sessions);
    project_if_requested!(payload, owner, key, max_subagent_depth);
    project_if_requested!(payload, owner, key, max_concurrent_subagents);
    project_if_requested!(payload, owner, key, tool_batch_timeout_ms);
    project_if_requested!(payload, owner, key, auto_create_session);
    project_if_requested!(payload, owner, key, mailbox_capacity);
    project_if_requested!(payload, owner, key, system_prompts);
    project_if_requested!(payload, owner, key, time_context);
    Ok(())
}


trait PresentationProjection {
    fn effective(value: &Self) -> SafeDisplayValue;
    fn default_value(value: &Self) -> Option<SafeDisplayValue>;
}

impl PresentationProjection for String {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::string(value.clone())
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for Vec<String> {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::array(
            value
                .iter()
                .map(|item| SafeDisplayValue::string(item.clone()))
                .collect(),
        )
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for Option<String> {
    fn effective(value: &Self) -> SafeDisplayValue {
        match value {
            Some(value) => SafeDisplayValue::string(value.clone()),
            None => SafeDisplayValue::absent(),
        }
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        value
            .as_ref()
            .map(|value| SafeDisplayValue::string(value.clone()))
    }
}

impl PresentationProjection for BTreeMap<String, AgentRoleConfig> {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::inline_table(
            value
                .iter()
                .map(|(name, role)| (name.clone(), project_role(role)))
                .collect(),
        )
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for BTreeMap<String, Vec<String>> {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::inline_table(value.iter()
            .map(|(name, targets)| (name.clone(), <Vec<String> as PresentationProjection>::effective(targets)))
            .collect())
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

fn project_role(role: &AgentRoleConfig) -> SafeDisplayValue {
    let allowed_tools = match &role.allowed_tools {
        Some(tools) => SafeDisplayValue::array(
            tools
                .iter()
                .map(|tool| SafeDisplayValue::string(tool.clone()))
                .collect(),
        ),
        None => SafeDisplayValue::absent(),
    };
    SafeDisplayValue::inline_table(vec![
        (
            "scope".to_string(),
            SafeDisplayValue::string(role.scope.as_str()),
        ),
        (
            "description".to_string(),
            SafeDisplayValue::string(role.description.clone()),
        ),
        (
            "model".to_string(),
            <Option<String> as PresentationProjection>::effective(&role.model),
        ),
        (
            "fallback_models".to_string(),
            SafeDisplayValue::array(
                role.fallback_models
                    .iter()
                    .map(|model| SafeDisplayValue::string(model.clone()))
                    .collect(),
            ),
        ),
        (
            "system_prompt".to_string(),
            <Option<String> as PresentationProjection>::effective(&role.system_prompt),
        ),
        ("allowed_tools".to_string(), allowed_tools),
        (
            "max_iterations".to_string(),
            <Option<u32> as PresentationProjection>::effective(&role.max_iterations),
        ),
        (
            "temperature".to_string(),
            <Option<f32> as PresentationProjection>::effective(&role.temperature),
        ),
        (
            "max_tokens".to_string(),
            <Option<u32> as PresentationProjection>::effective(&role.max_tokens),
        ),
    ])
}

fn project_prompt_condition(condition: &PromptCondition) -> SafeDisplayValue {
    let mut entries = Vec::new();
    if let Some(role) = &condition.role {
        entries.push(("role".to_string(), SafeDisplayValue::string(role.clone())));
    }
    if let Some(kind) = condition.agent_kind {
        entries.push((
            "agent_kind".to_string(),
            SafeDisplayValue::string(match kind {
                AgentKind::Main => "main",
                AgentKind::Subagent => "subagent",
            }),
        ));
    }
    if let Some(provider) = &condition.provider {
        entries.push(("provider".to_string(), SafeDisplayValue::string(provider.clone())));
    }
    if let Some(model) = &condition.model {
        entries.push(("model".to_string(), SafeDisplayValue::string(model.clone())));
    }
    if let Some(thinking_level) = &condition.thinking_level {
        entries.push((
            "thinking_level".to_string(),
            SafeDisplayValue::string(thinking_level.clone()),
        ));
    }
    if let Some(tool_enabled) = &condition.tool_enabled {
        entries.push((
            "tool_enabled".to_string(),
            SafeDisplayValue::string(tool_enabled.clone()),
        ));
    }
    if let Some(has_directory) = condition.has_directory {
        entries.push((
            "has_directory".to_string(),
            SafeDisplayValue::boolean(has_directory),
        ));
    }
    if let Some(all) = &condition.all {
        entries.push((
            "all".to_string(),
            SafeDisplayValue::array(all.iter().map(project_prompt_condition).collect()),
        ));
    }
    if let Some(any) = &condition.any {
        entries.push((
            "any".to_string(),
            SafeDisplayValue::array(any.iter().map(project_prompt_condition).collect()),
        ));
    }
    if let Some(not) = &condition.not {
        entries.push(("not".to_string(), project_prompt_condition(not)));
    }
    SafeDisplayValue::inline_table(entries)
}

fn project_enabled_if(value: &Value) -> SafeDisplayValue {
    match value {
        Value::Bool(flag) => SafeDisplayValue::boolean(*flag),
        Value::Number(number) => number
            .as_i64()
            .map_or_else(SafeDisplayValue::absent, |raw| SafeDisplayValue::integer(raw)),
        Value::String(raw) => SafeDisplayValue::string(raw.clone()),
        _ => SafeDisplayValue::absent(),
    }
}

fn project_system_prompt_rule(rule: &SystemPromptRuleConfig) -> SafeDisplayValue {
    let when = rule
        .when
        .as_ref()
        .map_or_else(SafeDisplayValue::absent, project_prompt_condition);
    let enabled_if = rule
        .enabled_if
        .as_ref()
        .map_or_else(SafeDisplayValue::absent, project_enabled_if);
    SafeDisplayValue::inline_table(vec![
        ("id".to_string(), SafeDisplayValue::string(rule.id.clone())),
        ("kind".to_string(), SafeDisplayValue::string(rule.kind.clone())),
        (
            "order".to_string(),
            SafeDisplayValue::integer(i64::from(rule.order)),
        ),
        (
            "placement".to_string(),
            SafeDisplayValue::string(rule.placement.clone()),
        ),
        (
            "enabled".to_string(),
            SafeDisplayValue::boolean(rule.enabled),
        ),
        ("text".to_string(), SafeDisplayValue::string(rule.text.clone())),
        ("when".to_string(), when),
        ("enabled_if".to_string(), enabled_if),
    ])
}

impl PresentationProjection for TimeContextMode {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::string(value.as_str())
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for Vec<SystemPromptRuleConfig> {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::array(value.iter().map(project_system_prompt_rule).collect())
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for bool {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::boolean(*value)
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for u64 {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::integer(*value)
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for u32 {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::integer(u64::from(*value))
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for usize {
    fn effective(value: &Self) -> SafeDisplayValue {
        SafeDisplayValue::integer(*value as u64)
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        Some(Self::effective(value))
    }
}

impl PresentationProjection for Option<f32> {
    fn effective(value: &Self) -> SafeDisplayValue {
        match value {
            Some(value) => SafeDisplayValue::float(f64::from(*value)),
            None => SafeDisplayValue::absent(),
        }
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        value
            .as_ref()
            .map(|value| SafeDisplayValue::float(f64::from(*value)))
    }
}

impl PresentationProjection for Option<u32> {
    fn effective(value: &Self) -> SafeDisplayValue {
        match value {
            Some(value) => SafeDisplayValue::integer(u64::from(*value)),
            None => SafeDisplayValue::absent(),
        }
    }

    fn default_value(value: &Self) -> Option<SafeDisplayValue> {
        value
            .as_ref()
            .map(|value| SafeDisplayValue::integer(u64::from(*value)))
    }
}

fn push_default_only<T: PresentationProjection + Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    default_fact: FactKey<T>,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &key, &default_fact)? else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::default_only(key, T::default_value(default.as_ref())),
    )
}

fn push_row<T: PresentationProjection + Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    final_fact: FactKey<T>,
    default_fact: FactKey<T>,
    apply: ApplyTiming,
) -> CoreResult<()> {
    let Some(effective) = payload.evaluation(owner, &key, &final_fact)? else {
        return Ok(());
    };
    let Some(default) = payload.evaluation(owner, &key, &default_fact)? else {
        return Ok(());
    };
    let field = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.path().segments() == key.path().segments())
        .ok_or_else(|| CoreError::Config("agent_runtime presentation field is missing".to_string()))?;
    let source = payload.evidence().source(field);
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(T::default_value(default.as_ref())),
            Disclosure::Known(T::effective(effective.as_ref())),
            Disclosure::Known(apply),
            source,
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::{defaults, register, AgentRuntimeBindings, SessionSettingsInit, SECTION};
    use rcode_config_contract::{
        ApplyTiming, Disclosure, EvidenceSet, FieldSourceEvidence, GuideSource,
        PendingObservation, PresentationBatch, PresentationEvidence, PresentationInput,
        PresentationRequest, PresentationView, SafeDisplayValue, SourceFlags,
    };
    use rcode_core::{ConfigDocument, ConfigPath, Scope};
    use rcode_protocol::{
        session_metadata_keys, SessionMeta, SessionSettingsInitializer,
    };
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn register_bindings(
        document: ConfigDocument,
    ) -> (Arc<AgentRuntimeBindings>, Arc<rcode_core::ConfigSnapshot>) {
        let scope = Scope::new_root(document);
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        (bindings, scope.config())
    }

    #[test]
    fn field_scope_opts_in_exactly_eighteen_approved_leaves() {
        use rcode_config_contract::FieldScope;
        use std::collections::BTreeSet;

        const WORKSPACE_LEAVES: [&str; 18] = [
            "default_provider",
            "default_model",
            "default_thinking_level",
            "fallback_models",
            "model_presets",
            "roles",
            "system_prompt",
            "system_prompts",
            "time_context",
            "temperature",
            "max_tokens",
            "request_timeout_ms",
            "streaming_timeout_ms",
            "tool_batch_timeout_ms",
            "max_retries",
            "max_tool_iterations",
            "max_subagent_depth",
            "max_concurrent_subagents",
        ];
        const GLOBAL_LEAVES: [&str; 11] = [
            "enable_mailbox",
            "enable_shared_workspace",
            "enable_injection",
            "enable_subagents",
            "enable_model_info",
            "enable_session_context",
            "enable_context_trace",
            "stream_responses",
            "max_concurrent_sessions",
            "auto_create_session",
            "mailbox_capacity",
        ];

        let (bindings, _) = register_bindings(ConfigDocument::new());
        let graph = bindings.graph().expect("verified binding graph");
        let mut observed_workspace = BTreeSet::new();
        for name in WORKSPACE_LEAVES {
            let path = ConfigPath::new([SECTION, name]).expect("field path");
            assert_eq!(
                graph.field_scope(&path),
                Some(FieldScope::Workspace),
                "agent_runtime.{name} must be Workspace"
            );
            observed_workspace.insert(name);
            let child = ConfigPath::new([SECTION, name, "child"]).expect("child path");
            assert_eq!(
                graph.enclosing_field_scope(&child),
                Some(FieldScope::Workspace),
                "agent_runtime.{name} subtree must inherit Workspace admission"
            );
        }
        assert_eq!(observed_workspace.len(), 18);

        for name in GLOBAL_LEAVES {
            let path = ConfigPath::new([SECTION, name]).expect("global field path");
            assert_eq!(
                graph.field_scope(&path),
                Some(FieldScope::Global),
                "agent_runtime.{name} must remain Global"
            );
            assert_ne!(
                graph.enclosing_field_scope(&path),
                Some(FieldScope::Workspace)
            );
        }

        let prefix = ConfigPath::new([SECTION]).expect("section prefix path");
        assert_eq!(graph.field_scope(&prefix), None);
        assert_eq!(graph.enclosing_field_scope(&prefix), None);

        // Cross-check that no other declared owner leaf opts into Workspace.
        let declared = super::owner_declaration();
        let declared_workspace: BTreeSet<&str> = declared
            .fields
            .iter()
            .filter(|field| field.scope() == FieldScope::Workspace)
            .map(|field| field.key.name())
            .collect();
        assert_eq!(declared_workspace, observed_workspace);
        assert_eq!(declared.fields.len(), WORKSPACE_LEAVES.len() + GLOBAL_LEAVES.len());
    }

    #[test]
    fn workspace_scope_opt_in_keeps_existing_apply_timings() {
        use rcode_config_contract::FieldScope;

        let declaration = super::owner_declaration();
        let expected = [
            ("default_provider", ApplyTiming::NewSession),
            ("default_model", ApplyTiming::NewSession),
            ("default_thinking_level", ApplyTiming::NewSession),
            ("fallback_models", ApplyTiming::NewSession),
            ("model_presets", ApplyTiming::NewSession),
            ("roles", ApplyTiming::NextTurn),
            ("system_prompt", ApplyTiming::NextTurn),
            ("system_prompts", ApplyTiming::NextTurn),
            ("time_context", ApplyTiming::NextTurn),
            ("temperature", ApplyTiming::NextTurn),
            ("max_tokens", ApplyTiming::NextTurn),
            ("request_timeout_ms", ApplyTiming::NextTurn),
            ("streaming_timeout_ms", ApplyTiming::NextTurn),
            ("tool_batch_timeout_ms", ApplyTiming::NextTurn),
            ("max_retries", ApplyTiming::NextTurn),
            ("max_tool_iterations", ApplyTiming::NextTurn),
            ("max_subagent_depth", ApplyTiming::NextTurn),
            ("max_concurrent_subagents", ApplyTiming::NextTurn),
        ];
        for (name, timing) in expected {
            let field = declaration
                .fields
                .iter()
                .find(|field| field.key.name() == name)
                .expect("declared field");
            assert_eq!(field.scope(), FieldScope::Workspace);
            assert_eq!(field.apply, timing, "ApplyTiming changed for {name}");
        }
        for (name, timing) in [
            ("enable_mailbox", ApplyTiming::NextTurn),
            ("stream_responses", ApplyTiming::NextTurn),
            ("max_concurrent_sessions", ApplyTiming::NextUse),
            ("auto_create_session", ApplyTiming::NextTurn),
            ("mailbox_capacity", ApplyTiming::OwnerDefined("agent_context_creation")),
        ] {
            let field = declaration
                .fields
                .iter()
                .find(|field| field.key.name() == name)
                .expect("declared global field");
            assert_eq!(field.scope(), FieldScope::Global);
            assert_eq!(field.apply, timing, "Global ApplyTiming changed for {name}");
        }
    }

    #[test]
    fn captured_preset_and_role_defaults_keep_order_after_config_changes() {
        let mut settings = ConfigDocument::new();
        settings.insert("agent_runtime.default_provider".into(), json!("p"));
        settings.insert("agent_runtime.default_model".into(), json!("@fast"));
        settings.insert("agent_runtime.default_thinking_level".into(), json!("default"));
        settings.insert("agent_runtime.fallback_models".into(), json!(["@backup"]));
        settings.insert("agent_runtime.model_presets".into(), json!({
            "fast": ["p/a:default", "p/b:high"],
            "backup": ["p/b:high", "p/c:none"]
        }));
        let (primary, fallbacks) = super::model_defaults_from_settings(&settings, None).unwrap();
        assert_eq!(primary.to_string(), "p/a:default");
        assert_eq!(
            fallbacks.iter().map(ToString::to_string).collect::<Vec<_>>(),
            vec!["p/b:high", "p/c:none"]
        );
        let role = super::SelectedRole {
            name: "worker".into(),
            config: super::AgentRoleConfig {
                description: "worker".into(),
                model: Some("@backup".into()),
                ..Default::default()
            },
        };
        let (primary, fallbacks) = super::model_defaults_from_settings(&settings, Some(&role)).unwrap();
        assert_eq!(primary.to_string(), "p/b:high");
        assert_eq!(
            fallbacks.iter().map(ToString::to_string).collect::<Vec<_>>(),
            vec!["p/c:none", "p/b:high"]
        );
    }

    #[test]
    fn complete_stored_settings_ignore_failing_current_session_defaults() {
        let mut current = ConfigDocument::new();
        current.insert(
            SECTION.to_string(),
            json!({
                "default_provider": "invalid/provider",
                "default_model": "bad-model",
                "default_thinking_level": "high",
                "fallback_models": []
            }),
        );
        let (bindings, snapshot) = register_bindings(current);
        let init = SessionSettingsInit::new(&bindings, snapshot)
            .expect("session settings initializer binds the verified graph");
        let mut settings = ConfigDocument::new();
        settings.insert(
            "agent_runtime.default_provider".to_string(),
            json!("stored-provider"),
        );
        settings.insert(
            "agent_runtime.default_model".to_string(),
            json!("stored-model"),
        );
        settings.insert(
            "agent_runtime.default_thinking_level".to_string(),
            json!("minimal"),
        );
        settings.insert(
            "agent_runtime.fallback_models".to_string(),
            json!([]),
        );
        settings.insert("agent_runtime.model_presets".to_string(), json!({}));
        let mut extra = serde_json::Map::new();
        extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::Value::Object(settings),
        );
        let mut meta = SessionMeta {
            session_id: rcode_protocol::SessionId::new("complete-settings"),
            title: None,
            directory: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::from([(
                session_metadata_keys::MODEL_FALLBACKS.to_string(),
                String::new(),
            )]),
            extra,
        };
        let existing = init
            .validate_stored_settings(&meta)
            .expect("existing stored settings validate");
        assert!(init.needs_initialization(&meta, existing.as_ref()));
        init.initialize(&mut meta)
            .expect("missing model derives from captured settings without current defaults");
        assert_eq!(
            meta.metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("stored-provider/stored-model:minimal")
        );
        let existing = init
            .validate_stored_settings(&meta)
            .expect("merged stored settings validate");
        assert!(!init.needs_initialization(&meta, existing.as_ref()));
    }

    #[test]
    fn facts_use_the_supplied_candidate_and_static_role_collection() {
        let mut first = ConfigDocument::new();
        first.insert(
            "agent_runtime".to_string(),
            json!({
                "default_model": "pinned-model",
                "default_thinking_level": "high",
                "request_timeout_ms": "2m",
                "streaming_timeout_ms": "1h",
                "enable_mailbox": false,
                "enable_model_info": false,
                "enable_context_trace": false,
                "roles": {
                    "worker": {
                        "description": "Worker role",
                        "system_prompt": "private role prompt"
                    }
                }
            }),
        );
        let (owner_bindings, pinned) = register_bindings(first);

        let mut later = ConfigDocument::new();
        later.insert(
            "agent_runtime".to_string(),
            json!({ "default_model": "effective-model" }),
        );
        let (_, effective) = register_bindings(later);

        let roles_path =
            ConfigPath::new(["agent_runtime", "roles"]).expect("static role collection");
        assert_eq!(
            owner_bindings
                .registry
                .persistence_sensitivity(&roles_path)
                .expect("role collection metadata"),
            Some(super::PersistenceSensitivity::Ordinary)
        );
        let dynamic_role_path = ConfigPath::new([
            "agent_runtime",
            "roles",
            "worker",
            "system_prompt",
        ])
        .expect("candidate role path");
        assert_eq!(
            owner_bindings
                .registry
                .persistence_sensitivity(&dynamic_role_path)
                .expect("dynamic role paths remain unowned"),
            None
        );

        let pinned_config = owner_bindings
            .evaluate(Arc::clone(&pinned))
            .expect("pinned candidate");
        let effective_config = owner_bindings
            .evaluate(Arc::clone(&effective))
            .expect("effective candidate");

        assert_eq!(pinned_config.default_model, "pinned-model");
        assert_eq!(pinned_config.default_thinking_level, "high");
        assert_eq!(pinned_config.request_timeout_ms, 120_000);
        assert_eq!(pinned_config.streaming_timeout_ms, 3_600_000);
        assert!(!pinned_config.enable_mailbox);
        assert!(!pinned_config.enable_model_info);
        assert!(!pinned_config.enable_context_trace);
        assert!(pinned_config.enable_shared_workspace);
        assert!(pinned_config.enable_injection);
        assert!(pinned_config.enable_subagents);
        assert!(pinned_config.enable_session_context);
        assert_eq!(
            pinned_config.roles["worker"]
                .system_prompt
                .as_deref(),
            Some("private role prompt")
        );
        assert_eq!(effective_config.default_model, "effective-model");
        assert!(effective_config.enable_mailbox);
        assert!(effective_config.enable_model_info);
        assert!(effective_config.enable_context_trace);
        assert_eq!(
            effective_config.default_thinking_level,
            defaults::DEFAULT_THINKING_LEVEL
        );
        assert_eq!(
            effective_config.request_timeout_ms,
            defaults::REQUEST_TIMEOUT_MS
        );
        assert_eq!(
            effective_config.streaming_timeout_ms,
            defaults::STREAMING_TIMEOUT_MS
        );
        assert_eq!(
            pinned.raw_section(SECTION).expect("raw pinned section")["streaming_timeout_ms"],
            json!("1h")
        );
        assert_eq!(
            pinned.raw_section(SECTION).expect("raw pinned section")["request_timeout_ms"],
            json!("2m")
        );
    }

    #[test]
    fn protected_prompt_and_roles_use_public_names() {
        let (bindings, _) = register_bindings(ConfigDocument::new());
        let graph = bindings.registry.verify().expect("verified owner graph");
        assert!(graph.protected_entries().is_empty());
        assert!(graph
            .select_protected_entries(&["agent_runtime".to_string()])
            .is_empty());
        let metadata = graph.select_presentation_metadata(&["agent_runtime".to_string()]);
        let dynamic_role_path = ConfigPath::new([
            "agent_runtime",
            "roles",
            "worker",
            "system_prompt",
        ])
        .expect("candidate role path");
        assert!(!graph.is_authorized_public_path(&dynamic_role_path));
        for (name, field, sensitivity) in [
            (
                "agent_runtime.roles",
                "roles",
                super::PersistenceSensitivity::Ordinary,
            ),
            (
                "agent_runtime.system_prompt",
                "system_prompt",
                super::PersistenceSensitivity::Sensitive,
            ),
        ] {
            let selected = metadata
                .iter()
                .find(|metadata| metadata.key().name() == name)
                .expect("public view metadata");
            assert_eq!(
                selected.key().path().segments(),
                [SECTION, field].as_slice()
            );
            let path = ConfigPath::new([SECTION, field]).expect("field path");
            assert!(graph.is_authorized_public_path(&path));
            assert_eq!(
                bindings
                    .registry
                    .persistence_sensitivity(&path)
                    .expect("persistence sensitivity metadata"),
                Some(sensitivity)
            );
        }
    }

    #[test]
    fn role_and_prompt_guides_append_tool_names() {
        let (bindings, _) = register_bindings(ConfigDocument::new());
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified metadata");
        for name in [
            "agent_runtime.roles",
            "agent_runtime.system_prompt",
            "agent_runtime.system_prompts",
        ] {
            let item = metadata
                .iter()
                .find(|item| item.key().name() == name)
                .expect("guide metadata");
            assert!(
                item.guide_sources()
                    .iter()
                    .any(|source| matches!(source, GuideSource::ToolNames)),
                "{name} must append public tool names"
            );
        }
        let fallback = metadata
            .iter()
            .find(|item| item.key().name() == "agent_runtime.fallback_models")
            .expect("fallback metadata");
        assert!(fallback.guide_sources().is_empty());
    }

    #[test]
    fn presentation_metadata_declares_static_input_syntax() {
        // AGT-ACC-35, CQC-API-02: every public field has static syntax.
        let (bindings, _) = register_bindings(ConfigDocument::new());
        let metadata = bindings.registry.presentation_metadata().expect("verified metadata");
        assert_eq!(metadata.len(), 29);
        assert!(metadata.iter().all(|item| item.syntax().is_some()));
        for name in [
            "agent_runtime.enable_mailbox",
            "agent_runtime.enable_shared_workspace",
            "agent_runtime.enable_injection",
            "agent_runtime.enable_subagents",
            "agent_runtime.enable_model_info",
            "agent_runtime.enable_session_context",
            "agent_runtime.enable_context_trace",
        ] {
            let item = metadata
                .iter()
                .find(|item| item.key().name() == name)
                .unwrap_or_else(|| panic!("missing enable switch metadata {name}"));
            assert_eq!(
                item.syntax(),
                Some(rcode_config_contract::InputSyntax::Bool),
                "{name} must declare boolean syntax"
            );
            assert!(
                !item.description().trim().is_empty(),
                "{name} must describe the setting"
            );
            let guide = item.guide().unwrap_or_else(|| panic!("{name} must have a guide"));
            assert!(
                guide.contains("defaults to `true`"),
                "{name} guide must document its default"
            );
            assert!(
                guide.contains("NextTurn"),
                "{name} guide must document its timing"
            );
        }
        let roles = metadata.iter().find(|item| item.key().name() == "agent_runtime.roles")
            .expect("roles metadata");
        let Some(rcode_config_contract::InputSyntax::Map(map)) = roles.syntax() else {
            panic!("roles must be a map");
        };
        assert!(map.key.non_empty);
        assert!(map.key.rule.is_some());
        assert_eq!(map.key_completion, rcode_config_contract::MapKeyCompletion::ConfiguredIds);
        let rcode_config_contract::InputSyntax::Object(object) = map.value else {
            panic!("role must be an object");
        };
        assert_eq!(object.unknown_fields, rcode_config_contract::UnknownFields::Reject);
        assert_eq!(object.fields.len(), 9);
        let field = |name| object.fields.iter().find(|field| field.name == name).expect("role field");
        assert!(field("description").required);
        assert!(matches!(field("description").syntax, rcode_config_contract::InputSyntax::ConstrainedString(_)));
        assert!(matches!(field("scope").syntax, rcode_config_contract::InputSyntax::Enum(&["main", "subagent", "all"])));
        assert!(matches!(field("model").syntax, rcode_config_contract::InputSyntax::SuggestedString { completion: rcode_config_contract::ValueCompletion::ModelSpecs, .. }));
        assert!(matches!(field("fallback_models").syntax, rcode_config_contract::InputSyntax::Array(_)));
        assert!(matches!(field("system_prompt").syntax, rcode_config_contract::InputSyntax::String));
        assert!(matches!(field("allowed_tools").syntax, rcode_config_contract::InputSyntax::Array(_)));
        assert!(matches!(field("max_iterations").syntax, rcode_config_contract::InputSyntax::Integer(value) if value.min == Some(1)));
        assert!(matches!(field("temperature").syntax, rcode_config_contract::InputSyntax::Float(value) if value.finite));
        assert!(matches!(field("max_tokens").syntax, rcode_config_contract::InputSyntax::Integer(value) if value.min == Some(0)));
        assert!(object.fields.iter().filter(|field| field.name != "description").all(|field| !field.required));
        assert!(metadata.iter().all(|item| match item.syntax() {
            Some(rcode_config_contract::InputSyntax::Map(map)) => {
                matches!(item.key().name(), "agent_runtime.roles" | "agent_runtime.model_presets")
                    && map.key_completion == rcode_config_contract::MapKeyCompletion::ConfiguredIds
            }
            _ => true,
        }));
    }

    #[test]
    fn role_presentation_declares_known_member_schema() {
        let (bindings, _) = register_bindings(ConfigDocument::new());
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let roles = metadata
            .iter()
            .find(|item| item.key().name() == "agent_runtime.roles")
            .expect("role presentation metadata");
        assert_eq!(roles.member_schema(), Some(&super::ROLES_MEMBER_SCHEMA));
        assert!(roles.member_selection().is_none());
    }

    #[tokio::test]
    async fn pinned_presentation_uses_typed_effective_projections() {
        let mut document = ConfigDocument::new();
        document.insert(
            "agent_runtime".to_string(),
            json!({
                "default_provider": "openai",
                "fallback_models": ["backup-model"],
                "system_prompt": "Main prompt \"quoted\"\nline",
                "roles": {
                    "worker": {
                        "description": "Worker role",
                        "model": "openai/gpt-4o:high",
                        "fallback_models": ["openai/gpt-4o:default"],
                        "system_prompt": "Worker prompt",
                        "allowed_tools": ["read", "edit"],
                        "max_iterations": 5,
                        "temperature": 0.25,
                        "max_tokens": 512
                    },
                    "alpha": {
                        "scope": "subagent",
                        "description": "Alpha role"
                    }
                },
                "temperature": 0.5,
                "max_tokens": null,
                "stream_responses": false,
                "enable_context_trace": false,
                "max_concurrent_sessions": 12
            }),
        );
        let scope = Scope::new_root(document);
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        let snapshot = scope.config();
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let names = [
            "agent_runtime.default_provider",
            "agent_runtime.fallback_models",
            "agent_runtime.system_prompt",
            "agent_runtime.roles",
            "agent_runtime.temperature",
            "agent_runtime.max_tokens",
            "agent_runtime.stream_responses",
            "agent_runtime.enable_context_trace",
            "agent_runtime.max_concurrent_sessions",
        ];
        let entries = names
            .iter()
            .copied()
            .map(|name| {
                let metadata = metadata
                    .iter()
                    .find(|metadata| metadata.key().name() == name)
                    .expect("selected metadata")
                    .clone();
                let fields: Vec<FieldSourceEvidence> = metadata
                    .field_closure()
                    .iter()
                    .map(|field| FieldSourceEvidence {
                        path: *field.path(),
                        source: SourceFlags {
                            file: true,
                            ..SourceFlags::default()
                        },
                    })
                    .collect();
                let evidence = PresentationEvidence::from_exact_view(
                    snapshot.clone(),
                    EvidenceSet::new(
                        fields,
                        Some(PendingObservation::from_exact_pin(
                            snapshot.clone(),
                            Vec::new(),
                        )),
                    ),
                );
                (
                    PresentationRequest {
                        view: PresentationView::Pinned,
                        metadata,
                    },
                    PresentationInput::from_selected_view(
                        PresentationView::Pinned,
                        snapshot.clone(),
                        evidence,
                    ),
                )
            })
            .collect();
        let rows = PresentationBatch::new(entries, bindings.registry.verify().unwrap())
            .expect("pinned batch")
            .dispatch(&scope)
            .await
            .expect("pinned dispatch");
        assert_eq!(rows.len(), names.len());
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("pinned row")
        };
        assert_eq!(
            row("agent_runtime.default_provider").effective,
            Disclosure::Known(SafeDisplayValue::string("openai"))
        );
        assert_eq!(
            row("agent_runtime.fallback_models").effective,
            Disclosure::Known(SafeDisplayValue::array(vec![SafeDisplayValue::string(
                "backup-model"
            )]))
        );
        assert_eq!(
            row("agent_runtime.system_prompt").effective,
            Disclosure::Known(SafeDisplayValue::string(
                "Main prompt \"quoted\"\nline"
            ))
        );
        let alpha_role = SafeDisplayValue::inline_table(vec![
            (
                "scope".to_string(),
                SafeDisplayValue::string("subagent"),
            ),
            (
                "description".to_string(),
                SafeDisplayValue::string("Alpha role"),
            ),
            ("model".to_string(), SafeDisplayValue::absent()),
            (
                "fallback_models".to_string(),
                SafeDisplayValue::array(Vec::new()),
            ),
            ("system_prompt".to_string(), SafeDisplayValue::absent()),
            ("allowed_tools".to_string(), SafeDisplayValue::absent()),
            ("max_iterations".to_string(), SafeDisplayValue::absent()),
            ("temperature".to_string(), SafeDisplayValue::absent()),
            ("max_tokens".to_string(), SafeDisplayValue::absent()),
        ]);
        let worker_role = SafeDisplayValue::inline_table(vec![
            (
                "scope".to_string(),
                SafeDisplayValue::string("all"),
            ),
            (
                "description".to_string(),
                SafeDisplayValue::string("Worker role"),
            ),
            (
                "model".to_string(),
                SafeDisplayValue::string("openai/gpt-4o:high"),
            ),
            (
                "fallback_models".to_string(),
                SafeDisplayValue::array(vec![SafeDisplayValue::string(
                    "openai/gpt-4o:default",
                )]),
            ),
            (
                "system_prompt".to_string(),
                SafeDisplayValue::string("Worker prompt"),
            ),
            (
                "allowed_tools".to_string(),
                SafeDisplayValue::array(vec![
                    SafeDisplayValue::string("read"),
                    SafeDisplayValue::string("edit"),
                ]),
            ),
            (
                "max_iterations".to_string(),
                SafeDisplayValue::integer(5u32),
            ),
            ("temperature".to_string(), SafeDisplayValue::float(0.25)),
            (
                "max_tokens".to_string(),
                SafeDisplayValue::integer(512u32),
            ),
        ]);
        let roles = SafeDisplayValue::inline_table(vec![
            ("alpha".to_string(), alpha_role),
            ("worker".to_string(), worker_role),
        ]);
        let rendered = roles.as_str();
        assert!(
            rendered.find("alpha = ").expect("alpha identifier")
                < rendered.find("worker = ").expect("worker identifier")
        );
        assert!(rendered.contains("\"Worker prompt\""));
        assert_eq!(
            row("agent_runtime.roles").effective,
            Disclosure::Known(roles)
        );
        assert_eq!(
            row("agent_runtime.temperature").effective,
            Disclosure::Known(SafeDisplayValue::float(0.5))
        );
        assert_eq!(
            row("agent_runtime.max_tokens").effective,
            Disclosure::Known(SafeDisplayValue::absent())
        );
        assert_eq!(
            row("agent_runtime.stream_responses").effective,
            Disclosure::Known(SafeDisplayValue::boolean(false))
        );
        assert_eq!(
            row("agent_runtime.enable_context_trace").effective,
            Disclosure::Known(SafeDisplayValue::boolean(false))
        );
        assert_eq!(
            row("agent_runtime.enable_context_trace").apply,
            Disclosure::Known(ApplyTiming::NextTurn)
        );
        assert_eq!(
            row("agent_runtime.max_concurrent_sessions").effective,
            Disclosure::Known(SafeDisplayValue::integer(12u64))
        );
        for row in &rows {
            assert_eq!(
                row.source,
                Disclosure::Known(SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                })
            );
            assert_eq!(row.pending, Disclosure::Withheld);
            assert_eq!(row.origin, Disclosure::Withheld);
        }
    }

    #[tokio::test]
    async fn default_only_presentation_uses_typed_source_free_defaults() {
        let scope = Scope::new_root(ConfigDocument::new());
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        let snapshot = scope.config();
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let names = [
            "agent_runtime.enable_mailbox",
            "agent_runtime.enable_shared_workspace",
            "agent_runtime.enable_injection",
            "agent_runtime.enable_subagents",
            "agent_runtime.enable_model_info",
            "agent_runtime.enable_session_context",
            "agent_runtime.enable_context_trace",
            "agent_runtime.default_provider",
            "agent_runtime.default_thinking_level",
            "agent_runtime.fallback_models",
            "agent_runtime.system_prompt",
            "agent_runtime.roles",
            "agent_runtime.temperature",
            "agent_runtime.request_timeout_ms",
            "agent_runtime.stream_responses",
            "agent_runtime.max_concurrent_sessions",
        ];
        let entries = names
            .iter()
            .copied()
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
        let rows = PresentationBatch::new(entries, bindings.registry.verify().unwrap())
            .expect("default-only batch")
            .dispatch(&scope)
            .await
            .expect("default-only dispatch");
        assert_eq!(rows.len(), names.len());
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("default-only row")
        };
        for name in [
            "agent_runtime.enable_mailbox",
            "agent_runtime.enable_shared_workspace",
            "agent_runtime.enable_injection",
            "agent_runtime.enable_subagents",
            "agent_runtime.enable_model_info",
            "agent_runtime.enable_session_context",
            "agent_runtime.enable_context_trace",
        ] {
            assert_eq!(
                row(name).default,
                Disclosure::Known(Some(SafeDisplayValue::boolean(true))),
                "{name} must default to true"
            );
        }
        assert_eq!(
            row("agent_runtime.default_provider").default,
            Disclosure::Known(Some(SafeDisplayValue::string(
                defaults::DEFAULT_PROVIDER,
            )))
        );
        assert_eq!(
            row("agent_runtime.default_thinking_level").default,
            Disclosure::Known(Some(SafeDisplayValue::string(
                defaults::DEFAULT_THINKING_LEVEL,
            )))
        );
        assert_eq!(
            row("agent_runtime.fallback_models").default,
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())))
        );
        assert_eq!(
            row("agent_runtime.system_prompt").default,
            Disclosure::Known(None)
        );
        assert_eq!(
            row("agent_runtime.roles").default,
            Disclosure::Known(Some(SafeDisplayValue::inline_table(Vec::new())))
        );
        assert_eq!(
            row("agent_runtime.temperature").default,
            Disclosure::Known(None)
        );
        assert_eq!(
            row("agent_runtime.request_timeout_ms").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(
                defaults::REQUEST_TIMEOUT_MS,
            )))
        );
        assert_eq!(
            row("agent_runtime.stream_responses").default,
            Disclosure::Known(Some(SafeDisplayValue::boolean(
                defaults::STREAM_RESPONSES,
            )))
        );
        assert_eq!(
            row("agent_runtime.max_concurrent_sessions").default,
            Disclosure::Known(Some(SafeDisplayValue::integer(
                defaults::MAX_CONCURRENT_SESSIONS as u64,
            )))
        );
        for row in &rows {
            assert_eq!(row.effective, Disclosure::Withheld);
            assert_eq!(row.apply, Disclosure::Withheld);
            assert_eq!(row.pending, Disclosure::Withheld);
            assert_eq!(row.origin, Disclosure::Withheld);
            assert_eq!(row.source, Disclosure::Withheld);
        }
    }

    #[tokio::test]
    async fn model_defaults_are_new_session_and_thinking_level_is_presented() {
        let mut document = ConfigDocument::new();
        document.insert(
            SECTION.to_string(),
            json!({
                "default_provider": "vendor",
                "default_model": "model-a",
                "default_thinking_level": "high",
                "fallback_models": ["vendor/model-b:auto"]
            }),
        );
        let scope = Scope::new_root(document);
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        let snapshot = scope.config();
        let evaluated = bindings
            .evaluate(Arc::clone(&snapshot))
            .expect("evaluate model defaults");
        assert_eq!(evaluated.default_thinking_level, "high");
        assert_eq!(
            evaluated
                .default_primary()
                .expect("default primary target")
                .to_string(),
            "vendor/model-a:high"
        );
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let names = [
            "agent_runtime.default_provider",
            "agent_runtime.default_model",
            "agent_runtime.default_thinking_level",
            "agent_runtime.fallback_models",
        ];
        let entries = names
            .iter()
            .copied()
            .map(|name| {
                let metadata = metadata
                    .iter()
                    .find(|metadata| metadata.key().name() == name)
                    .expect("selected metadata")
                    .clone();
                let fields: Vec<FieldSourceEvidence> = metadata
                    .field_closure()
                    .iter()
                    .map(|field| FieldSourceEvidence {
                        path: *field.path(),
                        source: SourceFlags {
                            file: true,
                            ..SourceFlags::default()
                        },
                    })
                    .collect();
                let evidence = PresentationEvidence::from_exact_view(
                    snapshot.clone(),
                    EvidenceSet::new(
                        fields,
                        Some(PendingObservation::from_exact_pin(
                            snapshot.clone(),
                            Vec::new(),
                        )),
                    ),
                );
                (
                    PresentationRequest {
                        view: PresentationView::Pinned,
                        metadata,
                    },
                    PresentationInput::from_selected_view(
                        PresentationView::Pinned,
                        snapshot.clone(),
                        evidence,
                    ),
                )
            })
            .collect();
        let rows = PresentationBatch::new(entries, bindings.registry.verify().unwrap())
            .expect("pinned batch")
            .dispatch(&scope)
            .await
            .expect("pinned dispatch");
        assert_eq!(rows.len(), names.len());
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("pinned row")
        };
        for name in names {
            assert_eq!(
                row(name).apply,
                Disclosure::Known(ApplyTiming::NewSession),
                "unexpected apply timing for {name}"
            );
        }
        assert_eq!(
            row("agent_runtime.default_thinking_level").default,
            Disclosure::Known(Some(SafeDisplayValue::string(
                defaults::DEFAULT_THINKING_LEVEL,
            )))
        );
        assert_eq!(
            row("agent_runtime.default_thinking_level").effective,
            Disclosure::Known(SafeDisplayValue::string("high"))
        );
    }

    #[tokio::test]
    async fn unknown_subagent_role_member_fails_closed() {
        let mut document = ConfigDocument::new();
        document.insert(
            SECTION.to_string(),
            json!({
                "system_prompt": "visible prompt",
                "roles": {
                    "worker": {
                        "description": "Worker role",
                        "unexpected_member": "hidden"
                    }
                }
            }),
        );
        let scope = Scope::new_root(document);
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        let snapshot = scope.config();
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let names = [
            "agent_runtime.system_prompt",
            "agent_runtime.roles",
        ];
        let entries = names
            .iter()
            .copied()
            .map(|name| {
                let metadata = metadata
                    .iter()
                    .find(|metadata| metadata.key().name() == name)
                    .expect("selected metadata")
                    .clone();
                let fields: Vec<FieldSourceEvidence> = metadata
                    .field_closure()
                    .iter()
                    .map(|field| FieldSourceEvidence {
                        path: *field.path(),
                        source: SourceFlags {
                            file: true,
                            ..SourceFlags::default()
                        },
                    })
                    .collect();
                let evidence = PresentationEvidence::from_exact_view(
                    snapshot.clone(),
                    EvidenceSet::new(
                        fields,
                        Some(PendingObservation::from_exact_pin(
                            snapshot.clone(),
                            Vec::new(),
                        )),
                    ),
                );
                (
                    PresentationRequest {
                        view: PresentationView::Pinned,
                        metadata,
                    },
                    PresentationInput::from_selected_view(
                        PresentationView::Pinned,
                        snapshot.clone(),
                        evidence,
                    ),
                )
            })
            .collect();
        let result = PresentationBatch::new(entries, bindings.registry.verify().unwrap())
            .expect("pinned batch")
            .dispatch(&scope)
            .await;
        assert!(result.is_err());
    }

    fn session_meta(id: &str) -> SessionMeta {
        SessionMeta {
            session_id: rcode_protocol::SessionId::new(id),
            title: None,
            directory: None,
            created_at_ms: 0,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn creation_role_selection_freezes_role_and_adjusts_model_defaults() {
        use crate::config::{RoleScope, SelectedRole};
        use rcode_protocol::ModelSpec;

        let mut document = ConfigDocument::new();
        document.insert(
            SECTION.to_string(),
            json!({
                "default_provider": "vendor",
                "default_model": "base",
                "default_thinking_level": "low",
                "fallback_models": ["vendor/base-fallback:default"],
                "roles": {
                    "planner": {
                        "scope": "main",
                        "description": "Plan work",
                        "model": "vendor/planner:high",
                        "fallback_models": ["vendor/planner-fallback:auto"],
                        "system_prompt": "plan privately",
                        "allowed_tools": ["read"]
                    },
                    "bare": {
                        "description": "Model only",
                        "model": "vendor/bare:none"
                    },
                    "plain": {
                        "description": "No overrides"
                    },
                    "worker": {
                        "scope": "subagent",
                        "description": "Child only"
                    }
                }
            }),
        );
        let (bindings, snapshot) = register_bindings(document);

        let mut planned = session_meta("role-planner");
        SessionSettingsInit::new(&bindings, snapshot.clone())
            .expect("initializer")
            .with_role(Some("planner"))
            .initialize(&mut planned)
            .expect("initialize with main role");
        assert_eq!(
            planned
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("vendor/planner:high")
        );
        assert_eq!(
            planned
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("vendor/planner-fallback:default")
        );
        let selected = super::selected_role(&planned)
            .expect("stored role validates")
            .expect("frozen role selection");
        assert_eq!(selected.name, "planner");
        assert_eq!(selected.config.scope, RoleScope::Main);
        assert_eq!(selected.config.allowed_tools, Some(vec!["read".to_string()]));
        assert_eq!(selected.config.system_prompt.as_deref(), Some("plan privately"));
        let frozen = super::selected_role_model_defaults(&planned)
            .expect("frozen defaults")
            .expect("role-adjusted defaults");
        assert_eq!(
            frozen,
            (
                ModelSpec::parse("vendor/planner:high").unwrap(),
                vec![ModelSpec::parse("vendor/planner-fallback:auto").unwrap()],
            )
        );
        let settings = super::stored_session_settings(&planned)
            .expect("settings")
            .expect("stored settings");
        assert_eq!(
            serde_json::from_value::<SelectedRole>(
                rcode_config_contract::session_setting(&settings, super::roles::PATH)
                    .cloned()
                    .expect("roles selection entry")
            )
            .expect("serialized SelectedRole"),
            selected
        );

        // A role model without fallbacks keeps the captured session fallback list.
        let mut bare = session_meta("role-bare");
        SessionSettingsInit::new(&bindings, snapshot.clone())
            .unwrap()
            .with_role(Some("bare"))
            .initialize(&mut bare)
            .expect("initialize model-only role");
        assert_eq!(
            bare.metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("vendor/bare:none")
        );
        assert_eq!(
            bare.metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("vendor/base-fallback:default")
        );

        // A role with no model or fallback overrides keeps captured session defaults.
        let mut plain = session_meta("role-plain");
        SessionSettingsInit::new(&bindings, snapshot.clone())
            .unwrap()
            .with_role(Some("plain"))
            .initialize(&mut plain)
            .expect("initialize plain role");
        assert_eq!(
            plain
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("vendor/base:low")
        );
        assert_eq!(
            plain
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("vendor/base-fallback:default")
        );

        // Explicit model metadata wins over role defaults.
        let mut explicit = session_meta("role-explicit");
        explicit.metadata.insert(
            session_metadata_keys::MODEL.to_string(),
            "custom/choice:high".to_string(),
        );
        explicit
            .metadata
            .insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), String::new());
        SessionSettingsInit::new(&bindings, snapshot.clone())
            .unwrap()
            .with_role(Some("planner"))
            .initialize(&mut explicit)
            .expect("initialize explicit models");
        assert_eq!(
            explicit
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("custom/choice:high")
        );
        assert_eq!(
            explicit
                .metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .map(String::as_str),
            Some("")
        );

        // No selection records explicit null and keeps unroled defaults.
        let mut unroled = session_meta("role-unroled");
        SessionSettingsInit::new(&bindings, snapshot.clone())
            .unwrap()
            .initialize(&mut unroled)
            .expect("initialize unroled");
        assert!(super::selected_role(&unroled).unwrap().is_none());
        let settings = super::stored_session_settings(&unroled)
            .unwrap()
            .unwrap();
        assert_eq!(
            rcode_config_contract::session_setting(&settings, super::roles::PATH),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            unroled
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("vendor/base:low")
        );

        for invalid in ["missing", "worker"] {
            let mut rejected = session_meta("role-rejected");
            assert!(
                SessionSettingsInit::new(&bindings, snapshot.clone())
                    .unwrap()
                    .with_role(Some(invalid))
                    .initialize(&mut rejected)
                    .is_err(),
                "role '{invalid}' must be rejected before creation"
            );
        }
    }

    #[test]
    fn missing_only_initialization_preserves_selection_and_rejects_malformed_roles() {
        let mut document = ConfigDocument::new();
        document.insert(
            SECTION.to_string(),
            json!({
                "roles": {
                    "planner": {
                        "description": "Plan work",
                        "allowed_tools": ["read"]
                    }
                }
            }),
        );
        let (bindings, snapshot) = register_bindings(document);
        let valid_role = json!({
            "name": "planner",
            "config": {
                "scope": "all",
                "description": "Plan work",
                "model": null,
                "fallback_models": [],
                "system_prompt": null,
                "allowed_tools": ["read"],
                "max_iterations": null,
                "temperature": null,
                "max_tokens": null
            }
        });
        let meta_with_role = |id: &str, role: serde_json::Value| {
            let mut settings = ConfigDocument::new();
            settings.insert("agent_runtime.default_provider".to_string(), json!("stored"));
            settings.insert("agent_runtime.default_model".to_string(), json!("stored-model"));
            settings.insert(
                "agent_runtime.default_thinking_level".to_string(),
                json!("minimal"),
            );
            settings.insert("agent_runtime.fallback_models".to_string(), json!([]));
            settings.insert("agent_runtime.model_presets".to_string(), json!({}));
            settings.insert("agent_runtime.roles".to_string(), role);
            let mut extra = serde_json::Map::new();
            extra.insert(
                session_metadata_keys::SESSION_SETTINGS.to_string(),
                serde_json::Value::Object(settings),
            );
            SessionMeta {
                metadata: BTreeMap::from([
                    (
                        session_metadata_keys::MODEL.to_string(),
                        "custom/current:high".to_string(),
                    ),
                    (session_metadata_keys::MODEL_FALLBACKS.to_string(), String::new()),
                ]),
                extra,
                ..session_meta(id)
            }
        };
        let valid = meta_with_role("valid-role", valid_role.clone());
        assert_eq!(
            super::selected_role(&valid)
                .expect("valid stored role")
                .expect("selected role")
                .name,
            "planner"
        );
        assert!(super::selected_role_model_defaults(&valid)
            .expect("defaults")
            .is_some());

        // Old explicit null selections are preserved and never re-resolved from live config.
        let mut legacy = meta_with_role("legacy-null", serde_json::Value::Null);
        let init = SessionSettingsInit::new(&bindings, snapshot.clone())
            .unwrap()
            .with_role(Some("planner"));
        init.initialize(&mut legacy)
            .expect("existing null selection is preserved");
        assert!(super::selected_role(&legacy).unwrap().is_none());
        assert_eq!(
            legacy
                .metadata
                .get(session_metadata_keys::MODEL)
                .map(String::as_str),
            Some("custom/current:high")
        );
        assert!(!init.needs_initialization(
            &legacy,
            init.validate_stored_settings(&legacy).unwrap().as_ref()
        ));

        // A present stored settings object without the roles key is unroled (absent = null).
        let mut settings = super::stored_session_settings(&meta_with_role(
            "roles-absent",
            serde_json::Value::Null,
        ))
        .unwrap()
        .unwrap();
        settings.remove("agent_runtime.roles");
        let mut extra = serde_json::Map::new();
        extra.insert(
            session_metadata_keys::SESSION_SETTINGS.to_string(),
            serde_json::Value::Object(settings),
        );
        let absent = SessionMeta {
            extra,
            ..session_meta("roles-absent")
        };
        assert!(super::selected_role(&absent).unwrap().is_none());

        // Malformed stored roles reject independently of the live catalog.
        let mut missing_allowed_tools = valid_role.clone();
        missing_allowed_tools["config"]
            .as_object_mut()
            .unwrap()
            .remove("allowed_tools");
        let mut ineligible = valid_role.clone();
        ineligible["config"]["scope"] = json!("subagent");
        let mut unknown_member = valid_role.clone();
        unknown_member["config"]["unexpected"] = json!(true);
        let mut blank_description = valid_role.clone();
        blank_description["config"]["description"] = json!("   ");
        let mut invalid_model = valid_role.clone();
        invalid_model["config"]["model"] = json!("vendor/model-without-level");
        let table: [(&str, serde_json::Value); 6] = [
            ("missing field", missing_allowed_tools),
            ("ineligible scope", ineligible),
            ("unknown member", unknown_member),
            ("blank description", blank_description),
            ("invalid model", invalid_model),
            ("wrong shape", json!("planner")),
        ];
        for (label, role) in table {
            let meta = meta_with_role("malformed", role);
            assert!(
                super::selected_role(&meta).is_err(),
                "{label} must be rejected"
            );
            assert!(
                init.validate_stored_settings(&meta).is_err(),
                "{label} must fail stored settings validation"
            );
        }
    }

    #[tokio::test]
    async fn system_prompt_rules_and_time_context_declare_typed_syntax_and_defaults() {
        use rcode_config_contract::{InputSyntax, MapKeyCompletion, PersistenceSensitivity};

        let scope = Scope::new_root(ConfigDocument::new());
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        let snapshot = scope.config();
        let metadata = bindings.registry.presentation_metadata().expect("verified metadata");
        let time_context = metadata
            .iter()
            .find(|item| item.key().name() == "agent_runtime.time_context")
            .expect("time_context metadata");
        assert_eq!(time_context.syntax(), Some(InputSyntax::Enum(&["date", "turn", "off"])));
        let system_prompts = metadata
            .iter()
            .find(|item| item.key().name() == "agent_runtime.system_prompts")
            .expect("system_prompts metadata");
        let Some(InputSyntax::Array(array)) = system_prompts.syntax() else {
            panic!("system_prompts must be an array");
        };
        assert_eq!(array.min_items, None);
        assert_eq!(array.max_items, None);
        let InputSyntax::Object(rule) = array.items else {
            panic!("system_prompts items must be objects");
        };
        assert_eq!(rule.unknown_fields, rcode_config_contract::UnknownFields::Reject);
        let rule_field = |name: &str| {
            rule.fields
                .iter()
                .find(|field| field.name == name)
                .unwrap_or_else(|| panic!("missing rule field {name}"))
        };
        for name in ["id", "kind", "text"] {
            assert!(rule_field(name).required, "{name} must be required");
        }
        for name in ["order", "placement", "enabled", "when", "enabled_if"] {
            assert!(!rule_field(name).required, "{name} must be optional");
        }
        assert_eq!(
            rule_field("placement").syntax,
            InputSyntax::Enum(&["static_prefix", "turn_volatile"])
        );
        let InputSyntax::OneOf(enabled_if) = rule_field("enabled_if").syntax else {
            panic!("enabled_if must be OneOf");
        };
        assert_eq!(enabled_if.alternatives.len(), 3);
        assert_eq!(enabled_if.alternatives[0], InputSyntax::Bool);
        assert!(matches!(enabled_if.alternatives[1], InputSyntax::Integer(_)));
        assert!(matches!(
            enabled_if.alternatives[2],
            InputSyntax::ConstrainedString(_)
        ));
        let InputSyntax::Object(when) = rule_field("when").syntax else {
            panic!("when must be an object");
        };
        assert_eq!(when.unknown_fields, rcode_config_contract::UnknownFields::Reject);
        let condition_field = |object: &rcode_config_contract::ObjectSyntax, name: &str| {
            object
                .fields
                .iter()
                .find(|field| field.name == name)
                .unwrap_or_else(|| panic!("missing condition field {name}"))
                .syntax
        };
        assert_eq!(
            condition_field(when, "agent_kind"),
            InputSyntax::Enum(&["main", "subagent"])
        );
        assert_eq!(condition_field(when, "has_directory"), InputSyntax::Bool);
        let mut condition = when;
        for _ in 0..4 {
            for combinator in ["all", "any"] {
                let syntax = condition_field(condition, combinator);
                let InputSyntax::Array(array) = syntax else {
                    panic!("{combinator} must be an array");
                };
                assert_eq!(array.min_items, Some(1));
                assert!(matches!(array.items, InputSyntax::Object(_)));
            }
            assert!(matches!(
                condition_field(condition, "not"),
                InputSyntax::Object(_)
            ));
            let InputSyntax::Array(all) = condition_field(condition, "all") else {
                panic!("all must be an array");
            };
            condition = match all.items {
                InputSyntax::Object(inner) => inner,
                _ => panic!("combinator items must be condition objects"),
            };
        }
        // At the deepest allowed condition, combinators are omitted.
        assert!(condition
            .fields
            .iter()
            .all(|field| !matches!(field.name, "all" | "any" | "not")));
        assert!(metadata.iter().all(|item| match item.syntax() {
            Some(InputSyntax::Map(map)) => {
                matches!(item.key().name(), "agent_runtime.roles" | "agent_runtime.model_presets")
                    && map.key_completion == MapKeyCompletion::ConfiguredIds
            }
            _ => true,
        }));
        for (name, field) in [
            ("agent_runtime.system_prompts", "system_prompts"),
            ("agent_runtime.time_context", "time_context"),
        ] {
            let path = ConfigPath::new([SECTION, field]).expect("field path");
            assert_eq!(
                bindings
                    .registry
                    .persistence_sensitivity(&path)
                    .expect("sensitivity metadata"),
                Some(PersistenceSensitivity::Ordinary),
                "{name} must be Ordinary"
            );
        }

        let names = ["agent_runtime.system_prompts", "agent_runtime.time_context"];
        let entries = names
            .iter()
            .copied()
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
        let rows = PresentationBatch::new(entries, bindings.registry.verify().unwrap())
            .expect("default-only batch")
            .dispatch(&scope)
            .await
            .expect("default-only dispatch");
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("default-only row")
        };
        assert_eq!(
            row("agent_runtime.system_prompts").default,
            Disclosure::Known(Some(SafeDisplayValue::array(Vec::new())))
        );
        assert_eq!(
            row("agent_runtime.time_context").default,
            Disclosure::Known(Some(SafeDisplayValue::string("date")))
        );
    }

    #[tokio::test]
    async fn pinned_presentation_projects_prompt_rules_and_time_context() {
        let mut document = ConfigDocument::new();
        document.insert(
            SECTION.to_string(),
            json!({
                "time_context": "turn",
                "system_prompts": [{
                    "id": "rule.one",
                    "kind": "project_rules",
                    "order": 3,
                    "placement": "turn_volatile",
                    "enabled": true,
                    "text": "Use the project rules.",
                    "when": {
                        "role": "worker",
                        "agent_kind": "subagent",
                        "all": [{"tool_enabled": "read"}]
                    },
                    "enabled_if": true
                }]
            }),
        );
        let scope = Scope::new_root(document);
        let bindings = register(&scope).expect("register agent runtime CQC owner");
        let snapshot = scope.config();
        let metadata = bindings
            .registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        let names = ["agent_runtime.system_prompts", "agent_runtime.time_context"];
        let entries = names
            .iter()
            .copied()
            .map(|name| {
                let metadata = metadata
                    .iter()
                    .find(|metadata| metadata.key().name() == name)
                    .expect("selected metadata")
                    .clone();
                let fields: Vec<FieldSourceEvidence> = metadata
                    .field_closure()
                    .iter()
                    .map(|field| FieldSourceEvidence {
                        path: *field.path(),
                        source: SourceFlags {
                            file: true,
                            ..SourceFlags::default()
                        },
                    })
                    .collect();
                let evidence = PresentationEvidence::from_exact_view(
                    snapshot.clone(),
                    EvidenceSet::new(
                        fields,
                        Some(PendingObservation::from_exact_pin(
                            snapshot.clone(),
                            Vec::new(),
                        )),
                    ),
                );
                (
                    PresentationRequest {
                        view: PresentationView::Pinned,
                        metadata,
                    },
                    PresentationInput::from_selected_view(
                        PresentationView::Pinned,
                        snapshot.clone(),
                        evidence,
                    ),
                )
            })
            .collect();
        let rows = PresentationBatch::new(entries, bindings.registry.verify().unwrap())
            .expect("pinned batch")
            .dispatch(&scope)
            .await
            .expect("pinned dispatch");
        let row = |name: &str| {
            rows.iter()
                .find(|row| row.key.name() == name)
                .expect("pinned row")
        };
        let when = SafeDisplayValue::inline_table(vec![
            ("role".to_string(), SafeDisplayValue::string("worker")),
            ("agent_kind".to_string(), SafeDisplayValue::string("subagent")),
            (
                "all".to_string(),
                SafeDisplayValue::array(vec![SafeDisplayValue::inline_table(vec![(
                    "tool_enabled".to_string(),
                    SafeDisplayValue::string("read"),
                )])]),
            ),
        ]);
        let rule = SafeDisplayValue::inline_table(vec![
            ("id".to_string(), SafeDisplayValue::string("rule.one")),
            ("kind".to_string(), SafeDisplayValue::string("project_rules")),
            ("order".to_string(), SafeDisplayValue::integer(3i64)),
            (
                "placement".to_string(),
                SafeDisplayValue::string("turn_volatile"),
            ),
            ("enabled".to_string(), SafeDisplayValue::boolean(true)),
            (
                "text".to_string(),
                SafeDisplayValue::string("Use the project rules."),
            ),
            ("when".to_string(), when),
            ("enabled_if".to_string(), SafeDisplayValue::boolean(true)),
        ]);
        assert_eq!(
            row("agent_runtime.system_prompts").effective,
            Disclosure::Known(SafeDisplayValue::array(vec![rule]))
        );
        assert_eq!(
            row("agent_runtime.time_context").effective,
            Disclosure::Known(SafeDisplayValue::string("turn"))
        );
        for row in &rows {
            assert_eq!(row.apply, Disclosure::Known(ApplyTiming::NextTurn));
            assert_eq!(
                row.source,
                Disclosure::Known(SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                })
            );
        }
    }
}
