//! Owner-local configuration declarations, typed facts, validation hook, and safe presentation
//! (`SKL-API-02`, `CQC-API-01`, `CQC-API-02`).

use crate::config::{clone_context, parse_config, ParsedSkillsConfig};
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Candidate, ConfigPresentationPayload, DeclaredInputs, Disclosure,
    DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull,
    FieldPath, FieldScope, GuideSource, InputDeclaration, InputSyntax, IntegerSyntax, MapKeyCompletion,
    ValueCompletion,
    MapKeySyntax, MapSyntax, MemberScalar, MemberSelection, MemberValue, ObjectFieldSyntax,
    ObjectSyntax, OneOfSyntax, ArraySyntax, OwnerDeclaration, OwnerRegistration, PartialSection,
    PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey,
    PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, UnknownFields,
    CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigResolutionContext, ConfigValidationPayload, CoreError, CoreResult,
    HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::DataRoot;
use std::path::Path;
use std::sync::Arc;

const OWNER: &str = "skills";
const NAMESPACE: &str = "skills";
const VALIDATOR_ID: &str = "skills.validate";

const ENABLED_FIELD: FieldKey = FieldKey::new("enabled");
const DEFAULT_ENABLED_FIELD: FieldKey = FieldKey::new("default_enabled");
const MAX_DESCRIPTION_FIELD: FieldKey = FieldKey::new("max_description_chars");
const MAX_BODY_FIELD: FieldKey = FieldKey::new("max_body_chars");
const TRUSTED_ROOTS_FIELD: FieldKey = FieldKey::new("trusted_roots");
const ITEMS_FIELD: FieldKey = FieldKey::new("items");

const ENABLED_PATH: FieldPath = FieldPath::new(&["skills", "enabled"]);
const DEFAULT_ENABLED_PATH: FieldPath = FieldPath::new(&["skills", "default_enabled"]);
const MAX_DESCRIPTION_PATH: FieldPath = FieldPath::new(&["skills", "max_description_chars"]);
const MAX_BODY_PATH: FieldPath = FieldPath::new(&["skills", "max_body_chars"]);
const TRUSTED_ROOTS_PATH: FieldPath = FieldPath::new(&["skills", "trusted_roots"]);
const ITEMS_PATH: FieldPath = FieldPath::new(&["skills", "items"]);

const ENABLED_KEY: PresentationKey = PresentationKey::new("skills.enabled", ENABLED_PATH);
const DEFAULT_ENABLED_KEY: PresentationKey =
    PresentationKey::new("skills.default_enabled", DEFAULT_ENABLED_PATH);
const MAX_DESCRIPTION_KEY: PresentationKey =
    PresentationKey::new("skills.max_description_chars", MAX_DESCRIPTION_PATH);
const MAX_BODY_KEY: PresentationKey = PresentationKey::new("skills.max_body_chars", MAX_BODY_PATH);
const TRUSTED_ROOTS_KEY: PresentationKey =
    PresentationKey::new("skills.trusted_roots", TRUSTED_ROOTS_PATH);
const ITEMS_KEY: PresentationKey = PresentationKey::new("skills.items", ITEMS_PATH);

const SKILLS_DEFAULT: FactKey<ParsedSkillsConfig> = FactKey::new("skills.default");
const SKILLS_VALUE: FactKey<ParsedSkillsConfig> = FactKey::new("skills.value");

static MAX_CHARS_ALTERNATIVES: [InputSyntax; 2] = [
    InputSyntax::Integer(&IntegerSyntax {
        min: Some(256),
        max: None,
        rule: Some("character count of at least 256"),
    }),
    InputSyntax::ConstrainedString(
        "exact count string such as 4.096k, at least 256 characters",
    ),
];

static MAX_CHARS_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &MAX_CHARS_ALTERNATIVES,
    rule: Some("rendered output budget of at least 256 characters"),
});

static TRUSTED_ROOTS_ARRAY_SYNTAX: ArraySyntax = ArraySyntax {
    items: InputSyntax::SuggestedString {
        rule: "directory path; leading ~ expands to home, relative paths resolve against DataRoot",
        completion: ValueCompletion::DirectoryPaths,
    },
    min_items: None,
    max_items: None,
    unique: false,
    rule: Some("explicitly approved parent directories under which resources_dir must reside"),
};

static TAGS_ARRAY_SYNTAX: ArraySyntax = ArraySyntax {
    items: InputSyntax::ConstrainedString("unique nonempty ASCII display-safe tag"),
    min_items: None,
    max_items: None,
    unique: true,
    rule: Some("unique nonempty ASCII display-safe tags"),
};

static ALLOWED_TOOLS_ARRAY_SYNTAX: ArraySyntax = ArraySyntax {
    items: InputSyntax::SuggestedString {
        rule: "nonempty display-safe advisory tool name",
        completion: ValueCompletion::Tools,
    },
    min_items: None,
    max_items: None,
    unique: false,
    rule: Some("advisory metadata only; never widens tool permissions"),
};

static METADATA_MAP_SYNTAX: MapSyntax = MapSyntax {
    key: MapKeySyntax {
        non_empty: true,
        rule: Some("nonempty display-safe metadata key"),
    },
    value: InputSyntax::String,
    key_completion: MapKeyCompletion::None,
    rule: Some("non-secret string key/value parameters"),
};

static ITEM_FIELDS: &[ObjectFieldSyntax] = &[
    ObjectFieldSyntax {
        name: "body",
        required: true,
        syntax: InputSyntax::String,
    },
    ObjectFieldSyntax {
        name: "resources_dir",
        required: false,
        syntax: InputSyntax::SuggestedString {
            rule: "directory path; leading ~ expands to home, relative paths resolve against DataRoot",
            completion: ValueCompletion::DirectoryPaths,
        },
    },
    ObjectFieldSyntax {
        name: "enabled",
        required: false,
        syntax: InputSyntax::Bool,
    },
    ObjectFieldSyntax {
        name: "name",
        required: true,
        syntax: InputSyntax::ConstrainedString("nonempty single-line display-safe label"),
    },
    ObjectFieldSyntax {
        name: "description",
        required: true,
        syntax: InputSyntax::ConstrainedString("nonempty display-safe summary"),
    },
    ObjectFieldSyntax {
        name: "version",
        required: false,
        syntax: InputSyntax::ConstrainedString(
            "1 to 128 byte display-safe explicit version without control characters",
        ),
    },
    ObjectFieldSyntax {
        name: "tags",
        required: false,
        syntax: InputSyntax::Array(&TAGS_ARRAY_SYNTAX),
    },
    ObjectFieldSyntax {
        name: "when_to_use",
        required: false,
        syntax: InputSyntax::ConstrainedString("nonempty single-line display-safe guidance"),
    },
    ObjectFieldSyntax {
        name: "allowed_tools",
        required: false,
        syntax: InputSyntax::Array(&ALLOWED_TOOLS_ARRAY_SYNTAX),
    },
    ObjectFieldSyntax {
        name: "metadata",
        required: false,
        syntax: InputSyntax::Map(&METADATA_MAP_SYNTAX),
    },
    ObjectFieldSyntax {
        name: "visibility",
        required: false,
        syntax: InputSyntax::Enum(&["listed", "hidden"]),
    },
];

static ITEM_OBJECT_SYNTAX: ObjectSyntax = ObjectSyntax {
    fields: ITEM_FIELDS,
    unknown_fields: UnknownFields::Reject,
    rule: Some("inline markdown body with optional resources_dir and skill metadata"),
};

static ITEMS_MAP_SYNTAX: MapSyntax = MapSyntax {
    key: MapKeySyntax {
        non_empty: true,
        rule: Some("lowercase skill identifier matching [a-z0-9][a-z0-9_-]* of length 1 to 64"),
    },
    value: InputSyntax::Object(&ITEM_OBJECT_SYNTAX),
    key_completion: MapKeyCompletion::ConfiguredIds,
    rule: Some("configured skill items keyed by skill identifier"),
};

static ITEM_SELECTION_FIELDS: &[(&'static str, MemberSelection)] = &[
    ("body", MemberSelection::Scalar),
    ("resources_dir", MemberSelection::Scalar),
    ("enabled", MemberSelection::Scalar),
    ("name", MemberSelection::Scalar),
    ("description", MemberSelection::Scalar),
    ("version", MemberSelection::Scalar),
    (
        "tags",
        MemberSelection::Array(&MemberSelection::Scalar),
    ),
    ("when_to_use", MemberSelection::Scalar),
    (
        "allowed_tools",
        MemberSelection::Array(&MemberSelection::Scalar),
    ),
    ("metadata", MemberSelection::Map(&MemberSelection::Scalar)),
    ("visibility", MemberSelection::Scalar),
];

static ITEM_SELECTION: MemberSelection = MemberSelection::Fields(ITEM_SELECTION_FIELDS);
static ITEMS_SELECTION: MemberSelection = MemberSelection::Map(&ITEM_SELECTION);

const ENABLED_GUIDE: &str = r#"`skills.enabled` is the global switch for the skills capability and defaults to `true`. When set to `false`, it overrides every item's `enabled` and `skills.default_enabled`: the effective skill catalog is empty, no `SkillUsage` prompt hint is contributed, activation is denied, and `skill://` content reads are denied. Configuration is still fully validated and the configured skill data is retained, so setting `skills.enabled` back to `true` restores the same catalog without a restart. A committed change applies on the next turn.

Synthetic example (illustrative only):

```toml
[skills]
enabled = false
```"#;

const DEFAULT_ENABLED_GUIDE: &str = r#"`skills.default_enabled` sets the inherited enabled state for skill items that omit their own `enabled`. An item's explicit `enabled` overrides it, but the global `skills.enabled` switch overrides both when false. Disabled items are still fully validated, but they are omitted from the skill catalog (`skill://index`) and `skill://` reads; the fixed `SkillUsage` prompt hint only links to `skill://index` and never lists items. A committed change applies on the next turn.

Synthetic example (illustrative only):

```toml
[skills]
default_enabled = false

[skills.items.example-notes]
name = "Example Notes"
description = "Synthetic skill used to illustrate enablement."
body = "Synthetic instructions."
enabled = true
```"#;

const MAX_DESCRIPTION_GUIDE: &str = r#"`skills.max_description_chars` bounds rendered `skill://index` JSON in Unicode scalar values, including escaping, separators, and omission diagnostics. It does not bound the fixed `SkillUsage` prompt hint. The minimum is 256 and the default is 4096. Use an integer or an exact decimal count string with case-insensitive base-1000 k, m, g, or t suffix, such as 4.096k. Byte units and legacy byte keys are rejected.

The bound counts JSON escaping, structural framing and separators, and omission diagnostics. Entries that do not fit are omitted whole; descriptions are never truncated. The resolved bound is captured with the accepted catalog generation; a committed change applies on the next turn, and callers may only narrow it.

Synthetic example (illustrative only):

```toml
[skills]
max_description_chars = "8k"
```"#;

const MAX_BODY_GUIDE: &str = r#"`skills.max_body_chars` bounds each inline body in Unicode scalar values. The minimum is 256 and the default is 131072. Use an integer or an exact decimal count string with case-insensitive base-1000 k, m, g, or t suffix. Byte units and legacy byte keys are rejected.

This limit covers only inline bodies. Auxiliary files read through a skill's `resources_dir` are bounded by normal disk authorization and `tool_runtime.max_output_chars`, not by this setting. A committed change applies on the next turn.

Synthetic example (illustrative only):

```toml
[skills]
max_body_chars = "64k"
```"#;

const TRUSTED_ROOTS_GUIDE: &str = r#"`skills.trusted_roots` is an array of explicitly approved parent directories. A skill item's optional `resources_dir` must resolve inside at least one trusted root; when several roots contain it, the most specific (deepest) root is used. If the array is empty, auxiliary `files/<rel>` reads are denied while inline metadata and bodies remain available.

Entries are nonempty path strings without NUL. A leading `~` expands against the configured home before relative-base resolution. Relative entries resolve lexically against the immutable `DataRoot`, never the process working directory; if no `DataRoot` is available, relative entries are rejected. Absolute entries stay absolute.

Approval here is only a containment boundary. Resource reads still go through normal disk authorization, source trust, scope, and generation checks; a `tool_runtime.virtual_files` allow rule or user approval never bypasses them. A committed change applies on the next turn.

Synthetic example (illustrative only):

```toml
[skills]
trusted_roots = ["/opt/example/skills", "shared/skills"]
```"#;

static ITEMS_GUIDE_SOURCES: &[GuideSource] = &[GuideSource::ToolNames];

const ITEMS_GUIDE: &str = r#"`skills.items` maps stable lowercase skill ids (`[a-z0-9][a-z0-9_-]*`, 1 to 64 bytes) to inline skill definitions. Each item requires inline `body` (bounded by `skills.max_body_chars`), `name`, and `description`; unknown or legacy `source`, `path`, and `trusted` fields are rejected.

Optional fields: `resources_dir`, `enabled` (inherits `skills.default_enabled`), `version` (omitted means a deterministic SHA-256 hex digest of canonical metadata and inline body), unique ASCII `tags`, `when_to_use`, `allowed_tools`, non-secret string `metadata`, and `visibility` (`listed` or `hidden`). Hidden skills are omitted from `skill://index` and are not implicitly activated; explicit activation still requires `allow_hidden_activation`.

`allowed_tools` names tools the skill expects; the guide appendix lists currently visible registered tool names. It is advisory/narrowing metadata only: it never widens agent tool permissions, and reading or activating a skill never grants tools. A skill may name a tool that is not currently visible, and the agent's effective permission policy still decides what can run. Reading a skill never activates it either. Auxiliary `resources_dir` reads require a matching entry in `skills.trusted_roots` and normal disk authorization.

A decoded body starting with an unescaped `!` is executed by configuration loading. To keep a literal leading `!`, write one extra leading backslash in the decoded value: in a TOML literal string use `body = '\!...'`; in a basic string double the backslash, `body = "\\!..."`.

Synthetic example (illustrative only):

```toml
[skills]
trusted_roots = ["shared/skills"]

[skills.items.example-notes]
name = "Example Notes"
description = "Synthetic helper for drafting notes."
body = '\!Synthetic instructions; this line is not a command.'
resources_dir = "shared/skills/example-notes"
allowed_tools = ["example_tool"]

[skills.items.example-hidden]
name = "Example Hidden"
description = "Synthetic hidden entry."
body = "Synthetic body."
visibility = "hidden"
```"#;

pub(crate) fn register(
    scope: &Scope,
    context: &ConfigResolutionContext,
    data_root: Option<Arc<DataRoot>>,
) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let declaration = OwnerDeclaration::new(
        OWNER,
        NAMESPACE,
        VALIDATOR_ID,
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            FieldDeclaration::new(
                ENABLED_FIELD,
                ENABLED_PATH,
                SKILLS_VALUE.id(),
                Some(SKILLS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                DEFAULT_ENABLED_FIELD,
                DEFAULT_ENABLED_PATH,
                SKILLS_VALUE.id(),
                Some(SKILLS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                MAX_DESCRIPTION_FIELD,
                MAX_DESCRIPTION_PATH,
                SKILLS_VALUE.id(),
                Some(SKILLS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                MAX_BODY_FIELD,
                MAX_BODY_PATH,
                SKILLS_VALUE.id(),
                Some(SKILLS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                TRUSTED_ROOTS_FIELD,
                TRUSTED_ROOTS_PATH,
                SKILLS_VALUE.id(),
                Some(SKILLS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                ITEMS_FIELD,
                ITEMS_PATH,
                SKILLS_VALUE.id(),
                Some(SKILLS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_scope(FieldScope::Workspace),
        ],
    );
    let owner = registry.register_owner(declaration);
    owner.register_fact(FactDeclaration::new(
        SKILLS_DEFAULT,
        clone_context(context),
        [],
        [],
        default_skills_config,
    ))?;
    owner.register_fact(FactDeclaration::new(
        SKILLS_VALUE,
        clone_context(context),
        [
            ENABLED_FIELD,
            DEFAULT_ENABLED_FIELD,
            MAX_DESCRIPTION_FIELD,
            MAX_BODY_FIELD,
            TRUSTED_ROOTS_FIELD,
            ITEMS_FIELD,
        ],
        [InputDeclaration::required(SKILLS_DEFAULT)],
        compute_skills_config,
    ))?;
    owner.register_presentation(
        PresentationDeclaration::new(
            ENABLED_KEY,
            "enable or disable the skills capability globally",
            [],
            [ENABLED_FIELD],
        )
        .with_guide(ENABLED_GUIDE)
        .with_member_selection(MemberSelection::Scalar)
        .with_syntax(InputSyntax::Bool),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            DEFAULT_ENABLED_KEY,
            "control whether configured skills are enabled by default",
            [],
            [DEFAULT_ENABLED_FIELD],
        )
        .with_guide(DEFAULT_ENABLED_GUIDE)
        .with_member_selection(MemberSelection::Scalar)
        .with_syntax(InputSyntax::Bool),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            MAX_DESCRIPTION_KEY,
            "bound rendered skill index and usage prompt output bytes",
            [],
            [MAX_DESCRIPTION_FIELD],
        )
        .with_guide(MAX_DESCRIPTION_GUIDE)
        .with_member_selection(MemberSelection::Scalar)
        .with_syntax(MAX_CHARS_SYNTAX),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            MAX_BODY_KEY,
            "bound each configured inline skill body size",
            [],
            [MAX_BODY_FIELD],
        )
        .with_guide(MAX_BODY_GUIDE)
        .with_member_selection(MemberSelection::Scalar)
        .with_syntax(MAX_CHARS_SYNTAX),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            TRUSTED_ROOTS_KEY,
            "approve parent directories for configured skill resource directories",
            [],
            [TRUSTED_ROOTS_FIELD],
        )
        .with_guide(TRUSTED_ROOTS_GUIDE)
        .with_member_selection(MemberSelection::Array(&MemberSelection::Scalar))
        .with_syntax(InputSyntax::Array(&TRUSTED_ROOTS_ARRAY_SYNTAX)),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            ITEMS_KEY,
            "configure inline skills and optional auxiliary resource directories",
            [],
            [ITEMS_FIELD],
        )
        .with_guide(ITEMS_GUIDE)
        .with_guide_sources(ITEMS_GUIDE_SOURCES)
        .with_member_selection(ITEMS_SELECTION)
        .with_syntax(InputSyntax::Map(&ITEMS_MAP_SYNTAX)),
    )?;

    let validation_registry = registry.clone();
    let validation_context = clone_context(context);
    let validation_data_root = data_root;
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
        let registry = validation_registry.clone();
        let context = clone_context(&validation_context);
        let data_root = validation_data_root.clone();
        Box::pin(async move {
            if let Err(error) = registry.verify() {
                payload.rejection_reason = Some(error.diagnostic(OWNER));
                return Ok(HookOutcome::ShortCircuit);
            }
            if let Err(diagnostic) = validate_candidate(payload, &context, data_root.as_deref()) {
                payload.rejection_reason = Some(diagnostic);
                return Ok(HookOutcome::ShortCircuit);
            }
            Ok(HookOutcome::Continue)
        })
    })?;

    let presentation_owner = owner.clone();
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
        move |_scope, batch: &mut PresentationBatch| {
            let owner = presentation_owner.clone();
            Box::pin(async move {
                batch.for_owner(&owner, |payload| project(payload, &owner))?;
                Ok(HookOutcome::Continue)
            })
        },
    )?;
    Ok(())
}

fn validate_candidate(
    payload: &ConfigValidationPayload,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
) -> Result<(), ConfigDiagnostic> {
    parse_config(payload.candidate.document(), context, data_root, true).map(|_| ())
}

fn default_skills_config(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<ParsedSkillsConfig> {
    Ok(ParsedSkillsConfig::defaults())
}

fn compute_skills_config(
    candidate: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<ParsedSkillsConfig> {
    let context = candidate.context();
    candidate.with_raw_field(&DEFAULT_ENABLED_FIELD, |document, _| {
        parse_config(document, context, None, false)
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
    })
}

fn field_for_key(key: PresentationKey) -> Option<FieldKey> {
    if key == ENABLED_KEY {
        Some(ENABLED_FIELD)
    } else if key == DEFAULT_ENABLED_KEY {
        Some(DEFAULT_ENABLED_FIELD)
    } else if key == MAX_DESCRIPTION_KEY {
        Some(MAX_DESCRIPTION_FIELD)
    } else if key == MAX_BODY_KEY {
        Some(MAX_BODY_FIELD)
    } else if key == TRUSTED_ROOTS_KEY {
        Some(TRUSTED_ROOTS_FIELD)
    } else if key == ITEMS_KEY {
        Some(ITEMS_FIELD)
    } else {
        None
    }
}

fn default_display_for_key(config: &ParsedSkillsConfig, key: PresentationKey) -> SafeDisplayValue {
    if key == ENABLED_KEY {
        SafeDisplayValue::boolean(config.enabled)
    } else if key == DEFAULT_ENABLED_KEY {
        SafeDisplayValue::boolean(config.default_enabled)
    } else if key == MAX_DESCRIPTION_KEY {
        SafeDisplayValue::integer(config.max_description_chars as i128)
    } else if key == MAX_BODY_KEY {
        SafeDisplayValue::integer(config.max_body_chars as i128)
    } else if key == TRUSTED_ROOTS_KEY {
        SafeDisplayValue::array(
            config
                .trusted_roots
                .iter()
                .map(|path| SafeDisplayValue::string(path_display(path)))
                .collect(),
        )
    } else if key == ITEMS_KEY {
        SafeDisplayValue::inline_table(Vec::new())
    } else {
        SafeDisplayValue::absent()
    }
}

fn path_display(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn member_to_display(value: MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => None,
        MemberValue::Scalar(MemberScalar::Boolean(value)) => Some(SafeDisplayValue::boolean(value)),
        MemberValue::Scalar(MemberScalar::Integer(value)) => {
            Some(SafeDisplayValue::integer(value as i128))
        }
        MemberValue::Scalar(MemberScalar::Unsigned(value)) => {
            Some(SafeDisplayValue::integer(value as i128))
        }
        MemberValue::Scalar(MemberScalar::Float(value)) if value.is_finite() => {
            Some(SafeDisplayValue::float(value))
        }
        MemberValue::Scalar(MemberScalar::Float(_)) => None,
        MemberValue::Scalar(MemberScalar::String(value)) => {
            Some(SafeDisplayValue::string(value))
        }
        MemberValue::Array(items) => Some(SafeDisplayValue::array(
            items
                .into_iter()
                .map(|item| member_to_display(item).unwrap_or_else(SafeDisplayValue::absent))
                .collect(),
        )),
        MemberValue::Map(entries) => Some(SafeDisplayValue::inline_table(
            entries
                .into_iter()
                .filter_map(|(key, value)| {
                    member_to_display(value).map(|value| (key.to_owned(), value))
                })
                .collect(),
        )),
        MemberValue::Fields(fields) => Some(SafeDisplayValue::inline_table(
            fields
                .into_iter()
                .filter_map(|(key, value)| {
                    member_to_display(value).map(|value| (key.to_owned(), value))
                })
                .collect(),
        )),
    }
}

fn project(payload: &mut ConfigPresentationPayload, owner: &OwnerRegistration) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    let Some(field_key) = field_for_key(key) else {
        return Ok(());
    };
    if payload.is_default_only() {
        let Some(default) = payload.evaluation(owner, &key, &SKILLS_DEFAULT)? else {
            return Ok(());
        };
        let display = default_display_for_key(&default, key);
        payload.push(
            owner,
            PresentationRow::default_only(key, Some(display)),
        )?;
        return Ok(());
    }
    let effective = {
        let Some(members) = payload.selected_members(owner, &key)? else {
            return Ok(());
        };
        member_to_display(members)
            .unwrap_or_else(|| default_display_for_key(&ParsedSkillsConfig::defaults(), key))
    };
    let Some(field) = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.key() == &field_key)
    else {
        return Ok(());
    };
    let Disclosure::Known(source) = payload.evidence().source(field) else {
        return Ok(());
    };
    let default = default_display_for_key(&ParsedSkillsConfig::defaults(), key);
    let row = PresentationRow::new(
        key,
        Disclosure::Known(Some(default)),
        Disclosure::Known(effective),
        Disclosure::Known(ApplyTiming::NextTurn),
        Disclosure::Known(source),
    );
    payload.push(owner, row)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, ConfigResolutionContext, Scope};

    #[test]
    fn all_skills_presentations_expose_verified_guides() {
        let scope = Scope::new_root(ConfigDocument::new());
        let context = ConfigResolutionContext::new(None);
        register(&scope, &context, None).expect("skills bindings register");
        let registry = scope
            .require_service::<BindingRegistry>()
            .expect("binding registry service");
        let metadata = registry
            .presentation_metadata()
            .expect("verified presentation metadata");
        assert_eq!(metadata.len(), 6);
        for (key, guide) in [
            (ENABLED_KEY, ENABLED_GUIDE),
            (DEFAULT_ENABLED_KEY, DEFAULT_ENABLED_GUIDE),
            (MAX_DESCRIPTION_KEY, MAX_DESCRIPTION_GUIDE),
            (MAX_BODY_KEY, MAX_BODY_GUIDE),
            (TRUSTED_ROOTS_KEY, TRUSTED_ROOTS_GUIDE),
            (ITEMS_KEY, ITEMS_GUIDE),
        ] {
            let presentation = metadata
                .iter()
                .find(|item| item.key() == &key)
                .unwrap_or_else(|| panic!("missing presentation {}", key.name()));
            assert_eq!(presentation.guide(), Some(guide));
            if key == ITEMS_KEY {
                assert!(matches!(presentation.guide_sources(), [GuideSource::ToolNames]));
                assert!(guide.contains("visible registered tool names"));
            } else {
                assert!(presentation.guide_sources().is_empty());
            }
        }
    }

    #[test]
    fn w07_only_skills_items_is_workspace_scoped() {
        use rcode_config_contract::FieldScope;
        use rcode_core::ConfigPath;

        let scope = Scope::new_root(ConfigDocument::new());
        let context = ConfigResolutionContext::new(None);
        register(&scope, &context, None).expect("skills bindings register");
        let registry = scope
            .require_service::<BindingRegistry>()
            .expect("binding registry service");
        let graph = registry.verify().expect("verified binding graph");
        for path in [
            ["skills", "enabled"],
            ["skills", "default_enabled"],
            ["skills", "max_description_chars"],
            ["skills", "max_body_chars"],
            ["skills", "trusted_roots"],
        ] {
            assert_eq!(
                graph.field_scope(&ConfigPath::new(path).expect("valid path")),
                Some(FieldScope::Global),
                "{path:?} must stay global"
            );
        }
        assert_eq!(
            graph.field_scope(&ConfigPath::new(["skills", "items"]).expect("valid path")),
            Some(FieldScope::Workspace)
        );
    }
}
