use super::{
    compare_path_setting, loader_diagnostic, merge, ConfigLoaderConfig, NAMESPACE,
    PATH_COMPARATOR_ID,
};
use rcode_config_contract::{
    ApplyTiming, BindingRegistry, ConfigPresentationPayload, Disclosure, DisclosurePolicy,
    FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath,
    InputDeclaration, InputSyntax, IntegerSyntax, OneOfSyntax, OwnerDeclaration, OwnerRegistration, PartialSection,
    ValueCompletion,
    PersistenceSensitivity, PresentationBatch, PresentationDeclaration, PresentationKey,
    PresentationRow, SafeDisplayValue, SectionAbsent, SectionNull, SourceFlags, UnknownFields,
};
use rcode_core::{ConfigDocument, ConfigResolutionContext, CoreResult};
use serde_json::Value;
use std::path::{Path, PathBuf};

const PATH_FIELD: FieldKey = FieldKey::new("path");
const WATCH_ENABLED_FIELD: FieldKey = FieldKey::new("watch_enabled");
const DEBOUNCE_MS_FIELD: FieldKey = FieldKey::new("debounce_ms");
const ENV_PREFIX_FIELD: FieldKey = FieldKey::new("env_prefix");

const PATH_CONFIG_PATH: FieldPath = FieldPath::new(&["config_loader", "path"]);
const WATCH_ENABLED_CONFIG_PATH: FieldPath =
    FieldPath::new(&["config_loader", "watch_enabled"]);
const DEBOUNCE_MS_CONFIG_PATH: FieldPath =
    FieldPath::new(&["config_loader", "debounce_ms"]);
const ENV_PREFIX_CONFIG_PATH: FieldPath =
    FieldPath::new(&["config_loader", "env_prefix"]);

pub(super) const PATH_DEFAULT: FactKey<Option<PathBuf>> =
    FactKey::new("config_loader.path.default");
pub(super) const PATH_VALUE: FactKey<Option<PathBuf>> =
    FactKey::new("config_loader.path.final");
const WATCH_ENABLED_DEFAULT: FactKey<bool> =
    FactKey::new("config_loader.watch_enabled.default");
pub(super) const WATCH_ENABLED_VALUE: FactKey<bool> =
    FactKey::new("config_loader.watch_enabled.final");
const DEBOUNCE_MS_DEFAULT: FactKey<u64> =
    FactKey::new("config_loader.debounce_ms.default");
pub(super) const DEBOUNCE_MS_VALUE: FactKey<u64> =
    FactKey::new("config_loader.debounce_ms.final");
const ENV_PREFIX_DEFAULT: FactKey<String> =
    FactKey::new("config_loader.env_prefix.default");
pub(super) const ENV_PREFIX_VALUE: FactKey<String> =
    FactKey::new("config_loader.env_prefix.final");

const PATH_PRESENTATION: PresentationKey =
    PresentationKey::new("config_loader.path", PATH_CONFIG_PATH);
const WATCH_ENABLED_PRESENTATION: PresentationKey =
    PresentationKey::new("config_loader.watch_enabled", WATCH_ENABLED_CONFIG_PATH);
const DEBOUNCE_MS_PRESENTATION: PresentationKey =
    PresentationKey::new("config_loader.debounce_ms", DEBOUNCE_MS_CONFIG_PATH);
const ENV_PREFIX_PRESENTATION: PresentationKey =
    PresentationKey::new("config_loader.env_prefix", ENV_PREFIX_CONFIG_PATH);

const PATH_GUIDE: &str = "\
# Configuration file selection

`config_loader.path` records the TOML configuration file selected for this process. Startup chooses \
it before reading TOML, in this order: `RCODE_CONFIG`, the fixed bootstrap `RCODE__CONFIG_LOADER__PATH`, \
`config_loader.path` in preset initial overrides, `config_loader.path` in `PresetDefaults`, then the \
default `<DataRoot>/shared/config.toml`. Empty values for the two environment selectors fall through as \
unset; an empty preset-supplied path is rejected.

A path ending in a directory separator or a final `.` or `..` component is rejected; paths are compared \
lexically and are not canonicalized. A leading `~` expands under the home directory, while `~user` stays \
literal. Explicitly selected files are never created; only the default fallback creates a missing file \
and its parent directories, and continues without a file after a warning when creation fails or no home \
or data root is available.

This setting is restart-required. A reload may report a different selector path as pending, but the \
running process keeps reading and watching the active file until restart. A selected TOML file must not \
contain a `config_loader.path` key, and normal structured environment overrides or extension overrides \
that target it are rejected. Configure it through the selectors or preset documents, not through the \
TOML file or temporary overlay; `config://global/values/config_loader.path` is unavailable.

Illustrative synthetic TOML value literal (not a default and not a real file):

```toml
\"/synthetic/example/config.toml\"
```
";

const ENV_PREFIX_GUIDE: &str = "\
# Environment override prefix

`config_loader.env_prefix` selects the prefix for structured environment overrides. Variable names \
starting with this prefix are split on `__` into configuration path segments: the first segment is the \
top-level section, later segments are keys, and every segment is normalized to ASCII lowercase before \
merging. Values use the normal scalar and JSON override parsing. An empty prefix disables normal \
structured environment overrides.

The fixed `RCODE_CONFIG` file selector and the fixed `RCODE__CONFIG_LOADER__PATH` bootstrap selector \
remain active regardless of the prefix, including a custom or empty prefix. A custom-prefixed variable \
that normalizes to `config_loader.path` is rejected rather than ignored or applied. The prefix itself \
cannot be supplied by any environment override or extension override, and \
`config://global/values/config_loader.env_prefix` is unavailable; set it in the TOML file or preset \
configuration.

A changed prefix applies on the next loader source build; already accepted environment overrides are \
not reinterpreted in place. Plaintext environment variables without the structured prefix are never \
copied into configuration.

Illustrative synthetic TOML value literal (not a default):

```toml
\"EXAMPLE__\"
```
";

const WATCHER_GUIDE: &str = "\
# File watching and debounce

`config_loader.watch_enabled` and `config_loader.debounce_ms` are hot settings: a committed change \
applies to the running loader without restart. The watcher observes the parent directory of the active \
file, so atomic temp-file rename saves are seen as well as in-place edits.

When `watch_enabled` becomes `false`, the active watcher is dropped and file edits cause no automatic \
reload. Explicit reloads (`/config reload` and the daemon `config.reload` action) and `SIGHUP` on Unix \
still work. Setting `watch_enabled` back to `true` starts a fresh watcher but does not replay edits \
made while disabled; reload explicitly to pick up those contents, and only later edits are observed \
automatically.

`debounce_ms` coalesces bursts of filesystem events before proposing one reload. Changing it applies \
to events observed after the change, while an already pending debounce keeps its previous interval and \
is not rescheduled. Invalid or below-minimum values are rejected by validation instead of being \
rounded or clamped. The raw representation may change between an integer and an equal-duration unit \
string; that raw change applies as a hot change and uses the converted interval.

Illustrative synthetic TOML value literals (not defaults):

```toml
false
\"2s\"
```
";

pub(super) fn register(
    registry: &BindingRegistry,
    context: &ConfigResolutionContext,
) -> CoreResult<OwnerRegistration> {
    let owner = registry.register_owner(OwnerDeclaration::new(
        NAMESPACE,
        NAMESPACE,
        "config_loader.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        vec![
            FieldDeclaration::new(
                PATH_FIELD,
                PATH_CONFIG_PATH,
                PATH_VALUE.id(),
                Some(PATH_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::ExplicitNone,
                ApplyTiming::Restart,
                Some(rcode_config_contract::RestartDeclaration {
                    path: PATH_CONFIG_PATH,
                    comparator_id: PATH_COMPARATOR_ID,
                    comparator: compare_path_setting,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                WATCH_ENABLED_FIELD,
                WATCH_ENABLED_CONFIG_PATH,
                WATCH_ENABLED_VALUE.id(),
                Some(WATCH_ENABLED_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                DEBOUNCE_MS_FIELD,
                DEBOUNCE_MS_CONFIG_PATH,
                DEBOUNCE_MS_VALUE.id(),
                Some(DEBOUNCE_MS_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            FieldDeclaration::new(
                ENV_PREFIX_FIELD,
                ENV_PREFIX_CONFIG_PATH,
                ENV_PREFIX_VALUE.id(),
                Some(ENV_PREFIX_DEFAULT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::OwnerDefined("next loader source build"),
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
        ],
    ));

    owner.register_fact(FactDeclaration::new(
        PATH_DEFAULT,
        context_copy(context),
        [],
        [],
        default_path,
    ))?;
    owner.register_fact(FactDeclaration::new(
        PATH_VALUE,
        context_copy(context),
        [PATH_FIELD],
        [InputDeclaration::required(PATH_DEFAULT)],
        final_path,
    ))?;
    owner.register_fact(FactDeclaration::new(
        WATCH_ENABLED_DEFAULT,
        context_copy(context),
        [],
        [],
        default_watch_enabled,
    ))?;
    owner.register_fact(FactDeclaration::new(
        WATCH_ENABLED_VALUE,
        context_copy(context),
        [WATCH_ENABLED_FIELD],
        [InputDeclaration::required(WATCH_ENABLED_DEFAULT)],
        final_watch_enabled,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEBOUNCE_MS_DEFAULT,
        context_copy(context),
        [],
        [],
        default_debounce_ms,
    ))?;
    owner.register_fact(FactDeclaration::new(
        DEBOUNCE_MS_VALUE,
        context_copy(context),
        [DEBOUNCE_MS_FIELD],
        [InputDeclaration::required(DEBOUNCE_MS_DEFAULT)],
        final_debounce_ms,
    ))?;
    owner.register_fact(FactDeclaration::new(
        ENV_PREFIX_DEFAULT,
        context_copy(context),
        [],
        [],
        default_env_prefix,
    ))?;
    owner.register_fact(FactDeclaration::new(
        ENV_PREFIX_VALUE,
        context_copy(context),
        [ENV_PREFIX_FIELD],
        [InputDeclaration::required(ENV_PREFIX_DEFAULT)],
        final_env_prefix,
    ))?;

    owner.register_presentation(
        PresentationDeclaration::new(
            PATH_PRESENTATION,
            "select the TOML configuration file",
            [PATH_DEFAULT.id(), PATH_VALUE.id()],
            [PATH_FIELD],
        )
        .with_syntax(InputSyntax::SuggestedString {
            rule: "nonempty file path; expands home; no trailing separator or final . or ..",
            completion: ValueCompletion::FilePaths,
        })
        .with_guide(PATH_GUIDE),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            WATCH_ENABLED_PRESENTATION,
            "reload configuration automatically when the file changes",
            [WATCH_ENABLED_DEFAULT.id(), WATCH_ENABLED_VALUE.id()],
            [WATCH_ENABLED_FIELD],
        )
        .with_syntax(InputSyntax::Bool)
        .with_guide(WATCHER_GUIDE),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            DEBOUNCE_MS_PRESENTATION,
            "coalesce file-change events before reloading",
            [DEBOUNCE_MS_DEFAULT.id(), DEBOUNCE_MS_VALUE.id()],
            [DEBOUNCE_MS_FIELD],
        )
        .with_syntax(InputSyntax::OneOf(&OneOfSyntax {
            alternatives: &[
                InputSyntax::Integer(&IntegerSyntax { min: Some(0), max: None, rule: Some("milliseconds") }),
                InputSyntax::ConstrainedString("nonnegative decimal integer followed by ms, s, m, h, or d; exact checked conversion to milliseconds"),
            ],
            rule: None,
        }))
        .with_guide(WATCHER_GUIDE),
    )?;
    owner.register_presentation(
        PresentationDeclaration::new(
            ENV_PREFIX_PRESENTATION,
            "set the environment variable prefix for configuration overrides",
            [ENV_PREFIX_DEFAULT.id(), ENV_PREFIX_VALUE.id()],
            [ENV_PREFIX_FIELD],
        )
        .with_syntax(InputSyntax::String)
        .with_guide(ENV_PREFIX_GUIDE),
    )?;

    Ok(owner)
}

fn context_copy(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

fn default_path(
    _candidate: &rcode_config_contract::Candidate<'_>,
    _inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    Ok(ConfigLoaderConfig::default().path)
}

fn final_path(
    candidate: &rcode_config_contract::Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    let default = inputs.get(&PATH_DEFAULT)?;
    candidate.with_raw_field(&PATH_FIELD, |document, path| {
        merge::path_value_from(
            value_at_path(document, path)?,
            default.as_ref().clone(),
            candidate.context(),
        )
        .map_err(|diagnostic| rcode_core::CoreError::Config(diagnostic.to_string()))
    })
}

fn default_watch_enabled(
    _candidate: &rcode_config_contract::Candidate<'_>,
    _inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    Ok(ConfigLoaderConfig::default().watch_enabled)
}

fn final_watch_enabled(
    candidate: &rcode_config_contract::Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<bool> {
    let default = inputs.get(&WATCH_ENABLED_DEFAULT)?;
    candidate.with_raw_field(&WATCH_ENABLED_FIELD, |document, path| {
        merge::watch_enabled_value_from(value_at_path(document, path)?, *default)
            .map_err(|diagnostic| rcode_core::CoreError::Config(diagnostic.to_string()))
    })
}

fn default_debounce_ms(
    _candidate: &rcode_config_contract::Candidate<'_>,
    _inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<u64> {
    Ok(ConfigLoaderConfig::default().debounce_ms)
}

fn final_debounce_ms(
    candidate: &rcode_config_contract::Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<u64> {
    let default = inputs.get(&DEBOUNCE_MS_DEFAULT)?;
    candidate.with_raw_field(&DEBOUNCE_MS_FIELD, |document, path| {
        merge::debounce_ms_value_from(value_at_path(document, path)?, *default)
            .map_err(|diagnostic| rcode_core::CoreError::Config(diagnostic.to_string()))
    })
}

fn default_env_prefix(
    _candidate: &rcode_config_contract::Candidate<'_>,
    _inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<String> {
    Ok(ConfigLoaderConfig::default().env_prefix)
}

fn final_env_prefix(
    candidate: &rcode_config_contract::Candidate<'_>,
    inputs: &rcode_config_contract::DeclaredInputs<'_>,
) -> CoreResult<String> {
    let default = inputs.get(&ENV_PREFIX_DEFAULT)?;
    candidate.with_raw_field(&ENV_PREFIX_FIELD, |document, path| {
        merge::env_prefix_value_from(value_at_path(document, path)?, default.as_ref().clone())
            .map_err(|diagnostic| rcode_core::CoreError::Config(diagnostic.to_string()))
    })
}

fn value_at_path<'a>(
    document: &'a ConfigDocument,
    path: &FieldPath,
) -> CoreResult<Option<&'a Value>> {
    let section_error = || {
        rcode_core::CoreError::Config(
            loader_diagnostic(
                "",
                "section_type",
                "make config_loader a table of loader settings",
            )
            .to_string(),
        )
    };
    let mut segments = path.segments().iter();
    let Some(namespace) = segments.next() else {
        return Err(section_error());
    };
    let Some(section_value) = document.get(*namespace) else {
        return Ok(None);
    };
    let Some(section) = section_value.as_object() else {
        return Err(section_error());
    };
    let Some(field) = segments.next() else {
        return Err(section_error());
    };
    let mut value = section.get(*field);
    for segment in segments {
        value = value.and_then(|value| value.get(*segment));
    }
    Ok(value)
}

pub(super) fn present(
    owner: &OwnerRegistration,
    batch: &mut PresentationBatch,
) -> CoreResult<()> {
    batch.for_owner(owner, |payload: &mut ConfigPresentationPayload| {
        present_payload(owner, payload)
    })?;
    Ok(())
}

fn present_payload(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let selected_key = payload.request().metadata.key().clone();
    if payload.is_default_only() {
        match selected_key {
            key if key == PATH_PRESENTATION => {
                let Some(default) = payload.evaluation(owner, &key, &PATH_DEFAULT)? else {
                    return Ok(());
                };
                let value = default
                    .as_ref()
                    .as_ref()
                    .map(display_path)
                    .unwrap_or_else(SafeDisplayValue::absent);
                payload.push(owner, PresentationRow::default_only(key, Some(value)))?;
            }
            key if key == WATCH_ENABLED_PRESENTATION => {
                let Some(default) =
                    payload.evaluation(owner, &key, &WATCH_ENABLED_DEFAULT)?
                else {
                    return Ok(());
                };
                payload.push(
                    owner,
                    PresentationRow::default_only(key, Some(SafeDisplayValue::boolean(*default))),
                )?;
            }
            key if key == DEBOUNCE_MS_PRESENTATION => {
                let Some(default) = payload.evaluation(owner, &key, &DEBOUNCE_MS_DEFAULT)? else {
                    return Ok(());
                };
                payload.push(
                    owner,
                    PresentationRow::default_only(key, Some(SafeDisplayValue::integer(*default))),
                )?;
            }
            key if key == ENV_PREFIX_PRESENTATION => {
                let Some(default) = payload.evaluation(owner, &key, &ENV_PREFIX_DEFAULT)? else {
                    return Ok(());
                };
                payload.push(
                    owner,
                    PresentationRow::default_only(
                        key,
                        Some(SafeDisplayValue::string(default.as_str())),
                    ),
                )?;
            }
            _ => {}
        }
        return Ok(());
    }
    match selected_key {
        key if key == PATH_PRESENTATION => present_path(owner, payload)?,
        key if key == WATCH_ENABLED_PRESENTATION => present_watch_enabled(owner, payload)?,
        key if key == DEBOUNCE_MS_PRESENTATION => present_debounce_ms(owner, payload)?,
        key if key == ENV_PREFIX_PRESENTATION => present_env_prefix(owner, payload)?,
        _ => {}
    }
    Ok(())
}

fn present_path(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let Some(default) = payload.evaluation(owner, &PATH_PRESENTATION, &PATH_DEFAULT)? else {
        return Ok(());
    };
    let Some(effective) = payload.evaluation(owner, &PATH_PRESENTATION, &PATH_VALUE)? else {
        return Ok(());
    };
    let Some(source) = evidence(payload, PATH_CONFIG_PATH) else {
        return Ok(());
    };
    let default = Some(
        default
            .as_ref()
            .as_ref()
            .map(display_path)
            .unwrap_or_else(SafeDisplayValue::absent),
    );
    let effective = effective
        .as_ref()
        .as_ref()
        .map(display_path)
        .unwrap_or_else(SafeDisplayValue::absent);
    payload.push(
        owner,
        PresentationRow::new(
            PATH_PRESENTATION,
            Disclosure::Known(default),
            Disclosure::Known(effective),
            Disclosure::Known(ApplyTiming::Restart),
            Disclosure::Known(source),
        ),
    )
}

fn present_watch_enabled(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let Some(default) =
        payload.evaluation(owner, &WATCH_ENABLED_PRESENTATION, &WATCH_ENABLED_DEFAULT)?
    else {
        return Ok(());
    };
    let Some(effective) =
        payload.evaluation(owner, &WATCH_ENABLED_PRESENTATION, &WATCH_ENABLED_VALUE)?
    else {
        return Ok(());
    };
    let Some(source) = evidence(payload, WATCH_ENABLED_CONFIG_PATH) else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            WATCH_ENABLED_PRESENTATION,
            Disclosure::Known(Some(SafeDisplayValue::boolean(*default))),
            Disclosure::Known(SafeDisplayValue::boolean(*effective)),
            Disclosure::Known(ApplyTiming::Immediate),
            Disclosure::Known(source),
        ),
    )
}

fn present_debounce_ms(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let Some(default) =
        payload.evaluation(owner, &DEBOUNCE_MS_PRESENTATION, &DEBOUNCE_MS_DEFAULT)?
    else {
        return Ok(());
    };
    let Some(effective) =
        payload.evaluation(owner, &DEBOUNCE_MS_PRESENTATION, &DEBOUNCE_MS_VALUE)?
    else {
        return Ok(());
    };
    let Some(source) = evidence(payload, DEBOUNCE_MS_CONFIG_PATH) else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            DEBOUNCE_MS_PRESENTATION,
            Disclosure::Known(Some(SafeDisplayValue::integer(*default))),
            Disclosure::Known(SafeDisplayValue::integer(*effective)),
            Disclosure::Known(ApplyTiming::Immediate),
            Disclosure::Known(source),
        ),
    )
}


fn present_env_prefix(
    owner: &OwnerRegistration,
    payload: &mut ConfigPresentationPayload,
) -> CoreResult<()> {
    let Some(default) =
        payload.evaluation(owner, &ENV_PREFIX_PRESENTATION, &ENV_PREFIX_DEFAULT)?
    else {
        return Ok(());
    };
    let Some(effective) =
        payload.evaluation(owner, &ENV_PREFIX_PRESENTATION, &ENV_PREFIX_VALUE)?
    else {
        return Ok(());
    };
    let Some(source) = evidence(payload, ENV_PREFIX_CONFIG_PATH) else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            ENV_PREFIX_PRESENTATION,
            Disclosure::Known(Some(SafeDisplayValue::string(default.as_str()))),
            Disclosure::Known(SafeDisplayValue::string(effective.as_str())),
            Disclosure::Known(ApplyTiming::OwnerDefined("next loader source build")),
            Disclosure::Known(source),
        ),
    )
}


fn evidence(
    payload: &ConfigPresentationPayload,
    path: FieldPath,
) -> Option<SourceFlags> {
    let field = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.path().segments() == path.segments())?;
    let Disclosure::Known(source) = payload.evidence().source(field) else {
        return None;
    };
    Some(source)
}


fn display_path(path: &PathBuf) -> SafeDisplayValue {
    SafeDisplayValue::string(path.to_string_lossy().into_owned())
}

