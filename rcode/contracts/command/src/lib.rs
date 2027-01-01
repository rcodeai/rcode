//! Pure shared descriptors for Agent- and Loader-owned slash commands.
//!
//! Spec: CMD-API-01

#![forbid(unsafe_code)]

use rcode_protocol::{
    CommandAlternative, CommandArgCardinality, CommandArgKind, CommandArgSpec,
    CommandCandidateSource, CommandChoice, CommandGrammar, CommandHistory, CommandInputPolicy,
    CommandInvocation, CommandOptionArity, CommandOptionSpec, CommandOutput,
    CommandRawSyntaxSpec, CommandSpec, ModelCatalogSnapshot, Presentation,
    ProviderModelCatalog,
};
use std::path::PathBuf;

const MODEL_LIST_DESCRIPTION: &str = "List providers or browse their models";
const MODEL_FALLBACKS_DESCRIPTION: &str = "Set, clear, or reset fallback models";
const INJECT_TO_DESCRIPTION: &str =
    "Target a specific live execution instead of the focused session's root";
const INJECT_LIST_DESCRIPTION: &str = "List pending injections for the target execution";
const INJECT_POP_DESCRIPTION: &str = "Withdraw the newest pending injection of the selected role";
const INJECT_REMOVE_DESCRIPTION: &str = "Withdraw a pending injection by its identifier";
const INJECT_USER_DESCRIPTION: &str = "Queue the text as a user-role injection";
const INJECT_SYSTEM_DESCRIPTION: &str = "Queue the text as a system-role injection";
const INJECT_TIMEOUT_DESCRIPTION: &str =
    "Interrupt the current iteration after the given milliseconds";

/// Returns the canonical descriptor for Agent's `/new` command.
///
/// Spec: CMD-API-01
pub fn new_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/new",
        "create a new session",
        vec![vec![argument(
            "title",
            CommandArgKind::FreeTextRemainder,
            CommandArgCardinality::Optional,
        )]],
    );
    spec.grammar.alternatives[0].options.push(CommandOptionSpec {
        name: "directory".to_string(),
        long: "dir".to_string(),
        short: Some('d'),
        description: "Set the working directory for the new session".to_string(),
        arity: CommandOptionArity::Value {
            kind: CommandArgKind::Token,
            candidate_source: None,
        },
        repeatable: false,
    });
    spec.grammar.alternatives[0].options.push(CommandOptionSpec {
        name: "role".to_string(),
        long: "role".to_string(),
        short: Some('r'),
        description: "Select the main role for the new session".to_string(),
        arity: CommandOptionArity::Value {
            kind: CommandArgKind::Token,
            candidate_source: Some(CommandCandidateSource::Context {
                key: "session.roles".to_string(),
            }),
        },
        repeatable: false,
    });
    spec
}
/// Projects the decoded title, directory and main role from a strictly parsed `/new` invocation.
///
/// Spec: CMD-API-01
pub fn new_session_arguments(
    invocation: &CommandInvocation,
) -> (Option<String>, Option<PathBuf>, Option<String>) {
    if invocation.command_name != "/new" {
        return (None, None, None);
    }

    let title = invocation
        .arguments
        .iter()
        .find(|argument| argument.name == "title")
        .map(|argument| argument.value.clone());
    let directory = invocation
        .options
        .iter()
        .find(|option| option.name == "directory")
        .and_then(|option| option.value.as_deref())
        .map(PathBuf::from);
    let role = invocation
        .options
        .iter()
        .find(|option| option.name == "role")
        .and_then(|option| option.value.clone());

    (title, directory, role)
}


/// Returns the canonical descriptor for Agent's `/model` command.
///
/// Spec: CMD-API-01
pub fn model_command_spec() -> CommandSpec {
    command_spec(
        "/model",
        "inspect/update session overrides or browse/refresh the catalog",
        vec![
            Vec::new(),
            vec![
                literal_argument(
                    "action",
                    "ls",
                    MODEL_LIST_DESCRIPTION,
                    CommandArgCardinality::Required,
                ),
                literal_argument(
                    "all",
                    "--all",
                    "Show models from all providers",
                    CommandArgCardinality::Required,
                ),
            ],
            vec![
                literal_argument(
                    "action",
                    "ls",
                    MODEL_LIST_DESCRIPTION,
                    CommandArgCardinality::Required,
                ),
                context_argument(
                    "provider",
                    CommandArgKind::Token,
                    CommandArgCardinality::Optional,
                    "model.providers",
                ),
            ],
            vec![
                literal_argument(
                    "action",
                    "refresh",
                    "Refresh the model catalog",
                    CommandArgCardinality::Required,
                ),
                context_argument(
                    "provider",
                    CommandArgKind::Token,
                    CommandArgCardinality::Optional,
                    "model.providers",
                ),
            ],
            vec![literal_argument(
                "action",
                "reset",
                "Copy the current default model and fallbacks",
                CommandArgCardinality::Required,
            )],
            vec![
                literal_argument(
                    "action",
                    "fallbacks",
                    MODEL_FALLBACKS_DESCRIPTION,
                    CommandArgCardinality::Required,
                ),
                literal_argument(
                    "fallback_specs",
                    "clear",
                    "Clear fallback models to an empty list",
                    CommandArgCardinality::Required,
                ),
            ],
            vec![
                literal_argument(
                    "action",
                    "fallbacks",
                    MODEL_FALLBACKS_DESCRIPTION,
                    CommandArgCardinality::Required,
                ),
                literal_argument(
                    "fallback_specs",
                    "reset",
                    "Copy the current default fallback models",
                    CommandArgCardinality::Required,
                ),
            ],
            vec![
                literal_argument(
                    "action",
                    "fallbacks",
                    MODEL_FALLBACKS_DESCRIPTION,
                    CommandArgCardinality::Required,
                ),
                with_syntax_label(
                    context_argument(
                        "fallback_specs",
                        CommandArgKind::Token,
                        CommandArgCardinality::Required,
                        "model.specs.csv",
                    ),
                    "provider/model:level,...",
                ),
            ],
            vec![
                with_syntax_label(
                    context_argument(
                        "model",
                        CommandArgKind::Token,
                        CommandArgCardinality::Required,
                        "model.specs",
                    ),
                    "provider/model:level",
                ),
                with_syntax_label(
                    context_argument(
                        "fallback",
                        CommandArgKind::Token,
                        CommandArgCardinality::ZeroOrMore,
                        "model.specs",
                    ),
                    "provider/model:level",
                ),
            ],
        ],
    )
}


/// Canonical quota query grammar (`CMD-API-01`).
pub fn usage_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/usage",
        "inspect provider quotas",
        vec![vec![context_argument("provider", CommandArgKind::Token, CommandArgCardinality::Optional, "usage.providers")]],
    );
    spec.grammar.alternatives[0].options.push(CommandOptionSpec {
        name: "refresh".into(),
        long: "refresh".into(),
        short: None,
        description: "Refresh provider quota information".into(),
        arity: CommandOptionArity::Flag,
        repeatable: false,
    });
    spec
}

/// Canonical balancing administration grammar (`CMD-API-01`).
pub fn balance_command_spec() -> CommandSpec {
    let provider = || context_argument("provider", CommandArgKind::Token, CommandArgCardinality::Optional, "balance.providers");
    command_spec("/balance", "inspect or redistribute balanced sessions", vec![
        vec![],
        vec![literal_argument("action", "show", "Show group balance", CommandArgCardinality::Required), provider()],
        vec![literal_argument("action", "rebalance", "Redistribute open assignments", CommandArgCardinality::Required), provider()],
    ])
}

/// Canonical context usage query (`CMD-API-01`).
pub fn context_command_spec() -> CommandSpec {
    command_spec("/context", "inspect context usage", vec![vec![]])
}

/// Canonical manual context operations (`CMD-API-01`).
pub fn compact_command_spec() -> CommandSpec {
    let action = |value, description| literal_argument("action", value, description, CommandArgCardinality::Required);
    let token = |name| argument(name, CommandArgKind::Token, CommandArgCardinality::Required);
    command_spec("/compact", "compact session context", vec![
        vec![],
        vec![action("strategy", "Run a selected strategy"), context_argument("name", CommandArgKind::Token, CommandArgCardinality::Required, "context.strategies")],
        vec![action("restore", "Restore a replacement"), token("ref")],
        vec![action("prune", "Prune a source unit"), token("ref")],
        vec![action("relevance", "Select context by relevance"), argument("query", CommandArgKind::FreeTextRemainder, CommandArgCardinality::Required)],
        vec![action("handoff", "Create a handoff summary")],
        vec![action("rollover", "Advance the logical context window")],
    ])
}

/// Builds a safe catalog listing popup with its plain-text fallback.
///
/// Spec: CMD-API-01
pub fn model_catalog_output(
    snapshot: &ModelCatalogSnapshot,
    provider: Option<&str>,
    all: bool,
) -> CommandOutput {
    if let Some(provider_id) = provider {
        let Some(catalog) = snapshot
            .providers
            .iter()
            .find(|catalog| catalog.provider_id == provider_id)
        else {
            return CommandOutput::presented(
                Presentation::popup("No enabled model provider matches the requested name."),
                true,
            );
        };

        let mut presentation = Presentation::popup("Model catalog\n");
        append_provider_models(&mut presentation, catalog);
        return CommandOutput::presented(presentation, false);
    }

    if snapshot.providers.is_empty() {
        return CommandOutput::presented(
            Presentation::popup("No model providers are enabled."),
            false,
        );
    }

    let mut presentation = Presentation::popup("Model catalog\n");
    if all {
        for (index, catalog) in snapshot.providers.iter().enumerate() {
            if index > 0 {
                presentation.template.push('\n');
            }
            append_provider_models(&mut presentation, catalog);
        }
    } else {
        for catalog in &snapshot.providers {
            append_provider_summary(&mut presentation, catalog);
            presentation.template.push('\n');
        }
    }
    CommandOutput::presented(presentation, false)
}

fn append_provider_summary(presentation: &mut Presentation, catalog: &ProviderModelCatalog) {
    presentation.push_literal(&catalog.provider_id);
    presentation.template.push_str(" — ");
    presentation.push_literal(catalog.state_name());
    let count = catalog.models.len();
    presentation.template.push_str(" (");
    presentation.push_literal(&count.to_string());
    presentation
        .template
        .push_str(if count == 1 { " model)" } else { " models)" });
}

fn append_provider_models(presentation: &mut Presentation, catalog: &ProviderModelCatalog) {
    append_provider_summary(presentation, catalog);
    if catalog.models.is_empty() {
        presentation.template.push_str("\n  ");
        presentation.push_literal(if catalog.state_name() == "empty" {
            "No models are currently listed."
        } else {
            "No cached models are available."
        });
        return;
    }

    for model in &catalog.models {
        presentation.template.push_str("\n  Model: ");
        presentation.push_literal(&model.id);
        if let Some(display_name) = model.display_name.as_deref() {
            presentation.template.push_str("\n    Display name: ");
            presentation.push_literal(display_name);
        }
        append_optional_u64(presentation, "Context window", model.context_window);
        append_optional_u64(presentation, "Max output tokens", model.max_output_tokens);
        presentation.template.push_str("\n    Thinking levels: ");
        if let Some(levels) = model
            .thinking_levels
            .as_deref()
            .filter(|levels| !levels.is_empty())
        {
            for (index, level) in levels.iter().enumerate() {
                if index > 0 {
                    presentation.template.push_str(", ");
                }
                presentation.push_literal(level.as_str());
            }
        } else {
            presentation.push_literal("support unknown");
        }
        append_optional_bool(presentation, "Vision", model.vision);
        append_optional_bool(presentation, "Tool calling", model.tool_calling);
    }
}

fn append_optional_u64(presentation: &mut Presentation, label: &str, value: Option<u64>) {
    if let Some(value) = value {
        presentation.template.push_str("\n    ");
        presentation.template.push_str(label);
        presentation.template.push_str(": ");
        presentation.push_literal(&value.to_string());
    }
}

fn append_optional_bool(presentation: &mut Presentation, label: &str, value: Option<bool>) {
    if let Some(value) = value {
        presentation.template.push_str("\n    ");
        presentation.template.push_str(label);
        presentation.template.push_str(": ");
        presentation.push_literal(if value { "true" } else { "false" });
    }
}


fn context_argument(
    name: &str,
    kind: CommandArgKind,
    cardinality: CommandArgCardinality,
    key: &str,
) -> CommandArgSpec {
    let mut argument = argument(name, kind, cardinality);
    argument.candidate_source = Some(CommandCandidateSource::Context {
        key: key.to_string(),
    });
    argument
}

fn with_syntax_label(mut argument: CommandArgSpec, label: &str) -> CommandArgSpec {
    argument.syntax_label = Some(label.to_string());
    argument
}

/// Returns the canonical descriptor for the shared `/config` command.
///
/// Spec: CMD-API-01
pub fn config_command_spec() -> CommandSpec {
    let mut value = argument(
        "value",
        CommandArgKind::RawRemainder,
        CommandArgCardinality::Required,
    );
    value.syntax_label = Some("raw TOML".to_string());
    value.raw_syntax = Some(CommandRawSyntaxSpec {
        source_key: "config_values".to_string(),
        key_argument: "path".to_string(),
    });
    let mut spec = command_spec(
        "/config",
        "inspect or edit configuration",
        vec![
            Vec::new(),
            vec![
                literal_argument(
                    "action",
                    "show",
                    "show safe configuration settings",
                    CommandArgCardinality::Required,
                ),
                config_path_argument(CommandArgCardinality::Optional),
            ],
            vec![literal_argument(
                "action",
                "status",
                "show configuration status",
                CommandArgCardinality::Required,
            )],
            vec![
                literal_argument(
                    "action",
                    "set",
                    "set a temporary configuration override",
                    CommandArgCardinality::Required,
                ),
                config_path_argument(CommandArgCardinality::Required),
                value,
            ],
            vec![
                literal_argument(
                    "action",
                    "unset",
                    "remove a temporary configuration override",
                    CommandArgCardinality::Required,
                ),
                config_path_argument(CommandArgCardinality::Required),
            ],
            vec![
                literal_argument(
                    "action",
                    "save",
                    "save accepted changes to the active configuration file",
                    CommandArgCardinality::Required,
                ),
                literal_argument(
                    "confirm",
                    "confirm",
                    "confirm saving changes to the active configuration file",
                    CommandArgCardinality::Optional,
                ),
            ],
            vec![literal_argument(
                "action",
                "reload",
                "reload configuration from disk/environment",
                CommandArgCardinality::Required,
            )],
        ],
    );
    spec.input_policy = CommandInputPolicy {
        history: CommandHistory::Process,
        echo: false,
    };
    let persistent_policy = CommandInputPolicy {
        history: CommandHistory::Persistent,
        echo: false,
    };
    for index in [0, 1, 2, 4, 5, 6] {
        spec.grammar.alternatives[index].input_policy = Some(persistent_policy);
    }
    spec.grammar.alternatives[1].options = config_show_options();
    spec
}

/// Returns the canonical descriptor for Agent's `/inject` command.
///
/// The timeout option value is a single shell-like `Token` because the shared grammar has no
/// numeric kind; the Agent handler must validate it as a nonnegative decimal millisecond count.
///
/// Spec: CMD-API-01
pub fn inject_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/inject",
        "manage pending turn injections",
        vec![
            Vec::new(),
            inject_target_prefix(),
            vec![inject_action_argument("list", INJECT_LIST_DESCRIPTION)],
            {
                let mut arguments = inject_target_prefix();
                arguments.push(inject_action_argument("list", INJECT_LIST_DESCRIPTION));
                arguments
            },
            vec![
                inject_action_argument("pop", INJECT_POP_DESCRIPTION),
                inject_role_argument(),
            ],
            {
                let mut arguments = inject_target_prefix();
                arguments.push(inject_action_argument("pop", INJECT_POP_DESCRIPTION));
                arguments.push(inject_role_argument());
                arguments
            },
            vec![
                inject_action_argument("remove", INJECT_REMOVE_DESCRIPTION),
                argument(
                    "id",
                    CommandArgKind::Token,
                    CommandArgCardinality::Required,
                ),
            ],
            {
                let mut arguments = inject_target_prefix();
                arguments.push(inject_action_argument("remove", INJECT_REMOVE_DESCRIPTION));
                arguments.push(argument(
                    "id",
                    CommandArgKind::Token,
                    CommandArgCardinality::Required,
                ));
                arguments
            },
            inject_enqueue_arguments(),
            {
                let mut arguments = inject_target_prefix();
                arguments.extend(inject_enqueue_arguments());
                arguments
            },
        ],
    );
    for index in [8, 9] {
        spec.grammar.alternatives[index]
            .options
            .push(inject_timeout_option());
    }
    spec
}

fn inject_target_prefix() -> Vec<CommandArgSpec> {
    vec![
        literal_argument(
            "to",
            "to",
            INJECT_TO_DESCRIPTION,
            CommandArgCardinality::Required,
        ),
        context_argument(
            "execution_id",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            "injection.targets",
        ),
    ]
}

fn inject_action_argument(value: &str, description: &str) -> CommandArgSpec {
    literal_argument(
        "action",
        value,
        description,
        CommandArgCardinality::Required,
    )
}

fn inject_role_argument() -> CommandArgSpec {
    argument(
        "role",
        CommandArgKind::Choice {
            values: vec![
                CommandChoice {
                    value: "user".to_string(),
                    description: INJECT_USER_DESCRIPTION.to_string(),
                },
                CommandChoice {
                    value: "system".to_string(),
                    description: INJECT_SYSTEM_DESCRIPTION.to_string(),
                },
            ],
        },
        CommandArgCardinality::Required,
    )
}

fn inject_enqueue_arguments() -> Vec<CommandArgSpec> {
    vec![
        inject_role_argument(),
        argument(
            "text",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        ),
    ]
}

fn inject_timeout_option() -> CommandOptionSpec {
    CommandOptionSpec {
        name: "timeout".to_string(),
        long: "timeout".to_string(),
        short: None,
        description: INJECT_TIMEOUT_DESCRIPTION.to_string(),
        arity: CommandOptionArity::Value {
            kind: CommandArgKind::Token,
            candidate_source: None,
        },
        repeatable: false,
    }
}

fn command_spec(
    name: &str,
    summary: &str,
    alternatives: Vec<Vec<CommandArgSpec>>,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: Vec::new(),
        summary: summary.to_string(),
        grammar: CommandGrammar {
            alternatives: alternatives
                .into_iter()
                .map(|arguments| CommandAlternative {
                    arguments,
                    options: Vec::new(),
                    input_policy: None,
                })
                .collect(),
        },
        input_policy: Default::default(),
    }
}

fn argument(
    name: &str,
    kind: CommandArgKind,
    cardinality: CommandArgCardinality,
) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind,
        cardinality,
        candidate_source: None,
        raw_syntax: None,
    }
}

fn literal_argument(
    name: &str,
    value: &str,
    description: &str,
    cardinality: CommandArgCardinality,
) -> CommandArgSpec {
    argument(
        name,
        CommandArgKind::Literal {
            value: value.to_string(),
            description: description.to_string(),
        },
        cardinality,
    )
}

fn config_path_argument(cardinality: CommandArgCardinality) -> CommandArgSpec {
    CommandArgSpec {
        name: "path".to_string(),
        syntax_label: None,
        kind: CommandArgKind::Token,
        cardinality,
        candidate_source: Some(CommandCandidateSource::Context {
            key: "config_paths".to_string(),
        }),
        raw_syntax: None,
    }
}

fn config_show_options() -> Vec<CommandOptionSpec> {
    vec![
        choice_option(
            "source",
            "Filter settings by their effective source",
            &[
                ("built-in-default", "Value from the owner's built-in default"),
                ("preset-default", "Value from a preset default"),
                ("file", "Value from the active configuration file"),
                ("preset-override", "Value from a preset override"),
                ("environment-override", "Value from an environment override"),
                ("extension-override", "Value from an extension override"),
                ("temporary-overlay", "Value from a temporary overlay"),
            ],
        ),
        choice_option(
            "apply",
            "Filter settings by their apply timing",
            &[
                ("immediate", "Applies immediately"),
                ("next-use", "Applies on next use"),
                ("next-turn", "Applies on the next turn"),
                ("new-session", "Applies to new sessions"),
                ("restart", "Applies after restart"),
                ("owner-defined", "Applies at an owner-defined time"),
            ],
        ),
        config_show_boolean_option(
            "pending",
            "Filter settings by pending field presence",
        ),
        config_show_boolean_option("origin", "Filter settings by origin field presence"),
        config_show_boolean_option("default", "Filter settings by default field presence"),
    ]
}

fn choice_option(
    name: &str,
    description: &str,
    choices: &[(&str, &str)],
) -> CommandOptionSpec {
    CommandOptionSpec {
        name: name.to_string(),
        long: name.to_string(),
        short: None,
        description: description.to_string(),
        arity: CommandOptionArity::Value {
            kind: CommandArgKind::Choice {
                values: choices
                    .iter()
                    .map(|(value, description)| CommandChoice {
                        value: (*value).to_string(),
                        description: (*description).to_string(),
                    })
                    .collect(),
            },
            candidate_source: None,
        },
        repeatable: false,
    }
}

fn config_show_boolean_option(name: &str, description: &str) -> CommandOptionSpec {
    choice_option(
        name,
        description,
        &[
            ("true", "Match when the field is present"),
            ("false", "Match when the field is known absent"),
        ],
    )
}


#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        parse_command, CommandCandidateValue, CommandCompletionContext, ProviderModelInfo,
    };
    use std::collections::BTreeMap;

    #[test]
    fn ctx_acc_01_context_and_compact_grammar() {
        let specs = [context_command_spec(), compact_command_spec()];
        for input in ["/context", "/compact", "/compact strategy native", "/compact restore ref", "/compact prune ref", "/compact relevance useful evidence", "/compact handoff", "/compact rollover"] {
            assert!(parse_command(input, &specs).is_ok(), "{input}");
        }
        for input in ["/context extra", "/compact strategy", "/compact restore", "/compact prune a b", "/compact relevance", "/compact handoff extra", "/compact rollover extra"] {
            assert!(parse_command(input, &specs).is_err(), "{input}");
        }
    }

    #[test]
    fn quota_and_balance_grammar_rejects_excess_and_preserves_actions() {
        let usage = usage_command_spec();
        for input in ["/usage", "/usage --refresh", "/usage alpha --refresh", "/usage --refresh alpha"] {
            assert!(parse_command(input, std::slice::from_ref(&usage)).is_ok(), "{input}");
        }
        for input in ["/usage alpha beta", "/usage --refresh --refresh"] {
            assert!(parse_command(input, std::slice::from_ref(&usage)).is_err(), "{input}");
        }
        let balance = balance_command_spec();
        let invocation = parse_command("/balance rebalance group", std::slice::from_ref(&balance)).unwrap();
        assert_eq!(invocation.arguments[0].value, "rebalance");
        assert_eq!(invocation.arguments[1].value, "group");
        assert!(parse_command("/balance show group extra", &[balance]).is_err());
    }

    #[test]
    fn usage_and_balance_completion_sources_remain_separate() {
        let commands = [usage_command_spec(), balance_command_spec()];
        let candidate = |value: &str, description: &str| CommandCandidateValue {
            value: value.into(), label: value.into(), description: description.into(),
        };
        let context = CommandCompletionContext {
            contextual_candidates: BTreeMap::from([
                ("usage.providers".into(), vec![candidate("physical", "Physical provider")]),
                ("balance.providers".into(), vec![candidate("virtual", "Balanced provider")]),
            ]),
            ..CommandCompletionContext::default()
        };
        for (input, expected, excluded) in [
            ("/usage ", "physical", "virtual"),
            ("/balance show ", "virtual", "physical"),
            ("/balance rebalance ", "virtual", "physical"),
        ] {
            let result = rcode_protocol::complete_input(input, input.len(), &commands, &context).unwrap();
            assert!(result.candidates.iter().any(|item| item.insert_text == expected), "{input}");
            assert!(!result.candidates.iter().any(|item| item.insert_text == excluded), "{input}");
        }
    }

    fn expected_argument(
        name: &str,
        kind: CommandArgKind,
        cardinality: CommandArgCardinality,
    ) -> CommandArgSpec {
        CommandArgSpec {
            name: name.to_string(),
            syntax_label: None,
            kind,
            cardinality,
            candidate_source: None,
            raw_syntax: None,
        }
    }
    fn expected_literal_argument(
        name: &str,
        value: &str,
        description: &str,
        cardinality: CommandArgCardinality,
    ) -> CommandArgSpec {
        expected_argument(
            name,
            CommandArgKind::Literal {
                value: value.to_string(),
                description: description.to_string(),
            },
            cardinality,
        )
    }

    fn expected_context_argument(
        name: &str,
        kind: CommandArgKind,
        cardinality: CommandArgCardinality,
        key: &str,
    ) -> CommandArgSpec {
        let mut argument = expected_argument(name, kind, cardinality);
        argument.candidate_source = Some(CommandCandidateSource::Context {
            key: key.to_string(),
        });
        argument
    }

    fn expected_choice_argument(
        name: &str,
        values: &[(&str, &str)],
        cardinality: CommandArgCardinality,
    ) -> CommandArgSpec {
        expected_argument(
            name,
            CommandArgKind::Choice {
                values: values
                    .iter()
                    .map(|(value, description)| CommandChoice {
                        value: (*value).to_string(),
                        description: (*description).to_string(),
                    })
                    .collect(),
            },
            cardinality,
        )
    }

    fn expected_with_syntax_label(
        mut argument: CommandArgSpec,
        label: &str,
    ) -> CommandArgSpec {
        argument.syntax_label = Some(label.to_string());
        argument
    }

    fn argument_pairs(invocation: &CommandInvocation) -> Vec<(&str, &str)> {
        invocation
            .arguments
            .iter()
            .map(|argument| (argument.name.as_str(), argument.value.as_str()))
            .collect()
    }

    fn option_pairs(invocation: &CommandInvocation) -> Vec<(&str, Option<&str>)> {
        invocation
            .options
            .iter()
            .map(|option| (option.name.as_str(), option.value.as_deref()))
            .collect()
    }

    fn expected_choice_option(
        name: &str,
        description: &str,
        choices: &[(&str, &str)],
    ) -> CommandOptionSpec {
        CommandOptionSpec {
            name: name.to_string(),
            long: name.to_string(),
            short: None,
            description: description.to_string(),
            arity: CommandOptionArity::Value {
                kind: CommandArgKind::Choice {
                    values: choices
                        .iter()
                        .map(|(value, description)| CommandChoice {
                            value: (*value).to_string(),
                            description: (*description).to_string(),
                        })
                        .collect(),
                },
                candidate_source: None,
            },
            repeatable: false,
        }
    }

    fn expected_spec(
        name: &str,
        summary: &str,
        alternatives: Vec<Vec<CommandArgSpec>>,
    ) -> CommandSpec {
        CommandSpec {
            name: name.to_string(),
            aliases: Vec::new(),
            summary: summary.to_string(),
            grammar: CommandGrammar {
                alternatives: alternatives
                    .into_iter()
                    .map(|arguments| CommandAlternative {
                        arguments,
                        options: Vec::new(),
                        input_policy: None,
                    })
                    .collect(),
            },
            input_policy: Default::default(),
        }
    }

    fn assert_parses(spec: &CommandSpec, input: &str, expected: &[(&str, &str)]) {
        let invocation = parse_command(input, std::slice::from_ref(spec))
            .expect("input must match the shared command descriptor");
        assert_eq!(invocation.command_name, spec.name);
        let actual: Vec<_> = invocation
            .arguments
            .iter()
            .map(|argument| (argument.name.as_str(), argument.value.as_str()))
            .collect();
        assert_eq!(actual, expected);
    }

    fn assert_rejected(spec: &CommandSpec, input: &str) {
        assert!(
            parse_command(input, std::slice::from_ref(spec)).is_err(),
            "input unexpectedly matched the descriptor: {input}"
        );
    }
    fn assert_completion_descriptions(
        commands: &[CommandSpec],
        input: &str,
        expected: &[(&str, &str)],
    ) {
        let result = rcode_protocol::complete_input(
            input,
            input.len(),
            commands,
            &rcode_protocol::CommandCompletionContext::default(),
        )
        .expect("shared command input should produce Protocol completions");
        for (insert_text, description) in expected {
            let candidate = result
                .candidates
                .iter()
                .find(|candidate| candidate.insert_text == *insert_text)
                .unwrap_or_else(|| panic!("missing completion {insert_text:?} for {input:?}"));
            assert_eq!(
                candidate.description.as_str(),
                *description,
                "completion {insert_text:?} for {input:?}"
            );
        }
    }

    #[test]
    fn constructors_return_exact_canonical_descriptors() {
        let mut expected_new = expected_spec(
            "/new",
            "create a new session",
            vec![vec![expected_argument(
                "title",
                CommandArgKind::FreeTextRemainder,
                CommandArgCardinality::Optional,
            )]],
        );
        expected_new.grammar.alternatives[0].options.push(CommandOptionSpec {
            name: "directory".to_string(),
            long: "dir".to_string(),
            short: Some('d'),
            description: "Set the working directory for the new session".to_string(),
            arity: CommandOptionArity::Value {
                kind: CommandArgKind::Token,
                candidate_source: None,
            },
            repeatable: false,
        });
        expected_new.grammar.alternatives[0].options.push(CommandOptionSpec {
            name: "role".to_string(),
            long: "role".to_string(),
            short: Some('r'),
            description: "Select the main role for the new session".to_string(),
            arity: CommandOptionArity::Value {
                kind: CommandArgKind::Token,
                candidate_source: Some(CommandCandidateSource::Context {
                    key: "session.roles".to_string(),
                }),
            },
            repeatable: false,
        });
        assert_eq!(new_command_spec(), expected_new);

        assert_eq!(
            model_command_spec(),
            expected_spec(
                "/model",
                "inspect/update session overrides or browse/refresh the catalog",
                vec![
                    Vec::new(),
                    vec![
                        expected_literal_argument(
                            "action",
                            "ls",
                            "List providers or browse their models",
                            CommandArgCardinality::Required,
                        ),
                        expected_literal_argument(
                            "all",
                            "--all",
                            "Show models from all providers",
                            CommandArgCardinality::Required,
                        ),
                    ],
                    vec![
                        expected_literal_argument(
                            "action",
                            "ls",
                            "List providers or browse their models",
                            CommandArgCardinality::Required,
                        ),
                        expected_context_argument(
                            "provider",
                            CommandArgKind::Token,
                            CommandArgCardinality::Optional,
                            "model.providers",
                        ),
                    ],
                    vec![
                        expected_literal_argument(
                            "action",
                            "refresh",
                            "Refresh the model catalog",
                            CommandArgCardinality::Required,
                        ),
                        expected_context_argument(
                            "provider",
                            CommandArgKind::Token,
                            CommandArgCardinality::Optional,
                            "model.providers",
                        ),
                    ],
                    vec![expected_literal_argument(
                        "action",
                        "reset",
                        "Copy the current default model and fallbacks",
                        CommandArgCardinality::Required,
                    )],
                    vec![
                        expected_literal_argument(
                            "action",
                            "fallbacks",
                            "Set, clear, or reset fallback models",
                            CommandArgCardinality::Required,
                        ),
                        expected_literal_argument(
                            "fallback_specs",
                            "clear",
                            "Clear fallback models to an empty list",
                            CommandArgCardinality::Required,
                        ),
                    ],
                    vec![
                        expected_literal_argument(
                            "action",
                            "fallbacks",
                            "Set, clear, or reset fallback models",
                            CommandArgCardinality::Required,
                        ),
                        expected_literal_argument(
                            "fallback_specs",
                            "reset",
                            "Copy the current default fallback models",
                            CommandArgCardinality::Required,
                        ),
                    ],
                    vec![
                        expected_literal_argument(
                            "action",
                            "fallbacks",
                            "Set, clear, or reset fallback models",
                            CommandArgCardinality::Required,
                        ),
                        expected_with_syntax_label(
                            expected_context_argument(
                                "fallback_specs",
                                CommandArgKind::Token,
                                CommandArgCardinality::Required,
                                "model.specs.csv",
                            ),
                            "provider/model:level,...",
                        ),
                    ],
                    vec![
                        expected_with_syntax_label(
                            expected_context_argument(
                                "model",
                                CommandArgKind::Token,
                                CommandArgCardinality::Required,
                                "model.specs",
                            ),
                            "provider/model:level",
                        ),
                        expected_with_syntax_label(
                            expected_context_argument(
                                "fallback",
                                CommandArgKind::Token,
                                CommandArgCardinality::ZeroOrMore,
                                "model.specs",
                            ),
                            "provider/model:level",
                        ),
                    ],
                ],
            )
        );
    }

    #[test]
    fn protocol_completion_uses_shared_fixed_descriptions() {
        let commands = [
            new_command_spec(),
            model_command_spec(),
            config_command_spec(),
        ];

        assert_completion_descriptions(
            &commands,
            "/new ",
            &[
                (
                    "--dir",
                    "Set the working directory for the new session",
                ),
                ("-d", "Set the working directory for the new session"),
                (
                    "--role",
                    "Select the main role for the new session",
                ),
                ("-r", "Select the main role for the new session"),
            ],
        );
        assert_completion_descriptions(
            &commands,
            "/model ",
            &[
                ("ls", "List providers or browse their models"),
                ("refresh", "Refresh the model catalog"),
                ("reset", "Copy the current default model and fallbacks"),
                ("fallbacks", "Set, clear, or reset fallback models"),
            ],
        );
        assert_completion_descriptions(
            &commands,
            "/model ls --",
            &[("--all", "Show models from all providers")],
        );
        assert_completion_descriptions(
            &commands,
            "/model fallbacks c",
            &[("clear", "Clear fallback models to an empty list")],
        );
        assert_completion_descriptions(
            &commands,
            "/model fallbacks r",
            &[(
                "reset",
                "Copy the current default fallback models",
            )],
        );
        assert_completion_descriptions(
            &commands,
            "/config ",
            &[
                ("show", "show safe configuration settings"),
                ("status", "show configuration status"),
                ("set", "set a temporary configuration override"),
                ("unset", "remove a temporary configuration override"),
                ("save", "save accepted changes to the active configuration file"),
                ("reload", "reload configuration from disk/environment"),
            ],
        );
        assert_completion_descriptions(
            &commands,
            "/config r",
            &[("reload", "reload configuration from disk/environment")],
        );
        assert_completion_descriptions(
            &commands,
            "/config save c",
            &[(
                "confirm",
                "confirm saving changes to the active configuration file",
            )],
        );
    }

    #[test]
    fn protocol_parses_declared_forms_and_rejects_invalid_alternatives() {
        let new = new_command_spec();
        assert_parses(&new, "/new", &[]);
        assert_parses(&new, "/new quarterly planning", &[("title", "quarterly planning")]);

        let model = model_command_spec();
        assert_parses(&model, "/model", &[]);
        assert_parses(&model, "/model reset", &[("action", "reset")]);
        assert_parses(&model, "/model ls --all", &[("action", "ls"), ("all", "--all")]);
        assert_parses(
            &model,
            "/model ls provider-a",
            &[("action", "ls"), ("provider", "provider-a")],
        );
        assert_parses(&model, "/model refresh", &[("action", "refresh")]);
        assert_parses(
            &model,
            "/model refresh provider-a",
            &[("action", "refresh"), ("provider", "provider-a")],
        );
        assert_parses(&model, "/model fallbacks clear", &[("action", "fallbacks"), ("fallback_specs", "clear")]);
        assert_parses(&model, "/model fallbacks reset", &[("action", "fallbacks"), ("fallback_specs", "reset")]);
        assert_parses(
            &model,
            "/model fallbacks openai/gpt-4:default,anthropic/claude-3:high",
            &[
                ("action", "fallbacks"),
                ("fallback_specs", "openai/gpt-4:default,anthropic/claude-3:high"),
            ],
        );
        assert_parses(
            &model,
            "/model openai/gpt-4:default anthropic/claude-3:auto local/fast:high",
            &[
                ("model", "openai/gpt-4:default"),
                ("fallback", "anthropic/claude-3:auto"),
                ("fallback", "local/fast:high"),
            ],
        );
        assert!(rcode_protocol::ModelSpec::parse("openai/gpt-4").is_err());
        assert!(rcode_protocol::ModelSpec::parse("openai/gpt-4:default").is_ok());
        assert_rejected(&model, "/model ls --all extra");
        assert_rejected(&model, "/model reset extra");
        assert_rejected(&model, "/model fallbacks");
        assert_rejected(&model, "/model fallbacks reset extra");

        let config = config_command_spec();
        assert_parses(&config, "/config reload", &[("action", "reload")]);
        assert_rejected(&config, "/config reload extra");

        let shared = [new, model, config];
        for input in ["/sessions", "/close", "/reload"] {
            assert!(
                parse_command(input, &shared).is_err(),
                "legacy command unexpectedly matched: {input}"
            );
        }
    }


    #[test]
    fn model_catalog_output_handles_empty_failed_and_unknown_providers_safely() {
        let empty = ModelCatalogSnapshot::default();
        let output = model_catalog_output(&empty, None, true);
        assert!(!output.is_error);
        assert_eq!(
            output.presentation.as_ref().unwrap().target,
            rcode_protocol::PresentationTarget::Popup
        );
        assert!(output.content.contains("No model providers are enabled."));

        let failed = ModelCatalogSnapshot {
            providers: vec![ProviderModelCatalog {
                provider_id: "provider-a".to_string(),
                status: rcode_protocol::ModelCatalogStatus::Failed,
                generation: None,
                models: Vec::new(),
                refreshed_at_ms: None,
            }],
        };
        let output = model_catalog_output(&failed, Some("provider-a"), false);
        assert!(!output.is_error);
        assert!(output.content.contains("failed"));
        assert!(output.content.contains("No cached models are available."));

        let output = model_catalog_output(&failed, Some("unconfigured-private-id"), false);
        assert!(output.is_error);
        assert!(!output.content.contains("unconfigured-private-id"));
        assert!(output.content.contains("No enabled model provider matches"));
    }

    #[test]
    fn model_catalog_output_projects_safe_metadata_and_escapes_popup_literals() {
        let snapshot = ModelCatalogSnapshot {
            providers: vec![ProviderModelCatalog {
                provider_id: "provider{literal}".to_string(),
                status: rcode_protocol::ModelCatalogStatus::Available,
                generation: Some(1),
                models: vec![
                    ProviderModelInfo {
                        id: "model{literal}".to_string(),
                        display_name: Some("{display}".to_string()),
                        context_window: Some(16_384),
                        max_output_tokens: Some(4_096),
                        thinking_levels: Some(vec![
                            rcode_protocol::ThinkingLevel::Low,
                            rcode_protocol::ThinkingLevel::High,
                            rcode_protocol::ThinkingLevel::Custom("future{mode}".to_string()),
                        ]),
                        vision: Some(false),
                        tool_calling: Some(true),
                    },
                    ProviderModelInfo {
                        id: "bare-model".to_string(),
                        display_name: None,
                        context_window: None,
                        max_output_tokens: None,
                        thinking_levels: Some(Vec::new()),
                        vision: None,
                        tool_calling: None,
                    },
                    ProviderModelInfo {
                        id: "unknown-model".to_string(),
                        display_name: None,
                        context_window: None,
                        max_output_tokens: None,
                        thinking_levels: None,
                        vision: None,
                        tool_calling: None,
                    },
                ],
                refreshed_at_ms: Some(1),
            }],
        };

        let selected = model_catalog_output(&snapshot, Some("provider{literal}"), false);
        let all = model_catalog_output(&snapshot, None, true);
        let presentation = selected.presentation.as_ref().unwrap();
        assert_eq!(presentation.target, rcode_protocol::PresentationTarget::Popup);
        assert_eq!(selected.content, presentation.plain_text());
        assert_eq!(selected.content, all.content);
        assert!(presentation.template.contains("provider{{literal}}"));
        assert!(presentation.template.contains("model{{literal}}"));
        assert!(presentation.template.contains("{{display}}"));
        assert!(presentation.template.contains("future{{mode}}"));
        assert!(selected.content.contains("provider{literal}"));
        assert!(selected.content.contains("Model: model{literal}"));
        assert!(selected.content.contains("Display name: {display}"));
        assert!(selected.content.contains("Context window: 16384"));
        assert!(selected.content.contains("Max output tokens: 4096"));
        assert!(selected.content.contains("Thinking levels: low, high, future{mode}"));
        assert!(selected.content.contains("Vision: false"));
        assert!(selected.content.contains("Tool calling: true"));
        let bare_model = selected
            .content
            .split("Model: bare-model")
            .nth(1)
            .unwrap()
            .split("\n  Model:")
            .next()
            .unwrap();
        assert!(bare_model.contains("Thinking levels: support unknown"));
        assert!(!bare_model.contains("Thinking levels: none"));
        let unknown_model = selected.content.split("Model: unknown-model").nth(1).unwrap();
        assert!(unknown_model.contains("Thinking levels: support unknown"));
        for absent_field in [
            "Display name:",
            "Context window:",
            "Max output tokens:",
            "Vision:",
            "Tool calling:",
        ] {
            assert!(!bare_model.contains(absent_field));
        }

    }

    #[test]
    fn new_session_arguments_project_titles_directory_and_role_options() {
        let spec = new_command_spec();
        let cases = [
            (
                r#"/new quarterly planning --dir "work tree" --role reviewer"#,
                Some("quarterly planning"),
                Some("work tree"),
                Some("reviewer"),
            ),
            (
                r#"/new --role reviewer --dir "work tree" quarterly planning"#,
                Some("quarterly planning"),
                Some("work tree"),
                Some("reviewer"),
            ),
            (
                r#"/new -d "work tree" -r reviewer quarterly planning"#,
                Some("quarterly planning"),
                Some("work tree"),
                Some("reviewer"),
            ),
            (
                r#"/new --role reviewer"#,
                None,
                None,
                Some("reviewer"),
            ),
            (
                r#"/new -r reviewer quarterly planning"#,
                Some("quarterly planning"),
                None,
                Some("reviewer"),
            ),
            (
                r#"/new "quarterly planning --dir""#,
                Some("quarterly planning --dir"),
                None,
                None,
            ),
            (
                r#"/new "planning --role""#,
                Some("planning --role"),
                None,
                None,
            ),
        ];

        for (input, title, directory, role) in cases {
            let invocation = parse_command(input, std::slice::from_ref(&spec)).unwrap();
            assert_eq!(
                new_session_arguments(&invocation),
                (
                    title.map(str::to_owned),
                    directory.map(PathBuf::from),
                    role.map(str::to_owned),
                ),
                "{input}"
            );
        }

        let invocation = parse_command("/new", std::slice::from_ref(&spec)).unwrap();
        assert_eq!(new_session_arguments(&invocation), (None, None, None));
        let invocation = parse_command(
            "/new quarterly planning",
            std::slice::from_ref(&spec),
        )
        .unwrap();
        assert_eq!(
            new_session_arguments(&invocation),
            (Some("quarterly planning".to_string()), None, None)
        );

        for input in [
            "/new --dir",
            "/new --dir workspace --dir another",
            "/new --role",
            "/new --role reviewer --role other",
            "/new -r",
            "/new -r reviewer -r other",
        ] {
            assert!(
                parse_command(input, std::slice::from_ref(&spec)).is_err(),
                "invalid option input unexpectedly parsed: {input}"
            );
        }
    }

    #[test]
    fn new_role_option_completes_from_session_roles_context() {
        let commands = [new_command_spec()];
        let context = CommandCompletionContext {
            contextual_candidates: BTreeMap::from([(
                "session.roles".to_string(),
                vec![CommandCandidateValue {
                    value: "reviewer".to_string(),
                    label: "reviewer".to_string(),
                    description: "Reviews code changes".to_string(),
                }],
            )]),
            ..CommandCompletionContext::default()
        };
        for input in ["/new --role rev", "/new -r rev"] {
            let result = rcode_protocol::complete_input(input, input.len(), &commands, &context)
                .expect("the new role option completes from session.roles");
            let candidate = result
                .candidates
                .iter()
                .find(|candidate| candidate.insert_text == "reviewer")
                .unwrap_or_else(|| panic!("missing role candidate for {input:?}"));
            assert_eq!(candidate.description, "Reviews code changes");
        }
    }

    #[test]
    fn new_arguments_are_not_projected_from_other_commands() {
        let invocation = parse_command(
            "/model reset",
            std::slice::from_ref(&model_command_spec()),
        )
        .unwrap();
        assert_eq!(new_session_arguments(&invocation), (None, None, None));
    }

    #[test]
    fn config_constructor_preserves_grammar_and_restrictive_input_policy() {
        let mut path_optional = expected_argument(
            "path",
            CommandArgKind::Token,
            CommandArgCardinality::Optional,
        );
        path_optional.candidate_source = Some(CommandCandidateSource::Context {
            key: "config_paths".to_string(),
        });
        let mut path_required = path_optional.clone();
        path_required.cardinality = CommandArgCardinality::Required;
        let mut expected_value = expected_argument(
            "value",
            CommandArgKind::RawRemainder,
            CommandArgCardinality::Required,
        );
        expected_value.syntax_label = Some("raw TOML".to_string());
        expected_value.raw_syntax = Some(CommandRawSyntaxSpec {
            source_key: "config_values".to_string(),
            key_argument: "path".to_string(),
        });
        let mut expected = expected_spec(
            "/config",
            "inspect or edit configuration",
            vec![
                Vec::new(),
                vec![
                    expected_literal_argument(
                        "action",
                        "show",
                        "show safe configuration settings",
                        CommandArgCardinality::Required,
                    ),
                    path_optional,
                ],
                vec![expected_literal_argument(
                    "action",
                    "status",
                    "show configuration status",
                    CommandArgCardinality::Required,
                )],
                vec![
                    expected_literal_argument(
                        "action",
                        "set",
                        "set a temporary configuration override",
                        CommandArgCardinality::Required,
                    ),
                    path_required.clone(),
                    expected_value,
                ],
                vec![
                    expected_literal_argument(
                        "action",
                        "unset",
                        "remove a temporary configuration override",
                        CommandArgCardinality::Required,
                    ),
                    path_required,
                ],
                vec![
                    expected_literal_argument(
                        "action",
                        "save",
                        "save accepted changes to the active configuration file",
                        CommandArgCardinality::Required,
                    ),
                    expected_literal_argument(
                        "confirm",
                        "confirm",
                        "confirm saving changes to the active configuration file",
                        CommandArgCardinality::Optional,
                    ),
                ],
                vec![expected_literal_argument(
                    "action",
                    "reload",
                    "reload configuration from disk/environment",
                    CommandArgCardinality::Required,
                )],
            ],
        );
        expected.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        let persistent_policy = CommandInputPolicy {
            history: CommandHistory::Persistent,
            echo: false,
        };
        for index in [0, 1, 2, 4, 5, 6] {
            expected.grammar.alternatives[index].input_policy = Some(persistent_policy);
        }
        expected.grammar.alternatives[1].options = vec![
            expected_choice_option(
                "source",
                "Filter settings by their effective source",
                &[
                    ("built-in-default", "Value from the owner's built-in default"),
                    ("preset-default", "Value from a preset default"),
                    ("file", "Value from the active configuration file"),
                    ("preset-override", "Value from a preset override"),
                    (
                        "environment-override",
                        "Value from an environment override",
                    ),
                    ("extension-override", "Value from an extension override"),
                    ("temporary-overlay", "Value from a temporary overlay"),
                ],
            ),
            expected_choice_option(
                "apply",
                "Filter settings by their apply timing",
                &[
                    ("immediate", "Applies immediately"),
                    ("next-use", "Applies on next use"),
                    ("next-turn", "Applies on the next turn"),
                    ("new-session", "Applies to new sessions"),
                    ("restart", "Applies after restart"),
                    ("owner-defined", "Applies at an owner-defined time"),
                ],
            ),
            expected_choice_option(
                "pending",
                "Filter settings by pending field presence",
                &[
                    ("true", "Match when the field is present"),
                    ("false", "Match when the field is known absent"),
                ],
            ),
            expected_choice_option(
                "origin",
                "Filter settings by origin field presence",
                &[
                    ("true", "Match when the field is present"),
                    ("false", "Match when the field is known absent"),
                ],
            ),
            expected_choice_option(
                "default",
                "Filter settings by default field presence",
                &[
                    ("true", "Match when the field is present"),
                    ("false", "Match when the field is known absent"),
                ],
            ),
        ];
        let config = config_command_spec();
        assert_eq!(config, expected);

        assert_parses(&config, "/config", &[]);
        assert_parses(&config, "/config show", &[("action", "show")]);
        assert_parses(
            &config,
            "/config show \"ui.title\"",
            &[("action", "show"), ("path", "ui.title")],
        );
        assert_parses(&config, "/config status", &[("action", "status")]);
        assert_parses(
            &config,
            "/config set \"ui.title\" { value = 1 }",
            &[
                ("action", "set"),
                ("path", "ui.title"),
                ("value", "{ value = 1 }"),
            ],
        );
        assert_parses(
            &config,
            "/config unset ui.title",
            &[("action", "unset"), ("path", "ui.title")],
        );
        assert_parses(&config, "/config save", &[("action", "save")]);
        assert_parses(
            &config,
            "/config save confirm",
            &[("action", "save"), ("confirm", "confirm")],
        );
        assert_parses(&config, "/config reload", &[("action", "reload")]);
        assert_rejected(&config, "/config set ui.title");
        assert_rejected(&config, "/config save now");
        assert_rejected(&config, "/config reload now");

        for input in [
            "/config",
            "/config show ui.title",
            "/config status",
            "/config unset ui.title",
            "/config save",
            "/config save confirm",
            "/config reload",
        ] {
            assert_eq!(
                rcode_protocol::command_input_policy(input, std::slice::from_ref(&config)),
                persistent_policy
            );
        }
        assert_eq!(
            rcode_protocol::command_input_policy(
                "/config set ui.title value",
                std::slice::from_ref(&config)
            ),
            config.input_policy
        );
        assert_eq!(
            rcode_protocol::command_input_policy(
                "/config set",
                std::slice::from_ref(&config)
            ),
            config.input_policy
        );
    }

    #[test]
    fn inject_constructor_returns_canonical_descriptor() {
        let to = expected_literal_argument(
            "to",
            "to",
            "Target a specific live execution instead of the focused session's root",
            CommandArgCardinality::Required,
        );
        let execution_id = expected_context_argument(
            "execution_id",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
            "injection.targets",
        );
        let role = expected_choice_argument(
            "role",
            &[
                ("user", "Queue the text as a user-role injection"),
                ("system", "Queue the text as a system-role injection"),
            ],
            CommandArgCardinality::Required,
        );
        let list = || {
            expected_literal_argument(
                "action",
                "list",
                "List pending injections for the target execution",
                CommandArgCardinality::Required,
            )
        };
        let pop = || {
            expected_literal_argument(
                "action",
                "pop",
                "Withdraw the newest pending injection of the selected role",
                CommandArgCardinality::Required,
            )
        };
        let remove = || {
            expected_literal_argument(
                "action",
                "remove",
                "Withdraw a pending injection by its identifier",
                CommandArgCardinality::Required,
            )
        };
        let id = || {
            expected_argument(
                "id",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
            )
        };
        let text = || {
            expected_argument(
                "text",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
            )
        };

        let mut expected = expected_spec(
            "/inject",
            "manage pending turn injections",
            vec![
                Vec::new(),
                vec![to.clone(), execution_id.clone()],
                vec![list()],
                vec![to.clone(), execution_id.clone(), list()],
                vec![pop(), role.clone()],
                vec![to.clone(), execution_id.clone(), pop(), role.clone()],
                vec![remove(), id()],
                vec![to.clone(), execution_id.clone(), remove(), id()],
                vec![role.clone(), text()],
                vec![to, execution_id, role, text()],
            ],
        );
        let timeout = CommandOptionSpec {
            name: "timeout".to_string(),
            long: "timeout".to_string(),
            short: None,
            description: "Interrupt the current iteration after the given milliseconds".to_string(),
            arity: CommandOptionArity::Value {
                kind: CommandArgKind::Token,
                candidate_source: None,
            },
            repeatable: false,
        };
        expected.grammar.alternatives[8].options.push(timeout.clone());
        expected.grammar.alternatives[9].options.push(timeout);

        assert_eq!(inject_command_spec(), expected);
    }

    #[test]
    fn inject_parses_quoted_targeted_timeout_and_queue_actions() {
        let spec = inject_command_spec();

        assert_parses(&spec, "/inject", &[]);
        assert_parses(
            &spec,
            "/inject to exec-root",
            &[("to", "to"), ("execution_id", "exec-root")],
        );
        assert_parses(&spec, "/inject list", &[("action", "list")]);
        assert_parses(
            &spec,
            "/inject to exec-root list",
            &[
                ("to", "to"),
                ("execution_id", "exec-root"),
                ("action", "list"),
            ],
        );
        assert_parses(
            &spec,
            "/inject pop user",
            &[("action", "pop"), ("role", "user")],
        );
        assert_parses(
            &spec,
            "/inject to exec-child pop system",
            &[
                ("to", "to"),
                ("execution_id", "exec-child"),
                ("action", "pop"),
                ("role", "system"),
            ],
        );
        assert_parses(
            &spec,
            "/inject remove pending-7",
            &[("action", "remove"), ("id", "pending-7")],
        );
        assert_parses(
            &spec,
            "/inject to exec-child remove pending-7",
            &[
                ("to", "to"),
                ("execution_id", "exec-child"),
                ("action", "remove"),
                ("id", "pending-7"),
            ],
        );
        assert_parses(
            &spec,
            r#"/inject user "hello world""#,
            &[("role", "user"), ("text", "hello world")],
        );
        assert_parses(
            &spec,
            r#"/inject to exec-child system 'maintain "exact" text' --timeout 250"#,
            &[
                ("to", "to"),
                ("execution_id", "exec-child"),
                ("role", "system"),
                ("text", r#"maintain "exact" text"#),
            ],
        );

        let invocation = parse_command(
            "/inject user --timeout 0 immediate",
            std::slice::from_ref(&spec),
        )
        .expect("enqueue accepts a preceding timeout option");
        assert_eq!(
            invocation
                .arguments
                .iter()
                .map(|argument| (argument.name.as_str(), argument.value.as_str()))
                .collect::<Vec<_>>(),
            [("role", "user"), ("text", "immediate")]
        );
        assert_eq!(invocation.options.len(), 1);
        assert_eq!(invocation.options[0].name, "timeout");
        assert_eq!(invocation.options[0].value.as_deref(), Some("0"));

        let invocation = parse_command(
            "/inject --timeout 1000 to exec-root user 'queued'",
            std::slice::from_ref(&spec),
        )
        .expect("targeted enqueue accepts a timeout option before the target prefix");
        assert_eq!(
            invocation
                .arguments
                .iter()
                .map(|argument| (argument.name.as_str(), argument.value.as_str()))
                .collect::<Vec<_>>(),
            [
                ("to", "to"),
                ("execution_id", "exec-root"),
                ("role", "user"),
                ("text", "queued"),
            ]
        );
        assert_eq!(invocation.options[0].name, "timeout");
        assert_eq!(invocation.options[0].value.as_deref(), Some("1000"));

        for input in [
            "/inject user",
            "/inject pop",
            "/inject remove",
            "/inject to",
            "/inject to exec-root user",
            "/inject user hello world",
            "/inject list extra",
            "/inject to exec-root list extra",
            "/inject pop user extra",
            "/inject remove pending-7 extra",
            "/inject admin hello",
            "/inject pop admin",
            "/inject user \"unterminated",
            "/inject list --timeout 1",
            "/inject pop user --timeout 1",
            "/inject remove pending-7 --timeout 1",
            "/inject to exec-root list --timeout 1",
            "/inject user hello --timeout",
            "/inject user hello --timeout 1 --timeout 2",
            "/inject user hello -t 1",
        ] {
            assert_rejected(&spec, input);
        }

        // Unsigned millisecond validation is semantic: the shared grammar carries the option
        // value as a Token, and the Agent handler must reject signed, non-decimal, empty, or
        // overflowing values.
        for raw_timeout in ["-5", "not-a-number"] {
            let input = format!("/inject user hello --timeout {raw_timeout}");
            let invocation = parse_command(&input, std::slice::from_ref(&spec))
                .expect("the shared parser keeps timeout as an unvalidated token");
            assert_eq!(invocation.options[0].value.as_deref(), Some(raw_timeout));
        }
    }

    #[test]
    fn inject_completion_describes_forms_and_offers_injection_targets() {
        let commands = [inject_command_spec()];

        assert_completion_descriptions(
            &commands,
            "/inject ",
            &[
                (
                    "to",
                    "Target a specific live execution instead of the focused session's root",
                ),
                ("list", "List pending injections for the target execution"),
                (
                    "pop",
                    "Withdraw the newest pending injection of the selected role",
                ),
                (
                    "remove",
                    "Withdraw a pending injection by its identifier",
                ),
                ("user", "Queue the text as a user-role injection"),
                ("system", "Queue the text as a system-role injection"),
            ],
        );
        let bare = rcode_protocol::complete_input(
            "/inject ",
            "/inject ".len(),
            &commands,
            &CommandCompletionContext::default(),
        )
        .expect("/inject branch candidates complete");
        assert!(
            !bare
                .candidates
                .iter()
                .any(|candidate| candidate.insert_text == "--timeout"),
            "--timeout must wait for an enqueue role or target prefix"
        );
        assert_completion_descriptions(
            &commands,
            "/inject to exec-child ",
            &[
                ("list", "List pending injections for the target execution"),
                (
                    "pop",
                    "Withdraw the newest pending injection of the selected role",
                ),
                (
                    "remove",
                    "Withdraw a pending injection by its identifier",
                ),
                ("user", "Queue the text as a user-role injection"),
                ("system", "Queue the text as a system-role injection"),
                (
                    "--timeout",
                    "Interrupt the current iteration after the given milliseconds",
                ),
            ],
        );
        assert_completion_descriptions(
            &commands,
            "/inject user --",
            &[(
                "--timeout",
                "Interrupt the current iteration after the given milliseconds",
            )],
        );

        let context = CommandCompletionContext {
            contextual_candidates: BTreeMap::from([(
                "injection.targets".to_string(),
                vec![
                    CommandCandidateValue {
                        value: "exec-root-42".to_string(),
                        label: "root execution target".to_string(),
                        description: "live root execution in the focused session".to_string(),
                    },
                    CommandCandidateValue {
                        value: "exec-child-7".to_string(),
                        label: "child execution target".to_string(),
                        description: "live child execution in the focused session".to_string(),
                    },
                ],
            )]),
            ..CommandCompletionContext::default()
        };
        let input = "/inject to exec-c";
        let result = rcode_protocol::complete_input(input, input.len(), &commands, &context)
            .expect("an execution_id prefix completes from injection.targets");
        let candidate = result
            .candidates
            .iter()
            .find(|candidate| candidate.insert_text == "exec-child-7")
            .expect("matching execution target candidate is offered");
        assert_eq!(candidate.label, "child execution target");
        assert_eq!(
            candidate.description,
            "live child execution in the focused session"
        );
        assert!(!result
            .candidates
            .iter()
            .any(|candidate| candidate.insert_text == "exec-root-42"));

        let input = "/inject to ";
        let result = rcode_protocol::complete_input(input, input.len(), &commands, &context)
            .expect("an empty execution_id slot completes from injection.targets");
        assert!(result.candidates.iter().any(|candidate| {
            candidate.insert_text == "exec-root-42"
                && candidate.label == "root execution target"
                && candidate.description == "live root execution in the focused session"
        }));
    }

    #[test]
    fn config_show_options_parse_in_any_order_with_and_without_path() {
        let spec = config_command_spec();
        let parse = |input: &str| {
            parse_command(input, std::slice::from_ref(&spec))
                .unwrap_or_else(|_| panic!("expected parse: {input}"))
        };
        let invocation = parse("/config show --source file");
        assert_eq!(argument_pairs(&invocation), [("action", "show")]);
        assert_eq!(option_pairs(&invocation), [("source", Some("file"))]);

        for input in [
            "/config show ui.title --source file",
            "/config show --source file ui.title",
        ] {
            let invocation = parse(input);
            assert_eq!(
                argument_pairs(&invocation),
                [("action", "show"), ("path", "ui.title")]
            );
            assert_eq!(option_pairs(&invocation), [("source", Some("file"))]);
        }

        for source in [
            "built-in-default",
            "preset-default",
            "file",
            "preset-override",
            "environment-override",
            "extension-override",
            "temporary-overlay",
        ] {
            let input = format!("/config show ui.title --source {source}");
            let invocation = parse(&input);
            assert_eq!(argument_pairs(&invocation), [("action", "show"), ("path", "ui.title")]);
            assert_eq!(option_pairs(&invocation), [("source", Some(source))]);
        }

        for apply in [
            "immediate",
            "next-use",
            "next-turn",
            "new-session",
            "restart",
            "owner-defined",
        ] {
            let input = format!("/config show --apply {apply}");
            let invocation = parse(&input);
            assert_eq!(argument_pairs(&invocation), [("action", "show")]);
            assert_eq!(option_pairs(&invocation), [("apply", Some(apply))]);
        }

        for option in ["pending", "origin", "default"] {
            for value in ["true", "false"] {
                let input = format!("/config show --{option} {value}");
                let invocation = parse(&input);
                assert_eq!(argument_pairs(&invocation), [("action", "show")]);
                assert_eq!(option_pairs(&invocation), [(option, Some(value))]);
            }
        }

        let invocation = parse("/config show --source file ui.title --apply immediate");
        assert_eq!(
            argument_pairs(&invocation),
            [("action", "show"), ("path", "ui.title")]
        );
        assert_eq!(
            option_pairs(&invocation),
            [("source", Some("file")), ("apply", Some("immediate"))]
        );

        let invocation = parse(
            "/config show ui.title --source preset-override --apply owner-defined --pending true --origin false --default true",
        );
        assert_eq!(
            argument_pairs(&invocation),
            [("action", "show"), ("path", "ui.title")]
        );
        assert_eq!(
            option_pairs(&invocation),
            [
                ("source", Some("preset-override")),
                ("apply", Some("owner-defined")),
                ("pending", Some("true")),
                ("origin", Some("false")),
                ("default", Some("true")),
            ]
        );

        let invocation = parse("/config show -- --source");
        assert_eq!(
            argument_pairs(&invocation),
            [("action", "show"), ("path", "--source")]
        );
        assert!(invocation.options.is_empty());

        for input in [
            "/config show --source",
            "/config show --source unknown",
            "/config show --source session-override",
            "/config show --source agent-override",
            "/config show --apply",
            "/config show --apply next",
            "/config show --pending",
            "/config show --pending maybe",
            "/config show --origin TRUE",
            "/config show --default 1",
            "/config show --source file --source file",
            "/config show --pending true --pending false",
            "/config show --source --apply immediate",
            "/config show --unknown value",
            "/config show ui.title extra",
            "/config show --source file ui.title extra",
            "/config status --source file",
            "/config unset ui.title --source file",
            "/config save --pending true",
            "/config reload --source file",
            "/config --source file",
        ] {
            assert_rejected(&spec, input);
        }

        let persistent_policy = CommandInputPolicy {
            history: CommandHistory::Persistent,
            echo: false,
        };
        for input in [
            "/config show --source file",
            "/config show ui.title --source file --apply owner-defined --pending true --origin false --default true",
        ] {
            assert_eq!(
                rcode_protocol::command_input_policy(input, std::slice::from_ref(&spec)),
                persistent_policy,
                "{input}"
            );
        }
        for input in [
            "/config show --source",
            "/config show --source unknown",
            "/config show --source session-override",
            "/config show --source agent-override",
            "/config show --pending true --pending false",
        ] {
            assert_eq!(
                rcode_protocol::command_input_policy(input, std::slice::from_ref(&spec)),
                spec.input_policy,
                "{input}"
            );
        }
    }

    #[test]
    fn config_show_completion_offers_options_values_and_paths_in_any_order() {
        let config = config_command_spec();
        let commands = [config.clone()];
        let context = CommandCompletionContext {
            contextual_candidates: BTreeMap::from([(
                "config_paths".to_string(),
                vec![CommandCandidateValue {
                    value: "ui.title".to_string(),
                    label: "ui.title".to_string(),
                    description: "Window title".to_string(),
                }],
            )]),
            ..CommandCompletionContext::default()
        };
        let completion = |input: &str| {
            rcode_protocol::complete_input(input, input.len(), &commands, &context)
                .unwrap_or_else(|| panic!("missing completions for {input:?}"))
        };
        let has = |input: &str, insert_text: &str| {
            let result = completion(input);
            result
                .candidates
                .iter()
                .any(|candidate| candidate.insert_text == insert_text)
        };
        let description = |input: &str, insert_text: &str| {
            let result = completion(input);
            result
                .candidates
                .iter()
                .find(|candidate| candidate.insert_text == insert_text)
                .unwrap_or_else(|| panic!("missing {insert_text:?} for {input:?}"))
                .description
                .clone()
        };

        let offered = |input: &str| -> Vec<String> {
            rcode_protocol::complete_input(input, input.len(), &commands, &context)
                .map(|result| {
                    result
                        .candidates
                        .into_iter()
                        .map(|candidate| candidate.insert_text)
                        .collect()
                })
                .unwrap_or_default()
        };
        let show_options = [
            "--source",
            "--apply",
            "--pending",
            "--origin",
            "--default",
        ];
        for input in ["/", "/co", "/config"] {
            let result = completion(input);
            let candidate = result
                .candidates
                .iter()
                .find(|candidate| candidate.insert_text == "/config")
                .unwrap_or_else(|| panic!("missing /config candidate for {input:?}"));
            assert_eq!(
                candidate.label,
                "/config [{show|status|set|unset|save|reload}]",
                "{input:?}"
            );
            assert!(!candidate.label.contains("--source"), "{input:?}");
        }
        assert_eq!(
            completion("/config ").hint,
            "/config [{show|status|set|unset|save|reload}] — inspect or edit configuration"
        );
        for input in ["/config ", "/config --", "/config sh"] {
            let candidates = offered(input);
            for option in show_options {
                assert!(
                    !candidates.iter().any(|insert| insert == option),
                    "option {option} must wait for show: {input:?}"
                );
            }
        }
        for input in ["/config ", "/config sh"] {
            let label = completion(input)
                .candidates
                .into_iter()
                .find(|candidate| candidate.insert_text == "show")
                .unwrap_or_else(|| panic!("missing show candidate for {input:?}"))
                .label;
            assert_eq!(label, "show [<path>]", "{input:?}");
        }
        for input in [
            "/config show ",
            "/config show --",
            "/config show ui.title ",
            "/config show ui.title --",
        ] {
            let candidates = offered(input);
            for option in show_options {
                assert!(
                    candidates.iter().any(|insert| insert == option),
                    "missing option {option} for {input:?}"
                );
            }
        }
        let show_hint = completion("/config show ").hint;
        assert!(show_hint.starts_with("/config show "));
        assert!(show_hint.contains("[<path>]"));
        for option in show_options {
            assert!(
                show_hint.contains(option),
                "missing option {option:?} in {show_hint:?}"
            );
        }

        assert_eq!(
            config.compact_usage(),
            "/config [{show|status|set|unset|save|reload}]"
        );
        let full_usage = config.usage();
        assert!(full_usage.lines().any(|line| {
            line.starts_with("/config ")
                && line.contains("--source {built-in-default|")
                && line.contains("show [<path>]")
        }));
        let help = rcode_protocol::help_syntax(std::slice::from_ref(&config));
        assert!(help.text.lines().any(|line| {
            line.trim_start().starts_with("/config ")
                && line.contains("--source {built-in-default|")
                && line.contains("show [<path>]")
        }));

        for (option, text) in [
            ("--source", "Filter settings by their effective source"),
            ("--apply", "Filter settings by their apply timing"),
            ("--pending", "Filter settings by pending field presence"),
            ("--origin", "Filter settings by origin field presence"),
            ("--default", "Filter settings by default field presence"),
        ] {
            assert_eq!(description("/config show ", option), text);
            assert_eq!(description("/config show --", option), text);
        }
        assert!(has("/config show ", "ui.title"));
        assert!(!has("/config show --", "ui.title"));

        for (value, text) in [
            (
                "built-in-default",
                "Value from the owner's built-in default",
            ),
            ("preset-default", "Value from a preset default"),
            ("file", "Value from the active configuration file"),
            ("preset-override", "Value from a preset override"),
            (
                "environment-override",
                "Value from an environment override",
            ),
            ("extension-override", "Value from an extension override"),
            ("temporary-overlay", "Value from a temporary overlay"),
        ] {
            assert_eq!(description("/config show --source ", value), text);
        }
        let source_candidates = offered("/config show --source ");
        assert_eq!(source_candidates.len(), 7, "{source_candidates:?}");
        assert!(!has("/config show --source ", "session-override"));
        assert!(!has("/config show --source ", "agent-override"));
        assert!(!has("/config show --source session", "session-override"));
        assert!(!has("/config show --source agent", "agent-override"));
        assert!(!full_usage.contains("session-override"));
        assert!(!full_usage.contains("agent-override"));
        assert!(has("/config show --source f", "file"));
        assert!(!has("/config show --source f", "built-in-default"));
        assert!(has("/config show ui.title --source env", "environment-override"));
        assert!(!has("/config show --source ", "--apply"));
        assert!(!has("/config show --source ", "ui.title"));

        for (value, text) in [
            ("immediate", "Applies immediately"),
            ("next-use", "Applies on next use"),
            ("next-turn", "Applies on the next turn"),
            ("new-session", "Applies to new sessions"),
            ("restart", "Applies after restart"),
            ("owner-defined", "Applies at an owner-defined time"),
        ] {
            assert_eq!(description("/config show --apply ", value), text);
        }
        assert!(has("/config show --apply own", "owner-defined"));
        assert!(has("/config show ui.title --apply ow", "owner-defined"));

        for option in ["pending", "origin", "default"] {
            let input = format!("/config show --{option} ");
            assert_eq!(
                description(&input, "true"),
                "Match when the field is present"
            );
            assert_eq!(
                description(&input, "false"),
                "Match when the field is known absent"
            );
        }
        assert!(has("/config show --origin t", "true"));
        assert!(!has("/config show --origin t", "false"));
        assert!(has("/config show --default f", "false"));
        assert!(!has("/config show --default f", "true"));

        assert!(has("/config show --source file ", "ui.title"));
        assert!(has("/config show --source file ", "--apply"));
        assert!(!has("/config show --source file ", "--source"));
        assert!(has("/config show ui.title --source file --", "--pending"));
        assert!(!has("/config show ui.title --source file --", "--source"));
        assert!(!has("/config show ui.title --source file --", "ui.title"));
        assert!(has(
            "/config show ui.title --default true --",
            "--origin"
        ));
        assert!(!has(
            "/config show ui.title --default true --",
            "--default"
        ));
    }

}
